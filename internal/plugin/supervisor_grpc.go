package plugin

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
)

// ==============================
// 导出 gRPC 监督器配置与管理入口
// ==============================

// GrpcSupervisorConfig 配置 gRPC 插件子进程的握手超时、空闲回收周期与崩溃熔断阈值（测试可按需覆盖）。
type GrpcSupervisorConfig struct {
	HostVersion        string                                       // 握手期间通告给插件的宿主版本号（空时默认 "0.1.0-dev"）
	SocketDir          string                                       // 存放宿主回调及插件 UDS 套接字的目录（空时默认系统临时目录）
	HandshakeTimeout   time.Duration                                // 子进程启动后完成 stdout 协议行与 Handshake RPC 的超时时间
	IdleTimeout        time.Duration                                // 非 KeepAlive 插件的空闲自动回收阈值
	CrashWindow        time.Duration                                // 崩溃熔断统计滑动窗口时长
	CrashTripThreshold int                                          // 滑动窗口内触发自动熔断的崩溃次数阈值
	OnCircuitTrip      func(pluginID, workspaceRoot, reason string) // 崩溃熔断首次触发时调用的可选通知回调
	NetworkProxy       *netproxy.Manager                            // 可选全链路网络代理中枢（按 network:* 最小权限门禁注入 ScopeApp）
}

// GrpcSupervisor 通过本地 UDS 或回环 TCP 按需监管外部 go-grpc-plugins 子进程，
// 负责握手协议协商、空闲子进程回收以及 60 秒内连续 3 次崩溃熔断保护。
type GrpcSupervisor struct {
	cfg             GrpcSupervisorConfig // 监督器运行时配置
	callback        *HostCallbackHub     // 宿主能力反向代理中心，用于签发/吊销子进程回调令牌
	lifecycleCtx    context.Context      // 绑定监督器生命周期的根上下文（仅 Close 取消，与单次调用短超时解耦，design/0102）
	lifecycleCancel context.CancelFunc   // 关闭监督器时取消所有在途冷启动握手的触发器
	startWG         sync.WaitGroup       // 追踪后台单飞冷启动握手协程，保障 Close 零泄漏退出

	proxyMu  sync.RWMutex      // 保护动态注入的 proxyMgr
	proxyMgr *netproxy.Manager // 可选全链路网络代理中枢

	mu    sync.Mutex                     // 保护 procs 注册表的互斥锁
	procs map[string]*managedGrpcProcess // 受管子进程状态表，键格式为 workspaceRoot + "\x00" + pluginID

	stopReaper chan struct{} // 关闭后台空闲回收协程的停止信号通道
	stopOnce   sync.Once     // 确保 stopReaper 仅关闭一次
}

// NewGrpcSupervisor 构造 [GrpcSupervisor] 并立即启动后台空闲进程回收循环。
func NewGrpcSupervisor(callback *HostCallbackHub, cfg GrpcSupervisorConfig) *GrpcSupervisor {
	if cfg.HostVersion == "" {
		cfg.HostVersion = "0.1.0-dev"
	}
	if cfg.HandshakeTimeout <= 0 {
		cfg.HandshakeTimeout = defaultGrpcHandshakeTimeout
	}
	if cfg.IdleTimeout <= 0 {
		cfg.IdleTimeout = defaultGrpcIdleTimeout
	}
	if cfg.CrashWindow <= 0 {
		cfg.CrashWindow = defaultCrashWindow
	}
	if cfg.CrashTripThreshold <= 0 {
		cfg.CrashTripThreshold = defaultCrashTripThreshold
	}
	if cfg.SocketDir == "" {
		cfg.SocketDir = os.TempDir()
	}

	lcCtx, lcCancel := context.WithCancel(context.Background())
	s := &GrpcSupervisor{
		cfg:             cfg,
		callback:        callback,
		lifecycleCtx:    lcCtx,
		lifecycleCancel: lcCancel,
		proxyMgr:        cfg.NetworkProxy,
		procs:           make(map[string]*managedGrpcProcess),
		stopReaper:      make(chan struct{}),
	}
	go s.reapIdleLoop()
	return s
}

// SetNetworkProxy 注入或更新外部 gRPC 插件子进程使用的全链路网络代理中枢（design/0089 §4.1）。
// 仅具备 network:* 授权的插件可按 ScopeApp 获得代理/桥接环境，零网络权限插件强制剥离代理变量。
func (s *GrpcSupervisor) SetNetworkProxy(mgr *netproxy.Manager) {
	if s == nil {
		return
	}
	s.proxyMu.Lock()
	s.proxyMgr = mgr
	s.proxyMu.Unlock()
}

func (s *GrpcSupervisor) currentNetworkProxy() *netproxy.Manager {
	if s == nil {
		return nil
	}
	s.proxyMu.RLock()
	mgr := s.proxyMgr
	s.proxyMu.RUnlock()
	return mgr
}

// IsTripped 报告指定作用域下的插件当前是否因频繁崩溃而处于熔断禁用状态及原因。
func (s *GrpcSupervisor) IsTripped(workspaceRoot, pluginID string) (bool, string) {
	s.mu.Lock()
	p := s.procs[procKey(workspaceRoot, pluginID)]
	s.mu.Unlock()
	if p == nil {
		return false, ""
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.tripped, p.trippedCause
}

// ResetCircuit 清除指定插件的崩溃熔断状态与历史崩溃计数（例如用户手动重新启用插件时调用）。
func (s *GrpcSupervisor) ResetCircuit(workspaceRoot, pluginID string) {
	s.mu.Lock()
	p := s.procs[procKey(workspaceRoot, pluginID)]
	s.mu.Unlock()
	if p == nil {
		return
	}
	p.mu.Lock()
	p.tripped = false
	p.trippedCause = ""
	p.crashTimes = nil
	p.mu.Unlock()
}

// EnsureClient 返回指定插件已连接的 [pluginv1.VerdorPluginServiceClient]；
// 若子进程尚未启动或入口/授权修订号发生变更，则以绑定监督器生命周期的独立单飞协程拉起并完成握手，
// 调用方短超时（如 1500ms 激活评估）仅退出等待而绝不误杀启动中子进程或计入崩溃熔断（design/0102）。
func (s *GrpcSupervisor) EnsureClient(
	ctx context.Context,
	auth *PluginSessionAuth,
	entrypoint string,
) (pluginv1.VerdorPluginServiceClient, *pluginv1.HandshakeResponse, error) {
	if auth == nil || auth.Manifest == nil {
		return nil, nil, errors.New("grpc plugin auth is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if s.lifecycleCtx.Err() != nil {
		return nil, nil, errors.New("grpc supervisor closed")
	}
	key := procKey(auth.WorkspaceRoot, auth.PluginID)

	s.mu.Lock()
	p, exists := s.procs[key]
	if !exists {
		p = &managedGrpcProcess{
			key:           key,
			pluginID:      auth.PluginID,
			workspaceRoot: auth.WorkspaceRoot,
		}
		s.procs[key] = p
	}
	s.mu.Unlock()

	for {
		p.mu.Lock()
		if s.lifecycleCtx.Err() != nil {
			p.mu.Unlock()
			return nil, nil, errors.New("grpc supervisor closed")
		}
		if p.tripped {
			cause := p.trippedCause
			p.mu.Unlock()
			return nil, nil, fmt.Errorf("plugin %q disabled by crash circuit breaker: %s", auth.PluginID, cause)
		}

		if p.running && p.client != nil && p.entrypoint == entrypoint {
			revMatch := p.auth != nil && p.auth.Scope.GrantRevision == auth.Scope.GrantRevision
			if revMatch {
				if s.callback != nil && p.token != "" {
					s.callback.UpdateTokenScope(p.token, auth.Scope)
				}
				p.auth = auth
				p.lastUsed = time.Now()
				client, hs := p.client, p.handshake
				p.mu.Unlock()
				return client, hs, nil
			}
		}

		if p.starting != nil {
			flight := p.starting
			sameTarget := flight.entrypoint == entrypoint && flight.grantRev == auth.Scope.GrantRevision
			if !sameTarget {
				flight.cancel()
			}
			p.mu.Unlock()

			select {
			case <-flight.done:
				if sameTarget && flight.err != nil {
					return nil, nil, flight.err
				}
				continue
			case <-ctx.Done():
				return nil, nil, ctx.Err()
			}
		}

		flight := s.startSingleFlightLocked(p, auth, entrypoint)
		p.mu.Unlock()

		select {
		case <-flight.done:
			if flight.err != nil {
				return nil, nil, flight.err
			}
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		}
	}
}

// GetArtifactTypeGuidance 以受控超时调用 gRPC 插件的 `GetArtifactTypeGuidance` 回调（继承 60s/3 次崩溃熔断保护）。
func (s *GrpcSupervisor) GetArtifactTypeGuidance(
	ctx context.Context,
	auth *PluginSessionAuth,
	entrypoint string,
	req *pluginv1.GetArtifactTypeGuidanceRequest,
) (*pluginv1.GetArtifactTypeGuidanceResponse, error) {
	callCtx, cancel := withBoundedTimeout(ctx, defaultArtifactGuidanceTimeout)
	defer cancel()
	client, _, err := s.EnsureClient(callCtx, auth, entrypoint)
	if err != nil {
		return nil, err
	}
	return client.GetArtifactTypeGuidance(callCtx, req)
}

// ValidateArtifact 以受控超时调用 gRPC 插件的 `ValidateArtifact` 回调（继承 60s/3 次崩溃熔断保护）。
func (s *GrpcSupervisor) ValidateArtifact(
	ctx context.Context,
	auth *PluginSessionAuth,
	entrypoint string,
	req *pluginv1.ValidateArtifactRequest,
) (*pluginv1.ValidateArtifactResponse, error) {
	callCtx, cancel := withBoundedTimeout(ctx, defaultArtifactValidateTimeout)
	defer cancel()
	client, _, err := s.EnsureClient(callCtx, auth, entrypoint)
	if err != nil {
		return nil, err
	}
	return client.ValidateArtifact(callCtx, req)
}

// DiffArtifact 以受控超时调用 gRPC 插件的 `DiffArtifact` 回调（继承 60s/3 次崩溃熔断保护）。
func (s *GrpcSupervisor) DiffArtifact(
	ctx context.Context,
	auth *PluginSessionAuth,
	entrypoint string,
	req *pluginv1.DiffArtifactRequest,
) (*pluginv1.DiffArtifactResponse, error) {
	callCtx, cancel := withBoundedTimeout(ctx, defaultArtifactDiffTimeout)
	defer cancel()
	client, _, err := s.EnsureClient(callCtx, auth, entrypoint)
	if err != nil {
		return nil, err
	}
	return client.DiffArtifact(callCtx, req)
}

// MigrateArtifact 以受控超时调用 gRPC 插件的 `MigrateArtifact` 回调（继承 60s/3 次崩溃熔断保护）。
func (s *GrpcSupervisor) MigrateArtifact(
	ctx context.Context,
	auth *PluginSessionAuth,
	entrypoint string,
	req *pluginv1.MigrateArtifactRequest,
) (*pluginv1.MigrateArtifactResponse, error) {
	callCtx, cancel := withBoundedTimeout(ctx, defaultArtifactMigrateTimeout)
	defer cancel()
	client, _, err := s.EnsureClient(callCtx, auth, entrypoint)
	if err != nil {
		return nil, err
	}
	return client.MigrateArtifact(callCtx, req)
}

// ExportArtifact 以受控超时调用 gRPC 插件的 `ExportArtifact` 回调（继承 60s/3 次崩溃熔断保护）。
func (s *GrpcSupervisor) ExportArtifact(
	ctx context.Context,
	auth *PluginSessionAuth,
	entrypoint string,
	req *pluginv1.ExportArtifactRequest,
) (*pluginv1.ExportArtifactResponse, error) {
	callCtx, cancel := withBoundedTimeout(ctx, defaultArtifactExportTimeout)
	defer cancel()
	client, _, err := s.EnsureClient(callCtx, auth, entrypoint)
	if err != nil {
		return nil, err
	}
	return client.ExportArtifact(callCtx, req)
}

// QueryData 以受控超时调用 gRPC 插件的 `QueryData` 切片数据回调（design/0078 v2）。
func (s *GrpcSupervisor) QueryData(
	ctx context.Context,
	auth *PluginSessionAuth,
	entrypoint string,
	req *pluginv1.QueryDataRequest,
) (*pluginv1.QueryDataResponse, error) {
	callCtx, cancel := withBoundedTimeout(ctx, dataQueryTimeout)
	defer cancel()
	client, _, err := s.EnsureClient(callCtx, auth, entrypoint)
	if err != nil {
		return nil, err
	}
	return client.QueryData(callCtx, req)
}

// TrackBoardStatus 以受控超时调用 gRPC 插件的 `TrackBoardStatus` 会话级看板状态登记回调（design/0078 v2）。
func (s *GrpcSupervisor) TrackBoardStatus(
	ctx context.Context,
	auth *PluginSessionAuth,
	entrypoint string,
	req *pluginv1.TrackBoardStatusRequest,
) (*pluginv1.TrackBoardStatusResponse, error) {
	callCtx, cancel := withBoundedTimeout(ctx, boardStatusTimeout)
	defer cancel()
	client, _, err := s.EnsureClient(callCtx, auth, entrypoint)
	if err != nil {
		return nil, err
	}
	return client.TrackBoardStatus(callCtx, req)
}

// UntrackBoardStatus 以受控超时调用 gRPC 插件的 `UntrackBoardStatus` 会话级看板状态移除回调（design/0078 v2）。
func (s *GrpcSupervisor) UntrackBoardStatus(
	ctx context.Context,
	auth *PluginSessionAuth,
	entrypoint string,
	req *pluginv1.UntrackBoardStatusRequest,
) (*pluginv1.UntrackBoardStatusResponse, error) {
	callCtx, cancel := withBoundedTimeout(ctx, boardStatusTimeout)
	defer cancel()
	client, _, err := s.EnsureClient(callCtx, auth, entrypoint)
	if err != nil {
		return nil, err
	}
	return client.UntrackBoardStatus(callCtx, req)
}

// LiveProcessCount 返回当前处于存活状态的外部 gRPC 插件子进程数量（只读轻量统计，design/0101）。
func (s *GrpcSupervisor) LiveProcessCount() int {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	procs := make([]*managedGrpcProcess, 0, len(s.procs))
	for _, p := range s.procs {
		if p != nil {
			procs = append(procs, p)
		}
	}
	s.mu.Unlock()

	count := 0
	for _, p := range procs {
		p.mu.Lock()
		if p.running && p.cmd != nil && p.cmd.Process != nil && p.cmd.Process.Pid > 0 {
			count++
		}
		p.mu.Unlock()
	}
	return count
}

// SnapshotExternalProcesses 无锁外溢地返回全部存活外部 gRPC 插件子进程的只读 PID 与标签摘要（design/0101）。
func (s *GrpcSupervisor) SnapshotExternalProcesses() []contracts.ExternalManagedProcessInfo {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	procs := make([]*managedGrpcProcess, 0, len(s.procs))
	for _, p := range s.procs {
		if p != nil {
			procs = append(procs, p)
		}
	}
	s.mu.Unlock()

	out := make([]contracts.ExternalManagedProcessInfo, 0, len(procs))
	for _, p := range procs {
		p.mu.Lock()
		if p.running && p.cmd != nil && p.cmd.Process != nil && p.cmd.Process.Pid > 0 {
			label := p.pluginID
			if p.manifest != nil && strings.TrimSpace(p.manifest.DisplayName) != "" {
				label = strings.TrimSpace(p.manifest.DisplayName)
			}
			var startedMs int64
			if !p.startedAt.IsZero() {
				startedMs = p.startedAt.UnixMilli()
			}
			out = append(out, contracts.ExternalManagedProcessInfo{
				PID:           p.cmd.Process.Pid,
				PGID:          0,
				Category:      corev1.ManagedProcessCategory_MANAGED_PROCESS_CATEGORY_PLUGIN,
				Label:         label,
				ProviderID:    p.pluginID,
				StartedUnixMs: startedMs,
				StateLabel:    "运行中",
			})
		}
		p.mu.Unlock()
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].ProviderID != out[j].ProviderID {
			return out[i].ProviderID < out[j].ProviderID
		}
		return out[i].PID < out[j].PID
	})
	return out
}

// StopPlugin 优雅停止单个正在运行的插件子进程并吊销其回调令牌；未运行时静默返回。
func (s *GrpcSupervisor) StopPlugin(workspaceRoot, pluginID string) {
	s.mu.Lock()
	p := s.procs[procKey(workspaceRoot, pluginID)]
	s.mu.Unlock()
	if p == nil {
		return
	}
	p.mu.Lock()
	s.stopProcessLocked(p)
	p.mu.Unlock()
}

// Close 停止后台空闲回收协程，取消在途冷启动握手，并优雅关闭所有受管的外部 gRPC 插件子进程。
func (s *GrpcSupervisor) Close() error {
	s.stopOnce.Do(func() {
		if s.lifecycleCancel != nil {
			s.lifecycleCancel()
		}
		close(s.stopReaper)
	})
	s.mu.Lock()
	all := make([]*managedGrpcProcess, 0, len(s.procs))
	for _, p := range s.procs {
		all = append(all, p)
	}
	s.mu.Unlock()

	for _, p := range all {
		p.mu.Lock()
		s.stopProcessLocked(p)
		p.mu.Unlock()
	}
	s.startWG.Wait()
	return nil
}

// ==============================
// 私有熔断阈值、空闲回收与计数辅助
// ==============================

// gRPC 插件子进程握手、空闲回收、崩溃熔断与 artifact.type@v1 调用超时默认参数。
const (
	defaultGrpcHandshakeTimeout    = 10 * time.Second // 进程启动到完成 Handshake RPC 的默认超时
	defaultGrpcIdleTimeout         = 10 * time.Minute // 非 KeepAlive 子进程的默认空闲回收时长
	defaultCrashWindow             = 60 * time.Second // 崩溃计数滑动窗口默认时长
	defaultCrashTripThreshold      = 3                // 滑动窗口内触发熔断的默认崩溃次数
	defaultArtifactGuidanceTimeout = 5 * time.Second  // artifact.type@v1 写作规范渐进披露调用超时上限
	defaultArtifactValidateTimeout = 10 * time.Second // artifact.type@v1 内容校验调用超时上限
	defaultArtifactDiffTimeout     = 15 * time.Second // artifact.type@v1 语义差异计算调用超时上限
	defaultArtifactMigrateTimeout  = 20 * time.Second // artifact.type@v1 逐级格式迁移调用超时上限
	defaultArtifactExportTimeout   = 30 * time.Second // artifact.type@v1 导出转换调用超时上限
)

func withBoundedTimeout(ctx context.Context, maxTimeout time.Duration) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	if dl, ok := ctx.Deadline(); ok && time.Until(dl) <= maxTimeout {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, maxTimeout)
}

func procKey(workspaceRoot, pluginID string) string {
	return strings.TrimSpace(workspaceRoot) + "\x00" + strings.TrimSpace(pluginID)
}

func (s *GrpcSupervisor) recordCrashLocked(p *managedGrpcProcess, reason string) {
	now := time.Now()
	cutoff := now.Add(-s.cfg.CrashWindow)
	kept := p.crashTimes[:0]
	for _, ts := range p.crashTimes {
		if ts.After(cutoff) {
			kept = append(kept, ts)
		}
	}
	kept = append(kept, now)
	p.crashTimes = kept
	if len(p.crashTimes) >= s.cfg.CrashTripThreshold {
		p.tripped = true
		p.trippedCause = fmt.Sprintf("%d crashes within %s (last: %s)", len(p.crashTimes), s.cfg.CrashWindow, reason)
	}
}

func (s *GrpcSupervisor) reapIdleLoop() {
	interval := s.cfg.IdleTimeout / 4
	if interval < 50*time.Millisecond {
		interval = 50 * time.Millisecond
	}
	if interval > 30*time.Second {
		interval = 30 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-s.stopReaper:
			return
		case <-ticker.C:
			s.reapIdleOnce()
		}
	}
}

func (s *GrpcSupervisor) reapIdleOnce() {
	s.mu.Lock()
	procs := make([]*managedGrpcProcess, 0, len(s.procs))
	for _, p := range s.procs {
		procs = append(procs, p)
	}
	s.mu.Unlock()

	now := time.Now()
	for _, p := range procs {
		p.mu.Lock()
		if p.running && p.manifest != nil && !p.manifest.Runtime.KeepAlive {
			if now.Sub(p.lastUsed) >= s.cfg.IdleTimeout {
				s.stopProcessLocked(p)
			}
		}
		p.mu.Unlock()
	}
}

func (s *GrpcSupervisor) revokeToken(tok string) {
	if s.callback != nil && tok != "" {
		s.callback.RevokeToken(tok)
	}
}
