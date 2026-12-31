package external

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 导出隔离指纹桶键定义
// ==============================

// ACPBucketKey 精确刻画一个可共享 ACP 子进程的逻辑助手标识、可执行文件版本、隔离域、权限边界与运行环境指纹。
// 仅当全部进程级不可热变属性完全一致时，多个逻辑会话才允许复用同一底层共享进程。
type ACPBucketKey struct {
	HarnessKind           corev1.HarnessKind // 目标执行引擎类型枚举
	ProviderID            string             // 逻辑助手唯一标识（防止不同 ACP 代理共用 node/npx 时跨桶串连）
	AccountID             string             // 规范账号 ID（design/0068，防止同引擎多账号共享同一底层 ACP 进程）
	BinaryPath            string             // 规范化后的绝对可执行文件路径
	BinaryModTimeUnixNano int64              // 可执行文件修改时间戳（纳秒），防版本升级错配
	BinarySize            int64              // 可执行文件字节大小，防版本升级错配
	IsolationMode         string             // 归一化隔离模式（"verdor_managed" 或 "passthrough"）
	ProfileDir            string             // 隔离配置目录路径（如 agy-clean；passthrough 为空）
	AutoApprove           bool               // 是否启用 YOLO 全自动免审批（--dangerously-skip-permissions）
	Sandbox               bool               // 是否启用进程级 --sandbox 开关
	Agent                 string             // 自定义 --agent 入口名称
	EnableElicitation     bool               // 是否在 ACP initialize 握手时声明 Elicitation 能力（默认 false，隔离不同能力桶）
	EnableTerminalHost    bool               // 是否在 ACP initialize 握手时声明客户端终端代管能力（terminal/*，开关不同严禁混桶）
	WorkspaceScope        string             // 可选的项目/工作区隔离域（如 Antigravity 按 project:<id> 或 ws:<abs_path> 分桶，防全局 Active Workspaces 跨项目串扰）
	ArgsFingerprint       string             // 剔除 --add-dir/-add-dir 与 --log-file 及其值后的规范启动参数签名
	EnvHash               string             // 排序后的进程环境变量 SHA-256 十六进制摘要
}

// Hash 返回当前 [ACPBucketKey] 的确定性 SHA-256 十六进制摘要，用于日志诊断与会话池元数据标识。
func (k ACPBucketKey) Hash() string {
	h := sha256.New()
	writeField := func(v string) {
		_, _ = h.Write([]byte(v))
		_, _ = h.Write([]byte{0})
	}
	writeField(fmt.Sprintf("%d", int32(k.HarnessKind)))
	writeField(k.ProviderID)
	writeField(contracts.NormalizeAccountID(k.AccountID))
	writeField(k.BinaryPath)
	writeField(fmt.Sprintf("%d", k.BinaryModTimeUnixNano))
	writeField(fmt.Sprintf("%d", k.BinarySize))
	writeField(k.IsolationMode)
	writeField(k.ProfileDir)
	writeField(fmt.Sprintf("%t", k.AutoApprove))
	writeField(fmt.Sprintf("%t", k.Sandbox))
	writeField(k.Agent)
	writeField(fmt.Sprintf("%t", k.EnableElicitation))
	writeField(fmt.Sprintf("%t", k.EnableTerminalHost))
	writeField(k.WorkspaceScope)
	writeField(k.ArgsFingerprint)
	writeField(k.EnvHash)
	return hex.EncodeToString(h.Sum(nil))
}

// ==============================
// 私有连接池结构、探针常量与门禁辅助
// ==============================

const (
	defaultHTTPMCPProbePollInterval     = 10 * time.Millisecond  // 通用 HTTP MCP 实测回连探针轮询间隔
	defaultHTTPMCPProbeWaitTimeout      = 350 * time.Millisecond // 通用 HTTP MCP 实测回连探针最大短等时长
	defaultDrainedConnCloseTimeout      = 3 * time.Second        // 已排空 draining 连接异步收尾关闭超时
	defaultACPPoolMaxCumulativeSessions = 24                     // 单共享连接累计创建/预热会话上限，触及后平稳轮转防外部进程慢泄漏
	defaultACPPoolMaxConnAge            = 30 * time.Minute       // 单共享连接接纳新会话的最大生命周期，超期后滚动切至新进程
	defaultACPPoolSoftMaxFDs            = 2048                   // 单共享连接软 FD 水位，触及后标记退场并阻止新会话继续合乘
	isolatedTempCloneScopePrefix        = "isolated_temp_clone:" // 含 temp_clone 挂载的虚拟项目独立隔离快收桶作用域前缀（design/0105）
	defaultIsolatedTempCloneIdleTTL     = 15 * time.Second       // 独立 temp_clone 隔离桶空闲快速回收阈值（design/0105）
)

type binaryProbeKey struct {
	path    string
	modTime int64
	size    int64
}

func (k ACPBucketKey) binaryProbeKey() binaryProbeKey {
	return binaryProbeKey{
		path:    k.BinaryPath,
		modTime: k.BinaryModTimeUnixNano,
		size:    k.BinarySize,
	}
}

type acpBucketKeyInput struct {
	Kind               corev1.HarnessKind
	ProviderID         string
	AccountID          string
	BinaryPath         string
	IsolationMode      string
	ProfileDir         string
	AutoApprove        bool
	Sandbox            bool
	Agent              string
	EnableElicitation  bool
	EnableTerminalHost bool
	WorkspaceScope     string
	Args               []string
	Env                []string
}

// resolveWorkspaceBucketScope 为存在进程级全局 Workspace 状态的 ACP 代理（如 agy acp）生成稳定的项目/工作区隔离桶标识：
//   - 虚拟项目会话统一按 "project:<ProjectID>" 归桶，同项目下的主会话与所有 SubSession 共享同一进程；
//   - 非项目单仓会话按规范化绝对路径 "ws:<WorkspaceRoot>"（缺失时回退 EffectiveCWD）归桶，跨项目彻底物理隔离。
func resolveWorkspaceBucketScope(projectID, workspaceRoot, effectiveCWD string) string {
	if pid := strings.TrimSpace(projectID); pid != "" {
		return "project:" + pid
	}
	dir := strings.TrimSpace(workspaceRoot)
	if dir == "" {
		dir = strings.TrimSpace(effectiveCWD)
	}
	if dir == "" {
		return ""
	}
	cleaned := filepath.Clean(dir)
	if abs, err := filepath.Abs(cleaned); err == nil {
		cleaned = abs
	}
	if resolved, err := filepath.EvalSymlinks(cleaned); err == nil && resolved != "" {
		cleaned = filepath.Clean(resolved)
	}
	return "ws:" + cleaned
}

func isIsolatedTempCloneScope(workspaceScope string) bool {
	return strings.HasPrefix(strings.TrimSpace(workspaceScope), isolatedTempCloneScopePrefix)
}

// resolveAntigravityWorkspaceScope 解析 Antigravity ACP 复用池的工作区隔离作用域（design/0105）：
//   - 当 hasTempCloneMount 为 true 时，强制路由至独立快收桶：
//     虚拟项目会话返回 "isolated_temp_clone:<projectID>"，非项目会话回退
//     "isolated_temp_clone:" + resolveWorkspaceBucketScope("", workspaceRoot, effectiveCWD)；
//   - 当 hasTempCloneMount 为 false 时，完全保持 [resolveWorkspaceBucketScope] 既有行为。
func resolveAntigravityWorkspaceScope(projectID, workspaceRoot, effectiveCWD string, hasTempCloneMount bool) string {
	if !hasTempCloneMount {
		return resolveWorkspaceBucketScope(projectID, workspaceRoot, effectiveCWD)
	}
	if pid := strings.TrimSpace(projectID); pid != "" {
		return isolatedTempCloneScopePrefix + pid
	}
	return isolatedTempCloneScopePrefix + resolveWorkspaceBucketScope("", workspaceRoot, effectiveCWD)
}

// effectiveBucketIdleTTL 计算指定桶键本次空闲淘汰的有效 TTL：
// 对带 [isolatedTempCloneScopePrefix] 前缀的隔离桶，当调用方传入的 idleTTL 超过
// [defaultIsolatedTempCloneIdleTTL]（15 秒）时按 15 秒执行快速回收，防止隔离进程长期滞留内存（design/0105）。
func effectiveBucketIdleTTL(key ACPBucketKey, idleTTL time.Duration) time.Duration {
	if idleTTL <= 0 {
		return 0
	}
	if isIsolatedTempCloneScope(key.WorkspaceScope) && idleTTL > defaultIsolatedTempCloneIdleTTL {
		return defaultIsolatedTempCloneIdleTTL
	}
	return idleTTL
}

func buildACPBucketKey(in acpBucketKeyInput) ACPBucketKey {
	absBin, modTime, size := resolveBinaryFingerprint(in.BinaryPath)
	profileDir := strings.TrimSpace(in.ProfileDir)
	if profileDir != "" {
		if abs, err := filepath.Abs(profileDir); err == nil {
			profileDir = abs
		} else {
			profileDir = filepath.Clean(profileDir)
		}
	}
	return ACPBucketKey{
		HarnessKind:           in.Kind,
		ProviderID:            contracts.ResolveEffectiveProviderID(in.ProviderID, in.Kind),
		AccountID:             contracts.NormalizeAccountID(in.AccountID),
		BinaryPath:            absBin,
		BinaryModTimeUnixNano: modTime,
		BinarySize:            size,
		IsolationMode:         strings.TrimSpace(in.IsolationMode),
		ProfileDir:            profileDir,
		AutoApprove:           in.AutoApprove,
		Sandbox:               in.Sandbox,
		Agent:                 strings.TrimSpace(in.Agent),
		EnableElicitation:     in.EnableElicitation,
		EnableTerminalHost:    in.EnableTerminalHost,
		WorkspaceScope:        strings.TrimSpace(in.WorkspaceScope),
		ArgsFingerprint:       fingerprintACPArgs(in.Args),
		EnvHash:               hashProcessEnv(in.Env),
	}
}

func resolveBinaryFingerprint(binPath string) (absPath string, modTime int64, size int64) {
	trimmed := strings.TrimSpace(binPath)
	if trimmed == "" {
		return "", 0, 0
	}
	resolved := trimmed
	if abs, err := filepath.Abs(trimmed); err == nil {
		resolved = abs
	}
	if realPath, err := filepath.EvalSymlinks(resolved); err == nil && realPath != "" {
		resolved = realPath
	}
	if st, err := os.Stat(resolved); err == nil {
		modTime = st.ModTime().UnixNano()
		size = st.Size()
	}
	return filepath.Clean(resolved), modTime, size
}

// stripSessionSpecificArgs 剔除进程参数中与单会话绑定的 --add-dir / -add-dir 与 --log-file / -log-file（及其参数值）。
func stripSessionSpecificArgs(args []string) []string {
	if len(args) == 0 {
		return nil
	}
	out := make([]string, 0, len(args))
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--add-dir" || arg == "-add-dir" || arg == "--log-file" || arg == "-log-file" {
			if i+1 < len(args) {
				i++
			}
			continue
		}
		if strings.HasPrefix(arg, "--add-dir=") ||
			strings.HasPrefix(arg, "-add-dir=") ||
			strings.HasPrefix(arg, "--log-file=") ||
			strings.HasPrefix(arg, "-log-file=") {
			continue
		}
		out = append(out, arg)
	}
	return out
}

func fingerprintACPArgs(args []string) string {
	cleaned := stripSessionSpecificArgs(args)
	if len(cleaned) == 0 {
		return "[]"
	}
	encoded, err := json.Marshal(cleaned)
	if err != nil {
		return strings.Join(cleaned, "\x00")
	}
	return string(encoded)
}

func hashProcessEnv(env []string) string {
	effective := env
	if len(effective) == 0 {
		effective = os.Environ()
	}
	sorted := make([]string, len(effective))
	copy(sorted, effective)
	sort.Strings(sorted)
	h := sha256.New()
	for _, entry := range sorted {
		_, _ = h.Write([]byte(entry))
		_, _ = h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))
}

func hasCLIAddDirFlag(args []string) bool {
	for _, arg := range args {
		if arg == "--add-dir" || arg == "-add-dir" ||
			strings.HasPrefix(arg, "--add-dir=") || strings.HasPrefix(arg, "-add-dir=") {
			return true
		}
	}
	return false
}

func hasProcessPerSessionFlag(args []string, cfg *contracts.HarnessConfigEntry, opts map[string]string) bool {
	for _, arg := range args {
		trimmed := strings.TrimSpace(arg)
		if trimmed == "--process-per-session" || trimmed == "-process-per-session" {
			return true
		}
		if val, ok := strings.CutPrefix(trimmed, "--process-per-session="); ok && isTruthyOption(val) {
			return true
		}
		if val, ok := strings.CutPrefix(trimmed, "-process-per-session="); ok && isTruthyOption(val) {
			return true
		}
	}
	if isTruthyOption(utility.FirstNonBlank(
		optionValue(opts, "process_per_session"),
		configOption(cfg, "process_per_session"),
	)) {
		return true
	}
	if isTruthyOption(utility.FirstNonBlank(
		optionValue(opts, "force_dedicated_process"),
		configOption(cfg, "force_dedicated_process"),
	)) {
		return true
	}
	return false
}

func resolveHarnessPoolConfig(ctx context.Context, deps harness.DriverDeps) contracts.ResolvedHarnessPoolConfig {
	if deps.Config == nil {
		return contracts.ResolveHarnessPoolConfig(nil)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	settings, err := deps.Config.Settings(ctx)
	if err != nil || settings == nil {
		return contracts.ResolveHarnessPoolConfig(nil)
	}
	return contracts.ResolveHarnessPoolConfig(settings.HarnessPool)
}

func waitForHTTPMCPTokenSeen(ctx context.Context, spec *contracts.MCPBridgeSpec, abortCh <-chan struct{}) (bool, error) {
	if spec == nil {
		return false, nil
	}
	if spec.HasSeenToken() {
		return true, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ticker := time.NewTicker(defaultHTTPMCPProbePollInterval)
	defer ticker.Stop()
	timer := time.NewTimer(defaultHTTPMCPProbeWaitTimeout)
	defer timer.Stop()

	for {
		select {
		case <-ticker.C:
			if spec.HasSeenToken() {
				return true, nil
			}
		case <-timer.C:
			return spec.HasSeenToken(), nil
		case <-abortCh:
			return spec.HasSeenToken(), nil
		case <-ctx.Done():
			if spec.HasSeenToken() {
				return true, nil
			}
			return false, ctx.Err()
		}
	}
}

// ==============================
// 私有按隔离指纹桶 ACP 连接池实现
// ==============================

type acpPoolAcquireRequest struct {
	Key                   ACPBucketKey       // 隔离指纹桶键
	LaunchCfg             ACPLaunchConfig    // 共享池候选启动配置（严禁含进程级 --add-dir）
	DedicatedLaunchCfg    ACPLaunchConfig    // 回退至 1:1 独占进程时使用的启动配置（可按需保留 --add-dir）
	MaxSessionsPerProcess int                // 单个共享进程最大逻辑会话并发上限
	Deps                  harness.DriverDeps // 共享运行期基础设施依赖
}

type bucketLaunchCall struct {
	done        chan struct{}
	err         error
	invalidated bool
}

type acpMuxBucket struct {
	conns     []*acpMuxConnection
	launching *bucketLaunchCall
}

// acpMuxPool 管理驱动实例私有的按 [ACPBucketKey] 分桶的 ACP 共享连接集合，
// 执行四项入池门禁、通用 HTTP MCP 实测回连探针缓存与空置连接回收。
type acpMuxPool struct {
	mu                    sync.RWMutex
	closed                bool
	poolCtx               context.Context
	poolCancel            context.CancelFunc
	inflightWG            sync.WaitGroup
	buckets               map[ACPBucketKey]*acpMuxBucket
	drainingConns         map[*acpMuxConnection]struct{}
	closingConns          map[*acpMuxConnection]struct{}
	httpMCPProbeCache     map[binaryProbeKey]bool
	maxCumulativeSessions int
	maxConnAge            time.Duration
	softMaxFDs            int
}

func newACPMuxPool() *acpMuxPool {
	poolCtx, poolCancel := context.WithCancel(context.Background())
	return &acpMuxPool{
		poolCtx:               poolCtx,
		poolCancel:            poolCancel,
		buckets:               make(map[ACPBucketKey]*acpMuxBucket),
		drainingConns:         make(map[*acpMuxConnection]struct{}),
		closingConns:          make(map[*acpMuxConnection]struct{}),
		httpMCPProbeCache:     make(map[binaryProbeKey]bool),
		maxCumulativeSessions: defaultACPPoolMaxCumulativeSessions,
		maxConnAge:            defaultACPPoolMaxConnAge,
		softMaxFDs:            defaultACPPoolSoftMaxFDs,
	}
}

func (p *acpMuxPool) enterInflight(ctx context.Context) (launchCtx context.Context, cleanup func(), ok bool) {
	p.mu.RLock()
	if p.closed {
		p.mu.RUnlock()
		return nil, nil, false
	}
	p.inflightWG.Add(1)
	poolCtx := p.poolCtx
	p.mu.RUnlock()

	if ctx == nil {
		ctx = context.Background()
	}
	derived, cancel := context.WithCancel(ctx)
	stopAfter := context.AfterFunc(poolCtx, cancel)
	return derived, func() {
		stopAfter()
		cancel()
		p.inflightWG.Done()
	}, true
}

func (p *acpMuxPool) openDedicated(ctx context.Context, req acpPoolAcquireRequest) (contracts.HarnessSession, error) {
	launchCtx, cleanup, ok := p.enterInflight(ctx)
	if !ok {
		return nil, fmt.Errorf("%w: ACP mux pool is closed", contracts.ErrPreconditionFailed)
	}
	defer cleanup()
	return OpenACPSession(launchCtx, req.DedicatedLaunchCfg, req.Deps)
}

// isHTTPMCPIncompatibilityError 判定首次探针中的建会错误是否可归因于对端拒绝 HTTP MCP 配置，
// 避免因当前会话 CWD 无效、权限错误或进程异常退出污染整个二进制的 HTTP MCP 阴性缓存。
func isHTTPMCPIncompatibilityError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, errACPMuxConnClosed) || errors.Is(err, errACPDuplicateSessionID) {
		return false
	}
	msg := strings.ToLower(err.Error())
	for _, nonMCP := range []string{
		"no such file or directory",
		"not a directory",
		"permission denied",
		"resolve absolute",
		"escapes allowed",
		"cwd",
		"working directory",
		"broken pipe",
		"eof",
	} {
		if strings.Contains(msg, nonMCP) {
			return false
		}
	}
	for _, mcpHint := range []string{
		"mcp",
		"http",
		"transport",
		"unsupported",
		"invalid params",
	} {
		if strings.Contains(msg, mcpHint) {
			return true
		}
	}
	return false
}

func (p *acpMuxPool) lookupHTTPMCPProbe(key binaryProbeKey) (supported bool, known bool) {
	p.mu.RLock()
	supported, known = p.httpMCPProbeCache[key]
	p.mu.RUnlock()
	return supported, known
}

func (p *acpMuxPool) setHTTPMCPProbe(key binaryProbeKey, supported bool) {
	p.mu.Lock()
	p.httpMCPProbeCache[key] = supported
	p.mu.Unlock()
}

func (p *acpMuxPool) isClosed() bool {
	p.mu.RLock()
	closed := p.closed
	p.mu.RUnlock()
	return closed
}

// AcquireSession 尝试按 req.Key 从共享连接池获取或拉起满足全部入池门禁的逻辑会话；
// 任一能力或 HTTP MCP 门禁不满足时无缝回退至 1:1 独占 [OpenACPSession]，绝不放行 stdio MCP 进入复用池。
func (p *acpMuxPool) AcquireSession(ctx context.Context, req acpPoolAcquireRequest) (contracts.HarnessSession, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if p.isClosed() {
		return nil, fmt.Errorf("%w: ACP mux pool is closed", contracts.ErrPreconditionFailed)
	}

	maxSessions := req.MaxSessionsPerProcess
	if maxSessions <= 0 {
		maxSessions = contracts.DefaultMaxSessionsPerACPProcess
	}

	spec := req.LaunchCfg.MCPBridge
	hasBridge := spec != nil && strings.TrimSpace(spec.EndpointURL) != ""
	requiresStdioOnly := spec != nil && strings.TrimSpace(spec.EndpointURL) == "" && strings.TrimSpace(spec.ShimCommand) != ""
	if requiresStdioOnly {
		return p.openDedicated(ctx, req)
	}

	probeKey := req.Key.binaryProbeKey()

	for attempt := 0; attempt < 4; attempt++ {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if p.isClosed() {
			return nil, fmt.Errorf("%w: ACP mux pool is closed", contracts.ErrPreconditionFailed)
		}

		// 若本二进制已命中阴性 HTTP MCP 缓存，直接走 1:1 独占进程 + stdio shim，避免无谓拉起池进程。
		if supported, known := p.lookupHTTPMCPProbe(probeKey); known && !supported {
			return p.openDedicated(ctx, req)
		}

		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			return nil, fmt.Errorf("%w: ACP mux pool is closed", contracts.ErrPreconditionFailed)
		}
		bucket := p.buckets[req.Key]
		if bucket == nil {
			bucket = &acpMuxBucket{}
			p.buckets[req.Key] = bucket
		}

		// 1. 优先复用同桶内负载最低且仍有空余槽位的健康活连接；
		// 无 MCPBridge 的普通建会仅允许复用已验证支持 HTTP MCP 的连接，绝不消费未验证热槽。
		requireVerified := !hasBridge
		conn, retired := p.reserveLowestLoadConnLocked(bucket, maxSessions, requireVerified)
		if conn != nil {
			p.mu.Unlock()
			p.closeRetiredConnsAsync(retired)
			sess, retry, fallback, err := p.openOnExistingConn(ctx, conn, req, hasBridge, probeKey)
			if err != nil {
				return nil, err
			}
			if fallback {
				return p.openDedicated(ctx, req)
			}
			if retry {
				continue
			}
			return sess, nil
		}
		if len(retired) > 0 {
			p.mu.Unlock()
			p.closeRetiredConnsAsync(retired)
			continue
		}

		// 若无 MCPBridge 且桶内已存在未验证热槽（已确认代理未显式声明 Http 能力且尚无阳性缓存），直接回退独占避免浪费二次握手。
		if !hasBridge && bucketHasUnverifiedConnLocked(bucket) {
			if supported, known := p.httpMCPProbeCache[probeKey]; !known || !supported {
				p.mu.Unlock()
				return p.openDedicated(ctx, req)
			}
		}

		// 2. 若同桶已有其他协程正在拉起新连接，释放池锁等待单飞收敛后再重新占位。
		if bucket.launching != nil {
			launch := bucket.launching
			p.mu.Unlock()
			select {
			case <-launch.done:
				if launch.err != nil {
					if errors.Is(launch.err, errACPMuxNotPoolable) {
						return p.openDedicated(ctx, req)
					}
					if !errors.Is(launch.err, context.Canceled) && !errors.Is(launch.err, context.DeadlineExceeded) {
						return nil, launch.err
					}
				}
				continue
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}

		// 3. 成为同桶单飞拉起者（锁外启动进程与握手）。
		launch := &bucketLaunchCall{done: make(chan struct{})}
		bucket.launching = launch
		p.mu.Unlock()

		sess, fallback, err := p.launchBucketConnAndOpen(ctx, bucket, launch, req, maxSessions, hasBridge, probeKey)
		if err != nil {
			return nil, err
		}
		if fallback {
			return p.openDedicated(ctx, req)
		}
		return sess, nil
	}

	return p.openDedicated(ctx, req)
}

func (p *acpMuxPool) openOnExistingConn(
	ctx context.Context,
	conn *acpMuxConnection,
	req acpPoolAcquireRequest,
	hasBridge bool,
	probeKey binaryProbeKey,
) (sess contracts.HarnessSession, retry bool, fallback bool, err error) {
	if p.exceededSoftFDLimit(conn) {
		conn.releaseReservedSlot()
		p.evictFailedProbeConn(conn)
		return nil, true, false, nil
	}
	if !hasBridge {
		if !conn.isHTTPMCPVerified() {
			conn.releaseReservedSlot()
			return nil, false, true, nil
		}
		opened, openErr := conn.openSession(ctx, req.LaunchCfg, false)
		if openErr != nil {
			if errors.Is(openErr, errACPMuxConnClosed) {
				p.removeConnection(conn)
				return nil, true, false, nil
			}
			if errors.Is(openErr, errACPDuplicateSessionID) {
				return nil, false, true, nil
			}
			return nil, false, false, openErr
		}
		return opened, false, false, nil
	}

	if conn.isHTTPMCPVerified() {
		opened, openErr := conn.openSession(ctx, req.LaunchCfg, true)
		if openErr != nil {
			if errors.Is(openErr, errACPMuxConnClosed) {
				p.removeConnection(conn)
				return nil, true, false, nil
			}
			if errors.Is(openErr, errACPDuplicateSessionID) {
				return nil, false, true, nil
			}
			return nil, false, false, openErr
		}
		return opened, false, false, nil
	}

	// 该活连接由 Warmup 留存（尚未完成 HTTP MCP 实测校验），以无阻塞取消感知单飞协调首探。
	spec := req.LaunchCfg.MCPBridge
	isLeader, leadErr := conn.acquireHTTPProbeLeadership(ctx)
	if leadErr != nil {
		conn.releaseReservedSlot()
		if errors.Is(leadErr, errACPMuxConnClosed) {
			p.removeConnection(conn)
			return nil, true, false, nil
		}
		return nil, false, false, leadErr
	}

	if !isLeader {
		if conn.isHTTPMCPVerified() {
			opened, openErr := conn.openSession(ctx, req.LaunchCfg, true)
			if openErr != nil {
				if errors.Is(openErr, errACPMuxConnClosed) {
					p.removeConnection(conn)
					return nil, true, false, nil
				}
				if errors.Is(openErr, errACPDuplicateSessionID) {
					return nil, false, true, nil
				}
				return nil, false, false, openErr
			}
			return opened, false, false, nil
		}
		conn.releaseReservedSlot()
		if supported, known := p.lookupHTTPMCPProbe(probeKey); known && !supported {
			return nil, false, true, nil
		}
		return nil, true, false, nil
	}
	defer conn.finishHTTPProbeLeadership()

	if conn.isHTTPMCPVerified() {
		opened, openErr := conn.openSession(ctx, req.LaunchCfg, true)
		if openErr != nil {
			if errors.Is(openErr, errACPMuxConnClosed) {
				p.removeConnection(conn)
				return nil, true, false, nil
			}
			if errors.Is(openErr, errACPDuplicateSessionID) {
				return nil, false, true, nil
			}
			return nil, false, false, openErr
		}
		return opened, false, false, nil
	}

	if supported, known := p.lookupHTTPMCPProbe(probeKey); known {
		if supported {
			conn.setHTTPMCPVerified(true)
			opened, openErr := conn.openSession(ctx, req.LaunchCfg, true)
			if openErr != nil {
				if errors.Is(openErr, errACPMuxConnClosed) {
					p.removeConnection(conn)
					return nil, true, false, nil
				}
				if errors.Is(openErr, errACPDuplicateSessionID) {
					return nil, false, true, nil
				}
				return nil, false, false, openErr
			}
			return opened, false, false, nil
		}
		conn.releaseReservedSlot()
		p.evictFailedProbeConn(conn)
		return nil, false, true, nil
	}

	if spec == nil || spec.ObserveTokenSeen == nil {
		conn.releaseReservedSlot()
		return nil, false, true, nil
	}

	opened, openErr := conn.openSession(ctx, req.LaunchCfg, true)
	if openErr != nil {
		if ctx.Err() != nil {
			return nil, false, false, ctx.Err()
		}
		if errors.Is(openErr, errACPMuxConnClosed) {
			p.removeConnection(conn)
			return nil, true, false, nil
		}
		if errors.Is(openErr, errACPDuplicateSessionID) {
			return nil, false, true, nil
		}
		if isHTTPMCPIncompatibilityError(openErr) {
			p.setHTTPMCPProbe(probeKey, false)
			p.evictFailedProbeConn(conn)
			return nil, false, true, nil
		}
		return nil, false, false, openErr
	}

	seen, waitErr := waitForHTTPMCPTokenSeen(ctx, spec, conn.procWaitDone)
	if seen {
		p.setHTTPMCPProbe(probeKey, true)
		conn.setHTTPMCPVerified(true)
		return opened, false, false, nil
	}
	if waitErr != nil {
		_ = opened.Close(context.Background())
		return nil, false, false, waitErr
	}

	p.setHTTPMCPProbe(probeKey, false)
	_ = opened.Close(context.Background())
	p.evictFailedProbeConn(conn)
	return nil, false, true, nil
}

func (p *acpMuxPool) launchBucketConnAndOpen(
	ctx context.Context,
	bucket *acpMuxBucket,
	launch *bucketLaunchCall,
	req acpPoolAcquireRequest,
	maxSessions int,
	hasBridge bool,
	probeKey binaryProbeKey,
) (sess contracts.HarnessSession, fallback bool, err error) {
	launchFinished := false
	finishLaunch := func(publishConn *acpMuxConnection, launchErr error) (poolClosed bool) {
		if launchFinished {
			return p.isClosed()
		}
		launchFinished = true
		p.mu.Lock()
		launch.err = launchErr
		poolClosed = p.closed
		if publishConn != nil && !poolClosed {
			if launch.invalidated {
				publishConn.markDraining()
				p.drainingConns[publishConn] = struct{}{}
			} else {
				target := p.buckets[req.Key]
				if target == nil {
					target = &acpMuxBucket{}
					p.buckets[req.Key] = target
				}
				target.conns = append(target.conns, publishConn)
			}
		}
		if current := p.buckets[req.Key]; current == bucket && current.launching == launch {
			current.launching = nil
		}
		close(launch.done)
		p.mu.Unlock()
		return poolClosed
	}
	defer func() {
		if !launchFinished {
			finishLaunch(nil, errACPMuxConnClosed)
		}
	}()

	launchCtx, releaseInflight, ok := p.enterInflight(ctx)
	if !ok {
		closedErr := fmt.Errorf("%w: ACP mux pool is closed", contracts.ErrPreconditionFailed)
		finishLaunch(nil, closedErr)
		return nil, false, closedErr
	}
	defer releaseInflight()

	conn, initErr := newACPMuxConnection(
		launchCtx,
		req.Key,
		req.Key.Hash(),
		req.LaunchCfg,
		req.Deps,
		p.removeConnection,
		p.reapDrainedConn,
		p.markConnDraining,
	)
	if initErr != nil {
		finishLaunch(nil, initErr)
		return nil, false, initErr
	}

	// 门禁 2（生命周期闭环）：必须同时支持 session/close 与 session/load 或 session/resume。
	if !conn.meetsLifecycleGate() {
		finishLaunch(nil, errACPMuxNotPoolable)
		_ = conn.Close(context.Background())
		return nil, true, nil
	}

	// 门禁 3（面向全体 ACP 引擎的通用 HTTP MCP 实测回连门禁，未实证拒入复用池，禁 stdio 进复用池）。
	if !hasBridge {
		explicitHTTP := conn.initResp.AgentCapabilities.McpCapabilities.Http
		cachedSupported, cachedKnown := p.lookupHTTPMCPProbe(probeKey)
		if !explicitHTTP && !(cachedKnown && cachedSupported) {
			finishLaunch(nil, errACPMuxNotPoolable)
			_ = conn.Close(context.Background())
			return nil, true, nil
		}
		conn.setHTTPMCPVerified(true)
		if !conn.tryReserveSlot(maxSessions) {
			finishLaunch(nil, errACPMuxConnClosed)
			_ = conn.Close(context.Background())
			return nil, false, errACPMuxConnClosed
		}
		if poolClosed := finishLaunch(conn, nil); poolClosed {
			conn.releaseReservedSlot()
			_ = conn.Close(context.Background())
			return nil, false, fmt.Errorf("%w: ACP mux pool is closed", contracts.ErrPreconditionFailed)
		}
		opened, openErr := conn.openSession(launchCtx, req.LaunchCfg, false)
		if openErr != nil {
			if errors.Is(openErr, errACPDuplicateSessionID) {
				return nil, true, nil
			}
			return nil, false, openErr
		}
		return opened, false, nil
	}

	explicitHTTP := conn.initResp.AgentCapabilities.McpCapabilities.Http
	cachedSupported, cachedKnown := p.lookupHTTPMCPProbe(probeKey)

	if explicitHTTP || (cachedKnown && cachedSupported) {
		conn.setHTTPMCPVerified(true)
		if !conn.tryReserveSlot(maxSessions) {
			finishLaunch(nil, errACPMuxConnClosed)
			_ = conn.Close(context.Background())
			return nil, false, errACPMuxConnClosed
		}
		if poolClosed := finishLaunch(conn, nil); poolClosed {
			conn.releaseReservedSlot()
			_ = conn.Close(context.Background())
			return nil, false, fmt.Errorf("%w: ACP mux pool is closed", contracts.ErrPreconditionFailed)
		}
		opened, openErr := conn.openSession(launchCtx, req.LaunchCfg, true)
		if openErr != nil {
			if errors.Is(openErr, errACPDuplicateSessionID) {
				return nil, true, nil
			}
			return nil, false, openErr
		}
		return opened, false, nil
	}

	if cachedKnown && !cachedSupported {
		finishLaunch(nil, errACPMuxNotPoolable)
		_ = conn.Close(context.Background())
		return nil, true, nil
	}

	spec := req.LaunchCfg.MCPBridge
	if spec == nil || spec.ObserveTokenSeen == nil {
		finishLaunch(nil, errACPMuxNotPoolable)
		_ = conn.Close(context.Background())
		return nil, true, nil
	}

	// 尚无缓存且未显式声明 Http 能力：在对外公开入桶前，使用当前洁净连接做一次受控 HTTP MCP 实测回连探针。
	if !conn.tryReserveSlot(maxSessions) {
		finishLaunch(nil, errACPMuxConnClosed)
		_ = conn.Close(context.Background())
		return nil, false, errACPMuxConnClosed
	}
	opened, openErr := conn.openSession(launchCtx, req.LaunchCfg, true)
	if openErr != nil {
		if launchCtx.Err() != nil {
			finishLaunch(nil, launchCtx.Err())
			_ = conn.Close(context.Background())
			return nil, false, launchCtx.Err()
		}
		if isHTTPMCPIncompatibilityError(openErr) {
			p.setHTTPMCPProbe(probeKey, false)
			finishLaunch(nil, errACPMuxNotPoolable)
			_ = conn.Close(context.Background())
			return nil, true, nil
		}
		finishLaunch(nil, openErr)
		_ = conn.Close(context.Background())
		return nil, false, openErr
	}

	seen, waitErr := waitForHTTPMCPTokenSeen(launchCtx, spec, conn.procWaitDone)
	if seen {
		p.setHTTPMCPProbe(probeKey, true)
		conn.setHTTPMCPVerified(true)
		if poolClosed := finishLaunch(conn, nil); poolClosed {
			_ = opened.Close(context.Background())
			_ = conn.Close(context.Background())
			return nil, false, fmt.Errorf("%w: ACP mux pool is closed", contracts.ErrPreconditionFailed)
		}
		return opened, false, nil
	}
	if waitErr != nil {
		_ = opened.Close(context.Background())
		finishLaunch(nil, waitErr)
		_ = conn.Close(context.Background())
		return nil, false, waitErr
	}

	// 未观测到 HTTP MCP 回连：写入阴性缓存、清理探测会话与进程，无缝回退 1:1 stdio 独占模式。
	p.setHTTPMCPProbe(probeKey, false)
	_ = opened.Close(context.Background())
	finishLaunch(nil, errACPMuxNotPoolable)
	_ = conn.Close(context.Background())
	return nil, true, nil
}

// WarmupViaPool 优先借用同桶健康活连接向临时空目录执行一次轻量 session/new + session/close 取回实时 ConfigOptions；
// 若同桶尚无活连接且满足入池门禁，拉起洁净连接后留存为桶内热槽，加速后续首次真实建会。
func (p *acpMuxPool) WarmupViaPool(
	ctx context.Context,
	req acpPoolAcquireRequest,
	tmpDir string,
) (opts []*corev1.SessionConfigOption, caps *corev1.HarnessCapabilities, fallback bool, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if ctx.Err() != nil {
		return nil, nil, false, ctx.Err()
	}

	maxSessions := req.MaxSessionsPerProcess
	if maxSessions <= 0 {
		maxSessions = contracts.DefaultMaxSessionsPerACPProcess
	}

	probeKey := req.Key.binaryProbeKey()
	if supported, known := p.lookupHTTPMCPProbe(probeKey); known && !supported {
		return nil, nil, true, nil
	}

	for attempt := 0; attempt < 3; attempt++ {
		if ctx.Err() != nil {
			return nil, nil, false, ctx.Err()
		}

		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			return nil, nil, true, nil
		}
		bucket := p.buckets[req.Key]
		if bucket == nil {
			bucket = &acpMuxBucket{}
			p.buckets[req.Key] = bucket
		}

		// 1. 若同桶已有健康活连接（含未验证热槽），直接借道 ~5ms 探测（零新进程）。
		conn, retired := p.reserveLowestLoadConnLocked(bucket, maxSessions, false)
		if conn != nil {
			p.mu.Unlock()
			p.closeRetiredConnsAsync(retired)
			if p.exceededSoftFDLimit(conn) {
				conn.releaseReservedSlot()
				p.evictFailedProbeConn(conn)
				continue
			}
			cfgOpts, wErr := conn.warmupSessionConfigOptions(ctx, tmpDir, req.LaunchCfg.AutoApprovePermissions)
			if wErr != nil {
				if errors.Is(wErr, errACPMuxConnClosed) {
					p.removeConnection(conn)
					continue
				}
				return nil, nil, false, wErr
			}
			return cfgOpts, conn.observedCapabilities(req.LaunchCfg), false, nil
		}
		if len(retired) > 0 {
			p.mu.Unlock()
			p.closeRetiredConnsAsync(retired)
			continue
		}

		// 2. 等待同桶并发单飞拉起完成。
		if bucket.launching != nil {
			launch := bucket.launching
			p.mu.Unlock()
			select {
			case <-launch.done:
				if launch.err != nil {
					if errors.Is(launch.err, errACPMuxNotPoolable) {
						return nil, nil, true, nil
					}
					if !errors.Is(launch.err, context.Canceled) && !errors.Is(launch.err, context.DeadlineExceeded) {
						return nil, nil, false, launch.err
					}
				}
				continue
			case <-ctx.Done():
				return nil, nil, false, ctx.Err()
			}
		}

		// 3. 拉起新热槽连接并留存桶内。
		launch := &bucketLaunchCall{done: make(chan struct{})}
		bucket.launching = launch
		p.mu.Unlock()

		launchFinished := false
		finishWarmLaunch := func(publishConn *acpMuxConnection, launchErr error) bool {
			if launchFinished {
				return p.isClosed()
			}
			launchFinished = true
			p.mu.Lock()
			launch.err = launchErr
			poolClosed := p.closed
			if publishConn != nil && !poolClosed {
				if launch.invalidated {
					publishConn.markDraining()
					p.drainingConns[publishConn] = struct{}{}
				} else {
					target := p.buckets[req.Key]
					if target == nil {
						target = &acpMuxBucket{}
						p.buckets[req.Key] = target
					}
					target.conns = append(target.conns, publishConn)
				}
			}
			if current := p.buckets[req.Key]; current == bucket && current.launching == launch {
				current.launching = nil
			}
			close(launch.done)
			p.mu.Unlock()
			return poolClosed
		}

		launchCtx, releaseInflight, ok := p.enterInflight(ctx)
		if !ok {
			finishWarmLaunch(nil, errACPMuxConnClosed)
			return nil, nil, true, nil
		}

		conn, initErr := newACPMuxConnection(
			launchCtx,
			req.Key,
			req.Key.Hash(),
			req.LaunchCfg,
			req.Deps,
			p.removeConnection,
			p.reapDrainedConn,
			p.markConnDraining,
		)
		if initErr != nil {
			releaseInflight()
			finishWarmLaunch(nil, initErr)
			return nil, nil, false, initErr
		}

		if !conn.meetsLifecycleGate() {
			finishWarmLaunch(nil, errACPMuxNotPoolable)
			// 虽不可入池，仍可直接用当前已完成握手的热连接完成本次 Warmup 再销毁，省去二次冷启动。
			var cfgOpts []*corev1.SessionConfigOption
			var wErr error
			observedCaps := conn.observedCapabilities(req.LaunchCfg)
			if conn.tryReserveSlot(1) {
				cfgOpts, wErr = conn.warmupSessionConfigOptions(launchCtx, tmpDir, req.LaunchCfg.AutoApprovePermissions)
			}
			_ = conn.Close(context.Background())
			releaseInflight()
			if wErr != nil {
				return nil, nil, false, wErr
			}
			return cfgOpts, observedCaps, false, nil
		}

		if supported, known := p.lookupHTTPMCPProbe(probeKey); known && supported {
			conn.setHTTPMCPVerified(true)
		}

		if !conn.tryReserveSlot(maxSessions) {
			finishWarmLaunch(nil, errACPMuxConnClosed)
			_ = conn.Close(context.Background())
			releaseInflight()
			return nil, nil, false, errACPMuxConnClosed
		}
		if poolClosed := finishWarmLaunch(conn, nil); poolClosed {
			conn.releaseReservedSlot()
			_ = conn.Close(context.Background())
			releaseInflight()
			return nil, nil, true, nil
		}

		observedCaps := conn.observedCapabilities(req.LaunchCfg)
		cfgOpts, wErr := conn.warmupSessionConfigOptions(launchCtx, tmpDir, req.LaunchCfg.AutoApprovePermissions)
		releaseInflight()
		if wErr != nil {
			return nil, nil, false, wErr
		}
		return cfgOpts, observedCaps, false, nil
	}

	return nil, nil, true, nil
}

// LiveProcessCount 返回当前共享连接池（含活跃桶与 draining 连接）中存活的外部 OS 进程总数。
func (p *acpMuxPool) LiveProcessCount() int {
	p.mu.RLock()
	seen := make(map[*acpMuxConnection]struct{})
	for _, bucket := range p.buckets {
		for _, conn := range bucket.conns {
			if conn != nil && conn.isLive() {
				seen[conn] = struct{}{}
			}
		}
	}
	for conn := range p.drainingConns {
		if conn != nil && conn.isLive() {
			seen[conn] = struct{}{}
		}
	}
	p.mu.RUnlock()
	return len(seen)
}

// EvictIdle 回收所有空置超过 idleTTL 的共享连接（含所有已空置的 draining 旧桶连接）；
// 对带 [isolatedTempCloneScopePrefix] 前缀的独立 temp_clone 隔离桶，当 idleTTL > [defaultIsolatedTempCloneIdleTTL]
// 时按 15 秒执行快速回收（design/0105）；当 forceCount > 0 时，按 draining 优先、隔离桶优先、最久空置优先
// 额外回收至多 forceCount 个已无活跃逻辑会话的空桶连接。严禁回收存在活跃逻辑会话或预占槽位的连接。
func (p *acpMuxPool) EvictIdle(ctx context.Context, idleTTL time.Duration, forceCount int) int {
	if ctx == nil {
		ctx = context.Background()
	}
	if idleTTL <= 0 && forceCount <= 0 {
		return 0
	}

	type idleCandidate struct {
		conn              *acpMuxConnection
		emptySince        time.Time
		draining          bool
		isolatedTempClone bool
	}

	now := time.Now()
	var (
		ttlTargets []*acpMuxConnection
		remaining  []idleCandidate
		claimed    []*acpMuxConnection
	)

	p.mu.Lock()
	for conn := range p.drainingConns {
		if conn == nil {
			delete(p.drainingConns, conn)
			continue
		}
		idleEmpty, emptySince, _ := conn.idleSnapshot()
		if !idleEmpty {
			continue
		}
		if idleTTL > 0 {
			ttlTargets = append(ttlTargets, conn)
		} else {
			remaining = append(remaining, idleCandidate{
				conn:              conn,
				emptySince:        emptySince,
				draining:          true,
				isolatedTempClone: isIsolatedTempCloneScope(conn.key.WorkspaceScope),
			})
		}
	}

	for key, bucket := range p.buckets {
		bucketIdleTTL := effectiveBucketIdleTTL(key, idleTTL)
		isolated := isIsolatedTempCloneScope(key.WorkspaceScope)
		for _, conn := range bucket.conns {
			if conn == nil {
				continue
			}
			idleEmpty, emptySince, draining := conn.idleSnapshot()
			if !idleEmpty {
				continue
			}
			if bucketIdleTTL > 0 && (draining || (!emptySince.IsZero() && now.Sub(emptySince) >= bucketIdleTTL)) {
				ttlTargets = append(ttlTargets, conn)
			} else {
				remaining = append(remaining, idleCandidate{
					conn:              conn,
					emptySince:        emptySince,
					draining:          draining,
					isolatedTempClone: isolated,
				})
			}
		}
	}

	for _, conn := range ttlTargets {
		if conn.tryClaimForEviction() {
			p.detachConnLocked(conn)
			p.trackClosingConnLocked(conn)
			claimed = append(claimed, conn)
		}
	}

	if forceCount > 0 && len(remaining) > 0 {
		sort.Slice(remaining, func(i, j int) bool {
			if remaining[i].draining != remaining[j].draining {
				return remaining[i].draining
			}
			if remaining[i].isolatedTempClone != remaining[j].isolatedTempClone {
				return remaining[i].isolatedTempClone
			}
			return remaining[i].emptySince.Before(remaining[j].emptySince)
		})
		forced := 0
		for _, cand := range remaining {
			if forced >= forceCount {
				break
			}
			if cand.conn.tryClaimForEviction() {
				p.detachConnLocked(cand.conn)
				p.trackClosingConnLocked(cand.conn)
				claimed = append(claimed, cand.conn)
				forced++
			}
		}
	}
	p.mu.Unlock()

	if len(claimed) == 0 {
		return 0
	}

	var wg sync.WaitGroup
	for _, conn := range claimed {
		wg.Add(1)
		go func(c *acpMuxConnection) {
			defer wg.Done()
			defer p.untrackClosingConn(c)
			_ = c.Close(ctx)
		}(conn)
	}
	wg.Wait()
	return len(claimed)
}

// ForceCloseWorkspaceScope 精确匹配并强制关闭指定 workspaceScope 对应的全部活跃、排空或关闭中桶连接，
// 等待其底层 OS 进程组在 ctx 约束下彻底退出；绝不触碰任何其他 WorkspaceScope 的共享桶进程（design/0105）。
func (p *acpMuxPool) ForceCloseWorkspaceScope(ctx context.Context, workspaceScope string) error {
	if p == nil {
		return nil
	}
	targetScope := strings.TrimSpace(workspaceScope)
	if targetScope == "" {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	var errs []error
	for pass := 0; pass < 2; pass++ {
		var (
			targets       []*acpMuxConnection
			waitClosing   []*acpMuxConnection
			launchingDone []chan struct{}
		)
		seen := make(map[*acpMuxConnection]struct{})

		p.mu.Lock()
		for key, bucket := range p.buckets {
			if strings.TrimSpace(key.WorkspaceScope) != targetScope {
				continue
			}
			if bucket == nil {
				delete(p.buckets, key)
				continue
			}
			if bucket.launching != nil {
				bucket.launching.invalidated = true
				launchingDone = append(launchingDone, bucket.launching.done)
			}
			for _, conn := range bucket.conns {
				if conn == nil {
					continue
				}
				if _, dup := seen[conn]; !dup {
					seen[conn] = struct{}{}
					targets = append(targets, conn)
				}
			}
			bucket.conns = nil
			if bucket.launching == nil {
				delete(p.buckets, key)
			}
		}
		for conn := range p.drainingConns {
			if conn == nil {
				delete(p.drainingConns, conn)
				continue
			}
			if strings.TrimSpace(conn.key.WorkspaceScope) != targetScope {
				continue
			}
			delete(p.drainingConns, conn)
			if _, dup := seen[conn]; !dup {
				seen[conn] = struct{}{}
				targets = append(targets, conn)
			}
		}
		for _, conn := range targets {
			conn.markForceClosing()
			p.detachConnLocked(conn)
			p.trackClosingConnLocked(conn)
		}
		for conn := range p.closingConns {
			if conn == nil {
				delete(p.closingConns, conn)
				continue
			}
			if strings.TrimSpace(conn.key.WorkspaceScope) != targetScope {
				continue
			}
			if _, dup := seen[conn]; !dup {
				seen[conn] = struct{}{}
				waitClosing = append(waitClosing, conn)
			}
		}
		p.mu.Unlock()

		if len(targets) > 0 {
			closeErrs := make([]error, len(targets))
			var wg sync.WaitGroup
			for i, conn := range targets {
				wg.Add(1)
				go func(idx int, c *acpMuxConnection) {
					defer wg.Done()
					defer p.untrackClosingConn(c)
					closeErrs[idx] = waitACPMuxConnClosed(ctx, c)
				}(i, conn)
			}
			wg.Wait()
			errs = append(errs, closeErrs...)
		}

		if len(waitClosing) > 0 {
			waitErrs := make([]error, len(waitClosing))
			var wg sync.WaitGroup
			for i, conn := range waitClosing {
				wg.Add(1)
				go func(idx int, c *acpMuxConnection) {
					defer wg.Done()
					waitErrs[idx] = waitACPMuxConnClosed(ctx, c)
				}(i, conn)
			}
			wg.Wait()
			errs = append(errs, waitErrs...)
		}

		if len(launchingDone) == 0 {
			break
		}
		for _, ch := range launchingDone {
			select {
			case <-ch:
			case <-ctx.Done():
				errs = append(errs, ctx.Err())
				return errors.Join(errs...)
			}
		}
	}

	return errors.Join(errs...)
}

// InvalidateAccount 仅将归属 accountID 的连接桶标记为 draining 并立刻回收已空置连接，绝不波及同引擎其他账号（design/0068）。
func (p *acpMuxPool) InvalidateAccount(accountID string) {
	normAccount := contracts.NormalizeAccountID(accountID)
	var immediateClose []*acpMuxConnection

	p.mu.Lock()
	for key, bucket := range p.buckets {
		if contracts.NormalizeAccountID(key.AccountID) != normAccount {
			continue
		}
		if bucket.launching != nil {
			bucket.launching.invalidated = true
		}
		for _, conn := range bucket.conns {
			if conn == nil {
				continue
			}
			conn.markDraining()
			p.drainingConns[conn] = struct{}{}
		}
		bucket.conns = nil
		if bucket.launching == nil {
			delete(p.buckets, key)
		}
	}
	for conn := range p.drainingConns {
		if conn == nil {
			delete(p.drainingConns, conn)
			continue
		}
		if conn.tryClaimForEviction() {
			delete(p.drainingConns, conn)
			p.trackClosingConnLocked(conn)
			immediateClose = append(immediateClose, conn)
		}
	}
	p.mu.Unlock()

	if len(immediateClose) == 0 {
		return
	}
	closeCtx, cancel := context.WithTimeout(context.Background(), defaultDrainedConnCloseTimeout)
	defer cancel()
	var wg sync.WaitGroup
	for _, conn := range immediateClose {
		wg.Add(1)
		go func(c *acpMuxConnection) {
			defer wg.Done()
			defer p.untrackClosingConn(c)
			_ = c.Close(closeCtx)
		}(conn)
	}
	wg.Wait()
}

// InvalidateAll 将当前池内所有连接标记为 draining 以停止接纳新会话，同时立即回收当下已空置的连接；
// 正在承载活跃会话的连接不会被暴力终止，将在其最后一条逻辑会话关闭后自动收尾。
func (p *acpMuxPool) InvalidateAll() {
	var immediateClose []*acpMuxConnection

	p.mu.Lock()
	for key, bucket := range p.buckets {
		if bucket.launching != nil {
			bucket.launching.invalidated = true
		}
		for _, conn := range bucket.conns {
			if conn == nil {
				continue
			}
			conn.markDraining()
			p.drainingConns[conn] = struct{}{}
		}
		bucket.conns = nil
		if bucket.launching == nil {
			delete(p.buckets, key)
		}
	}
	for conn := range p.drainingConns {
		if conn == nil {
			delete(p.drainingConns, conn)
			continue
		}
		if conn.tryClaimForEviction() {
			delete(p.drainingConns, conn)
			p.trackClosingConnLocked(conn)
			immediateClose = append(immediateClose, conn)
		}
	}
	p.mu.Unlock()

	if len(immediateClose) == 0 {
		return
	}

	closeCtx, cancel := context.WithTimeout(context.Background(), defaultDrainedConnCloseTimeout)
	defer cancel()
	var wg sync.WaitGroup
	for _, conn := range immediateClose {
		wg.Add(1)
		go func(c *acpMuxConnection) {
			defer wg.Done()
			defer p.untrackClosingConn(c)
			_ = c.Close(closeCtx)
		}(conn)
	}
	wg.Wait()
}

// Close 优雅关闭共享连接池中全部连接并取消等待所有在途子进程握手收尾，防止停机或测试结束后遗留后台进程。
func (p *acpMuxPool) Close(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	var allConns []*acpMuxConnection
	seen := make(map[*acpMuxConnection]struct{})

	p.mu.Lock()
	p.closed = true
	poolCancel := p.poolCancel
	for _, bucket := range p.buckets {
		if bucket.launching != nil {
			bucket.launching.invalidated = true
		}
		for _, conn := range bucket.conns {
			if conn != nil {
				if _, ok := seen[conn]; !ok {
					seen[conn] = struct{}{}
					allConns = append(allConns, conn)
				}
			}
		}
	}
	for conn := range p.drainingConns {
		if conn != nil {
			if _, ok := seen[conn]; !ok {
				seen[conn] = struct{}{}
				allConns = append(allConns, conn)
			}
		}
	}
	for conn := range p.closingConns {
		if conn != nil {
			if _, ok := seen[conn]; !ok {
				seen[conn] = struct{}{}
				allConns = append(allConns, conn)
			}
		}
	}
	p.buckets = make(map[ACPBucketKey]*acpMuxBucket)
	p.drainingConns = make(map[*acpMuxConnection]struct{})
	p.closingConns = make(map[*acpMuxConnection]struct{})
	p.mu.Unlock()

	if poolCancel != nil {
		poolCancel()
	}

	errs := make([]error, len(allConns))
	var wg sync.WaitGroup
	for i, conn := range allConns {
		wg.Add(1)
		go func(idx int, c *acpMuxConnection) {
			defer wg.Done()
			errs[idx] = c.Close(ctx)
		}(i, conn)
	}
	wg.Wait()

	inflightDone := make(chan struct{})
	go func() {
		p.inflightWG.Wait()
		close(inflightDone)
	}()
	select {
	case <-inflightDone:
	case <-ctx.Done():
		errs = append(errs, ctx.Err())
	}

	return errors.Join(errs...)
}

// SnapshotPools 无锁外溢地拷贝并返回当前 ACP 复用池中所有存活连接的轻量只读快照（design/0101）。
// 仅在短锁内复制内存字段，绝不执行系统调用。
func (p *acpMuxPool) SnapshotPools(displayNameFallback string) []contracts.PooledHarnessSnapshot {
	if p == nil {
		return nil
	}
	p.mu.RLock()
	if p.closed {
		p.mu.RUnlock()
		return nil
	}
	softMax := p.softMaxFDs
	if softMax <= 0 {
		softMax = defaultACPPoolSoftMaxFDs
	}
	seen := make(map[*acpMuxConnection]struct{})
	conns := make([]*acpMuxConnection, 0, len(p.buckets)+len(p.drainingConns))
	for _, bucket := range p.buckets {
		if bucket == nil {
			continue
		}
		for _, conn := range bucket.conns {
			if conn != nil {
				if _, dup := seen[conn]; !dup {
					seen[conn] = struct{}{}
					conns = append(conns, conn)
				}
			}
		}
	}
	for conn := range p.drainingConns {
		if conn != nil {
			if _, dup := seen[conn]; !dup {
				seen[conn] = struct{}{}
				conns = append(conns, conn)
			}
		}
	}
	p.mu.RUnlock()

	out := make([]contracts.PooledHarnessSnapshot, 0, len(conns))
	for _, conn := range conns {
		if snap, ok := conn.runtimeSnapshot(softMax, displayNameFallback); ok {
			out = append(out, snap)
		}
	}
	return out
}

func (c *acpMuxConnection) runtimeSnapshot(softMaxFDs int, displayNameFallback string) (contracts.PooledHarnessSnapshot, bool) {
	if c == nil {
		return contracts.PooledHarnessSnapshot{}, false
	}
	pid := c.processPID()
	pgid := 0
	if c.proc != nil {
		pgid = c.proc.Record.PGID
	}
	if pid <= 0 {
		return contracts.PooledHarnessSnapshot{}, false
	}

	c.mu.RLock()
	if c.exited || c.closed || c.closing {
		c.mu.RUnlock()
		return contracts.PooledHarnessSnapshot{}, false
	}
	draining := c.draining
	reserved := c.reservedSlots
	emptySince := c.emptySince
	opened := c.openedSessions
	boundIDs := make([]string, 0, len(c.sessions))
	seenSID := make(map[string]struct{}, len(c.sessions))
	for _, sess := range c.sessions {
		if sess == nil {
			continue
		}
		sid := strings.TrimSpace(sess.sessionID)
		if sid == "" {
			continue
		}
		if _, dup := seenSID[sid]; !dup {
			seenSID[sid] = struct{}{}
			boundIDs = append(boundIDs, sid)
		}
	}
	c.mu.RUnlock()

	sort.Strings(boundIDs)

	lifecycle := corev1.HarnessRuntimeLifecycle_HARNESS_RUNTIME_LIFECYCLE_IDLE
	if draining {
		lifecycle = corev1.HarnessRuntimeLifecycle_HARNESS_RUNTIME_LIFECYCLE_DRAINING
	} else if len(boundIDs) > 0 || reserved > 0 {
		lifecycle = corev1.HarnessRuntimeLifecycle_HARNESS_RUNTIME_LIFECYCLE_ACTIVE
	}

	var idleSinceMs int64
	if lifecycle == corev1.HarnessRuntimeLifecycle_HARNESS_RUNTIME_LIFECYCLE_IDLE && !emptySince.IsZero() {
		idleSinceMs = emptySince.UnixMilli()
	}
	var startedMs int64
	if !c.createdAt.IsZero() {
		startedMs = c.createdAt.UnixMilli()
	}
	var cumulative uint32
	if opened > 0 {
		cumulative = uint32(opened)
	}

	providerID := contracts.ResolveEffectiveProviderID(c.key.ProviderID, c.key.HarnessKind)
	displayName := strings.TrimSpace(displayNameFallback)
	if displayName == "" {
		displayName = providerID
	}
	accountLabel := contracts.NormalizeAccountID(c.key.AccountID)
	if accountLabel == contracts.DefaultHarnessAccountID {
		accountLabel = contracts.DefaultHarnessAccountLabel
	}

	return contracts.PooledHarnessSnapshot{
		InstanceID:          fmt.Sprintf("acp-pool:%s:%d", providerID, pid),
		HarnessKind:         c.key.HarnessKind,
		ProviderID:          providerID,
		DisplayName:         displayName,
		AccountLabel:        accountLabel,
		Lifecycle:           lifecycle,
		PID:                 pid,
		PGID:                pgid,
		SoftMaxFDs:          int32(softMaxFDs),
		BucketScopeLabel:    formatACPBucketScopeLabel(c.key),
		StartedUnixMs:       startedMs,
		IdleSinceUnixMs:     idleSinceMs,
		CumulativeSessions:  cumulative,
		BoundSessionIDs:     boundIDs,
		EstimatedGoroutines: 4,
	}, true
}

func formatACPBucketScopeLabel(key ACPBucketKey) string {
	parts := make([]string, 0, 4)
	if scope := strings.TrimSpace(key.WorkspaceScope); scope != "" {
		if wsPath, ok := strings.CutPrefix(scope, "ws:"); ok {
			base := filepath.Base(strings.TrimSpace(wsPath))
			if base != "" && base != "." && base != string(filepath.Separator) {
				parts = append(parts, "ws:"+base)
			}
		} else if projID, ok := strings.CutPrefix(scope, "project:"); ok {
			if trimmed := strings.TrimSpace(projID); trimmed != "" {
				parts = append(parts, "project:"+trimmed)
			}
		} else if isoID, ok := strings.CutPrefix(scope, isolatedTempCloneScopePrefix); ok {
			trimmed := strings.TrimSpace(isoID)
			if wsPath, isWS := strings.CutPrefix(trimmed, "ws:"); isWS {
				base := filepath.Base(strings.TrimSpace(wsPath))
				if base != "" && base != "." && base != string(filepath.Separator) {
					parts = append(parts, isolatedTempCloneScopePrefix+"ws:"+base)
				}
			} else if trimmed != "" {
				parts = append(parts, isolatedTempCloneScopePrefix+trimmed)
			}
		}
	}
	if iso := strings.TrimSpace(key.IsolationMode); iso != "" {
		parts = append(parts, iso)
	}
	if key.AutoApprove {
		parts = append(parts, "auto_approve")
	}
	if key.Sandbox {
		parts = append(parts, "sandbox")
	}
	if len(parts) == 0 {
		return "shared_pool"
	}
	return strings.Join(parts, " · ")
}

func (p *acpMuxPool) removeConnection(conn *acpMuxConnection) {
	if conn == nil {
		return
	}
	p.mu.Lock()
	p.detachConnLocked(conn)
	p.mu.Unlock()
}

func (p *acpMuxPool) markConnDraining(conn *acpMuxConnection) {
	p.evictFailedProbeConn(conn)
}

func (c *acpMuxConnection) markForceClosing() {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.draining = true
	c.closing = true
	c.mu.Unlock()
}

func waitACPMuxConnClosed(ctx context.Context, c *acpMuxConnection) error {
	if c == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if c.watchDone == nil {
		return c.Close(ctx)
	}
	select {
	case <-c.watchDone:
		return nil
	default:
	}
	if err := c.Close(ctx); err != nil {
		return err
	}
	select {
	case <-c.watchDone:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *acpMuxPool) trackClosingConnLocked(conn *acpMuxConnection) {
	if conn == nil {
		return
	}
	if p.closingConns == nil {
		p.closingConns = make(map[*acpMuxConnection]struct{})
	}
	p.closingConns[conn] = struct{}{}
}

func (p *acpMuxPool) untrackClosingConn(conn *acpMuxConnection) {
	if p == nil || conn == nil {
		return
	}
	p.mu.Lock()
	delete(p.closingConns, conn)
	p.mu.Unlock()
}

func (p *acpMuxPool) evictFailedProbeConn(conn *acpMuxConnection) {
	if conn == nil {
		return
	}
	shouldClose := false
	p.mu.Lock()
	conn.markDraining()
	p.detachConnLocked(conn)
	if conn.tryClaimForEviction() {
		p.trackClosingConnLocked(conn)
		shouldClose = true
	} else {
		p.drainingConns[conn] = struct{}{}
	}
	p.mu.Unlock()

	if shouldClose {
		defer p.untrackClosingConn(conn)
		closeCtx, cancel := context.WithTimeout(context.Background(), defaultDrainedConnCloseTimeout)
		defer cancel()
		_ = conn.Close(closeCtx)
	}
}

func (p *acpMuxPool) reapDrainedConn(conn *acpMuxConnection) {
	if conn == nil {
		return
	}
	shouldClose := false
	p.mu.Lock()
	if _, tracked := p.drainingConns[conn]; tracked {
		if conn.tryClaimForEviction() {
			delete(p.drainingConns, conn)
			p.trackClosingConnLocked(conn)
			shouldClose = true
		}
	}
	p.mu.Unlock()

	if shouldClose {
		defer p.untrackClosingConn(conn)
		closeCtx, cancel := context.WithTimeout(context.Background(), defaultDrainedConnCloseTimeout)
		defer cancel()
		_ = conn.Close(closeCtx)
	}
}

func (p *acpMuxPool) detachConnLocked(conn *acpMuxConnection) {
	delete(p.drainingConns, conn)
	bucket := p.buckets[conn.key]
	if bucket == nil {
		return
	}
	for i, c := range bucket.conns {
		if c == conn {
			bucket.conns = append(bucket.conns[:i], bucket.conns[i+1:]...)
			break
		}
	}
	if len(bucket.conns) == 0 && bucket.launching == nil {
		delete(p.buckets, conn.key)
	}
}

func bucketHasUnverifiedConnLocked(bucket *acpMuxBucket) bool {
	if bucket == nil {
		return false
	}
	for _, conn := range bucket.conns {
		if conn != nil && conn.isLive() && !conn.isHTTPMCPVerified() {
			return true
		}
	}
	return false
}

func (p *acpMuxPool) effectiveSoftMaxFDs() int {
	p.mu.RLock()
	v := p.softMaxFDs
	p.mu.RUnlock()
	if v <= 0 {
		return defaultACPPoolSoftMaxFDs
	}
	return v
}

func (p *acpMuxPool) exceededSoftFDLimit(conn *acpMuxConnection) bool {
	if p == nil || conn == nil {
		return false
	}
	softMax := p.effectiveSoftMaxFDs()
	if softMax <= 0 {
		return false
	}
	fdCount, ok := conn.openFDCount()
	if !ok || fdCount < softMax {
		return false
	}
	slog.Warn("ACP pooled process exceeded soft FD threshold; rotating connection",
		"pid", conn.processPID(),
		"fd_count", fdCount,
		"soft_max_fds", softMax,
	)
	return true
}

// InspectAndReclaimPooledFDs 巡检共享池内全部存活外部子进程的打开文件描述符数量与轮转预算，
// 将达到或超过 softMaxFDs 的连接标记为 draining（同时回收当下已空置的连接），返回受影响进程状态快照。
func (p *acpMuxPool) InspectAndReclaimPooledFDs(ctx context.Context, softMaxFDs int) []contracts.PooledProcessFDStatus {
	if p == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if softMaxFDs <= 0 {
		softMaxFDs = p.effectiveSoftMaxFDs()
	}

	p.mu.RLock()
	if p.closed {
		p.mu.RUnlock()
		return nil
	}
	maxSess := p.maxCumulativeSessions
	maxAge := p.maxConnAge
	seen := make(map[*acpMuxConnection]struct{})
	conns := make([]*acpMuxConnection, 0, len(p.buckets)+len(p.drainingConns))
	for _, bucket := range p.buckets {
		for _, conn := range bucket.conns {
			if conn != nil && conn.isLive() {
				if _, ok := seen[conn]; !ok {
					seen[conn] = struct{}{}
					conns = append(conns, conn)
				}
			}
		}
	}
	for conn := range p.drainingConns {
		if conn != nil && conn.isLive() {
			if _, ok := seen[conn]; !ok {
				seen[conn] = struct{}{}
				conns = append(conns, conn)
			}
		}
	}
	p.mu.RUnlock()

	type flagged struct {
		conn    *acpMuxConnection
		pid     int
		procKey string
		fdCount int
		overFD  bool
	}
	var toFlag []flagged
	for _, conn := range conns {
		fdCount, ok := conn.openFDCount()
		overFD := ok && softMaxFDs > 0 && fdCount >= softMaxFDs
		overBudget := conn.exceededRotationBudget(maxSess, maxAge)
		if !overFD && !overBudget {
			continue
		}
		toFlag = append(toFlag, flagged{
			conn:    conn,
			pid:     conn.processPID(),
			procKey: conn.processKey(),
			fdCount: fdCount,
			overFD:  overFD,
		})
	}
	if len(toFlag) == 0 {
		return nil
	}

	var (
		toClose []*acpMuxConnection
		results = make([]contracts.PooledProcessFDStatus, 0, len(toFlag))
	)
	p.mu.Lock()
	for _, item := range toFlag {
		item.conn.markDraining()
		p.detachConnLocked(item.conn)
		evicted := false
		if item.conn.tryClaimForEviction() {
			p.trackClosingConnLocked(item.conn)
			toClose = append(toClose, item.conn)
			evicted = true
		} else if item.conn.isClosingOrClosed() {
			// 已由 onDrainedEmpty 等并行路径接管收尾关闭，视作已在回收中，不再挂回 drainingConns。
			delete(p.drainingConns, item.conn)
			evicted = true
		} else {
			p.drainingConns[item.conn] = struct{}{}
		}
		if item.overFD {
			results = append(results, contracts.PooledProcessFDStatus{
				ProcessKey: item.procKey,
				PID:        item.pid,
				FDCount:    item.fdCount,
				Drained:    true,
				Evicted:    evicted,
			})
		}
	}
	p.mu.Unlock()

	if len(toClose) > 0 {
		var wg sync.WaitGroup
		for _, conn := range toClose {
			wg.Add(1)
			go func(c *acpMuxConnection) {
				defer wg.Done()
				defer p.untrackClosingConn(c)
				_ = c.Close(ctx)
			}(conn)
		}
		wg.Wait()
	}
	return results
}

// ForceClosePooledProcess 定位并强制关闭指定 processKey 对应的共享池子进程。
func (p *acpMuxPool) ForceClosePooledProcess(ctx context.Context, processKey string) bool {
	if p == nil || strings.TrimSpace(processKey) == "" {
		return false
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var target *acpMuxConnection
	p.mu.Lock()
	for _, bucket := range p.buckets {
		for _, conn := range bucket.conns {
			if conn != nil && conn.processKey() == processKey {
				target = conn
				break
			}
		}
		if target != nil {
			break
		}
	}
	if target == nil {
		for conn := range p.drainingConns {
			if conn != nil && conn.processKey() == processKey {
				target = conn
				break
			}
		}
	}
	if target != nil {
		target.markForceClosing()
		p.detachConnLocked(target)
		p.trackClosingConnLocked(target)
	}
	p.mu.Unlock()

	if target == nil {
		return false
	}
	defer p.untrackClosingConn(target)
	_ = target.Close(ctx)
	return true
}

func (p *acpMuxPool) closeRetiredConnsAsync(conns []*acpMuxConnection) {
	if len(conns) == 0 {
		return
	}
	go func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), defaultDrainedConnCloseTimeout)
		defer cancel()
		var wg sync.WaitGroup
		for _, conn := range conns {
			if conn == nil {
				continue
			}
			wg.Add(1)
			go func(c *acpMuxConnection) {
				defer wg.Done()
				defer p.untrackClosingConn(c)
				_ = c.Close(closeCtx)
			}(conn)
		}
		wg.Wait()
	}()
}

func (p *acpMuxPool) reserveLowestLoadConnLocked(
	bucket *acpMuxBucket,
	maxSessions int,
	requireVerified bool,
) (*acpMuxConnection, []*acpMuxConnection) {
	if bucket == nil || len(bucket.conns) == 0 {
		return nil, nil
	}
	// 先按累计会话数与寿命轮转预算淘汰应退场连接，防止外部进程无限累加泄露句柄。
	var retired []*acpMuxConnection
	kept := make([]*acpMuxConnection, 0, len(bucket.conns))
	for _, conn := range bucket.conns {
		if conn == nil {
			continue
		}
		if conn.exceededRotationBudget(p.maxCumulativeSessions, p.maxConnAge) {
			conn.markDraining()
			if conn.tryClaimForEviction() {
				delete(p.drainingConns, conn)
				p.trackClosingConnLocked(conn)
				retired = append(retired, conn)
			} else {
				p.drainingConns[conn] = struct{}{}
			}
			continue
		}
		kept = append(kept, conn)
	}
	bucket.conns = kept
	if len(bucket.conns) == 0 {
		return nil, retired
	}

	// 再按当前活跃负载升序尝试预占，避免热点集中于单条连接。
	type ranked struct {
		conn *acpMuxConnection
		load int
	}
	cands := make([]ranked, 0, len(bucket.conns))
	for _, conn := range bucket.conns {
		if conn == nil {
			continue
		}
		if requireVerified && !conn.isHTTPMCPVerified() {
			continue
		}
		cands = append(cands, ranked{conn: conn, load: conn.activeLoad()})
	}
	sort.Slice(cands, func(i, j int) bool { return cands[i].load < cands[j].load })
	for _, cand := range cands {
		if cand.conn.tryReserveSlot(maxSessions) {
			return cand.conn, retired
		}
	}
	return nil, retired
}
