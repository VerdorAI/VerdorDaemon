package plugin

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// ==============================
// 导出回调依赖接口与会话鉴权上下文
// ==============================

// NoticePublisher 广播插件生命周期变更、UI 副作用指令以及 SDUI 局部视图补丁通知。
type NoticePublisher interface {
	// PublishPluginStateChanged 广播插件信任、启用状态或熔断变更通知。
	PublishPluginStateChanged(*corev1.PluginStateChangedNotice)

	// PublishPluginUiEffect 广播由插件触发的客户端页签、面板展开、刷新或吐司提示指令。
	PublishPluginUiEffect(*corev1.PluginUiEffectNotice)

	// PublishPluginViewPatched 广播由插件推送的增量 SDUI 节点补丁事件。
	PublishPluginViewPatched(*corev1.PluginViewPatchedNotice)
}

// SessionPromptSink 将已获授权的插件会话提示词投递至核心会话运行池。
type SessionPromptSink interface {
	// SendPluginSessionPrompt 向目标会话投递提示词或仅引用的引用内容并返回回合 ID。
	SendPluginSessionPrompt(ctx context.Context, pluginID, sessionID, prompt string, mentions []string, quoteOnly bool) (string, error)
}

// InvocationScope 绑定插件单次宿主回调所处的业务作用域与授权修订号（design/0014 §7.1.1、design/0102）。
// 所有会话、工作区、Git 与项目回调均以此为唯一真源校验资源归属，杜绝插件伪造跨作用域 ID。
type InvocationScope struct {
	ProjectID        string                         // 当前授权虚拟项目 ID（空表示全局无项目绑定或欢迎草稿态）
	BoundSessionID   string                         // 当前调用绑定的会话 ID（空表示未绑定单会话或欢迎草稿态）
	AllowedMountIDs  []string                       // 当前允许访问的 Mount ID 白名单（草稿态为 "draft:<repo_id>" 集合）
	TargetArtifactID string                         // 当前单产物视图或回调绑定的目标产物 ID（供只读产物回调放行）
	GrantRevision    uint64                         // 签发该上下文时的授权修订号，用于瞬时撤权校验
	IsDraftScope     bool                           // 为 true 表示欢迎态多项目只读临时作用域（强制封锁写操作与会话/产物回调，design/0102）
	DraftMounts      []*pluginv1.PluginProjectMount // 草稿态脱敏逻辑挂载列表（绝不含宿主机物理绝对路径）
}

// PluginSessionAuth 描述绑定至单个运行中插件令牌或 WASM 调用上下文的权限与作用域上下文。
type PluginSessionAuth struct {
	PluginID           string          // 所属插件的唯一标识符
	WorkspaceRoot      string          // 关联的工作区根路径；全局或内置插件为空
	DataDir            string          // 分配给该插件的隔离持久化数据目录
	Manifest           *Manifest       // 解析并验证完成的插件清单快照
	GrantedPermissions []string        // 当前生效且经用户授予的细粒度权限集合
	Scope              InvocationScope // 当前调用绑定的业务作用域与授权修订号
}

func cloneDraftMounts(mounts []*pluginv1.PluginProjectMount) []*pluginv1.PluginProjectMount {
	if len(mounts) == 0 {
		return nil
	}
	out := make([]*pluginv1.PluginProjectMount, 0, len(mounts))
	for _, m := range mounts {
		if m == nil {
			continue
		}
		out = append(out, proto.Clone(m).(*pluginv1.PluginProjectMount))
	}
	return out
}

// WithInvocationScope 克隆一份附加了新作用域字段的 [PluginSessionAuth]，不修改原对象。
// 当 scope.IsDraftScope 为 true 时显式清空 ProjectID 与 BoundSessionID 并深拷贝 DraftMounts，
// 防止复用上下文串入上一会话的项目或会话标识（design/0102）。
func (a *PluginSessionAuth) WithInvocationScope(scope InvocationScope) *PluginSessionAuth {
	if a == nil {
		return nil
	}
	cp := *a
	cp.GrantedPermissions = append([]string(nil), a.GrantedPermissions...)
	if scope.IsDraftScope {
		cp.Scope.IsDraftScope = true
		cp.Scope.ProjectID = ""
		cp.Scope.BoundSessionID = ""
		cp.Scope.TargetArtifactID = ""
		cp.Scope.AllowedMountIDs = append([]string(nil), scope.AllowedMountIDs...)
		cp.Scope.DraftMounts = cloneDraftMounts(scope.DraftMounts)
	} else {
		cp.Scope.IsDraftScope = false
		cp.Scope.DraftMounts = nil
		if scope.ProjectID != "" {
			cp.Scope.ProjectID = strings.TrimSpace(scope.ProjectID)
		}
		if scope.BoundSessionID != "" {
			cp.Scope.BoundSessionID = strings.TrimSpace(scope.BoundSessionID)
		}
		if len(scope.AllowedMountIDs) > 0 {
			cp.Scope.AllowedMountIDs = append([]string(nil), scope.AllowedMountIDs...)
		}
		if scope.TargetArtifactID != "" {
			cp.Scope.TargetArtifactID = strings.TrimSpace(scope.TargetArtifactID)
		}
	}
	if scope.GrantRevision > 0 {
		cp.Scope.GrantRevision = scope.GrantRevision
	}
	return &cp
}

// HostCallbackOption 用于定制 [HostCallbackHub]（主要用于隔离单元测试）。
type HostCallbackOption func(*HostCallbackHub)

// WithCallbackHTTPClientForTest 覆盖 HttpFetch 使用的底层 HTTP 客户端，仅用于测试。
func WithCallbackHTTPClientForTest(client *http.Client) HostCallbackOption {
	return func(h *HostCallbackHub) {
		h.httpClient = client
		h.customHTTPClient = client != nil
	}
}

// WithCallbackAllowPrivateForTest 放宽 SSRF 主机与 IP 拦截限制，仅用于访问本地 httptest 服务。
func WithCallbackAllowPrivateForTest() HostCallbackOption {
	return func(h *HostCallbackHub) {
		h.allowPrivate = true
	}
}

// WithCallbackNetworkProxy 为宿主回调中心注入全链路网络代理中枢（ProfileApp + 双路径 SSRF，design/0089 §5.2）。
func WithCallbackNetworkProxy(mgr *netproxy.Manager) HostCallbackOption {
	return func(h *HostCallbackHub) {
		h.proxyMgr = mgr
	}
}

// WithCallbackSSRFResolverForTest 注入确定性 DNS 解析器，仅用于隔离验证双路径 SSRF 与 Split-Horizon 防护。
func WithCallbackSSRFResolverForTest(resolver netproxy.IPResolver) HostCallbackOption {
	return func(h *HostCallbackHub) {
		h.ssrfResolver = resolver
	}
}

// WithCallbackGHCLIAuth 注入宿主机已登录 `gh` CLI 凭据只读探测器（仅限内置 verdor-github 使用，BUG 0193）。
func WithCallbackGHCLIAuth(provider GHCLIAuthProvider) HostCallbackOption {
	return func(h *HostCallbackHub) {
		h.ghCLIAuth = provider
	}
}

// ==============================
// 导出宿主回调中心与令牌生命周期管理
// ==============================

// HostCallbackHub 在本地 Unix 域套接字上为 gRPC 插件子进程提供 HostCallbackService 服务，
// 同时向进程内 [WasmRuntime] 暴露完全一致的 `*ForAuth` 权限检查入口。
type HostCallbackHub struct {
	pluginv1.UnimplementedHostCallbackServiceServer // 嵌入默认未实现桩以保障前向兼容

	notices          NoticePublisher     // 广播 UI 副作用与视图补丁的通知发布器
	promptSink       SessionPromptSink   // 可选的插件会话提示词投递接收器
	httpClient       *http.Client        // 代理插件 HTTP 请求的安全客户端
	customHTTPClient bool                // 标记是否由测试显式注入自定义客户端
	proxyMgr         *netproxy.Manager   // 可选全链路网络代理中枢（ProfileApp）
	ssrfResolver     netproxy.IPResolver // 可选测试注入 DNS 解析器
	ghCLIAuth        GHCLIAuthProvider   // 可选宿主机已登录 gh CLI 只读探测器（BUG 0193）
	allowPrivate     bool                // 测试专用的私网访问豁免开关

	approvals            *PluginActionApprovalBroker                 // 独立于 YOLO 模式的宿主动作审批管理器
	domains              HostDomainProviders                         // 由 internal/app 注入的窄领域读写适配接口
	events               *PluginEventRouter                          // host.events@v1 统一事件路由器
	grantRevChecker      func(workspaceRoot, pluginID string) uint64 // 可选：查询插件当前最新 grant_revision 的回调
	onStorageChanged     func(auth *PluginSessionAuth, key string)   // 可选：插件私有设置写/删落盘后失效激活缓存并通知刷新（design/0102）
	onAuthChanged        func(auth *PluginSessionAuth, key string)   // 可选：插件认证凭据写/清落盘后失效激活缓存并通知刷新（design/0102）
	onRefreshActivation  func(pluginID string)                       // 可选：EmitUiEffect(refresh_activation=true) 时失效激活缓存（design/0102）
	authMu               sync.Mutex                                  // 串行化 secrets.json 与 auth_accounts.json 原子读改写操作
	storageMu            sync.Mutex                                  // 串行化插件私有 settings.json 读改写 CAS 操作
	rateMu               sync.Mutex                                  // 保护配额刷新冷却时间表
	quotaCooldowns       map[string]time.Time                        // 按 (pluginID, providerID) 记录最近一次配额刷新时间
	deliveryMu           sync.Mutex                                  // 保护插件自有投递记录映射
	ownDeliveries        map[string]*ownedPluginDelivery             // 按 (pluginID, sessionID, idempotencyKey) 记录本插件投递
	proposalMu           sync.Mutex                                  // 保护两阶段工作区写回建议表
	editProposals        map[string]*workspaceEditProposal           // 按 proposal_id 索引的待审批/已审批写回建议
	artifactUploadMu     sync.Mutex                                  // 保护插件产物分片上传归属与已上传 Blob 凭据表
	artifactUploadOwners map[string]artifactUploadOwnerRecord        // 按 upload_id 绑定发起插件 ID 与活跃时间，防止劫持与泄漏
	pluginUploadedBlobs  map[string]map[string]time.Time             // 按 pluginID -> sha256 -> expireAt 登记该插件真实上传完成的 CAS Blob
	nowFn                func() time.Time                            // 可选时间函数（默认 time.Now，供单测验证 TTL 清理）
	logMu                sync.Mutex                                  // 保护结构化插件诊断日志环缓存
	logs                 []PluginLogEntry                            // 最近插件日志条目缓存（供 L3 诊断视图读取）
	logSink              func(PluginLogEntry)                        // 可选日志接收回调
	windowMu             sync.RWMutex                                // 保护独立窗口快照表、后台开窗冷却表与在途开窗配额表
	windowStates         map[pluginWindowScopeKey][]*pluginv1.PluginOpenWindowSnapshot
	windowCooldowns      map[string]time.Time                      // 按 (workspaceRoot, pluginID) 记录最近一次非手势新开窗时间
	windowPendingOpens   map[string]map[string]pendingPluginWindow // 记录已发通知尚未收到客户端状态回执的在途窗口（防并发绕过配额）
	progressMu           sync.Mutex                                // 保护活跃工具执行票据表、进度广播器与只读槽位回查回调（design/0097）
	activeToolExecs      map[string]*activeToolExecEntry           // 按 execution_id 索引的在途插件工具执行上下文
	progressPub          contracts.PluginToolProgressPublisher     // 可选纯内存插件工具实时进度广播器（CallbackBus）
	slotResolver         contracts.ToolCallSlotResolver            // 可选无阻塞 tool_call_id 只读回查回调

	mu         sync.RWMutex                  // 保护令牌表与 UDS 监听生命周期字段的互斥锁
	tokens     map[string]*PluginSessionAuth // 活跃回调令牌到会话权限上下文的映射
	endpoint   string                        // 对外暴露的 unix:// 监听端点地址
	listener   net.Listener                  // 本地 Unix 域套接字监听器
	grpcServer *grpc.Server                  // 承载 HostCallbackService 的 gRPC 服务端实例
	sockPath   string                        // UDS 套接字文件路径，关闭时自动清理
}

// NewHostCallbackHub 构造 [HostCallbackHub] 实例；如需向外部 gRPC 子进程暴露服务，
// 调用方或 [GrpcSupervisor] 需随后调用 [HostCallbackHub.Start]。
func NewHostCallbackHub(notices NoticePublisher, promptSink SessionPromptSink, opts ...HostCallbackOption) *HostCallbackHub {
	h := &HostCallbackHub{
		notices:    notices,
		promptSink: promptSink,
		tokens:     make(map[string]*PluginSessionAuth),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(h)
		}
	}
	if h.httpClient == nil {
		h.httpClient = buildSafeCallbackHTTPClientWithOptions(h.allowPrivate, h.proxyMgr, h.ssrfResolver)
	}
	return h
}

// SetNetworkProxy 动态注入或更新 host.http@v1 使用的全链路网络代理中枢（ProfileApp + 双路径 SSRF，design/0089 §5.2）。
func (h *HostCallbackHub) SetNetworkProxy(mgr *netproxy.Manager) {
	if h == nil {
		return
	}
	h.mu.Lock()
	h.proxyMgr = mgr
	if !h.customHTTPClient {
		h.httpClient = buildSafeCallbackHTTPClientWithOptions(h.allowPrivate, mgr, h.ssrfResolver)
	}
	h.mu.Unlock()
}

// IsRunning 返回当前回调中心是否已启动本地 gRPC 监听服务（只读轻量检查，design/0101）。
func (h *HostCallbackHub) IsRunning() bool {
	if h == nil {
		return false
	}
	h.mu.RLock()
	running := h.endpoint != ""
	h.mu.RUnlock()
	return running
}

// Start 在 socketDir 中绑定本地 Unix 域套接字并启动 HostCallbackService；
// 若已启动则幂等返回既有 endpoint。
func (h *HostCallbackHub) Start(socketDir string) (string, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.endpoint != "" {
		return h.endpoint, nil
	}
	if strings.TrimSpace(socketDir) == "" {
		socketDir = os.TempDir()
	}
	if err := os.MkdirAll(socketDir, 0o700); err != nil {
		return "", fmt.Errorf("create host callback socket dir: %w", err)
	}

	var randBytes [6]byte
	_, _ = rand.Read(randBytes[:])
	sockPath := filepath.Join(socketDir, fmt.Sprintf("hc-%s.sock", hex.EncodeToString(randBytes[:])))
	_ = os.Remove(sockPath)

	lis, err := net.Listen("unix", sockPath)
	if err != nil {
		return "", fmt.Errorf("listen host callback unix %s: %w", sockPath, err)
	}
	_ = os.Chmod(sockPath, 0o600)

	srv := grpc.NewServer(
		grpc.MaxRecvMsgSize(16*1024*1024),
		grpc.MaxSendMsgSize(16*1024*1024),
	)
	pluginv1.RegisterHostCallbackServiceServer(srv, h)
	go func() {
		_ = srv.Serve(lis)
	}()

	h.listener = lis
	h.grpcServer = srv
	h.sockPath = sockPath
	h.endpoint = "unix://" + sockPath
	return h.endpoint, nil
}

// Endpoint 返回当前监听的本地回调端点地址（尚未调用 Start 时返回空字符串）。
func (h *HostCallbackHub) Endpoint() string {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.endpoint
}

// Close 停止本地回调 gRPC 服务、清空所有已签发令牌并移除 UDS 套接字文件。
func (h *HostCallbackHub) Close() error {
	h.mu.Lock()
	srv := h.grpcServer
	lis := h.listener
	sock := h.sockPath
	h.grpcServer = nil
	h.listener = nil
	h.sockPath = ""
	h.endpoint = ""
	h.tokens = make(map[string]*PluginSessionAuth)
	h.mu.Unlock()

	h.proposalMu.Lock()
	for id, prop := range h.editProposals {
		if prop != nil {
			prop.newContent = ""
		}
		delete(h.editProposals, id)
	}
	h.editProposals = nil
	h.proposalMu.Unlock()

	h.artifactUploadMu.Lock()
	h.artifactUploadOwners = nil
	h.pluginUploadedBlobs = nil
	h.artifactUploadMu.Unlock()

	h.windowMu.Lock()
	h.windowStates = nil
	h.windowCooldowns = nil
	h.windowPendingOpens = nil
	h.windowMu.Unlock()

	h.clearActiveToolExecs()

	if srv != nil {
		srv.Stop()
	}
	if lis != nil {
		_ = lis.Close()
	}
	if sock != "" {
		_ = os.Remove(sock)
	}
	return nil
}

// SetGrantRevisionChecker 注册查询插件当前最新 grant_revision 的回调，
// 使已签发令牌或调用上下文在用户撤权后立即被判定失效。
func (h *HostCallbackHub) SetGrantRevisionChecker(fn func(workspaceRoot, pluginID string) uint64) {
	h.mu.Lock()
	h.grantRevChecker = fn
	h.mu.Unlock()
}

// SetOnStorageChanged 注册插件私有设置变更（SetSetting / DeleteSetting）后的联动钩子，
// 供 Broker 失效该插件激活缓存并按需广播 RefreshActivation 通知（design/0102）。
func (h *HostCallbackHub) SetOnStorageChanged(fn func(auth *PluginSessionAuth, key string)) {
	h.mu.Lock()
	h.onStorageChanged = fn
	h.mu.Unlock()
}

// SetOnAuthChanged 注册插件账号凭据变更（SaveAuthAccount / ClearAuthAccount）后的联动钩子（design/0102）。
func (h *HostCallbackHub) SetOnAuthChanged(fn func(auth *PluginSessionAuth, key string)) {
	h.mu.Lock()
	h.onAuthChanged = fn
	h.mu.Unlock()
}

// SetOnRefreshActivation 注册插件通过 EmitUiEffect 主动请求刷新激活态时的缓存失效钩子（design/0102）。
func (h *HostCallbackHub) SetOnRefreshActivation(fn func(pluginID string)) {
	h.mu.Lock()
	h.onRefreshActivation = fn
	h.mu.Unlock()
}

func (h *HostCallbackHub) notifyStorageChanged(auth *PluginSessionAuth, key string) {
	if h == nil || auth == nil {
		return
	}
	h.mu.RLock()
	fn := h.onStorageChanged
	h.mu.RUnlock()
	if fn != nil {
		fn(auth, key)
	}
}

func (h *HostCallbackHub) notifyAuthChanged(auth *PluginSessionAuth, key string) {
	if h == nil || auth == nil {
		return
	}
	h.mu.RLock()
	fn := h.onAuthChanged
	h.mu.RUnlock()
	if fn != nil {
		fn(auth, key)
	}
}

func (h *HostCallbackHub) notifyRefreshActivation(pluginID string) {
	if h == nil || strings.TrimSpace(pluginID) == "" {
		return
	}
	h.mu.RLock()
	fn := h.onRefreshActivation
	h.mu.RUnlock()
	if fn != nil {
		fn(strings.TrimSpace(pluginID))
	}
}

// readPluginSettingForActivation 在 storageMu 持锁保护下只读读取插件私有设置原始 JSON，供静态激活规则求值器使用（design/0102）。
func (h *HostCallbackHub) readPluginSettingForActivation(dataDir, key string) (string, bool) {
	if h == nil || strings.TrimSpace(dataDir) == "" || strings.TrimSpace(key) == "" {
		return "", false
	}
	h.storageMu.Lock()
	doc, err := loadPluginSettingsDoc(dataDir)
	h.storageMu.Unlock()
	if err != nil || doc == nil {
		return "", false
	}
	ent, ok := doc.Entries[key]
	if !ok {
		return "", false
	}
	return ent.ValueJSON, true
}

// hasPluginSecretForActivation 在 authMu 持锁保护下核验插件隔离 secrets.json 中是否存在非空凭据（design/0102）；
// 对内置 verdor-github 的 github_token 同时复用宿主机已登录 gh CLI 探测口径。
func (h *HostCallbackHub) hasPluginSecretForActivation(ctx context.Context, pluginID, dataDir, secretKey string) bool {
	if h == nil || strings.TrimSpace(secretKey) == "" {
		return false
	}
	if strings.TrimSpace(dataDir) != "" {
		h.authMu.Lock()
		secrets, err := LoadPluginSecrets(dataDir)
		h.authMu.Unlock()
		if err == nil {
			if val, ok := secrets[secretKey]; ok && strings.TrimSpace(val) != "" {
				return true
			}
		}
	}
	if pluginID == ghCLIPluginID && secretKey == ghCLISecretKey {
		snap, disabled := h.resolveGHCLIAuthForDataDir(ctx, dataDir)
		if !disabled && snap.Available && strings.TrimSpace(snap.Token) != "" {
			return true
		}
	}
	return false
}

// SetActionApprovalBroker 注入宿主独立动作审批管理器（供 Wave 2/4 受控写操作与投递使用）。
func (h *HostCallbackHub) SetActionApprovalBroker(b *PluginActionApprovalBroker) {
	h.mu.Lock()
	h.approvals = b
	h.mu.Unlock()
}

// RevokePluginTokens 立即吊销指定插件（含全局或特定工作区作用域）的全部活跃回调令牌，返回吊销数量。
func (h *HostCallbackHub) RevokePluginTokens(workspaceRoot, pluginID string) int {
	ws := strings.TrimSpace(workspaceRoot)
	pid := strings.TrimSpace(pluginID)
	if pid == "" {
		return 0
	}
	removed := 0
	h.mu.Lock()
	for tok, auth := range h.tokens {
		if auth == nil || auth.PluginID != pid {
			continue
		}
		if ws == "" || strings.TrimSpace(auth.WorkspaceRoot) == ws {
			delete(h.tokens, tok)
			removed++
		}
	}
	h.mu.Unlock()
	h.proposalMu.Lock()
	for id, prop := range h.editProposals {
		if prop == nil || prop.pluginID != pid {
			continue
		}
		if ws == "" || strings.TrimSpace(prop.workspaceRoot) == ws {
			prop.newContent = ""
			delete(h.editProposals, id)
		}
	}
	h.proposalMu.Unlock()
	h.clearPluginWindowState(ws, pid)
	return removed
}

// RevokeToken 吊销指定的插件回调令牌；传入空串时静默返回。
func (h *HostCallbackHub) RevokeToken(token string) {
	if token == "" {
		return
	}
	h.mu.Lock()
	delete(h.tokens, token)
	h.mu.Unlock()
}

// UpdateTokenScope 以无竞态克隆方式更新活跃回调令牌的 InvocationScope，
// 确保复用的热 gRPC 插件子进程每次回调均严格绑定当前调用作用域；
// 草稿作用域下显式清空 ProjectID / BoundSessionID 并深拷贝 DraftMounts 防热进程串味（design/0102）。
func (h *HostCallbackHub) UpdateTokenScope(token string, scope InvocationScope) {
	if token == "" {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	existing := h.tokens[token]
	if existing == nil {
		return
	}
	cp := *existing
	cp.GrantedPermissions = append([]string(nil), existing.GrantedPermissions...)
	if scope.IsDraftScope {
		cp.Scope = InvocationScope{
			ProjectID:        "",
			BoundSessionID:   "",
			AllowedMountIDs:  append([]string(nil), scope.AllowedMountIDs...),
			TargetArtifactID: "",
			GrantRevision:    existing.Scope.GrantRevision,
			IsDraftScope:     true,
			DraftMounts:      cloneDraftMounts(scope.DraftMounts),
		}
	} else {
		cp.Scope = InvocationScope{
			ProjectID:        strings.TrimSpace(scope.ProjectID),
			BoundSessionID:   strings.TrimSpace(scope.BoundSessionID),
			AllowedMountIDs:  append([]string(nil), scope.AllowedMountIDs...),
			TargetArtifactID: strings.TrimSpace(scope.TargetArtifactID),
			GrantRevision:    existing.Scope.GrantRevision,
			IsDraftScope:     false,
			DraftMounts:      nil,
		}
	}
	if scope.GrantRevision > cp.Scope.GrantRevision {
		cp.Scope.GrantRevision = scope.GrantRevision
	}
	h.tokens[token] = &cp
}

// IssueToken 为 auth 签发 256 位随机十六进制回调令牌，用于校验来自 gRPC 子进程的入站请求。
func (h *HostCallbackHub) IssueToken(auth *PluginSessionAuth) (string, error) {
	if auth == nil || auth.Manifest == nil {
		return "", errors.New("plugin session auth requires manifest")
	}
	var raw [32]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("generate plugin token: %w", err)
	}
	tok := hex.EncodeToString(raw[:])
	cp := *auth
	cp.GrantedPermissions = append([]string(nil), auth.GrantedPermissions...)
	cp.Scope.AllowedMountIDs = append([]string(nil), auth.Scope.AllowedMountIDs...)
	cp.Scope.DraftMounts = cloneDraftMounts(auth.Scope.DraftMounts)
	if cp.Scope.IsDraftScope {
		cp.Scope.ProjectID = ""
		cp.Scope.BoundSessionID = ""
		cp.Scope.TargetArtifactID = ""
	}

	h.mu.Lock()
	h.tokens[tok] = &cp
	h.mu.Unlock()
	return tok, nil
}

// HttpFetch 校验 gRPC 入站令牌后委托 [HostCallbackHub.HttpFetchForAuth] 执行受控 HTTP 代理请求。
func (h *HostCallbackHub) HttpFetch(ctx context.Context, req *pluginv1.HttpFetchRequest) (*pluginv1.HttpFetchResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.HttpFetchForAuth(ctx, auth, req)
}

// GetSecret 校验 gRPC 入站令牌后委托 [HostCallbackHub.GetSecretForAuth] 读取插件隔离密钥。
func (h *HostCallbackHub) GetSecret(ctx context.Context, req *pluginv1.GetSecretRequest) (*pluginv1.GetSecretResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.GetSecretForAuth(ctx, auth, req)
}

// GetSetting 校验 gRPC 入站令牌后委托 [HostCallbackHub.GetSettingForAuth] 读取插件配置项。
func (h *HostCallbackHub) GetSetting(ctx context.Context, req *pluginv1.GetSettingRequest) (*pluginv1.GetSettingResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.GetSettingForAuth(ctx, auth, req)
}

// EmitUiEffect 校验 gRPC 入站令牌后委托 [HostCallbackHub.EmitUiEffectForAuth] 广播界面副作用与补丁。
func (h *HostCallbackHub) EmitUiEffect(ctx context.Context, req *pluginv1.EmitUiEffectRequest) (*pluginv1.EmitUiEffectResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.EmitUiEffectForAuth(ctx, auth, req)
}

// SendSessionPrompt 校验 gRPC 入站令牌后委托 [HostCallbackHub.SendSessionPromptForAuth] 向会话投递提示词。
func (h *HostCallbackHub) SendSessionPrompt(ctx context.Context, req *pluginv1.SendSessionPromptRequest) (*pluginv1.SendSessionPromptResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.SendSessionPromptForAuth(ctx, auth, req)
}

// SetSetting 校验 gRPC 入站令牌后委托 [HostCallbackHub.SetSettingForAuth] 写入插件私有非敏感配置项。
func (h *HostCallbackHub) SetSetting(ctx context.Context, req *pluginv1.SetSettingRequest) (*pluginv1.SetSettingResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.SetSettingForAuth(ctx, auth, req)
}

// DeleteSetting 校验 gRPC 入站令牌后委托 [HostCallbackHub.DeleteSettingForAuth] 删除插件私有配置项。
func (h *HostCallbackHub) DeleteSetting(ctx context.Context, req *pluginv1.DeleteSettingRequest) (*pluginv1.DeleteSettingResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.DeleteSettingForAuth(ctx, auth, req)
}

// ListSettings 校验 gRPC 入站令牌后委托 [HostCallbackHub.ListSettingsForAuth] 列举插件私有配置项。
func (h *HostCallbackHub) ListSettings(ctx context.Context, req *pluginv1.ListSettingsRequest) (*pluginv1.ListSettingsResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.ListSettingsForAuth(ctx, auth, req)
}

// EmitPluginLog 校验 gRPC 入站令牌后委托 [HostCallbackHub.EmitPluginLogForAuth] 归档插件结构化日志。
func (h *HostCallbackHub) EmitPluginLog(ctx context.Context, req *pluginv1.EmitPluginLogRequest) (*pluginv1.EmitPluginLogResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.EmitPluginLogForAuth(ctx, auth, req)
}

// ==============================
// 私有入站鉴权、作用域边界与结构化错误辅助
// ==============================

func (a *PluginSessionAuth) hasAbilityAndPermission(ability, perm string) bool {
	if a == nil || a.Manifest == nil {
		return false
	}
	if !a.Manifest.HasUsedAbility(ability) {
		return false
	}
	if perm == "" {
		return true
	}
	return a.Manifest.HasPermission(perm) && slices.Contains(a.GrantedPermissions, perm)
}

// hasNetworkHostPermission 校验插件是否声明并获授允许访问 targetHost 的 `network:<host>` 或受限子域通配 `network:*.<domain>` 权限。
func (a *PluginSessionAuth) hasNetworkHostPermission(targetHost string) bool {
	if a == nil || a.Manifest == nil {
		return false
	}
	if !a.Manifest.HasUsedAbility(pluginsdk.AbilityHostHTTP) {
		return false
	}
	for _, perm := range a.Manifest.Permissions {
		if MatchNetworkHostPermission(perm, targetHost) && slices.Contains(a.GrantedPermissions, perm) {
			return true
		}
	}
	return false
}

// resolveSessionID 按 InvocationScope 校验或回退目标 session_id；跨绑定会话访问返回 SCOPE_MISMATCH。
func (a *PluginSessionAuth) resolveSessionID(requested string) (string, error) {
	reqID := strings.TrimSpace(requested)
	bound := strings.TrimSpace(a.Scope.BoundSessionID)
	if bound != "" {
		if reqID != "" && reqID != bound {
			return "", pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH,
				fmt.Sprintf("requested session %q does not match bound invocation scope session", reqID))
		}
		return bound, nil
	}
	if reqID == "" {
		return "", pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "session_id is required")
	}
	return reqID, nil
}

// resolveProjectID 按 InvocationScope 校验或回退目标 project_id；跨授权项目访问返回 SCOPE_MISMATCH。
func (a *PluginSessionAuth) resolveProjectID(requested string) (string, error) {
	reqID := strings.TrimSpace(requested)
	bound := strings.TrimSpace(a.Scope.ProjectID)
	if bound != "" {
		if reqID != "" && reqID != bound {
			return "", pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH,
				fmt.Sprintf("requested project %q does not match bound invocation scope project", reqID))
		}
		return bound, nil
	}
	return reqID, nil
}

// resolveMountID 按 InvocationScope.AllowedMountIDs 校验目标 mount_id；越权访问返回 SCOPE_MISMATCH。
func (a *PluginSessionAuth) resolveMountID(requested string) (string, error) {
	reqID := strings.TrimSpace(requested)
	if !a.Scope.IsDraftScope && strings.HasPrefix(reqID, "draft:") {
		return "", pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH,
			fmt.Sprintf("draft mount %q is forbidden outside welcome draft scope", reqID))
	}
	if len(a.Scope.AllowedMountIDs) > 0 {
		if reqID == "" {
			if len(a.Scope.AllowedMountIDs) == 1 {
				return a.Scope.AllowedMountIDs[0], nil
			}
			return "", pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "mount_id is required when multiple mounts are attached")
		}
		if !slices.Contains(a.Scope.AllowedMountIDs, reqID) {
			return "", pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH,
				fmt.Sprintf("mount %q is outside plugin invocation scope", reqID))
		}
		return reqID, nil
	}
	if a.Scope.IsDraftScope {
		if reqID != "" {
			return "", pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH,
				fmt.Sprintf("mount %q is outside empty welcome draft scope", reqID))
		}
		return "", pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_FAILED_PRECONDITION,
			"no project is selected in welcome draft scope")
	}
	if reqID == "" {
		return "", pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "mount_id is required")
	}
	return reqID, nil
}

func (h *HostCallbackHub) checkAuthActive(auth *PluginSessionAuth) error {
	if auth == nil || auth.Manifest == nil {
		return pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED, "plugin session auth is missing")
	}
	h.mu.RLock()
	checker := h.grantRevChecker
	h.mu.RUnlock()
	if checker != nil && auth.Scope.GrantRevision > 0 {
		currentRev := checker(auth.WorkspaceRoot, auth.PluginID)
		if currentRev > auth.Scope.GrantRevision {
			return pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
				fmt.Sprintf("plugin %q grant revision revoked (token=%d current=%d)", auth.PluginID, auth.Scope.GrantRevision, currentRev))
		}
	}
	return nil
}

// rejectIfDraftScope 在欢迎态多项目只读草稿作用域下统一阻断会话、投递、产物、写操作、后台任务与事件订阅回调，
// 返回结构化 PLUGIN_ERROR_CODE_FAILED_PRECONDITION（design/0102）。
func rejectIfDraftScope(auth *PluginSessionAuth) error {
	if auth != nil && auth.Scope.IsDraftScope {
		return pluginErr(
			pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_FAILED_PRECONDITION,
			"operation is forbidden in ephemeral welcome draft scope without an active session",
		)
	}
	return nil
}

func pluginErr(code pluginv1.PluginErrorCode, msg string) error {
	return pluginsdk.StatusError(&pluginv1.PluginErrorInfo{
		Code:    code,
		Message: msg,
	})
}

func pluginErrInfo(info *pluginv1.PluginErrorInfo) error {
	return pluginsdk.StatusError(info)
}

func extractPluginErr(err error) *pluginv1.PluginErrorInfo {
	return pluginsdk.ExtractPluginError(err)
}

func (h *HostCallbackHub) authenticateContext(ctx context.Context) (*PluginSessionAuth, error) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return nil, status.Error(codes.Unauthenticated, "missing plugin callback metadata")
	}
	vals := md.Get(pluginsdk.MetadataPluginToken)
	if len(vals) == 0 || strings.TrimSpace(vals[0]) == "" {
		return nil, status.Error(codes.Unauthenticated, "missing x-verdor-plugin-token")
	}
	h.mu.RLock()
	auth := h.tokens[vals[0]]
	h.mu.RUnlock()
	if auth == nil {
		return nil, status.Error(codes.Unauthenticated, "invalid or revoked plugin token")
	}
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	return auth, nil
}
