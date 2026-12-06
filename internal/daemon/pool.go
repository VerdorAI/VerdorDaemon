package daemon

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/background"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// PoolOption 用于配置 [DaemonCorePool] 的可选运行时能力。
type PoolOption func(*DaemonCorePool)

// WithProjectManager 注入虚拟项目管理器并自动向其注册活跃 Turn 写锁检查回调。
func WithProjectManager(pm contracts.ProjectManager) PoolOption {
	return func(p *DaemonCorePool) {
		p.projects = pm
	}
}

// WithSkillRegistry 注入多源动态 Skill 注册表，用于会话开局软链投射、聊中热开关与 Turn 增量索引。
func WithSkillRegistry(reg contracts.SkillRegistry) PoolOption {
	return func(p *DaemonCorePool) {
		p.skills = reg
	}
}

// WithMCPBridge 注入单进程 Loopback `verdor-mcp-bridge` 聚合网关，用于会话级一次性 Token 签发与吊销。
func WithMCPBridge(bridge contracts.MCPBridge) PoolOption {
	return func(p *DaemonCorePool) {
		p.mcpBridge = bridge
	}
}

// WithShimBinaryPath 覆盖向外部 ACP 注入 `stdio` shim 时使用的 `verdor` 可执行文件路径（默认 os.Executable）。
func WithShimBinaryPath(path string) PoolOption {
	return func(p *DaemonCorePool) {
		p.shimBinaryPath = strings.TrimSpace(path)
	}
}

// WithScopeArbiter 注入单层 SubSession 作用域仲裁与父子同开/级联卸载执行器。
func WithScopeArbiter(arbiter contracts.ScopeArbiter) PoolOption {
	return func(p *DaemonCorePool) {
		p.scopeArbiter = arbiter
	}
}

// SessionTitleSuggester 为平台内置高阶自动标题能力定义最小解耦接口（由 internal/platformai 实现）。
type SessionTitleSuggester interface {
	SuggestSessionTitle(ctx context.Context, firstUserPrompt string) (string, error)
}

// WithTitleSuggester 注入平台内置会话标题生成服务（未启用时自动静默跳过）。
func WithTitleSuggester(suggester SessionTitleSuggester) PoolOption {
	return func(p *DaemonCorePool) {
		p.titleSuggester = suggester
	}
}

// WithMaxSubSessionsPerParent 覆盖单个顶层父会话允许并发活跃（running/waiting_approval）的子会话数量上限。
// 传入小于等于 0 的值时保持默认值 [contracts.DefaultMaxSubSessionsPerParent]。
func WithMaxSubSessionsPerParent(n int) PoolOption {
	return func(p *DaemonCorePool) {
		if n > 0 {
			p.maxSubSessionsPerParent = n
		}
	}
}

// CorePoolConfig 定义构造 [DaemonCorePool] 所需的全部子系统依赖与运行参数。
type CorePoolConfig struct {
	Store                   contracts.Store               // 持久化存储接口；为 nil 时仅保留内存态会话且禁用快照与重启恢复
	Config                  contracts.ConfigManager       // 配置管理器，用于读取默认模型与全局指令快照
	Workspace               contracts.WorkspaceManager    // 工作区管理器，用于校验根目录与管理 Git Worktree
	Projects                contracts.ProjectManager      // 虚拟项目与项目库管理器；为 nil 时保持存量单仓会话行为
	ScopeArbiter            contracts.ScopeArbiter        // 单层 SubSession 作用域仲裁与父子同步扩权执行器
	MaxSubSessionsPerParent int                           // 单父会话允许并发活跃的子会话上限；小于等于 0 时采用默认 8
	Skills                  contracts.SkillRegistry       // 动态 Skill 注册表；为 nil 时保留旧版静态工作区扫描行为
	MCPBridge               contracts.MCPBridge           // 会话作用域 verdor-mcp-bridge 聚合网关；为 nil 时跳过网关 Token 签发
	ShimBinaryPath          string                        // 可选的 `verdor mcp-bridge` shim 二进制路径覆盖；为空时默认取 os.Executable()
	Harnesses               contracts.HarnessProvider     // Harness 执行引擎提供者，用于打开或恢复会话执行驱动
	Plugins                 contracts.PluginToolRuntime   // 插件 AI 工具运行时，可于构造后通过 SetPluginRuntime 注入
	Background              *background.BackgroundManager // 后台 PTY 任务管理器，在会话删除及池关闭时负责级联终止任务
	NoticeBus               *NoticeBus                    // 全局通知总线；为 nil 时构造内部默认实例
	DaemonEpoch             string                        // 当前守护进程启动纪元标识
	HeartbeatInterval       time.Duration                 // 会话流与通知流心跳间隔；小于等于 0 时采用各组件默认值
	SubscriberBufSize       int                           // 会话订阅者有界发送队列容量；小于等于 0 时采用 [SessionSubscriberQueueSize]
}

// DaemonCorePool 是 VerdorDaemon 多会话运行时的核心总控池。
//
// 它统一管理活跃的 [SessionActor] 注册表、[ApprovalBroker]、[background.BackgroundManager]
// 与 [NoticeBus]，并实现会话的创建、查询、快照读取、懒加载恢复、级联删除与全局关闭。
// 所有导出方法均通过读写锁或委托到对应线程安全子组件以支持并发调用。
type DaemonCorePool struct {
	store                   contracts.Store               // SQLite 持久化存储契约
	config                  contracts.ConfigManager       // 全局配置管理器
	workspace               contracts.WorkspaceManager    // 工作区与 Git Worktree 管理器
	projects                contracts.ProjectManager      // 虚拟项目与项目库管理器（受 mu 保护）
	scopeArbiter            contracts.ScopeArbiter        // SubSession 作用域仲裁器（受 mu 保护）
	maxSubSessionsPerParent int                           // 单父活跃子会话并发上限（受 mu 保护）
	skills                  contracts.SkillRegistry       // 多源动态 Skill 注册表（受 mu 保护）
	mcpBridge               contracts.MCPBridge           // Loopback verdor-mcp-bridge 聚合网关（受 mu 保护）
	shimBinaryPath          string                        // stdio shim 可执行文件路径覆盖（受 mu 保护）
	harnesses               contracts.HarnessProvider     // Harness 执行引擎提供者
	plugins                 contracts.PluginToolRuntime   // 插件 AI 工具发现与执行运行时（受 mu 保护）
	background              *background.BackgroundManager // 后台 PTY 进程管理器
	noticeBus               *NoticeBus                    // 守护进程全局通知总线
	approvals               *ApprovalBroker               // 跨端工具审批 First-Decision-Wins 仲裁器
	titleSuggester          SessionTitleSuggester         // 可选平台内置高阶能力：首轮自动生成会话标题（静默降级）
	daemonEpoch             string                        // 当前守护进程启动纪元标识
	heartbeatInterval       time.Duration                 // 订阅流保活心跳周期
	subscriberBufSize       int                           // 会话订阅者有界通道大小

	mu                    sync.RWMutex                             // 保护 actors、openingSessions、restoring、plugins、projects、scopeArbiter、skills、mcpBridge 与 closed 状态
	actors                map[string]*SessionActor                 // 当前已激活的会话 Actor 映射表（以 sessionID 为键）
	openingSessions       map[string]openingSessionContext         // 建会握手期只读上下文表（供 ACP session/new 回调查询）
	restoring             map[string]*restoreActorCall             // 按 sessionID 单飞协调历史会话恢复，避免并发重复签发/吊销 Token
	closed                bool                                     // 标记池是否已进入关闭状态
	mountApprovalsMu      sync.Mutex                               // 保护内置 request_project_mount 待审批调用表
	mountApprovals        map[string]*pendingProjectMountApproval  // 按 approvalID 索引的待裁决挂载工具调用
	spawnApprovalsMu      sync.Mutex                               // 保护 spawn_subsession 越界挂载待审批调用表
	spawnApprovals        map[string]*pendingSpawnSubSessionApproval // 按 approvalID 索引的待裁决派生子会话越界审批
	pluginApprovalsMu     sync.Mutex                               // 保护经 MCP Bridge 调用的需审批插件工具等待表
	pluginApprovals       map[string]*pendingPluginToolApproval    // 按 approvalID 索引的待裁决插件工具调用
	extMCPApprovalsMu     sync.Mutex                               // 保护经 MCP Bridge 调用的托管外部 MCP 工具审批等待表
	extMCPApprovals       map[string]*pendingExternalMCPApproval   // 按 approvalID 索引的待裁决外部 MCP 工具调用
	subSessionSummariesMu sync.RWMutex                             // 保护子会话终态轻量摘要缓存
	subSessionSummaries   map[string]subSessionOutcomeSummary      // 按 subSessionID 缓存最近完成/失败/取消摘要
	subQuotaMu            sync.Mutex                               // 保护单父并发子会话名额预留表与父会话删除阻断表
	reservingChildren     map[string]int                           // 按 parentSessionID 计数正在创建或复活中的子会话预留名额
	deletingParents       map[string]int                           // 按 parentSessionID 计数正在级联删除中的父会话，阻断并发新派生
}

type openingSessionContext struct {
	projectID       string
	workspaceRoot   string
	projectionDir   string
	parentSessionID string
	subSessionDepth uint32
}

type subSessionOutcomeSummary struct {
	State       string
	Summary     string
	UpdatedAtMs int64
}

type restoreActorCall struct {
	done  chan struct{}
	actor *SessionActor
	err   error
}

// NewDaemonCorePool 根据 cfg 与可选的 [PoolOption] 创建并初始化一个 [DaemonCorePool] 实例。
//
// 若 cfg.NoticeBus 为 nil，将自动按 cfg.DaemonEpoch 与 cfg.HeartbeatInterval 创建新的 [NoticeBus]；
// 同时内部自动初始化共享的 [ApprovalBroker]。若通过配置或 [WithProjectManager] 注入了
// [contracts.ProjectManager]，会自动注册活跃 Turn 写锁检查回调 [DaemonCorePool.HasActiveWriteOnProject]。
func NewDaemonCorePool(cfg CorePoolConfig, opts ...PoolOption) *DaemonCorePool {
	noticeBus := cfg.NoticeBus
	if noticeBus == nil {
		noticeBus = NewNoticeBus(cfg.DaemonEpoch, cfg.HeartbeatInterval)
	}
	maxSubSessions := cfg.MaxSubSessionsPerParent
	if maxSubSessions <= 0 {
		maxSubSessions = contracts.DefaultMaxSubSessionsPerParent
	}
	pool := &DaemonCorePool{
		store:                   cfg.Store,
		config:                  cfg.Config,
		workspace:               cfg.Workspace,
		projects:                cfg.Projects,
		scopeArbiter:            cfg.ScopeArbiter,
		maxSubSessionsPerParent: maxSubSessions,
		skills:                  cfg.Skills,
		mcpBridge:               cfg.MCPBridge,
		shimBinaryPath:          strings.TrimSpace(cfg.ShimBinaryPath),
		harnesses:               cfg.Harnesses,
		plugins:                 cfg.Plugins,
		background:              cfg.Background,
		noticeBus:               noticeBus,
		approvals:               NewApprovalBroker(cfg.Store),
		daemonEpoch:             cfg.DaemonEpoch,
		heartbeatInterval:       cfg.HeartbeatInterval,
		subscriberBufSize:       cfg.SubscriberBufSize,
		actors:                  make(map[string]*SessionActor),
		openingSessions:         make(map[string]openingSessionContext),
		restoring:               make(map[string]*restoreActorCall),
		mountApprovals:          make(map[string]*pendingProjectMountApproval),
		spawnApprovals:          make(map[string]*pendingSpawnSubSessionApproval),
		pluginApprovals:         make(map[string]*pendingPluginToolApproval),
		extMCPApprovals:         make(map[string]*pendingExternalMCPApproval),
		subSessionSummaries:     make(map[string]subSessionOutcomeSummary),
		reservingChildren:       make(map[string]int),
		deletingParents:         make(map[string]int),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(pool)
		}
	}
	if pool.maxSubSessionsPerParent <= 0 {
		pool.maxSubSessionsPerParent = contracts.DefaultMaxSubSessionsPerParent
	}
	pool.approvals.SetParentChecker(pool.isDirectParentSession)
	if pool.projects != nil {
		pool.projects.SetActiveWriteChecker(pool.HasActiveWriteOnProject)
	}
	return pool
}

// NoticeBus 返回当前池关联的全局 [NoticeBus] 实例。
func (p *DaemonCorePool) NoticeBus() *NoticeBus {
	return p.noticeBus
}

// Approvals 返回当前池共享的 [ApprovalBroker] 审批仲裁器。
func (p *DaemonCorePool) Approvals() *ApprovalBroker {
	return p.approvals
}

// SetPluginRuntime 动态挂载或替换用于向会话注入授权 AI 工具的 [contracts.PluginToolRuntime]。
func (p *DaemonCorePool) SetPluginRuntime(rt contracts.PluginToolRuntime) {
	p.mu.Lock()
	p.plugins = rt
	p.mu.Unlock()
}

// SetProjectManager 动态挂载或替换虚拟项目管理器，并自动向其注册活跃写锁检查回调。
func (p *DaemonCorePool) SetProjectManager(pm contracts.ProjectManager) {
	p.mu.Lock()
	p.projects = pm
	p.mu.Unlock()
	if pm != nil {
		pm.SetActiveWriteChecker(p.HasActiveWriteOnProject)
	}
}

// SetScopeArbiter 动态挂载或替换单层 SubSession 作用域仲裁器。
func (p *DaemonCorePool) SetScopeArbiter(arbiter contracts.ScopeArbiter) {
	p.mu.Lock()
	p.scopeArbiter = arbiter
	p.mu.Unlock()
}

// ScopeArbiter 返回当前池挂载的 [contracts.ScopeArbiter]；未配置时返回 nil。
func (p *DaemonCorePool) ScopeArbiter() contracts.ScopeArbiter {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.scopeArbiter
}

func (p *DaemonCorePool) maxSubSessionsLimit() int {
	p.mu.RLock()
	limit := p.maxSubSessionsPerParent
	p.mu.RUnlock()
	if limit <= 0 {
		return contracts.DefaultMaxSubSessionsPerParent
	}
	return limit
}

// SetSkillRegistry 动态挂载或替换多源动态 Skill 注册表。
func (p *DaemonCorePool) SetSkillRegistry(reg contracts.SkillRegistry) {
	p.mu.Lock()
	p.skills = reg
	p.mu.Unlock()
}

// SkillRegistry 返回当前池挂载的 [contracts.SkillRegistry]；未配置时返回 nil。
func (p *DaemonCorePool) SkillRegistry() contracts.SkillRegistry {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.skills
}

// SetMCPBridge 动态挂载或替换会话作用域 `verdor-mcp-bridge` 聚合网关。
func (p *DaemonCorePool) SetMCPBridge(bridge contracts.MCPBridge) {
	p.mu.Lock()
	p.mcpBridge = bridge
	p.mu.Unlock()
}

// MCPBridge 返回当前池挂载的 [contracts.MCPBridge]；未配置时返回 nil。
func (p *DaemonCorePool) MCPBridge() contracts.MCPBridge {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.mcpBridge
}

// SetShimBinaryPath 设置向外部 ACP 注入 stdio shim 时使用的 `verdor` 可执行文件路径。
func (p *DaemonCorePool) SetShimBinaryPath(path string) {
	p.mu.Lock()
	p.shimBinaryPath = strings.TrimSpace(path)
	p.mu.Unlock()
}

func (p *DaemonCorePool) resolveShimBinaryPath() string {
	p.mu.RLock()
	override := p.shimBinaryPath
	p.mu.RUnlock()
	if override != "" {
		return override
	}
	if exe, err := os.Executable(); err == nil && strings.TrimSpace(exe) != "" {
		return exe
	}
	return "verdor"
}

// HasActiveWriteOnProject 检查绑定到指定 projectID 的任一活跃 [SessionActor] 是否存在进行中的 Turn。
// 该方法供 [contracts.ProjectManager] 在热切 Worktree 或摘除挂载前执行写冲突保护。
func (p *DaemonCorePool) HasActiveWriteOnProject(_ context.Context, projectID, _ string) (bool, string, error) {
	if projectID == "" {
		return false, "", nil
	}
	p.mu.RLock()
	actors := make([]*SessionActor, 0, len(p.actors))
	for _, a := range p.actors {
		if a != nil && a.ProjectID() == projectID {
			actors = append(actors, a)
		}
	}
	p.mu.RUnlock()

	for _, a := range actors {
		if turnID := a.ActiveTurnID(); turnID != "" {
			return true, turnID, nil
		}
	}
	return false, "", nil
}

// hasOtherActiveWriteOnProject 检查绑定到 projectID、且除 excludeSessionID 之外的其他会话是否存在进行中的 Turn。
func (p *DaemonCorePool) hasOtherActiveWriteOnProject(projectID, excludeSessionID string) (bool, string) {
	if projectID == "" {
		return false, ""
	}
	p.mu.RLock()
	actors := make([]*SessionActor, 0, len(p.actors))
	for sid, a := range p.actors {
		if a != nil && sid != excludeSessionID && a.ProjectID() == projectID {
			actors = append(actors, a)
		}
	}
	p.mu.RUnlock()

	for _, a := range actors {
		if turnID := a.ActiveTurnID(); turnID != "" {
			return true, turnID
		}
	}
	return false, ""
}

// NotifyProjectTopologyChanged 向绑定该 projectID 的所有活跃 [SessionActor] 排队下一次 Turn 的
// `[Project Topology Update]` 声明，并刷新会话缓存与持久化工作区元数据。
func (p *DaemonCorePool) NotifyProjectTopologyChanged(projectID, summary string) {
	if projectID == "" {
		return
	}
	pm := p.projectManager()
	var latest *contracts.ProjectDetails
	if pm != nil {
		if details, err := pm.GetProject(context.Background(), projectID); err == nil {
			latest = details
		}
	}

	p.mu.RLock()
	actors := make([]*SessionActor, 0, len(p.actors))
	for _, a := range p.actors {
		if a != nil && a.ProjectID() == projectID {
			actors = append(actors, a)
		}
	}
	p.mu.RUnlock()

	for _, a := range actors {
		a.QueueTopologyUpdate(summary, latest)
	}

	// 联动动态 Skill 注册表：失效该项目发现缓存，刷新活跃会话 Skill 差集与通道 A 软链投射。
	if reg := p.SkillRegistry(); reg != nil {
		reg.InvalidateProject(projectID)
		projDir := ""
		if latest != nil && latest.Project != nil {
			projDir = latest.Project.ProjectionDir
		}
		for _, a := range actors {
			_, _ = reg.ResolveSessionSkills(context.Background(), a.sessionID, projectID, a.WorkspaceRoot())
			if projDir != "" {
				_, _ = reg.ProjectSessionSkills(context.Background(), a.sessionID, projectID, projDir)
			}
		}
	}

	if latest != nil && p.store != nil {
		p.refreshStoredSessionsForProject(context.Background(), projectID, latest)
	}
}

// SendPluginSessionPrompt 代表已授权插件向指定会话投递一条提示词回合或 UI 引用提示。
//
// 当 quoteOnly 为 true 时，仅在全局通知总线上发布一条 PluginUiEffectNotice 提示气泡而不提交 AI 回合，
// 返回空的 turnID；当 quoteOnly 为 false 时，要求 sessionID 非空并转换为幂等的 SubmitTurn 指令执行。
func (p *DaemonCorePool) SendPluginSessionPrompt(
	ctx context.Context,
	pluginID, sessionID, prompt string,
	mentions []string,
	quoteOnly bool,
) (string, error) {
	if quoteOnly {
		// 仅引用模式只触发界面通知效果，不在会话中提交新的 AI 回合。
		if p.noticeBus != nil {
			p.noticeBus.PublishPluginUiEffect(&corev1.PluginUiEffectNotice{
				PluginId:     pluginID,
				ToastMessage: prompt,
				ToastLevel:   "info",
			})
		}
		return "", nil
	}
	if sessionID == "" {
		return "", status.Error(codes.InvalidArgument, "session_id is required when sending a turn from a plugin")
	}
	resp, err := p.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sessionID,
		ClientCmdId: "plugin_" + pluginID + "_" + uuid.NewString(),
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{
				Prompt:   prompt,
				Mentions: mentions,
			},
		},
	})
	if err != nil {
		return "", err
	}
	return resp.GetTurnId(), nil
}

// Close 幂等地优雅关闭所有活跃的 [SessionActor]、终止受管后台 PTY 任务并关闭 [NoticeBus]。
func (p *DaemonCorePool) Close(ctx context.Context) error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	actors := make([]*SessionActor, 0, len(p.actors))
	for _, a := range p.actors {
		actors = append(actors, a)
	}
	p.actors = make(map[string]*SessionActor)
	p.mu.Unlock()

	p.cancelAllPendingMountApprovals()
	p.cancelAllPendingSpawnApprovals()
	p.cancelAllPendingPluginApprovals()
	p.cancelAllPendingExternalMCPApprovals()

	bridge := p.MCPBridge()
	skills := p.SkillRegistry()
	cleanedProjDirs := make(map[string]struct{})

	var errs []error
	for _, a := range actors {
		if err := a.Close(ctx); err != nil {
			errs = append(errs, err)
		}
		if bridge != nil {
			bridge.RevokeSession(a.sessionID)
		}
		if skills != nil {
			projDir := ""
			if pd := a.currentProjectionDir(); pd != "" {
				if _, already := cleanedProjDirs[pd]; !already {
					cleanedProjDirs[pd] = struct{}{}
					projDir = pd
				}
			}
			_ = skills.CleanupSessionSkills(ctx, a.sessionID, projDir)
		}
	}
	if p.background != nil {
		if err := p.background.KillAll(); err != nil {
			errs = append(errs, err)
		}
	}
	if p.noticeBus != nil {
		p.noticeBus.Close()
	}
	return errors.Join(errs...)
}

// ==============================
// 私有运行时查询与懒加载恢复
// ==============================

func (p *DaemonCorePool) pluginRuntime() contracts.PluginToolRuntime {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.plugins
}

func (p *DaemonCorePool) projectManager() contracts.ProjectManager {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.projects
}

func (p *DaemonCorePool) refreshStoredSessionsForProject(ctx context.Context, projectID string, latest *contracts.ProjectDetails) {
	if p.store == nil || latest == nil || latest.Project == nil {
		return
	}
	recs, _, err := p.store.ListSessionsByProject(ctx, projectID, 0, 0)
	if err != nil {
		return
	}
	primary := primaryActiveMount(latest.Mounts)
	newWSRoot := ""
	newWTPath := ""
	newWTBranch := ""
	if primary != nil {
		newWSRoot = primary.OriginRootPath
		if primary.IsWorktree {
			newWTPath = primary.ActiveTargetPath
			newWTBranch = primary.ActiveWorktreeBranch
		}
	}
	for _, rec := range recs {
		if rec == nil {
			continue
		}
		targetWTPath := newWTPath
		targetWTBranch := newWTBranch
		// 子会话仅在明确拥有专属 verdor/sub-* 隔离 Worktree 且未与父会话共享时才登记 WorktreePath，
		// 严禁把借用的父 Worktree 标记为子会话归属，防止删子会话误删父物理目录。
		if rec.ParentSessionID != "" || rec.SubSessionDepth > 0 {
			if targetWTPath == "" || !isOwnedSubSessionWorktreeBranch(targetWTBranch) || p.isWorktreeOwnedOrUsedByParent(ctx, rec.ParentSessionID, targetWTPath) {
				targetWTPath = ""
				targetWTBranch = ""
			}
		}
		if rec.WorkspaceRoot == newWSRoot && rec.WorktreePath == targetWTPath && rec.WorktreeBranch == targetWTBranch {
			continue
		}
		rec.WorkspaceRoot = newWSRoot
		rec.WorktreePath = targetWTPath
		rec.WorktreeBranch = targetWTBranch
		rec.UpdatedUnixMs = currentUnixMs()
		_ = p.store.UpdateSessionMeta(ctx, rec)
	}
}

func (p *DaemonCorePool) getOrRestoreActor(ctx context.Context, sessionID string) (*SessionActor, error) {
	for {
		p.mu.RLock()
		if p.closed {
			p.mu.RUnlock()
			return nil, status.Error(codes.Unavailable, "daemon shutting down")
		}
		if actor, ok := p.actors[sessionID]; ok {
			p.mu.RUnlock()
			return actor, nil
		}
		p.mu.RUnlock()

		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			return nil, status.Error(codes.Unavailable, "daemon shutting down")
		}
		if actor, ok := p.actors[sessionID]; ok {
			p.mu.Unlock()
			return actor, nil
		}
		if p.restoring == nil {
			p.restoring = make(map[string]*restoreActorCall)
		}
		if call, inflight := p.restoring[sessionID]; inflight {
			p.mu.Unlock()
			select {
			case <-call.done:
				if call.err != nil {
					return nil, call.err
				}
				if call.actor != nil {
					return call.actor, nil
				}
				continue
			case <-ctx.Done():
				return nil, mapDomainError(ctx.Err())
			}
		}
		call := &restoreActorCall{done: make(chan struct{})}
		p.restoring[sessionID] = call
		p.mu.Unlock()

		actor, err := p.restoreActorSingleflight(ctx, sessionID)

		p.mu.Lock()
		delete(p.restoring, sessionID)
		call.actor = actor
		call.err = err
		close(call.done)
		p.mu.Unlock()
		return actor, err
	}
}

func (p *DaemonCorePool) restoreActorSingleflight(ctx context.Context, sessionID string) (*SessionActor, error) {
	if p.store == nil {
		return nil, status.Errorf(codes.NotFound, "session %q not found", sessionID)
	}
	rec, err := p.store.GetSession(ctx, sessionID)
	if err != nil {
		return nil, mapDomainError(err)
	}

	pm := p.projectManager()
	var (
		projDetails   *contracts.ProjectDetails
		reposSummary  string
		sandboxPaths  []string
		projectionDir string
	)
	if pm != nil {
		if rec.ProjectID != "" {
			if details, derr := pm.GetProject(ctx, rec.ProjectID); derr == nil && details != nil {
				projDetails = details
				if details.Project != nil {
					projectionDir = details.Project.ProjectionDir
				}
				sandboxPaths = collectSandboxAllowedPaths(details)
			}
		}
		reposSummary, _ = pm.BuildRegisteredReposSummary(ctx)
	}

	var hSess contracts.HarnessSession
	var mcpSpec *contracts.MCPBridgeSpec
	if p.harnesses != nil {
		p.prepareSessionSkills(ctx, rec.SessionID, rec.ProjectID, rec.WorkspaceRoot, projectionDir)
		isolationMode := p.resolveHarnessIsolationMode(ctx, rec.HarnessKind)
		mcpSpec, err = p.issueMCPBridgeForSession(rec.SessionID)
		if err != nil {
			return nil, mapDomainError(err)
		}

		pluginTools, pluginRT := p.composeSessionTools(ctx, rec.WorkspaceRoot, pm, rec.SubSessionDepth)
		savedMode := contracts.ExtractPermissionModeFromConfigOptions(rec.ConfigOptions)
		hSess, err = p.harnesses.OpenSession(ctx, contracts.OpenSessionOptions{
			SessionID:              rec.SessionID,
			ProjectID:              rec.ProjectID,
			WorkspaceRoot:          rec.WorkspaceRoot,
			EffectiveCWD:           rec.EffectiveCWD,
			HarnessKind:            rec.HarnessKind,
			ExternalSessionID:      rec.ExternalSessionID,
			ModelProvider:          rec.ModelProvider,
			ModelID:                rec.ModelID,
			Instruction:            rec.Instruction,
			HarnessOptions:         contracts.HarnessOptionsForPermissionMode(savedMode),
			RegisteredReposSummary: reposSummary,
			SandboxAllowedPaths:    sandboxPaths,
			PluginTools:            pluginTools,
			PluginRuntime:          pluginRT,
			IsolationMode:          isolationMode,
			MCPBridge:              mcpSpec,
		})
		if err != nil {
			p.revokeMCPBridgeTokenIfMatch(rec.SessionID, mcpSpec)
			return nil, mapDomainError(err)
		}
		if caps := hSess.Capabilities(); caps != nil {
			rec.HarnessCapabilities = caps
			if p.store != nil {
				_ = p.store.UpdateSessionMeta(ctx, rec)
			}
		}
		if cfgSess, ok := hSess.(contracts.ConfigOptionsSession); ok {
			if liveOpts := cfgSess.ConfigOptions(); len(liveOpts) > 0 {
				if savedMode != "" {
					rec.ConfigOptions = contracts.EnsureYOLOPermissionModeOption(liveOpts, savedMode)
				} else {
					rec.ConfigOptions = liveOpts
				}
				if p.store != nil {
					_ = p.store.UpdateSessionMeta(ctx, rec)
				}
			}
		}
	}

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		if hSess != nil {
			_ = hSess.Close(ctx)
		}
		p.revokeMCPBridgeTokenIfMatch(rec.SessionID, mcpSpec)
		return nil, status.Error(codes.Unavailable, "daemon shutting down")
	}
	if existing, ok := p.actors[sessionID]; ok {
		p.mu.Unlock()
		if hSess != nil {
			_ = hSess.Close(ctx)
		}
		p.revokeMCPBridgeTokenIfMatch(rec.SessionID, mcpSpec)
		return existing, nil
	}

	if projectionDir == "" && projDetails != nil && projDetails.Project != nil {
		projectionDir = projDetails.Project.ProjectionDir
	}
	// 注意：此处已持有 p.mu.Lock()，直接读取 p.skills 绝不重入 p.SkillRegistry()（避免自身死锁）。
	actor := NewSessionActor(SessionActorConfig{
		Session:                       rec,
		Harness:                       hSess,
		Store:                         p.store,
		Approvals:                     p.approvals,
		NoticeBus:                     p.noticeBus,
		Projects:                      pm,
		Skills:                        p.skills,
		ProjectionDir:                 projectionDir,
		OnResolveMountApproval:        p.resolveExternalToolApproval,
		OnResolveChildApproval:        p.notifyChildApprovalResolved,
		OnResolveChildHarnessApproval: p.resolveChildHarnessApproval,
		OnSubSessionStateChanged:      p.handleSubSessionStateChanged,
		OnListPendingApprovals:        p.listAggregatedPendingApprovalsForSession,
		OnSubSessionApprovalRequested: p.pushLiveFrameToParent,
		OnSubSessionApprovalResolved:  p.pushLiveFrameToParent,
		OnInterruptCleanupApprovals:   p.cancelSessionMemoryApprovalWaiters,
		OnReopenHarness:               p.reopenSessionHarness,
		DaemonEpoch:                   p.daemonEpoch,
		HeartbeatInterval:             p.heartbeatInterval,
		SubscriberBufSize:             p.subscriberBufSize,
	})
	p.actors[sessionID] = actor
	p.mu.Unlock()
	return actor, nil
}

// reopenSessionHarness 在不更换顶层 SessionID 与 ExternalSessionID 的前提下，
// 按新的权限/配置选项重建该会话的底层 HarnessSession（绝不在持锁状态下调用 OpenSession）。
func (p *DaemonCorePool) reopenSessionHarness(
	ctx context.Context,
	rec contracts.SessionRecord,
	extraHarnessOpts map[string]string,
) (contracts.HarnessSession, error) {
	if p.harnesses == nil {
		return nil, fmt.Errorf("%w: harness manager is not configured", contracts.ErrPreconditionFailed)
	}
	pm := p.projectManager()
	var (
		reposSummary  string
		sandboxPaths  []string
		projectionDir string
	)
	if pm != nil {
		if rec.ProjectID != "" {
			if details, derr := pm.GetProject(ctx, rec.ProjectID); derr == nil && details != nil {
				if details.Project != nil {
					projectionDir = details.Project.ProjectionDir
				}
				sandboxPaths = collectSandboxAllowedPaths(details)
			}
		}
		reposSummary, _ = pm.BuildRegisteredReposSummary(ctx)
	}

	p.prepareSessionSkills(ctx, rec.SessionID, rec.ProjectID, rec.WorkspaceRoot, projectionDir)
	isolationMode := p.resolveHarnessIsolationMode(ctx, rec.HarnessKind)
	mcpSpec, err := p.issueMCPBridgeForSession(rec.SessionID)
	if err != nil {
		return nil, err
	}

	mergedOpts := contracts.HarnessOptionsForPermissionMode(
		contracts.ExtractPermissionModeFromConfigOptions(rec.ConfigOptions),
	)
	if mergedOpts == nil && len(extraHarnessOpts) > 0 {
		mergedOpts = make(map[string]string, len(extraHarnessOpts))
	}
	for k, v := range extraHarnessOpts {
		mergedOpts[k] = v
	}

	pluginTools, pluginRT := p.composeSessionTools(ctx, rec.WorkspaceRoot, pm, rec.SubSessionDepth)
	hSess, err := p.harnesses.OpenSession(ctx, contracts.OpenSessionOptions{
		SessionID:              rec.SessionID,
		ProjectID:              rec.ProjectID,
		WorkspaceRoot:          rec.WorkspaceRoot,
		EffectiveCWD:           rec.EffectiveCWD,
		HarnessKind:            rec.HarnessKind,
		ExternalSessionID:      rec.ExternalSessionID,
		ModelProvider:          rec.ModelProvider,
		ModelID:                rec.ModelID,
		Instruction:            rec.Instruction,
		HarnessOptions:         mergedOpts,
		RegisteredReposSummary: reposSummary,
		SandboxAllowedPaths:    sandboxPaths,
		PluginTools:            pluginTools,
		PluginRuntime:          pluginRT,
		IsolationMode:          isolationMode,
		MCPBridge:              mcpSpec,
	})
	if err != nil {
		p.revokeMCPBridgeTokenIfMatch(rec.SessionID, mcpSpec)
		return nil, err
	}
	return hSess, nil
}

func (p *DaemonCorePool) revokeMCPBridgeTokenIfMatch(sessionID string, spec *contracts.MCPBridgeSpec) {
	if spec == nil {
		return
	}
	b := p.MCPBridge()
	if b == nil {
		return
	}
	if matcher, ok := b.(interface{ RevokeSessionIfMatch(sessionID, token string) bool }); ok && spec.Token != "" {
		matcher.RevokeSessionIfMatch(sessionID, spec.Token)
		return
	}
	b.RevokeSession(sessionID)
}

// scheduleAutoSessionTitle 在平台内置高阶能力 auto_title 开启时，异步为仍保持默认占位标题的会话生成简洁标题。
// 任何关闭、未配置或推理失败均静默降级，绝不阻塞主对话流程，也绝不覆盖用户手动修改后的标题。
func (p *DaemonCorePool) scheduleAutoSessionTitle(sessionID, currentTitle, firstPrompt string) {
	if p == nil || p.titleSuggester == nil {
		return
	}
	trimmedTitle := strings.TrimSpace(currentTitle)
	if trimmedTitle != "" && trimmedTitle != "New Chat" && trimmedTitle != "新对话" {
		return
	}
	prompt := strings.TrimSpace(firstPrompt)
	if prompt == "" {
		return
	}

	suggester := p.titleSuggester
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
		defer cancel()

		suggested, err := suggester.SuggestSessionTitle(ctx, prompt)
		if err != nil || strings.TrimSpace(suggested) == "" {
			return
		}

		// 再次校验池未关闭且会话仍处于默认占位标题，避免覆盖用户期间手动重命名。
		p.mu.RLock()
		if p.closed {
			p.mu.RUnlock()
			return
		}
		actor := p.actors[sessionID]
		p.mu.RUnlock()
		if actor != nil {
			latest := strings.TrimSpace(actor.Title())
			if latest != "" && latest != "New Chat" && latest != "新对话" {
				return
			}
		}

		titleVal := strings.TrimSpace(suggested)
		_, _ = p.UpdateSessionMetadata(ctx, &corev1.UpdateSessionMetadataRequest{
			SessionId: sessionID,
			Title:     &titleVal,
		})
	}()
}
