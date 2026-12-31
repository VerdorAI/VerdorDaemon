package daemon

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"strings"
	"sync"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/background"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/VerdorAI/VerdorDaemon/internal/modelcatalog"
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
	// SuggestSessionTitle 基于会话首条用户提示词生成简洁的会话标题建议。
	SuggestSessionTitle(ctx context.Context, firstUserPrompt string) (string, error)
}

// WithTitleSuggester 注入平台内置会话标题生成服务（未启用时自动静默跳过）。
func WithTitleSuggester(suggester SessionTitleSuggester) PoolOption {
	return func(p *DaemonCorePool) {
		p.titleSuggester = suggester
	}
}

// WithQuotaObserver 注入旁路订阅配额观测器，供活跃会话零损耗回写上游限额快照。
func WithQuotaObserver(observer contracts.QuotaObserver) PoolOption {
	return func(p *DaemonCorePool) {
		p.quotaObserver = observer
	}
}

// WithBackgroundSink 注入后台异步任务与只读日志观测接收器（design/0081）。
func WithBackgroundSink(sink contracts.SessionBackgroundSink) PoolOption {
	return func(p *DaemonCorePool) {
		p.bgSink = sink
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
	Store                    contracts.Store                      // 持久化存储接口；为 nil 时仅保留内存态会话且禁用快照与重启恢复
	Config                   contracts.ConfigManager              // 配置管理器，用于读取默认模型与全局指令快照
	ModelCatalog             *modelcatalog.Catalog                // 可选模型目录缓存，用于四引擎运行时与跨渠道接续上下文上限校准（design/0069）
	LookupNativeModelContext modelcatalog.NativeContextLookupFunc // 可选原生模型上下文查询回调（Codex config.toml / Pi models.json）
	OnUnmatchedModel         modelcatalog.UnmatchedQueryObserver  // 可选未识别模型观察回调（驱动未识别概览观测集）
	Workspace                contracts.WorkspaceManager           // 工作区管理器，用于校验根目录与管理 Git Worktree
	Projects                 contracts.ProjectManager             // 虚拟项目与项目库管理器；为 nil 时保持存量单仓会话行为
	ScopeArbiter             contracts.ScopeArbiter               // 单层 SubSession 作用域仲裁与父子同步扩权执行器
	MaxSubSessionsPerParent  int                                  // 单父会话允许并发活跃的子会话上限；小于等于 0 时采用默认 8
	Skills                   contracts.SkillRegistry              // 动态 Skill 注册表；为 nil 时保留旧版静态工作区扫描行为
	MCPBridge                contracts.MCPBridge                  // 会话作用域 verdor-mcp-bridge 聚合网关；为 nil 时跳过网关 Token 签发
	ShimBinaryPath           string                               // 可选的 `verdor mcp-bridge` shim 二进制路径覆盖；为空时默认取 os.Executable()
	Harnesses                contracts.HarnessProvider            // Harness 执行引擎提供者，用于打开或恢复会话执行驱动
	RollbackFactory          contracts.RollbackCoordinatorFactory // 可选回退薄封装协调器工厂（由 internal/app 注入）
	WorkspaceCheckpointer    contracts.WorkspaceCheckpointer      // 可选宿主工作区文件检查点引擎（由 internal/app 注入，design/0043）
	ExternalPurgeWorker      contracts.ExternalPurgeRunner        // 可选后台外部快照发件箱清理器（由 internal/app 注入）
	Plugins                  contracts.PluginToolRuntime          // 插件 AI 工具运行时，可于构造后通过 SetPluginRuntime 注入
	Background               *background.BackgroundManager        // 后台 PTY 任务管理器，在会话删除及池关闭时负责级联终止任务
	BackgroundSink           contracts.SessionBackgroundSink      // 可选后台异步任务与只读日志观测接收器（为空时默认复用 Background）
	NoticeBus                *NoticeBus                           // 全局通知总线；为 nil 时构造内部默认实例
	CallbackBus              *CallbackBus                         // 纯内存瞬时回调总线；为 nil 时构造内部默认实例
	DaemonEpoch              string                               // 当前守护进程启动纪元标识
	HeartbeatInterval        time.Duration                        // 会话流与通知流心跳间隔；小于等于 0 时采用各组件默认值
	SubscriberBufSize        int                                  // 会话订阅者有界发送队列容量；小于等于 0 时采用 [SessionSubscriberQueueSize]
	ReapInterval             time.Duration                        // 后台闲置休眠与冷 Actor 巡检周期；小于等于 0 时采用默认 30s
	SkipStartupRecovery      bool                                 // 为 true 时跳过启动期全库崩溃收敛（专供未持 daemon.lock 的 --ephemeral 边车节点，避免误杀常驻守护进程活回合）
}

// DaemonCorePool 是 VerdorDaemon 多会话运行时的核心总控池。
//
// 它统一管理活跃的 [SessionActor] 注册表、[ApprovalBroker]、[background.BackgroundManager]
// 与 [NoticeBus]，并实现会话的创建、查询、快照读取、懒加载恢复、级联删除与全局关闭。
// 所有导出方法均通过读写锁或委托到对应线程安全子组件以支持并发调用。
type DaemonCorePool struct {
	archiveGate               sessionArchiveGate // 归档/恢复、删除与常规写命令互斥，锁内不做 I/O
	renames                   repoRenameProposals
	store                     contracts.Store                         // SQLite 持久化存储契约
	config                    contracts.ConfigManager                 // 全局配置管理器
	modelCatalog              *modelcatalog.Catalog                   // 模型目录缓存（供会话 Actor 与跨渠道接续校准上下文上限）
	lookupNativeModelContext  modelcatalog.NativeContextLookupFunc    // 原生模型上下文查询回调（Codex config.toml / Pi models.json）
	onUnmatchedModel          modelcatalog.UnmatchedQueryObserver     // 未识别模型上下文观察回调
	workspace                 contracts.WorkspaceManager              // 工作区与 Git Worktree 管理器
	projects                  contracts.ProjectManager                // 虚拟项目与项目库管理器（受 mu 保护）
	scopeArbiter              contracts.ScopeArbiter                  // SubSession 作用域仲裁器（受 mu 保护）
	maxSubSessionsPerParent   int                                     // 单父活跃子会话并发上限（受 mu 保护）
	skills                    contracts.SkillRegistry                 // 多源动态 Skill 注册表（受 mu 保护）
	mcpBridge                 contracts.MCPBridge                     // Loopback verdor-mcp-bridge 聚合网关（受 mu 保护）
	shimBinaryPath            string                                  // stdio shim 可执行文件路径覆盖（受 mu 保护）
	harnesses                 contracts.HarnessProvider               // Harness 执行引擎提供者
	plugins                   contracts.PluginToolRuntime             // 插件 AI 工具发现与执行运行时（受 mu 保护）
	browserBackend            contracts.BrowserBackend                // 在线内置浏览器控制后端（受 mu 保护，会话清理时释放受控绑定）
	computerBackend           contracts.ComputerBackend               // 在线本机 Computer Use 控制仲裁后端（受 mu 保护，仅本机 UDS 可达）
	automationObserver        contracts.AutomationSessionTurnObserver // 可选自动化运行回合终态观测器（受 mu 保护）
	automationRepo            contracts.AutomationRepository          // 可选自动化仓储（受 mu 保护，用于识别自动化起源会话）
	skillTools                contracts.MCPToolRouter                 // 经 ScopedNativeRouter 包装的内置 Skill 工具路由器，供内生 Bamboo 注入（受 mu 保护，design/0095）
	pluginToolRouter          contracts.MCPToolRouter                 // 经 ScopedNativeRouter 包装的开放插件 AI 工具路由器，供内生 Bamboo 注入（受 mu 保护，design/0097）
	artifactTools             contracts.MCPToolRouter                 // 产物与统一评论 13 工具路由器，供内生 Bamboo 注入（受 mu 保护）
	browserTools              contracts.MCPToolRouter                 // 内置 Browser Use 工具路由器，供内生 Bamboo 注入（受 mu 保护）
	quickShellTools           contracts.MCPToolRouter                 // 内置快捷终端只读溯源工具路由器（verdor_read_shell_output），供内生 Bamboo 注入（受 mu 保护，design/0104）
	computerTools             contracts.MCPToolRouter                 // 受控 Computer Use 进程内受观测工具路由器，供内生 Bamboo 直通（受 mu 保护）
	computerTokenAuth         contracts.MCPTokenAuthenticator         // 逐轮 Computer Use C2 令牌内存实时校验器（受 mu 保护）
	artifactTurnLockObs       contracts.ArtifactTurnLockObserver      // 产物 Turn 级局部占用锁释放观测器（受 mu 保护）
	background                *background.BackgroundManager           // 后台 PTY 进程管理器
	bgSink                    contracts.SessionBackgroundSink         // 后台异步任务与只读日志观测接收器（受 mu 保护）
	quickShellRunner          contracts.QuickShellRunner              // 单命令 PTY 快捷终端执行与溯源器（受 mu 保护，design/0104）
	noticeBus                 *NoticeBus                              // 守护进程全局通知总线
	callbackBus               *CallbackBus                            // 守护进程纯内存瞬时回调总线
	approvals                 *ApprovalBroker                         // 跨端工具审批 First-Decision-Wins 仲裁器
	rollbackFactory           contracts.RollbackCoordinatorFactory    // 跨层注入的回退薄封装协调器工厂
	workspaceCheckpointer     contracts.WorkspaceCheckpointer         // 跨层注入的宿主工作区文件检查点引擎
	editDiff                  *SessionEditDiffTracker                 // 会话级已编辑内容差异追踪、防 GC 钉扎与活跃仓守望协调器（design/0098）
	worktreeBridge            *WorktreeDiscoveryBridge                // 零启发式主项目 Worktree 动态发现与自动挂入桥接器（design/0105，受 mu 保护）
	purgeWorker               contracts.ExternalPurgeRunner           // 后台消费 pending_external_purges 发件箱的无锁外部快照销毁工作器
	recaps                    *recapScheduler
	autoTagger                *autoTagScheduler
	titleSuggester            SessionTitleSuggester     // 可选平台内置高阶能力：首轮自动生成会话标题（静默降级）
	quotaObserver             contracts.QuotaObserver   // 可选旁路订阅配额观测器（异步接收活跃会话限额推送）
	continuationPreviews      *continuationPreviewCache // 跨渠道接续有界短期预览与摘要幂等缓存（design/0050）
	continuationSummarizer    ContinuationSummarizer    // 可选平台摘要服务（由 WithContinuationSummarizer 注入）
	continuationEnabled       bool                      // 跨渠道接续功能开关（默认 true，支持灰度关闭）
	continuationAcceptTimeout time.Duration             // 候选段首轮接纳握手超时覆盖（0 用默认 30s）
	daemonEpoch               string                    // 当前守护进程启动纪元标识
	heartbeatInterval         time.Duration             // 订阅流保活心跳周期
	subscriberBufSize         int                       // 会话订阅者有界通道大小
	reapInterval              time.Duration             // 后台闲置巡检周期
	reapCtx                   context.Context           // 池级闲置巡检可取消上下文（Close 时立即取消防止挂死）
	reapCancel                context.CancelFunc        // 触发 reapCtx 取消的函数
	reapStopCh                chan struct{}             // 通知后台闲置巡检协程退出的信号通道
	archiveDoneCh             chan struct{}             // 归档巡检退出信号，与闲置巡检共享 reapCtx
	reapDoneCh                chan struct{}             // 后台闲置巡检协程退出完成通道
	skipStartupRecovery       bool                      // 为 true（如 --ephemeral 边车）时严禁执行全库启动恢复与升级存量垃圾自愈（BUG 0181 & BUG 0197）
	fdSoftMaxOverride         int                       // 测试专用：覆盖外部进程软限制 FD 阈值（0 用默认值）
	fdHighMaxOverride         int                       // 测试专用：覆盖外部进程高水位 FD 阈值（0 用默认值）
	fdEmergencyMaxOverride    int                       // 测试专用：覆盖外部进程紧急熔断 FD 阈值（0 用默认值）

	mu                    sync.RWMutex                        // 保护 actors、openingSessions、restoring、sessionLaunchOpts、hibernatingDone、plugins、projects、scopeArbiter、skills、mcpBridge 与 closed 状态
	actors                map[string]*SessionActor            // 当前已激活的会话 Actor 映射表（以 sessionID 为键）
	openingSessions       map[string]openingSessionContext    // 建会握手期只读上下文表（供 ACP session/new 回调查询）
	restoring             map[string]*restoreActorCall        // 按 sessionID 单飞协调历史会话恢复，避免并发重复签发/吊销 Token
	sessionLaunchOpts     map[string]map[string]string        // 按 sessionID 保留建会期会话级启动隔离选项（如 force_dedicated_process/sandbox/agent/env）
	deferredOpenSessions  map[string]struct{}                 // 记录 defer_harness_open 尚未执行过首次 OpenSession 的会话 ID
	hibernatingDone       map[string]chan struct{}            // 跨 Actor 代次保留的后台休眠收尾完成屏障表
	closed                bool                                // 标记池是否已进入关闭状态
	externalApprovals     *externalApprovalRegistry           // 统一管理 request_project_mount / spawn_subsession / plugin__* / 外部 MCP 工具待审批调用表
	subSessionSummariesMu sync.RWMutex                        // 保护子会话终态轻量摘要缓存
	subSessionSummaries   map[string]subSessionOutcomeSummary // 按 subSessionID 缓存最近完成/失败/取消摘要
	subQuotaMu            sync.Mutex                          // 保护单父并发子会话名额预留表与父会话删除阻断表
	reservingChildren     map[string]int                      // 按 parentSessionID 计数正在创建或复活中的子会话预留名额
	deletingParents       map[string]int                      // 按 parentSessionID 计数正在级联删除中的父会话，阻断并发新派生
	subWaitMu             sync.Mutex                          // 保护 wait_subsessions 无锁状态变更等待通道表（严禁与 p.mu 交叉持锁）
	subWaiters            map[uint64]chan struct{}            // 活跃的 wait_subsessions 订阅通道集合
	subWaitSeq            uint64                              // 单调递增的等待者订阅 ID
	newSessQuotaMu        sync.Mutex                          // 保护 create_new_session 单父单轮创建上限计数器
	newSessTurnQuota      map[string]int                      // key = parentSessionID + "\x00" + activeTurnID -> 本轮已创建独立新会话数
	unarchivedCountMu     sync.Mutex                          // 保护未归档顶层会话总数 5s 内存短缓存（design/0101）
	unarchivedCount       uint32                              // 最近一次查得的未归档顶层会话总数
	unarchivedCountValid  bool                                // 缓存是否有效（建会/删除/归档/取消归档时立即失效）
	unarchivedCountAt     time.Time                           // 最近一次查库刷新时间
}

type openingSessionContext struct {
	projectID       string
	workspaceRoot   string
	effectiveCWD    string
	projectionDir   string
	parentSessionID string
	subSessionDepth uint32
	harnessKind     corev1.HarnessKind
	providerID      string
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
	callbackBus := cfg.CallbackBus
	if callbackBus == nil {
		callbackBus = NewCallbackBus(cfg.DaemonEpoch, cfg.HeartbeatInterval)
	}
	maxSubSessions := cfg.MaxSubSessionsPerParent
	if maxSubSessions <= 0 {
		maxSubSessions = contracts.DefaultMaxSubSessionsPerParent
	}
	bgSink := cfg.BackgroundSink
	if bgSink == nil && cfg.Background != nil {
		bgSink = cfg.Background
	}
	var qsRunner contracts.QuickShellRunner
	if cfg.Background != nil {
		qsRunner = cfg.Background.QuickShellRunner()
	}
	reapCtx, reapCancel := context.WithCancel(context.Background())
	pool := &DaemonCorePool{
		store:                    cfg.Store,
		config:                   cfg.Config,
		modelCatalog:             cfg.ModelCatalog,
		lookupNativeModelContext: cfg.LookupNativeModelContext,
		onUnmatchedModel:         cfg.OnUnmatchedModel,
		workspace:                cfg.Workspace,
		projects:                 cfg.Projects,
		scopeArbiter:             cfg.ScopeArbiter,
		maxSubSessionsPerParent:  maxSubSessions,
		skills:                   cfg.Skills,
		mcpBridge:                cfg.MCPBridge,
		shimBinaryPath:           strings.TrimSpace(cfg.ShimBinaryPath),
		harnesses:                cfg.Harnesses,
		rollbackFactory:          cfg.RollbackFactory,
		workspaceCheckpointer:    cfg.WorkspaceCheckpointer,
		purgeWorker:              cfg.ExternalPurgeWorker,
		plugins:                  cfg.Plugins,
		background:               cfg.Background,
		bgSink:                   bgSink,
		quickShellRunner:         qsRunner,
		noticeBus:                noticeBus,
		callbackBus:              callbackBus,
		approvals:                NewApprovalBroker(cfg.Store),
		continuationPreviews:     newContinuationPreviewCache(),
		continuationEnabled:      true,
		daemonEpoch:              cfg.DaemonEpoch,
		heartbeatInterval:        cfg.HeartbeatInterval,
		subscriberBufSize:        cfg.SubscriberBufSize,
		reapInterval:             cfg.ReapInterval,
		reapCtx:                  reapCtx,
		reapCancel:               reapCancel,
		reapStopCh:               make(chan struct{}),
		reapDoneCh:               make(chan struct{}),
		skipStartupRecovery:      cfg.SkipStartupRecovery,
		actors:                   make(map[string]*SessionActor),
		openingSessions:          make(map[string]openingSessionContext),
		restoring:                make(map[string]*restoreActorCall),
		sessionLaunchOpts:        make(map[string]map[string]string),
		deferredOpenSessions:     make(map[string]struct{}),
		hibernatingDone:          make(map[string]chan struct{}),
		externalApprovals:        newExternalApprovalRegistry(),
		subSessionSummaries:      make(map[string]subSessionOutcomeSummary),
		reservingChildren:        make(map[string]int),
		deletingParents:          make(map[string]int),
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
	if pool.purgeWorker != nil {
		pool.purgeWorker.Start(reapCtx)
	}
	pool.editDiff = NewSessionEditDiffTracker(SessionEditDiffTrackerConfig{
		Store:           cfg.Store,
		NoticeBus:       noticeBus,
		OnTotalsChanged: pool.syncActorEditDiffTotals,
	})
	if pool.quickShellRunner != nil {
		pool.quickShellRunner.SetQuickShellExitHook(pool.onQuickShellExit)
	}
	// 仅持有宿主机排他 daemon.lock 的常驻实例才执行全库启动期崩溃收敛，
	// 严禁 --ephemeral 共享库边车节点误杀常驻 Daemon 正在运行的活回合与在途接续（BUG 0181）。
	if !cfg.SkipStartupRecovery {
		pool.recoverOpenContinuationsOnStartup(reapCtx)
		pool.reconcileStaleActiveTurnsOnStartup(reapCtx)
		pool.reconcileStaleQuickShellBlocksOnStartup(reapCtx)
		if pool.editDiff != nil {
			pool.editDiff.StartStartupReconcile(reapCtx)
		}
	}
	pool.archiveDoneCh = make(chan struct{})
	go pool.archiveMaintenanceLoop(reapCtx)
	go pool.reapIdleLoop()
	return pool
}

func (p *DaemonCorePool) notifyPurgeWorker() {
	if p != nil && p.purgeWorker != nil {
		p.purgeWorker.Notify()
	}
}

func (p *DaemonCorePool) resolveMaxRollbackCheckpoints(kind corev1.HarnessKind, providerID, sessionID string) int {
	if p == nil || p.config == nil {
		return contracts.DefaultMaxRollbackCheckpoints
	}
	settings, err := p.config.Settings(context.Background())
	if err != nil || settings == nil {
		return contracts.DefaultMaxRollbackCheckpoints
	}
	return p.resolveMaxRollbackCheckpointsWithSettings(settings, kind, providerID, sessionID)
}

func (p *DaemonCorePool) resolveMaxRollbackCheckpointsWithSettings(
	settings *contracts.SettingsConfig,
	kind corev1.HarnessKind,
	providerID, sessionID string,
) int {
	maxCP, _ := p.resolveRollbackLimitsWithSettings(settings, kind, providerID, sessionID)
	return maxCP
}

func (p *DaemonCorePool) resolveHeavyPreForkMaxRollbackCheckpoints(kind corev1.HarnessKind, providerID, sessionID string) int {
	if p == nil || p.config == nil {
		return contracts.DefaultHeavyPreForkRollbackCheckpoints
	}
	settings, err := p.config.Settings(context.Background())
	if err != nil || settings == nil {
		return contracts.DefaultHeavyPreForkRollbackCheckpoints
	}
	_, heavyMaxCP := p.resolveRollbackLimitsWithSettings(settings, kind, providerID, sessionID)
	return heavyMaxCP
}

func (p *DaemonCorePool) resolveRollbackLimitsWithSettings(
	settings *contracts.SettingsConfig,
	kind corev1.HarnessKind,
	providerID, sessionID string,
) (maxCP int, heavyMaxCP int) {
	if p == nil || settings == nil {
		return contracts.DefaultMaxRollbackCheckpoints, contracts.DefaultHeavyPreForkRollbackCheckpoints
	}
	var mergedOpts map[string]string
	if settings.Harnesses != nil {
		var entry contracts.HarnessConfigEntry
		var exists bool
		normPID := contracts.NormalizeProviderID(providerID)
		if normPID != "" {
			entry, exists = settings.Harnesses[normPID]
		}
		if !exists {
			if key, ok := contracts.HarnessKindSettingsKey(kind); ok {
				entry, exists = settings.Harnesses[key]
			}
		}
		if exists && len(entry.Options) > 0 {
			mergedOpts = maps.Clone(entry.Options)
		}
	}
	p.mu.RLock()
	if sessOpts := p.sessionLaunchOpts[sessionID]; len(sessOpts) > 0 {
		if mergedOpts == nil {
			mergedOpts = make(map[string]string, len(sessOpts))
		}
		for k, v := range sessOpts {
			mergedOpts[k] = v
		}
	}
	p.mu.RUnlock()
	maxCP = contracts.ResolveMaxRollbackCheckpoints(settings.Rollback, mergedOpts)
	if contracts.HasExplicitMaxRollbackCheckpoints(settings.Rollback, mergedOpts) {
		return maxCP, maxCP
	}
	heavyMaxCP = contracts.DefaultHeavyPreForkRollbackCheckpoints
	if heavyMaxCP > maxCP {
		heavyMaxCP = maxCP
	}
	return maxCP, heavyMaxCP
}

// NoticeBus 返回当前池关联的全局 [NoticeBus] 实例。
func (p *DaemonCorePool) NoticeBus() *NoticeBus {
	return p.noticeBus
}

// CallbackBus 返回当前池关联的纯内存瞬时回调总线 [CallbackBus]。
func (p *DaemonCorePool) CallbackBus() *CallbackBus {
	return p.callbackBus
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

// SetBrowserBackend 注入内置浏览器执行后端，以便在会话删除或归档时自动释放该会话名下的受控标签绑定。
func (p *DaemonCorePool) SetBrowserBackend(backend contracts.BrowserBackend) {
	p.mu.Lock()
	p.browserBackend = backend
	p.mu.Unlock()
}

// BrowserBackend 返回当前注入的内置浏览器执行后端；未注入时返回 nil。
func (p *DaemonCorePool) BrowserBackend() contracts.BrowserBackend {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.browserBackend
}

// SetComputerBackend 注入本机 Computer Use 控制仲裁后端，用于受控回合调度、普通指令预票据失效与关闭清理。
func (p *DaemonCorePool) SetComputerBackend(backend contracts.ComputerBackend) {
	p.mu.Lock()
	p.computerBackend = backend
	p.mu.Unlock()
}

// ComputerBackend 返回当前注入的本机 Computer Use 控制仲裁后端；未注入时返回 nil。
func (p *DaemonCorePool) ComputerBackend() contracts.ComputerBackend {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.computerBackend
}

// StartComputerTurnRequest 描述由本机 Computer Use 控制中枢发起受控顶层回合的入参。
type StartComputerTurnRequest struct {
	SessionID         string                                                                                           // 目标顶层会话 ID
	ClientCmdID       string                                                                                           // 客户端幂等命令 ID
	SubmitTurn        *corev1.SubmitTurnCommand                                                                        // 待提交的用户回合指令载荷
	TargetAlias       string                                                                                           // 受控目标应用或窗口的脱敏别名
	TargetFingerprint string                                                                                           // 受控目标窗口指纹（防窗口漂移）
	OnTurnAllocated   func(ctx context.Context, turnID, harnessKind string) (*contracts.ComputerTurnCredential, error) // 回合 ID 分配后签发逐轮 Computer Use C2 凭据的回调
}

// StartComputerTurnResult 描述受控 Computer Use 回合成功进入运行态后的回执。
type StartComputerTurnResult struct {
	TurnID string // 实际分配并进入运行态的回合 ID
	Seq    uint64 // 该受控回合提交落盘的事件序号
}

// AllowSessionScopedComputerTools 判断指定 sessionID 是否允许通过常规会话级 MCP 令牌
// 发现并在活跃受控轮次内调用 verdor_computer_* 工具。
//
// 仅对顶层外部引擎会话（非 SubSession 且非 Bamboo）返回 true；Bamboo 仍强制走逐轮专用凭据，
// 子会话与未知会话一律 fail-closed 返回 false。
func (p *DaemonCorePool) AllowSessionScopedComputerTools(ctx context.Context, sessionID string) bool {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return false
	}
	if p.IsAutomationOriginatedSession(ctx, sessionID) {
		return false
	}
	p.mu.RLock()
	opening, isOpening := p.openingSessions[sessionID]
	actor := p.actors[sessionID]
	p.mu.RUnlock()

	if isOpening {
		return opening.parentSessionID == "" &&
			opening.subSessionDepth == 0 &&
			opening.harnessKind != corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED &&
			opening.harnessKind != corev1.HarnessKind_HARNESS_KIND_BAMBOO
	}
	if actor != nil {
		return actor.ParentSessionID() == "" &&
			actor.SubSessionDepth() == 0 &&
			actor.HarnessKind() != corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED &&
			actor.HarnessKind() != corev1.HarnessKind_HARNESS_KIND_BAMBOO
	}
	if p.store != nil {
		if rec, err := p.store.GetSession(ctx, sessionID); err == nil && rec != nil {
			return rec.ParentSessionID == "" &&
				rec.SubSessionDepth == 0 &&
				rec.HarnessKind != corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED &&
				rec.HarnessKind != corev1.HarnessKind_HARNESS_KIND_BAMBOO
		}
	}
	return false
}

// StartComputerTurn 在严格校验顶层会话与空闲边界后原子签发受控轮次租约并启动回合（支持全模型/全顶层引擎）。
func (p *DaemonCorePool) StartComputerTurn(ctx context.Context, req StartComputerTurnRequest) (StartComputerTurnResult, error) {
	sessionID := strings.TrimSpace(req.SessionID)
	clientCmdID := strings.TrimSpace(req.ClientCmdID)
	if sessionID == "" || clientCmdID == "" || req.SubmitTurn == nil || req.OnTurnAllocated == nil {
		return StartComputerTurnResult{}, status.Error(codes.InvalidArgument, "session_id, client_cmd_id, submit_turn, and onTurnAllocated are required")
	}
	if strings.TrimSpace(req.SubmitTurn.GetPrompt()) == "" && len(req.SubmitTurn.GetAttachments()) == 0 {
		return StartComputerTurnResult{}, status.Error(codes.InvalidArgument, "prompt or attachments is required")
	}
	if p.isArchived(ctx, sessionID) {
		return StartComputerTurnResult{}, mapDomainError(contracts.ErrComputerCallerUnauthorized)
	}

	actor, err := p.getOrRestoreActorWithMode(ctx, sessionID, restoreDormant)
	if err != nil {
		return StartComputerTurnResult{}, err
	}
	if actor.ParentSessionID() != "" || actor.SubSessionDepth() > 0 {
		return StartComputerTurnResult{}, mapDomainError(contracts.ErrComputerCallerUnauthorized)
	}
	if actor.HarnessKind() == corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
		return StartComputerTurnResult{}, mapDomainError(contracts.ErrUnsupported)
	}
	if actor.IsContinuationReadOnly() {
		return StartComputerTurnResult{}, status.Error(codes.FailedPrecondition, "session is read-only during continuation recovery")
	}
	if actor.ActiveTurnID() != "" {
		return StartComputerTurnResult{}, mapDomainError(contracts.ErrComputerBusy)
	}

	subCtx := withComputerTurnSubmission(ctx, &computerTurnSubmission{
		targetAlias:       strings.TrimSpace(req.TargetAlias),
		targetFingerprint: strings.TrimSpace(req.TargetFingerprint),
		onTurnAllocated:   req.OnTurnAllocated,
	})
	resp, err := p.sendSessionCommandAs(subCtx, &corev1.SendSessionCommandRequest{
		SessionId:   sessionID,
		ClientCmdId: clientCmdID,
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: req.SubmitTurn,
		},
	}, ClientIdentity{
		ID:   "desktop-computer-use",
		Kind: "desktop",
	})
	if err != nil {
		return StartComputerTurnResult{}, err
	}
	return StartComputerTurnResult{
		TurnID: resp.GetTurnId(),
		Seq:    resp.GetSeq(),
	}, nil
}

func (p *DaemonCorePool) issueAutonomousComputerTurn(ctx context.Context, sessionID, turnID string) (*contracts.ComputerTurnCredential, bool) {
	sessionID = strings.TrimSpace(sessionID)
	turnID = strings.TrimSpace(turnID)
	if sessionID == "" || turnID == "" {
		return nil, false
	}
	cb := p.ComputerBackend()
	if cb == nil {
		return nil, false
	}
	status := cb.Status(ctx, contracts.MCPCallAuthContext{SessionID: sessionID})
	if !status.ComputerUseEnabled {
		return nil, false
	}
	bridge := p.MCPBridge()
	issuer, ok := bridge.(contracts.MCPTurnTokenIssuer)
	if !ok || issuer == nil {
		return nil, false
	}
	cred, err := issuer.IssueComputerTurnToken(contracts.ComputerTurnTokenBinding{
		SessionID:   sessionID,
		TurnID:      turnID,
		LeaseID:     contracts.ComputerAutonomousLeasePrefix + turnID,
		Caller:      "bamboo_top_level",
		HarnessKind: corev1.HarnessKind_HARNESS_KIND_BAMBOO.String(),
	})
	if err != nil {
		return nil, false
	}
	return &cred, true
}

func (p *DaemonCorePool) revokeComputerTurn(ctx context.Context, sessionID, turnID, reason string) {
	if cb := p.ComputerBackend(); cb != nil {
		cb.RevokeTurn(ctx, sessionID, turnID, reason)
	}
	if bridge := p.MCPBridge(); bridge != nil {
		if issuer, ok := bridge.(contracts.MCPTurnTokenIssuer); ok && issuer != nil {
			issuer.RevokeComputerTurnToken(sessionID, turnID)
		}
	}
}

func (p *DaemonCorePool) standbyBrowserSession(ctx context.Context, sessionID, reason string) {
	if bb := p.BrowserBackend(); bb != nil {
		bb.StandbySession(ctx, sessionID, reason)
	}
}

// 编译期接口契约断言：确保 DaemonCorePool 完整实现 contracts.SessionContextResolver。
var _ contracts.SessionContextResolver = (*DaemonCorePool)(nil)

// SetSkillTools 注入经 ScopedNativeRouter 包装的内置 Skill 工具路由器，供所有新开/恢复/续接会话传入 OpenSessionOptions（内生 Bamboo 真 L0 桥接，design/0095）。
func (p *DaemonCorePool) SetSkillTools(router contracts.MCPToolRouter) {
	if p == nil {
		return
	}
	p.mu.Lock()
	p.skillTools = router
	p.mu.Unlock()
}

func (p *DaemonCorePool) skillToolRouter() contracts.MCPToolRouter {
	if p == nil {
		return nil
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.skillTools
}

// SetPluginToolRouter 注入经 ScopedNativeRouter 包装的开放插件 AI 工具路由器，
// 供所有新开/恢复/续接会话传入 OpenSessionOptions，使内生 Bamboo 100% 复用真 L0 与富卡片观测通道（design/0097）。
func (p *DaemonCorePool) SetPluginToolRouter(router contracts.MCPToolRouter) {
	if p == nil {
		return
	}
	p.mu.Lock()
	p.pluginToolRouter = router
	p.mu.Unlock()
}

func (p *DaemonCorePool) pluginToolRouterForSession() contracts.MCPToolRouter {
	if p == nil {
		return nil
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.pluginToolRouter
}

// ResolveToolCallIDForExecution 以短读锁 O(1) 无阻塞查询目标活跃会话中指定 executionID 绑定的真实 tool_call_id（design/0097）。
// 会话未驻留或未绑定时返回空串，严禁触发懒唤醒或反向回查单协程 Actor。
func (p *DaemonCorePool) ResolveToolCallIDForExecution(sessionID, execID string) string {
	if p == nil {
		return ""
	}
	sid := strings.TrimSpace(sessionID)
	eid := strings.TrimSpace(execID)
	if sid == "" || eid == "" {
		return ""
	}
	p.mu.RLock()
	actor := p.actors[sid]
	p.mu.RUnlock()
	if actor == nil {
		return ""
	}
	return actor.ResolveToolCallIDForExecution(eid)
}

// SetArtifactTools 注入产物与统一评论 13 工具路由器，供所有新开/恢复/续接会话传入 OpenSessionOptions（内生 Bamboo 直连）。
func (p *DaemonCorePool) SetArtifactTools(router contracts.MCPToolRouter) {
	if p == nil {
		return
	}
	p.mu.Lock()
	p.artifactTools = router
	p.mu.Unlock()
}

func (p *DaemonCorePool) artifactToolRouter() contracts.MCPToolRouter {
	if p == nil {
		return nil
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.artifactTools
}

// SetBrowserTools 注入内置 Browser Use 工具路由器，供新开/恢复/续接的非自动化会话桥接至内生 Bamboo（design/0090）。
func (p *DaemonCorePool) SetBrowserTools(router contracts.MCPToolRouter) {
	if p == nil {
		return
	}
	p.mu.Lock()
	p.browserTools = router
	p.mu.Unlock()
}

// SetQuickShellTools 注入内置快捷终端只读溯源工具路由器（verdor_read_shell_output），
// 供新开/恢复/跨渠道续接会话桥接至内生 Bamboo（design/0104）。
func (p *DaemonCorePool) SetQuickShellTools(router contracts.MCPToolRouter) {
	if p == nil {
		return
	}
	p.mu.Lock()
	p.quickShellTools = router
	p.mu.Unlock()
}

func (p *DaemonCorePool) quickShellToolRouter() contracts.MCPToolRouter {
	if p == nil {
		return nil
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.quickShellTools
}

// SetQuickShellRunner 注入或替换单命令 PTY 快捷终端执行器，并自动挂接退出异步回调钩子（design/0104）。
func (p *DaemonCorePool) SetQuickShellRunner(runner contracts.QuickShellRunner) {
	if p == nil {
		return
	}
	p.mu.Lock()
	p.quickShellRunner = runner
	p.mu.Unlock()
	if runner != nil {
		runner.SetQuickShellExitHook(p.onQuickShellExit)
	}
}

func (p *DaemonCorePool) quickShellRunnerOrDefault() contracts.QuickShellRunner {
	if p == nil {
		return nil
	}
	p.mu.RLock()
	runner := p.quickShellRunner
	bg := p.background
	p.mu.RUnlock()
	if runner != nil {
		return runner
	}
	if bg != nil {
		return bg.QuickShellRunner()
	}
	return nil
}

func (p *DaemonCorePool) browserToolRouterForSession(ctx context.Context, sessionID string) contracts.MCPToolRouter {
	if p == nil {
		return nil
	}
	if p.IsAutomationOriginatedSession(ctx, sessionID) {
		return nil
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.browserTools
}

// SetComputerTools 注入受控 Computer Use 进程内受观测工具路由器，供内生 Bamboo 内存直通执行（design/0093 §工作方式.7）。
func (p *DaemonCorePool) SetComputerTools(router contracts.MCPToolRouter) {
	if p == nil {
		return
	}
	p.mu.Lock()
	p.computerTools = router
	p.mu.Unlock()
}

func (p *DaemonCorePool) computerToolRouter() contracts.MCPToolRouter {
	if p == nil {
		return nil
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.computerTools
}

// SetComputerTokenAuth 注入逐轮 Computer Use C2 令牌内存实时核验器，供内生 Bamboo 每次执行前验证令牌尚未被吊销。
func (p *DaemonCorePool) SetComputerTokenAuth(auth contracts.MCPTokenAuthenticator) {
	if p == nil {
		return
	}
	p.mu.Lock()
	p.computerTokenAuth = auth
	p.mu.Unlock()
}

func (p *DaemonCorePool) computerTokenAuthenticator() contracts.MCPTokenAuthenticator {
	if p == nil {
		return nil
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.computerTokenAuth
}

// DispatchNativeToolEvent 实现无锁旁路投递：仅在短 RLock 内取出目标活跃 [SessionActor] 指针后立即放锁，
// 再调用 [SessionActor.EnqueueNativeToolEvent]；会话冷态不存在时静默丢弃，严禁回调 getOrRestoreActor 以防反向锁死锁（design/0093 §工作方式.1.1）。
func (p *DaemonCorePool) DispatchNativeToolEvent(ev contracts.NativeToolEvent) {
	if p == nil || strings.TrimSpace(ev.SessionID) == "" {
		return
	}
	p.mu.RLock()
	actor := p.actors[strings.TrimSpace(ev.SessionID)]
	p.mu.RUnlock()
	if actor == nil {
		return
	}
	actor.EnqueueNativeToolEvent(ev)
}

// ResumeSessionAfterBrowserTempRelease 在对话回合已结束且用户在内置浏览器点击临时释放「完成并继续」时，
// 自动向空闲目标会话提交一条续跑回合重新拉起对话（design/0090）。
func (p *DaemonCorePool) ResumeSessionAfterBrowserTempRelease(
	ctx context.Context,
	sessionID, tabID, displayHost, title, reason string,
) {
	if p == nil {
		return
	}
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	probe, err := p.ProbeSessionForAutomation(ctx, sid)
	if err != nil || probe == nil || !probe.Exists || probe.Archived || probe.ReadOnly || probe.Busy {
		return
	}
	if p.IsAutomationOriginatedSession(ctx, sid) {
		return
	}

	pageLabel := strings.TrimSpace(title)
	host := strings.TrimSpace(displayHost)
	if pageLabel != "" && host != "" && !strings.Contains(pageLabel, host) {
		pageLabel = fmt.Sprintf("%s (%s)", pageLabel, host)
	} else if pageLabel == "" {
		pageLabel = host
	}
	if pageLabel == "" {
		pageLabel = strings.TrimSpace(tabID)
	}

	loc := i18n.LocaleFromContext(ctx)
	trimmedReason := strings.TrimSpace(reason)
	var prompt string
	if trimmedReason != "" {
		prompt = i18n.T(loc, "browser.temp_release_resumed_prompt", map[string]string{
			"reason": trimmedReason,
			"page":   pageLabel,
		})
	} else {
		prompt = i18n.T(loc, "browser.temp_release_resumed_prompt_no_reason", map[string]string{
			"page": pageLabel,
		})
	}

	_, submitErr := p.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "browser_temp_resume_" + uuid.NewString(),
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{
				Prompt: prompt,
			},
		},
	})
	if submitErr != nil {
		slog.Warn("resume session after browser temporary release skipped",
			"session_id", sid,
			"tab_id", tabID,
			"error", submitErr,
		)
	}
}

// SetArtifactTurnLockObserver 注入产物 Turn 级局部占用锁释放观测器，供 SessionActor 全部 7 处回合终结路径回调释放。
func (p *DaemonCorePool) SetArtifactTurnLockObserver(obs contracts.ArtifactTurnLockObserver) {
	if p == nil {
		return
	}
	p.mu.Lock()
	p.artifactTurnLockObs = obs
	p.mu.Unlock()
}

func (p *DaemonCorePool) releaseArtifactTurnLocks(sessionID, turnID, reason string) {
	if p == nil {
		return
	}
	p.mu.RLock()
	obs := p.artifactTurnLockObs
	p.mu.RUnlock()
	if obs != nil {
		obs.ReleaseTurnLocks(sessionID, turnID, reason)
	}
}

// ResolveArtifactSessionContext 实现 [contracts.SessionContextResolver]，按已鉴权 sessionID
// 实时解析权威 (projectID, workspaceRoot, activeTurnID, authorizedMounts) 供产物工具与工作区导入使用。
func (p *DaemonCorePool) ResolveArtifactSessionContext(ctx context.Context, sessionID string) (*contracts.ArtifactSessionContext, error) {
	if p == nil {
		return nil, contracts.ErrPreconditionFailed
	}
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return nil, fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	p.mu.RLock()
	actor := p.actors[sid]
	opening, isOpening := p.openingSessions[sid]
	p.mu.RUnlock()

	var (
		projectID     string
		workspaceRoot string
		activeTurnID  string
	)
	switch {
	case actor != nil:
		projectID = actor.ProjectID()
		workspaceRoot = actor.WorkspaceRoot()
		if projectID == "" {
			if eff := strings.TrimSpace(actor.EffectiveCWD()); eff != "" {
				workspaceRoot = eff
			}
		}
		activeTurnID = actor.ActiveTurnID()
	case isOpening:
		projectID = opening.projectID
		workspaceRoot = opening.workspaceRoot
		if projectID == "" {
			if eff := strings.TrimSpace(opening.effectiveCWD); eff != "" {
				workspaceRoot = eff
			}
		}
	case p.store != nil:
		rec, err := p.store.GetSession(ctx, sid)
		if err != nil {
			return nil, err
		}
		if rec == nil {
			return nil, contracts.ErrNotFound
		}
		projectID = rec.ProjectID
		workspaceRoot = rec.WorkspaceRoot
		if projectID == "" {
			if eff := strings.TrimSpace(rec.EffectiveCWD); eff != "" {
				workspaceRoot = eff
			}
		}
		activeTurnID = rec.ActiveTurnID
	default:
		return nil, contracts.ErrNotFound
	}

	var mounts []contracts.ArtifactMountInfo
	if projectID != "" {
		if pm := p.projectManager(); pm != nil {
			if details, err := pm.GetProject(ctx, projectID); err == nil && details != nil {
				mounts = make([]contracts.ArtifactMountInfo, 0, len(details.Mounts))
				for _, m := range details.Mounts {
					if m == nil || m.Status == contracts.MountStatusDetached || m.Status == contracts.MountStatusMissing {
						continue
					}
					targetPath := strings.TrimSpace(m.ActiveTargetPath)
					if targetPath == "" {
						targetPath = strings.TrimSpace(m.OriginRootPath)
					}
					if targetPath == "" {
						continue
					}
					mounts = append(mounts, contracts.ArtifactMountInfo{
						MountID:          m.MountID,
						RepoID:           m.RepoID,
						MountAlias:       m.MountAlias,
						ActiveTargetPath: targetPath,
					})
				}
			}
		}
	}

	return &contracts.ArtifactSessionContext{
		SessionID:        sid,
		ProjectID:        projectID,
		WorkspaceRoot:    workspaceRoot,
		ActiveTurnID:     activeTurnID,
		AuthorizedMounts: mounts,
	}, nil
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

// SetWorktreeDiscoveryBridge 动态挂载或替换零启发式 Worktree 动态发现桥接器（design/0105 §3.2）。
func (p *DaemonCorePool) SetWorktreeDiscoveryBridge(bridge *WorktreeDiscoveryBridge) {
	if p == nil {
		return
	}
	p.mu.Lock()
	p.worktreeBridge = bridge
	p.mu.Unlock()
}

// WorktreeDiscoveryBridge 返回当前挂载的 [WorktreeDiscoveryBridge]；未装配时返回 nil。
func (p *DaemonCorePool) WorktreeDiscoveryBridge() *WorktreeDiscoveryBridge {
	if p == nil {
		return nil
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.worktreeBridge
}

// SyncWorktreeDiscovery 刷新底层主项目 `<git_common_dir>/worktrees` 监听表；未装配桥接器时静默忽略。
func (p *DaemonCorePool) SyncWorktreeDiscovery(ctx context.Context) {
	bridge := p.WorktreeDiscoveryBridge()
	if bridge == nil {
		return
	}
	if err := bridge.Sync(ctx); err != nil {
		slog.Warn("sync worktree discovery watches failed", "error", err)
	}
}

// ReconcileProjectWorktreesAfterTurn 在回合或快捷终端结束后触发指定项目的零 fork Worktree 目录快照对账（design/0105 §3.2）。
func (p *DaemonCorePool) ReconcileProjectWorktreesAfterTurn(ctx context.Context, projectID string) {
	bridge := p.WorktreeDiscoveryBridge()
	if bridge == nil || strings.TrimSpace(projectID) == "" {
		return
	}
	bridge.ReconcileProjectAfterTurn(ctx, projectID)
}

func (p *DaemonCorePool) triggerAsyncWorktreeReconcileAfterTurn(projectID string) {
	p.ReconcileProjectWorktreesAfterTurn(context.Background(), projectID)
}

func (p *DaemonCorePool) resolveProjectIDForSessionFast(ctx context.Context, sessionID string) string {
	if p == nil || strings.TrimSpace(sessionID) == "" {
		return ""
	}
	if a := p.liveActor(sessionID); a != nil {
		if pid := strings.TrimSpace(a.ProjectID()); pid != "" {
			return pid
		}
	}
	if p.store != nil {
		if rec, err := p.store.GetSession(ctx, sessionID); err == nil && rec != nil {
			return strings.TrimSpace(rec.ProjectID)
		}
	}
	return ""
}

// projectHasTempCloneMountOrHistory 判断指定虚拟项目当前是否存在活跃 temp_clone 挂载，
// 或在其 project_mount_revisions 历史中曾发生过 attach_temp_clone / promote_temp_clone（design/0105 §4）。
//
// 该标记用于引导外部复用池将当前会话（含本会话内转正后）稳定路由至独立快收桶 isolated_temp_clone:<projectID>，
// 而新开会话挂载已转正项目库条目因新项目无 temp_clone 历史正常进入公共复用池。
func (p *DaemonCorePool) projectHasTempCloneMountOrHistory(
	ctx context.Context,
	projectID string,
	details *contracts.ProjectDetails,
) bool {
	if p == nil {
		return false
	}
	projectID = strings.TrimSpace(projectID)
	if projectID == "" {
		return false
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if details != nil {
		for _, m := range details.Mounts {
			if m != nil && m.Status != contracts.MountStatusDetached && m.IsTempClone() {
				return true
			}
		}
	} else if pm := p.projectManager(); pm != nil {
		if d, err := pm.GetProject(ctx, projectID); err == nil && d != nil {
			for _, m := range d.Mounts {
				if m != nil && m.Status != contracts.MountStatusDetached && m.IsTempClone() {
					return true
				}
			}
		}
	}
	if p.store != nil {
		if revs, err := p.store.ListProjectMountRevisions(ctx, projectID); err == nil {
			for _, rev := range revs {
				if rev == nil {
					continue
				}
				if rev.Action == contracts.MountRevisionActionAttachTempClone ||
					rev.Action == contracts.MountRevisionActionPromoteTempClone {
					return true
				}
			}
		}
	}
	return false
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

// ActiveTurnCount 返回当前正在执行中的 AI 对话回合总数（并发安全的轻量只读统计）。
func (p *DaemonCorePool) ActiveTurnCount() uint32 {
	if p == nil {
		return 0
	}
	p.mu.RLock()
	actors := make([]*SessionActor, 0, len(p.actors))
	for _, a := range p.actors {
		if a != nil {
			actors = append(actors, a)
		}
	}
	p.mu.RUnlock()

	var count uint32
	for _, a := range actors {
		if a.ActiveTurnID() != "" {
			count++
		}
	}
	return count
}

// HasActiveTurnForProvider 检查指定 providerID 的活跃会话中是否存在正在执行的回合，
// 供托管卸载守卫按目标助手精确判断（避免 Bamboo 或其他助手的回合误拦闲置助手卸载）。
func (p *DaemonCorePool) HasActiveTurnForProvider(providerID string) bool {
	if p == nil {
		return false
	}
	target := contracts.NormalizeProviderID(providerID)
	if target == "" {
		return p.ActiveTurnCount() > 0
	}
	p.mu.RLock()
	actors := make([]*SessionActor, 0, len(p.actors))
	for _, a := range p.actors {
		if a != nil {
			actors = append(actors, a)
		}
	}
	p.mu.RUnlock()

	for _, a := range actors {
		if a.ActiveTurnID() != "" && contracts.NormalizeProviderID(a.ProviderID()) == target {
			return true
		}
	}
	return false
}

// ActiveTurnCountForProviderAccount 精确统计指定 (providerID, accountID) 当前正在执行的活跃回合数，
// 供删除账号前安全门禁判断（design/0068 §2.7），避免阻塞同引擎其他空闲账号。
func (p *DaemonCorePool) ActiveTurnCountForProviderAccount(providerID, accountID string) int {
	if p == nil {
		return 0
	}
	targetPID := contracts.NormalizeProviderID(providerID)
	targetAID := contracts.NormalizeAccountID(accountID)
	if targetPID == "" {
		return 0
	}
	p.mu.RLock()
	actors := make([]*SessionActor, 0, len(p.actors))
	for _, a := range p.actors {
		if a != nil {
			actors = append(actors, a)
		}
	}
	p.mu.RUnlock()

	count := 0
	for _, a := range actors {
		if a.ActiveTurnID() != "" &&
			contracts.NormalizeProviderID(a.ProviderID()) == targetPID &&
			contracts.NormalizeAccountID(a.AccountID()) == targetAID {
			count++
		}
	}
	return count
}

func (p *DaemonCorePool) resolveDefaultAccountID(ctx context.Context, providerID string) string {
	pid := contracts.NormalizeProviderID(providerID)
	if p != nil && pid != "" {
		if acctMgr, ok := p.config.(contracts.HarnessAccountConfigManager); ok && acctMgr != nil {
			if defID, _, err := acctMgr.ListHarnessAccounts(ctx, pid); err == nil && strings.TrimSpace(defID) != "" {
				return contracts.NormalizeAccountID(defID)
			}
		}
	}
	return contracts.DefaultHarnessAccountID
}

func (p *DaemonCorePool) resolveAccountLabel(ctx context.Context, providerID, accountID string) string {
	pid := contracts.NormalizeProviderID(providerID)
	aid := contracts.NormalizeAccountID(accountID)
	if p != nil && pid != "" {
		if acctMgr, ok := p.config.(contracts.HarnessAccountConfigManager); ok && acctMgr != nil {
			if _, accounts, err := acctMgr.ListHarnessAccounts(ctx, pid); err == nil {
				for _, acct := range accounts {
					if contracts.NormalizeAccountID(acct.AccountID) == aid {
						if lbl := strings.TrimSpace(acct.Label); lbl != "" {
							return lbl
						}
					}
				}
			}
		}
	}
	if contracts.IsDefaultAccountID(aid) {
		return contracts.DefaultHarnessAccountLabel
	}
	return aid
}

// HasActiveWriteOnProject 实现 [contracts.ActiveWriteChecker]，检查绑定到指定虚拟项目
// projectID 的所有活跃会话中是否存在正在执行的推理或写入回合（用于防回归 incidents/0003 安全卸载判断）。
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
	if latest != nil && p.editDiff != nil {
		p.reconcileEditDiffOnProjectTopologyChanged(context.Background(), projectID, latest, actors)
	}
	p.SyncWorktreeDiscovery(context.Background())
}

// ScheduleEditDiffReconcileRepo 排入指定物理 Git 仓库的会话编辑差异防抖核销（供本地写钩子与 Watcher 扇出调用）。
func (p *DaemonCorePool) ScheduleEditDiffReconcileRepo(repoRoot string, delay time.Duration) {
	if p == nil || p.editDiff == nil {
		return
	}
	p.editDiff.ScheduleReconcileRepo(repoRoot, delay)
}

// HasActiveEditDiffRepo 以 O(1) 纯内存查表判断指定物理仓库是否存在活跃编辑差异追踪记录。
func (p *DaemonCorePool) HasActiveEditDiffRepo(repoRoot string) bool {
	if p == nil || p.editDiff == nil {
		return false
	}
	return p.editDiff.HasActiveRepo(repoRoot)
}

// ScheduleEditDiffReconcileSession 排入指定会话的跨仓编辑差异防抖核销。
func (p *DaemonCorePool) ScheduleEditDiffReconcileSession(sessionID string, delay time.Duration) {
	if p == nil || p.editDiff == nil {
		return
	}
	p.editDiff.ScheduleReconcileSession(sessionID, delay)
}

// EditDiffTracker 返回池级会话编辑差异追踪协调器（存储未实现可选接口时返回 nil）。
func (p *DaemonCorePool) EditDiffTracker() *SessionEditDiffTracker {
	if p == nil {
		return nil
	}
	return p.editDiff
}

func (p *DaemonCorePool) syncActorEditDiffTotals(sessionID string, totals contracts.SessionEditDiffTotals) {
	if p == nil || strings.TrimSpace(sessionID) == "" {
		return
	}
	p.mu.RLock()
	a := p.actors[sessionID]
	p.mu.RUnlock()
	if a != nil {
		a.SyncEditDiffTotals(totals)
	}
}

func (p *DaemonCorePool) reconcileEditDiffOnProjectTopologyChanged(
	ctx context.Context,
	projectID string,
	latest *contracts.ProjectDetails,
	liveActors []*SessionActor,
) {
	if p == nil || p.editDiff == nil || latest == nil {
		return
	}
	activeRoots := make(map[string]struct{}, len(latest.Mounts))
	for _, m := range latest.Mounts {
		if m == nil || m.Status == contracts.MountStatusDetached || strings.TrimSpace(m.ActiveTargetPath) == "" {
			continue
		}
		if norm := normalizeRepoKeyFast(m.ActiveTargetPath); norm != "" {
			activeRoots[norm] = struct{}{}
		}
	}
	seenSessions := make(map[string]struct{}, len(liveActors))
	for _, a := range liveActors {
		if a == nil || a.sessionID == "" {
			continue
		}
		seenSessions[a.sessionID] = struct{}{}
		p.editDiff.SettleDetachedProjectRepos(ctx, a.sessionID, activeRoots)
	}
	if p.store != nil {
		if stored, _, err := p.store.ListSessionsByProject(ctx, projectID, 0, 0); err == nil {
			for _, rec := range stored {
				if rec == nil || rec.SessionID == "" {
					continue
				}
				if _, done := seenSessions[rec.SessionID]; done {
					continue
				}
				seenSessions[rec.SessionID] = struct{}{}
				p.editDiff.SettleDetachedProjectRepos(ctx, rec.SessionID, activeRoots)
			}
		}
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

// Close 幂等地优雅关闭后台闲置巡检、所有活跃的 [SessionActor]、共享外部连接池、受管后台 PTY 任务并关闭 [NoticeBus]。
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
	reapCancel := p.reapCancel
	reapStop := p.reapStopCh
	reapDone := p.reapDoneCh
	p.mu.Unlock()

	if reapCancel != nil {
		reapCancel()
	}
	if reapStop != nil {
		close(reapStop)
		if reapDone != nil {
			<-reapDone
		}
	}
	if p.archiveDoneCh != nil {
		<-p.archiveDoneCh
	}
	if p.purgeWorker != nil {
		p.purgeWorker.Stop()
	}

	if cb := p.ComputerBackend(); cb != nil {
		cb.RevokeAll(ctx, "daemon_pool_close")
	}
	p.externalApprovals.CancelAll(status.Error(codes.Unavailable, "daemon shutting down"))

	bridge := p.MCPBridge()
	skills := p.SkillRegistry()
	cleanedProjDirs := make(map[string]struct{})

	var errs []error
	for _, a := range actors {
		if err := a.CloseForShutdown(ctx); err != nil {
			errs = append(errs, err)
		}
		if bridge != nil {
			bridge.RevokeSession(a.sessionID)
		}
		p.unregisterBackgroundSessionSecret(a.sessionID, "")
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
	if ctrl, ok := p.harnesses.(contracts.HarnessPoolController); ok && ctrl != nil {
		if err := ctrl.Close(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	if p.background != nil {
		if err := p.background.KillAll(); err != nil {
			errs = append(errs, err)
		}
	}
	if p.editDiff != nil {
		p.editDiff.Close()
	}
	if bridge := p.WorktreeDiscoveryBridge(); bridge != nil {
		if err := bridge.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if p.noticeBus != nil {
		p.noticeBus.Close()
	}
	if p.callbackBus != nil {
		p.callbackBus.Close()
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

func (p *DaemonCorePool) backgroundSink() contracts.SessionBackgroundSink {
	if p == nil {
		return nil
	}
	p.mu.RLock()
	sink := p.bgSink
	bg := p.background
	p.mu.RUnlock()
	if sink != nil {
		return sink
	}
	if bg != nil {
		return bg
	}
	return nil
}

func (p *DaemonCorePool) registerBackgroundSessionSecret(sessionID, token string) {
	if p == nil || strings.TrimSpace(sessionID) == "" || strings.TrimSpace(token) == "" {
		return
	}
	registerSinkSessionSecret(p.backgroundSink(), sessionID, token)
}

func (p *DaemonCorePool) unregisterBackgroundSessionSecret(sessionID, token string) {
	if p == nil || strings.TrimSpace(sessionID) == "" {
		return
	}
	unregisterSinkSessionSecret(p.backgroundSink(), sessionID, token)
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

type restoreMode uint8

const (
	// restoreDormant 仅从持久化存储恢复轻量休眠态 SessionActor（harness == nil），不启动外部子进程、不签发 MCP Token。
	restoreDormant restoreMode = iota
	// restoreWithWake 恢复 SessionActor 后立即触发单飞按需唤醒 EnsureHarness。
	restoreWithWake
)

func (p *DaemonCorePool) getOrRestoreActor(ctx context.Context, sessionID string) (*SessionActor, error) {
	return p.getOrRestoreActorWithMode(ctx, sessionID, restoreWithWake)
}

func (p *DaemonCorePool) getOrRestoreActorWithMode(ctx context.Context, sessionID string, mode restoreMode) (*SessionActor, error) {
	// 仅保护订阅者取得 Actor 的过程，不让长连接阻塞归档。
	leave, err := p.archiveGate.enter(sessionID, false)
	if err != nil {
		return nil, err
	}
	defer leave()
	for {
		actor, err := p.getOrRestoreDormantActor(ctx, sessionID)
		if err != nil {
			return nil, err
		}
		if mode == restoreDormant {
			return actor, nil
		}
		if err := actor.EnsureHarness(ctx); err != nil {
			if errors.Is(err, errActorEvicting) {
				if waitErr := actor.waitEvictRemoved(ctx); waitErr != nil {
					return nil, waitErr
				}
				continue
			}
			return nil, err
		}
		return actor, nil
	}
}

func (p *DaemonCorePool) getOrRestoreDormantActor(ctx context.Context, sessionID string) (*SessionActor, error) {
	if ctx == nil {
		ctx = context.Background()
	}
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

		actor, err := p.restoreDormantActorSingleflight(ctx, sessionID)

		p.mu.Lock()
		delete(p.restoring, sessionID)
		call.actor = actor
		call.err = err
		close(call.done)
		p.mu.Unlock()
		return actor, err
	}
}

// reconcileStaleActiveTurnsOnStartup 在守护进程启动阶段精准扫描持久化库中仍残留非空 ActiveTurnID 的会话，
// 立即将其收敛为 FAILED（daemon_restarted_interrupted），避免直到用户数十分钟后切入会话才惰性触发误报（BUG 0181）。
func (p *DaemonCorePool) reconcileStaleActiveTurnsOnStartup(ctx context.Context) {
	if p == nil || p.store == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	recCtx, cancel := context.WithTimeout(ctx, defaultContinuationStartupTimeout)
	defer cancel()

	var stale []*contracts.SessionRecord
	if activeStore, ok := p.store.(contracts.ActiveTurnSessionStore); ok && activeStore != nil {
		list, err := activeStore.ListSessionsWithActiveTurn(recCtx)
		if err != nil {
			slog.Warn("startup active turn reconciliation query failed", "error", err)
			return
		}
		stale = list
	} else {
		list, _, err := p.store.ListSessionsFiltered(recCtx, contracts.ListSessionsFilter{
			IncludeSubsessions: true,
			ArchiveFilter:      corev1.SessionArchiveFilter_SESSION_ARCHIVE_FILTER_EXCLUDE,
		})
		if err != nil {
			slog.Warn("startup active turn reconciliation fallback list failed", "error", sanitizeLogError(err))
			return
		}
		for _, rec := range list {
			if rec != nil && rec.ArchivedUnixMs == 0 && strings.TrimSpace(rec.ActiveTurnID) != "" {
				stale = append(stale, rec)
			}
		}
	}
	if len(stale) == 0 {
		return
	}

	settled := 0
	for _, rec := range stale {
		if rec == nil || rec.ArchivedUnixMs != 0 || strings.TrimSpace(rec.ActiveTurnID) == "" {
			continue
		}
		contReadOnly, _, contErr := p.inspectAndRecoverSessionContinuation(recCtx, rec.SessionID)
		if contErr != nil {
			slog.Warn("skip startup active turn reconciliation due to continuation check error",
				"session_id", rec.SessionID,
				"error", sanitizeLogError(contErr),
			)
			continue
		}
		if contReadOnly {
			continue
		}
		if err := p.settleInterruptedActiveTurn(recCtx, rec, "daemon_restarted_interrupted"); err != nil {
			slog.Warn("failed to reconcile stale active turn on daemon startup",
				"session_id", rec.SessionID,
				"error", sanitizeLogError(err),
			)
			continue
		}
		settled++
	}
	if settled > 0 {
		slog.Info("reconciled stale active turns on daemon startup", "settled_count", settled)
	}
}

// settleInterruptedActiveTurn 将残留的非空 ActiveTurnID 原子落盘结算为 TURN_STATUS_FAILED，
// 同步收敛子会话运行态与悬挂待审批单并更新 rec 内存字段。
func (p *DaemonCorePool) settleInterruptedActiveTurn(ctx context.Context, rec *contracts.SessionRecord, reason string) error {
	if p == nil || p.store == nil || rec == nil || strings.TrimSpace(rec.ActiveTurnID) == "" {
		return nil
	}
	nowMs := currentUnixMs()
	interruptedTurnID := rec.ActiveTurnID
	emptyTurn := ""
	failedStatus := corev1.TurnStatus_TURN_STATUS_FAILED
	settledReason := ""
	if strings.TrimSpace(reason) != "" {
		settledReason = string(contracts.ReasonCanceled)
	}
	frame := &corev1.SessionServerFrame{
		SessionId:       rec.SessionID,
		TimestampUnixMs: nowMs,
		TurnId:          interruptedTurnID,
		Event: &corev1.SessionServerFrame_TurnSettled{
			TurnSettled: &corev1.TurnSettledEvent{
				Status:       failedStatus,
				ErrorMessage: reason,
				ErrorReason:  settledReason,
				UndoCount:    rec.UndoCount,
			},
		},
	}
	statusUpd := &contracts.SessionStatusUpdate{
		ActiveTurnID:  &emptyTurn,
		TurnStatus:    &failedStatus,
		UpdatedUnixMs: nowMs,
	}
	seq, appErr := p.store.AppendEventTx(ctx, rec.SessionID, &contracts.StoredEvent{
		SessionID:       rec.SessionID,
		TurnID:          interruptedTurnID,
		EventType:       "turn_settled",
		TimestampUnixMs: nowMs,
		Frame:           frame,
	}, nil, statusUpd)
	if appErr != nil {
		return appErr
	}
	if seq > 0 {
		rec.LatestSeq = seq
	}
	rec.ActiveTurnID = ""
	rec.TurnStatus = failedStatus
	rec.UpdatedUnixMs = nowMs

	if (rec.ParentSessionID != "" || rec.SubSessionDepth > 0) &&
		(rec.SubSessionState == contracts.SubSessionStateRunning || rec.SubSessionState == contracts.SubSessionStateWaitingApproval) {
		_ = p.store.UpdateSessionSubSessionState(ctx, rec.SessionID, contracts.SubSessionStateFailed)
		rec.SubSessionState = contracts.SubSessionStateFailed
	}
	if pending, pErr := p.store.ListPendingApprovals(ctx, rec.SessionID); pErr == nil {
		for _, ap := range pending {
			if ap == nil {
				continue
			}
			_, _, _ = p.store.ResolveApproval(
				ctx,
				ap.ApprovalID,
				contracts.ApprovalDecision{
					Kind:   corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_DENY,
					Reason: "daemon_recovery",
				},
				"daemon_recovery",
				nowMs,
			)
		}
	}
	return nil
}

// restoreDormantActorSingleflight 仅从持久化存储构造轻量休眠态 SessionActor（Harness == nil），
// 严禁拉起外部引擎子进程、投射 Skill 或签发 verdor-mcp-bridge Token；
// 若数据库异常残留非空 ActiveTurnID（上次 Daemon 非正常退出），则先安全校准为 FAILED 后再进入休眠态。
func (p *DaemonCorePool) restoreDormantActorSingleflight(ctx context.Context, sessionID string) (*SessionActor, error) {
	if p.store == nil {
		return nil, status.Errorf(codes.NotFound, "session %q not found", sessionID)
	}

	// 0. 恢复单会话前先检查运行段不变量并按四大崩溃点收敛遗留接续操作（绝不自动重投 dispatching）。
	contReadOnly, openContOp, contErr := p.inspectAndRecoverSessionContinuation(ctx, sessionID)
	if contErr != nil {
		return nil, mapDomainError(contErr)
	}

	rec, err := p.store.GetSession(ctx, sessionID)
	if err != nil {
		return nil, mapDomainError(err)
	}

	// 若上次 Daemon 强杀遗留了非空 ActiveTurnID，在进入休眠态前先将库内与内存状态安全收敛为 FAILED（只读核对态与已归档会话禁写）。
	if !contReadOnly && rec.ArchivedUnixMs == 0 && strings.TrimSpace(rec.ActiveTurnID) != "" {
		if appErr := p.settleInterruptedActiveTurn(ctx, rec, "daemon_restarted_interrupted"); appErr != nil {
			return nil, mapDomainError(appErr)
		}
	}

	pm := p.projectManager()
	projectionDir := ""
	if pm != nil && rec.ProjectID != "" {
		if details, derr := pm.GetProject(ctx, rec.ProjectID); derr == nil && details != nil && details.Project != nil {
			projectionDir = details.Project.ProjectionDir
		}
	}
	if projectionDir == "" && rec.ProjectID != "" {
		projectionDir = rec.EffectiveCWD
	}

	var (
		initSubagents          []*corev1.ExternalSubagentSnapshot
		initCommands           []*corev1.SlashCommandInfo
		initPlans              = []*corev1.SessionPlanSnapshot{}
		initPriorAskToolIDs    []string
		initWaitingForDecision bool
		initWaitingTurnID      string
		activeMsgs             []*contracts.StoredMessage
	)
	if p.store != nil {
		if subs, cmds, snapErr := p.store.LoadSessionRuntimeSnapshots(ctx, sessionID, rec.ActiveTurnID != ""); snapErr == nil {
			initSubagents = subs
			initCommands = cmds
		}
		if ps, ok := p.store.(contracts.PlanStore); ok && ps != nil {
			if loadedPlans, planErr := ps.ListSessionPlans(ctx, sessionID); planErr == nil && len(loadedPlans) > 0 {
				initPlans = loadedPlans
			}
		}
		if msgs, msgErr := p.store.ListAllActiveMessages(ctx, sessionID); msgErr == nil {
			activeMsgs = msgs
			initPriorAskToolIDs, initWaitingForDecision, initWaitingTurnID = deriveAskQuestionStateFromMessages(activeMsgs)
		}
	}
	initContextWindow, initContextTracker := p.hydrateColdContextWindow(ctx, rec, activeMsgs, nil)
	initSkillsInjected := rec.LatestSeq > 0 ||
		(initContextTracker != nil && (initContextTracker.baseline.ExposesSkillTools || strings.TrimSpace(initContextTracker.baseline.SkillsSummary) != ""))

	p.mu.RLock()
	if p.closed {
		p.mu.RUnlock()
		return nil, status.Error(codes.Unavailable, "daemon shutting down")
	}
	if existing, ok := p.actors[sessionID]; ok {
		p.mu.RUnlock()
		return existing, nil
	}
	skills := p.skills
	p.mu.RUnlock()

	var ensureFn func(context.Context, contracts.SessionRecord) (contracts.HarnessSession, string, error)
	if p.harnesses != nil {
		ensureFn = p.ensureSessionHarness
	}

	// 严禁在持有 p.mu.Lock() 期间调用 NewSessionActor：其内部 newActorRollbackCoordinator 会同步触发
	// OnResolveMaxCheckpoints -> resolveMaxRollbackCheckpoints -> p.mu.RLock()，在 p.config 与
	// p.rollbackFactory 同时注入时会导致同一协程写锁重入读锁的不可恢复自死锁。
	actor := NewSessionActor(SessionActorConfig{
		Session:                          rec,
		Harness:                          nil,
		Store:                            p.store,
		Config:                           p.config,
		ModelCatalog:                     p.modelCatalog,
		LookupNativeModelContext:         p.lookupNativeModelContext,
		OnUnmatchedModel:                 p.onUnmatchedModel,
		Approvals:                        p.approvals,
		NoticeBus:                        p.noticeBus,
		CallbackBus:                      p.callbackBus,
		QuotaObserver:                    p.quotaObserver,
		BackgroundSink:                   p.backgroundSink(),
		QuickShellRunner:                 p.quickShellRunnerOrDefault(),
		OnResolveAccountLabel:            p.resolveAccountLabel,
		OnAutomationTurnSettled:          p.notifyAutomationTurnSettled,
		OnTurnSettledWorktreeReconcile:   p.triggerAsyncWorktreeReconcileAfterTurn,
		Projects:                         pm,
		Skills:                           skills,
		ProjectionDir:                    projectionDir,
		OnResolveMountApproval:           p.resolveExternalToolApproval,
		OnListYOLOAutoApproveExternalIDs: p.externalApprovals.ListYOLOAutoApproveIDs,
		OnResolveChildApproval:           p.notifyChildApprovalResolved,
		OnResolveChildHarnessApproval:    p.resolveChildHarnessApproval,
		OnSubSessionStateChanged:         p.handleSubSessionStateChanged,
		OnControlModeChanged:             p.handleControlModeChanged,
		OnListPendingApprovals:           p.listAggregatedPendingApprovalsForSession,
		OnSubSessionApprovalRequested:    p.pushLiveFrameToParent,
		OnSubSessionApprovalResolved:     p.pushLiveFrameToParent,
		OnInterruptCleanupApprovals:      p.cancelSessionMemoryApprovalWaiters,
		OnEnsureHarness:                  ensureFn,
		OnReopenHarness:                  p.reopenSessionHarness,
		OnHibernateCleanup:               p.revokeMCPBridgeTokenStringIfMatch,
		OnHibernateBarrier:               p.registerSessionHibernateBarrier,
		OnWaitHibernateDone:              p.waitSessionHibernateDone,
		InitialExternalSubagents:         initSubagents,
		InitialAvailableCommands:         initCommands,
		InitialPlans:                     initPlans,
		InitialPriorAskQuestionToolIDs:   initPriorAskToolIDs,
		InitialWaitingForDecision:        initWaitingForDecision,
		InitialWaitingDecisionTurnID:     initWaitingTurnID,
		InitialContextTracker:               initContextTracker,
		InitialContextWindow:                initContextWindow,
		InitialSkillsInjectedInSystemPrompt: initSkillsInjected,
		OnBuildStaticBaseline: func(bCtx context.Context, r contracts.SessionRecord, h contracts.HarnessSession) (ContextStaticBaseline, bool) {
			return p.buildContextStaticBaselineForSession(bCtx, r, "", "", 0, h)
		},
		OnHydrateContextWindow: p.hydrateContextWindowForSession,
		InitialClientLocale:    explicitClientLocaleFromContext(ctx),
		ContinuationReadOnly:             contReadOnly,
		InitialOpenContinuation:          openContOp,
		recaps:                           p.recaps,
		autoTagger:                       p.autoTagger,
		OnFirstUserPrompt:                p.scheduleAutoSessionTitle,
		OnComputerTurnEnded:              p.revokeComputerTurn,
		OnBrowserTurnEnded:               p.standbyBrowserSession,
		OnArtifactTurnEnded:              p.releaseArtifactTurnLocks,
		OnIssueAutonomousComputerTurn:    p.issueAutonomousComputerTurn,
		RollbackFactory:                  p.rollbackFactory,
		WorkspaceCheckpointer:            p.workspaceCheckpointer,
		EditDiffTracker:                  p.editDiff,
		DeliverySettings:                 p.deliverySettings,
		OnResolveMaxCheckpoints: func() int {
			p.mu.RLock()
			live := p.actors[sessionID]
			p.mu.RUnlock()
			if live != nil {
				return p.resolveMaxRollbackCheckpoints(live.HarnessKind(), live.ProviderID(), sessionID)
			}
			return p.resolveMaxRollbackCheckpoints(rec.HarnessKind, rec.ProviderID, rec.SessionID)
		},
		OnResolveHeavyPreForkMaxCheckpoints: func() int {
			p.mu.RLock()
			live := p.actors[sessionID]
			p.mu.RUnlock()
			if live != nil {
				return p.resolveHeavyPreForkMaxRollbackCheckpoints(live.HarnessKind(), live.ProviderID(), sessionID)
			}
			return p.resolveHeavyPreForkMaxRollbackCheckpoints(rec.HarnessKind, rec.ProviderID, rec.SessionID)
		},
		OnPurgeQueued:     p.notifyPurgeWorker,
		DaemonEpoch:       p.daemonEpoch,
		HeartbeatInterval: p.heartbeatInterval,
		SubscriberBufSize: p.subscriberBufSize,
	})

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		closeCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		_ = actor.Close(closeCtx)
		cancel()
		return nil, status.Error(codes.Unavailable, "daemon shutting down")
	}
	if existing, ok := p.actors[sessionID]; ok {
		p.mu.Unlock()
		closeCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		_ = actor.Close(closeCtx)
		cancel()
		return existing, nil
	}
	p.actors[sessionID] = actor
	p.mu.Unlock()
	return actor, nil
}

func (p *DaemonCorePool) saveSessionLaunchOpts(sessionID string, opts map[string]string) {
	if strings.TrimSpace(sessionID) == "" || len(opts) == 0 {
		return
	}
	cloned := maps.Clone(opts)
	p.mu.Lock()
	if p.sessionLaunchOpts == nil {
		p.sessionLaunchOpts = make(map[string]map[string]string)
	}
	p.sessionLaunchOpts[sessionID] = cloned
	p.mu.Unlock()
}

func (p *DaemonCorePool) loadSessionLaunchOpts(sessionID string) map[string]string {
	p.mu.RLock()
	defer p.mu.RUnlock()
	opts := p.sessionLaunchOpts[sessionID]
	if len(opts) == 0 {
		return nil
	}
	return maps.Clone(opts)
}

// stripPermissionModeHarnessOptions 剔除易变的权限模式键（mode / permission_mode / dangerously_skip_permissions），
// 确保建会期 sessionLaunchOpts 仅承载静态启动隔离参数，由 rec.ConfigOptions 作为权限模式唯一权威源（BUG 0205）。
func stripPermissionModeHarnessOptions(opts map[string]string) map[string]string {
	if len(opts) == 0 {
		return nil
	}
	var cleaned map[string]string
	for k, v := range opts {
		switch strings.ToLower(strings.TrimSpace(k)) {
		case "mode", "permission_mode", "permission-mode", "dangerously_skip_permissions", "dangerously-skip-permissions":
			continue
		}
		if cleaned == nil {
			cleaned = make(map[string]string, len(opts))
		}
		cleaned[k] = v
	}
	return cleaned
}

func (p *DaemonCorePool) registerSessionHibernateBarrier(sessionID string, done chan struct{}) func() {
	if strings.TrimSpace(sessionID) == "" || done == nil {
		return nil
	}
	p.mu.Lock()
	if p.hibernatingDone == nil {
		p.hibernatingDone = make(map[string]chan struct{})
	}
	p.hibernatingDone[sessionID] = done
	p.mu.Unlock()
	return func() {
		p.mu.Lock()
		if p.hibernatingDone[sessionID] == done {
			delete(p.hibernatingDone, sessionID)
		}
		p.mu.Unlock()
	}
}

func (p *DaemonCorePool) waitSessionHibernateDone(ctx context.Context, sessionID string) error {
	if strings.TrimSpace(sessionID) == "" {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		p.mu.RLock()
		ch := p.hibernatingDone[sessionID]
		p.mu.RUnlock()
		if ch == nil {
			return nil
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return mapDomainError(ctx.Err())
		}
	}
}

// ensureSessionHarness 为休眠态 SessionActor 按需懒唤醒底层 HarnessSession（在 Actor 主循环外执行），
// 复用统一 Skill 投射、一次性 MCP Token 签发、软上限 LRU 降载与建会握手上下文登记管线。
func (p *DaemonCorePool) ensureSessionHarness(
	ctx context.Context,
	rec contracts.SessionRecord,
) (contracts.HarnessSession, string, error) {
	return p.reopenSessionHarnessWithLRU(ctx, rec, nil, true)
}

// reopenSessionHarness 在不更换顶层 SessionID 与 ExternalSessionID 的前提下，
// 供 Actor 主循环原地 1:1 替换底层 HarnessSession（如权限模式或挂载边界重建）；
// 原地替换不净增外部进程且运行于主循环内，跳过跨 Actor 同步 LRU 避免双 Actor 邮箱环等死锁。
func (p *DaemonCorePool) reopenSessionHarness(
	ctx context.Context,
	rec contracts.SessionRecord,
	extraHarnessOpts map[string]string,
) (contracts.HarnessSession, string, error) {
	return p.reopenSessionHarnessWithLRU(ctx, rec, extraHarnessOpts, false)
}

func (p *DaemonCorePool) reopenSessionHarnessWithLRU(
	ctx context.Context,
	rec contracts.SessionRecord,
	extraHarnessOpts map[string]string,
	enforceLRU bool,
) (contracts.HarnessSession, string, error) {
	if p.harnesses == nil {
		return nil, "", fmt.Errorf("%w: harness manager is not configured", contracts.ErrPreconditionFailed)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	if enforceLRU {
		p.enforceMaxLiveProcessesForNewOpen(ctx, rec.HarnessKind, rec.SessionID)
	}

	pm := p.projectManager()
	var (
		reposSummary  string
		sandboxPaths  []string
		projectionDir string
		projDetails   *contracts.ProjectDetails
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
	if projectionDir == "" && rec.ProjectID != "" {
		projectionDir = rec.EffectiveCWD
	}

	// 唤醒/重建握手期登记只读上下文，确保对端在 session/new 或 session/load 回调 mcpbridge 时上下文立即可见（incidents/0006）。
	effectiveProviderID := contracts.ResolveEffectiveProviderID(rec.ProviderID, rec.HarnessKind)
	registeredOpening := false
	p.mu.Lock()
	if p.openingSessions == nil {
		p.openingSessions = make(map[string]openingSessionContext)
	}
	if _, exists := p.openingSessions[rec.SessionID]; !exists {
		p.openingSessions[rec.SessionID] = openingSessionContext{
			projectID:       rec.ProjectID,
			workspaceRoot:   rec.WorkspaceRoot,
			effectiveCWD:    rec.EffectiveCWD,
			projectionDir:   projectionDir,
			parentSessionID: rec.ParentSessionID,
			subSessionDepth: rec.SubSessionDepth,
			harnessKind:     rec.HarnessKind,
			providerID:      effectiveProviderID,
		}
		registeredOpening = true
	}
	p.mu.Unlock()
	if registeredOpening {
		defer func() {
			p.mu.Lock()
			delete(p.openingSessions, rec.SessionID)
			p.mu.Unlock()
		}()
	}

	p.prepareSessionSkills(ctx, rec.SessionID, rec.ProjectID, rec.WorkspaceRoot, projectionDir)
	isolationMode := p.resolveHarnessIsolationMode(ctx, rec.HarnessKind, effectiveProviderID)
	mcpSpec, err := p.issueMCPBridgeForSession(rec.SessionID)
	if err != nil {
		return nil, "", err
	}
	skillTools := p.skillToolRouter()
	hasMCPForSkills := mcpSpec != nil &&
		!(rec.HarnessKind == corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY && p.isAntigravityStreamJSONProtocol(ctx, rec.SessionID, effectiveProviderID, extraHarnessOpts))
	skillsSummary, _ := p.buildSessionSkillsSummaryForOpen(
		ctx,
		rec.SessionID,
		rec.ProjectID,
		rec.WorkspaceRoot,
		rec.HarnessKind,
		hasMCPForSkills,
		skillTools != nil,
	)

	// 先还原建会期保留的会话级静态隔离/启动选项（剔除陈旧权限键，防止降级为 default 后休眠唤醒复活 Zombie YOLO，BUG 0205），
	// 再叠加最新 ConfigOptions 权威权限模式、思考深度与本次重建显式覆盖参数，保证休眠与原地重建后不漂移。
	mergedOpts := stripPermissionModeHarnessOptions(p.loadSessionLaunchOpts(rec.SessionID))
	modeOpts := contracts.HarnessOptionsForPermissionMode(
		contracts.ExtractPermissionModeFromConfigOptions(rec.ConfigOptions),
	)
	if len(modeOpts) > 0 {
		if mergedOpts == nil {
			mergedOpts = make(map[string]string, len(modeOpts))
		}
		for k, v := range modeOpts {
			mergedOpts[k] = v
		}
	}
	effortOpts := contracts.HarnessOptionsForEffort(
		contracts.ExtractEffortFromConfigOptions(rec.ConfigOptions),
	)
	if len(effortOpts) > 0 {
		if mergedOpts == nil {
			mergedOpts = make(map[string]string, len(effortOpts))
		}
		for k, v := range effortOpts {
			mergedOpts[k] = v
		}
	}
	if rec.HarnessKind != corev1.HarnessKind_HARNESS_KIND_BAMBOO {
		savedModel := contracts.ExtractModelFromConfigOptions(rec.ConfigOptions)
		if savedModel == "" {
			if existing := strings.TrimSpace(mergedOpts["model"]); existing != "" {
				savedModel = existing
			} else {
				savedModel = strings.TrimSpace(rec.ModelID)
			}
		}
		if savedModel != "" {
			if mergedOpts == nil {
				mergedOpts = make(map[string]string, 1)
			}
			mergedOpts["model"] = savedModel
		}
	}
	if len(extraHarnessOpts) > 0 {
		if mergedOpts == nil {
			mergedOpts = make(map[string]string, len(extraHarnessOpts))
		}
		for k, v := range extraHarnessOpts {
			mergedOpts[k] = v
		}
	}

	// 首次延迟激活建会尚未打开过引擎时按新建语义打开（Restoring=false），
	// 仅以已存在的外部会话 ID 或有效回合检查点（UndoCount > 0）判定恢复态，避免带预设 model_id 的延迟建会在重启后首开被误判为恢复。
	p.mu.RLock()
	_, isDeferredInitialOpen := p.deferredOpenSessions[rec.SessionID]
	p.mu.RUnlock()
	isRestoring := !isDeferredInitialOpen &&
		(strings.TrimSpace(rec.ExternalSessionID) != "" || rec.UndoCount > 0)

	var initialPlans []*corev1.SessionPlanSnapshot
	if isRestoring {
		p.mu.RLock()
		liveActor := p.actors[rec.SessionID]
		p.mu.RUnlock()
		if liveActor != nil {
			initialPlans = liveActor.SnapshotActivePlans()
		} else if ps, ok := p.store.(contracts.PlanStore); ok && ps != nil {
			if loaded, lErr := ps.ListSessionPlans(ctx, rec.SessionID); lErr == nil {
				initialPlans = cloneSessionPlanSnapshots(loaded)
			}
		}
	}

	pluginTools, pluginRT := p.composeSessionTools(ctx, rec.WorkspaceRoot, pm, rec.SubSessionDepth)
	nativePlugins := p.resolveNativeExternalPlugins(ctx)
	hSess, err := p.harnesses.OpenSession(ctx, contracts.OpenSessionOptions{
		Restoring:              isRestoring,
		SessionID:              rec.SessionID,
		ProjectID:              rec.ProjectID,
		WorkspaceRoot:          rec.WorkspaceRoot,
		EffectiveCWD:           rec.EffectiveCWD,
		HarnessKind:            rec.HarnessKind,
		ProviderID:             effectiveProviderID,
		AccountID:              contracts.NormalizeAccountID(rec.AccountID),
		ExternalSessionID:      rec.ExternalSessionID,
		ModelProvider:          rec.ModelProvider,
		ModelID:                rec.ModelID,
		Instruction:            rec.Instruction,
		HarnessOptions:         mergedOpts,
		RegisteredReposSummary: reposSummary,
		SkillsSummary:          skillsSummary,
		SkillTools:             skillTools,
		ProposeRepoRename:      p.repoRenameTool(rec.SessionID, rec.ParentSessionID, rec.HarnessKind),
		SandboxAllowedPaths:    sandboxPaths,
		PluginTools:            pluginTools,
		PluginRuntime:          pluginRT,
		PluginToolRouter:       p.pluginToolRouterForSession(),
		NativeExternalPlugins:  nativePlugins,
		IsolationMode:          isolationMode,
		MCPBridge:              mcpSpec,
		ArtifactTools:          p.artifactToolRouter(),
		BrowserTools:           p.browserToolRouterForSession(ctx, rec.SessionID),
		QuickShellTools:        p.quickShellToolRouter(),
		ComputerTools:          p.computerToolRouter(),
		ComputerTokenAuth:      p.computerTokenAuthenticator(),
		InitialPlans:           initialPlans,
		HasTempCloneMount:      p.projectHasTempCloneMountOrHistory(ctx, rec.ProjectID, projDetails),
	})
	if err != nil {
		p.revokeMCPBridgeTokenIfMatch(rec.SessionID, mcpSpec)
		return nil, "", err
	}
	if isDeferredInitialOpen {
		p.mu.Lock()
		delete(p.deferredOpenSessions, rec.SessionID)
		p.mu.Unlock()
	}
	hasSkillToolsChannel := false
	if rec.HarnessKind == corev1.HarnessKind_HARNESS_KIND_BAMBOO {
		hasSkillToolsChannel = skillTools != nil
	} else if invSess, ok := hSess.(contracts.ContextInventorySession); ok && invSess != nil {
		hasSkillToolsChannel = invSess.ExposesMCPTools()
	} else {
		hasSkillToolsChannel = mcpSpec != nil
	}
	if !isRestoring && hasSkillToolsChannel {
		p.alignSessionSkillsBaseline(ctx, rec.SessionID)
	}
	mcpToken := ""
	if mcpSpec != nil {
		mcpToken = mcpSpec.Token
	}
	return hSess, mcpToken, nil
}

func (p *DaemonCorePool) resolveNativeExternalPlugins(ctx context.Context) []contracts.NativeExternalPlugin {
	if p == nil {
		return nil
	}
	rt := p.pluginRuntime()
	if rt == nil {
		return nil
	}
	if prov, ok := rt.(contracts.NativeExternalPluginProvider); ok && prov != nil {
		return prov.ListEnabledNativeExternalPlugins(ctx)
	}
	return nil
}

func (p *DaemonCorePool) revokeMCPBridgeTokenIfMatch(sessionID string, spec *contracts.MCPBridgeSpec) {
	if spec == nil {
		return
	}
	p.revokeMCPBridgeTokenStringIfMatch(sessionID, spec.Token)
}

// revokeMCPBridgeTokenStringIfMatch 仅按精确令牌比对吊销指定会话的 MCP Token，
// 绝不无条件调用 RevokeSession 误杀并发刚唤醒的新令牌。
func (p *DaemonCorePool) revokeMCPBridgeTokenStringIfMatch(sessionID, token string) {
	if strings.TrimSpace(sessionID) == "" || strings.TrimSpace(token) == "" {
		return
	}
	p.unregisterBackgroundSessionSecret(sessionID, token)
	b := p.MCPBridge()
	if b == nil {
		return
	}
	if matcher, ok := b.(interface {
		RevokeSessionIfMatch(sessionID, token string) bool
	}); ok {
		matcher.RevokeSessionIfMatch(sessionID, token)
		return
	}
	// 兜底：若测试替身未实现 RevokeSessionIfMatch，仅当会话无活句柄、不在唤醒且无握手期登记时才吊销以防误杀并发新令牌。
	p.mu.RLock()
	actor := p.actors[sessionID]
	_, opening := p.openingSessions[sessionID]
	p.mu.RUnlock()
	if !opening && (actor == nil || (!actor.HasLiveHarness() && !actor.waking.Load())) {
		b.RevokeSession(sessionID)
	}
}

// scheduleAutoSessionTitle 在平台内置高阶能力 auto_title 开启时，异步为仍保持默认占位或首条预览标题的会话生成简洁标题（design/0067）。
// 任何关闭、未配置或推理失败均静默降级，绝不阻塞主对话流程，也绝不覆盖用户手动修改后的标题。
func (p *DaemonCorePool) scheduleAutoSessionTitle(sessionID, currentTitle, firstPrompt string, titleIsPreview bool, reqLocale string) {
	if p == nil || p.titleSuggester == nil {
		return
	}
	if !isDefaultPlaceholderTitle(currentTitle) && !titleIsPreview {
		return
	}
	prompt := strings.TrimSpace(firstPrompt)
	if prompt == "" {
		return
	}

	previewTitle := ""
	if titleIsPreview {
		previewTitle = strings.TrimSpace(currentTitle)
	}
	suggester := p.titleSuggester
	baseCtx := p.reapCtx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	if trimmedLocale := strings.TrimSpace(reqLocale); trimmedLocale != "" {
		baseCtx = i18n.WithLocale(baseCtx, trimmedLocale)
	}
	go func() {
		ctx, cancel := context.WithTimeout(baseCtx, 20*time.Second)
		defer cancel()

		suggested, err := suggester.SuggestSessionTitle(ctx, prompt)
		if err != nil || strings.TrimSpace(suggested) == "" {
			return
		}

		// 再次校验池未关闭且用户未在推理期间手工改名，避免覆盖用户手动重命名。
		p.mu.RLock()
		if p.closed {
			p.mu.RUnlock()
			return
		}
		actor := p.actors[sessionID]
		p.mu.RUnlock()
		if actor != nil && actor.IsUserRenamed() {
			return
		}

		titleVal := strings.TrimSpace(suggested)
		p.applyAutoSessionTitle(ctx, sessionID, titleVal, previewTitle)
	}()
}

// applyAutoSessionTitleIfDefault 仅在会话未被用户手工重命名且仍允许自动命名时写入平台自动标题，
// 保持 user_renamed = false，用户仍可随时改名。
func (p *DaemonCorePool) applyAutoSessionTitleIfDefault(ctx context.Context, sessionID, titleVal string) {
	p.applyAutoSessionTitle(ctx, sessionID, titleVal, "")
}

func (p *DaemonCorePool) applyAutoSessionTitle(ctx context.Context, sessionID, titleVal, previewTitle string) {
	if p == nil || p.store == nil || titleVal == "" {
		return
	}
	rec, err := p.store.GetSession(ctx, sessionID)
	if err != nil || rec == nil || rec.UserRenamed {
		return
	}
	eligible := isDefaultPlaceholderTitle(rec.Title) ||
		rec.TitleIsPreview ||
		rec.TitleSource == contracts.SessionTitleSourceHarness ||
		(previewTitle != "" && rec.Title == previewTitle && rec.TitleSource == contracts.SessionTitleSourceDefault)
	if !eligible {
		return
	}
	if err := p.store.UpdateSessionBasicMetadata(ctx, sessionID, contracts.SessionBasicMetadataUpdate{
		Title: &titleVal, TitleSource: contracts.SessionTitleSourceBamboo, ExpectedTitle: rec.Title,
	}); err != nil {
		return
	}
	p.mu.RLock()
	actor := p.actors[sessionID]
	p.mu.RUnlock()
	projectID := strings.TrimSpace(rec.ProjectID)
	if actor != nil {
		actor.MarkAutoTitleUpdated(titleVal, contracts.SessionTitleSourceBamboo)
		if actorProjID := strings.TrimSpace(actor.ProjectID()); actorProjID != "" {
			projectID = actorProjID
		}
	}
	syncOwnedProjectDisplayName(ctx, p.store, p.projectManager(), p.noticeBus, sessionID, projectID, titleVal)
	if p.noticeBus != nil {
		p.noticeBus.PublishSessionChanged(&corev1.SessionChangedNotice{
			SessionId:  sessionID,
			Action:     "updated",
			Title:      titleVal,
			TurnStatus: rec.TurnStatus,
			LatestSeq:  rec.LatestSeq,
		})
	}
}
