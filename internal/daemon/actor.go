package daemon

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/plan"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/VerdorAI/VerdorDaemon/internal/modelcatalog"
	"github.com/VerdorAI/VerdorDaemon/internal/runtimesnapshot"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// SessionActorConfig 定义构造单个 [SessionActor] 所需的会话状态、执行驱动与运行参数。
type SessionActorConfig struct {
	Session                             *contracts.SessionRecord                                                                                                                                  // 会话初始元数据快照（构造时会拷贝一份由 Actor 独占维护）
	Harness                             contracts.HarnessSession                                                                                                                                  // 关联的 Harness 执行会话；允许为 nil（此时 Turn/Steer/FollowUp 返回前置条件失败）
	Store                               contracts.Store                                                                                                                                           // SQLite 持久化接口；为 nil 时仅更新内存状态与环形缓冲
	Config                              contracts.ConfigManager                                                                                                                                   // 可选全局配置管理器，供运行时上下文校准读取最新 models.json（design/0069）
	ModelCatalog                        *modelcatalog.Catalog                                                                                                                                     // 可选模型目录缓存，用于五级权威上下文上限校准（design/0069）
	LookupNativeModelContext            modelcatalog.NativeContextLookupFunc                                                                                                                      // 可选原生模型上下文查询回调（Codex config.toml / Pi models.json）
	OnUnmatchedModel                    modelcatalog.UnmatchedQueryObserver                                                                                                                       // 可选未识别模型观察回调，记录近期未命中上下文查询
	Approvals                           *ApprovalBroker                                                                                                                                           // 跨端审批仲裁器；为 nil 时 ResolveApproval 返回前置条件失败
	NoticeBus                           *NoticeBus                                                                                                                                                // 全局通知总线；为 nil 时跳过全局会话及审批通知广播
	CallbackBus                         *CallbackBus                                                                                                                                              // 纯内存瞬时回调总线；为 nil 时跳过 CallbackService 实时进度扇出
	Projects                            contracts.ProjectManager                                                                                                                                  // 可选虚拟项目管理器，用于实时事件路径还原与拓扑同步
	Skills                              contracts.SkillRegistry                                                                                                                                   // 可选动态 Skill 注册表，用于 Turn 前置增量索引注入（通道 B）
	ProjectionDir                       string                                                                                                                                                    // 虚拟项目投影根目录绝对路径（为空时默认取 Session.EffectiveCWD）
	OnResolveMountApproval              func(ctx context.Context, approvalID string, decision contracts.ApprovalDecision) (bool, error)                                                           // 处理内置挂载、派生越界与需审批插件工具裁决的回调
	OnListYOLOAutoApproveExternalIDs    func(sessionID string) []string                                                                                                                           // 查询当前会话允许随 YOLO 切换自动放行的非敏感挂起外部审批 ID（仅含外部 MCP 与常规插件，不含越权挂载审批）
	OnResolveChildApproval              func(ctx context.Context, targetSessionID string, rec *contracts.ApprovalRecord, approvalID string, decision contracts.ApprovalDecision, clientID string) // 父会话代裁决子会话审批时同步通知子会话的回调
	OnResolveChildHarnessApproval       func(ctx context.Context, targetSessionID, approvalID string, decision contracts.ApprovalDecision) error                                                  // 父会话代裁决子会话底层 Harness 审批时的转发回调
	OnSubSessionStateChanged            func(sessionID, parentSessionID, newState, title, outcomeSummary string)                                                                                  // 子会话运行态变化或结算时的池级持久化与父会话通知回调
	OnControlModeChanged                func(sessionID, hostSessionID string, mode corev1.SessionControlMode, handbackSummary string)                                                             // 会话控制权变更时的池级通知回调（用于唤醒 wait_subsessions）
	OnListPendingApprovals              func(ctx context.Context, sessionID string) []*corev1.PendingApproval                                                                                     // 聚合查询待审批列表回调（父会话握手自动包含直属子审批）
	OnSubSessionApprovalRequested       func(parentSessionID string, frame *corev1.SessionServerFrame)                                                                                            // 子会话产生新审批时向直属父会话活流实时推送帧的回调
	OnSubSessionApprovalResolved        func(parentSessionID string, frame *corev1.SessionServerFrame)                                                                                            // 子会话审批结束时向直属父会话活流实时推送消卡帧的回调
	OnInterruptCleanupApprovals         func(sessionID, reason string)                                                                                                                            // 会话中止时唤醒并清理池级内存工具审批等待器的回调
	OnEnsureHarness                     func(ctx context.Context, rec contracts.SessionRecord) (contracts.HarnessSession, string, error)                                                          // 按需懒唤醒底层 HarnessSession 并返回当次签发的 MCP Token
	OnReopenHarness                     func(ctx context.Context, rec contracts.SessionRecord, harnessOpts map[string]string) (contracts.HarnessSession, string, error)                           // 在不更换顶层 SessionID 的前提下重建底层 HarnessSession（用于 YOLO/权限模式或挂载变更安全边界重启），同时返回新 MCP Token
	OnHibernateCleanup                  func(sessionID, oldMCPToken string)                                                                                                                       // 休眠或脱离收尾时按精确令牌吊销旧 MCP Token 的回调（绝不无条件吊销会话全部令牌）
	OnHibernateBarrier                  func(sessionID string, done chan struct{}) (release func())                                                                                               // 可选：在池级跨 Actor 代次登记后台休眠收尾屏障的回调
	OnWaitHibernateDone                 func(ctx context.Context, sessionID string) error                                                                                                         // 可选：新唤醒等待池级遗留休眠收尾屏障收敛的回调
	InitialMCPToken                     string                                                                                                                                                    // 随初始 Harness 签发的一次性 MCP Bridge Token（供首次休眠精确吊销）
	InitialExternalSubagents            []*corev1.ExternalSubagentSnapshot                                                                                                                        // 休眠/冷启动恢复时从事件表水合的外部子代理快照
	InitialAvailableCommands            []*corev1.SlashCommandInfo                                                                                                                                // 休眠/冷启动恢复时从事件表水合的引擎动态斜杠命令快照
	InitialPlans                        []*corev1.SessionPlanSnapshot                                                                                                                             // 休眠/冷启动恢复时从 session_plans 水合的活跃执行计划快照（nil 时若 Store 实现 PlanStore 则自动水合）
	InitialPriorAskQuestionToolIDs      []string                                                                                                                                                  // 休眠/冷启动恢复时从主线活跃消息水合的历史提问工具 ID，防止后续回答轮重放旧工具帧误置等待态
	InitialWaitingForDecision           bool                                                                                                                                                      // 休眠/冷启动恢复时从主线末轮水合的决策等待态
	InitialWaitingDecisionTurnID        string                                                                                                                                                    // 休眠/冷启动恢复时对应的未决提问回合 ID
	InitialClientLocale                 string                                                                                                                                                    // 可选：建会或唤醒时入站上下文显式携带的客户端语言标识（供异步高阶能力兜底继承）
	ContinuationReadOnly                bool                                                                                                                                                      // 启动恢复发现已建段会话缺失唯一 active 段时置为 true，仅允许只读核对
	InitialOpenContinuation             *contracts.ContinuationOperationRecord                                                                                                                    // 启动恢复存在未终结接续（如 reconcile_required）时注入 Actor 锁定写操作
	recaps                              *recapScheduler
	autoTagger                          *autoTagScheduler
	DeliverySettings                    func() (mergeSteering, mergeFollowUp bool)                                                    // 动态读取运行中消息合并设置（design/0054）
	OnFirstUserPrompt                   func(sessionID, currentTitle, firstPrompt string, titleIsPreview bool, reqLocale string)      // 首轮用户发言受理后触发的轻量非阻塞回调（供平台内置自动标题等增强能力使用）
	OnComputerTurnEnded                 func(ctx context.Context, sessionID, turnID, reason string)                                   // 受控 Computer Use 回合结算、中断或脱离时同步撤销租约与逐轮凭据的回调
	OnBrowserTurnEnded                  func(ctx context.Context, sessionID, reason string)                                           // 受控 Browser Use 回合结算、中断或脱离时将活跃受控标签切换为灰色待命锁定态的回调
	OnArtifactTurnEnded                 func(sessionID, turnID, reason string)                                                        // 回合结算、中断、切模式、脱离或关闭时统一释放该会话 Turn 级产物局部占用锁的回调（design/0071）
	OnIssueAutonomousComputerTurn       func(ctx context.Context, sessionID, turnID string) (*contracts.ComputerTurnCredential, bool) // 顶层 Bamboo 回合在总开关开启时按需签发自主 Computer Use 逐轮凭据的回调
	RollbackFactory                     contracts.RollbackCoordinatorFactory                                                          // 可选回退薄封装协调器工厂（由 internal/app 注入，保持 daemon 与 harness 零包耦合）
	WorkspaceCheckpointer               contracts.WorkspaceCheckpointer                                                               // 可选宿主工作区文件检查点引擎（由 internal/app 注入，design/0043）
	EditDiffTracker                     *SessionEditDiffTracker                                                                       // 可选会话级已编辑内容差异追踪与核销协调器（design/0098）
	OnResolveMaxCheckpoints             func() int                                                                                    // 动态解析当前会话生效的回退检查点上限（0..50，供配置热生效）
	OnResolveHeavyPreForkMaxCheckpoints func() int                                                                                    // 可选：独立解析重型预分叉对话轨的保留上限（BUG 0197 双轨配额解耦）
	OnPurgeQueued                       func()                                                                                        // 异步外部快照销毁发件箱写入新任务时的无锁唤醒回调
	OnResolveAccountLabel               func(ctx context.Context, providerID, accountID string) string                                // 可选账号展示别名解析回调（design/0068，用于水合实时事件与握手快照）
	OnAutomationTurnSettled             func(ctx context.Context, sessionID, turnID string, status corev1.TurnStatus, errMsg string)  // 可选自动化回合结算回调（design/0065）
	OnTurnSettledWorktreeReconcile      func(projectID string)                                                                        // 可选回合结算后触发零 fork Worktree 目录快照对账回调（design/0105）
	QuotaObserver                       contracts.QuotaObserver                                                                       // 可选旁路订阅配额观测器（异步接收活跃会话捕获的限额快照）
	BackgroundSink                      contracts.SessionBackgroundSink                                                               // 可选后台异步任务与只读日志观测接收器（design/0081）
	QuickShellRunner                    contracts.QuickShellRunner                                                                    // 可选单命令 PTY 快捷终端执行器（design/0104）
	InitialStaticContext                *ContextStaticBaseline                                                                        // 可选初始静态上下文构成基线（design/0095）
	InitialStaticContextDeferred        bool                                                                                          // 延迟建会快路径标记：仅填零扫盘基础基线，首屏由 GetSessionSnapshot/WatchSession 按需水合完整 ESTIMATED_ONLY
	InitialContextTracker               *ContextCompositionTracker                                                                    // 可选冷恢复已重建的上下文构成追踪器（design/0095）
	InitialContextWindow                *contracts.ContextWindowSnapshot                                                              // 可选冷恢复/建会初始上下文水位快照（design/0095）
	InitialSkillsInjectedInSystemPrompt bool                                                                                          // 标记建会 SystemPrompt 已注入 SkillsSummary，首轮跳过通道 B 全量兜底
	OnBuildStaticBaseline               func(ctx context.Context, rec contracts.SessionRecord, hSess contracts.HarnessSession) (ContextStaticBaseline, bool) // 唤醒/重建在循环外异步重建静态基线的回调
	OnHydrateContextWindow              func(ctx context.Context, sessionID string) *contracts.ContextWindowSnapshot                  // WatchSession 在循环外单点水合休眠态上下文水位的回调（BUG 0108）
	DaemonEpoch                         string                                                                                        // 当前守护进程启动纪元标识
	HeartbeatInterval                   time.Duration                                                                                 // WatchSession 流心跳周期；小于等于 0 时采用 [DefaultSessionHeartbeatInterval]
	SubscriberBufSize                   int                                                                                           // 单个订阅者的帧缓冲容量；小于等于 0 时采用 [SessionSubscriberQueueSize]
}

// SessionActor 为单个会话维护单线程 Actor 模型，串行化所有客户端指令、
// Harness 事件转换、单调序列号分配、事务持久化与多端扇出。
//
// 所有可变会话状态均严格归属于内部唯一事件循环 goroutine，
// 从而在不引入粗粒度锁的情况下保持严格的帧序一致性，并对慢消费者执行单流隔离断路保护。
type SessionActor struct {
	sessionID         string        // 所托管会话唯一标识
	parentSessionID   string        // 发起派生的顶层父会话 ID（不可变，顶层会话为空）
	subSessionDepth   uint32        // 会话派生深度（不可变，0=顶层，1=SubSession）
	createdUnixMs     int64         // 会话创建 Unix 毫秒时间戳（不可变，供任务管理器只读展示）
	daemonEpoch       string        // 守护进程启动纪元标识
	heartbeatInterval time.Duration // 订阅流心跳周期
	subscriberBufSize int           // 单订阅者缓冲队列容量

	store                               contracts.Store                                                                                 // SQLite 持久化契约
	config                              contracts.ConfigManager                                                                         // 全局配置管理器（用于读取最新 models.json 校准上下文上限）
	modelCatalog                        *modelcatalog.Catalog                                                                           // 模型目录缓存（用于四引擎五级上下文上限校准）
	lookupNativeModelContext            modelcatalog.NativeContextLookupFunc                                                            // 原生配置上下文查询回调（Codex config.toml / Pi models.json）
	onUnmatchedModel                    modelcatalog.UnmatchedQueryObserver                                                             // 未识别模型上下文观察回调
	approvals                           *ApprovalBroker                                                                                 // 工具审批仲裁器
	noticeBus                           *NoticeBus                                                                                      // 全局通知总线
	callbackBus                         *CallbackBus                                                                                    // 纯内存瞬时回调总线（绝不落盘）
	projects                            contracts.ProjectManager                                                                        // 虚拟项目管理器
	skills                              contracts.SkillRegistry                                                                         // 动态 Skill 注册表（用于 Turn 增量差集消费）
	onResolveMountApproval              func(ctx context.Context, approvalID string, decision contracts.ApprovalDecision) (bool, error) // 内置挂载与需审批插件工具裁决回调
	onListYOLOAutoApproveExternalIDs    func(sessionID string) []string                                                                 // 查询允许随 YOLO 切换自动放行的非敏感外部审批 ID 回调
	onResolveChildApproval              func(ctx context.Context, targetSessionID string, rec *contracts.ApprovalRecord, approvalID string, decision contracts.ApprovalDecision, clientID string)
	onResolveChildHarnessApproval       func(ctx context.Context, targetSessionID, approvalID string, decision contracts.ApprovalDecision) error
	onSubSessionStateChanged            func(sessionID, parentSessionID, newState, title, outcomeSummary string)
	onControlModeChanged                func(sessionID, hostSessionID string, mode corev1.SessionControlMode, handbackSummary string)
	onListPendingApprovals              func(ctx context.Context, sessionID string) []*corev1.PendingApproval
	onSubSessionApprovalRequested       func(parentSessionID string, frame *corev1.SessionServerFrame)
	onSubSessionApprovalResolved        func(parentSessionID string, frame *corev1.SessionServerFrame)
	onInterruptCleanupApprovals         func(sessionID, reason string)
	onEnsureHarness                     func(ctx context.Context, rec contracts.SessionRecord) (contracts.HarnessSession, string, error)
	onReopenHarness                     func(ctx context.Context, rec contracts.SessionRecord, harnessOpts map[string]string) (contracts.HarnessSession, string, error)
	onHibernateCleanup                  func(sessionID, oldMCPToken string)
	onHibernateBarrier                  func(sessionID string, done chan struct{}) (release func())
	onWaitHibernateDone                 func(ctx context.Context, sessionID string) error
	recaps                              *recapScheduler
	autoTagger                          *autoTagScheduler
	onFirstUserPrompt                   func(sessionID, currentTitle, firstPrompt string, titleIsPreview bool, reqLocale string)
	onComputerTurnEnded                 func(ctx context.Context, sessionID, turnID, reason string)
	onBrowserTurnEnded                  func(ctx context.Context, sessionID, reason string)
	onArtifactTurnEnded                 func(sessionID, turnID, reason string)
	onIssueAutonomousComputerTurn       func(ctx context.Context, sessionID, turnID string) (*contracts.ComputerTurnCredential, bool)
	onResolveMaxCheckpoints             func() int
	onResolveHeavyPreForkMaxCheckpoints func() int
	onPurgeQueued                       func()
	onResolveAccountLabel               func(ctx context.Context, providerID, accountID string) string
	onAutomationTurnSettled             func(ctx context.Context, sessionID, turnID string, status corev1.TurnStatus, errMsg string)
	onTurnSettledWorktreeReconcile      func(projectID string)
	onBuildStaticBaseline               func(ctx context.Context, rec contracts.SessionRecord, hSess contracts.HarnessSession) (ContextStaticBaseline, bool)
	onHydrateContextWindow              func(ctx context.Context, sessionID string) *contracts.ContextWindowSnapshot
	quotaObserver                       contracts.QuotaObserver
	bgSink                              contracts.SessionBackgroundSink // 后台异步任务与只读日志观测接收器（design/0081）
	quickShellRunner                    contracts.QuickShellRunner      // 单命令 PTY 快捷终端执行与溯源器（design/0104）
	quickShellExitCh                    chan contracts.QuickShellExitEvent
	quickShellMeta                      map[string]*quickShellTrackedEntry // 仅由主循环维护的 task_id -> 消息与续答元数据映射
	bgTaskCh                            chan bgTaskOp                   // 每会话有界保序后台任务投递通道（仅由主循环写入与关闭）
	bgWorkerStarted                     bool                            // 标记单消费者后台协程是否已按需启动（仅由主循环读写）
	bgWorkerDone                        chan struct{}                   // 后台消费者协程排空退出信号（经 metaMu 发布供 Close 等待）
	bgReconcileOnExit                   atomic.Bool                     // 标记主循环退出时需在排空后触发 ReconcileSessionHarnessClosed
	bgPendingUpdates                    atomic.Int32                    // 队列中尚未落盘的 Updated 操作数（用于消除休眠判定微竞态）
	liveObservedTaskIDs                 map[string]struct{}             // 仅由主循环维护的已观测活跃外部任务 ID 集
	observedTasks                       map[string]observedTaskTrack    // 仅由主循环维护的外部/后台任务元数据追踪表（用于 WAITING_ASYNC 5 条件判定，BUG 0195）
	terminalObservedTaskIDs             map[string]int64                // 同轮已自然收敛终态的非定时任务 ID -> 终态时间戳（防止上游乱序 RUNNING 复活）
	lastMainActivityMs                  int64                           // 最近一次父主线（subagent_id==""）思考/正文/工具活动时间戳（Unix ms）
	lastMainActivityAt                  time.Time                       // 最近一次父主线活动的 Actor 本地单调时刻（免疫外部/子代理事件时钟偏移）
	lastMainEventKind                   mainActivityKind                // 最近一次父主线活动类别（区分正文、异步派发工具完成与思考/普通工具活跃期）
	turnDispatchedAsyncWaiter           bool                            // 本活跃回合是否已派发或观测到阻断型异步等待物
	asyncQuiesceBounceCount             int                             // 同轮内等待物未变化却由主线自发从 WAITING_ASYNC 弹回 ACTIVE 的次数（防往复抖动退避）
	foregroundPhase                     corev1.SessionForegroundPhase   // 当前权威前景静默阶段（IDLE / ACTIVE / WAITING_DECISION / WAITING_ASYNC）
	asyncWaitSummary                    *corev1.SessionAsyncWaitSummary // 处于 WAITING_ASYNC 时的活跃等待物汇总
	asyncQuiesceTimer                   *time.Timer                     // 一次性前景静默防抖计时器（仅由 Actor 主循环读写）
	asyncQuiesceTimerCh                 <-chan time.Time                // 静默防抖到期通道（空时为 nil，不触发 select）
	asyncQuiesceTextDelay               time.Duration                   // 可选测试覆写：正文静默防抖阈值（<=0 使用默认 2.5s）
	asyncQuiesceToolDelay               time.Duration                   // 可选测试覆写：异步派发工具完成静默防抖阈值（<=0 使用默认 4.0s）
	asyncQuiesceActiveWorkDelay         time.Duration                   // 可选测试覆写：思考/普通同步工具活跃期静默兜底阈值（<=0 使用默认 15s）
	workspaceCheckpointer               contracts.WorkspaceCheckpointer
	rollbackFactory                     contracts.RollbackCoordinatorFactory
	rollback                            contracts.SessionRollbackCoordinator
	editDiff                            *SessionEditDiffTracker             // 会话级已编辑内容差异追踪协调器（design/0098）
	pendingWriteToolCalls               map[string]*trackedWriteToolCall    // 当前轮次写文件工具 Started -> Completed 缓存表（仅主循环读写）
	erroredWriteToolCalls               map[string]bool                     // 当前轮次报错结束的写工具槽位（拦截 BUG 0130 迟到回填）
	pendingWriteSampleBytes             int64                               // 当前轮次内存 pre_tool 预采样已占字节数（硬上限 8 MiB）
	turnEditStartMs                     int64                               // 当前轮次用于重叠时间窗判定的启动时间戳
	turnEditRepos                       []string                            // 当前轮次关联的物理 Git 仓库列表
	turnEditWG                          sync.WaitGroup                      // 等待本轮异步工具编辑落库在 TurnSettled 前收敛
	turnEditTouchedMu                   sync.Mutex                          // 保护 turnTouchedEditPaths 跨协程并发写入
	turnTouchedEditPaths                map[string]struct{}                 // 本轮由实时写工具触碰的物理文件键集（用于同仓并发抗污染）
	firstUserPromptFired                bool                     // 标记当前 Actor 是否已触发首轮用户消息回调（仅由 Actor 主循环独占读写）
	firstPromptTitle                    string                   // 与桌面首轮预览完全匹配的临时标题，仅供 Harness 接管
	harness                             contracts.HarnessSession // 底层执行引擎会话驱动（由主循环写入，经 metaMu 同步供跨协程安全读取）
	activeMCPToken                      string                   // 当前活跃底层 Harness 对应的当次 MCP Token（仅由 Actor 主循环独占读写）

	session                             contracts.SessionRecord                     // 当前会话元数据与累计使用量状态（仅由 Actor 主循环 goroutine 独占读写）
	activeSegmentID                     uint64                                      // 当前活跃运行段编号（未建段存量会话为 0，仅由 Actor 主循环独占读写）
	segmentCount                        uint32                                      // 当前会话累计运行段数量（仅由 Actor 主循环独占读写）
	continuationReadOnly                bool                                        // 已建段会话缺失唯一 active 段时置为 true，拒绝全部写操作仅允许只读核对
	continuationOp                      *inFlightContinuation                       // 当前正在进行中或待人工核对的跨渠道接续操作（仅由 Actor 主循环独占读写）
	initialSkillsInjected               bool                                        // 标记无虚拟项目会话是否已完成首轮 Skill 索引提示（仅由 Actor 主循环读写）
	turnUsageEmitted                    bool                                        // 标记当前活跃回合是否已通过 UsageUpdated 完成计费增量记账，防止 TurnSettled 二次累加
	activeComputerTurnID                string                                      // 当前活跃受控 Computer Use 回合 ID（非空时对未知/桌面工具启用 C5 强制脱敏）
	computerToolCalls                   map[string]string                           // 当前轮次已归类的 Computer Use 工具槽位映射（slot -> canonical tool name）
	nonComputerToolCalls                map[string]bool                             // 当前轮次已确认非 Computer Use 的普通工具槽位集合
	lastContextWindow                   *contracts.ContextWindowSnapshot            // 当前会话最新校准的真实上下文窗口占用快照（与累计计费解耦）
	contextTracker                      *ContextCompositionTracker                  // 当前会话六大分类上下文窗口构成追踪器（仅由 Actor 主循环读写，design/0095）
	lastCommittedMsgSeq                 uint64                                      // 当前活跃段已落库主线消息的最大 seq（供压缩边界落盘与回退越界判定）
	compactedCycleActive                bool                                        // 标记当前是否处于已完成的压缩周期内（新用户回合提交、换段或回退越过压缩点时清零）
	compactedCycleFromSlash             bool                                        // 标记本次压缩周期已由 /compact 斜杠命令同步受理，用于消除 Bamboo/Codex 双重广播
	compactedCycleUsageSent             bool                                        // 标记本次压缩周期是否已持久化并广播过 usage_updated 帧
	delivery                            actorDelivery                               // 仅由 loop 修改；快照从持久化事务读取。
	harnessGen                          uint64                                      // 底层 HarnessSession 代次号，用于隔离热重启/休眠时旧连接吐出的残留事件
	harnessPumpSegID                    *atomic.Uint64                              // 当前活跃事件泵绑定的运行段号（仅在首次 0->1 懒回填时原地晋升，换段时创建新实例隔离旧泵）
	activeToolCalls                     map[string]struct{}                         // 当前轮次在途执行中的工具调用复合键（subagentID + "\x00" + toolCallID）集合（用于安全边界判定）
	toolStartUnixMs                     map[string]int64                            // 当前轮次各工具调用首次进入流式/执行阶段的毫秒时间戳（用于校准完整端到端耗时）
	toolStartSeq                        uint64                                      // 当前轮次主线工具启动单调序，用于区分先启晚完的并行工具与提问后新发起的推进工具（BUG 0204）
	mainToolStartOrder                  map[string]uint64                           // 当前轮次主线工具调用 ID 到启动单调序的映射（仅由 Actor 主循环读写）
	waitingDecisionToolStartSeq         uint64                                      // 触发当前 waitingForDecision 的提问工具启动单调序（0 表示由冷恢复或跨轮继承建立）
	boundApprovalToolCallIDs            map[string]string                           // 当前轮次已绑定到上游真实 ToolCallID 的外部审批映射（approvalID -> toolCallID），避免并发同名调用冲突
	harnessApprovalIDs                  map[string]struct{}                         // 当前轮次来自底层 Harness 的待审批 ID 集合（与受控挂载审批严格隔离）
	pendingExternalApprovalIDs          map[string]struct{}                         // 当前轮次挂起的外部受控工具待审批 ID 集合（零 I/O 判定 WAITING_DECISION）
	approvalExecutions                  map[string]*corev1.ApprovalExecution        // 审批副作用执行权威状态表（仅由 Actor 主循环独占读写，BUG 0107）
	runtimeStateRev                     uint64                                      // 权威 SessionRuntimeState 单调递增修订号（仅由 Actor 主循环独占读写，BUG 0112）
	reopeningHarness                    bool                                        // 标记是否正在后台异步重建 HarnessSession（仅由 Actor 主循环独占读写，BUG 0112）
	activeReopenSpec                    *reopenHarnessSpec                          // 当前在途后台异步重建任务规格，供并发追加权限/思考深度切换时保留续跑参数
	pendingWakeTurn                     *pendingWakeTurn                            // 休眠/延迟激活态下已乐观落库、等待后台 Harness 唤醒后自动派发的活跃回合（仅由 Actor 主循环独占读写）
	waitingForDecision                  bool                                        // 权威任务决策等待态（如非阻塞 ask_question / AskUserQuestion，BUG 0097）
	promptSuggestion                    string                                      // 引擎原生预测的下一轮建议输入（纯内存瞬时状态，不落盘 SQLite）
	promptSuggestionTurnID              string                                      // 与 promptSuggestion 关联的来源回合 ID
	lastSettledTurnID                   string                                      // 最近一次已结算的回合 ID（用于为异步迟到预测补全来源回合标识）
	waitingDecisionTurnID               string                                      // 触发决策等待的原始回合 ID
	activeTurnPrevWaitingForDecision    bool                                        // 当前活跃回合启动前是否处于非阻塞决策等待态，供上游未决提问拒单时恢复（BUG 0159）
	activeTurnPrevWaitingDecisionTurnID string                                      // 当前活跃回合启动前的决策等待回合 ID（BUG 0159）
	activeTurnAskQuestionToolIDs        map[string]struct{}                         // 本回合新发起的 ask_question 工具调用 ID，用于区分新提问完成与旧提问已作答完成（BUG 0159）
	priorAskQuestionToolIDs             map[string]struct{}                         // 已结束历史回合中发起过的 ask_question 工具调用 ID，防止上游在后续回答轮补发旧 tool_call_update(in_progress) 误重新置 waitingForDecision=true
	drainingTurnID                      string                                      // 用户中断后等待底层驱动释放 activeTurn 的排空轮次 ID（BUG 0098）
	earlyCanceledApprovals              map[string]earlyApprovalCancel              // 暂存先于 ApprovalRequested 到达的底层取消事件，消除异步竞态导致的永久 pending 僵尸卡
	externalSubagents                   map[string]*corev1.ExternalSubagentSnapshot // 当前会话已宣告的外部只读子代理内存快照表（仅由 Actor 主循环读写）
	externalSubagentOriginTurns         map[string]string                           // 外部子代理最近一次进入活跃态的归属回合 ID（区分本轮等待物与跨回合保护源，仅主循环读写）
	inheritedExternalSubagents          map[string]struct{}                         // 经 WAITING_ASYNC 热交接跨回合继承且仍在后台运行的外部子代理 ID 集合（仅主循环读写，BUG 0195 Q-05）
	activeChildSubSessions              map[string]string                           // 当前会话下处于活跃态（running / waiting_approval）的派生 SubSession 表（childID -> title，仅主循环读写）
	deferredCompletionNotice            *deferredCompletionNoticeState              // 主回合已完成但因 SubAgent 仍在运行而暂缓的完成通知快照（待全部子代理收敛后再发，仅主循环读写）
	pendingAsyncHandoff                 *pendingAsyncTurnHandoff                    // 发送后超时在途的前景异步等待态热交接上下文，等待后台收敛防状态分裂（BUG 0195 Q-01）
	activePlans                         map[string]*corev1.SessionPlanSnapshot      // 当前会话活跃执行计划内存投影（键为 planSlotKey(subagentID, planID)，仅由 Actor 主循环读写，design/0075）
	cachedCommands                      atomic.Pointer[[]*corev1.SlashCommandInfo]  // 最近一次水合的外部引擎动态斜杠命令原子快照（供休眠态免唤醒读取）
	pendingModeSwitch                   *pendingPermissionModeSwitch                // 待在工具完成安全边界触发的权限模式重启续跑任务
	pendingArchive                      *pendingTurnEndArchive                      // 当前单轮内存态 AI 受控归档预约（绝不落盘，满足 design/0042 E7）
	pendingWorkspaceSync                *pendingWorkspaceSyncTask                   // 待在工具完成安全边界触发的共享 ACP 挂载目录重建续跑任务
	workspaceSyncDebounce               time.Duration                               // 动态挂载拓扑变更的防抖动合并窗口（默认 800ms，防连续加项目连发多条消息）
	workspaceSyncTimer                  *time.Timer                                 // 活跃防抖计时器（仅由 Actor 主循环读写）
	workspaceSyncTimerCh                <-chan time.Time                            // 防抖到期通道（空时为 nil，不触发 select）
	evicting                            bool                                        // 标记冷 Actor 已获准淘汰，拒绝新附着/指令并引导池级透明重建
	queuedTurnCount                     atomic.Int32                                // 供归档守卫读取；不可跨协程访问 queuedTurns。
	queuedTurns                         []queuedTurn                                // 仅由 Actor 主循环维护，先插入、后追问，各自先进先出。
	idemp                               *idempotencyTable                           // 最近客户端指令的幂等确认表（仅由 Actor 主循环读写）
	ring                                *frameRing                                  // 近期有序输出帧环形缓存（仅由 Actor 主循环读写）
	subs                                map[uint64]*sessionSubscriber               // 当前活跃的流订阅者集合（仅由 Actor 主循环读写）
	acc                                 turnAccumulator                             // 当前回合流式内容块归并器（仅由 Actor 主循环读写）

	metaMu                     sync.RWMutex                       // 轻量保护跨协程只读/排队状态（harnessKindMirror、providerIDMirror、activeSegmentIDMirror、segmentCountMirror、continuationReadOnlyMirror、projectID、workspaceRoot、projectionDir、topoEpoch、activeTurnID、subSessionState、permissionModeMirror、titleMirror、capsMirror、lastHibernateDone、evictDone、latestSandboxPaths、pendingTopoUpdates）
	harnessKindMirror          corev1.HarnessKind                 // 当前生效执行引擎类型镜像（跨段切换后由主循环原子刷新，供池级并发安全读取）
	providerIDMirror           string                             // 当前生效规范逻辑助手 ID 镜像（跨段切换后由主循环原子刷新，供池级并发安全读取）
	accountIDMirror            string                             // 当前生效账号 ID 镜像（design/0068，跨段切换后由主循环原子刷新，供池级并发安全读取）
	activeSegmentIDMirror      uint64                             // 当前活跃运行段编号镜像（供跨协程无锁读及回退事务段版本守卫读取）
	segmentCountMirror         uint32                             // 当前累计运行段数量镜像
	continuationReadOnlyMirror bool                               // 只读核对态镜像
	projectID                  string                             // 关联虚拟项目 ID 镜像
	workspaceRoot              string                             // 会话主工作区根目录镜像
	effectiveCWD               string                             // 会话实际工作目录镜像（单仓 Worktree 模式下为 Worktree 根路径）
	projectionDir              string                             // 虚拟项目投影目录镜像
	projectStateDirty          bool                               // 标记 SyncProjectState/QueueTopologyUpdate 已更新项目绑定（含解绑清空）
	topoEpoch                  uint64                             // 单调递增的挂载/项目拓扑快照代次，供懒唤醒挂入句柄前校验撤权竞态
	activeTurnIDMirror         string                             // 当前活跃回合 ID 镜像（供 HasActiveWriteOnProject 无阻塞查询）
	editDiffMirror             contracts.SessionEditDiffTotals    // 会话编辑差异汇总只读镜像（供跨协程核销后安全同步至 Actor）
	subSessionState            string                             // 子会话运行态镜像
	controlModeMirror          corev1.SessionControlMode          // 会话控制权状态镜像（供跨协程无竞态查询）
	permissionModeMirror       string                             // 当前会话权限模式镜像（如 bypassPermissions / yolo / default，供池级免阻塞判定 YOLO 状态）
	modelIDMirror              string                             // 当前模型 ID 镜像（供池级无锁读取，禁止回调主循环 channel）
	titleMirror                string                             // 会话标题镜像
	titleSourceMirror          contracts.SessionTitleSource       // 会话标题来源镜像（避免外部晚到标题误覆盖平台自动标题）
	userRenamedMirror          bool                               // 标记用户是否曾手工修改过会话标题（为 true 时禁止自动/Agent 标题覆盖）
	archivedMirror             bool                               // 会话是否已归档镜像（供任务管理器精确区分未归档顶层活跃计数）
	capsMirror                 *corev1.HarnessCapabilities        // 当前生效能力位图镜像（供跨协程无竞态查询）
	activePlansMirror          []*corev1.SessionPlanSnapshot      // 当前活跃执行计划只读排序镜像（供跨协程唤醒驱动与快照免阻塞读取，design/0075）
	approvalExecsMirror        []*corev1.ApprovalExecution        // 审批副作用执行状态只读镜像（供 GetSessionSnapshot 免阻塞读取，BUG 0107）
	runtimeStateMirror         *corev1.SessionRuntimeState        // 权威 SessionRuntimeState 只读镜像（供 GetSessionSnapshot 免阻塞读取，BUG 0112）
	lastContextWindowMirror    *contracts.ContextWindowSnapshot   // 最新校准上下文窗口只读镜像（供 GetSessionSnapshot / WatchSession 免阻塞读取，design/0095）
	externalSubagentsMirror    []*corev1.ExternalSubagentSnapshot // 活跃外部子代理只读镜像（供 GetSessionSnapshot 跨回合实况读取，BUG 0195）
	pendingArchiveMirror       *pendingTurnEndArchive             // 当前单轮回合结束归档预约只读镜像（不含回调，供 MCP 工具幂等查询）
	lastHibernateDone          chan struct{}                      // 最近一次后台休眠收尾协程的完成通道（供新唤醒等待旧 session/close 收敛）
	reopenDone                 chan struct{}                      // 当前后台异步重建 HarnessSession 的完成信号通道（供 EnsureHarness 等待收敛，避免并发双开）
	evictDone                  chan struct{}                      // 冷淘汰从池映射表摘除完毕后关闭的完成信号通道
	evictDoneOnce              sync.Once                          // 确保 evictDone 仅关闭一次
	latestSandboxPaths         []string                           // 最近一次同步的沙盒/挂载放行路径快照（供挂载重建判重与唤醒收紧）
	pendingTopoUpdates         []string                           // 待在下一次 SubmitTurn 发送前注入给 Harness 的拓扑变更声明队列
	lastClientLocale           string                             // 最近一次用户发言/建会请求显式携带的客户端语言标识（由 metaMu 保护，供异步回顾/自动标题透传）
	userStoppedToolCalls       map[string]struct{}                // 已由用户在前端主动直停的后台任务关联 toolCallID 集合（由 metaMu 保护，防晚到 ToolCallCompleted 误标失败）
	userStoppedTaskIDs         map[string]struct{}                // 已由用户在前端主动直停的后台任务 taskID 集合（由 metaMu 保护，防晚到外部通知覆写 stopped_by_user）

	wakeMu             sync.Mutex       // 保护主循环外 EnsureHarness 单飞状态
	wakeCall           *wakeHarnessCall // 当前正在进行中的单飞唤醒调用；空闲时为 nil
	waking             atomic.Bool      // 标识当前是否正在进行主循环外懒唤醒（防止并发休眠误拦截）
	reopeningFlag      atomic.Bool      // 跨协程可读的后台异步重建原子标记，供池层对并发 SetConfigOption 免阻塞放行至 Actor 合并重排
	evictingFlag       atomic.Bool      // 跨协程可读的冷淘汰原子标记（配合 evictDone 消除淘汰退场窗口）
	lastActivityUnixMs atomic.Int64     // 最近一次有效用户指令或引擎事件的 Unix 毫秒时间戳
	subscriberCount    atomic.Int32     // 当前活跃 WatchSession 订阅者数量原子近似值

	nextSubID atomic.Uint64 // 递增生成订阅者标识的原子计数器

	cmdCh                  chan commandEnvelope             // 客户端控制指令串行邮箱
	cmdResultCh            chan cmdResultQueryReq           // 按 client_cmd_id 查询权威受理与执行结果的通道（BUG 0106）
	approvalExecTaskCh     chan approvalExecTask            // 审批副作用异步执行任务通道（BUG 0107）
	approvalExecUpdateCh   chan approvalExecUpdate          // 审批副作用执行状态回投通道（BUG 0107）
	approvalExecWorkerOnce sync.Once                        // 确保审批副作用受控 Worker 至多启动一次（BUG 0107）
	reopenResultCh         chan reopenHarnessResult         // 后台异步重建 HarnessSession 结果回投通道（BUG 0108）
	wakeDispatchCh         chan wakeTurnDispatchResult      // 乐观落库回合的后台异步唤醒完成回投通道
	asyncHandoffDoneCh     chan asyncHandoffCompletion      // 前景异步等待态热交接超时后后台收敛结果回投通道（BUG 0195 Q-01）
	extApprovalCh          chan externalApprovalRequest     // 内置受控工具（如 request_project_mount）向 Actor 登记待审批帧的通道
	extApprovalResolvedCh  chan externalApprovalResolvedReq // 外部工具审批断线取消后向 Actor 写回结束帧的通道
	nativeToolCh           chan contracts.NativeToolEvent   // mcpbridge.Router 执行现场无锁异步旁路事件通道（容量 256，design/0093）
	nativeTools            *nativeToolCorrelator            // 单回合有界的父主线与外部子代理统一双平面归并池（仅由 Actor 主循环读写）
	execSlotMu             sync.RWMutex                     // 轻量保护 execToolCallIDs 只读镜像（供跨协程 O(1) 无阻塞回查 tool_call_id，design/0097）
	execToolCallIDs        map[string]string                // native_execution_id -> 绑定的真实 tool_call_id（仅由 Actor.loop() 维护）
	turnEndArchiveCh       chan scheduleTurnEndArchiveReq   // 串行登记回合结束自动归档预约的通道（design/0042 §6）
	sysNoticeCh            chan systemNoticeReq             // 轻量系统提示投递通道（如子会话完成摘要，不中断当前运行 Turn）
	subStateCh             chan subSessionStateSyncReq      // 串行同步更新子会话私有状态与镜像的通道
	liveFrameCh            chan *corev1.SessionServerFrame  // 实时镜像帧直推通道（纯扇出，不修改 Actor 内部任务存活状态）
	userStoppedTaskWakeCh         chan struct{}                    // 用户手动直停后台任务的不可丢弃合并唤醒信号（载荷经 metaMu 保护的队列串行排空）
	pendingUserStopped            []*corev1.BackgroundTaskSummary  // 待在 Actor 主循环内可靠收敛并广播的用户直停任务摘要队列（受 metaMu 保护）
	childSubSessionWakeCh         chan struct{}                    // 派生 SubSession 活跃态变更的不可丢弃合并唤醒信号（载荷经 metaMu 保护的队列串行排空）
	pendingChildSubSessionUpdates []childSubSessionStateUpdate     // 待在 Actor 主循环内同步处理的派生 SubSession 状态更新队列（受 metaMu 保护）
	attachCh               chan attachRequest               // 订阅附着请求通道
	detachCh               chan detachRequest               // 订阅注销通知通道
	forkCh                 chan forkSessionRequest          // 串行执行原生会话分叉检查与切换的通道
	rollbackCh             chan rollbackSessionRequest      // 串行执行零损原位对话回退的通道
	redoCh                 chan redoSessionRequest          // 串行执行零损原位重做的通道
	attachHarnessCh        chan attachHarnessReq            // 懒唤醒完成后在主循环内原子挂载 HarnessSession 的通道
	hibernateCh            chan hibernateReq                // 闲置巡检与 LRU 淘汰请求在主循环内检验安全不变式并休眠的通道
	hibernateAfterTurn     atomic.Bool                      // 活跃回合或唤醒期间网络代理变更时置位，回合结算后立即休眠换用新代理（design/0089）
	proxyRefreshSeq        atomic.Uint64                    // 单调递增的网络代理刷新代次，用于区分新进程是否已在最新代理变更之后拉起
	evictActorCh           chan evictActorReq               // 冷 Actor 卸载请求在主循环内原子置位 evicting 的通道
	sessionSnapshotCh      chan sessionSnapshotReq          // 供 EnsureHarness 无竞态拷贝最新 SessionRecord 快照的通道
	refreshConfigCh        chan refreshConfigOptionsReq     // 配置变更后串行刷新底层动态配置项并广播的通道
	workspaceSyncCh        chan struct{}                    // 动态挂载目录变更触发共享池会话安全边界重建的合并信号通道
	contCheckCh            chan continuationCheckReq        // PrepareContinuation 检查会话空闲与当前段信息的通道
	contBeginCh            chan continuationBeginReq        // CommitContinuation 在 Actor 主循环抢占发送权并登记候选段的通道
	contUpdateCh           chan continuationUpdateReq       // 换段阶段推进并广播 ContinuationUpdatedEvent 的通道
	contCommitCh           chan continuationCommitReq       // 收到首轮接纳回执并完成 SQLite 事务后在 Actor 主循环原子换段与重放事件的通道
	contAbortCh            chan continuationAbortReq        // 换段失败、取消或转入 reconcile_required 时收敛 Actor 状态的通道
	contCancelCh           chan continuationCancelReq       // CancelContinuation 取消未投递换段或放弃 reconcile_required 的通道
	harnessEvents          chan harnessEventEnvelope        // 桥接自 Harness 的带代次与段号有序规范事件与 EOF 通道
	stopCh                 chan struct{}                    // 触发 Actor 主循环退出的停止信号
	doneCh                 chan struct{}                    // Actor 主循环彻底退出后的完成信号
	stopOnce               sync.Once                        // 保证 stopCh 仅关闭一次
}

type earlyApprovalCancel struct {
	autoAllowed bool
	reason      string
	toolCallID  string
}

type childSubSessionStateUpdate struct {
	childSessionID string
	title          string
	active         bool
}

type deferredCompletionNoticeState struct {
	previewSummary string
	editDiff       *corev1.SessionEditDiffSummary
}

type harnessEventEnvelope struct {
	segmentID uint64
	gen       uint64
	ev        contracts.CanonicalEvent
	closed    bool
}

type subSessionStateSyncReq struct {
	expectedCurrent string
	newState        string
	respCh          chan bool
}

type systemNoticeReq struct {
	ctx     context.Context
	level   string
	code    string
	message string
	params  map[string]string
	respCh  chan error
}

type externalApprovalRequest struct {
	ctx    context.Context
	rec    *contracts.ApprovalRecord
	respCh chan error
}

type forkSessionResult struct {
	res *contracts.ForkSessionResult
	err error
}

type forkSessionRequest struct {
	ctx     context.Context
	entryID string
	respCh  chan forkSessionResult
}

type refreshConfigOptionsReq struct {
	ctx    context.Context
	respCh chan error
}

type externalApprovalResolvedReq struct {
	ctx               context.Context
	rec               *contracts.ApprovalRecord
	approvalID        string
	decision          contracts.ApprovalDecision
	clientID          string
	skipParentForward bool
	respCh            chan error
}

// pendingTurnEndArchive 保存当前单轮内存态的 AI 受控归档预约（design/0042 §6）。
// 该状态严格不落盘：Daemon 重启或 Actor 卸载即自动失效（E7 守卫）。
type pendingTurnEndArchive struct {
	turnID         string
	worktreeAction corev1.ArchiveWorktreeAction
	reason         string
	executeFn      func(ctx context.Context, action corev1.ArchiveWorktreeAction) error
}

type scheduleTurnEndArchiveReq struct {
	ctx            context.Context
	expectedTurnID string
	entry          *pendingTurnEndArchive
	respCh         chan error
}

// NewSessionActor 根据 cfg 创建并立即启动专属于单个会话的 [SessionActor] 事件循环协程。
//
// 若配置了带非空事件通道的 HarnessSession，同时启动桥接协程将其事件持续泵入 Actor 内部队列。
// 调用方在不再使用该 Actor 时须调用 [SessionActor.Close] 释放后台协程与底层 Harness 资源。
func NewSessionActor(cfg SessionActorConfig) *SessionActor {
	hb := cfg.HeartbeatInterval
	if hb <= 0 {
		hb = DefaultSessionHeartbeatInterval
	}
	subBuf := cfg.SubscriberBufSize
	if subBuf <= 0 {
		subBuf = SessionSubscriberQueueSize
	}
	var rec contracts.SessionRecord
	if cfg.Session != nil {
		rec = *cfg.Session
	}
	if rec.HarnessCapabilities == nil && cfg.Harness != nil {
		rec.HarnessCapabilities = cfg.Harness.Capabilities()
	}
	rec.ControlMode = contracts.NormalizeSessionControlMode(rec.ControlMode, rec.SubSessionDepth, rec.ParentSessionID)
	projDir := cfg.ProjectionDir
	if projDir == "" && rec.ProjectID != "" {
		projDir = rec.EffectiveCWD
	}

	effectiveProviderID := contracts.ResolveEffectiveProviderID(rec.ProviderID, rec.HarnessKind)
	actor := &SessionActor{
		sessionID:                           rec.SessionID,
		parentSessionID:                     rec.ParentSessionID,
		subSessionDepth:                     rec.SubSessionDepth,
		createdUnixMs:                       rec.CreatedUnixMs,
		daemonEpoch:                         cfg.DaemonEpoch,
		heartbeatInterval:                   hb,
		subscriberBufSize:                   subBuf,
		store:                               cfg.Store,
		config:                              cfg.Config,
		modelCatalog:                        cfg.ModelCatalog,
		lookupNativeModelContext:            cfg.LookupNativeModelContext,
		onUnmatchedModel:                    cfg.OnUnmatchedModel,
		approvals:                           cfg.Approvals,
		noticeBus:                           cfg.NoticeBus,
		callbackBus:                         cfg.CallbackBus,
		projects:                            cfg.Projects,
		skills:                              cfg.Skills,
		onResolveMountApproval:              cfg.OnResolveMountApproval,
		onListYOLOAutoApproveExternalIDs:    cfg.OnListYOLOAutoApproveExternalIDs,
		onResolveChildApproval:              cfg.OnResolveChildApproval,
		onResolveChildHarnessApproval:       cfg.OnResolveChildHarnessApproval,
		onSubSessionStateChanged:            cfg.OnSubSessionStateChanged,
		onControlModeChanged:                cfg.OnControlModeChanged,
		onListPendingApprovals:              cfg.OnListPendingApprovals,
		onSubSessionApprovalRequested:       cfg.OnSubSessionApprovalRequested,
		onSubSessionApprovalResolved:        cfg.OnSubSessionApprovalResolved,
		onInterruptCleanupApprovals:         cfg.OnInterruptCleanupApprovals,
		onEnsureHarness:                     cfg.OnEnsureHarness,
		onReopenHarness:                     cfg.OnReopenHarness,
		onHibernateCleanup:                  cfg.OnHibernateCleanup,
		onHibernateBarrier:                  cfg.OnHibernateBarrier,
		onWaitHibernateDone:                 cfg.OnWaitHibernateDone,
		recaps:                              cfg.recaps,
		autoTagger:                          cfg.autoTagger,
		onFirstUserPrompt:                   cfg.OnFirstUserPrompt,
		onComputerTurnEnded:                 cfg.OnComputerTurnEnded,
		onBrowserTurnEnded:                  cfg.OnBrowserTurnEnded,
		onArtifactTurnEnded:                 cfg.OnArtifactTurnEnded,
		onIssueAutonomousComputerTurn:       cfg.OnIssueAutonomousComputerTurn,
		onResolveMaxCheckpoints:             cfg.OnResolveMaxCheckpoints,
		onResolveHeavyPreForkMaxCheckpoints: cfg.OnResolveHeavyPreForkMaxCheckpoints,
		onPurgeQueued:                       cfg.OnPurgeQueued,
		onResolveAccountLabel:               cfg.OnResolveAccountLabel,
		onAutomationTurnSettled:             cfg.OnAutomationTurnSettled,
		onTurnSettledWorktreeReconcile:      cfg.OnTurnSettledWorktreeReconcile,
		onBuildStaticBaseline:               cfg.OnBuildStaticBaseline,
		onHydrateContextWindow:              cfg.OnHydrateContextWindow,
		quotaObserver:                       cfg.QuotaObserver,
		bgSink:                              cfg.BackgroundSink,
		quickShellRunner:                    cfg.QuickShellRunner,
		quickShellExitCh:                    make(chan contracts.QuickShellExitEvent, 32),
		quickShellMeta:                      make(map[string]*quickShellTrackedEntry),
		liveObservedTaskIDs:                 make(map[string]struct{}),
		observedTasks:                       make(map[string]observedTaskTrack),
		workspaceCheckpointer:               cfg.WorkspaceCheckpointer,
		rollbackFactory:                     cfg.RollbackFactory,
		editDiff:                            cfg.EditDiffTracker,
		harness:                             cfg.Harness,
		activeMCPToken:                      cfg.InitialMCPToken,
		session:                             rec,
		activeSegmentID:                     rec.ActiveSegmentID,
		segmentCount:                        rec.SegmentCount,
		continuationReadOnly:                cfg.ContinuationReadOnly,
		initialSkillsInjected:               cfg.InitialSkillsInjectedInSystemPrompt,
		contextTracker:                      cfg.InitialContextTracker,
		activeToolCalls:                     make(map[string]struct{}),
		computerToolCalls:                   make(map[string]string),
		nonComputerToolCalls:                make(map[string]bool),
		toolStartUnixMs:                     make(map[string]int64),
		boundApprovalToolCallIDs:            make(map[string]string),
		harnessApprovalIDs:                  make(map[string]struct{}),
		pendingExternalApprovalIDs:          make(map[string]struct{}),
		approvalExecutions:                  make(map[string]*corev1.ApprovalExecution),
		earlyCanceledApprovals:              make(map[string]earlyApprovalCancel),
		externalSubagents:                   make(map[string]*corev1.ExternalSubagentSnapshot),
		externalSubagentOriginTurns:         make(map[string]string),
		inheritedExternalSubagents:          make(map[string]struct{}),
		activeChildSubSessions:              make(map[string]string),
		activePlans:                         make(map[string]*corev1.SessionPlanSnapshot),
		harnessKindMirror:                   rec.HarnessKind,
		providerIDMirror:                    effectiveProviderID,
		accountIDMirror:                     contracts.NormalizeAccountID(rec.AccountID),
		activeSegmentIDMirror:               rec.ActiveSegmentID,
		segmentCountMirror:                  rec.SegmentCount,
		continuationReadOnlyMirror:          cfg.ContinuationReadOnly,
		projectID:                           rec.ProjectID,
		workspaceRoot:                       rec.WorkspaceRoot,
		effectiveCWD:                        strings.TrimSpace(rec.EffectiveCWD),
		projectionDir:                       projDir,
		activeTurnIDMirror:                  rec.ActiveTurnID,
		editDiffMirror: contracts.SessionEditDiffTotals{
			Additions:     rec.EditDiffAdditions,
			Deletions:     rec.EditDiffDeletions,
			FilesChanged:  rec.EditDiffFiles,
			UpdatedUnixMs: rec.EditDiffUpdatedUnixMs,
		},
		subSessionState:                     rec.SubSessionState,
		controlModeMirror:                   rec.ControlMode,
		permissionModeMirror:                contracts.ExtractPermissionModeFromConfigOptions(rec.ConfigOptions),
		modelIDMirror:                       rec.ModelID,
		titleMirror:                         rec.Title,
		titleSourceMirror:                   rec.TitleSource,
		userRenamedMirror:                   rec.UserRenamed,
		archivedMirror:                      rec.ArchivedUnixMs != 0,
		capsMirror:                          rec.HarnessCapabilities,
		lastClientLocale:                    strings.TrimSpace(cfg.InitialClientLocale),
		idemp:                               newIdempotencyTable(IdempotencyTableCapacity),
		ring:                                newFrameRing(FrameRingCapacity),
		subs:                                make(map[uint64]*sessionSubscriber),
		cmdCh:                               make(chan commandEnvelope, 64),
		cmdResultCh:                         make(chan cmdResultQueryReq, 16),
		approvalExecTaskCh:                  make(chan approvalExecTask, approvalExecQueueCapacity),
		approvalExecUpdateCh:                make(chan approvalExecUpdate, approvalExecQueueCapacity),
		reopenResultCh:                      make(chan reopenHarnessResult, 4),
		wakeDispatchCh:                      make(chan wakeTurnDispatchResult, 4),
		asyncHandoffDoneCh:                  make(chan asyncHandoffCompletion, 4),
		extApprovalCh:                       make(chan externalApprovalRequest, 32),
		extApprovalResolvedCh:               make(chan externalApprovalResolvedReq, 32),
		nativeToolCh:                        make(chan contracts.NativeToolEvent, nativeToolChannelCapacity),
		nativeTools:                         newNativeToolCorrelator(),
		execToolCallIDs:                     make(map[string]string),
		turnEndArchiveCh:                    make(chan scheduleTurnEndArchiveReq, 8),
		sysNoticeCh:                         make(chan systemNoticeReq, 32),
		subStateCh:                          make(chan subSessionStateSyncReq, 32),
		liveFrameCh:                         make(chan *corev1.SessionServerFrame, 64),
		userStoppedTaskWakeCh:               make(chan struct{}, 1),
		childSubSessionWakeCh:               make(chan struct{}, 1),
		attachCh:                            make(chan attachRequest, 32),
		detachCh:                            make(chan detachRequest, 32),
		forkCh:                              make(chan forkSessionRequest, 4),
		rollbackCh:                          make(chan rollbackSessionRequest, 4),
		redoCh:                              make(chan redoSessionRequest, 4),
		attachHarnessCh:                     make(chan attachHarnessReq, 4),
		hibernateCh:                         make(chan hibernateReq, 4),
		evictActorCh:                        make(chan evictActorReq, 2),
		sessionSnapshotCh:                   make(chan sessionSnapshotReq, 8),
		refreshConfigCh:                     make(chan refreshConfigOptionsReq, 8),
		workspaceSyncCh:                     make(chan struct{}, 1),
		workspaceSyncDebounce:               defaultWorkspaceSyncDebounce,
		contCheckCh:                         make(chan continuationCheckReq, 8),
		contBeginCh:                         make(chan continuationBeginReq, 4),
		contUpdateCh:                        make(chan continuationUpdateReq, 8),
		contCommitCh:                        make(chan continuationCommitReq, 4),
		contAbortCh:                         make(chan continuationAbortReq, 4),
		contCancelCh:                        make(chan continuationCancelReq, 4),
		harnessEvents:                       make(chan harnessEventEnvelope, 256),
		stopCh:                              make(chan struct{}),
		doneCh:                              make(chan struct{}),
	}
	actor.nativeTools.setMirrorHooks(
		actor.setExecToolCallIDMirror,
		actor.deleteExecToolCallIDMirror,
		actor.resetExecToolCallIDMirror,
	)
	if cfg.InitialOpenContinuation != nil {
		op := cfg.InitialOpenContinuation
		actor.continuationOp = &inFlightContinuation{
			operationID:         op.OperationID,
			clientID:            op.ClientID,
			sourceSegmentID:     op.SourceSegmentID,
			targetSegmentID:     op.TargetSegmentID,
			mode:                op.Mode,
			phase:               op.Phase,
			targetTurnID:        op.TargetTurnID,
			requestDigestSHA256: op.RequestDigestSHA256,
			reconcileRequired:   op.Phase == corev1.ContinuationPhase_CONTINUATION_PHASE_RECONCILE_REQUIRED,
		}
		actor.session.PendingContinuationID = op.OperationID
		actor.session.ContinuationState = op.Phase
	}
	actor.rollback = actor.buildRollbackCoordinator(rec, cfg.Harness)
	for _, snap := range cfg.InitialExternalSubagents {
		if snap != nil && snap.GetSubagentId() != "" {
			actor.externalSubagents[snap.GetSubagentId()] = proto.Clone(snap).(*corev1.ExternalSubagentSnapshot)
		}
	}
	actor.syncExternalSubagentsMirror()
	initPlans := cfg.InitialPlans
	if initPlans == nil && cfg.Store != nil && strings.TrimSpace(rec.SessionID) != "" {
		if ps, ok := cfg.Store.(contracts.PlanStore); ok && ps != nil {
			hCtx, hCancel := context.WithTimeout(context.Background(), 2*time.Second)
			if loaded, lErr := ps.ListSessionPlans(hCtx, rec.SessionID); lErr == nil {
				initPlans = loaded
			}
			hCancel()
		}
	}
	for _, p := range initPlans {
		if p == nil {
			continue
		}
		cp := proto.Clone(p).(*corev1.SessionPlanSnapshot)
		cp.PlanId = normalizeActorPlanID(cp.GetPlanId())
		cp.SubagentId = strings.TrimSpace(cp.GetSubagentId())
		if cp.Kind == corev1.PlanKind_PLAN_KIND_UNSPECIFIED {
			cp.Kind = corev1.PlanKind_PLAN_KIND_CHECKLIST
		}
		actor.activePlans[planSlotKey(cp.SubagentId, cp.PlanId)] = cp
	}
	actor.syncActivePlansMirror()
	if len(cfg.InitialAvailableCommands) > 0 {
		cloned := runtimesnapshot.CloneSlashCommands(cfg.InitialAvailableCommands)
		actor.cachedCommands.Store(&cloned)
	}
	actor.lastActivityUnixMs.Store(time.Now().UnixMilli())
	if actor.rollback != nil {
		rbCaps := actor.rollback.Capabilities()
		if actor.capsMirror == nil {
			actor.capsMirror = &corev1.HarnessCapabilities{}
		} else {
			actor.capsMirror = proto.Clone(actor.capsMirror).(*corev1.HarnessCapabilities)
		}
		if cfg.Harness != nil {
			actor.capsMirror.SupportsConversationRollback = rbCaps.SupportsConversation
		}
		actor.capsMirror.SupportsCheckpointUndo = rbCaps.SupportsFiles
		actor.session.HarnessCapabilities = proto.Clone(actor.capsMirror).(*corev1.HarnessCapabilities)
	}

	if len(cfg.InitialPriorAskQuestionToolIDs) > 0 {
		actor.priorAskQuestionToolIDs = make(map[string]struct{}, len(cfg.InitialPriorAskQuestionToolIDs))
		for _, id := range cfg.InitialPriorAskQuestionToolIDs {
			if cleanID := strings.TrimSpace(id); cleanID != "" {
				actor.priorAskQuestionToolIDs[cleanID] = struct{}{}
			}
		}
	}
	if cfg.InitialWaitingForDecision {
		actor.waitingForDecision = true
		actor.waitingDecisionTurnID = strings.TrimSpace(cfg.InitialWaitingDecisionTurnID)
	}
	if cfg.InitialMCPToken != "" {
		registerSinkSessionSecret(cfg.BackgroundSink, rec.SessionID, cfg.InitialMCPToken)
	}
	if actor.editDiff != nil && rec.EditDiffFiles > 0 {
		actor.editDiff.setSessionActiveFlag(rec.SessionID, true)
	}
	actor.delivery.init(cfg.Store, cfg.DeliverySettings)
	if actor.contextTracker == nil && cfg.InitialStaticContext != nil {
		actor.contextTracker = NewContextCompositionTracker(*cfg.InitialStaticContext)
	}
	if actor.contextTracker != nil {
		actor.lastCommittedMsgSeq = actor.contextTracker.MaxSegmentMsgSeq()
	}
	if cfg.InitialContextWindow != nil {
		actor.setLastContextWindow(cfg.InitialContextWindow.Clone())
	} else if actor.contextTracker != nil && rec.LatestSeq == 0 && !cfg.InitialStaticContextDeferred {
		actor.setLastContextWindow(actor.buildEstimatedOnlyContextWindow(context.Background()))
	}
	actor.evaluateForegroundPhaseLocked(time.Now().UnixMilli(), false)
	if cfg.Harness != nil {
		actor.startHarnessEventPump(cfg.Harness.Events())
	}
	go actor.loop()
	return actor
}

func (a *SessionActor) setHarness(h contracts.HarnessSession) {
	a.metaMu.Lock()
	a.harness = h
	if h != nil {
		if caps := h.Capabilities(); caps != nil {
			a.capsMirror = proto.Clone(caps).(*corev1.HarnessCapabilities)
		}
	}
	a.metaMu.Unlock()
	a.syncRollbackCoordinator(h)
}

type harnessUnusableChecker interface {
	IsUnusable() bool
}

func isHarnessUnusable(h contracts.HarnessSession) bool {
	if h == nil {
		return false
	}
	if chk, ok := h.(harnessUnusableChecker); ok {
		return chk.IsUnusable()
	}
	return false
}

func harnessProcessPID(h contracts.HarnessSession) int {
	if h == nil {
		return 0
	}
	if meta, ok := harnessPoolMeta(h); ok {
		return meta.OSPID
	}
	return 0
}

func (a *SessionActor) isWaitingForDecision() bool {
	return a != nil && a.waitingForDecision
}

func preflightsDecisionReply(h contracts.HarnessSession) bool {
	if h == nil {
		return false
	}
	if pf, ok := h.(contracts.DecisionReplyPreflightSession); ok {
		return pf.PreflightsDecisionReply()
	}
	return false
}

func isPendingQuestionRejectionErrorMessage(msg string) bool {
	lower := strings.ToLower(strings.TrimSpace(msg))
	if lower == "" {
		return false
	}
	if strings.Contains(lower, "media attachments can't answer") ||
		strings.Contains(lower, "the running prompt is waiting for a permission or question answer") {
		return true
	}
	if strings.Contains(lower, "pending question") &&
		(strings.Contains(lower, "reply in text") ||
			strings.Contains(lower, "media") ||
			strings.Contains(lower, "attachment") ||
			strings.Contains(lower, "image") ||
			strings.Contains(lower, "-32602")) {
		return true
	}
	return strings.Contains(msg, "当前提问仅支持纯文本回复") || strings.Contains(msg, "当前仍有待确认的提问")
}

func isAskQuestionPlaceholderAnswerValue(raw string) bool {
	val := strings.TrimSpace(strings.ToLower(raw))
	if val == "" {
		return true
	}
	// 仅检查首行/首词，避免把 `"pending"` / `"waiting"` / `"null"` / `"{}"` / `"[]"` 当作真实已作答内容。
	if nl := strings.IndexByte(val, '\n'); nl >= 0 {
		val = strings.TrimSpace(val[:nl])
	}
	val = strings.Trim(val, `"'`)
	switch val {
	case "", "pending", "waiting", "waiting_for_user", "null", "none", "{}", "[]", "nil":
		return true
	}
	if strings.HasPrefix(val, "pending ") || strings.HasPrefix(val, "waiting ") || strings.HasPrefix(val, "waiting_for_user") {
		return true
	}
	return false
}

func hasNonPlaceholderAnswerPrefix(lower string) bool {
	for _, prefix := range []string{"answer:", "answers:", "a1:"} {
		if strings.HasPrefix(lower, prefix) {
			if !isAskQuestionPlaceholderAnswerValue(lower[len(prefix):]) {
				return true
			}
		}
	}
	if idx := strings.Index(lower, "\na1:"); idx >= 0 {
		if !isAskQuestionPlaceholderAnswerValue(lower[idx+len("\na1:"):]) {
			return true
		}
	}
	return false
}

func isMeaningfulAnswerJSONValue(v any) bool {
	switch val := v.(type) {
	case string:
		return !isAskQuestionPlaceholderAnswerValue(val)
	case []any:
		for _, item := range val {
			if isMeaningfulAnswerJSONValue(item) {
				return true
			}
		}
		return false
	case map[string]any:
		for _, item := range val {
			if isMeaningfulAnswerJSONValue(item) {
				return true
			}
		}
		return false
	case float64, bool:
		return true
	default:
		return false
	}
}

func isAskQuestionAnsweredOutput(output string) bool {
	trimmed := strings.TrimSpace(output)
	if trimmed == "" {
		return false
	}
	lower := strings.ToLower(trimmed)
	// BUG 0204 (N1): 对结构化 JSON 先按值判非空有效答案（放行 {"answers":{"Q":"A"}} 判已答，
	// 同时严格拒绝 {"status":"pending","answers":{}}、{"answers":null}、{"selected_value":null} 等占位载荷）。
	if strings.HasPrefix(trimmed, "{") && strings.HasSuffix(trimmed, "}") {
		var obj map[string]any
		if err := json.Unmarshal([]byte(trimmed), &obj); err == nil {
			for _, key := range []string{"answers", "answer", "selected_value", "selectedValue"} {
				if val, ok := obj[key]; ok && isMeaningfulAnswerJSONValue(val) {
					return true
				}
			}
			for _, marker := range []string{"user answered", "user has answered", "用户已回答", "已选择"} {
				if strings.Contains(lower, marker) {
					return true
				}
			}
			return false
		}
	}
	// BUG 0204 (N1): 严禁匹配裸子串「用户回答」（会误杀「请等待用户回答」「等待用户回答中」等正常待答提示）。
	for _, marker := range []string{
		"user answered",
		"user has answered",
		"selected_value",
		"selectedvalue",
		"用户已回答",
		"已选择",
	} {
		if strings.Contains(lower, marker) {
			return true
		}
	}
	// 匹配 agy 等外部引擎将多题答复格式化为 "A1: ..." 或 "Answer: ..." 的真实已作答输出（排除 pending/waiting/null/{} 占位）。
	return hasNonPlaceholderAnswerPrefix(lower)
}

func isAskQuestionToolName(name string) bool {
	norm := strings.ToLower(strings.TrimSpace(name))
	if norm == "" {
		return false
	}
	if idx := strings.LastIndex(norm, "__"); idx >= 0 {
		norm = norm[idx+2:]
	}
	if idx := strings.LastIndexAny(norm, ":./"); idx >= 0 {
		norm = norm[idx+1:]
	}
	switch norm {
	case "ask_question", "askuserquestion", "ask_user_question", "ask-user-question", "request_user_input", "requestuserinput":
		return true
	default:
		return false
	}
}

// isNonBlockingPlanToolName 判断工具是否属于不推进对话因果的计划/任务追踪类伴生工具（如 TodoWrite / update_steps / task_update），
// 用于防止与 ask_question 同轮伴生调用时误清 waitingForDecision（BUG 0204 #2b）。
func isNonBlockingPlanToolName(name string) bool {
	if plan.IsPlanToolName(name) {
		return true
	}
	norm := strings.ToLower(strings.TrimSpace(name))
	if norm == "" {
		return false
	}
	if idx := strings.LastIndex(norm, "__"); idx >= 0 {
		norm = norm[idx+2:]
	}
	if idx := strings.LastIndexAny(norm, ":./"); idx >= 0 {
		norm = norm[idx+1:]
	}
	switch norm {
	case "taskcreate", "task_create", "taskupdate", "task_update", "tasklist", "task_list", "taskget", "task_get", "todos":
		return true
	default:
		return false
	}
}

// deriveAskQuestionStateFromMessages 从按 seq 升序排列的主线活跃消息中提取历史提问工具 ID 及末轮决策等待态，
// 供冷启动/休眠唤醒水合、冷快照推导与回退/重做后精准重建 Actor 决策状态（BUG 0204 N2）。
func deriveAskQuestionStateFromMessages(msgs []*contracts.StoredMessage) (priorToolIDs []string, waitingForDecision bool, waitingTurnID string) {
	if len(msgs) == 0 {
		return nil, false, ""
	}
	seenPrior := make(map[string]struct{})
	type turnGroup struct {
		turnID          string
		hasAssistant    bool
		assistantBlocks []*corev1.ContentBlock
		resultsByID     map[string]*corev1.ToolResultContentBlock
	}
	var turns []*turnGroup
	turnByID := make(map[string]*turnGroup)

	for _, msg := range msgs {
		if msg == nil {
			continue
		}
		tid := strings.TrimSpace(msg.TurnID)
		var tg *turnGroup
		if tid != "" {
			tg = turnByID[tid]
			if tg == nil {
				tg = &turnGroup{turnID: tid}
				turnByID[tid] = tg
				turns = append(turns, tg)
			}
		}
		for _, blk := range msg.Blocks {
			tu := blk.GetToolUse()
			if tu != nil && isAskQuestionToolName(tu.GetToolName()) {
				if id := strings.TrimSpace(tu.GetToolCallId()); id != "" {
					if _, exists := seenPrior[id]; !exists {
						seenPrior[id] = struct{}{}
						priorToolIDs = append(priorToolIDs, id)
					}
				}
			}
		}
		if tg != nil && msg.Role == corev1.MessageRole_MESSAGE_ROLE_ASSISTANT && len(msg.Blocks) > 0 {
			tg.hasAssistant = true
			if tg.resultsByID == nil {
				tg.resultsByID = make(map[string]*corev1.ToolResultContentBlock)
			}
			for _, blk := range msg.Blocks {
				if tr := blk.GetToolResult(); tr != nil {
					if id := strings.TrimSpace(tr.GetToolCallId()); id != "" {
						tg.resultsByID[id] = tr
					}
				}
				tg.assistantBlocks = append(tg.assistantBlocks, blk)
			}
		}
	}
	if len(turns) == 0 {
		return priorToolIDs, false, ""
	}

	// BUG 0204 (N2): 跳过末尾仅有 MESSAGE_ROLE_USER 而无任何助手响应块的未送达/失败孤儿轮次，
	// 避免空闲休眠唤醒或冷快照重算时丢掉上一轮仍在等待用户答复的 AskQuestion（对齐在线态 BUG 0159）。
	var candidate *turnGroup
	for i := len(turns) - 1; i >= 0; i-- {
		if turns[i].hasAssistant {
			candidate = turns[i]
			break
		}
	}
	if candidate == nil {
		return priorToolIDs, false, ""
	}

	sawSubsequentNonQuestionTool := false
	for i := len(candidate.assistantBlocks) - 1; i >= 0; i-- {
		tu := candidate.assistantBlocks[i].GetToolUse()
		if tu == nil {
			continue
		}
		if !isAskQuestionToolName(tu.GetToolName()) {
			if !isNonBlockingPlanToolName(tu.GetToolName()) {
				sawSubsequentNonQuestionTool = true
			}
			continue
		}
		if sawSubsequentNonQuestionTool {
			continue
		}
		if tr := candidate.resultsByID[strings.TrimSpace(tu.GetToolCallId())]; tr != nil {
			if tr.GetIsError() || isAskQuestionAnsweredOutput(tr.GetOutput()) {
				continue
			}
		}
		return priorToolIDs, true, candidate.turnID
	}
	return priorToolIDs, false, ""
}

// rebuildAskQuestionStateFromStore 在对话回退/重做后基于持久化主线消息重建决策等待态与历史提问 ID 集。
func (a *SessionActor) rebuildAskQuestionStateFromStore(ctx context.Context) {
	a.activeTurnAskQuestionToolIDs = nil
	a.activeTurnPrevWaitingForDecision = false
	a.activeTurnPrevWaitingDecisionTurnID = ""
	a.toolStartSeq = 0
	a.mainToolStartOrder = nil
	a.waitingDecisionToolStartSeq = 0
	if a.store == nil {
		a.priorAskQuestionToolIDs = nil
		a.waitingForDecision = false
		a.waitingDecisionTurnID = ""
		return
	}
	activeMsgs, err := a.store.ListAllActiveMessages(ctx, a.sessionID)
	if err != nil {
		a.waitingForDecision = false
		a.waitingDecisionTurnID = ""
		return
	}
	priorIDs, waiting, turnID := deriveAskQuestionStateFromMessages(activeMsgs)
	if len(priorIDs) > 0 {
		a.priorAskQuestionToolIDs = make(map[string]struct{}, len(priorIDs))
		for _, id := range priorIDs {
			a.priorAskQuestionToolIDs[id] = struct{}{}
		}
	} else {
		a.priorAskQuestionToolIDs = nil
	}
	a.waitingForDecision = waiting
	a.waitingDecisionTurnID = turnID
}

func (a *SessionActor) currentHarness() contracts.HarnessSession {
	a.metaMu.RLock()
	h := a.harness
	a.metaMu.RUnlock()
	return h
}

// ListHarnessSlashCommands 查询活跃执行引擎额外注册的动态斜杠命令列表；
// 休眠态或活跃引擎暂未返回命令时自动回退至最近一次事件缓存快照，免唤醒即可提供补全菜单。
func (a *SessionActor) ListHarnessSlashCommands(ctx context.Context) []*corev1.SlashCommandInfo {
	h := a.currentHarness()
	if slashSess, ok := h.(contracts.SlashCommandsSession); ok && slashSess != nil {
		if ctx == nil {
			ctx = context.Background()
		}
		qCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		if cmds, err := slashSess.ListSlashCommands(qCtx); err == nil && len(cmds) > 0 {
			cloned := runtimesnapshot.CloneSlashCommands(cmds)
			a.cachedCommands.Store(&cloned)
			return runtimesnapshot.CloneSlashCommands(cmds)
		}
	}
	return a.snapshotAvailableCommands()
}

// DeleteRemoteSession 在底层连接仍存活且驱动声明支持远端清理时，尽力删除外部引擎持久化会话；
// 休眠态（harness == nil）直接返回 nil，绝不反向拉起外部子进程。
func (a *SessionActor) DeleteRemoteSession(ctx context.Context) error {
	h := a.currentHarness()
	delSess, ok := h.(contracts.RemoteDeletableSession)
	if !ok || delSess == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return delSess.DeleteRemoteSession(ctx)
}

// ListForkPoints 查询当前会话在底层执行引擎中可分叉的历史消息锚点列表。
func (a *SessionActor) ListForkPoints(ctx context.Context) ([]*corev1.SessionForkPoint, error) {
	h := a.currentHarness()
	forkable, ok := h.(contracts.ForkableSession)
	if !ok || forkable == nil {
		return nil, fmt.Errorf("%w: active harness does not support session fork", contracts.ErrUnsupported)
	}
	return forkable.ListForkPoints(ctx)
}

// ForkSession 通过 Actor 主循环串行在指定历史锚点（为空时克隆当前分支末梢）派生原生分支，确保分叉期不会与活回合或会话开关并发交错。
func (a *SessionActor) ForkSession(ctx context.Context, entryID string) (*contracts.ForkSessionResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if a.ActiveTurnID() != "" {
		return nil, fmt.Errorf("%w: cannot fork session while a turn is running", contracts.ErrPreconditionFailed)
	}
	req := forkSessionRequest{
		ctx:     ctx,
		entryID: entryID,
		respCh:  make(chan forkSessionResult, 1),
	}
	select {
	case a.forkCh <- req:
	case <-a.doneCh:
		if a.isEvicting() {
			return nil, errActorEvicting
		}
		return nil, fmt.Errorf("%w: session actor closed", contracts.ErrPreconditionFailed)
	case <-ctx.Done():
		return nil, mapDomainError(ctx.Err())
	}
	select {
	case out := <-req.respCh:
		return out.res, out.err
	case <-a.doneCh:
		if a.isEvicting() {
			return nil, errActorEvicting
		}
		return nil, fmt.Errorf("%w: session actor closed", contracts.ErrPreconditionFailed)
	case <-ctx.Done():
		return nil, mapDomainError(ctx.Err())
	}
}

func (a *SessionActor) handleForkSession(ctx context.Context, entryID string) (*contracts.ForkSessionResult, error) {
	if a.evicting {
		return nil, errActorEvicting
	}
	if a.session.ActiveTurnID != "" {
		return nil, fmt.Errorf("%w: cannot fork session while a turn is running", contracts.ErrPreconditionFailed)
	}
	h := a.currentHarness()
	if h == nil {
		if a.onEnsureHarness != nil {
			return nil, errHarnessDormant
		}
		return nil, fmt.Errorf("%w: active harness does not support session fork", contracts.ErrUnsupported)
	}
	forkable, ok := h.(contracts.ForkableSession)
	if !ok || forkable == nil {
		return nil, fmt.Errorf("%w: active harness does not support session fork", contracts.ErrUnsupported)
	}
	a.touchActivity()
	return forkable.ForkSession(ctx, entryID)
}

// Close 幂等地停止 Actor 主循环、释放所有活跃 WatchSession 订阅流，并关闭底层 HarnessSession。
//
// 若 ctx 在主循环退出前取消，方法将不再继续等待协程退出而直接向下关闭 Harness。
func (a *SessionActor) Close(ctx context.Context) error {
	a.stopOnce.Do(func() {
		close(a.stopCh)
	})
	select {
	case <-a.doneCh:
	case <-ctx.Done():
	}
	if h := a.currentHarness(); h != nil {
		err := h.Close(ctx)
		a.waitBgWorker(ctx)
		return err
	}
	a.waitBgWorker(ctx)
	return nil
}

// CloseForShutdown 在守护进程优雅关闭时停止 Actor 主循环，将尚未结算的运行中回合（连同已累积的半截助手回复、
// 子会话状态与悬挂审批）原子落盘为中断终态（daemon_shutdown_interrupted）后再关闭底层 HarnessSession，
// 避免下次启动残留虚假的 RUNNING 状态或丢失关机前已产出的工具与文本进度（BUG 0181）。
func (a *SessionActor) CloseForShutdown(ctx context.Context) error {
	a.stopOnce.Do(func() {
		close(a.stopCh)
	})
	loopExited := false
	select {
	case <-a.doneCh:
		loopExited = true
	case <-ctx.Done():
		// 外层停机 ctx 可能已被前序组件耗尽，额外给予短保底等待让主循环响应 stopCh 退出并安全落盘。
		fallback := time.NewTimer(500 * time.Millisecond)
		select {
		case <-a.doneCh:
			loopExited = true
		case <-fallback.C:
		}
		fallback.Stop()
	}
	if loopExited {
		a.settleActiveTurnOnShutdown()
	}
	if h := a.currentHarness(); h != nil {
		err := h.Close(ctx)
		a.waitBgWorker(ctx)
		return err
	}
	a.waitBgWorker(ctx)
	return nil
}

func (a *SessionActor) settleActiveTurnOnShutdown() {
	if a.store == nil || a.continuationReadOnly {
		return
	}
	interruptedTurnID := strings.TrimSpace(a.session.ActiveTurnID)
	if interruptedTurnID == "" {
		return
	}
	nowMs := time.Now().UnixMilli()
	emptyTurn := ""
	failedStatus := corev1.TurnStatus_TURN_STATUS_FAILED
	assistantMsg := a.acc.finalize(a.sessionID, a.session.LatestSeq+1, nowMs)
	if assistantMsg != nil && a.activeSegmentID > 0 {
		assistantMsg.SegmentID = a.activeSegmentID
		assistantMsg.SegmentProviderID = contracts.ResolveEffectiveProviderID(a.session.ProviderID, a.session.HarnessKind)
		assistantMsg.SegmentHarnessKind = a.session.HarnessKind
	}
	frame := &corev1.SessionServerFrame{
		SessionId:       a.sessionID,
		TimestampUnixMs: nowMs,
		TurnId:          interruptedTurnID,
		Event: &corev1.SessionServerFrame_TurnSettled{
			TurnSettled: &corev1.TurnSettledEvent{
				Status:       failedStatus,
				ErrorMessage: "daemon_shutdown_interrupted",
				ErrorReason:  string(contracts.ReasonCanceled),
				UndoCount:    a.session.UndoCount,
			},
		},
	}
	statusUpd := &contracts.SessionStatusUpdate{
		ActiveTurnID:  &emptyTurn,
		TurnStatus:    &failedStatus,
		UpdatedUnixMs: nowMs,
	}
	settleCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	seq, err := a.store.AppendEventTx(settleCtx, a.sessionID, &contracts.StoredEvent{
		SessionID:       a.sessionID,
		TurnID:          interruptedTurnID,
		EventType:       "turn_settled",
		TimestampUnixMs: nowMs,
		Frame:           frame,
	}, assistantMsg, statusUpd)
	if err != nil {
		slog.Warn("failed to settle active turn during graceful daemon shutdown",
			"session_id", a.sessionID,
			"turn_id", interruptedTurnID,
			"error", sanitizeLogError(err),
		)
		return
	}
	if seq > 0 {
		a.session.LatestSeq = seq
	}
	a.session.ActiveTurnID = ""
	a.setActiveTurnID("")
	a.session.TurnStatus = failedStatus
	a.session.UpdatedUnixMs = nowMs
	a.turnEditWG.Wait()
	a.endEditDiffTurnTracking(nowMs)

	// 同步收敛子会话运行态与悬挂待审批单，防止重启后产生僵尸 running 子会话或幽灵审批卡。
	if (a.parentSessionID != "" || a.session.SubSessionDepth > 0) &&
		(a.SubSessionState() == contracts.SubSessionStateRunning || a.SubSessionState() == contracts.SubSessionStateWaitingApproval) {
		_ = a.store.UpdateSessionSubSessionState(settleCtx, a.sessionID, contracts.SubSessionStateFailed)
		a.session.SubSessionState = contracts.SubSessionStateFailed
		a.SetSubSessionState(contracts.SubSessionStateFailed)
	}
	if pending, pErr := a.store.ListPendingApprovals(settleCtx, a.sessionID); pErr == nil {
		for _, ap := range pending {
			if ap == nil {
				continue
			}
			_, _, _ = a.store.ResolveApproval(
				settleCtx,
				ap.ApprovalID,
				contracts.ApprovalDecision{
					Kind:   corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_DENY,
					Reason: "daemon_shutdown",
				},
				"daemon_shutdown",
				nowMs,
			)
		}
	}
}

// SendCommand 将控制指令投递到 Actor 串行邮箱并同步等待处理结果。
//
// 当 Actor 已关闭返回 [codes.Unavailable]；当 ctx 被取消或超时时按领域错误规则映射对应状态码。
func (a *SessionActor) SendCommand(ctx context.Context, req *corev1.SendSessionCommandRequest, client ClientIdentity) (*corev1.SendSessionCommandResponse, error) {
	respCh := make(chan commandResult, 1)
	env := commandEnvelope{
		ctx:    ctx,
		req:    req,
		client: client,
		respCh: respCh,
	}
	select {
	case a.cmdCh <- env:
	case <-a.doneCh:
		if a.isEvicting() {
			return nil, errActorEvicting
		}
		return nil, status.Error(codes.Unavailable, "session actor closed")
	case <-ctx.Done():
		return nil, mapDomainError(ctx.Err())
	}

	select {
	case res := <-respCh:
		return res.resp, res.err
	case <-a.doneCh:
		if a.isEvicting() {
			return nil, errActorEvicting
		}
		return nil, status.Error(codes.Unavailable, "session actor closed")
	case <-ctx.Done():
		return nil, mapDomainError(ctx.Err())
	}
}

// ProjectID 返回当前会话绑定的虚拟项目 ID（存量单仓会话为空字符串）。
func (a *SessionActor) ProjectID() string {
	a.metaMu.RLock()
	defer a.metaMu.RUnlock()
	return a.projectID
}

// WorkspaceRoot 返回当前会话关联的工作区根目录镜像。
func (a *SessionActor) WorkspaceRoot() string {
	a.metaMu.RLock()
	defer a.metaMu.RUnlock()
	return a.workspaceRoot
}

// EffectiveCWD 返回当前会话实际生效的工作目录镜像（单仓 Worktree 模式下为 Worktree 根路径）。
func (a *SessionActor) EffectiveCWD() string {
	a.metaMu.RLock()
	defer a.metaMu.RUnlock()
	return a.effectiveCWD
}

// ActiveTurnID 返回当前正在执行的回合 ID（空闲时为空字符串），供写锁检查无阻塞读取。
func (a *SessionActor) ActiveTurnID() string {
	a.metaMu.RLock()
	defer a.metaMu.RUnlock()
	return a.activeTurnIDMirror
}

// ParentSessionID 返回发起派生的顶层父会话 ID（顶层会话返回空字符串）。
func (a *SessionActor) ParentSessionID() string {
	return a.parentSessionID
}

// ProviderID 线程安全地返回当前会话绑定的规范逻辑助手 ID 镜像。
func (a *SessionActor) ProviderID() string {
	a.metaMu.RLock()
	pid := a.providerIDMirror
	a.metaMu.RUnlock()
	return pid
}

// AccountID 线程安全地返回当前会话绑定的规范化账号 ID 镜像（design/0068）。
func (a *SessionActor) AccountID() string {
	a.metaMu.RLock()
	aid := a.accountIDMirror
	a.metaMu.RUnlock()
	return contracts.NormalizeAccountID(aid)
}

func (a *SessionActor) resolveAccountLabel(ctx context.Context, providerID, accountID string) string {
	aid := contracts.NormalizeAccountID(accountID)
	if a != nil && a.onResolveAccountLabel != nil {
		if lbl := strings.TrimSpace(a.onResolveAccountLabel(ctx, providerID, aid)); lbl != "" {
			return lbl
		}
	}
	if contracts.IsDefaultAccountID(aid) {
		return contracts.DefaultHarnessAccountLabel
	}
	return aid
}

// ActiveSegmentID 线程安全地返回当前会话活跃运行段编号（未建段存量会话为 0）。
func (a *SessionActor) ActiveSegmentID() uint64 {
	a.metaMu.RLock()
	segID := a.activeSegmentIDMirror
	a.metaMu.RUnlock()
	return segID
}

// SegmentCount 线程安全地返回当前会话累计运行段数量镜像。
func (a *SessionActor) SegmentCount() uint32 {
	a.metaMu.RLock()
	cnt := a.segmentCountMirror
	a.metaMu.RUnlock()
	return cnt
}

// IsContinuationReadOnly 报告当前会话是否因启动恢复异常处于只读核对态。
func (a *SessionActor) IsContinuationReadOnly() bool {
	a.metaMu.RLock()
	ro := a.continuationReadOnlyMirror
	a.metaMu.RUnlock()
	return ro
}

// IsReopening 线程安全地报告当前会话是否正在后台异步重建底层 HarnessSession。
func (a *SessionActor) IsReopening() bool {
	return a.reopeningFlag.Load()
}

func (a *SessionActor) setSegmentAndProviderMirrors(providerID, accountID string, kind corev1.HarnessKind, modelID string, activeSegID uint64, segCount uint32) {
	a.metaMu.Lock()
	a.providerIDMirror = contracts.ResolveEffectiveProviderID(providerID, kind)
	a.accountIDMirror = contracts.NormalizeAccountID(accountID)
	a.harnessKindMirror = kind
	a.modelIDMirror = modelID
	a.activeSegmentIDMirror = activeSegID
	a.segmentCountMirror = segCount
	a.metaMu.Unlock()
}

func (a *SessionActor) setModelIDMirror(modelID string) {
	a.metaMu.Lock()
	a.modelIDMirror = modelID
	a.metaMu.Unlock()
}

// PermissionMode 线程安全地返回当前会话权限模式取值镜像（如 `bypassPermissions`、`yolo`、`default`）。
//
// 供池级 MCP/插件工具审批门禁无阻塞读取当前会话是否处于全自动（YOLO）模式，严禁跨协程直接访问 Actor 内部 ConfigOptions。
func (a *SessionActor) PermissionMode() string {
	a.metaMu.RLock()
	mode := a.permissionModeMirror
	a.metaMu.RUnlock()
	return mode
}

func (a *SessionActor) setPermissionModeMirror(opts []*corev1.SessionConfigOption) {
	mode := contracts.ExtractPermissionModeFromConfigOptions(opts)
	a.metaMu.Lock()
	a.permissionModeMirror = mode
	a.metaMu.Unlock()
}

// SubSessionDepth 返回当前会话的派生深度（0=顶层会话，1=SubSession）。
func (a *SessionActor) SubSessionDepth() uint32 {
	return a.subSessionDepth
}

// Title 返回当前会话标题镜像。
func (a *SessionActor) Title() string {
	a.metaMu.RLock()
	defer a.metaMu.RUnlock()
	return a.titleMirror
}

// SubSessionState 返回子会话当前运行态镜像。
func (a *SessionActor) SubSessionState() string {
	a.metaMu.RLock()
	defer a.metaMu.RUnlock()
	return a.subSessionState
}

// SetSubSessionState 更新子会话运行态权威状态（受 metaMu 保护）。
func (a *SessionActor) SetSubSessionState(state string) {
	a.metaMu.Lock()
	a.subSessionState = state
	a.metaMu.Unlock()
}

// CompareAndSwapSubSessionState 以原子 CAS 语义更新子会话运行态：
// 当 expectedCurrent 非空且当前状态不等于 expectedCurrent 时拒绝覆写并返回 false，
// 既支持在任意协程（含本 Actor 回调栈）无死锁同步更新状态，又严防终态被改回 running。
func (a *SessionActor) CompareAndSwapSubSessionState(expectedCurrent, newState string) bool {
	a.metaMu.Lock()
	defer a.metaMu.Unlock()
	if expectedCurrent != "" && a.subSessionState != expectedCurrent {
		return false
	}
	a.subSessionState = newState
	return true
}

// SyncSubSessionState 通过 Actor 串行主循环同步更新私有会话状态 a.session.SubSessionState 与只读镜像。
// 当 expectedCurrent 非空且当前私有状态不等于 expectedCurrent 时拒绝覆写并返回 (false, nil)，
// 既保证同一 Turn 第二次审批能正确切回 waiting_approval，也严防终态（cancelled/completed/failed）被改回 running。
func (a *SessionActor) SyncSubSessionState(ctx context.Context, expectedCurrent, newState string) (bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	respCh := make(chan bool, 1)
	req := subSessionStateSyncReq{
		expectedCurrent: expectedCurrent,
		newState:        newState,
		respCh:          respCh,
	}
	select {
	case a.subStateCh <- req:
	case <-a.doneCh:
		return false, status.Error(codes.Unavailable, "session actor closed")
	case <-ctx.Done():
		return false, mapDomainError(ctx.Err())
	}
	select {
	case changed := <-respCh:
		return changed, nil
	case <-a.doneCh:
		return false, status.Error(codes.Unavailable, "session actor closed")
	case <-ctx.Done():
		return false, mapDomainError(ctx.Err())
	}
}

// PushLiveFrame 将一条实时镜像帧（Seq == 0，不修改本会话持久化序号）扇出给当前所有活跃 WatchSession 订阅者，
// 供顶层父会话实时接收直属子会话的审批请求与审批结束事件。
func (a *SessionActor) PushLiveFrame(ctx context.Context, frame *corev1.SessionServerFrame) error {
	if frame == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case a.liveFrameCh <- frame:
		return nil
	case <-a.doneCh:
		return status.Error(codes.Unavailable, "session actor closed")
	case <-ctx.Done():
		return mapDomainError(ctx.Err())
	}
}

// SetProjectBinding 在存量单仓父会话动态包装为虚拟项目后更新内存镜像。
func (a *SessionActor) SetProjectBinding(projectID, projectionDir string) {
	a.metaMu.Lock()
	if projectID != "" {
		a.projectID = projectID
	}
	if projectionDir != "" {
		a.projectionDir = projectionDir
		a.effectiveCWD = projectionDir
	}
	a.metaMu.Unlock()
}

// UpdateTitleMirror 刷新活跃 Actor 缓存的会话标题镜像（不改变用户手工改名标记）。
func (a *SessionActor) UpdateTitleMirror(title string) {
	a.metaMu.Lock()
	if !a.userRenamedMirror {
		a.titleMirror = title
	}
	a.metaMu.Unlock()
}

// MarkAutoTitleUpdated 线程安全地刷新活跃 Actor 缓存的会话标题镜像并同步标题来源，
// 防止外部执行引擎晚到的 SessionInfoUpdated 误覆盖已落盘的平台自动标题（design/0067）。
func (a *SessionActor) MarkAutoTitleUpdated(title string, source contracts.SessionTitleSource) {
	a.metaMu.Lock()
	if !a.userRenamedMirror {
		a.titleMirror = title
		a.titleSourceMirror = source
	}
	a.metaMu.Unlock()
}

// TitleSource 返回当前会话标题来源的线程安全镜像。
func (a *SessionActor) TitleSource() contracts.SessionTitleSource {
	a.metaMu.RLock()
	defer a.metaMu.RUnlock()
	return a.titleSourceMirror
}

// MarkUserTitleUpdated 刷新活跃 Actor 缓存的会话标题镜像并置位用户手工改名保护标记。
func (a *SessionActor) MarkUserTitleUpdated(title string) {
	a.metaMu.Lock()
	a.titleMirror = title
	a.titleSourceMirror = contracts.SessionTitleSourceUser
	a.userRenamedMirror = true
	a.metaMu.Unlock()
}

// IsUserRenamed 返回当前会话是否已被用户手工重命名。
func (a *SessionActor) IsUserRenamed() bool {
	a.metaMu.RLock()
	defer a.metaMu.RUnlock()
	return a.userRenamedMirror
}

func (a *SessionActor) snapshotAvailableCommands() []*corev1.SlashCommandInfo {
	ptr := a.cachedCommands.Load()
	if ptr == nil || len(*ptr) == 0 {
		return nil
	}
	return runtimesnapshot.CloneSlashCommands(*ptr)
}

// SnapshotActivePlans 线程安全地返回当前活跃执行计划的排序深拷贝切片（供休眠唤醒注入 InitialPlans 等跨协程读取，design/0075）。
func (a *SessionActor) SnapshotActivePlans() []*corev1.SessionPlanSnapshot {
	if a == nil {
		return nil
	}
	a.metaMu.RLock()
	mirror := a.activePlansMirror
	a.metaMu.RUnlock()
	return cloneSessionPlanSnapshots(mirror)
}

func normalizeActorPlanID(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "default"
	}
	return trimmed
}

func planSlotKey(subagentID, planID string) string {
	return strings.TrimSpace(subagentID) + "\x00" + normalizeActorPlanID(planID)
}

func cloneSessionPlanSnapshot(p *corev1.SessionPlanSnapshot) *corev1.SessionPlanSnapshot {
	if p == nil {
		return nil
	}
	return proto.Clone(p).(*corev1.SessionPlanSnapshot)
}

func cloneSessionPlanSnapshots(plans []*corev1.SessionPlanSnapshot) []*corev1.SessionPlanSnapshot {
	if len(plans) == 0 {
		return nil
	}
	out := make([]*corev1.SessionPlanSnapshot, 0, len(plans))
	for _, p := range plans {
		if p != nil {
			out = append(out, proto.Clone(p).(*corev1.SessionPlanSnapshot))
		}
	}
	return out
}

func sortSessionPlans(plans []*corev1.SessionPlanSnapshot) {
	sort.Slice(plans, func(i, j int) bool {
		a, b := plans[i], plans[j]
		if a.GetUpdatedUnixMs() != b.GetUpdatedUnixMs() {
			return a.GetUpdatedUnixMs() > b.GetUpdatedUnixMs()
		}
		if a.GetRevision() != b.GetRevision() {
			return a.GetRevision() > b.GetRevision()
		}
		if a.GetSubagentId() != b.GetSubagentId() {
			return a.GetSubagentId() < b.GetSubagentId()
		}
		return a.GetPlanId() < b.GetPlanId()
	})
}

func (a *SessionActor) snapshotActivePlans() []*corev1.SessionPlanSnapshot {
	if len(a.activePlans) == 0 {
		return nil
	}
	out := make([]*corev1.SessionPlanSnapshot, 0, len(a.activePlans))
	for _, p := range a.activePlans {
		if p == nil {
			continue
		}
		out = append(out, proto.Clone(p).(*corev1.SessionPlanSnapshot))
	}
	sortSessionPlans(out)
	return out
}

func (a *SessionActor) syncActivePlansMirror() {
	ordered := a.snapshotActivePlans()
	a.metaMu.Lock()
	a.activePlansMirror = ordered
	a.metaMu.Unlock()
}

func (a *SessionActor) snapshotExternalSubagents() []*corev1.ExternalSubagentSnapshot {
	if len(a.externalSubagents) == 0 {
		return nil
	}
	out := make([]*corev1.ExternalSubagentSnapshot, 0, len(a.externalSubagents))
	for _, snap := range a.externalSubagents {
		if snap == nil {
			continue
		}
		out = append(out, proto.Clone(snap).(*corev1.ExternalSubagentSnapshot))
	}
	// 按更新时间与 subagent_id 稳定排序，确保多端握手结果确定。
	for i := 1; i < len(out); i++ {
		cur := out[i]
		j := i - 1
		for j >= 0 && (out[j].GetUpdatedUnixMs() > cur.GetUpdatedUnixMs() ||
			(out[j].GetUpdatedUnixMs() == cur.GetUpdatedUnixMs() && out[j].GetSubagentId() > cur.GetSubagentId())) {
			out[j+1] = out[j]
			j--
		}
		out[j+1] = cur
	}
	return out
}

// SyncProjectState 同步更新活跃 Actor 关联的虚拟项目、工作区镜像及外部 Harness 沙盒白名单路径，
// 不向 pendingTopoUpdates 追加重复英文拓扑声明（上下文变更已统一通过 session_context_deltas 注入）。
// 当底层运行于共享池 ACP 且活跃挂载目录（AdditionalDirectories）发生实质变更时，异步触发安全边界无感重建。
func (a *SessionActor) SyncProjectState(projectID string, latest *contracts.ProjectDetails) {
	var paths []string
	if latest != nil {
		paths = collectSandboxAllowedPaths(latest)
	}

	a.metaMu.Lock()
	a.projectID = strings.TrimSpace(projectID)
	a.projectStateDirty = true
	a.topoEpoch++
	if latest != nil {
		if latest.Project != nil {
			a.projectionDir = latest.Project.ProjectionDir
			if latest.Project.ProjectionDir != "" {
				a.effectiveCWD = latest.Project.ProjectionDir
			}
		}
		if primary := primaryActiveMount(latest.Mounts); primary != nil {
			a.workspaceRoot = primary.OriginRootPath
		} else {
			a.workspaceRoot = ""
		}
	} else if a.projectID == "" {
		a.projectionDir = ""
		a.workspaceRoot = ""
		a.effectiveCWD = ""
	}
	a.latestSandboxPaths = append([]string(nil), paths...)
	h := a.harness
	a.metaMu.Unlock()
	a.refreshRollbackWorkspaceBinding()

	if h != nil {
		if updater, ok := h.(interface{ UpdateSandboxAllowedPaths([]string) }); ok {
			updater.UpdateSandboxAllowedPaths(paths)
		}
		if syncable, ok := h.(contracts.WorkspaceSyncableSession); ok && syncable.NeedsWorkspaceReopen(paths) {
			a.notifyWorkspaceSyncNeeded()
		}
	}
}

// DeliverSystemNotice 向会话流投递一条轻量 SystemNoticeEvent（如子会话完成摘要），绝不中断当前运行中 Turn。
func (a *SessionActor) DeliverSystemNotice(ctx context.Context, level, code, message string) error {
	return a.DeliverSystemNoticeWithParams(ctx, level, code, message, nil)
}

// DeliverSystemNoticeWithParams 向会话流投递携带白名单脱敏插值参数（SystemNoticeEvent.Params）的系统通知帧。
func (a *SessionActor) DeliverSystemNoticeWithParams(ctx context.Context, level, code, message string, params map[string]string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	respCh := make(chan error, 1)
	req := systemNoticeReq{
		ctx:     ctx,
		level:   level,
		code:    code,
		message: message,
		params:  params,
		respCh:  respCh,
	}
	select {
	case a.sysNoticeCh <- req:
	case <-a.doneCh:
		return status.Error(codes.Unavailable, "session actor closed")
	case <-ctx.Done():
		return mapDomainError(ctx.Err())
	}
	select {
	case err := <-respCh:
		return err
	case <-a.doneCh:
		return status.Error(codes.Unavailable, "session actor closed")
	case <-ctx.Done():
		return mapDomainError(ctx.Err())
	}
}

// ResolveHarnessApproval 将审批裁决直接下发给当前会话底层 Harness（用于父会话代裁决子会话 Harness 审批）。
func (a *SessionActor) ResolveHarnessApproval(ctx context.Context, approvalID string, decision contracts.ApprovalDecision) error {
	h := a.currentHarness()
	if h == nil {
		return nil
	}
	return h.ResolveApproval(ctx, approvalID, decision)
}

// QueueTopologyUpdate 向当前活跃会话排队一条轻量拓扑变更声明，供下一次 SubmitTurn 自动前置注入给底层 Harness，
// 同时刷新缓存的投影目录路径与活 Harness 沙盒白名单；对共享池 ACP 会话若挂载集发生实质变化则预约安全边界重建。
func (a *SessionActor) QueueTopologyUpdate(summary string, latest *contracts.ProjectDetails) {
	var paths []string
	if latest != nil {
		paths = collectSandboxAllowedPaths(latest)
	}

	a.metaMu.Lock()
	if summary != "" {
		a.pendingTopoUpdates = append(a.pendingTopoUpdates, summary)
	}
	if latest != nil {
		a.projectStateDirty = true
		a.topoEpoch++
		if latest.Project != nil && latest.Project.ProjectionDir != "" {
			a.projectionDir = latest.Project.ProjectionDir
		}
		if primary := primaryActiveMount(latest.Mounts); primary != nil {
			a.workspaceRoot = primary.OriginRootPath
		} else {
			a.workspaceRoot = ""
		}
		a.latestSandboxPaths = append([]string(nil), paths...)
	}
	h := a.harness
	a.metaMu.Unlock()
	a.refreshRollbackWorkspaceBinding()

	// 同步刷新运行中外部 Harness（如 ACP）的文件读写沙盒放行路径集合，确保卸载立即撤销权限、新挂载立即可读。
	if latest != nil && h != nil {
		if updater, ok := h.(interface{ UpdateSandboxAllowedPaths([]string) }); ok {
			updater.UpdateSandboxAllowedPaths(paths)
		}
		if syncable, ok := h.(contracts.WorkspaceSyncableSession); ok && syncable.NeedsWorkspaceReopen(paths) {
			a.notifyWorkspaceSyncNeeded()
		}
	}
}

// RegisterExternalApproval 通过 Actor 串行循环登记内置受控工具（如 request_project_mount）的待审批记录，
// 持久化并扇出 ApprovalRequestedEvent 帧，并向全局 NoticeBus 广播 ApprovalPendingNotice。
func (a *SessionActor) RegisterExternalApproval(ctx context.Context, rec *contracts.ApprovalRecord) error {
	if ctx == nil {
		ctx = context.Background()
	}
	respCh := make(chan error, 1)
	req := externalApprovalRequest{
		ctx:    ctx,
		rec:    rec,
		respCh: respCh,
	}
	select {
	case a.extApprovalCh <- req:
	case <-a.doneCh:
		return status.Error(codes.Unavailable, "session actor closed")
	case <-ctx.Done():
		return mapDomainError(ctx.Err())
	}
	select {
	case err := <-respCh:
		return err
	case <-a.doneCh:
		return status.Error(codes.Unavailable, "session actor closed")
	case <-ctx.Done():
		return mapDomainError(ctx.Err())
	}
}

// NotifyExternalApprovalResolved 通过 Actor 串行循环记录外部审批取消/结束事件帧并广播全局通知。
func (a *SessionActor) NotifyExternalApprovalResolved(
	ctx context.Context,
	rec *contracts.ApprovalRecord,
	approvalID string,
	decision contracts.ApprovalDecision,
	clientID string,
) error {
	return a.notifyExternalApprovalResolvedWithOpts(ctx, rec, approvalID, decision, clientID, false)
}

// PendingTurnEndArchive 线程安全地查询当前单轮内存态是否已登记获批的回合结束自动归档预约。
func (a *SessionActor) PendingTurnEndArchive() (turnID string, action corev1.ArchiveWorktreeAction, reason string, ok bool) {
	if a == nil {
		return "", corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_UNSPECIFIED, "", false
	}
	a.metaMu.RLock()
	mirror := a.pendingArchiveMirror
	a.metaMu.RUnlock()
	if mirror == nil {
		return "", corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_UNSPECIFIED, "", false
	}
	return mirror.turnID, mirror.worktreeAction, mirror.reason, true
}

// ScheduleTurnEndArchive 通过 Actor 单线程循环登记本轮结束后的自动归档预约并立即广播 RuntimeStateChangedEvent。
//
// 安全契约：
//   - 仅存于当前 Actor 单轮内存态（绝不落盘，满足 E7）；
//   - 校验目标回合未发生漂移且严禁登记 FORCE_REMOVE_WITHOUT_SNAPSHOT；
//   - 不在持锁状态下调用外部 RPC。
func (a *SessionActor) ScheduleTurnEndArchive(
	ctx context.Context,
	turnID string,
	worktreeAction corev1.ArchiveWorktreeAction,
	reason string,
	executeFn func(ctx context.Context, action corev1.ArchiveWorktreeAction) error,
) error {
	if a == nil {
		return status.Error(codes.Unavailable, "session actor unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if worktreeAction == corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_FORCE_REMOVE_WITHOUT_SNAPSHOT {
		return errorWithReason(
			codes.PermissionDenied,
			string(contracts.ReasonArchiveAIForceForbidden),
			"AI agents cannot force-remove a worktree without a snapshot",
		)
	}
	if worktreeAction == corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_UNSPECIFIED {
		worktreeAction = corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_SNAPSHOT_AND_REMOVE
	}
	respCh := make(chan error, 1)
	req := scheduleTurnEndArchiveReq{
		ctx:            ctx,
		expectedTurnID: turnID,
		entry: &pendingTurnEndArchive{
			turnID:         turnID,
			worktreeAction: worktreeAction,
			reason:         reason,
			executeFn:      executeFn,
		},
		respCh: respCh,
	}
	select {
	case a.turnEndArchiveCh <- req:
	case <-a.doneCh:
		if a.isEvicting() {
			return errActorEvicting
		}
		return status.Error(codes.Unavailable, "session actor closed")
	case <-ctx.Done():
		return mapDomainError(ctx.Err())
	}
	select {
	case err := <-respCh:
		return err
	case <-a.doneCh:
		if a.isEvicting() {
			return errActorEvicting
		}
		return status.Error(codes.Unavailable, "session actor closed")
	case <-ctx.Done():
		return mapDomainError(ctx.Err())
	}
}

func (a *SessionActor) handleScheduleTurnEndArchive(req scheduleTurnEndArchiveReq) error {
	if a.evicting {
		return errActorEvicting
	}
	if req.entry == nil {
		return status.Error(codes.InvalidArgument, "pending archive entry is required")
	}
	if req.entry.worktreeAction == corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_FORCE_REMOVE_WITHOUT_SNAPSHOT {
		return errorWithReason(
			codes.PermissionDenied,
			string(contracts.ReasonArchiveAIForceForbidden),
			"AI agents cannot force-remove a worktree without a snapshot",
		)
	}
	if req.expectedTurnID != a.session.ActiveTurnID {
		return errorWithReason(
			codes.FailedPrecondition,
			string(contracts.ReasonTurnChanged),
			"turn state changed before archive approval completed",
		)
	}
	a.setPendingArchiveLocked(req.entry)
	a.publishRuntimeStateChanged()
	return nil
}

func (a *SessionActor) setPendingArchiveLocked(entry *pendingTurnEndArchive) {
	a.pendingArchive = entry
	var mirror *pendingTurnEndArchive
	if entry != nil {
		mirror = &pendingTurnEndArchive{
			turnID:         entry.turnID,
			worktreeAction: entry.worktreeAction,
			reason:         entry.reason,
		}
	}
	a.metaMu.Lock()
	a.pendingArchiveMirror = mirror
	a.metaMu.Unlock()
}

func (a *SessionActor) clearPendingArchiveLocked(
	emitNotice bool,
	ctx context.Context,
	level string,
	code string,
	params map[string]string,
) bool {
	if a.pendingArchive == nil {
		return false
	}
	a.setPendingArchiveLocked(nil)
	a.publishRuntimeStateChanged()
	if emitNotice && strings.TrimSpace(code) != "" {
		a.emitTurnEndArchiveNoticeLocked(ctx, a.session.ActiveTurnID, level, code, params)
	}
	return true
}

func (a *SessionActor) emitTurnEndArchiveNoticeLocked(
	ctx context.Context,
	turnID string,
	level string,
	code string,
	params map[string]string,
) {
	code = strings.TrimSpace(code)
	if code == "" {
		return
	}
	level = strings.TrimSpace(level)
	if level == "" {
		level = "info"
	}
	loc := a.resolveNoticeLocale(ctx)
	msg := i18n.T(loc, "notices."+code, params)
	safeParams := sanitizeTurnEndArchiveNoticeParams(code, params, a.currentProjectionDir())
	frame := &corev1.SessionServerFrame{
		SessionId:       a.sessionID,
		TimestampUnixMs: time.Now().UnixMilli(),
		TurnId:          turnID,
		Event: &corev1.SessionServerFrame_SystemNotice{
			SystemNotice: &corev1.SystemNoticeEvent{
				Level:   level,
				Code:    code,
				Message: msg,
				Params:  safeParams,
			},
		},
	}
	noticeCtx := ctx
	if noticeCtx == nil || noticeCtx.Err() != nil {
		var cancel context.CancelFunc
		noticeCtx, cancel = a.contextWithStop(defaultControlRPCTimeout)
		defer cancel()
	}
	if _, err := a.persistAndFanout(noticeCtx, "system_notice", frame, nil, nil); err != nil {
		// 若持久化临时异常（例如 E1 persistErr），仍向在线订阅者直推通知帧，确保前端立即可见。
		a.fanoutLiveFrame(frame)
	}
}

func (a *SessionActor) notifyExternalApprovalResolvedWithOpts(
	ctx context.Context,
	rec *contracts.ApprovalRecord,
	approvalID string,
	decision contracts.ApprovalDecision,
	clientID string,
	skipParentForward bool,
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	respCh := make(chan error, 1)
	req := externalApprovalResolvedReq{
		ctx:               ctx,
		rec:               rec,
		approvalID:        approvalID,
		decision:          decision,
		clientID:          clientID,
		skipParentForward: skipParentForward,
		respCh:            respCh,
	}
	select {
	case a.extApprovalResolvedCh <- req:
	case <-a.doneCh:
		return status.Error(codes.Unavailable, "session actor closed")
	case <-ctx.Done():
		return mapDomainError(ctx.Err())
	}
	select {
	case err := <-respCh:
		return err
	case <-a.doneCh:
		return status.Error(codes.Unavailable, "session actor closed")
	case <-ctx.Done():
		return mapDomainError(ctx.Err())
	}
}

// ==============================
// 私有 Actor 主循环与扇出持久化
// ==============================

func (a *SessionActor) setActiveTurnID(turnID string) {
	a.metaMu.Lock()
	a.activeTurnIDMirror = turnID
	a.metaMu.Unlock()
	if turnID != "" && a.recaps != nil {
		a.recaps.pause(a.sessionID)
	}
}

func (a *SessionActor) currentProjectionDir() string {
	a.metaMu.RLock()
	defer a.metaMu.RUnlock()
	return a.projectionDir
}

func (a *SessionActor) peekTopologyUpdates() []string {
	a.metaMu.RLock()
	defer a.metaMu.RUnlock()
	if len(a.pendingTopoUpdates) == 0 {
		return nil
	}
	return append([]string(nil), a.pendingTopoUpdates...)
}

func (a *SessionActor) consumeTopologyUpdates(n int) {
	if n <= 0 {
		return
	}
	a.metaMu.Lock()
	defer a.metaMu.Unlock()
	if n >= len(a.pendingTopoUpdates) {
		a.pendingTopoUpdates = nil
		return
	}
	a.pendingTopoUpdates = append([]string(nil), a.pendingTopoUpdates[n:]...)
}

func (a *SessionActor) drainTopologyUpdates() []string {
	a.metaMu.Lock()
	defer a.metaMu.Unlock()
	if len(a.pendingTopoUpdates) == 0 {
		return nil
	}
	out := a.pendingTopoUpdates
	a.pendingTopoUpdates = nil
	return out
}

func (a *SessionActor) startHarnessEventPump(src <-chan contracts.CanonicalEvent) {
	if src == nil {
		return
	}
	segRef := &atomic.Uint64{}
	segRef.Store(a.activeSegmentID)
	a.harnessPumpSegID = segRef
	go a.pumpHarnessEvents(segRef, a.harnessGen, src)
}

func (a *SessionActor) pumpHarnessEvents(segRef *atomic.Uint64, gen uint64, src <-chan contracts.CanonicalEvent) {
	for {
		select {
		case <-a.stopCh:
			return
		case ev, ok := <-src:
			segID := segRef.Load()
			if !ok {
				// 将 EOF 与普通规范事件投入同一有序通道，严格保证前序 TurnSettled 事件结算完成后再处理流关闭卸载。
				select {
				case a.harnessEvents <- harnessEventEnvelope{segmentID: segID, gen: gen, closed: true}:
				case <-a.stopCh:
				}
				return
			}
			select {
			case a.harnessEvents <- harnessEventEnvelope{segmentID: segID, gen: gen, ev: ev}:
			case <-a.stopCh:
				return
			}
		}
	}
}

func (a *SessionActor) loop() {
	defer func() {
		if a.pendingWakeTurn != nil {
			a.pendingWakeTurn.cancel()
			a.pendingWakeTurn = nil
		}
		a.endComputerTurn(context.Background(), a.activeComputerTurnID, "actor_closed")
		a.standbyBrowserTurn(context.Background(), "actor_closed")
		a.releaseArtifactTurnLocks("", "actor_closed")
		if a.nativeTools != nil {
			a.nativeTools.Reset()
		}
		a.stopWorkspaceSyncTimer()
		a.stopAsyncQuiesceTimer()
		a.finishReopenWaiter()
		a.shutdownBgQueueInLoop()
		close(a.doneCh)
	}()

	a.restoreDeliveries()
	for {
		if !a.runLoopStep() {
			return
		}
	}
}

// runLoopStep 执行单次 Actor 事件循环步进并包裹 recover()，避免单会话边界异常击穿整个守护进程（BUG 0099）。
func (a *SessionActor) runLoopStep() (keepRunning bool) {
	keepRunning = true
	defer func() {
		if r := recover(); r != nil {
			slog.Error("panic recovered in SessionActor.loop",
				"session_id", a.sessionID,
				"harness_gen", a.harnessGen,
				"active_turn_id", a.session.ActiveTurnID,
				"panic", r,
				"stack", string(debug.Stack()),
			)
			a.pauseDeliveries()
			keepRunning = true
		}
	}()

	select {
	case <-a.stopCh:
		return false
	case result := <-a.delivery.results:
		a.finishSteer(result)
	case upd := <-a.approvalExecUpdateCh:
		a.handleApprovalExecUpdate(upd)
	case res := <-a.reopenResultCh:
		a.handleReopenHarnessResult(res)
	case res := <-a.wakeDispatchCh:
		a.handleWakeTurnDispatchResult(res)
	case done := <-a.asyncHandoffDoneCh:
		a.handleLateAsyncHandoffCompletion(done)
	case env := <-a.cmdCh:
		resp, err := a.handleCommand(env.ctx, env.req, env.client)
		env.respCh <- commandResult{resp: resp, err: err}
	case req := <-a.cmdResultCh:
		resp, err := a.handleGetCommandResult(req.ctx, req.cmdID)
		req.respCh <- cmdResultQueryResp{resp: resp, err: err}
	case ev := <-a.nativeToolCh:
		a.handleNativeToolEvent(ev)
	case req := <-a.extApprovalCh:
		// 因果排空屏障：先排空 nativeToolCh 再登记审批，确保 NativeToolStarted 恒先于关联审批消费（design/0093 §工作方式.1.1）。
		a.drainNativeToolChannel()
		req.respCh <- a.handleExternalApproval(req.ctx, req.rec)
	case req := <-a.extApprovalResolvedCh:
		a.drainNativeToolChannel()
		req.respCh <- a.handleExternalApprovalResolved(req)
	case req := <-a.turnEndArchiveCh:
		req.respCh <- a.handleScheduleTurnEndArchive(req)
	case req := <-a.sysNoticeCh:
		req.respCh <- a.handleDeliverSystemNotice(req)
	case req := <-a.subStateCh:
		if a.CompareAndSwapSubSessionState(req.expectedCurrent, req.newState) {
			a.session.SubSessionState = req.newState
			req.respCh <- true
		} else {
			req.respCh <- false
		}
	case <-a.userStoppedTaskWakeCh:
		a.drainPendingUserStoppedTasks()
	case <-a.childSubSessionWakeCh:
		a.drainPendingChildSubSessionUpdates()
	case ev := <-a.quickShellExitCh:
		a.handleQuickShellExitInLoop(ev)
	case frame := <-a.liveFrameCh:
		if frame != nil {
			a.fanoutLiveFrame(frame)
		}
	case env := <-a.harnessEvents:
		a.drainNativeToolChannel()
		if env.segmentID == a.activeSegmentID && env.gen == a.harnessGen {
			if env.closed {
				a.handleHarnessStreamClosed(env.gen)
			} else {
				a.handleHarnessEvent(env.ev)
			}
		}
	case req := <-a.attachHarnessCh:
		a.handleAttachHarness(req)
	case req := <-a.hibernateCh:
		a.drainNativeToolChannel()
		req.respCh <- a.handleHibernateIfIdle(req)
	case req := <-a.evictActorCh:
		a.drainNativeToolChannel()
		req.respCh <- a.handleTryMarkEvicting(req)
	case req := <-a.sessionSnapshotCh:
		a.handleSessionSnapshot(req)
	case req := <-a.refreshConfigCh:
		req.respCh <- a.handleRefreshConfigOptions(req.ctx)
	case <-a.workspaceSyncCh:
		a.scheduleDebouncedWorkspaceSync()
	case <-a.workspaceSyncTimerCh:
		a.workspaceSyncTimer = nil
		a.workspaceSyncTimerCh = nil
		a.handleWorkspaceSyncSignal()
	case <-a.asyncQuiesceTimerCh:
		a.handleAsyncQuiesceTimerFired()
	case req := <-a.attachCh:
		req.respCh <- a.handleAttach(req)
	case d := <-a.detachCh:
		delete(a.subs, d.subID)
		a.subscriberCount.Store(int32(len(a.subs)))
	case req := <-a.forkCh:
		res, err := a.handleForkSession(req.ctx, req.entryID)
		req.respCh <- forkSessionResult{res: res, err: err}
	case req := <-a.rollbackCh:
		resp, err := a.handleRollbackSession(req.ctx, req.req)
		req.respCh <- rollbackSessionResult{resp: resp, err: err}
	case req := <-a.redoCh:
		resp, err := a.handleRedoSession(req.ctx, req.req)
		req.respCh <- redoSessionResult{resp: resp, err: err}
	case req := <-a.contCheckCh:
		req.respCh <- a.handleCheckContinuationReady(req)
	case req := <-a.contBeginCh:
		resp := a.handleBeginContinuation(req)
		if resp.err == nil && a.pendingArchive != nil {
			a.clearPendingArchiveLocked(true, req.ctx, "info", "turn_end_archive_cancelled", nil)
		}
		req.respCh <- resp
	case req := <-a.contUpdateCh:
		req.respCh <- a.handleUpdateContinuationPhase(req)
	case req := <-a.contCommitCh:
		err := a.handleCommitContinuationSwitch(req)
		if err == nil && a.pendingArchive != nil {
			a.clearPendingArchiveLocked(true, req.ctx, "info", "turn_end_archive_cancelled", nil)
		}
		req.respCh <- err
	case req := <-a.contAbortCh:
		req.respCh <- a.handleAbortContinuation(req)
	case req := <-a.contCancelCh:
		req.respCh <- a.handleCancelContinuationInLoop(req)
	}
	return true
}

func (a *SessionActor) fanoutLiveFrame(frame *corev1.SessionServerFrame) {
	if frame == nil {
		return
	}
	earliest := a.ring.EarliestSeq()
	for id, sub := range a.subs {
		if sub.closed.Load() {
			delete(a.subs, id)
			continue
		}
		select {
		case sub.ch <- frame:
		default:
			sub.triggerGap(&corev1.StreamGapEvent{
				RequestedAfterSeq:    sub.lastQueuedSeq,
				EarliestAvailableSeq: earliest,
				LatestSeq:            a.session.LatestSeq,
				Reason:               "slow_consumer_buffer_overflow",
			})
			delete(a.subs, id)
		}
	}
	a.subscriberCount.Store(int32(len(a.subs)))
}

func (a *SessionActor) capabilities() *corev1.HarnessCapabilities {
	var base *corev1.HarnessCapabilities
	if h := a.currentHarness(); h != nil {
		if caps := h.Capabilities(); caps != nil {
			base = proto.Clone(caps).(*corev1.HarnessCapabilities)
		}
	}
	if base == nil {
		a.metaMu.RLock()
		if a.capsMirror != nil {
			base = proto.Clone(a.capsMirror).(*corev1.HarnessCapabilities)
		}
		a.metaMu.RUnlock()
	}
	if base == nil {
		base = &corev1.HarnessCapabilities{}
	}
	hk := a.HarnessKind()
	if a.rollback != nil {
		a.applyEffectiveRollbackLimits()
		rbCaps := a.rollback.Capabilities()
		if a.currentHarness() != nil {
			base.SupportsConversationRollback = rbCaps.SupportsConversation
		} else {
			requiresPreCapture := hk != corev1.HarnessKind_HARNESS_KIND_BAMBOO &&
				hk != corev1.HarnessKind_HARNESS_KIND_PI &&
				hk != corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE &&
				hk != corev1.HarnessKind_HARNESS_KIND_CODEX
			if requiresPreCapture && (a.resolveEffectiveMaxCheckpoints() == 0 || a.resolveEffectiveHeavyPreForkMaxCheckpoints() == 0) {
				base.SupportsConversationRollback = false
			}
		}
		base.SupportsCheckpointUndo = rbCaps.SupportsFiles
	}
	if a.delivery.store != nil {
		base = applyAuthoritativeDeliveryCapabilities(base, a.currentHarness(), hk, true)
	}
	return base
}

func (a *SessionActor) persistAndFanout(
	ctx context.Context,
	eventType string,
	frame *corev1.SessionServerFrame,
	msg *contracts.StoredMessage,
	statusUpdate *contracts.SessionStatusUpdate,
) (uint64, error) {
	effectiveUpdate := statusUpdate
	if statusUpdate != nil {
		if a.activeSegmentID > 0 || statusUpdate.UsageDelta != nil {
			updCopy := *statusUpdate
			if a.activeSegmentID > 0 {
				if updCopy.ExpectedSegmentID == nil {
					segID := a.activeSegmentID
					updCopy.ExpectedSegmentID = &segID
				}
				if updCopy.SegmentProviderID == nil {
					provID := contracts.ResolveEffectiveProviderID(a.session.ProviderID, a.session.HarnessKind)
					updCopy.SegmentProviderID = &provID
				}
				if updCopy.SegmentHarnessKind == nil {
					hk := a.session.HarnessKind
					updCopy.SegmentHarnessKind = &hk
				}
			}
			if updCopy.SegmentAccountID == nil {
				acctID := contracts.NormalizeAccountID(a.session.AccountID)
				updCopy.SegmentAccountID = &acctID
			}
			effectiveUpdate = &updCopy
		}
		if statusUpdate.ModelID != nil {
			a.setModelIDMirror(*statusUpdate.ModelID)
		}
	}
	var seq uint64
	if a.store != nil {
		payloadBytes, _ := proto.Marshal(frame)
		var err error
		seq, err = a.store.AppendEventTx(ctx, a.sessionID, &contracts.StoredEvent{
			SessionID:       a.sessionID,
			TurnID:          frame.GetTurnId(),
			EventType:       eventType,
			TimestampUnixMs: frame.GetTimestampUnixMs(),
			Frame:           frame,
			PayloadBytes:    payloadBytes,
		}, msg, effectiveUpdate)
		if err != nil {
			return 0, err
		}
	} else {
		seq = a.session.LatestSeq + 1
	}

	frame.Seq = seq
	a.session.LatestSeq = seq
	if frame.GetTimestampUnixMs() > 0 {
		a.session.UpdatedUnixMs = frame.GetTimestampUnixMs()
	}
	a.recordAndFanout(frame)
	return seq, nil
}

func (a *SessionActor) recordAndFanout(frame *corev1.SessionServerFrame) {
	a.ring.Push(frame)
	earliest := a.ring.EarliestSeq()

	for id, sub := range a.subs {
		if sub.closed.Load() {
			delete(a.subs, id)
			continue
		}
		select {
		case sub.ch <- frame:
			sub.lastQueuedSeq = frame.GetSeq()
		default:
			// 慢消费者溢出 256 帧有界缓冲时，仅针对该订阅流触发断路，不拖慢其他观察者。
			sub.triggerGap(&corev1.StreamGapEvent{
				RequestedAfterSeq:    sub.lastQueuedSeq,
				EarliestAvailableSeq: earliest,
				LatestSeq:            frame.GetSeq(),
				Reason:               "slow_consumer_buffer_overflow",
			})
			delete(a.subs, id)
		}
	}
	a.subscriberCount.Store(int32(len(a.subs)))
}

func currentUnixMs() int64 {
	return time.Now().UnixMilli()
}

func explicitClientLocaleFromContext(ctx context.Context) string {
	loc, ok := cachedOrHeaderLocale(ctx)
	if !ok {
		return ""
	}
	return loc
}

func (a *SessionActor) recordClientLocale(ctx context.Context) {
	if a == nil || ctx == nil {
		return
	}
	loc, ok := cachedOrHeaderLocale(ctx)
	if !ok || loc == "" {
		return
	}
	a.metaMu.Lock()
	a.lastClientLocale = loc
	a.metaMu.Unlock()
}

func (a *SessionActor) lastRecordedClientLocale() string {
	if a == nil {
		return ""
	}
	a.metaMu.RLock()
	loc := a.lastClientLocale
	a.metaMu.RUnlock()
	return loc
}
