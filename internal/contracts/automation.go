package contracts

import (
	"context"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// ==============================
// 自动化调度常量、状态枚举与默认策略
// ==============================

// 自动化触发来源标识常量（design/0065）。
const (
	AutomationTriggerTime    = "time"    // 定时计划触发（At / Every / Cron）
	AutomationTriggerManual  = "manual"  // 用户在管理页或聊天中手动立即执行
	AutomationTriggerGit     = "git"     // 本地授权仓库指定分支 refs/heads/<branch> 推进触发
	AutomationTriggerWebhook = "webhook" // 单一通用 HMAC-SHA256 Webhook 接收触发
)

// 定时规则类型常量。
const (
	AutomationTimeRuleAt    = "at"    // 一次性未来时间点
	AutomationTimeRuleEvery = "every" // 固定锚点周期频率
	AutomationTimeRuleCron  = "cron"  // 严格五段式 Cron 表达式（分时日月周）+ 独立 IANA 时区
)

// 会话投递模式常量。
const (
	AutomationSessionModeNew      = "new_session"      // 默认模式：每次运行新建独立顶层会话
	AutomationSessionModeExisting = "existing_session" // 在指定既有顶层会话中追加单回合
)

// 目标会话忙碌时的默认处置策略常量。
const (
	AutomationBusyPolicySkip = "skip" // 冻结首版默认策略：忙碌即跳过并记录原因
)

// 自动化运行状态常量：严格区分占用态（Active）与终态（Terminal）。
const (
	AutomationRunStateClaimed     = "claimed"     // 占用态：已原子认领，尚未越过外发撤回点
	AutomationRunStateDispatching = "dispatching" // 占用态：已越过最后可撤销点，正在投递对话回合
	AutomationRunStateRunning     = "running"     // 占用态：命令已被受理，等待对话回合真实终态
	AutomationRunStateRetryWait   = "retry_wait"  // 占用态：等待按退避计划发起下一次尝试
	AutomationRunStateUnknown     = "unknown"     // 占用态：崩溃或边界结果不明，锁住并发位待人工核对

	AutomationRunStateSucceeded = "succeeded" // 终态：目标回合已成功完成
	AutomationRunStateFailed    = "failed"    // 终态：不可重试或重试预算耗尽失败
	AutomationRunStateCancelled = "cancelled" // 终态：计划暂停/修改/删除或用户取消
	AutomationRunStateSkipped   = "skipped"   // 终态：会话忙或前置检查未通过，本次跳过（不占用锁）
	AutomationRunStateMissed    = "missed"    // 终态：离线超出迟到宽限窗口的历史触发点合并摘要（不占用锁）
)

// 自动化事件收件箱状态常量。
const (
	AutomationEventStatePending    = "pending"    // 待调度器认领消费
	AutomationEventStateConsumed   = "consumed"   // 已转为 schedule_runs 运行记录
	AutomationEventStateExpired    = "expired"    // 超过有效窗或重复作废
	AutomationEventStateSuperseded = "superseded" // 因计划暂停、编辑或删除被作废
)

// 自动化单次尝试状态常量。
const (
	AutomationAttemptStateClaimed     = "claimed"     // 已认领待外发
	AutomationAttemptStateDispatching = "dispatching" // 正在向 SessionActor 提交回合
	AutomationAttemptStateSubmitted   = "submitted"   // 已获命令受理回执，等待回合结算
	AutomationAttemptStateSucceeded   = "succeeded"   // 回合成功完成
	AutomationAttemptStateFailed      = "failed"      // 本次尝试失败
	AutomationAttemptStateCancelled   = "cancelled"   // 本次尝试被取消
	AutomationAttemptStateUnknown     = "unknown"     // 重启对账无法证明是否已外发/完成
)

// 自动化冻结默认策略参数（plan/0068 / design/0065）。
const (
	DefaultAutomationPollInterval       = 5 * time.Second // 常驻 Daemon 单一调度 Worker 默认核对周期
	DefaultAutomationLateGraceWindow    = 5 * time.Minute // 时间计划离线迟到宽限窗口（窗口内最多补跑最近 1 次）
	DefaultAutomationMaxConcurrentRuns  = 2               // 单节点全局同时活跃自动化运行数默认上限
	MaxAutomationConcurrentRunsLimit    = 16              // 全局活跃自动化运行上限允许配置的最大值
	DefaultAutomationMaxRetries         = 2               // 每计划默认额外重试次数
	MaxAutomationRetriesLimit           = 5               // 每计划允许配置的最大额外重试次数
	DefaultAutomationPreviewCount       = 3               // 默认预览未来触发次数
	DefaultAutomationWebhookMaxBodySize = 64 * 1024       // 通用 Webhook 请求体硬上限（64 KiB）
	DefaultAutomationWebhookReplaySkew  = 5 * time.Minute // 通用 Webhook 防重放时间戳允许偏移（±300s）
	DefaultAutomationWebhookMaxPending  = 64              // 单计划未消费 Webhook 积压上限
)

// IsAutomationRunActiveState 判断给定运行状态是否属于并发占用态。
func IsAutomationRunActiveState(state string) bool {
	switch strings.TrimSpace(state) {
	case AutomationRunStateClaimed,
		AutomationRunStateDispatching,
		AutomationRunStateRunning,
		AutomationRunStateRetryWait,
		AutomationRunStateUnknown:
		return true
	default:
		return false
	}
}

// IsAutomationRunTerminalState 判断给定运行状态是否属于不可逆终态。
func IsAutomationRunTerminalState(state string) bool {
	switch strings.TrimSpace(state) {
	case AutomationRunStateSucceeded,
		AutomationRunStateFailed,
		AutomationRunStateCancelled,
		AutomationRunStateSkipped,
		AutomationRunStateMissed:
		return true
	default:
		return false
	}
}

// ==============================
// 自动化领域实体与运行时载荷
// ==============================

// AutomationConfig 描述 settings.json 中持久化保存的节点级自动化运行总控配置。
// 自动化默认按需可用；独立 Webhook HTTP 监听器严格默认关闭（WebhookEnabled=false）。
type AutomationConfig struct {
	Enabled           *bool  `json:"enabled,omitempty"`             // 是否允许常驻 Daemon 认领并外发自动化计划（默认 true）
	WebhookEnabled    *bool  `json:"webhook_enabled,omitempty"`     // 是否开启独立通用 Webhook HTTP 接收端点（默认 false）
	WebhookListenAddr string `json:"webhook_listen_addr,omitempty"` // 独立 Webhook 监听器绑定地址（默认 127.0.0.1:0 或用户指定端口）
	MaxConcurrentRuns *int   `json:"max_concurrent_runs,omitempty"` // 单节点全局活跃自动化运行数上限（默认 2，范围 1..16）
}

// ResolveAutomationConfig 将可选配置归一化为安全生效值。
func ResolveAutomationConfig(cfg *AutomationConfig) (enabled bool, webhookEnabled bool, webhookListenAddr string, maxConcurrent int) {
	enabled = true
	webhookEnabled = false
	webhookListenAddr = ""
	maxConcurrent = DefaultAutomationMaxConcurrentRuns
	if cfg == nil {
		return enabled, webhookEnabled, webhookListenAddr, maxConcurrent
	}
	if cfg.Enabled != nil {
		enabled = *cfg.Enabled
	}
	if cfg.WebhookEnabled != nil {
		webhookEnabled = *cfg.WebhookEnabled
	}
	webhookListenAddr = strings.TrimSpace(cfg.WebhookListenAddr)
	if cfg.MaxConcurrentRuns != nil && *cfg.MaxConcurrentRuns > 0 {
		maxConcurrent = *cfg.MaxConcurrentRuns
		if maxConcurrent > MaxAutomationConcurrentRunsLimit {
			maxConcurrent = MaxAutomationConcurrentRunsLimit
		}
	}
	return enabled, webhookEnabled, webhookListenAddr, maxConcurrent
}

// AutomationTimeRule 描述定时触发规则配置。
type AutomationTimeRule struct {
	Kind         string `json:"kind"`                    // at | every | cron
	AtUnixMs     int64  `json:"at_unix_ms,omitempty"`    // 一次性计划 UTC 毫秒时间戳
	EverySeconds uint64 `json:"every_seconds,omitempty"` // 固定间隔秒数（必须 >= PollInterval）
	CronExpr     string `json:"cron_expr,omitempty"`     // 严格五段式 Cron 表达式
	Timezone     string `json:"timezone,omitempty"`      // 独立 IANA 时区名（默认 UTC）
}

// AutomationGitTrigger 描述本地仓库指定分支推进触发配置（首版冻结 refs/heads/<branch>）。
type AutomationGitTrigger struct {
	RepoID      string `json:"repo_id"`                 // 已登记项目库 repo_id
	Branch      string `json:"branch"`                  // 目标分支短名（不含 refs/heads/ 前缀）
	LastSeenOID string `json:"last_seen_oid,omitempty"` // 持久化记录的最近观测 commit OID 基线
}

// AutomationWebhookTrigger 描述通用 HMAC-SHA256 Webhook 触发元数据（不含明文密钥）。
type AutomationWebhookTrigger struct {
	SecretConfigured    bool   `json:"secret_configured"`
	SecretHint          string `json:"secret_hint,omitempty"`
	SecretHash          string `json:"secret_hash,omitempty"`
	SecretKeyRef        string `json:"secret_key_ref,omitempty"`
	SecretRotatedUnixMs int64  `json:"secret_rotated_unix_ms,omitempty"`
}

// AutomationTriggerConfig 是 schedules.trigger_config_json 的结构化载荷。
type AutomationTriggerConfig struct {
	Time    *AutomationTimeRule       `json:"time,omitempty"`
	Git     *AutomationGitTrigger     `json:"git,omitempty"`
	Webhook *AutomationWebhookTrigger `json:"webhook,omitempty"`
}

// AutomationSchedule 表示一条持久化保存的自动化计划定义。
type AutomationSchedule struct {
	ScheduleID        string                  `json:"schedule_id"`
	Revision          uint64                  `json:"revision"`
	Enabled           bool                    `json:"enabled"`
	Title             string                  `json:"title"`
	TriggerKind       string                  `json:"trigger_kind"`
	TriggerConfig     AutomationTriggerConfig `json:"trigger_config"`
	RuleExpr          string                  `json:"rule_expr"`
	Timezone          string                  `json:"timezone"`
	AnchorUnixMs      int64                   `json:"anchor_unix_ms"`
	NextUnixMs        int64                   `json:"next_unix_ms"` // 0 表示无下次时间触发（手动/事件/一次性已完成）
	SessionMode        string                  `json:"session_mode"`
	TargetSessionID    string                  `json:"target_session_id"`
	CreatedBySessionID string                  `json:"created_by_session_id,omitempty"`
	ProjectID          string                  `json:"project_id"`
	WorkspaceRoot     string                  `json:"workspace_root"`
	HarnessKind       corev1.HarnessKind      `json:"harness_kind"`
	ProviderID        string                  `json:"provider_id"`
	AccountID         string                  `json:"account_id"`
	ModelProvider     string                  `json:"model_provider"`
	ModelID           string                  `json:"model_id"`
	InstructionText   string                  `json:"instruction_text"`
	MaxRetries        int                     `json:"max_retries"`
	BusyPolicy        string                  `json:"busy_policy"`
	CreatedUnixMs     int64                   `json:"created_unix_ms"`
	UpdatedUnixMs     int64                   `json:"updated_unix_ms"`
	DeletedUnixMs     int64                   `json:"deleted_unix_ms"` // 非 0 表示已逻辑删除以保留脱敏运行历史证据
}

// AutomationEvent 表示写入持久化收件箱的手动、Git 分支或 Webhook 触发事件。
type AutomationEvent struct {
	EventID        string `json:"event_id"`
	ScheduleID     string `json:"schedule_id"`
	Revision       uint64 `json:"revision"`
	Source         string `json:"source"`
	TriggerKey     string `json:"trigger_key"`
	PayloadSummary string `json:"payload_summary"` // 仅保存经白名单过滤的脱敏纯文本参考摘要
	State          string `json:"state"`
	ReceivedUnixMs int64  `json:"received_unix_ms"`
	ConsumedUnixMs int64  `json:"consumed_unix_ms"`
	ExpiresUnixMs  int64  `json:"expires_unix_ms"`
}

// AutomationRun 表示自动化计划的一次具体触发运行记录。
type AutomationRun struct {
	RunID            string `json:"run_id"`
	ScheduleID       string `json:"schedule_id"`
	ScheduleRevision uint64 `json:"schedule_revision"`
	Source           string `json:"source"`
	TriggerKey       string `json:"trigger_key"`
	PayloadSummary   string `json:"payload_summary"`
	ScheduledUnixMs  int64  `json:"scheduled_unix_ms"`
	TriggeredUnixMs  int64  `json:"triggered_unix_ms"`
	State            string `json:"state"`
	ReasonCode       string `json:"reason_code"`
	ReasonMessage    string `json:"reason_message"`
	SessionID        string `json:"session_id"`
	TurnID           string `json:"turn_id"`
	AttemptNo        int    `json:"attempt_no"`
	MaxRetries       int    `json:"max_retries"`
	RetryUnixMs      int64  `json:"retry_unix_ms"`
	StartedUnixMs    int64  `json:"started_unix_ms"`
	FinishedUnixMs   int64  `json:"finished_unix_ms"`
}

// AutomationAttempt 记录一次 AutomationRun 中某次具体尝试的命令回执与结果。
type AutomationAttempt struct {
	RunID          string `json:"run_id"`
	AttemptNo      int    `json:"attempt_no"`
	ClientCmdID    string `json:"client_cmd_id"`
	TurnID         string `json:"turn_id"`
	State          string `json:"state"`
	ReasonCode     string `json:"reason_code"`
	ReasonMessage  string `json:"reason_message"`
	StartedUnixMs  int64  `json:"started_unix_ms"`
	FinishedUnixMs int64  `json:"finished_unix_ms"`
}

// AutomationFire 是调度器激活业务组件时通过 WithPayload 投递的只读运行载荷。
type AutomationFire struct {
	ScheduleID  string
	RunID       string
	AttemptNo   int
	Revision    uint64
	Source      string
	TriggerKey  string
	ScheduledAt time.Time
	TriggeredAt time.Time
}

// AutomationScheduleFilter 描述计划列表查询过滤条件。
type AutomationScheduleFilter struct {
	ProjectID      string
	TriggerKind    string
	IncludeDeleted bool
}

// AutomationRunFilter 描述运行记录分页过滤条件。
type AutomationRunFilter struct {
	ScheduleID string
	Limit      int
	Cursor     string
}

// AutomationSchedulePreview 描述时间规则预览计算结果。
type AutomationSchedulePreview struct {
	Valid           bool
	ErrorMessage    string
	UpcomingUnixMs  []int64
	TimezoneOffsets []string
}

// AutomationRunOrigin 标记某个会话或回合由自动化触发生成，供 MCP 防自触发循环与权限硬拦截使用。
type AutomationRunOrigin struct {
	ScheduleID string
	RunID      string
	AttemptNo  int
}

// ==============================
// 自动化存储仓储与业务服务契约接口
// ==============================

// AutomationRepository 抽象 SQLite 持久化自动化计划、收件箱事件、运行与尝试记录的事务性访问。
type AutomationRepository interface {
	ListAutomationSchedules(ctx context.Context, filter AutomationScheduleFilter) ([]AutomationSchedule, error)
	ListSessionLinkedAutomationSchedules(ctx context.Context, sessionID string) ([]AutomationSchedule, error)
	GetAutomationSchedule(ctx context.Context, scheduleID string, includeDeleted bool) (*AutomationSchedule, error)
	CreateAutomationSchedule(ctx context.Context, sched AutomationSchedule) (*AutomationSchedule, error)
	UpdateAutomationSchedule(ctx context.Context, sched AutomationSchedule, expectedRevision uint64) (*AutomationSchedule, error)
	DeleteAutomationSchedule(ctx context.Context, scheduleID string, expectedRevision uint64, deletedAtUnixMs int64) error
	UpdateAutomationGitBaseline(ctx context.Context, scheduleID string, expectedRevision uint64, branch string, newOID string, event *AutomationEvent) (bool, error)

	EnqueueAutomationEvent(ctx context.Context, evt AutomationEvent) (*AutomationEvent, bool, error)
	CountPendingAutomationEvents(ctx context.Context, scheduleID string) (int, error)

	ListAutomationRuns(ctx context.Context, filter AutomationRunFilter) ([]AutomationRun, string, error)
	GetAutomationRun(ctx context.Context, runID string) (*AutomationRun, []AutomationAttempt, error)
	GetLatestAutomationRunBySchedule(ctx context.Context, scheduleID string) (*AutomationRun, error)
	FindAutomationRunByTriggerKey(ctx context.Context, scheduleID, source, triggerKey string) (*AutomationRun, error)
	ListInFlightAutomationRuns(ctx context.Context) ([]AutomationRun, error)
	CountActiveAutomationRuns(ctx context.Context) (int, error)

	// ClaimDueAutomationWork 在单个写事务内按公平配额认领到期重试、待消费事件与到期时间计划。
	ClaimDueAutomationWork(
		ctx context.Context,
		now time.Time,
		limit int,
		maxGlobalActive int,
		lateGrace time.Duration,
		nextCalc func(sched AutomationSchedule, after time.Time) (int64, error),
	) ([]AutomationRun, []AutomationRun, error)

	// TransitionAutomationRunDispatching 作为最后可撤销点，校验计划版本/启停并将 claimed/retry_wait 原子切至 dispatching。
	TransitionAutomationRunDispatching(
		ctx context.Context,
		runID string,
		attemptNo int,
		expectedRevision uint64,
		clientCmdID string,
		nowUnixMs int64,
	) (bool, string, error)

	// BindAutomationRunSession 将新建会话与 run_id 建立唯一幂等关联（查询优先，防止崩溃重开第二个会话）。
	BindAutomationRunSession(ctx context.Context, runID, sessionID string) error
	GetAutomationRunSessionID(ctx context.Context, runID string) (string, error)
	IsAutomationOriginatedSession(ctx context.Context, sessionID string) (bool, error)

	MarkAutomationRunSubmitted(ctx context.Context, runID string, attemptNo int, sessionID, turnID string, nowUnixMs int64) error
	MarkAutomationRunRetryWait(ctx context.Context, runID string, attemptNo int, reasonCode, reasonMsg string, retryUnixMs int64, nowUnixMs int64) error
	MarkAutomationRunTerminal(ctx context.Context, runID string, attemptNo int, state, reasonCode, reasonMsg string, nowUnixMs int64) (bool, error)
	MarkAutomationRunUnknown(ctx context.Context, runID string, attemptNo int, reasonCode, reasonMsg string, nowUnixMs int64) error
	RecordAutomationComponentResult(ctx context.Context, runID string, attemptNo int, state, reasonCode, reasonMsg string, nowUnixMs int64) error

	FindAutomationRunBySessionTurn(ctx context.Context, sessionID, turnID string) (*AutomationRun, error)
}

// AutomationService 定义供 gRPC 传输层与 verdor-mcp-bridge 聊天工具共用的自动化业务服务接口。
type AutomationService interface {
	ListAutomations(ctx context.Context, req *corev1.ListAutomationsRequest) (*corev1.ListAutomationsResponse, error)
	GetAutomation(ctx context.Context, req *corev1.GetAutomationRequest) (*corev1.GetAutomationResponse, error)
	CreateAutomation(ctx context.Context, req *corev1.CreateAutomationRequest) (*corev1.CreateAutomationResponse, error)
	UpdateAutomation(ctx context.Context, req *corev1.UpdateAutomationRequest) (*corev1.UpdateAutomationResponse, error)
	DeleteAutomation(ctx context.Context, req *corev1.DeleteAutomationRequest) (*corev1.DeleteAutomationResponse, error)
	PreviewAutomationSchedule(ctx context.Context, req *corev1.PreviewAutomationScheduleRequest) (*corev1.PreviewAutomationScheduleResponse, error)
	RunAutomation(ctx context.Context, req *corev1.RunAutomationRequest) (*corev1.RunAutomationResponse, error)
	ListAutomationRuns(ctx context.Context, req *corev1.ListAutomationRunsRequest) (*corev1.ListAutomationRunsResponse, error)
	GetAutomationRun(ctx context.Context, req *corev1.GetAutomationRunRequest) (*corev1.GetAutomationRunResponse, error)
	RotateAutomationWebhookSecret(ctx context.Context, req *corev1.RotateAutomationWebhookSecretRequest) (*corev1.RotateAutomationWebhookSecretResponse, error)
}

// AutomationSessionTurnObserver 供 SessionActor 在回合进入终态或触发审批时反向驱动自动化运行状态落定。
type AutomationSessionTurnObserver interface {
	OnSessionTurnSettled(ctx context.Context, sessionID, turnID string, status corev1.TurnStatus, errMsg string)
}

type automationCreatorSessionIDKey struct{}

// WithAutomationCreatorSessionID 将发起创建自动化计划的聊天会话 ID 绑定到上下文，
// 供 AutomationService.CreateAutomation 持久化写入 schedules.created_by_session_id（design/0081）。
func WithAutomationCreatorSessionID(ctx context.Context, sessionID string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return ctx
	}
	return context.WithValue(ctx, automationCreatorSessionIDKey{}, sid)
}

// AutomationCreatorSessionIDFromContext 从上下文提取发起创建自动化计划的聊天会话 ID；未绑定时返回空串。
func AutomationCreatorSessionIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	v, _ := ctx.Value(automationCreatorSessionIDKey{}).(string)
	return strings.TrimSpace(v)
}
