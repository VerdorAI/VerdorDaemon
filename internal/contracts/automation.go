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

// 自动化冻结默认策略参数（design/0065）。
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
	SecretConfigured    bool   `json:"secret_configured"`                // 是否已配置有效 HMAC 密钥
	SecretHint          string `json:"secret_hint,omitempty"`            // 脱敏后的密钥掩码提示
	SecretHash          string `json:"secret_hash,omitempty"`            // 用于完整性核验的密钥哈希摘要
	SecretKeyRef        string `json:"secret_key_ref,omitempty"`         // 指向 auth.json 中真实密钥槽位的引用键
	SecretRotatedUnixMs int64  `json:"secret_rotated_unix_ms,omitempty"` // 最近一次密钥轮换的 Unix 毫秒时间戳
}

// AutomationTriggerConfig 是 schedules.trigger_config_json 的结构化载荷。
type AutomationTriggerConfig struct {
	Time    *AutomationTimeRule       `json:"time,omitempty"`    // 定时计划规则载荷（trigger_kind=="time" 时非空）
	Git     *AutomationGitTrigger     `json:"git,omitempty"`     // Git 分支推进触发载荷（trigger_kind=="git" 时非空）
	Webhook *AutomationWebhookTrigger `json:"webhook,omitempty"` // Webhook 触发元数据载荷（trigger_kind=="webhook" 时非空）
}

// AutomationSchedule 表示一条持久化保存的自动化计划定义。
type AutomationSchedule struct {
	ScheduleID         string                  `json:"schedule_id"`                     // 计划全局唯一标识
	Revision           uint64                  `json:"revision"`                        // 乐观锁递增版本号
	Enabled            bool                    `json:"enabled"`                         // 计划当前是否启用
	Title              string                  `json:"title"`                           // 面向用户的计划标题
	TriggerKind        string                  `json:"trigger_kind"`                    // 触发来源类型（time/manual/git/webhook）
	TriggerConfig      AutomationTriggerConfig `json:"trigger_config"`                  // 结构化触发配置载荷
	RuleExpr           string                  `json:"rule_expr"`                       // 规范化后的触发规则表达式摘要
	Timezone           string                  `json:"timezone"`                        // 定时计算使用的 IANA 时区名称
	AnchorUnixMs       int64                   `json:"anchor_unix_ms"`                  // 固定周期计算的基准锚点 Unix 毫秒时间
	NextUnixMs         int64                   `json:"next_unix_ms"`                    // 0 表示无下次时间触发（手动/事件/一次性已完成）
	SessionMode        string                  `json:"session_mode"`                    // 会话投递模式（new_session/existing_session）
	TargetSessionID    string                  `json:"target_session_id"`               // existing_session 模式下的目标顶层会话 ID
	CreatedBySessionID string                  `json:"created_by_session_id,omitempty"` // 由聊天工具创建时关联的来源会话 ID（design/0081）
	ProjectID          string                  `json:"project_id"`                      // 关联虚拟项目 ID（可选）
	WorkspaceRoot      string                  `json:"workspace_root"`                  // 目标工作区根路径
	HarnessKind        corev1.HarnessKind      `json:"harness_kind"`                    // 执行所用的引擎大类
	ProviderID         string                  `json:"provider_id"`                     // 执行所用的规范化 Provider ID
	AccountID          string                  `json:"account_id"`                      // 可选多账号标识
	ModelProvider      string                  `json:"model_provider"`                  // 目标模型供应商标识
	ModelID            string                  `json:"model_id"`                        // 目标模型 ID
	InstructionText    string                  `json:"instruction_text"`                // 每次触发投递给智能体的指令正文
	MaxRetries         int                     `json:"max_retries"`                     // 单次运行允许的最大额外重试次数
	BusyPolicy         string                  `json:"busy_policy"`                     // 目标会话忙碌时的处置策略（默认 skip）
	CreatedUnixMs      int64                   `json:"created_unix_ms"`                 // 创建时间的 Unix 毫秒时间戳
	UpdatedUnixMs      int64                   `json:"updated_unix_ms"`                 // 最近更新时间的 Unix 毫秒时间戳
	DeletedUnixMs      int64                   `json:"deleted_unix_ms"`                 // 非 0 表示已逻辑删除以保留脱敏运行历史证据
}

// AutomationEvent 表示写入持久化收件箱的手动、Git 分支或 Webhook 触发事件。
type AutomationEvent struct {
	EventID        string `json:"event_id"`         // 收件箱事件唯一标识
	ScheduleID     string `json:"schedule_id"`      // 所属自动化计划 ID
	Revision       uint64 `json:"revision"`         // 入队时的计划版本号
	Source         string `json:"source"`           // 触发来源（manual/git/webhook）
	TriggerKey     string `json:"trigger_key"`      // 幂等去重触发键
	PayloadSummary string `json:"payload_summary"`  // 仅保存经白名单过滤的脱敏纯文本参考摘要
	State          string `json:"state"`            // 收件箱状态（pending/consumed/expired/superseded）
	ReceivedUnixMs int64  `json:"received_unix_ms"` // 事件接收时间的 Unix 毫秒时间戳
	ConsumedUnixMs int64  `json:"consumed_unix_ms"` // 被调度器认领消费的 Unix 毫秒时间戳
	ExpiresUnixMs  int64  `json:"expires_unix_ms"`  // 事件过期作废的 Unix 毫秒时间戳
}

// AutomationRun 表示自动化计划的一次具体触发运行记录。
type AutomationRun struct {
	RunID            string `json:"run_id"`            // 运行实例全局唯一标识
	ScheduleID       string `json:"schedule_id"`       // 所属计划 ID
	ScheduleRevision uint64 `json:"schedule_revision"` // 触发时锁定的计划版本号
	Source           string `json:"source"`            // 实际触发来源
	TriggerKey       string `json:"trigger_key"`       // 幂等触发键
	PayloadSummary   string `json:"payload_summary"`   // 脱敏后的触发上下文摘要
	ScheduledUnixMs  int64  `json:"scheduled_unix_ms"` // 计划预定触发的 Unix 毫秒时间戳
	TriggeredUnixMs  int64  `json:"triggered_unix_ms"` // 实际认领触发的 Unix 毫秒时间戳
	State            string `json:"state"`             // 运行当前状态（占用态或终态）
	ReasonCode       string `json:"reason_code"`       // 失败、跳过、取消或未知态的结构化原因码
	ReasonMessage    string `json:"reason_message"`    // 面向用户的脱敏状态原因说明
	SessionID        string `json:"session_id"`        // 关联承载执行的顶层会话 ID
	TurnID           string `json:"turn_id"`           // 关联提交的对话回合 ID
	AttemptNo        int    `json:"attempt_no"`        // 当前尝试序号（从 1 开始）
	MaxRetries       int    `json:"max_retries"`       // 本次运行允许的最大额外重试次数
	RetryUnixMs      int64  `json:"retry_unix_ms"`     // retry_wait 态下预定下次重试的 Unix 毫秒时间戳
	StartedUnixMs    int64  `json:"started_unix_ms"`   // 开始执行的 Unix 毫秒时间戳
	FinishedUnixMs   int64  `json:"finished_unix_ms"`  // 进入终态的 Unix 毫秒时间戳
}

// AutomationAttempt 记录一次 AutomationRun 中某次具体尝试的命令回执与结果。
type AutomationAttempt struct {
	RunID          string `json:"run_id"`           // 所属运行记录 ID
	AttemptNo      int    `json:"attempt_no"`       // 尝试序号（从 1 递增）
	ClientCmdID    string `json:"client_cmd_id"`    // 提交给 SessionActor 的幂等命令 ID
	TurnID         string `json:"turn_id"`          // 获受理后绑定的回合 ID
	State          string `json:"state"`            // 本次尝试状态
	ReasonCode     string `json:"reason_code"`      // 失败或中止原因码
	ReasonMessage  string `json:"reason_message"`   // 脱敏原因描述
	StartedUnixMs  int64  `json:"started_unix_ms"`  // 本次尝试开始时间
	FinishedUnixMs int64  `json:"finished_unix_ms"` // 本次尝试结束时间
}

// AutomationFire 是调度器激活业务组件时通过 WithPayload 投递的只读运行载荷。
type AutomationFire struct {
	ScheduleID  string    // 触发的自动化计划 ID
	RunID       string    // 对应运行记录 ID
	AttemptNo   int       // 本次激活对应的尝试序号
	Revision    uint64    // 认领时锁定的计划版本号
	Source      string    // 触发来源标识
	TriggerKey  string    // 幂等触发键
	ScheduledAt time.Time // 理论计划触发时间
	TriggeredAt time.Time // 调度器实际认领时间
}

// AutomationScheduleFilter 描述计划列表查询过滤条件。
type AutomationScheduleFilter struct {
	ProjectID      string // 按所属项目 ID 过滤（空表示不限）
	TriggerKind    string // 按触发来源类型过滤（空表示全部）
	IncludeDeleted bool   // 是否包含已逻辑删除的计划
}

// AutomationRunFilter 描述运行记录分页过滤条件。
type AutomationRunFilter struct {
	ScheduleID string // 按计划 ID 过滤（空表示查询节点全部运行记录）
	Limit      int    // 单页最大返回条数
	Cursor     string // 不透明分页游标
}

// AutomationSchedulePreview 描述时间规则预览计算结果。
type AutomationSchedulePreview struct {
	Valid           bool     // 规则表达式与时区是否合法
	ErrorMessage    string   // 校验失败时的可读错误说明
	UpcomingUnixMs  []int64  // 未来若干次预定触发的 UTC 毫秒时间戳列表
	TimezoneOffsets []string // 每次触发对应的时区偏移量文本（用于反映夏令时切换）
}

// AutomationRunOrigin 标记某个会话或回合由自动化触发生成，供 MCP 防自触发循环与权限硬拦截使用。
type AutomationRunOrigin struct {
	ScheduleID string // 来源计划 ID
	RunID      string // 来源运行记录 ID
	AttemptNo  int    // 来源尝试序号
}

// ==============================
// 自动化存储仓储与业务服务契约接口
// ==============================

// AutomationRepository 抽象 SQLite 持久化自动化计划、收件箱事件、运行与尝试记录的事务性访问。
type AutomationRepository interface {
	// ListAutomationSchedules 按条件列出自动化计划定义列表。
	ListAutomationSchedules(ctx context.Context, filter AutomationScheduleFilter) ([]AutomationSchedule, error)
	// ListSessionLinkedAutomationSchedules 列出目标或创建来源关联到指定 sessionID 的自动化计划（design/0081）。
	ListSessionLinkedAutomationSchedules(ctx context.Context, sessionID string) ([]AutomationSchedule, error)
	// GetAutomationSchedule 按 scheduleID 读取单个自动化计划。
	GetAutomationSchedule(ctx context.Context, scheduleID string, includeDeleted bool) (*AutomationSchedule, error)
	// CreateAutomationSchedule 持久化新建一条自动化计划定义。
	CreateAutomationSchedule(ctx context.Context, sched AutomationSchedule) (*AutomationSchedule, error)
	// UpdateAutomationSchedule 校验乐观锁版本号后更新计划定义并作废旧版待消费事件。
	UpdateAutomationSchedule(ctx context.Context, sched AutomationSchedule, expectedRevision uint64) (*AutomationSchedule, error)
	// DeleteAutomationSchedule 校验乐观锁版本号后逻辑删除计划以保留运行审计证据。
	DeleteAutomationSchedule(ctx context.Context, scheduleID string, expectedRevision uint64, deletedAtUnixMs int64) error
	// UpdateAutomationGitBaseline 推进 Git 分支基线 OID 并可选在同事务内入队触发事件。
	UpdateAutomationGitBaseline(ctx context.Context, scheduleID string, expectedRevision uint64, branch string, newOID string, event *AutomationEvent) (bool, error)

	// EnqueueAutomationEvent 按 trigger_key 幂等入队触发事件，返回落盘事件及是否为首次新建。
	EnqueueAutomationEvent(ctx context.Context, evt AutomationEvent) (*AutomationEvent, bool, error)
	// CountPendingAutomationEvents 统计指定计划下尚未消费的待处理事件数量。
	CountPendingAutomationEvents(ctx context.Context, scheduleID string) (int, error)

	// ListAutomationRuns 分页列出自动化运行历史记录并返回下一页游标。
	ListAutomationRuns(ctx context.Context, filter AutomationRunFilter) ([]AutomationRun, string, error)
	// GetAutomationRun 读取指定运行记录及其全部尝试明细列表。
	GetAutomationRun(ctx context.Context, runID string) (*AutomationRun, []AutomationAttempt, error)
	// GetLatestAutomationRunBySchedule 返回指定计划最近一次运行记录；无记录时返回 nil, nil。
	GetLatestAutomationRunBySchedule(ctx context.Context, scheduleID string) (*AutomationRun, error)
	// FindAutomationRunByTriggerKey 按 (scheduleID, source, triggerKey) 幂等查找已有运行记录。
	FindAutomationRunByTriggerKey(ctx context.Context, scheduleID, source, triggerKey string) (*AutomationRun, error)
	// ListInFlightAutomationRuns 列出全部处于非终态占用状态的运行记录（供启动对账恢复）。
	ListInFlightAutomationRuns(ctx context.Context) ([]AutomationRun, error)
	// CountActiveAutomationRuns 统计当前节点全局占用的活跃自动化运行总数。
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
	// GetAutomationRunSessionID 查询与指定 runID 绑定的会话 ID；未绑定时返回空串。
	GetAutomationRunSessionID(ctx context.Context, runID string) (string, error)
	// IsAutomationOriginatedSession 判断指定会话是否由自动化触发创建（用于 MCP 自触发防环）。
	IsAutomationOriginatedSession(ctx context.Context, sessionID string) (bool, error)

	// MarkAutomationRunSubmitted 记录目标回合已获命令受理并进入 running 状态。
	MarkAutomationRunSubmitted(ctx context.Context, runID string, attemptNo int, sessionID, turnID string, nowUnixMs int64) error
	// MarkAutomationRunRetryWait 将当前尝试标记失败并将运行记录转入带退避时间的 retry_wait 状态。
	MarkAutomationRunRetryWait(ctx context.Context, runID string, attemptNo int, reasonCode, reasonMsg string, retryUnixMs int64, nowUnixMs int64) error
	// MarkAutomationRunTerminal 将运行记录原子推进至指定终态并返回是否实际发生状态迁移。
	MarkAutomationRunTerminal(ctx context.Context, runID string, attemptNo int, state, reasonCode, reasonMsg string, nowUnixMs int64) (bool, error)
	// MarkAutomationRunUnknown 在边界结果不明时将运行标记为 unknown 锁位待人工核对。
	MarkAutomationRunUnknown(ctx context.Context, runID string, attemptNo int, reasonCode, reasonMsg string, nowUnixMs int64) error
	// RecordAutomationComponentResult 记录外发执行组件返回的阶段性或终态结果摘要。
	RecordAutomationComponentResult(ctx context.Context, runID string, attemptNo int, state, reasonCode, reasonMsg string, nowUnixMs int64) error

	// FindAutomationRunBySessionTurn 按 (sessionID, turnID) 反查正在等待该回合结算的自动化运行记录。
	FindAutomationRunBySessionTurn(ctx context.Context, sessionID, turnID string) (*AutomationRun, error)
}

// AutomationService 定义供 gRPC 传输层与 verdor-mcp-bridge 聊天工具共用的自动化业务服务接口。
type AutomationService interface {
	// ListAutomations 列出当前节点上符合条件的自动化计划摘要。
	ListAutomations(ctx context.Context, req *corev1.ListAutomationsRequest) (*corev1.ListAutomationsResponse, error)
	// GetAutomation 查询单个自动化计划的完整定义与最近状态。
	GetAutomation(ctx context.Context, req *corev1.GetAutomationRequest) (*corev1.GetAutomationResponse, error)
	// CreateAutomation 校验并新建一条自动化计划定义。
	CreateAutomation(ctx context.Context, req *corev1.CreateAutomationRequest) (*corev1.CreateAutomationResponse, error)
	// UpdateAutomation 校验乐观锁版本并更新自动化计划配置。
	UpdateAutomation(ctx context.Context, req *corev1.UpdateAutomationRequest) (*corev1.UpdateAutomationResponse, error)
	// DeleteAutomation 校验乐观锁版本并逻辑删除自动化计划。
	DeleteAutomation(ctx context.Context, req *corev1.DeleteAutomationRequest) (*corev1.DeleteAutomationResponse, error)
	// PreviewAutomationSchedule 校验定时规则并预览未来若干次预定触发时间点。
	PreviewAutomationSchedule(ctx context.Context, req *corev1.PreviewAutomationScheduleRequest) (*corev1.PreviewAutomationScheduleResponse, error)
	// RunAutomation 手动触发一次自动化计划执行并入队运行。
	RunAutomation(ctx context.Context, req *corev1.RunAutomationRequest) (*corev1.RunAutomationResponse, error)
	// ListAutomationRuns 分页列出指定计划或全节点的运行历史记录。
	ListAutomationRuns(ctx context.Context, req *corev1.ListAutomationRunsRequest) (*corev1.ListAutomationRunsResponse, error)
	// GetAutomationRun 读取单次自动化运行记录与各次尝试详情。
	GetAutomationRun(ctx context.Context, req *corev1.GetAutomationRunRequest) (*corev1.GetAutomationRunResponse, error)
	// RotateAutomationWebhookSecret 轮换指定 Webhook 计划的 HMAC 签名密钥并仅返回一次新密钥明文。
	RotateAutomationWebhookSecret(ctx context.Context, req *corev1.RotateAutomationWebhookSecretRequest) (*corev1.RotateAutomationWebhookSecretResponse, error)
}

// AutomationSessionTurnObserver 供 SessionActor 在回合进入终态或触发审批时反向驱动自动化运行状态落定。
type AutomationSessionTurnObserver interface {
	// OnSessionTurnSettled 在对话回合到达终态时通知自动化运行时推进对应运行记录状态。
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
