package contracts

import (
	"context"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// ==============================
// 后台异步任务、只读终端代管与历史日志反转契约（design/0081）
// ==============================

// LogTextSanitizer 对写入任务日志与事件摘要的文本执行虚拟路径还原与敏感令牌脱敏。
// 由 internal/app 装配并注入 internal/background，避免 internal/background 反向依赖 internal/daemon。
type LogTextSanitizer func(sessionID, raw string) string

// ExternalTaskStopper 抽象向活跃会话底层执行引擎发送协议原生单任务直停指令的能力
// （如 Claude Code stream-json `control_request{subtype:"stop_task"}`），
// 由 internal/app 桥接 DaemonCorePool 注入 internal/background，严守分层依赖边界。
type ExternalTaskStopper func(ctx context.Context, sessionID, sourceEngine, externalTaskID string) error

// TaskUserStoppedEvent 封装用户通过前端主动直停单个后台命令后需要同步到会话时间线的原位收敛摘要。
type TaskUserStoppedEvent struct {
	SessionID string                        // 所属会话 ID
	Summary   *corev1.BackgroundTaskSummary // 已标记 status_reason="stopped_by_user" 的终态任务摘要
}

// TaskUserStoppedHook 在用户通过 ControlBackground(KillTask) 主动直停会话级后台任务后触发，
// 供 DaemonCorePool 路由至对应 SessionActor，按 ToolCallId 原位收敛原始时间线段落而不新建失败条目。
type TaskUserStoppedHook func(ctx context.Context, ev TaskUserStoppedEvent)

// ManagedCommandSpec 描述 ACP terminal/create 委托宿主运行的强只读受管命令规格。
type ManagedCommandSpec struct {
	SessionID       string   // 归属会话 ID
	SubagentID      string   // 可选外部子代理 ID
	ToolCallID      string   // 可选关联工具调用 ID
	WorkspaceRoot   string   // 会话主工作区根路径
	CWD             string   // 已通过沙箱交集校验的绝对工作目录
	Command         string   // 待执行命令名或路径
	Args            []string // 命令参数列表
	ExtraEnv        []string // 增量环境变量（KEY=VALUE），合并在安全基础环境之上
	OutputByteLimit int64    // 代理侧输出截断上限（<=0 采用默认值）
	SourceEngine    string   // 来源引擎标识（如 "acp" 或真实逻辑助手标识）
	Title           string   // 任务展示标题；为空时回退为命令摘要
}

// ManagedTerminalRunner 抽象 ACP terminal/* 五项客户端终端代管回调，
// 由 internal/background 实现并经 harness.DriverDeps 反转注入 internal/harness，
// 严守 ARCHITECTURE.md 禁止 internal/harness 直接导入 internal/background 的分层红线。
type ManagedTerminalRunner interface {
	// StartManagedCommand 启动受管强只读命令（can_write_input=false, can_resize_viewport=false, can_stop_directly=true）。
	StartManagedCommand(ctx context.Context, spec ManagedCommandSpec) (terminalID string, err error)

	// ReadManagedOutput 读取面向代理侧的当前捕获输出（按 OutputByteLimit 从头部 UTF-8 安全截断）及退出态。
	ReadManagedOutput(ctx context.Context, sessionID, terminalID string) (output string, truncated bool, exitCode *int32, signal string, err error)

	// WaitManagedExit 阻塞等待目标终端进程退出并返回退出码或终止信号。
	WaitManagedExit(ctx context.Context, sessionID, terminalID string) (exitCode *int32, signal string, err error)

	// KillManagedCommand 强校验 sessionID 归属后终止目标终端进程组。
	KillManagedCommand(ctx context.Context, sessionID, terminalID string) error

	// ReleaseManagedCommand 释放代理侧句柄；若进程仍存活立即级联终止防孤儿，同时保留已归档只读历史日志。
	ReleaseManagedCommand(ctx context.Context, sessionID, terminalID string) error
}

// BackgroundTaskRepository 抽象后台与定时任务元数据及结构化时间线事件的持久化仓储（由 internal/storage 实现）。
type BackgroundTaskRepository interface {
	// UpsertBackgroundTask 幂等写入或更新单条后台/定时任务元数据及关联日志相对路径。
	UpsertBackgroundTask(ctx context.Context, rec *corev1.BackgroundTaskSummary, logRelPath, daemonEpoch string) error

	// GetBackgroundTask 按 taskID 读取任务元数据与日志相对路径；不存在返回 ErrNotFound。
	GetBackgroundTask(ctx context.Context, taskID string) (*corev1.BackgroundTaskSummary, string, error)

	// ListBackgroundTasks 按会话或工作区查询持久化任务列表（倒序受 limit 约束）。
	ListBackgroundTasks(ctx context.Context, sessionID, workspaceRoot string, scope corev1.TaskScope, includeHistorical bool, limit int) ([]*corev1.BackgroundTaskSummary, error)

	// AppendBackgroundTaskEvent 追加一条任务生命周期或定时触发时间线事件，并执行单任务条数封顶。
	AppendBackgroundTaskEvent(ctx context.Context, taskID string, ev *corev1.TaskTimelineEvent) error

	// ListBackgroundTaskEvents 读取指定任务的结构化时间线事件列表（按时间升序受 limit 约束）。
	ListBackgroundTaskEvents(ctx context.Context, taskID string, limit int) ([]*corev1.TaskTimelineEvent, error)

	// DeleteBackgroundTask 删除单条历史任务记录及级联事件，返回待清理的日志相对路径。
	DeleteBackgroundTask(ctx context.Context, taskID string) (logRelPath string, err error)

	// DeleteSessionBackgroundTasks 删除归属 sessionID 的全部会话级后台任务记录，返回待清理日志相对路径集合。
	DeleteSessionBackgroundTasks(ctx context.Context, sessionID string) ([]string, error)

	// ReconcileStaleTasksOnStartup 在获取常驻排他 HostLock 后收敛所有上代 daemonEpoch 遗留活跃任务状态。
	ReconcileStaleTasksOnStartup(ctx context.Context, currentDaemonEpoch string) (int, error)

	// PruneExcessBackgroundTasks 按单会话或单工作区上限滚动淘汰最早终态任务，返回被淘汰任务的日志相对路径列表。
	PruneExcessBackgroundTasks(ctx context.Context, sessionID, workspaceRoot string, maxKeep int) ([]string, error)
}

// SessionAutomationProjector 抽象将当前会话关联的 AutomationService 计划与运行流水只读投影为后台调度任务条目。
type SessionAutomationProjector interface {
	// ListSessionAutomationTasks 返回与指定会话关联（目标会话、发起会话或关联运行会话）的自动化只读任务摘要。
	ListSessionAutomationTasks(ctx context.Context, sessionID string) ([]*corev1.BackgroundTaskSummary, error)

	// GetAutomationTaskHistory 返回指定自动化计划的任务摘要及其历次触发/尝试时间线事件。
	GetAutomationTaskHistory(ctx context.Context, scheduleID string, limit int) (*corev1.BackgroundTaskSummary, []*corev1.TaskTimelineEvent, error)
}

// SessionBackgroundSink 抽象 SessionActor 将外部引擎观测到的后台任务、日志增量与事件落入托管层的接口。
type SessionBackgroundSink interface {
	// RecordObservedTask 记录或更新外部引擎观测到的异步命令/定时任务，返回规范化落盘后的摘要。
	RecordObservedTask(ctx context.Context, task *corev1.BackgroundTaskSummary) (*corev1.BackgroundTaskSummary, error)

	// AppendObservedLog 追加外部任务脱敏字节日志增量（供实时订阅与历史持久化）。
	AppendObservedLog(ctx context.Context, sessionID, taskID string, chunk []byte) error

	// AppendObservedEvent 追加一条外部任务结构化生命周期或定时触发事件。
	AppendObservedEvent(ctx context.Context, taskID string, ev *corev1.TaskTimelineEvent) error

	// ListSessionTasks 返回指定会话的全部受管任务、持久化外部任务及关联自动化投影。
	ListSessionTasks(ctx context.Context, sessionID string, includeHistorical, includeAutomations bool) ([]*corev1.BackgroundTaskSummary, error)

	// ReconcileSessionHarnessClosed 在底层 HarnessSession 休眠、换段或关闭时将残留外部活跃任务收敛为 UNKNOWN。
	ReconcileSessionHarnessClosed(ctx context.Context, sessionID, reason string) ([]*corev1.BackgroundTaskSummary, error)

	// DeleteSessionTasksAndLogs 在会话删除时级联清理该会话的后台任务记录与滚存日志文件。
	DeleteSessionTasksAndLogs(ctx context.Context, sessionID string) error

	// CountLiveExternalTasks 返回指定会话当前存活的外部异步任务、非持久定时及运行中 ACP 终端总数（供防误休眠使用）。
	CountLiveExternalTasks(sessionID string) int
}
