package contracts

import (
	"context"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"google.golang.org/protobuf/proto"
)

// CanonicalEventKind 枚举所有 [HarnessSession] 驱动统一发出的规范化流式事件类型。
type CanonicalEventKind string

// 所有受管执行引擎共同遵循的规范化事件类型词汇表。
const (
	CanonicalEventTextDelta         CanonicalEventKind = "text_delta"          // 助手文本增量输出事件。
	CanonicalEventThinkingDelta     CanonicalEventKind = "thinking_delta"      // 助手思考链增量输出事件。
	CanonicalEventToolCallStarted   CanonicalEventKind = "tool_call_started"   // 工具调用开始执行事件。
	CanonicalEventToolCallDelta     CanonicalEventKind = "tool_call_delta"     // 工具调用流式输出增量事件。
	CanonicalEventToolCallCompleted CanonicalEventKind = "tool_call_completed" // 工具调用执行完成事件。
	CanonicalEventApprovalRequested CanonicalEventKind = "approval_requested"  // 工具调用请求人工审批事件。
	CanonicalEventUsageUpdated      CanonicalEventKind = "usage_updated"       // 模型 Token 与费用统计增量更新事件。
	CanonicalEventTurnSettled          CanonicalEventKind = "turn_settled"           // 当前回合结束结算（成功、中断或失败）事件。
	CanonicalEventSystemNotice         CanonicalEventKind = "system_notice"          // 来自执行引擎的系统级提示或警告通知事件。
	CanonicalEventConfigOptionsUpdated CanonicalEventKind = "config_options_updated" // 会话动态配置项列表（如 model、thought_level、mode）更新事件。
)

// OpenSessionOptions 在打开具体执行引擎会话时传递会话作用域参数与插件工具依赖。
type OpenSessionOptions struct {
	SessionID              string              // 守护进程内部受管会话 ID
	ProjectID              string              // 关联的虚拟项目 ID（存量单仓会话为空）
	WorkspaceRoot          string              // 规范化后的工作区根目录绝对路径
	EffectiveCWD           string              // 执行引擎工作目录绝对路径（虚拟项目下固定为 p/<hash>/）
	HarnessKind            corev1.HarnessKind  // 请求开启的目标执行引擎类型
	ExternalSessionID      string              // 可选的外部引擎历史会话 ID，用于会话恢复续接
	ModelProvider          string              // 会话指定的模型提供商 ID
	ModelID                string              // 会话指定的模型 ID
	Instruction            InstructionSnapshot // 会话冻结的全局指令快照
	RegisteredReposSummary string              // 注入会话系统提示词的轻量已登记项目库摘要（不含未挂载仓文件内容）
	SandboxAllowedPaths    []string            // 外部驱动与 OS 沙盒放行的路径白名单（含活跃挂载目标路径与去重 GitCommonDir）
	HarnessOptions         map[string]string   // 来自配置与请求合并后的引擎特定扩展选项
	PluginTools            []PluginToolSpec    // 当前工作区下对 AI 暴露的已授权插件工具清单
	PluginRuntime          PluginToolRuntime   // 用于执行插件工具回调的运行时接口（未启用或无插件时可为 nil）
	IsolationMode          string              // 外部引擎隔离模式（"verdor_managed" 默认或 "passthrough"）
	MCPBridge              *MCPBridgeSpec      // 会话作用域 verdor-mcp-bridge 聚合网关连接规格（未启用时可为 nil）
}

// TurnInput 表示向 [HarnessSession] 提交的单轮用户输入。
type TurnInput struct {
	TurnID        string   // 守护进程分配的当前回合 ID
	Prompt        string   // 用户输入文本提示词
	Mentions      []string // 解析并随回合附带的工作区文件引用路径列表
	ModelProvider string   // 可选的本回合临时覆盖模型提供商 ID
	ModelID       string   // 可选的本回合临时覆盖模型 ID
}

// TurnHandle 标识在 [HarnessSession] 内成功受理并启动的一个执行回合。
type TurnHandle struct {
	TurnID            string // 实际启动的回合 ID
	ExternalSessionID string // 外部执行引擎关联或新生成的会话 ID
}

// ApprovalDecision 承载用户对待审批工具调用的裁决结果。
type ApprovalDecision struct {
	Kind             corev1.ApprovalDecisionKind // 裁决动作枚举（允许、拒绝等）
	UpdatedInputJSON string                      // 允许且支持改写参数时替换的新工具输入 JSON
	Reason           string                      // 用户附带的裁决说明或拒绝原因
}

// CanonicalEvent 是所有 [HarnessSession] 驱动发出的统一规范事件载荷，
// 由 SessionActor 负责投影并持久化为 [corev1.SessionServerFrame]。
type CanonicalEvent struct {
	Kind              CanonicalEventKind // 规范化事件类型标识
	TurnID            string             // 关联回合 ID
	ItemID            string             // 消息或内容块条目 ID
	TextDelta         string             // 文本增量片段（用于 text_delta）
	ThinkingDelta     string             // 思考链增量片段（用于 thinking_delta）
	ToolCallID        string             // 工具调用唯一标识
	ToolName          string             // 工具名称
	InputJSON         string             // 工具调用输入参数 JSON
	OutputDelta       string             // 工具流式输出增量文本
	Output            string             // 工具执行结束时的完整输出文本
	IsStderr          bool               // 标识当前工具流式增量是否来自标准错误输出
	IsError           bool               // 标识工具调用是否以失败告终
	DurationMs        int64              // 工具调用执行耗时（毫秒）
	ApprovalID        string             // 触发审批时的审批记录 ID
	ApprovalReason    string             // 触发人工审批的原因说明
	SupportsRewrite   bool               // 标识审批裁决是否支持改写工具参数
	Usage             *UsageTotals       // 本次增量上报的 Token 与费用统计
	TurnStatus        corev1.TurnStatus  // 回合结算后的最终状态
	ErrorMessage      string             // 回合失败或系统异常时的错误消息
	UndoCount         uint32             // 当前可回退检查点数量
	NoticeLevel       string             // 系统通知等级（如 info、warn、error）
	NoticeCode        string             // 系统通知机器可读代码
	NoticeMessage     string             // 系统通知面向用户展示的消息内容
	ExternalSessionID string                        // 外部执行引擎更新或回传的会话 ID
	ConfigOptions     []*corev1.SessionConfigOption // 更新后的全量动态配置项列表（用于 config_options_updated）
	TimestampUnixMs   int64                         // 事件产生时的 Unix 毫秒时间戳
}

// HarnessSession 表示绑定到单个 SessionActor 的活跃执行引擎会话实例。
type HarnessSession interface {
	// Kind 返回当前会话实例所属的执行引擎类型。
	Kind() corev1.HarnessKind

	// Capabilities 返回当前执行引擎声明的静态与运行时能力集。
	Capabilities() *corev1.HarnessCapabilities

	// ExternalSessionID 返回当前外部引擎会话 ID；尚未分配时返回空字符串。
	ExternalSessionID() string

	// StartTurn 在当前引擎会话内启动一个新的交互回合。
	StartTurn(ctx context.Context, input TurnInput) (TurnHandle, error)

	// Steer 向运行中的回合发送即时引导指令；不支持实时引导的驱动应返回 [ErrUnsupported]。
	Steer(ctx context.Context, text string) error

	// FollowUp 在当前回合队列追加后续提示指令；不支持追问队列的驱动应返回 [ErrUnsupported]。
	FollowUp(ctx context.Context, text string) error

	// Interrupt 中断指定 turnID 的运行中回合，并传递可选中断原因。
	Interrupt(ctx context.Context, turnID string, reason string) error

	// ResolveApproval 向执行引擎回传用户对指定 approvalID 的人工审批裁决结果。
	ResolveApproval(ctx context.Context, approvalID string, decision ApprovalDecision) error

	// Events 返回驱动异步产生的只读规范事件流通道，在会话关闭后由驱动负责收敛关闭。
	Events() <-chan CanonicalEvent

	// Close 终止底层引擎会话进程或连接并释放相关资源。
	Close(ctx context.Context) error
}

// HarnessProvider 负责探测宿主环境可用的执行引擎并按需创建 [HarnessSession] 实例。
type HarnessProvider interface {
	// ListHarnesses 探测已注册执行引擎的可用性与能力信息；forceProbe 为 true 时忽略缓存重新探测。
	ListHarnesses(ctx context.Context, forceProbe bool) ([]*corev1.HarnessInfo, error)

	// OpenSession 按指定 opts 精确开启对应类型的 [HarnessSession]；引擎不可用或已禁用时直接失败而不静默降级。
	OpenSession(ctx context.Context, opts OpenSessionOptions) (HarnessSession, error)
}

// ConfigOptionsSession 为支持运行时动态配置项（如 ACP 的 `model`、`thought_level`、`mode` 等）的
// [HarnessSession] 提供可选扩展接口，避免破坏不支持该协议的存量驱动实现。
type ConfigOptionsSession interface {
	// ConfigOptions 返回当前会话已水合的动态配置项深拷贝列表。
	ConfigOptions() []*corev1.SessionConfigOption

	// SetConfigOption 请求底层执行引擎热切换指定配置项，并返回更新后的全量配置项列表。
	SetConfigOption(ctx context.Context, optionID, value string, boolVal, isBool bool) ([]*corev1.SessionConfigOption, error)
}

// CloneSessionConfigOptions 返回配置项切片及其元素的深拷贝，避免跨协程共享可变 Protobuf 指针。
func CloneSessionConfigOptions(opts []*corev1.SessionConfigOption) []*corev1.SessionConfigOption {
	if len(opts) == 0 {
		return nil
	}
	out := make([]*corev1.SessionConfigOption, 0, len(opts))
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		out = append(out, proto.Clone(opt).(*corev1.SessionConfigOption))
	}
	return out
}
