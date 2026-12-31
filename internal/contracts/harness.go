package contracts

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"google.golang.org/protobuf/proto"
)

// CanonicalEventKind 枚举所有 [HarnessSession] 驱动统一发出的规范化流式事件类型。
type CanonicalEventKind string

// 所有受管执行引擎共同遵循的规范化事件类型词汇表。
const (
	CanonicalEventTextDelta                CanonicalEventKind = "text_delta"                 // 助手文本增量输出事件。
	CanonicalEventThinkingDelta            CanonicalEventKind = "thinking_delta"             // 助手思考链增量输出事件。
	CanonicalEventToolCallStarted          CanonicalEventKind = "tool_call_started"          // 工具调用开始执行事件。
	CanonicalEventToolCallDelta            CanonicalEventKind = "tool_call_delta"            // 工具调用流式输出增量事件。
	CanonicalEventToolCallCompleted        CanonicalEventKind = "tool_call_completed"        // 工具调用执行完成事件。
	CanonicalEventApprovalRequested        CanonicalEventKind = "approval_requested"         // 工具调用请求人工审批事件。
	CanonicalEventUsageUpdated             CanonicalEventKind = "usage_updated"              // 模型 Token 与费用统计增量更新事件。
	CanonicalEventTurnSettled              CanonicalEventKind = "turn_settled"               // 当前回合结束结算（成功、中断或失败）事件。
	CanonicalEventSystemNotice             CanonicalEventKind = "system_notice"              // 来自执行引擎的系统级提示或警告通知事件。
	CanonicalEventConfigOptionsUpdated     CanonicalEventKind = "config_options_updated"     // 会话动态配置项列表（如 model、thought_level、mode）更新事件。
	CanonicalEventQueueUpdated             CanonicalEventKind = "queue_updated"              // 会话待发送队列（steer / follow_up）变更同步事件。
	CanonicalEventSessionDetached          CanonicalEventKind = "session_detached"           // 内部生命周期事件：底层共享连接或空闲会话已脱离，通知上层安全降级回休眠态（绝不落盘或推给客户端）。
	CanonicalEventSubagentUpdated          CanonicalEventKind = "subagent_updated"           // 外部子代理宣告、状态/元数据/能力补丁更新事件。
	CanonicalEventSubagentMessage          CanonicalEventKind = "subagent_message"           // 父子会话之间的跨会话消息或流式分片事件。
	CanonicalEventCompactionUpdated        CanonicalEventKind = "compaction_updated"         // 结构化上下文压缩状态与摘要更新事件。
	CanonicalEventAvailableCommandsUpdated CanonicalEventKind = "available_commands_updated" // 引擎动态可用斜杠命令列表更新事件。
	CanonicalEventSessionInfoUpdated       CanonicalEventKind = "session_info_updated"       // 引擎推送的会话标题等元数据更新事件。
	CanonicalEventApprovalCanceled         CanonicalEventKind = "approval_canceled"          // 底层代理完成带外征询或取消子代理时触发的审批自动收敛事件。
	CanonicalEventQuotaObserved            CanonicalEventKind = "quota_observed"             // 活跃会话旁路捕获到的上游订阅配额快照（仅更新配额管理器与缓存，不写入消息流）。
	CanonicalEventTurnAccepted             CanonicalEventKind = "turn_accepted"              // 内部生命周期事件：驱动已收到目标对首轮输入的明确接纳回执（不落盘 events 表，供跨渠道接续原子换段）。
	CanonicalEventToolEditProgress         CanonicalEventKind = "tool_edit_progress"         // 纯内存瞬时编辑进度事件：由 SessionActor 经 CallbackService 推送，绝不落盘 SQLite 或占用 WatchSession 序。
	CanonicalEventSteerConsumed            CanonicalEventKind = "steer_consumed"             // 内部生命周期事件：原生支持同轮插入的驱动已于 ReAct 小轮完整结束后、下一次模型调用前实际消费了插入消息（BUG 0147）。
	CanonicalEventBackgroundTaskUpdated    CanonicalEventKind = "background_task_updated"    // 外部引擎观测到的异步后台任务或定时调度摘要更新事件（design/0081）。
	CanonicalEventBackgroundTaskLogChunk   CanonicalEventKind = "background_task_log_chunk"  // 外部引擎观测到的后台任务只读日志增量字节分片事件（design/0081）。
	CanonicalEventBackgroundTaskEvent      CanonicalEventKind = "background_task_event"      // 外部引擎观测到的后台或定时任务结构化时间线事件（design/0081）。
	CanonicalEventPromptSuggestionUpdated  CanonicalEventKind = "prompt_suggestion_updated"  // 执行引擎原生预测的下一轮建议用户输入更新事件（纯内存瞬时状态，不落盘 SQLite；空串表示清空）。
	CanonicalEventPlanUpdated              CanonicalEventKind = "plan_updated"               // 执行引擎上报的多引擎任务与步骤进度快照更新或移除事件（design/0075）。
)

// PlanEntry 表示规范化后的单条执行计划步骤契约（纯标准库，design/0075）。
type PlanEntry struct {
	ID          string   // 步骤唯一标识（如 Claude taskId 或位置序号）
	Content     string   // 步骤展示正文
	ActiveLabel string   // 可选进行中动名词文案（如 Claude activeForm）
	Description string   // 可选步骤详细说明
	Status      string   // 规范五态："pending" | "in_progress" | "completed" | "skipped" | "failed"
	Priority    string   // 可选优先级："" | "low" | "medium" | "high"
	BlockedBy   []string // 可选前置依赖步骤 ID 列表
	Owner       string   // 可选执行归属标识
}

// PlanSnapshot 表示某个 (SubagentID, PlanID) 槽位的规范化执行计划快照契约（design/0075）。
type PlanSnapshot struct {
	PlanID          string      // 计划槽位标识（默认 "default"）
	SubagentID      string      // 归属外部子代理 ID（主会话为空串）
	Kind            string      // 载体形态："checklist" | "markdown"
	Title           string      // 可选计划标题
	Explanation     string      // 可选计划变更说明（如 Codex explanation）
	Entries         []PlanEntry // 结构化步骤清单（Kind=="checklist" 时使用）
	MarkdownContent string      // 自由文本方案正文（Kind=="markdown" 时使用）
	FilePath        string      // 可选关联方案文件路径（如 ACP Markdown.Path）
	TurnID          string      // 产生本次更新的回合 ID
	Removed         bool        // true 表示显式清空或移除该计划槽位（M06 语义）
	Revision        uint64      // 本地调试修订号（落盘权威 revision 由 SessionActor 以 nextSeq 统一覆写）
	UpdatedUnixMs   int64       // 计划快照更新 Unix 毫秒时间戳
}

// Clone 返回 PlanSnapshot 的深拷贝；接收器为 nil 时返回 nil。
func (p *PlanSnapshot) Clone() *PlanSnapshot {
	if p == nil {
		return nil
	}
	cp := *p
	if len(p.Entries) > 0 {
		cp.Entries = make([]PlanEntry, len(p.Entries))
		for i, entry := range p.Entries {
			e := entry
			if len(entry.BlockedBy) > 0 {
				e.BlockedBy = append([]string(nil), entry.BlockedBy...)
			}
			cp.Entries[i] = e
		}
	}
	return &cp
}

// ToolEditProgressSnapshot 描述长耗时文件写入/编辑类工具在参数流式生成期间的节流进度快照。
type ToolEditProgressSnapshot struct {
	TargetPath       string // 已解析的目标文件路径（可能尚未解析出时为空）
	AddedLines       uint32 // 累计新增/写入行数估算
	RemovedLines     uint32 // 累计删除/被替换行数估算
	StreamedBytes    uint64 // 已流式接收的工具编辑载荷字节数
	ElapsedMs        int64  // 自该工具参数开始流式生成以来的累计毫秒耗时
	PreviewSnippet   string // 受限（<= 8KB UTF-8）的最新增量预览片段
	PreviewTruncated bool   // 预览片段是否因超过上限而做过尾部窗口截断
}

// OpenSessionOptions 在打开具体执行引擎会话时传递会话作用域参数与插件工具依赖。
type OpenSessionOptions struct {
	// ProposeRepoRename 仅由 Bamboo 主会话使用；只发出确认提案，不具备写权限。
	ProposeRepoRename      func(ctx context.Context, repoID, candidate string) error
	Restoring              bool                          // 恢复已有会话时不得重新应用新建默认模型
	SessionID              string                        // 守护进程内部受管会话 ID
	ProjectID              string                        // 关联的虚拟项目 ID（存量单仓会话为空）
	WorkspaceRoot          string                        // 规范化后的工作区根目录绝对路径
	EffectiveCWD           string                        // 执行引擎工作目录绝对路径（虚拟项目下固定为 p/<hash>/）
	HarnessKind            corev1.HarnessKind            // 请求开启的目标执行引擎类型（兼容字段与大类标签）
	ProviderID             string                        // 全局唯一逻辑助手标识（design/0046；非空时优先于 HarnessKind 精确路由）
	AccountID              string                        // 会话绑定的账号 ID（design/0068；空或 "default" 归为宿主默认账号）
	AccountRuntime         *ResolvedHarnessAccount       // 已解析的内存态账号隔离目录与可选环境变量（含秘密，严禁落日志）
	ExternalSessionID      string                        // 可选的外部引擎历史会话 ID，用于会话恢复续接
	ModelProvider          string                        // 会话指定的模型提供商 ID
	ModelID                string                        // 会话指定的模型 ID
	Instruction            InstructionSnapshot           // 会话冻结的全局指令快照
	RegisteredReposSummary string                        // 注入会话系统提示词的轻量已登记项目库摘要（不含未挂载仓文件内容）
	SkillsSummary          string                        // 仅在会话真实挂载技能工具通道时非空（<= 12 KiB），由驱动按通道门控拼入 SystemPrompt（design/0095）
	SandboxAllowedPaths    []string                      // 外部驱动与 OS 沙盒放行的路径白名单（含活跃挂载目标路径与去重 GitCommonDir）
	HarnessOptions         map[string]string             // 来自配置与请求合并后的引擎特定扩展选项
	PluginTools            []PluginToolSpec              // 当前工作区下对 AI 暴露的已授权插件工具清单
	PluginRuntime          PluginToolRuntime             // 用于执行插件工具回调的运行时接口（未启用或无插件时可为 nil）
	PluginToolRouter       MCPToolRouter                 // 经 ScopedNativeRouter 包装的插件工具路由器，供内生 Bamboo 复用真 L0 与富卡片通道（design/0097）
	NativeExternalPlugins  []NativeExternalPlugin        // 已信任启用的完整 Claude Code / Codex 插件包目录，供原生引擎优先挂载
	IsolationMode          string                        // 外部引擎隔离模式（"verdor_managed" 默认或 "passthrough"）
	MCPBridge              *MCPBridgeSpec                // 会话作用域 verdor-mcp-bridge 聚合网关连接规格（未启用时可为 nil）
	SkillTools             MCPToolRouter                 // 经 ScopedNativeRouter 包装的内置 Skill 工具路由器，专供内生 Bamboo 桥接（design/0095）
	ArtifactTools          MCPToolRouter                 // 产物与统一评论 13 项内建工具路由器，供内生 Bamboo 直接桥接（未启用时可为 nil）
	BrowserTools           MCPToolRouter                 // 内置 Browser Use 工具路由器，供内生 Bamboo 直接桥接（未启用或自动化会话时可为 nil）
	QuickShellTools        MCPToolRouter                 // 内置快捷终端只读溯源工具路由器（verdor_read_shell_output），供内生 Bamboo 直接桥接（design/0104）
	ComputerTools          MCPToolRouter                 // 受控 Computer Use 进程内受观测工具路由器，供内生 Bamboo 内存直通（未启用时可为 nil）
	ComputerTokenAuth      MCPTokenAuthenticator         // 逐轮 Computer Use C2 令牌内存实时核验器（未启用时可为 nil）
	InitialPlans           []*corev1.SessionPlanSnapshot // 休眠唤醒或模式重启恢复会话时注入的已持久化权威计划基线（design/0075）
	HasTempCloneMount      bool                          // 当前项目存在活跃或历史 temp_clone 挂载（含本会话内转正），用于引导外部复用池路由至独立快收桶（design/0105）
}

// TurnAttachment 表示随单轮用户输入附带的外部多模态图片、本地文件路径链接或受限暂存文件。
type TurnAttachment struct {
	Name      string                // 原始文件名（如 screenshot.png、archive.zip）
	MimeType  string                // MIME 类型（如 image/png、application/zip）
	Kind      corev1.AttachmentKind // 载体分流类型（图片 / 本地文件链接 / 受限内联文件）
	Data      []byte                // 内联二进制载荷（仅 IMAGE 或受限 INLINE_FILE 使用，FILE_LINK 恒为空）
	LocalPath string                // 本机绝对路径或服务端受控暂存路径
	SizeBytes uint64                // 原始文件体积（字节）
}

// TurnInput 表示向 [HarnessSession] 提交的单轮用户输入。
type TurnInput struct {
	TurnID             string                  // 守护进程分配的当前回合 ID
	Prompt             string                  // 用户输入文本提示词
	Mentions           []string                // 解析并随回合附带的工作区文件引用路径列表
	Attachments        []TurnAttachment        // 随回合附带的多模态图片与外部文件链接列表
	ModelProvider      string                  // 可选的本回合临时覆盖模型提供商 ID
	ModelID            string                  // 可选的本回合临时覆盖模型 ID
	WaitingForDecision bool                    // 标记提交本轮时会话正处于非阻塞 ask_question 决策等待态（BUG 0159）
	ComputerTurnAuth   *ComputerTurnCredential `json:"-"` // 仅限受控单轮顶层通道的一次性 Computer Use 凭据（C2）
}

// DecisionReplyPreflightSession 由支持在非阻塞提问等待态（ask_question）携带附件时
// 先执行上游预检/两段解封、再决定是否提交用户消息落库的 [HarnessSession] 实现（BUG 0159）。
//
// 当上游在零输出前即明确拒收（如 ACP JSON-RPC -32602）时，StartTurn 同步返回错误，
// 使 SessionActor 跳过 CommitTurnTx、保留用户草稿与 waitingForDecision 状态，杜绝幽灵落库。
type DecisionReplyPreflightSession interface {
	// PreflightsDecisionReply 返回 true 表示在提问等待态携带附件时应先调用 StartTurn 预检再落库。
	PreflightsDecisionReply() bool
}

// PreparedTurn 将可持久化的模型标识与仅供本轮使用的启动函数分离，不向消息层暴露凭据。
type PreparedTurn struct {
	ModelProvider string                                               // 本轮冻结解析后的模型提供商 ID
	ModelID       string                                               // 本轮冻结解析后的模型 ID
	Start         func(context.Context, TurnInput) (TurnHandle, error) // 绑定本轮凭据与配置的一次性回合启动回调
}

// TurnPreparer 在用户消息提交之前校验并冻结本轮目标，不启动推理。
type TurnPreparer interface {
	// PrepareTurn 校验指定 provider/model 可用性并冻结本轮启动闭包，尚未发送推理请求。
	PrepareTurn(ctx context.Context, provider, model string) (PreparedTurn, error)
}

// TurnHandle 标识在 [HarnessSession] 内成功受理并启动的一个执行回合。
type TurnHandle struct {
	TurnID            string // 实际启动的回合 ID
	ExternalSessionID string // 外部执行引擎关联或新生成的会话 ID
}

// TurnHandoffResult 记录前景异步等待态（`WAITING_ASYNC`）下，旧回合无损热交接至新回合的回执数据。
type TurnHandoffResult struct {
	Handle            TurnHandle             // 新回合的启动句柄
	PrevTurnID        string                 // 已完成热交接并可立即结算的旧回合 ID
	PrevTurnUsage     *UsageTotals           // 旧回合在交接前累计的真实 Token 用量（可选）
	PrevContextWindow *ContextWindowSnapshot // 旧回合交接时的真实上下文水位快照（可选）
}

// AsyncWaitLateHandoffEvent 承载前景异步等待态热交接超时后，在后台最终收敛的交接回执或终态错误。
type AsyncWaitLateHandoffEvent struct {
	Result TurnHandoffResult // 后台收敛成功时产出的热交接回执数据
	Err    error             // 后台收敛失败时记录的终态错误（成功时为 nil）
}

// AsyncWaitHandoffInFlightError 表示新回合 Prompt 已发送至底层引擎、但同步等待窗口已到期。
//
// 驱动层绝不取消底层 Prompt（避免误杀同会话运行中的子代理），而是通过 WaitCh 将最终交接回执或失败结果
// 异步转交 SessionActor 单线程主循环统一收敛，彻底杜绝 Harness 与 Actor/SQLite 状态分裂。
type AsyncWaitHandoffInFlightError struct {
	Cause  error                            // 触发同步等待窗口结束的取消或超时原因
	WaitCh <-chan AsyncWaitLateHandoffEvent // 接收后台最终交接收敛事件的单次缓冲通道
}

// Error 返回人类可读的超时与在途交接错误说明。
func (e *AsyncWaitHandoffInFlightError) Error() string {
	if e == nil {
		return "async wait turn handoff still in flight"
	}
	if e.Cause != nil {
		return "async wait turn handoff in flight: " + e.Cause.Error()
	}
	return "async wait turn handoff still in flight"
}

// Unwrap 暴露底层取消或超时原因，便于错误链判定。
func (e *AsyncWaitHandoffInFlightError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// AsyncWaitTurnHandoffer 由支持在前景异步等待态（主对话已收束、底层仅因后台 SubAgent / schedule
// 挂起等待 Reactive Wakeup）直接热交接开启新逻辑回合的 [HarnessSession] 实现。
//
// 实现方必须保证：
//   - 若交接前新请求被对端拒收，旧回合保持完整无损且返回非 nil 错误；
//   - 若新请求已发往对端且调用方 ctx 先行结束，必须返回 [*AsyncWaitHandoffInFlightError] 交由上层异步收敛；
//   - 交接成功后，仍在运行的后台子代理与定时任务保持存活，绝不因旧回合结算而被误杀或强置终态。
type AsyncWaitTurnHandoffer interface {
	// CanHandoffAsyncWaitTurn 报告当前活跃回合是否允许在异步等待期直接热交接至新回合。
	CanHandoffAsyncWaitTurn(activeTurnID string) bool
	// HandoffAsyncWaitTurn 向同会话发起新回合输入并等待旧回合以 end_turn 完成热交接。
	HandoffAsyncWaitTurn(ctx context.Context, activeTurnID string, nextInput TurnInput) (TurnHandoffResult, error)
}

// ApprovalDecision 承载用户对待审批工具调用的裁决结果。
type ApprovalDecision struct {
	Kind             corev1.ApprovalDecisionKind // 裁决动作枚举（允许、拒绝等）
	UpdatedInputJSON string                      // 允许且支持改写参数时替换的新工具输入 JSON
	Reason           string                      // 用户附带的裁决说明或拒绝原因
	SelectedValue    string                      // 非二元交互提示（select/input/editor）选中项或提交文本
}

// ToolCallSlotKey 返回事件的工具槽位键。父会话沿用原 ID，子代理以 NUL 分隔两个 ID。
func ToolCallSlotKey(subagentID, toolCallID string) string {
	if subagentID == "" {
		return toolCallID
	}
	return subagentID + "\x00" + toolCallID
}

// CanonicalEvent 是所有 [HarnessSession] 驱动发出的统一规范事件载荷，
// 由 SessionActor 负责投影并持久化为 [corev1.SessionServerFrame]。
type CanonicalEvent struct {
	Kind                       CanonicalEventKind            // 规范化事件类型标识
	TurnID                     string                        // 关联回合 ID
	ItemID                     string                        // 消息或内容块条目 ID
	TextDelta                  string                        // 文本增量片段（用于 text_delta）
	ThinkingDelta              string                        // 思考链增量片段（用于 thinking_delta）
	ToolCallID                 string                        // 工具调用唯一标识
	ToolName                   string                        // 工具名称
	ToolKind                   string                        // 可选标准化工具语义类别（如 ACP ToolKind: "edit" / "delete" / "move" / "read" / "execute"）
	ToolTargetPaths            []string                      // 可选结构化目标文件路径清单（如 ACP 多 Locations、Content.Diff.Path 或客户端直写路径）
	InputJSON                  string                        // 工具调用输入参数 JSON
	OutputDelta                string                        // 工具流式输出增量文本
	Output                     string                        // 工具执行结束时的完整输出文本
	IsStderr                   bool                          // 标识当前工具流式增量是否来自标准错误输出
	IsError                    bool                          // 标识工具调用是否以失败告终
	DurationMs                 int64                         // 工具调用执行耗时（毫秒）
	ApprovalID                 string                        // 触发审批时的审批记录 ID
	ApprovalReason             string                        // 触发人工审批的原因说明
	SupportsRewrite            bool                          // 标识审批裁决是否支持改写工具参数
	InteractionKind            string                        // 非二元交互形态（""/"approval" | "confirm" | "select" | "input" | "editor"）
	InteractionOptions         []string                      // select 交互提示提供的候选项列表
	InteractionPlaceholder     string                        // input/editor 交互提示的占位文本
	InteractionPrefill         string                        // input/editor 交互提示的预填文本
	QueuedSteering             []string                      // 引擎当前挂起的引导消息队列（用于 queue_updated）
	QueuedFollowUp             []string                      // 引擎当前挂起的追问消息队列（用于 queue_updated）
	Usage                      *UsageTotals                  // 本次增量上报的计费 Token 与费用统计（仅用于累计记账，非上下文水位）
	ContextWindow              *ContextWindowSnapshot        // 当前单步或压缩校准后的真实上下文窗口占用快照（与累计用量解耦）
	TurnStatus                 corev1.TurnStatus             // 回合结算后的最终状态
	ErrorMessage               string                        // 回合失败或系统异常时的错误消息
	ErrorReason                ErrorReason                   // 可选结构化机器可读错误原因码（design/0079）
	ErrorMetadata              map[string]string             // 可选结构化错误白名单元数据（经 internal/redact 脱敏）
	PreserveWaitingForDecision bool                          // 用于 turn_settled(FAILED)：true 表示上游因未决提问拒单，Actor 须恢复并广播 waitingForDecision（BUG 0159）
	UndoCount                  uint32                        // 当前可回退检查点数量
	NoticeLevel                string                        // 系统通知等级（如 info、warn、error）
	NoticeCode                 string                        // 系统通知机器可读代码
	NoticeMessage              string                        // 系统通知面向用户展示的消息内容
	NoticeParams               map[string]string             // 可选系统通知白名单插值参数（design/0079）
	ExternalSessionID          string                        // 外部执行引擎更新或回传的会话 ID
	ConfigOptions              []*corev1.SessionConfigOption // 更新后的全量动态配置项列表（用于 config_options_updated）
	SubagentID                 string                        // 非空表示该事件产生于指定外部子代理（L1 childSessionID 或 L2 "meta:<tcID>"），SessionActor 严禁将其混入父正文
	ParentSubagentID           string                        // 嵌套子代理的直接父子代理 ID（直接归属顶层父会话时为空）
	ParentToolCallID           string                        // L2 嵌套事件的父 toolCallId，或 L1 工具卡与子代理的关联锚点
	LinkedSubagentID           string                        // 用于父 ToolCall：该工具卡通过 SessionReference 指向的子代理 ID
	RecognitionTier            string                        // 识别来源分层："acp_native" | "meta_transcript" | "heuristic"
	SubagentTitle              string                        // 子代理展示标题
	SubagentDescription        string                        // 子代理职责描述
	SubagentState              string                        // 子代理状态："running" | "idle" | "requires_action" | "unknown" | ""
	SubagentIdleReason         string                        // 子代理进入 idle 状态时的细分结束原因（end_turn / cancelled / error 等）
	SubagentCanCancel          bool                          // 客户端是否被授权独立取消该子代理
	SubagentCWD                string                        // 子代理有效工作目录（经父沙箱交集裁剪后）
	SubagentModel              string                        // 子代理实际使用或显式请求的模型标识（已剔除 inherit/default 等占位词）
	SubagentModelProvider      string                        // 子代理所用模型的供应方标识（可选）
	SenderSubagentID           string                        // 跨会话消息发送方标识（"" 表示顶层父会话）
	RecipientSubagentID        string                        // 跨会话消息接收方标识（"" 表示顶层父会话）
	IsMessageChunk             bool                          // true 表示按 ItemID 追加分片，false 表示整条消息 upsert
	CompactionID               string                        // 上下文压缩唯一 ID
	CompactionStatus           string                        // 上下文压缩状态："in_progress" | "completed" | "failed" | "cancelled"
	CompactionSummary          string                        // 压缩保留摘要（增量或完整文本）
	AvailableCommands          []*corev1.SlashCommandInfo    // 更新后的可用斜杠命令列表
	SessionTitle               string                        // Agent 建议的新会话标题
	ElicitationID              string                        // ACP Elicitation 关联 ID
	ElicitationURL             string                        // URL Mode Elicitation 跳转链接
	AutoAllowed                bool                          // 用于 approval_canceled：true 表示代理侧已完成带外授权（ALLOW），false 表示取消（DENY）
	QuotaObserved              *corev1.ProviderQuotaSnapshot // 用于 quota_observed：驱动在活跃对话中被动捕获到的已脱敏上游配额快照
	ToolEditProgress           *ToolEditProgressSnapshot     // 用于 tool_edit_progress：长耗时文件编辑参数流式生成期的节流进度快照（仅走 CallbackService，不落盘）
	BackgroundTask             *corev1.BackgroundTaskSummary // 用于 background_task_updated：外部引擎观测到的异步任务或定时调度摘要快照（design/0081）
	BackgroundTaskID           string                        // 用于 background_task_log_chunk / background_task_event：关联的后台任务 ID（design/0081）
	BackgroundTaskLogChunk     []byte                        // 用于 background_task_log_chunk：外部后台任务只读日志增量字节分片（design/0081）
	BackgroundTaskEvent        *corev1.TaskTimelineEvent     // 用于 background_task_event：外部后台或定时任务结构化时间线事件（design/0081）
	PromptSuggestion           string                        // 用于 prompt_suggestion_updated：引擎原生预测的下一轮建议输入（空字符串表示清空或撤回）
	Plan                       *PlanSnapshot                 // 用于 plan_updated：多引擎任务与步骤进度快照更新或移除载荷（design/0075）
	TimestampUnixMs            int64                         // 事件产生时的 Unix 毫秒时间戳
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

// CompactableSession 为支持原生上下文压缩指令（如 Pi RPC `compact`）的 [HarnessSession] 提供可选扩展接口。
type CompactableSession interface {
	// Compact 触发底层执行引擎压缩当前上下文窗口，并返回压缩校准后的最新上下文窗口快照。
	Compact(ctx context.Context, instructions string) (*ContextWindowSnapshot, error)
}

// SlashCommandsSession 为支持动态发现并执行引擎自有斜杠命令（如 Pi RPC `get_commands`）的 [HarnessSession] 提供可选扩展接口。
type SlashCommandsSession interface {
	// ListSlashCommands 查询当前引擎会话额外提供的斜杠命令与 Skill 快捷指令清单。
	ListSlashCommands(ctx context.Context) ([]*corev1.SlashCommandInfo, error)

	// ExecuteSlashCommand 将非 Verdor 内置斜杠命令透传至底层执行引擎处理；
	// 当命令被引擎同步消费并产生直接输出时 handled 为 true；若已启动或排队新回合则 handled 为 false。
	ExecuteSlashCommand(ctx context.Context, rawInput string) (handled bool, output string, err error)
}

// QueueControlSession 为支持运行中待发队列清空与文本回填（如 Pi RPC `clear_queue`）的 [HarnessSession] 提供可选扩展接口。
type QueueControlSession interface {
	// ClearQueue 清空底层引擎中等待发送的 steering 与 follow-up 消息队列，并返回被清空的原始文本。
	ClearQueue(ctx context.Context) (steering []string, followUp []string, err error)
}

// BackgroundTaskStopper 为支持不中断当前对话轮次、按外部任务 ID 协议原生单独终止单个后台任务的
// [HarnessSession] 提供可选扩展接口（如 Claude Code stream-json `control_request{subtype:"stop_task"}`）。
type BackgroundTaskStopper interface {
	// StopBackgroundTask 向底层执行引擎发送单任务停止指令，不发送整轮 interrupt 且不向对话流注入新消息。
	StopBackgroundTask(ctx context.Context, externalTaskID string) error
}

// PlanSyncableSession 为支持在原位对话回退或重做（design/0040 / design/0075）后
// 同步重置或重灌内部计划追踪器（plan.Tracker / ClaudeTaskTracker）的 [HarnessSession] 提供可选扩展接口。
type PlanSyncableSession interface {
	// SyncPlansState 以当前活跃主线重建后的权威计划快照列表重置并重灌驱动内部计划追踪状态。
	SyncPlansState(plans []*corev1.SessionPlanSnapshot)
}

// PostCompactReminderSession 为无原生系统提示词能力的 Tier C [HarnessSession] 提供可选扩展接口（design/0095）：
// 当上下文完成压缩后由 SessionActor 通知置位，使下一轮 StartTurn 前置附带极简技能重锚提醒。
type PostCompactReminderSession interface {
	// MarkCompactedReminder 标记当前会话已完成一次上下文压缩，下一轮需前置注入极简技能重锚提醒（仅 Tier C 生效）。
	MarkCompactedReminder()
}

// BambooBuiltinPersonaPrompt 是内生 Bamboo 智能助手固有的系统人设提示词，
// 由 internal/harness/bamboo 注入系统提示词，并由上下文构成计量器在透明模式下独立计入 SYSTEM_INSTRUCTIONS（design/0095）。
const BambooBuiltinPersonaPrompt = "你是幽篁（Verdor）内置的 Bamboo 智能助手，能够协助用户完成问答、代码分析、架构设计与工程开发任务。"

// ContextInventorySession 为主动申报工具 Schema 加载模式、MCP 暴露状态与自管工具清单的
// [HarnessSession] 提供可选扩展接口，供上下文窗口构成计量器精确计算 TOOLS_AND_MCP（design/0095）。
type ContextInventorySession interface {
	// ToolSchemaLoadMode 返回当前会话面向底层模型的工具 Schema 加载形态（EAGER / LAZY / UNSPECIFIED）。
	ToolSchemaLoadMode() corev1.ToolSchemaLoadMode

	// ExposesMCPTools 报告当前引擎会话是否已真实挂载技能/MCP 工具通道。
	ExposesMCPTools() bool
}

// SkillToolsExposingSession 为区分「通用工具装配」与「技能读取工具通道（verdor_read_skill / verdor_list_skills）」的
// [HarnessSession]（如内生 Bamboo）提供窄接口，供通道 B 技能引导门控精确判断（design/0095）。
type SkillToolsExposingSession interface {
	// ExposesSkillTools 报告当前引擎会话是否实际向模型暴露了技能读取工具通道。
	ExposesSkillTools() bool
}

// HarnessToolInventoryProvider 为自管进程内工具列表的 [HarnessSession]（如内生 Bamboo）提供可选只读盘点接口（design/0095）。
type HarnessToolInventoryProvider interface {
	// InspectToolInventory 返回当前会话真实装配给模型的工具清单快照（含当轮动态工具）。
	InspectToolInventory(ctx context.Context) []SessionToolInventoryItem
}

// ForkSessionResult 封装底层执行引擎完成会话分叉后的关联外部会话 ID、提示词预填文本与历史消息快照。
type ForkSessionResult struct {
	NewExternalSessionID string           // 分叉生成的新外部会话标识或会话文件路径
	ForkedPrompt         string           // 被分叉节点对应的原用户输入文本，供前端预填编辑
	CopiedMessages       []*StoredMessage // 分叉节点之前的会话历史消息切片，用于导入新建的顶层会话
}

// ForkableSession 为支持从历史消息节点原生分叉新会话（如 Pi RPC `get_fork_messages` / `fork` / `clone`）的
// [HarnessSession] 提供可选扩展接口。
type ForkableSession interface {
	// ListForkPoints 列举当前会话历史中可作为分叉起点的用户消息锚点。
	ListForkPoints(ctx context.Context) ([]*corev1.SessionForkPoint, error)

	// ForkSession 基于指定 entryID 创建原生分支会话；当 entryID 为空时克隆当前分支末梢。
	ForkSession(ctx context.Context, entryID string) (*ForkSessionResult, error)
}

// WarmupResult 表示建会前对指定执行引擎执行无副作用预热探测后取得的就绪状态与动态配置选项快照。
type WarmupResult struct {
	HarnessKind   corev1.HarnessKind            // 目标执行引擎类型
	ProviderID    string                        // 目标逻辑助手标识（design/0046）
	AccountID     string                        // 目标账号标识（design/0068，归一化为 "default" 或 "acct_*"）
	Ready         bool                          // 是否已就绪且完成探测
	AuthRequired  bool                          // 是否因未登录或缺少凭据需要用户先完成授权
	ErrorMessage  string                        // 探测失败或需授权时的可读诊断原因
	ConfigOptions []*corev1.SessionConfigOption // 引擎实时返回的可用模型、思考深度与运行模式配置项
	AuthMethods   []*corev1.HarnessAuthMethod   // 引擎在 ACP Initialize 握手响应中声明的认证方式列表
	Capabilities  *corev1.HarnessCapabilities   // 预热握手阶段观测到的运行时能力位图（BUG 0206）
	FromCache     bool                          // 标记本次结果是否命中守护进程短期探测缓存
}

// AuthMethodSpec 保存内部解包自 ACP InitializeResponse.AuthMethods 的完整认证方式描述（含 terminal 登录附带参数与环境）。
type AuthMethodSpec struct {
	ID          string            // ACP 认证方式唯一标识
	Name        string            // 面向用户的可读名称
	Description string            // 补充说明
	Type        string            // "agent"（协议驱动 OAuth）或 "terminal"（受管交互终端）
	Args        []string          // 仅 terminal 类型：需追加至代理命令行的参数
	Env         map[string]string // 仅 terminal 类型：需合并至登录终端进程的环境变量
}

// ToProto 将内部 AuthMethodSpec 脱敏转换为对外线协议 *corev1.HarnessAuthMethod（不暴露终端 env）。
func (m AuthMethodSpec) ToProto() *corev1.HarnessAuthMethod {
	return &corev1.HarnessAuthMethod{
		Id:          m.ID,
		Name:        m.Name,
		Description: m.Description,
		Type:        m.Type,
	}
}

// AuthRequiredError 封装外部执行引擎触发认证门禁（如 ACP -32000）时的结构化上下文，可通过 errors.Is 匹配 [ErrAuthRequired]。
type AuthRequiredError struct {
	ProviderID   string                      // 触发认证的逻辑助手标识
	ProviderName string                      // 面向用户的助手名称
	AccountID    string                      // 触发认证的账号标识（design/0068）
	AccountLabel string                      // 触发认证的账号展示别名
	Reason       string                      // 可读诊断原因
	AuthURL      string                      // 可选带外授权链接
	AuthMethods  []*corev1.HarnessAuthMethod // 代理声明的可用认证方式列表
}

// Error 返回人类可读的认证错误描述。
func (e *AuthRequiredError) Error() string {
	if e == nil {
		return ErrAuthRequired.Error()
	}
	if strings.TrimSpace(e.Reason) != "" {
		return fmt.Sprintf("%s: %s", ErrAuthRequired.Error(), strings.TrimSpace(e.Reason))
	}
	return ErrAuthRequired.Error()
}

// Unwrap 使 errors.Is(err, ErrAuthRequired) 恒为 true。
func (e *AuthRequiredError) Unwrap() error {
	return ErrAuthRequired
}

// AuthPtySpec 描述外部执行引擎执行 ACP terminal 交互认证所需的隔离 PTY 启动参数。
type AuthPtySpec struct {
	ProviderID string   // 发起认证的逻辑助手标识
	Command    string   // 已解析的代理可执行文件路径
	Args       []string // 含认证参数的完整命令行参数切片
	Env        []string // 完整环境变量切片（为空时继承当前进程环境）
	Dir        string   // 工作目录（为空时回退至用户主目录）
	Cols       uint32   // 初始终端列数（0 时采用默认 100）
	Rows       uint32   // 初始终端行数（0 时采用默认 30）
}

// AuthPtyExit 描述一次交互认证 PTY 进程终止时的退出状态。
type AuthPtyExit struct {
	ExitCode int    // 进程退出码（0 表示认证流程成功退出）
	Err      error  // 启动或运行期间的系统级错误
	Tail     string // 末尾输出摘要（供失败诊断）
}

// AuthTerminalRunner 由 internal/background 实现、经 contracts 反转注入给 internal/harness，
// 以严守 ARCHITECTURE.md 禁止 harness 直接导入 background 的分层红线。
type AuthTerminalRunner interface {
	// StartAuthPty 启动一个不污染工作台右侧常驻终端列表的隔离认证 PTY 任务，
	// 返回任务 ID 与进程退出通知只读通道（退出后自动关闭）。
	StartAuthPty(ctx context.Context, spec AuthPtySpec) (taskID string, done <-chan AuthPtyExit, err error)
}

// HarnessProviderByID 为支持按 provider_id 精确调度与预热的 [HarnessProvider] 提供扩展接口（design/0046）。
type HarnessProviderByID interface {
	// ListHarnessesWithOptions 探测已注册执行引擎；excludeUnavailableCatalog 为 true 时过滤未安装项。
	ListHarnessesWithOptions(ctx context.Context, forceProbe bool, excludeUnavailableCatalog bool) ([]*corev1.HarnessInfo, error)

	// WarmupHarnessByProvider 按 providerID 优先（为空回退 kind）执行无副作用预热探测。
	WarmupHarnessByProvider(ctx context.Context, providerID string, kind corev1.HarnessKind, opts map[string]string, forceRefresh bool) (*WarmupResult, error)

	// InvalidateProvider 清除指定 providerID 的探测与预热缓存并标记旧复用桶 draining。
	InvalidateProvider(providerID string)
}

// HarnessAuthProvider 为支持 ACP 流式认证与登出的驱动注册表/协调器提供扩展接口（design/0046）。
type HarnessAuthProvider interface {
	// StartHarnessAuth 以流式回调执行指定 providerID 的 agent OAuth 或 terminal PTY 认证闭环。
	StartHarnessAuth(ctx context.Context, providerID, methodID string, emit func(*corev1.StartHarnessAuthResponse) error) error

	// LogoutHarness 调用代理标准 logout（若支持）并排空对应连接池。
	LogoutHarness(ctx context.Context, providerID string) (*corev1.LogoutHarnessResponse, error)
}

// HarnessInstallerProvider 为支持 Local-First 托管下载器与目录版本检查的协调器提供扩展接口（design/0046）。
type HarnessInstallerProvider interface {
	// InstallHarness 按白名单下载/安装或升级指定 providerID 至托管目录并流式推送进度帧。
	InstallHarness(ctx context.Context, req *corev1.InstallHarnessRequest, emit func(*corev1.InstallHarnessResponse) error) error

	// UninstallHarness 排空并安全卸载指定 providerID 的幽篁托管目录，绝不触碰系统 PATH。
	UninstallHarness(ctx context.Context, providerID string) (*corev1.UninstallHarnessResponse, error)

	// CheckHarnessCatalogUpdates 刷新或读取精选白名单缓存并返回 25 款精选最新版本号。
	CheckHarnessCatalogUpdates(ctx context.Context, forceRefresh bool) (*corev1.CheckHarnessCatalogUpdatesResponse, error)
}

// NormalizeProviderID 归一化逻辑助手标识；将历史下划线写法 "claude_code" 统一收口为 "claude-code"。
func NormalizeProviderID(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	switch s {
	case "claude_code", "claude":
		return "claude-code"
	case "agy":
		return "antigravity"
	case "github-copilot-cli", "github-copilot":
		return "copilot"
	case "grok-build":
		return "grok"
	case "dsh", "deepseek-dsh":
		return "deepseek-harness"
	default:
		return s
	}
}

// ProviderIDForHarnessKind 将存量 HarnessKind 枚举映射为默认规范 provider_id（用于旧请求与历史数据兼容）。
func ProviderIDForHarnessKind(kind corev1.HarnessKind) string {
	switch kind {
	case corev1.HarnessKind_HARNESS_KIND_BAMBOO:
		return "bamboo"
	case corev1.HarnessKind_HARNESS_KIND_ACP:
		return "custom:legacy-acp"
	case corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY:
		return "antigravity"
	case corev1.HarnessKind_HARNESS_KIND_PI:
		return "pi"
	case corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE:
		return "claude-code"
	case corev1.HarnessKind_HARNESS_KIND_CODEX:
		return "codex"
	default:
		return ""
	}
}

// HarnessKindForProviderID 将逻辑 provider_id 映射回底层大类 HarnessKind 枚举。
func HarnessKindForProviderID(providerID string) corev1.HarnessKind {
	switch NormalizeProviderID(providerID) {
	case "":
		return corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED
	case "bamboo":
		return corev1.HarnessKind_HARNESS_KIND_BAMBOO
	case "antigravity":
		return corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY
	case "pi":
		return corev1.HarnessKind_HARNESS_KIND_PI
	case "claude-code":
		return corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE
	case "codex":
		return corev1.HarnessKind_HARNESS_KIND_CODEX
	default:
		return corev1.HarnessKind_HARNESS_KIND_ACP
	}
}

// ResolveEffectiveProviderID 优先采用显式 providerID，为空时按兼容表从 kind 推导规范 provider_id。
func ResolveEffectiveProviderID(providerID string, kind corev1.HarnessKind) string {
	if norm := NormalizeProviderID(providerID); norm != "" {
		return norm
	}
	return ProviderIDForHarnessKind(kind)
}

// HarnessWarmupProvider 为支持建会前无副作用预热探测模型与 Effort 选项的 [HarnessProvider] 提供可选扩展接口。
type HarnessWarmupProvider interface {
	// WarmupHarness 对指定引擎触发并发单飞、无副作用的预热探测并返回最新动态配置项。
	WarmupHarness(ctx context.Context, kind corev1.HarnessKind, opts map[string]string, forceRefresh bool) (*WarmupResult, error)
}

// WorkspaceSyncableSession 为需要在虚拟项目挂载目录（AdditionalDirectories）发生实质变化时
// 于安全边界重建逻辑会话以刷新引擎侧目录视野的 [HarnessSession]（如共享池 ACP 会话）提供可选扩展接口。
type WorkspaceSyncableSession interface {
	// UpdateSandboxAllowedPaths 线程安全地即时热刷新客户端文件读写沙箱放行路径白名单。
	UpdateSandboxAllowedPaths(paths []string)

	// NeedsWorkspaceReopen 报告最新放行路径集合 paths 相对本会话建会时传入的附加目录集合
	// 是否发生实质变化，从而需要在安全边界执行无感重连以同步对端引擎视野。
	NeedsWorkspaceReopen(paths []string) bool
}

// HarnessPoolMetadata 描述活跃 [HarnessSession] 在底层进程池中的驻留与共享归属元数据，
// 供上层调度器准确统计唯一外部 OS 进程数并执行安全 LRU 降载。
type HarnessPoolMetadata struct {
	Pooled       bool   // 是否挂载于共享 ACP 连接池（为 true 时 Close 仅逻辑关闭会话，不直接终止共享父进程）
	BucketKey    string // 所属隔离指纹桶标识；非池化会话为空
	ProcessKey   string // 底层唯一外部 OS 进程标识（如 "pid:12345"）；纯进程内内生引擎为空
	ExternalProc bool   // 是否占用独立外部 OS 子进程（如 Bamboo 为 false，外部 CLI/ACP 为 true）
	OSPID        int    // 底层外部子进程操作系统 PID（纯进程内引擎或未知时为 0）
}

// PoolMetadataSession 为暴露底层进程池驻留元数据的 [HarnessSession] 提供可选扩展接口。
type PoolMetadataSession interface {
	// PoolMetadata 返回当前会话的共享连接池与底层进程归属快照。
	PoolMetadata() HarnessPoolMetadata
}

// PooledProcessFDStatus 描述单个存活共享外部进程在文件描述符水位巡检后的实时状态快照。
type PooledProcessFDStatus struct {
	ProcessKey string // 底层唯一外部 OS 进程标识（如 "pid:12345"）
	PID        int    // 操作系统进程 PID
	FDCount    int    // 巡检时观测到的当前打开文件描述符数量
	Drained    bool   // 是否因达到或超过软水位被标记为 draining（停止接纳新会话）
	Evicted    bool   // 是否因已空置且处于 draining 而在本次巡检中被即时关闭回收
}

// HarnessPoolHealthGovernor 为支持按文件描述符（FD）水位主动标记过载共享连接退场、
// 回收空置超标连接及紧急熔断失控外部子进程的 [HarnessProvider] 提供可选扩展接口。
type HarnessPoolHealthGovernor interface {
	// InspectAndReclaimPooledFDs 巡检所有共享池外部进程的打开文件描述符水位：
	// 当 FD 数量 >= softMaxFDs（且 softMaxFDs > 0）时标记连接为 draining 并即时回收已空置连接，
	// 返回所有触及软水位的进程状态快照。
	InspectAndReclaimPooledFDs(ctx context.Context, softMaxFDs int) []PooledProcessFDStatus

	// ForceClosePooledProcess 强制关闭指定 processKey（如 "pid:12345"）对应的失控共享池子进程，
	// 仅应在优雅休眠排空失败且进程 FD 数已触及紧急熔断阈值时调用。
	ForceClosePooledProcess(ctx context.Context, processKey string) bool

	// InspectProcessFDCount 查询指定外部子进程 PID 当前持有的打开文件描述符数量。
	InspectProcessFDCount(pid int) (int, bool)

	// ProcessOpenFileSoftLimit 返回当前宿主进程生效的 RLIMIT_NOFILE 软上限。
	ProcessOpenFileSoftLimit() (uint64, bool)
}

// HarnessPoolController 为内部维护共享连接池（如 ACP 按桶复用池）的 [HarnessProvider]
// 提供可选的存活进程统计、空桶回收与优雅停机清理接口。
type HarnessPoolController interface {
	// LivePooledProcessCount 返回当前共享连接池中存活的外部 OS 进程总数。
	LivePooledProcessCount() int

	// EvictIdlePooledProcesses 回收所有空置超过 idleTTL 的共享池进程；
	// 当 forceCount > 0 时，按最久空置优先额外回收至多 forceCount 个已无活跃逻辑会话的空桶进程。
	// 返回本次实际终止回收的外部进程数量。
	EvictIdlePooledProcesses(ctx context.Context, idleTTL time.Duration, forceCount int) int

	// Close 优雅关闭共享连接池中全部连接并终止受管子进程。
	Close(ctx context.Context) error
}

// TempCloneBucketCloser 由支持按虚拟项目精准关闭独立 temp_clone 隔离桶进程的驱动、策略或注册表实现（design/0105）。
type TempCloneBucketCloser interface {
	// ForceCloseIsolatedTempCloneBucket 精确等待并关闭指定 projectID 的独立 temp_clone 隔离桶进程，
	// 严禁触碰任何公共共享桶或其他项目的进程。
	ForceCloseIsolatedTempCloneBucket(ctx context.Context, projectID string) error
}

// SubagentControllableSession 为支持独立取消受限外部子代理的 [HarnessSession] 提供可选扩展接口。
type SubagentControllableSession interface {
	// CancelSubagent 请求底层引擎中止指定外部子代理的当前前台工作（不销毁该子代理）。
	CancelSubagent(ctx context.Context, subagentID string) error
}

// RemoteDeletableSession 为支持在删除本地会话前尽力清理上游远端持久化会话的 [HarnessSession] 提供可选扩展接口。
type RemoteDeletableSession interface {
	// DeleteRemoteSession 在底层连接存活且代理声明支持 session/delete 时尽力删除远端会话，失败由调用方降级忽略。
	DeleteRemoteSession(ctx context.Context) error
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

// IsHostExecutionHarnessOptionKey 判断一个 HarnessOptions 键是否会影响宿主机执行命令、路径、参数、环境变量或目录边界。
// 当远端通道在宿主机 settings.update.allow_remote_update=false 下传递任意此类键时，服务端必须拒绝以防越权执行。
func IsHostExecutionHarnessOptionKey(rawKey string) bool {
	k := strings.ToLower(strings.TrimSpace(rawKey))
	if k == "" {
		return false
	}
	if strings.HasPrefix(k, "env_") || strings.HasPrefix(k, "env.") {
		return true
	}
	switch k {
	case "binary_path", "bin_path", "cli_path", "command", "cmd",
		"args", "extra_args", "env",
		"launch_mode", "prefer_source", "npx_package", "uvx_package",
		"add_dir", "add_dirs", "log_file", "protocol":
		return true
	default:
		return false
	}
}

// FindDisallowedRemoteHarnessOptionKey 在 opts 中查找首个影响宿主机执行的键名（无则返回空字符串）。
func FindDisallowedRemoteHarnessOptionKey(opts map[string]string) string {
	for k := range opts {
		if IsHostExecutionHarnessOptionKey(k) {
			return k
		}
	}
	return ""
}

// ValidateJSONObject 校验 raw 必须可解析为非空且非 null 的 JSON 对象（`{...}`），
// 用于审批参数改写与结构化配置输入的边界校验。
func ValidateJSONObject(raw string) error {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed[0] != '{' {
		return fmt.Errorf("%w: value must be a JSON object", ErrInvalidArgument)
	}
	var obj map[string]any
	if err := json.Unmarshal([]byte(trimmed), &obj); err != nil {
		return fmt.Errorf("%w: invalid JSON object: %v", ErrInvalidArgument, err)
	}
	if obj == nil {
		return fmt.Errorf("%w: value must be a non-null JSON object", ErrInvalidArgument)
	}
	return nil
}
