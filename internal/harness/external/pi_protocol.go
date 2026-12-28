package external

import (
	"bytes"
	"encoding/json"
	"strings"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/modelid"
)

// ==============================
// 私有 Pi RPC 请求、响应与事件信封结构
// ==============================

type piRPCImage struct {
	Type     string `json:"type"`               // 固定为 "image"
	Data     string `json:"data"`               // base64 编码图像字节
	MimeType string `json:"mimeType,omitempty"` // 图像 MIME 类型（如 image/png）
}

type piRPCRequest struct {
	ID                 string       `json:"id,omitempty"`                 // 客户端生成的命令关联 ID
	Type               string       `json:"type"`                         // RPC 命令类型（如 get_state、get_available_models、compact、prompt、steer、follow_up、abort、set_model 等）
	Message            string       `json:"message,omitempty"`            // prompt、steer 或 follow_up 的消息文本
	Images             []piRPCImage `json:"images,omitempty"`             // 随 prompt 附带的多模态图像列表
	Provider           string       `json:"provider,omitempty"`           // set_model 目标模型提供商 ID
	ModelID            string       `json:"modelId,omitempty"`            // set_model 目标模型 ID
	Level              string       `json:"level,omitempty"`              // set_thinking_level 目标思考深度
	Mode               string       `json:"mode,omitempty"`               // set_steering_mode / set_follow_up_mode 目标队列投递策略
	Enabled            *bool        `json:"enabled,omitempty"`            // set_auto_compaction 启用开关
	EntryID            string       `json:"entryId,omitempty"`            // fork 目标历史条目 ID
	SessionPath        string       `json:"sessionPath,omitempty"`        // switch_session 目标会话文件路径
	StreamingBehavior  string       `json:"streamingBehavior,omitempty"`  // prompt 在运行中提交时的排队行为（steer / followUp）
	CustomInstructions string       `json:"customInstructions,omitempty"` // compact 压缩附加指令
}

type piRPCResponse struct {
	ID      string          `json:"id,omitempty"`    // 对应的请求关联 ID
	Type    string          `json:"type"`            // 响应类型（恒为 "response"）
	Command string          `json:"command"`         // 响应对应的原 RPC 命令名称
	Success bool            `json:"success"`         // 命令是否执行成功
	Error   string          `json:"error,omitempty"` // 失败时返回的错误信息
	Data    json.RawMessage `json:"data,omitempty"`  // 命令成功后附带的结果载荷
}

type piExtensionUIResponse struct {
	Type      string `json:"type"`                // 固定为 "extension_ui_response"
	ID        string `json:"id"`                  // 对应的 extension_ui_request 请求 ID
	Value     string `json:"value,omitempty"`     // select、input、editor 或桥接审批回执 JSON 值
	Confirmed *bool  `json:"confirmed,omitempty"` // confirm 确认对话框的用户授权结果
	Cancelled bool   `json:"cancelled,omitempty"` // 用户取消或拒绝交互对话框时为 true
}

type piUsageCost struct {
	Input      float64 `json:"input"`      // 输入 Token 费用（美元）
	Output     float64 `json:"output"`     // 输出 Token 费用（美元）
	CacheRead  float64 `json:"cacheRead"`  // 缓存读取 Token 费用（美元）
	CacheWrite float64 `json:"cacheWrite"` // 缓存写入 Token 费用（美元）
	Total      float64 `json:"total"`      // 累计总费用（美元）
}

// UnmarshalJSON 实现 [json.Unmarshaler]，兼容解析分项费用对象或单总计浮点数值。
func (c *piUsageCost) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil
	}
	if trimmed[0] == '{' {
		type alias piUsageCost
		var a alias
		if err := json.Unmarshal(trimmed, &a); err != nil {
			return err
		}
		*c = piUsageCost(a)
		return nil
	}
	var f float64
	if err := json.Unmarshal(trimmed, &f); err != nil {
		return err
	}
	c.Total = f
	return nil
}

type piUsage struct {
	Input       uint64      `json:"input"`       // 输入 Token 数
	Output      uint64      `json:"output"`      // 输出 Token 数
	CacheRead   uint64      `json:"cacheRead"`   // 缓存读取 Token 数
	CacheWrite  uint64      `json:"cacheWrite"`  // 缓存写入 Token 数
	TotalTokens uint64      `json:"totalTokens"` // 总 Token 计数
	Cost        piUsageCost `json:"cost"`        // 费用明细或标量总额
}

func (u *piUsage) isZero() bool {
	if u == nil {
		return true
	}
	return u.Input == 0 && u.Output == 0 && u.CacheRead == 0 && u.CacheWrite == 0 && u.Cost.Total == 0
}

func (u *piUsage) toContracts() contracts.UsageTotals {
	if u == nil {
		return contracts.UsageTotals{}
	}
	return contracts.UsageTotals{
		InputTokens:      u.Input,
		OutputTokens:     u.Output,
		CacheReadTokens:  u.CacheRead,
		CacheWriteTokens: u.CacheWrite,
		CostUSD:          u.Cost.Total,
	}
}

type piAssistantMessageEvent struct {
	Type         string          `json:"type"`         // 助手流式子事件类型（text_delta、thinking_delta、toolcall_start、text_end、thinking_end、error 等）
	ContentIndex int             `json:"contentIndex"` // 当前内容块索引，用于构造确定性 ItemID
	Delta        string          `json:"delta"`        // 增量片段内容
	Content      string          `json:"content"`      // 完整内容字段
	ID           string          `json:"id"`           // 关联条目或 toolcall_start 标识
	ToolCall     *piStreamCall   `json:"toolCall"`     // toolcall_end 的完整调用
	ToolName     string          `json:"toolName"`     // 相关工具名称
	Reason       string          `json:"reason"`       // 终止或出错原因标识（如 aborted）
	Error        json.RawMessage `json:"error"`        // 错误详情字符串或 JSON 对象
}

type piMessagePayload struct {
	Role         string          `json:"role"`         // 消息角色（assistant 归集用量与错误，user 用于识别小轮边界插入消费）
	Content      json.RawMessage `json:"content"`      // 消息内容载荷（字符串或内容块数组）
	StopReason   string          `json:"stopReason"`   // 停止原因（如 stop、aborted、error）
	ErrorMessage string          `json:"errorMessage"` // 助手消息级别的错误说明
	Usage        *piUsage        `json:"usage"`        // 消息携带的累计 Token 与费用用量
}

type piEventEnvelope struct {
	Type                  string                   `json:"type"`                            // 顶层 JSONL 事件或响应类型
	ID                    string                   `json:"id,omitempty"`                    // 请求、会话或扩展 UI 请求的 ID
	Command               string                   `json:"command,omitempty"`               // 响应对应的 RPC 命令名称
	Success               bool                     `json:"success,omitempty"`               // 操作或自动重试是否成功
	Error                 string                   `json:"error,omitempty"`                 // 顶层错误文本
	Data                  json.RawMessage          `json:"data,omitempty"`                  // 响应成功时附带的 JSON 数据载荷
	Usage                 *piUsage                 `json:"usage,omitempty"`                 // 消息更新附带的用量统计
	AssistantMessageEvent *piAssistantMessageEvent `json:"assistantMessageEvent,omitempty"` // 助手增量消息内部事件
	Message               json.RawMessage          `json:"message,omitempty"`               // 消息结束或扩展 UI 请求中的文本/对象负载
	ToolCallID            string                   `json:"toolCallId,omitempty"`            // 工具调用唯一标识
	ToolName              string                   `json:"toolName,omitempty"`              // 工具名称
	Args                  json.RawMessage          `json:"args,omitempty"`                  // 工具执行输入参数 JSON
	PartialResult         json.RawMessage          `json:"partialResult,omitempty"`         // 工具执行过程中的部分输出载荷
	Result                json.RawMessage          `json:"result,omitempty"`                // 工具执行完成后的最终结果载荷
	Delta                 string                   `json:"delta,omitempty"`                 // 工具或 bash 增量输出文本
	IsError               bool                     `json:"isError,omitempty"`               // 标识工具执行结果是否为错误
	DurationMs            int64                    `json:"durationMs,omitempty"`            // 工具执行耗时（毫秒）
	Aborted               bool                     `json:"aborted,omitempty"`               // 标识 agent_settled 或 compaction_end 是否由中止引发
	WillRetry             bool                     `json:"willRetry,omitempty"`             // 标识 agent_end 后是否会进入自动重试
	Method                string                   `json:"method,omitempty"`                // extension_ui_request 的交互方法（如 confirm、select、notify、setStatus）
	Title                 string                   `json:"title,omitempty"`                 // 交互对话框标题（或 __VERDOR_APPROVAL_V1__: 审批编码载荷）
	Options               []string                 `json:"options,omitempty"`               // select 交互对话选项列表
	Placeholder           string                   `json:"placeholder,omitempty"`           // input/editor 对话框占位提示文本
	Prefill               string                   `json:"prefill,omitempty"`               // input/editor 对话框默认预填文本
	Timeout               int64                    `json:"timeout,omitempty"`               // 交互对话框超时时间
	NotifyType            string                   `json:"notifyType,omitempty"`            // notify 通知严重程度级别
	StatusKey             string                   `json:"statusKey,omitempty"`             // setStatus 键名（含 verdor-bridge-ready / verdor-bridge-state / verdor-plan-update）
	StatusText            string                   `json:"statusText,omitempty"`            // setStatus 状态文本载荷
	WidgetKey             string                   `json:"widgetKey,omitempty"`             // setWidget 键名（如 plan-todos、todos 等，design/0075）
	WidgetLines           []string                 `json:"widgetLines,omitempty"`           // setWidget 文本行数组（为空或省略表示移除该 Widget，design/0075）
	WidgetPlacement       string                   `json:"widgetPlacement,omitempty"`       // setWidget 展示位置（如 aboveEditor，design/0075）
	ExtensionPath         string                   `json:"extensionPath,omitempty"`         // 触发错误的扩展文件路径
	Event                 string                   `json:"event,omitempty"`                 // 触发扩展错误的事件钩子名称
	FinalError            string                   `json:"finalError,omitempty"`            // auto_retry_end 失败后的终态错误描述
	ErrorMessage          string                   `json:"errorMessage,omitempty"`          // compaction_end 或重试过程的错误信息
	Reason                string                   `json:"reason,omitempty"`                // compaction_start 触发原因
	Level                 string                   `json:"level,omitempty"`                 // thinking_level_changed 新思考深度
	Steering              []string                 `json:"steering,omitempty"`              // queue_update 当前挂起引导队列
	FollowUp              []string                 `json:"followUp,omitempty"`              // queue_update 当前挂起追问队列
	Name                  string                   `json:"name,omitempty"`                  // session_info_changed 新会话名称
	Attempt               int                      `json:"attempt,omitempty"`               // 重试次数
	MaxAttempts           int                      `json:"maxAttempts,omitempty"`           // 最大重试次数
	DelayMs               int64                    `json:"delayMs,omitempty"`               // 重试等待毫秒数
	Source                string                   `json:"source,omitempty"`                // summarization_retry 来源类型
}

type piModelEntry struct {
	Provider         string             `json:"provider"`                   // 模型提供商 ID
	ID               string             `json:"id"`                         // 模型 ID
	Name             string             `json:"name"`                       // 展示名称
	Reasoning        bool               `json:"reasoning"`                  // 是否支持思考链
	ThinkingLevelMap map[string]*string `json:"thinkingLevelMap,omitempty"` // Pi 运行时或 models.json 声明的每档思考映射（显式 null 表示该档禁用）
	ContextWindow    uint64             `json:"contextWindow"`              // 上下文窗口上限
	MaxTokens        uint64             `json:"maxTokens"`                  // 单轮最大输出 Token
}

type piStateResponseData struct {
	SessionID             string        `json:"sessionId"`             // 外部会话 ID
	SessionFile           string        `json:"sessionFile"`           // 外部会话 JSONL 文件路径
	SessionName           string        `json:"sessionName"`           // 可选会话展示标题
	Model                 *piModelEntry `json:"model"`                 // 当前激活模型定义
	ThinkingLevel         string        `json:"thinkingLevel"`         // 当前思考深度
	SteeringMode          string        `json:"steeringMode"`          // 当前 steering 队列模式（one-at-a-time / all）
	FollowUpMode          string        `json:"followUpMode"`          // 当前 followUp 队列模式（one-at-a-time / all）
	AutoCompactionEnabled *bool         `json:"autoCompactionEnabled"` // 是否启用自动上下文压缩
}

type piSessionStatsData struct {
	ContextUsage *struct {
		Tokens        *uint64  `json:"tokens"`
		ContextWindow uint64   `json:"contextWindow"`
		Percent       *float64 `json:"percent"`
	} `json:"contextUsage"`
}

type piCommandEntry struct {
	Name        string `json:"name"`
	Description string `json:"description"`
	Source      string `json:"source"`
}

type piForkMessageEntry struct {
	EntryID string `json:"entryId"`
	Text    string `json:"text"`
}

type piTreeEntry struct {
	ID        string `json:"id"`
	ParentID  string `json:"parentId"`
	Timestamp string `json:"timestamp"`
	Type      string `json:"type"`
}

type piTreeNode struct {
	Entry    piTreeEntry  `json:"entry"`
	Children []piTreeNode `json:"children"`
}

const piBridgeApprovalPrefix = "__VERDOR_APPROVAL_V1__:"

type piBridgeReadyPayload struct {
	ProtocolVersion   int    `json:"protocolVersion"`
	MCPRegistered     bool   `json:"mcpRegistered"`
	HasToolCallHook   bool   `json:"hasToolCallHook"`
	HasSetActiveTools bool   `json:"hasSetActiveTools"`
	Mode              string `json:"mode"`
}

type piBridgeStatePayload struct {
	Mode            string `json:"mode"`
	ActiveToolCount int    `json:"activeToolCount"`
}

type piBridgeApprovalPayload struct {
	ToolCallID      string          `json:"toolCallId"`
	ToolName        string          `json:"toolName"`
	Input           json.RawMessage `json:"input"`
	Reason          string          `json:"reason"`
	SupportsRewrite bool            `json:"supportsRewrite"`
}

type piBridgeApprovalReceipt struct {
	Decision     string          `json:"decision"`
	UpdatedInput json.RawMessage `json:"updatedInput,omitempty"`
	Reason       string          `json:"reason,omitempty"`
}

// ==============================
// 私有 JSON 载荷与模型格式转换辅助
// ==============================

func splitPiCompositeModel(provider, modelID string) (string, string) {
	p := strings.TrimSpace(provider)
	m := strings.TrimSpace(modelID)
	if m == "" {
		return p, ""
	}
	if p == "" {
		if left, right, ok := strings.Cut(m, "/"); ok {
			l := strings.TrimSpace(left)
			r := strings.TrimSpace(right)
			if l != "" && r != "" {
				p = l
				m = r
			}
		}
	}
	return p, modelid.StripProviderPrefix(p, m)
}

func formatPiCompositeModel(provider, modelID string) string {
	p, m := splitPiCompositeModel(provider, modelID)
	if m == "" {
		return ""
	}
	if p != "" {
		return p + "/" + m
	}
	return m
}

func extractPiStringJSON(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return ""
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err == nil {
			return s
		}
	}
	return ""
}

func extractPiErrorMessage(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return ""
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err == nil {
			return s
		}
	}
	var obj struct {
		ErrorMessage string `json:"errorMessage"`
		Message      string `json:"message"`
	}
	if err := json.Unmarshal(trimmed, &obj); err == nil {
		if obj.ErrorMessage != "" {
			return obj.ErrorMessage
		}
		if obj.Message != "" {
			return obj.Message
		}
	}
	return string(trimmed)
}

func extractPiToolText(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return ""
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err == nil {
			return s
		}
	}
	var obj struct {
		Content []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
		Text   string `json:"text"`
		Output string `json:"output"`
	}
	if err := json.Unmarshal(trimmed, &obj); err == nil {
		if len(obj.Content) > 0 {
			var b strings.Builder
			for _, part := range obj.Content {
				if part.Text != "" {
					b.WriteString(part.Text)
				}
			}
			if b.Len() > 0 {
				return b.String()
			}
		}
		if obj.Text != "" {
			return obj.Text
		}
		if obj.Output != "" {
			return obj.Output
		}
	}
	return string(trimmed)
}
