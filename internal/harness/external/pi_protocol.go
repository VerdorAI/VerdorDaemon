package external

import (
	"bytes"
	"encoding/json"
	"strings"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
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
	Type               string       `json:"type"`                         // RPC 命令类型（如 get_state、get_available_models、compact、prompt、steer、follow_up、abort、set_model）
	Message            string       `json:"message,omitempty"`            // prompt、steer 或 follow_up 的消息文本
	Images             []piRPCImage `json:"images,omitempty"`             // 随 prompt 附带的多模态图像列表
	Provider           string       `json:"provider,omitempty"`           // set_model 目标模型提供商 ID
	ModelID            string       `json:"modelId,omitempty"`            // set_model 目标模型 ID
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
	Value     string `json:"value,omitempty"`     // select、input 或 editor 对话框选中或输入的值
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
	Type         string          `json:"type"`         // 助手流式子事件类型（text_delta、thinking_delta、error 等）
	ContentIndex int             `json:"contentIndex"` // 当前内容块索引，用于构造确定性 ItemID
	Delta        string          `json:"delta"`        // 增量片段内容
	Content      string          `json:"content"`      // 完整内容字段
	ID           string          `json:"id"`           // 关联条目 ID
	ToolName     string          `json:"toolName"`     // 相关工具名称
	Reason       string          `json:"reason"`       // 终止或出错原因标识（如 aborted）
	Error        json.RawMessage `json:"error"`        // 错误详情字符串或 JSON 对象
}

type piMessagePayload struct {
	Role         string   `json:"role"`         // 消息角色（仅 assistant 会进入用量与错误归集）
	StopReason   string   `json:"stopReason"`   // 停止原因（如 stop、aborted、error）
	ErrorMessage string   `json:"errorMessage"` // 助手消息级别的错误说明
	Usage        *piUsage `json:"usage"`        // 消息携带的累计 Token 与费用用量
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
	Aborted               bool                     `json:"aborted,omitempty"`               // 标识 agent_settled 是否由中止引发
	WillRetry             bool                     `json:"willRetry,omitempty"`             // 标识 agent_end 后是否会进入自动重试
	Method                string                   `json:"method,omitempty"`                // extension_ui_request 的交互方法（如 confirm、select、notify）
	Title                 string                   `json:"title,omitempty"`                 // 交互对话框标题
	Options               []string                 `json:"options,omitempty"`               // select 交互对话选项列表
	Placeholder           string                   `json:"placeholder,omitempty"`           // input/editor 对话框占位提示文本
	Prefill               string                   `json:"prefill,omitempty"`               // input/editor 对话框默认预填文本
	Timeout               int64                    `json:"timeout,omitempty"`               // 交互对话框超时时间
	NotifyType            string                   `json:"notifyType,omitempty"`            // notify 通知严重程度级别
	ExtensionPath         string                   `json:"extensionPath,omitempty"`         // 触发错误的扩展文件路径
	Event                 string                   `json:"event,omitempty"`                 // 触发扩展错误的事件钩子名称
	FinalError            string                   `json:"finalError,omitempty"`            // auto_retry_end 失败后的终态错误描述
	ErrorMessage          string                   `json:"errorMessage,omitempty"`          // compaction_end 或重试过程的错误信息
	Reason                string                   `json:"reason,omitempty"`                // compaction_start 触发原因
}

// ==============================
// 私有 JSON 载荷提取与规范化转换
// ==============================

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
