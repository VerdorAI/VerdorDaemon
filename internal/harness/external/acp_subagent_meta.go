package external

import (
	"bytes"
	"encoding/json"
	"strings"

	acp "github.com/coder/acp-go-sdk"
)

// ==============================
// 私有 ACP 子代理元数据解码与识别辅助
// ==============================

// claudeCodeMetaInfo 保存从 ACP `_meta.claudeCode` 中提取的厂商兼容子代理归属与异步响应元数据。
type claudeCodeMetaInfo struct {
	IsSubagent      bool   // 标识当前事件或工具调用是否归属子代理上下文
	ParentToolUseID string // 嵌套子代理事件关联的父级工具调用 ID
	IsAsync         bool   // 标识后台异步派生的子代理工具响应
	AgentID         string // 厂商元数据中携带的子代理标识
}

type rawClaudeCodeToolResponse struct {
	IsAsync *bool  `json:"isAsync"` // 标识工具是否以异步后台子代理方式启动
	AgentID string `json:"agentId"` // 后台子代理标识
}

type rawClaudeCodeMeta struct {
	Subagent        *bool                      `json:"subagent"`        // 标识工具调用是否派生子代理上下文
	ParentToolUseID string                     `json:"parentToolUseId"` // 嵌套子代理事件的父级工具调用 ID
	ToolResponse    *rawClaudeCodeToolResponse `json:"toolResponse"`    // 可选异步工具响应元数据
}

// extractClaudeCodeMeta 按内层 inner 优先、回退外层 outer（[acp.SessionNotification].Meta）的顺序，
// 从 `_meta.claudeCode` 中解码子代理归属与异步响应字段。
func extractClaudeCodeMeta(outer acp.Meta, inner acp.Meta) claudeCodeMetaInfo {
	outerRaw, hasOuter := decodeRawClaudeCodeMeta(outer)
	innerRaw, hasInner := decodeRawClaudeCodeMeta(inner)
	if !hasOuter && !hasInner {
		return claudeCodeMetaInfo{}
	}

	var info claudeCodeMetaInfo
	switch {
	case hasInner && innerRaw.Subagent != nil:
		info.IsSubagent = *innerRaw.Subagent
	case hasOuter && outerRaw.Subagent != nil:
		info.IsSubagent = *outerRaw.Subagent
	}

	if hasInner {
		info.ParentToolUseID = strings.TrimSpace(innerRaw.ParentToolUseID)
	}
	if info.ParentToolUseID == "" && hasOuter {
		info.ParentToolUseID = strings.TrimSpace(outerRaw.ParentToolUseID)
	}

	switch {
	case hasInner && innerRaw.ToolResponse != nil && innerRaw.ToolResponse.IsAsync != nil:
		info.IsAsync = *innerRaw.ToolResponse.IsAsync
	case hasOuter && outerRaw.ToolResponse != nil && outerRaw.ToolResponse.IsAsync != nil:
		info.IsAsync = *outerRaw.ToolResponse.IsAsync
	}

	if hasInner && innerRaw.ToolResponse != nil {
		info.AgentID = strings.TrimSpace(innerRaw.ToolResponse.AgentID)
	}
	if info.AgentID == "" && hasOuter && outerRaw.ToolResponse != nil {
		info.AgentID = strings.TrimSpace(outerRaw.ToolResponse.AgentID)
	}

	return info
}

// extractClaudeCodeMetaFromPatch 先解包 [acp.Patch] 承载的内层元数据，
// 再按内层优先、回退外层 outer 的顺序委派给 [extractClaudeCodeMeta]。
func extractClaudeCodeMetaFromPatch(outer acp.Meta, patch acp.Patch[acp.Meta]) claudeCodeMetaInfo {
	inner, ok := patch.Value()
	if !ok {
		inner = nil
	}
	return extractClaudeCodeMeta(outer, inner)
}

func decodeRawClaudeCodeMeta(meta acp.Meta) (rawClaudeCodeMeta, bool) {
	if len(meta) == 0 {
		return rawClaudeCodeMeta{}, false
	}
	var raw rawClaudeCodeMeta
	if err := meta.Get("claudeCode", &raw); err != nil {
		return rawClaudeCodeMeta{}, false
	}
	return raw, true
}

// extractLinkedSubagentID 遍历工具调用内容切片，提取首个非空的 L1 SessionReference 子代理 ID。
func extractLinkedSubagentID(content []acp.ToolCallContent) string {
	for _, item := range content {
		if item.Session == nil {
			continue
		}
		if id := strings.TrimSpace(string(item.Session.SessionId)); id != "" {
			return id
		}
	}
	return ""
}

// isHeuristicSubagentTool 依据已知委派工具名称与入参特征执行 L3 启发式识别。
// 支持直接工具名、带命名空间前缀形式（如 `default_api:invoke_subagent`、`collaboration.spawn_agent`、`mcp__verdor__spawn_subsession`）
// 以及 ACP Title 前导动词形式（如 `Run invoke_subagent`、`Call spawn_agent`），
// 命中 `invoke_subagent`、`browser_subagent`、`spawn_agent`、`spawn_subsession`、`create_subsession`、`create_sub_session`、
// `codebase_investigator`、`subagent`、`sub_agent`、`task`，或 `agent` / `swarm(action="add")` 且 rawInput 包含有效委派参数时返回 true。
func isHeuristicSubagentTool(name, title string, rawInput json.RawMessage) bool {
	if matchesHeuristicSubagentCandidate(normalizeHeuristicToolName(name), rawInput) {
		return true
	}
	if cand := extractTitleToolCandidate(title); cand != "" {
		return matchesHeuristicSubagentCandidate(normalizeHeuristicToolName(cand), rawInput)
	}
	return false
}

func normalizeHeuristicToolName(raw string) string {
	candidate := strings.ToLower(strings.TrimSpace(raw))
	if candidate == "" {
		return ""
	}
	if strings.HasPrefix(candidate, "mcp_verdor-core_") {
		candidate = strings.TrimLeft(candidate[len("mcp_verdor-core_"):], "_")
	}
	if idx := strings.LastIndex(candidate, "__"); idx >= 0 && idx+2 < len(candidate) {
		candidate = candidate[idx+2:]
	}
	if idx := strings.LastIndexAny(candidate, ".:/"); idx >= 0 && idx+1 < len(candidate) {
		candidate = candidate[idx+1:]
	}
	return strings.TrimSpace(candidate)
}

func matchesHeuristicSubagentCandidate(candidate string, rawInput json.RawMessage) bool {
	switch candidate {
	case "invoke_subagent",
		"browser_subagent",
		"spawn_agent",
		"spawn_subsession",
		"create_subsession",
		"create_sub_session",
		"codebase_investigator",
		"subagent",
		"sub_agent",
		"task":
		return true
	case "agent":
		return hasHeuristicSubagentInputField(rawInput)
	case "swarm":
		return hasSwarmAddAction(rawInput)
	default:
		return false
	}
}

func extractTitleToolCandidate(title string) string {
	fields := strings.Fields(strings.TrimSpace(title))
	if len(fields) == 0 {
		return ""
	}
	first := strings.ToLower(strings.TrimRight(fields[0], ":;,"))
	if len(fields) >= 2 && (first == "run" || first == "call" || first == "execute" || first == "invoke") {
		if second := strings.ToLower(strings.TrimRight(fields[1], ":;,")); second != "" {
			return second
		}
	}
	return first
}

func hasSwarmAddAction(rawInput json.RawMessage) bool {
	trimmed := bytes.TrimSpace(rawInput)
	if len(trimmed) < 2 || trimmed[0] != '{' {
		return false
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &obj); err != nil || len(obj) == 0 {
		return false
	}
	return strings.EqualFold(readJSONStringField(obj, "action", "Action"), "add")
}

func hasHeuristicSubagentInputField(rawInput json.RawMessage) bool {
	trimmed := bytes.TrimSpace(rawInput)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return false
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &obj); err != nil || len(obj) == 0 {
		return false
	}
	for _, key := range []string{"subagent_type", "prompt", "Prompt", "Role", "role", "TypeName", "type_name"} {
		val, ok := obj[key]
		if !ok {
			continue
		}
		if cleaned := bytes.TrimSpace(val); len(cleaned) > 0 && !bytes.Equal(cleaned, []byte("null")) {
			return true
		}
	}
	return false
}

// decodeACPSubagentState 解码 [acp.StateUpdate] 多层联合体，返回规范化状态字符串与细分 idle 结束原因。
func decodeACPSubagentState(st acp.StateUpdate) (state string, idleReason string) {
	switch {
	case st.Running != nil:
		return "running", ""
	case st.Idle != nil:
		return "idle", decodeACPSubagentIdleReason(st.Idle)
	case st.RequiresAction != nil:
		return "requires_action", ""
	case st.Unknown != nil:
		return "unknown", ""
	case st.Other != nil:
		return strings.TrimSpace(st.Other.State), ""
	default:
		return "", ""
	}
}

func decodeACPSubagentIdleReason(idle *acp.StateUpdateIdle) string {
	if idle == nil {
		return ""
	}
	switch {
	case idle.EndTurn != nil:
		return "end_turn"
	case idle.MaxTokens != nil:
		return "max_tokens"
	case idle.MaxTurnRequests != nil:
		return "max_turn_requests"
	case idle.Refusal != nil:
		return "refusal"
	case idle.Cancelled != nil:
		return "cancelled"
	case idle.Error != nil:
		return "error"
	case idle.Other != nil:
		return strings.TrimSpace(idle.Other.StopReason)
	case idle.None != nil:
		return ""
	default:
		return ""
	}
}
