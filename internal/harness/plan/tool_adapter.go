package plan

import (
	"bytes"
	"encoding/json"
	"strconv"
	"strings"
)

// ==============================
// 导出通用工具计划提取函数
// ==============================

// IsPlanToolName 判断工具名是否属于支持结构化步骤提取的计划/待办工具（design/0075）。
//
// 兼容带 `mcp__<server>__` 或 `<namespace>.` 前缀的形式，精确识别 update_steps、set_steps、
// update_plan、plan_update、TodoWrite、todo_write、write_todos、set_plan 与 todo。
func IsPlanToolName(toolName string) bool {
	switch extractToolBaseName(toolName) {
	case "update_steps", "updatesteps",
		"set_steps", "setsteps",
		"update_plan", "updateplan",
		"plan_update", "planupdate",
		"todowrite", "todo_write",
		"write_todos", "writetodos",
		"set_plan", "setplan",
		"todo":
		return true
	default:
		return false
	}
}

// ParseToolPlan 从受识别计划工具的完整入参或返回 JSON 中提取规范化 [Snapshot]（design/0075）。
//
// 严格仅解析闭合合法 JSON（不消费未闭合流式碎片），兼容 steps、entries、plan、todos 与
// Pi todo.ts 的 details.todos 嵌套形态；完整保留五态枚举、多并行 in_progress、
// activeForm/active_label、description、priority、blockedBy/blocked_by、owner 与 explanation。
// 显式空数组返回合法空 Entries 快照，供 [Tracker.ApplyReplace] 执行 M06 清空。
func ParseToolPlan(subagentID, turnID, toolName string, rawInput, rawOutput []byte, nowMs int64) (Snapshot, bool) {
	if !IsPlanToolName(toolName) {
		return Snapshot{}, false
	}

	// 优先检查 rawOutput（兼容 Pi todo.ts 等仅在返回 details.todos 中给出权威全量快照的工具），
	// 未命中时再回退解析 rawInput。
	if snap, ok := parseToolPlanPayload(subagentID, turnID, rawOutput, nowMs); ok {
		return snap, true
	}
	if snap, ok := parseToolPlanPayload(subagentID, turnID, rawInput, nowMs); ok {
		return snap, true
	}
	return Snapshot{}, false
}

// ==============================
// 私有 JSON 提取与字段解析辅助函数
// ==============================

func extractToolBaseName(toolName string) string {
	s := strings.TrimSpace(toolName)
	if s == "" {
		return ""
	}
	if idx := strings.LastIndex(s, "__"); idx >= 0 && idx+2 < len(s) {
		s = s[idx+2:]
	}
	if idx := strings.LastIndexAny(s, "./:"); idx >= 0 && idx+1 < len(s) {
		s = s[idx+1:]
	}
	return strings.ToLower(strings.TrimSpace(s))
}

func parseToolPlanPayload(subagentID, turnID string, raw []byte, nowMs int64) (Snapshot, bool) {
	obj, ok := parseJSONObject(raw)
	if !ok {
		return Snapshot{}, false
	}

	rawList, metaObj, found := findPlanListField(obj)
	if !found {
		return Snapshot{}, false
	}
	entries, valid := parseEntryListJSON(rawList, false)
	if !valid {
		return Snapshot{}, false
	}

	planID := firstNonEmptyStringField(metaObj, "planId", "plan_id")
	if planID == "" {
		planID = firstNonEmptyStringField(obj, "planId", "plan_id")
	}
	title := firstNonEmptyStringField(metaObj, "title")
	if title == "" {
		title = firstNonEmptyStringField(obj, "title")
	}
	explanation := firstNonEmptyStringField(metaObj, "explanation")
	if explanation == "" {
		explanation = firstNonEmptyStringField(obj, "explanation")
	}

	if entries == nil {
		entries = []Entry{}
	}
	snap := Snapshot{
		PlanID:        normalizePlanID(planID),
		SubagentID:    strings.TrimSpace(subagentID),
		Kind:          KindChecklist,
		Title:         title,
		Explanation:   explanation,
		Entries:       entries,
		TurnID:        strings.TrimSpace(turnID),
		Source:        SourceToolStructured,
		UpdatedUnixMs: nowMs,
	}
	norm := normalizeSnapshot(snap)
	if norm.Entries == nil {
		norm.Entries = []Entry{}
	}
	return norm, true
}

func findPlanListField(obj map[string]json.RawMessage) (json.RawMessage, map[string]json.RawMessage, bool) {
	if rawDetails, exists := lookupFieldCI(obj, "details"); exists {
		if detailsObj, ok := parseJSONObject(rawDetails); ok {
			if rawList, ok := lookupFieldCI(detailsObj, "todos", "steps", "entries", "plan"); ok {
				return rawList, detailsObj, true
			}
		}
	}
	if rawList, exists := lookupFieldCI(obj, "steps", "entries", "plan", "todos"); exists {
		return rawList, obj, true
	}
	return nil, nil, false
}

func parseJSONObject(raw []byte) (map[string]json.RawMessage, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) < 2 || trimmed[0] != '{' || trimmed[len(trimmed)-1] != '}' {
		return nil, false
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &obj); err != nil || obj == nil {
		return nil, false
	}
	return obj, true
}

func parseEntryListJSON(raw json.RawMessage, skipDeleted bool) ([]Entry, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) < 2 || trimmed[0] != '[' || trimmed[len(trimmed)-1] != ']' {
		return nil, false
	}
	var rawItems []json.RawMessage
	if err := json.Unmarshal(trimmed, &rawItems); err != nil {
		return nil, false
	}
	if len(rawItems) == 0 {
		return []Entry{}, true
	}

	entries := make([]Entry, 0, len(rawItems))
	validItems := 0
	for _, itemRaw := range rawItems {
		entry, skipped, ok := parseSingleEntryJSON(itemRaw, skipDeleted)
		if !ok {
			continue
		}
		validItems++
		if skipped {
			continue
		}
		if entry.ID == "" {
			entry.ID = strconv.Itoa(len(entries) + 1)
		}
		entries = append(entries, normalizeEntry(entry))
	}
	if validItems == 0 {
		return nil, false
	}
	return entries, true
}

func parseSingleEntryJSON(raw json.RawMessage, skipDeleted bool) (entry Entry, skipped bool, ok bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return Entry{}, false, false
	}
	if trimmed[0] == '"' {
		var text string
		if err := json.Unmarshal(trimmed, &text); err != nil {
			return Entry{}, false, false
		}
		text = strings.TrimSpace(text)
		if text == "" {
			return Entry{}, false, false
		}
		return Entry{
			Content: text,
			Status:  StatusPending,
		}, false, true
	}

	obj, isObj := parseJSONObject(trimmed)
	if !isObj {
		return Entry{}, false, false
	}

	rawStatus := firstNonEmptyStringField(obj, "status", "state")
	if skipDeleted && isDeletedStatus(rawStatus) {
		return Entry{}, true, true
	}

	content := firstNonEmptyStringField(obj, "content", "title", "step", "subject", "text", "label")
	activeLabel := firstNonEmptyStringField(obj, "activeForm", "active_form", "activeLabel", "active_label")
	if content == "" {
		content = activeLabel
	}
	if content == "" {
		return Entry{}, false, false
	}

	status := StatusPending
	if rawStatus != "" {
		status = NormalizeStatus(rawStatus)
	} else if doneVal, hasBool := lookupBoolField(obj, "done", "completed"); hasBool {
		if doneVal {
			status = StatusCompleted
		} else {
			status = StatusPending
		}
	}

	return Entry{
		ID:          firstNonEmptyStringField(obj, "id", "taskId", "task_id"),
		Content:     content,
		ActiveLabel: activeLabel,
		Description: firstNonEmptyStringField(obj, "description"),
		Status:      status,
		Priority:    firstNonEmptyStringField(obj, "priority"),
		BlockedBy:   extractStringSliceField(obj, "blockedBy", "blocked_by"),
		Owner:       firstNonEmptyStringField(obj, "owner"),
	}, false, true
}

func lookupFieldCI(obj map[string]json.RawMessage, keys ...string) (json.RawMessage, bool) {
	for _, want := range keys {
		if val, ok := obj[want]; ok {
			return val, true
		}
	}
	for _, want := range keys {
		for k, val := range obj {
			if strings.EqualFold(k, want) {
				return val, true
			}
		}
	}
	return nil, false
}

func lookupStringField(obj map[string]json.RawMessage, keys ...string) (string, bool) {
	raw, exists := lookupFieldCI(obj, keys...)
	if !exists {
		return "", false
	}
	return decodeJSONScalarString(raw)
}

func firstNonEmptyStringField(obj map[string]json.RawMessage, keys ...string) string {
	for _, key := range keys {
		raw, exists := lookupFieldCI(obj, key)
		if !exists {
			continue
		}
		if val, ok := decodeJSONScalarString(raw); ok {
			if trimmed := strings.TrimSpace(val); trimmed != "" {
				return trimmed
			}
		}
	}
	return ""
}

func decodeJSONScalarString(raw json.RawMessage) (string, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return "", false
	}
	var s string
	if err := json.Unmarshal(trimmed, &s); err == nil {
		return s, true
	}
	var num json.Number
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	if err := dec.Decode(&num); err == nil && num.String() != "" {
		return num.String(), true
	}
	return "", false
}

func lookupBoolField(obj map[string]json.RawMessage, keys ...string) (bool, bool) {
	raw, exists := lookupFieldCI(obj, keys...)
	if !exists {
		return false, false
	}
	var b bool
	if err := json.Unmarshal(raw, &b); err != nil {
		return false, false
	}
	return b, true
}

func lookupStringSliceField(obj map[string]json.RawMessage, keys ...string) ([]string, bool) {
	raw, exists := lookupFieldCI(obj, keys...)
	if !exists {
		return nil, false
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, false
	}
	var rawItems []json.RawMessage
	if err := json.Unmarshal(trimmed, &rawItems); err != nil {
		return nil, false
	}
	out := make([]string, 0, len(rawItems))
	for _, item := range rawItems {
		if val, ok := decodeJSONScalarString(item); ok {
			if v := strings.TrimSpace(val); v != "" {
				out = append(out, v)
			}
		}
	}
	return normalizeStringList(out, MaxTitleRunes), true
}

func extractStringSliceField(obj map[string]json.RawMessage, keys ...string) []string {
	items, ok := lookupStringSliceField(obj, keys...)
	if !ok {
		return nil
	}
	return items
}
