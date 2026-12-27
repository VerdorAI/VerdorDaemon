package plan

import (
	"regexp"
	"strconv"
	"strings"
	"sync"
)

// ==============================
// 导出 Claude 增量任务归约器
// ==============================

// ClaudeTaskTracker 为 Claude Code 与 pi-tasks 的双轨任务工具提供有状态增量归约器（design/0075）。
//
// 同时支持旧版 TodoWrite 全量替换与现代 TaskCreate / TaskUpdate / TaskList 增量 CRUD 状态机，
// 包括乐观建项（`pending:<toolCallID>`）、异步回填真实 taskId、失败回滚、deleted 逻辑删除、
// 乱序占位合并与休眠唤醒基线预热（[ClaudeTaskTracker.Seed]）。全部导出方法均并发安全。
type ClaudeTaskTracker struct {
	mu     sync.Mutex
	scopes map[string]*claudeScopeState
	seq    uint64
}

// NewClaudeTaskTracker 创建一个空的并发安全 [ClaudeTaskTracker] 实例。
func NewClaudeTaskTracker() *ClaudeTaskTracker {
	return &ClaudeTaskTracker{
		scopes: make(map[string]*claudeScopeState),
	}
}

// Seed 为指定子代理或主会话（subagentID 为空）预热基线任务条目列表。
// 供休眠唤醒、--resume 或 Rollback/Redo 恢复后直接承接增量 TaskUpdate 使用，避免覆盖丢失既有任务。
func (c *ClaudeTaskTracker) Seed(subagentID string, entries []Entry) {
	c.mu.Lock()
	defer c.mu.Unlock()

	scopeKey := strings.TrimSpace(subagentID)
	if len(entries) == 0 {
		delete(c.scopes, scopeKey)
		return
	}

	st := newClaudeScopeState()
	for i, raw := range entries {
		e := normalizeEntry(raw.Clone())
		if e.ID == "" {
			e.ID = strconv.Itoa(i + 1)
		}
		if _, exists := st.tasks[e.ID]; exists {
			st.tasks[e.ID] = e
			continue
		}
		st.order = append(st.order, e.ID)
		st.tasks[e.ID] = e
	}
	c.scopes[scopeKey] = st
}

// Reset 清空全部分域的内部任务列表与在途乐观建项映射。
func (c *ClaudeTaskTracker) Reset() {
	c.mu.Lock()
	defer c.mu.Unlock()

	clear(c.scopes)
}

// HandleToolStart 处理工具调用开始阶段的完整入参载荷。
//
// 识别 TodoWrite、TaskCreate、TaskUpdate 与 TaskList；未识别工具返回 recognized=false。
// 若 rawInput 为不完整或非法 JSON，静默返回 (nil, false, true) 且保持既有状态完好。
func (c *ClaudeTaskTracker) HandleToolStart(subagentID, toolCallID, toolName string, rawInput []byte) (entries []Entry, changed bool, recognized bool) {
	kind := classifyClaudeTool(toolName)
	if kind == claudeToolUnknown {
		return nil, false, false
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	scopeKey := strings.TrimSpace(subagentID)
	switch kind {
	case claudeToolTodoWrite:
		return c.handleTodoWriteLocked(scopeKey, rawInput)
	case claudeToolTaskCreate:
		return c.handleTaskCreateStartLocked(scopeKey, strings.TrimSpace(toolCallID), rawInput)
	case claudeToolTaskUpdate:
		return c.handleTaskUpdateStartLocked(scopeKey, rawInput)
	case claudeToolTaskList:
		return nil, false, true
	default:
		return nil, false, false
	}
}

// HandleToolResult 处理工具执行结束阶段的返回载荷，完成异步 ID 回填、错误回滚与全量对账。
//
//   - TaskCreate：isError 为 true 时删除 `pending:<toolCallID>` 乐观条目并回滚；
//     成功时优先从 rawToolUseResult，其次从 outputText 正则 `Task #(\S+)` 提取真实 taskId 并原子重绑；
//   - TaskList：非错误时尝试解析 rawToolUseResult 或 outputText 中的 JSON 任务列表执行权威全量对账；
//   - TodoWrite / TaskUpdate：保持幂等，不重复变更状态。
func (c *ClaudeTaskTracker) HandleToolResult(subagentID, toolCallID, toolName string, rawToolUseResult []byte, outputText string, isError bool) (entries []Entry, changed bool, recognized bool) {
	kind := classifyClaudeTool(toolName)
	if kind == claudeToolUnknown {
		return nil, false, false
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	scopeKey := strings.TrimSpace(subagentID)
	switch kind {
	case claudeToolTaskCreate:
		return c.handleTaskCreateResultLocked(scopeKey, strings.TrimSpace(toolCallID), rawToolUseResult, outputText, isError)
	case claudeToolTaskList:
		return c.handleTaskListResultLocked(scopeKey, rawToolUseResult, outputText, isError)
	case claudeToolTodoWrite, claudeToolTaskUpdate:
		return nil, false, true
	default:
		return nil, false, false
	}
}

// ==============================
// 私有状态结构与工具归约实现
// ==============================

type claudeToolKind int

const (
	claudeToolUnknown claudeToolKind = iota
	claudeToolTodoWrite
	claudeToolTaskCreate
	claudeToolTaskUpdate
	claudeToolTaskList
)

type claudeScopeState struct {
	order        []string
	tasks        map[string]Entry
	pendingMap   map[string]string // toolCallID -> "pending:<toolCallID>"
	placeholders map[string]bool   // 记录由乱序 TaskUpdate 提前创建的占位 ID
}

func newClaudeScopeState() *claudeScopeState {
	return &claudeScopeState{
		tasks:        make(map[string]Entry),
		pendingMap:   make(map[string]string),
		placeholders: make(map[string]bool),
	}
}

func (c *ClaudeTaskTracker) scopeLocked(scopeKey string) *claudeScopeState {
	st, ok := c.scopes[scopeKey]
	if !ok {
		st = newClaudeScopeState()
		c.scopes[scopeKey] = st
	}
	return st
}

func (st *claudeScopeState) snapshotEntries() []Entry {
	if st == nil || len(st.order) == 0 {
		return []Entry{}
	}
	out := make([]Entry, 0, len(st.order))
	for _, id := range st.order {
		if e, ok := st.tasks[id]; ok {
			out = append(out, e.Clone())
		}
	}
	return out
}

func (st *claudeScopeState) removeID(id string) bool {
	if _, exists := st.tasks[id]; !exists {
		return false
	}
	delete(st.tasks, id)
	delete(st.placeholders, id)
	for i, existingID := range st.order {
		if existingID == id {
			st.order = append(st.order[:i], st.order[i+1:]...)
			break
		}
	}
	return true
}

var claudeTaskIDRegex = regexp.MustCompile(`(?i)\bTask\s+#(\S+)`)

func classifyClaudeTool(toolName string) claudeToolKind {
	base := extractToolBaseName(toolName)
	switch base {
	case "todowrite", "todo_write":
		return claudeToolTodoWrite
	case "taskcreate", "task_create":
		return claudeToolTaskCreate
	case "taskupdate", "task_update":
		return claudeToolTaskUpdate
	case "tasklist", "task_list":
		return claudeToolTaskList
	default:
		return claudeToolUnknown
	}
}

func (c *ClaudeTaskTracker) handleTodoWriteLocked(scopeKey string, rawInput []byte) ([]Entry, bool, bool) {
	obj, ok := parseJSONObject(rawInput)
	if !ok {
		return nil, false, true
	}
	rawTodos, exists := lookupFieldCI(obj, "todos")
	if !exists {
		return nil, false, true
	}
	parsed, valid := parseEntryListJSON(rawTodos, false)
	if !valid {
		return nil, false, true
	}

	prev := c.scopes[scopeKey].snapshotEntries()
	st := newClaudeScopeState()
	for i, item := range parsed {
		if item.ID == "" {
			item.ID = strconv.Itoa(i + 1)
		}
		if _, dup := st.tasks[item.ID]; dup {
			st.tasks[item.ID] = item
			continue
		}
		st.order = append(st.order, item.ID)
		st.tasks[item.ID] = item
	}
	if len(st.order) == 0 {
		delete(c.scopes, scopeKey)
	} else {
		c.scopes[scopeKey] = st
	}
	next := st.snapshotEntries()
	if entriesEqual(prev, next) {
		return nil, false, true
	}
	return next, true, true
}

func (c *ClaudeTaskTracker) handleTaskCreateStartLocked(scopeKey, toolCallID string, rawInput []byte) ([]Entry, bool, bool) {
	obj, ok := parseJSONObject(rawInput)
	if !ok {
		return nil, false, true
	}
	subject := firstNonEmptyStringField(obj, "subject", "title", "content")
	description := firstNonEmptyStringField(obj, "description")
	activeLabel := firstNonEmptyStringField(obj, "activeForm", "active_form", "activeLabel", "active_label")
	content := subject
	if content == "" {
		content = activeLabel
	}
	if content == "" {
		content = description
	}
	if content == "" {
		return nil, false, true
	}

	status := StatusPending
	if rawStatus := firstNonEmptyStringField(obj, "status"); rawStatus != "" {
		status = NormalizeStatus(rawStatus)
	}

	blockedBy := mergeStringLists(
		extractStringSliceField(obj, "blockedBy", "blocked_by"),
		extractStringSliceField(obj, "addBlockedBy", "add_blocked_by"),
	)

	st := c.scopeLocked(scopeKey)
	prev := st.snapshotEntries()

	var optID string
	if toolCallID != "" {
		if existingOpt, exists := st.pendingMap[toolCallID]; exists {
			optID = existingOpt
		} else {
			optID = "pending:" + toolCallID
			st.pendingMap[toolCallID] = optID
		}
	} else {
		c.seq++
		optID = "pending:auto-" + strconv.FormatUint(c.seq, 10)
	}

	entry := normalizeEntry(Entry{
		ID:          optID,
		Content:     content,
		ActiveLabel: activeLabel,
		Description: description,
		Status:      status,
		Priority:    firstNonEmptyStringField(obj, "priority"),
		BlockedBy:   blockedBy,
		Owner:       firstNonEmptyStringField(obj, "owner"),
	})

	if _, exists := st.tasks[optID]; !exists {
		st.order = append(st.order, optID)
	}
	st.tasks[optID] = entry

	next := st.snapshotEntries()
	if entriesEqual(prev, next) {
		return nil, false, true
	}
	return next, true, true
}

func (c *ClaudeTaskTracker) handleTaskUpdateStartLocked(scopeKey string, rawInput []byte) ([]Entry, bool, bool) {
	obj, ok := parseJSONObject(rawInput)
	if !ok {
		return nil, false, true
	}
	taskID := firstNonEmptyStringField(obj, "taskId", "task_id", "id")
	if taskID == "" {
		return nil, false, true
	}

	rawStatus, hasStatus := lookupStringField(obj, "status")
	if hasStatus && isDeletedStatus(rawStatus) {
		st, exists := c.scopes[scopeKey]
		if !exists || !st.removeID(taskID) {
			return nil, false, true
		}
		if len(st.order) == 0 && len(st.pendingMap) == 0 {
			delete(c.scopes, scopeKey)
			return []Entry{}, true, true
		}
		return st.snapshotEntries(), true, true
	}

	st := c.scopeLocked(scopeKey)
	prev := st.snapshotEntries()

	entry, exists := st.tasks[taskID]
	if !exists {
		subject := firstNonEmptyStringField(obj, "subject", "title", "content")
		if subject == "" {
			subject = "Task #" + taskID
		}
		entry = Entry{
			ID:      taskID,
			Content: subject,
			Status:  StatusPending,
		}
		st.order = append(st.order, taskID)
		st.placeholders[taskID] = true
	}

	if hasStatus && strings.TrimSpace(rawStatus) != "" {
		entry.Status = NormalizeStatus(rawStatus)
	}
	if subject, ok := lookupStringField(obj, "subject", "title", "content"); ok && strings.TrimSpace(subject) != "" {
		entry.Content = subject
	}
	if desc, ok := lookupStringField(obj, "description"); ok {
		entry.Description = desc
	}
	if activeLabel, ok := lookupStringField(obj, "activeForm", "active_form", "activeLabel", "active_label"); ok {
		entry.ActiveLabel = activeLabel
	}
	if priority, ok := lookupStringField(obj, "priority"); ok {
		entry.Priority = priority
	}
	if owner, ok := lookupStringField(obj, "owner"); ok {
		entry.Owner = owner
	}
	if replacedDeps, ok := lookupStringSliceField(obj, "blockedBy", "blocked_by"); ok {
		entry.BlockedBy = replacedDeps
	}
	if addedDeps, ok := lookupStringSliceField(obj, "addBlockedBy", "add_blocked_by"); ok {
		entry.BlockedBy = mergeStringLists(entry.BlockedBy, addedDeps)
	}
	if removedDeps, ok := lookupStringSliceField(obj, "removeBlockedBy", "remove_blocked_by"); ok {
		entry.BlockedBy = subtractStringList(entry.BlockedBy, removedDeps)
	}

	st.tasks[taskID] = normalizeEntry(entry)
	next := st.snapshotEntries()
	if entriesEqual(prev, next) {
		return nil, false, true
	}
	return next, true, true
}

func (c *ClaudeTaskTracker) handleTaskCreateResultLocked(scopeKey, toolCallID string, rawToolUseResult []byte, outputText string, isError bool) ([]Entry, bool, bool) {
	st, exists := c.scopes[scopeKey]
	if !exists {
		return nil, false, true
	}

	optID, hasPending := st.pendingMap[toolCallID]
	if !hasPending && toolCallID != "" {
		candidate := "pending:" + toolCallID
		if _, ok := st.tasks[candidate]; ok {
			optID = candidate
			hasPending = true
		}
	}
	delete(st.pendingMap, toolCallID)

	if isError {
		if !hasPending || !st.removeID(optID) {
			return nil, false, true
		}
		if len(st.order) == 0 && len(st.pendingMap) == 0 {
			delete(c.scopes, scopeKey)
			return []Entry{}, true, true
		}
		return st.snapshotEntries(), true, true
	}

	if !hasPending {
		return nil, false, true
	}

	realID := extractCreatedTaskID(rawToolUseResult, outputText)
	if realID == "" || realID == optID {
		return nil, false, true
	}

	optEntry, optExists := st.tasks[optID]
	if !optExists {
		return nil, false, true
	}
	delete(st.tasks, optID)

	if existing, alreadyExists := st.tasks[realID]; alreadyExists {
		merged := mergePendingWithPlaceholder(optEntry, existing, realID)
		delete(st.placeholders, realID)
		replaceOrderIDAndDedupe(st, optID, realID)
		st.tasks[realID] = normalizeEntry(merged)
	} else {
		optEntry.ID = realID
		replaceOrderIDAndDedupe(st, optID, realID)
		st.tasks[realID] = normalizeEntry(optEntry)
	}

	return st.snapshotEntries(), true, true
}

func (c *ClaudeTaskTracker) handleTaskListResultLocked(scopeKey string, rawToolUseResult []byte, outputText string, isError bool) ([]Entry, bool, bool) {
	if isError {
		return nil, false, true
	}
	parsed, ok := extractTaskListEntries(rawToolUseResult)
	if !ok {
		parsed, ok = extractTaskListEntries([]byte(outputText))
	}
	if !ok {
		return nil, false, true
	}

	prev := c.scopes[scopeKey].snapshotEntries()
	st := newClaudeScopeState()
	for i, item := range parsed {
		if item.ID == "" {
			item.ID = strconv.Itoa(i + 1)
		}
		if _, dup := st.tasks[item.ID]; dup {
			st.tasks[item.ID] = item
			continue
		}
		st.order = append(st.order, item.ID)
		st.tasks[item.ID] = item
	}
	if len(st.order) == 0 {
		delete(c.scopes, scopeKey)
	} else {
		c.scopes[scopeKey] = st
	}
	next := st.snapshotEntries()
	if entriesEqual(prev, next) {
		return nil, false, true
	}
	return next, true, true
}

func extractCreatedTaskID(rawToolUseResult []byte, outputText string) string {
	if obj, ok := parseJSONObject(rawToolUseResult); ok {
		if rawTask, exists := lookupFieldCI(obj, "task"); exists {
			if taskObj, ok := parseJSONObject(rawTask); ok {
				if id := firstNonEmptyStringField(taskObj, "id", "taskId", "task_id"); id != "" {
					return id
				}
			}
		}
		if id := firstNonEmptyStringField(obj, "id", "taskId", "task_id"); id != "" {
			return id
		}
	}
	if matches := claudeTaskIDRegex.FindStringSubmatch(outputText); len(matches) >= 2 {
		id := strings.TrimRight(strings.TrimSpace(matches[1]), ".,:;!?)\"'`]}")
		if id != "" {
			return id
		}
	}
	return ""
}

func extractTaskListEntries(raw []byte) ([]Entry, bool) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" {
		return nil, false
	}
	if trimmed[0] == '[' {
		return parseEntryListJSON([]byte(trimmed), true)
	}
	obj, ok := parseJSONObject([]byte(trimmed))
	if !ok {
		return nil, false
	}
	rawList, exists := lookupFieldCI(obj, "tasks", "todos", "items")
	if !exists {
		return nil, false
	}
	return parseEntryListJSON(rawList, true)
}

func mergePendingWithPlaceholder(optEntry, existing Entry, realID string) Entry {
	merged := optEntry.Clone()
	merged.ID = realID

	placeholderTitle := "Task #" + realID
	if existing.Content != "" && existing.Content != placeholderTitle {
		merged.Content = existing.Content
	}
	if existing.Status != "" && existing.Status != StatusPending {
		merged.Status = existing.Status
	}
	if existing.Description != "" {
		merged.Description = existing.Description
	}
	if existing.ActiveLabel != "" {
		merged.ActiveLabel = existing.ActiveLabel
	}
	if existing.Priority != "" {
		merged.Priority = existing.Priority
	}
	if existing.Owner != "" {
		merged.Owner = existing.Owner
	}
	if len(existing.BlockedBy) > 0 {
		merged.BlockedBy = mergeStringLists(merged.BlockedBy, existing.BlockedBy)
	}
	return merged
}

func replaceOrderIDAndDedupe(st *claudeScopeState, oldID, newID string) {
	replaced := false
	next := make([]string, 0, len(st.order))
	seen := make(map[string]struct{}, len(st.order))
	for _, id := range st.order {
		target := id
		if id == oldID {
			target = newID
			replaced = true
		}
		if _, dup := seen[target]; dup {
			continue
		}
		seen[target] = struct{}{}
		next = append(next, target)
	}
	if !replaced {
		if _, dup := seen[newID]; !dup {
			next = append(next, newID)
		}
	}
	st.order = next
}

func isDeletedStatus(raw string) bool {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "deleted", "delete", "removed":
		return true
	default:
		return false
	}
}

func mergeStringLists(base, extra []string) []string {
	if len(base) == 0 && len(extra) == 0 {
		return nil
	}
	combined := make([]string, 0, len(base)+len(extra))
	combined = append(combined, base...)
	combined = append(combined, extra...)
	return normalizeStringList(combined, MaxTitleRunes)
}

func subtractStringList(base, remove []string) []string {
	if len(base) == 0 || len(remove) == 0 {
		return base
	}
	drop := make(map[string]struct{}, len(remove))
	for _, item := range remove {
		if v := strings.TrimSpace(item); v != "" {
			drop[v] = struct{}{}
		}
	}
	out := make([]string, 0, len(base))
	for _, item := range base {
		if _, excluded := drop[item]; excluded {
			continue
		}
		out = append(out, item)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}
