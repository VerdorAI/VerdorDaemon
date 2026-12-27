package harness

import (
	"bytes"
	"strings"
	"sync"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/protobuf/proto"
)

// ==============================
// 导出常量、事件发射器与作用域视图
// ==============================

// DefaultEventBufferSize 定义规范化事件流输出通道的默认缓冲容量，
// 与 SessionActor 单订阅者缓冲队列规模保持一致。
const DefaultEventBufferSize = 256

// EventEmitter 线程安全地管理单个 [contracts.HarnessSession] 的 [contracts.CanonicalEvent] 输出通道。
//
// 发射器内部拆分状态互斥锁与通道发射读写锁，配合关闭广播信号实现三段式无死锁并发关闭；
// 同时提供公共字段自动补齐、按流作用域隔离的文本防重（兼容外部子代理并行流）及单回合结算幂等守卫。
type EventEmitter struct {
	stateMu            sync.Mutex      // 仅保护元数据标量与防重表，持锁期间严禁写通道
	closed             bool            // 标记发射器是否已进入关闭态
	turnID             string          // 当前绑定的活跃回合 ID
	externalSessionID  string          // 当前缓存的外部执行引擎会话 ID
	settled                bool            // 标记当前回合是否已发射过 turn_settled
	streamedTextScopes     map[string]bool // 按逻辑流作用域键记录本回合是否已发射流式 text_delta
	streamedThinkingScopes map[string]bool // 按逻辑流作用域键记录本回合是否已发射流式 thinking_delta

	sendMu   sync.RWMutex                  // 协同保护 ch 的并发写入与最终关闭
	ch       chan contracts.CanonicalEvent // 对外暴露的规范化事件缓冲通道
	closedCh chan struct{}                 // 在 Close 时率先关闭以瞬时唤醒阻塞中的发送协程
}

// NewEventEmitter 创建缓冲容量为 bufSize 的 [EventEmitter] 实例。
// 当 bufSize 小于或等于 0 时，自动采用 [DefaultEventBufferSize]。
func NewEventEmitter(bufSize int) *EventEmitter {
	if bufSize <= 0 {
		bufSize = DefaultEventBufferSize
	}
	return &EventEmitter{
		streamedTextScopes:     make(map[string]bool),
		streamedThinkingScopes: make(map[string]bool),
		ch:                     make(chan contracts.CanonicalEvent, bufSize),
		closedCh:               make(chan struct{}),
	}
}

// Events 返回供 [contracts.HarnessSession.Events] 直接透出的只读规范事件通道。
// 当接收器为 nil 时返回 nil。
func (e *EventEmitter) Events() <-chan contracts.CanonicalEvent {
	if e == nil {
		return nil
	}
	return e.ch
}

// BeginTurn 绑定新的活跃回合 ID，并重置本回合的流式文本防重表与结算幂等标志。
func (e *EventEmitter) BeginTurn(turnID string) {
	if e == nil {
		return
	}
	e.stateMu.Lock()
	e.turnID = strings.TrimSpace(turnID)
	e.settled = false
	clear(e.streamedTextScopes)
	clear(e.streamedThinkingScopes)
	e.stateMu.Unlock()
}

// CurrentTurnID 线程安全地读取当前绑定的活跃回合 ID。
func (e *EventEmitter) CurrentTurnID() string {
	if e == nil {
		return ""
	}
	e.stateMu.Lock()
	defer e.stateMu.Unlock()
	return e.turnID
}

// SetExternalSessionID 线程安全地更新底层引擎分配或恢复的外部会话 ID；空白输入会被忽略。
func (e *EventEmitter) SetExternalSessionID(id string) {
	if e == nil {
		return
	}
	trimmed := strings.TrimSpace(id)
	if trimmed == "" {
		return
	}
	e.stateMu.Lock()
	e.externalSessionID = trimmed
	e.stateMu.Unlock()
}

// ExternalSessionID 线程安全地读取当前缓存的外部会话 ID。
func (e *EventEmitter) ExternalSessionID() string {
	if e == nil {
		return ""
	}
	e.stateMu.Lock()
	defer e.stateMu.Unlock()
	return e.externalSessionID
}

// Emit 发送任意 [contracts.CanonicalEvent]。
//
// 方法仅对零值的 TurnID、ExternalSessionID 与 TimestampUnixMs 自动补齐默认值，
// 完整保留调用方显式填充的全部扩展字段（如 SubagentID、LinkedSubagentID 等）；
// 对 [contracts.CanonicalEventTurnSettled] 实施单回合幂等守卫，在 [EventEmitter.Close] 后调用安全无副作用。
func (e *EventEmitter) Emit(ev contracts.CanonicalEvent) {
	if e == nil {
		return
	}
	scopeKey := ev.SubagentID
	e.emitScoped(scopeKey, ev, false)
}

// EmitText 在主对话流（作用域键为空串）发射非空文本增量，并标记主对话流本回合已产生流式输出。
func (e *EventEmitter) EmitText(itemID, delta string) {
	if e == nil || delta == "" {
		return
	}
	e.emitScoped("", contracts.CanonicalEvent{
		Kind:      contracts.CanonicalEventTextDelta,
		ItemID:    itemID,
		TextDelta: delta,
	}, false)
}

// EmitFinalTextIfEmpty 仅当主对话流在本回合尚未发射过任何文本增量时，补发整段完整文本快照。
// 若 fullText 为空或主对话流此前已通过 [EventEmitter.EmitText] 发射过增量，本方法静默跳过以防重复落盘。
func (e *EventEmitter) EmitFinalTextIfEmpty(itemID, fullText string) {
	if e == nil || fullText == "" {
		return
	}
	e.emitScoped("", contracts.CanonicalEvent{
		Kind:      contracts.CanonicalEventTextDelta,
		ItemID:    itemID,
		TextDelta: fullText,
	}, true)
}

// EmitThinking 在主对话流发射非空思考链增量片段。
func (e *EventEmitter) EmitThinking(itemID, delta string) {
	if e == nil || delta == "" {
		return
	}
	e.emitScoped("", contracts.CanonicalEvent{
		Kind:          contracts.CanonicalEventThinkingDelta,
		ItemID:        itemID,
		ThinkingDelta: delta,
	}, false)
}

// EmitFinalThinkingIfEmpty 仅当主对话流在本回合尚未发射过任何思考增量时，补发完整思考块快照。
func (e *EventEmitter) EmitFinalThinkingIfEmpty(itemID, fullThinking string) {
	if e == nil || fullThinking == "" {
		return
	}
	e.emitScoped("", contracts.CanonicalEvent{
		Kind:          contracts.CanonicalEventThinkingDelta,
		ItemID:        itemID,
		ThinkingDelta: fullThinking,
	}, true)
}

// EmitToolStart 发射工具调用开始事件。
func (e *EventEmitter) EmitToolStart(toolCallID, toolName, inputJSON string) {
	if e == nil {
		return
	}
	e.emitScoped("", contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventToolCallStarted,
		ToolCallID: toolCallID,
		ToolName:   toolName,
		InputJSON:  inputJSON,
	}, false)
}

// EmitToolDelta 发射工具调用流式输出增量事件；outputDelta 为空时自动忽略。
func (e *EventEmitter) EmitToolDelta(toolCallID, toolName, outputDelta string, isStderr bool) {
	if e == nil || outputDelta == "" {
		return
	}
	e.emitScoped("", contracts.CanonicalEvent{
		Kind:        contracts.CanonicalEventToolCallDelta,
		ToolCallID:  toolCallID,
		ToolName:    toolName,
		OutputDelta: outputDelta,
		IsStderr:    isStderr,
	}, false)
}

// EmitToolEnd 发射工具调用完成事件。
func (e *EventEmitter) EmitToolEnd(toolCallID, toolName, output string, isError bool, durationMs int64) {
	if e == nil {
		return
	}
	e.emitScoped("", contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventToolCallCompleted,
		ToolCallID: toolCallID,
		ToolName:   toolName,
		Output:     output,
		IsError:    isError,
		DurationMs: durationMs,
	}, false)
}

// EmitNotice 发射执行引擎系统通知事件。
func (e *EventEmitter) EmitNotice(level, code, message string) {
	if e == nil {
		return
	}
	e.emitScoped("", contracts.CanonicalEvent{
		Kind:          contracts.CanonicalEventSystemNotice,
		NoticeLevel:   level,
		NoticeCode:    code,
		NoticeMessage: message,
	}, false)
}

// EmitSettled 以单回合幂等方式发射回合结算事件（同一 [EventEmitter.BeginTurn] 周期内至多成功发射一次）。
func (e *EventEmitter) EmitSettled(status corev1.TurnStatus, errMsg string) {
	if e == nil {
		return
	}
	e.emitScoped("", contracts.CanonicalEvent{
		Kind:         contracts.CanonicalEventTurnSettled,
		TurnStatus:   status,
		ErrorMessage: errMsg,
	}, false)
}

// EmitBackgroundTaskUpdated 发射外部后台任务或定时调度摘要更新事件（design/0081）。
// 当接收器或 task 为 nil 时静默忽略；发射前对 task 执行深拷贝，避免调用方后续复写产生数据竞争。
func (e *EventEmitter) EmitBackgroundTaskUpdated(task *corev1.BackgroundTaskSummary) {
	if e == nil || task == nil {
		return
	}
	cloned, ok := proto.Clone(task).(*corev1.BackgroundTaskSummary)
	if !ok || cloned == nil {
		return
	}
	e.emitScoped("", contracts.CanonicalEvent{
		Kind:           contracts.CanonicalEventBackgroundTaskUpdated,
		BackgroundTask: cloned,
	}, false)
}

// EmitBackgroundTaskLogChunk 发射外部后台任务的只读日志增量字节分片事件（design/0081）。
// 当接收器为 nil、taskID 为空白或 chunk 为空切片时静默忽略；发射前深拷贝 chunk 防止调用方复写底层数组。
func (e *EventEmitter) EmitBackgroundTaskLogChunk(taskID string, chunk []byte) {
	trimmedID := strings.TrimSpace(taskID)
	if e == nil || trimmedID == "" || len(chunk) == 0 {
		return
	}
	e.emitScoped("", contracts.CanonicalEvent{
		Kind:                   contracts.CanonicalEventBackgroundTaskLogChunk,
		BackgroundTaskID:       trimmedID,
		BackgroundTaskLogChunk: bytes.Clone(chunk),
	}, false)
}

// EmitBackgroundTaskEvent 发射外部后台或定时任务的结构化时间线事件（design/0081）。
// 当接收器为 nil、taskID 为空白或 ev 为 nil 时静默忽略；发射前对 ev 执行深拷贝。
func (e *EventEmitter) EmitBackgroundTaskEvent(taskID string, ev *corev1.TaskTimelineEvent) {
	trimmedID := strings.TrimSpace(taskID)
	if e == nil || trimmedID == "" || ev == nil {
		return
	}
	cloned, ok := proto.Clone(ev).(*corev1.TaskTimelineEvent)
	if !ok || cloned == nil {
		return
	}
	e.emitScoped("", contracts.CanonicalEvent{
		Kind:                contracts.CanonicalEventBackgroundTaskEvent,
		BackgroundTaskID:    trimmedID,
		BackgroundTaskEvent: cloned,
	}, false)
}

// EmitPlanUpdated 发射多引擎任务与步骤进度快照更新或移除事件（design/0075）。
// 当接收器或 snap 为 nil 时静默忽略；发射前对 snap 执行深拷贝，避免调用方后续复写产生数据竞争。
func (e *EventEmitter) EmitPlanUpdated(snap *contracts.PlanSnapshot) {
	if e == nil || snap == nil {
		return
	}
	cloned := snap.Clone()
	e.emitScoped(cloned.SubagentID, contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventPlanUpdated,
		TurnID:          cloned.TurnID,
		SubagentID:      cloned.SubagentID,
		Plan:            cloned,
		TimestampUnixMs: cloned.UpdatedUnixMs,
	}, false)
}

// WithScope 返回绑定至指定逻辑流作用域键（scopeKey）的轻量视图 [ScopedEmitter]。
//
// 该视图拥有独立于主对话流（""）的流式文本防重槽位，并在每次发射前依次调用可选修饰钩子 decorate，
// 适用于外部子代理流或其他并发旁路事件源。
func (e *EventEmitter) WithScope(scopeKey string, decorate ...func(*contracts.CanonicalEvent)) ScopedEmitter {
	var hooks []func(*contracts.CanonicalEvent)
	for _, fn := range decorate {
		if fn != nil {
			hooks = append(hooks, fn)
		}
	}
	return ScopedEmitter{
		emitter:  e,
		scopeKey: scopeKey,
		decorate: hooks,
	}
}

// WithSubagent 返回绑定至指定外部子代理标识的 [ScopedEmitter]，
// 自动以 subagentID 隔离流式文本防重状态，并在发射事件缺少 SubagentID 时自动注入该标识。
func (e *EventEmitter) WithSubagent(subagentID string) ScopedEmitter {
	trimmed := strings.TrimSpace(subagentID)
	if trimmed == "" {
		return e.WithScope("")
	}
	return e.WithScope(trimmed, func(ev *contracts.CanonicalEvent) {
		if ev.SubagentID == "" {
			ev.SubagentID = trimmed
		}
	})
}

// Close 幂等地关闭底层事件通道。
//
// 关闭严格按“置状态位 → 关闭 closedCh 唤醒满缓冲阻塞写协程 → 获取 sendMu 写锁排空在途发送 → 关闭 ch”顺序执行，
// 保证与任意数量的并发 [EventEmitter.Emit] 协同运行绝不发生死锁或向已关闭通道发送的 panic。
func (e *EventEmitter) Close() {
	if e == nil {
		return
	}
	e.stateMu.Lock()
	if e.closed {
		e.stateMu.Unlock()
		return
	}
	e.closed = true
	e.stateMu.Unlock()

	close(e.closedCh)

	e.sendMu.Lock()
	close(e.ch)
	e.sendMu.Unlock()
}

// Closed 线程安全地报告当前发射器是否已关闭。
func (e *EventEmitter) Closed() bool {
	if e == nil {
		return true
	}
	e.stateMu.Lock()
	defer e.stateMu.Unlock()
	return e.closed
}

// ClosedChan 返回在 [EventEmitter.Close] 被调用时即刻关闭的只读信号通道，
// 供底层读循环或审批等待逻辑在 select 中联动退出。
func (e *EventEmitter) ClosedChan() <-chan struct{} {
	if e == nil {
		return nil
	}
	return e.closedCh
}

// ScopedEmitter 是绑定了特定逻辑流作用域与事件修饰钩子的 [EventEmitter] 轻量值视图。
type ScopedEmitter struct {
	emitter  *EventEmitter                     // 底层共享事件发射器
	scopeKey string                            // 当前作用域专属防重键
	decorate []func(*contracts.CanonicalEvent) // 发射前按序执行的事件修饰钩子
}

// Emit 执行作用域修饰钩子后将 ev 委托给底层 [EventEmitter] 发射。
func (s ScopedEmitter) Emit(ev contracts.CanonicalEvent) {
	if s.emitter == nil {
		return
	}
	s.applyDecorators(&ev)
	s.emitter.emitScoped(s.scopeKey, ev, false)
}

// EmitText 在当前作用域发射非空文本增量，并仅置位当前作用域的流式防重标记。
func (s ScopedEmitter) EmitText(itemID, delta string) {
	if s.emitter == nil || delta == "" {
		return
	}
	ev := contracts.CanonicalEvent{
		Kind:      contracts.CanonicalEventTextDelta,
		ItemID:    itemID,
		TextDelta: delta,
	}
	s.applyDecorators(&ev)
	s.emitter.emitScoped(s.scopeKey, ev, false)
}

// EmitFinalTextIfEmpty 仅当当前作用域在本回合尚未发射过流式文本增量时，补发整段文本快照。
func (s ScopedEmitter) EmitFinalTextIfEmpty(itemID, fullText string) {
	if s.emitter == nil || fullText == "" {
		return
	}
	ev := contracts.CanonicalEvent{
		Kind:      contracts.CanonicalEventTextDelta,
		ItemID:    itemID,
		TextDelta: fullText,
	}
	s.applyDecorators(&ev)
	s.emitter.emitScoped(s.scopeKey, ev, true)
}

// EmitThinking 在当前作用域发射非空思考链增量。
func (s ScopedEmitter) EmitThinking(itemID, delta string) {
	if s.emitter == nil || delta == "" {
		return
	}
	ev := contracts.CanonicalEvent{
		Kind:          contracts.CanonicalEventThinkingDelta,
		ItemID:        itemID,
		ThinkingDelta: delta,
	}
	s.applyDecorators(&ev)
	s.emitter.emitScoped(s.scopeKey, ev, false)
}

// EmitFinalThinkingIfEmpty 仅当当前作用域在本回合尚未发射过流式思考增量时，补发完整思考块快照。
func (s ScopedEmitter) EmitFinalThinkingIfEmpty(itemID, fullThinking string) {
	if s.emitter == nil || fullThinking == "" {
		return
	}
	ev := contracts.CanonicalEvent{
		Kind:          contracts.CanonicalEventThinkingDelta,
		ItemID:        itemID,
		ThinkingDelta: fullThinking,
	}
	s.applyDecorators(&ev)
	s.emitter.emitScoped(s.scopeKey, ev, true)
}

// EmitToolStart 在当前作用域发射工具调用开始事件。
func (s ScopedEmitter) EmitToolStart(toolCallID, toolName, inputJSON string) {
	if s.emitter == nil {
		return
	}
	ev := contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventToolCallStarted,
		ToolCallID: toolCallID,
		ToolName:   toolName,
		InputJSON:  inputJSON,
	}
	s.applyDecorators(&ev)
	s.emitter.emitScoped(s.scopeKey, ev, false)
}

// EmitToolDelta 在当前作用域发射非空工具输出增量事件。
func (s ScopedEmitter) EmitToolDelta(toolCallID, toolName, outputDelta string, isStderr bool) {
	if s.emitter == nil || outputDelta == "" {
		return
	}
	ev := contracts.CanonicalEvent{
		Kind:        contracts.CanonicalEventToolCallDelta,
		ToolCallID:  toolCallID,
		ToolName:    toolName,
		OutputDelta: outputDelta,
		IsStderr:    isStderr,
	}
	s.applyDecorators(&ev)
	s.emitter.emitScoped(s.scopeKey, ev, false)
}

// EmitToolEnd 在当前作用域发射工具调用完成事件。
func (s ScopedEmitter) EmitToolEnd(toolCallID, toolName, output string, isError bool, durationMs int64) {
	if s.emitter == nil {
		return
	}
	ev := contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventToolCallCompleted,
		ToolCallID: toolCallID,
		ToolName:   toolName,
		Output:     output,
		IsError:    isError,
		DurationMs: durationMs,
	}
	s.applyDecorators(&ev)
	s.emitter.emitScoped(s.scopeKey, ev, false)
}

// EmitBackgroundTaskUpdated 在当前作用域发射外部后台任务或定时调度摘要更新事件（design/0081）。
// 当底层发射器或 task 为 nil 时静默忽略；发射前深拷贝 task 避免调用方复写。
func (s ScopedEmitter) EmitBackgroundTaskUpdated(task *corev1.BackgroundTaskSummary) {
	if s.emitter == nil || task == nil {
		return
	}
	cloned, ok := proto.Clone(task).(*corev1.BackgroundTaskSummary)
	if !ok || cloned == nil {
		return
	}
	ev := contracts.CanonicalEvent{
		Kind:           contracts.CanonicalEventBackgroundTaskUpdated,
		BackgroundTask: cloned,
	}
	s.applyDecorators(&ev)
	s.emitter.emitScoped(s.scopeKey, ev, false)
}

// EmitBackgroundTaskLogChunk 在当前作用域发射外部后台任务只读日志增量分片事件（design/0081）。
// 当底层发射器为 nil、taskID 为空白或 chunk 为空时静默忽略；发射前深拷贝 chunk 防止复写底层数组。
func (s ScopedEmitter) EmitBackgroundTaskLogChunk(taskID string, chunk []byte) {
	trimmedID := strings.TrimSpace(taskID)
	if s.emitter == nil || trimmedID == "" || len(chunk) == 0 {
		return
	}
	ev := contracts.CanonicalEvent{
		Kind:                   contracts.CanonicalEventBackgroundTaskLogChunk,
		BackgroundTaskID:       trimmedID,
		BackgroundTaskLogChunk: bytes.Clone(chunk),
	}
	s.applyDecorators(&ev)
	s.emitter.emitScoped(s.scopeKey, ev, false)
}

// EmitBackgroundTaskEvent 在当前作用域发射外部后台或定时任务结构化时间线事件（design/0081）。
// 当底层发射器为 nil、taskID 为空白或 ev 为 nil 时静默忽略；发射前深拷贝 ev。
func (s ScopedEmitter) EmitBackgroundTaskEvent(taskID string, ev *corev1.TaskTimelineEvent) {
	trimmedID := strings.TrimSpace(taskID)
	if s.emitter == nil || trimmedID == "" || ev == nil {
		return
	}
	cloned, ok := proto.Clone(ev).(*corev1.TaskTimelineEvent)
	if !ok || cloned == nil {
		return
	}
	canonical := contracts.CanonicalEvent{
		Kind:                contracts.CanonicalEventBackgroundTaskEvent,
		BackgroundTaskID:    trimmedID,
		BackgroundTaskEvent: cloned,
	}
	s.applyDecorators(&canonical)
	s.emitter.emitScoped(s.scopeKey, canonical, false)
}

// EmitPlanUpdated 在当前作用域发射多引擎任务与步骤进度快照更新或移除事件（design/0075）。
// 当底层发射器或 snap 为 nil 时静默忽略；发射前深拷贝 snap 并在装饰钩子注入 SubagentID 后自动对齐快照归属。
func (s ScopedEmitter) EmitPlanUpdated(snap *contracts.PlanSnapshot) {
	if s.emitter == nil || snap == nil {
		return
	}
	cloned := snap.Clone()
	canonical := contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventPlanUpdated,
		TurnID:          cloned.TurnID,
		SubagentID:      cloned.SubagentID,
		Plan:            cloned,
		TimestampUnixMs: cloned.UpdatedUnixMs,
	}
	s.applyDecorators(&canonical)
	if canonical.SubagentID != "" && cloned.SubagentID == "" {
		cloned.SubagentID = canonical.SubagentID
	}
	s.emitter.emitScoped(s.scopeKey, canonical, false)
}

// ==============================
// 私有状态补齐与无死锁发送实现
// ==============================

func (s ScopedEmitter) applyDecorators(ev *contracts.CanonicalEvent) {
	for _, fn := range s.decorate {
		fn(ev)
	}
}

func (e *EventEmitter) emitScoped(scopeKey string, ev contracts.CanonicalEvent, onlyIfNotStreamed bool) {
	e.stateMu.Lock()
	if e.closed {
		e.stateMu.Unlock()
		return
	}
	if ev.Kind == contracts.CanonicalEventTurnSettled {
		if e.settled {
			e.stateMu.Unlock()
			return
		}
		e.settled = true
	}
	if ev.Kind == contracts.CanonicalEventTextDelta && ev.TextDelta != "" {
		if onlyIfNotStreamed && e.streamedTextScopes[scopeKey] {
			e.stateMu.Unlock()
			return
		}
		if e.streamedTextScopes == nil {
			e.streamedTextScopes = make(map[string]bool)
		}
		e.streamedTextScopes[scopeKey] = true
	}
	if ev.Kind == contracts.CanonicalEventThinkingDelta && ev.ThinkingDelta != "" {
		if onlyIfNotStreamed && e.streamedThinkingScopes[scopeKey] {
			e.stateMu.Unlock()
			return
		}
		if e.streamedThinkingScopes == nil {
			e.streamedThinkingScopes = make(map[string]bool)
		}
		e.streamedThinkingScopes[scopeKey] = true
	}
	if ev.TurnID == "" {
		ev.TurnID = e.turnID
	}
	if ev.ExternalSessionID == "" {
		ev.ExternalSessionID = e.externalSessionID
	}
	if ev.TimestampUnixMs == 0 {
		ev.TimestampUnixMs = time.Now().UnixMilli()
	}
	e.stateMu.Unlock()

	e.sendMu.RLock()
	defer e.sendMu.RUnlock()
	select {
	case <-e.closedCh:
		return
	default:
	}
	select {
	case e.ch <- ev:
	case <-e.closedCh:
	}
}
