package daemon

import (
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/nativetool"
	"google.golang.org/protobuf/proto"
)

// ==============================
// 导出 SessionActor 原生工具旁路入队入口（无锁 Fire-and-Forget 契约，design/0093 §工作方式.1.1）
// ==============================

const (
	nativeToolChannelCapacity  = 256
	nativeToolEnqueueTimeout   = 250 * time.Millisecond
	maxNativeCorrelatorEntries = 256
)

// ResolveToolCallIDForExecution 以轻量读锁无阻塞 O(1) 回查指定 native_execution_id 绑定的真实 tool_call_id（design/0097）。
// 本方法只读 execToolCallIDs 镜像表，严禁跨协程直接访问单协程 nativeToolCorrelator。
func (a *SessionActor) ResolveToolCallIDForExecution(execID string) string {
	if a == nil {
		return ""
	}
	id := strings.TrimSpace(execID)
	if id == "" {
		return ""
	}
	a.execSlotMu.RLock()
	tcID := a.execToolCallIDs[id]
	a.execSlotMu.RUnlock()
	return tcID
}

func (a *SessionActor) setExecToolCallIDMirror(execID, toolCallID string) {
	if a == nil {
		return
	}
	eid := strings.TrimSpace(execID)
	tcid := strings.TrimSpace(toolCallID)
	if eid == "" || tcid == "" {
		return
	}
	a.execSlotMu.Lock()
	if a.execToolCallIDs == nil {
		a.execToolCallIDs = make(map[string]string)
	}
	a.execToolCallIDs[eid] = tcid
	a.execSlotMu.Unlock()
}

func (a *SessionActor) deleteExecToolCallIDMirror(execID string) {
	if a == nil {
		return
	}
	eid := strings.TrimSpace(execID)
	if eid == "" {
		return
	}
	a.execSlotMu.Lock()
	delete(a.execToolCallIDs, eid)
	a.execSlotMu.Unlock()
}

func (a *SessionActor) resetExecToolCallIDMirror() {
	if a == nil {
		return
	}
	a.execSlotMu.Lock()
	clear(a.execToolCallIDs)
	a.execSlotMu.Unlock()
}

// EnqueueNativeToolEvent 以分级有界策略将执行现场旁路事件投入 Actor 私有邮箱：
//   - [contracts.NativeToolEventUpdated] 纯非阻塞投递，队满时静默丢弃并记 Debug 日志；
//   - [contracts.NativeToolEventStarted] 与 [contracts.NativeToolEventCompleted] 采用 250ms 限时投递并监听停机信号，
//     绝不无限阻塞 MCP HTTP 响应或反向持有池锁。
func (a *SessionActor) EnqueueNativeToolEvent(ev contracts.NativeToolEvent) {
	if a == nil || a.nativeToolCh == nil {
		return
	}
	if ev.Kind == contracts.NativeToolEventUpdated {
		select {
		case a.nativeToolCh <- ev:
		default:
			slog.Debug("native tool update dropped due to full actor queue", "event", ev)
		}
		return
	}

	// 快速路径：优先无分配非阻塞入队。
	select {
	case a.nativeToolCh <- ev:
		return
	case <-a.stopCh:
		return
	case <-a.doneCh:
		return
	default:
	}

	timer := time.NewTimer(nativeToolEnqueueTimeout)
	defer timer.Stop()
	select {
	case a.nativeToolCh <- ev:
	case <-a.stopCh:
	case <-a.doneCh:
	case <-timer.C:
		slog.Warn("native tool lifecycle event enqueue timed out", "event", ev)
	}
}

// ==============================
// 私有因果排空屏障、事件应用与双平面双向归并器（仅由 Actor 主循环独占访问）
// ==============================

// drainNativeToolChannel 以非阻塞循环排空当前已入队的全部执行现场事件，
// 在消费 extApprovalCh、harnessEvents、hibernateCh 之前调用以消除 Go select 伪随机乱序。
func (a *SessionActor) drainNativeToolChannel() {
	if a == nil || a.nativeToolCh == nil {
		return
	}
	for {
		select {
		case ev := <-a.nativeToolCh:
			a.handleNativeToolEvent(ev)
		default:
			return
		}
	}
}

func (a *SessionActor) handleNativeToolEvent(ev contracts.NativeToolEvent) {
	if a == nil || a.nativeTools == nil || strings.TrimSpace(ev.ExecutionID) == "" {
		return
	}
	matchedSlot, rec, shouldEmit := a.nativeTools.OnNativeEvent(ev)
	if matchedSlot == nil || rec == nil || rec.meta == nil {
		return
	}

	// 仅父主线（SubagentID == ""）同步回写 a.acc.blocks 双块 ToolMeta；
	// 外部子代理绝不污染父主线消息块，仅发射携带 SubagentId 的 NativeToolUpdatedEvent。
	if matchedSlot.subagentID == "" {
		a.syncAccBlockToolMeta(matchedSlot.toolCallID, rec.meta)
	}

	if !shouldEmit {
		return
	}
	nowMs := ev.TimestampMs
	if nowMs <= 0 {
		nowMs = time.Now().UnixMilli()
	}
	turnID := strings.TrimSpace(ev.TurnID)
	if turnID == "" {
		turnID = a.session.ActiveTurnID
	}
	frame := &corev1.SessionServerFrame{
		SessionId:       a.sessionID,
		TimestampUnixMs: nowMs,
		TurnId:          turnID,
		Event: &corev1.SessionServerFrame_NativeToolUpdated{
			NativeToolUpdated: &corev1.NativeToolUpdatedEvent{
				ToolCallId:        matchedSlot.toolCallID,
				NativeExecutionId: rec.execID,
				SubagentId:        matchedSlot.subagentID,
				ToolMeta:          cloneNativeToolMeta(rec.meta),
			},
		},
	}
	ctx, cancel := a.contextWithStop(defaultControlRPCTimeout)
	defer cancel()
	_, _ = a.persistAndFanout(ctx, "native_tool_updated", frame, nil, nil)
	if matchedSlot.subagentID == "" {
		phase := rec.meta.GetPhase()
		if phase == corev1.NativeToolPhase_NATIVE_TOOL_PHASE_PREPARING ||
			phase == corev1.NativeToolPhase_NATIVE_TOOL_PHASE_RUNNING {
			a.noteMainForegroundActivity(mainActivityToolRunning, nowMs)
		}
	}
}

func (a *SessionActor) syncAccBlockToolMeta(toolCallID string, meta *corev1.ToolInvocationMeta) {
	if toolCallID == "" || meta == nil {
		return
	}
	for i := len(a.acc.blocks) - 1; i >= 0; i-- {
		if tu := a.acc.blocks[i].GetToolUse(); tu != nil && tu.ToolCallId == toolCallID {
			if canApplyMonotonicMeta(tu.ToolMeta, meta) {
				tu.ToolMeta = cloneNativeToolMeta(meta)
			}
		}
		if tr := a.acc.blocks[i].GetToolResult(); tr != nil && tr.ToolCallId == toolCallID {
			if canApplyMonotonicMeta(tr.ToolMeta, meta) {
				tr.ToolMeta = cloneNativeToolMeta(meta)
			}
		}
	}
}

// emitSyntheticNativeToolFallbacks 在回合结算时仅对强产出未认领写操作（且无外部子代理运行同名未归因工具）
// 发射 synthetic=true 兜底 NativeToolUpdatedEvent，严禁向父主线 a.acc.blocks 写入伪造内容块。
func (a *SessionActor) emitSyntheticNativeToolFallbacks(ctx context.Context, turnID string, nowMs int64) {
	if a == nil || a.nativeTools == nil {
		return
	}
	fallbacks := a.nativeTools.CollectSyntheticFallbacks()
	for _, rec := range fallbacks {
		if rec == nil || rec.meta == nil {
			continue
		}
		synMeta := cloneNativeToolMeta(rec.meta)
		synMeta.Synthetic = true
		ts := rec.timestampMs
		if ts <= 0 {
			ts = nowMs
		}
		frame := &corev1.SessionServerFrame{
			SessionId:       a.sessionID,
			TimestampUnixMs: ts,
			TurnId:          turnID,
			Event: &corev1.SessionServerFrame_NativeToolUpdated{
				NativeToolUpdated: &corev1.NativeToolUpdatedEvent{
					ToolCallId:        rec.execID,
					NativeExecutionId: rec.execID,
					ToolMeta:          synMeta,
				},
			},
		}
		_, _ = a.persistAndFanout(ctx, "native_tool_updated", frame, nil, nil)
	}
}

type l1MatchKey struct {
	canonicalName string
	argsHash      string
}

type harnessToolSlot struct {
	slotKey         string
	toolCallID      string
	subagentID      string
	subagentTitle   string
	canonicalName   string
	argsHash        string
	l1Key           l1MatchKey
	origin          corev1.ToolOrigin
	proxyIncomplete bool
	boundExecID     string
	finished        bool
	meta            *corev1.ToolInvocationMeta
}

type nativeExecRecord struct {
	execID        string
	toolCallID    string
	canonicalName string
	argsHash      string
	l1Key         l1MatchKey
	boundSlotKey  string
	inFlight      bool
	meta          *corev1.ToolInvocationMeta
	durationMs    int64
	isError       bool
	timestampMs   int64
	turnID        string
}

// nativeToolCorrelator 维护单会话、单回合有界的父主线 + 外部子代理统一双平面归并池（design/0093 §工作方式.4）。
// 本结构仅在 SessionActor 单事件循环协程内访问，零锁开销。
type nativeToolCorrelator struct {
	slotsByKey                map[string]*harnessToolSlot
	pendingHarnessSlots       map[l1MatchKey][]*harnessToolSlot
	byExecID                  map[string]*nativeExecRecord
	earlyNative               map[l1MatchKey][]*nativeExecRecord
	execOrder                 []string
	subagentUnattributedTools map[string]bool
	onMirrorBind              func(execID, toolCallID string)
	onMirrorDelete            func(execID string)
	onMirrorReset             func()
}

func (c *nativeToolCorrelator) setMirrorHooks(
	onBind func(execID, toolCallID string),
	onDelete func(execID string),
	onReset func(),
) {
	if c == nil {
		return
	}
	c.onMirrorBind = onBind
	c.onMirrorDelete = onDelete
	c.onMirrorReset = onReset
}

func newNativeToolCorrelator() *nativeToolCorrelator {
	return &nativeToolCorrelator{
		slotsByKey:                make(map[string]*harnessToolSlot),
		pendingHarnessSlots:       make(map[l1MatchKey][]*harnessToolSlot),
		byExecID:                  make(map[string]*nativeExecRecord),
		earlyNative:               make(map[l1MatchKey][]*nativeExecRecord),
		subagentUnattributedTools: make(map[string]bool),
	}
}

// Reset 清空原生工具通道关联器在当前回合累积的全部映射与挂起队列，供新回合或休眠复位复用。
func (c *nativeToolCorrelator) Reset() {
	if c == nil {
		return
	}
	clear(c.slotsByKey)
	clear(c.pendingHarnessSlots)
	clear(c.byExecID)
	clear(c.earlyNative)
	c.execOrder = c.execOrder[:0]
	clear(c.subagentUnattributedTools)
	if c.onMirrorReset != nil {
		c.onMirrorReset()
	}
}

// HasInFlight 返回当前是否存在已受理但尚未收到 Completed 的执行现场调用，供休眠安全守卫检查。
func (c *nativeToolCorrelator) HasInFlight() bool {
	if c == nil {
		return false
	}
	for _, rec := range c.byExecID {
		if rec != nil && rec.inFlight {
			return true
		}
	}
	return false
}

// ToolCallSlotForExec 按执行现场 ID 执行 O(1) 精确回溯，返回绑定的真实 (toolCallID, subagentID, subagentTitle)。
func (c *nativeToolCorrelator) ToolCallSlotForExec(execID string) (toolCallID, subagentID, subagentTitle string, ok bool) {
	if c == nil || strings.TrimSpace(execID) == "" {
		return "", "", "", false
	}
	rec, exists := c.byExecID[strings.TrimSpace(execID)]
	if !exists || rec == nil {
		return "", "", "", false
	}
	if rec.boundSlotKey != "" {
		if slot := c.slotsByKey[rec.boundSlotKey]; slot != nil && slot.toolCallID != "" {
			return slot.toolCallID, slot.subagentID, slot.subagentTitle, true
		}
	}
	if rec.toolCallID != "" {
		return rec.toolCallID, "", "", true
	}
	return "", "", "", false
}

// MetaForSlot 返回指定槽位当前最新的强类型元数据拷贝（优先已绑定执行现场的权威投影）。
func (c *nativeToolCorrelator) MetaForSlot(slotKey string) *corev1.ToolInvocationMeta {
	if c == nil || slotKey == "" {
		return nil
	}
	slot := c.slotsByKey[slotKey]
	if slot == nil {
		return nil
	}
	if slot.boundExecID != "" {
		if rec := c.byExecID[slot.boundExecID]; rec != nil && rec.meta != nil {
			return cloneNativeToolMeta(rec.meta)
		}
	}
	return cloneNativeToolMeta(slot.meta)
}

// OnHarnessToolStarted 在虚拟路径翻译之前接收未翻译的原始解包结果，维护父主线与外部子代理统一槽位池，
// 支持流式多帧动态重索引与 BUG 0130 迟到回填认领。
func (c *nativeToolCorrelator) OnHarnessToolStarted(
	slotKey string,
	toolCallID string,
	subagentID string,
	subagentTitle string,
	unwrapped nativetool.UnwrappedTool,
	isFinishedBackfill bool,
) (meta *corev1.ToolInvocationMeta, newlyBound bool) {
	if c == nil || slotKey == "" {
		return nativetool.BuildPreProjection(unwrapped, corev1.NativeToolPhase_NATIVE_TOOL_PHASE_PREPARING, ""), false
	}

	if subagentID != "" {
		if unwrapped.ProxyIncomplete {
			c.subagentUnattributedTools["*"] = true
		} else if unwrapped.CanonicalName != "" {
			c.subagentUnattributedTools[strings.ToLower(unwrapped.CanonicalName)] = true
		}
	}

	canonLower := strings.ToLower(strings.TrimSpace(unwrapped.CanonicalName))
	argsHash := nativetool.CanonicalArgsHash(unwrapped.UnwrappedArgs)
	key := l1MatchKey{canonicalName: canonLower, argsHash: argsHash}

	slot := c.slotsByKey[slotKey]
	if slot != nil {
		if subagentTitle != "" && slot.subagentTitle == "" {
			slot.subagentTitle = subagentTitle
		}
		slot.finished = slot.finished || isFinishedBackfill
		if slot.boundExecID != "" {
			if rec := c.byExecID[slot.boundExecID]; rec != nil && rec.meta != nil {
				return cloneNativeToolMeta(rec.meta), false
			}
			return cloneNativeToolMeta(slot.meta), false
		}
		// 动态重索引：流式补参或代理壳展开时先从旧 L1Key 摘除再以新 L1Key 登记。
		if slot.l1Key != key {
			c.removePendingSlot(slot)
			slot.canonicalName = canonLower
			slot.argsHash = argsHash
			slot.l1Key = key
			slot.origin = unwrapped.Origin
			slot.proxyIncomplete = unwrapped.ProxyIncomplete
		} else {
			slot.origin = unwrapped.Origin
			slot.proxyIncomplete = unwrapped.ProxyIncomplete
		}
	} else {
		slot = &harnessToolSlot{
			slotKey:         slotKey,
			toolCallID:      toolCallID,
			subagentID:      subagentID,
			subagentTitle:   subagentTitle,
			canonicalName:   canonLower,
			argsHash:        argsHash,
			l1Key:           key,
			origin:          unwrapped.Origin,
			proxyIncomplete: unwrapped.ProxyIncomplete,
			finished:        isFinishedBackfill,
		}
		c.slotsByKey[slotKey] = slot
	}

	// 按 L0 -> L1 -> L2 优先级尝试认领已到达但尚未归属的执行现场记录。
	if rec := c.matchUnclaimedNativeForSlot(slot); rec != nil {
		c.bindPair(slot, rec)
		return cloneNativeToolMeta(rec.meta), true
	}

	c.ensurePendingSlot(slot)
	pre := nativetool.BuildPreProjection(unwrapped, corev1.NativeToolPhase_NATIVE_TOOL_PHASE_PREPARING, "")
	if pre != nil && canApplyMonotonicMeta(slot.meta, pre) {
		slot.meta = pre
	}
	return cloneNativeToolMeta(slot.meta), false
}

// OnApprovalUpdatedInput 在用户审批改写工具入参后动态重索引对应槽位的 L1 哈希，并尝试立即认领。
func (c *nativeToolCorrelator) OnApprovalUpdatedInput(slotKey, rawUpdatedInputJSON string) (*corev1.ToolInvocationMeta, bool) {
	if c == nil || slotKey == "" || strings.TrimSpace(rawUpdatedInputJSON) == "" {
		return nil, false
	}
	slot := c.slotsByKey[slotKey]
	if slot == nil || slot.boundExecID != "" {
		return nil, false
	}
	newHash := nativetool.CanonicalArgsHash(rawUpdatedInputJSON)
	newKey := l1MatchKey{canonicalName: slot.canonicalName, argsHash: newHash}
	if slot.l1Key != newKey {
		c.removePendingSlot(slot)
		slot.argsHash = newHash
		slot.l1Key = newKey
	}
	if rec := c.matchUnclaimedNativeForSlot(slot); rec != nil {
		c.bindPair(slot, rec)
		return cloneNativeToolMeta(rec.meta), true
	}
	c.ensurePendingSlot(slot)
	return cloneNativeToolMeta(slot.meta), false
}

// OnHarnessToolCompleted 处理底层引擎工具完成事件：若槽位已绑定执行现场，权威投影绝不被引擎侧覆盖。
func (c *nativeToolCorrelator) OnHarnessToolCompleted(
	slotKey string,
	unwrapped nativetool.UnwrappedTool,
	isError bool,
) *corev1.ToolInvocationMeta {
	if c == nil {
		return nil
	}
	slot := c.slotsByKey[slotKey]
	if slot != nil {
		slot.finished = true
		if slot.boundExecID != "" {
			if rec := c.byExecID[slot.boundExecID]; rec != nil && rec.meta != nil {
				return cloneNativeToolMeta(rec.meta)
			}
		}
		if slot.meta != nil {
			cp := cloneNativeToolMeta(slot.meta)
			if !nativetool.IsTerminalPhase(cp.GetPhase()) {
				if isError {
					cp.Phase = corev1.NativeToolPhase_NATIVE_TOOL_PHASE_FAILED
				} else {
					cp.Phase = corev1.NativeToolPhase_NATIVE_TOOL_PHASE_SUCCEEDED
				}
			}
			slot.meta = cp
			return cloneNativeToolMeta(cp)
		}
	}
	if unwrapped.Origin == corev1.ToolOrigin_TOOL_ORIGIN_UNSPECIFIED ||
		unwrapped.Origin == corev1.ToolOrigin_TOOL_ORIGIN_HARNESS_BUILTIN {
		return nil
	}
	phase := corev1.NativeToolPhase_NATIVE_TOOL_PHASE_SUCCEEDED
	if isError {
		phase = corev1.NativeToolPhase_NATIVE_TOOL_PHASE_FAILED
	}
	return nativetool.BuildPreProjection(unwrapped, phase, "")
}

// OnNativeEvent 受理单条执行现场旁路事件（Started / Updated / Completed），
// 执行 L0 -> L1 -> L2 双向认领并返回关联槽位及是否需要广播 NativeToolUpdatedEvent。
func (c *nativeToolCorrelator) OnNativeEvent(ev contracts.NativeToolEvent) (*harnessToolSlot, *nativeExecRecord, bool) {
	if c == nil || strings.TrimSpace(ev.ExecutionID) == "" {
		return nil, nil, false
	}
	execID := strings.TrimSpace(ev.ExecutionID)
	canonLower := strings.ToLower(strings.TrimSpace(ev.CanonicalName))
	if canonLower == "" && ev.Meta != nil {
		canonLower = strings.ToLower(strings.TrimSpace(ev.Meta.GetCanonicalName()))
	}
	argsHash := nativetool.CanonicalArgsHash(ev.RawArgsJSON)
	key := l1MatchKey{canonicalName: canonLower, argsHash: argsHash}

	rec := c.byExecID[execID]
	prevPhase := corev1.NativeToolPhase_NATIVE_TOOL_PHASE_UNSPECIFIED
	if rec == nil {
		c.evictIfFull()
		rec = &nativeExecRecord{
			execID:        execID,
			toolCallID:    strings.TrimSpace(ev.ToolCallID),
			canonicalName: canonLower,
			argsHash:      argsHash,
			l1Key:         key,
			inFlight:      ev.Kind != contracts.NativeToolEventCompleted,
			meta:          cloneNativeToolMeta(ev.Meta),
			durationMs:    ev.DurationMs,
			isError:       ev.IsError,
			timestampMs:   ev.TimestampMs,
			turnID:        strings.TrimSpace(ev.TurnID),
		}
		c.byExecID[execID] = rec
		c.execOrder = append(c.execOrder, execID)
		if rec.toolCallID != "" && c.onMirrorBind != nil {
			c.onMirrorBind(rec.execID, rec.toolCallID)
		}
	} else {
		if rec.toolCallID == "" && strings.TrimSpace(ev.ToolCallID) != "" {
			rec.toolCallID = strings.TrimSpace(ev.ToolCallID)
			if c.onMirrorBind != nil {
				c.onMirrorBind(rec.execID, rec.toolCallID)
			}
		}
		if rec.meta != nil {
			prevPhase = rec.meta.GetPhase()
		}
		if ev.Kind == contracts.NativeToolEventCompleted {
			rec.inFlight = false
			rec.durationMs = ev.DurationMs
			rec.isError = ev.IsError
		}
		if ev.TimestampMs > 0 {
			rec.timestampMs = ev.TimestampMs
		}
		if ev.Meta != nil && canApplyMonotonicMeta(rec.meta, ev.Meta) {
			rec.meta = cloneNativeToolMeta(ev.Meta)
		}
	}

	newlyBound := false
	if rec.boundSlotKey == "" {
		if slot := c.matchPendingSlotForNative(rec); slot != nil {
			c.bindPair(slot, rec)
			newlyBound = true
		} else {
			c.ensureEarlyNative(rec)
		}
	}

	if rec.boundSlotKey == "" {
		return nil, rec, false
	}
	slot := c.slotsByKey[rec.boundSlotKey]
	if slot == nil {
		return nil, rec, false
	}
	if rec.meta != nil && canApplyMonotonicMeta(slot.meta, rec.meta) {
		slot.meta = cloneNativeToolMeta(rec.meta)
	}

	// 决定是否持久化并广播离散跃迁帧：
	//   - Updated 离散阶段跃迁（WAITING_APPROVAL / WAITING_HUMAN / RUNNING 恢复 / 进度更新）；
	//   - Completed 权威终态投影（落定 artifact_id/version、browser 标题/标签、computer 脱敏详情）；
	//   - Started 首次从 PREPARING 切入 RUNNING 且已经绑定槽位。
	shouldEmit := false
	switch ev.Kind {
	case contracts.NativeToolEventUpdated, contracts.NativeToolEventCompleted:
		shouldEmit = true
	case contracts.NativeToolEventStarted:
		shouldEmit = newlyBound || prevPhase != rec.meta.GetPhase()
	}
	return slot, rec, shouldEmit
}

// CollectSyntheticFallbacks 收集回合结算时属于强产出写操作（artifact create/update/import/restore 成功）
// 且未被任何父或外部子代理认领的执行记录；若本回合存在运行同名工具或未知代理壳的外部子代理则保守跳过。
func (c *nativeToolCorrelator) CollectSyntheticFallbacks() []*nativeExecRecord {
	if c == nil || len(c.execOrder) == 0 {
		return nil
	}
	if c.subagentUnattributedTools["*"] {
		return nil
	}
	var out []*nativeExecRecord
	for _, execID := range c.execOrder {
		rec := c.byExecID[execID]
		if rec == nil || rec.boundSlotKey != "" || rec.meta == nil {
			continue
		}
		if rec.meta.GetPhase() != corev1.NativeToolPhase_NATIVE_TOOL_PHASE_SUCCEEDED {
			continue
		}
		if !isStrongOutputWriteMeta(rec.meta) {
			continue
		}
		if c.subagentUnattributedTools[rec.canonicalName] {
			continue
		}
		out = append(out, rec)
	}
	return out
}

func (c *nativeToolCorrelator) matchUnclaimedNativeForSlot(slot *harnessToolSlot) *nativeExecRecord {
	if slot == nil || slot.proxyIncomplete {
		return nil
	}
	// 1. L0：仅父主线精确 ToolCallID 匹配（Bamboo 进程内直通 100% 命中）。
	if slot.subagentID == "" && slot.toolCallID != "" {
		for _, execID := range c.execOrder {
			rec := c.byExecID[execID]
			if rec != nil && rec.boundSlotKey == "" && rec.toolCallID != "" && rec.toolCallID == slot.toolCallID {
				return rec
			}
		}
	}
	// 2. L1：(canonicalName, CanonicalArgsHash) 1:1 FIFO 认领。
	if queue := c.earlyNative[slot.l1Key]; len(queue) > 0 {
		for _, rec := range queue {
			if rec != nil && rec.boundSlotKey == "" {
				return rec
			}
		}
	}
	// 3. L2：单在途弱匹配互斥兜底（仅当跨父+全部外部子代理同名未绑槽位与未认领执行各仅唯一 1 条时才允许）。
	if slot.origin != corev1.ToolOrigin_TOOL_ORIGIN_HARNESS_BUILTIN && slot.canonicalName != "" {
		return c.matchL2UniqueNativeForSlot(slot)
	}
	return nil
}

func (c *nativeToolCorrelator) matchPendingSlotForNative(rec *nativeExecRecord) *harnessToolSlot {
	if rec == nil {
		return nil
	}
	// 1. L0：精确 ToolCallID 直绑（Bamboo 进程内直通）。
	if rec.toolCallID != "" {
		slotKey := contracts.ToolCallSlotKey("", rec.toolCallID)
		if slot := c.slotsByKey[slotKey]; slot != nil && slot.boundExecID == "" {
			return slot
		}
	}
	// 2. L1：(canonicalName, CanonicalArgsHash) 1:1 FIFO 认领（同时覆盖父主线与外部子代理）。
	if queue := c.pendingHarnessSlots[rec.l1Key]; len(queue) > 0 {
		for _, slot := range queue {
			if slot != nil && slot.boundExecID == "" {
				return slot
			}
		}
	}
	// 3. L2：单在途弱匹配互斥兜底。
	return c.matchL2UniqueSlotForNative(rec)
}

func (c *nativeToolCorrelator) matchL2UniqueNativeForSlot(target *harnessToolSlot) *nativeExecRecord {
	if c.hasUnboundIncompleteProxySlot() {
		return nil
	}
	unboundSlots := 0
	for _, s := range c.slotsByKey {
		if s != nil && s.boundExecID == "" && s.canonicalName == target.canonicalName {
			unboundSlots++
			if unboundSlots > 1 {
				return nil
			}
		}
	}
	if unboundSlots != 1 {
		return nil
	}
	var candidate *nativeExecRecord
	unclaimedCount := 0
	for _, execID := range c.execOrder {
		r := c.byExecID[execID]
		if r != nil && r.boundSlotKey == "" && r.canonicalName == target.canonicalName {
			candidate = r
			unclaimedCount++
			if unclaimedCount > 1 {
				return nil
			}
		}
	}
	if unclaimedCount == 1 {
		return candidate
	}
	return nil
}

func (c *nativeToolCorrelator) matchL2UniqueSlotForNative(target *nativeExecRecord) *harnessToolSlot {
	if target.canonicalName == "" || c.hasUnboundIncompleteProxySlot() {
		return nil
	}
	unclaimedExecs := 0
	for _, execID := range c.execOrder {
		r := c.byExecID[execID]
		if r != nil && r.boundSlotKey == "" && r.canonicalName == target.canonicalName {
			unclaimedExecs++
			if unclaimedExecs > 1 {
				return nil
			}
		}
	}
	if unclaimedExecs != 1 {
		return nil
	}
	var candidate *harnessToolSlot
	unboundSlots := 0
	for _, s := range c.slotsByKey {
		if s != nil && s.boundExecID == "" && s.canonicalName == target.canonicalName {
			candidate = s
			unboundSlots++
			if unboundSlots > 1 {
				return nil
			}
		}
	}
	if unboundSlots == 1 {
		return candidate
	}
	return nil
}

func (c *nativeToolCorrelator) hasUnboundIncompleteProxySlot() bool {
	for _, s := range c.slotsByKey {
		if s != nil && s.boundExecID == "" && s.proxyIncomplete {
			return true
		}
	}
	return false
}

func (c *nativeToolCorrelator) bindPair(slot *harnessToolSlot, rec *nativeExecRecord) {
	slot.boundExecID = rec.execID
	rec.boundSlotKey = slot.slotKey
	c.removePendingSlot(slot)
	c.removeEarlyNative(rec)
	if rec.meta != nil && canApplyMonotonicMeta(slot.meta, rec.meta) {
		slot.meta = cloneNativeToolMeta(rec.meta)
	}
	if slot.toolCallID != "" && c.onMirrorBind != nil {
		c.onMirrorBind(rec.execID, slot.toolCallID)
	}
}

func (c *nativeToolCorrelator) ensurePendingSlot(slot *harnessToolSlot) {
	queue := c.pendingHarnessSlots[slot.l1Key]
	for _, existing := range queue {
		if existing == slot {
			return
		}
	}
	c.pendingHarnessSlots[slot.l1Key] = append(queue, slot)
}

func (c *nativeToolCorrelator) removePendingSlot(slot *harnessToolSlot) {
	queue := c.pendingHarnessSlots[slot.l1Key]
	if len(queue) == 0 {
		return
	}
	kept := queue[:0]
	for _, existing := range queue {
		if existing != slot {
			kept = append(kept, existing)
		}
	}
	if len(kept) == 0 {
		delete(c.pendingHarnessSlots, slot.l1Key)
	} else {
		c.pendingHarnessSlots[slot.l1Key] = kept
	}
}

func (c *nativeToolCorrelator) ensureEarlyNative(rec *nativeExecRecord) {
	queue := c.earlyNative[rec.l1Key]
	for _, existing := range queue {
		if existing == rec {
			return
		}
	}
	c.earlyNative[rec.l1Key] = append(queue, rec)
}

func (c *nativeToolCorrelator) removeEarlyNative(rec *nativeExecRecord) {
	queue := c.earlyNative[rec.l1Key]
	if len(queue) == 0 {
		return
	}
	kept := queue[:0]
	for _, existing := range queue {
		if existing != rec {
			kept = append(kept, existing)
		}
	}
	if len(kept) == 0 {
		delete(c.earlyNative, rec.l1Key)
	} else {
		c.earlyNative[rec.l1Key] = kept
	}
}

func (c *nativeToolCorrelator) evictIfFull() {
	if len(c.byExecID) < maxNativeCorrelatorEntries {
		return
	}
	for i, execID := range c.execOrder {
		rec := c.byExecID[execID]
		if rec == nil || !rec.inFlight {
			if rec != nil {
				c.removeEarlyNative(rec)
			}
			delete(c.byExecID, execID)
			c.execOrder = append(c.execOrder[:i], c.execOrder[i+1:]...)
			if c.onMirrorDelete != nil {
				c.onMirrorDelete(execID)
			}
			return
		}
	}
	// 全量在途的极端情况：驱逐最早一条避免内存无界增长。
	if len(c.execOrder) > 0 {
		oldest := c.execOrder[0]
		if rec := c.byExecID[oldest]; rec != nil {
			c.removeEarlyNative(rec)
		}
		delete(c.byExecID, oldest)
		c.execOrder = c.execOrder[1:]
		if c.onMirrorDelete != nil {
			c.onMirrorDelete(oldest)
		}
	}
}

func isStrongOutputWriteMeta(meta *corev1.ToolInvocationMeta) bool {
	if meta == nil || meta.GetNativeDomain() != corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_ARTIFACT {
		return false
	}
	switch meta.GetNativeAction() {
	case "create", "update", "import", "restore":
		return true
	default:
		return false
	}
}

func canApplyMonotonicMeta(existing, incoming *corev1.ToolInvocationMeta) bool {
	if incoming == nil {
		return false
	}
	if existing == nil {
		return true
	}
	if nativetool.IsTerminalPhase(existing.GetPhase()) && !nativetool.IsTerminalPhase(incoming.GetPhase()) {
		return false
	}
	return true
}

func cloneNativeToolMeta(meta *corev1.ToolInvocationMeta) *corev1.ToolInvocationMeta {
	if meta == nil {
		return nil
	}
	cp, _ := proto.Clone(meta).(*corev1.ToolInvocationMeta)
	return cp
}

func marshalCompactJSON(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return "{}"
	}
	return string(b)
}
