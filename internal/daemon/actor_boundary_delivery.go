package daemon

import (
	"context"
	"errors"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/delivery"
	"github.com/google/uuid"
)

// boundaryDelivery 为不支持原生插队的引擎保留一条优先队列（design/0054）。
// 整轮 ID 由 Actor 持有；只有驱动看见内部执行段 ID，避免迟到的旧终态结算新段。
type boundaryDelivery struct {
	items           []contracts.DeliveryRecord
	segment         string
	stopping        string
	provider, model string
}

func canYieldForSteer(h contracts.HarnessSession) bool { return delivery.CanYield(h) }

func classifySteerCapability(h contracts.HarnessSession) corev1.SteerCapability {
	return delivery.ClassifySteerCapability(h)
}

func defersSteerUntilApprovalResolved(h contracts.HarnessSession) bool {
	if r, ok := h.(delivery.SteerAfterApprovalResolver); ok {
		return r.DefersSteerUntilApprovalResolved()
	}
	return false
}

func (d *actorDelivery) hasPending() bool {
	return len(d.pending) > 0 || len(d.boundary.items) > 0 || len(d.steerDeferred) > 0
}

func (d *actorDelivery) hasActiveSteer() bool {
	return len(d.steering) > 0 || len(d.steerQueued) > 0
}

func (d *actorDelivery) addPending(r contracts.DeliveryRecord) {
	if r.Intent == string(delivery.Steer) {
		d.boundary.items = append(d.boundary.items, r)
	} else {
		d.pending = append(d.pending, r)
	}
}

func (a *SessionActor) driverTurnID(turnID string) string {
	if segment := a.delivery.boundary.segment; segment != "" && turnID != "" {
		return segment
	}
	return turnID
}

func (a *SessionActor) armBoundaryGate(pending bool) {
	if gate, ok := a.harness.(delivery.BoundaryGate); ok && a.session.ActiveTurnID != "" {
		gate.SetBoundarySteer(a.driverTurnID(a.session.ActiveTurnID), pending)
	}
}

func (a *SessionActor) canResumeSteer() bool {
	d := &a.delivery
	return len(d.boundary.items) > 0 && !d.paused.Load() && a.harness != nil &&
		d.boundary.items[0].TargetTurnID == a.session.ActiveTurnID &&
		d.generation == a.harnessGen && d.topology == a.deliveryTopology() &&
		a.pendingModeSwitch == nil && a.pendingWorkspaceSync == nil &&
		len(a.activeToolCalls) == 0 && !a.hasPendingApprovalsInLoop() && !a.isWaitingForDecision()
}

// requestBoundaryStop 只在已知的最后一个在途工具完成且结果已经落盘后调用。
// “当前没有工具”也可能是在推理，不是发送消息时就能打断的依据。
func (a *SessionActor) requestBoundaryStop(ctx context.Context) {
	b := &a.delivery.boundary
	stopper, ok := a.harness.(delivery.BoundaryStopper)
	if !ok || b.stopping != "" || !a.canResumeSteer() {
		return
	}
	id := a.driverTurnID(a.session.ActiveTurnID)
	stopCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := stopper.StopAtBoundary(stopCtx, id); err != nil {
		if errors.Is(err, delivery.ErrBoundaryPassed) {
			// 没有发起停止；仅允许随后的自然完成触发接续，ABORTED 仍需暂停。
			return
		}
		a.pauseDeliveries()
		a.emitModeSwitchNotice(ctx, "warning", "steer_boundary_failed", boundarySteerText(continuationLocaleFromContext(ctx), "boundary_failed"))
		return
	}
	// 写出停止请求并不代表引擎已释放，必须等同一执行段的结束事件。
	b.stopping = id
}

// continueAtBoundary 在底层执行段停稳后优先消费插队消息。返回 true 时吞掉内部
// 终态；不提交第二个用户整轮，不关闭工具上下文，不改变权限、审批或子会话状态。
func (a *SessionActor) continueAtBoundary(ctx context.Context, ev *contracts.CanonicalEvent) bool {
	d := &a.delivery
	b := &d.boundary
	turn := a.session.ActiveTurnID
	requested := b.stopping != "" && b.stopping == a.driverTurnID(turn)
	b.stopping = ""
	if len(b.items) == 0 || d.paused.Load() {
		return false
	}
	final := ev.TurnStatus
	if (final != corev1.TurnStatus_TURN_STATUS_COMPLETED && !(requested && final == corev1.TurnStatus_TURN_STATUS_ABORTED)) || !a.canResumeSteer() {
		a.pauseDeliveries()
		return false
	}
	select {
	case <-a.stopCh:
		return false
	default:
	}
	merge := false
	if d.settings != nil {
		merge, _ = d.settings()
	}
	batch := delivery.Next(b.items, merge)
	ids := make([]string, len(batch))
	parts := make([]string, 0, len(batch))
	mentionSeen := make(map[string]struct{})
	var mergedMentions []string
	var mergedAttachments []*corev1.TurnAttachment
	overrideProvider, overrideModel := "", ""
	for i, r := range batch {
		ids[i] = r.ClientCmdID
		if strings.TrimSpace(r.Text) != "" {
			parts = append(parts, r.Text)
		}
		for _, m := range r.Mentions {
			if _, ok := mentionSeen[m]; !ok {
				mentionSeen[m] = struct{}{}
				mergedMentions = append(mergedMentions, m)
			}
		}
		if len(r.Attachments) > 0 {
			mergedAttachments = append(mergedAttachments, r.Attachments...)
		}
		if r.ModelProvider != "" || r.ModelID != "" {
			overrideProvider, overrideModel = r.ModelProvider, r.ModelID
		}
	}
	// Bamboo 等驱动先校验并冻结模型，优先使用本条插队携带的模型覆盖，失败时消息仍为 pending，用户可直接取回。
	start := a.harness.StartTurn
	provider, model := b.provider, b.model
	if overrideProvider != "" || overrideModel != "" {
		provider, model = overrideProvider, overrideModel
	}
	if preparer, ok := a.harness.(contracts.TurnPreparer); ok {
		prepared, err := preparer.PrepareTurn(ctx, provider, model)
		if err != nil || prepared.Start == nil {
			a.pauseDeliveries()
			a.emitModeSwitchNotice(ctx, "warning", "steer_model_unavailable", boundarySteerText(continuationLocaleFromContext(ctx), "model_unavailable"))
			return false
		}
		provider, model, start = prepared.ModelProvider, prepared.ModelID, prepared.Start
	}
	turnAttachments, _, attErr := prepareTurnAttachments(ctx, a.sessionID, a.session.ProjectID, a.projects, mergedAttachments)
	if attErr != nil {
		a.pauseDeliveries()
		a.emitModeSwitchNotice(ctx, "warning", "steer_attachment_unavailable", boundarySteerText(continuationLocaleFromContext(ctx), "attachment_unavailable"))
		return false
	}
	if !a.deliveryScopeCurrent() {
		a.pauseDeliveries()
		return false
	}
	q := d.snapshot()
	q.DeliveryId, q.DeliveryState = ids[0], "dispatching"
	if _, err := a.commitDelivery(ctx, q, nil, ids...); err != nil {
		a.pauseDeliveries()
		return false
	}
	b.items = b.items[len(batch):]
	// 不把上段的用量吞掉，也不在后段重复计入。对外仍使用原整轮 ID。
	if ev.Usage != nil && !a.turnUsageEmitted || ev.ContextWindow != nil {
		usage := ev.Usage
		if a.turnUsageEmitted {
			usage = nil
		}
		a.handleHarnessEvent(contracts.CanonicalEvent{Kind: contracts.CanonicalEventUsageUpdated, TurnID: a.driverTurnID(turn), Usage: usage, ContextWindow: ev.ContextWindow})
	}
	a.turnUsageEmitted = false
	segment := "segment_" + uuid.NewString()
	prompt := strings.Join(parts, "\n\n")
	if requested {
		prompt = boundarySteerText(continuationLocaleFromContext(ctx), "continue_prefix") + prompt
	}

	// BUG 0096: 边界续跑段补齐 ContextDeltas、拓扑更新、Skill 前言与虚拟路径 Mentions 翻译。
	var hasPendingContextDeltas bool
	if a.store != nil {
		if deltas, derr := a.store.ListPendingContextDeltas(ctx, a.sessionID); derr == nil && len(deltas) > 0 {
			if prefix := FormatContextDeltaPrefix(deltas); prefix != "" {
				hasPendingContextDeltas = true
				if strings.TrimSpace(prompt) != "" {
					prompt = prefix + "\n\n" + prompt
				} else {
					prompt = prefix
				}
			}
		}
	}
	var (
		preambles   []string
		envPreamble string
	)
	if topoUpdates := a.drainTopologyUpdates(); len(topoUpdates) > 0 {
		var tb strings.Builder
		tb.WriteString("[Project Topology Update]\n")
		for _, upd := range topoUpdates {
			tb.WriteString("- ")
			tb.WriteString(upd)
			tb.WriteByte('\n')
		}
		envPreamble = strings.TrimSpace(tb.String())
		preambles = append(preambles, envPreamble)
	}
	skillNotice, commitSkills := a.prepareTurnSkillPreamble(ctx)
	if skillNotice != "" {
		preambles = append(preambles, skillNotice)
	}
	if len(preambles) > 0 {
		prompt = strings.Join(preambles, "\n\n") + "\n\n" + prompt
	}
	mentions := append([]string(nil), mergedMentions...)
	if a.projects != nil && a.session.ProjectID != "" && len(mentions) > 0 {
		for i, m := range mentions {
			if tr, trErr := a.projects.TranslateRealToVirtual(ctx, a.session.ProjectID, m); trErr == nil && tr.Matched && tr.TranslatedPath != "" {
				mentions[i] = tr.TranslatedPath
			}
		}
	}

	var handle contracts.TurnHandle
	var err error
	if !a.deliveryScopeCurrent() {
		err = contracts.ErrPreconditionFailed
	} else {
		handle, err = start(ctx, contracts.TurnInput{
			TurnID:        segment,
			Prompt:        prompt,
			Mentions:      mentions,
			Attachments:   turnAttachments,
			ModelProvider: provider,
			ModelID:       model,
		})
	}
	result := steerResult{gen: a.harnessGen, err: err}
	for _, r := range batch {
		a.recordSteerResult(r, result)
	}
	if err != nil {
		a.pauseDeliveries()
		ev.TurnStatus = corev1.TurnStatus_TURN_STATUS_FAILED
		ev.Usage = nil
		ev.ErrorMessage = boundarySteerText(continuationLocaleFromContext(ctx), "continue_failed")
		return false
	}
	if hasPendingContextDeltas && a.store != nil {
		_ = a.store.ConsumeContextDeltas(ctx, a.sessionID, turn)
	}
	if commitSkills != nil {
		commitSkills()
	}
	// userMsg 与先序 assistantMsg 已由 recordSteerResult -> persistAndFanoutSteerCommitted 精确记账，
	// 此处仅补充记录动态环境前导块与通道 B 技能增量，杜绝重复计入用户消息（design/0095）。
	if envPreamble != "" || skillNotice != "" {
		a.ensureContextTrackerLocked().RecordDynamicPreamble(envPreamble, skillNotice)
	}
	b.provider, b.model = provider, model
	b.segment = segment
	if handle.ExternalSessionID != "" {
		a.session.ExternalSessionID = handle.ExternalSessionID
	}
	if len(b.items) > 0 {
		a.armBoundaryGate(true)
	}
	return true
}
