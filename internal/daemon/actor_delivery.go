package daemon

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/delivery"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// actorDelivery 由 SessionActor.loop 单写。驱动协程只能投回结果，不能推进整轮。
type actorDelivery struct {
	boundary                  boundaryDelivery
	store                     contracts.DeliveryStore
	settings                  func() (bool, bool)
	issues                    []contracts.DeliveryRecord // 只供人工核对，绝不参与出队
	pending                   []contracts.DeliveryRecord
	steering                  []contracts.DeliveryRecord
	engineSteer, engineFollow []string
	results                   chan steerResult
	paused                    atomic.Bool
	generation, topology      uint64
	restoreErr                error
}

type steerResult struct {
	batch []contracts.DeliveryRecord
	gen   uint64
	err   error
}

func (d *actorDelivery) init(store contracts.Store, settings func() (bool, bool)) {
	d.store, _ = store.(contracts.DeliveryStore)
	d.settings = settings
	d.results = make(chan steerResult, 1)
}

func enableHostQueue(caps *corev1.HarnessCapabilities) {
	caps.DaemonFollowUp = true
	caps.SupportsFollowUp = true
	caps.SupportsQueueControl = true
}

func (p *DaemonCorePool) deliverySettings() (bool, bool) {
	if p.config != nil {
		if cfg, err := p.config.Settings(context.Background()); err == nil && cfg != nil {
			return cfg.MergeSteering, cfg.MergeFollowUp
		}
	}
	return false, false
}

func (a *SessionActor) deliveryTopology() uint64 {
	a.metaMu.RLock()
	defer a.metaMu.RUnlock()
	return a.topoEpoch
}

func (a *SessionActor) deliveryScopeCurrent() bool {
	d := &a.delivery
	return !d.paused.Load() && d.generation == a.harnessGen && d.topology == a.deliveryTopology() && a.pendingModeSwitch == nil && a.pendingWorkspaceSync == nil
}

// 冷启动绝不从 SQLite 自动重放：原引擎可能在断线前已读到指令。
func (a *SessionActor) restoreDeliveries() {
	d := &a.delivery
	if d.store == nil {
		return
	}
	rows, err := d.store.ListDeliveries(context.Background(), a.sessionID)
	d.restoreErr = err
	for _, r := range rows {
		d.restoreRecord(r)
	}
	d.paused.Store(d.hasPending() || err != nil)
}

func (d *actorDelivery) restoreRecord(r contracts.DeliveryRecord) {
	switch r.State {
	case "pending":
		d.addPending(r)
	case "unknown", "rejected":
		d.issues = append(d.issues, r)
	}
}

func (d *actorDelivery) snapshot() *corev1.QueueUpdatedEvent {
	q := &corev1.QueueUpdatedEvent{Paused: d.paused.Load(), IssuesComplete: d.restoreErr == nil}
	for _, r := range d.issues {
		q.Issues = append(q.Issues, deliveryIssue(r))
	}
	for _, r := range d.boundary.items {
		q.Steering = append(q.Steering, r.Text)
		q.SteeringIds = append(q.SteeringIds, r.ClientCmdID)
	}
	q.Steering = append(q.Steering, d.engineSteer...)
	for _, r := range d.pending {
		q.FollowUp = append(q.FollowUp, r.Text)
		q.FollowUpIds = append(q.FollowUpIds, r.ClientCmdID)
	}
	q.FollowUp = append(q.FollowUp, d.engineFollow...)
	return q
}

func (p *DaemonCorePool) deliverySnapshot(snap *contracts.SessionSnapshotData) *corev1.QueueUpdatedEvent {
	p.mu.RLock()
	actor := p.actors[snap.Session.SessionID]
	p.mu.RUnlock()
	var view actorDelivery
	for _, r := range snap.Deliveries {
		view.restoreRecord(r)
	}
	view.paused.Store(view.hasPending() && (actor == nil || actor.delivery.paused.Load()))
	q := view.snapshot()
	for _, r := range snap.Deliveries {
		if r.State != "pending" {
			q.DeliveryId = r.ClientCmdID
			q.DeliveryState = r.State
			if actor == nil && r.State == "dispatching" {
				q.DeliveryState = "unknown"
			}
		}
	}
	return q
}

func (a *SessionActor) queueFrame(q *corev1.QueueUpdatedEvent) *corev1.SessionServerFrame {
	return &corev1.SessionServerFrame{SessionId: a.sessionID, TurnId: a.session.ActiveTurnID, TimestampUnixMs: time.Now().UnixMilli(), Event: &corev1.SessionServerFrame_QueueUpdated{QueueUpdated: q}}
}

func (a *SessionActor) publishQueue(ctx context.Context) {
	_, _ = a.persistAndFanout(ctx, "queue_updated", a.queueFrame(a.delivery.snapshot()), nil, nil)
}

func (a *SessionActor) pauseDeliveries() {
	if a.delivery.hasPending() && !a.delivery.paused.Swap(true) {
		a.armBoundaryGate(false)
		a.publishQueue(context.Background())
	}
}

// commitDelivery 在同一事务内记录队列投影和状态，提交成功后才能发布。
func (a *SessionActor) commitDelivery(ctx context.Context, q *corev1.QueueUpdatedEvent, insert *contracts.DeliveryRecord, ids ...string) (uint64, error) {
	frame := a.queueFrame(q)
	payload, err := proto.Marshal(frame)
	if err != nil {
		return 0, err
	}
	ev := &contracts.StoredEvent{SessionID: a.sessionID, TurnID: frame.TurnId, EventType: "queue_updated", TimestampUnixMs: frame.TimestampUnixMs, Frame: frame, PayloadBytes: payload}
	var seq uint64
	if insert != nil {
		seq, err = a.delivery.store.AppendDeliveryTx(ctx, *insert, ev)
	} else {
		seq, err = a.delivery.store.UpdateDeliveriesTx(ctx, a.sessionID, ids, q.DeliveryState, ev)
	}
	if err != nil {
		return 0, mapDomainError(err)
	}
	frame.Seq = seq
	a.session.LatestSeq = seq
	a.session.UpdatedUnixMs = frame.TimestampUnixMs
	a.recordAndFanout(frame)
	return seq, nil
}

func (a *SessionActor) acceptDelivery(ctx context.Context, req *corev1.SendSessionCommandRequest, client ClientIdentity) (*corev1.SendSessionCommandResponse, error) {
	d := &a.delivery
	intent, text, target := delivery.FollowUp, req.GetFollowUp().GetText(), req.GetFollowUp().GetExpectedTurnId()
	if cmd := req.GetSteer(); cmd != nil {
		intent, text, target = delivery.Steer, cmd.Text, cmd.ExpectedTurnId
	}
	if strings.TrimSpace(text) == "" {
		return nil, status.Error(codes.InvalidArgument, "delivery text is required")
	}
	if d.store == nil {
		return nil, status.Error(codes.Unimplemented, "durable delivery is unavailable")
	}
	if d.restoreErr != nil {
		return nil, mapDomainError(d.restoreErr)
	}
	// 在存储 I/O 前绑定当前范围，不能在写入后把旧批次重新归到新拓扑。
	epoch := a.deliveryTopology()
	old, err := d.store.GetDelivery(ctx, a.sessionID, req.ClientCmdId)
	if err != nil {
		return nil, mapDomainError(err)
	}
	if old != nil {
		if old.ClientID != client.ID || old.ClientKind != client.Kind || old.Text != text || old.Intent != string(intent) || (target != "" && target != old.TargetTurnID) {
			return nil, status.Error(codes.AlreadyExists, "delivery command id already used")
		}
		return &corev1.SendSessionCommandResponse{Status: corev1.CommandAckStatus_COMMAND_ACK_STATUS_DUPLICATE, Seq: old.Seq, TurnId: old.TargetTurnID, Message: old.State}, nil
	}
	if _, used := a.idemp.Get(req.ClientCmdId); used {
		return nil, status.Error(codes.AlreadyExists, "command id already used")
	}
	_, bound := a.harness.(delivery.TurnSteerer)
	native := bound && a.harness.Capabilities().GetSupportsSteer()
	profile := delivery.Profile{InPlace: native || canYieldForSteer(a.harness), HostQueue: true}
	if err := delivery.Decide(profile, intent, a.session.ActiveTurnID, target); err != nil {
		if errors.Is(err, contracts.ErrUnsupported) {
			return nil, status.Error(codes.Unimplemented, "same-turn steering is unavailable")
		}
		return nil, status.Error(codes.FailedPrecondition, "delivery target is no longer active")
	}
	if !d.hasPending() && len(d.steering) == 0 {
		d.generation = a.harnessGen
		d.topology = epoch
	}
	if a.harness == nil || !a.deliveryScopeCurrent() {
		return nil, status.Error(codes.FailedPrecondition, "delivery unavailable; recover paused messages first")
	}
	// 限制单次快照及事件大小，不能挤掉早先已受理的消息。
	size := len(text)
	for _, queue := range [][]contracts.DeliveryRecord{d.pending, d.steering, d.boundary.items, d.issues} {
		for _, item := range queue {
			size += len(item.Text)
		}
	}
	if size > 256<<10 || len(d.pending)+len(d.steering)+len(d.boundary.items)+len(d.issues) >= 64 || len(req.ClientCmdId) > 256 {
		return nil, status.Error(codes.ResourceExhausted, "session delivery queue full")
	}
	item := contracts.DeliveryRecord{SessionID: a.sessionID, ClientCmdID: req.ClientCmdId, ClientID: client.ID, ClientKind: client.Kind, Intent: string(intent), Text: text, TargetTurnID: a.session.ActiveTurnID, State: "pending"}
	q := d.snapshot()
	if intent == delivery.Steer && native {
		item.State = "dispatching"
	} else if intent == delivery.Steer {
		q.Steering = slices.Insert(q.Steering, len(q.SteeringIds), text)
		q.SteeringIds = append(q.SteeringIds, item.ClientCmdID)
	} else {
		q.FollowUp = append(q.FollowUp, text)
		q.FollowUpIds = append(q.FollowUpIds, item.ClientCmdID)
	}
	q.DeliveryId = item.ClientCmdID
	q.DeliveryState = item.State
	seq, err := a.commitDelivery(ctx, q, &item)
	if err != nil {
		return nil, err
	}
	item.Seq = seq
	if intent == delivery.Steer && native {
		d.steering = append(d.steering, item)
		if len(d.steering) == 1 {
			a.startSteer()
		}
	} else {
		d.addPending(item)
		if !a.deliveryScopeCurrent() {
			a.pauseDeliveries()
		} else if intent == delivery.Steer {
			a.armBoundaryGate(true)
		}
	}
	return &corev1.SendSessionCommandResponse{Status: corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED, Seq: seq, TurnId: item.TargetTurnID, Message: item.State}, nil
}

// startSteer 最多保留一个在途驱动请求。其生命周期不绑定客户端 RPC；
// 某些 ACP SDK 会把请求 context 的取消升级为整个会话的取消。
func (a *SessionActor) startSteer() {
	d := &a.delivery
	item := d.steering[0]
	h := a.harness
	driver, ok := h.(delivery.TurnSteerer)
	merge := false
	if d.settings != nil {
		merge, _ = d.settings()
	}
	// 原生批处理由驱动消费；其他驱动只合并在上一条回执前已受理的同源积压。
	setter, native := h.(delivery.MergeSetter)
	batch := delivery.Next(d.steering, merge && !native)
	result := steerResult{batch: batch, gen: a.harnessGen}
	if !ok || a.session.ActiveTurnID != item.TargetTurnID || !a.deliveryScopeCurrent() {
		result.err = contracts.ErrPreconditionFailed
		d.results <- result
		return
	}
	parts := make([]string, len(batch))
	for i, r := range batch {
		parts[i] = r.Text
	}
	epoch := d.topology
	go func() {
		if native {
			setter.SetSteerMerge(merge)
		}
		if epoch != a.deliveryTopology() || a.ActiveTurnID() != item.TargetTurnID {
			result.err = contracts.ErrPreconditionFailed
		} else {
			result.err = driver.SteerTurn(context.Background(), item.TargetTurnID, strings.Join(parts, "\n\n"))
		}
		select {
		case d.results <- result:
		case <-a.stopCh:
		}
	}()
}

func (a *SessionActor) finishSteer(result steerResult) {
	d := &a.delivery
	d.steering = d.steering[len(result.batch):]
	for _, item := range result.batch {
		a.recordSteerResult(item, result)
	}
	if len(d.steering) > 0 {
		a.startSteer()
	}
}

func (a *SessionActor) recordSteerResult(item contracts.DeliveryRecord, result steerResult) {
	ctx := context.Background()
	d := &a.delivery
	q := d.snapshot()
	q.DeliveryId = item.ClientCmdID
	switch {
	case errors.Is(result.err, contracts.ErrPreconditionFailed), errors.Is(result.err, contracts.ErrInvalidArgument), errors.Is(result.err, contracts.ErrUnsupported):
		q.DeliveryState = "rejected"
		q.Reason = "steer not inserted"
	case result.err != nil || result.gen != a.harnessGen || item.TargetTurnID != a.session.ActiveTurnID:
		q.DeliveryState = "unknown"
		q.Reason = "steer result unknown; do not resend automatically"
		if len(d.pending) > 0 {
			d.paused.Store(true)
			q.Paused = true
		}
	default:
		q.DeliveryState = "accepted"
	}
	if q.DeliveryState != "accepted" {
		item.State = q.DeliveryState
		q.Issues = append(q.Issues, deliveryIssue(item))
	}
	if _, err := a.commitDelivery(ctx, q, nil, item.ClientCmdID); err != nil {
		a.pauseDeliveries()
	} else if q.DeliveryState != "accepted" {
		d.issues = append(d.issues, item)
	} else {
		frame := &corev1.SessionServerFrame{SessionId: a.sessionID, TurnId: item.TargetTurnID, TimestampUnixMs: time.Now().UnixMilli(), Event: &corev1.SessionServerFrame_SteerCommitted{SteerCommitted: &corev1.SteerCommittedEvent{ClientCmdId: item.ClientCmdID, ClientId: item.ClientID, Text: item.Text}}}
		_, _ = a.persistAndFanout(ctx, "steer_committed", frame, nil, nil)
	}
}

// onDeliveryBoundary 只由已落库的整轮终态触发。不能挂在工具完成或文本流结束处。
func (a *SessionActor) onDeliveryBoundary(completed bool) bool {
	d := &a.delivery
	if len(d.pending) == 0 || d.paused.Load() {
		return false
	}
	if !completed || len(d.steering) > 0 || d.generation != a.harnessGen || d.topology != a.deliveryTopology() || a.hasPendingApprovalsInLoop() || a.harness == nil {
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
		_, merge = d.settings()
	}
	batch := delivery.Next(d.pending, merge)
	ids := make([]string, len(batch))
	parts := make([]string, len(batch))
	for i, item := range batch {
		ids[i] = item.ClientCmdID
		parts[i] = item.Text
	}
	client := ClientIdentity{ID: batch[0].ClientID, Kind: batch[0].ClientKind}
	ctx := context.Background()
	_, err := a.handleSubmitTurn(ctx, "queued_"+uuid.NewString(), client, &corev1.SubmitTurnCommand{Prompt: strings.Join(parts, "\n\n")}, ids...)
	if err != nil {
		a.pauseDeliveries()
	}
	a.publishQueue(ctx)
	return err == nil
}

func (a *SessionActor) clearDeliveries(ctx context.Context) (uint64, []string, []string, error) {
	d := &a.delivery
	var steer, follow []string
	var err error
	if len(d.steering) > 0 || d.boundary.stopping != "" {
		return 0, nil, nil, status.Error(codes.FailedPrecondition, "steer still in flight")
	}
	if qc, ok := a.harness.(contracts.QueueControlSession); ok {
		steer, follow, err = qc.ClearQueue(ctx)
		if err != nil {
			return 0, nil, nil, mapDomainError(err)
		}
	} else if d.store == nil {
		return 0, nil, nil, status.Error(codes.Unimplemented, "queue control unavailable")
	}
	q := &corev1.QueueUpdatedEvent{DeliveryState: "cleared", IssuesComplete: d.restoreErr == nil, Issues: d.snapshot().Issues}
	var seq uint64
	if d.hasPending() {
		ids := make([]string, 0, len(d.pending)+len(d.boundary.items))
		for _, r := range d.boundary.items {
			ids = append(ids, r.ClientCmdID)
			steer = append(steer, r.Text)
		}
		for _, r := range d.pending {
			ids = append(ids, r.ClientCmdID)
			follow = append(follow, r.Text)
		}
		seq, err = a.commitDelivery(ctx, q, nil, ids...)
	} else {
		seq, err = a.persistAndFanout(ctx, "queue_updated", a.queueFrame(q), nil, nil)
	}
	if err != nil {
		return 0, nil, nil, mapDomainError(err)
	}
	a.armBoundaryGate(false)
	d.boundary.items = nil
	d.pending = nil
	d.engineSteer = nil
	d.engineFollow = nil
	d.paused.Store(false)
	return seq, steer, follow, nil
}
