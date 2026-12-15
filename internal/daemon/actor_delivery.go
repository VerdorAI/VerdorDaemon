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
	pausedByGate              bool // 仅因审批或任务决策等待态自动暂停；阻塞解除且回合正常结束后可安全自动续发（BUG 0097）
	generation, topology      uint64
	queueRevision             uint64             // 单调递增的权威队列版本号，用于多端 CAS 控制（BUG 0106）
	sendNowTargetID           string             // 服务端编排 SEND_NOW / dispatch_now 等待排空续发的目标投递 ID（BUG 0106）
	steerSeq                  uint64             // 原生 SteerTurn 批次代次号，用于中断/结算收敛后丢弃过期回执（BUG 0108）
	steerCancel               context.CancelFunc // 当前在途原生 SteerTurn 的取消函数（BUG 0108）
	restoreErr                error
}

type steerResult struct {
	batch    []contracts.DeliveryRecord
	gen      uint64
	steerSeq uint64
	err      error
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

// deliveryDisplayText 返回队列项面向用户的展示文本：正文为空时回退至附件文件名摘要，
// 避免纯图片/纯附件排队消息在切会话、重排或冷启动恢复后在队列栏显示为空白（BUG 0133）。
func deliveryDisplayText(r contracts.DeliveryRecord) string {
	if strings.TrimSpace(r.Text) != "" {
		return r.Text
	}
	if len(r.Attachments) == 0 {
		return r.Text
	}
	names := make([]string, 0, len(r.Attachments))
	for _, att := range r.Attachments {
		if n := strings.TrimSpace(att.GetName()); n != "" {
			names = append(names, n)
		}
	}
	return strings.Join(names, ", ")
}

func (d *actorDelivery) snapshot() *corev1.QueueUpdatedEvent {
	q := &corev1.QueueUpdatedEvent{
		Paused:         d.paused.Load(),
		IssuesComplete: d.restoreErr == nil,
		QueueRevision:  d.queueRevision,
	}
	for _, r := range d.issues {
		q.Issues = append(q.Issues, deliveryIssue(r))
	}
	for _, r := range d.boundary.items {
		q.Steering = append(q.Steering, deliveryDisplayText(r))
		q.SteeringIds = append(q.SteeringIds, r.ClientCmdID)
	}
	q.Steering = append(q.Steering, d.engineSteer...)
	for _, r := range d.pending {
		q.FollowUp = append(q.FollowUp, deliveryDisplayText(r))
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
	a.delivery.queueRevision++
	_, _ = a.persistAndFanout(ctx, "queue_updated", a.queueFrame(a.delivery.snapshot()), nil, nil)
}

func (a *SessionActor) pauseDeliveries() {
	a.delivery.pausedByGate = false
	if a.delivery.hasPending() && !a.delivery.paused.Swap(true) {
		a.armBoundaryGate(false)
		a.publishQueue(context.Background())
	}
}

// pauseDeliveriesForGate 仅在审批或任务决策等待态期间暂挂队列，区别于错误/中断/重载暂停。
func (a *SessionActor) pauseDeliveriesForGate() {
	if !a.delivery.hasPending() {
		return
	}
	if !a.delivery.paused.Load() {
		a.delivery.pausedByGate = true
		a.delivery.paused.Store(true)
		a.armBoundaryGate(false)
		a.publishQueue(context.Background())
	}
}

// resumeDeliveriesAfterGateClear 在所有待决审批与任务决策等待态清空后，唤醒被阻塞门控暂挂的插队或待发队列（BUG 0097）。
func (a *SessionActor) resumeDeliveriesAfterGateClear(ctx context.Context) {
	if a.hasPendingApprovalsInLoop() || a.isWaitingForDecision() || a.harness == nil {
		return
	}
	d := &a.delivery
	if d.pausedByGate && d.paused.Load() {
		d.pausedByGate = false
		d.paused.Store(false)
		a.publishQueue(ctx)
	}
	if a.session.ActiveTurnID != "" {
		if len(d.boundary.items) > 0 && !d.paused.Load() {
			a.armBoundaryGate(true)
			if len(a.activeToolCalls) == 0 {
				a.requestBoundaryStop(ctx)
			}
		}
		return
	}
	if len(d.pending) > 0 && !d.paused.Load() {
		a.onDeliveryBoundary(true)
	}
}

// commitDelivery 在同一事务内记录队列投影和状态，提交成功后才能发布。
func (a *SessionActor) commitDelivery(ctx context.Context, q *corev1.QueueUpdatedEvent, insert *contracts.DeliveryRecord, ids ...string) (uint64, error) {
	nextRev := a.delivery.queueRevision + 1
	q.QueueRevision = nextRev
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
	a.delivery.queueRevision = nextRev
	frame.Seq = seq
	a.session.LatestSeq = seq
	a.session.UpdatedUnixMs = frame.TimestampUnixMs
	a.recordAndFanout(frame)
	return seq, nil
}

func (a *SessionActor) acceptDelivery(ctx context.Context, req *corev1.SendSessionCommandRequest, client ClientIdentity) (*corev1.SendSessionCommandResponse, error) {
	var params deliveryAcceptParams
	params.intent = delivery.FollowUp
	params.text = req.GetFollowUp().GetText()
	params.targetTurnID = req.GetFollowUp().GetExpectedTurnId()
	params.mentions = append([]string(nil), req.GetFollowUp().GetMentions()...)
	params.modelProvider = strings.TrimSpace(req.GetFollowUp().GetModelProvider())
	params.modelID = strings.TrimSpace(req.GetFollowUp().GetModelId())
	params.attachments = req.GetFollowUp().GetAttachments()
	params.isDecisionReply = req.GetFollowUp().GetIsDecisionReply()
	if cmd := req.GetSteer(); cmd != nil {
		params.intent = delivery.Steer
		params.text = cmd.GetText()
		params.targetTurnID = cmd.GetExpectedTurnId()
		params.mentions = append([]string(nil), cmd.GetMentions()...)
		params.modelProvider = strings.TrimSpace(cmd.GetModelProvider())
		params.modelID = strings.TrimSpace(cmd.GetModelId())
		params.attachments = cmd.GetAttachments()
		params.isDecisionReply = false
	}
	return a.acceptDeliveryWithParams(ctx, req.GetClientCmdId(), client, params)
}

type deliveryAcceptParams struct {
	intent           delivery.Intent
	text             string
	targetTurnID     string
	mentions         []string
	modelProvider    string
	modelID          string
	attachments      []*corev1.TurnAttachment
	isDecisionReply  bool
	headPriority     bool // 强制插入队首（用于 SEND_NOW 与决策回复）
	allowWhilePaused bool // 允许在暂停态先持久化入队（用于 SEND_NOW 随后立即中断并续发）
}

func (a *SessionActor) acceptDeliveryWithParams(ctx context.Context, cmdID string, client ClientIdentity, p deliveryAcceptParams) (*corev1.SendSessionCommandResponse, error) {
	d := &a.delivery
	intent := p.intent
	text := p.text
	target := p.targetTurnID
	mentions := p.mentions
	modelProvider := p.modelProvider
	modelID := p.modelID
	attachments := p.attachments
	isDecisionReply := p.isDecisionReply
	if strings.TrimSpace(text) == "" && len(attachments) == 0 && len(mentions) == 0 {
		return nil, status.Error(codes.InvalidArgument, "delivery text or attachments are required")
	}
	if d.store == nil {
		return nil, status.Error(codes.Unimplemented, "durable delivery is unavailable")
	}
	if d.restoreErr != nil {
		return nil, mapDomainError(d.restoreErr)
	}
	// 在存储 I/O 前绑定当前范围，不能在写入后把旧批次重新归到新拓扑。
	epoch := a.deliveryTopology()
	old, err := d.store.GetDelivery(ctx, a.sessionID, cmdID)
	if err != nil {
		return nil, mapDomainError(err)
	}
	if old != nil {
		if old.ClientID != client.ID || old.ClientKind != client.Kind || old.Text != text || old.Intent != string(intent) || (target != "" && target != old.TargetTurnID) {
			return nil, status.Error(codes.AlreadyExists, "delivery command id already used")
		}
		disp, opState := deliveryRecordStatusToProto(old)
		return &corev1.SendSessionCommandResponse{
			Status:         corev1.CommandAckStatus_COMMAND_ACK_STATUS_DUPLICATE,
			Seq:            old.Seq,
			TurnId:         old.TargetTurnID,
			Message:        old.State,
			DeliveryId:     old.ClientCmdID,
			Disposition:    disp,
			OperationState: opState,
			StateRevision:  d.queueRevision,
			ClientCmdId:    cmdID,
		}, nil
	}
	if _, used := a.idemp.Get(cmdID); used {
		return nil, status.Error(codes.AlreadyExists, "command id already used")
	}
	_, bound := a.harness.(delivery.TurnSteerer)
	native := bound && a.harness.Capabilities().GetSupportsSteer()
	hasRichSteerPayload := len(attachments) > 0 || modelProvider != "" || modelID != ""
	// 原生 Steer 通道仅传输纯文本；若用户携带附件或模型覆盖且支持边界让出，则走边界段完整载荷透传。
	useNativeSteer := intent == delivery.Steer && native && !hasRichSteerPayload
	profile := delivery.Profile{InPlace: native || canYieldForSteer(a.harness), HostQueue: true}
	if err := delivery.Decide(profile, intent, a.session.ActiveTurnID, target); err != nil {
		if errors.Is(err, contracts.ErrUnsupported) {
			return nil, status.Error(codes.Unimplemented, "same-turn steering is unavailable")
		}
		return nil, status.Error(codes.FailedPrecondition, "delivery target is no longer active")
	}
	if intent == delivery.Steer && !useNativeSteer && !canYieldForSteer(a.harness) {
		return nil, status.Error(codes.Unimplemented, "same-turn steering with attachments or model override requires boundary support")
	}
	if !d.hasPending() && len(d.steering) == 0 {
		d.generation = a.harnessGen
		d.topology = epoch
	}
	if a.harness == nil || (!isDecisionReply && !p.allowWhilePaused && !a.deliveryScopeCurrent()) {
		return nil, status.Error(codes.FailedPrecondition, "delivery unavailable; recover paused messages first")
	}
	// 限制单次快照及事件大小，不能挤掉早先已受理的消息。
	size := len(text)
	for _, queue := range [][]contracts.DeliveryRecord{d.pending, d.steering, d.boundary.items, d.issues} {
		for _, item := range queue {
			size += len(item.Text)
		}
	}
	if size > 256<<10 || len(d.pending)+len(d.steering)+len(d.boundary.items)+len(d.issues) >= 64 || len(cmdID) > 256 {
		return nil, status.Error(codes.ResourceExhausted, "session delivery queue full")
	}
	item := contracts.DeliveryRecord{
		SessionID:       a.sessionID,
		ClientCmdID:     cmdID,
		ClientID:        client.ID,
		ClientKind:      client.Kind,
		Intent:          string(intent),
		Text:            text,
		TargetTurnID:    a.session.ActiveTurnID,
		State:           "pending",
		Mentions:        mentions,
		ModelProvider:   modelProvider,
		ModelID:         modelID,
		Attachments:     attachments,
		IsDecisionReply: isDecisionReply,
	}
	displayText := deliveryDisplayText(item)
	q := d.snapshot()
	headInsert := isDecisionReply || p.headPriority
	if useNativeSteer {
		// BUG 0097: 审批或决策等待态禁止原生 Steer 穿透直发，暂停/挂起待阻塞解除后再处理。
		if a.hasPendingApprovalsInLoop() || a.isWaitingForDecision() {
			return nil, status.Error(codes.FailedPrecondition, "session is awaiting approval or user decision")
		}
		item.State = "dispatching"
	} else if intent == delivery.Steer {
		q.Steering = slices.Insert(q.Steering, len(q.SteeringIds), displayText)
		q.SteeringIds = append(q.SteeringIds, item.ClientCmdID)
	} else if headInsert {
		// 决策回复或 SEND_NOW 插入队首，优先于普通排队消息。
		q.FollowUp = slices.Insert(q.FollowUp, 0, displayText)
		q.FollowUpIds = slices.Insert(q.FollowUpIds, 0, item.ClientCmdID)
	} else {
		q.FollowUp = slices.Insert(q.FollowUp, len(q.FollowUpIds), displayText)
		q.FollowUpIds = append(q.FollowUpIds, item.ClientCmdID)
	}
	q.DeliveryId = item.ClientCmdID
	q.DeliveryState = item.State
	seq, err := a.commitDelivery(ctx, q, &item)
	if err != nil {
		return nil, err
	}
	item.Seq = seq
	var disp corev1.DeliveryDisposition
	var opState corev1.CommandOperationState
	if useNativeSteer {
		d.steering = append(d.steering, item)
		if len(d.steering) == 1 {
			a.startSteer()
		}
		disp = corev1.DeliveryDisposition_DELIVERY_DISPOSITION_STEERING
		opState = corev1.CommandOperationState_COMMAND_OPERATION_STATE_RUNNING
	} else {
		if headInsert && intent != delivery.Steer {
			d.pending = slices.Insert(d.pending, 0, item)
		} else {
			d.addPending(item)
		}
		if !isDecisionReply && !p.allowWhilePaused && !a.deliveryScopeCurrent() {
			a.pauseDeliveries()
		} else if intent == delivery.Steer {
			a.armBoundaryGate(true)
		}
		if intent == delivery.Steer {
			disp = corev1.DeliveryDisposition_DELIVERY_DISPOSITION_WAITING_BOUNDARY
		} else if a.hasPendingApprovalsInLoop() || a.isWaitingForDecision() {
			disp = corev1.DeliveryDisposition_DELIVERY_DISPOSITION_WAITING_APPROVAL
		} else {
			disp = corev1.DeliveryDisposition_DELIVERY_DISPOSITION_QUEUED
		}
		opState = corev1.CommandOperationState_COMMAND_OPERATION_STATE_PENDING
	}
	return &corev1.SendSessionCommandResponse{
		Status:         corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
		Seq:            seq,
		TurnId:         item.TargetTurnID,
		Message:        item.State,
		DeliveryId:     item.ClientCmdID,
		Disposition:    disp,
		OperationState: opState,
		StateRevision:  d.queueRevision,
		ClientCmdId:    cmdID,
	}, nil
}

// startSteer 最多保留一个在途驱动请求。其生命周期绑定服务端硬超时（defaultNativeSteerTimeout）
// 与 Actor 停机/中断取消，绝不裸传无限阻塞的 context.Background()（BUG 0108）。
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
	d.steerSeq++
	mySeq := d.steerSeq
	result := steerResult{batch: batch, gen: a.harnessGen, steerSeq: mySeq}
	if !ok || a.session.ActiveTurnID != item.TargetTurnID || !a.deliveryScopeCurrent() || a.hasPendingApprovalsInLoop() || a.isWaitingForDecision() {
		result.err = contracts.ErrPreconditionFailed
		d.results <- result
		return
	}
	parts := make([]string, len(batch))
	for i, r := range batch {
		parts[i] = r.Text
	}
	epoch := d.topology
	steerCtx, cancel := a.contextWithStop(defaultNativeSteerTimeout)
	if d.steerCancel != nil {
		d.steerCancel()
	}
	d.steerCancel = cancel
	go func() {
		defer cancel()
		if native {
			setter.SetSteerMerge(merge)
		}
		if epoch != a.deliveryTopology() || a.ActiveTurnID() != item.TargetTurnID {
			result.err = contracts.ErrPreconditionFailed
		} else {
			result.err = driver.SteerTurn(steerCtx, item.TargetTurnID, strings.Join(parts, "\n\n"))
		}
		select {
		case d.results <- result:
		case <-a.stopCh:
		}
	}()
}

func (a *SessionActor) finishSteer(result steerResult) {
	d := &a.delivery
	if result.steerSeq != 0 && result.steerSeq != d.steerSeq {
		return
	}
	if d.steerCancel != nil {
		d.steerCancel()
		d.steerCancel = nil
	}
	if len(d.steering) < len(result.batch) {
		d.steering = nil
		return
	}
	d.steering = d.steering[len(result.batch):]
	for _, item := range result.batch {
		a.recordSteerResult(item, result)
	}
	if len(d.steering) > 0 {
		a.startSteer()
	}
}

// convergePendingSteerOnInterrupt 在用户主动 Interrupt 或回合结算时立即取消并收敛悬挂的原生 SteerTurn，
// 防止外部进程不回包导致 len(d.steering) > 0 永久锁死发消息、清队列、切模式、回退与休眠（BUG 0108）。
func (a *SessionActor) convergePendingSteerOnInterrupt(ctx context.Context, reason string) {
	d := &a.delivery
	if d.steerCancel != nil {
		d.steerCancel()
		d.steerCancel = nil
	}
	if len(d.steering) == 0 {
		return
	}
	d.steerSeq++
	pending := append([]contracts.DeliveryRecord(nil), d.steering...)
	d.steering = nil

	if ctx == nil {
		var cancel context.CancelFunc
		ctx, cancel = a.contextWithStop(5 * time.Second)
		defer cancel()
	}
	msgReason := strings.TrimSpace(reason)
	if msgReason == "" {
		msgReason = "steer interrupted before confirmation; do not resend automatically"
	}
	for _, item := range pending {
		q := d.snapshot()
		q.DeliveryId = item.ClientCmdID
		q.DeliveryState = "unknown"
		q.Reason = msgReason
		item.State = "unknown"
		q.Issues = append(q.Issues, deliveryIssue(item))
		if _, err := a.commitDelivery(ctx, q, nil, item.ClientCmdID); err == nil {
			d.issues = append(d.issues, item)
		}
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
	// BUG 0096: 原生 Steer 成功返回但同毫秒 TurnSettled 刚清空 ActiveTurnID 时不再误判为 unknown 锁死队列；
	// 仅在出错、驱动换代或已切换至其他不同活跃轮次时标记 unknown。
	case result.err != nil || result.gen != a.harnessGen || (a.session.ActiveTurnID != "" && item.TargetTurnID != a.session.ActiveTurnID):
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
		// BUG 0096: Steer 投递确认后落库真实用户消息，并随 SteerCommittedEvent 携带 message_id，
		// 彻底消除实时时间线与刷新重载历史中 Steer 消息隐身的问题。
		nowMs := time.Now().UnixMilli()
		msgID := "msg_" + uuid.NewString()
		storedBlocks := make([]*corev1.ContentBlock, 0, 1+len(item.Attachments))
		if item.Text != "" || len(item.Attachments) == 0 {
			storedBlocks = append(storedBlocks, &corev1.ContentBlock{
				Block: &corev1.ContentBlock_Text{
					Text: &corev1.TextContentBlock{Text: item.Text},
				},
			})
		}
		var attBlocks []*corev1.AttachmentContentBlock
		for _, att := range item.Attachments {
			if att == nil {
				continue
			}
			ab := &corev1.AttachmentContentBlock{
				Name:          att.GetName(),
				MimeType:      att.GetMimeType(),
				Kind:          att.GetKind(),
				LocalPath:     att.GetLocalPath(),
				SizeBytes:     att.GetSizeBytes(),
				ThumbnailData: att.GetThumbnailData(),
			}
			attBlocks = append(attBlocks, ab)
			storedBlocks = append(storedBlocks, &corev1.ContentBlock{
				Block: &corev1.ContentBlock_Attachment{Attachment: ab},
			})
		}
		userMsg := &contracts.StoredMessage{
			MessageID:     msgID,
			SessionID:     a.sessionID,
			TurnID:        item.TargetTurnID,
			Role:          corev1.MessageRole_MESSAGE_ROLE_USER,
			Blocks:        storedBlocks,
			CreatedUnixMs: nowMs,
		}
		if a.activeSegmentID > 0 {
			userMsg.SegmentID = a.activeSegmentID
			userMsg.SegmentProviderID = contracts.ResolveEffectiveProviderID(a.session.ProviderID, a.session.HarnessKind)
			userMsg.SegmentHarnessKind = a.session.HarnessKind
		}
		frame := &corev1.SessionServerFrame{
			SessionId:       a.sessionID,
			TurnId:          item.TargetTurnID,
			TimestampUnixMs: nowMs,
			Event: &corev1.SessionServerFrame_SteerCommitted{
				SteerCommitted: &corev1.SteerCommittedEvent{
					ClientCmdId: item.ClientCmdID,
					ClientId:    item.ClientID,
					Text:        item.Text,
					MessageId:   msgID,
					Mentions:    append([]string(nil), item.Mentions...),
					Attachments: attBlocks,
				},
			},
		}
		_, _ = a.persistAndFanout(ctx, "steer_committed", frame, userMsg, nil)
	}
}

// onDeliveryBoundary 只由已落库的整轮终态触发。不能挂在工具完成或文本流结束处。
func (a *SessionActor) onDeliveryBoundary(completed bool) bool {
	d := &a.delivery
	if len(d.pending) == 0 {
		return false
	}
	headIsDecisionReply := d.pending[0].IsDecisionReply
	if d.paused.Load() && !headIsDecisionReply {
		if completed && d.pausedByGate && !a.hasPendingApprovalsInLoop() && !a.isWaitingForDecision() && a.harness != nil && len(d.steering) == 0 && d.generation == a.harnessGen && d.topology == a.deliveryTopology() && a.pendingModeSwitch == nil && a.pendingWorkspaceSync == nil {
			// 上一轮（含问答恢复轮）正常完成且阻塞门控已全部清空，自动解冻 gate 暂停并续发。
			d.pausedByGate = false
			d.paused.Store(false)
		} else {
			return false
		}
	}
	if !headIsDecisionReply {
		if a.hasPendingApprovalsInLoop() || a.isWaitingForDecision() {
			a.pauseDeliveriesForGate()
			return false
		}
		if !completed || len(d.steering) > 0 || !a.deliveryScopeCurrent() || a.harness == nil {
			a.pauseDeliveries()
			return false
		}
	} else if a.harness == nil || len(d.steering) > 0 || a.hasPendingApprovalsInLoop() {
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
	parts := make([]string, 0, len(batch))
	mentionSeen := make(map[string]struct{})
	var mergedMentions []string
	var mergedAttachments []*corev1.TurnAttachment
	var modelProvider, modelID string
	for i, item := range batch {
		ids[i] = item.ClientCmdID
		if strings.TrimSpace(item.Text) != "" {
			parts = append(parts, item.Text)
		}
		for _, m := range item.Mentions {
			if _, ok := mentionSeen[m]; !ok {
				mentionSeen[m] = struct{}{}
				mergedMentions = append(mergedMentions, m)
			}
		}
		if len(item.Attachments) > 0 {
			mergedAttachments = append(mergedAttachments, item.Attachments...)
		}
		if item.ModelProvider != "" || item.ModelID != "" {
			modelProvider, modelID = item.ModelProvider, item.ModelID
		}
	}
	client := ClientIdentity{ID: batch[0].ClientID, Kind: batch[0].ClientKind}
	ctx, cancel := a.contextWithStop(defaultControlRPCTimeout)
	defer cancel()
	_, err := a.handleSubmitTurn(ctx, "queued_"+uuid.NewString(), client, &corev1.SubmitTurnCommand{
		Prompt:          strings.Join(parts, "\n\n"),
		Mentions:        mergedMentions,
		ModelProvider:   modelProvider,
		ModelId:         modelID,
		Attachments:     mergedAttachments,
		IsDecisionReply: batch[0].IsDecisionReply,
	}, ids...)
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
