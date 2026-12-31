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

// steerQueuedBatch 记录原生驱动已 ACK 受理、但尚未收到真实小轮边界消费证据（CanonicalEventSteerConsumed）的插入批次（BUG 0147）。
type steerQueuedBatch struct {
	deliveryID string
	turnID     string
	text       string
	items      []contracts.DeliveryRecord
}

// earlySteerConsume 缓存早于 finishSteer 到达的 CanonicalEventSteerConsumed 事件，消除并发竞态。
type earlySteerConsume struct {
	turnID     string
	deliveryID string
	text       string
}

// actorDelivery 由 SessionActor.loop 单写。驱动协程只能投回结果，不能推进整轮。
type actorDelivery struct {
	boundary                  boundaryDelivery
	store                     contracts.DeliveryStore
	settings                  func() (bool, bool)
	issues                    []contracts.DeliveryRecord // 只供人工核对，绝不参与出队
	pending                   []contracts.DeliveryRecord
	steering                  []contracts.DeliveryRecord
	steerDeferred             []contracts.DeliveryRecord // 工具审批未决期间暂存的原生同轮插入，审批解除前绝不触达驱动（BUG 0147）
	steerQueued               []steerQueuedBatch         // 已获驱动 RPC ACK、等待小轮边界消费确认的原生插入（BUG 0147）
	activeSteer               *steerQueuedBatch          // 当前在途 SteerTurn RPC 对应的批次，供先到消费事件即时落盘避免顺序反转
	activeSteerSeq            uint64                     // activeSteer 绑定的 steerSeq 代次号
	activeSteerConsumed       bool                       // 当前在途批次是否已由 handleSteerConsumed 提前确认落盘
	earlySteerConsumed        []earlySteerConsume        // 极少数场景下未命中 activeSteer 的消费事件兜底缓冲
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
	batch              []contracts.DeliveryRecord
	gen                uint64
	steerSeq           uint64
	joinedText         string
	reportsConsumption bool
	err                error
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

// applyAuthoritativeDeliveryCapabilities 统一按服务端权威能力分级计算会话的排队与同轮无中断插入能力，
// 供会话创建、休眠摘要、活跃能力读取及重绑唤醒全路径共用，彻底消除前端猜测与休眠滞后。
func applyAuthoritativeDeliveryCapabilities(
	caps *corev1.HarnessCapabilities,
	h contracts.HarnessSession,
	kind corev1.HarnessKind,
	hasDeliveryStore bool,
) *corev1.HarnessCapabilities {
	if caps == nil {
		caps = &corev1.HarnessCapabilities{}
	} else {
		caps = proto.Clone(caps).(*corev1.HarnessCapabilities)
	}
	if !hasDeliveryStore {
		return caps
	}
	enableHostQueue(caps)
	if h != nil {
		tier := classifySteerCapability(h)
		caps.SteerCapability = tier
		caps.SupportsSteer = delivery.SupportsNonInterruptingSteer(h)
		return caps
	}
	if caps.SteerCapability == corev1.SteerCapability_STEER_CAPABILITY_UNSPECIFIED {
		switch {
		case kind == corev1.HarnessKind_HARNESS_KIND_BAMBOO:
			caps.SteerCapability = corev1.SteerCapability_STEER_CAPABILITY_COOPERATIVE_BOUNDARY
		case kind == corev1.HarnessKind_HARNESS_KIND_CODEX || kind == corev1.HarnessKind_HARNESS_KIND_PI:
			caps.SteerCapability = corev1.SteerCapability_STEER_CAPABILITY_NATIVE_STEER
		case caps.SupportsSteer:
			caps.SteerCapability = corev1.SteerCapability_STEER_CAPABILITY_NATIVE_STEER
		default:
			caps.SteerCapability = corev1.SteerCapability_STEER_CAPABILITY_FOLLOW_UP_ONLY
		}
	}
	caps.SupportsSteer = caps.SteerCapability == corev1.SteerCapability_STEER_CAPABILITY_NATIVE_STEER ||
		caps.SteerCapability == corev1.SteerCapability_STEER_CAPABILITY_COOPERATIVE_BOUNDARY
	return caps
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

// deliveryScopeAllowsInsert 允许在因工具审批暂时挂起普通排队（pausedByGate）时仍安全受理同轮插入并暂存，
// 待审批裁决完成后再按原小轮边界生效，不再因 pausedByGate 误杀审批期同轮插入（BUG 0147）。
func (a *SessionActor) deliveryScopeAllowsInsert() bool {
	d := &a.delivery
	pausedBlocked := d.paused.Load() && !(d.pausedByGate && a.hasPendingApprovalsInLoop())
	return !pausedBlocked && d.generation == a.harnessGen && d.topology == a.deliveryTopology() && a.pendingModeSwitch == nil && a.pendingWorkspaceSync == nil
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
	for _, r := range d.steerDeferred {
		q.Steering = append(q.Steering, deliveryDisplayText(r))
		q.SteeringIds = append(q.SteeringIds, r.ClientCmdID)
	}
	trackedSteerTexts := make(map[string]int, len(d.steering)+len(d.steerQueued))
	for _, r := range d.steering {
		txt := deliveryDisplayText(r)
		q.Steering = append(q.Steering, txt)
		trackedSteerTexts[strings.TrimSpace(txt)]++
	}
	for _, b := range d.steerQueued {
		for _, r := range b.items {
			txt := deliveryDisplayText(r)
			q.Steering = append(q.Steering, txt)
			trackedSteerTexts[strings.TrimSpace(txt)]++
		}
	}
	for _, txt := range d.engineSteer {
		key := strings.TrimSpace(txt)
		if trackedSteerTexts[key] > 0 {
			trackedSteerTexts[key]--
			continue
		}
		q.Steering = append(q.Steering, txt)
	}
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
		if len(d.steerDeferred) > 0 && !d.paused.Load() {
			_ = a.flushDeferredSteersBeforeApprovalResolve(ctx)
		}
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
	a.recordClientLocale(ctx)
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
	intent             delivery.Intent
	text               string
	targetTurnID       string
	mentions           []string
	modelProvider      string
	modelID            string
	attachments        []*corev1.TurnAttachment
	isDecisionReply    bool
	headPriority       bool // 强制插入队首（用于 SEND_NOW 与决策回复）
	allowWhilePaused   bool // 允许在暂停态先持久化入队（用于 SEND_NOW 随后立即中断并续发）
	quickShellTaskID   string
	quickShellUserNote string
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
	tier := classifySteerCapability(a.harness)
	native := tier == corev1.SteerCapability_STEER_CAPABILITY_NATIVE_STEER
	coopBoundary := tier == corev1.SteerCapability_STEER_CAPABILITY_COOPERATIVE_BOUNDARY
	canInsert := native || coopBoundary
	hasRichSteerPayload := len(attachments) > 0 || modelProvider != "" || modelID != ""
	// 严禁把强停续跑（SEGMENT_RESUME / BoundaryStopper）冒充为无中断同轮插入；
	// 仅原生无中断 Steer（Codex / Pi / Antigravity ACP）与协作式小轮自然让出（Bamboo BoundaryGate）可受理同轮插入。
	useNativeSteer := intent == delivery.Steer && native && !hasRichSteerPayload
	profile := delivery.Profile{InPlace: canInsert, HostQueue: true}
	if err := delivery.Decide(profile, intent, a.session.ActiveTurnID, target); err != nil {
		if errors.Is(err, contracts.ErrUnsupported) {
			return nil, status.Error(codes.Unimplemented, "当前引擎暂不支持运行中插入当前轮，草稿已保留，可改选排队发送")
		}
		return nil, status.Error(codes.FailedPrecondition, "delivery target is no longer active")
	}
	if intent == delivery.Steer && native && hasRichSteerPayload {
		return nil, status.Error(codes.Unimplemented, "带附件或切换模型的消息暂不支持原生插入当前轮，草稿已保留，可改选排队发送")
	}
	if !d.hasPending() && !d.hasActiveSteer() {
		d.generation = a.harnessGen
		d.topology = epoch
	}
	scopeOK := a.deliveryScopeCurrent()
	if intent == delivery.Steer {
		scopeOK = a.deliveryScopeAllowsInsert()
	}
	canQueueWhileWaking := a.harness == nil && a.pendingWakeTurn != nil && intent != delivery.Steer
	if (a.harness == nil && !canQueueWhileWaking) || (!isDecisionReply && !p.allowWhilePaused && !scopeOK) {
		return nil, status.Error(codes.FailedPrecondition, "delivery unavailable; recover paused messages first")
	}
	// 限制单次快照及事件大小，不能挤掉早先已受理的消息。
	size := len(text)
	totalItems := len(d.pending) + len(d.steering) + len(d.steerDeferred) + len(d.boundary.items) + len(d.issues)
	for _, queue := range [][]contracts.DeliveryRecord{d.pending, d.steering, d.steerDeferred, d.boundary.items, d.issues} {
		for _, item := range queue {
			size += len(item.Text)
		}
	}
	for _, b := range d.steerQueued {
		totalItems += len(b.items)
		for _, item := range b.items {
			size += len(item.Text)
		}
	}
	if size > 256<<10 || totalItems >= 64 || len(cmdID) > 256 {
		return nil, status.Error(codes.ResourceExhausted, "session delivery queue full")
	}
	item := contracts.DeliveryRecord{
		SessionID:          a.sessionID,
		ClientCmdID:        cmdID,
		ClientID:           client.ID,
		ClientKind:         client.Kind,
		Intent:             string(intent),
		Text:               text,
		TargetTurnID:       a.session.ActiveTurnID,
		State:              "pending",
		Mentions:           mentions,
		ModelProvider:      modelProvider,
		ModelID:            modelID,
		Attachments:        attachments,
		IsDecisionReply:    isDecisionReply,
		QuickShellTaskID:   strings.TrimSpace(p.quickShellTaskID),
		QuickShellUserNote: strings.TrimSpace(p.quickShellUserNote),
	}
	displayText := deliveryDisplayText(item)
	q := d.snapshot()
	headInsert := isDecisionReply || p.headPriority
	deferSteerForApproval := false
	if useNativeSteer {
		if a.isWaitingForDecision() {
			return nil, status.Error(codes.FailedPrecondition, "session is awaiting user decision")
		}
		if a.hasPendingApprovalsInLoop() {
			// BUG 0147: 工具审批未决期间允许受理同轮插入，但绝不提前发送给引擎、不代替/绕过/关闭审批；
			// 暂存于 d.steerDeferred，待审批裁决后优先送入驱动并按原小轮边界生效。
			deferSteerForApproval = true
			item.State = "pending"
			q.Steering = slices.Insert(q.Steering, len(q.SteeringIds), displayText)
			q.SteeringIds = append(q.SteeringIds, item.ClientCmdID)
		} else {
			item.State = "dispatching"
			q.Steering = append(q.Steering, displayText)
		}
	} else if intent == delivery.Steer {
		if a.isWaitingForDecision() {
			return nil, status.Error(codes.FailedPrecondition, "session is awaiting user decision")
		}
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
	if useNativeSteer && deferSteerForApproval {
		d.steerDeferred = append(d.steerDeferred, item)
		disp = corev1.DeliveryDisposition_DELIVERY_DISPOSITION_WAITING_APPROVAL
		opState = corev1.CommandOperationState_COMMAND_OPERATION_STATE_PENDING
	} else if useNativeSteer {
		d.steering = append(d.steering, item)
		if len(d.steering) == 1 {
			a.startSteer(nil)
		}
		disp = corev1.DeliveryDisposition_DELIVERY_DISPOSITION_STEERING
		opState = corev1.CommandOperationState_COMMAND_OPERATION_STATE_RUNNING
	} else {
		if headInsert && intent != delivery.Steer {
			d.pending = slices.Insert(d.pending, 0, item)
		} else {
			d.addPending(item)
		}
		if !isDecisionReply && !p.allowWhilePaused && !scopeOK {
			a.pauseDeliveries()
		} else if intent == delivery.Steer && !a.hasPendingApprovalsInLoop() && !d.paused.Load() {
			a.armBoundaryGate(true)
		}
		if intent == delivery.Steer {
			if a.hasPendingApprovalsInLoop() {
				disp = corev1.DeliveryDisposition_DELIVERY_DISPOSITION_WAITING_APPROVAL
			} else {
				disp = corev1.DeliveryDisposition_DELIVERY_DISPOSITION_WAITING_BOUNDARY
			}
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

// flushDeferredSteersBeforeApprovalResolve 在工具审批裁决完成、尚未通知底层驱动解除工具阻塞前，
// 将审批期暂存的同轮插入送入驱动，并返回一个在 SteerTurn RPC 返回后即关闭的同步通道（BUG 0147）。
func (a *SessionActor) flushDeferredSteersBeforeApprovalResolve(ctx context.Context) <-chan struct{} {
	d := &a.delivery
	if len(d.steerDeferred) == 0 || a.session.ActiveTurnID == "" || a.harness == nil || !a.deliveryScopeCurrent() {
		return nil
	}
	activeTurn := a.session.ActiveTurnID
	var promoted []contracts.DeliveryRecord
	var remaining []contracts.DeliveryRecord
	for _, r := range d.steerDeferred {
		if r.TargetTurnID == "" || r.TargetTurnID == activeTurn {
			r.TargetTurnID = activeTurn
			r.State = "dispatching"
			promoted = append(promoted, r)
		} else {
			remaining = append(remaining, r)
		}
	}
	if len(promoted) == 0 {
		return nil
	}
	ids := make([]string, len(promoted))
	for i, r := range promoted {
		ids[i] = r.ClientCmdID
	}
	oldDeferred := d.steerDeferred
	d.steerDeferred = remaining
	d.steering = append(d.steering, promoted...)
	q := d.snapshot()
	q.DeliveryId = promoted[0].ClientCmdID
	q.DeliveryState = "dispatching"
	if ctx == nil {
		ctx = context.Background()
	}
	if _, err := a.commitDelivery(ctx, q, nil, ids...); err != nil {
		// 落库失败时完整回滚内存队列，绝不丢失暂存插入。
		d.steerDeferred = oldDeferred
		d.steering = d.steering[:len(d.steering)-len(promoted)]
		return nil
	}
	if len(d.steering) == len(promoted) {
		readyCh := make(chan struct{})
		a.startSteer(readyCh)
		return readyCh
	}
	return nil
}

// startSteer 最多保留一个在途驱动请求。其生命周期绑定服务端硬超时（defaultNativeSteerTimeout）
// 与 Actor 停机/中断取消，绝不裸传无限阻塞的 context.Background()（BUG 0108）。
func (a *SessionActor) startSteer(readyCh chan struct{}) {
	d := &a.delivery
	item := d.steering[0]
	h := a.harness
	driver, ok := h.(delivery.TurnSteerer)
	driverWithID, hasIDSteer := h.(delivery.TurnSteererWithID)
	reportsConsumption := false
	if reporter, okRep := h.(delivery.SteerConsumptionReporter); okRep {
		reportsConsumption = reporter.ReportsSteerConsumption()
	}
	merge := false
	if d.settings != nil {
		merge, _ = d.settings()
	}
	// 原生批处理由驱动消费；其他驱动只合并在上一条回执前已受理的同源积压。
	setter, native := h.(delivery.MergeSetter)
	batch := delivery.Next(d.steering, merge && !native)
	parts := make([]string, len(batch))
	for i, r := range batch {
		parts[i] = r.Text
	}
	joined := strings.Join(parts, "\n\n")
	d.steerSeq++
	mySeq := d.steerSeq
	result := steerResult{
		batch:              batch,
		gen:                a.harnessGen,
		steerSeq:           mySeq,
		joinedText:         joined,
		reportsConsumption: reportsConsumption,
	}
	if !ok || a.session.ActiveTurnID != item.TargetTurnID || !a.deliveryScopeCurrent() || a.hasPendingApprovalsInLoop() || a.isWaitingForDecision() {
		d.activeSteer = nil
		d.activeSteerSeq = 0
		d.activeSteerConsumed = false
		if readyCh != nil {
			close(readyCh)
		}
		result.err = contracts.ErrPreconditionFailed
		d.results <- result
		return
	}
	if reportsConsumption {
		d.activeSteer = &steerQueuedBatch{
			deliveryID: batch[0].ClientCmdID,
			turnID:     batch[0].TargetTurnID,
			text:       joined,
			items:      append([]contracts.DeliveryRecord(nil), batch...),
		}
		d.activeSteerSeq = mySeq
		d.activeSteerConsumed = false
	} else {
		d.activeSteer = nil
		d.activeSteerSeq = 0
		d.activeSteerConsumed = false
	}
	epoch := d.topology
	awaitsTurnStep := false
	if awaiter, okAwait := h.(delivery.SteerHandoffAwaiter); okAwait {
		awaitsTurnStep = awaiter.AwaitsTurnStepForSteerAck()
	}
	var steerCtx context.Context
	var cancel context.CancelFunc
	if awaitsTurnStep {
		// 等待活跃执行步自然交接的原生驱动（如 Antigravity ACP）绑定回合中断/结算/停机取消，
		// 绝不受 15 秒短 RPC 超时截断而误标 unknown。
		steerCtx, cancel = a.contextWithStopNoTimeout()
	} else {
		steerCtx, cancel = a.contextWithStop(defaultNativeSteerTimeout)
	}
	if d.steerCancel != nil {
		d.steerCancel()
	}
	d.steerCancel = cancel
	a.evaluateForegroundPhaseLocked(time.Now().UnixMilli(), true)
	go func() {
		defer cancel()
		if native {
			setter.SetSteerMerge(merge)
		}
		if epoch != a.deliveryTopology() || a.ActiveTurnID() != item.TargetTurnID {
			result.err = contracts.ErrPreconditionFailed
		} else if hasIDSteer {
			result.err = driverWithID.SteerTurnWithID(steerCtx, item.TargetTurnID, batch[0].ClientCmdID, joined)
		} else {
			result.err = driver.SteerTurn(steerCtx, item.TargetTurnID, joined)
		}
		if readyCh != nil {
			close(readyCh)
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
	if d.activeSteerConsumed && d.activeSteerSeq == result.steerSeq {
		d.activeSteer = nil
		d.activeSteerSeq = 0
		d.activeSteerConsumed = false
		if len(d.steering) > 0 {
			a.startSteer(nil)
		} else {
			a.evaluateForegroundPhaseLocked(time.Now().UnixMilli(), true)
		}
		return
	}
	d.activeSteer = nil
	d.activeSteerSeq = 0
	d.activeSteerConsumed = false
	if len(d.steering) < len(result.batch) {
		d.steering = nil
		a.evaluateForegroundPhaseLocked(time.Now().UnixMilli(), true)
		return
	}
	d.steering = d.steering[len(result.batch):]

	// BUG 0147: 支持消费证据上报的原生驱动（Codex / Pi）在 RPC ACK 时仅确认已入驱动小轮缓冲区，
	// 严禁提前落盘 steer_committed 或标为 accepted；必须等 CanonicalEventSteerConsumed 才正式确认消费。
	if result.reportsConsumption && result.err == nil && result.gen == a.harnessGen &&
		len(result.batch) > 0 && a.session.ActiveTurnID != "" && result.batch[0].TargetTurnID == a.session.ActiveTurnID {
		queued := steerQueuedBatch{
			deliveryID: result.batch[0].ClientCmdID,
			turnID:     result.batch[0].TargetTurnID,
			text:       result.joinedText,
			items:      append([]contracts.DeliveryRecord(nil), result.batch...),
		}
		if d.popEarlySteerConsume(queued) {
			a.commitConsumedSteerBatch(context.Background(), queued)
		} else {
			d.steerQueued = append(d.steerQueued, queued)
			a.publishQueue(context.Background())
		}
	} else {
		for _, item := range result.batch {
			a.recordSteerResult(item, result)
		}
	}
	if len(d.steering) > 0 {
		a.startSteer(nil)
	} else {
		a.evaluateForegroundPhaseLocked(time.Now().UnixMilli(), true)
	}
}

func (d *actorDelivery) popEarlySteerConsume(batch steerQueuedBatch) bool {
	if len(d.earlySteerConsumed) == 0 {
		return false
	}
	for i, ev := range d.earlySteerConsumed {
		if ev.turnID != "" && ev.turnID != batch.turnID {
			continue
		}
		if ev.deliveryID != "" && ev.deliveryID == batch.deliveryID {
			d.earlySteerConsumed = slices.Delete(d.earlySteerConsumed, i, i+1)
			return true
		}
		if ev.deliveryID == "" && strings.TrimSpace(ev.text) != "" && strings.TrimSpace(ev.text) == strings.TrimSpace(batch.text) {
			d.earlySteerConsumed = slices.Delete(d.earlySteerConsumed, i, i+1)
			return true
		}
	}
	return false
}

// handleSteerConsumed 在收到原生驱动于小轮边界发出的 CanonicalEventSteerConsumed 后，
// 将对应待消费批次正式标为 accepted 并落盘 steer_committed（BUG 0147）。
func (a *SessionActor) handleSteerConsumed(ctx context.Context, turnID, deliveryID, text string) {
	d := &a.delivery
	trimmedID := strings.TrimSpace(deliveryID)
	trimmedText := strings.TrimSpace(text)

	matchIdx := -1
	if trimmedID != "" {
		for i, b := range d.steerQueued {
			if (turnID == "" || b.turnID == turnID) && b.deliveryID == trimmedID {
				matchIdx = i
				break
			}
		}
	}
	if matchIdx < 0 && trimmedText != "" {
		for i, b := range d.steerQueued {
			if (turnID == "" || b.turnID == turnID) && strings.TrimSpace(b.text) == trimmedText {
				matchIdx = i
				break
			}
		}
	}
	if matchIdx >= 0 {
		matched := d.steerQueued[matchIdx]
		d.steerQueued = slices.Delete(d.steerQueued, matchIdx, matchIdx+1)
		a.commitConsumedSteerBatch(ctx, matched)
		a.evaluateForegroundPhaseLocked(time.Now().UnixMilli(), true)
		return
	}
	// 当 CanonicalEventSteerConsumed 早于 finishSteer 到达时，若命中当前在途批次则当场确认并落盘，
	// 确保 steer_committed 严格先于插入后的首批模型思考/正文/工具事件，杜绝实时时间线乱序。
	if d.activeSteer != nil && !d.activeSteerConsumed && d.activeSteerSeq == d.steerSeq {
		active := d.activeSteer
		turnOK := turnID == "" || active.turnID == turnID
		idOK := trimmedID != "" && active.deliveryID == trimmedID
		textOK := trimmedID == "" && trimmedText != "" && strings.TrimSpace(active.text) == trimmedText
		if !idOK && !textOK && trimmedText != "" && strings.TrimSpace(active.text) == trimmedText {
			textOK = true
		}
		if turnOK && (idOK || textOK) {
			matched := *active
			d.activeSteerConsumed = true
			if len(d.steering) >= len(matched.items) {
				d.steering = d.steering[len(matched.items):]
			} else {
				d.steering = nil
			}
			a.commitConsumedSteerBatch(ctx, matched)
			a.evaluateForegroundPhaseLocked(time.Now().UnixMilli(), true)
			return
		}
	}
	// 兜底缓冲尚未命中队列或活跃批次的消费事件供后续 finishSteer 对账。
	if len(d.steering) > 0 {
		if len(d.earlySteerConsumed) >= 32 {
			d.earlySteerConsumed = d.earlySteerConsumed[1:]
		}
		d.earlySteerConsumed = append(d.earlySteerConsumed, earlySteerConsume{
			turnID:     turnID,
			deliveryID: trimmedID,
			text:       trimmedText,
		})
	}
}

func (a *SessionActor) commitConsumedSteerBatch(ctx context.Context, batch steerQueuedBatch) {
	if ctx == nil {
		ctx = context.Background()
	}
	if len(batch.items) == 0 {
		return
	}
	d := &a.delivery
	ids := make([]string, len(batch.items))
	for i, item := range batch.items {
		ids[i] = item.ClientCmdID
	}
	q := d.snapshot()
	q.DeliveryId = batch.deliveryID
	q.DeliveryState = "accepted"
	if _, err := a.commitDelivery(ctx, q, nil, ids...); err != nil {
		a.pauseDeliveries()
		return
	}
	for _, item := range batch.items {
		a.persistAndFanoutSteerCommitted(ctx, item)
	}
}

// convergePendingSteerOnInterrupt 在用户主动 Interrupt 或回合结算时立即取消并收敛悬挂或未消费的原生 SteerTurn，
// 防止外部进程不回包导致 len(d.steering) > 0 永久锁死，并确保已受理但尚无消费证据的插入绝不被误标为已消费（BUG 0108 / BUG 0147）。
// 返回值表示是否存在已触达驱动但结果未知（unknown）的插入项。
func (a *SessionActor) convergePendingSteerOnInterrupt(ctx context.Context, reason string) bool {
	d := &a.delivery
	if d.steerCancel != nil {
		d.steerCancel()
		d.steerCancel = nil
	}
	d.earlySteerConsumed = nil
	d.activeSteer = nil
	d.activeSteerSeq = 0
	d.activeSteerConsumed = false
	if len(d.steering) == 0 && len(d.steerQueued) == 0 && len(d.steerDeferred) == 0 {
		return false
	}
	if len(d.steering) > 0 {
		d.steerSeq++
	}
	unconfirmed := append([]contracts.DeliveryRecord(nil), d.steering...)
	d.steering = nil
	for _, b := range d.steerQueued {
		unconfirmed = append(unconfirmed, b.items...)
	}
	d.steerQueued = nil
	deferred := append([]contracts.DeliveryRecord(nil), d.steerDeferred...)
	d.steerDeferred = nil

	if ctx == nil {
		var cancel context.CancelFunc
		ctx, cancel = a.contextWithStop(5 * time.Second)
		defer cancel()
	}
	msgReason := strings.TrimSpace(reason)
	if msgReason == "" {
		msgReason = "steer interrupted before confirmation; do not resend automatically"
	}
	hadUnconfirmed := len(unconfirmed) > 0
	for _, item := range unconfirmed {
		q := d.snapshot()
		q.DeliveryId = item.ClientCmdID
		q.DeliveryState = "unknown"
		q.Reason = msgReason
		item.State = "unknown"
		q.Issues = append(q.Issues, deliveryIssue(item))
		if len(d.pending) > 0 {
			d.paused.Store(true)
			q.Paused = true
		}
		if _, err := a.commitDelivery(ctx, q, nil, item.ClientCmdID); err == nil {
			d.issues = append(d.issues, item)
		}
	}
	for _, item := range deferred {
		q := d.snapshot()
		q.DeliveryId = item.ClientCmdID
		q.DeliveryState = "rejected"
		q.Reason = "turn ended before steer was delivered"
		item.State = "rejected"
		q.Issues = append(q.Issues, deliveryIssue(item))
		if _, err := a.commitDelivery(ctx, q, nil, item.ClientCmdID); err == nil {
			d.issues = append(d.issues, item)
		}
	}
	return hadUnconfirmed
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
	// BUG 0147: 只有在目标轮仍活跃且驱动未换代、无报错时才可视为已受理成功；
	// 若 TurnSettled 已先清空 ActiveTurnID 或已切至其他轮次，严禁把未消费的插入误标为 accepted。
	case result.err != nil || result.gen != a.harnessGen || a.session.ActiveTurnID == "" || item.TargetTurnID != a.session.ActiveTurnID:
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
		a.persistAndFanoutSteerCommitted(ctx, item)
	}
}

func (a *SessionActor) persistAndFanoutSteerCommitted(ctx context.Context, item contracts.DeliveryRecord) {
	// BUG 0096 / BUG 0147: 确认小轮消费后以「实际受理时间」落库真实用户消息，并随 SteerCommittedEvent 携带 message_id，
	// 同时先把本轮插入前已产生的助手思考/工具/正文固化为先序 Assistant 消息，保证实时流与刷新重载的时间线顺序完全一致。
	nowMs := time.Now().UnixMilli()
	if a.session.UpdatedUnixMs > nowMs {
		nowMs = a.session.UpdatedUnixMs
	}
	if a.acc.turnID == item.TargetTurnID && a.acc.hasPendingContent() {
		preMs := a.acc.lastEventMs
		if preMs <= 0 || preMs > nowMs {
			preMs = nowMs
		}
		if preMsg := a.acc.finalize(a.sessionID, a.session.LatestSeq+1, preMs); preMsg != nil {
			if a.activeSegmentID > 0 {
				preMsg.SegmentID = a.activeSegmentID
				preMsg.SegmentProviderID = contracts.ResolveEffectiveProviderID(a.session.ProviderID, a.session.HarnessKind)
				preMsg.SegmentHarnessKind = a.session.HarnessKind
			}
			if a.store != nil {
				if preSeq, err := a.store.AppendEventTx(ctx, a.sessionID, nil, preMsg, nil); err == nil {
					a.session.LatestSeq = preSeq
					preMsg.Seq = preSeq
				}
			} else {
				a.session.LatestSeq++
				preMsg.Seq = a.session.LatestSeq
			}
			a.recordAssistantCommittedInContextTracker(ctx, preMsg)
		}
	}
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
	steerSeq, _ := a.persistAndFanout(ctx, "steer_committed", frame, userMsg, &contracts.SessionStatusUpdate{
		UpdatedUnixMs: nowMs,
	})
	if steerSeq > 0 {
		userMsg.Seq = steerSeq
	}
	a.recordUserTurnInContextTracker(userMsg, "", "")
}

// onDeliveryBoundary 只由已落库的整轮终态触发。不能挂在工具完成或文本流结束处。
func (a *SessionActor) onDeliveryBoundary(completed bool) bool {
	d := &a.delivery
	if len(d.pending) == 0 {
		return false
	}
	headIsDecisionReply := d.pending[0].IsDecisionReply
	if d.paused.Load() && !headIsDecisionReply {
		if completed && d.pausedByGate && !a.hasPendingApprovalsInLoop() && !a.isWaitingForDecision() && a.harness != nil && !d.hasActiveSteer() && len(d.steerDeferred) == 0 && d.generation == a.harnessGen && d.topology == a.deliveryTopology() && a.pendingModeSwitch == nil && a.pendingWorkspaceSync == nil {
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
		if !completed || d.hasActiveSteer() || len(d.steerDeferred) > 0 || !a.deliveryScopeCurrent() || a.harness == nil {
			a.pauseDeliveries()
			return false
		}
	} else if a.harness == nil || d.hasActiveSteer() || len(d.steerDeferred) > 0 || a.hasPendingApprovalsInLoop() {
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
	if len(batch) == 1 && strings.TrimSpace(batch[0].QuickShellTaskID) != "" {
		ctx, cancel := a.contextWithStop(defaultControlRPCTimeout)
		defer cancel()
		_, err := a.dispatchQueuedQuickShellContinuation(ctx, batch[0])
		if err != nil {
			a.pauseDeliveries()
		}
		a.publishQueue(ctx)
		return err == nil
	}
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

func (a *SessionActor) clearDeliveries(ctx context.Context) (uint64, []string, []string, []*corev1.TurnAttachment, error) {
	d := &a.delivery
	var steer, follow []string
	var restoredAttachments []*corev1.TurnAttachment
	var err error
	if len(d.steering) > 0 || d.boundary.stopping != "" {
		return 0, nil, nil, nil, status.Error(codes.FailedPrecondition, "steer still in flight")
	}
	clearedEngineQueue := false
	if qc, ok := a.harness.(contracts.QueueControlSession); ok {
		steer, follow, err = qc.ClearQueue(ctx)
		if err != nil {
			return 0, nil, nil, nil, mapDomainError(err)
		}
		clearedEngineQueue = true
	} else if d.store == nil {
		return 0, nil, nil, nil, status.Error(codes.Unimplemented, "queue control unavailable")
	}
	q := &corev1.QueueUpdatedEvent{DeliveryState: "cleared", IssuesComplete: d.restoreErr == nil, Issues: d.snapshot().Issues}
	if !clearedEngineQueue {
		// 未清空引擎内部队列时（如 Codex），仍保留已在引擎缓冲的插入展示项。
		for _, b := range d.steerQueued {
			for _, r := range b.items {
				q.Steering = append(q.Steering, deliveryDisplayText(r))
			}
		}
	}
	var seq uint64
	var ids []string
	for _, r := range d.boundary.items {
		ids = append(ids, r.ClientCmdID)
		steer = append(steer, r.Text)
		if len(r.Attachments) > 0 {
			restoredAttachments = append(restoredAttachments, cloneTurnAttachments(r.Attachments)...)
		}
	}
	for _, r := range d.steerDeferred {
		ids = append(ids, r.ClientCmdID)
		steer = append(steer, r.Text)
		if len(r.Attachments) > 0 {
			restoredAttachments = append(restoredAttachments, cloneTurnAttachments(r.Attachments)...)
		}
	}
	if clearedEngineQueue {
		for _, b := range d.steerQueued {
			for _, r := range b.items {
				ids = append(ids, r.ClientCmdID)
				if len(r.Attachments) > 0 {
					restoredAttachments = append(restoredAttachments, cloneTurnAttachments(r.Attachments)...)
				}
			}
		}
	}
	for _, r := range d.pending {
		ids = append(ids, r.ClientCmdID)
		follow = append(follow, r.Text)
		if len(r.Attachments) > 0 {
			restoredAttachments = append(restoredAttachments, cloneTurnAttachments(r.Attachments)...)
		}
	}
	if len(ids) > 0 {
		seq, err = a.commitDelivery(ctx, q, nil, ids...)
	} else {
		seq, err = a.persistAndFanout(ctx, "queue_updated", a.queueFrame(q), nil, nil)
	}
	if err != nil {
		return 0, nil, nil, nil, mapDomainError(err)
	}
	a.armBoundaryGate(false)
	d.boundary.items = nil
	d.steerDeferred = nil
	if clearedEngineQueue {
		d.steerQueued = nil
	}
	d.pending = nil
	d.engineSteer = nil
	d.engineFollow = nil
	d.paused.Store(false)
	return seq, steer, follow, restoredAttachments, nil
}
