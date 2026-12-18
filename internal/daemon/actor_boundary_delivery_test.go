//go:build unix

package daemon

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// boundaryHarness 模拟仅支持分段停止续跑（BoundaryStopper）的非原生引擎。
// 按 BUG 0138 约束：该类引擎不得冒充 SupportsSteer=true，也不得受理同轮插入并触发 StopAtBoundary。
type boundaryHarness struct {
	*deliveryHarness
	stops   chan string
	stopErr error
}

func (h *boundaryHarness) StopAtBoundary(_ context.Context, id string) error {
	h.stops <- id
	return h.stopErr
}

// cooperativeBoundaryHarness 模拟仅支持退出当前循环再另起一段（BoundaryGate，如 Bamboo）的非原生引擎。
type cooperativeBoundaryHarness struct {
	*deliveryHarness
	armed chan bool
}

func (h *cooperativeBoundaryHarness) SetBoundarySteer(_ string, pending bool) {
	select {
	case h.armed <- pending:
	default:
	}
}

func boundaryFixture(t *testing.T) (*SessionActor, *boundaryHarness, *storage.SQLiteStore, string) {
	t.Helper()
	store, err := storage.Open(filepath.Join(t.TempDir(), "boundary.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	rec := &contracts.SessionRecord{SessionID: "s", WorkspaceRoot: t.TempDir(), HarnessKind: corev1.HarnessKind_HARNESS_KIND_ACP}
	if err = store.CreateSession(t.Context(), rec); err != nil {
		t.Fatal(err)
	}
	h := &boundaryHarness{
		deliveryHarness: &deliveryHarness{
			mockHarnessSession: newMockHarnessSession(rec.HarnessKind, &corev1.HarnessCapabilities{}),
			started:            make(chan contracts.TurnInput, 8),
			inserted:           make(chan string, 8),
		},
		stops: make(chan string, 4),
	}
	a := NewSessionActor(SessionActorConfig{Session: rec, Store: store, Harness: h})
	t.Cleanup(func() { _ = a.Close(context.Background()) })
	if a.capabilities().GetSupportsSteer() || a.capabilities().GetSteerCapability() != corev1.SteerCapability_STEER_CAPABILITY_SEGMENT_RESUME {
		t.Fatalf("segment-resume harness must not advertise SupportsSteer=true: caps=%+v", a.capabilities())
	}
	turn := submitDelivery(t, a, "start", "a", "A", "").TurnId
	<-h.started
	submitDelivery(t, a, "follow", "c", "C", turn)
	return a, h, store, turn
}

func (h *boundaryHarness) end(id string, state corev1.TurnStatus) {
	h.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTurnSettled, TurnID: id, TurnStatus: state}
}
func (h *boundaryHarness) tool(id, name string, kind contracts.CanonicalEventKind) {
	h.events <- contracts.CanonicalEvent{Kind: kind, TurnID: id, ToolCallID: name, ToolName: "read"}
}
func (h *boundaryHarness) next(t *testing.T) contracts.TurnInput {
	t.Helper()
	select {
	case in := <-h.started:
		return in
	case <-time.After(3 * time.Second):
		t.Fatal("missing continuation")
		return contracts.TurnInput{}
	}
}

func TestBoundaryStopperRejectsInsertWithoutStoppingOrInterrupting(t *testing.T) {
	a, h, _, turn := boundaryFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()

	// 同轮插入必须被明确拒绝，严禁调用 StopAtBoundary 或 Interrupt，也不得把 B 静默转入排队。
	_, err := a.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   "s",
		ClientCmdId: "insert-b",
		Command: &corev1.SendSessionCommandRequest_DeliverTurn{
			DeliverTurn: &corev1.DeliverTurnCommand{
				Intent: corev1.DeliveryIntent_DELIVERY_INTENT_INSERT,
				Content: &corev1.SubmitTurnCommand{
					Prompt: "B",
				},
				ExpectedTurnId: &turn,
			},
		},
	}, ClientIdentity{Kind: "desktop", ID: "desk"})
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("expected Unimplemented for segment-resume insert, got %v", err)
	}

	// 工具完成期间绝不能触发 StopAtBoundary，也不得抢跑发送排队消息 C。
	h.tool(turn, "read-1", contracts.CanonicalEventToolCallStarted)
	h.tool(turn, "read-1", contracts.CanonicalEventToolCallCompleted)
	h.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTextDelta, TurnID: turn, TextDelta: "still-working"}
	time.Sleep(40 * time.Millisecond)
	if len(h.stops) != 0 || h.interrupts.Load() != 0 || len(h.started) != 0 {
		t.Fatalf("unexpected stop/interrupt/early-start: stops=%d interrupts=%d started=%d", len(h.stops), h.interrupts.Load(), len(h.started))
	}

	// 只有整轮正常结束后，排队消息 C 才被发送一次；被拒绝的 B 绝不会出现在下一轮。
	h.end(turn, corev1.TurnStatus_TURN_STATUS_COMPLETED)
	follow := h.next(t)
	if follow.Prompt != "C" || follow.TurnID == turn || len(h.started) != 0 {
		t.Fatalf("unexpected follow-up turn: %+v", follow)
	}
}

func TestCooperativeBoundarySupportsNonInterruptingInsertAndQueueToInsert(t *testing.T) {
	store, err := storage.Open(filepath.Join(t.TempDir(), "coop.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	rec := &contracts.SessionRecord{SessionID: "s", WorkspaceRoot: t.TempDir(), HarnessKind: corev1.HarnessKind_HARNESS_KIND_BAMBOO}
	if err = store.CreateSession(t.Context(), rec); err != nil {
		t.Fatal(err)
	}
	h := &cooperativeBoundaryHarness{
		deliveryHarness: &deliveryHarness{
			mockHarnessSession: newMockHarnessSession(rec.HarnessKind, &corev1.HarnessCapabilities{}),
			started:            make(chan contracts.TurnInput, 8),
			inserted:           make(chan string, 8),
		},
		armed: make(chan bool, 8),
	}
	a := NewSessionActor(SessionActorConfig{Session: rec, Store: store, Harness: h})
	t.Cleanup(func() { _ = a.Close(context.Background()) })

	caps := a.capabilities()
	if !caps.GetSupportsSteer() || caps.GetSteerCapability() != corev1.SteerCapability_STEER_CAPABILITY_COOPERATIVE_BOUNDARY {
		t.Fatalf("cooperative-boundary harness must advertise SupportsSteer=true and COOPERATIVE_BOUNDARY: caps=%+v", caps)
	}

	turn := submitDelivery(t, a, "start", "a", "A", "").TurnId
	<-h.started
	// 先入一条普通排队 C，确保 C 绝不在同轮协作边界抢跑。
	submitDelivery(t, a, "follow", "c", "C", turn)

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	insResp, err := a.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   "s",
		ClientCmdId: "insert-b",
		Command: &corev1.SendSessionCommandRequest_DeliverTurn{
			DeliverTurn: &corev1.DeliverTurnCommand{
				Intent:         corev1.DeliveryIntent_DELIVERY_INTENT_INSERT,
				Content:        &corev1.SubmitTurnCommand{Prompt: "B"},
				ExpectedTurnId: &turn,
			},
		},
	}, ClientIdentity{Kind: "desktop", ID: "desk"})
	if err != nil {
		t.Fatalf("expected cooperative-boundary insert accepted, got %v", err)
	}
	if insResp.GetDisposition() != corev1.DeliveryDisposition_DELIVERY_DISPOSITION_WAITING_BOUNDARY {
		t.Fatalf("expected WAITING_BOUNDARY disposition, got %v", insResp.GetDisposition())
	}
	select {
	case armed := <-h.armed:
		if !armed {
			t.Fatalf("expected boundary gate armed=true")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("expected SetBoundarySteer(true) to be called")
	}
	if h.interrupts.Load() != 0 {
		t.Fatalf("cooperative boundary insert must never trigger Interrupt, got %d", h.interrupts.Load())
	}

	// 当前小轮自然完成后，后端在同一宿主轮内接续执行 B，且保留原话不强行改写。
	h.events <- contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventTurnSettled,
		TurnID:     turn,
		TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED,
	}
	cont := <-h.started
	if cont.Prompt != "B" || cont.TurnID == turn {
		t.Fatalf("expected boundary continuation with B on internal segment id, got %+v", cont)
	}

	// 再测试从排队中把新排队项 D 通过 insert_now 原地转为协作边界插入。
	submitDelivery(t, a, "follow", "d", "D", turn)
	insertNowResp, err := a.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   "s",
		ClientCmdId: "mgr-insert-d",
		Command: &corev1.SendSessionCommandRequest_ManageDelivery{
			ManageDelivery: &corev1.ManageDeliveryCommand{
				InsertNowDeliveryId: "d",
			},
		},
	}, ClientIdentity{Kind: "desktop", ID: "desk"})
	if err != nil {
		t.Fatalf("expected insert_now on cooperative-boundary harness accepted, got %v", err)
	}
	if insertNowResp.GetDisposition() != corev1.DeliveryDisposition_DELIVERY_DISPOSITION_WAITING_BOUNDARY {
		t.Fatalf("expected WAITING_BOUNDARY for insert_now, got %v", insertNowResp.GetDisposition())
	}

	// 段 B 完成后接续 D（仍在同一宿主轮内）。
	h.events <- contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventTurnSettled,
		TurnID:     cont.TurnID,
		TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED,
	}
	contD := <-h.started
	if contD.Prompt != "D" {
		t.Fatalf("expected D continued at next boundary, got %+v", contD)
	}

	// 段 D 完成后整轮结算，随后普通排队 C 开启全新宿主轮次。
	h.events <- contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventTurnSettled,
		TurnID:     contD.TurnID,
		TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED,
	}
	followC := <-h.started
	if followC.Prompt != "C" || followC.TurnID == turn || followC.TurnID == cont.TurnID || followC.TurnID == contD.TurnID {
		t.Fatalf("expected follow-up C to start a new host turn, got %+v", followC)
	}
	if h.interrupts.Load() != 0 {
		t.Fatalf("expected zero interrupts throughout cooperative boundary flow, got %d", h.interrupts.Load())
	}
}

func TestDeliveryInsertAllowedDuringApprovalGatePauseAndWakeCapabilitiesSync(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	store, err := storage.Open(filepath.Join(t.TempDir(), "gate-wake.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })

	// 1. 验证 SQLite 持久化并恢复 SteerCapability 枚举，不再重启后退化为 UNSPECIFIED。
	rec := &contracts.SessionRecord{
		SessionID:     "sess-persist-cap",
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		HarnessCapabilities: &corev1.HarnessCapabilities{
			SupportsSteer:   true,
			DaemonFollowUp:  true,
			SteerCapability: corev1.SteerCapability_STEER_CAPABILITY_NATIVE_STEER,
		},
	}
	if err := store.CreateSession(ctx, rec); err != nil {
		t.Fatal(err)
	}
	loaded, err := store.GetSession(ctx, rec.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	if loaded.HarnessCapabilities.GetSteerCapability() != corev1.SteerCapability_STEER_CAPABILITY_NATIVE_STEER {
		t.Fatalf("expected persisted NATIVE_STEER, got %+v", loaded.HarnessCapabilities)
	}

	// 2. 验证休眠会话唤醒 RebindHarness 后同步最新能力并广播 SessionChangedNotice(action=updated)。
	dormantRec := &contracts.SessionRecord{
		SessionID:           "sess-wake-cap",
		WorkspaceRoot:       t.TempDir(),
		HarnessKind:         corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		HarnessCapabilities: &corev1.HarnessCapabilities{SupportsSteer: false},
	}
	if err := store.CreateSession(ctx, dormantRec); err != nil {
		t.Fatal(err)
	}
	bus := NewNoticeBus("epoch-wake-test", time.Hour)
	defer bus.Close()
	noticeCh := make(chan *corev1.NoticeFrame, 16)
	bus.SetPublishHook(func(f *corev1.NoticeFrame) {
		select {
		case noticeCh <- f:
		default:
		}
	})
	wokenHarness := newDeferAfterApprovalSteerHarness()
	a := NewSessionActor(SessionActorConfig{
		Session:   dormantRec,
		Store:     store,
		NoticeBus: bus,
		Harness:   nil,
		OnEnsureHarness: func(_ context.Context, _ contracts.SessionRecord) (contracts.HarnessSession, string, error) {
			return wokenHarness, "", nil
		},
	})
	t.Cleanup(func() { _ = a.Close(context.Background()) })

	if err := a.EnsureHarness(ctx); err != nil {
		t.Fatalf("EnsureHarness wake failed: %v", err)
	}
	if !a.capabilities().GetSupportsSteer() || a.capabilities().GetSteerCapability() != corev1.SteerCapability_STEER_CAPABILITY_NATIVE_STEER {
		t.Fatalf("expected woken actor to advertise NATIVE_STEER, got %+v", a.capabilities())
	}
	sawUpdated := false
	deadline := time.After(2 * time.Second)
	for !sawUpdated {
		select {
		case f := <-noticeCh:
			if sc := f.GetSessionChanged(); sc != nil && sc.GetSessionId() == dormantRec.SessionID && sc.GetAction() == "updated" {
				sawUpdated = true
			}
		case <-deadline:
			t.Fatal("expected SessionChangedNotice(action=updated) after wake capability upgrade")
		}
	}

	// 3. 验证当存在排队项且因审批进入 pausedByGate 时，仍允许同轮插入（直插与队列转插均不被误杀）。
	turnResp, err := a.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   dormantRec.SessionID,
		ClientCmdId: "cmd-turn-1",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "run task"},
		},
	}, ClientIdentity{Kind: "desktop", ID: "desk"})
	if err != nil {
		t.Fatalf("submit turn failed: %v", err)
	}
	turnID := turnResp.GetTurnId()
	// 先入两条排队项，并在收到审批后主动触发审批门控暂停（模拟边界或历史挂起场景）。
	if _, err := a.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   dormantRec.SessionID,
		ClientCmdId: "cmd-q1",
		Command: &corev1.SendSessionCommandRequest_DeliverTurn{
			DeliverTurn: &corev1.DeliverTurnCommand{
				Intent:  corev1.DeliveryIntent_DELIVERY_INTENT_ENQUEUE,
				Content: &corev1.SubmitTurnCommand{Prompt: "queued-1"},
			},
		},
	}, ClientIdentity{Kind: "desktop", ID: "desk"}); err != nil {
		t.Fatalf("enqueue q1 failed: %v", err)
	}
	// 等待 approval_requested 落库（通过存储层只读轮询，杜绝跨协程读 Actor 内部状态）。
	waitUntil := time.Now().Add(2 * time.Second)
	for time.Now().Before(waitUntil) {
		evs, _ := store.ListEventsAfter(ctx, dormantRec.SessionID, 0, 50)
		found := false
		for _, ev := range evs {
			if ev.EventType == "approval_requested" {
				found = true
				break
			}
		}
		if found {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	// 验证审批未决期间直接插入与队列项 insert_now 均正常受理暂存（不绕过审批、不被误杀）。
	insAck, err := a.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   dormantRec.SessionID,
		ClientCmdId: "cmd-ins-during-gate",
		Command: &corev1.SendSessionCommandRequest_DeliverTurn{
			DeliverTurn: &corev1.DeliverTurnCommand{
				Intent:         corev1.DeliveryIntent_DELIVERY_INTENT_INSERT,
				Content:        &corev1.SubmitTurnCommand{Prompt: "steer-during-gate"},
				ExpectedTurnId: &turnID,
			},
		},
	}, ClientIdentity{Kind: "desktop", ID: "desk"})
	if err != nil {
		t.Fatalf("direct insert during approval should succeed, got %v", err)
	}
	if insAck.GetDisposition() != corev1.DeliveryDisposition_DELIVERY_DISPOSITION_WAITING_APPROVAL {
		t.Fatalf("expected WAITING_APPROVAL, got %v", insAck.GetDisposition())
	}
	q2InsAck, err := a.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   dormantRec.SessionID,
		ClientCmdId: "cmd-mgr-ins-q1",
		Command: &corev1.SendSessionCommandRequest_ManageDelivery{
			ManageDelivery: &corev1.ManageDeliveryCommand{
				InsertNowDeliveryId: "cmd-q1",
			},
		},
	}, ClientIdentity{Kind: "desktop", ID: "desk"})
	if err != nil {
		t.Fatalf("insert_now during approval should succeed, got %v", err)
	}
	if q2InsAck.GetDisposition() != corev1.DeliveryDisposition_DELIVERY_DISPOSITION_WAITING_APPROVAL {
		t.Fatalf("expected WAITING_APPROVAL for insert_now during approval, got %v", q2InsAck.GetDisposition())
	}
	close(wokenHarness.finishTurn)
}

func TestDeliveryScopeAllowsInsertDuringGatePauseButBlocksManualPause(t *testing.T) {
	a := &SessionActor{
		harnessApprovalIDs: map[string]struct{}{"apr-1": {}},
	}
	a.delivery.paused.Store(true)
	a.delivery.pausedByGate = true
	if !a.deliveryScopeAllowsInsert() {
		t.Fatalf("expected deliveryScopeAllowsInsert=true when paused solely by pending tool approval gate")
	}
	if a.deliveryScopeCurrent() {
		t.Fatalf("expected deliveryScopeCurrent=false while pausedByGate")
	}
	// 手动或错误暂停（pausedByGate=false）必须继续拦截，避免越过人工核对。
	a.delivery.pausedByGate = false
	if a.deliveryScopeAllowsInsert() {
		t.Fatalf("expected deliveryScopeAllowsInsert=false when paused manually or by error")
	}
}

type earlyConsumeNativeSteerHarness struct {
	*mockHarnessSession
	started       chan contracts.TurnInput
	steerCalled   chan string
	releaseSteer  chan struct{}
	activeTurnID  string
}

func (h *earlyConsumeNativeSteerHarness) ReportsSteerConsumption() bool { return true }

func (h *earlyConsumeNativeSteerHarness) StartTurn(_ context.Context, input contracts.TurnInput) (contracts.TurnHandle, error) {
	h.activeTurnID = input.TurnID
	h.started <- input
	return contracts.TurnHandle{TurnID: input.TurnID}, nil
}

func (h *earlyConsumeNativeSteerHarness) SteerTurn(_ context.Context, turnID, text string) error {
	return h.SteerTurnWithID(context.Background(), turnID, "", text)
}

func (h *earlyConsumeNativeSteerHarness) SteerTurnWithID(_ context.Context, turnID, deliveryID, text string) error {
	h.steerCalled <- deliveryID
	// 故意在 SteerTurnWithID 返回（触发 finishSteer）之前就发出 SteerConsumed + 新段输出，
	// 复现 Antigravity ACP / Codex 消费事件抢先到达 actor.loop 的并发竞态。
	h.events <- contracts.CanonicalEvent{
		Kind:      contracts.CanonicalEventSteerConsumed,
		TurnID:    turnID,
		ItemID:    deliveryID,
		TextDelta: text,
	}
	h.events <- contracts.CanonicalEvent{
		Kind:      contracts.CanonicalEventTextDelta,
		TurnID:    turnID,
		ItemID:    "default",
		TextDelta: "reply-after-steer",
	}
	<-h.releaseSteer
	return nil
}

func TestSteerConsumedBeforeRPCFinishPreservesChronologicalOrderAndActualTimestamp(t *testing.T) {
	store, err := storage.Open(filepath.Join(t.TempDir(), "steer-order.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	rec := &contracts.SessionRecord{
		SessionID:     "sess-steer-order",
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		ProviderID:    "antigravity",
	}
	if err := store.CreateSession(ctx, rec); err != nil {
		t.Fatal(err)
	}

	h := &earlyConsumeNativeSteerHarness{
		mockHarnessSession: newMockHarnessSession(corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, &corev1.HarnessCapabilities{
			SupportsSteer: true,
		}),
		started:      make(chan contracts.TurnInput, 4),
		steerCalled:  make(chan string, 4),
		releaseSteer: make(chan struct{}),
	}
	a := NewSessionActor(SessionActorConfig{Session: rec, Store: store, Harness: h})
	defer func() { _ = a.Close(context.Background()) }()

	// 1. 开启主回合并先产出插入前的助手正文。
	turnResp, err := a.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   rec.SessionID,
		ClientCmdId: "cmd-turn-a",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "prompt-A"},
		},
	}, ClientIdentity{Kind: "desktop", ID: "desk"})
	if err != nil {
		t.Fatalf("submit turn A failed: %v", err)
	}
	turnID := turnResp.GetTurnId()
	<-h.started

	beforePart1Ms := time.Now().UnixMilli()
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventTextDelta,
		TurnID:          turnID,
		ItemID:          "default",
		TextDelta:       "reply-before-steer",
		TimestampUnixMs: beforePart1Ms,
	}
	// 等待 part-1 事件落库后再插入，确保实际受理时间严格晚于插入前输出。
	waitForEvent := func(wantType string) {
		t.Helper()
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			evs, _ := store.ListEventsAfter(ctx, rec.SessionID, 0, 100)
			for _, ev := range evs {
				if ev.EventType == wantType {
					return
				}
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for event %q", wantType)
	}
	waitForEvent("text_delta")
	time.Sleep(20 * time.Millisecond)

	// 2. 发起同轮插入；在 SteerTurnWithID 仍阻塞未返回时，SteerConsumed 与 reply-after-steer 已抢先到达。
	if _, err := a.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   rec.SessionID,
		ClientCmdId: "cmd-steer-b",
		Command: &corev1.SendSessionCommandRequest_DeliverTurn{
			DeliverTurn: &corev1.DeliverTurnCommand{
				Intent:         corev1.DeliveryIntent_DELIVERY_INTENT_INSERT,
				Content:        &corev1.SubmitTurnCommand{Prompt: "insert-B"},
				ExpectedTurnId: &turnID,
			},
		},
	}, ClientIdentity{Kind: "desktop", ID: "desk"}); err != nil {
		t.Fatalf("insert B failed: %v", err)
	}
	select {
	case gotID := <-h.steerCalled:
		if gotID != "cmd-steer-b" {
			t.Fatalf("unexpected steer deliveryID=%q", gotID)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for SteerTurnWithID")
	}

	// 在不放行 releaseSteer 的情况下，steer_committed 必须已经落盘且先于 reply-after-steer！
	waitForEvent("steer_committed")
	time.Sleep(30 * time.Millisecond)
	// 现在放行 SteerTurnWithID，确认 finishSteer 绝不二次提交 steer_committed。
	close(h.releaseSteer)
	time.Sleep(30 * time.Millisecond)

	h.events <- contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventTurnSettled,
		TurnID:     turnID,
		TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED,
	}
	waitForEvent("turn_settled")

	// 3. 核验实时事件序列严格有序：text_delta(before) < steer_committed(B) < text_delta(after)，且仅提交一次。
	evs, err := store.ListEventsAfter(ctx, rec.SessionID, 0, 200)
	if err != nil {
		t.Fatalf("ListEventsAfter: %v", err)
	}
	var beforeSeq, steerSeq, afterSeq uint64
	steerCount := 0
	var steerTs int64
	for _, ev := range evs {
		switch ev.EventType {
		case "text_delta":
			delta := ev.Frame.GetTextDelta().GetDelta()
			if delta == "reply-before-steer" {
				beforeSeq = ev.Seq
			} else if delta == "reply-after-steer" {
				afterSeq = ev.Seq
			}
		case "steer_committed":
			steerCount++
			steerSeq = ev.Seq
			steerTs = ev.Frame.GetTimestampUnixMs()
		}
	}
	if steerCount != 1 {
		t.Fatalf("expected exactly 1 steer_committed event, got %d", steerCount)
	}
	if !(beforeSeq > 0 && steerSeq > beforeSeq && afterSeq > steerSeq) {
		t.Fatalf("expected strict event order before(%d) < steer(%d) < after(%d)", beforeSeq, steerSeq, afterSeq)
	}
	if steerTs <= beforePart1Ms {
		t.Fatalf("expected steer acceptance timestamp (%d) > pre-steer output timestamp (%d)", steerTs, beforePart1Ms)
	}

	// 4. 核验持久化 messages 快照顺序与时间戳：USER(A) -> ASSISTANT(before) -> USER(B) -> ASSISTANT(after)。
	snap, err := store.GetSnapshotDataWindow(ctx, rec.SessionID, 20, 50)
	if err != nil {
		t.Fatalf("GetSnapshotDataWindow: %v", err)
	}
	if len(snap.Messages) != 4 {
		t.Fatalf("expected 4 persisted messages [U:A, A:before, U:B, A:after], got %d", len(snap.Messages))
	}
	wantRoles := []corev1.MessageRole{
		corev1.MessageRole_MESSAGE_ROLE_USER,
		corev1.MessageRole_MESSAGE_ROLE_ASSISTANT,
		corev1.MessageRole_MESSAGE_ROLE_USER,
		corev1.MessageRole_MESSAGE_ROLE_ASSISTANT,
	}
	wantTexts := []string{"prompt-A", "reply-before-steer", "insert-B", "reply-after-steer"}
	for i := range wantRoles {
		m := snap.Messages[i]
		if m.Role != wantRoles[i] {
			t.Fatalf("msg[%d] role=%v, want %v", i, m.Role, wantRoles[i])
		}
		gotText := ""
		if len(m.Blocks) > 0 {
			gotText = m.Blocks[0].GetText().GetText()
		}
		if gotText != wantTexts[i] {
			t.Fatalf("msg[%d] text=%q, want %q", i, gotText, wantTexts[i])
		}
		if i > 0 {
			if m.Seq <= snap.Messages[i-1].Seq {
				t.Fatalf("msg[%d] seq=%d not > prev seq=%d", i, m.Seq, snap.Messages[i-1].Seq)
			}
			if m.CreatedUnixMs < snap.Messages[i-1].CreatedUnixMs {
				t.Fatalf("msg[%d] created=%d < prev created=%d", i, m.CreatedUnixMs, snap.Messages[i-1].CreatedUnixMs)
			}
		}
	}
	if snap.Messages[2].CreatedUnixMs <= beforePart1Ms {
		t.Fatalf("expected persisted steer message CreatedUnixMs (%d) > pre-steer output time (%d)", snap.Messages[2].CreatedUnixMs, beforePart1Ms)
	}
}
