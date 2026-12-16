//go:build unix

package daemon

import (
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/delivery"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// BUG 0147 · ReAct 小轮边界可控引擎测试夹具
// ==============================

type reactCapturedRequest struct {
	TurnID      string
	Index       int // 1-based: M1, M2, M3...
	ToolResults []string
	UserInputs  []string
}

type reactToolSpec struct {
	ID            string
	Name          string
	Marker        string
	IsError       bool
	Gate          chan struct{} // 非空时阻塞至测试放行
	OnStarted     func()
	NeedsApproval bool
}

type reactModelScriptStep struct {
	StreamGate chan struct{} // 非空时在工具发出前保持流式输出
	Text       string
	Tools      []reactToolSpec
	Parallel   bool
	OnRequest  func(req reactCapturedRequest)
}

type reactSteerItem struct {
	deliveryID string
	text       string
}

type reactLoopHarness struct {
	*mockHarnessSession

	mu               sync.Mutex
	activeTurnID     string
	turnCancel       context.CancelFunc
	scripts          map[int][]reactModelScriptStep // turnSeq (1-based) -> steps
	turnSeq          int
	requests         []reactCapturedRequest
	pendingSteers    []reactSteerItem
	pendingApprovals map[string]chan contracts.ApprovalDecision
	interrupts       atomic.Int32
	startedTurns     chan contracts.TurnInput
	steerCalls       chan string
	steerBlockCh     chan struct{}
	abortWithoutDone bool
}

var (
	_ delivery.TurnSteererWithID        = (*reactLoopHarness)(nil)
	_ delivery.SteerConsumptionReporter = (*reactLoopHarness)(nil)
)

func newReactLoopHarness(scripts map[int][]reactModelScriptStep) *reactLoopHarness {
	return &reactLoopHarness{
		mockHarnessSession: newMockHarnessSession(corev1.HarnessKind_HARNESS_KIND_CODEX, &corev1.HarnessCapabilities{
			SupportsStreaming:    true,
			SupportsSteer:        true,
			SupportsToolApproval: true,
		}),
		scripts:          scripts,
		pendingApprovals: make(map[string]chan contracts.ApprovalDecision),
		startedTurns:     make(chan contracts.TurnInput, 8),
		steerCalls:       make(chan string, 16),
	}
}

func (*reactLoopHarness) ReportsSteerConsumption() bool { return true }

func (h *reactLoopHarness) StartTurn(_ context.Context, input contracts.TurnInput) (contracts.TurnHandle, error) {
	h.mu.Lock()
	if h.activeTurnID != "" {
		h.mu.Unlock()
		return contracts.TurnHandle{}, contracts.ErrPreconditionFailed
	}
	h.turnSeq++
	seq := h.turnSeq
	turnCtx, cancel := context.WithCancel(context.Background())
	h.activeTurnID = input.TurnID
	h.turnCancel = cancel
	h.pendingSteers = nil
	steps := append([]reactModelScriptStep(nil), h.scripts[seq]...)
	h.mu.Unlock()

	h.startedTurns <- input
	go h.runLoop(turnCtx, input.TurnID, input.Prompt, steps)
	return contracts.TurnHandle{TurnID: input.TurnID}, nil
}

func (h *reactLoopHarness) SteerTurn(ctx context.Context, turnID, text string) error {
	return h.SteerTurnWithID(ctx, turnID, "", text)
}

func (h *reactLoopHarness) SteerTurnWithID(ctx context.Context, turnID, deliveryID, text string) error {
	if h.steerBlockCh != nil {
		select {
		case <-h.steerBlockCh:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	h.mu.Lock()
	if h.activeTurnID == "" || h.activeTurnID != turnID {
		h.mu.Unlock()
		return contracts.ErrPreconditionFailed
	}
	h.pendingSteers = append(h.pendingSteers, reactSteerItem{deliveryID: deliveryID, text: text})
	h.mu.Unlock()
	h.steerCalls <- turnID + ":" + deliveryID + ":" + text
	return nil
}

func (h *reactLoopHarness) Interrupt(_ context.Context, turnID string, _ string) error {
	h.interrupts.Add(1)
	h.mu.Lock()
	cancel := h.turnCancel
	for id, ch := range h.pendingApprovals {
		select {
		case ch <- contracts.ApprovalDecision{Kind: corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_DENY, Reason: "interrupted"}:
		default:
		}
		delete(h.pendingApprovals, id)
	}
	h.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	return nil
}

func (h *reactLoopHarness) ResolveApproval(_ context.Context, approvalID string, decision contracts.ApprovalDecision) error {
	h.mu.Lock()
	ch, ok := h.pendingApprovals[approvalID]
	if ok {
		delete(h.pendingApprovals, approvalID)
	}
	h.mu.Unlock()
	if !ok {
		return contracts.ErrNotFound
	}
	ch <- decision
	return nil
}

func (h *reactLoopHarness) runLoop(ctx context.Context, turnID, initialPrompt string, steps []reactModelScriptStep) {
	defer func() {
		h.mu.Lock()
		if h.activeTurnID == turnID {
			h.activeTurnID = ""
			h.turnCancel = nil
		}
		h.mu.Unlock()
	}()

	var toolResults []string
	userInputs := []string{initialPrompt}

	for idx, step := range steps {
		if ctx.Err() != nil {
			h.events <- contracts.CanonicalEvent{
				Kind:       contracts.CanonicalEventTurnSettled,
				TurnID:     turnID,
				TurnStatus: corev1.TurnStatus_TURN_STATUS_ABORTED,
			}
			return
		}
		// 仅在上一小轮完整结束后（idx > 0），于下一次模型调用前消费排队的插入消息。
		if idx > 0 {
			h.mu.Lock()
			steered := append([]reactSteerItem(nil), h.pendingSteers...)
			h.pendingSteers = nil
			h.mu.Unlock()
			for _, st := range steered {
				userInputs = append(userInputs, st.text)
				h.events <- contracts.CanonicalEvent{
					Kind:      contracts.CanonicalEventSteerConsumed,
					TurnID:    turnID,
					ItemID:    st.deliveryID,
					TextDelta: st.text,
				}
			}
		}

		req := reactCapturedRequest{
			TurnID:      turnID,
			Index:       idx + 1,
			ToolResults: append([]string(nil), toolResults...),
			UserInputs:  append([]string(nil), userInputs...),
		}
		h.mu.Lock()
		h.requests = append(h.requests, req)
		h.mu.Unlock()
		if step.OnRequest != nil {
			step.OnRequest(req)
		}

		if step.Text != "" {
			h.events <- contracts.CanonicalEvent{
				Kind:      contracts.CanonicalEventTextDelta,
				TurnID:    turnID,
				ItemID:    fmt.Sprintf("msg-%d", idx+1),
				TextDelta: step.Text,
			}
		}
		if step.StreamGate != nil {
			select {
			case <-step.StreamGate:
			case <-ctx.Done():
				h.events <- contracts.CanonicalEvent{
					Kind:       contracts.CanonicalEventTurnSettled,
					TurnID:     turnID,
					TurnStatus: corev1.TurnStatus_TURN_STATUS_ABORTED,
				}
				return
			}
		}

		if len(step.Tools) > 0 {
			batchResults, ok := h.executeToolBatch(ctx, turnID, step.Tools, step.Parallel)
			if !ok {
				h.events <- contracts.CanonicalEvent{
					Kind:       contracts.CanonicalEventTurnSettled,
					TurnID:     turnID,
					TurnStatus: corev1.TurnStatus_TURN_STATUS_ABORTED,
				}
				return
			}
			toolResults = append(toolResults, batchResults...)
		}
	}

	if h.abortWithoutDone {
		h.events <- contracts.CanonicalEvent{
			Kind:         contracts.CanonicalEventTurnSettled,
			TurnID:       turnID,
			TurnStatus:   corev1.TurnStatus_TURN_STATUS_FAILED,
			ErrorMessage: "simulated abnormal exit before consume",
		}
		return
	}

	h.events <- contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventTurnSettled,
		TurnID:     turnID,
		TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED,
	}
}

func (h *reactLoopHarness) executeToolBatch(ctx context.Context, turnID string, tools []reactToolSpec, parallel bool) ([]string, bool) {
	results := make([]string, len(tools))
	runOne := func(i int, spec reactToolSpec) bool {
		h.events <- contracts.CanonicalEvent{
			Kind:       contracts.CanonicalEventToolCallStarted,
			TurnID:     turnID,
			ToolCallID: spec.ID,
			ToolName:   spec.Name,
			InputJSON:  "{}",
		}
		if spec.OnStarted != nil {
			spec.OnStarted()
		}
		if spec.NeedsApproval {
			aprID := "apr-" + spec.ID
			ch := make(chan contracts.ApprovalDecision, 1)
			h.mu.Lock()
			h.pendingApprovals[aprID] = ch
			h.mu.Unlock()
			h.events <- contracts.CanonicalEvent{
				Kind:       contracts.CanonicalEventApprovalRequested,
				TurnID:     turnID,
				ApprovalID: aprID,
				ToolCallID: spec.ID,
				ToolName:   spec.Name,
			}
			select {
			case dec := <-ch:
				if dec.Kind == corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_DENY {
					results[i] = spec.Marker + ":denied"
					h.events <- contracts.CanonicalEvent{
						Kind:       contracts.CanonicalEventToolCallCompleted,
						TurnID:     turnID,
						ToolCallID: spec.ID,
						ToolName:   spec.Name,
						Output:     results[i],
						IsError:    true,
					}
					return true
				}
			case <-ctx.Done():
				return false
			}
		}
		if spec.Gate != nil {
			select {
			case <-spec.Gate:
			case <-ctx.Done():
				return false
			}
		}
		results[i] = spec.Marker
		h.events <- contracts.CanonicalEvent{
			Kind:       contracts.CanonicalEventToolCallCompleted,
			TurnID:     turnID,
			ToolCallID: spec.ID,
			ToolName:   spec.Name,
			Output:     spec.Marker,
			IsError:    spec.IsError,
		}
		return true
	}

	if !parallel {
		for i, spec := range tools {
			if !runOne(i, spec) {
				return nil, false
			}
		}
		return results, true
	}

	var wg sync.WaitGroup
	var failed atomic.Bool
	for i, spec := range tools {
		wg.Add(1)
		go func(idx int, s reactToolSpec) {
			defer wg.Done()
			if !runOne(idx, s) {
				failed.Store(true)
			}
		}(i, spec)
	}
	wg.Wait()
	return results, !failed.Load()
}

func (h *reactLoopHarness) capturedRequests() []reactCapturedRequest {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]reactCapturedRequest(nil), h.requests...)
}

func newReactActorFixture(t *testing.T, h contracts.HarnessSession) (*SessionActor, *storage.SQLiteStore) {
	t.Helper()
	store, err := storage.Open(filepath.Join(t.TempDir(), "bug0147.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	rec := &contracts.SessionRecord{
		SessionID:     "s",
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   h.Kind(),
	}
	if err := store.CreateSession(t.Context(), rec); err != nil {
		t.Fatal(err)
	}
	approvals := NewApprovalBroker(store)
	a := NewSessionActor(SessionActorConfig{
		Session:   rec,
		Store:     store,
		Harness:   h,
		Approvals: approvals,
	})
	t.Cleanup(func() { _ = a.Close(context.Background()) })
	return a, store
}

func waitForEventCount(t *testing.T, store *storage.SQLiteStore, pred func(*contracts.StoredEvent) bool, want int) []*contracts.StoredEvent {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		evs, err := store.ListEventsAfter(t.Context(), "s", 0, 200)
		if err == nil {
			count := 0
			for _, ev := range evs {
				if pred(ev) {
					count++
				}
			}
			if count >= want {
				return evs
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	evs, _ := store.ListEventsAfter(t.Context(), "s", 0, 200)
	t.Fatalf("timed out waiting for %d matching events; got total %d events", want, len(evs))
	return nil
}

// ==============================
// BUG 0147 · 最小复现：同批 R1/R2/R3 串行与并行 + 直接插入 / 队列转插入
// ==============================

func TestBug0147DirectAndQueuedInsertAtReActMicroTurnBoundary(t *testing.T) {
	for _, parallel := range []bool{false, true} {
		for _, fromQueue := range []bool{false, true} {
			mode := "serial"
			if parallel {
				mode = "parallel"
			}
			entry := "direct_insert"
			if fromQueue {
				entry = "queue_to_insert"
			}
			t.Run(mode+"_"+entry, func(t *testing.T) {
				r2Started := make(chan struct{})
				r2Gate := make(chan struct{})
				r3Done := make(chan struct{})
				m2Seen := make(chan reactCapturedRequest, 1)

				h := newReactLoopHarness(map[int][]reactModelScriptStep{
					1: {
						{
							Parallel: parallel,
							Tools: []reactToolSpec{
								{ID: "R1", Name: "read", Marker: "r1"},
								{
									ID: "R2", Name: "read", Marker: "r2", Gate: r2Gate,
									OnStarted: func() { close(r2Started) },
								},
								{
									ID: "R3", Name: "read", Marker: "r3",
									OnStarted: func() {
										if parallel {
											close(r3Done)
										}
									},
								},
							},
						},
						{
							Text: "只列差异，不给修改方案。",
							OnRequest: func(req reactCapturedRequest) {
								m2Seen <- req
							},
						},
					},
					2: {
						{Text: "汇总耗时完成。"},
					},
				})
				a, store := newReactActorFixture(t, h)

				// 1. 启动 A，得到宿主轮次 T。
				ackA, err := sendDeliverTurn(t, a, "cmd-A", corev1.DeliveryIntent_DELIVERY_INTENT_AUTO, "读取三份样例，比较内容，下一步给出修改方案。", nil)
				if err != nil {
					t.Fatalf("start A failed: %v", err)
				}
				turnT := ackA.GetTurnId()
				<-h.startedTurns
				<-r2Started
				if parallel {
					<-r3Done
					// 并行场景下 R3 已先于 R2 完成，确保此时仍未触发 M2。
					waitForEventCount(t, store, func(ev *contracts.StoredEvent) bool {
						return ev.EventType == "tool_call_completed" && ev.Frame.GetToolCallCompleted().GetToolCallId() == "R3"
					}, 1)
				} else {
					waitForEventCount(t, store, func(ev *contracts.StoredEvent) bool {
						return ev.EventType == "tool_call_completed" && ev.Frame.GetToolCallCompleted().GetToolCallId() == "R1"
					}, 1)
				}

				// 2. 先排队 C，再插入 B（直接插入或先排队 B 再转插入）。
				if _, err := sendDeliverTurn(t, a, "cmd-C", corev1.DeliveryIntent_DELIVERY_INTENT_ENQUEUE, "[QUEUE-C] 整个任务结束后再汇总耗时。", nil); err != nil {
					t.Fatalf("enqueue C failed: %v", err)
				}
				if fromQueue {
					if _, err := sendDeliverTurn(t, a, "cmd-B", corev1.DeliveryIntent_DELIVERY_INTENT_ENQUEUE, "[INSERT-B] 改为只列差异，不给修改方案。", nil); err != nil {
						t.Fatalf("enqueue B failed: %v", err)
					}
					insResp, err := sendInsertNowFromQueue(t, a, "mgr-insert-B", "cmd-B")
					if err != nil || insResp.GetDisposition() != corev1.DeliveryDisposition_DELIVERY_DISPOSITION_STEERING {
						t.Fatalf("queue-to-insert B failed: resp=%+v err=%v", insResp, err)
					}
				} else {
					insResp, err := sendDeliverTurn(t, a, "cmd-B", corev1.DeliveryIntent_DELIVERY_INTENT_INSERT, "[INSERT-B] 改为只列差异，不给修改方案。", &turnT)
					if err != nil || insResp.GetDisposition() != corev1.DeliveryDisposition_DELIVERY_DISPOSITION_STEERING {
						t.Fatalf("direct insert B failed: resp=%+v err=%v", insResp, err)
					}
				}

				// 等待驱动收到 SteerTurn ACK。
				select {
				case <-h.steerCalls:
				case <-time.After(3 * time.Second):
					t.Fatal("driver did not receive SteerTurnWithID for B")
				}

				// 3. 在放行 R2 之前，严禁中断、严禁提前发起 M2、且不得把 ACK 当作模型已消费落盘 steer_committed！
				time.Sleep(40 * time.Millisecond)
				if h.interrupts.Load() != 0 {
					t.Fatalf("expected 0 interrupts while R2 blocked, got %d", h.interrupts.Load())
				}
				if reqs := h.capturedRequests(); len(reqs) != 1 {
					t.Fatalf("M2 must not start before R1/R2/R3 finish; captured=%d", len(reqs))
				}
				evsBeforeRelease, _ := store.ListEventsAfter(t.Context(), "s", 0, 100)
				for _, ev := range evsBeforeRelease {
					if ev.EventType == "steer_committed" {
						t.Fatalf("BUG 0147: steer_committed emitted prematurely on ACK before R2/R3 completed: seq=%d", ev.Seq)
					}
				}

				// 4. 放行 R2，等待 M2 捕获并核对 r1/r2/r3 与 B 齐全且不含 C。
				close(r2Gate)
				var m2 reactCapturedRequest
				select {
				case m2 = <-m2Seen:
				case <-time.After(5 * time.Second):
					t.Fatal("timed out waiting for M2")
				}
				if m2.TurnID != turnT || m2.Index != 2 {
					t.Fatalf("unexpected M2 metadata: %+v", m2)
				}
				if !slices.Equal(m2.ToolResults, []string{"r1", "r2", "r3"}) {
					t.Fatalf("M2 missing full batch tool results: got %v, want [r1 r2 r3]", m2.ToolResults)
				}
				bCount := 0
				for _, u := range m2.UserInputs {
					if strings.Contains(u, "[INSERT-B]") {
						bCount++
					}
					if strings.Contains(u, "[QUEUE-C]") {
						t.Fatalf("M2 must NOT contain queued C: %v", m2.UserInputs)
					}
				}
				if bCount != 1 {
					t.Fatalf("expected [INSERT-B] exactly once in M2 inputs, got %d: %v", bCount, m2.UserInputs)
				}

				// 5. 等待 T 结算完成，核对 C 在新轮次 T2 启动，且 T 只结算一次、B 不重复投递。
				var turnC contracts.TurnInput
				select {
				case turnC = <-h.startedTurns:
				case <-time.After(5 * time.Second):
					t.Fatal("queued C did not start in T2 after T settled")
				}
				if turnC.TurnID == turnT || !strings.Contains(turnC.Prompt, "[QUEUE-C]") || strings.Contains(turnC.Prompt, "[INSERT-B]") {
					t.Fatalf("unexpected T2 input: %+v", turnC)
				}
				evs := waitForEventCount(t, store, func(ev *contracts.StoredEvent) bool {
					return ev.EventType == "turn_settled"
				}, 2)

				// 核对事件顺序：R1/R2/R3 全部 tool_call_completed -> steer_committed(B) -> turn_settled(T) -> user_turn_committed(C)。
				var lastToolEndSeq, steerSeq, settledTSeq, turnCSeq uint64
				settledTCount, steerCount := 0, 0
				for _, ev := range evs {
					switch ev.EventType {
					case "tool_call_completed":
						if ev.TurnID == turnT {
							lastToolEndSeq = ev.Seq
						}
					case "steer_committed":
						steerCount++
						steerSeq = ev.Seq
						if ev.TurnID != turnT {
							t.Fatalf("steer_committed bound to wrong turn %q (want %q)", ev.TurnID, turnT)
						}
					case "turn_settled":
						if ev.TurnID == turnT {
							settledTCount++
							settledTSeq = ev.Seq
						}
					case "user_turn_committed":
						if ev.TurnID == turnC.TurnID {
							turnCSeq = ev.Seq
						}
					}
				}
				if steerCount != 1 || settledTCount != 1 || h.interrupts.Load() != 0 {
					t.Fatalf("unexpected counts: steer=%d settledT=%d interrupts=%d", steerCount, settledTCount, h.interrupts.Load())
				}
				if !(lastToolEndSeq > 0 && lastToolEndSeq < steerSeq && steerSeq < settledTSeq && settledTSeq < turnCSeq) {
					t.Fatalf("invalid event order: lastToolEnd=%d steer=%d settledT=%d turnC=%d",
						lastToolEndSeq, steerSeq, settledTSeq, turnCSeq)
				}
			})
		}
	}
}

// ==============================
// BUG 0147 · 边界回归矩阵（8 大场景）
// ==============================

func TestBug0147BoundaryRegressionMatrix(t *testing.T) {
	t.Run("streaming_before_tools_does_not_cancel_generation", func(t *testing.T) {
		streamGate := make(chan struct{})
		m1Started := make(chan struct{})
		m2Seen := make(chan reactCapturedRequest, 1)
		h := newReactLoopHarness(map[int][]reactModelScriptStep{
			1: {
				{
					Text:       "正在分析文件...",
					StreamGate: streamGate,
					OnRequest:  func(reactCapturedRequest) { close(m1Started) },
					Tools: []reactToolSpec{
						{ID: "R1", Name: "read", Marker: "r1"},
						{ID: "R2", Name: "read", Marker: "r2"},
					},
				},
				{
					Text:      "已按补充处理。",
					OnRequest: func(req reactCapturedRequest) { m2Seen <- req },
				},
			},
		})
		a, _ := newReactActorFixture(t, h)
		ackA, err := sendDeliverTurn(t, a, "cmd-A", corev1.DeliveryIntent_DELIVERY_INTENT_AUTO, "task-A", nil)
		if err != nil {
			t.Fatal(err)
		}
		turnT := ackA.GetTurnId()
		<-h.startedTurns
		<-m1Started

		// 首次工具尚未出现时插入 B，不得因活跃工具数为零就停止流式生成。
		if _, err := sendDeliverTurn(t, a, "cmd-B", corev1.DeliveryIntent_DELIVERY_INTENT_INSERT, "[INSERT-B]", &turnT); err != nil {
			t.Fatal(err)
		}
		<-h.steerCalls
		time.Sleep(30 * time.Millisecond)
		if h.interrupts.Load() != 0 || len(h.capturedRequests()) != 1 {
			t.Fatalf("must not interrupt or start M2 while streaming: interrupts=%d reqs=%d", h.interrupts.Load(), len(h.capturedRequests()))
		}
		close(streamGate)
		m2 := <-m2Seen
		if !slices.Equal(m2.ToolResults, []string{"r1", "r2"}) || !slices.Contains(m2.UserInputs, "[INSERT-B]") {
			t.Fatalf("M2 must contain full batch [r1 r2] and [INSERT-B], got %+v", m2)
		}
	})

	for _, decision := range []corev1.ApprovalDecisionKind{
		corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
		corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_DENY,
	} {
		label := "pending_approval_allow"
		wantMarker := "r2"
		if decision == corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_DENY {
			label = "pending_approval_deny"
			wantMarker = "r2:denied"
		}
		t.Run(label, func(t *testing.T) {
			m2Seen := make(chan reactCapturedRequest, 1)
			h := newReactLoopHarness(map[int][]reactModelScriptStep{
				1: {
					{
						Tools: []reactToolSpec{
							{ID: "R1", Name: "read", Marker: "r1"},
							{ID: "R2", Name: "bash", Marker: "r2", NeedsApproval: true},
							{ID: "R3", Name: "read", Marker: "r3"},
						},
					},
					{
						Text:      "审批后完成。",
						OnRequest: func(req reactCapturedRequest) { m2Seen <- req },
					},
				},
			})
			a, store := newReactActorFixture(t, h)
			ackA, err := sendDeliverTurn(t, a, "cmd-A", corev1.DeliveryIntent_DELIVERY_INTENT_AUTO, "task-A", nil)
			if err != nil {
				t.Fatal(err)
			}
			turnT := ackA.GetTurnId()
			<-h.startedTurns
			waitForEventCount(t, store, func(ev *contracts.StoredEvent) bool {
				return ev.EventType == "approval_requested"
			}, 1)

			// 审批未决时直接插入 B：应受理暂存，不触达驱动、不代替/关闭审批。
			insResp, err := sendDeliverTurn(t, a, "cmd-B", corev1.DeliveryIntent_DELIVERY_INTENT_INSERT, "[INSERT-B-APR]", &turnT)
			if err != nil || insResp.GetDisposition() != corev1.DeliveryDisposition_DELIVERY_DISPOSITION_WAITING_APPROVAL {
				t.Fatalf("insert during approval failed: resp=%+v err=%v", insResp, err)
			}
			time.Sleep(40 * time.Millisecond)
			if len(h.steerCalls) != 0 || h.interrupts.Load() != 0 {
				t.Fatalf("B must not bypass approval or hit driver early: steerCalls=%d interrupts=%d", len(h.steerCalls), h.interrupts.Load())
			}

			// 裁决审批（允许或拒绝）。
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			if _, err := a.SendCommand(ctx, &corev1.SendSessionCommandRequest{
				SessionId:   "s",
				ClientCmdId: "cmd-apr-resolve",
				Command: &corev1.SendSessionCommandRequest_ResolveApproval{
					ResolveApproval: &corev1.ResolveApprovalCommand{
						ApprovalId: "apr-R2",
						Decision:   decision,
					},
				},
			}, ClientIdentity{Kind: "desktop", ID: "desk"}); err != nil {
				t.Fatalf("resolve approval failed: %v", err)
			}

			var m2 reactCapturedRequest
			select {
			case m2 = <-m2Seen:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for M2 after approval resolution")
			}
			if !slices.Equal(m2.ToolResults, []string{"r1", wantMarker, "r3"}) {
				t.Fatalf("M2 tool results mismatch: got %v, want [r1 %s r3]", m2.ToolResults, wantMarker)
			}
			if !slices.Contains(m2.UserInputs, "[INSERT-B-APR]") {
				t.Fatalf("M2 missing [INSERT-B-APR]: %+v", m2)
			}
		})
	}

	t.Run("partial_tool_failure_waits_for_batch", func(t *testing.T) {
		r2Gate := make(chan struct{})
		r2Started := make(chan struct{})
		m2Seen := make(chan reactCapturedRequest, 1)
		h := newReactLoopHarness(map[int][]reactModelScriptStep{
			1: {
				{
					Parallel: true,
					Tools: []reactToolSpec{
						{ID: "R1", Name: "read", Marker: "r1:err", IsError: true},
						{ID: "R2", Name: "read", Marker: "r2:ok", Gate: r2Gate, OnStarted: func() { close(r2Started) }},
					},
				},
				{Text: "done", OnRequest: func(req reactCapturedRequest) { m2Seen <- req }},
			},
		})
		a, store := newReactActorFixture(t, h)
		ackA, _ := sendDeliverTurn(t, a, "cmd-A", corev1.DeliveryIntent_DELIVERY_INTENT_AUTO, "task-A", nil)
		turnT := ackA.GetTurnId()
		<-h.startedTurns
		<-r2Started
		waitForEventCount(t, store, func(ev *contracts.StoredEvent) bool {
			return ev.EventType == "tool_call_completed" && ev.Frame.GetToolCallCompleted().GetToolCallId() == "R1"
		}, 1)

		if _, err := sendDeliverTurn(t, a, "cmd-B", corev1.DeliveryIntent_DELIVERY_INTENT_INSERT, "[INSERT-B-ERR]", &turnT); err != nil {
			t.Fatal(err)
		}
		<-h.steerCalls
		time.Sleep(30 * time.Millisecond)
		if len(h.capturedRequests()) != 1 {
			t.Fatal("M2 must wait for sibling R2 even after R1 failed")
		}
		close(r2Gate)
		m2 := <-m2Seen
		if !slices.Equal(m2.ToolResults, []string{"r1:err", "r2:ok"}) || !slices.Contains(m2.UserInputs, "[INSERT-B-ERR]") {
			t.Fatalf("M2 mismatch after partial failure: %+v", m2)
		}
	})

	t.Run("missed_boundary_applies_at_M3_not_cancelling_M2", func(t *testing.T) {
		m2Entered := make(chan struct{})
		m2StreamGate := make(chan struct{})
		m3Seen := make(chan reactCapturedRequest, 1)
		h := newReactLoopHarness(map[int][]reactModelScriptStep{
			1: {
				{Tools: []reactToolSpec{{ID: "R1", Name: "read", Marker: "r1"}}},
				{
					Text:       "M2 正在输出...",
					StreamGate: m2StreamGate,
					OnRequest:  func(reactCapturedRequest) { close(m2Entered) },
					Tools:      []reactToolSpec{{ID: "R4", Name: "read", Marker: "r4"}},
				},
				{
					Text:      "M3 收到 B",
					OnRequest: func(req reactCapturedRequest) { m3Seen <- req },
				},
			},
		})
		a, _ := newReactActorFixture(t, h)
		ackA, _ := sendDeliverTurn(t, a, "cmd-A", corev1.DeliveryIntent_DELIVERY_INTENT_AUTO, "task-A", nil)
		turnT := ackA.GetTurnId()
		<-h.startedTurns
		<-m2Entered

		// 先确认 M2 已发出后再插入 B：不得撤销/重发 M2，B 在 M3 首次生效。
		if _, err := sendDeliverTurn(t, a, "cmd-B", corev1.DeliveryIntent_DELIVERY_INTENT_INSERT, "[INSERT-B-M3]", &turnT); err != nil {
			t.Fatal(err)
		}
		<-h.steerCalls
		close(m2StreamGate)
		m3 := <-m3Seen

		reqs := h.capturedRequests()
		if len(reqs) != 3 || h.interrupts.Load() != 0 {
			t.Fatalf("expected 3 requests and 0 interrupts, got reqs=%d interrupts=%d", len(reqs), h.interrupts.Load())
		}
		if slices.Contains(reqs[1].UserInputs, "[INSERT-B-M3]") {
			t.Fatalf("M2 must not contain B sent after M2 started: %+v", reqs[1])
		}
		if !slices.Contains(m3.UserInputs, "[INSERT-B-M3]") || !slices.Contains(m3.ToolResults, "r4") {
			t.Fatalf("M3 must contain r4 and [INSERT-B-M3]: %+v", m3)
		}
	})

	t.Run("interrupt_before_consume_marks_unknown_never_committed_and_pauses_queue", func(t *testing.T) {
		r2Gate := make(chan struct{})
		r2Started := make(chan struct{})
		h := newReactLoopHarness(map[int][]reactModelScriptStep{
			1: {
				{
					Tools: []reactToolSpec{
						{ID: "R1", Name: "read", Marker: "r1"},
						{ID: "R2", Name: "read", Marker: "r2", Gate: r2Gate, OnStarted: func() { close(r2Started) }},
					},
				},
				{Text: "should not reach M2"},
			},
		})
		a, store := newReactActorFixture(t, h)
		ackA, _ := sendDeliverTurn(t, a, "cmd-A", corev1.DeliveryIntent_DELIVERY_INTENT_AUTO, "task-A", nil)
		turnT := ackA.GetTurnId()
		<-h.startedTurns
		<-r2Started

		// 排队 C，插入 B 并等待驱动 ACK（此时 B 尚未被模型消费）。
		if _, err := sendDeliverTurn(t, a, "cmd-C", corev1.DeliveryIntent_DELIVERY_INTENT_ENQUEUE, "[QUEUE-C]", nil); err != nil {
			t.Fatal(err)
		}
		if _, err := sendDeliverTurn(t, a, "cmd-B", corev1.DeliveryIntent_DELIVERY_INTENT_INSERT, "[INSERT-B-UNCONSUMED]", &turnT); err != nil {
			t.Fatal(err)
		}
		<-h.steerCalls
		// 等待 finishSteer 把 B 迁入 steerQueued。
		time.Sleep(40 * time.Millisecond)

		// 用户主动停止 A。
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		if _, err := a.SendCommand(ctx, &corev1.SendSessionCommandRequest{
			SessionId:   "s",
			ClientCmdId: "cmd-stop",
			Command: &corev1.SendSessionCommandRequest_Interrupt{
				Interrupt: &corev1.InterruptCommand{TurnId: turnT, Reason: "user_requested"},
			},
		}, ClientIdentity{Kind: "desktop", ID: "desk"}); err != nil {
			t.Fatalf("interrupt failed: %v", err)
		}
		time.Sleep(80 * time.Millisecond)

		// 绝不发射 steer_committed，绝不自动重启 A，绝不抢跑 C，且 B 留存在 deliveries(unknown) 可追踪。
		if len(h.startedTurns) != 0 {
			t.Fatalf("must not auto-restart A or dispatch C after interrupt; started=%d", len(h.startedTurns))
		}
		evs, _ := store.ListEventsAfter(t.Context(), "s", 0, 100)
		for _, ev := range evs {
			if ev.EventType == "steer_committed" {
				t.Fatalf("BUG 0147: unconsumed steer B must NEVER be committed after interrupt: %+v", ev)
			}
		}
		gotB, err := store.GetDelivery(t.Context(), "s", "cmd-B")
		if err != nil || gotB == nil || gotB.State != "unknown" {
			t.Fatalf("expected unconsumed B tracked as unknown, got %+v err=%v", gotB, err)
		}
		gotC, err := store.GetDelivery(t.Context(), "s", "cmd-C")
		if err != nil || gotC == nil || gotC.State != "pending" {
			t.Fatalf("expected C paused as pending, got %+v err=%v", gotC, err)
		}
	})

	t.Run("pure_queue_control_only_starts_C_after_T_settles", func(t *testing.T) {
		r2Gate := make(chan struct{})
		r2Started := make(chan struct{})
		h := newReactLoopHarness(map[int][]reactModelScriptStep{
			1: {
				{
					Tools: []reactToolSpec{
						{ID: "R1", Name: "read", Marker: "r1"},
						{ID: "R2", Name: "read", Marker: "r2", Gate: r2Gate, OnStarted: func() { close(r2Started) }},
					},
				},
				{Text: "final-A"},
			},
			2: {
				{Text: "final-C"},
			},
		})
		a, store := newReactActorFixture(t, h)
		ackA, _ := sendDeliverTurn(t, a, "cmd-A", corev1.DeliveryIntent_DELIVERY_INTENT_AUTO, "task-A", nil)
		turnT := ackA.GetTurnId()
		<-h.startedTurns
		<-r2Started

		if _, err := sendDeliverTurn(t, a, "cmd-C", corev1.DeliveryIntent_DELIVERY_INTENT_ENQUEUE, "[QUEUE-C-ONLY]", nil); err != nil {
			t.Fatal(err)
		}
		close(r2Gate)

		turnC := <-h.startedTurns
		if turnC.TurnID == turnT || turnC.Prompt != "[QUEUE-C-ONLY]" {
			t.Fatalf("unexpected T2: %+v", turnC)
		}
		waitForEventCount(t, store, func(ev *contracts.StoredEvent) bool {
			return ev.EventType == "turn_settled"
		}, 2)
		reqs := h.capturedRequests()
		for _, r := range reqs {
			if r.TurnID == turnT && slices.Contains(r.UserInputs, "[QUEUE-C-ONLY]") {
				t.Fatalf("C leaked into T model request: %+v", r)
			}
		}
	})

	t.Run("retry_duplicate_and_ended_target_turn_rejected", func(t *testing.T) {
		r1Gate := make(chan struct{})
		r1Started := make(chan struct{})
		h := newReactLoopHarness(map[int][]reactModelScriptStep{
			1: {
				{Tools: []reactToolSpec{{ID: "R1", Name: "read", Marker: "r1", Gate: r1Gate, OnStarted: func() { close(r1Started) }}}},
				{Text: "done"},
			},
		})
		a, store := newReactActorFixture(t, h)
		ackA, _ := sendDeliverTurn(t, a, "cmd-A", corev1.DeliveryIntent_DELIVERY_INTENT_AUTO, "task-A", nil)
		turnT := ackA.GetTurnId()
		<-h.startedTurns
		<-r1Started

		if _, err := sendDeliverTurn(t, a, "cmd-B-dup", corev1.DeliveryIntent_DELIVERY_INTENT_INSERT, "[INSERT-B-ONCE]", &turnT); err != nil {
			t.Fatal(err)
		}
		<-h.steerCalls
		dupAck, err := sendDeliverTurn(t, a, "cmd-B-dup", corev1.DeliveryIntent_DELIVERY_INTENT_INSERT, "[INSERT-B-ONCE]", &turnT)
		if err != nil || dupAck.GetStatus() != corev1.CommandAckStatus_COMMAND_ACK_STATUS_DUPLICATE {
			t.Fatalf("expected DUPLICATE on retry, got ack=%+v err=%v", dupAck, err)
		}

		close(r1Gate)
		waitForEventCount(t, store, func(ev *contracts.StoredEvent) bool {
			return ev.EventType == "turn_settled" && ev.TurnID == turnT
		}, 1)

		// 目标轮已结束后按旧 expected_turn_id 插入必须明确拒绝，绝不静默转排队或新开轮。
		if _, err := sendDeliverTurn(t, a, "cmd-B-late", corev1.DeliveryIntent_DELIVERY_INTENT_INSERT, "[INSERT-B-LATE]", &turnT); status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("expected FailedPrecondition for ended target turn, got %v", err)
		}
		if len(h.startedTurns) != 0 {
			t.Fatalf("late insert must not start a new turn")
		}
		reqs := h.capturedRequests()
		if len(reqs) != 2 {
			t.Fatalf("expected M1 and M2, got %d", len(reqs))
		}
		bHits := 0
		for _, u := range reqs[1].UserInputs {
			if u == "[INSERT-B-ONCE]" {
				bHits++
			}
		}
		if bHits != 1 {
			t.Fatalf("expected [INSERT-B-ONCE] exactly once in M2, got %d", bHits)
		}
	})
}
