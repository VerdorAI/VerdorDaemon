package daemon

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf8"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/platformai"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// synctest.Wait 在检查结果前同步所有工作协程，不依赖真实的 6 秒定时器。
type recapFixture struct {
	*memStore
	scheduler  *recapScheduler
	cancel     context.CancelFunc
	blocked    chan struct{}
	disabled   bool
	emptyRecap bool
	calls      [][]platformai.VisibleTurn
	notices    int
	saved      *corev1.SessionRecap
	generation uint64
	latest     uint64
}

func newRecapFixture(t *testing.T) *recapFixture {
	ctx, cancel := context.WithCancel(t.Context())
	f := &recapFixture{memStore: newMemStore(), cancel: cancel}
	f.scheduler = &recapScheduler{ctx: ctx, store: f, states: make(map[string]*recapState), notify: func(string) { f.notices++ }, prepare: func(context.Context) (recapGrant, error) { return f, nil }}
	if err := f.CreateSession(ctx, &contracts.SessionRecord{SessionID: "main", HarnessKind: corev1.HarnessKind_HARNESS_KIND_BAMBOO}); err != nil {
		t.Fatal(err)
	}
	return f
}
func (f *recapFixture) Valid(context.Context) bool { return !f.disabled }
func (f *recapFixture) GenerateSessionRecap(ctx context.Context, _ *platformai.Recap, turns []platformai.VisibleTurn) (platformai.Recap, error) {
	f.calls = append(f.calls, turns)
	if f.blocked != nil {
		select {
		case <-ctx.Done():
		case <-f.blocked:
		}
	}
	if f.emptyRecap {
		return platformai.Recap{Done: []string{}, Next: []string{}, Blockers: []string{}}, nil
	}
	return platformai.Recap{Done: []string{"ok"}}, nil
}
func (f *recapFixture) LoadSessionRecapInput(_ context.Context, _ string, seqs []uint64) (*contracts.SessionRecapInput, error) {
	in := &contracts.SessionRecapInput{Previous: f.saved, Generation: f.generation}
	for _, seq := range seqs {
		in.Turns = append(in.Turns, contracts.RecapTurn{User: fmt.Sprint(seq), Assistant: "visible"})
	}
	return in, nil
}
func (f *recapFixture) SaveSessionRecap(_ context.Context, _ string, generation uint64, r *corev1.SessionRecap) (bool, error) {
	if generation != f.generation || r.ThroughSeq != f.latest {
		return false, nil
	}
	f.saved = r
	return true, nil
}
func (f *recapFixture) ClearSessionRecap(context.Context, string) error {
	f.saved = nil
	f.generation++
	return nil
}
func (f *recapFixture) GetSnapshotDataWindow(ctx context.Context, id string, m, e uint32) (*contracts.SessionSnapshotData, error) {
	snap, err := f.memStore.GetSnapshotDataWindow(ctx, id, m, e)
	if snap != nil {
		snap.Recap = f.saved
	}
	return snap, err
}
func (f *recapFixture) enqueue(seq uint64) {
	f.latest = seq
	f.scheduler.enqueue("main", fmt.Sprint(seq), seq)
	synctest.Wait()
}
func recapAdvance(d time.Duration) { time.Sleep(d); synctest.Wait() }

func TestSessionRecapQuietAndSingleFlight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newRecapFixture(t)
		defer f.cancel()
		f.enqueue(1)
		if got := f.scheduler.Status("main", false).GetState(); got != corev1.SessionRecapState_SESSION_RECAP_STATE_SCHEDULED {
			t.Fatalf("expected SCHEDULED after enqueue, got %v", got)
		}
		recapAdvance(recapQuiet - time.Second)
		f.scheduler.pause("main")
		if got := f.scheduler.Status("main", false).GetState(); got != corev1.SessionRecapState_SESSION_RECAP_STATE_IDLE {
			t.Fatalf("expected IDLE after pause, got %v", got)
		}
		recapAdvance(time.Minute)
		f.enqueue(2)
		recapAdvance(recapQuiet - time.Second)
		f.enqueue(3)
		recapAdvance(recapQuiet - time.Second)
		f.scheduler.mu.Lock()
		premature := len(f.calls) != 0
		f.blocked = make(chan struct{})
		f.scheduler.mu.Unlock()
		if premature {
			t.Fatal("ran while active or before quiet period")
		}
		recapAdvance(time.Second)
		if len(f.calls) != 1 || len(f.calls[0]) != 3 {
			t.Fatalf("first call: %+v", f.calls)
		}
		if got := f.scheduler.Status("main", false).GetState(); got != corev1.SessionRecapState_SESSION_RECAP_STATE_GENERATING {
			t.Fatalf("expected GENERATING while blocked, got %v", got)
		}
		f.enqueue(4)
		f.enqueue(5)
		close(f.blocked)
		synctest.Wait()
		f.scheduler.mu.Lock()
		stale := f.saved != nil || len(f.calls) != 1
		f.scheduler.mu.Unlock()
		if stale {
			t.Fatal("stale write or concurrent call")
		}
		recapAdvance(recapQuiet)
		if len(f.calls) != 2 || f.saved.GetThroughSeq() != 5 || f.notices == 0 {
			t.Fatalf("expected only latest pending turn: calls=%d saved=%v notices=%d", len(f.calls), f.saved, f.notices)
		}
		if got := f.scheduler.Status("main", true).GetState(); got != corev1.SessionRecapState_SESSION_RECAP_STATE_READY {
			t.Fatalf("expected READY after save, got %v", got)
		}
		for i := uint64(6); i < 13; i++ {
			f.enqueue(i)
		}
		recapAdvance(recapQuiet)
		if len(f.calls) != 3 || len(f.calls[2]) != 6 || f.calls[2][0].User != "7" || !f.saved.Partial {
			t.Fatal("six-turn cap not applied")
		}
	})
}

func TestSessionRecapLateResults(t *testing.T) {
	for _, mode := range []string{"disabled", "timeout", "clear", "shutdown"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newRecapFixture(t)
				defer f.cancel()
				f.enqueue(1)
				recapAdvance(recapQuiet)
				f.blocked = make(chan struct{})
				f.enqueue(2)
				recapAdvance(recapQuiet)
				switch mode {
				case "disabled":
					f.disabled = true
				case "timeout":
					recapAdvance(recapGenerateTimeout)
				case "clear":
					_ = f.ClearSessionRecap(t.Context(), "main")
					f.scheduler.markCleared("main")
				case "shutdown":
					f.cancel()
				}
				close(f.blocked)
				synctest.Wait()
				recapAdvance(time.Minute)
				want := uint64(1)
				if mode == "clear" {
					want = 0
				}
				if len(f.calls) != 2 || f.saved.GetThroughSeq() != want {
					t.Fatalf("late response written or retried: calls=%d saved=%v", len(f.calls), f.saved)
				}
				if mode == "timeout" {
					st := f.scheduler.Status("main", true)
					if st.GetState() != corev1.SessionRecapState_SESSION_RECAP_STATE_FAILED || st.GetErrorCode() != "timeout" {
						t.Fatalf("expected FAILED(timeout) while preserving old recap, got %+v", st)
					}
				}
				if mode == "clear" {
					if st := f.scheduler.Status("main", false); st.GetState() != corev1.SessionRecapState_SESSION_RECAP_STATE_IDLE {
						t.Fatalf("expected IDLE after clear, got %+v", st)
					}
				}
			})
		})
	}
}

func TestSessionRecapActorAndRPC(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newRecapFixture(t)
		defer f.cancel()
		a := &SessionActor{store: f, recaps: f.scheduler, sessionID: "main", ring: newFrameRing(32), session: contracts.SessionRecord{SessionID: "main", HarnessKind: corev1.HarnessKind_HARNESS_KIND_BAMBOO}}
		settle := func(text string, status corev1.TurnStatus) {
			a.session.ActiveTurnID = "turn"
			a.setActiveTurnID("turn")
			a.acc.reset("turn")
			a.acc.text.WriteString(text)
			a.handleHarnessEvent(contracts.CanonicalEvent{Kind: contracts.CanonicalEventTurnSettled, TurnID: "turn", TurnStatus: status})
			f.scheduler.mu.Lock()
			f.latest = a.session.LatestSeq
			f.scheduler.mu.Unlock()
			recapAdvance(recapQuiet)
		}
		done := corev1.TurnStatus_TURN_STATUS_COMPLETED
		settle("failed", corev1.TurnStatus_TURN_STATUS_FAILED)
		settle("cancelled", corev1.TurnStatus_TURN_STATUS_ABORTED)
		settle("  ", done)
		a.session.ParentSessionID = "parent"
		settle("child", done)
		a.session.ParentSessionID = ""
		a.session.SubSessionDepth = 1
		settle("nested", done)
		a.session.SubSessionDepth = 0
		a.sessionID = "not-persisted"
		settle("missing", done)
		a.sessionID = "main"
		if len(f.calls) != 0 {
			t.Fatal("ineligible turn triggered recap")
		}
		// design/0067：外部主会话（非 Bamboo）同样触发自动回顾。
		a.session.HarnessKind = corev1.HarnessKind_HARNESS_KIND_ACP
		settle("external visible", done)
		if len(f.calls) != 1 || f.saved.GetThroughTurnId() != "turn" {
			t.Fatalf("non-bamboo top-level session did not generate recap: calls=%d saved=%v", len(f.calls), f.saved)
		}
		a.session.HarnessKind = corev1.HarnessKind_HARNESS_KIND_BAMBOO
		settle("visible", done)
		if len(f.calls) != 2 || f.saved.GetThroughTurnId() != "turn" {
			t.Fatal("settlement without active subscribers did not generate")
		}
		bus := NewNoticeBus("recap", time.Minute)
		defer bus.Close()
		server := NewSessionServer(&DaemonCorePool{store: f, noticeBus: bus, recaps: f.scheduler})
		snap, err := server.GetSessionSnapshot(t.Context(), &corev1.GetSessionSnapshotRequest{SessionId: "main"})
		if err != nil || snap.GetRecap().GetThroughSeq() != f.latest || snap.GetRecapStatus().GetState() != corev1.SessionRecapState_SESSION_RECAP_STATE_READY {
			t.Fatalf("cold snapshot: %v %v", snap, err)
		}
		if _, err = server.ClearSessionRecap(t.Context(), nil); status.Code(err) != codes.InvalidArgument {
			t.Fatal(err)
		}
		if _, err = server.ClearSessionRecap(t.Context(), &corev1.ClearSessionRecapRequest{SessionId: "main"}); err != nil || f.saved != nil {
			t.Fatalf("clear: %v", err)
		}
		snapAfterClear, err := server.GetSessionSnapshot(t.Context(), &corev1.GetSessionSnapshotRequest{SessionId: "main"})
		if err != nil || snapAfterClear.GetRecap() != nil || snapAfterClear.GetRecapStatus().GetState() != corev1.SessionRecapState_SESSION_RECAP_STATE_IDLE {
			t.Fatalf("snapshot after clear: %v %v", snapAfterClear, err)
		}
		if len(bus.history) != 1 || bus.history[0].GetSessionChanged().GetAction() != "recap_updated" || bus.history[0].GetSessionChanged().GetSessionId() != "main" {
			t.Fatal("missing clear notification")
		}
		recapAdvance(time.Minute)
		if len(f.calls) != 2 {
			t.Fatal("snapshot or clear replayed generation")
		}
	})
}

func TestSessionRecapDisabledAndInvalidated(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newRecapFixture(t)
		defer f.cancel()
		f.disabled = true
		f.enqueue(1)
		recapAdvance(recapQuiet)
		f.disabled = false
		f.enqueue(2)
		f.scheduler.cancelPending("main", true)
		recapAdvance(recapQuiet)
		f.enqueue(3)
		recapAdvance(recapQuiet)
		if len(f.calls) != 1 || len(f.calls[0]) != 1 || f.calls[0][0].User != "3" {
			t.Fatal("disabled or rolled-back turn included")
		}
	})
}

func TestSessionRecapCharacterBudget(t *testing.T) {
	_, clean, _ := recapMaterial(&contracts.SessionRecapInput{Turns: []contracts.RecapTurn{{User: "【本轮上下文变更：用户挂载了 private】\n\nquestion", Assistant: "answer"}}})
	if clean[0].User != "question" {
		t.Fatal("system-injected context leaked")
	}
	previous, turns, partial := recapMaterial(&contracts.SessionRecapInput{Previous: &corev1.SessionRecap{Done: []string{"前一版"}}, Turns: []contracts.RecapTurn{{User: "old", Assistant: "old"}, {User: strings.Repeat("問", 9000), Assistant: strings.Repeat("答", 9000)}}})
	if previous == nil || !partial || len(turns) != 1 || turns[0].Assistant == "" || utf8.RuneCountInString(turns[0].User+turns[0].Assistant) != 7997 {
		t.Fatal("invalid character budget")
	}
}

func TestPostTurnBundleMaterial_RecentTurnsBudgetAndHeadTail(t *testing.T) {
	// 1. 常规增量仅有 1 轮但 RecentTurns 有 3 轮时，开启 NextActions 必须补齐最近 3 轮完整对话。
	prevDone, turns, _ := postTurnBundleMaterial(&contracts.SessionRecapInput{
		Previous: &corev1.SessionRecap{Done: []string{"已完成接口初稿"}},
		Turns:    []contracts.RecapTurn{{User: "好，继续", Assistant: "改完了，请确认是否运行测试。"}},
		RecentTurns: []contracts.RecapTurn{
			{User: "排查下一步推荐上下文脱节", Assistant: "发现自动路径只送了最后 1 轮"},
			{User: "先把查询窗口改成最近 3 轮", Assistant: "已完成 SQLite 查询窗口调整"},
			{User: "好，继续", Assistant: "改完了，请确认是否运行测试。"},
		},
	}, platformai.PostTurnMask{Recap: true, NextActions: true})
	if len(prevDone) != 1 || len(turns) != 3 || turns[0].User != "排查下一步推荐上下文脱节" || turns[2].User != "好，继续" {
		t.Fatalf("expected 3 recent turns with previous_done, got prev=%v turns=%+v", prevDone, turns)
	}

	// 2. 仅开启 NextActions 时忽略 previous_done 并严格限制在最近 3 轮（不带第 1–3 轮旧历史）。
	prevOnlyNext, turnsOnlyNext, _ := postTurnBundleMaterial(&contracts.SessionRecapInput{
		Previous: &corev1.SessionRecap{Done: []string{"旧进展"}},
		Turns: []contracts.RecapTurn{
			{User: "t1", Assistant: "a1"},
			{User: "t2", Assistant: "a2"},
			{User: "t3", Assistant: "a3"},
			{User: "t4", Assistant: "a4"},
			{User: "t5", Assistant: "a5"},
		},
	}, platformai.PostTurnMask{NextActions: true})
	if len(prevOnlyNext) != 0 || len(turnsOnlyNext) != 3 || turnsOnlyNext[0].User != "t3" || turnsOnlyNext[2].User != "t5" {
		t.Fatalf("next-only must keep only recent 3 turns without previous_done, got prev=%v turns=%+v", prevOnlyNext, turnsOnlyNext)
	}

	// 3. 最近 3 轮超 8000 字符时绝不一刀切丢弃前 1–2 轮，且长助手回复必须保留末尾结论（tail）而非只留开头。
	longLatest := "开头背景：" + strings.Repeat("中间分析内容", 1200) + "【最终结论：请运行回归测试并决定是否合并分支】"
	_, fitted, partial := postTurnBundleMaterial(&contracts.SessionRecapInput{
		Turns: []contracts.RecapTurn{
			{User: "第1轮问题", Assistant: strings.Repeat("甲", 2500)},
			{User: "第2轮追问", Assistant: strings.Repeat("乙", 2500)},
			{User: "第3轮指令", Assistant: longLatest},
		},
	}, platformai.PostTurnMask{NextActions: true})
	if !partial || len(fitted) != 3 {
		t.Fatalf("expected all 3 recent turns preserved under budget with partial=true, got partial=%v len=%d", partial, len(fitted))
	}
	total := 0
	for _, turn := range fitted {
		total += utf8.RuneCountInString(turn.User) + utf8.RuneCountInString(turn.Assistant)
	}
	if total > postTurnMaterialMaxRunes {
		t.Fatalf("total runes %d exceeded budget %d", total, postTurnMaterialMaxRunes)
	}
	if !strings.Contains(fitted[2].Assistant, "【最终结论：请运行回归测试并决定是否合并分支】") {
		t.Fatalf("expected latest assistant tail conclusion preserved, got %q", fitted[2].Assistant)
	}
}

func TestSessionRecapAutoEmptySkipsWithoutErrorBanner(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newRecapFixture(t)
		defer f.cancel()
		var skippedCode string
		f.scheduler.recordSkip = func(_, code, _ string) {
			skippedCode = code
		}
		f.emptyRecap = true
		f.enqueue(1)
		recapAdvance(recapQuiet)
		if skippedCode != "empty_recap" {
			t.Fatalf("expected empty_recap skip record, got %q", skippedCode)
		}
		st := f.scheduler.Status("main", false)
		if st.GetState() != corev1.SessionRecapState_SESSION_RECAP_STATE_IDLE {
			t.Fatalf("expected auto empty recap to restore IDLE instead of FAILED, got %+v", st)
		}
	})
}
