package daemon

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/background"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/status"
)

type quickShellMockHarness struct {
	mu      sync.Mutex
	prompts []string
	events  chan contracts.CanonicalEvent
	hold    bool
	holdCh  chan struct{}
}

func newQuickShellMockHarness() *quickShellMockHarness {
	return &quickShellMockHarness{events: make(chan contracts.CanonicalEvent, 64)}
}

func (h *quickShellMockHarness) Kind() corev1.HarnessKind { return corev1.HarnessKind_HARNESS_KIND_BAMBOO }
func (h *quickShellMockHarness) Capabilities() *corev1.HarnessCapabilities {
	return &corev1.HarnessCapabilities{SupportsStreaming: true}
}
func (h *quickShellMockHarness) ExternalSessionID() string { return "ext_qs" }
func (h *quickShellMockHarness) StartTurn(_ context.Context, input contracts.TurnInput) (contracts.TurnHandle, error) {
	h.mu.Lock()
	h.prompts = append(h.prompts, input.Prompt)
	hold, holdCh := h.hold, h.holdCh
	h.mu.Unlock()
	go func() {
		if hold && holdCh != nil {
			<-holdCh
		}
		h.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTextDelta, TurnID: input.TurnID, TextDelta: "ack", TimestampUnixMs: time.Now().UnixMilli()}
		h.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTurnSettled, TurnID: input.TurnID, TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED, TimestampUnixMs: time.Now().UnixMilli()}
	}()
	return contracts.TurnHandle{TurnID: input.TurnID, ExternalSessionID: "ext_qs"}, nil
}
func (h *quickShellMockHarness) Steer(context.Context, string) error                       { return contracts.ErrUnsupported }
func (h *quickShellMockHarness) FollowUp(context.Context, string) error                    { return contracts.ErrUnsupported }
func (h *quickShellMockHarness) Interrupt(context.Context, string, string) error           { return nil }
func (h *quickShellMockHarness) ResolveApproval(context.Context, string, contracts.ApprovalDecision) error { return nil }
func (h *quickShellMockHarness) Events() <-chan contracts.CanonicalEvent                   { return h.events }
func (h *quickShellMockHarness) Close(context.Context) error                               { return nil }
func (h *quickShellMockHarness) snapshotPrompts() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), h.prompts...)
}

type quickShellMockProvider struct {
	mu      sync.Mutex
	harness *quickShellMockHarness
}

func (p *quickShellMockProvider) ListHarnesses(context.Context, bool) ([]*corev1.HarnessInfo, error) { return nil, nil }
func (p *quickShellMockProvider) OpenSession(context.Context, contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.harness == nil {
		p.harness = newQuickShellMockHarness()
	}
	return p.harness, nil
}

func quickShellErrorReason(err error) string {
	st, ok := status.FromError(err)
	if !ok {
		return ""
	}
	for _, d := range st.Details() {
		if info, ok := d.(*errdetails.ErrorInfo); ok {
			return info.GetReason()
		}
	}
	return ""
}

func waitQuickShellCond(t *testing.T, timeout time.Duration, cond func() bool, desc string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for: %s", desc)
}

func setupQuickShellEnv(t *testing.T) (*storage.SQLiteStore, *background.BackgroundManager, *DaemonCorePool, *quickShellMockHarness, string) {
	t.Helper()
	tmpDir := t.TempDir()
	workDir := filepath.Join(tmpDir, "work")
	if err := os.MkdirAll(workDir, 0o700); err != nil {
		t.Fatalf("mkdir workDir: %v", err)
	}
	store, err := storage.Open(filepath.Join(tmpDir, "verdor.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	logStore, err := background.NewTaskLogStore(background.TaskLogStoreOptions{BaseDir: filepath.Join(tmpDir, "logs")})
	if err != nil {
		t.Fatalf("NewTaskLogStore: %v", err)
	}
	bgMgr := background.NewBackgroundManager(background.ManagerConfig{DaemonEpoch: "epoch_qs_test"})
	bgMgr.SetRuntimeDeps(background.RuntimeDeps{Repo: store, LogStore: logStore})
	t.Cleanup(func() { _ = bgMgr.KillAll() })

	hSess := newQuickShellMockHarness()
	pool := NewDaemonCorePool(CorePoolConfig{
		Store:      store,
		Background: bgMgr,
		Harnesses:  &quickShellMockProvider{harness: hSess},
	})
	bgMgr.SetQuickShellScopeResolver(pool)
	t.Cleanup(func() { _ = pool.Close(context.Background()) })
	return store, bgMgr, pool, hSess, workDir
}

func TestQuickShellLocalOnlyAutoContinueZeroDuplicateAndRefExpansion(t *testing.T) {
	if runtime.GOOS == "windows" {
		return
	}
	ctx := context.Background()
	store, _, pool, hSess, workDir := setupQuickShellEnv(t)

	cr, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		Title: "QS Session", WorkspaceRoot: workDir, HarnessKind: corev1.HarnessKind_HARNESS_KIND_BAMBOO,
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sid := cr.GetSession().GetSessionId()

	// 1. 仅本地运行：turn_id==""、不增 UndoCount、原位更新不动 messages.seq，且 client_cmd_id 幂等。
	runResp, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId: sid, ClientCmdId: "cmd_local_1",
		Command: &corev1.SendSessionCommandRequest_RunQuickShell{RunQuickShell: &corev1.RunQuickShellCommand{
			Command: "echo LOCAL_ONLY_OK", WorkingDir: workDir, ShellHint: "sh",
			Source: corev1.QuickShellSource_QUICK_SHELL_SOURCE_BANG_COMPOSER, AutoContinueAi: false,
		}},
	})
	if err != nil {
		t.Fatalf("RunQuickShell local: %v", err)
	}
	localTaskID := runResp.GetMessage()
	dupResp, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId: sid, ClientCmdId: "cmd_local_1",
		Command: &corev1.SendSessionCommandRequest_RunQuickShell{RunQuickShell: &corev1.RunQuickShellCommand{Command: "echo LOCAL_ONLY_OK", WorkingDir: workDir, ShellHint: "sh"}},
	})
	if err != nil || dupResp.GetStatus() != corev1.CommandAckStatus_COMMAND_ACK_STATUS_DUPLICATE {
		t.Fatalf("expected DUPLICATE ack, got resp=%+v err=%v", dupResp, err)
	}

	var origSeq uint64
	waitQuickShellCond(t, 5*time.Second, func() bool {
		page, _ := store.ListSessionMessages(ctx, sid, 0, 20)
		if page == nil || len(page.Messages) != 1 {
			return false
		}
		m := page.Messages[0]
		if origSeq == 0 {
			origSeq = m.Seq
		}
		qs := m.Blocks[0].GetQuickShell()
		if qs == nil || qs.GetStatus() != corev1.TaskStatus_TASK_STATUS_EXITED {
			return false
		}
		if m.Seq != origSeq || m.TurnID != "" || !strings.Contains(qs.GetOutputPreview(), "LOCAL_ONLY_OK") {
			t.Fatalf("unexpected local msg after exit: seq=%d/%d turn=%q preview=%q", m.Seq, origSeq, m.TurnID, qs.GetOutputPreview())
		}
		return true
	}, "local-only quick shell exit")
	if turns, _ := store.CountActiveTurns(ctx, sid); turns != 0 || len(hSess.snapshotPrompts()) != 0 {
		t.Fatalf("local-only run polluted turns=%d prompts=%v", turns, hSess.snapshotPrompts())
	}

	// 2. 自动续答：原地绑定 turn_id、零重复用户 Text 气泡，并校验后台元数据 0 迁移持久往返（P0-07）。
	autoResp, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId: sid, ClientCmdId: "cmd_auto_1",
		Command: &corev1.SendSessionCommandRequest_RunQuickShell{RunQuickShell: &corev1.RunQuickShellCommand{
			Command: "echo AUTO_CONT_42", WorkingDir: workDir, ShellHint: "sh",
			Source: corev1.QuickShellSource_QUICK_SHELL_SOURCE_BANG_COMPOSER, AutoContinueAi: true,
		}},
	})
	if err != nil {
		t.Fatalf("RunQuickShell auto: %v", err)
	}
	autoTaskID := autoResp.GetMessage()
	waitQuickShellCond(t, 5*time.Second, func() bool {
		if len(hSess.snapshotPrompts()) < 1 {
			return false
		}
		snap, sErr := store.GetSnapshotData(ctx, sid, 20)
		return sErr == nil && snap.Session.ActiveTurnID == ""
	}, "auto-continue turn settled")

	if ps := hSess.snapshotPrompts(); len(ps) != 1 || !strings.Contains(ps[0], "AUTO_CONT_42") {
		t.Fatalf("unexpected harness prompts: %v", ps)
	}
	if rec, _, err := store.GetBackgroundTask(ctx, autoTaskID); err != nil || rec.GetWorkingDir() == "" || rec.GetQuickShellSource() != corev1.QuickShellSource_QUICK_SHELL_SOURCE_BANG_COMPOSER {
		t.Fatalf("capabilities_json quick_shell round-trip failed: rec=%+v err=%v", rec, err)
	}

	page, _ := store.ListSessionMessages(ctx, sid, 0, 50)
	userCount := 0
	for _, m := range page.Messages {
		if m.Role == corev1.MessageRole_MESSAGE_ROLE_USER {
			userCount++
			for _, b := range m.Blocks {
				if b.GetText() != nil && strings.Contains(b.GetText().GetText(), "AUTO_CONT_42") {
					t.Fatal("P0-04 violation: duplicate TextContentBlock user bubble")
				}
			}
		}
	}
	if userCount != 2 {
		t.Fatalf("expected 2 user messages (local + auto in-place), got %d", userCount)
	}
	if turns, _ := store.CountActiveTurns(ctx, sid); turns != 1 {
		t.Fatalf("expected CountActiveTurns=1, got %d", turns)
	}

	// 3. 重复 Continue 拒单 + {{ref:shell:...}} 仅于 Harness Prompt 展开（同会话强校验）。
	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId: sid, ClientCmdId: "cmd_cont_dup",
		Command: &corev1.SendSessionCommandRequest_ContinueQuickShell{ContinueQuickShell: &corev1.ContinueQuickShellCommand{TaskId: autoTaskID}},
	}); quickShellErrorReason(err) != string(contracts.ReasonQuickShellAlreadyContinued) {
		t.Fatalf("expected QUICK_SHELL_ALREADY_CONTINUED, got %v", err)
	}

	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId: sid, ClientCmdId: "cmd_ref_1",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{SubmitTurn: &corev1.SubmitTurnCommand{
			Prompt: "explain {{ref:shell:" + localTaskID + "|local}} and {{ref:shell:bg_other|nope}}",
		}},
	}); err != nil {
		t.Fatalf("SubmitTurn with shell ref: %v", err)
	}
	waitQuickShellCond(t, 5*time.Second, func() bool { return len(hSess.snapshotPrompts()) >= 2 }, "ref turn started")
	if ps := hSess.snapshotPrompts(); !strings.Contains(ps[1], "LOCAL_ONLY_OK") || strings.Contains(ps[1], "Task ID: bg_other") {
		t.Fatalf("unexpected ref-expanded prompt: %q", ps[1])
	}
	page, _ = store.ListSessionMessages(ctx, sid, 0, 50)
	var storedRefText string
	for _, m := range page.Messages {
		if m.Role == corev1.MessageRole_MESSAGE_ROLE_USER && len(m.Blocks) > 0 && m.Blocks[0].GetText() != nil {
			storedRefText = m.Blocks[0].GetText().GetText()
		}
	}
	if !strings.Contains(storedRefText, "{{ref:shell:"+localTaskID) || strings.Contains(storedRefText, "[Referenced Quick Shell Outputs]") {
		t.Fatalf("stored user bubble mutated: %q", storedRefText)
	}
}

func TestQuickShellGuardsStopQueueDetachAndStartupReconcile(t *testing.T) {
	if runtime.GOOS == "windows" {
		return
	}
	ctx := context.Background()
	store, bgMgr, pool, hSess, workDir := setupQuickShellEnv(t)

	cr, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		Title: "Guards Session", WorkspaceRoot: workDir, HarnessKind: corev1.HarnessKind_HARNESS_KIND_BAMBOO,
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sid := cr.GetSession().GetSessionId()

	// 1. 运行中不带 detach_if_running 拒接续；用户强停（StoppedByUser）收敛 CANCELLED 绝不触发 AI。
	stopResp, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId: sid, ClientCmdId: "cmd_stop_1",
		Command: &corev1.SendSessionCommandRequest_RunQuickShell{RunQuickShell: &corev1.RunQuickShellCommand{
			Command: "sleep 30", WorkingDir: workDir, ShellHint: "sh", AutoContinueAi: true,
		}},
	})
	if err != nil {
		t.Fatalf("RunQuickShell sleep: %v", err)
	}
	sleepTaskID := stopResp.GetMessage()
	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId: sid, ClientCmdId: "cmd_cont_running",
		Command: &corev1.SendSessionCommandRequest_ContinueQuickShell{ContinueQuickShell: &corev1.ContinueQuickShellCommand{TaskId: sleepTaskID}},
	}); quickShellErrorReason(err) != string(contracts.ReasonQuickShellTaskStillRunning) {
		t.Fatalf("expected QUICK_SHELL_TASK_STILL_RUNNING, got %v", err)
	}

	if _, err := bgMgr.ControlBackground(ctx, &corev1.ControlBackgroundRequest{
		TaskId: sleepTaskID, Action: &corev1.ControlBackgroundRequest_KillTask{KillTask: &corev1.KillTaskAction{Force: true}},
	}); err != nil {
		t.Fatalf("KillTask: %v", err)
	}
	waitQuickShellCond(t, 4*time.Second, func() bool {
		_, _, blk := findQuickShellMessageInStore(ctx, store, sid, sleepTaskID)
		return blk != nil && blk.GetContinuationState() == corev1.QuickShellContinuationState_QUICK_SHELL_CONTINUATION_STATE_CANCELLED
	}, "user-stopped task converged to CANCELLED")
	if len(hSess.snapshotPrompts()) != 0 {
		t.Fatalf("user-stopped task must never trigger AI, got %v", hSess.snapshotPrompts())
	}

	// 2. 运行中 AI 回合并发续答 -> 持久队列仅存短摘要，出队动态展开；归档会话拒写。
	hSess.mu.Lock()
	hSess.hold = true
	hSess.holdCh = make(chan struct{})
	hSess.mu.Unlock()
	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId: sid, ClientCmdId: "cmd_busy_turn",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "busy"}},
	}); err != nil {
		t.Fatalf("start busy turn: %v", err)
	}
	qRun, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId: sid, ClientCmdId: "cmd_q_run",
		Command: &corev1.SendSessionCommandRequest_RunQuickShell{RunQuickShell: &corev1.RunQuickShellCommand{
			Command: "echo QUEUED_OUT_99", WorkingDir: workDir, ShellHint: "sh", AutoContinueAi: true,
		}},
	})
	if err != nil {
		t.Fatalf("RunQuickShell while busy: %v", err)
	}
	qTaskID := qRun.GetMessage()
	waitQuickShellCond(t, 4*time.Second, func() bool {
		deliveries, _ := store.ListDeliveries(ctx, sid)
		if len(deliveries) != 1 {
			return false
		}
		if deliveries[0].QuickShellTaskID != qTaskID || strings.Contains(deliveries[0].Text, "[Quick Shell Execution Result]") {
			t.Fatalf("bad queued delivery: %+v", deliveries[0])
		}
		return true
	}, "queued quick shell delivery persisted")

	close(hSess.holdCh)
	waitQuickShellCond(t, 5*time.Second, func() bool { return len(hSess.snapshotPrompts()) >= 2 }, "queued quick shell dequeued")
	if !strings.Contains(hSess.snapshotPrompts()[1], "QUEUED_OUT_99") {
		t.Fatalf("expected expanded QUEUED_OUT_99 on dequeue, got %q", hSess.snapshotPrompts()[1])
	}

	// 3. 归档门禁、启动期残留 PENDING_EXIT 收敛、RecapText 与 ContextComposition。
	_, _ = store.AppendEventTx(ctx, sid, nil, &contracts.StoredMessage{
		MessageID: "msg_dangling_qs", SessionID: sid, Role: corev1.MessageRole_MESSAGE_ROLE_USER,
		Blocks: []*corev1.ContentBlock{{Block: &corev1.ContentBlock_QuickShell{QuickShell: &corev1.QuickShellContentBlock{
			TaskId: "bg_dangling", Command: "go test ./...", Status: corev1.TaskStatus_TASK_STATUS_RUNNING,
			ContinuationState: corev1.QuickShellContinuationState_QUICK_SHELL_CONTINUATION_STATE_PENDING_EXIT,
			OutputPreview:     "PASS", UserNote: "review",
		}}}},
	}, nil)
	pool.reconcileStaleQuickShellBlocksOnStartup(ctx)
	if _, _, blk := findQuickShellMessageInStore(ctx, store, sid, "bg_dangling"); blk == nil ||
		blk.GetStatus() != corev1.TaskStatus_TASK_STATUS_UNKNOWN ||
		blk.GetContinuationState() != corev1.QuickShellContinuationState_QUICK_SHELL_CONTINUATION_STATE_CANCELLED {
		t.Fatalf("startup reconcile did not converge dangling block: %+v", blk)
	}

	if _, err := pool.ArchiveSession(ctx, &corev1.ArchiveSessionRequest{SessionId: sid, Force: true}); err != nil {
		t.Fatalf("ArchiveSession: %v", err)
	}
	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId: sid, ClientCmdId: "cmd_archived_qs",
		Command: &corev1.SendSessionCommandRequest_RunQuickShell{RunQuickShell: &corev1.RunQuickShellCommand{Command: "echo blocked", WorkingDir: workDir, ShellHint: "sh"}},
	}); quickShellErrorReason(err) != string(contracts.ReasonSessionArchivedReadOnly) {
		t.Fatalf("expected archived session rejected, got %v", err)
	}
	if _, err := pool.ResolveQuickShellScope(ctx, sid, workDir, workDir); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("expected ResolveQuickShellScope reject archived session, got %v", err)
	}

	msg, _, _ := findQuickShellMessageInStore(ctx, store, sid, "bg_dangling")
	if recap := contracts.RecapText(msg); !strings.Contains(recap, "$ go test ./...") || !strings.Contains(recap, "review") {
		t.Fatalf("unexpected RecapText: %q", recap)
	}
	tracker := NewContextCompositionTracker(ContextStaticBaseline{})
	tracker.RecordMessageCommitted(msg, nil)
	if snap := tracker.BuildSnapshot(0, 0, nil, nil); snap == nil || snap.AnchoredTotalTokens == 0 {
		t.Fatalf("expected ContextCompositionTracker tokens > 0, got %+v", snap)
	}
}
