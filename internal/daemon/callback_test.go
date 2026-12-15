package daemon

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"google.golang.org/grpc/metadata"
)

type callbackTestHarness struct {
	events chan contracts.CanonicalEvent
}

func (h *callbackTestHarness) Kind() corev1.HarnessKind             { return corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE }
func (h *callbackTestHarness) Capabilities() *corev1.HarnessCapabilities { return &corev1.HarnessCapabilities{} }
func (h *callbackTestHarness) ExternalSessionID() string            { return "" }
func (h *callbackTestHarness) StartTurn(_ context.Context, in contracts.TurnInput) (contracts.TurnHandle, error) {
	return contracts.TurnHandle{TurnID: in.TurnID}, nil
}
func (h *callbackTestHarness) Steer(context.Context, string) error                             { return contracts.ErrUnsupported }
func (h *callbackTestHarness) FollowUp(context.Context, string) error                          { return contracts.ErrUnsupported }
func (h *callbackTestHarness) Interrupt(context.Context, string, string) error                 { return nil }
func (h *callbackTestHarness) ResolveApproval(context.Context, string, contracts.ApprovalDecision) error {
	return nil
}
func (h *callbackTestHarness) Events() <-chan contracts.CanonicalEvent { return h.events }
func (h *callbackTestHarness) Close(context.Context) error             { return nil }

type fakeCallbackStream struct {
	ctx    context.Context
	frames chan *corev1.CallbackFrame
}

func newFakeCallbackStream(ctx context.Context, capSize int) *fakeCallbackStream {
	return &fakeCallbackStream{
		ctx:    ctx,
		frames: make(chan *corev1.CallbackFrame, capSize),
	}
}

func (s *fakeCallbackStream) SetHeader(metadata.MD) error  { return nil }
func (s *fakeCallbackStream) SendHeader(metadata.MD) error { return nil }
func (s *fakeCallbackStream) SetTrailer(metadata.MD)       {}
func (s *fakeCallbackStream) Context() context.Context     { return s.ctx }
func (s *fakeCallbackStream) SendMsg(any) error            { return nil }
func (s *fakeCallbackStream) RecvMsg(any) error            { return nil }
func (s *fakeCallbackStream) Send(f *corev1.CallbackFrame) error {
	select {
	case s.frames <- f:
		return nil
	case <-s.ctx.Done():
		return s.ctx.Err()
	}
}

func TestCallbackBusFilteringAndHeartbeat(t *testing.T) {
	bus := NewCallbackBus("epoch-cb-1", 50*time.Millisecond)
	defer bus.Close()

	ctxAll, cancelAll := context.WithCancel(context.Background())
	defer cancelAll()
	stAll := newFakeCallbackStream(ctxAll, 16)
	go func() { _ = bus.SubscribeCallbacks(&corev1.SubscribeCallbacksRequest{}, stAll) }()

	ctxSess, cancelSess := context.WithCancel(context.Background())
	defer cancelSess()
	stSess := newFakeCallbackStream(ctxSess, 16)
	go func() {
		_ = bus.SubscribeCallbacks(&corev1.SubscribeCallbacksRequest{
			SessionId: "sess-a",
			Topics:    []corev1.CallbackTopic{corev1.CallbackTopic_CALLBACK_TOPIC_TOOL_EDIT_PROGRESS},
		}, stSess)
	}()

	// 首帧必须是心跳。
	select {
	case f := <-stAll.frames:
		if f.GetHeartbeat().GetDaemonEpoch() != "epoch-cb-1" {
			t.Fatalf("unexpected initial heartbeat: %+v", f)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for initial heartbeat on stAll")
	}
	select {
	case f := <-stSess.frames:
		if f.GetHeartbeat().GetDaemonEpoch() != "epoch-cb-1" {
			t.Fatalf("unexpected initial heartbeat on stSess: %+v", f)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for initial heartbeat on stSess")
	}

	// 向 sess-b 发布进度：stAll 应收到，stSess 应过滤掉。
	bus.PublishToolEditProgress("sess-b", "turn-b", 1000, &corev1.ToolEditProgressCallback{
		ToolCallId: "tc-b",
		ToolName:   "write_file",
		TargetPath: "b.go",
		AddedLines: 10,
	})
	// 向 sess-a 发布进度：两侧都应收到。
	bus.PublishToolEditProgress("sess-a", "turn-a", 1001, &corev1.ToolEditProgressCallback{
		ToolCallId: "tc-a",
		ToolName:   "edit_file",
		TargetPath: "a.go",
		AddedLines: 25,
	})

	waitTool := func(st *fakeCallbackStream, wantID string) *corev1.CallbackFrame {
		t.Helper()
		deadline := time.After(time.Second)
		for {
			select {
			case f := <-st.frames:
				if f.GetHeartbeat() != nil {
					continue
				}
				if f.GetToolEditProgress().GetToolCallId() != wantID {
					t.Fatalf("got tool_call_id=%q, want %q", f.GetToolEditProgress().GetToolCallId(), wantID)
				}
				return f
			case <-deadline:
				t.Fatalf("timed out waiting for tool_call_id=%q", wantID)
			}
		}
	}

	waitTool(stAll, "tc-b")
	waitTool(stAll, "tc-a")
	gotA := waitTool(stSess, "tc-a")
	if gotA.GetSessionId() != "sess-a" || gotA.GetToolEditProgress().GetAddedLines() != 25 {
		t.Fatalf("unexpected filtered frame: %+v", gotA)
	}
}

func TestCallbackBusBackpressureDropsOldestWithoutDisconnecting(t *testing.T) {
	sub := &callbackSubscriber{
		id: 1,
		ch: make(chan *corev1.CallbackFrame, 2),
	}
	for i := 1; i <= 5; i++ {
		sub.enqueueDropOldest(&corev1.CallbackFrame{
			CallbackId: uint64(i),
			Payload: &corev1.CallbackFrame_ToolEditProgress{
				ToolEditProgress: &corev1.ToolEditProgressCallback{
					ToolCallId: fmt.Sprintf("tc-%d", i),
				},
			},
		})
	}
	f1 := <-sub.ch
	f2 := <-sub.ch
	if f1.GetCallbackId() != 4 || f2.GetCallbackId() != 5 {
		t.Fatalf("expected newest retained frames [4, 5], got [%d, %d]", f1.GetCallbackId(), f2.GetCallbackId())
	}
}

func TestSessionActorToolEditProgressZeroSQLiteAndDurationCalibration(t *testing.T) {
	store, err := storage.Open(filepath.Join(t.TempDir(), "callback.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = store.Close() }()
	cbBus := NewCallbackBus("epoch-actor-cb", time.Hour)
	defer cbBus.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cbStream := newFakeCallbackStream(ctx, 16)
	go func() {
		_ = cbBus.SubscribeCallbacks(&corev1.SubscribeCallbacksRequest{SessionId: "sess-cb"}, cbStream)
	}()
	// 消费首帧心跳。
	select {
	case <-cbStream.frames:
	case <-time.After(time.Second):
		t.Fatal("missing initial callback heartbeat")
	}

	h := &callbackTestHarness{events: make(chan contracts.CanonicalEvent, 16)}
	rec := &contracts.SessionRecord{
		SessionID:     "sess-cb",
		Title:         "Callback Test",
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
		CreatedUnixMs: 1000,
		UpdatedUnixMs: 1000,
	}
	if err := store.CreateSession(context.Background(), rec); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	actor := NewSessionActor(SessionActorConfig{
		Session:     rec,
		Harness:     h,
		Store:       store,
		CallbackBus: cbBus,
	})
	defer func() { _ = actor.Close(context.Background()) }()

	// 先启动一个回合。
	if _, err := actor.SendCommand(context.Background(), &corev1.SendSessionCommandRequest{
		SessionId:   "sess-cb",
		ClientCmdId: "cmd-1",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "write a long file"},
		},
	}, ClientIdentity{Kind: "desktop", ID: "test-client"}); err != nil {
		t.Fatalf("SubmitTurn: %v", err)
	}
	turnID := actor.ActiveTurnID()

	// 发射工具开始（t = 2000ms）。
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventToolCallStarted,
		TurnID:          turnID,
		ToolCallID:      "tc-long",
		ToolName:        "write_file",
		InputJSON:       `{"path":"app.ts"}`,
		TimestampUnixMs: 2000,
	}
	// 发射瞬时编辑进度（t = 3500ms），验证经 CallbackBus 收到且不写入 SQLite events。
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventToolEditProgress,
		TurnID:          turnID,
		ToolCallID:      "tc-long",
		ToolName:        "write_file",
		TimestampUnixMs: 3500,
		ToolEditProgress: &contracts.ToolEditProgressSnapshot{
			TargetPath:     "app.ts",
			AddedLines:     42,
			StreamedBytes:  1280,
			ElapsedMs:      1500,
			PreviewSnippet: "export const ok = true;\n",
		},
	}

	select {
	case f := <-cbStream.frames:
		cb := f.GetToolEditProgress()
		if cb == nil || cb.GetToolCallId() != "tc-long" || cb.GetAddedLines() != 42 || cb.GetTargetPath() != "app.ts" {
			t.Fatalf("unexpected callback frame: %+v", f)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for tool_edit_progress callback frame")
	}

	// 模拟驱动只汇报 43ms 磁盘写入耗时，而实际在 t=6500ms 完成 -> Actor 应校准为 4500ms。
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventToolCallCompleted,
		TurnID:          turnID,
		ToolCallID:      "tc-long",
		ToolName:        "write_file",
		Output:          "ok",
		DurationMs:      43,
		TimestampUnixMs: 6500,
	}

	// 等待落盘完成并检查事件表：严禁出现 tool_edit_progress，且 tool_call_completed 的 duration_ms 应校准为 4500。
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		evs, err := store.ListEventsAfter(context.Background(), "sess-cb", 0, 50)
		if err != nil {
			t.Fatalf("ListEventsAfter: %v", err)
		}
		var completed *corev1.ToolCallCompletedEvent
		for _, e := range evs {
			if e.EventType == "tool_edit_progress" {
				t.Fatalf("tool_edit_progress must NEVER be persisted to SQLite")
			}
			if e.Frame != nil && e.Frame.GetToolCallCompleted() != nil {
				completed = e.Frame.GetToolCallCompleted()
			}
		}
		if completed != nil {
			if completed.GetDurationMs() != 4500 {
				t.Fatalf("expected calibrated duration_ms=4500, got %d", completed.GetDurationMs())
			}
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("timed out waiting for tool_call_completed in SQLite")
}

func TestCallbackBusWorkspaceDiffFilteringAndSubscriberCheck(t *testing.T) {
	bus := NewCallbackBus("epoch-diff-1", time.Hour)
	defer bus.Close()

	if bus.HasWorkspaceDiffSubscribers("/repo/a") {
		t.Fatal("expected false when no subscriber connected")
	}

	ctxSess, cancelSess := context.WithCancel(context.Background())
	defer cancelSess()
	stSessOnly := newFakeCallbackStream(ctxSess, 8)
	go func() {
		_ = bus.SubscribeCallbacks(&corev1.SubscribeCallbacksRequest{SessionId: "sess-1"}, stSessOnly)
	}()
	<-stSessOnly.frames // 首帧心跳

	// 仅过滤单会话且未显式订阅工作区 Diff 主题时，不视为工作区 Diff 活跃订阅者。
	if bus.HasWorkspaceDiffSubscribers("/repo/a") {
		t.Fatal("session-only subscriber without workspace topic should not match workspace diff")
	}

	ctxRepoA, cancelRepoA := context.WithCancel(context.Background())
	defer cancelRepoA()
	stRepoA := newFakeCallbackStream(ctxRepoA, 8)
	go func() {
		_ = bus.SubscribeCallbacks(&corev1.SubscribeCallbacksRequest{
			Topics:         []corev1.CallbackTopic{corev1.CallbackTopic_CALLBACK_TOPIC_WORKSPACE_DIFF_CHANGED},
			WorkspaceRoots: []string{"/repo/a/"},
		}, stRepoA)
	}()
	<-stRepoA.frames // 首帧心跳

	if !bus.HasWorkspaceDiffSubscribers("/repo/a") {
		t.Fatal("expected HasWorkspaceDiffSubscribers(/repo/a) = true")
	}
	if bus.HasWorkspaceDiffSubscribers("/repo/b") {
		t.Fatal("expected HasWorkspaceDiffSubscribers(/repo/b) = false")
	}

	bus.PublishWorkspaceDiffChanged("/repo/b", 1000, &corev1.WorkspaceDiffChangedCallback{
		WorkspaceRoot: "/repo/b",
		Revision:      1,
		ChangedPaths:  []string{"b.go"},
	})
	bus.PublishWorkspaceDiffChanged("/repo/a", 1001, &corev1.WorkspaceDiffChangedCallback{
		WorkspaceRoot: "/repo/a",
		Revision:      2,
		ChangedPaths:  []string{"a.go"},
	})

	select {
	case f := <-stRepoA.frames:
		cb := f.GetWorkspaceDiffChanged()
		if cb == nil || cb.GetWorkspaceRoot() != "/repo/a" || cb.GetRevision() != 2 {
			t.Fatalf("unexpected workspace diff frame: %+v", f)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for workspace_diff_changed frame")
	}

	select {
	case unexpected := <-stSessOnly.frames:
		t.Fatalf("session-only stream should not receive workspace diff frame, got %+v", unexpected)
	case <-time.After(60 * time.Millisecond):
	}
}
