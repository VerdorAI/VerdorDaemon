//go:build unix

package daemon

import (
	"context"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type subagentTestHarness struct {
	mu           sync.Mutex
	extID        string
	events       chan contracts.CanonicalEvent
	caps         *corev1.HarnessCapabilities
	opts         []*corev1.SessionConfigOption
	decisions    map[string]contracts.ApprovalDecision
	lifecycleLog *[]string
	closed       bool
}

func newSubagentTestHarness(extID string, caps *corev1.HarnessCapabilities, log *[]string) *subagentTestHarness {
	return &subagentTestHarness{
		extID: extID, events: make(chan contracts.CanonicalEvent, 64), caps: caps,
		decisions: make(map[string]contracts.ApprovalDecision), lifecycleLog: log,
		opts: []*corev1.SessionConfigOption{{
			Id: "mode", Name: "Mode", Category: "mode", Kind: "select", CurrentValue: "default",
			Choices: []*corev1.SessionConfigChoice{{Value: "default", Label: "Default"}, {Value: "yolo", Label: "YOLO"}},
		}},
	}
}

func (h *subagentTestHarness) Kind() corev1.HarnessKind                  { return corev1.HarnessKind_HARNESS_KIND_ACP }
func (h *subagentTestHarness) Capabilities() *corev1.HarnessCapabilities { return h.caps }
func (h *subagentTestHarness) ExternalSessionID() string                 { return h.extID }
func (h *subagentTestHarness) Events() <-chan contracts.CanonicalEvent   { return h.events }
func (h *subagentTestHarness) ConfigOptions() []*corev1.SessionConfigOption {
	return contracts.CloneSessionConfigOptions(h.opts)
}
func (h *subagentTestHarness) SetConfigOption(_ context.Context, id, _ string, _, isBool bool) ([]*corev1.SessionConfigOption, error) {
	if !isBool && contracts.IsPermissionModeOption(nil, id) {
		return nil, contracts.ErrModeSwitchRequiresRestart
	}
	return h.ConfigOptions(), nil
}
func (h *subagentTestHarness) StartTurn(_ context.Context, in contracts.TurnInput) (contracts.TurnHandle, error) {
	return contracts.TurnHandle{TurnID: in.TurnID, ExternalSessionID: h.extID}, nil
}
func (h *subagentTestHarness) Steer(_ context.Context, _ string) error {
	return contracts.ErrUnsupported
}
func (h *subagentTestHarness) FollowUp(_ context.Context, _ string) error {
	return contracts.ErrUnsupported
}
func (h *subagentTestHarness) Interrupt(_ context.Context, _, _ string) error { return nil }
func (h *subagentTestHarness) ResolveApproval(_ context.Context, id string, dec contracts.ApprovalDecision) error {
	h.mu.Lock()
	h.decisions[id] = dec
	h.mu.Unlock()
	return nil
}
func (h *subagentTestHarness) DeleteRemoteSession(_ context.Context) error {
	h.mu.Lock()
	if h.lifecycleLog != nil {
		*h.lifecycleLog = append(*h.lifecycleLog, "delete_remote")
	}
	h.mu.Unlock()
	return nil
}
func (h *subagentTestHarness) Close(_ context.Context) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil
	}
	h.closed = true
	if h.lifecycleLog != nil {
		*h.lifecycleLog = append(*h.lifecycleLog, "close")
	}
	close(h.events)
	return nil
}

type subagentHarnessProvider struct {
	mu       sync.Mutex
	openCnt  atomic.Int32
	sessions []*subagentTestHarness
	factory  func(opts contracts.OpenSessionOptions) *subagentTestHarness
}

func (p *subagentHarnessProvider) ListHarnesses(_ context.Context, _ bool) ([]*corev1.HarnessInfo, error) {
	return []*corev1.HarnessInfo{{Kind: corev1.HarnessKind_HARNESS_KIND_ACP, Id: "acp", Available: true}}, nil
}
func (p *subagentHarnessProvider) OpenSession(_ context.Context, opts contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
	p.openCnt.Add(1)
	s := p.factory(opts)
	p.mu.Lock()
	p.sessions = append(p.sessions, s)
	p.mu.Unlock()
	return s, nil
}

func waitDaemonFrame(t *testing.T, ch <-chan *corev1.SessionServerFrame, match func(*corev1.SessionServerFrame) bool, desc string) *corev1.SessionServerFrame {
	t.Helper()
	deadline := time.After(3 * time.Second)
	for {
		select {
		case f := <-ch:
			if f == nil {
				t.Fatalf("stream closed waiting for %s", desc)
			}
			if match(f) {
				return f
			}
		case <-deadline:
			t.Fatalf("timeout waiting for %s", desc)
		}
	}
}

func watchAndAttach(t *testing.T, ctx context.Context, pool *DaemonCorePool, sid string) (*fakeSessionStream, *corev1.WatchAttachedEvent) {
	t.Helper()
	st := newFakeSessionStream(ctx, false)
	go func() { _ = pool.WatchSession(&corev1.WatchSessionRequest{SessionId: sid}, st) }()
	return st, waitDaemonFrame(t, st.recvCh, func(f *corev1.SessionServerFrame) bool { return f.GetWatchAttached() != nil }, "watch_attached").GetWatchAttached()
}

// 7. 复合键 activeToolCalls 防误切 + 父正文零污染。
func TestSessionActor_SubagentToolCallIDCollision_DoesNotTriggerMidTurnCutover(t *testing.T) {
	prov := &subagentHarnessProvider{factory: func(opts contracts.OpenSessionOptions) *subagentTestHarness {
		ext := opts.ExternalSessionID
		if ext == "" {
			ext = "ext-collision-1"
		}
		return newSubagentTestHarness(ext, &corev1.HarnessCapabilities{SupportsStreaming: true, SupportsSessionResume: true, SupportsToolApproval: true}, nil)
	}}
	pool := NewDaemonCorePool(CorePoolConfig{Store: newMemStore(), Harnesses: prov, DaemonEpoch: "ep-col", HeartbeatInterval: 30 * time.Second})
	t.Cleanup(func() { _ = pool.Close(context.Background()) })

	ctx, cancel := context.WithCancel(withClient(context.Background(), "desktop", "desk-1"))
	defer cancel()
	created, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{WorkspaceRoot: t.TempDir(), HarnessKind: corev1.HarnessKind_HARNESS_KIND_ACP, Title: "Collision"})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sid := created.GetSession().GetSessionId()
	st, _ := watchAndAttach(t, ctx, pool, sid)
	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId: sid, ClientCmdId: "cmd-turn-1", Command: &corev1.SendSessionCommandRequest_SubmitTurn{SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "run"}},
	}); err != nil {
		t.Fatalf("SubmitTurn: %v", err)
	}

	h1 := prov.sessions[0]
	h1.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTextDelta, TextDelta: "parent clean text"}
	h1.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventToolCallStarted, ToolCallID: "call_1", ToolName: "parent_tool"}
	waitDaemonFrame(t, st.recvCh, func(f *corev1.SessionServerFrame) bool {
		return f.GetToolCallStarted() != nil && f.GetToolCallStarted().GetToolCallId() == "call_1" && f.GetToolCallStarted().GetSubagentId() == ""
	}, "parent call_1 started")

	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId: sid, ClientCmdId: "cmd-yolo", Command: &corev1.SendSessionCommandRequest_SetConfigOption{SetConfigOption: &corev1.SetSessionConfigOptionCommand{OptionId: "mode", Value: "yolo"}},
	}); err != nil {
		t.Fatalf("SetConfigOption: %v", err)
	}
	waitDaemonFrame(t, st.recvCh, func(f *corev1.SessionServerFrame) bool {
		return f.GetSystemNotice() != nil && f.GetSystemNotice().GetCode() == "permission_mode_pending"
	}, "permission_mode_pending")

	h1.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventToolCallStarted, ToolCallID: "call_1", ToolName: "sub_tool", SubagentID: "sub-1"}
	h1.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventThinkingDelta, ThinkingDelta: "sub secret thought", SubagentID: "sub-1"}
	h1.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTextDelta, TextDelta: "sub secret prose", SubagentID: "sub-1"}
	h1.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventToolCallCompleted, ToolCallID: "call_1", ToolName: "sub_tool", Output: "sub out", SubagentID: "sub-1"}
	waitDaemonFrame(t, st.recvCh, func(f *corev1.SessionServerFrame) bool {
		return f.GetToolCallCompleted() != nil && f.GetToolCallCompleted().GetSubagentId() == "sub-1"
	}, "subagent call_1 completed")
	if got := prov.openCnt.Load(); got != 1 {
		t.Fatalf("subagent completing colliding call_1 must NOT trigger cutover; openCnt=%d", got)
	}

	h1.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventToolCallCompleted, ToolCallID: "call_1", ToolName: "parent_tool", Output: "parent out"}
	waitDaemonFrame(t, st.recvCh, func(f *corev1.SessionServerFrame) bool {
		return f.GetUserTurnCommitted() != nil && f.GetUserTurnCommitted().GetPrompt() == contracts.DefaultModeSwitchResumePrompt
	}, "cutover continuation")
	if got := prov.openCnt.Load(); got != 2 {
		t.Fatalf("expected parent call_1 completion to trigger cutover (openCnt=2), got %d", got)
	}

	msgsResp, err := pool.ListSessionMessages(ctx, &corev1.ListSessionMessagesRequest{SessionId: sid})
	if err != nil {
		t.Fatalf("ListSessionMessages: %v", err)
	}
	var assistantJoined strings.Builder
	for _, m := range msgsResp.GetMessages() {
		if m.GetRole() != corev1.MessageRole_MESSAGE_ROLE_ASSISTANT {
			continue
		}
		for _, blk := range m.GetBlocks() {
			if tBlk := blk.GetText(); tBlk != nil {
				assistantJoined.WriteString(tBlk.GetText())
			}
			if thBlk := blk.GetThinking(); thBlk != nil && strings.Contains(thBlk.GetThinking(), "sub secret") {
				t.Fatalf("parent message polluted with subagent thinking: %+v", thBlk)
			}
			if tu := blk.GetToolUse(); tu != nil && tu.GetToolName() == "sub_tool" {
				t.Fatalf("parent message polluted with subagent tool_use: %+v", tu)
			}
			if tr := blk.GetToolResult(); tr != nil && strings.Contains(tr.GetOutput(), "sub out") {
				t.Fatalf("parent message polluted with subagent tool_result: %+v", tr)
			}
		}
	}
	if gotText := assistantJoined.String(); !strings.Contains(gotText, "parent clean text") || strings.Contains(gotText, "sub secret") {
		t.Fatalf("parent messages polluted or missing parent text: %q", gotText)
	}
}

// 8. SupportsApprovalRewrite=false 下单条 elicitation_form 放行改写 + ApprovalCanceled 自动收敛。
func TestSessionActor_ElicitationFormRewriteAllowedWhenHarnessRewriteDisabled(t *testing.T) {
	prov := &subagentHarnessProvider{factory: func(opts contracts.OpenSessionOptions) *subagentTestHarness {
		return newSubagentTestHarness("ext-rew-1", &corev1.HarnessCapabilities{SupportsStreaming: true, SupportsToolApproval: true, SupportsApprovalRewrite: false}, nil)
	}}
	pool := NewDaemonCorePool(CorePoolConfig{Store: newMemStore(), Harnesses: prov, DaemonEpoch: "ep-rew", HeartbeatInterval: 30 * time.Second})
	t.Cleanup(func() { _ = pool.Close(context.Background()) })

	ctx, cancel := context.WithCancel(withClient(context.Background(), "desktop", "desk-1"))
	defer cancel()
	created, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{WorkspaceRoot: t.TempDir(), HarnessKind: corev1.HarnessKind_HARNESS_KIND_ACP, Title: "Rewrite"})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sid := created.GetSession().GetSessionId()
	st, _ := watchAndAttach(t, ctx, pool, sid)
	h := prov.sessions[0]
	h.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventApprovalRequested, ApprovalID: "apr-form-1", ToolCallID: "tc-form", ToolName: "acp_elicitation_form", InteractionKind: "elicitation_form", SupportsRewrite: true}
	h.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventApprovalRequested, ApprovalID: "apr-bash-1", ToolCallID: "tc-bash", ToolName: "bash", SupportsRewrite: false}
	h.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventApprovalRequested, ApprovalID: "apr-url-1", ToolCallID: "tc-url", ToolName: "acp_elicitation_url", InteractionKind: "elicitation_url", ElicitationID: "el-1", ElicitationURL: "https://auth.example.com"}
	waitDaemonFrame(t, st.recvCh, func(f *corev1.SessionServerFrame) bool {
		return f.GetApprovalRequested() != nil && f.GetApprovalRequested().GetApproval().GetApprovalId() == "apr-url-1"
	}, "apr-url-1 requested")

	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId: sid, ClientCmdId: "cmd-res-form",
		Command: &corev1.SendSessionCommandRequest_ResolveApproval{ResolveApproval: &corev1.ResolveApprovalCommand{
			ApprovalId: "apr-form-1", Decision: corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW, UpdatedInputJson: `{"env":"prod"}`,
		}},
	}); err != nil {
		t.Fatalf("ResolveApproval(elicitation_form) failed: %v", err)
	}
	var formDec contracts.ApprovalDecision
	waitDeadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(waitDeadline) {
		h.mu.Lock()
		formDec = h.decisions["apr-form-1"]
		h.mu.Unlock()
		if formDec.UpdatedInputJSON == `{"env":"prod"}` {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if formDec.UpdatedInputJSON != `{"env":"prod"}` {
		t.Fatalf("expected UpdatedInputJSON forwarded, got %+v", formDec)
	}

	_, bashErr := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId: sid, ClientCmdId: "cmd-res-bash",
		Command: &corev1.SendSessionCommandRequest_ResolveApproval{ResolveApproval: &corev1.ResolveApprovalCommand{
			ApprovalId: "apr-bash-1", Decision: corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW, UpdatedInputJson: `{"env":"prod"}`,
		}},
	})
	if status.Code(bashErr) != codes.Unimplemented {
		t.Fatalf("expected Unimplemented for bash rewrite, got %v", bashErr)
	}

	h.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventApprovalCanceled, ApprovalID: "apr-url-1", ToolCallID: "tc-url", AutoAllowed: true, ApprovalReason: "elicitation_completed_by_agent"}
	resFrame := waitDaemonFrame(t, st.recvCh, func(f *corev1.SessionServerFrame) bool {
		return f.GetApprovalResolved() != nil && f.GetApprovalResolved().GetApprovalId() == "apr-url-1"
	}, "approval_resolved on canceled")
	if resFrame.GetApprovalResolved().GetDecision() != corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW ||
		resFrame.GetApprovalResolved().GetResolvedByClientId() != "acp_agent" {
		t.Fatalf("unexpected approval_resolved frame: %+v", resFrame.GetApprovalResolved())
	}
}

func TestHarnessSessionTitle(t *testing.T) {
	prefix := "🌱" + strings.Repeat("字", 34)
	for _, tc := range []struct {
		initial, want string
		source        contracts.SessionTitleSource
	}{
		{"New Chat", "引擎标题", 1},
		{prefix + "…", "引擎标题", 1},
		{"自定义名称", "自定义名称", 0},
	} {
		t.Run(tc.initial, func(t *testing.T) {
			store := newMemStore()
			prov := &subagentHarnessProvider{factory: func(contracts.OpenSessionOptions) *subagentTestHarness {
				return newSubagentTestHarness("ext-title", &corev1.HarnessCapabilities{SupportsStreaming: true}, nil)
			}}
			pool := NewDaemonCorePool(CorePoolConfig{Store: store, Harnesses: prov, DaemonEpoch: "ep-title"})
			defer pool.Close(context.Background())
			ctx := withClient(t.Context(), "desktop", "desk-1")
			created, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{WorkspaceRoot: t.TempDir(), HarnessKind: corev1.HarnessKind_HARNESS_KIND_ACP, Title: tc.initial})
			if err != nil {
				t.Fatal(err)
			}
			sid := created.GetSession().GetSessionId()
			st, _ := watchAndAttach(t, ctx, pool, sid)
			if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
				SessionId: sid, ClientCmdId: "title-turn", Command: &corev1.SendSessionCommandRequest_SubmitTurn{SubmitTurn: &corev1.SubmitTurnCommand{Prompt: prefix + "内容"}},
			}); err != nil {
				t.Fatal(err)
			}
			events := prov.sessions[0].events
			events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventSessionInfoUpdated, SessionTitle: "子代理", SubagentID: "sub"}
			events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventSessionInfoUpdated, SessionTitle: " 引擎标题 "}
			events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventSessionInfoUpdated, SessionTitle: "迟到的标题"}
			events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTextDelta, TextDelta: "sync"}
			waitDaemonFrame(t, st.recvCh, func(f *corev1.SessionServerFrame) bool { return f.GetTextDelta().GetDelta() == "sync" }, "sync")
			rec, err := store.GetSession(ctx, sid)
			if err != nil || rec.Title != tc.want || rec.TitleSource != tc.source || rec.UserRenamed {
				t.Fatalf("unexpected title: %+v, %v", rec, err)
			}
		})
	}
}

// 9. 冷快照水合、孤儿 running 收敛 unknown、user_renamed 保护与删除/取消免唤醒序。
func TestSessionSnapshot_ColdHydrationUserRenamedAndDeleteOrder(t *testing.T) {
	sqlStore, err := storage.Open(filepath.Join(t.TempDir(), "daemon.sqlite3"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = sqlStore.Close() })

	var (
		mu           sync.Mutex
		lifecycleLog []string
	)
	prov := &subagentHarnessProvider{
		factory: func(opts contracts.OpenSessionOptions) *subagentTestHarness {
			mu.Lock()
			defer mu.Unlock()
			return newSubagentTestHarness("ext-cold-1", &corev1.HarnessCapabilities{
				SupportsStreaming: true, SupportsSessionResume: true, SupportsToolApproval: true,
			}, &lifecycleLog)
		},
	}
	pool := NewDaemonCorePool(CorePoolConfig{Store: sqlStore, Harnesses: prov, DaemonEpoch: "ep-cold", HeartbeatInterval: 30 * time.Second})
	t.Cleanup(func() { _ = pool.Close(context.Background()) })

	ctx, cancel := context.WithCancel(withClient(context.Background(), "desktop", "desk-1"))
	defer cancel()

	coldID, nowMs := "sess-cold-hydrate", time.Now().UnixMilli()
	if err := sqlStore.CreateSession(ctx, &contracts.SessionRecord{
		SessionID: coldID, Title: "New Chat", WorkspaceRoot: t.TempDir(),
		HarnessKind: corev1.HarnessKind_HARNESS_KIND_ACP, TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED, CreatedUnixMs: nowMs, UpdatedUnixMs: nowMs,
	}); err != nil {
		t.Fatalf("CreateSession(sql): %v", err)
	}
	for _, ev := range []*contracts.StoredEvent{
		{SessionID: coldID, EventType: "subagent_updated", TimestampUnixMs: nowMs, Frame: &corev1.SessionServerFrame{SessionId: coldID, Event: &corev1.SessionServerFrame_SubagentUpdated{
			SubagentUpdated: &corev1.SubagentUpdatedEvent{Subagent: &corev1.ExternalSubagentSnapshot{SubagentId: "sub-orphan", Title: "Worker", State: "running", CanCancel: true}},
		}}},
		{SessionID: coldID, EventType: "available_commands_updated", TimestampUnixMs: nowMs, Frame: &corev1.SessionServerFrame{SessionId: coldID, Event: &corev1.SessionServerFrame_AvailableCommandsUpdated{
			AvailableCommandsUpdated: &corev1.AvailableCommandsUpdatedEvent{Commands: []*corev1.SlashCommandInfo{{Name: "/plan", Usage: "/plan <goal>", Available: true}}},
		}}},
	} {
		if _, err := sqlStore.AppendEventTx(ctx, coldID, ev, nil, nil); err != nil {
			t.Fatalf("AppendEventTx(%s): %v", ev.EventType, err)
		}
	}
	if err := sqlStore.RecordApproval(ctx, &contracts.ApprovalRecord{
		ApprovalID: "apr-cold-1", SessionID: coldID, ToolCallID: "tc-url", ToolName: "acp_elicitation_url",
		SubagentID: "sub-orphan", SubagentTitle: "Worker", ElicitationID: "el-cold-1", ElicitationURL: "https://auth.example.com/cold", Status: "pending", CreatedUnixMs: nowMs,
	}); err != nil {
		t.Fatalf("RecordApproval: %v", err)
	}

	snap, err := pool.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: coldID})
	if err != nil {
		t.Fatalf("GetSessionSnapshot: %v", err)
	}
	pa := snap.GetPendingApprovals()[0]
	if len(snap.GetExternalSubagents()) != 1 || snap.GetExternalSubagents()[0].GetState() != "unknown" ||
		len(snap.GetAvailableCommands()) != 1 || snap.GetAvailableCommands()[0].GetName() != "/plan" ||
		pa.GetSubagentId() != "sub-orphan" || pa.GetSubagentTitle() != "Worker" || pa.GetElicitationId() != "el-cold-1" || pa.GetElicitationUrl() != "https://auth.example.com/cold" {
		t.Fatalf("cold snapshot mismatch: sub=%+v cmds=%+v pa=%+v", snap.GetExternalSubagents(), snap.GetAvailableCommands(), pa)
	}

	_, wa := watchAndAttach(t, ctx, pool, coldID)
	if len(wa.GetExternalSubagents()) != 1 || wa.GetExternalSubagents()[0].GetState() != "unknown" || len(wa.GetAvailableCommands()) != 1 || prov.openCnt.Load() != 0 {
		t.Fatalf("WatchAttached dormant hydration mismatch: sub=%+v cmds=%+v open=%d", wa.GetExternalSubagents(), wa.GetAvailableCommands(), prov.openCnt.Load())
	}

	_, cancelDormantErr := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId: coldID, ClientCmdId: "cmd-cancel-dormant",
		Command: &corev1.SendSessionCommandRequest_CancelSubagent{CancelSubagent: &corev1.CancelSubagentCommand{SubagentId: "sub-orphan"}},
	})
	if status.Code(cancelDormantErr) != codes.FailedPrecondition || prov.openCnt.Load() != 0 {
		t.Fatalf("expected dormant CancelSubagent to fail without wakeup, err=%v open=%d", cancelDormantErr, prov.openCnt.Load())
	}
	if _, err := pool.DeleteSession(ctx, &corev1.DeleteSessionRequest{SessionId: coldID}); err != nil || prov.openCnt.Load() != 0 {
		t.Fatalf("DeleteSession(dormant) err=%v open=%d", err, prov.openCnt.Load())
	}

	created, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{WorkspaceRoot: t.TempDir(), HarnessKind: corev1.HarnessKind_HARNESS_KIND_ACP, Title: "New Chat"})
	if err != nil {
		t.Fatalf("CreateSession(active): %v", err)
	}
	activeID := created.GetSession().GetSessionId()
	stActive, _ := watchAndAttach(t, ctx, pool, activeID)
	hActive := prov.sessions[0]

	pool.applyAutoSessionTitleIfDefault(ctx, activeID, "Auto Title")
	if rec, _ := sqlStore.GetSession(ctx, activeID); rec.Title != "Auto Title" || rec.TitleSource != contracts.SessionTitleSourceBamboo || rec.UserRenamed {
		t.Fatalf("expected auto title without user_renamed, got %+v", rec)
	}
	if _, err := pool.UpdateSessionMetadata(ctx, &corev1.UpdateSessionMetadataRequest{SessionId: activeID, Title: proto.String("User Custom Title")}); err != nil {
		t.Fatalf("UpdateSessionMetadata: %v", err)
	}
	hActive.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventSessionInfoUpdated, SessionTitle: "Agent Overwrite Attempt"}
	hActive.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTextDelta, TextDelta: "sync-barrier"}
	waitDaemonFrame(t, stActive.recvCh, func(f *corev1.SessionServerFrame) bool {
		return f.GetTextDelta() != nil && f.GetTextDelta().GetDelta() == "sync-barrier"
	}, "sync barrier")
	if rec, _ := sqlStore.GetSession(ctx, activeID); rec.Title != "User Custom Title" || rec.TitleSource != contracts.SessionTitleSourceUser || !rec.UserRenamed {
		t.Fatalf("SessionInfoUpdate must NOT overwrite user-renamed title, got %+v", rec)
	}
	if _, err := pool.DeleteSession(ctx, &corev1.DeleteSessionRequest{SessionId: activeID}); err != nil {
		t.Fatalf("DeleteSession(active): %v", err)
	}
	mu.Lock()
	gotLog := append([]string(nil), lifecycleLog...)
	mu.Unlock()
	if !slices.Equal(gotLog, []string{"delete_remote", "close"}) {
		t.Fatalf("expected DeleteRemoteSession BEFORE Close, got %v", gotLog)
	}
}
