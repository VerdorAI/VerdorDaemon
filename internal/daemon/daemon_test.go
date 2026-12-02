//go:build unix

package daemon

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/background"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/supervisor"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// --- In-memory mock Store ---

type memStore struct {
	mu        sync.Mutex
	sessions  map[string]*contracts.SessionRecord
	events    map[string][]*contracts.StoredEvent
	messages  map[string][]*contracts.StoredMessage
	approvals map[string]*contracts.ApprovalRecord
}

func newMemStore() *memStore {
	return &memStore{
		sessions:  make(map[string]*contracts.SessionRecord),
		events:    make(map[string][]*contracts.StoredEvent),
		messages:  make(map[string][]*contracts.StoredMessage),
		approvals: make(map[string]*contracts.ApprovalRecord),
	}
}

func (s *memStore) CreateSession(_ context.Context, rec *contracts.SessionRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := *rec
	s.sessions[rec.SessionID] = &cp
	return nil
}

func (s *memStore) GetSession(_ context.Context, sessionID string) (*contracts.SessionRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.sessions[sessionID]
	if !ok {
		return nil, contracts.ErrNotFound
	}
	cp := *rec
	return &cp, nil
}

func (s *memStore) ListSessions(_ context.Context, wsRoot string, limit, offset uint32) ([]*contracts.SessionRecord, uint32, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var list []*contracts.SessionRecord
	for _, r := range s.sessions {
		if wsRoot != "" && r.WorkspaceRoot != wsRoot {
			continue
		}
		cp := *r
		list = append(list, &cp)
	}
	total := uint32(len(list))
	if offset >= total {
		return nil, total, nil
	}
	end := total
	if limit > 0 && offset+limit < end {
		end = offset + limit
	}
	return list[offset:end], total, nil
}

func (s *memStore) UpdateSessionMeta(_ context.Context, rec *contracts.SessionRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := *rec
	s.sessions[rec.SessionID] = &cp
	return nil
}

func (s *memStore) DeleteSession(_ context.Context, sessionID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.sessions[sessionID]; !ok {
		return contracts.ErrNotFound
	}
	delete(s.sessions, sessionID)
	delete(s.events, sessionID)
	delete(s.messages, sessionID)
	for id, a := range s.approvals {
		if a.SessionID == sessionID {
			delete(s.approvals, id)
		}
	}
	return nil
}

func (s *memStore) AppendEventTx(_ context.Context, sessionID string, event *contracts.StoredEvent, msg *contracts.StoredMessage, upd *contracts.SessionStatusUpdate) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.sessions[sessionID]
	if !ok {
		return 0, contracts.ErrNotFound
	}
	rec.LatestSeq++
	seq := rec.LatestSeq
	if event != nil {
		cp := *event
		cp.Seq = seq
		if cp.Frame != nil {
			f := proto.Clone(cp.Frame).(*corev1.SessionServerFrame)
			f.Seq = seq
			cp.Frame = f
		}
		s.events[sessionID] = append(s.events[sessionID], &cp)
	}
	if msg != nil {
		mcp := *msg
		mcp.Seq = seq
		s.messages[sessionID] = append(s.messages[sessionID], &mcp)
	}
	if upd != nil {
		if upd.ActiveTurnID != nil {
			rec.ActiveTurnID = *upd.ActiveTurnID
		}
		if upd.TurnStatus != nil {
			rec.TurnStatus = *upd.TurnStatus
		}
		if upd.ExternalSessionID != nil {
			rec.ExternalSessionID = *upd.ExternalSessionID
		}
		if upd.UndoCount != nil {
			rec.UndoCount = *upd.UndoCount
		}
		if upd.UsageDelta != nil {
			rec.Usage.InputTokens += upd.UsageDelta.InputTokens
			rec.Usage.OutputTokens += upd.UsageDelta.OutputTokens
			rec.Usage.CacheReadTokens += upd.UsageDelta.CacheReadTokens
			rec.Usage.CacheWriteTokens += upd.UsageDelta.CacheWriteTokens
			rec.Usage.CostUSD += upd.UsageDelta.CostUSD
		}
		if upd.UpdatedUnixMs > 0 {
			rec.UpdatedUnixMs = upd.UpdatedUnixMs
		}
	}
	return seq, nil
}

func (s *memStore) CommitTurnTx(ctx context.Context, params contracts.CommitTurnParams) (uint64, error) {
	running := corev1.TurnStatus_TURN_STATUS_RUNNING
	turnID := params.TurnID
	return s.AppendEventTx(ctx, params.SessionID, params.Event, params.Message, &contracts.SessionStatusUpdate{
		ActiveTurnID:  &turnID,
		TurnStatus:    &running,
		UpdatedUnixMs: params.TimestampUnixMs,
	})
}

func (s *memStore) ListEventsAfter(_ context.Context, sessionID string, afterSeq uint64, limit int) ([]*contracts.StoredEvent, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*contracts.StoredEvent
	for _, ev := range s.events[sessionID] {
		if ev.Seq > afterSeq {
			cp := *ev
			out = append(out, &cp)
			if limit > 0 && len(out) >= limit {
				break
			}
		}
	}
	return out, nil
}

func (s *memStore) GetSnapshotData(_ context.Context, sessionID string, recentEventLimit uint32) (*contracts.SessionSnapshotData, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.sessions[sessionID]
	if !ok {
		return nil, contracts.ErrNotFound
	}
	cp := *rec
	evs := s.events[sessionID]
	if recentEventLimit > 0 && uint32(len(evs)) > recentEventLimit {
		evs = evs[len(evs)-int(recentEventLimit):]
	}
	var pending []*contracts.ApprovalRecord
	for _, a := range s.approvals {
		if a.SessionID == sessionID && a.Status == "pending" {
			acp := *a
			pending = append(pending, &acp)
		}
	}
	return &contracts.SessionSnapshotData{
		Session:          &cp,
		LatestSeq:        rec.LatestSeq,
		Messages:         append([]*contracts.StoredMessage(nil), s.messages[sessionID]...),
		PendingApprovals: pending,
		RecentEvents:     append([]*contracts.StoredEvent(nil), evs...),
	}, nil
}

func (s *memStore) RecordApproval(_ context.Context, rec *contracts.ApprovalRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := *rec
	s.approvals[rec.ApprovalID] = &cp
	return nil
}

func (s *memStore) ResolveApproval(_ context.Context, approvalID string, decision contracts.ApprovalDecision, clientID string, resolvedUnixMs int64) (*contracts.ApprovalRecord, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.approvals[approvalID]
	if !ok {
		return nil, false, contracts.ErrNotFound
	}
	if rec.Status == "resolved" {
		cp := *rec
		return &cp, true, nil
	}
	rec.Status = "resolved"
	rec.Decision = decision.Kind
	rec.UpdatedInputJSON = decision.UpdatedInputJSON
	rec.DecisionReason = decision.Reason
	rec.ResolvedByClientID = clientID
	rec.ResolvedUnixMs = resolvedUnixMs
	cp := *rec
	return &cp, false, nil
}

func (s *memStore) ListPendingApprovals(_ context.Context, sessionID string) ([]*contracts.ApprovalRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*contracts.ApprovalRecord
	for _, a := range s.approvals {
		if a.SessionID == sessionID && a.Status == "pending" {
			cp := *a
			out = append(out, &cp)
		}
	}
	return out, nil
}

func (s *memStore) UpsertPluginGrant(_ context.Context, _ *contracts.PluginGrantRecord) error {
	return nil
}
func (s *memStore) GetPluginGrant(_ context.Context, _, _ string) (*contracts.PluginGrantRecord, error) {
	return nil, contracts.ErrNotFound
}
func (s *memStore) ListPluginGrants(_ context.Context, _ string) ([]*contracts.PluginGrantRecord, error) {
	return nil, nil
}
func (s *memStore) DeletePluginGrant(_ context.Context, _, _ string) error { return nil }

func (s *memStore) IntegrityCheck(_ context.Context) error { return nil }
func (s *memStore) Close() error                           { return nil }

// --- Mock Harness ---

type mockHarnessSession struct {
	kind           corev1.HarnessKind
	caps           *corev1.HarnessCapabilities
	events         chan contracts.CanonicalEvent
	startTurnCount atomic.Int32
	resolveCount   atomic.Int32
	onStartTurn    func(ctx context.Context, in contracts.TurnInput, emit func(contracts.CanonicalEvent))
}

func newMockHarnessSession(kind corev1.HarnessKind, caps *corev1.HarnessCapabilities) *mockHarnessSession {
	return &mockHarnessSession{
		kind:   kind,
		caps:   caps,
		events: make(chan contracts.CanonicalEvent, 1024),
	}
}

func (h *mockHarnessSession) Kind() corev1.HarnessKind               { return h.kind }
func (h *mockHarnessSession) Capabilities() *corev1.HarnessCapabilities { return h.caps }
func (h *mockHarnessSession) ExternalSessionID() string              { return "ext-1" }
func (h *mockHarnessSession) Events() <-chan contracts.CanonicalEvent { return h.events }
func (h *mockHarnessSession) Close(_ context.Context) error          { return nil }
func (h *mockHarnessSession) Steer(_ context.Context, _ string) error {
	if !h.caps.GetSupportsSteer() {
		return contracts.ErrUnsupported
	}
	return nil
}
func (h *mockHarnessSession) FollowUp(_ context.Context, _ string) error {
	if !h.caps.GetSupportsFollowUp() {
		return contracts.ErrUnsupported
	}
	return nil
}
func (h *mockHarnessSession) Interrupt(_ context.Context, _ string, _ string) error { return nil }
func (h *mockHarnessSession) ResolveApproval(_ context.Context, _ string, _ contracts.ApprovalDecision) error {
	h.resolveCount.Add(1)
	return nil
}
func (h *mockHarnessSession) StartTurn(ctx context.Context, in contracts.TurnInput) (contracts.TurnHandle, error) {
	h.startTurnCount.Add(1)
	if h.onStartTurn != nil {
		go h.onStartTurn(ctx, in, func(ev contracts.CanonicalEvent) {
			h.events <- ev
		})
	}
	return contracts.TurnHandle{TurnID: in.TurnID, ExternalSessionID: "ext-1"}, nil
}

type mockHarnessProvider struct {
	mu      sync.Mutex
	factory func(opts contracts.OpenSessionOptions) *mockHarnessSession
	last    *mockHarnessSession
}

func (p *mockHarnessProvider) ListHarnesses(_ context.Context, _ bool) ([]*corev1.HarnessInfo, error) {
	return []*corev1.HarnessInfo{
		{
			Kind:         corev1.HarnessKind_HARNESS_KIND_BAMBOO,
			Id:           "bamboo",
			DisplayName:  "Bamboo",
			Available:    true,
			Capabilities: &corev1.HarnessCapabilities{SupportsSteer: true, SupportsFollowUp: true, SupportsCheckpointUndo: true},
		},
	}, nil
}

func (p *mockHarnessProvider) OpenSession(_ context.Context, opts contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	sess := p.factory(opts)
	p.last = sess
	return sess, nil
}

// --- Mock Workspace ---

type mockWorkspace struct {
	dirty   bool
	removed bool
}

func (w *mockWorkspace) ValidateRoot(_ context.Context, root string) (string, error) { return root, nil }
func (w *mockWorkspace) CompleteMention(_ context.Context, _, _ string, _ uint32) ([]*corev1.MentionCandidate, error) {
	return nil, nil
}
func (w *mockWorkspace) GitStatus(_ context.Context, _ string) (*corev1.GetGitStatusResponse, error) {
	return &corev1.GetGitStatusResponse{}, nil
}
func (w *mockWorkspace) ListWorktrees(_ context.Context, _ string) ([]*corev1.WorktreeInfo, error) {
	return nil, nil
}
func (w *mockWorkspace) CreateWorktree(_ context.Context, root, branch, _, _ string) (*corev1.WorktreeInfo, error) {
	return &corev1.WorktreeInfo{Path: root + "/wt-" + branch, Branch: branch}, nil
}
func (w *mockWorkspace) RemoveWorktree(_ context.Context, _, _ string, _ bool) error {
	w.removed = true
	return nil
}
func (w *mockWorkspace) IsDirty(_ context.Context, _ string) (bool, error) { return w.dirty, nil }
func (w *mockWorkspace) ListSkills(_ context.Context, _ string) ([]*corev1.SkillInfo, error) {
	return nil, nil
}

// --- Fake Session Watch Stream ---

type fakeSessionStream struct {
	corev1.SessionService_WatchSessionServer
	ctx     context.Context
	blockCh chan struct{} // if non-nil, Send blocks until blockCh is closed or ctx done
	mu      sync.Mutex
	frames  []*corev1.SessionServerFrame
	recvCh  chan *corev1.SessionServerFrame
}

func newFakeSessionStream(ctx context.Context, blocking bool) *fakeSessionStream {
	var bch chan struct{}
	if blocking {
		bch = make(chan struct{})
	}
	return &fakeSessionStream{
		ctx:     ctx,
		blockCh: bch,
		recvCh:  make(chan *corev1.SessionServerFrame, 2048),
	}
}

func (s *fakeSessionStream) Context() context.Context { return s.ctx }

func (s *fakeSessionStream) Send(f *corev1.SessionServerFrame) error {
	// Let WatchAttachedEvent pass before stalling the slow consumer so it attaches first.
	if s.blockCh != nil && f.GetWatchAttached() == nil && f.GetStreamGap() == nil {
		select {
		case <-s.blockCh:
		case <-s.ctx.Done():
			return s.ctx.Err()
		}
	}
	s.mu.Lock()
	s.frames = append(s.frames, f)
	s.mu.Unlock()
	select {
	case s.recvCh <- f:
	default:
	}
	return nil
}

func withClient(ctx context.Context, kind, id string) context.Context {
	return metadata.NewIncomingContext(ctx, metadata.Pairs(
		contracts.MetadataClientKind, kind,
		contracts.MetadataClientID, id,
	))
}

func TestMultiClientSyncIdempotencyAndFirstDecisionWinsApproval(t *testing.T) {
	store := newMemStore()
	var hSess *mockHarnessSession
	provider := &mockHarnessProvider{
		factory: func(opts contracts.OpenSessionOptions) *mockHarnessSession {
			hSess = newMockHarnessSession(opts.HarnessKind, &corev1.HarnessCapabilities{
				SupportsSteer:        true,
				SupportsFollowUp:     true,
				SupportsToolApproval: true,
			})
			return hSess
		},
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:             store,
		Harnesses:         provider,
		DaemonEpoch:       "epoch-sync-1",
		HeartbeatInterval: 10 * time.Second,
	})
	defer func() { _ = pool.Close(context.Background()) }()

	createResp, err := pool.CreateSession(context.Background(), &corev1.CreateSessionRequest{
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		Title:         "Multi-Client Sync",
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sid := createResp.GetSession().GetSessionId()

	// Attach 2 clients simultaneously.
	ctx1, cancel1 := context.WithCancel(withClient(context.Background(), "cli", "client-1"))
	defer cancel1()
	ctx2, cancel2 := context.WithCancel(withClient(context.Background(), "desktop", "client-2"))
	defer cancel2()

	s1 := newFakeSessionStream(ctx1, false)
	s2 := newFakeSessionStream(ctx2, false)
	go func() { _ = pool.WatchSession(&corev1.WatchSessionRequest{SessionId: sid}, s1) }()
	go func() { _ = pool.WatchSession(&corev1.WatchSessionRequest{SessionId: sid}, s2) }()

	// Wait for WatchAttached on both clients.
	for idx, st := range []*fakeSessionStream{s1, s2} {
		select {
		case f := <-st.recvCh:
			if f.GetWatchAttached() == nil {
				t.Fatalf("client %d expected WatchAttached first, got %T", idx+1, f.Event)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("client %d timeout waiting WatchAttached", idx+1)
		}
	}

	// Submit turn with client_cmd_id = "cmd-1".
	ack1, err := pool.SendSessionCommand(ctx1, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cmd-1",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "hello world"},
		},
	})
	if err != nil {
		t.Fatalf("SendSessionCommand submit: %v", err)
	}
	if ack1.GetStatus() != corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED || ack1.GetSeq() == 0 {
		t.Fatalf("unexpected ack1: %+v", ack1)
	}

	// Duplicate submission with same client_cmd_id must return DUPLICATE with identical seq/turn_id
	// and must NOT call HarnessSession.StartTurn twice.
	ackDup, err := pool.SendSessionCommand(ctx1, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cmd-1",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "hello world"},
		},
	})
	if err != nil {
		t.Fatalf("duplicate SendSessionCommand: %v", err)
	}
	if ackDup.GetStatus() != corev1.CommandAckStatus_COMMAND_ACK_STATUS_DUPLICATE ||
		ackDup.GetSeq() != ack1.GetSeq() || ackDup.GetTurnId() != ack1.GetTurnId() {
		t.Fatalf("expected DUPLICATE matching ack1, got %+v", ackDup)
	}
	if hSess.startTurnCount.Load() != 1 {
		t.Fatalf("expected StartTurn called once, got %d", hSess.startTurnCount.Load())
	}

	// Both clients must observe the UserTurnCommitted echo with matching seq.
	for idx, st := range []*fakeSessionStream{s1, s2} {
		select {
		case f := <-st.recvCh:
			if f.GetUserTurnCommitted() == nil || f.GetSeq() != ack1.GetSeq() {
				t.Fatalf("client %d expected UserTurnCommitted seq=%d, got %+v", idx+1, ack1.GetSeq(), f)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("client %d timeout waiting UserTurnCommitted", idx+1)
		}
	}

	// Emit ApprovalRequested from harness.
	hSess.events <- contracts.CanonicalEvent{
		Kind:           contracts.CanonicalEventApprovalRequested,
		TurnID:         ack1.GetTurnId(),
		ApprovalID:     "apr-race-1",
		ToolCallID:     "tc-1",
		ToolName:       "bash",
		InputJSON:      `{"cmd":"rm -rf /tmp/foo"}`,
		ApprovalReason: "shell execution",
	}

	// Wait for both clients to see ApprovalRequested.
	for idx, st := range []*fakeSessionStream{s1, s2} {
		select {
		case f := <-st.recvCh:
			if f.GetApprovalRequested() == nil || f.GetApprovalRequested().GetApproval().GetApprovalId() != "apr-race-1" {
				t.Fatalf("client %d expected ApprovalRequested, got %+v", idx+1, f)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("client %d timeout waiting ApprovalRequested", idx+1)
		}
	}

	// Verify snapshot contains pending approval for reconnecting clients.
	snap, err := pool.GetSessionSnapshot(context.Background(), &corev1.GetSessionSnapshotRequest{SessionId: sid})
	if err != nil || len(snap.GetPendingApprovals()) != 1 {
		t.Fatalf("expected 1 pending approval in snapshot, got %d err=%v", len(snap.GetPendingApprovals()), err)
	}

	// First-Decision-Wins race: client-1 and client-2 resolve concurrently.
	var wg sync.WaitGroup
	results := make([]*corev1.SendSessionCommandResponse, 2)
	errs := make([]error, 2)
	for i, cctx := range []context.Context{ctx1, ctx2} {
		wg.Add(1)
		go func(idx int, c context.Context) {
			defer wg.Done()
			results[idx], errs[idx] = pool.SendSessionCommand(c, &corev1.SendSessionCommandRequest{
				SessionId:   sid,
				ClientCmdId: fmt.Sprintf("approve-%d", idx+1),
				Command: &corev1.SendSessionCommandRequest_ResolveApproval{
					ResolveApproval: &corev1.ResolveApprovalCommand{
						ApprovalId: "apr-race-1",
						Decision:   corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
					},
				},
			})
		}(i, cctx)
	}
	wg.Wait()

	for i, e := range errs {
		if e != nil {
			t.Fatalf("client %d ResolveApproval err: %v", i+1, e)
		}
	}

	acceptedCount := 0
	alreadyCount := 0
	winnerID := ""
	for _, r := range results {
		switch r.GetStatus() {
		case corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED:
			acceptedCount++
			winnerID = r.GetResolvedByClientId()
		case corev1.CommandAckStatus_COMMAND_ACK_STATUS_ALREADY_RESOLVED:
			alreadyCount++
		}
	}
	if acceptedCount != 1 || alreadyCount != 1 {
		t.Fatalf("expected 1 ACCEPTED and 1 ALREADY_RESOLVED, got results=%+v", results)
	}
	for _, r := range results {
		if r.GetResolvedByClientId() != winnerID {
			t.Fatalf("expected winner %q reported on both acks, got %+v", winnerID, r)
		}
	}
	if hSess.resolveCount.Load() != 1 {
		t.Fatalf("expected Harness.ResolveApproval called exactly once, got %d", hSess.resolveCount.Load())
	}
}

func TestSlowConsumerBackpressureCircuitBreaker(t *testing.T) {
	store := newMemStore()
	var hSess *mockHarnessSession
	provider := &mockHarnessProvider{
		factory: func(opts contracts.OpenSessionOptions) *mockHarnessSession {
			hSess = newMockHarnessSession(opts.HarnessKind, &corev1.HarnessCapabilities{SupportsStreaming: true})
			return hSess
		},
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:             store,
		Harnesses:         provider,
		DaemonEpoch:       "epoch-slow-1",
		HeartbeatInterval: 30 * time.Second,
		SubscriberBufSize: SessionSubscriberQueueSize, // 256 frames
	})
	defer func() { _ = pool.Close(context.Background()) }()

	resp, err := pool.CreateSession(context.Background(), &corev1.CreateSessionRequest{
		WorkspaceRoot: t.TempDir(),
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sid := resp.GetSession().GetSessionId()

	// 3 subscribers: s1 & s2 are healthy, s3 stalls intentionally.
	ctx1, c1 := context.WithCancel(withClient(context.Background(), "cli", "healthy-1"))
	defer c1()
	ctx2, c2 := context.WithCancel(withClient(context.Background(), "desktop", "healthy-2"))
	defer c2()
	ctx3, c3 := context.WithCancel(withClient(context.Background(), "web", "slow-3"))
	defer c3()

	s1 := newFakeSessionStream(ctx1, false)
	s2 := newFakeSessionStream(ctx2, false)
	s3 := newFakeSessionStream(ctx3, true) // blocks on first non-attach frame

	errCh3 := make(chan error, 1)
	go func() { _ = pool.WatchSession(&corev1.WatchSessionRequest{SessionId: sid}, s1) }()
	go func() { _ = pool.WatchSession(&corev1.WatchSessionRequest{SessionId: sid}, s2) }()
	go func() { errCh3 <- pool.WatchSession(&corev1.WatchSessionRequest{SessionId: sid}, s3) }()

	for _, st := range []*fakeSessionStream{s1, s2, s3} {
		select {
		case f := <-st.recvCh:
			if f.GetWatchAttached() == nil {
				t.Fatalf("expected WatchAttached")
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timeout waiting WatchAttached")
		}
	}

	// Blast 320 frames (> 256 buffer size) through harness events.
	const totalFrames = 320
	for i := 0; i < totalFrames; i++ {
		hSess.events <- contracts.CanonicalEvent{
			Kind:      contracts.CanonicalEventTextDelta,
			TurnID:    "t1",
			ItemID:    "item-1",
			TextDelta: fmt.Sprintf("chunk-%d", i),
		}
	}

	// Both healthy subscribers must receive ALL 320 frames in strict monotonic seq order without blocking.
	for idx, st := range []*fakeSessionStream{s1, s2} {
		var prevSeq uint64
		for i := 0; i < totalFrames; i++ {
			select {
			case f := <-st.recvCh:
				if f.GetTextDelta() == nil {
					t.Fatalf("healthy-%d frame %d expected TextDelta, got %T", idx+1, i, f.Event)
				}
				if f.GetSeq() <= prevSeq {
					t.Fatalf("healthy-%d non-monotonic seq: prev=%d cur=%d", idx+1, prevSeq, f.GetSeq())
				}
				prevSeq = f.GetSeq()
			case <-time.After(4 * time.Second):
				t.Fatalf("healthy-%d stalled at frame %d/%d", idx+1, i, totalFrames)
			}
		}
	}

	// Unblock slow consumer s3 so its dedicated writer loop receives the pending StreamGapEvent and exits ResourceExhausted.
	close(s3.blockCh)

	select {
	case err3 := <-errCh3:
		if status.Code(err3) != codes.ResourceExhausted {
			t.Fatalf("expected slow consumer exit with codes.ResourceExhausted, got %v", err3)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timeout waiting slow consumer circuit-breaker exit")
	}

	s3.mu.Lock()
	sawGap := false
	for _, f := range s3.frames {
		if f.GetStreamGap() != nil {
			sawGap = true
			if f.GetStreamGap().GetLatestSeq() == 0 {
				t.Fatalf("expected StreamGapEvent with non-zero LatestSeq, got %+v", f.GetStreamGap())
			}
		}
	}
	s3.mu.Unlock()
	if !sawGap {
		t.Fatal("expected slow consumer to receive StreamGapEvent before disconnect")
	}
}

func TestHonestDegradationReturnsUnimplemented(t *testing.T) {
	store := newMemStore()
	provider := &mockHarnessProvider{
		factory: func(opts contracts.OpenSessionOptions) *mockHarnessSession {
			// External harness that does NOT support Steer, FollowUp, or CheckpointUndo.
			return newMockHarnessSession(opts.HarnessKind, &corev1.HarnessCapabilities{
				SupportsSteer:          false,
				SupportsFollowUp:       false,
				SupportsCheckpointUndo: false,
			})
		},
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:       store,
		Harnesses:   provider,
		DaemonEpoch: "epoch-degrade-1",
	})
	defer func() { _ = pool.Close(context.Background()) }()

	resp, err := pool.CreateSession(context.Background(), &corev1.CreateSessionRequest{
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sid := resp.GetSession().GetSessionId()

	_, err = pool.SendSessionCommand(context.Background(), &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "steer-1",
		Command: &corev1.SendSessionCommandRequest_Steer{
			Steer: &corev1.SteerCommand{Text: "change plan"},
		},
	})
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("expected codes.Unimplemented for Steer, got %v", err)
	}

	_, err = pool.SendSessionCommand(context.Background(), &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "followup-1",
		Command: &corev1.SendSessionCommandRequest_FollowUp{
			FollowUp: &corev1.FollowUpCommand{Text: "next task"},
		},
	})
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("expected codes.Unimplemented for FollowUp, got %v", err)
	}

	_, err = pool.SendSessionCommand(context.Background(), &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "undo-1",
		Command: &corev1.SendSessionCommandRequest_SlashCommand{
			SlashCommand: &corev1.SlashCommand{Name: "/undo"},
		},
	})
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("expected codes.Unimplemented for /undo, got %v", err)
	}

	// /status must still work and broadcast SlashCommandOutputEvent.
	ack, err := pool.SendSessionCommand(context.Background(), &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "status-1",
		Command: &corev1.SendSessionCommandRequest_SlashCommand{
			SlashCommand: &corev1.SlashCommand{Name: "/status"},
		},
	})
	if err != nil || ack.GetStatus() != corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED {
		t.Fatalf("expected /status accepted, got ack=%+v err=%v", ack, err)
	}
}

func TestDeleteSessionCascadesSessionPtyAndGuardsDirtyWorktree(t *testing.T) {
	store := newMemStore()
	ws := &mockWorkspace{dirty: true}
	sup, err := supervisor.NewProcessSupervisor(t.TempDir(), "epoch-del-1")
	if err != nil {
		t.Fatalf("NewProcessSupervisor: %v", err)
	}
	sup.SetGracePeriod(200 * time.Millisecond)

	noticeBus := NewNoticeBus("epoch-del-1", 10*time.Second)
	bg := background.NewBackgroundManager(background.ManagerConfig{
		Supervisor:      sup,
		NoticePublisher: noticeBus,
		DaemonEpoch:     "epoch-del-1",
	})
	provider := &mockHarnessProvider{
		factory: func(opts contracts.OpenSessionOptions) *mockHarnessSession {
			return newMockHarnessSession(opts.HarnessKind, &corev1.HarnessCapabilities{})
		},
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:       store,
		Workspace:   ws,
		Harnesses:   provider,
		Background:  bg,
		NoticeBus:   noticeBus,
		DaemonEpoch: "epoch-del-1",
	})
	defer func() { _ = pool.Close(context.Background()) }()

	root := t.TempDir()
	created, err := pool.CreateSession(context.Background(), &corev1.CreateSessionRequest{
		WorkspaceRoot:  root,
		WorktreeMode:   corev1.WorktreeMode_WORKTREE_MODE_AUTO,
		WorktreeBranch: "feat-del",
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sid := created.GetSession().GetSessionId()

	// Create 1 User Interactive PTY (TASK_SCOPE_WORKSPACE) and 1 Agent Background PTY (TASK_SCOPE_SESSION).
	userPty, err := bg.CreateUserTerminal(withClient(context.Background(), "cli", "c1"), &corev1.CreateUserTerminalRequest{
		WorkspaceRoot: root,
		Shell:         "/bin/sh",
	})
	if err != nil {
		t.Fatalf("CreateUserTerminal: %v", err)
	}
	_, sessPGID, err := bg.StartSessionPty(context.Background(), background.StartSessionPtySpec{
		SessionID:     sid,
		WorkspaceRoot: root,
		Command:       "/bin/sh",
		Args:          []string{"-c", "sleep 60 & wait"},
	})
	if err != nil {
		t.Fatalf("StartSessionPty: %v", err)
	}
	time.Sleep(100 * time.Millisecond)

	// Deleting with cleanup_worktree=true on dirty worktree without force must fail FailedPrecondition.
	_, err = pool.DeleteSession(context.Background(), &corev1.DeleteSessionRequest{
		SessionId:          sid,
		CleanupWorktree:    true,
		ForceDirtyWorktree: false,
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition for dirty worktree, got %v", err)
	}

	// Now delete with force_dirty_worktree=true.
	delResp, err := pool.DeleteSession(context.Background(), &corev1.DeleteSessionRequest{
		SessionId:          sid,
		CleanupWorktree:    true,
		ForceDirtyWorktree: true,
	})
	if err != nil {
		t.Fatalf("DeleteSession forced: %v", err)
	}
	if !delResp.GetDeleted() || !delResp.GetWorktreeRemoved() || delResp.GetKilledTaskCount() != 1 || !ws.removed {
		t.Fatalf("unexpected DeleteSession resp=%+v removed=%v", delResp, ws.removed)
	}

	// Verify session PTY process group is completely reaped (ESRCH).
	var killErr error
	for i := 0; i < 40; i++ {
		killErr = syscall.Kill(-sessPGID, 0)
		if errors.Is(killErr, syscall.ESRCH) {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !errors.Is(killErr, syscall.ESRCH) {
		t.Fatalf("expected ESRCH for session PTY pgid %d, got %v", sessPGID, killErr)
	}

	// Verify User Interactive PTY is STILL RUNNING.
	tasks, err := bg.ListBackgroundTasks(context.Background(), &corev1.ListBackgroundTasksRequest{
		Scope: corev1.TaskScope_TASK_SCOPE_WORKSPACE,
	})
	if err != nil {
		t.Fatalf("ListBackgroundTasks: %v", err)
	}
	alive := false
	for _, tk := range tasks.GetTasks() {
		if tk.GetTaskId() == userPty.GetTask().GetTaskId() && tk.GetStatus() == corev1.TaskStatus_TASK_STATUS_RUNNING {
			alive = true
		}
	}
	if !alive {
		t.Fatal("expected User Interactive PTY to survive DeleteSession")
	}
}
