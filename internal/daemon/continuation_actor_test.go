package daemon

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/platformai"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"github.com/bamboo-services/bamboo-messages/bamboo"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// ==============================
// 跨渠道对话接续 W2 端到端与故障注入测试夹具
// ==============================

type contTestSession struct {
	providerID string
	kind       corev1.HarnessKind
	extID      string
	caps       *corev1.HarnessCapabilities
	events     chan contracts.CanonicalEvent
	closed     atomic.Bool
	closeOnce  sync.Once

	mu           sync.Mutex
	inputs       []contracts.TurnInput
	startCalls   int
	onStartTurn  func(ctx context.Context, s *contTestSession, in contracts.TurnInput) (contracts.TurnHandle, error)
	rollbackImpl contracts.RollbackStrategy
}

func newContTestSession(providerID string, kind corev1.HarnessKind, extID string) *contTestSession {
	return &contTestSession{
		providerID: providerID,
		kind:       kind,
		extID:      extID,
		caps: &corev1.HarnessCapabilities{
			SupportsSteer:                   true,
			SupportsFollowUp:                true,
			SupportsConversationRollback:    true,
			SupportsCrossProviderContinuation: true,
			SupportsNativeModelSwitch:       true,
		},
		events: make(chan contracts.CanonicalEvent, 256),
	}
}

func (s *contTestSession) Kind() corev1.HarnessKind                  { return s.kind }
func (s *contTestSession) Capabilities() *corev1.HarnessCapabilities { return s.caps }
func (s *contTestSession) ExternalSessionID() string                 { return s.extID }
func (s *contTestSession) Events() <-chan contracts.CanonicalEvent   { return s.events }
func (s *contTestSession) Steer(_ context.Context, _ string) error   { return nil }
func (s *contTestSession) FollowUp(_ context.Context, _ string) error {
	return nil
}
func (s *contTestSession) Interrupt(_ context.Context, _, _ string) error { return nil }
func (s *contTestSession) ResolveApproval(_ context.Context, _ string, _ contracts.ApprovalDecision) error {
	return nil
}
func (s *contTestSession) RollbackStrategy() contracts.RollbackStrategy {
	return s.rollbackImpl
}
func (s *contTestSession) Close(_ context.Context) error {
	s.closed.Store(true)
	return nil
}
func (s *contTestSession) closeEvents() {
	s.closeOnce.Do(func() {
		close(s.events)
	})
}

func (s *contTestSession) StartTurn(ctx context.Context, in contracts.TurnInput) (contracts.TurnHandle, error) {
	s.mu.Lock()
	s.inputs = append(s.inputs, in)
	s.startCalls++
	fn := s.onStartTurn
	s.mu.Unlock()
	if fn != nil {
		return fn(ctx, s, in)
	}
	go func() {
		s.events <- contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventTurnAccepted,
			TurnID:          in.TurnID,
			ItemID:          "ack-" + in.TurnID,
			TimestampUnixMs: time.Now().UnixMilli(),
		}
		s.events <- contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventTextDelta,
			TurnID:          in.TurnID,
			ItemID:          "item-" + in.TurnID,
			TextDelta:       fmt.Sprintf("[%s reply] ok", s.providerID),
			TimestampUnixMs: time.Now().UnixMilli(),
		}
		s.events <- contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventTurnSettled,
			TurnID:          in.TurnID,
			TurnStatus:      corev1.TurnStatus_TURN_STATUS_COMPLETED,
			TimestampUnixMs: time.Now().UnixMilli(),
		}
	}()
	return contracts.TurnHandle{TurnID: in.TurnID, ExternalSessionID: s.extID}, nil
}

func (s *contTestSession) recordedInputs() []contracts.TurnInput {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]contracts.TurnInput(nil), s.inputs...)
}

func (s *contTestSession) startTurnCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.startCalls
}

type contTestRollbackStrategy struct {
	mu           sync.Mutex
	rollbackCnt  int
	redoCnt      int
	rolledAnchor contracts.TurnRollbackAnchor
}

func (r *contTestRollbackStrategy) Capabilities() contracts.RollbackStrategyCapabilities {
	return contracts.RollbackStrategyCapabilities{
		SupportsConversation:   true,
		SupportsFiles:          false,
		RequiresPreTurnCapture: false,
	}
}
func (r *contTestRollbackStrategy) BeforeTurn(_ context.Context, _ int, _ string) (*contracts.TurnRollbackAnchor, error) {
	return nil, nil
}
func (r *contTestRollbackStrategy) Rollback(_ context.Context, _ bool, anchor contracts.TurnRollbackAnchor, _ []*contracts.StoredMessage) (*contracts.RollbackApplyResult, error) {
	r.mu.Lock()
	r.rollbackCnt++
	r.rolledAnchor = anchor
	r.mu.Unlock()
	return &contracts.RollbackApplyResult{}, nil
}
func (r *contTestRollbackStrategy) Redo(_ context.Context, _ contracts.RollbackRedoToken, _ []*contracts.StoredMessage) (*contracts.RollbackApplyResult, error) {
	r.mu.Lock()
	r.redoCnt++
	r.mu.Unlock()
	return &contracts.RollbackApplyResult{}, nil
}
func (r *contTestRollbackStrategy) BuildPurgeTargets(_ []contracts.TurnRollbackAnchor) []contracts.HarnessStoragePurgeTarget {
	return nil
}

type contTestProvider struct {
	mu           sync.Mutex
	opened       []*contTestSession
	extSeq       map[string]int
	openHook     func(ctx context.Context, opts contracts.OpenSessionOptions) (*contTestSession, error)
	resolveHook  func(ctx context.Context, spec contracts.ContinuationTargetSpec) (*contracts.ResolvedContinuationTarget, error)
	reconcileFn  func(ctx context.Context, target contracts.ContinuationReconcileTarget) (contracts.ContinuationReconcileOutcome, error)
	reconcileLog []contracts.ContinuationReconcileTarget
}

func newContTestProvider() *contTestProvider {
	return &contTestProvider{
		extSeq: make(map[string]int),
	}
}

func (p *contTestProvider) ListHarnesses(_ context.Context, _ bool) ([]*corev1.HarnessInfo, error) {
	return []*corev1.HarnessInfo{
		{Id: "codex", Kind: corev1.HarnessKind_HARNESS_KIND_CODEX, Available: true},
		{Id: "pi", Kind: corev1.HarnessKind_HARNESS_KIND_PI, Available: true},
	}, nil
}

func (p *contTestProvider) OpenSession(ctx context.Context, opts contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
	p.mu.Lock()
	hook := p.openHook
	p.mu.Unlock()
	if hook != nil {
		sess, err := hook(ctx, opts)
		if err != nil {
			return nil, err
		}
		p.mu.Lock()
		p.opened = append(p.opened, sess)
		p.mu.Unlock()
		return sess, nil
	}
	p.mu.Lock()
	pid := contracts.ResolveEffectiveProviderID(opts.ProviderID, opts.HarnessKind)
	p.extSeq[pid]++
	extID := opts.ExternalSessionID
	if extID == "" {
		extID = fmt.Sprintf("%s-ext-%d", pid, p.extSeq[pid])
	}
	sess := newContTestSession(pid, opts.HarnessKind, extID)
	sess.rollbackImpl = &contTestRollbackStrategy{}
	p.opened = append(p.opened, sess)
	p.mu.Unlock()
	return sess, nil
}

func (p *contTestProvider) ResolveContinuationTarget(ctx context.Context, spec contracts.ContinuationTargetSpec) (*contracts.ResolvedContinuationTarget, error) {
	p.mu.Lock()
	hook := p.resolveHook
	p.mu.Unlock()
	if hook != nil {
		return hook(ctx, spec)
	}
	pid := contracts.ResolveEffectiveProviderID(spec.ProviderID, spec.HarnessKind)
	kind := spec.HarnessKind
	if kind == corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
		kind = contracts.HarnessKindForProviderID(pid)
	}
	ns := fmt.Sprintf("%s:iso-ns", pid)
	return &contracts.ResolvedContinuationTarget{
		ProviderID:            pid,
		HarnessKind:           kind,
		ModelProvider:         spec.ModelProvider,
		ModelID:               spec.ModelID,
		NamespaceKey:          ns,
		AccountRef:            "acct-" + pid,
		RecipientDisplayLabel: fmt.Sprintf("%s · 工作账号", strings.ToUpper(pid)),
		RecipientProvider:     strings.ToUpper(pid),
		RecipientAccountAlias: "工作账号",
		RecipientFingerprint:  fmt.Sprintf("fp-%s-%s", pid, ns),
		ContextWindowTokens:   128000,
		ReservedOutputTokens:  4096,
		SystemOverheadTokens:  2048,
		SupportsImageAttach:   true,
		SupportsFileAttach:    true,
		SupportsNativeSwitch:  true,
		SupportsContinuation:  true,
		SanitizedLaunchJSON:   fmt.Sprintf(`{"provider":"%s"}`, pid),
	}, nil
}

func (p *contTestProvider) ReconcileContinuationTurn(ctx context.Context, target contracts.ContinuationReconcileTarget) (contracts.ContinuationReconcileOutcome, error) {
	p.mu.Lock()
	p.reconcileLog = append(p.reconcileLog, target)
	fn := p.reconcileFn
	p.mu.Unlock()
	if fn != nil {
		return fn(ctx, target)
	}
	return contracts.ContinuationReconcileOutcome{Status: contracts.ContinuationReconcileUnknown}, contracts.ErrUnsupported
}

func (p *contTestProvider) allOpened() []*contTestSession {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]*contTestSession(nil), p.opened...)
}

type trackingMultiTokenMCPBridge struct {
	mu      sync.Mutex
	seq     int
	active  map[string]string // token -> sessionID
	revoked []string
	issued  []string
}

func newTrackingMultiTokenMCPBridge() *trackingMultiTokenMCPBridge {
	return &trackingMultiTokenMCPBridge{
		active: make(map[string]string),
	}
}

func (b *trackingMultiTokenMCPBridge) EndpointURL() string { return "http://127.0.0.1:19999/mcp" }
func (b *trackingMultiTokenMCPBridge) IssueSession(sessionID string) (contracts.MCPBridgeSpec, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.seq++
	tok := fmt.Sprintf("tok-%s-%d", sessionID, b.seq)
	b.active[tok] = sessionID
	b.issued = append(b.issued, tok)
	return contracts.MCPBridgeSpec{
		EndpointURL: b.EndpointURL(),
		Token:       tok,
		SessionID:   sessionID,
		ServerName:  contracts.DefaultMCPBridgeServerName,
	}, nil
}
func (b *trackingMultiTokenMCPBridge) RevokeSession(sessionID string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for tok, sid := range b.active {
		if sid == sessionID {
			delete(b.active, tok)
			b.revoked = append(b.revoked, tok)
		}
	}
}
func (b *trackingMultiTokenMCPBridge) RevokeSessionIfMatch(sessionID, token string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if sid, ok := b.active[token]; ok && sid == sessionID {
		delete(b.active, token)
		b.revoked = append(b.revoked, token)
		return true
	}
	return false
}
func (b *trackingMultiTokenMCPBridge) Authenticate(token string) (string, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	sid, ok := b.active[token]
	return sid, ok
}
func (b *trackingMultiTokenMCPBridge) SetToolFilter(_ contracts.MCPToolFilterFunc) {}
func (b *trackingMultiTokenMCPBridge) Start(_ context.Context) error               { return nil }
func (b *trackingMultiTokenMCPBridge) Close(_ context.Context) error               { return nil }

type recordingSummaryStream struct {
	grpc.ServerStream
	ctx    context.Context
	frames []*corev1.ContinuationSummaryFrame
}

func (s *recordingSummaryStream) Context() context.Context { return s.ctx }
func (s *recordingSummaryStream) Send(frame *corev1.ContinuationSummaryFrame) error {
	s.frames = append(s.frames, frame)
	return nil
}

type recordingWatchStream struct {
	grpc.ServerStream
	ctx    context.Context
	mu     sync.Mutex
	frames []*corev1.SessionServerFrame
	notify chan struct{}
}

func newRecordingWatchStream(ctx context.Context) *recordingWatchStream {
	return &recordingWatchStream{
		ctx:    ctx,
		notify: make(chan struct{}, 64),
	}
}
func (s *recordingWatchStream) Context() context.Context { return s.ctx }
func (s *recordingWatchStream) Send(frame *corev1.SessionServerFrame) error {
	s.mu.Lock()
	s.frames = append(s.frames, frame)
	s.mu.Unlock()
	select {
	case s.notify <- struct{}{}:
	default:
	}
	return nil
}
func (s *recordingWatchStream) snapshot() []*corev1.SessionServerFrame {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*corev1.SessionServerFrame(nil), s.frames...)
}

func withClientCtx(ctx context.Context, clientID string) context.Context {
	return metadata.NewIncomingContext(ctx, metadata.Pairs(
		contracts.MetadataClientID, clientID,
		contracts.MetadataClientKind, "desktop",
	))
}

func openTestSQLiteStore(t *testing.T) (*storage.SQLiteStore, string) {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "verdor.db")
	st, err := storage.Open(dbPath)
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st, dbPath
}

func waitForSessionIdle(t *testing.T, pool *DaemonCorePool, sessionID string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		snap, err := pool.GetSessionSnapshot(context.Background(), &corev1.GetSessionSnapshotRequest{SessionId: sessionID})
		if err == nil && snap != nil && snap.GetSession().GetActiveTurnId() == "" {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for session %q to settle idle", sessionID)
}

// ==============================
// 1. 完整双向 Codex -> Pi (全文) -> Codex (编辑摘要) 端到端闭环
// ==============================

func TestContinuation_E2E_CodexToPiFull_ToCodexEditedSummary(t *testing.T) {
	ctx := withClientCtx(context.Background(), "client-A")
	st, _ := openTestSQLiteStore(t)
	prov := newContTestProvider()
	_, sumRunner, _ := setupDaemonSummaryRunner(t, 16000)
	sumRunner.WithClientBuilder(func(_ platformai.ResolvedModelTarget) (bamboo.BambooClient, error) {
		return &mockSummaryBambooClient{
			completeFn: func(_ context.Context, _ []bamboo.BambooMessage, _ string, _ *bamboo.RequestConfig) (*bamboo.Response, error) {
				return &bamboo.Response{
					Content: []bamboo.ContentBlock{bamboo.NewTextBlock("## 当前目标\n完成模型选择器重构\n## 已确认事项\n采用运行段模型\n## 本轮进展\nPi 已补充测试\n## 未完成与下一步\nCodex 收尾")},
					Usage:   bamboo.Usage{InputTokens: 420, OutputTokens: 110},
				}, nil
			},
		}, nil
	})

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:           st,
		Harnesses:       prov,
		RollbackFactory: harness.NewRollbackCoordinatorFactory(),
		Workspace:       &mockWorkspace{},
	}, WithContinuationSummarizer(sumRunner))
	defer func() { _ = pool.Close(context.Background()) }()

	// 1. 在 Codex 上创建会话并完成 2 轮对话（含隐藏思考与敏感密钥测试脱敏）。
	wsDir := t.TempDir()
	created, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: wsDir,
		ProviderId:    "codex",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CODEX,
		ModelProvider: "openai",
		ModelId:       "gpt-5",
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sid := created.GetSession().GetSessionId()
	codexSeg1 := prov.allOpened()[0]
	codexSeg1.onStartTurn = func(_ context.Context, s *contTestSession, in contracts.TurnInput) (contracts.TurnHandle, error) {
		go func() {
			s.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventThinkingDelta, TurnID: in.TurnID, ThinkingDelta: "SECRET_HIDDEN_THOUGHT"}
			s.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTextDelta, TurnID: in.TurnID, TextDelta: "Codex 回复：请使用 Bearer sk-ant-secret1234567890abcdef 测试方案"}
			s.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTurnSettled, TurnID: in.TurnID, TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED}
		}()
		return contracts.TurnHandle{TurnID: in.TurnID, ExternalSessionID: s.extID}, nil
	}

	turn1Resp, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cmd-1",
		Command:     &corev1.SendSessionCommandRequest_SubmitTurn{SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "第一轮：设计模型选择器"}},
	})
	if err != nil {
		t.Fatalf("turn 1: %v", err)
	}
	waitForSessionIdle(t, pool, sid)

	turn2Resp, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cmd-2",
		Command:     &corev1.SendSessionCommandRequest_SubmitTurn{SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "第二轮：确认状态机"}},
	})
	if err != nil {
		t.Fatalf("turn 2: %v", err)
	}
	waitForSessionIdle(t, pool, sid)

	// 启动 WatchSession 校验事件顺序：ContinuationCommitted -> UserTurnCommitted -> TextDelta。
	watchCtx, watchCancel := context.WithCancel(ctx)
	watchStream := newRecordingWatchStream(watchCtx)
	watchDone := make(chan error, 1)
	go func() {
		watchDone <- pool.WatchSession(&corev1.WatchSessionRequest{SessionId: sid}, watchStream)
	}()
	// 等待 WatchAttached 到达。
	time.Sleep(50 * time.Millisecond)

	// 2. 第一跳：Codex -> Pi (FULL_TRANSCRIPT)。
	prep1, err := pool.PrepareContinuation(ctx, &corev1.PrepareContinuationRequest{
		SessionId: sid,
		Target: &corev1.ContinuationTargetRef{
			ProviderId:    "pi",
			HarnessKind:   corev1.HarnessKind_HARNESS_KIND_PI,
			ModelProvider: "anthropic",
			ModelId:       "claude-sonnet-4-5",
		},
		DraftCharCount: 20,
	})
	if err != nil {
		t.Fatalf("PrepareContinuation 1: %v", err)
	}
	if prep1.GetReason() != corev1.ContinuationReason_CONTINUATION_REASON_CROSS_PROVIDER {
		t.Fatalf("expected CROSS_PROVIDER, got %v", prep1.GetReason())
	}
	if prep1.GetIncludedTurnCount() != 2 || !prep1.GetFullTranscriptAvailable() || !prep1.GetSummaryAvailable() {
		t.Fatalf("unexpected prep1: turns=%d full=%v sum=%v", prep1.GetIncludedTurnCount(), prep1.GetFullTranscriptAvailable(), prep1.GetSummaryAvailable())
	}
	if prep1.GetEmptyDraftSuggestion() == "" {
		t.Fatalf("expected non-empty empty_draft_suggestion")
	}

	// 验证 ReadContinuationPreview 客户端绑定隔离。
	if _, err := pool.ReadContinuationPreview(withClientCtx(context.Background(), "client-B"), &corev1.ReadContinuationPreviewRequest{
		PreviewId: prep1.GetPreviewId(),
	}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition for mismatched client, got %v", err)
	}
	previewPage, err := pool.ReadContinuationPreview(ctx, &corev1.ReadContinuationPreviewRequest{
		PreviewId: prep1.GetPreviewId(),
		PageSize:  10,
	})
	if err != nil {
		t.Fatalf("ReadContinuationPreview: %v", err)
	}
	if len(previewPage.GetRecords()) < 4 || previewPage.GetExclusions().GetHiddenThinkingCount() == 0 || previewPage.GetExclusions().GetRedactedSecretCount() == 0 {
		t.Fatalf("expected purified records with hidden thinking & secret redactions, got %+v", previewPage)
	}

	commit1, err := pool.CommitContinuation(ctx, &corev1.CommitContinuationRequest{
		SessionId:                           sid,
		PreviewId:                           prep1.GetPreviewId(),
		OperationId:                         "op-hop-1",
		Mode:                                corev1.ContinuationMode_CONTINUATION_MODE_FULL_TRANSCRIPT,
		ConfirmedHistoryVersion:             prep1.GetHistoryVersion(),
		ConfirmedPurifiedContentSha256:      prep1.GetPurifiedContentSha256(),
		ConfirmedTargetRecipientFingerprint: prep1.GetTargetRecipient().GetRecipientFingerprint(),
		Prompt:                              "按刚才的方案补测试",
	})
	if err != nil {
		t.Fatalf("CommitContinuation 1: %v", err)
	}
	if commit1.GetOperation().GetPhase() != corev1.ContinuationPhase_CONTINUATION_PHASE_COMMITTED {
		t.Fatalf("expected COMMITTED, got %+v", commit1.GetOperation())
	}
	turn3ID := commit1.GetOperation().GetTargetTurnId()
	waitForSessionIdle(t, pool, sid)

	// 验证 Pi 收到的首轮输入包含净化历史 + 新指令，且不含隐藏思考与明文密钥。
	opened := prov.allOpened()
	if len(opened) != 2 {
		t.Fatalf("expected 2 opened harness sessions, got %d", len(opened))
	}
	piSeg2 := opened[1]
	piInputs := piSeg2.recordedInputs()
	if len(piInputs) != 1 {
		t.Fatalf("expected 1 input to pi seg2, got %d", len(piInputs))
	}
	if !strings.Contains(piInputs[0].Prompt, "第一轮：设计模型选择器") ||
		!strings.Contains(piInputs[0].Prompt, "按刚才的方案补测试") ||
		strings.Contains(piInputs[0].Prompt, "SECRET_HIDDEN_THOUGHT") ||
		strings.Contains(piInputs[0].Prompt, "sk-ant-secret1234567890abcdef") {
		t.Fatalf("unexpected pi first-turn prompt: %s", piInputs[0].Prompt)
	}

	// 验证 WatchSession 帧序：ContinuationCommitted 严格早于 UserTurnCommitted，且早于 Pi 的 TextDelta。
	watchCancel()
	<-watchDone
	var idxCont, idxUser, idxDelta = -1, -1, -1
	for i, f := range watchStream.snapshot() {
		if f.GetContinuationCommitted() != nil && idxCont < 0 {
			idxCont = i
		}
		if f.GetUserTurnCommitted() != nil && f.GetTurnId() == turn3ID && idxUser < 0 {
			idxUser = i
		}
		if f.GetTextDelta() != nil && f.GetTurnId() == turn3ID && idxDelta < 0 {
			idxDelta = i
		}
	}
	if idxCont < 0 || idxUser < 0 || idxDelta < 0 || !(idxCont < idxUser && idxUser < idxDelta) {
		t.Fatalf("expected strict frame order ContinuationCommitted(%d) < UserTurnCommitted(%d) < TextDelta(%d)", idxCont, idxUser, idxDelta)
	}

	// 在 Pi 上再跑第 4 轮（验证常规 SubmitTurn 自动登记 session_turn_segments）。
	turn4Resp, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:         sid,
		ClientCmdId:       "cmd-4",
		ExpectedSegmentId: 2,
		Command:           &corev1.SendSessionCommandRequest_SubmitTurn{SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "第四轮：Pi 继续完善"}},
	})
	if err != nil {
		t.Fatalf("turn 4 on pi: %v", err)
	}
	waitForSessionIdle(t, pool, sid)

	// 3. 第二跳：Pi -> Codex (SUMMARY，且用户手工编辑摘要)。
	prep2, err := pool.PrepareContinuation(ctx, &corev1.PrepareContinuationRequest{
		SessionId:         sid,
		ExpectedSegmentId: 2,
		Target: &corev1.ContinuationTargetRef{
			ProviderId:    "codex",
			HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CODEX,
			ModelProvider: "openai",
			ModelId:       "gpt-5-codex",
		},
		DraftCharCount: 12,
	})
	if err != nil {
		t.Fatalf("PrepareContinuation 2: %v", err)
	}

	sumStream := &recordingSummaryStream{ctx: ctx}
	if err := pool.GenerateContinuationSummary(&corev1.GenerateContinuationSummaryRequest{
		PreviewId:                            prep2.GetPreviewId(),
		SummaryRequestId:                     "sum-req-hop2",
		ConfirmedSummaryRecipientFingerprint: prep2.GetSummaryRecipient().GetRecipientFingerprint(),
	}, sumStream); err != nil {
		t.Fatalf("GenerateContinuationSummary: %v", err)
	}
	if len(sumStream.frames) == 0 || !sumStream.frames[len(sumStream.frames)-1].GetDone() || sumStream.frames[len(sumStream.frames)-1].GetFinalSummaryText() == "" {
		t.Fatalf("expected completed summary stream, got %+v", sumStream.frames)
	}

	editedSummary := "## 当前目标\n用户手工编辑版摘要：仅保留核心方案\n## 未完成与下一步\n请 Codex 执行最终收尾"
	commit2, err := pool.CommitContinuation(ctx, &corev1.CommitContinuationRequest{
		SessionId:                           sid,
		PreviewId:                           prep2.GetPreviewId(),
		OperationId:                         "op-hop-2",
		Mode:                                corev1.ContinuationMode_CONTINUATION_MODE_SUMMARY,
		ConfirmedHistoryVersion:             prep2.GetHistoryVersion(),
		ConfirmedPurifiedContentSha256:      prep2.GetPurifiedContentSha256(),
		ConfirmedTargetRecipientFingerprint: prep2.GetTargetRecipient().GetRecipientFingerprint(),
		ConfirmedSummaryText:                editedSummary,
		Prompt:                              "请执行最终收尾",
	})
	if err != nil {
		t.Fatalf("CommitContinuation 2: %v", err)
	}
	if commit2.GetOperation().GetPhase() != corev1.ContinuationPhase_CONTINUATION_PHASE_COMMITTED {
		t.Fatalf("expected COMMITTED on hop 2, got %+v", commit2.GetOperation())
	}
	turn5ID := commit2.GetOperation().GetTargetTurnId()
	waitForSessionIdle(t, pool, sid)

	// 验证 Codex 段 3 仅收到编辑版摘要 + 新指令，无嵌套旧接续包、无原文。
	opened = prov.allOpened()
	if len(opened) != 3 {
		t.Fatalf("expected 3 opened harness sessions, got %d", len(opened))
	}
	codexSeg3 := opened[2]
	c3Inputs := codexSeg3.recordedInputs()
	if len(c3Inputs) != 1 {
		t.Fatalf("expected 1 input to codex seg3, got %d", len(c3Inputs))
	}
	if !strings.Contains(c3Inputs[0].Prompt, "用户手工编辑版摘要：仅保留核心方案") ||
		!strings.Contains(c3Inputs[0].Prompt, "请执行最终收尾") ||
		strings.Contains(c3Inputs[0].Prompt, "第一轮：设计模型选择器") ||
		strings.Count(c3Inputs[0].Prompt, "<verdor_continuation_context") != 1 {
		t.Fatalf("unexpected codex seg3 prompt (must contain edited summary only, no nesting): %s", c3Inputs[0].Prompt)
	}

	// 验证快照、分页、三段归属、两条永久标记、messages 表零接续包装。
	snap, err := pool.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: sid})
	if err != nil {
		t.Fatalf("GetSessionSnapshot: %v", err)
	}
	if snap.GetSession().GetSessionId() != sid ||
		snap.GetSession().GetActiveSegmentId() != 3 ||
		snap.GetSession().GetSegmentCount() != 3 ||
		snap.GetSession().GetProviderId() != "codex" ||
		snap.GetSession().GetModelId() != "gpt-5-codex" {
		t.Fatalf("unexpected final session summary: %+v", snap.GetSession())
	}
	if len(snap.GetContinuationMarkers()) != 2 {
		t.Fatalf("expected 2 continuation markers, got %d", len(snap.GetContinuationMarkers()))
	}
	if snap.GetContinuationMarkers()[0].GetMode() != corev1.ContinuationMode_CONTINUATION_MODE_FULL_TRANSCRIPT ||
		snap.GetContinuationMarkers()[1].GetMode() != corev1.ContinuationMode_CONTINUATION_MODE_SUMMARY ||
		snap.GetContinuationMarkers()[1].GetConfirmedSummaryText() != editedSummary {
		t.Fatalf("unexpected markers: %+v", snap.GetContinuationMarkers())
	}

	page, err := pool.ListSessionMessages(ctx, &corev1.ListSessionMessagesRequest{SessionId: sid, Limit: 50})
	if err != nil {
		t.Fatalf("ListSessionMessages: %v", err)
	}
	if len(page.GetContinuationMarkers()) != 2 {
		t.Fatalf("expected 2 continuation markers in ListSessionMessages, got %d", len(page.GetContinuationMarkers()))
	}
	for _, m := range page.GetMessages() {
		for _, blk := range m.GetBlocks() {
			if strings.Contains(blk.GetText().GetText(), "<verdor_continuation_context") {
				t.Fatalf("platform messages table must NEVER persist continuation wrapper: %s", blk.GetText().GetText())
			}
		}
	}

	// 验证 5 个轮次的段归属准确无误。
	checkTurnSeg := func(tid string, wantSeg uint64, wantProv string) {
		t.Helper()
		ts, gErr := st.GetTurnSegment(ctx, sid, tid)
		if gErr != nil || ts == nil || ts.SegmentID != wantSeg || ts.ProviderID != wantProv {
			t.Fatalf("turn %s expected seg=%d prov=%s, got %+v err=%v", tid, wantSeg, wantProv, ts, gErr)
		}
	}
	checkTurnSeg(turn1Resp.GetTurnId(), 1, "codex")
	checkTurnSeg(turn2Resp.GetTurnId(), 1, "codex")
	checkTurnSeg(turn3ID, 2, "pi")
	checkTurnSeg(turn4Resp.GetTurnId(), 2, "pi")
	checkTurnSeg(turn5ID, 3, "codex")
}

// ==============================
// 2. 并发竞争、幂等与冲突校验、以及 opening_target 取消语义
// ==============================

func TestContinuation_Concurrency_Idempotency_And_Cancel(t *testing.T) {
	ctx := withClientCtx(context.Background(), "client-1")
	st, _ := openTestSQLiteStore(t)
	prov := newContTestProvider()
	pool := NewDaemonCorePool(CorePoolConfig{
		Store:     st,
		Harnesses: prov,
		Workspace: &mockWorkspace{},
	})
	defer func() { _ = pool.Close(context.Background()) }()

	created, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: t.TempDir(),
		ProviderId:    "codex",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CODEX,
		ModelId:       "gpt-5",
	})
	if err != nil {
		t.Fatal(err)
	}
	sid := created.GetSession().GetSessionId()
	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "init-1",
		Command:     &corev1.SendSessionCommandRequest_SubmitTurn{SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "hello"}},
	}); err != nil {
		t.Fatal(err)
	}
	waitForSessionIdle(t, pool, sid)

	prep, err := pool.PrepareContinuation(ctx, &corev1.PrepareContinuationRequest{
		SessionId: sid,
		Target:    &corev1.ContinuationTargetRef{ProviderId: "pi", HarnessKind: corev1.HarnessKind_HARNESS_KIND_PI, ModelId: "claude-sonnet"},
	})
	if err != nil {
		t.Fatal(err)
	}

	// 阻塞第一个 OpenSession，验证并发第二个新请求立即返回 SESSION_BUSY。
	openStarted := make(chan struct{})
	releaseOpen := make(chan struct{})
	prov.openHook = func(oCtx context.Context, opts contracts.OpenSessionOptions) (*contTestSession, error) {
		close(openStarted)
		select {
		case <-releaseOpen:
			return newContTestSession("pi", corev1.HarnessKind_HARNESS_KIND_PI, "pi-ext-concurrent"), nil
		case <-oCtx.Done():
			return nil, oCtx.Err()
		}
	}

	req1 := &corev1.CommitContinuationRequest{
		SessionId:                           sid,
		PreviewId:                           prep.GetPreviewId(),
		OperationId:                         "op-race-1",
		Mode:                                corev1.ContinuationMode_CONTINUATION_MODE_FULL_TRANSCRIPT,
		ConfirmedHistoryVersion:             prep.GetHistoryVersion(),
		ConfirmedPurifiedContentSha256:      prep.GetPurifiedContentSha256(),
		ConfirmedTargetRecipientFingerprint: prep.GetTargetRecipient().GetRecipientFingerprint(),
		Prompt:                              "first commit",
	}

	firstDone := make(chan struct {
		resp *corev1.CommitContinuationResponse
		err  error
	}, 1)
	go func() {
		resp, err := pool.CommitContinuation(ctx, req1)
		firstDone <- struct {
			resp *corev1.CommitContinuationResponse
			err  error
		}{resp, err}
	}()

	<-openStarted

	// 并发请求 2（不同 operation_id）必须被 SESSION_BUSY 拒绝。
	req2 := &corev1.CommitContinuationRequest{
		SessionId:                           sid,
		PreviewId:                           prep.GetPreviewId(),
		OperationId:                         "op-race-2",
		Mode:                                corev1.ContinuationMode_CONTINUATION_MODE_FULL_TRANSCRIPT,
		ConfirmedHistoryVersion:             prep.GetHistoryVersion(),
		ConfirmedPurifiedContentSha256:      prep.GetPurifiedContentSha256(),
		ConfirmedTargetRecipientFingerprint: prep.GetTargetRecipient().GetRecipientFingerprint(),
		Prompt:                              "second commit",
	}
	_, busyErr := pool.CommitContinuation(ctx, req2)
	if status.Code(busyErr) != codes.FailedPrecondition || !strings.Contains(busyErr.Error(), "SESSION_BUSY") {
		t.Fatalf("expected SESSION_BUSY FailedPrecondition, got %v", busyErr)
	}

	// 同 operation_id 不同载荷必须被 IDEMPOTENCY_CONFLICT 拒绝。
	reqConflict := &corev1.CommitContinuationRequest{
		SessionId:                           sid,
		PreviewId:                           prep.GetPreviewId(),
		OperationId:                         "op-race-1",
		Mode:                                corev1.ContinuationMode_CONTINUATION_MODE_FULL_TRANSCRIPT,
		ConfirmedHistoryVersion:             prep.GetHistoryVersion(),
		ConfirmedPurifiedContentSha256:      prep.GetPurifiedContentSha256(),
		ConfirmedTargetRecipientFingerprint: prep.GetTargetRecipient().GetRecipientFingerprint(),
		Prompt:                              "MUTATED PAYLOAD",
	}
	_, conflictErr := pool.CommitContinuation(ctx, reqConflict)
	if status.Code(conflictErr) != codes.AlreadyExists || !strings.Contains(conflictErr.Error(), "IDEMPOTENCY_CONFLICT") {
		t.Fatalf("expected IDEMPOTENCY_CONFLICT AlreadyExists, got %v", conflictErr)
	}

	// 放行第一个请求完成提交。
	close(releaseOpen)
	res1 := <-firstDone
	if res1.err != nil || res1.resp.GetOperation().GetPhase() != corev1.ContinuationPhase_CONTINUATION_PHASE_COMMITTED {
		t.Fatalf("first commit failed: resp=%+v err=%v", res1.resp, res1.err)
	}
	waitForSessionIdle(t, pool, sid)

	// 双击同 operation_id + 同载荷：幂等返回已提交状态（含 Marker），绝不重复打开目标会话。
	dupResp, dupErr := pool.CommitContinuation(ctx, req1)
	if dupErr != nil {
		t.Fatalf("idempotent retry failed: %v", dupErr)
	}
	if dupResp.GetOperation().GetPhase() != corev1.ContinuationPhase_CONTINUATION_PHASE_COMMITTED ||
		dupResp.GetOperation().GetMarker() == nil ||
		dupResp.GetOperation().GetTargetSegmentId() != 2 {
		t.Fatalf("unexpected idempotent response: %+v", dupResp.GetOperation())
	}
	if len(prov.allOpened()) != 2 {
		t.Fatalf("idempotent retry must not open extra harness session, opened=%d", len(prov.allOpened()))
	}

	// 测试 opening_target 阶段 CancelContinuation：取消在途建会、释放发送权、保留源段 2。
	prepCancel, err := pool.PrepareContinuation(ctx, &corev1.PrepareContinuationRequest{
		SessionId:         sid,
		ExpectedSegmentId: 2,
		Target:            &corev1.ContinuationTargetRef{ProviderId: "codex", HarnessKind: corev1.HarnessKind_HARNESS_KIND_CODEX, ModelId: "gpt-5"},
	})
	if err != nil {
		t.Fatal(err)
	}
	cancelOpenStarted := make(chan struct{})
	prov.openHook = func(oCtx context.Context, _ contracts.OpenSessionOptions) (*contTestSession, error) {
		close(cancelOpenStarted)
		<-oCtx.Done()
		return nil, oCtx.Err()
	}
	cancelCommitDone := make(chan *corev1.CommitContinuationResponse, 1)
	go func() {
		r, _ := pool.CommitContinuation(ctx, &corev1.CommitContinuationRequest{
			SessionId:                           sid,
			PreviewId:                           prepCancel.GetPreviewId(),
			OperationId:                         "op-cancel-opening",
			Mode:                                corev1.ContinuationMode_CONTINUATION_MODE_FULL_TRANSCRIPT,
			ConfirmedHistoryVersion:             prepCancel.GetHistoryVersion(),
			ConfirmedPurifiedContentSha256:      prepCancel.GetPurifiedContentSha256(),
			ConfirmedTargetRecipientFingerprint: prepCancel.GetTargetRecipient().GetRecipientFingerprint(),
			Prompt:                              "will cancel",
		})
		cancelCommitDone <- r
	}()
	<-cancelOpenStarted

	cancelResp, err := pool.CancelContinuation(ctx, &corev1.CancelContinuationRequest{
		SessionId:   sid,
		OperationId: "op-cancel-opening",
	})
	if err != nil {
		t.Fatalf("CancelContinuation: %v", err)
	}
	if cancelResp.GetPhase() != corev1.ContinuationPhase_CONTINUATION_PHASE_CANCELLED || !cancelResp.GetReleased() {
		t.Fatalf("expected CANCELLED & released=true, got %+v", cancelResp)
	}
	<-cancelCommitDone
	prov.openHook = nil

	// 验证源段 2 仍保持唯一活跃且可正常发言。
	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:         sid,
		ClientCmdId:       "after-cancel-turn",
		ExpectedSegmentId: 2,
		Command:           &corev1.SendSessionCommandRequest_SubmitTurn{SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "still on pi"}},
	}); err != nil {
		t.Fatalf("expected source segment 2 to remain usable after cancel: %v", err)
	}
	waitForSessionIdle(t, pool, sid)
}

// ==============================
// 3. 源段迟到事件隔离与精确吊销旧 MCP Token
// ==============================

func TestContinuation_StaleSourceEventsDropped_And_OldMCPTokenRevoked(t *testing.T) {
	ctx := withClientCtx(context.Background(), "client-iso")
	st, _ := openTestSQLiteStore(t)
	prov := newContTestProvider()
	bridge := newTrackingMultiTokenMCPBridge()

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:     st,
		Harnesses: prov,
		Workspace: &mockWorkspace{},
	}, WithMCPBridge(bridge))
	defer func() { _ = pool.Close(context.Background()) }()

	created, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: t.TempDir(),
		ProviderId:    "codex",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CODEX,
		ModelId:       "gpt-5",
	})
	if err != nil {
		t.Fatal(err)
	}
	sid := created.GetSession().GetSessionId()
	oldCodex := prov.allOpened()[0]

	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "c1",
		Command:     &corev1.SendSessionCommandRequest_SubmitTurn{SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "hello"}},
	}); err != nil {
		t.Fatal(err)
	}
	waitForSessionIdle(t, pool, sid)

	bridge.mu.Lock()
	oldToken := bridge.issued[0]
	bridge.mu.Unlock()

	prep, err := pool.PrepareContinuation(ctx, &corev1.PrepareContinuationRequest{
		SessionId: sid,
		Target:    &corev1.ContinuationTargetRef{ProviderId: "pi", HarnessKind: corev1.HarnessKind_HARNESS_KIND_PI, ModelId: "claude-sonnet"},
	})
	if err != nil {
		t.Fatal(err)
	}

	// 让 Pi 保持运行中状态，方便在切段后向旧 Codex 通道注入迟到事件。
	piFinish := make(chan struct{})
	prov.openHook = func(_ context.Context, opts contracts.OpenSessionOptions) (*contTestSession, error) {
		s := newContTestSession("pi", corev1.HarnessKind_HARNESS_KIND_PI, "pi-ext-iso")
		s.onStartTurn = func(_ context.Context, sess *contTestSession, in contracts.TurnInput) (contracts.TurnHandle, error) {
			go func() {
				sess.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTurnAccepted, TurnID: in.TurnID}
				sess.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTextDelta, TurnID: in.TurnID, TextDelta: "Pi clean output"}
				<-piFinish
				sess.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTurnSettled, TurnID: in.TurnID, TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED}
			}()
			return contracts.TurnHandle{TurnID: in.TurnID, ExternalSessionID: sess.extID}, nil
		}
		return s, nil
	}

	commitResp, err := pool.CommitContinuation(ctx, &corev1.CommitContinuationRequest{
		SessionId:                           sid,
		PreviewId:                           prep.GetPreviewId(),
		OperationId:                         "op-iso-1",
		Mode:                                corev1.ContinuationMode_CONTINUATION_MODE_FULL_TRANSCRIPT,
		ConfirmedHistoryVersion:             prep.GetHistoryVersion(),
		ConfirmedPurifiedContentSha256:      prep.GetPurifiedContentSha256(),
		ConfirmedTargetRecipientFingerprint: prep.GetTargetRecipient().GetRecipientFingerprint(),
		Prompt:                              "switch to pi",
	})
	if err != nil {
		t.Fatal(err)
	}
	newTurnID := commitResp.GetOperation().GetTargetTurnId()

	// 校验旧 MCP Token 被精确吊销，新段 MCP Token 依然有效。
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if _, ok := bridge.Authenticate(oldToken); !ok {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if _, ok := bridge.Authenticate(oldToken); ok {
		t.Fatalf("old source segment MCP token %q must be revoked", oldToken)
	}
	bridge.mu.Lock()
	if len(bridge.issued) < 2 {
		bridge.mu.Unlock()
		t.Fatalf("expected 2 issued MCP tokens, got %d", len(bridge.issued))
	}
	newToken := bridge.issued[1]
	bridge.mu.Unlock()
	if gotSID, ok := bridge.Authenticate(newToken); !ok || gotSID != sid {
		t.Fatalf("new segment MCP token %q must remain valid", newToken)
	}

	// 向已切走的旧 Codex 通道灌入迟到文本与伪结算事件，必须被 (segmentID, harnessGen) 丢弃。
	oldCodex.events <- contracts.CanonicalEvent{
		Kind:      contracts.CanonicalEventTextDelta,
		TurnID:    newTurnID,
		TextDelta: "POISON_LATE_CODEX_DELTA",
	}
	oldCodex.events <- contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventTurnSettled,
		TurnID:     newTurnID,
		TurnStatus: corev1.TurnStatus_TURN_STATUS_FAILED,
	}
	time.Sleep(80 * time.Millisecond)

	// 放行 Pi 正常结算，断言新段输出零污染且状态为 COMPLETED。
	close(piFinish)
	waitForSessionIdle(t, pool, sid)

	snap, err := pool.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: sid})
	if err != nil {
		t.Fatal(err)
	}
	if snap.GetSession().GetTurnStatus() != corev1.TurnStatus_TURN_STATUS_COMPLETED {
		t.Fatalf("expected COMPLETED status (late FAILED must be dropped), got %v", snap.GetSession().GetTurnStatus())
	}
	for _, m := range snap.GetMessages() {
		for _, blk := range m.GetBlocks() {
			if strings.Contains(blk.GetText().GetText(), "POISON_LATE_CODEX_DELTA") {
				t.Fatalf("late source event polluted new segment message: %s", blk.GetText().GetText())
			}
		}
	}
}

// ==============================
// 4. 四大崩溃点恢复 + 只读核对态保护
// ==============================

func TestContinuation_FourCrashPoints_And_ReadOnlyCorruptRecovery(t *testing.T) {
	ctx := withClientCtx(context.Background(), "client-crash")
	wsDir := t.TempDir()

	// --- 崩溃点 1：opening_target 建会后、dispatching 前崩溃 ---
	t.Run("crash_point_1_opening_target_cleanup", func(t *testing.T) {
		st, _ := openTestSQLiteStore(t)
		prov1 := newContTestProvider()
		pool1 := NewDaemonCorePool(CorePoolConfig{Store: st, Harnesses: prov1, Workspace: &mockWorkspace{}})
		created, err := pool1.CreateSession(ctx, &corev1.CreateSessionRequest{
			WorkspaceRoot: wsDir,
			ProviderId:    "codex",
			HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CODEX,
			ModelId:       "gpt-5",
		})
		if err != nil {
			t.Fatal(err)
		}
		sid := created.GetSession().GetSessionId()
		_ = pool1.Close(context.Background())

		// 模拟进程在 PrepareContinuationSegmentTx 后（含外部句柄）、UpdateContinuationDispatchingTx 前崩溃。
		if _, err := st.PrepareContinuationSegmentTx(ctx, contracts.PrepareContinuationSegmentParams{
			SessionID:        sid,
			ExpectedSourceID: 0,
			InitialNamespace: "codex:ns1",
			TargetSegment: contracts.SessionSegmentRecord{
				SessionID:         sid,
				ProviderID:        "pi",
				HarnessKind:       corev1.HarnessKind_HARNESS_KIND_PI,
				ModelID:           "claude-sonnet",
				NamespaceKey:      "pi:ns2",
				ExternalSessionID: "pi-orphan-cp1",
			},
			Operation: contracts.ContinuationOperationRecord{
				SessionID:           sid,
				OperationID:         "op-cp1",
				Mode:                corev1.ContinuationMode_CONTINUATION_MODE_FULL_TRANSCRIPT,
				RequestDigestSHA256: "digest-cp1",
				Phase:               corev1.ContinuationPhase_CONTINUATION_PHASE_OPENING_TARGET,
				TargetTurnID:        "turn-cp1",
			},
			TimestampUnixMs: time.Now().UnixMilli(),
		}); err != nil {
			t.Fatal(err)
		}

		// 重启新 Pool 触发启动恢复。
		pool2 := NewDaemonCorePool(CorePoolConfig{Store: st, Harnesses: newContTestProvider(), Workspace: &mockWorkspace{}})
		defer func() { _ = pool2.Close(context.Background()) }()

		gotOp, err := pool2.GetContinuation(ctx, &corev1.GetContinuationRequest{SessionId: sid, OperationId: "op-cp1"})
		if err != nil || gotOp.GetOperation().GetPhase() != corev1.ContinuationPhase_CONTINUATION_PHASE_FAILED {
			t.Fatalf("expected op-cp1 recovered to FAILED, got %+v err=%v", gotOp, err)
		}
		segs, err := st.ListSessionSegments(ctx, sid)
		if err != nil || len(segs) != 2 || segs[0].State != contracts.SessionSegmentStateActive || segs[1].State != contracts.SessionSegmentStateIsolated {
			t.Fatalf("expected seg1=active seg2=isolated, got %+v err=%v", segs, err)
		}
		purges, err := st.ListDueExternalPurges(ctx, time.Now().Add(time.Minute).UnixMilli(), 10)
		if err != nil {
			t.Fatal(err)
		}
		foundOrphan := false
		for _, p := range purges {
			if p.ExternalSessionID == "pi-orphan-cp1" && p.NamespaceKey == "pi:ns2" {
				foundOrphan = true
			}
		}
		if !foundOrphan {
			t.Fatalf("expected orphan handle pi-orphan-cp1 queued for purge, got %+v", purges)
		}
	})

	// --- 崩溃点 2：dispatching 持久化后崩溃，重启核对确认 not_received 且零自动重投 ---
	t.Run("crash_point_2_dispatching_reconcile_not_received", func(t *testing.T) {
		st, _ := openTestSQLiteStore(t)
		prov1 := newContTestProvider()
		pool1 := NewDaemonCorePool(CorePoolConfig{Store: st, Harnesses: prov1, Workspace: &mockWorkspace{}})
		created, err := pool1.CreateSession(ctx, &corev1.CreateSessionRequest{
			WorkspaceRoot: wsDir,
			ProviderId:    "codex",
			HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CODEX,
			ModelId:       "gpt-5",
		})
		if err != nil {
			t.Fatal(err)
		}
		sid := created.GetSession().GetSessionId()
		_ = pool1.Close(context.Background())

		if _, err := st.PrepareContinuationSegmentTx(ctx, contracts.PrepareContinuationSegmentParams{
			SessionID:        sid,
			ExpectedSourceID: 0,
			InitialNamespace: "codex:ns1",
			TargetSegment: contracts.SessionSegmentRecord{
				SessionID:    sid,
				ProviderID:   "pi",
				HarnessKind:  corev1.HarnessKind_HARNESS_KIND_PI,
				ModelID:      "claude-sonnet",
				NamespaceKey: "pi:ns2",
			},
			Operation: contracts.ContinuationOperationRecord{
				SessionID:           sid,
				OperationID:         "op-cp2",
				Mode:                corev1.ContinuationMode_CONTINUATION_MODE_FULL_TRANSCRIPT,
				RequestDigestSHA256: "digest-cp2",
				Phase:               corev1.ContinuationPhase_CONTINUATION_PHASE_OPENING_TARGET,
				TargetTurnID:        "turn-cp2",
			},
			TimestampUnixMs: time.Now().UnixMilli(),
		}); err != nil {
			t.Fatal(err)
		}
		if err := st.UpdateContinuationDispatchingTx(ctx, sid, "op-cp2", 2, "pi-disp-cp2", "", "{}", "turn-cp2", time.Now().UnixMilli()); err != nil {
			t.Fatal(err)
		}

		prov2 := newContTestProvider()
		prov2.reconcileFn = func(_ context.Context, _ contracts.ContinuationReconcileTarget) (contracts.ContinuationReconcileOutcome, error) {
			return contracts.ContinuationReconcileOutcome{Status: contracts.ContinuationReconcileNotReceived}, nil
		}
		pool2 := NewDaemonCorePool(CorePoolConfig{Store: st, Harnesses: prov2, Workspace: &mockWorkspace{}})
		defer func() { _ = pool2.Close(context.Background()) }()

		if len(prov2.allOpened()) != 0 {
			t.Fatalf("recovery MUST NOT auto-reopen or resend StartTurn, opened=%d", len(prov2.allOpened()))
		}
		gotOp, err := pool2.GetContinuation(ctx, &corev1.GetContinuationRequest{SessionId: sid, OperationId: "op-cp2"})
		if err != nil || gotOp.GetOperation().GetPhase() != corev1.ContinuationPhase_CONTINUATION_PHASE_FAILED {
			t.Fatalf("expected op-cp2 FAILED after not_received reconcile, got %+v err=%v", gotOp, err)
		}
	})

	// --- 崩溃点 3：发后回执丢失（流 EOF）-> 零自动重发 -> reconcile_required -> abandon_reconcile 隔离释放 ---
	t.Run("crash_point_3_lost_ack_reconcile_required_and_abandon", func(t *testing.T) {
		st, _ := openTestSQLiteStore(t)
		prov := newContTestProvider()
		prov.reconcileFn = func(_ context.Context, _ contracts.ContinuationReconcileTarget) (contracts.ContinuationReconcileOutcome, error) {
			return contracts.ContinuationReconcileOutcome{Status: contracts.ContinuationReconcileUnknown}, nil
		}
		pool := NewDaemonCorePool(
			CorePoolConfig{Store: st, Harnesses: prov, Workspace: &mockWorkspace{}},
			WithContinuationAcceptTimeout(200*time.Millisecond),
		)
		defer func() { _ = pool.Close(context.Background()) }()

		created, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
			WorkspaceRoot: wsDir,
			ProviderId:    "codex",
			HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CODEX,
			ModelId:       "gpt-5",
		})
		if err != nil {
			t.Fatal(err)
		}
		sid := created.GetSession().GetSessionId()
		if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
			SessionId:   sid,
			ClientCmdId: "cp3-t1",
			Command:     &corev1.SendSessionCommandRequest_SubmitTurn{SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "cp3 init"}},
		}); err != nil {
			t.Fatal(err)
		}
		waitForSessionIdle(t, pool, sid)

		prep, err := pool.PrepareContinuation(ctx, &corev1.PrepareContinuationRequest{
			SessionId: sid,
			Target:    &corev1.ContinuationTargetRef{ProviderId: "pi", HarnessKind: corev1.HarnessKind_HARNESS_KIND_PI, ModelId: "claude-sonnet"},
		})
		if err != nil {
			t.Fatal(err)
		}

		// 模拟 StartTurn 发出后网络/流直接 EOF，回执丢失。
		var piCand *contTestSession
		prov.openHook = func(_ context.Context, _ contracts.OpenSessionOptions) (*contTestSession, error) {
			piCand = newContTestSession("pi", corev1.HarnessKind_HARNESS_KIND_PI, "pi-lost-ack-cp3")
			piCand.onStartTurn = func(_ context.Context, s *contTestSession, _ contracts.TurnInput) (contracts.TurnHandle, error) {
				s.closeEvents()
				return contracts.TurnHandle{}, io.EOF
			}
			return piCand, nil
		}

		commitResp, err := pool.CommitContinuation(ctx, &corev1.CommitContinuationRequest{
			SessionId:                           sid,
			PreviewId:                           prep.GetPreviewId(),
			OperationId:                         "op-cp3",
			Mode:                                corev1.ContinuationMode_CONTINUATION_MODE_FULL_TRANSCRIPT,
			ConfirmedHistoryVersion:             prep.GetHistoryVersion(),
			ConfirmedPurifiedContentSha256:      prep.GetPurifiedContentSha256(),
			ConfirmedTargetRecipientFingerprint: prep.GetTargetRecipient().GetRecipientFingerprint(),
			Prompt:                              "do not resend me",
		})
		if err != nil {
			t.Fatalf("CommitContinuation cp3 returned error instead of RECONCILE_REQUIRED op: %v", err)
		}
		if commitResp.GetOperation().GetPhase() != corev1.ContinuationPhase_CONTINUATION_PHASE_RECONCILE_REQUIRED {
			t.Fatalf("expected RECONCILE_REQUIRED, got %+v", commitResp.GetOperation())
		}
		if piCand.startTurnCalls() != 1 {
			t.Fatalf("MUST NEVER auto-resend StartTurn, calls=%d", piCand.startTurnCalls())
		}

		// 验证 GetSessionSnapshot 暴露 ActiveContinuation 与 SessionSummary.PendingContinuationId。
		snap, err := pool.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: sid})
		if err != nil {
			t.Fatal(err)
		}
		if snap.GetActiveContinuation() == nil ||
			snap.GetActiveContinuation().GetPhase() != corev1.ContinuationPhase_CONTINUATION_PHASE_RECONCILE_REQUIRED ||
			snap.GetSession().GetPendingContinuationId() != "op-cp3" ||
			snap.GetSession().GetContinuationState() != corev1.ContinuationPhase_CONTINUATION_PHASE_RECONCILE_REQUIRED {
			t.Fatalf("snapshot missing reconcile_required projection: snap=%+v sess=%+v", snap.GetActiveContinuation(), snap.GetSession())
		}

		// reconcile_required 期间禁止发送新轮次。
		if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
			SessionId:         sid,
			ClientCmdId:       "blocked-during-reconcile",
			ExpectedSegmentId: 1,
			Command:           &corev1.SendSessionCommandRequest_SubmitTurn{SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "blocked"}},
		}); status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("expected FailedPrecondition during reconcile_required, got %v", err)
		}

		// 不传 abandon_reconcile=true 不会释放。
		notAbandoned, err := pool.CancelContinuation(ctx, &corev1.CancelContinuationRequest{
			SessionId:        sid,
			OperationId:      "op-cp3",
			AbandonReconcile: false,
		})
		if err != nil || notAbandoned.GetReleased() || notAbandoned.GetPhase() != corev1.ContinuationPhase_CONTINUATION_PHASE_RECONCILE_REQUIRED {
			t.Fatalf("expected not released without abandon_reconcile, got %+v err=%v", notAbandoned, err)
		}

		// 传 abandon_reconcile=true：隔离候选段、收敛为 CANCELLED、释放发送权且绝不入队销毁未知远端句柄。
		abandoned, err := pool.CancelContinuation(ctx, &corev1.CancelContinuationRequest{
			SessionId:        sid,
			OperationId:      "op-cp3",
			AbandonReconcile: true,
		})
		if err != nil || !abandoned.GetReleased() || abandoned.GetPhase() != corev1.ContinuationPhase_CONTINUATION_PHASE_CANCELLED {
			t.Fatalf("expected CANCELLED & released=true on abandon_reconcile, got %+v err=%v", abandoned, err)
		}
		purges, _ := st.ListDueExternalPurges(ctx, time.Now().Add(time.Minute).UnixMilli(), 50)
		for _, p := range purges {
			if p.ExternalSessionID == "pi-lost-ack-cp3" {
				t.Fatalf("unknown remote handle pi-lost-ack-cp3 must NOT be purged on abandon_reconcile")
			}
		}

		// 释放后源段 1 恢复正常对话。
		prov.openHook = nil
		if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
			SessionId:         sid,
			ClientCmdId:       "resume-after-abandon",
			ExpectedSegmentId: 1,
			Command:           &corev1.SendSessionCommandRequest_SubmitTurn{SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "back on codex"}},
		}); err != nil {
			t.Fatalf("source segment should accept turn after abandon_reconcile: %v", err)
		}
		waitForSessionIdle(t, pool, sid)
	})

	// --- 崩溃点 4：原子提交后、广播前重启重连，快照与 WatchSession(after_seq) 完整补齐 ---
	t.Run("crash_point_4_post_commit_reconnect_replay", func(t *testing.T) {
		st, _ := openTestSQLiteStore(t)
		prov1 := newContTestProvider()
		pool1 := NewDaemonCorePool(CorePoolConfig{Store: st, Harnesses: prov1, Workspace: &mockWorkspace{}})
		created, err := pool1.CreateSession(ctx, &corev1.CreateSessionRequest{
			WorkspaceRoot: wsDir,
			ProviderId:    "codex",
			HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CODEX,
			ModelId:       "gpt-5",
		})
		if err != nil {
			t.Fatal(err)
		}
		sid := created.GetSession().GetSessionId()
		if _, err := pool1.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
			SessionId:   sid,
			ClientCmdId: "cp4-t1",
			Command:     &corev1.SendSessionCommandRequest_SubmitTurn{SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "before switch"}},
		}); err != nil {
			t.Fatal(err)
		}
		waitForSessionIdle(t, pool1, sid)

		snapBefore, err := pool1.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: sid})
		if err != nil {
			t.Fatal(err)
		}
		preSwitchSeq := snapBefore.GetLatestSeq()

		prep, err := pool1.PrepareContinuation(ctx, &corev1.PrepareContinuationRequest{
			SessionId: sid,
			Target:    &corev1.ContinuationTargetRef{ProviderId: "pi", HarnessKind: corev1.HarnessKind_HARNESS_KIND_PI, ModelId: "claude-sonnet"},
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := pool1.CommitContinuation(ctx, &corev1.CommitContinuationRequest{
			SessionId:                           sid,
			PreviewId:                           prep.GetPreviewId(),
			OperationId:                         "op-cp4",
			Mode:                                corev1.ContinuationMode_CONTINUATION_MODE_FULL_TRANSCRIPT,
			ConfirmedHistoryVersion:             prep.GetHistoryVersion(),
			ConfirmedPurifiedContentSha256:      prep.GetPurifiedContentSha256(),
			ConfirmedTargetRecipientFingerprint: prep.GetTargetRecipient().GetRecipientFingerprint(),
			Prompt:                              "after switch",
		}); err != nil {
			t.Fatal(err)
		}
		waitForSessionIdle(t, pool1, sid)
		_ = pool1.Close(context.Background())

		// 模拟重启后全新 DaemonCorePool 重连拉取快照与 WatchSession(after_seq=preSwitchSeq)。
		pool2 := NewDaemonCorePool(CorePoolConfig{Store: st, Harnesses: newContTestProvider(), Workspace: &mockWorkspace{}})
		defer func() { _ = pool2.Close(context.Background()) }()

		snapAfter, err := pool2.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: sid})
		if err != nil {
			t.Fatal(err)
		}
		if len(snapAfter.GetContinuationMarkers()) != 1 || snapAfter.GetSession().GetActiveSegmentId() != 2 {
			t.Fatalf("post-restart snapshot missing marker/active segment: %+v", snapAfter)
		}

		wCtx, wCancel := context.WithTimeout(ctx, 200*time.Millisecond)
		defer wCancel()
		wStream := newRecordingWatchStream(wCtx)
		_ = pool2.WatchSession(&corev1.WatchSessionRequest{SessionId: sid, AfterSeq: preSwitchSeq}, wStream)

		sawCommitted := false
		sawUserTurn := false
		for _, f := range wStream.snapshot() {
			if f.GetContinuationCommitted() != nil {
				sawCommitted = true
			}
			if f.GetUserTurnCommitted() != nil && f.GetUserTurnCommitted().GetPrompt() == "after switch" {
				sawUserTurn = true
			}
		}
		if !sawCommitted || !sawUserTurn {
			t.Fatalf("WatchSession replay after restart missing events: sawCommitted=%v sawUserTurn=%v", sawCommitted, sawUserTurn)
		}
	})

	// --- 异常库缺失唯一 active 段 -> 只读核对态拒绝一切写操作 ---
	t.Run("corrupt_missing_active_segment_readonly", func(t *testing.T) {
		st, dbPath := openTestSQLiteStore(t)
		pool1 := NewDaemonCorePool(CorePoolConfig{Store: st, Harnesses: newContTestProvider(), Workspace: &mockWorkspace{}})
		created, err := pool1.CreateSession(ctx, &corev1.CreateSessionRequest{
			WorkspaceRoot: wsDir,
			ProviderId:    "codex",
			HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CODEX,
			ModelId:       "gpt-5",
		})
		if err != nil {
			t.Fatal(err)
		}
		sid := created.GetSession().GetSessionId()
		_ = pool1.Close(context.Background())

		// 人为制造损坏库：存在已建段但全部 closed（0 个 active 段）。
		rawDB, err := sql.Open("sqlite", dbPath)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = rawDB.Close() }()
		if _, err := rawDB.Exec(`INSERT INTO session_segments (
			session_id, segment_id, prev_segment_id, provider_id, harness_kind,
			namespace_key, state, created_unix_ms
		) VALUES (?, 1, 0, 'codex', 6, 'codex:corrupt', 'closed', ?)`, sid, time.Now().UnixMilli()); err != nil {
			t.Fatal(err)
		}

		pool2 := NewDaemonCorePool(CorePoolConfig{Store: st, Harnesses: newContTestProvider(), Workspace: &mockWorkspace{}})
		defer func() { _ = pool2.Close(context.Background()) }()

		// 写命令必须被只读核对态拒绝。
		_, writeErr := pool2.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
			SessionId:         sid,
			ClientCmdId:       "ro-write",
			ExpectedSegmentId: 1,
			Command:           &corev1.SendSessionCommandRequest_SubmitTurn{SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "must reject"}},
		})
		if status.Code(writeErr) != codes.FailedPrecondition {
			t.Fatalf("expected FailedPrecondition in read-only mode, got %v", writeErr)
		}
		// 只读快照仍可正常查询。
		if _, err := pool2.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: sid}); err != nil {
			t.Fatalf("read-only snapshot should still succeed: %v", err)
		}
	})
}

// ==============================
// 5. 段内回退成功 vs 跨段回退被明确拒绝
// ==============================

func TestContinuation_IntraSegmentRollbackSucceeds_CrossSegmentRejected(t *testing.T) {
	ctx := withClientCtx(context.Background(), "client-rb")
	st, _ := openTestSQLiteStore(t)
	prov := newContTestProvider()
	pool := NewDaemonCorePool(CorePoolConfig{
		Store:           st,
		Harnesses:       prov,
		RollbackFactory: harness.NewRollbackCoordinatorFactory(),
		Workspace:       &mockWorkspace{},
	})
	defer func() { _ = pool.Close(context.Background()) }()

	created, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: t.TempDir(),
		ProviderId:    "codex",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CODEX,
		ModelId:       "gpt-5",
	})
	if err != nil {
		t.Fatal(err)
	}
	sid := created.GetSession().GetSessionId()

	// Segment 1: Turn 1 (Codex)
	t1Resp, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "rb-t1",
		Command:     &corev1.SendSessionCommandRequest_SubmitTurn{SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "seg1 turn1"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	waitForSessionIdle(t, pool, sid)

	// Switch to Segment 2 (Pi): Turn 2
	prep, err := pool.PrepareContinuation(ctx, &corev1.PrepareContinuationRequest{
		SessionId: sid,
		Target:    &corev1.ContinuationTargetRef{ProviderId: "pi", HarnessKind: corev1.HarnessKind_HARNESS_KIND_PI, ModelId: "claude-sonnet"},
	})
	if err != nil {
		t.Fatal(err)
	}
	cResp, err := pool.CommitContinuation(ctx, &corev1.CommitContinuationRequest{
		SessionId:                           sid,
		PreviewId:                           prep.GetPreviewId(),
		OperationId:                         "op-rb-1",
		Mode:                                corev1.ContinuationMode_CONTINUATION_MODE_FULL_TRANSCRIPT,
		ConfirmedHistoryVersion:             prep.GetHistoryVersion(),
		ConfirmedPurifiedContentSha256:      prep.GetPurifiedContentSha256(),
		ConfirmedTargetRecipientFingerprint: prep.GetTargetRecipient().GetRecipientFingerprint(),
		Prompt:                              "seg2 turn2",
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = cResp.GetOperation().GetTargetTurnId()
	waitForSessionIdle(t, pool, sid)

	// Segment 2: Turn 3 (Pi)
	t3Resp, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:         sid,
		ClientCmdId:       "rb-t3",
		ExpectedSegmentId: 2,
		Command:           &corev1.SendSessionCommandRequest_SubmitTurn{SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "seg2 turn3"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	waitForSessionIdle(t, pool, sid)

	// 1. 跨段回退（指定段 1 的 turn1）-> 必须明确拒绝！
	_, crossErr1 := pool.RollbackSession(ctx, &corev1.RollbackSessionRequest{
		SessionId:    sid,
		TargetTurnId: t1Resp.GetTurnId(),
		Mode:         corev1.RollbackMode_ROLLBACK_MODE_CONVERSATION_ONLY,
	})
	if status.Code(crossErr1) != codes.FailedPrecondition || !strings.Contains(crossErr1.Error(), "无法直接回退到切换渠道之前的轮次") {
		t.Fatalf("expected cross-segment rollback rejection by target_turn_id, got %v", crossErr1)
	}

	// 2. 跨段回退（steps=3 越过切换边界）-> 必须明确拒绝！
	_, crossErr2 := pool.RollbackSession(ctx, &corev1.RollbackSessionRequest{
		SessionId: sid,
		Steps:     3,
		Mode:      corev1.RollbackMode_ROLLBACK_MODE_CONVERSATION_ONLY,
	})
	if status.Code(crossErr2) != codes.FailedPrecondition || !strings.Contains(crossErr2.Error(), "无法直接回退到切换渠道之前的轮次") {
		t.Fatalf("expected cross-segment rollback rejection by steps, got %v", crossErr2)
	}

	// 3. 段内回退（回退段 2 的 turn3）-> 必须成功！
	rbResp, err := pool.RollbackSession(ctx, &corev1.RollbackSessionRequest{
		SessionId:    sid,
		TargetTurnId: t3Resp.GetTurnId(),
		Mode:         corev1.RollbackMode_ROLLBACK_MODE_CONVERSATION_ONLY,
	})
	if err != nil {
		t.Fatalf("intra-segment rollback failed: %v", err)
	}
	if rbResp.GetRolledBackTurns() != 1 || rbResp.GetRestoredPrompt() != "seg2 turn3" {
		t.Fatalf("unexpected intra-segment rollback response: %+v", rbResp)
	}
}

// ==============================
// 6. 旧客户端 expected_segment_id = 0 兼容与跨段写拦截
// ==============================

func TestContinuation_LegacyClientExpectedSegmentGuard(t *testing.T) {
	ctx := withClientCtx(context.Background(), "client-legacy")
	st, _ := openTestSQLiteStore(t)
	prov := newContTestProvider()
	pool := NewDaemonCorePool(CorePoolConfig{
		Store:     st,
		Harnesses: prov,
		Workspace: &mockWorkspace{},
	})
	defer func() { _ = pool.Close(context.Background()) }()

	created, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: t.TempDir(),
		ProviderId:    "codex",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CODEX,
		ModelId:       "gpt-5",
	})
	if err != nil {
		t.Fatal(err)
	}
	sid := created.GetSession().GetSessionId()

	// 未切段会话：旧客户端 expected_segment_id=0 100% 放行。
	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:         sid,
		ClientCmdId:       "legacy-ok-1",
		ExpectedSegmentId: 0,
		Command:           &corev1.SendSessionCommandRequest_SubmitTurn{SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "legacy turn 1"}},
	}); err != nil {
		t.Fatalf("legacy client expected_segment_id=0 should succeed on unsegmented session: %v", err)
	}
	waitForSessionIdle(t, pool, sid)

	// 切换至 Pi（segment_count 变为 2）。
	prep, err := pool.PrepareContinuation(ctx, &corev1.PrepareContinuationRequest{
		SessionId: sid,
		Target:    &corev1.ContinuationTargetRef{ProviderId: "pi", HarnessKind: corev1.HarnessKind_HARNESS_KIND_PI, ModelId: "claude-sonnet"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.CommitContinuation(ctx, &corev1.CommitContinuationRequest{
		SessionId:                           sid,
		PreviewId:                           prep.GetPreviewId(),
		OperationId:                         "op-legacy-switch",
		Mode:                                corev1.ContinuationMode_CONTINUATION_MODE_FULL_TRANSCRIPT,
		ConfirmedHistoryVersion:             prep.GetHistoryVersion(),
		ConfirmedPurifiedContentSha256:      prep.GetPurifiedContentSha256(),
		ConfirmedTargetRecipientFingerprint: prep.GetTargetRecipient().GetRecipientFingerprint(),
		Prompt:                              "switched to pi",
	}); err != nil {
		t.Fatal(err)
	}
	waitForSessionIdle(t, pool, sid)

	// 已切段会话：旧客户端 expected_segment_id=0 写命令必须被拒绝！
	_, errZero := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:         sid,
		ClientCmdId:       "legacy-blocked",
		ExpectedSegmentId: 0,
		Command:           &corev1.SendSessionCommandRequest_SubmitTurn{SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "must reject"}},
	})
	if status.Code(errZero) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition for legacy expected_segment_id=0 after switch, got %v", errZero)
	}

	// 过期段号 expected_segment_id=1 也必须被拒绝！
	_, errStale := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:         sid,
		ClientCmdId:       "stale-seg-blocked",
		ExpectedSegmentId: 1,
		Command:           &corev1.SendSessionCommandRequest_SubmitTurn{SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "must reject"}},
	})
	if status.Code(errStale) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition for stale expected_segment_id=1, got %v", errStale)
	}

	// 携带最新段号 expected_segment_id=2 放行！
	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:         sid,
		ClientCmdId:       "current-seg-ok",
		ExpectedSegmentId: 2,
		Command:           &corev1.SendSessionCommandRequest_SubmitTurn{SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "ok on seg 2"}},
	}); err != nil {
		t.Fatalf("expected success with current expected_segment_id=2, got %v", err)
	}
	waitForSessionIdle(t, pool, sid)
}

// ==============================
// 7. 删除三段会话全段命名空间发件箱 + ExternalPurgeWorker 活跃段防误删校验
// ==============================

type recordingStoragePurger struct {
	mu      sync.Mutex
	targets []contracts.HarnessStoragePurgeTarget
}

func (r *recordingStoragePurger) PurgeExternalSession(_ context.Context, target contracts.HarnessStoragePurgeTarget) error {
	r.mu.Lock()
	r.targets = append(r.targets, target)
	r.mu.Unlock()
	return nil
}

func TestContinuation_DeleteMultiSegmentPurges_And_PurgeWorkerActiveOwnerGuard(t *testing.T) {
	ctx := withClientCtx(context.Background(), "client-purge")
	st, _ := openTestSQLiteStore(t)
	prov := newContTestProvider()

	// 构造三段：Codex:42 (codex:iso-ns) -> Pi:42 (pi:iso-ns) -> Codex:87 (codex:iso-ns)。
	// 故意让 Codex 与 Pi 共用裸 ID "42"，验证按 (namespace_key, handle) 精确区分而不误去重！
	openIdx := 0
	prov.openHook = func(_ context.Context, opts contracts.OpenSessionOptions) (*contTestSession, error) {
		openIdx++
		switch openIdx {
		case 1:
			return newContTestSession("codex", corev1.HarnessKind_HARNESS_KIND_CODEX, "42"), nil
		case 2:
			return newContTestSession("pi", corev1.HarnessKind_HARNESS_KIND_PI, "42"), nil
		case 3:
			return newContTestSession("codex", corev1.HarnessKind_HARNESS_KIND_CODEX, "87"), nil
		default:
			return newContTestSession(opts.ProviderID, opts.HarnessKind, fmt.Sprintf("other-%d", openIdx)), nil
		}
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:     st,
		Harnesses: prov,
		Workspace: &mockWorkspace{},
	})
	defer func() { _ = pool.Close(context.Background()) }()

	wsDir := t.TempDir()
	created, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: wsDir,
		ProviderId:    "codex",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CODEX,
		ModelId:       "gpt-5",
	})
	if err != nil {
		t.Fatal(err)
	}
	sid := created.GetSession().GetSessionId()
	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "p-t1",
		Command:     &corev1.SendSessionCommandRequest_SubmitTurn{SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "seg1"}},
	}); err != nil {
		t.Fatal(err)
	}
	waitForSessionIdle(t, pool, sid)

	// Seg 1 (codex:42) -> Seg 2 (pi:42)
	prep1, err := pool.PrepareContinuation(ctx, &corev1.PrepareContinuationRequest{
		SessionId: sid,
		Target:    &corev1.ContinuationTargetRef{ProviderId: "pi", HarnessKind: corev1.HarnessKind_HARNESS_KIND_PI, ModelId: "claude-sonnet"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.CommitContinuation(ctx, &corev1.CommitContinuationRequest{
		SessionId:                           sid,
		PreviewId:                           prep1.GetPreviewId(),
		OperationId:                         "op-purge-1",
		Mode:                                corev1.ContinuationMode_CONTINUATION_MODE_FULL_TRANSCRIPT,
		ConfirmedHistoryVersion:             prep1.GetHistoryVersion(),
		ConfirmedPurifiedContentSha256:      prep1.GetPurifiedContentSha256(),
		ConfirmedTargetRecipientFingerprint: prep1.GetTargetRecipient().GetRecipientFingerprint(),
		Prompt:                              "seg2",
	}); err != nil {
		t.Fatal(err)
	}
	waitForSessionIdle(t, pool, sid)

	// Seg 2 (pi:42) -> Seg 3 (codex:87)
	prep2, err := pool.PrepareContinuation(ctx, &corev1.PrepareContinuationRequest{
		SessionId:         sid,
		ExpectedSegmentId: 2,
		Target:            &corev1.ContinuationTargetRef{ProviderId: "codex", HarnessKind: corev1.HarnessKind_HARNESS_KIND_CODEX, ModelId: "gpt-5"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.CommitContinuation(ctx, &corev1.CommitContinuationRequest{
		SessionId:                           sid,
		PreviewId:                           prep2.GetPreviewId(),
		OperationId:                         "op-purge-2",
		Mode:                                corev1.ContinuationMode_CONTINUATION_MODE_FULL_TRANSCRIPT,
		ConfirmedHistoryVersion:             prep2.GetHistoryVersion(),
		ConfirmedPurifiedContentSha256:      prep2.GetPurifiedContentSha256(),
		ConfirmedTargetRecipientFingerprint: prep2.GetTargetRecipient().GetRecipientFingerprint(),
		Prompt:                              "seg3",
	}); err != nil {
		t.Fatal(err)
	}
	waitForSessionIdle(t, pool, sid)

	// 删除三段会话（未配置 fast purger，因此 3 条任务全部保留在 pending_external_purges 中）。
	if _, err := pool.DeleteSession(ctx, &corev1.DeleteSessionRequest{SessionId: sid}); err != nil {
		t.Fatalf("DeleteSession: %v", err)
	}

	due, err := st.ListDueExternalPurges(ctx, time.Now().Add(time.Minute).UnixMilli(), 20)
	if err != nil {
		t.Fatal(err)
	}
	if len(due) != 3 {
		t.Fatalf("expected 3 independent namespaced purge tasks, got %d: %+v", len(due), due)
	}
	wantDedup := map[string]bool{
		"codex:iso-ns\x0042": false,
		"pi:iso-ns\x0042":    false,
		"codex:iso-ns\x0087": false,
	}
	for _, item := range due {
		if _, ok := wantDedup[item.DedupKey]; !ok {
			t.Fatalf("unexpected purge dedup key %q (item=%+v)", item.DedupKey, item)
		}
		wantDedup[item.DedupKey] = true
	}
	for k, seen := range wantDedup {
		if !seen {
			t.Fatalf("missing expected purge dedup key %q", k)
		}
	}

	// 现在创建另一活跃会话 S2，并让其活跃段重新绑定句柄 (codex:iso-ns, "87")，
	// 验证 ExternalPurgeWorker.DrainOnce 绝不误杀已被活跃段绑定的 "87"，同时正常清理 42(codex) 与 42(pi) 并结清全部 3 条任务！
	sess2 := &contracts.SessionRecord{
		SessionID:         "sess-rebound-owner",
		Title:             "rebound",
		WorkspaceRoot:     wsDir,
		EffectiveCWD:      wsDir,
		HarnessKind:       corev1.HarnessKind_HARNESS_KIND_CODEX,
		ProviderID:        "codex",
		ExternalSessionID: "87",
		CreatedUnixMs:     time.Now().UnixMilli(),
		UpdatedUnixMs:     time.Now().UnixMilli(),
	}
	if err := st.CreateSession(ctx, sess2); err != nil {
		t.Fatal(err)
	}
	if _, err := st.PrepareContinuationSegmentTx(ctx, contracts.PrepareContinuationSegmentParams{
		SessionID:        sess2.SessionID,
		ExpectedSourceID: 0,
		InitialNamespace: "codex:iso-ns",
		TargetSegment: contracts.SessionSegmentRecord{
			SessionID:    sess2.SessionID,
			ProviderID:   "pi",
			HarnessKind:  corev1.HarnessKind_HARNESS_KIND_PI,
			NamespaceKey: "pi:iso-ns",
		},
		Operation: contracts.ContinuationOperationRecord{
			SessionID:           sess2.SessionID,
			OperationID:         "op-bind-87",
			Mode:                corev1.ContinuationMode_CONTINUATION_MODE_FULL_TRANSCRIPT,
			RequestDigestSHA256: "digest-bind-87",
			Phase:               corev1.ContinuationPhase_CONTINUATION_PHASE_OPENING_TARGET,
		},
		TimestampUnixMs: time.Now().UnixMilli(),
	}); err != nil {
		t.Fatal(err)
	}

	recPurger := &recordingStoragePurger{}
	worker := harness.NewExternalPurgeWorker(st, recPurger)
	completed := worker.DrainOnce(ctx)
	if completed != 3 {
		t.Fatalf("expected all 3 purge tasks settled (2 purged + 1 skipped-owned), got %d", completed)
	}

	// 断言仅物理销毁了 codex/42 与 pi/42，绝对没有物理销毁已被 S2 活跃段绑定的 codex/87！
	if len(recPurger.targets) != 2 {
		t.Fatalf("expected exactly 2 physical PurgeExternalSession calls (skipping active-owned 87), got %d: %+v", len(recPurger.targets), recPurger.targets)
	}
	for _, tgt := range recPurger.targets {
		if tgt.ExternalSessionID == "87" {
			t.Fatalf("ExternalPurgeWorker MUST NOT physically delete handle 87 owned by an active segment!")
		}
	}

	// 发件箱应已全部结清。
	remaining, err := st.ListDueExternalPurges(ctx, time.Now().Add(time.Hour).UnixMilli(), 20)
	if err != nil {
		t.Fatal(err)
	}
	if len(remaining) != 0 {
		t.Fatalf("expected empty purge outbox after DrainOnce, got %d", len(remaining))
	}
}
