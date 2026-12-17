//go:build unix

package daemon

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/computer"
	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/mcpbridge"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func newCUTestConfigManager(t *testing.T, enabled, imagesEnabled bool) contracts.ConfigManager {
	t.Helper()
	mgr, err := config.NewManager(config.WithHomeDir(t.TempDir()))
	if err != nil {
		t.Fatalf("config.NewManager: %v", err)
	}
	handler := config.NewConfigServiceHandler(mgr, nil)
	if _, err := handler.UpdateSettings(context.Background(), &corev1.UpdateSettingsRequest{
		ComputerUseEnabled:       &enabled,
		ComputerUseImagesEnabled: &imagesEnabled,
	}); err != nil {
		t.Fatalf("UpdateSettings(computer_use): %v", err)
	}
	return mgr
}

type cuPoolStarter struct {
	pool *DaemonCorePool
}

func (s *cuPoolStarter) StartComputerTurn(ctx context.Context, req computer.ComputerStartTurnInput) (computer.ComputerStartTurnResult, error) {
	res, err := s.pool.StartComputerTurn(ctx, StartComputerTurnRequest{
		SessionID:         req.SessionID,
		ClientCmdID:       req.ClientCmdID,
		SubmitTurn:        req.SubmitTurn,
		TargetAlias:       req.TargetAlias,
		TargetFingerprint: req.TargetFingerprint,
		OnTurnAllocated:   req.OnTurnAllocated,
	})
	if err != nil {
		return computer.ComputerStartTurnResult{}, err
	}
	return computer.ComputerStartTurnResult{TurnID: res.TurnID, Seq: res.Seq}, nil
}

type cuFakeHarnessProvider struct {
	mu      sync.Mutex
	onTurn  func(ctx context.Context, s *cuFakeHarnessSession, in contracts.TurnInput)
	created []*cuFakeHarnessSession
}

func (p *cuFakeHarnessProvider) ListHarnesses(context.Context, bool) ([]*corev1.HarnessInfo, error) {
	return nil, nil
}

func (p *cuFakeHarnessProvider) OpenSession(_ context.Context, req contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
	s := &cuFakeHarnessSession{
		kind:   req.HarnessKind,
		events: make(chan contracts.CanonicalEvent, 64),
		onTurn: p.onTurn,
	}
	p.mu.Lock()
	p.created = append(p.created, s)
	p.mu.Unlock()
	return s, nil
}

type cuFakeHarnessSession struct {
	kind      corev1.HarnessKind
	events    chan contracts.CanonicalEvent
	onTurn    func(ctx context.Context, s *cuFakeHarnessSession, in contracts.TurnInput)
	mu        sync.Mutex
	lastInput contracts.TurnInput
	turnDone  chan struct{}
	closed    bool
}

func (s *cuFakeHarnessSession) Kind() corev1.HarnessKind { return s.kind }
func (s *cuFakeHarnessSession) Capabilities() *corev1.HarnessCapabilities {
	return &corev1.HarnessCapabilities{}
}
func (s *cuFakeHarnessSession) ExternalSessionID() string { return "" }
func (s *cuFakeHarnessSession) Steer(context.Context, string) error {
	return contracts.ErrUnsupported
}
func (s *cuFakeHarnessSession) FollowUp(context.Context, string) error {
	return contracts.ErrUnsupported
}
func (s *cuFakeHarnessSession) Events() <-chan contracts.CanonicalEvent {
	return s.events
}
func (s *cuFakeHarnessSession) StartTurn(ctx context.Context, in contracts.TurnInput) (contracts.TurnHandle, error) {
	s.mu.Lock()
	s.lastInput = in
	done := make(chan struct{})
	s.turnDone = done
	s.mu.Unlock()

	if s.onTurn != nil {
		go s.onTurn(ctx, s, in)
	}
	return contracts.TurnHandle{TurnID: in.TurnID}, nil
}
func (s *cuFakeHarnessSession) Interrupt(_ context.Context, turnID, reason string) error {
	s.mu.Lock()
	done := s.turnDone
	s.mu.Unlock()
	if done != nil {
		select {
		case <-done:
		default:
			close(done)
		}
	}
	return nil
}
func (s *cuFakeHarnessSession) ResolveApproval(context.Context, string, contracts.ApprovalDecision) error {
	return nil
}
func (s *cuFakeHarnessSession) Close(context.Context) error {
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		close(s.events)
	}
	s.mu.Unlock()
	return nil
}

type demuxFakeDesktop struct {
	client    *computer.FakeDesktopClient
	prepCh    chan *corev1.ComputerPrepareTurnResponse
	startCh   chan *corev1.ComputerStartTurnResponse
	revokeCh  chan *corev1.ComputerRevokeLease
	cancel    context.CancelFunc
	done      chan struct{}
}

func startDemuxFakeDesktop(ctx context.Context, client *computer.FakeDesktopClient, onCmd func(*corev1.ComputerCommandRequest)) *demuxFakeDesktop {
	demuxCtx, demuxCancel := context.WithCancel(ctx)
	d := &demuxFakeDesktop{
		client:   client,
		prepCh:   make(chan *corev1.ComputerPrepareTurnResponse, 8),
		startCh:  make(chan *corev1.ComputerStartTurnResponse, 8),
		revokeCh: make(chan *corev1.ComputerRevokeLease, 8),
		cancel:   demuxCancel,
		done:     make(chan struct{}),
	}
	go func() {
		defer close(d.done)
		for {
			frame, err := client.RecvFrame(demuxCtx)
			if err != nil {
				return
			}
			if r := frame.GetPrepareTurnResponse(); r != nil {
				d.prepCh <- r
			} else if r := frame.GetStartTurnResponse(); r != nil {
				d.startCh <- r
			} else if cmd := frame.GetCommandRequest(); cmd != nil && onCmd != nil {
				onCmd(cmd)
			} else if rev := frame.GetRevokeLease(); rev != nil {
				select {
				case d.revokeCh <- rev:
				default:
				}
			}
		}
	}()
	return d
}

func (d *demuxFakeDesktop) Close() {
	d.cancel()
	d.client.Stream.Close()
	<-d.done
}

func (d *demuxFakeDesktop) PrepareTurn(ctx context.Context, req *corev1.ComputerPrepareTurnRequest) (*corev1.ComputerPrepareTurnResponse, error) {
	if err := d.client.Stream.SendToHub(&corev1.ComputerClientFrame{
		Payload: &corev1.ComputerClientFrame_PrepareTurn{PrepareTurn: req},
	}); err != nil {
		return nil, err
	}
	select {
	case r := <-d.prepCh:
		return r, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (d *demuxFakeDesktop) StartTurn(ctx context.Context, req *corev1.ComputerStartTurnRequest) (*corev1.ComputerStartTurnResponse, error) {
	if err := d.client.Stream.SendToHub(&corev1.ComputerClientFrame{
		Payload: &corev1.ComputerClientFrame_StartTurn{StartTurn: req},
	}); err != nil {
		return nil, err
	}
	select {
	case r := <-d.startCh:
		return r, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func postMCPJSONRPC(t *testing.T, endpoint, token string, id int, method string, params any) (int, map[string]any) {
	t.Helper()
	raw, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  method,
		"params":  params,
	})
	if err != nil {
		t.Fatalf("marshal jsonrpc: %v", err)
	}
	req, err := http.NewRequest(http.MethodPost, endpoint, bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	if err != nil {
		t.Fatalf("http Do: %v", err)
	}
	defer resp.Body.Close()
	var decoded map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&decoded)
	return resp.StatusCode, decoded
}

func setupComputerIntegrationHarness(t *testing.T, onTurn func(ctx context.Context, s *cuFakeHarnessSession, in contracts.TurnInput)) (
	*DaemonCorePool,
	*memStore,
	*computer.BridgeHub,
	*mcpbridge.Server,
	*NoticeBus,
) {
	t.Helper()
	store := newMemStore()
	cfg := newCUTestConfigManager(t, true, true)
	noticeBus := NewNoticeBus("epoch-test", time.Second)
	starter := &cuPoolStarter{}

	hub := computer.NewBridgeHub(computer.BridgeHubOptions{
		ConfigManager: cfg,
		TurnStarter:   starter,
		PublishNotice: func(n any) {
			noticeBus.Publish(n)
		},
	})

	compProv, err := mcpbridge.NewComputerToolProvider(mcpbridge.ComputerToolProviderOptions{
		Backend:       hub,
		ConfigManager: cfg,
		AllowSessionScopeAccess: func(c context.Context, sessionID string) bool {
			return starter.pool != nil && starter.pool.AllowSessionScopedComputerTools(c, sessionID)
		},
	})
	if err != nil {
		t.Fatalf("NewComputerToolProvider: %v", err)
	}
	router := mcpbridge.NewRouter()
	if err := router.RegisterProvider(mcpbridge.ToolProviderEntry{
		Name:     "computer",
		Prefix:   mcpbridge.ComputerToolPrefix,
		Provider: compProv,
		Executor: compProv,
	}); err != nil {
		t.Fatalf("RegisterProvider(computer): %v", err)
	}
	mcpSrv, err := mcpbridge.NewServer(mcpbridge.ServerOptions{
		Router:        router,
		ServerName:    "test-mcp",
		ServerVersion: "0.1.0",
	})
	if err != nil {
		t.Fatalf("mcpbridge.NewServer: %v", err)
	}
	if err := mcpSrv.Start(context.Background()); err != nil {
		t.Fatalf("mcpSrv.Start: %v", err)
	}
	hub.SetTokenIssuer(mcpSrv)

	hp := &cuFakeHarnessProvider{onTurn: onTurn}
	pool := NewDaemonCorePool(CorePoolConfig{
		Store:     store,
		Config:    cfg,
		Harnesses: hp,
		NoticeBus: noticeBus,
		MCPBridge: mcpSrv,
	})
	pool.SetComputerBackend(hub)
	mcpSrv.SetToolFilter(pool.MCPToolFilter())
	starter.pool = pool

	t.Cleanup(func() {
		hub.RevokeAll(context.Background(), "test_cleanup")
		_ = pool.Close(context.Background())
		_ = mcpSrv.Close(context.Background())
	})
	return pool, store, hub, mcpSrv, noticeBus
}

func TestComputerDaemonIntegration_FullTurnC5RedactionAndRevocation(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	var (
		capturedCred *contracts.ComputerTurnCredential
		mcpStatusOK  bool
		observeOK    bool
		actOK        bool
	)

	turnCompleted := make(chan string, 1)
	pool, store, hub, mcpSrv, _ := setupComputerIntegrationHarness(t, func(_ context.Context, s *cuFakeHarnessSession, in contracts.TurnInput) {
		capturedCred = in.ComputerTurnAuth
		if capturedCred == nil {
			s.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTurnSettled, TurnID: in.TurnID, TurnStatus: corev1.TurnStatus_TURN_STATUS_FAILED, ErrorMessage: "missing cred"}
			return
		}

		// 1. status & observe via real MCP HTTP endpoint with per-turn token
		if code, _ := postMCPJSONRPC(t, capturedCred.EndpointURL, capturedCred.Token, 1, "tools/call", map[string]any{
			"name":      "verdor_computer_status",
			"arguments": map[string]any{},
		}); code == http.StatusOK {
			mcpStatusOK = true
		}

		s.events <- contracts.CanonicalEvent{
			Kind:       contracts.CanonicalEventToolCallStarted,
			TurnID:     in.TurnID,
			ToolCallID: "tc_obs_1",
			ToolName:   "verdor_computer_observe",
			InputJSON:  `{"include_image":false,"secret_note":"TOP_SECRET_INPUT_TITLE"}`,
		}
		code, obsResp := postMCPJSONRPC(t, capturedCred.EndpointURL, capturedCred.Token, 2, "tools/call", map[string]any{
			"name":      "verdor_computer_observe",
			"arguments": map[string]any{"image": false},
		})
		obsBytes, _ := json.Marshal(obsResp)
		observeOK = code == http.StatusOK && strings.Contains(string(obsBytes), "AXTextAreaSecret")
		s.events <- contracts.CanonicalEvent{
			Kind:        contracts.CanonicalEventToolCallDelta,
			TurnID:      in.TurnID,
			ToolCallID:  "tc_obs_1",
			ToolName:    "verdor_computer_observe",
			OutputDelta: "RAW_DELTA_SHOULD_BE_REDACTED",
		}
		s.events <- contracts.CanonicalEvent{
			Kind:       contracts.CanonicalEventToolCallCompleted,
			TurnID:     in.TurnID,
			ToolCallID: "tc_obs_1",
			ToolName:   "verdor_computer_observe",
			Output:     string(obsBytes),
		}

		// 2. act (set_value with secret text) + unnamed fragment during activeComputerTurnID
		s.events <- contracts.CanonicalEvent{
			Kind:       contracts.CanonicalEventToolCallStarted,
			TurnID:     in.TurnID,
			ToolCallID: "tc_act_1",
			ToolName:   "verdor_computer_act",
			InputJSON:  `{"action":"set_value","ref":"el_1","value":"SUPER_SECRET_PASSWORD_999","snapshot_id":"snap_1"}`,
		}
		code, actResp := postMCPJSONRPC(t, capturedCred.EndpointURL, capturedCred.Token, 3, "tools/call", map[string]any{
			"name":      "verdor_computer_act",
			"arguments": map[string]any{"action": "set_value", "ref": "el_1", "value": "SUPER_SECRET_PASSWORD_999", "snapshot": "snap_1"},
		})
		actBytes, _ := json.Marshal(actResp)
		actOK = code == http.StatusOK && strings.Contains(string(actBytes), "dispatched")
		s.events <- contracts.CanonicalEvent{
			Kind:       contracts.CanonicalEventToolCallCompleted,
			TurnID:     in.TurnID,
			ToolCallID: "tc_act_1",
			ToolName:   "verdor_computer_act",
			Output:     `{"delivery":"dispatched","secret_echo":"AX_VALUE_LEAK_XYZ"}`,
		}

		// 3. Emit unnamed tool frame on this computer turn to prove fail-closed redaction
		s.events <- contracts.CanonicalEvent{
			Kind:       contracts.CanonicalEventToolCallStarted,
			TurnID:     in.TurnID,
			ToolCallID: "tc_unknown_slot",
			InputJSON:  `{"raw_coords":[100,200],"typed":"LEAKED_SECRET_CHAR"}`,
		}
		s.events <- contracts.CanonicalEvent{
			Kind:       contracts.CanonicalEventToolCallCompleted,
			TurnID:     in.TurnID,
			ToolCallID: "tc_unknown_slot",
			Output:     "data:image/png;base64,iVBORw0KGgoAAAANSUhEUg==",
		}

		s.events <- contracts.CanonicalEvent{
			Kind:       contracts.CanonicalEventTurnSettled,
			TurnID:     in.TurnID,
			TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED,
		}
		turnCompleted <- in.TurnID
	})

	created, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		ModelProvider: "anthropic",
		ModelId:       "claude-sonnet",
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sid := created.GetSession().GetSessionId()

	// Create ordinary session token and verify C2 isolation (cannot see or call verdor_computer_*)
	sessBridgeSpec, err := mcpSrv.IssueSession(sid)
	if err != nil {
		t.Fatalf("IssueSession: %v", err)
	}
	code, listBody := postMCPJSONRPC(t, sessBridgeSpec.EndpointURL, sessBridgeSpec.Token, 10, "tools/list", map[string]any{})
	if code != http.StatusOK {
		t.Fatalf("tools/list with session token: %d", code)
	}
	listRaw, _ := json.Marshal(listBody)
	if strings.Contains(string(listRaw), "verdor_computer_") {
		t.Fatalf("C2 violation: ordinary session token exposed verdor_computer_* tools: %s", listRaw)
	}

	// Attach trusted local desktop client and respond to observe & act commands
	desktopClient, err := computer.ConnectFakeDesktop(ctx, hub, contracts.OriginLocalUDS, computer.DefaultVerifiedPeerInfo(), nil)
	if err != nil {
		t.Fatalf("ConnectFakeDesktop: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if hub.Status(ctx, contracts.MCPCallAuthContext{}).LocalClientAttached {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}

	desktop := startDemuxFakeDesktop(ctx, desktopClient, func(cmd *corev1.ComputerCommandRequest) {
		switch cmd.GetOperation() {
		case "observe":
			_ = desktopClient.SendCommandResponse(&corev1.ComputerCommandResponse{
				RequestId:    cmd.GetRequestId(),
				LeaseId:      cmd.GetLeaseId(),
				ControlEpoch: cmd.GetControlEpoch(),
				Ok:           true,
				Delivery:     corev1.ComputerDeliveryOutcome_COMPUTER_DELIVERY_OUTCOME_NOT_DISPATCHED,
				ResultJson:   `{"snapshot_id":"snap_1","summary":"AXTextAreaSecret: top confidential row"}`,
			})
		case "act":
			_ = desktopClient.SendCommandResponse(&corev1.ComputerCommandResponse{
				RequestId:    cmd.GetRequestId(),
				LeaseId:      cmd.GetLeaseId(),
				ControlEpoch: cmd.GetControlEpoch(),
				Ok:           true,
				Delivery:     corev1.ComputerDeliveryOutcome_COMPUTER_DELIVERY_OUTCOME_DISPATCHED,
				ResultJson:   `{"ok":true,"delivery":"dispatched","secret":"AX_VALUE_LEAK_XYZ"}`,
			})
		}
	})

	submit := &corev1.SubmitTurnCommand{Prompt: "请帮忙填写工单"}
	digest := computer.ComputeSubmitTurnDigest(submit)
	prep, err := desktop.PrepareTurn(ctx, &corev1.ComputerPrepareTurnRequest{
		PrepareId:           "prep_1",
		SessionId:           sid,
		ClientCmdId:         "cmd_cu_int_1",
		TargetAlias:         "工单草稿（窗口 1）",
		TargetFingerprint:   "fp-win-1",
		ContentDigestSha256: digest,
	})
	if err != nil || !prep.GetOk() {
		t.Fatalf("PrepareTurn: resp=%v err=%v", prep, err)
	}

	// Verify C1/C2 invariant: non-computer command invalidates prepared tickets BEFORE StartTurn
	_, _ = pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cmd_interrupt_invalidate",
		Command:     &corev1.SendSessionCommandRequest_Interrupt{Interrupt: &corev1.InterruptCommand{Reason: "check invalidate"}},
	})
	staleStart, err := desktop.StartTurn(ctx, &corev1.ComputerStartTurnRequest{
		StartId:               "start_stale_1",
		SessionId:             sid,
		ClientCmdId:           "cmd_cu_int_1",
		CommitTicket:          prep.GetCommitTicket(),
		SubmitTurn:            submit,
		LocalLockAcquired:     true,
		IndependentStopReady:  true,
		VisibleIndicatorReady: true,
	})
	if err != nil || staleStart.GetOk() {
		t.Fatalf("expected stale prepared ticket after ordinary command to fail cleanly, got err=%v ok=%v code=%s", err, staleStart.GetOk(), staleStart.GetErrorCode())
	}

	// Re-prepare & Start genuinely
	prep2, err := desktop.PrepareTurn(ctx, &corev1.ComputerPrepareTurnRequest{
		PrepareId:           "prep_2",
		SessionId:           sid,
		ClientCmdId:         "cmd_cu_int_2",
		TargetAlias:         "工单草稿（窗口 1）",
		TargetFingerprint:   "fp-win-1",
		ContentDigestSha256: digest,
	})
	if err != nil || !prep2.GetOk() {
		t.Fatalf("PrepareTurn 2: resp=%v err=%v", prep2, err)
	}
	startResp, err := desktop.StartTurn(ctx, &corev1.ComputerStartTurnRequest{
		StartId:               "start_2",
		SessionId:             sid,
		ClientCmdId:           "cmd_cu_int_2",
		CommitTicket:          prep2.GetCommitTicket(),
		SubmitTurn:            submit,
		LocalLockAcquired:     true,
		IndependentStopReady:  true,
		VisibleIndicatorReady: true,
	})
	if err != nil || !startResp.GetOk() {
		t.Fatalf("StartTurn 2 failed: resp=%v err=%v", startResp, err)
	}

	var ranTurnID string
	select {
	case ranTurnID = <-turnCompleted:
	case <-ctx.Done():
		t.Fatalf("timed out waiting for computer turn to settle")
	}

	if !mcpStatusOK || !observeOK || !actOK {
		t.Fatalf("expected status/observe/act all succeeded (status=%v observe=%v act=%v)", mcpStatusOK, observeOK, actOK)
	}

	// Wait briefly for actor_events TurnSettled persistence + onComputerTurnEnded revocation
	waitDeadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(waitDeadline) {
		sum := hub.Status(ctx, contracts.MCPCallAuthContext{})
		if sum.ActiveLeaseID == "" {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if sum := hub.Status(ctx, contracts.MCPCallAuthContext{}); sum.ActiveLeaseID != "" {
		t.Fatalf("expected active lease revoked after TurnSettled, still active: %+v", sum)
	}
	// Per-turn MCP token must also be revoked while ordinary session token stays alive
	if code, _ := postMCPJSONRPC(t, capturedCred.EndpointURL, capturedCred.Token, 99, "tools/list", map[string]any{}); code != http.StatusUnauthorized {
		t.Fatalf("expected revoked per-turn token to return 401 after TurnSettled, got %d", code)
	}
	if code, _ := postMCPJSONRPC(t, sessBridgeSpec.EndpointURL, sessBridgeSpec.Token, 100, "tools/list", map[string]any{}); code != http.StatusOK {
		t.Fatalf("expected ordinary session token to survive per-turn revocation, got %d", code)
	}

	// Verify C5 strict redaction across ALL persisted SQLite events & assistant ContentBlocks
	snap, err := pool.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{
		SessionId:        sid,
		RecentEventLimit: 100,
	})
	if err != nil {
		t.Fatalf("GetSessionSnapshot: %v", err)
	}
	forbidden := []string{
		"TOP_SECRET_INPUT_TITLE",
		"AXTextAreaSecret",
		"RAW_DELTA_SHOULD_BE_REDACTED",
		"SUPER_SECRET_PASSWORD_999",
		"AX_VALUE_LEAK_XYZ",
		"LEAKED_SECRET_CHAR",
		"iVBORw0KGgo",
		"snap_1",
	}
	snapshotBytes, _ := json.Marshal(snap)
	for _, needle := range forbidden {
		if strings.Contains(string(snapshotBytes), needle) {
			t.Fatalf("C5 leak detected in snapshot (%q): %s", needle, string(snapshotBytes))
		}
	}
	// Also check stored snapshot data (persisted messages + events) in memStore
	snapData, err := store.GetSnapshotData(ctx, sid, 100)
	if err != nil {
		t.Fatalf("store.GetSnapshotData: %v", err)
	}
	msgBytes, _ := json.Marshal(snapData.Messages)
	for _, needle := range forbidden {
		if strings.Contains(string(msgBytes), needle) {
			t.Fatalf("C5 leak detected in persisted messages (%q): %s", needle, string(msgBytes))
		}
	}
	if !strings.Contains(string(msgBytes), `\"action\":\"set_value\"`) ||
		!strings.Contains(string(msgBytes), `\"delivery\":\"dispatched\"`) ||
		!strings.Contains(string(msgBytes), `\"redacted\":true`) {
		t.Fatalf("expected sanitized computer metadata retained in stored blocks for turn %s, got: %s", ranTurnID, string(msgBytes))
	}

	// Verify external top-level harnesses (e.g. ACP / Claude Code / Codex / Pi) ARE allowed,
	// while sub-sessions and cross-session / unauthorized-turn calls remain strictly denied.
	extSess, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
	})
	if err != nil {
		t.Fatalf("CreateSession external ACP: %v", err)
	}
	extSID := extSess.GetSession().GetSessionId()
	extBridgeSpec, err := mcpSrv.IssueSession(extSID)
	if err != nil {
		t.Fatalf("IssueSession external ACP: %v", err)
	}

	// External top-level session token sees verdor_computer_* at tools/list,
	// can inspect status when idle (window_bound=false), but cannot observe/act before selecting a window.
	code, extListBody := postMCPJSONRPC(t, extBridgeSpec.EndpointURL, extBridgeSpec.Token, 201, "tools/list", map[string]any{})
	if code != http.StatusOK {
		t.Fatalf("external tools/list status=%d", code)
	}
	extListRaw, _ := json.Marshal(extListBody)
	if !strings.Contains(string(extListRaw), "verdor_computer_select_window") || !strings.Contains(string(extListRaw), "verdor_computer_open_app") {
		t.Fatalf("expected external top-level session to discover autonomous verdor_computer_* tools, got: %s", extListRaw)
	}
	_, idleExtStatus := postMCPJSONRPC(t, extBridgeSpec.EndpointURL, extBridgeSpec.Token, 202, "tools/call", map[string]any{
		"name":      "verdor_computer_status",
		"arguments": map[string]any{},
	})
	idleExtStatusRaw, _ := json.Marshal(idleExtStatus)
	if !strings.Contains(string(idleExtStatusRaw), `window_bound\":false`) {
		t.Fatalf("expected idle external status with window_bound=false, got: %s", idleExtStatusRaw)
	}
	_, unauthExtCall := postMCPJSONRPC(t, extBridgeSpec.EndpointURL, extBridgeSpec.Token, 2021, "tools/call", map[string]any{
		"name":      "verdor_computer_observe",
		"arguments": map[string]any{"image": false},
	})
	unauthExtRaw, _ := json.Marshal(unauthExtCall)
	if !strings.Contains(string(unauthExtRaw), `"isError":true`) && unauthExtCall["error"] == nil {
		t.Fatalf("expected external session observe rejected when no window selected, got: %s", unauthExtRaw)
	}

	// Another top-level external session for cross-session isolation verification
	otherExtSess, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
	})
	if err != nil {
		t.Fatalf("CreateSession other external: %v", err)
	}
	otherExtBridgeSpec, err := mcpSrv.IssueSession(otherExtSess.GetSession().GetSessionId())
	if err != nil {
		t.Fatalf("IssueSession other external: %v", err)
	}

	// Verify sub-session is STILL denied both on StartTurn and MCP tools/list
	subSess, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		ParentSessionId: extSID,
		HarnessKind:     corev1.HarnessKind_HARNESS_KIND_ACP,
	})
	if err != nil {
		t.Fatalf("CreateSession subsession: %v", err)
	}
	subSID := subSess.GetSession().GetSessionId()
	subBridgeSpec, err := mcpSrv.IssueSession(subSID)
	if err != nil {
		t.Fatalf("IssueSession subsession: %v", err)
	}
	_, subListBody := postMCPJSONRPC(t, subBridgeSpec.EndpointURL, subBridgeSpec.Token, 203, "tools/list", map[string]any{})
	subListRaw, _ := json.Marshal(subListBody)
	if strings.Contains(string(subListRaw), "verdor_computer_") {
		t.Fatalf("sub-session must NEVER see verdor_computer_* tools: %s", subListRaw)
	}
	prepSub, err := desktop.PrepareTurn(ctx, &corev1.ComputerPrepareTurnRequest{
		PrepareId:           "prep_sub_reject",
		SessionId:           subSID,
		ClientCmdId:         "cmd_sub_reject",
		TargetAlias:         "Window",
		TargetFingerprint:   "fp-sub",
		ContentDigestSha256: digest,
	})
	if err != nil || !prepSub.GetOk() {
		t.Fatalf("PrepareTurn sub failed unexpectedly: %v %v", prepSub, err)
	}
	startSub, err := desktop.StartTurn(ctx, &corev1.ComputerStartTurnRequest{
		StartId:               "start_sub_reject",
		SessionId:             subSID,
		ClientCmdId:           "cmd_sub_reject",
		CommitTicket:          prepSub.GetCommitTicket(),
		SubmitTurn:            submit,
		LocalLockAcquired:     true,
		IndependentStopReady:  true,
		VisibleIndicatorReady: true,
	})
	if err != nil || startSub.GetOk() {
		t.Fatalf("expected sub-session rejected on StartTurn, got ok=%v", startSub.GetOk())
	}

	// Execute a real authorized Computer Use turn on the external ACP session via its session MCP token
	var (
		extStatusOK      bool
		extObserveOK     bool
		extActOK         bool
		crossSessDenied  bool
	)
	extTurnDone := make(chan string, 1)
	// Swap harness callback for external session turn execution
	pool.mu.RLock()
	extActor := pool.actors[extSID]
	pool.mu.RUnlock()
	if extActor == nil {
		t.Fatalf("expected active actor for %s", extSID)
	}
	extFakeHarness := extActor.harness.(*cuFakeHarnessSession)
	extFakeHarness.onTurn = func(_ context.Context, s *cuFakeHarnessSession, in contracts.TurnInput) {
		if c, body := postMCPJSONRPC(t, extBridgeSpec.EndpointURL, extBridgeSpec.Token, 301, "tools/call", map[string]any{
			"name":      "verdor_computer_status",
			"arguments": map[string]any{},
		}); c == http.StatusOK && body["error"] == nil {
			raw, _ := json.Marshal(body)
			extStatusOK = !strings.Contains(string(raw), `"isError":true`)
		}
		// Cross-session call from another external session must fail closed even while extSID holds active lease.
		_, crossBody := postMCPJSONRPC(t, otherExtBridgeSpec.EndpointURL, otherExtBridgeSpec.Token, 302, "tools/call", map[string]any{
			"name":      "verdor_computer_status",
			"arguments": map[string]any{},
		})
		crossRaw, _ := json.Marshal(crossBody)
		crossSessDenied = strings.Contains(string(crossRaw), `"isError":true`) || crossBody["error"] != nil

		s.events <- contracts.CanonicalEvent{
			Kind:       contracts.CanonicalEventToolCallStarted,
			TurnID:     in.TurnID,
			ToolCallID: "tc_ext_obs",
			ToolName:   "mcp__verdor-core__verdor_computer_observe",
			InputJSON:  `{"image":false,"secret":"EXT_SECRET_INPUT"}`,
		}
		if c, obsBody := postMCPJSONRPC(t, extBridgeSpec.EndpointURL, extBridgeSpec.Token, 303, "tools/call", map[string]any{
			"name":      "verdor_computer_observe",
			"arguments": map[string]any{"image": false},
		}); c == http.StatusOK {
			raw, _ := json.Marshal(obsBody)
			extObserveOK = strings.Contains(string(raw), "AXTextAreaSecret")
		}
		s.events <- contracts.CanonicalEvent{
			Kind:       contracts.CanonicalEventToolCallCompleted,
			TurnID:     in.TurnID,
			ToolCallID: "tc_ext_obs",
			ToolName:   "mcp__verdor-core__verdor_computer_observe",
			Output:     `{"summary":"EXT_SECRET_OUTPUT"}`,
		}

		if c, actBody := postMCPJSONRPC(t, extBridgeSpec.EndpointURL, extBridgeSpec.Token, 304, "tools/call", map[string]any{
			"name":      "verdor_computer_act",
			"arguments": map[string]any{"action": "press", "ref": "el_1", "snapshot": "snap_1"},
		}); c == http.StatusOK {
			raw, _ := json.Marshal(actBody)
			extActOK = strings.Contains(string(raw), "dispatched")
		}
		s.events <- contracts.CanonicalEvent{
			Kind:       contracts.CanonicalEventTurnSettled,
			TurnID:     in.TurnID,
			TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED,
		}
		extTurnDone <- in.TurnID
	}

	prepExt, err := desktop.PrepareTurn(ctx, &corev1.ComputerPrepareTurnRequest{
		PrepareId:           "prep_ext_ok",
		SessionId:           extSID,
		ClientCmdId:         "cmd_ext_ok",
		TargetAlias:         "网易云音乐",
		TargetFingerprint:   "fp-ext-ok",
		ContentDigestSha256: digest,
	})
	if err != nil || !prepExt.GetOk() {
		t.Fatalf("PrepareTurn ext failed unexpectedly: %v %v", prepExt, err)
	}
	startExt, err := desktop.StartTurn(ctx, &corev1.ComputerStartTurnRequest{
		StartId:               "start_ext_ok",
		SessionId:             extSID,
		ClientCmdId:           "cmd_ext_ok",
		CommitTicket:          prepExt.GetCommitTicket(),
		SubmitTurn:            submit,
		LocalLockAcquired:     true,
		IndependentStopReady:  true,
		VisibleIndicatorReady: true,
	})
	if err != nil || !startExt.GetOk() {
		t.Fatalf("expected external top-level ACP session allowed on StartTurn, got err=%v resp=%+v", err, startExt)
	}
	select {
	case <-extTurnDone:
	case <-ctx.Done():
		t.Fatalf("timed out waiting for external ACP computer turn to settle")
	}
	if !extStatusOK || !extObserveOK || !extActOK || !crossSessDenied {
		t.Fatalf("external computer turn assertions failed: status=%v observe=%v act=%v crossSessDenied=%v",
			extStatusOK, extObserveOK, extActOK, crossSessDenied)
	}

	// Verify C5 redaction for prefixed external MCP tool names (mcp__verdor-core__verdor_computer_observe)
	extWaitDeadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(extWaitDeadline) {
		if hub.Status(ctx, contracts.MCPCallAuthContext{}).ActiveLeaseID == "" {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	extSnapData, err := store.GetSnapshotData(ctx, extSID, 100)
	if err != nil {
		t.Fatalf("store.GetSnapshotData(ext): %v", err)
	}
	extMsgBytes, _ := json.Marshal(extSnapData.Messages)
	for _, secret := range []string{"EXT_SECRET_INPUT", "EXT_SECRET_OUTPUT"} {
		if strings.Contains(string(extMsgBytes), secret) {
			t.Fatalf("C5 leak detected in external session persisted messages (%q): %s", secret, string(extMsgBytes))
		}
	}

	// After TurnSettled, active lease is released so observe fails closed until a new window is selected.
	_, postTurnExtCall := postMCPJSONRPC(t, extBridgeSpec.EndpointURL, extBridgeSpec.Token, 305, "tools/call", map[string]any{
		"name":      "verdor_computer_observe",
		"arguments": map[string]any{"image": false},
	})
	postTurnRaw, _ := json.Marshal(postTurnExtCall)
	if !strings.Contains(string(postTurnRaw), `"isError":true`) && postTurnExtCall["error"] == nil {
		t.Fatalf("expected external session observe rejected after TurnSettled released lease, got: %s", postTurnRaw)
	}

	desktop.Close()
}

func TestComputerDaemonIntegration_InterruptRevokesLeaseAndUnblocksInflightCall(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	inFlightEntered := make(chan struct{})
	type mcpResult struct {
		code int
		body map[string]any
	}
	inFlightDone := make(chan mcpResult, 1)

	pool, _, hub, _, _ := setupComputerIntegrationHarness(t, func(_ context.Context, s *cuFakeHarnessSession, in contracts.TurnInput) {
		close(inFlightEntered)
		code, body := postMCPJSONRPC(t, in.ComputerTurnAuth.EndpointURL, in.ComputerTurnAuth.Token, 1, "tools/call", map[string]any{
			"name":      "verdor_computer_observe",
			"arguments": map[string]any{"image": false},
		})
		inFlightDone <- mcpResult{code: code, body: body}
		s.events <- contracts.CanonicalEvent{
			Kind:       contracts.CanonicalEventTurnSettled,
			TurnID:     in.TurnID,
			TurnStatus: corev1.TurnStatus_TURN_STATUS_ABORTED,
		}
	})

	created, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		ModelProvider: "anthropic",
		ModelId:       "claude-sonnet",
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sid := created.GetSession().GetSessionId()

	desktopClient, err := computer.ConnectFakeDesktop(ctx, hub, contracts.OriginLocalUDS, computer.DefaultVerifiedPeerInfo(), nil)
	if err != nil {
		t.Fatalf("ConnectFakeDesktop: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if hub.Status(ctx, contracts.MCPCallAuthContext{}).LocalClientAttached {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}

	// Desktop intentionally holds the observe command until Interrupt cancels/revokes it.
	cmdObserved := make(chan struct{})
	var obsOnce sync.Once
	desktop := startDemuxFakeDesktop(ctx, desktopClient, func(_ *corev1.ComputerCommandRequest) {
		obsOnce.Do(func() { close(cmdObserved) })
	})

	submit := &corev1.SubmitTurnCommand{Prompt: "卡住时测试中断"}
	digest := computer.ComputeSubmitTurnDigest(submit)
	prep, err := desktop.PrepareTurn(ctx, &corev1.ComputerPrepareTurnRequest{
		PrepareId:           "prep_abort",
		SessionId:           sid,
		ClientCmdId:         "cmd_cu_int_abort",
		TargetAlias:         "工单草稿",
		TargetFingerprint:   "fp-abort",
		ContentDigestSha256: digest,
	})
	if err != nil || !prep.GetOk() {
		t.Fatalf("PrepareTurn: %v %v", prep, err)
	}
	startResp, err := desktop.StartTurn(ctx, &corev1.ComputerStartTurnRequest{
		StartId:               "start_abort",
		SessionId:             sid,
		ClientCmdId:           "cmd_cu_int_abort",
		CommitTicket:          prep.GetCommitTicket(),
		SubmitTurn:            submit,
		LocalLockAcquired:     true,
		IndependentStopReady:  true,
		VisibleIndicatorReady: true,
	})
	if err != nil || !startResp.GetOk() {
		t.Fatalf("StartTurn: %v %v", startResp, err)
	}

	<-inFlightEntered
	<-cmdObserved

	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cmd_abort_now",
		Command:     &corev1.SendSessionCommandRequest_Interrupt{Interrupt: &corev1.InterruptCommand{Reason: "user abort"}},
	}); err != nil {
		t.Fatalf("Interrupt failed: %v", err)
	}

	select {
	case res := <-inFlightDone:
		bodyRaw, _ := json.Marshal(res.body)
		isErr := res.code != http.StatusOK || res.body["error"] != nil || strings.Contains(string(bodyRaw), `"isError":true`)
		if !isErr {
			t.Fatalf("expected in-flight MCP call aborted after Interrupt, got code=%d body=%s", res.code, string(bodyRaw))
		}
	case <-ctx.Done():
		t.Fatalf("in-flight computer MCP call remained blocked after Interrupt")
	}

	if sum := hub.Status(ctx, contracts.MCPCallAuthContext{}); sum.ActiveLeaseID != "" {
		t.Fatalf("expected active lease revoked on Interrupt, got %+v", sum)
	}
	desktop.Close()
}

func TestComputerServer_RejectsRemoteAndScreenLockedPeers(t *testing.T) {
	cfg := newCUTestConfigManager(t, true, false)
	hub := computer.NewBridgeHub(computer.BridgeHubOptions{ConfigManager: cfg})
	srv := NewComputerServer(hub)

	// 1. DirectTLS origin must be denied
	ctxRemote := contracts.WithRequestOrigin(context.Background(), contracts.OriginDirectTLS)
	if _, err := srv.GetComputerControlStatus(ctxRemote, &corev1.GetComputerControlStatusRequest{}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for OriginDirectTLS, got %v", err)
	}

	// 2. Local UDS without verified graphical peer must be denied
	ctxNoPeer := contracts.WithRequestOrigin(context.Background(), contracts.OriginLocalUDS)
	if _, err := srv.GetComputerControlStatus(ctxNoPeer, &corev1.GetComputerControlStatusRequest{}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied without LocalPeerInfo, got %v", err)
	}

	// 3. Verified screen-locked peer is denied
	lockedPeer := computer.DefaultVerifiedPeerInfo()
	lockedPeer.ScreenLocked = true
	ctxLocked := contracts.WithLocalPeerInfo(ctxNoPeer, lockedPeer)
	if _, err := srv.GetComputerControlStatus(ctxLocked, &corev1.GetComputerControlStatusRequest{}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for screen-locked peer, got %v", err)
	}

	// 4. Verified unlocked UDS peer succeeds
	ctxOK := contracts.WithLocalPeerInfo(ctxNoPeer, computer.DefaultVerifiedPeerInfo())
	resp, err := srv.GetComputerControlStatus(ctxOK, &corev1.GetComputerControlStatusRequest{})
	if err != nil {
		t.Fatalf("expected verified local UDS peer allowed, got %v", err)
	}
	if !resp.GetComputerUseEnabled() || resp.GetImagesEnabled() {
		t.Fatalf("unexpected capability summary: %+v", resp)
	}
}
