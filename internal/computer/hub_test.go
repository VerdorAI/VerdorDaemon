package computer

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func setupTestHub(t *testing.T, enabled, imagesEnabled bool) (*BridgeHub, *FakeClock, *FakeConfigManager, *FakeTokenIssuer, *FakeTurnStarter, *[]*corev1.ComputerControlStateNotice) {
	t.Helper()
	clk := NewFakeClock(time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC))
	cfg := NewFakeConfigManager(enabled, imagesEnabled)
	issuer := NewFakeTokenIssuer()
	starter := &FakeTurnStarter{}

	var (
		mu      sync.Mutex
		notices []*corev1.ComputerControlStateNotice
	)
	hub := NewBridgeHub(BridgeHubOptions{
		ConfigManager: cfg,
		Clock:         clk,
		TurnStarter:   starter,
		TokenIssuer:   issuer,
		PublishNotice: func(n any) {
			if cn, ok := n.(*corev1.ComputerControlStateNotice); ok {
				mu.Lock()
				notices = append(notices, cn)
				mu.Unlock()
			}
		},
	})
	return hub, clk, cfg, issuer, starter, &notices
}

func waitForClientAttached(t *testing.T, hub *BridgeHub, want bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if hub.Status(context.Background(), contracts.MCPCallAuthContext{}).LocalClientAttached == want {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for LocalClientAttached=%v", want)
}

func waitForLastHeartbeatAt(t *testing.T, hub *BridgeHub, target time.Time) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		hub.mu.Lock()
		c := hub.activeClient
		var last time.Time
		if c != nil {
			last = c.lastHeartbeatAt
		}
		hub.mu.Unlock()
		if !last.Before(target) {
			return
		}
		time.Sleep(time.Millisecond)
	}
}

func startAuthorizedTestTurn(t *testing.T, hub *BridgeHub, client *FakeDesktopClient, starter *FakeTurnStarter, sessionID, cmdID, prompt string, idleMs, hardMs uint32) (*corev1.ComputerStartTurnResponse, contracts.MCPCallAuthContext) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	submit := &corev1.SubmitTurnCommand{
		Prompt:        prompt,
		Mentions:      []string{"fileA.go"},
		ModelProvider: "anthropic",
		ModelId:       "claude-sonnet",
	}
	digest := ComputeSubmitTurnDigest(submit)
	prepResp, err := client.PrepareTurn(ctx, &corev1.ComputerPrepareTurnRequest{
		SessionId:           sessionID,
		ClientCmdId:         cmdID,
		TargetAlias:         "Notes.app",
		TargetFingerprint:   "win-fp-1",
		ContentDigestSha256: digest,
		IdleTimeoutMs:       idleMs,
		HardTimeoutMs:       hardMs,
	})
	if err != nil {
		t.Fatalf("PrepareTurn failed: %v", err)
	}
	if !prepResp.GetOk() {
		t.Fatalf("PrepareTurn not ok: %s %s", prepResp.GetErrorCode(), prepResp.GetErrorMessage())
	}

	startResp, err := client.StartTurn(ctx, &corev1.ComputerStartTurnRequest{
		SessionId:             sessionID,
		ClientCmdId:           cmdID,
		CommitTicket:          prepResp.GetCommitTicket(),
		SubmitTurn:            submit,
		LocalLockAcquired:     true,
		IndependentStopReady:  true,
		VisibleIndicatorReady: true,
	})
	if err != nil {
		t.Fatalf("StartTurn failed: %v", err)
	}
	if !startResp.GetOk() {
		t.Fatalf("StartTurn not ok: %s %s", startResp.GetErrorCode(), startResp.GetErrorMessage())
	}

	starter.mu.Lock()
	cred := starter.LastCred
	starter.mu.Unlock()
	if cred == nil {
		t.Fatal("expected LastCred to be populated")
	}
	auth := contracts.MCPCallAuthContext{
		Scope:                contracts.MCPTokenScopeComputerTurn,
		SessionID:            cred.Binding.SessionID,
		TurnID:               cred.Binding.TurnID,
		LeaseID:              cred.Binding.LeaseID,
		ConnectionGeneration: cred.Binding.ConnectionGeneration,
		ControlEpoch:         cred.Binding.ControlEpoch,
		Caller:               cred.Binding.Caller,
	}
	return startResp, auth
}

func TestComputeSubmitTurnDigestDeterministic(t *testing.T) {
	base := &corev1.SubmitTurnCommand{
		Prompt:          "fill invoice form",
		Mentions:        []string{"a", "b"},
		ModelProvider:   "openai",
		ModelId:         "gpt-5",
		IsDecisionReply: false,
		Attachments: []*corev1.TurnAttachment{
			{
				Kind:      corev1.AttachmentKind_ATTACHMENT_KIND_IMAGE,
				Name:      "shot.png",
				MimeType:  "image/png",
				LocalPath: "/tmp/shot.png",
				SizeBytes: 12,
				Data:      []byte("hello-bytes!"),
			},
		},
	}

	d1 := ComputeSubmitTurnDigest(base)
	d2 := ComputeSubmitTurnDigest(base)
	if len(d1) != 64 {
		t.Fatalf("expected 64 hex chars, got %d", len(d1))
	}
	if d1 != d2 {
		t.Fatalf("expected deterministic digest, got %s vs %s", d1, d2)
	}
	if _, err := hex.DecodeString(d1); err != nil {
		t.Fatalf("invalid hex digest: %v", err)
	}

	mutatedPrompt := &corev1.SubmitTurnCommand{
		Prompt:          "fill invoice form!",
		Mentions:        base.Mentions,
		ModelProvider:   base.ModelProvider,
		ModelId:         base.ModelId,
		IsDecisionReply: base.IsDecisionReply,
		Attachments:     base.Attachments,
	}
	if ComputeSubmitTurnDigest(mutatedPrompt) == d1 {
		t.Fatal("prompt change did not change digest")
	}

	mutatedAttachmentData := &corev1.SubmitTurnCommand{
		Prompt:          base.Prompt,
		Mentions:        base.Mentions,
		ModelProvider:   base.ModelProvider,
		ModelId:         base.ModelId,
		IsDecisionReply: base.IsDecisionReply,
		Attachments: []*corev1.TurnAttachment{
			{
				Kind:      corev1.AttachmentKind_ATTACHMENT_KIND_IMAGE,
				Name:      "shot.png",
				MimeType:  "image/png",
				LocalPath: "/tmp/shot.png",
				SizeBytes: 12,
				Data:      []byte("other-bytes!"),
			},
		},
	}
	if ComputeSubmitTurnDigest(mutatedAttachmentData) == d1 {
		t.Fatal("attachment data change did not change digest")
	}

	_ = sha256.Size
}

func TestComputeSubmitTurnDigestGoldenVector(t *testing.T) {
	cmd := &corev1.SubmitTurnCommand{
		Prompt:          "请读取工单说明并核验：#42",
		Mentions:        []string{"@ticket-a", "notes.md"},
		ModelProvider:   "anthropic",
		ModelId:         "claude-sonnet-4",
		IsDecisionReply: true,
		Attachments: []*corev1.TurnAttachment{
			{
				Kind:      corev1.AttachmentKind_ATTACHMENT_KIND_IMAGE,
				Name:      "preview.png",
				MimeType:  "image/png",
				LocalPath: "/tmp/preview.png",
				SizeBytes: 11,
				Data:      []byte("verdor-img!"),
			},
			{
				Kind:      corev1.AttachmentKind_ATTACHMENT_KIND_FILE_LINK,
				Name:      "spec.txt",
				MimeType:  "text/plain",
				LocalPath: "/tmp/spec.txt",
				SizeBytes: 2048,
				Data:      nil,
			},
		},
	}
	const expected = "0b5ce86402e598bf50b1069123f0b28473e9e8bacb88b7cd64c7d270b21b6728"
	got := ComputeSubmitTurnDigest(cmd)
	if got != expected {
		t.Fatalf("golden digest mismatch: got %q, want %q", got, expected)
	}
}

func TestAttachStreamOriginAndReattachEnforcement(t *testing.T) {
	hub, _, _, issuer, starter, _ := setupTestHub(t, true, false)

	cases := []struct {
		name   string
		origin contracts.RequestOrigin
		peer   contracts.LocalPeerInfo
	}{
		{"unknown_origin_denied", contracts.OriginUnknown, DefaultVerifiedPeerInfo()},
		{"direct_tls_denied", contracts.OriginDirectTLS, DefaultVerifiedPeerInfo()},
		{"hub_relay_denied", contracts.OriginHubRelay, DefaultVerifiedPeerInfo()},
		{"unverified_peer_denied", contracts.OriginLocalUDS, contracts.LocalPeerInfo{Verified: false, GraphicalSessionVerified: true}},
		{"headless_session_denied", contracts.OriginLocalUDS, contracts.LocalPeerInfo{Verified: true, GraphicalSessionVerified: false}},
		{"screen_locked_denied", contracts.OriginLocalUDS, contracts.LocalPeerInfo{Verified: true, GraphicalSessionVerified: true, ScreenLocked: true}},
		{"ssh_relay_exec_denied", contracts.OriginLocalUDS, contracts.LocalPeerInfo{Verified: true, GraphicalSessionVerified: true, ExecutablePath: "/usr/bin/ssh"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := NewFakeAttachStream(context.Background(), tc.origin, tc.peer)
			defer s.Close()
			err := hub.AttachStream(s)
			if !errors.Is(err, contracts.ErrComputerLocalPeerDenied) {
				t.Fatalf("expected ErrComputerLocalPeerDenied, got %v", err)
			}
		})
	}

	// 验证合法接入并在重连时踢下旧代际同时吊销旧租约。
	c1, err := ConnectFakeDesktop(context.Background(), hub, contracts.OriginLocalUDS, DefaultVerifiedPeerInfo(), nil)
	if err != nil {
		t.Fatalf("ConnectFakeDesktop c1: %v", err)
	}
	defer c1.Disconnect()
	waitForClientAttached(t, hub, true)

	resp1, auth1 := startAuthorizedTestTurn(t, hub, c1, starter, "sess-1", "cmd-1", "hi", 0, 0)
	if !issuer.HasActiveToken("sess-1", resp1.GetTurnId()) {
		t.Fatal("expected turn token to be issued")
	}

	c2, err := ConnectFakeDesktop(context.Background(), hub, contracts.OriginLocalUDS, DefaultVerifiedPeerInfo(), &corev1.ComputerClientHello{
		ProtocolVersion: contracts.ProtocolVersion,
		ClientId:        "desktop-test-2",
	})
	if err != nil {
		t.Fatalf("ConnectFakeDesktop c2: %v", err)
	}
	defer c2.Disconnect()

	select {
	case err1 := <-c1.Done:
		if !errors.Is(err1, contracts.ErrComputerUnavailable) {
			t.Fatalf("expected old client to exit with ErrComputerUnavailable, got %v", err1)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for previous generation disconnect")
	}

	if issuer.HasActiveToken("sess-1", resp1.GetTurnId()) {
		t.Fatal("expected previous turn token to be revoked on reattach")
	}
	if err := hub.VerifyTurnCaller(context.Background(), auth1); err == nil {
		t.Fatal("expected previous caller verification to fail after reattach")
	}
}

func TestPrepareAndStartTurnC1Invariants(t *testing.T) {
	hub, clk, cfg, _, starter, _ := setupTestHub(t, true, false)
	c, err := ConnectFakeDesktop(context.Background(), hub, contracts.OriginLocalUDS, DefaultVerifiedPeerInfo(), nil)
	if err != nil {
		t.Fatalf("ConnectFakeDesktop: %v", err)
	}
	defer c.Disconnect()
	waitForClientAttached(t, hub, true)

	ctx := context.Background()
	submit := &corev1.SubmitTurnCommand{Prompt: "original prompt"}
	digest := ComputeSubmitTurnDigest(submit)

	// 1. 篡改摘要后 StartTurn 失败，且 commit_ticket 立即消耗销毁，禁止二次复用！
	prepResp, err := c.PrepareTurn(ctx, &corev1.ComputerPrepareTurnRequest{
		SessionId:           "sess-c1",
		ClientCmdId:         "cmd-tamper",
		TargetAlias:         "Safari",
		TargetFingerprint:   "fp-1",
		ContentDigestSha256: digest,
	})
	if err != nil || !prepResp.GetOk() {
		t.Fatalf("PrepareTurn failed: %v %+v", err, prepResp)
	}
	tampered := &corev1.SubmitTurnCommand{Prompt: "tampered prompt"}
	startFail, err := c.StartTurn(ctx, &corev1.ComputerStartTurnRequest{
		SessionId:             "sess-c1",
		ClientCmdId:           "cmd-tamper",
		CommitTicket:          prepResp.GetCommitTicket(),
		SubmitTurn:            tampered,
		LocalLockAcquired:     true,
		IndependentStopReady:  true,
		VisibleIndicatorReady: true,
	})
	if err != nil {
		t.Fatalf("StartTurn RPC failed: %v", err)
	}
	if startFail.GetOk() || startFail.GetErrorCode() != "digest_mismatch" {
		t.Fatalf("expected digest_mismatch failure, got %+v", startFail)
	}
	// 用同一 ticket 与合法原文重试，必须因单次尝试消耗而失败！
	retryFail, err := c.StartTurn(ctx, &corev1.ComputerStartTurnRequest{
		SessionId:             "sess-c1",
		ClientCmdId:           "cmd-tamper",
		CommitTicket:          prepResp.GetCommitTicket(),
		SubmitTurn:            submit,
		LocalLockAcquired:     true,
		IndependentStopReady:  true,
		VisibleIndicatorReady: true,
	})
	if err != nil || retryFail.GetOk() || retryFail.GetErrorCode() != "invalid_ticket" {
		t.Fatalf("expected single-use consumed invalid_ticket, got %+v err=%v", retryFail, err)
	}

	// 2. 票据 30 秒过期验证（借助 FakeClock）。
	prepExpire, err := c.PrepareTurn(ctx, &corev1.ComputerPrepareTurnRequest{
		SessionId:           "sess-c1",
		ClientCmdId:         "cmd-expire",
		TargetAlias:         "Safari",
		TargetFingerprint:   "fp-1",
		ContentDigestSha256: digest,
	})
	if err != nil || !prepExpire.GetOk() {
		t.Fatalf("PrepareTurn expire failed: %v", err)
	}
	// 先发一次心跳保持连接，推进 31s 让 30s ticket 过期（分两段并补心跳确保不触发 6s 断连）。
	if err := AdvanceClockWithHeartbeats(clk, c, 2*time.Second, 31*time.Second, "", 0); err != nil {
		t.Fatalf("advance clock: %v", err)
	}
	waitForLastHeartbeatAt(t, hub, clk.Now().Add(-3*time.Second))
	expiredStart, err := c.StartTurn(ctx, &corev1.ComputerStartTurnRequest{
		SessionId:             "sess-c1",
		ClientCmdId:           "cmd-expire",
		CommitTicket:          prepExpire.GetCommitTicket(),
		SubmitTurn:            submit,
		LocalLockAcquired:     true,
		IndependentStopReady:  true,
		VisibleIndicatorReady: true,
	})
	if err != nil || expiredStart.GetOk() {
		t.Fatalf("expected expired ticket start failure, got %+v err=%v", expiredStart, err)
	}

	// 3. 单窗口单占用仲裁：sess-c1 占满后 sess-c2 PrepareTurn 被拒。
	startOK, _ := startAuthorizedTestTurn(t, hub, c, starter, "sess-c1", "cmd-ok", "do work", 0, 0)
	busyPrep, err := c.PrepareTurn(ctx, &corev1.ComputerPrepareTurnRequest{
		SessionId:           "sess-c2",
		ClientCmdId:         "cmd-2",
		TargetAlias:         "Finder",
		TargetFingerprint:   "fp-2",
		ContentDigestSha256: digest,
	})
	if err != nil || busyPrep.GetOk() || busyPrep.GetErrorCode() != "desktop_busy" {
		t.Fatalf("expected desktop_busy for second session, got %+v err=%v", busyPrep, err)
	}

	// 4. 关闭总开关时撤销占用。
	cfg.SetEnabled(false, false)
	hub.OnComputerSettingsChanged(ctx)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if hub.Status(ctx, contracts.MCPCallAuthContext{}).State == contracts.ComputerControlStateIdle {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	if st := hub.Status(ctx, contracts.MCPCallAuthContext{}); st.ActiveLeaseID != "" {
		t.Fatalf("expected active lease revoked when disabled, got %+v", st)
	}
	_ = startOK
}

func TestFakeClockLeaseTimersAndWatchdog(t *testing.T) {
	t.Run("heartbeat_miss_6s_revokes_lease", func(t *testing.T) {
		hub, clk, _, issuer, starter, _ := setupTestHub(t, true, false)
		c, err := ConnectFakeDesktop(context.Background(), hub, contracts.OriginLocalUDS, DefaultVerifiedPeerInfo(), nil)
		if err != nil {
			t.Fatalf("ConnectFakeDesktop: %v", err)
		}
		defer c.Disconnect()
		waitForClientAttached(t, hub, true)

		resp, _ := startAuthorizedTestTurn(t, hub, c, starter, "sess-hb", "cmd-hb", "run", 0, 0)
		clk.Advance(6*time.Second + time.Millisecond)

		select {
		case <-c.Done:
		case <-time.After(2 * time.Second):
			t.Fatal("expected heartbeat timeout disconnect")
		}
		if issuer.HasActiveToken("sess-hb", resp.GetTurnId()) {
			t.Fatal("expected turn token revoked after 6s heartbeat miss")
		}
	})

	t.Run("screen_locked_immediately_revokes", func(t *testing.T) {
		hub, _, _, issuer, starter, _ := setupTestHub(t, true, false)
		c, err := ConnectFakeDesktop(context.Background(), hub, contracts.OriginLocalUDS, DefaultVerifiedPeerInfo(), nil)
		if err != nil {
			t.Fatalf("ConnectFakeDesktop: %v", err)
		}
		defer c.Disconnect()
		waitForClientAttached(t, hub, true)

		resp, auth := startAuthorizedTestTurn(t, hub, c, starter, "sess-lock", "cmd-lock", "run", 0, 0)
		if err := c.SendHeartbeat(resp.GetLeaseId(), resp.GetControlEpoch(), corev1.ComputerControlState_COMPUTER_CONTROL_STATE_ACTIVE, true, true); err != nil {
			t.Fatalf("SendHeartbeat: %v", err)
		}

		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) && issuer.HasActiveToken("sess-lock", resp.GetTurnId()) {
			time.Sleep(2 * time.Millisecond)
		}
		if issuer.HasActiveToken("sess-lock", resp.GetTurnId()) {
			t.Fatal("expected token revoked on screen_locked")
		}
		if err := hub.VerifyTurnCaller(context.Background(), auth); !errors.Is(err, contracts.ErrComputerPaused) {
			t.Fatalf("expected ErrComputerPaused on screen lock, got %v", err)
		}

		prep, err := c.PrepareTurn(context.Background(), &corev1.ComputerPrepareTurnRequest{
			SessionId:           "sess-lock",
			ClientCmdId:         "cmd-lock-2",
			TargetAlias:         "Notes",
			TargetFingerprint:   "fp-1",
			ContentDigestSha256: ComputeSubmitTurnDigest(&corev1.SubmitTurnCommand{Prompt: "after lock"}),
		})
		if err != nil || prep.GetOk() || prep.GetErrorCode() != "screen_locked" {
			t.Fatalf("expected screen_locked prepare rejection, got %+v err=%v", prep, err)
		}
	})

	t.Run("idle_120s_not_extended_by_heartbeats_or_confirmation_and_hard_10m_cap", func(t *testing.T) {
		hub, clk, _, issuer, starter, _ := setupTestHub(t, true, false)
		c, err := ConnectFakeDesktop(context.Background(), hub, contracts.OriginLocalUDS, DefaultVerifiedPeerInfo(), nil)
		if err != nil {
			t.Fatalf("ConnectFakeDesktop: %v", err)
		}
		defer c.Disconnect()
		waitForClientAttached(t, hub, true)

		resp, auth := startAuthorizedTestTurn(t, hub, c, starter, "sess-idle", "cmd-idle", "run", 0, 0)
		// 模拟先进入 AWAITING_CONFIRMATION 并持续 120s 发送心跳 —— 空闲计时器绝不能续期！
		if err := c.SendLeaseState(resp.GetLeaseId(), "sess-idle", resp.GetTurnId(), resp.GetControlEpoch(), corev1.ComputerControlState_COMPUTER_CONTROL_STATE_AWAITING_CONFIRMATION, "awaiting_confirmation", true); err != nil {
			t.Fatalf("SendLeaseState: %v", err)
		}
		time.Sleep(5 * time.Millisecond)

		if err := AdvanceClockWithHeartbeats(clk, c, 2*time.Second, 119*time.Second, resp.GetLeaseId(), resp.GetControlEpoch()); err != nil {
			t.Fatalf("advance clock: %v", err)
		}
		waitForLastHeartbeatAt(t, hub, clk.Now().Add(-3*time.Second))
		if !issuer.HasActiveToken("sess-idle", resp.GetTurnId()) {
			t.Fatal("expected lease still active before 120s idle cap")
		}
		clk.Advance(1*time.Second + time.Millisecond)
		if issuer.HasActiveToken("sess-idle", resp.GetTurnId()) {
			t.Fatal("expected lease revoked at 120s idle timeout despite heartbeats and confirmation wait")
		}
		if err := hub.VerifyTurnCaller(context.Background(), auth); !errors.Is(err, contracts.ErrComputerStopped) {
			t.Fatalf("expected ErrComputerStopped after idle timeout, got %v", err)
		}

		// 验证 10m 硬上限：每 60s 成功 observe 虽续期 idleTimer，仍必须在第 10 分钟强制吊销。
		resp2, _ := startAuthorizedTestTurn(t, hub, c, starter, "sess-hard", "cmd-hard", "run", 0, 0)
		auth2 := contracts.MCPCallAuthContext{
			Scope:                contracts.MCPTokenScopeComputerTurn,
			SessionID:            "sess-hard",
			TurnID:               resp2.GetTurnId(),
			LeaseID:              resp2.GetLeaseId(),
			ConnectionGeneration: starter.LastCred.Binding.ConnectionGeneration,
			ControlEpoch:         resp2.GetControlEpoch(),
			Caller:               callerBambooTopLevel,
		}
		// 后台回应 observe。
		stopRespond := make(chan struct{})
		go func() {
			for {
				select {
				case <-stopRespond:
					return
				case frame, ok := <-c.Stream.sendCh:
					if !ok || frame == nil {
						return
					}
					if cmd := frame.GetCommandRequest(); cmd != nil {
						_ = c.SendCommandResponse(&corev1.ComputerCommandResponse{
							RequestId:    cmd.GetRequestId(),
							LeaseId:      cmd.GetLeaseId(),
							ControlEpoch: cmd.GetControlEpoch(),
							Ok:           true,
							Delivery:     corev1.ComputerDeliveryOutcome_COMPUTER_DELIVERY_OUTCOME_DISPATCHED,
							ResultJson:   `{"snapshot":"snap-1","nodes":[]}`,
						})
					}
				}
			}
		}()
		defer close(stopRespond)

		for minute := 0; minute < 9; minute++ {
			if _, err := hub.ExecuteOperation(context.Background(), contracts.ComputerToolCallParams{
				Auth:      auth2,
				Operation: "observe",
			}); err != nil {
				t.Fatalf("observe at minute %d failed: %v", minute, err)
			}
			if err := AdvanceClockWithHeartbeats(clk, c, 2*time.Second, 60*time.Second, resp2.GetLeaseId(), resp2.GetControlEpoch()); err != nil {
				t.Fatalf("advance minute %d: %v", minute, err)
			}
		}
		if !issuer.HasActiveToken("sess-hard", resp2.GetTurnId()) {
			t.Fatal("expected lease still alive at 9m after periodic observe")
		}
		if err := AdvanceClockWithHeartbeats(clk, c, 2*time.Second, 61*time.Second, resp2.GetLeaseId(), resp2.GetControlEpoch()); err != nil {
			t.Fatalf("advance to 10m: %v", err)
		}
		if issuer.HasActiveToken("sess-hard", resp2.GetTurnId()) {
			t.Fatal("expected lease hard-capped at 10m even with regular observes")
		}
	})
}

func TestObserveFirstBusyAndCallerIsolationC2(t *testing.T) {
	hub, _, _, _, starter, _ := setupTestHub(t, true, false)
	c, err := ConnectFakeDesktop(context.Background(), hub, contracts.OriginLocalUDS, DefaultVerifiedPeerInfo(), nil)
	if err != nil {
		t.Fatalf("ConnectFakeDesktop: %v", err)
	}
	defer c.Disconnect()
	waitForClientAttached(t, hub, true)

	_, auth := startAuthorizedTestTurn(t, hub, c, starter, "sess-obs", "cmd-obs", "click save", 0, 0)

	// 1. 首次 act 前未 observe -> ErrComputerStaleSnapshot。
	_, actErr := hub.ExecuteOperation(context.Background(), contracts.ComputerToolCallParams{
		Auth:          auth,
		Operation:     "act",
		ArgumentsJSON: `{"snapshot":"s0","ref":"btn_1","action":"press"}`,
	})
	if !errors.Is(actErr, contracts.ErrComputerStaleSnapshot) {
		t.Fatalf("expected ErrComputerStaleSnapshot before first observe, got %v", actErr)
	}

	// 2. 错误调用方凭据被拒（C2）。
	badCaller := auth
	badCaller.Caller = "subsession_agent"
	if _, err := hub.ExecuteOperation(context.Background(), contracts.ComputerToolCallParams{
		Auth:      badCaller,
		Operation: "observe",
	}); !errors.Is(err, contracts.ErrComputerCallerUnauthorized) {
		t.Fatalf("expected ErrComputerCallerUnauthorized for mismatched caller, got %v", err)
	}

	// 3. 并发 in-flight 普通请求 -> ErrComputerBusy。
	firstDone := make(chan error, 1)
	go func() {
		_, opErr := hub.ExecuteOperation(context.Background(), contracts.ComputerToolCallParams{
			Auth:      auth,
			Operation: "observe",
		})
		firstDone <- opErr
	}()

	// 等待首个 CommandRequest 下发。
	var firstReq *corev1.ComputerCommandRequest
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		f, rErr := c.RecvFrame(context.Background())
		if rErr != nil {
			t.Fatalf("RecvFrame: %v", rErr)
		}
		if cr := f.GetCommandRequest(); cr != nil {
			firstReq = cr
			break
		}
	}
	if firstReq == nil {
		t.Fatal("expected CommandRequest")
	}

	// 并发发送第二条 observe，必须立即返回 ErrComputerBusy。
	_, busyErr := hub.ExecuteOperation(context.Background(), contracts.ComputerToolCallParams{
		Auth:      auth,
		Operation: "observe",
	})
	if !errors.Is(busyErr, contracts.ErrComputerBusy) {
		t.Fatalf("expected ErrComputerBusy on concurrent observe, got %v", busyErr)
	}

	// 先回一次失败的 observe，不应解除 firstObserveRequired。
	_ = c.SendCommandResponse(&corev1.ComputerCommandResponse{
		RequestId:    firstReq.GetRequestId(),
		LeaseId:      firstReq.GetLeaseId(),
		ControlEpoch: firstReq.GetControlEpoch(),
		Ok:           false,
		Delivery:     corev1.ComputerDeliveryOutcome_COMPUTER_DELIVERY_OUTCOME_NOT_DISPATCHED,
		ErrorCode:    "target_lost",
	})
	if fErr := <-firstDone; !errors.Is(fErr, contracts.ErrComputerTargetLost) {
		t.Fatalf("expected ErrComputerTargetLost, got %v", fErr)
	}

	// 验证新一轮成功 observe 才解除 firstObserveRequired。
	_, auth2 := startAuthorizedTestTurn(t, hub, c, starter, "sess-obs", "cmd-obs-2", "click save again", 0, 0)
	obsDone := make(chan error, 1)
	go func() {
		_, opErr := hub.ExecuteOperation(context.Background(), contracts.ComputerToolCallParams{
			Auth:      auth2,
			Operation: "observe",
		})
		obsDone <- opErr
	}()
	for {
		f, rErr := c.RecvFrame(context.Background())
		if rErr != nil {
			t.Fatalf("RecvFrame: %v", rErr)
		}
		if cr := f.GetCommandRequest(); cr != nil && cr.GetTurnId() == auth2.TurnID {
			_ = c.SendCommandResponse(&corev1.ComputerCommandResponse{
				RequestId:    cr.GetRequestId(),
				LeaseId:      cr.GetLeaseId(),
				ControlEpoch: cr.GetControlEpoch(),
				Ok:           true,
				Delivery:     corev1.ComputerDeliveryOutcome_COMPUTER_DELIVERY_OUTCOME_DISPATCHED,
				ResultJson:   `{"snapshot":"s2","nodes":[]}`,
			})
			break
		}
	}
	if err := <-obsDone; err != nil {
		t.Fatalf("expected second observe ok, got %v", err)
	}

	// 现在允许执行 act。
	actDone := make(chan error, 1)
	go func() {
		_, opErr := hub.ExecuteOperation(context.Background(), contracts.ComputerToolCallParams{
			Auth:          auth2,
			Operation:     "act",
			ArgumentsJSON: `{"snapshot":"s2","ref":"btn_1","action":"press"}`,
		})
		actDone <- opErr
	}()
	for {
		f, rErr := c.RecvFrame(context.Background())
		if rErr != nil {
			t.Fatalf("RecvFrame: %v", rErr)
		}
		if cr := f.GetCommandRequest(); cr != nil && cr.GetOperation() == "act" {
			_ = c.SendCommandResponse(&corev1.ComputerCommandResponse{
				RequestId:    cr.GetRequestId(),
				LeaseId:      cr.GetLeaseId(),
				ControlEpoch: cr.GetControlEpoch(),
				Ok:           true,
				Delivery:     corev1.ComputerDeliveryOutcome_COMPUTER_DELIVERY_OUTCOME_DISPATCHED,
				ResultJson:   `{"applied":true}`,
			})
			break
		}
	}
	if err := <-actDone; err != nil {
		t.Fatalf("expected act after observe ok, got %v", err)
	}
}

func TestPreAndPostDispatchTakeoverAndDeliveryUnknownC3(t *testing.T) {
	t.Run("pre_dispatch_takeover_returns_paused_not_dispatched", func(t *testing.T) {
		hub, _, _, _, starter, _ := setupTestHub(t, true, false)
		c, err := ConnectFakeDesktop(context.Background(), hub, contracts.OriginLocalUDS, DefaultVerifiedPeerInfo(), nil)
		if err != nil {
			t.Fatalf("ConnectFakeDesktop: %v", err)
		}
		defer c.Disconnect()
		waitForClientAttached(t, hub, true)

		_, auth := startAuthorizedTestTurn(t, hub, c, starter, "sess-pre", "cmd-pre", "type text", 0, 0)
		// 先完成首次 observe。
		obsCh := make(chan error, 1)
		go func() {
			_, opErr := hub.ExecuteOperation(context.Background(), contracts.ComputerToolCallParams{Auth: auth, Operation: "observe"})
			obsCh <- opErr
		}()
		for {
			f, _ := c.RecvFrame(context.Background())
			if cr := f.GetCommandRequest(); cr != nil {
				_ = c.SendCommandResponse(&corev1.ComputerCommandResponse{
					RequestId: cr.GetRequestId(), LeaseId: cr.GetLeaseId(), ControlEpoch: cr.GetControlEpoch(),
					Ok: true, Delivery: corev1.ComputerDeliveryOutcome_COMPUTER_DELIVERY_OUTCOME_DISPATCHED, ResultJson: `{"snapshot":"s1"}`,
				})
				break
			}
		}
		if err := <-obsCh; err != nil {
			t.Fatalf("observe failed: %v", err)
		}

		// 发起 act，进入 AWAITING_CONFIRMATION，然后人类接管 PAUSED_BY_HUMAN。
		type actRes struct {
			out contracts.ComputerToolCallOutcome
			err error
		}
		actCh := make(chan actRes, 1)
		go func() {
			out, opErr := hub.ExecuteOperation(context.Background(), contracts.ComputerToolCallParams{
				Auth: auth, Operation: "act", ArgumentsJSON: `{"snapshot":"s1","ref":"r1","action":"press"}`,
			})
			actCh <- actRes{out: out, err: opErr}
		}()

		for {
			f, _ := c.RecvFrame(context.Background())
			if cr := f.GetCommandRequest(); cr != nil && cr.GetOperation() == "act" {
				break
			}
		}
		_ = c.SendLeaseState(auth.LeaseID, auth.SessionID, auth.TurnID, auth.ControlEpoch, corev1.ComputerControlState_COMPUTER_CONTROL_STATE_AWAITING_CONFIRMATION, "awaiting_confirmation", true)
		time.Sleep(5 * time.Millisecond)
		_ = c.SendLeaseState(auth.LeaseID, auth.SessionID, auth.TurnID, auth.ControlEpoch, corev1.ComputerControlState_COMPUTER_CONTROL_STATE_PAUSED_BY_HUMAN, "paused_by_human", true)

		res := <-actCh
		if !errors.Is(res.err, contracts.ErrComputerPaused) {
			t.Fatalf("expected ErrComputerPaused on pre-dispatch takeover, got %v", res.err)
		}
		if res.out.Delivery != contracts.ComputerDeliveryNotDispatched {
			t.Fatalf("expected NOT_DISPATCHED, got %s", res.out.Delivery)
		}
	})

	t.Run("post_dispatch_takeover_and_unknown_delivery_blocks_future_act", func(t *testing.T) {
		hub, _, _, _, starter, _ := setupTestHub(t, true, false)
		c, err := ConnectFakeDesktop(context.Background(), hub, contracts.OriginLocalUDS, DefaultVerifiedPeerInfo(), nil)
		if err != nil {
			t.Fatalf("ConnectFakeDesktop: %v", err)
		}
		defer c.Disconnect()
		waitForClientAttached(t, hub, true)

		_, auth := startAuthorizedTestTurn(t, hub, c, starter, "sess-post", "cmd-post", "click submit", 0, 0)
		// 首次 observe。
		obsCh := make(chan error, 1)
		go func() {
			_, opErr := hub.ExecuteOperation(context.Background(), contracts.ComputerToolCallParams{Auth: auth, Operation: "observe"})
			obsCh <- opErr
		}()
		for {
			f, _ := c.RecvFrame(context.Background())
			if cr := f.GetCommandRequest(); cr != nil {
				_ = c.SendCommandResponse(&corev1.ComputerCommandResponse{
					RequestId: cr.GetRequestId(), LeaseId: cr.GetLeaseId(), ControlEpoch: cr.GetControlEpoch(),
					Ok: true, Delivery: corev1.ComputerDeliveryOutcome_COMPUTER_DELIVERY_OUTCOME_DISPATCHED, ResultJson: `{"snapshot":"s1"}`,
				})
				break
			}
		}
		if err := <-obsCh; err != nil {
			t.Fatalf("observe failed: %v", err)
		}

		// 情况 A：桌面明确返回 DELIVERY_UNKNOWN，保留租约但永久锁定状态为 UNKNOWN（禁止后续 act/observe，仍允许 status/release）。
		actCh := make(chan error, 1)
		go func() {
			_, opErr := hub.ExecuteOperation(context.Background(), contracts.ComputerToolCallParams{
				Auth: auth, Operation: "act", ArgumentsJSON: `{"snapshot":"s1","ref":"r1","action":"press"}`,
			})
			actCh <- opErr
		}()
		for {
			f, _ := c.RecvFrame(context.Background())
			if cr := f.GetCommandRequest(); cr != nil && cr.GetOperation() == "act" {
				_ = c.SendCommandResponse(&corev1.ComputerCommandResponse{
					RequestId: cr.GetRequestId(), LeaseId: cr.GetLeaseId(), ControlEpoch: cr.GetControlEpoch(),
					Ok: false, Delivery: corev1.ComputerDeliveryOutcome_COMPUTER_DELIVERY_OUTCOME_UNKNOWN,
					ErrorCode: "delivery_unknown",
				})
				break
			}
		}
		if err := <-actCh; !errors.Is(err, contracts.ErrComputerDeliveryUnknown) {
			t.Fatalf("expected ErrComputerDeliveryUnknown, got %v", err)
		}
		// 后续 act 必须立即被阻断。
		_, nextActErr := hub.ExecuteOperation(context.Background(), contracts.ComputerToolCallParams{
			Auth: auth, Operation: "act", ArgumentsJSON: `{"snapshot":"s1","ref":"r1","action":"press"}`,
		})
		if !errors.Is(nextActErr, contracts.ErrComputerDeliveryUnknown) {
			t.Fatalf("expected subsequent act blocked with ErrComputerDeliveryUnknown, got %v", nextActErr)
		}
		// status 与 release 仍被允许。
		if _, stErr := hub.ExecuteOperation(context.Background(), contracts.ComputerToolCallParams{
			Auth: auth, Operation: "status",
		}); stErr != nil {
			t.Fatalf("expected status allowed when unknown, got %v", stErr)
		}
		if _, relErr := hub.ExecuteOperation(context.Background(), contracts.ComputerToolCallParams{
			Auth: auth, Operation: "release",
		}); relErr != nil {
			t.Fatalf("expected release allowed when unknown, got %v", relErr)
		}

		// 情况 B：跨过 AWAITING_CONFIRMATION -> ACTIVE 派发点后断连，返回 ErrComputerDeliveryUnknown 且发送撤销。
		_, authB := startAuthorizedTestTurn(t, hub, c, starter, "sess-post-2", "cmd-post-2", "submit", 0, 0)
		obsCh2 := make(chan error, 1)
		go func() {
			_, opErr := hub.ExecuteOperation(context.Background(), contracts.ComputerToolCallParams{Auth: authB, Operation: "observe"})
			obsCh2 <- opErr
		}()
		for {
			f, _ := c.RecvFrame(context.Background())
			if cr := f.GetCommandRequest(); cr != nil && cr.GetTurnId() == authB.TurnID {
				_ = c.SendCommandResponse(&corev1.ComputerCommandResponse{
					RequestId: cr.GetRequestId(), LeaseId: cr.GetLeaseId(), ControlEpoch: cr.GetControlEpoch(),
					Ok: true, Delivery: corev1.ComputerDeliveryOutcome_COMPUTER_DELIVERY_OUTCOME_DISPATCHED, ResultJson: `{"snapshot":"s2"}`,
				})
				break
			}
		}
		if err := <-obsCh2; err != nil {
			t.Fatalf("observe2 failed: %v", err)
		}

		actCh2 := make(chan error, 1)
		go func() {
			_, opErr := hub.ExecuteOperation(context.Background(), contracts.ComputerToolCallParams{
				Auth: authB, Operation: "act", ArgumentsJSON: `{"snapshot":"s2","ref":"r2","action":"press"}`,
			})
			actCh2 <- opErr
		}()
		for {
			f, _ := c.RecvFrame(context.Background())
			if cr := f.GetCommandRequest(); cr != nil && cr.GetOperation() == "act" && cr.GetTurnId() == authB.TurnID {
				break
			}
		}
		_ = c.SendLeaseState(authB.LeaseID, authB.SessionID, authB.TurnID, authB.ControlEpoch, corev1.ComputerControlState_COMPUTER_CONTROL_STATE_AWAITING_CONFIRMATION, "awaiting_confirmation", true)
		time.Sleep(5 * time.Millisecond)
		_ = c.SendLeaseState(authB.LeaseID, authB.SessionID, authB.TurnID, authB.ControlEpoch, corev1.ComputerControlState_COMPUTER_CONTROL_STATE_ACTIVE, "active", true)
		time.Sleep(5 * time.Millisecond)
		c.Disconnect()

		if err := <-actCh2; !errors.Is(err, contracts.ErrComputerDeliveryUnknown) {
			t.Fatalf("expected ErrComputerDeliveryUnknown after post-dispatch disconnect, got %v", err)
		}
	})
}

func TestExternalPauseUntilSettlement(t *testing.T) {
	h, _, _, _, _, _ := setupTestHub(t, true, false)
	auth := contracts.MCPCallAuthContext{SessionID: "s", Scope: contracts.MCPTokenScopeSession}
	lease := &activeComputerLease{sessionID: "s", leaseID: "l", turnID: "t", caller: "antigravity_top_level"}
	h.mu.Lock()
	h.recordTerminatedLeaseLocked(lease, contracts.ErrComputerPaused)
	h.mu.Unlock()
	ctx := context.Background()
	if err := h.VerifyTurnCaller(ctx, auth); err != contracts.ErrComputerPaused {
		t.Fatal(err)
	}
	other := auth
	other.SessionID = "other"
	// 其他会话在桌面空闲且自身未被暂停时允许通过 VerifyTurnCaller（自主查询/选窗），但未绑定窗口时 observe 仍返回 ErrComputerNoActiveWindow。
	if err := h.VerifyTurnCaller(ctx, other); err != nil {
		t.Fatalf("expected idle other session allowed to inspect/select, got %v", err)
	}
	if _, err := h.ExecuteOperation(ctx, contracts.ComputerToolCallParams{
		Auth:      other,
		Operation: "observe",
	}); !errors.Is(err, contracts.ErrComputerNoActiveWindow) {
		t.Fatalf("expected ErrComputerNoActiveWindow before select_window, got %v", err)
	}
	h.RevokeTurn(ctx, "s", "t", "turn_settled")
	if err := h.VerifyTurnCaller(ctx, auth); err != nil {
		t.Fatalf("expected paused session unblocked after turn_settled, got %v", err)
	}
}

func TestResolveTopLevelCallerAndExternalSessionScopeAuth(t *testing.T) {
	cases := []struct {
		input string
		want  string
		ok    bool
	}{
		{"HARNESS_KIND_BAMBOO", callerBambooTopLevel, true},
		{"bamboo", callerBambooTopLevel, true},
		{"HARNESS_KIND_ACP", "acp_top_level", true},
		{"HARNESS_KIND_CLAUDE_CODE", "claude_code_top_level", true},
		{"HARNESS_KIND_CODEX", "codex_top_level", true},
		{"HARNESS_KIND_PI", "pi_top_level", true},
		{"HARNESS_KIND_UNSPECIFIED", "", false},
		{"", "", false},
	}
	for _, tc := range cases {
		got, ok := resolveTopLevelCaller(tc.input)
		if got != tc.want || ok != tc.ok {
			t.Fatalf("resolveTopLevelCaller(%q) = (%q, %v), want (%q, %v)", tc.input, got, ok, tc.want, tc.ok)
		}
	}

	hub, _, _, _, starter, _ := setupTestHub(t, true, false)
	c, err := ConnectFakeDesktop(context.Background(), hub, contracts.OriginLocalUDS, DefaultVerifiedPeerInfo(), nil)
	if err != nil {
		t.Fatalf("ConnectFakeDesktop: %v", err)
	}
	defer c.Disconnect()
	waitForClientAttached(t, hub, true)

	// 1. Bamboo 活跃租约绝不放行常规 MCPTokenScopeSession。
	starter.HarnessKind = "HARNESS_KIND_BAMBOO"
	_, bambooAuth := startAuthorizedTestTurn(t, hub, c, starter, "sess-bamboo", "cmd-bamboo", "open", 0, 0)
	if err := hub.VerifyTurnCaller(context.Background(), contracts.MCPCallAuthContext{
		Scope:     contracts.MCPTokenScopeSession,
		SessionID: "sess-bamboo",
	}); !errors.Is(err, contracts.ErrComputerCallerUnauthorized) {
		t.Fatalf("bamboo session token must be denied, got %v", err)
	}
	hub.RevokeTurn(context.Background(), bambooAuth.SessionID, bambooAuth.TurnID, "done")

	// 2. 外部顶层引擎（如 ACP）活跃租约允许同会话 MCPTokenScopeSession，但拒绝其他会话。
	starter.HarnessKind = "HARNESS_KIND_ACP"
	_, acpAuth := startAuthorizedTestTurn(t, hub, c, starter, "sess-acp", "cmd-acp", "play song", 0, 0)
	if acpAuth.Caller != "acp_top_level" {
		t.Fatalf("expected acp_top_level caller, got %q", acpAuth.Caller)
	}
	if err := hub.VerifyTurnCaller(context.Background(), contracts.MCPCallAuthContext{
		Scope:     contracts.MCPTokenScopeSession,
		SessionID: "sess-acp",
	}); err != nil {
		t.Fatalf("expected active external session token authorized, got %v", err)
	}
	if err := hub.VerifyTurnCaller(context.Background(), contracts.MCPCallAuthContext{
		Scope:     contracts.MCPTokenScopeSession,
		SessionID: "sess-other",
	}); !errors.Is(err, contracts.ErrComputerCallerUnauthorized) {
		t.Fatalf("expected cross-session token denied, got %v", err)
	}
	if _, err := hub.ExecuteOperation(context.Background(), contracts.ComputerToolCallParams{
		Auth: contracts.MCPCallAuthContext{
			Scope:     contracts.MCPTokenScopeSession,
			SessionID: "sess-acp",
		},
		Operation: "status",
	}); err != nil {
		t.Fatalf("expected status via external session token allowed, got %v", err)
	}
	hub.RevokeTurn(context.Background(), acpAuth.SessionID, acpAuth.TurnID, "done")
	// 撤销后外部顶层会话回到空闲状态：status 报告 window_bound=false，observe 拒绝执行。
	statusOut, err := hub.ExecuteOperation(context.Background(), contracts.ComputerToolCallParams{
		Auth: contracts.MCPCallAuthContext{
			Scope:     contracts.MCPTokenScopeSession,
			SessionID: "sess-acp",
		},
		Operation: "status",
	})
	if err != nil || !strings.Contains(statusOut.ResultJSON, `"window_bound":false`) {
		t.Fatalf("expected idle status with window_bound=false after revoke, got out=%+v err=%v", statusOut, err)
	}
	if _, err := hub.ExecuteOperation(context.Background(), contracts.ComputerToolCallParams{
		Auth: contracts.MCPCallAuthContext{
			Scope:     contracts.MCPTokenScopeSession,
			SessionID: "sess-acp",
		},
		Operation: "observe",
	}); !errors.Is(err, contracts.ErrComputerNoActiveWindow) {
		t.Fatalf("expected ErrComputerNoActiveWindow after revoke, got %v", err)
	}
}

func TestAutonomousListSelectOpenAndAllowlistRevocation(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC))
	cfg := NewFakeConfigManager(true, false)
	issuer := NewFakeTokenIssuer()
	starter := &FakeTurnStarter{}
	var allowedChanged int
	hub := NewBridgeHub(BridgeHubOptions{
		ConfigManager: cfg,
		Clock:         clk,
		TurnStarter:   starter,
		TokenIssuer:   issuer,
		OnAllowedAppsChanged: func() {
			allowedChanged++
		},
	})

	c, err := ConnectFakeDesktop(context.Background(), hub, contracts.OriginLocalUDS, DefaultVerifiedPeerInfo(), nil)
	if err != nil {
		t.Fatalf("ConnectFakeDesktop: %v", err)
	}
	defer c.Disconnect()
	waitForClientAttached(t, hub, true)

	ctx := context.Background()
	autoAuth := contracts.MCPCallAuthContext{
		Scope:     contracts.MCPTokenScopeComputerTurn,
		SessionID: "sess-auto",
		TurnID:    "turn-auto-1",
		LeaseID:   contracts.ComputerAutonomousLeasePrefix + "turn-auto-1",
		Caller:    callerBambooTopLevel,
	}

	// 1. 空闲态 status 返回 window_bound=false 且 observe 返回 ErrComputerNoActiveWindow。
	st, err := hub.ExecuteOperation(ctx, contracts.ComputerToolCallParams{Auth: autoAuth, Operation: "status"})
	if err != nil || !strings.Contains(st.ResultJSON, `"window_bound":false`) {
		t.Fatalf("expected idle status, got out=%+v err=%v", st, err)
	}
	if _, err := hub.ExecuteOperation(ctx, contracts.ComputerToolCallParams{Auth: autoAuth, Operation: "observe"}); !errors.Is(err, contracts.ErrComputerNoActiveWindow) {
		t.Fatalf("expected ErrComputerNoActiveWindow when idle, got %v", err)
	}

	// 2. list_windows 转发给 Desktop 并原样透传结果。
	listDone := make(chan contracts.ComputerToolCallOutcome, 1)
	listErr := make(chan error, 1)
	go func() {
		out, e := hub.ExecuteOperation(ctx, contracts.ComputerToolCallParams{Auth: autoAuth, Operation: "list_windows", ArgumentsJSON: "{}"})
		listDone <- out
		listErr <- e
	}()
	for {
		f, _ := c.RecvFrame(ctx)
		if cr := f.GetCommandRequest(); cr != nil && cr.GetOperation() == "list_windows" {
			_ = c.SendCommandResponse(&corev1.ComputerCommandResponse{
				RequestId:  cr.GetRequestId(),
				Ok:         true,
				Delivery:   corev1.ComputerDeliveryOutcome_COMPUTER_DELIVERY_OUTCOME_NOT_DISPATCHED,
				ResultJson: `{"windows":[{"target_id":"w1","app_id":"com.apple.Notes","app_name":"Notes","authorized":false}]}`,
			})
			break
		}
	}
	if e := <-listErr; e != nil {
		t.Fatalf("list_windows failed: %v", e)
	}
	if out := <-listDone; !strings.Contains(out.ResultJSON, `"com.apple.Notes"`) {
		t.Fatalf("unexpected list_windows output: %s", out.ResultJSON)
	}

	// 3. select_window 首次授权成功后建立活跃租约，并将 newly_authorized_app_id 持久化进配置白名单。
	selDone := make(chan contracts.ComputerToolCallOutcome, 1)
	selErr := make(chan error, 1)
	go func() {
		out, e := hub.ExecuteOperation(ctx, contracts.ComputerToolCallParams{
			Auth:          autoAuth,
			Operation:     "select_window",
			ArgumentsJSON: `{"target_id":"w1"}`,
		})
		selDone <- out
		selErr <- e
	}()
	for {
		f, _ := c.RecvFrame(ctx)
		if cr := f.GetCommandRequest(); cr != nil && cr.GetOperation() == "select_window" {
			_ = c.SendCommandResponse(&corev1.ComputerCommandResponse{
				RequestId:    cr.GetRequestId(),
				LeaseId:      cr.GetLeaseId(),
				ControlEpoch: cr.GetControlEpoch(),
				Ok:           true,
				Delivery:     corev1.ComputerDeliveryOutcome_COMPUTER_DELIVERY_OUTCOME_DISPATCHED,
				ResultJson:   `{"bound":true,"app_id":"com.apple.Notes","app_name":"Notes","target_alias":"Notes","target_fingerprint":"fp-notes","newly_authorized_app_id":"Com.Apple.Notes"}`,
			})
			break
		}
	}
	if e := <-selErr; e != nil {
		t.Fatalf("select_window failed: %v", e)
	}
	_ = <-selDone
	if allowedChanged != 1 {
		t.Fatalf("expected OnAllowedAppsChanged called once, got %d", allowedChanged)
	}
	statusAfterBind := hub.Status(ctx, autoAuth)
	if statusAfterBind.ActiveLeaseID == "" || len(statusAfterBind.AllowedApps) != 1 || statusAfterBind.AllowedApps[0] != "com.apple.notes" {
		t.Fatalf("unexpected status after select_window: %+v", statusAfterBind)
	}

	// 4. 在该自主租约上 observe 成功，且用户从设置中撤销该软件白名单后立即销毁活跃租约！
	obsErr := make(chan error, 1)
	go func() {
		_, e := hub.ExecuteOperation(ctx, contracts.ComputerToolCallParams{Auth: autoAuth, Operation: "observe", ArgumentsJSON: `{"image":false}`})
		obsErr <- e
	}()
	for {
		f, _ := c.RecvFrame(ctx)
		if cr := f.GetCommandRequest(); cr != nil && cr.GetOperation() == "observe" {
			_ = c.SendCommandResponse(&corev1.ComputerCommandResponse{
				RequestId:    cr.GetRequestId(),
				LeaseId:      cr.GetLeaseId(),
				ControlEpoch: cr.GetControlEpoch(),
				Ok:           true,
				Delivery:     corev1.ComputerDeliveryOutcome_COMPUTER_DELIVERY_OUTCOME_DISPATCHED,
				ResultJson:   `{"snapshot":"s-auto-1"}`,
			})
			break
		}
	}
	if e := <-obsErr; e != nil {
		t.Fatalf("observe on autonomous lease failed: %v", e)
	}

	// 从白名单移除 com.apple.notes 并触发设置变更钩子，租约必须立即被回收。
	cfg.SetAllowedApps(nil)
	hub.OnComputerSettingsChanged(ctx)
	if afterRevoke := hub.Status(ctx, autoAuth); afterRevoke.ActiveLeaseID != "" {
		t.Fatalf("expected active lease revoked when app removed from allowed_apps, got %+v", afterRevoke)
	}

	// 5. open_app 启动但尚未出现可绑定窗口（bound=false）时，不占用活跃租约，但仍持久化新授权软件。
	openDone := make(chan contracts.ComputerToolCallOutcome, 1)
	openErr := make(chan error, 1)
	go func() {
		out, e := hub.ExecuteOperation(ctx, contracts.ComputerToolCallParams{
			Auth:          autoAuth,
			Operation:     "open_app",
			ArgumentsJSON: `{"app_name":"Calculator"}`,
		})
		openDone <- out
		openErr <- e
	}()
	for {
		f, _ := c.RecvFrame(ctx)
		if cr := f.GetCommandRequest(); cr != nil && cr.GetOperation() == "open_app" {
			_ = c.SendCommandResponse(&corev1.ComputerCommandResponse{
				RequestId:    cr.GetRequestId(),
				LeaseId:      cr.GetLeaseId(),
				ControlEpoch: cr.GetControlEpoch(),
				Ok:           true,
				Delivery:     corev1.ComputerDeliveryOutcome_COMPUTER_DELIVERY_OUTCOME_NOT_DISPATCHED,
				ResultJson:   `{"launched":true,"bound":false,"app_id":"com.apple.calculator","app_name":"Calculator","newly_authorized_app_id":"com.apple.calculator"}`,
			})
			break
		}
	}
	if e := <-openErr; e != nil {
		t.Fatalf("open_app failed: %v", e)
	}
	var openRes map[string]any
	_ = json.Unmarshal([]byte((<-openDone).ResultJSON), &openRes)
	if openRes["launched"] != true || openRes["bound"] != false {
		t.Fatalf("unexpected open_app response: %+v", openRes)
	}
	stAfterOpen := hub.Status(ctx, autoAuth)
	if stAfterOpen.ActiveLeaseID != "" || len(stAfterOpen.AllowedApps) != 1 || stAfterOpen.AllowedApps[0] != "com.apple.calculator" {
		t.Fatalf("expected no active lease and persisted calculator allowlist, got %+v", stAfterOpen)
	}
}
