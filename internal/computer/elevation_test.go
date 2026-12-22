package computer

import (
	"context"
	"strings"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestElevationStatusRecoversSameTurn(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	hub := NewBridgeHub(BridgeHubOptions{ConfigManager: NewFakeConfigManager(true, false)})
	client, err := ConnectFakeDesktop(ctx, hub, contracts.OriginLocalUDS, DefaultVerifiedPeerInfo(), &corev1.ComputerClientHello{
		ProtocolVersion: contracts.ProtocolVersion, ClientId: "desktop-win",
		Capabilities: &corev1.ComputerCapabilities{Platform: "win32", IndependentStopReady: true, SemanticRead: true, SemanticWrite: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Disconnect()
	waitForClientAttached(t, hub, true)
	recovered := false
	auth := contracts.MCPCallAuthContext{SessionID: "s", TurnID: "t", LeaseID: contracts.ComputerAutonomousLeasePrefix + "t", Scope: contracts.MCPTokenScopeComputerTurn, Caller: callerBambooTopLevel}
	for _, op := range []string{"status", "select_window", "open_app", "list_windows", "status"} {
		code := "awaiting_elevation"
		if op == "status" && recovered {
			code = ""
		}
		done := make(chan error, 1)
		go func() {
			_, e := hub.ExecuteOperation(ctx, contracts.ComputerToolCallParams{Auth: auth, Operation: op})
			done <- e
		}()
		for {
			f, e := client.RecvFrame(ctx)
			if e != nil {
				t.Fatal(e)
			}
			if req := f.GetCommandRequest(); req != nil {
				if req.GetOperation() != "list_windows" {
					t.Fatalf("unexpected dispatch during probe: %s", req.GetOperation())
				}
				if e := client.SendCommandResponse(&corev1.ComputerCommandResponse{RequestId: req.GetRequestId(), Ok: code == "", ErrorCode: code, ResultJson: `{"windows":[]}`}); e != nil {
					t.Fatal(e)
				}
				break
			}
		}
		if e := <-done; (code != "" && e != contracts.ErrComputerAwaitingElevation) || (code == "" && e != nil) {
			t.Fatalf("status %q: %v", code, e)
		}
		recovered = op == "list_windows"
		if e := hub.VerifyTurnCaller(ctx, auth); e != nil {
			t.Fatal(e)
		}
	}
}

func TestWindowsElevationErrors(t *testing.T) {
	for _, code := range []string{"awaiting_elevation", "elevated_target"} {
		err := mapComputerErrorCode(code, "")
		if err == contracts.ErrComputerPaused || errorCodeFromErr(err) != code || !strings.Contains(err.Error(), code) {
			t.Errorf("%s: %v", code, err)
		}
	}
	if mapComputerErrorCode("paused_by_human", "") != contracts.ErrComputerPaused {
		t.Fatal("human takeover must remain terminal")
	}
}

func TestWindowsStatusFallsThroughOnSessionUnavailable(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	hub := NewBridgeHub(BridgeHubOptions{ConfigManager: NewFakeConfigManager(true, false)})
	client, err := ConnectFakeDesktop(ctx, hub, contracts.OriginLocalUDS, DefaultVerifiedPeerInfo(), &corev1.ComputerClientHello{
		ProtocolVersion: contracts.ProtocolVersion, ClientId: "desktop-win-rdp",
		Capabilities: &corev1.ComputerCapabilities{
			Platform: "win32", SessionType: "rdp", MissingRequirements: []string{"active_console_session"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Disconnect()
	waitForClientAttached(t, hub, true)

	auth := contracts.MCPCallAuthContext{
		SessionID: "s-rdp", TurnID: "t-rdp",
		LeaseID: contracts.ComputerAutonomousLeasePrefix + "t-rdp",
		Scope:   contracts.MCPTokenScopeComputerTurn, Caller: callerBambooTopLevel,
	}
	type res struct {
		out contracts.ComputerToolCallOutcome
		err error
	}
	done := make(chan res, 1)
	go func() {
		out, e := hub.ExecuteOperation(ctx, contracts.ComputerToolCallParams{Auth: auth, Operation: "status"})
		done <- res{out, e}
	}()
	for {
		f, e := client.RecvFrame(ctx)
		if e != nil {
			t.Fatal(e)
		}
		if req := f.GetCommandRequest(); req != nil {
			if e := client.SendCommandResponse(&corev1.ComputerCommandResponse{
				RequestId: req.GetRequestId(), Ok: false, ErrorCode: "session_unavailable",
				ErrorMessage: "No active local console graphical session",
			}); e != nil {
				t.Fatal(e)
			}
			break
		}
	}
	r := <-done
	if r.err != nil {
		t.Fatalf("status on RDP session_unavailable should return structured status, got err: %v", r.err)
	}
	if !strings.Contains(r.out.ResultJSON, "active_console_session") {
		t.Fatalf("expected structured diagnostics in status payload, got: %s", r.out.ResultJSON)
	}
}
