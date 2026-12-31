package daemon

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestNodeServerHandshakePopulatesCanonicalHomeDir(t *testing.T) {
	realHome := t.TempDir()
	canonicalHome, err := filepath.EvalSymlinks(realHome)
	if err != nil {
		t.Fatalf("EvalSymlinks: %v", err)
	}
	canonicalHome = filepath.Clean(canonicalHome)

	linkHome := filepath.Join(t.TempDir(), "home-symlink")
	if err := os.Symlink(canonicalHome, linkHome); err != nil {
		t.Fatalf("Symlink: %v", err)
	}

	srv := NewNodeServer(NodeServerConfig{
		DaemonID:      "daemon-test-home",
		DaemonEpoch:   "epoch-1",
		DaemonVersion: "1.0.0-test",
		HomeDir:       linkHome,
	})
	resp, err := srv.Handshake(context.Background(), &corev1.HandshakeRequest{
		ClientVersion: "1.0.0",
	})
	if err != nil {
		t.Fatalf("Handshake failed: %v", err)
	}
	if resp.GetHomeDir() != canonicalHome {
		t.Fatalf("Handshake HomeDir = %q, want %q", resp.GetHomeDir(), canonicalHome)
	}
}

func TestNodeServerHandshakeInvalidHomeDirDegradesWithoutFailing(t *testing.T) {
	badFile := filepath.Join(t.TempDir(), "plain-file")
	if err := os.WriteFile(badFile, []byte("not a dir"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	for _, override := range []string{badFile, filepath.Join(t.TempDir(), "missing-home")} {
		srv := NewNodeServer(NodeServerConfig{
			DaemonID:    "daemon-test-bad-home",
			DaemonEpoch: "epoch-2",
			HomeDir:     override,
		})
		resp, err := srv.Handshake(context.Background(), &corev1.HandshakeRequest{ClientVersion: "1.0.0"})
		if err != nil {
			t.Fatalf("Handshake(%q) should not fail, got: %v", override, err)
		}
		if resp.GetHomeDir() != "" {
			t.Fatalf("Handshake(%q) HomeDir = %q, want empty", override, resp.GetHomeDir())
		}
	}
}

type stubPluginActivationServer struct {
	PluginRuntimeServer
	gotReq *corev1.EvaluatePluginActivationsRequest
	resp   *corev1.EvaluatePluginActivationsResponse
}

func (s *stubPluginActivationServer) EvaluatePluginActivations(_ context.Context, req *corev1.EvaluatePluginActivationsRequest) (*corev1.EvaluatePluginActivationsResponse, error) {
	s.gotReq = req
	return s.resp, nil
}

func TestPluginServerEvaluatePluginActivationsDelegation(t *testing.T) {
	unavail := NewPluginServer(nil)
	if _, err := unavail.EvaluatePluginActivations(context.Background(), &corev1.EvaluatePluginActivationsRequest{}); status.Code(err) != codes.Unimplemented && status.Code(err) != codes.Unavailable {
		t.Fatalf("nil broker expected codes.Unimplemented or codes.Unavailable, got %v", err)
	}

	stub := &stubPluginActivationServer{
		resp: &corev1.EvaluatePluginActivationsResponse{
			Results: []*corev1.PluginActivationResult{{PluginId: "verdor-github", Active: true}},
		},
	}
	srv := NewPluginServerWithRuntime(nil, stub)
	req := &corev1.EvaluatePluginActivationsRequest{
		PluginIds: []string{"verdor-github"},
		Context:   &corev1.PluginActivationContext{Surface: "right_side", ContextKind: "welcome"},
	}
	resp, err := srv.EvaluatePluginActivations(context.Background(), req)
	if err != nil {
		t.Fatalf("EvaluatePluginActivations failed: %v", err)
	}
	if stub.gotReq == nil || len(stub.gotReq.GetPluginIds()) != 1 || stub.gotReq.GetPluginIds()[0] != "verdor-github" ||
		stub.gotReq.GetContext().GetContextKind() != "welcome" || len(resp.GetResults()) != 1 || !resp.GetResults()[0].GetActive() {
		t.Fatalf("unexpected delegated result: gotReq=%+v resp=%+v", stub.gotReq, resp)
	}
}
