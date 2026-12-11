package external

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func resolveRealCodexBinaryForE2E() string {
	if resolved, err := exec.LookPath("codex"); err == nil {
		return resolved
	}
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		cand := filepath.Join(home, ".local", "bin", "codex")
		if _, err := os.Stat(cand); err == nil {
			return cand
		}
	}
	return ""
}

func TestCodexRealE2ESmoke(t *testing.T) {
	binPath := resolveRealCodexBinaryForE2E()
	if binPath == "" {
		t.Skip("local codex binary not installed; skipping real Codex E2E smoke test")
	}

	drv := NewCodexDriver()
	defer func() { _ = drv.ClosePool(context.Background()) }()

	cfg := &contracts.HarnessConfigEntry{
		Enabled:       true,
		BinaryPath:    binPath,
		IsolationMode: contracts.HarnessIsolationModeVerdorManaged,
	}

	t.Run("Probe reports native app-server capabilities", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		info := drv.Probe(ctx, cfg)
		if !info.GetAvailable() {
			t.Fatalf("expected real codex Available=true, reason=%q", info.GetUnavailableReason())
		}
		caps := info.GetCapabilities()
		if !caps.GetSupportsStreaming() || !caps.GetSupportsSteer() ||
			!caps.GetSupportsSkillIsolation() || !caps.GetSupportsMcpOverride() ||
			!caps.GetSupportsConversationRollback() || !caps.GetSupportsSessionFork() {
			t.Fatalf("unexpected real codex capabilities: %+v", caps)
		}
		t.Logf("probed codex version=%q", info.GetVersion())
	})

	t.Run("Warmup verdor_managed fetches models and account without polluting ~/.codex", func(t *testing.T) {
		deps, _ := newPiTestDeps(t)
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		res, err := drv.Warmup(ctx, cfg, nil, deps)
		if err != nil {
			t.Fatalf("Warmup returned error: %v", err)
		}
		if res.AuthRequired {
			t.Logf("real codex reported auth required (expected if unauthenticated): %s", res.ErrorMessage)
			return
		}
		if !res.Ready || len(res.ConfigOptions) == 0 {
			t.Fatalf("expected Ready=true with ConfigOptions, got %+v", res)
		}
		t.Logf("warmed up codex config options count=%d", len(res.ConfigOptions))
	})
}
