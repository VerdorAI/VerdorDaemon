package external

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func resolveRealClaudeBinaryForE2E() string {
	if resolved, err := exec.LookPath("claude"); err == nil {
		return resolved
	}
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		cand := filepath.Join(home, ".local", "bin", "claude")
		if _, err := os.Stat(cand); err == nil {
			return cand
		}
	}
	return ""
}

func TestClaudeRealE2ESmoke(t *testing.T) {
	binPath := resolveRealClaudeBinaryForE2E()
	if binPath == "" {
		t.Skip("local claude binary not installed; skipping real Claude E2E smoke test")
	}

	homeDir, _ := os.UserHomeDir()
	projectsDir := filepath.Join(homeDir, ".claude", "projects")
	defer func() {
		entries, err := os.ReadDir(projectsDir)
		if err != nil {
			return
		}
		for _, ent := range entries {
			if strings.Contains(ent.Name(), "verdor-warmup-claude-") {
				t.Fatalf("real user ~/.claude/projects leaked warmup dir %q", ent.Name())
			}
		}
	}()

	drv := NewClaudeCodeDriver()
	cfg := &contracts.HarnessConfigEntry{
		Enabled:       true,
		BinaryPath:    binPath,
		IsolationMode: contracts.HarnessIsolationModeVerdorManaged,
	}

	t.Run("Probe reports native stream-json capabilities", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		info := drv.Probe(ctx, cfg)
		if !info.GetAvailable() {
			t.Fatalf("expected real claude Available=true, reason=%q", info.GetUnavailableReason())
		}
		caps := info.GetCapabilities()
		if !caps.GetSupportsStreaming() || !caps.GetSupportsApprovalRewrite() ||
			!caps.GetSupportsSkillIsolation() || !caps.GetSupportsMcpOverride() ||
			!caps.GetSupportsConversationRollback() {
			t.Fatalf("unexpected real claude capabilities: %+v", caps)
		}
		t.Logf("probed claude version=%q", info.GetVersion())
	})

	t.Run("Warmup verdor_managed initializes without leaking session files", func(t *testing.T) {
		deps, _ := newPiTestDeps(t)
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		res, err := drv.Warmup(ctx, cfg, nil, deps)
		if err != nil {
			t.Fatalf("Warmup returned error: %v", err)
		}
		if res.AuthRequired {
			t.Logf("real claude reported auth required (expected if unauthenticated): %s", res.ErrorMessage)
			return
		}
		if !res.Ready || len(res.ConfigOptions) == 0 {
			t.Fatalf("expected Ready=true with ConfigOptions, got %+v", res)
		}
		t.Logf("warmed up claude config options count=%d", len(res.ConfigOptions))
	})
}
