package external

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
)

func TestCrossDriverYOLOPermissionAliases(t *testing.T) {
	yoloAliases := []string{
		"yolo",
		"bypassPermissions",
		"bypass-permissions",
		"bypass_permissions",
		"dangerously-skip-permissions",
		"dangerously_skip_permissions",
		"full",
	}
	for _, raw := range yoloAliases {
		if got := mapVerdorModeToClaude(raw); got != "bypassPermissions" {
			t.Fatalf("mapVerdorModeToClaude(%q) = %q, want bypassPermissions", raw, got)
		}
		vMode, approval, sandboxMode, policy := mapVerdorModeToCodex(raw, nil)
		if vMode != "yolo" || approval != "never" || sandboxMode != "danger-full-access" || policy == nil || policy.Type != "dangerFullAccess" {
			t.Fatalf("mapVerdorModeToCodex(%q) unexpected: mode=%q approval=%q sandbox=%q policy=%+v", raw, vMode, approval, sandboxMode, policy)
		}
		if !isValidCodexMode(raw) {
			t.Fatalf("expected isValidCodexMode(%q) == true", raw)
		}
		if got := normalizePiPermissionMode(raw); got != "yolo" {
			t.Fatalf("normalizePiPermissionMode(%q) = %q, want yolo", raw, got)
		}
	}

	if got := mapVerdorModeToClaude("ask"); got != "default" {
		t.Fatalf("mapVerdorModeToClaude(ask) = %q, want default", got)
	}
	if got := normalizePiPermissionMode("ask"); got != "default" {
		t.Fatalf("normalizePiPermissionMode(ask) = %q, want default", got)
	}
}

func TestClaudeDriverOpen_AcceptsPermissionModeAndSkipPermissionsOptions(t *testing.T) {
	tmpRoot := t.TempDir()
	binPath := filepath.Join(tmpRoot, "claude")
	if err := os.WriteFile(binPath, []byte(mockClaudeScript), 0o755); err != nil {
		t.Fatalf("write mock claude: %v", err)
	}
	homeDir := filepath.Join(tmpRoot, "home")
	workDir := filepath.Join(tmpRoot, "repo")
	if err := os.MkdirAll(homeDir, 0o700); err != nil {
		t.Fatalf("mkdir homeDir: %v", err)
	}
	if err := os.MkdirAll(workDir, 0o755); err != nil {
		t.Fatalf("mkdir workDir: %v", err)
	}
	t.Setenv("HOME", homeDir)

	cases := []struct {
		name string
		opts map[string]string
	}{
		{
			name: "permission_mode_yolo",
			opts: map[string]string{
				"binary_path":     binPath,
				"permission_mode": "yolo",
			},
		},
		{
			name: "dangerously_skip_permissions_true",
			opts: map[string]string{
				"binary_path":                binPath,
				"dangerously_skip_permissions": "true",
			},
		},
	}

	drv := NewClaudeCodeDriver()
	for idx, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			logPath := filepath.Join(tmpRoot, tc.name+".log")
			t.Setenv("MOCK_CLAUDE_LOG", logPath)
			t.Setenv("ANTHROPIC_AUTH_TOKEN", "sk-test-token")

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			sess, err := drv.Open(ctx, contracts.OpenSessionOptions{
				SessionID:      "sess-claude-" + tc.name,
				EffectiveCWD:   workDir,
				WorkspaceRoot:  workDir,
				HarnessKind:    corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
				IsolationMode:  contracts.HarnessIsolationModePassthrough,
				HarnessOptions: tc.opts,
			}, &contracts.HarnessConfigEntry{
				Enabled:    true,
				BinaryPath: binPath,
			}, harness.DriverDeps{})
			if err != nil {
				t.Fatalf("Claude Open(%s) failed: %v", tc.name, err)
			}
			defer func() { _ = sess.Close(context.Background()) }()

			cfgOpts := sess.(contracts.ConfigOptionsSession).ConfigOptions()
			if got := contracts.ExtractPermissionModeFromConfigOptions(cfgOpts); !contracts.IsYOLOPermissionMode(got) {
				t.Fatalf("case %d (%s): expected YOLO in ConfigOptions, got %q", idx, tc.name, got)
			}

			rawLog, err := os.ReadFile(logPath)
			if err != nil {
				t.Fatalf("read mock log: %v", err)
			}
			var entry struct {
				Args []string `json:"args"`
			}
			if err := json.Unmarshal([]byte(strings.Split(strings.TrimSpace(string(rawLog)), "\n")[0]), &entry); err != nil {
				t.Fatalf("unmarshal log: %v", err)
			}
			permIdx := slices.Index(entry.Args, "--permission-mode")
			if permIdx < 0 || permIdx+1 >= len(entry.Args) || entry.Args[permIdx+1] != "bypassPermissions" {
				t.Fatalf("expected --permission-mode bypassPermissions in claude CLI args, got %v", entry.Args)
			}
		})
	}
}
