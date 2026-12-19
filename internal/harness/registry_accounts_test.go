package harness

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

func TestAntigravityStatePbtxtNotTreatedAsCredentials(t *testing.T) {
	homeDir := t.TempDir()
	cliDir := filepath.Join(homeDir, ".gemini", "antigravity-cli")
	stateDir := filepath.Join(homeDir, ".gemini", "antigravity")
	if err := os.MkdirAll(cliDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(stateDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cliDir, "jetski_state.pbtxt"), []byte("post_onboarding {}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stateDir, "antigravity_state.pbtxt"), []byte("product_skin: \"default\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	if hasLocalHostCredentials("antigravity", homeDir) {
		t.Fatalf("jetski_state.pbtxt / antigravity_state.pbtxt must not be treated as host login credentials")
	}
	if hasIsolatedAccountCredentials("antigravity", homeDir) {
		t.Fatalf("jetski_state.pbtxt / antigravity_state.pbtxt must not be treated as isolated account login credentials")
	}

	if runtime.GOOS == "darwin" {
		if got := MultiAccountSupportForProvider("antigravity"); got != corev1.HarnessMultiAccountSupport_HARNESS_MULTI_ACCOUNT_SUPPORT_UNSUPPORTED {
			t.Fatalf("expected UNSUPPORTED for antigravity on darwin, got %v", got)
		}
	}
}
