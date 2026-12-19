package harness

import (
	"os"
	"path/filepath"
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

	// 写入 `AGY_CLI_FORCE_FILE_TOKEN_STORAGE=1` 生成的真实文件令牌后，必须被准确识别为已登录凭据。
	if err := os.WriteFile(filepath.Join(cliDir, "antigravity-oauth-token-unified"), []byte(`{"access_token":"x"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if !hasLocalHostCredentials("antigravity", homeDir) {
		t.Fatalf("antigravity-oauth-token-unified must be recognized as host login credentials")
	}
	if !hasIsolatedAccountCredentials("antigravity", homeDir) {
		t.Fatalf("antigravity-oauth-token-unified must be recognized as isolated account login credentials")
	}

	// 全平台（含 macOS）均通过 AGY_CLI_FORCE_FILE_TOKEN_STORAGE=1 支持原生目录隔离多账号。
	if got := MultiAccountSupportForProvider("antigravity"); got != corev1.HarnessMultiAccountSupport_HARNESS_MULTI_ACCOUNT_SUPPORT_NATIVE_ISOLATED_DIR {
		t.Fatalf("expected NATIVE_ISOLATED_DIR for antigravity, got %v", got)
	}
	// Pi 直接读取本机列表，不支持多账号登录管理。
	if got := MultiAccountSupportForProvider("pi"); got != corev1.HarnessMultiAccountSupport_HARNESS_MULTI_ACCOUNT_SUPPORT_UNSUPPORTED {
		t.Fatalf("expected UNSUPPORTED for pi, got %v", got)
	}
}
