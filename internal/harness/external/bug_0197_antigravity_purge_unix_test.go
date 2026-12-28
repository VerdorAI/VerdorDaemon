//go:build !windows

package external

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/uuid"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestAntigravityPurgeControlledHomePassthroughAndNoRetryStorm(t *testing.T) {
	stateDir := t.TempDir()
	fakeHostHome := t.TempDir()
	t.Setenv("HOME", fakeHostHome)

	acctGemini := filepath.Join(stateDir, "harness-accounts", "antigravity", "acct_test01", ".gemini")
	cleanGemini := filepath.Join(stateDir, "harness-profiles", "agy-clean")
	hostGemini := filepath.Join(fakeHostHome, ".gemini")

	// 1. 模拟真实 agy 忽略 GEMINI_DIR、仅按 $HOME/.gemini/antigravity-cli/conversations/ 删除的桩脚本。
	logPath := filepath.Join(stateDir, "calls.log")
	realLikeAgy := filepath.Join(stateDir, "mock-agy-home-only.sh")
	script := `#!/bin/sh
echo "HOME=$HOME ARGS=$*" >> "` + logPath + `"
if [ "$1" = "conversations" ] && [ "$2" = "clean" ] && [ "$3" = "--yes" ]; then
  shift 3
  for id in "$@"; do
    f="$HOME/.gemini/antigravity-cli/conversations/$id.db"
    if [ ! -f "$f" ]; then
      echo "Error: conversation \"$id\" not found" >&2
      exit 1
    fi
    rm -f "$f"
  done
  exit 0
fi
exit 2
`
	if err := os.WriteFile(realLikeAgy, []byte(script), 0o700); err != nil {
		t.Fatalf("write mock agy: %v", err)
	}

	// 2. 永远报 "not found" 却不删文件的故障脚本 -> 验证绝不静默假成功。
	buggyAgy := filepath.Join(stateDir, "mock-agy-notfound.sh")
	if err := os.WriteFile(buggyAgy, []byte("#!/bin/sh\necho 'Error: conversation \"stub\" not found' >&2\nexit 1\n"), 0o700); err != nil {
		t.Fatalf("write buggy agy: %v", err)
	}

	// 3. 系统性故障脚本（退出码 2 且无 not found）-> 验证批量调用仅执行 1 次，绝不退化为 N+1 重试风暴（P1-4.2）。
	sysFailLog := filepath.Join(stateDir, "sysfail.log")
	sysFailAgy := filepath.Join(stateDir, "mock-agy-sysfail.sh")
	sysFailScript := "#!/bin/sh\necho \"CALL $*\" >> \"" + sysFailLog + "\"\necho 'Error: database is locked' >&2\nexit 2\n"
	if err := os.WriteFile(sysFailAgy, []byte(sysFailScript), 0o700); err != nil {
		t.Fatalf("write sysfail agy: %v", err)
	}

	drv := NewAntigravityDriverWithPaths("", stateDir)

	// 2A. 故障脚本返回 not found 但文件仍在磁盘上 -> 必须报错！
	stuckID := uuid.NewString()
	stuckPath := mustWriteDummyConvDB(t, acctGemini, stuckID, 1024)
	buggyProf, _ := json.Marshal(antigravityPurgeProfile{BinaryPath: buggyAgy, GeminiDir: acctGemini})
	err := drv.PurgeExternalSession(context.Background(), contracts.HarnessStoragePurgeTarget{
		OriginSessionID:   "sess-stuck",
		HarnessKind:       corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		ProviderID:        "antigravity",
		ExternalSessionID: stuckID,
		LaunchProfileJSON: string(buggyProf),
	})
	if err == nil || !strings.Contains(err.Error(), "left snapshot") {
		t.Fatalf("expected post-clean Lstat error when file stays on disk, got: %v", err)
	}
	if _, sErr := os.Lstat(stuckPath); sErr != nil {
		t.Fatalf("expected stuck file still on disk, stat err=%v", sErr)
	}

	// 2B. 独立多账号目录 acct_test01/.gemini：直指 HOME=acct_test01 精准物理删除。
	acctID := uuid.NewString()
	acctPath := mustWriteDummyConvDB(t, acctGemini, acctID, 2048)
	acctProf, _ := json.Marshal(antigravityPurgeProfile{BinaryPath: realLikeAgy, GeminiDir: acctGemini})
	if err := drv.PurgeExternalSession(context.Background(), contracts.HarnessStoragePurgeTarget{
		HarnessKind:       corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		ProviderID:        "antigravity",
		ExternalSessionID: acctID,
		LaunchProfileJSON: string(acctProf),
	}); err != nil {
		t.Fatalf("PurgeExternalSession acct failed: %v", err)
	}
	if _, sErr := os.Lstat(acctPath); !os.IsNotExist(sErr) {
		t.Fatalf("expected acct db removed, stat err=%v", sErr)
	}

	// 2C. 旧隔离目录 agy-clean：通过 0700 临时桥接 HOME 精准删除。
	cleanID := uuid.NewString()
	cleanPath := mustWriteDummyConvDB(t, cleanGemini, cleanID, 2048)
	cleanProf, _ := json.Marshal(antigravityPurgeProfile{BinaryPath: realLikeAgy, GeminiDir: cleanGemini})
	if err := drv.PurgeExternalSession(context.Background(), contracts.HarnessStoragePurgeTarget{
		HarnessKind:       corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		ProviderID:        "antigravity",
		ExternalSessionID: cleanID,
		LaunchProfileJSON: string(cleanProf),
	}); err != nil {
		t.Fatalf("PurgeExternalSession agy-clean failed: %v", err)
	}
	if _, sErr := os.Lstat(cleanPath); !os.IsNotExist(sErr) {
		t.Fatalf("expected agy-clean db removed, stat err=%v", sErr)
	}

	// 2D. P1-1：passthrough + account_id="default" 即使 agy-clean 存在同名文件，也精准清理宿主 ~/.gemini 而不误伤 agy-clean。
	passID := uuid.NewString()
	cleanKeepPath := mustWriteDummyConvDB(t, cleanGemini, passID, 1024)
	hostDelPath := mustWriteDummyConvDB(t, hostGemini, passID, 1024)
	passProf, _ := json.Marshal(antigravityPurgeProfile{
		BinaryPath:    realLikeAgy,
		AccountID:     "default",
		IsolationMode: contracts.HarnessIsolationModePassthrough,
	})
	if err := drv.PurgeExternalSession(context.Background(), contracts.HarnessStoragePurgeTarget{
		HarnessKind:       corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		ProviderID:        "antigravity",
		ExternalSessionID: passID,
		LaunchProfileJSON: string(passProf),
	}); err != nil {
		t.Fatalf("PurgeExternalSession passthrough failed: %v", err)
	}
	if _, sErr := os.Lstat(hostDelPath); !os.IsNotExist(sErr) {
		t.Fatalf("expected host ~/.gemini passthrough db removed, stat err=%v", sErr)
	}
	if _, sErr := os.Lstat(cleanKeepPath); sErr != nil {
		t.Fatalf("agy-clean sibling file must stay untouched during passthrough purge: %v", sErr)
	}

	// 2E. 同域批量清理：3 个文件在单次 agy 调用中全量清空。
	_ = os.Remove(logPath)
	b1, b2, b3 := uuid.NewString(), uuid.NewString(), uuid.NewString()
	p1 := mustWriteDummyConvDB(t, acctGemini, b1, 512)
	p2 := mustWriteDummyConvDB(t, acctGemini, b2, 512)
	p3 := mustWriteDummyConvDB(t, acctGemini, b3, 512)
	batchErrs := drv.PurgeExternalSessionsBatch(context.Background(), []contracts.HarnessStoragePurgeTarget{
		{HarnessKind: corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, ProviderID: "antigravity", ExternalSessionID: b1, LaunchProfileJSON: string(acctProf)},
		{HarnessKind: corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, ProviderID: "antigravity", ExternalSessionID: b2, LaunchProfileJSON: string(acctProf)},
		{HarnessKind: corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, ProviderID: "antigravity", ExternalSessionID: b3, LaunchProfileJSON: string(acctProf)},
	})
	if len(batchErrs) != 0 {
		t.Fatalf("expected zero batch errors, got %v", batchErrs)
	}
	for _, p := range []string{p1, p2, p3} {
		if _, sErr := os.Lstat(p); !os.IsNotExist(sErr) {
			t.Fatalf("expected batch db %s removed, stat err=%v", p, sErr)
		}
	}
	logRaw, _ := os.ReadFile(logPath)
	if lines := strings.Split(strings.TrimSpace(string(logRaw)), "\n"); len(lines) != 1 {
		t.Fatalf("expected 1 batched agy call for 3 same-dir IDs, got %d: %q", len(lines), string(logRaw))
	}

	// 2F. P1-4.2：系统性错误（database is locked）下绝不退化为 1+3 次逐条重试风暴！
	f1, f2, f3 := uuid.NewString(), uuid.NewString(), uuid.NewString()
	mustWriteDummyConvDB(t, acctGemini, f1, 512)
	mustWriteDummyConvDB(t, acctGemini, f2, 512)
	mustWriteDummyConvDB(t, acctGemini, f3, 512)
	sysFailProf, _ := json.Marshal(antigravityPurgeProfile{BinaryPath: sysFailAgy, GeminiDir: acctGemini})
	sysErrs := drv.PurgeExternalSessionsBatch(context.Background(), []contracts.HarnessStoragePurgeTarget{
		{HarnessKind: corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, ProviderID: "antigravity", ExternalSessionID: f1, LaunchProfileJSON: string(sysFailProf)},
		{HarnessKind: corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, ProviderID: "antigravity", ExternalSessionID: f2, LaunchProfileJSON: string(sysFailProf)},
		{HarnessKind: corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, ProviderID: "antigravity", ExternalSessionID: f3, LaunchProfileJSON: string(sysFailProf)},
	})
	if len(sysErrs) != 3 {
		t.Fatalf("expected all 3 targets to report error on systemic lock failure, got %v", sysErrs)
	}
	sysLogRaw, _ := os.ReadFile(sysFailLog)
	if lines := strings.Split(strings.TrimSpace(string(sysLogRaw)), "\n"); len(lines) != 1 {
		t.Fatalf("P1-4.2 violation: systemic batch failure must not fan out retries, got %d calls: %q", len(lines), string(sysLogRaw))
	}
}
