package external

import (
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/google/uuid"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func mustWriteDummyConvDB(t *testing.T, geminiDir, id string, size int) string {
	t.Helper()
	convDir := filepath.Join(geminiDir, "antigravity-cli", "conversations")
	if err := os.MkdirAll(convDir, 0o700); err != nil {
		t.Fatalf("mkdir conversations: %v", err)
	}
	p := filepath.Join(convDir, id+".db")
	if err := os.WriteFile(p, make([]byte, size), 0o600); err != nil {
		t.Fatalf("write dummy db: %v", err)
	}
	return p
}

// TestAntigravityFallbackSafeRemovalAndPathGuards 在全平台（含 Windows）校验受限降级安全删除、
// 相对路径拒绝、非 UUID 拒绝、软链拒绝及 passthrough 隔离目录解析（P1-1 / P2-4 / L-1）。
func TestAntigravityFallbackSafeRemovalAndPathGuards(t *testing.T) {
	stateDir := t.TempDir()
	fakeHostHome := t.TempDir()
	t.Setenv("HOME", fakeHostHome)
	t.Setenv("USERPROFILE", fakeHostHome)

	// 1. 相对路径 gemini_dir 必须被拒绝。
	drv := NewAntigravityDriverWithPaths("", stateDir)
	if _, _, err := drv.resolvePurgeGeminiDir(antigravityPurgeProfile{GeminiDir: "relative/dir"}, uuid.NewString()); err == nil {
		t.Fatalf("expected relative gemini_dir to be refused")
	}

	// 2. passthrough 模式即使存在 agy-clean 亦必须精准指向宿主 ~/.gemini（P1-1）。
	cleanDir := filepath.Join(stateDir, "harness-profiles", "agy-clean")
	passID := uuid.NewString()
	mustWriteDummyConvDB(t, cleanDir, passID, 512)
	gotDir, gone, err := drv.resolvePurgeGeminiDir(antigravityPurgeProfile{
		AccountID:     "default",
		IsolationMode: contracts.HarnessIsolationModePassthrough,
	}, passID)
	if err != nil || gone {
		t.Fatalf("resolvePurgeGeminiDir passthrough: got dir=%q gone=%v err=%v", gotDir, gone, err)
	}
	wantHostGemini := filepath.Join(fakeHostHome, ".gemini")
	if filepath.Clean(gotDir) != filepath.Clean(wantHostGemini) {
		t.Fatalf("passthrough must target host ~/.gemini (%q), got %q", wantHostGemini, gotDir)
	}

	// 3. acpRollbackStrategy.extractPurgeGeminiDir 在 passthrough 下同样解析宿主 ~/.gemini。
	profJSON, _ := json.Marshal(antigravityPurgeProfile{
		AccountID:     "default",
		IsolationMode: contracts.HarnessIsolationModePassthrough,
	})
	strat := (&acpSession{purgeProfileJSON: string(profJSON)}).RollbackStrategy().(*acpRollbackStrategy)
	if got := strat.extractPurgeGeminiDir(); filepath.Clean(got) != filepath.Clean(wantHostGemini) {
		t.Fatalf("extractPurgeGeminiDir passthrough = %q, want %q", got, wantHostGemini)
	}

	// 4. removeAntigravitySnapshotFilesSafe 精准删除 .db/.db-wal/.db-shm + brain/<uuid>，并拒绝越界/非 UUID。
	if err := removeAntigravitySnapshotFilesSafe("relative/gemini", []string{passID}); err == nil {
		t.Fatalf("expected relative geminiDir refused by removeAntigravitySnapshotFilesSafe")
	}
	snapID := uuid.NewString()
	dbPath := mustWriteDummyConvDB(t, cleanDir, snapID, 1024)
	walPath := dbPath + "-wal"
	shmPath := dbPath + "-shm"
	brainDir := filepath.Join(cleanDir, "antigravity-cli", "brain", snapID)
	if err := os.WriteFile(walPath, []byte("wal"), 0o600); err != nil {
		t.Fatalf("write wal: %v", err)
	}
	if err := os.WriteFile(shmPath, []byte("shm"), 0o600); err != nil {
		t.Fatalf("write shm: %v", err)
	}
	if err := os.MkdirAll(brainDir, 0o700); err != nil {
		t.Fatalf("mkdir brain: %v", err)
	}
	if err := os.WriteFile(filepath.Join(brainDir, "meta.json"), []byte("{}"), 0o600); err != nil {
		t.Fatalf("write brain file: %v", err)
	}
	if err := removeAntigravitySnapshotFilesSafe(cleanDir, []string{snapID}); err != nil {
		t.Fatalf("removeAntigravitySnapshotFilesSafe valid uuid: %v", err)
	}
	for _, p := range []string{dbPath, walPath, shmPath, brainDir} {
		if _, sErr := os.Lstat(p); !os.IsNotExist(sErr) {
			t.Fatalf("expected %s removed by fallback cleaner, stat err=%v", p, sErr)
		}
	}
	if err := removeAntigravitySnapshotFilesSafe(cleanDir, []string{"../escape"}); err == nil {
		t.Fatalf("expected non-uuid id refused by fallback cleaner")
	}
	if runtime.GOOS != "windows" {
		symID := uuid.NewString()
		outside := filepath.Join(t.TempDir(), "outside.db")
		_ = os.WriteFile(outside, []byte("keep"), 0o600)
		symPath := filepath.Join(cleanDir, "antigravity-cli", "conversations", symID+".db")
		if err := os.Symlink(outside, symPath); err != nil {
			t.Fatalf("symlink: %v", err)
		}
		if err := removeAntigravitySnapshotFilesSafe(cleanDir, []string{symID}); err == nil {
			t.Fatalf("expected symlink snapshot entry refused by fallback cleaner")
		}
		if _, sErr := os.Lstat(outside); sErr != nil {
			t.Fatalf("symlink target outside root must never be deleted: %v", sErr)
		}
	}
}
