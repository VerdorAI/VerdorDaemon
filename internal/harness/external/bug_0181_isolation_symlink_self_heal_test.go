package external_test

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/external"
)

func TestBug0181_AntigravityIsolationSelfHealsAtomicTokenOverwrite(t *testing.T) {
	homeDir := t.TempDir()
	stateDir := filepath.Join(homeDir, ".verdor", "daemon", "hosts", "h181", "state")
	hostGemini := filepath.Join(homeDir, ".gemini")
	hostToken := filepath.Join(hostGemini, "antigravity-cli", "antigravity-oauth-token")
	mustMkdirAll(t, filepath.Dir(hostToken))
	mustWriteFile(t, hostToken, `{"access_token":"host-newer"}`)

	builder := external.NewIsolationProfileBuilder(homeDir, stateDir)
	profileDir := builder.AntigravityProfileDir()
	dstToken := filepath.Join(profileDir, "antigravity-cli", "antigravity-oauth-token")
	mustMkdirAll(t, filepath.Dir(dstToken))

	// 场景 1：隔离目录中的普通文件较旧（类似 11:05 隔离区刷新后，宿主机 12:00 又刷新了更新令牌）。
	mustWriteFile(t, dstToken, `{"access_token":"stale-isolated"}`)
	older := time.Now().Add(-10 * time.Minute)
	newer := time.Now().Add(-1 * time.Minute)
	if err := os.Chtimes(dstToken, older, older); err != nil {
		t.Fatalf("chtimes dst: %v", err)
	}
	if err := os.Chtimes(hostToken, newer, newer); err != nil {
		t.Fatalf("chtimes host: %v", err)
	}

	probe := external.AntigravityIsolationProbe{SupportsACPSkillIsolation: true, Probed: true}
	prof, err := builder.BuildAntigravityProfile(external.AntigravityProfileOptions{
		IsolationMode: contracts.HarnessIsolationModeVerdorManaged,
		Protocol:      "acp",
		Probe:         probe,
		RequireAuth:   true,
	})
	if err != nil {
		t.Fatalf("BuildAntigravityProfile should self-heal regular file overwrite: %v", err)
	}
	if !prof.HasAuth {
		t.Fatalf("expected HasAuth=true after self-heal")
	}
	st, err := os.Lstat(dstToken)
	if err != nil || st.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("expected dstToken self-healed to symlink, st=%v err=%v", st, err)
	}
	if data, err := os.ReadFile(hostToken); err != nil || string(data) != `{"access_token":"host-newer"}` {
		t.Fatalf("host newer token must be preserved: data=%q err=%v", string(data), err)
	}

	// 场景 2：隔离目录中的普通文件更新（CLI 刚在隔离目录原子刷新了最新 refresh token），须先安全回写宿主机再重建软链。
	if err := os.Remove(dstToken); err != nil {
		t.Fatalf("remove symlink: %v", err)
	}
	mustWriteFile(t, dstToken, `{"access_token":"fresh-from-agy"}`)
	freshest := time.Now().Add(2 * time.Minute)
	if err := os.Chtimes(dstToken, freshest, freshest); err != nil {
		t.Fatalf("chtimes freshest: %v", err)
	}

	if _, err := builder.BuildAntigravityProfile(external.AntigravityProfileOptions{
		IsolationMode: contracts.HarnessIsolationModeVerdorManaged,
		Protocol:      "acp",
		Probe:         probe,
		RequireAuth:   true,
	}); err != nil {
		t.Fatalf("BuildAntigravityProfile(newer isolated token): %v", err)
	}
	if data, err := os.ReadFile(hostToken); err != nil || string(data) != `{"access_token":"fresh-from-agy"}` {
		t.Fatalf("expected newer isolated token synced back to host, got %q err=%v", string(data), err)
	}
	if hst, err := os.Stat(hostToken); err != nil || hst.Mode().Perm() != 0o600 {
		t.Fatalf("expected synced host token perm 0600, got %v err=%v", hst.Mode().Perm(), err)
	}
	if st, err := os.Lstat(dstToken); err != nil || st.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("expected dstToken restored to symlink, st=%v err=%v", st, err)
	}

	// 场景 3：若目标位置被真实目录占据，严禁删除目录且必须返回 ErrIsolationProfileConflict。
	if err := os.Remove(dstToken); err != nil {
		t.Fatalf("remove symlink: %v", err)
	}
	mustMkdirAll(t, dstToken)
	mustWriteFile(t, filepath.Join(dstToken, "keep.txt"), "do-not-delete")
	_, conflictErr := builder.BuildAntigravityProfile(external.AntigravityProfileOptions{
		IsolationMode: contracts.HarnessIsolationModeVerdorManaged,
		Protocol:      "acp",
		Probe:         probe,
		RequireAuth:   true,
	})
	if !errors.Is(conflictErr, contracts.ErrIsolationProfileConflict) {
		t.Fatalf("expected ErrIsolationProfileConflict for directory collision, got %v", conflictErr)
	}
	if data, err := os.ReadFile(filepath.Join(dstToken, "keep.txt")); err != nil || string(data) != "do-not-delete" {
		t.Fatalf("existing directory content must not be deleted: data=%q err=%v", string(data), err)
	}
}

func TestBug0181_CodexAndPiIsolationSelfHealRegularAuthOverwrite(t *testing.T) {
	homeDir := t.TempDir()
	stateDir := filepath.Join(homeDir, ".verdor", "daemon", "hosts", "h181b", "state")
	builder := external.NewIsolationProfileBuilder(homeDir, stateDir)

	// Codex auth.json 被普通文件占据时自愈。
	hostCodexAuth := filepath.Join(homeDir, ".codex", "auth.json")
	mustMkdirAll(t, filepath.Dir(hostCodexAuth))
	mustWriteFile(t, hostCodexAuth, `{"token":"codex-old"}`)
	codexProfileDir := builder.CodexProfileDir()
	dstCodexAuth := filepath.Join(codexProfileDir, "auth.json")
	mustMkdirAll(t, codexProfileDir)
	mustWriteFile(t, dstCodexAuth, `{"token":"codex-refreshed"}`)
	future := time.Now().Add(time.Minute)
	_ = os.Chtimes(dstCodexAuth, future, future)

	codexProf, err := builder.BuildCodexProfile(external.CodexProfileOptions{
		IsolationMode: contracts.HarnessIsolationModeVerdorManaged,
	})
	if err != nil {
		t.Fatalf("BuildCodexProfile self-heal failed: %v", err)
	}
	if !codexProf.LinkedAuth {
		t.Fatalf("expected codex LinkedAuth=true")
	}
	if st, err := os.Lstat(dstCodexAuth); err != nil || st.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("expected codex auth.json restored to symlink, st=%v err=%v", st, err)
	}
	if data, err := os.ReadFile(hostCodexAuth); err != nil || string(data) != `{"token":"codex-refreshed"}` {
		t.Fatalf("expected newer codex auth synced to host, got %q err=%v", string(data), err)
	}

	// Pi auth.json 被普通文件占据时自愈。
	hostPiAuth := filepath.Join(homeDir, ".pi", "agent", "auth.json")
	mustMkdirAll(t, filepath.Dir(hostPiAuth))
	mustWriteFile(t, hostPiAuth, `{"openai":{"key":"host"}}`)
	piProfileDir := builder.PiProfileDir()
	dstPiAuth := filepath.Join(piProfileDir, "auth.json")
	mustMkdirAll(t, piProfileDir)
	mustWriteFile(t, dstPiAuth, `{"openai":{"key":"stale"}}`)
	past := time.Now().Add(-5 * time.Minute)
	_ = os.Chtimes(dstPiAuth, past, past)

	piProf, err := builder.BuildPiProfile(external.PiProfileOptions{
		IsolationMode: contracts.HarnessIsolationModeVerdorManaged,
		RequireAuth:   true,
	})
	if err != nil {
		t.Fatalf("BuildPiProfile self-heal failed: %v", err)
	}
	if !piProf.HasAuth {
		t.Fatalf("expected pi HasAuth=true")
	}
	if st, err := os.Lstat(dstPiAuth); err != nil || st.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("expected pi auth.json restored to symlink, st=%v err=%v", st, err)
	}
	if data, err := os.ReadFile(hostPiAuth); err != nil || string(data) != `{"openai":{"key":"host"}}` {
		t.Fatalf("expected host pi auth preserved, got %q err=%v", string(data), err)
	}
}
