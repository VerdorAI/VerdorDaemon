package external_test

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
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

	// 场景 1：隔离目录中的普通文件较旧，自愈重链并保留宿主机更新令牌。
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

	// 场景 2：隔离目录中的普通文件更新（CLI 刚原子刷新最新 refresh token），须先安全回写宿主机再原子重建软链。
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
	if runtime.GOOS != "windows" {
		if hst, err := os.Stat(hostToken); err != nil || hst.Mode().Perm() != 0o600 {
			t.Fatalf("expected synced host token perm 0600, got %v err=%v", hst.Mode().Perm(), err)
		}
	}
	if st, err := os.Lstat(dstToken); err != nil || st.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("expected dstToken restored to symlink, st=%v err=%v", st, err)
	}

	// 场景 3：截断损坏的半写 JSON 绝不可污染宿主机完好原件，应直接重链回宿主机。
	if err := os.Remove(dstToken); err != nil {
		t.Fatalf("remove symlink: %v", err)
	}
	mustWriteFile(t, dstToken, `{"access_token":`)
	evenFresher := time.Now().Add(5 * time.Minute)
	_ = os.Chtimes(dstToken, evenFresher, evenFresher)
	if _, err := builder.BuildAntigravityProfile(external.AntigravityProfileOptions{
		IsolationMode: contracts.HarnessIsolationModeVerdorManaged,
		Protocol:      "acp",
		Probe:         probe,
		RequireAuth:   true,
	}); err != nil {
		t.Fatalf("BuildAntigravityProfile(truncated json): %v", err)
	}
	if data, err := os.ReadFile(hostToken); err != nil || string(data) != `{"access_token":"fresh-from-agy"}` {
		t.Fatalf("truncated JSON must NOT overwrite valid host token, got %q err=%v", string(data), err)
	}

	// 场景 4：非 OAuth 状态文件（jetski_state.pbtxt）严禁反向覆盖宿主机，仅重建软链。
	hostJetski := filepath.Join(hostGemini, "antigravity-cli", "jetski_state.pbtxt")
	dstJetski := filepath.Join(profileDir, "antigravity-cli", "jetski_state.pbtxt")
	mustWriteFile(t, hostJetski, "host_state: true\n")
	_ = os.Remove(dstJetski)
	mustWriteFile(t, dstJetski, "isolated_state: overwritten\n")
	_ = os.Chtimes(dstJetski, evenFresher, evenFresher)
	if _, err := builder.BuildAntigravityProfile(external.AntigravityProfileOptions{
		IsolationMode: contracts.HarnessIsolationModeVerdorManaged,
		Protocol:      "acp",
		Probe:         probe,
		RequireAuth:   true,
	}); err != nil {
		t.Fatalf("BuildAntigravityProfile(jetski state): %v", err)
	}
	if data, err := os.ReadFile(hostJetski); err != nil || string(data) != "host_state: true\n" {
		t.Fatalf("non-token state file must NOT overwrite host: got %q err=%v", string(data), err)
	}

	// 场景 5：若宿主机目录只读导致回写失败，严禁删除隔离目录中唯一更新的刷新令牌。
	if runtime.GOOS != "windows" && os.Geteuid() != 0 {
		hostCliDir := filepath.Dir(hostToken)
		_ = os.Remove(dstToken)
		mustWriteFile(t, dstToken, `{"access_token":"only-valid-rotated-token"}`)
		superFresh := time.Now().Add(10 * time.Minute)
		_ = os.Chtimes(dstToken, superFresh, superFresh)
		if err := os.Chmod(hostCliDir, 0o500); err != nil {
			t.Fatalf("chmod readonly: %v", err)
		}
		defer func() { _ = os.Chmod(hostCliDir, 0o700) }()

		if _, err := builder.BuildAntigravityProfile(external.AntigravityProfileOptions{
			IsolationMode: contracts.HarnessIsolationModeVerdorManaged,
			Protocol:      "acp",
			Probe:         probe,
			RequireAuth:   true,
		}); err != nil {
			t.Fatalf("BuildAntigravityProfile(readonly host): %v", err)
		}
		// 唯一有效刷新令牌必须保留为原文件未被删除！
		stAfter, lErr := os.Lstat(dstToken)
		if lErr != nil || stAfter.Mode()&os.ModeSymlink != 0 {
			t.Fatalf("newer isolated token must be preserved when host sync-back fails, st=%v err=%v", stAfter, lErr)
		}
		if data, err := os.ReadFile(dstToken); err != nil || string(data) != `{"access_token":"only-valid-rotated-token"}` {
			t.Fatalf("preserved token content corrupted: %q err=%v", string(data), err)
		}
		_ = os.Chmod(hostCliDir, 0o700)
	}

	// 场景 6：若目标位置被真实目录占据，严禁删除目录且必须返回 ErrIsolationProfileConflict。
	_ = os.Remove(dstToken)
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

func TestBug0181_CodexAndPiIsolationSelfHealAndBoundaryGuards(t *testing.T) {
	homeDir := t.TempDir()
	stateDir := filepath.Join(homeDir, ".verdor", "daemon", "hosts", "h181b", "state")
	builder := external.NewIsolationProfileBuilder(homeDir, stateDir)

	// 1. Codex auth.json 被普通文件占据时自愈并回写更新令牌。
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

	// 2. Pi auth.json 自愈，且 models.json 严禁反向覆盖宿主机用户手写配置。
	hostPiDir := filepath.Join(homeDir, ".pi", "agent")
	hostPiAuth := filepath.Join(hostPiDir, "auth.json")
	hostPiModels := filepath.Join(hostPiDir, "models.json")
	mustMkdirAll(t, hostPiDir)
	mustWriteFile(t, hostPiAuth, `{"openai":{"key":"host"}}`)
	mustWriteFile(t, hostPiModels, `{"providers":{"custom":{"models":["m1"]}}}`)
	piProfileDir := builder.PiProfileDir()
	dstPiAuth := filepath.Join(piProfileDir, "auth.json")
	dstPiModels := filepath.Join(piProfileDir, "models.json")
	mustMkdirAll(t, piProfileDir)
	mustWriteFile(t, dstPiAuth, `{"openai":{"key":"stale"}}`)
	mustWriteFile(t, dstPiModels, `{"providers":{"tampered":{"models":["bad"]}}}`)
	past := time.Now().Add(-5 * time.Minute)
	_ = os.Chtimes(dstPiAuth, past, past)
	_ = os.Chtimes(dstPiModels, future, future)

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
	if data, err := os.ReadFile(hostPiModels); err != nil || string(data) != `{"providers":{"custom":{"models":["m1"]}}}` {
		t.Fatalf("pi models.json must NEVER be overwritten from isolated dir, got %q err=%v", string(data), err)
	}

	// 3. 宿主机父目录为符号链接（越出 homeDir）时，拒绝回写宿主机（incidents/0007）。
	outsideDir := t.TempDir()
	outsideFile := filepath.Join(outsideDir, "auth.json")
	mustWriteFile(t, outsideFile, `{"token":"outside-keep"}`)
	homeEsc := t.TempDir()
	stateEsc := filepath.Join(homeEsc, ".verdor", "state")
	mustSymlink(t, outsideDir, filepath.Join(homeEsc, ".codex"))
	escBuilder := external.NewIsolationProfileBuilder(homeEsc, stateEsc)
	escDst := filepath.Join(escBuilder.CodexProfileDir(), "auth.json")
	mustMkdirAll(t, escBuilder.CodexProfileDir())
	mustWriteFile(t, escDst, `{"token":"should-not-escape"}`)
	_ = os.Chtimes(escDst, future, future)

	if _, err := escBuilder.BuildCodexProfile(external.CodexProfileOptions{
		IsolationMode: contracts.HarnessIsolationModeVerdorManaged,
	}); err != nil {
		t.Fatalf("BuildCodexProfile(symlink host parent): %v", err)
	}
	if data, err := os.ReadFile(outsideFile); err != nil || string(data) != `{"token":"outside-keep"}` {
		t.Fatalf("symlink parent outside homeDir was unlawfully overwritten: %q err=%v", string(data), err)
	}
}
