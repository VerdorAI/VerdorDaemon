package external

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
)

func lookupEnvKey(env []string, key string) string {
	for _, kv := range env {
		k, v, ok := strings.Cut(kv, "=")
		if !ok {
			continue
		}
		if k == key || (runtime.GOOS == "windows" && strings.EqualFold(k, key)) {
			return v
		}
	}
	return ""
}

func makeFakeExecutable(t *testing.T, dir, name string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatalf("write fake executable %q: %v", p, err)
	}
	return p
}

func TestBug0164_SetProcessEnvKeyAndAccountEnvPreserveHostEnvironOnNilBase(t *testing.T) {
	t.Setenv("VERDOR_BUG0164_HOST_SENTINEL", "must-survive")

	// 1. setProcessEnvKey 接收 nil 时必须先以 os.Environ() 打底，绝不清空宿主机环境。
	fromNil := setProcessEnvKey(nil, "VERDOR_BUG0164_OVERLAY", "ok")
	if got := lookupEnvKey(fromNil, "VERDOR_BUG0164_HOST_SENTINEL"); got != "must-survive" {
		t.Fatalf("setProcessEnvKey(nil) wiped host env: sentinel=%q", got)
	}
	if got := lookupEnvKey(fromNil, "PATH"); strings.TrimSpace(got) == "" {
		t.Fatalf("setProcessEnvKey(nil) lost PATH")
	}
	if got := lookupEnvKey(fromNil, "VERDOR_BUG0164_OVERLAY"); got != "ok" {
		t.Fatalf("setProcessEnvKey(nil) missing overlay key: got %q", got)
	}

	// 2. applyAccountEnv 接收 nil 时同样必须保留宿主机环境变量。
	envAcct := &contracts.ResolvedHarnessAccount{
		ProviderID: "antigravity",
		AccountID:  "acct_env_only",
		Env:        map[string]string{"VERDOR_BUG0164_ACCT_TOKEN": "secret-placeholder"},
	}
	applied := applyAccountEnv(nil, envAcct)
	if got := lookupEnvKey(applied, "VERDOR_BUG0164_HOST_SENTINEL"); got != "must-survive" {
		t.Fatalf("applyAccountEnv(nil) wiped host env: sentinel=%q", got)
	}
	if got := lookupEnvKey(applied, "PATH"); strings.TrimSpace(got) == "" {
		t.Fatalf("applyAccountEnv(nil) lost PATH")
	}
	if got := lookupEnvKey(applied, "VERDOR_BUG0164_ACCT_TOKEN"); got != "secret-placeholder" {
		t.Fatalf("applyAccountEnv(nil) missing account env: got %q", got)
	}

	// 3. buildAntigravityAccountRuntimeEnv 在生产态（buildProcessEnv 返回 nil）下，
	//    为非默认隔离账号注入文件令牌标记与 GEMINI_DIR 时必须完整保留宿主机 PATH 与真实 HOME。
	isoDir := t.TempDir()
	nonDefault := &contracts.ResolvedHarnessAccount{
		ProviderID:  "antigravity",
		AccountID:   "acct_secondary",
		Label:       "副号",
		Kind:        contracts.HarnessAccountKindManagedIsolated,
		AuthMode:    contracts.HarnessAccountAuthModeOAuth,
		IsolatedDir: isoDir,
	}
	rtEnv := buildAntigravityAccountRuntimeEnv(nil, nonDefault)
	if got := lookupEnvKey(rtEnv, "VERDOR_BUG0164_HOST_SENTINEL"); got != "must-survive" {
		t.Fatalf("buildAntigravityAccountRuntimeEnv(nil) wiped host env: sentinel=%q", got)
	}
	if got := lookupEnvKey(rtEnv, "PATH"); strings.TrimSpace(got) == "" {
		t.Fatalf("buildAntigravityAccountRuntimeEnv(nil) lost PATH")
	}
	if hostHome := os.Getenv("HOME"); hostHome != "" {
		if got := lookupEnvKey(rtEnv, "HOME"); got != hostHome {
			t.Fatalf("buildAntigravityAccountRuntimeEnv(nil) altered host HOME: want %q got %q", hostHome, got)
		}
	}
	if got := lookupEnvKey(rtEnv, agyEnvForceFileTokenStorage); got != "1" {
		t.Fatalf("expected %s=1, got %q", agyEnvForceFileTokenStorage, got)
	}
	if got := lookupEnvKey(rtEnv, "GEMINI_DIR"); got != filepath.Join(isoDir, ".gemini") {
		t.Fatalf("expected GEMINI_DIR=%q, got %q", filepath.Join(isoDir, ".gemini"), got)
	}
}

func TestBug0164_AntigravityACPLaunchPlanPreservesHostEnvAndEnrichesPath(t *testing.T) {
	t.Setenv("VERDOR_BUG0164_PLAN_SENTINEL", "plan-keep")

	binDir := t.TempDir()
	fakeBin := makeFakeExecutable(t, binDir, "mock-agy")
	isoDir := t.TempDir()
	gemDir := filepath.Join(isoDir, ".gemini")
	if err := os.MkdirAll(gemDir, 0o700); err != nil {
		t.Fatalf("mkdir .gemini: %v", err)
	}
	if err := os.WriteFile(filepath.Join(gemDir, "oauth_creds.json"), []byte(`{"access_token":"dummy"}`), 0o600); err != nil {
		t.Fatalf("write oauth_creds.json: %v", err)
	}

	nonDefault := &contracts.ResolvedHarnessAccount{
		ProviderID:  "antigravity",
		AccountID:   "acct_secondary",
		Label:       "隔离副号",
		Kind:        contracts.HarnessAccountKindManagedIsolated,
		AuthMode:    contracts.HarnessAccountAuthModeOAuth,
		IsolatedDir: isoDir,
	}
	opts := contracts.OpenSessionOptions{
		SessionID:      "sess-bug0164",
		WorkspaceRoot:  t.TempDir(),
		EffectiveCWD:   t.TempDir(),
		HarnessKind:    corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		ProviderID:     "antigravity",
		AccountID:      nonDefault.AccountID,
		AccountRuntime: nonDefault,
	}

	plan, err := prepareAntigravityACPLaunchPlan(context.Background(), fakeBin, opts, nil, harness.DriverDeps{})
	if err != nil {
		t.Fatalf("prepareAntigravityACPLaunchPlan failed: %v", err)
	}

	for label, env := range map[string][]string{
		"dedicated": plan.dedicatedCfg.Env,
		"pooled":    plan.acquireReq.LaunchCfg.Env,
	} {
		if got := lookupEnvKey(env, "VERDOR_BUG0164_PLAN_SENTINEL"); got != "plan-keep" {
			t.Fatalf("%s env lost host sentinel: got %q", label, got)
		}
		pathVal := lookupEnvKey(env, "PATH")
		if !slices.Contains(filepath.SplitList(pathVal), filepath.Clean(binDir)) {
			t.Fatalf("%s env PATH missing binary dir %q: %q", label, binDir, pathVal)
		}
		if got := lookupEnvKey(env, agyEnvForceFileTokenStorage); got != "1" {
			t.Fatalf("%s env missing %s=1, got %q", label, agyEnvForceFileTokenStorage, got)
		}
		if got := lookupEnvKey(env, "GEMINI_DIR"); got != gemDir {
			t.Fatalf("%s env GEMINI_DIR mismatch: want %q got %q", label, gemDir, got)
		}
		if hostHome := os.Getenv("HOME"); hostHome != "" {
			if got := lookupEnvKey(env, "HOME"); got != hostHome {
				t.Fatalf("%s env must preserve real host HOME %q, got %q", label, hostHome, got)
			}
		}
	}
}

func TestBug0164_ResolveAuthLaunchTargetAntigravityPreservesHostEnv(t *testing.T) {
	t.Setenv("VERDOR_BUG0164_AUTH_SENTINEL", "auth-keep")

	home := t.TempDir()
	binDir := t.TempDir()
	fakeAgy := makeFakeExecutable(t, binDir, "mock-agy")

	cfgMgr, err := config.NewManager(config.WithHomeDir(home))
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	if _, err := cfgMgr.UpdateHarnessConfig(context.Background(), corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, contracts.HarnessConfigPatch{
		BinaryPath: &fakeAgy,
	}); err != nil {
		t.Fatalf("UpdateHarnessConfig: %v", err)
	}

	drv := NewAntigravityDriverWithDir(cfgMgr.Paths().DaemonDir)
	reg := harness.NewRegistry(harness.DriverDeps{Config: cfgMgr}, drv)
	coord := NewACPAuthCoordinator(ACPAuthCoordinatorOptions{
		Registry: reg,
		Config:   cfgMgr,
	})

	target, _, err := coord.resolveAuthLaunchTarget(context.Background(), "antigravity")
	if err != nil {
		t.Fatalf("resolveAuthLaunchTarget(antigravity): %v", err)
	}
	if got := lookupEnvKey(target.env, "VERDOR_BUG0164_AUTH_SENTINEL"); got != "auth-keep" {
		t.Fatalf("auth target env wiped host sentinel: got %q", got)
	}
	if pathVal := lookupEnvKey(target.env, "PATH"); !slices.Contains(filepath.SplitList(pathVal), filepath.Clean(binDir)) {
		t.Fatalf("auth target env PATH missing binary dir %q: %q", binDir, pathVal)
	}

	// 叠加非默认账号短命隔离环境时，不能因 target.env 非空而丢掉 PATH 或宿主环境变量。
	isoDir := t.TempDir()
	nonDefault := &contracts.ResolvedHarnessAccount{
		ProviderID:  "antigravity",
		AccountID:   "acct_auth_iso",
		Kind:        contracts.HarnessAccountKindManagedIsolated,
		AuthMode:    contracts.HarnessAccountAuthModeOAuth,
		IsolatedDir: isoDir,
	}
	shortEnv := buildAntigravityShortLivedEnv(target.env, nonDefault)
	if got := lookupEnvKey(shortEnv, "VERDOR_BUG0164_AUTH_SENTINEL"); got != "auth-keep" {
		t.Fatalf("short-lived auth env lost host sentinel: got %q", got)
	}
	if got := lookupEnvKey(shortEnv, "PATH"); strings.TrimSpace(got) == "" {
		t.Fatalf("short-lived auth env lost PATH")
	}
	if got := lookupEnvKey(shortEnv, "HOME"); got != isoDir {
		t.Fatalf("short-lived auth env HOME mismatch: want %q got %q", isoDir, got)
	}
	if got := lookupEnvKey(shortEnv, "GEMINI_DIR"); got != filepath.Join(isoDir, ".gemini") {
		t.Fatalf("short-lived auth env GEMINI_DIR mismatch: got %q", got)
	}
}

func TestBug0164_RunNativeCLIAccountAuthPreservesHostEnvForIsolatedAccount(t *testing.T) {
	t.Setenv("VERDOR_BUG0164_NATIVE_SENTINEL", "native-keep")

	home := t.TempDir()
	binDir := t.TempDir()
	fakeCodex := makeFakeExecutable(t, binDir, "mock-codex")
	fakeClaude := makeFakeExecutable(t, binDir, "mock-claude")

	cfgMgr, err := config.NewManager(config.WithHomeDir(home))
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	if _, err := cfgMgr.UpdateHarnessConfig(context.Background(), corev1.HarnessKind_HARNESS_KIND_CODEX, contracts.HarnessConfigPatch{
		BinaryPath: &fakeCodex,
	}); err != nil {
		t.Fatalf("UpdateHarnessConfig(codex): %v", err)
	}
	if _, err := cfgMgr.UpdateHarnessConfig(context.Background(), corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE, contracts.HarnessConfigPatch{
		BinaryPath: &fakeClaude,
	}); err != nil {
		t.Fatalf("UpdateHarnessConfig(claude-code): %v", err)
	}

	cases := []struct {
		pid        string
		wantEnvKey string
	}{
		{pid: "codex", wantEnvKey: "CODEX_HOME"},
		{pid: "claude-code", wantEnvKey: "CLAUDE_CONFIG_DIR"},
	}

	for _, tc := range cases {
		t.Run(tc.pid, func(t *testing.T) {
			isoDir := t.TempDir()
			fakeTerm := &fakeAuthTerminalRunner{stateFile: filepath.Join(t.TempDir(), "state")}
			coord := NewACPAuthCoordinator(ACPAuthCoordinatorOptions{
				Config:       cfgMgr,
				AuthTerminal: fakeTerm,
			})
			account := &contracts.ResolvedHarnessAccount{
				ProviderID:  tc.pid,
				AccountID:   "acct_native_iso",
				Kind:        contracts.HarnessAccountKindManagedIsolated,
				AuthMode:    contracts.HarnessAccountAuthModeOAuth,
				IsolatedDir: isoDir,
				Env:         map[string]string{"VERDOR_BUG0164_CUSTOM": "yes"},
			}
			send := func(*corev1.StartHarnessAuthResponse) error { return nil }
			sendFail := func(code, msg, _ string) error {
				t.Fatalf("unexpected auth failure for %s: code=%s msg=%s", tc.pid, code, msg)
				return nil
			}
			if err := coord.runNativeCLIAccountAuth(context.Background(), tc.pid, account.AccountID, account, send, sendFail); err != nil {
				t.Fatalf("runNativeCLIAccountAuth(%s): %v", tc.pid, err)
			}

			gotEnv := fakeTerm.lastSpec.Env
			if got := lookupEnvKey(gotEnv, "VERDOR_BUG0164_NATIVE_SENTINEL"); got != "native-keep" {
				t.Fatalf("%s auth env wiped host sentinel: got %q", tc.pid, got)
			}
			if pathVal := lookupEnvKey(gotEnv, "PATH"); !slices.Contains(filepath.SplitList(pathVal), filepath.Clean(binDir)) {
				t.Fatalf("%s auth env PATH missing binary dir %q: %q", tc.pid, binDir, pathVal)
			}
			if got := lookupEnvKey(gotEnv, tc.wantEnvKey); got != isoDir {
				t.Fatalf("%s auth env %s mismatch: want %q got %q", tc.pid, tc.wantEnvKey, isoDir, got)
			}
			if got := lookupEnvKey(gotEnv, "VERDOR_BUG0164_CUSTOM"); got != "yes" {
				t.Fatalf("%s auth env missing account custom env: got %q", tc.pid, got)
			}
		})
	}
}

func TestBug0164_CommonUserBinDirsIncludesPOSIXSystemFallback(t *testing.T) {
	if runtime.GOOS == "windows" {
		return
	}
	dirs := commonUserBinDirs()
	for _, want := range []string{"/usr/bin", "/bin"} {
		if !slices.Contains(dirs, want) {
			t.Fatalf("commonUserBinDirs() missing POSIX system fallback %q: %v", want, dirs)
		}
	}
	enriched := enrichedProcessEnv([]string{"PATH=/custom/first"})
	parts := filepath.SplitList(lookupEnvKey(enriched, "PATH"))
	if len(parts) == 0 || parts[0] != "/custom/first" {
		t.Fatalf("enrichedProcessEnv did not preserve leading PATH entry: %v", parts)
	}
	if !slices.Contains(parts, "/bin") || !slices.Contains(parts, "/usr/bin") {
		t.Fatalf("enrichedProcessEnv missing POSIX fallback /bin or /usr/bin: %v", parts)
	}
}
