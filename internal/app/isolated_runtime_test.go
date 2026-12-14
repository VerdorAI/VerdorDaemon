package app

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/external"
	"github.com/VerdorAI/VerdorDaemon/internal/workspace"
)

func TestProbeInstallInfoIsolatedRootGuard(t *testing.T) {
	base := t.TempDir()
	homeDir := filepath.Join(base, "home")
	isoRoot := filepath.Join(base, "isolated-runtime")
	isoBinDir := filepath.Join(isoRoot, "bin")
	repoBinDir := filepath.Join(base, "VerdorDaemon", "bin")
	for _, d := range []string{homeDir, isoBinDir, repoBinDir} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatalf("mkdir %s: %v", d, err)
		}
	}
	isoExe := filepath.Join(isoBinDir, "verdor")
	repoExe := filepath.Join(repoBinDir, "verdor")
	for _, p := range []string{isoExe, repoExe} {
		if err := os.WriteFile(p, []byte("bin"), 0o755); err != nil {
			t.Fatalf("write %s: %v", p, err)
		}
	}

	noEnv := func(string) string { return "" }
	noFiles := func(string) bool { return false }

	managed := ProbeInstallInfo(InstallProbeOptions{
		ExecutablePath: isoExe,
		HomeDir:        homeDir,
		VerdorHome:     isoRoot,
		Getenv:         noEnv,
		FileExists:     noFiles,
	})
	if managed.InstallKind != corev1.DaemonInstallKind_DAEMON_INSTALL_KIND_MANAGED_LOCAL || !managed.Updatable || managed.UpdateBlockedReason != "" {
		t.Fatalf("isolated managed binary expected MANAGED_LOCAL+Updatable, got %+v", managed)
	}

	externalBin := ProbeInstallInfo(InstallProbeOptions{
		ExecutablePath: repoExe,
		HomeDir:        homeDir,
		VerdorHome:     isoRoot,
		Getenv:         noEnv,
		FileExists:     noFiles,
	})
	if externalBin.Updatable || externalBin.UpdateBlockedReason != "external_binary_in_isolated_root" {
		t.Fatalf("external binary in isolated root must be non-updatable, got %+v", externalBin)
	}
}

func TestBuildHandoffDaemonCommandPropagatesVerdorHome(t *testing.T) {
	isoRoot := filepath.Join(t.TempDir(), "verdor-runtime")
	cmd, err := buildHandoffDaemonCommand("/bin/echo", "", isoRoot, "/tmp/v.sock", 5000)
	if err != nil {
		t.Fatalf("buildHandoffDaemonCommand: %v", err)
	}
	idx := slices.Index(cmd.Args, "--verdor-home")
	if idx < 0 || idx+1 >= len(cmd.Args) || cmd.Args[idx+1] != isoRoot {
		t.Fatalf("expected --verdor-home %q in args %v", isoRoot, cmd.Args)
	}
	wantEnv := "VERDOR_HOME=" + isoRoot
	if !slices.Contains(cmd.Env, wantEnv) {
		t.Fatalf("expected %q in handoff cmd.Env", wantEnv)
	}
}

func TestCtlStopRejectsStaleEndpointWithoutSignaling(t *testing.T) {
	isoRoot := filepath.Join(t.TempDir(), "verdor-runtime")
	cfgMgr, err := config.NewManager(config.WithVerdorHome(isoRoot))
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	staleSock := filepath.Join(t.TempDir(), "missing.sock")
	if err := WriteEndpointAtomic(cfgMgr.Paths().EndpointFile, contracts.EndpointRecord{
		DaemonID:    "daemon-stale",
		DaemonEpoch: "epoch-stale",
		PID:         999999,
		Transport:   "unix",
		Address:     staleSock,
	}); err != nil {
		t.Fatalf("WriteEndpointAtomic: %v", err)
	}

	var killed atomic.Int32
	orig := terminatePIDFn
	terminatePIDFn = func(int) error {
		killed.Add(1)
		return nil
	}
	t.Cleanup(func() { terminatePIDFn = orig })

	var out, errBuf bytes.Buffer
	err = RunCLI(context.Background(), []string{"ctl", "stop", "--verdor-home", isoRoot}, DependencyFactory{
		NewConfigWithVerdorHome: func(home, vh string) (contracts.ConfigManager, error) {
			return config.NewManager(config.WithHomeDir(home), config.WithVerdorHome(vh))
		},
		Stdout: &out,
		Stderr: &errBuf,
	})
	if err == nil || !strings.Contains(err.Error(), "stale or unreachable") {
		t.Fatalf("expected stale endpoint refusal error, got %v", err)
	}
	if killed.Load() != 0 {
		t.Fatalf("expected 0 signals sent to stale PID, got %d", killed.Load())
	}
}

func TestOnceTrailingVerdorHomeFlagAndIsolatedWorkspaceAndCodex(t *testing.T) {
	isoRoot := filepath.Join(t.TempDir(), "iso-root")
	hoisted := hoistOnceFlags([]string{"say hello", "--verdor-home", isoRoot, "--harness=bamboo"})
	if len(hoisted) != 4 || hoisted[0] != "--verdor-home" || hoisted[1] != isoRoot || hoisted[3] != "say hello" {
		t.Fatalf("unexpected hoisted once flags: %v", hoisted)
	}

	// Workspace 注入隔离 DaemonDir 仅扫描隔离根下 skills，不穿透外部 ~/.verdor。
	cfgMgr, err := config.NewManager(config.WithVerdorHome(isoRoot))
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	skillDir := filepath.Join(cfgMgr.Paths().DaemonDir, "skills", "iso-skill")
	if err := os.MkdirAll(skillDir, 0o700); err != nil {
		t.Fatalf("mkdir skill: %v", err)
	}
	if err := os.WriteFile(filepath.Join(skillDir, "SKILL.md"), []byte("---\nname: iso-skill\ndescription: isolated\n---\nbody\n"), 0o600); err != nil {
		t.Fatalf("write skill: %v", err)
	}
	ws := workspace.NewManager(workspace.WithDaemonDir(cfgMgr.Paths().DaemonDir), workspace.WithHomeDir(cfgMgr.Paths().HomeDir))
	wsDir := t.TempDir()
	skills, err := ws.ListSkills(context.Background(), wsDir)
	if err != nil {
		t.Fatalf("ListSkills: %v", err)
	}
	foundIso := false
	for _, s := range skills {
		if s.GetName() == "iso-skill" && strings.HasPrefix(s.GetPath(), cfgMgr.Paths().DaemonDir) {
			foundIso = true
		}
	}
	if !foundIso {
		t.Fatalf("expected iso-skill from isolated DaemonDir %q, got %+v", cfgMgr.Paths().DaemonDir, skills)
	}

	// CodexDriver / IsolationProfileBuilder 绑定配置与 VERDOR_HOME 兜底，不穿透默认 ~/.verdor。
	isoBuilder := external.NewIsolationProfileBuilderFromConfig(cfgMgr)
	if !strings.HasPrefix(isoBuilder.StateDir(), isoRoot) {
		t.Fatalf("expected IsolationProfileBuilder StateDir under %q, got %q", isoRoot, isoBuilder.StateDir())
	}
	t.Setenv("VERDOR_HOME", isoRoot)
	fallbackBuilder := external.NewIsolationProfileBuilder("", "")
	if !strings.HasPrefix(fallbackBuilder.StateDir(), isoRoot) {
		t.Fatalf("expected fallback IsolationProfileBuilder to respect VERDOR_HOME %q, got %q", isoRoot, fallbackBuilder.StateDir())
	}

	// verdor update 显式传入无效 --verdor-home 时报错不吞错。
	err = RunCLI(context.Background(), []string{"update", "--check", "--verdor-home", "relative/invalid"}, DependencyFactory{
		NewConfigWithVerdorHome: func(home, vh string) (contracts.ConfigManager, error) {
			return config.NewManager(config.WithHomeDir(home), config.WithVerdorHome(vh))
		},
		Stdout: &bytes.Buffer{},
		Stderr: &bytes.Buffer{},
	})
	if err == nil {
		t.Fatal("expected verdor update with invalid explicit --verdor-home to fail")
	}
}
