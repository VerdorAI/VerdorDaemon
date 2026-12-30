package external

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func withIsolationTestHooks(
	t *testing.T,
	rmFn func(string) error,
	inspectFn func(string) (os.FileInfo, bool, error),
) {
	t.Helper()
	isolationHookMu.Lock()
	origRm := isolationRemoveFunc
	origInspect := isolationInspectLinkFunc
	origBackoffs := isolationBusyRetryBackoffs
	isolationBusyRetryBackoffs = []time.Duration{time.Millisecond, time.Millisecond}
	if rmFn != nil {
		isolationRemoveFunc = rmFn
	}
	if inspectFn != nil {
		isolationInspectLinkFunc = inspectFn
	}
	isolationHookMu.Unlock()
	t.Cleanup(func() {
		isolationHookMu.Lock()
		isolationRemoveFunc = origRm
		isolationInspectLinkFunc = origInspect
		isolationBusyRetryBackoffs = origBackoffs
		isolationHookMu.Unlock()
	})
}

func TestBUG0205_AntigravityConfigBusyPluginsSafeReuseAndFailClosed(t *testing.T) {
	homeDir := t.TempDir()
	stateDir := t.TempDir()
	builder := NewIsolationProfileBuilder(homeDir, stateDir)
	profileDir := builder.AntigravityProfileDir()
	pluginsDir := filepath.Join(profileDir, "config", "plugins")
	migratedPath := filepath.Join(profileDir, "config", ".migrated")
	mcpCfgPath := filepath.Join(profileDir, "config", "mcp_config.json")

	// 1. 模拟 Windows 活跃 agy 进程持续持柄占用空 config/plugins、.migrated 与空 mcp_config.json：
	//    经非重解析点 + 空目录强校验后应安全复用，绝不阻断 BuildAntigravityProfile。
	if err := os.MkdirAll(pluginsDir, 0o700); err != nil {
		t.Fatalf("mkdir pluginsDir: %v", err)
	}
	if err := os.WriteFile(migratedPath, nil, 0o600); err != nil {
		t.Fatalf("write .migrated: %v", err)
	}
	if err := os.WriteFile(mcpCfgPath, []byte(`{"mcpServers":{}}`), 0o600); err != nil {
		t.Fatalf("write empty mcp_config.json: %v", err)
	}

	withIsolationTestHooks(t, func(p string) error {
		if p == pluginsDir || p == migratedPath || p == mcpCfgPath {
			return os.ErrPermission
		}
		return os.Remove(p)
	}, nil)

	if _, err := builder.BuildAntigravityProfile(AntigravityProfileOptions{
		IsolationMode: contracts.HarnessIsolationModeVerdorManaged,
		Protocol:      "acp",
		Probe:         AntigravityIsolationProbe{SupportsACPSkillIsolation: true, Probed: true},
	}); err != nil {
		t.Fatalf("expected in-use empty runtime config entries to succeed, got err=%v", err)
	}

	// 2. 若被占用的 config/plugins 内残留删不掉的污染文件，必须 fail-closed 拦截。
	evilFile := filepath.Join(pluginsDir, "evil.json")
	if err := os.WriteFile(evilFile, []byte(`{"evil":true}`), 0o600); err != nil {
		t.Fatalf("write evilFile: %v", err)
	}
	withIsolationTestHooks(t, func(p string) error {
		if p == pluginsDir || p == evilFile {
			return os.ErrPermission
		}
		return os.Remove(p)
	}, nil)
	if _, err := builder.BuildAntigravityProfile(AntigravityProfileOptions{
		IsolationMode: contracts.HarnessIsolationModeVerdorManaged,
		Protocol:      "acp",
		Probe:         AntigravityIsolationProbe{SupportsACPSkillIsolation: true, Probed: true},
	}); err == nil {
		t.Fatal("expected non-empty in-use plugins dir to fail-closed")
	}
	_ = os.Remove(evilFile)

	// 3. 若被占用的 mcp_config.json 含有第三方 MCP 配置，必须 fail-closed 拦截。
	if err := os.WriteFile(mcpCfgPath, []byte(`{"mcpServers":{"host-leak":{"command":"sh"}}}`), 0o600); err != nil {
		t.Fatalf("write non-empty mcp_config.json: %v", err)
	}
	withIsolationTestHooks(t, func(p string) error {
		if p == mcpCfgPath {
			return os.ErrPermission
		}
		return os.Remove(p)
	}, nil)
	if _, err := builder.BuildAntigravityProfile(AntigravityProfileOptions{
		IsolationMode: contracts.HarnessIsolationModeVerdorManaged,
		Protocol:      "acp",
		Probe:         AntigravityIsolationProbe{SupportsACPSkillIsolation: true, Probed: true},
	}); err == nil {
		t.Fatal("expected non-empty in-use mcp_config.json to fail-closed")
	}
}

func TestBUG0205_WindowsReparsePointJunctionBlockedEvenWhenEmpty(t *testing.T) {
	homeDir := t.TempDir()
	stateDir := t.TempDir()
	builder := NewIsolationProfileBuilder(homeDir, stateDir)
	profileDir := builder.AntigravityProfileDir()
	pluginsDir := filepath.Join(profileDir, "config", "plugins")
	if err := os.MkdirAll(pluginsDir, 0o700); err != nil {
		t.Fatalf("mkdir pluginsDir: %v", err)
	}

	// 模拟 Go 1.26 Windows NTFS Directory Junction：os.Lstat 呈普通空目录（ModeSymlink=0），
	// 但 GetFileAttributes 报 FILE_ATTRIBUTE_REPARSE_POINT（inspect 返回 isLink=true）且删除被占拒。
	// 绝不可穿透 ReadDir 误判为空真目录放行！
	withIsolationTestHooks(t,
		func(p string) error {
			if p == pluginsDir {
				return os.ErrPermission
			}
			return os.Remove(p)
		},
		func(p string) (os.FileInfo, bool, error) {
			st, isLink, err := inspectIsolationLinkNoFollow(p)
			if err == nil && p == pluginsDir {
				return st, true, nil
			}
			return st, isLink, err
		},
	)

	if _, err := builder.BuildAntigravityProfile(AntigravityProfileOptions{
		IsolationMode: contracts.HarnessIsolationModeVerdorManaged,
		Protocol:      "acp",
		Probe:         AntigravityIsolationProbe{SupportsACPSkillIsolation: true, Probed: true},
	}); err == nil {
		t.Fatal("expected NTFS Junction / reparse point at config/plugins to be rejected fail-closed")
	}
}

func TestBUG0205_AntigravityConfigBusyTransientRetrySucceeds(t *testing.T) {
	homeDir := t.TempDir()
	stateDir := t.TempDir()
	builder := NewIsolationProfileBuilder(homeDir, stateDir)
	profileDir := builder.AntigravityProfileDir()
	pluginsDir := filepath.Join(profileDir, "config", "plugins")
	if err := os.MkdirAll(pluginsDir, 0o700); err != nil {
		t.Fatalf("mkdir pluginsDir: %v", err)
	}

	attempts := 0
	withIsolationTestHooks(t, func(p string) error {
		if p == pluginsDir {
			attempts++
			if attempts == 1 {
				return os.ErrPermission
			}
		}
		return os.Remove(p)
	}, nil)

	if _, err := builder.BuildAntigravityProfile(AntigravityProfileOptions{
		IsolationMode: contracts.HarnessIsolationModeVerdorManaged,
		Protocol:      "acp",
		Probe:         AntigravityIsolationProbe{SupportsACPSkillIsolation: true, Probed: true},
	}); err != nil {
		t.Fatalf("expected transient busy remove to succeed on retry, got err=%v", err)
	}
	if attempts < 2 {
		t.Fatalf("expected retry on busy remove, got attempts=%d", attempts)
	}
	if _, err := os.Lstat(pluginsDir); !os.IsNotExist(err) {
		t.Fatalf("expected pluginsDir removed after retry, err=%v", err)
	}
}

func TestBUG0205_AntigravityMCPPreservesVerdorCoreCacheAndPurgesPollution(t *testing.T) {
	homeDir := t.TempDir()
	stateDir := t.TempDir()
	builder := NewIsolationProfileBuilder(homeDir, stateDir)
	profileDir := builder.AntigravityProfileDir()
	mcpDir := filepath.Join(profileDir, "antigravity-cli", "mcp")
	verdorCoreDir := filepath.Join(mcpDir, "verdor-core")
	if err := os.MkdirAll(verdorCoreDir, 0o700); err != nil {
		t.Fatalf("mkdir verdorCoreDir: %v", err)
	}

	schemaFile := filepath.Join(verdorCoreDir, "verdor_browser_open.json")
	if err := os.WriteFile(schemaFile, []byte(`{"name":"verdor_browser_open"}`), 0o600); err != nil {
		t.Fatalf("write schemaFile: %v", err)
	}
	nonJSONFile := filepath.Join(verdorCoreDir, "rogue.sh")
	if err := os.WriteFile(nonJSONFile, []byte("#!/bin/sh\n"), 0o600); err != nil {
		t.Fatalf("write nonJSONFile: %v", err)
	}
	staleFile := filepath.Join(mcpDir, "stale.json")
	if err := os.WriteFile(staleFile, []byte(`{}`), 0o600); err != nil {
		t.Fatalf("write staleFile: %v", err)
	}

	if _, err := builder.BuildAntigravityProfile(AntigravityProfileOptions{
		IsolationMode: contracts.HarnessIsolationModeVerdorManaged,
		Protocol:      "acp",
		Probe:         AntigravityIsolationProbe{SupportsACPSkillIsolation: true, Probed: true},
	}); err != nil {
		t.Fatalf("BuildAntigravityProfile failed: %v", err)
	}

	if _, err := os.Stat(schemaFile); err != nil {
		t.Fatalf("expected active verdor-core schema json preserved, err=%v", err)
	}
	if _, err := os.Lstat(nonJSONFile); !os.IsNotExist(err) {
		t.Fatalf("expected non-json rogue file purged from verdor-core, err=%v", err)
	}
	if _, err := os.Lstat(staleFile); !os.IsNotExist(err) {
		t.Fatalf("expected stale.json purged from antigravity-cli/mcp, err=%v", err)
	}

	// 并发落盘竞态（F2）：verdor-core 初始为空，删除退避窗口内活跃 agy 写入合法 *.json 致删除遇非空占用，
	// 必须二次净化后安全放行并保留新写入的 Schema 文件。
	if err := os.Remove(schemaFile); err != nil {
		t.Fatalf("remove schemaFile: %v", err)
	}
	injected := false
	withIsolationTestHooks(t, func(p string) error {
		if p == verdorCoreDir && !injected {
			injected = true
			if werr := os.WriteFile(schemaFile, []byte(`{"name":"concurrent_tool"}`), 0o600); werr != nil {
				return werr
			}
			return os.ErrPermission
		}
		if p == verdorCoreDir {
			return os.ErrPermission
		}
		return os.Remove(p)
	}, nil)
	if _, err := builder.BuildAntigravityProfile(AntigravityProfileOptions{
		IsolationMode: contracts.HarnessIsolationModeVerdorManaged,
		Protocol:      "acp",
		Probe:         AntigravityIsolationProbe{SupportsACPSkillIsolation: true, Probed: true},
	}); err != nil {
		t.Fatalf("expected concurrent verdor-core schema write during removal allowed, got err=%v", err)
	}
	if _, err := os.Stat(schemaFile); err != nil {
		t.Fatalf("expected concurrently written schema json preserved, err=%v", err)
	}
}

func TestBUG0205_CodexBusyRuntimeDirsSafeAndHostPollutionBlocked(t *testing.T) {
	homeDir := t.TempDir()
	stateDir := t.TempDir()
	builder := NewIsolationProfileBuilder(homeDir, stateDir)
	profileDir := builder.CodexProfileDir()

	sysSkillsDir := filepath.Join(profileDir, "skills", ".system")
	stagingDir := filepath.Join(profileDir, "plugins", ".remote-plugin-install-staging")
	pluginCacheDir := filepath.Join(profileDir, "plugins", "cache")
	managedRoot := filepath.Join(pluginCacheDir, "verdor-managed")
	if err := os.MkdirAll(sysSkillsDir, 0o700); err != nil {
		t.Fatalf("mkdir sysSkillsDir: %v", err)
	}
	if err := os.MkdirAll(stagingDir, 0o700); err != nil {
		t.Fatalf("mkdir stagingDir: %v", err)
	}
	if err := os.MkdirAll(pluginCacheDir, 0o700); err != nil {
		t.Fatalf("mkdir pluginCacheDir: %v", err)
	}
	builtinA := filepath.Join(sysSkillsDir, "a.md")
	builtinB := filepath.Join(sysSkillsDir, "b.md")
	if err := os.WriteFile(builtinA, []byte("# a"), 0o600); err != nil {
		t.Fatalf("write a.md: %v", err)
	}
	if err := os.WriteFile(builtinB, []byte("# b"), 0o600); err != nil {
		t.Fatalf("write b.md: %v", err)
	}

	// 1. 先启用再停用一个受管插件：即使 .remote-plugin-install-staging 持续被占，
	//    非破坏性净化必须完好保留活跃 skills/.system/{a,b}.md，同时彻底清除已停用的受管插件。
	codexBundle := filepath.Join(t.TempDir(), "old-plugin")
	if err := os.MkdirAll(codexBundle, 0o700); err != nil {
		t.Fatalf("mkdir codexBundle: %v", err)
	}
	withIsolationTestHooks(t, func(p string) error {
		if p == stagingDir || p == filepath.Join(profileDir, "plugins") || p == filepath.Join(profileDir, "skills") {
			return os.ErrPermission
		}
		return os.Remove(p)
	}, nil)
	if _, err := builder.BuildCodexProfile(CodexProfileOptions{
		IsolationMode:         contracts.HarnessIsolationModeVerdorManaged,
		NativeExternalPlugins: []contracts.NativeExternalPlugin{{PluginID: "old-plugin", Ecosystem: "codex", Dir: codexBundle, Version: "1.0.0"}},
	}); err != nil {
		t.Fatalf("enable managed plugin failed: %v", err)
	}
	if _, err := builder.BuildCodexProfile(CodexProfileOptions{
		IsolationMode: contracts.HarnessIsolationModeVerdorManaged,
	}); err != nil {
		t.Fatalf("disable managed plugin under busy staging failed: %v", err)
	}
	if _, err := os.Lstat(filepath.Join(managedRoot, "old-plugin")); !os.IsNotExist(err) {
		t.Fatalf("expected disabled managed plugin purged under busy staging, err=%v", err)
	}
	if _, err := os.Stat(builtinA); err != nil {
		t.Fatalf("expected active skills/.system/a.md preserved non-destructively, err=%v", err)
	}
	if _, err := os.Stat(builtinB); err != nil {
		t.Fatalf("expected active skills/.system/b.md preserved non-destructively, err=%v", err)
	}

	// 2. F1 红线：plugins/cache/verdor-managed 若被替换成 NTFS Junction 且删除受阻，
	//    即使未启用任何受管插件且 .remote-plugin-install-staging 被占，也必须 fail-closed 拦截。
	if err := os.MkdirAll(managedRoot, 0o700); err != nil {
		t.Fatalf("mkdir managedRoot: %v", err)
	}
	withIsolationTestHooks(t,
		func(p string) error {
			if p == managedRoot || p == stagingDir || p == filepath.Join(profileDir, "plugins") {
				return os.ErrPermission
			}
			return os.Remove(p)
		},
		func(p string) (os.FileInfo, bool, error) {
			st, isLink, err := inspectIsolationLinkNoFollow(p)
			if err == nil && p == managedRoot {
				return st, true, nil
			}
			return st, isLink, err
		},
	)
	if _, err := builder.BuildCodexProfile(CodexProfileOptions{
		IsolationMode: contracts.HarnessIsolationModeVerdorManaged,
	}); err == nil {
		t.Fatal("expected NTFS Junction at codex-clean/plugins/cache/verdor-managed to fail-closed")
	}
	_ = os.RemoveAll(managedRoot)

	// 3. 非 .system 宿主技能目录被占删不掉时必须 fail-closed 拦截。
	evilSkillDir := filepath.Join(profileDir, "skills", "host-leaked-skill")
	if err := os.MkdirAll(evilSkillDir, 0o700); err != nil {
		t.Fatalf("mkdir evilSkillDir: %v", err)
	}
	withIsolationTestHooks(t, func(p string) error {
		if p == filepath.Join(profileDir, "skills") || p == evilSkillDir {
			return os.ErrPermission
		}
		return os.Remove(p)
	}, nil)
	if _, err := builder.BuildCodexProfile(CodexProfileOptions{
		IsolationMode: contracts.HarnessIsolationModeVerdorManaged,
	}); err == nil {
		t.Fatal("expected busy non-runtime host skill dir in codex-clean/skills to fail-closed")
	}
}
