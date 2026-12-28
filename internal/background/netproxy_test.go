package background

import (
	"context"
	"os"
	"runtime"
	"strings"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
)

func bgBoolPtr(v bool) *bool { return &v }

func bgEnvLookup(env []string, key string) (string, bool) {
	for _, kv := range env {
		k, v, ok := strings.Cut(kv, "=")
		if ok && k == key {
			return v, true
		}
	}
	return "", false
}

func newBGManualProxyMgr(t *testing.T, port uint16, applyHarnesses, applyTerminal bool) *netproxy.Manager {
	t.Helper()
	mgr := netproxy.NewManager(context.Background(), &contracts.NetworkProxyConfig{
		Mode: contracts.ProxyModeManual,
		Unified: &contracts.ProxyEndpointConfig{
			Protocol: contracts.ProxyProtocolHTTP,
			Host:     "127.0.0.1",
			Port:     port,
		},
		BypassPrivateRanges: bgBoolPtr(false),
		ApplyToHarnesses:    bgBoolPtr(applyHarnesses),
		ApplyToTerminal:     bgBoolPtr(applyTerminal),
	}, nil)
	t.Cleanup(func() { _ = mgr.Close() })
	return mgr
}

func bgClearAmbientProxyEnv(t *testing.T) {
	t.Helper()
	for _, key := range []string{
		"HTTP_PROXY", "http_proxy",
		"HTTPS_PROXY", "https_proxy",
		"ALL_PROXY", "all_proxy",
		"NO_PROXY", "no_proxy",
		"NODE_USE_ENV_PROXY",
	} {
		t.Setenv(key, "")
		if err := os.Unsetenv(key); err != nil {
			t.Fatalf("unset %s: %v", key, err)
		}
	}
}

func TestBackgroundPtyEnvScopes_UserVsAuthAndCaseAlignment(t *testing.T) {
	bgClearAmbientProxyEnv(t)
	t.Setenv("HTTP_PROXY", "http://ambient-host:1111")
	t.Setenv("https_proxy", "http://ambient-host:1111")

	// 1. 仅开启 apply_to_terminal，关闭 apply_to_harnesses：
	//    USER_PTY / AGENT_PTY 注入代理，authPtyTaskKind 必须剥离宿主代理。
	termOnlyMgr := newBGManualProxyMgr(t, 7890, false, true)
	bm := NewBackgroundManager(ManagerConfig{DaemonEpoch: "ep-proxy"})
	bm.SetNetworkProxy(termOnlyMgr)

	userEnv := bm.buildPtyTaskEnv(spawnSpec{
		scope:    corev1.TaskScope_TASK_SCOPE_WORKSPACE,
		category: corev1.TaskCategory_TASK_CATEGORY_USER_PTY,
		kind:     "user_pty",
	})
	if got, _ := bgEnvLookup(userEnv, "HTTP_PROXY"); got != "http://127.0.0.1:7890" {
		t.Fatalf("USER_PTY HTTP_PROXY = %q, want http://127.0.0.1:7890", got)
	}
	if got, _ := bgEnvLookup(userEnv, "TERM"); got != "xterm-256color" {
		t.Fatalf("USER_PTY default TERM = %q, want xterm-256color", got)
	}
	noProxy, _ := bgEnvLookup(userEnv, "NO_PROXY")
	for _, want := range []string{"localhost", "127.0.0.1", "::1", "[::1]"} {
		if !strings.Contains(noProxy, want) {
			t.Fatalf("USER_PTY NO_PROXY %q missing loopback %q", noProxy, want)
		}
	}

	authEnvOff := bm.buildPtyTaskEnv(spawnSpec{
		scope:    corev1.TaskScope_TASK_SCOPE_SESSION,
		category: corev1.TaskCategory_TASK_CATEGORY_AGENT_PTY,
		kind:     authPtyTaskKind,
	})
	if _, exists := bgEnvLookup(authEnvOff, "HTTP_PROXY"); exists {
		t.Fatalf("auth PTY should not receive proxy when apply_to_harnesses=false")
	}
	if _, exists := bgEnvLookup(authEnvOff, "https_proxy"); exists {
		t.Fatalf("auth PTY should strip ambient https_proxy when apply_to_harnesses=false")
	}

	// 2. 反置开关（apply_to_harnesses=true, apply_to_terminal=false）：
	//    authPtyTaskKind 注入代理，USER_PTY 剥离代理。
	harnessOnlyMgr := newBGManualProxyMgr(t, 7895, true, false)
	bm.SetNetworkProxy(harnessOnlyMgr)

	authEnvOn := bm.buildPtyTaskEnv(spawnSpec{
		scope:    corev1.TaskScope_TASK_SCOPE_SESSION,
		category: corev1.TaskCategory_TASK_CATEGORY_AGENT_PTY,
		kind:     authPtyTaskKind,
	})
	if got, _ := bgEnvLookup(authEnvOn, "HTTPS_PROXY"); got != "http://127.0.0.1:7895" {
		t.Fatalf("auth PTY HTTPS_PROXY = %q, want http://127.0.0.1:7895", got)
	}
	userEnvOff := bm.buildPtyTaskEnv(spawnSpec{
		scope:    corev1.TaskScope_TASK_SCOPE_WORKSPACE,
		category: corev1.TaskCategory_TASK_CATEGORY_USER_PTY,
		kind:     "user_pty",
	})
	if _, exists := bgEnvLookup(userEnvOff, "HTTPS_PROXY"); exists {
		t.Fatalf("USER_PTY should strip proxy when apply_to_terminal=false")
	}

	// 3. spec.env 覆写大写 HTTPS_PROXY 与自定义 NO_PROXY 时，必须消除大小写遮蔽并锁回环。
	bothMgr := newBGManualProxyMgr(t, 7890, true, true)
	bm.SetNetworkProxy(bothMgr)
	overridden := bm.buildPtyTaskEnv(spawnSpec{
		scope:    corev1.TaskScope_TASK_SCOPE_SESSION,
		category: corev1.TaskCategory_TASK_CATEGORY_AGENT_PTY,
		kind:     "agent_pty",
		env: []string{
			"HTTPS_PROXY=http://127.0.0.1:9123",
			"NO_PROXY=custom.lan",
		},
	})
	if got, _ := bgEnvLookup(overridden, "HTTPS_PROXY"); got != "http://127.0.0.1:9123" {
		t.Fatalf("overridden AGENT_PTY HTTPS_PROXY = %q, want http://127.0.0.1:9123", got)
	}
	if runtime.GOOS != "windows" {
		if got, _ := bgEnvLookup(overridden, "https_proxy"); got != "http://127.0.0.1:9123" {
			t.Fatalf("overridden AGENT_PTY https_proxy = %q, want http://127.0.0.1:9123", got)
		}
	}
	ovNoProxy, _ := bgEnvLookup(overridden, "NO_PROXY")
	for _, want := range []string{"localhost", "127.0.0.1", "::1", "[::1]", "custom.lan"} {
		if !strings.Contains(ovNoProxy, want) {
			t.Fatalf("overridden AGENT_PTY NO_PROXY %q missing %q", ovNoProxy, want)
		}
	}

	// 4. nil proxy manager 空安全回退。
	bm.SetNetworkProxy(nil)
	nilEnv := bm.buildPtyTaskEnv(spawnSpec{kind: "user_pty"})
	if got, _ := bgEnvLookup(nilEnv, "TERM"); got != "xterm-256color" {
		t.Fatalf("nil proxy USER_PTY TERM = %q", got)
	}
}

func TestStartManagedCommandReceivesScopeTerminalProxyEnv(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell probe uses /bin/sh")
	}
	bgClearAmbientProxyEnv(t)
	t.Setenv("HTTP_PROXY", "http://ambient-stale:1111")

	proxyMgr := newBGManualProxyMgr(t, 7899, false, true)
	bm := NewBackgroundManager(ManagerConfig{
		DaemonEpoch:  "ep-managed-proxy",
		NetworkProxy: proxyMgr,
	})
	defer func() { _ = bm.KillAll() }()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tid, err := bm.StartManagedCommand(ctx, contracts.ManagedCommandSpec{
		SessionID:     "sess_proxy_1",
		WorkspaceRoot: t.TempDir(),
		Command:       "/bin/sh",
		Args:          []string{"-c", `printf "HP=%s|HSP=%s|NP=%s" "$HTTP_PROXY" "$https_proxy" "$NO_PROXY"`},
		ExtraEnv: []string{
			"HTTPS_PROXY=http://127.0.0.1:9443",
			"NO_PROXY=corp.local",
		},
	})
	if err != nil {
		t.Fatalf("StartManagedCommand failed: %v", err)
	}
	if _, _, err := bm.WaitManagedExit(ctx, "sess_proxy_1", tid); err != nil {
		t.Fatalf("WaitManagedExit failed: %v", err)
	}
	out, _, _, _, err := bm.ReadManagedOutput(ctx, "sess_proxy_1", tid)
	if err != nil {
		t.Fatalf("ReadManagedOutput failed: %v", err)
	}
	if !strings.Contains(out, "HP=http://127.0.0.1:7899|") {
		t.Fatalf("managed command missing ScopeTerminal HTTP_PROXY: %q", out)
	}
	if !strings.Contains(out, "HSP=http://127.0.0.1:9443|") {
		t.Fatalf("managed command failed to align lowercase https_proxy with ExtraEnv override: %q", out)
	}
	for _, want := range []string{"localhost", "127.0.0.1", "corp.local"} {
		if !strings.Contains(out, want) {
			t.Fatalf("managed command NO_PROXY output %q missing %q", out, want)
		}
	}
}
