package workspace

import (
	"context"
	"os"
	"runtime"
	"strings"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
)

func wsBoolPtr(v bool) *bool { return &v }

func wsEnvLookup(env []string, key string) (string, bool) {
	for _, kv := range env {
		k, v, ok := strings.Cut(kv, "=")
		if ok && k == key {
			return v, true
		}
	}
	return "", false
}

func newWSManualProxyMgr(t *testing.T, port uint16, applyTerminal bool, auth *contracts.ProxyAuthConfig) *netproxy.Manager {
	t.Helper()
	settings := &contracts.NetworkProxyConfig{
		Mode: contracts.ProxyModeManual,
		Unified: &contracts.ProxyEndpointConfig{
			Protocol: contracts.ProxyProtocolHTTP,
			Host:     "127.0.0.1",
			Port:     port,
		},
		BypassPrivateRanges: wsBoolPtr(false),
		ApplyToHarnesses:    wsBoolPtr(false),
		ApplyToTerminal:     wsBoolPtr(applyTerminal),
	}
	if auth != nil && auth.EndpointKey == "" {
		auth.EndpointKey = contracts.BuildProxyEndpointKey(settings)
	}
	mgr := netproxy.NewManager(context.Background(), settings, auth)
	t.Cleanup(func() { _ = mgr.Close() })
	return mgr
}

func wsClearAmbientProxyEnv(t *testing.T) {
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

func TestWorkspaceGitProxyEnv_RemoteVsLocalAndSSHPreservation(t *testing.T) {
	wsClearAmbientProxyEnv(t)
	t.Setenv("HTTP_PROXY", "http://ambient-old:1111")
	t.Setenv("GIT_SSH_COMMAND", "ssh -i /custom/id_ed25519 -o IdentitiesOnly=yes")

	// 含认证上游代理：只有调用 ApplyProcessEnv 时才会按需拉起 LocalProxyBridge。
	authMgr := newWSManualProxyMgr(t, 7890, true, &contracts.ProxyAuthConfig{
		Username: "alice",
		Password: "secret-password",
	})

	wsMgr := NewManager(WithNetworkProxy(authMgr))
	if wsMgr.networkProxy() != authMgr {
		t.Fatalf("WithNetworkProxy did not attach proxy manager")
	}

	// 1. 高频本地命令绝不注入代理，也绝不唤醒 LocalProxyBridge，同时保留 GIT_TERMINAL_PROMPT=0 / LC_ALL=C / GIT_SSH_COMMAND。
	localCases := [][]string{
		{"--no-optional-locks", "status", "--porcelain=v2"},
		{"--literal-pathspecs", "diff", "--cached"},
		{"--no-optional-locks", "log", "-n5"},
		{"rev-parse", "--is-inside-work-tree"},
		{"branch", "-a"},
		{"worktree", "list", "--porcelain"},
	}
	for _, args := range localCases {
		if isRemoteNetworkGitSubcommand(args) {
			t.Fatalf("expected local git args %v to not match remote network set", args)
		}
		env := buildGitCommandEnv(wsMgr.networkProxy(), args)
		if authMgr.LocalBridgeActive() {
			t.Fatalf("local git command %v unexpectedly woke LocalProxyBridge", args)
		}
		if got, _ := wsEnvLookup(env, "GIT_TERMINAL_PROMPT"); got != "0" {
			t.Fatalf("local git %v missing GIT_TERMINAL_PROMPT=0, got %q", args, got)
		}
		if got, _ := wsEnvLookup(env, "LC_ALL"); got != "C" {
			t.Fatalf("local git %v missing LC_ALL=C, got %q", args, got)
		}
		if got, _ := wsEnvLookup(env, "GIT_SSH_COMMAND"); got != "ssh -i /custom/id_ed25519 -o IdentitiesOnly=yes" {
			t.Fatalf("local git %v modified GIT_SSH_COMMAND: %q", args, got)
		}
	}

	// 2. 远端网络子命令（含前置全局参数 -c / -C）必须经 ScopeTerminal 注入代理，且绝不泄露明文密码或改写 GIT_SSH_COMMAND。
	remoteCases := [][]string{
		{"clone", "--depth", "1", "https://github.com/example/repo.git"},
		{"-c", "http.version=HTTP/2", "fetch", "origin"},
		{"pull", "--ff-only"},
		{"push", "origin", "main"},
		{"ls-remote", "https://github.com/example/repo.git"},
		{"submodule", "update", "--init"},
	}
	plainMgr := newWSManualProxyMgr(t, 7892, true, nil)
	wsMgr.SetNetworkProxy(plainMgr)
	for _, args := range remoteCases {
		if !isRemoteNetworkGitSubcommand(args) {
			t.Fatalf("expected remote git args %v to match remote network set", args)
		}
		env := buildGitCommandEnv(wsMgr.networkProxy(), args)
		if got, _ := wsEnvLookup(env, "HTTPS_PROXY"); got != "http://127.0.0.1:7892" {
			t.Fatalf("remote git %v HTTPS_PROXY = %q, want http://127.0.0.1:7892", args, got)
		}
		if runtime.GOOS != "windows" {
			if got, _ := wsEnvLookup(env, "https_proxy"); got != "http://127.0.0.1:7892" {
				t.Fatalf("remote git %v https_proxy = %q, want http://127.0.0.1:7892", args, got)
			}
		}
		if got, _ := wsEnvLookup(env, "GIT_TERMINAL_PROMPT"); got != "0" {
			t.Fatalf("remote git %v missing GIT_TERMINAL_PROMPT=0", args)
		}
		if got, _ := wsEnvLookup(env, "LC_ALL"); got != "C" {
			t.Fatalf("remote git %v missing LC_ALL=C", args)
		}
		if got, _ := wsEnvLookup(env, "GIT_SSH_COMMAND"); got != "ssh -i /custom/id_ed25519 -o IdentitiesOnly=yes" {
			t.Fatalf("remote git %v altered GIT_SSH_COMMAND: %q", args, got)
		}
		noProxy, _ := wsEnvLookup(env, "NO_PROXY")
		for _, want := range []string{"localhost", "127.0.0.1", "::1", "[::1]"} {
			if !strings.Contains(noProxy, want) {
				t.Fatalf("remote git %v NO_PROXY %q missing loopback %q", args, noProxy, want)
			}
		}
	}

	// 3. apply_to_terminal=false 时远端 git 命令剥离宿主代理。
	termOffMgr := newWSManualProxyMgr(t, 7892, false, nil)
	wsMgr.SetNetworkProxy(termOffMgr)
	offEnv := buildGitCommandEnv(wsMgr.networkProxy(), []string{"fetch", "origin"})
	if _, exists := wsEnvLookup(offEnv, "HTTP_PROXY"); exists {
		t.Fatalf("apply_to_terminal=false leaked HTTP_PROXY into git fetch")
	}

	// 4. SetNetworkProxy(nil) 空安全清除。
	wsMgr.SetNetworkProxy(nil)
	if wsMgr.networkProxy() != nil {
		t.Fatalf("SetNetworkProxy(nil) did not clear manager proxy")
	}
	nilEnv := buildGitCommandEnv(wsMgr.networkProxy(), []string{"fetch", "origin"})
	if got, _ := wsEnvLookup(nilEnv, "GIT_TERMINAL_PROMPT"); got != "0" {
		t.Fatalf("nil proxy git fetch missing GIT_TERMINAL_PROMPT=0")
	}
}

func TestSkillImportGitCloneUsesScopeAppProxyEnv(t *testing.T) {
	wsClearAmbientProxyEnv(t)
	t.Setenv("HTTP_PROXY", "http://ambient-old:1111")
	t.Setenv("GIT_SSH_COMMAND", "ssh -i /custom/skill_key")

	// 显式关闭 apply_to_terminal，验证技能 Git 导入走 ScopeApp 而不受终端开关影响。
	appProxyMgr := newWSManualProxyMgr(t, 7894, false, nil)
	env := buildSkillGitCloneEnv(appProxyMgr)

	if got, _ := wsEnvLookup(env, "HTTPS_PROXY"); got != "http://127.0.0.1:7894" {
		t.Fatalf("skill git clone HTTPS_PROXY = %q, want http://127.0.0.1:7894", got)
	}
	if runtime.GOOS != "windows" {
		if got, _ := wsEnvLookup(env, "https_proxy"); got != "http://127.0.0.1:7894" {
			t.Fatalf("skill git clone https_proxy = %q, want http://127.0.0.1:7894", got)
		}
	}
	if got, _ := wsEnvLookup(env, "GIT_TERMINAL_PROMPT"); got != "0" {
		t.Fatalf("skill git clone missing GIT_TERMINAL_PROMPT=0")
	}
	if got, _ := wsEnvLookup(env, "LC_ALL"); got != "C" {
		t.Fatalf("skill git clone missing LC_ALL=C")
	}
	if got, _ := wsEnvLookup(env, "GIT_CONFIG_NOSYSTEM"); got != "1" {
		t.Fatalf("skill git clone missing GIT_CONFIG_NOSYSTEM=1")
	}
	if got, _ := wsEnvLookup(env, "GIT_SSH_COMMAND"); got != "ssh -i /custom/skill_key" {
		t.Fatalf("skill git clone modified GIT_SSH_COMMAND: %q", got)
	}
	noProxy, _ := wsEnvLookup(env, "NO_PROXY")
	for _, want := range []string{"localhost", "127.0.0.1", "::1", "[::1]"} {
		if !strings.Contains(noProxy, want) {
			t.Fatalf("skill git clone NO_PROXY %q missing loopback %q", noProxy, want)
		}
	}

	// direct 模式必须剥离宿主代理且保留锁定回环 NO_PROXY。
	directMgr := netproxy.NewManager(context.Background(), &contracts.NetworkProxyConfig{
		Mode: contracts.ProxyModeDirect,
	}, nil)
	defer func() { _ = directMgr.Close() }()

	directEnv := buildSkillGitCloneEnv(directMgr)
	if _, exists := wsEnvLookup(directEnv, "HTTP_PROXY"); exists {
		t.Fatalf("direct mode leaked HTTP_PROXY into skill git clone")
	}
	directNoProxy, _ := wsEnvLookup(directEnv, "NO_PROXY")
	for _, want := range []string{"localhost", "127.0.0.1", "::1", "[::1]"} {
		if !strings.Contains(directNoProxy, want) {
			t.Fatalf("direct mode skill git clone NO_PROXY %q missing loopback %q", directNoProxy, want)
		}
	}

	// nil-safe 校验。
	nilEnv := buildSkillGitCloneEnv(nil)
	if got, _ := wsEnvLookup(nilEnv, "GIT_CONFIG_NOSYSTEM"); got != "1" {
		t.Fatalf("nil proxy skill git clone missing GIT_CONFIG_NOSYSTEM=1")
	}
}
