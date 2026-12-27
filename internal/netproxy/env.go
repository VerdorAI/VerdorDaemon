package netproxy

import (
	"runtime"
	"strings"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出子进程代理环境变量构造与后置收口（design/0089 §4.1）
// ==============================

var managedProxyEnvKeys = []string{
	"HTTP_PROXY", "http_proxy",
	"HTTPS_PROXY", "https_proxy",
	"ALL_PROXY", "all_proxy",
	"NO_PROXY", "no_proxy",
	"NODE_USE_ENV_PROXY",
}

// ApplyProcessEnv 基于当前代理快照与作用域生成受控子进程环境变量切片。
//
// 行为契约：
//   - direct 模式或该作用域显式关闭：剥离全部代理变量并锁定回环 NO_PROXY，防止宿主残留环境变量穿透；
//   - 启用且命中认证或纯 SOCKS5：通过按需 LocalProxyBridge 注入一次性本地 HTTP 代理 URL（绝不泄露真实密码）；
//   - 无认证 HTTP/HTTPS：直接注入脱敏直通地址，同时附加 NODE_USE_ENV_PROXY=1。
func (m *Manager) ApplyProcessEnv(baseEnv []string, scope EnvScope) []string {
	if m == nil {
		return FinalizeChildEnv(baseEnv)
	}
	snap := m.Snapshot()
	return applyProcessEnvForSnapshot(baseEnv, snap, scope, m.ensureBridgeURLForScope)
}

// StripProxyEnv 剥离全部代理环境变量并强制锁定回环 NO_PROXY（适用于零网络权限子进程或 direct 模式）。
func StripProxyEnv(baseEnv []string) []string {
	out := removeProxyEnvKeys(baseEnv)
	noProxy := strings.Join(LockedLoopbackEntries, ",")
	out = appendEnvPair(out, "NO_PROXY", "no_proxy", noProxy, runtime.GOOS == "windows")
	return FinalizeChildEnv(out)
}

// FinalizeChildEnv 在任何高优先级引擎/账号/MCP/PTY 自定义环境变量叠加完毕之后调用，
// 根治三类跨平台环境变量合并陷阱：
//  1. 大小写并存遮蔽（如上层只覆盖 HTTPS_PROXY 却残留底层小写 https_proxy）：以列表后出现者为准同步对齐配对大小写键；
//  2. Windows 大小写不敏感重复键：在 Windows 上仅保留规范大写单键；
//  3. 用户自定义 NO_PROXY 误覆盖回环地址导致 MCP 断链：无条件并集补回 localhost,127.0.0.1,::1,[::1]。
func FinalizeChildEnv(env []string) []string {
	return finalizeChildEnvForOS(env, runtime.GOOS == "windows")
}

// ==============================
// 私有核心实现（显式参数化 isWindows 便于跨平台单测）
// ==============================

func applyProcessEnvForSnapshot(
	baseEnv []string,
	snap *ResolvedProxy,
	scope EnvScope,
	bridgeURLFn func(snap *ResolvedProxy) string,
) []string {
	isWin := runtime.GOOS == "windows"
	cleaned := removeProxyEnvKeys(baseEnv)

	if snap == nil {
		return finalizeChildEnvForOS(cleaned, isWin)
	}

	// direct 模式或未开启本作用域代理：显式剥离代理环境变量并保留锁定回环 NO_PROXY。
	if snap.Mode == contracts.ProxyModeDirect || !snap.EffectiveForScope(scope) {
		noProxy := strings.Join(LockedLoopbackEntries, ",")
		if snap.Matcher != nil {
			noProxy = snap.Matcher.NoProxyValue()
		}
		cleaned = appendEnvPair(cleaned, "NO_PROXY", "no_proxy", noProxy, isWin)
		return finalizeChildEnvForOS(cleaned, isWin)
	}

	noProxy := strings.Join(LockedLoopbackEntries, ",")
	if snap.Matcher != nil {
		noProxy = snap.Matcher.NoProxyValue()
	}

	if snap.NeedsLocalBridge() && bridgeURLFn != nil {
		if bridgeURL := bridgeURLFn(snap); bridgeURL != "" {
			cleaned = appendEnvPair(cleaned, "HTTP_PROXY", "http_proxy", bridgeURL, isWin)
			cleaned = appendEnvPair(cleaned, "HTTPS_PROXY", "https_proxy", bridgeURL, isWin)
			cleaned = appendEnvPair(cleaned, "ALL_PROXY", "all_proxy", bridgeURL, isWin)
			cleaned = appendEnvPair(cleaned, "NO_PROXY", "no_proxy", noProxy, isWin)
			cleaned = append(cleaned, "NODE_USE_ENV_PROXY=1")
			return finalizeChildEnvForOS(cleaned, isWin)
		}
	}

	// 无密码直通模式（HTTP/HTTPS，可选并存 SOCKS5）。
	httpURL := ""
	httpsURL := ""
	allURL := ""
	if snap.HTTP.Valid() {
		httpURL = snap.HTTP.RedactedURL()
	}
	if snap.HTTPS.Valid() {
		httpsURL = snap.HTTPS.RedactedURL()
	} else if httpURL != "" {
		httpsURL = httpURL
	}
	if httpURL == "" && httpsURL != "" {
		httpURL = httpsURL
	}
	if snap.SOCKS5.Valid() {
		allURL = snap.SOCKS5.RedactedURL()
	} else if httpsURL != "" {
		allURL = httpsURL
	} else if httpURL != "" {
		allURL = httpURL
	}

	if httpURL != "" {
		cleaned = appendEnvPair(cleaned, "HTTP_PROXY", "http_proxy", httpURL, isWin)
	}
	if httpsURL != "" {
		cleaned = appendEnvPair(cleaned, "HTTPS_PROXY", "https_proxy", httpsURL, isWin)
	}
	if allURL != "" {
		cleaned = appendEnvPair(cleaned, "ALL_PROXY", "all_proxy", allURL, isWin)
	}
	cleaned = appendEnvPair(cleaned, "NO_PROXY", "no_proxy", noProxy, isWin)
	cleaned = append(cleaned, "NODE_USE_ENV_PROXY=1")
	return finalizeChildEnvForOS(cleaned, isWin)
}

func removeProxyEnvKeys(env []string) []string {
	out := make([]string, 0, len(env)+10)
	for _, entry := range env {
		k, _, ok := strings.Cut(entry, "=")
		if !ok {
			continue
		}
		if isManagedProxyKey(k) {
			continue
		}
		out = append(out, entry)
	}
	return out
}

func isManagedProxyKey(k string) bool {
	for _, mk := range managedProxyEnvKeys {
		if strings.EqualFold(k, mk) {
			return true
		}
	}
	return false
}

func appendEnvPair(env []string, upper, lower, val string, isWin bool) []string {
	env = append(env, upper+"="+val)
	if !isWin {
		env = append(env, lower+"="+val)
	}
	return env
}

func finalizeChildEnvForOS(env []string, isWin bool) []string {
	// 1. 记录四组代理键在切片中最后一次出现的权威值（后覆写优先）。
	type proxyGroup struct {
		upper string
		lower string
		val   string
		found bool
	}
	groups := []*proxyGroup{
		{upper: "HTTP_PROXY", lower: "http_proxy"},
		{upper: "HTTPS_PROXY", lower: "https_proxy"},
		{upper: "ALL_PROXY", lower: "all_proxy"},
		{upper: "NO_PROXY", lower: "no_proxy"},
	}
	findGroup := func(key string) *proxyGroup {
		for _, g := range groups {
			if strings.EqualFold(key, g.upper) {
				return g
			}
		}
		return nil
	}

	nonProxy := make([]string, 0, len(env))
	for _, entry := range env {
		k, v, ok := strings.Cut(entry, "=")
		if !ok {
			continue
		}
		if g := findGroup(k); g != nil {
			g.val = v
			g.found = true
			continue
		}
		nonProxy = append(nonProxy, entry)
	}

	// 2. 无论 NO_PROXY 是否被上层覆写，均强制并集补回锁定回环条目，并将 "*.domain" 规范化为 ".domain"。
	noProxyGroup := groups[3]
	mergedNoProxy := ensureLoopbackInNoProxy(noProxyGroup.val)

	// 3. 重新写回规范对齐后的代理变量。
	for _, g := range groups[:3] {
		if !g.found || strings.TrimSpace(g.val) == "" {
			continue
		}
		nonProxy = appendEnvPair(nonProxy, g.upper, g.lower, g.val, isWin)
	}
	if noProxyGroup.found || groups[0].found || groups[1].found || groups[2].found {
		nonProxy = appendEnvPair(nonProxy, "NO_PROXY", "no_proxy", mergedNoProxy, isWin)
	}
	return nonProxy
}

func ensureLoopbackInNoProxy(raw string) string {
	out := make([]string, 0, len(LockedLoopbackEntries)+8)
	seen := make(map[string]struct{}, 16)
	add := func(v string) {
		v = strings.TrimSpace(v)
		if v == "" {
			return
		}
		if strings.HasPrefix(v, "*.") {
			v = v[1:]
		}
		key := strings.ToLower(v)
		if _, dup := seen[key]; dup {
			return
		}
		seen[key] = struct{}{}
		out = append(out, v)
	}
	for _, locked := range LockedLoopbackEntries {
		add(locked)
	}
	for _, part := range strings.Split(raw, ",") {
		add(part)
	}
	return strings.Join(out, ",")
}
