package external

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 导出网络代理注入契约与批量接线助手
// ==============================

// NetworkProxyConfigurable 表示支持在运行期动态注入统一网络代理管理器的外部驱动、认证或安装协调器。
type NetworkProxyConfigurable interface {
	// SetNetworkProxy 注入或替换统一网络代理管理器；传入 nil 时退化为仅执行 FinalizeChildEnv 的兼容模式。
	SetNetworkProxy(mgr *netproxy.Manager)
}

// ApplyRegistryNetworkProxy 将统一网络代理管理器批量注入注册表中全部已注册且实现 [NetworkProxyConfigurable] 的精选/内置外部驱动。
// 对于经 [harness.StrategyDriver] 包装的原生策略驱动（如 Claude Code、Codex），装配层应在构造策略实例时直接调用其 SetNetworkProxy。
func ApplyRegistryNetworkProxy(reg *harness.Registry, mgr *netproxy.Manager) {
	if reg == nil {
		return
	}
	ids := []string{"antigravity", "pi", "acp", "claude-code", "codex", "custom:legacy-acp"}
	for _, p := range CuratedACPProfiles() {
		ids = append(ids, p.ProviderID)
	}
	seen := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		pid := contracts.NormalizeProviderID(id)
		if pid == "" {
			continue
		}
		if _, dup := seen[pid]; dup {
			continue
		}
		seen[pid] = struct{}{}
		if drv, ok := reg.DriverByProviderID(pid); ok && drv != nil {
			if cfgable, ok := drv.(NetworkProxyConfigurable); ok {
				cfgable.SetNetworkProxy(mgr)
			}
		}
	}
}

// ==============================
// 私有默认缓冲与超时常量
// ==============================

const (
	defaultStderrTailBytes  = 16 * 1024              // 子进程 stderr 尾部诊断环形缓冲默认容量（字节）
	defaultACPInterruptWait = 3 * time.Second        // ACP 发送取消通知后等待 Turn 自动收敛的宽限窗口
	defaultACPCloseRPCWait  = 500 * time.Millisecond // ACP 会话关闭前发送 session/close RPC 的最大等待时长
	defaultEventBufSize     = 256                    // 规范化事件流输出通道的默认缓冲容量
)

// ==============================
// 私有进程解析与选项工具函数
// ==============================

func rawJSONToString(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return ""
	}
	return string(trimmed)
}

func resolveExecutable(cmd string) (string, error) {
	trimmed := strings.TrimSpace(cmd)
	if trimmed == "" {
		return "", errors.New("empty command")
	}
	if strings.ContainsRune(trimmed, os.PathSeparator) || filepath.IsAbs(trimmed) {
		info, err := os.Stat(trimmed)
		if err != nil {
			return "", err
		}
		if info.IsDir() {
			return "", fmt.Errorf("%q is a directory", trimmed)
		}
		if runtime.GOOS != "windows" && info.Mode()&0o111 == 0 {
			return "", fmt.Errorf("%q is not executable", trimmed)
		}
		return filepath.Abs(trimmed)
	}
	return exec.LookPath(trimmed)
}

func parseArgsOption(raw string) []string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil
	}
	if strings.HasPrefix(trimmed, "[") {
		var list []string
		if err := json.Unmarshal([]byte(trimmed), &list); err == nil {
			return list
		}
	}
	return strings.Fields(trimmed)
}

func parseListOption(raw string) []string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil
	}
	var list []string
	if !strings.HasPrefix(trimmed, "[") || json.Unmarshal([]byte(trimmed), &list) != nil {
		list = strings.Split(trimmed, ",")
	}
	if out := utility.TrimNonBlank(list); out != nil {
		return out
	}
	return []string{}
}

func applyHarnessProxyBaseEnv(proxyMgr *netproxy.Manager) []string {
	if proxyMgr == nil {
		return os.Environ()
	}
	return proxyMgr.ApplyProcessEnv(os.Environ(), netproxy.ScopeHarness)
}

func isCaseInsensitiveProxyEnvKey(key string) bool {
	return strings.EqualFold(key, "HTTP_PROXY") ||
		strings.EqualFold(key, "HTTPS_PROXY") ||
		strings.EqualFold(key, "ALL_PROXY") ||
		strings.EqualFold(key, "NO_PROXY")
}

// overlayProcessEnvKey 返回新切片，在尾部覆盖写入 key=val；
// 当 key 为代理环境变量（HTTP_PROXY/HTTPS_PROXY/ALL_PROXY/NO_PROXY）或在 Windows 上时，
// 同步剥离大小写配对旧键后再追加到尾部，确保后续 FinalizeChildEnv 以高优先级覆写值为准而不被底层残留小写键遮蔽。
func overlayProcessEnvKey(env []string, key, val string) []string {
	base := ensureBaseProcessEnv(env)
	fold := runtime.GOOS == "windows" || isCaseInsensitiveProxyEnvKey(key)
	out := make([]string, 0, len(base)+1)
	for _, kv := range base {
		k, _, ok := strings.Cut(kv, "=")
		if !ok {
			continue
		}
		if k == key || (fold && strings.EqualFold(k, key)) {
			continue
		}
		out = append(out, kv)
	}
	out = append(out, key+"="+val)
	return out
}

func buildProcessEnv(cfg *contracts.HarnessConfigEntry, opts map[string]string) []string {
	return buildProcessEnvWithProxy(nil, cfg, opts)
}

func extractHarnessEnvMap(m map[string]string) map[string]string {
	if len(m) == 0 {
		return nil
	}
	extra := make(map[string]string)
	for k, v := range m {
		if strings.HasPrefix(k, "env.") {
			key := strings.TrimSpace(strings.TrimPrefix(k, "env."))
			if key != "" {
				extra[key] = v
			}
		} else if strings.HasPrefix(k, "env_") {
			key := strings.TrimSpace(strings.TrimPrefix(k, "env_"))
			if key != "" {
				extra[key] = v
			}
		}
	}
	if rawJSON := strings.TrimSpace(m["env"]); rawJSON != "" && strings.HasPrefix(rawJSON, "{") {
		var parsed map[string]string
		if err := json.Unmarshal([]byte(rawJSON), &parsed); err == nil {
			for k, v := range parsed {
				if strings.TrimSpace(k) != "" {
					extra[k] = v
				}
			}
		}
	}
	return extra
}

func overlayHarnessEnvMap(env []string, extra map[string]string) []string {
	if len(extra) == 0 {
		return env
	}
	keys := make([]string, 0, len(extra))
	for k := range extra {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		env = overlayProcessEnvKey(env, k, extra[k])
	}
	return env
}

// buildProcessEnvWithProxy 按 design/0089 §4.1 严格分层构造外部 Harness 子进程基础环境：
// os.Environ() -> proxyMgr.ApplyProcessEnv(ScopeHarness) -> cfg.Options["env.*"] -> opts["env.*"] -> FinalizeChildEnv。
func buildProcessEnvWithProxy(proxyMgr *netproxy.Manager, cfg *contracts.HarnessConfigEntry, opts map[string]string) []string {
	env := applyHarnessProxyBaseEnv(proxyMgr)
	if cfg != nil && len(cfg.Options) > 0 {
		env = overlayHarnessEnvMap(env, extractHarnessEnvMap(cfg.Options))
	}
	if len(opts) > 0 {
		env = overlayHarnessEnvMap(env, extractHarnessEnvMap(opts))
	}
	return netproxy.FinalizeChildEnv(env)
}

func optionValue(m map[string]string, key string) string {
	return strings.TrimSpace(m[key])
}

func configOption(cfg *contracts.HarnessConfigEntry, key string) string {
	if cfg == nil {
		return ""
	}
	return optionValue(cfg.Options, key)
}

func configPermissionMode(cfg *contracts.HarnessConfigEntry) string {
	if cfg == nil {
		return ""
	}
	return strings.TrimSpace(cfg.DefaultPermissionMode)
}

func isTruthyOption(v string) bool {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

// composeEffectiveSystemPrompt 将轻量已登记项目库摘要温和拼入既有系统提示词末尾，
// 绝不覆盖原始全局指令或仓库 AGENTS.md。
func composeEffectiveSystemPrompt(basePrompt, registeredReposSummary string) string {
	base := strings.TrimSpace(basePrompt)
	summary := strings.TrimSpace(registeredReposSummary)
	switch {
	case base == "":
		return summary
	case summary == "":
		return base
	default:
		return base + "\n\n" + summary
	}
}

// mergeAllowedDirs 合并外部配置附加目录与虚拟项目沙盒放行路径（含活跃挂载目标与 GitCommonDir），
// 规范化绝对路径并按首次出现顺序去重。
func mergeAllowedDirs(groups ...[]string) []string {
	seen := make(map[string]struct{})
	var out []string
	for _, list := range groups {
		for _, raw := range list {
			trimmed := strings.TrimSpace(raw)
			if trimmed == "" {
				continue
			}
			cleaned := filepath.Clean(trimmed)
			if abs, err := filepath.Abs(cleaned); err == nil {
				cleaned = abs
			}
			if _, exists := seen[cleaned]; exists {
				continue
			}
			seen[cleaned] = struct{}{}
			out = append(out, cleaned)
		}
	}
	return out
}

// ==============================
// 私有通用回合状态与有界尾部缓冲
// ==============================

type activeTurnState struct {
	id                     string             // 当前活跃回合 ID
	cancel                 context.CancelFunc // 取消当前回合 RPC 上下文的回调函数
	cancelCh               chan struct{}      // 向等待审批协程广播回合已取消的关闭通道
	interrupted            bool               // 标记该回合是否已收到中断或关闭取消请求
	sawVisibleOutput       bool               // 标记本回合是否已向事件流发射过任何非结算事件（用于零输出前置降级重试判定）
	sawContextWindowUpdate bool               // 标记本回合是否已收到引擎实时上下文水位更新（如 ACP UsageUpdate）
	sawCompactionUpdate    bool               // 标记本回合是否已收到结构化 compaction_update（避免旧 Notice 关键词二次触发）
	turnEmittedStepUsage   bool               // 标记本回合是否已逐单步上报过用量与上下文水位，防止轮末 result 重复累加或覆盖
	toolCallCount          int                // 本回合经历的工具调用次数，用于识别多步循环累计用量
	preflightCh            chan error         // 可选的上游预检回执通道：nil 表示已接纳，非 nil 错误表示零输出前置拒收（BUG 0159）
	preflightOnce          sync.Once          // 确保 preflightCh 仅被接纳或拒收结算一次
	settledOnce            sync.Once          // 保证单个回合仅发出一份终态结算事件
	done                   chan struct{}      // 回合异步执行协程完成清理后关闭的信号通道
}

func (t *activeTurnState) markPreflightAccepted() {
	if t == nil || t.preflightCh == nil {
		return
	}
	t.preflightOnce.Do(func() {
		t.preflightCh <- nil
	})
}

func (t *activeTurnState) failPreflight(err error) bool {
	if t == nil || t.preflightCh == nil || err == nil {
		return false
	}
	rejected := false
	t.preflightOnce.Do(func() {
		rejected = true
		t.preflightCh <- err
	})
	return rejected
}

var cliVersionRE = regexp.MustCompile(`\b\d+\.\d+\.\d+(?:[-+][A-Za-z0-9._-]+)?\b`)

func parseCLIVersion(raw string) string {
	if version := cliVersionRE.FindString(raw); version != "" {
		return version
	}
	return firstLine(strings.TrimSpace(raw))
}

func firstLine(s string) string {
	line, _, _ := strings.Cut(s, "\n")
	return strings.TrimSpace(line)
}

// withDefaultTimeout 只在没有上游截止时间时使用驱动的默认预算。
func withDefaultTimeout(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, ok := ctx.Deadline(); ok {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, timeout)
}

// ensureBaseProcessEnv 确保即将追加或覆写键值的子进程环境变量切片至少以当前进程环境打底，
// 防止对 nil/空切片直接写入少量键后触发 Go os/exec 整表替换导致 PATH、HOME 等系统环境被清空。
func ensureBaseProcessEnv(env []string) []string {
	if len(env) == 0 {
		return os.Environ()
	}
	out := make([]string, len(env))
	copy(out, env)
	return out
}

// setProcessEnvKey 返回新切片，在首个匹配位置替换并移除重复键；
// 若入参切片为空，先以当前进程环境 os.Environ() 打底，避免子进程因仅含覆写键而丢失 PATH/HOME 等系统环境。
func setProcessEnvKey(env []string, key, val string) []string {
	base := ensureBaseProcessEnv(env)
	out := make([]string, 0, len(base)+1)
	prefix := key + "="
	replaced := false
	for _, kv := range base {
		if !strings.HasPrefix(kv, prefix) {
			out = append(out, kv)
		} else if !replaced {
			out = append(out, prefix+val)
			replaced = true
		}
	}
	if !replaced {
		out = append(out, prefix+val)
	}
	return out
}

// tailBuffer 通过环形写入仅保留最近 maxBytes 字节的标准错误，无需反复移动历史输出。
type tailBuffer struct {
	mu       sync.Mutex
	maxBytes int
	buf      []byte
	head     int // 缓冲区写满后，指向最早的字节。
}

func newTailBuffer(maxBytes int) *tailBuffer {
	if maxBytes <= 0 {
		maxBytes = defaultStderrTailBytes
	}
	return &tailBuffer{maxBytes: maxBytes}
}

func (b *tailBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := len(p)
	if n >= b.maxBytes {
		b.buf = append(b.buf[:0], p[n-b.maxBytes:]...)
		b.head = 0
		return n, nil
	}
	if space := b.maxBytes - len(b.buf); space > 0 {
		take := min(space, n)
		b.buf = append(b.buf, p[:take]...)
		p = p[take:]
	}
	if len(p) > 0 {
		written := copy(b.buf[b.head:], p)
		copy(b.buf, p[written:])
		b.head = (b.head + len(p)) % b.maxBytes
	}
	return n, nil
}

func (b *tailBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return string(b.buf[b.head:]) + string(b.buf[:b.head])
}

func commonUserBinDirs() []string {
	home, err := os.UserHomeDir()
	if err != nil {
		home = ""
	}
	home = strings.TrimSpace(home)
	if runtime.GOOS == "windows" {
		var dirs []string
		if appData := strings.TrimSpace(os.Getenv("APPDATA")); appData != "" {
			dirs = append(dirs, filepath.Join(appData, "npm"))
		}
		if localApp := strings.TrimSpace(os.Getenv("LOCALAPPDATA")); localApp != "" {
			dirs = append(dirs,
				filepath.Join(localApp, "Programs"),
				filepath.Join(localApp, "Volta", "bin"),
			)
		}
		if progFiles := strings.TrimSpace(os.Getenv("ProgramFiles")); progFiles != "" {
			dirs = append(dirs, filepath.Join(progFiles, "nodejs"))
		}
		if nvmSymlink := strings.TrimSpace(os.Getenv("NVM_SYMLINK")); nvmSymlink != "" {
			dirs = append(dirs, nvmSymlink)
		}
		if home != "" {
			dirs = append(dirs,
				filepath.Join(home, ".local", "bin"),
				filepath.Join(home, "scoop", "shims"),
				filepath.Join(home, ".bun", "bin"),
				filepath.Join(home, ".cargo", "bin"),
			)
		}
		return dirs
	}

	var dirs []string
	if home != "" {
		dirs = append(dirs,
			filepath.Join(home, ".local", "bin"),
			filepath.Join(home, ".npm-global", "bin"),
			filepath.Join(home, ".volta", "bin"),
			filepath.Join(home, ".bun", "bin"),
			filepath.Join(home, ".local", "share", "mise", "shims"),
			filepath.Join(home, ".asdf", "shims"),
			filepath.Join(home, "Library", "Application Support", "fnm", "aliases", "default", "bin"),
			filepath.Join(home, ".local", "share", "fnm", "aliases", "default", "bin"),
			filepath.Join(home, ".nvm", "current", "bin"),
		)
		if nvmBins, globErr := filepath.Glob(filepath.Join(home, ".nvm", "versions", "node", "*", "bin")); globErr == nil && len(nvmBins) > 0 {
			sort.Sort(sort.Reverse(sort.StringSlice(nvmBins)))
			dirs = append(dirs, nvmBins...)
		}
		dirs = append(dirs, filepath.Join(home, ".cargo", "bin"))
	}
	dirs = append(dirs,
		"/opt/homebrew/bin",
		"/opt/homebrew/sbin",
		"/usr/local/bin",
		"/usr/bin",
		"/bin",
		"/usr/sbin",
		"/sbin",
	)
	return dirs
}

func findCommandWithFallback(name string, extraCandidates ...string) (string, error) {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" {
		return "", errors.New("empty command name")
	}
	if found, err := exec.LookPath(trimmed); err == nil && found != "" {
		return found, nil
	}
	for _, cand := range extraCandidates {
		if strings.TrimSpace(cand) == "" {
			continue
		}
		if resolved, err := resolveCommandCandidate(cand); err == nil && resolved != "" {
			return resolved, nil
		}
	}
	for _, dir := range commonUserBinDirs() {
		if resolved, err := resolveCommandCandidate(filepath.Join(dir, trimmed)); err == nil && resolved != "" {
			return resolved, nil
		}
	}
	return "", fmt.Errorf("executable %q not found in PATH or common user bin directories", trimmed)
}

func resolveCommandCandidate(path string) (string, error) {
	if runtime.GOOS == "windows" {
		for _, ext := range []string{".exe", ".cmd", ".bat", ""} {
			if resolved, err := resolveExecutable(path + ext); err == nil {
				return resolved, nil
			}
		}
		return "", fmt.Errorf("executable %q not found", path)
	}
	return resolveExecutable(path)
}

// enrichedProcessEnv 在保留调用方既有 PATH 前缀优先级的前提下，将额外目录与宿主机常见用户运行时目录
// （如 Homebrew、~/.local/bin、npm-global、volta、nvm、cargo 等）按需追加至子进程 PATH 尾部，
// 防止桌面 GUI 进程拉起守护进程时因继承精简 PATH 导致 `#!/usr/bin/env node` 等外部 CLI 探测与启动失败。
func enrichedProcessEnv(base []string, extraDirs ...string) []string {
	if len(base) == 0 {
		base = os.Environ()
	}
	out := make([]string, len(base))
	copy(out, base)

	pathIdx := -1
	pathKey := "PATH"
	currentPath := ""
	for idx, kv := range out {
		k, v, ok := strings.Cut(kv, "=")
		if !ok {
			continue
		}
		if strings.EqualFold(k, "PATH") && (runtime.GOOS == "windows" || k == "PATH") {
			pathIdx = idx
			pathKey = k
			currentPath = v
			break
		}
	}

	existing := make(map[string]struct{})
	var parts []string
	if currentPath != "" {
		for _, seg := range filepath.SplitList(currentPath) {
			trimmed := strings.TrimSpace(seg)
			if trimmed == "" {
				continue
			}
			key := trimmed
			if runtime.GOOS == "windows" {
				key = strings.ToLower(key)
			}
			if _, dup := existing[key]; dup {
				continue
			}
			existing[key] = struct{}{}
			parts = append(parts, trimmed)
		}
	}

	appendDirIfValid := func(raw string, requireExists bool) {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" || trimmed == "." {
			return
		}
		cleaned := filepath.Clean(trimmed)
		key := cleaned
		if runtime.GOOS == "windows" {
			key = strings.ToLower(key)
		}
		if _, dup := existing[key]; dup {
			return
		}
		if requireExists {
			st, err := os.Stat(cleaned)
			if err != nil || !st.IsDir() {
				return
			}
		}
		existing[key] = struct{}{}
		parts = append(parts, cleaned)
	}

	for _, dir := range extraDirs {
		appendDirIfValid(dir, true)
	}
	for _, dir := range commonUserBinDirs() {
		appendDirIfValid(dir, true)
	}

	mergedPath := strings.Join(parts, string(os.PathListSeparator))
	if pathIdx >= 0 {
		out[pathIdx] = pathKey + "=" + mergedPath
	} else {
		out = append(out, pathKey+"="+mergedPath)
	}
	return out
}
