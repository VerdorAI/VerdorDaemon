package external

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出 Codex 隔离探针与 CODEX_HOME 构造结构（design/0049）
// ==============================

// CodexIsolationProbe 记录对 `codex app-server --help` 可用参数探测的真实结果。
type CodexIsolationProbe struct {
	SupportsStdio       bool  // 支持 `--stdio` 或 `--listen stdio://`
	SupportsConfigFlag  bool  // 支持 `-c` / `--config` 覆盖注入
	Probed              bool  // 标识本次探测是否成功完成
	Err                 error // 探测失败时的诊断错误
}

// CodexProfileOptions 控制 [IsolationProfileBuilder.BuildCodexProfile] 的隔离目录构造与网关注入参数。
type CodexProfileOptions struct {
	IsolationMode         string                            // 目标隔离模式（"verdor_managed" 默认或 "passthrough"）
	CustomHomeDir         string                            // 可选覆盖 CODEX_HOME（如 Warmup 临时隔离目录）
	MCPBridge             *contracts.MCPBridgeSpec          // 会话级 verdor-mcp-bridge 网关规格（通过 -c 注入，绝不落盘 config.toml）
	Account               *contracts.ResolvedHarnessAccount // 可选已解析多账号上下文（非 default 时以 <IsolatedDir> 为独立 CODEX_HOME，严禁软链宿主 auth.json）
	NativeExternalPlugins []contracts.NativeExternalPlugin  // 已信任启用的受管完整 Codex 插件列表（仅经单层软链投影到隔离 CODEX_HOME）
}

// CodexIsolationProfile 描述一次 Codex `app-server` 启动所需的 `CODEX_HOME` 与 `-c` 网关覆盖参数。
type CodexIsolationProfile struct {
	Mode               string                         // 归一化后的生效隔离模式
	CodexHomeDir       string                         // `verdor_managed` 模式下生效的 `CODEX_HOME` 路径（passthrough 时为空）
	ConfigPath         string                         // `codex-clean/config.toml` 受管投影配置路径
	ConfigOverrideArgs []string                       // 动态 `-c mcp_servers.<name>.*` 参数切片（仅引用 `VERDOR_MCP_TOKEN` 环境变量）
	LinkedAuth         bool                           // 是否成功软链宿主 `~/.codex/auth.json`
	HasEnvAuth         bool                           // 是否存在 API Key、已链接 `auth.json` 或有效第三方提供商鉴权
	SupportsMCPOverrid bool                           // 是否具备动态 `-c mcp_servers.*` 覆盖能力
	NativeConfig       *config.CodexNativeModelConfig // 从源 `config.toml` 白名单提取的模型与第三方提供商配置（BUG 0160）
}

// CodexProfileDir 返回 Codex 隔离配置目录 `<stateDir>/harness-profiles/codex-clean` 的路径。
func (b *IsolationProfileBuilder) CodexProfileDir() string {
	if strings.TrimSpace(b.stateDir) == "" {
		return ""
	}
	return filepath.Join(b.stateDir, "harness-profiles", "codex-clean")
}

// ProbeCodexIsolation 执行 `codex app-server --help` 探测可用传输与覆盖参数并按二进制指纹缓存结果。
func ProbeCodexIsolation(ctx context.Context, binPath string) CodexIsolationProbe {
	trimmed := strings.TrimSpace(binPath)
	if trimmed == "" {
		return CodexIsolationProbe{Err: fmt.Errorf("empty codex binary path")}
	}
	cacheKey := antigravityProbeCacheKey(trimmed)
	codexProbeCacheMu.RLock()
	if cached, ok := codexProbeCache[cacheKey]; ok {
		codexProbeCacheMu.RUnlock()
		return cached
	}
	codexProbeCacheMu.RUnlock()

	if ctx == nil {
		ctx = context.Background()
	}
	out, err := runHelpProbeWithTimeout(ctx, codexHelpProbeTimeout, trimmed, "app-server", "--help")
	if err != nil || !strings.Contains(out, "--") {
		// 部分版本 -c 在根命令帮助中声明，补充读取 `codex --help` 合并判断。
		rootOut, rootErr := runHelpProbeWithTimeout(ctx, codexHelpProbeTimeout, trimmed, "--help")
		if rootErr == nil && strings.Contains(rootOut, "--") {
			out = out + "\n" + rootOut
			err = nil
		}
	}

	var res CodexIsolationProbe
	if err != nil {
		res.Err = err
		slog.Warn("codex app-server --help probe failed; degrading probe capabilities",
			"binary", trimmed,
			"error", err,
		)
		return res
	}
	res.Probed = true
	res.SupportsStdio = hasCLIFlag(out, "--listen") || strings.Contains(out, "stdio://") || hasCLIFlag(out, "--stdio")
	res.SupportsConfigFlag = hasCLIFlag(out, "-c") || hasCLIFlag(out, "--config")

	codexProbeCacheMu.Lock()
	codexProbeCache[cacheKey] = res
	codexProbeCacheMu.Unlock()
	return res
}

// BuildCodexProfile 按隔离模式构造 Codex 的 `codex-clean`（`CODEX_HOME`）、单层 `auth.json` 软链、
// 静态无密钥 `config.toml` 及按进程传递的 `-c mcp_servers.<name>.*` 参数（design/0049 §二.2）。
func (b *IsolationProfileBuilder) BuildCodexProfile(opts CodexProfileOptions) (*CodexIsolationProfile, error) {
	mode := contracts.NormalizeHarnessIsolationMode(opts.IsolationMode)
	overrideArgs := buildCodexMCPConfigOverrideArgs(opts.MCPBridge)
	result := &CodexIsolationProfile{
		Mode:               mode,
		ConfigOverrideArgs: overrideArgs,
		SupportsMCPOverrid: true,
	}

	isManagedNonDefault := opts.Account != nil &&
		contracts.NormalizeAccountID(opts.Account.AccountID) != contracts.DefaultHarnessAccountID &&
		strings.TrimSpace(opts.Account.IsolatedDir) != ""

	if mode == contracts.HarnessIsolationModePassthrough && !isManagedNonDefault {
		hostCodexDir := strings.TrimSpace(os.Getenv("CODEX_HOME"))
		if hostCodexDir == "" && strings.TrimSpace(b.homeDir) != "" {
			hostCodexDir = filepath.Join(b.homeDir, ".codex")
		}
		if hostCodexDir != "" {
			if nativeCfg, _, _, rerr := config.ReadCodexNativeModelConfig(filepath.Join(hostCodexDir, "config.toml")); rerr == nil {
				result.NativeConfig = nativeCfg
			}
		}
		result.HasEnvAuth = hasCodexEnvCredentials() ||
			(result.NativeConfig != nil && result.NativeConfig.HasThirdPartyAuth(os.Getenv))
		return result, nil
	}

	profileDir := strings.TrimSpace(opts.CustomHomeDir)
	rootDir := b.stateDir
	if isManagedNonDefault && profileDir == "" {
		profileDir = strings.TrimSpace(opts.Account.IsolatedDir)
		rootDir = filepath.Dir(profileDir)
	} else if profileDir == "" {
		profileDir = b.CodexProfileDir()
	} else {
		rootDir = filepath.Dir(profileDir)
	}
	if profileDir == "" {
		return nil, fmt.Errorf("%w: unable to resolve state directory for codex-clean isolation profile", contracts.ErrPreconditionFailed)
	}
	result.CodexHomeDir = profileDir

	profileMu := lockAntigravityProfileDir(profileDir)
	profileMu.Lock()
	defer profileMu.Unlock()

	if err := ensureRealDirUnderRoot(rootDir, profileDir); err != nil {
		return nil, fmt.Errorf("create codex isolation profile dir %q: %w", profileDir, err)
	}

	// 严格摘除任何非白名单宿主扩展条目（遵守 incidents/0007，绝不透传 hooks/skills/AGENTS.md），
	// 并对 Windows 上活跃 codex 进程持柄的运行时子目录（skills/.system、plugins/cache 等）提供安全容错（BUG 0205）。
	if err := cleanForbiddenCodexEntriesLocked(profileDir); err != nil {
		return nil, err
	}

	if isManagedNonDefault {
		// 非默认托管账号严格独占自己的 CODEX_HOME/auth.json 与独立 config.toml，绝不软链或读取宿主机 ~/.codex/*。
		dstAuth := filepath.Join(profileDir, "auth.json")
		if info, isLink, err := inspectIsolationLink(dstAuth); err == nil && !isLink && info.Mode().IsRegular() && info.Size() > 0 {
			result.LinkedAuth = true
		}
		cfgPath := filepath.Join(profileDir, "config.toml")
		sanitizedTOML, nativeCfg, sanErr := config.SanitizeCodexConfigTOML(cfgPath)
		if sanErr != nil {
			slog.Warn("ignore unreadable managed codex account config.toml during sanitization",
				"path", cfgPath,
				"error", sanErr,
			)
		}
		result.NativeConfig = nativeCfg
		pluginTOML, pluginErr := syncCodexManagedPluginsLocked(profileDir, opts.NativeExternalPlugins)
		if pluginErr != nil {
			return nil, fmt.Errorf("sync codex managed plugins: %w", pluginErr)
		}
		if pluginTOML != "" {
			sanitizedTOML = strings.TrimRight(sanitizedTOML, "\n") + "\n\n" + pluginTOML
		}
		if err := writeCodexConfigTOMLLocked(profileDir, cfgPath, sanitizedTOML); err != nil {
			return nil, fmt.Errorf("write codex account config.toml: %w", err)
		}
		result.ConfigPath = cfgPath
		envLookup := func(k string) string {
			if opts.Account != nil {
				if v := strings.TrimSpace(opts.Account.Env[k]); v != "" {
					return v
				}
			}
			return os.Getenv(k)
		}
		result.HasEnvAuth = result.LinkedAuth ||
			hasCodexAccountEnvCredentials(opts.Account) ||
			(nativeCfg != nil && nativeCfg.HasThirdPartyAuth(envLookup))
		return result, nil
	}

	hostCodexDir := ""
	if strings.TrimSpace(b.homeDir) != "" {
		hostCodexDir = filepath.Join(b.homeDir, ".codex")
	}

	if hostCodexDir != "" {
		hostAuth := filepath.Join(hostCodexDir, "auth.json")
		dstAuth := filepath.Join(profileDir, "auth.json")
		if info, isLink, err := inspectIsolationLink(hostAuth); err == nil && !isLink && info.Mode().IsRegular() {
			if err := verifyPathInsideProfileNoSymlinkParents(profileDir, dstAuth); err != nil {
				return nil, err
			}
			if err := ensureAuthFileSymlinkWithSelfHeal(authSymlinkHealOptions{
				profileDir:        profileDir,
				hostRootDir:       b.homeDir,
				src:               hostAuth,
				dst:               dstAuth,
				allowHostSyncBack: true,
			}); err != nil {
				return nil, fmt.Errorf("symlink codex auth.json: %w", err)
			}
			result.LinkedAuth = true
		} else {
			_ = removeSymlinkIfPresent(dstAuth)
		}
	}

	// 按安全白名单从宿主 ~/.codex/config.toml 投影模型与第三方提供商段至隔离 config.toml（BUG 0160），
	// 彻底剥离 mcp_servers/hooks/skills/projects 等扩展面，保持 0600 原子写入。
	var sanitizedTOML string
	if hostCodexDir != "" {
		hostCfgPath := filepath.Join(hostCodexDir, "config.toml")
		var nativeCfg *config.CodexNativeModelConfig
		var sanErr error
		sanitizedTOML, nativeCfg, sanErr = config.SanitizeCodexConfigTOML(hostCfgPath)
		if sanErr != nil {
			slog.Warn("ignore unreadable host codex config.toml during sanitization",
				"path", hostCfgPath,
				"error", sanErr,
			)
		}
		result.NativeConfig = nativeCfg
	} else {
		sanitizedTOML = config.RenderSanitizedCodexConfigTOML(nil)
	}
	cfgPath := filepath.Join(profileDir, "config.toml")
	pluginTOML, pluginErr := syncCodexManagedPluginsLocked(profileDir, opts.NativeExternalPlugins)
	if pluginErr != nil {
		return nil, fmt.Errorf("sync codex managed plugins: %w", pluginErr)
	}
	if pluginTOML != "" {
		sanitizedTOML = strings.TrimRight(sanitizedTOML, "\n") + "\n\n" + pluginTOML
	}
	if err := writeCodexConfigTOMLLocked(profileDir, cfgPath, sanitizedTOML); err != nil {
		return nil, fmt.Errorf("write codex-clean config.toml: %w", err)
	}
	result.ConfigPath = cfgPath
	result.HasEnvAuth = result.LinkedAuth ||
		hasCodexEnvCredentials() ||
		(result.NativeConfig != nil && result.NativeConfig.HasThirdPartyAuth(os.Getenv))
	return result, nil
}

// ==============================
// 私有 config.toml 原子写入、-c 网关注入与缓存
// ==============================

const codexHelpProbeTimeout = 6 * time.Second

var (
	codexProbeCacheMu sync.RWMutex
	codexProbeCache   = make(map[string]CodexIsolationProbe)
)

func buildCodexMCPConfigOverrideArgs(mcpSpec *contracts.MCPBridgeSpec) []string {
	if mcpSpec == nil || strings.TrimSpace(mcpSpec.EndpointURL) == "" {
		return nil
	}
	serverName := sanitizeCodexTomlKey(mcpSpec.ServerName)
	if serverName == "" {
		serverName = contracts.DefaultMCPBridgeServerName
	}
	// 严格遵守 design/0049 §二.2.3：通过 -c 按进程注入 URL 与环境变量引用，绝不写共享 config.toml 与明文 Token。
	return []string{
		"-c", fmt.Sprintf("mcp_servers.%s.url=%q", serverName, strings.TrimSpace(mcpSpec.EndpointURL)),
		"-c", fmt.Sprintf("mcp_servers.%s.bearer_token_env_var=%q", serverName, contracts.EnvMCPBridgeToken),
	}
}

func sanitizeCodexTomlKey(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	var b strings.Builder
	for i := 0; i < len(trimmed); i++ {
		ch := trimmed[i]
		if (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '-' || ch == '_' {
			b.WriteByte(ch)
		}
	}
	return b.String()
}

func writeCodexConfigTOMLLocked(profileDir, targetPath, content string) error {
	if err := verifyPathInsideProfileNoSymlinkParents(profileDir, targetPath); err != nil {
		return err
	}
	if st, isLink, err := inspectIsolationLink(targetPath); err == nil {
		if isLink || st.IsDir() {
			if rmErr := removeEntryNoFollow(targetPath); rmErr != nil {
				return rmErr
			}
		}
	}
	if strings.TrimSpace(content) == "" {
		content = config.RenderSanitizedCodexConfigTOML(nil)
	}
	tmpFile, err := os.CreateTemp(profileDir, ".config-*.toml.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmpFile.Name()
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := tmpFile.WriteString(content); err != nil {
		_ = tmpFile.Close()
		return err
	}
	if err := tmpFile.Chmod(0o600); err != nil {
		_ = tmpFile.Close()
		return err
	}
	if err := tmpFile.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, targetPath); err != nil {
		return err
	}
	cleanupTmp = false
	return os.Chmod(targetPath, 0o600)
}

func hasCodexEnvCredentials() bool {
	for _, key := range []string{"OPENAI_API_KEY", "CODEX_API_KEY"} {
		if strings.TrimSpace(os.Getenv(key)) != "" {
			return true
		}
	}
	return false
}

func hasCodexAccountEnvCredentials(acct *contracts.ResolvedHarnessAccount) bool {
	if acct == nil {
		return false
	}
	for _, key := range []string{"OPENAI_API_KEY", "CODEX_API_KEY"} {
		if strings.TrimSpace(acct.Env[key]) != "" {
			return true
		}
	}
	return false
}

type expectedCodexManagedPlugin struct {
	safeID string
	ver    string
	dir    string
}

// syncCodexManagedPluginsLocked 在隔离 CODEX_HOME 下收敛同步经 Verdor 信任启用的 Codex 插件包，
// 无论当前是否有启用插件均先校验并清理 plugins/cache/verdor-managed 下的停用/过期项及软链/NTFS Junction，
// 严禁透传宿主未受管插件或残留已停用插件（incidents/0007、BUG 0205）。
func syncCodexManagedPluginsLocked(profileDir string, plugins []contracts.NativeExternalPlugin) (string, error) {
	var ordered []expectedCodexManagedPlugin
	expectedByID := make(map[string]expectedCodexManagedPlugin)
	for _, p := range plugins {
		if p.Ecosystem != "codex" || strings.TrimSpace(p.PluginID) == "" || strings.TrimSpace(p.Dir) == "" {
			continue
		}
		if st, isLink, err := inspectIsolationLink(p.Dir); err != nil || isLink || !st.IsDir() {
			continue
		}
		safeID := filepath.Base(strings.TrimSpace(p.PluginID))
		if safeID == "" || safeID == "." || safeID == ".." || strings.ContainsAny(safeID, `/\"'`) {
			continue
		}
		ver := strings.TrimSpace(p.Version)
		if ver == "" || strings.ContainsAny(ver, `/\"'`) || ver == "." || ver == ".." {
			ver = "0.1.0"
		}
		item := expectedCodexManagedPlugin{safeID: safeID, ver: ver, dir: p.Dir}
		if _, dup := expectedByID[safeID]; dup {
			continue
		}
		ordered = append(ordered, item)
		expectedByID[safeID] = item
	}

	pluginsDir := filepath.Join(profileDir, "plugins")
	cacheDir := filepath.Join(pluginsDir, "cache")
	mktCacheRoot := filepath.Join(cacheDir, "verdor-managed")

	if len(ordered) == 0 {
		if st, isLink, err := inspectIsolationLink(mktCacheRoot); err == nil {
			if isLink || !st.IsDir() {
				if rmErr := removePathWithRetry(mktCacheRoot); rmErr != nil {
					return "", rmErr
				}
			} else if rmErr := removeSubtreeInsideProfileNoFollow(profileDir, mktCacheRoot); rmErr != nil {
				return "", rmErr
			}
		} else if !os.IsNotExist(err) {
			return "", err
		}
		// 收敛清理已经为空的 cache 与 plugins 外壳，遇 Windows 活跃句柄占用且确认空真目录时安全放行。
		_ = removeEmptyRealDirBestEffort(profileDir, cacheDir)
		_ = removeEmptyRealDirBestEffort(profileDir, pluginsDir)
		return "", nil
	}

	if err := ensureRealDirUnderRoot(profileDir, mktCacheRoot); err != nil {
		return "", fmt.Errorf("create codex managed plugins cache root: %w", err)
	}
	if err := pruneStaleCodexManagedPluginsLocked(profileDir, mktCacheRoot, expectedByID); err != nil {
		return "", err
	}

	var tomlBuf strings.Builder
	for _, item := range ordered {
		plugParent := filepath.Join(mktCacheRoot, item.safeID)
		if err := ensureRealDirUnderRoot(profileDir, plugParent); err != nil {
			return "", err
		}
		dst := filepath.Join(plugParent, item.ver)
		if err := verifyPathInsideProfileNoSymlinkParents(profileDir, dst); err != nil {
			return "", err
		}
		if err := ensureSingleLayerSymlink(item.dir, dst); err != nil {
			return "", err
		}
		fmt.Fprintf(&tomlBuf, "[plugins.%q]\nenabled = true\n\n", item.safeID+"@verdor-managed")
	}
	return tomlBuf.String(), nil
}

// pruneStaleCodexManagedPluginsLocked 清理 plugins/cache/verdor-managed 下已停用插件及过期版本目录。
func pruneStaleCodexManagedPluginsLocked(
	profileDir, mktCacheRoot string,
	expectedByID map[string]expectedCodexManagedPlugin,
) error {
	entries, err := os.ReadDir(mktCacheRoot)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	for _, entry := range entries {
		plugID := entry.Name()
		plugParent := filepath.Join(mktCacheRoot, plugID)
		exp, keep := expectedByID[plugID]
		if !keep {
			if rmErr := removeSubtreeInsideProfileNoFollow(profileDir, plugParent); rmErr != nil {
				return rmErr
			}
			continue
		}
		st, isLink, lerr := inspectIsolationLink(plugParent)
		if lerr != nil {
			if os.IsNotExist(lerr) {
				continue
			}
			return lerr
		}
		if isLink || !st.IsDir() {
			if rmErr := removePathWithRetry(plugParent); rmErr != nil {
				return rmErr
			}
			continue
		}
		versions, verr := os.ReadDir(plugParent)
		if verr != nil {
			if os.IsNotExist(verr) {
				continue
			}
			return verr
		}
		for _, vEntry := range versions {
			if vEntry.Name() == exp.ver {
				continue
			}
			if rmErr := removeSubtreeInsideProfileNoFollow(profileDir, filepath.Join(plugParent, vEntry.Name())); rmErr != nil {
				return rmErr
			}
		}
	}
	return nil
}

func removeEmptyRealDirBestEffort(profileDir, dir string) error {
	if !isVerifiedEmptyRealDir(dir) {
		return nil
	}
	rmErr := removePathWithRetry(dir)
	if rmErr == nil || os.IsNotExist(rmErr) {
		return nil
	}
	if isIsolationBusyRemoveError(rmErr) && isVerifiedEmptyRealDir(dir) {
		slog.Warn("preserving in-use empty codex runtime dir",
			"profile_dir", profileDir,
			"dir", dir,
			"error", rmErr,
		)
		return nil
	}
	return rmErr
}

// cleanForbiddenCodexEntriesLocked 清理 codex-clean 中所有非白名单宿主扩展入口；
// 对 Codex 运行期自建且在 Windows 上可能被并发活跃 codex 进程持柄占用的 skills / plugins 目录，
// 采用非破坏性原地白名单净化（不盲删活跃会话的 skills/.system 或 plugins/cache 运行时文件），
// 并强制核验子树与 verdor-managed 自身无任何软链/NTFS Junction 逃逸（incidents/0007、BUG 0205）。
func cleanForbiddenCodexEntriesLocked(profileDir string) error {
	for _, forbidden := range []string{"hooks.json", "AGENTS.md", "memories", "rules"} {
		if err := removeSubtreeInsideProfileNoFollow(profileDir, filepath.Join(profileDir, forbidden)); err != nil {
			return fmt.Errorf("clean forbidden codex-clean entry %q: %w", forbidden, err)
		}
	}
	for _, runtimeDir := range []string{"skills", "plugins"} {
		if err := cleanCodexRuntimeManagedDir(profileDir, filepath.Join(profileDir, runtimeDir), runtimeDir); err != nil {
			return fmt.Errorf("clean forbidden codex-clean entry %q: %w", runtimeDir, err)
		}
	}
	return nil
}

// cleanCodexRuntimeManagedDir 以非破坏性原地白名单方式净化 codex-clean/skills 与 codex-clean/plugins：
//   - 若目录本身为软链/NTFS Junction 或普通文件，直接单层摘除（fail-closed）；
//   - 若为真实目录，清除全部非白名单子项（fail-closed），对白名单子项（skills/.system、
//     plugins/cache、plugins/.remote-plugin-install-staging）做非重解析点递归验真；
//   - 对 plugins/cache/verdor-managed 必经 inspectIsolationLink 验真其自身绝非软链/Junction
//     （若是则单层摘除，fail-closed），具体插件条目由后续 syncCodexManagedPluginsLocked 精确收敛；
//   - 净化后若外层目录为空则移除空外壳（遇 Windows 占用且确为空真目录时安全放行）。
func cleanCodexRuntimeManagedDir(profileDir, target, dirName string) error {
	if err := verifyPathInsideProfileNoSymlinkParents(profileDir, target); err != nil {
		return err
	}
	st, isLink, err := inspectIsolationLink(target)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	if isLink || !st.IsDir() {
		return removePathWithRetry(target)
	}

	entries, err := os.ReadDir(target)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	for _, entry := range entries {
		childName := entry.Name()
		childPath := filepath.Join(target, childName)
		allowed := false
		switch dirName {
		case "skills":
			allowed = childName == ".system"
		case "plugins":
			allowed = childName == "cache" || childName == ".remote-plugin-install-staging"
		}
		if !allowed {
			if rmErr := removeSubtreeInsideProfileNoFollow(profileDir, childPath); rmErr != nil {
				return rmErr
			}
			continue
		}
		childSt, childIsLink, cErr := inspectIsolationLink(childPath)
		if cErr != nil {
			if os.IsNotExist(cErr) {
				continue
			}
			return cErr
		}
		if childIsLink || !childSt.IsDir() {
			if rmErr := removePathWithRetry(childPath); rmErr != nil {
				return rmErr
			}
			continue
		}
		if dirName == "skills" || childName == ".remote-plugin-install-staging" {
			if err := verifyDirTreeNoLinks(childPath, 16); err != nil {
				return err
			}
			continue
		}
		if dirName == "plugins" && childName == "cache" {
			if err := sanitizeCodexPluginsCacheDir(profileDir, childPath); err != nil {
				return err
			}
		}
	}

	return removeEmptyRealDirBestEffort(profileDir, target)
}

// sanitizeCodexPluginsCacheDir 校验 codex-clean/plugins/cache：
//   - 对 verdor-managed 自身强制调用 inspectIsolationLink，若是软链/NTFS Junction 或非目录立即单层摘除（fail-closed）；
//   - 其余子项严格递归核验零软链/重解析点（16 层 fail-closed）。
func sanitizeCodexPluginsCacheDir(profileDir, cacheDir string) error {
	entries, err := os.ReadDir(cacheDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	for _, entry := range entries {
		p := filepath.Join(cacheDir, entry.Name())
		st, isLink, lerr := inspectIsolationLink(p)
		if lerr != nil {
			if os.IsNotExist(lerr) {
				continue
			}
			return lerr
		}
		if entry.Name() == "verdor-managed" {
			if isLink || !st.IsDir() {
				if rmErr := removePathWithRetry(p); rmErr != nil {
					return rmErr
				}
			}
			continue
		}
		if isLink {
			return fmt.Errorf("unexpected symlink/reparse point inside codex plugins cache: %q", p)
		}
		if st.IsDir() {
			if err := verifyDirTreeNoLinks(p, 16); err != nil {
				return err
			}
		}
	}
	return nil
}

func verifyDirTreeNoLinks(root string, maxDepth int) error {
	if maxDepth < 0 {
		return fmt.Errorf("runtime dir exceeds max inspection depth: %q", root)
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	for _, entry := range entries {
		p := filepath.Join(root, entry.Name())
		st, isLink, lerr := inspectIsolationLink(p)
		if lerr != nil {
			if os.IsNotExist(lerr) {
				continue
			}
			return lerr
		}
		if isLink {
			return fmt.Errorf("unexpected symlink/reparse point inside runtime dir: %q", p)
		}
		if st.IsDir() {
			if err := verifyDirTreeNoLinks(p, maxDepth-1); err != nil {
				return err
			}
		}
	}
	return nil
}
