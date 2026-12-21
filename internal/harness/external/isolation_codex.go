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

	// 严格摘除任何非白名单宿主扩展条目（遵守 incidents/0007，绝不透传 hooks/skills/AGENTS.md）。
	for _, forbidden := range []string{"hooks.json", "skills", "AGENTS.md", "plugins", "memories", "rules"} {
		if err := removeSubtreeInsideProfileNoFollow(profileDir, filepath.Join(profileDir, forbidden)); err != nil {
			return nil, fmt.Errorf("clean forbidden codex-clean entry %q: %w", forbidden, err)
		}
	}

	if isManagedNonDefault {
		// 非默认托管账号严格独占自己的 CODEX_HOME/auth.json 与独立 config.toml，绝不软链或读取宿主机 ~/.codex/*。
		dstAuth := filepath.Join(profileDir, "auth.json")
		if info, err := os.Lstat(dstAuth); err == nil && info.Mode()&os.ModeSymlink == 0 && info.Mode().IsRegular() && info.Size() > 0 {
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
		if pluginTOML := syncCodexManagedPluginsLocked(profileDir, opts.NativeExternalPlugins); pluginTOML != "" {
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
		if info, err := os.Lstat(hostAuth); err == nil && info.Mode()&os.ModeSymlink == 0 && info.Mode().IsRegular() {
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
	if pluginTOML := syncCodexManagedPluginsLocked(profileDir, opts.NativeExternalPlugins); pluginTOML != "" {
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
	if st, err := os.Lstat(targetPath); err == nil {
		if st.Mode()&os.ModeSymlink != 0 || st.IsDir() {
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

// syncCodexManagedPluginsLocked 在隔离 CODEX_HOME 下仅投影经 Verdor 信任启用的完整 Codex 插件包，
// 并返回对应追加到隔离 config.toml 的 `[plugins."<id>@verdor-managed"]` 启用片段；严禁透传宿主未受管插件。
func syncCodexManagedPluginsLocked(profileDir string, plugins []contracts.NativeExternalPlugin) string {
	var codexPlugins []contracts.NativeExternalPlugin
	for _, p := range plugins {
		if p.Ecosystem != "codex" || strings.TrimSpace(p.PluginID) == "" || strings.TrimSpace(p.Dir) == "" {
			continue
		}
		if st, err := os.Lstat(p.Dir); err != nil || st.Mode()&os.ModeSymlink != 0 || !st.IsDir() {
			continue
		}
		codexPlugins = append(codexPlugins, p)
	}
	if len(codexPlugins) == 0 {
		return ""
	}
	mktCacheRoot := filepath.Join(profileDir, "plugins", "cache", "verdor-managed")
	if err := ensureRealDirUnderRoot(profileDir, mktCacheRoot); err != nil {
		slog.Warn("create codex managed plugins cache root failed", "profile_dir", profileDir, "error", err)
		return ""
	}
	var tomlBuf strings.Builder
	for _, p := range codexPlugins {
		safeID := filepath.Base(strings.TrimSpace(p.PluginID))
		if safeID == "" || safeID == "." || safeID == ".." || strings.ContainsAny(safeID, `/\"'`) {
			continue
		}
		ver := strings.TrimSpace(p.Version)
		if ver == "" || strings.ContainsAny(ver, `/\"'`) || ver == "." || ver == ".." {
			ver = "0.1.0"
		}
		plugParent := filepath.Join(mktCacheRoot, safeID)
		if err := ensureRealDirUnderRoot(profileDir, plugParent); err != nil {
			continue
		}
		dst := filepath.Join(plugParent, ver)
		if err := verifyPathInsideProfileNoSymlinkParents(profileDir, dst); err != nil {
			continue
		}
		if err := ensureSingleLayerSymlink(p.Dir, dst); err != nil {
			continue
		}
		fmt.Fprintf(&tomlBuf, "[plugins.%q]\nenabled = true\n\n", safeID+"@verdor-managed")
	}
	return tomlBuf.String()
}
