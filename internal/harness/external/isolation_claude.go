package external

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 导出 Claude Code 隔离探针与配置构造结构
// ==============================

// ClaudeIsolationProbe 记录对 `claude --help` 能力与隔离 CLI 标志探测的真实支持结果（research/0032）。
type ClaudeIsolationProbe struct {
	SupportsPrint                 bool  // 支持 `-p` / `--print`
	SupportsInputFormat           bool  // 支持 `--input-format`
	SupportsOutputFormat          bool  // 支持 `--output-format`
	SupportsVerbose               bool  // 支持 `--verbose`
	SupportsPermissionPromptTool  bool  // 支持 `--permission-prompt-tool`
	SupportsPermissionMode        bool  // 支持 `--permission-mode`
	SupportsIncludePartialMessage bool  // 支持 `--include-partial-messages`
	SupportsReplayUserMessages    bool  // 支持 `--replay-user-messages`
	SupportsForwardSubagentText   bool  // 支持 `--forward-subagent-text`
	SupportsSettingSources        bool  // 支持 `--setting-sources`
	SupportsSettings              bool  // 支持 `--settings`
	SupportsMCPConfig             bool  // 支持 `--mcp-config`
	SupportsStrictMCPConfig       bool  // 支持 `--strict-mcp-config`
	SupportsDisableSlashCommands  bool  // 支持 `--disable-slash-commands`
	SupportsNoChrome              bool  // 支持 `--no-chrome`
	SupportsNoSessionPersistence  bool  // 支持 `--no-session-persistence`
	SupportsForkSession           bool  // 支持 `--fork-session`
	SupportsAppendSystemPrompt    bool  // 支持 `--append-system-prompt`
	SupportsAppendSystemPromptFil bool  // 支持 `--append-system-prompt-file`
	SupportsAddDir                bool  // 支持 `--add-dir`
	SupportsPluginDir             bool  // 支持 `--plugin-dir`（挂载 Verdor 受管完整插件包目录）
	SupportsPromptSuggestions     bool  // 支持 `--prompt-suggestions`（每轮结束后输出预测下一轮输入的 `prompt_suggestion` 帧）
	Probed                        bool  // 标识本次探测是否成功完成帮助输出解析
	Err                           error // 探测执行失败时的诊断错误
}

// ClaudeProfileOptions 控制 [IsolationProfileBuilder.BuildClaudeProfile] 的隔离投影与 MCP 注入构造选项。
type ClaudeProfileOptions struct {
	IsolationMode         string                            // 目标隔离模式（"verdor_managed" 默认或 "passthrough"）
	Probe                 ClaudeIsolationProbe              // 已探测的 Claude CLI 标志支持情况
	MCPBridge             *contracts.MCPBridgeSpec          // 会话作用域 verdor-mcp-bridge 网关规格（仅生成占位符配置）
	Account               *contracts.ResolvedHarnessAccount // 可选已解析多账号上下文（非 default 时通过 CLAUDE_CONFIG_DIR 指向独立目录）
	NativeExternalPlugins []contracts.NativeExternalPlugin  // 已信任启用的受管完整 Claude 插件列表（仅经单层软链挂载受管项）
}

// ClaudeIsolationProfile 描述一次 Claude Code 会话启动应使用的脱敏 `claude-clean` 配置与参数。
//
// 依据 design/0048 §二.2 与 research/0032 §二.3：
// 不覆盖 `CLAUDE_CONFIG_DIR`（保留 macOS Keychain OAuth 与标准会话目录供 `--resume` 复用），
// 而是白名单提取宿主 `~/.claude/settings.json` 中的认证与环境变量写入 `claude-clean/settings.json`，
// 显式剥离 `hooks` / `enabledPlugins` / `mcpServers` / `statusLine` 等全局扩展，并通过 `--settings` 注入。
type ClaudeIsolationProfile struct {
	Mode                   string   // 归一化后的生效隔离模式
	ProfileDir             string   // `verdor_managed` 模式下构造的 claude-clean 目录路径（passthrough 时为空）
	ClaudeConfigDir        string   // 非默认多账号模式注入给子进程的 CLAUDE_CONFIG_DIR 独立目录（default 账号为空，保留宿主 Keychain）
	SettingsPath           string   // 脱敏投影后的 `claude-clean/settings.json` 绝对路径（passthrough 时为空）
	BaseArgs               []string // `verdor_managed` 模式下附加的基础隔离 CLI 标志
	InlineMCPConfigJSON    string   // 内联 `--mcp-config` JSON 字符串（仅含 `${VERDOR_MCP_TOKEN}` 占位，不含明文密钥）
	HasEnvAuth             bool           // 是否在脱敏 settings.json 或当前进程环境变量中检测到认证凭据
	SupportsSkillIsolation bool           // 结合探针结果后是否具备 Skill/Hooks 隔离能力
	SupportsMCPOverride    bool           // 结合探针结果后是否具备严格 MCP 覆盖能力
	SanitizedSettings      map[string]any // 白名单净化后的 settings.json 副本（含 model/availableModels/env，供模型选择器合并，BUG 0160）
}

// ClaudeProfileDir 返回 Claude Code 隔离配置目录 `<stateDir>/harness-profiles/claude-clean` 的路径。
func (b *IsolationProfileBuilder) ClaudeProfileDir() string {
	if strings.TrimSpace(b.stateDir) == "" {
		return ""
	}
	return filepath.Join(b.stateDir, "harness-profiles", "claude-clean")
}

// ProbeClaudeIsolation 执行 `claude --help` 探测可用参数并在进程内按二进制指纹缓存结果。
func ProbeClaudeIsolation(ctx context.Context, binPath string) ClaudeIsolationProbe {
	trimmed := strings.TrimSpace(binPath)
	if trimmed == "" {
		return ClaudeIsolationProbe{Err: fmt.Errorf("empty claude binary path")}
	}
	cacheKey := antigravityProbeCacheKey(trimmed)
	claudeProbeCacheMu.RLock()
	if cached, ok := claudeProbeCache[cacheKey]; ok {
		claudeProbeCacheMu.RUnlock()
		return cached
	}
	claudeProbeCacheMu.RUnlock()

	if ctx == nil {
		ctx = context.Background()
	}

	out, err := runHelpProbeWithTimeout(ctx, claudeHelpProbeTimeout, trimmed, "--help")
	var res ClaudeIsolationProbe
	if err != nil || !strings.Contains(out, "--") {
		if err == nil {
			err = fmt.Errorf("claude --help returned unexpected output")
		}
		res.Err = err
		slog.Warn("claude --help probe failed; degrading isolation capabilities",
			"binary", trimmed,
			"error", err,
		)
		return res
	}

	res.Probed = true
	res.SupportsPrint = hasCLIFlag(out, "--print") || hasCLIFlag(out, "-p")
	res.SupportsInputFormat = hasCLIFlag(out, "--input-format")
	res.SupportsOutputFormat = hasCLIFlag(out, "--output-format")
	res.SupportsVerbose = hasCLIFlag(out, "--verbose")
	res.SupportsPermissionPromptTool = hasCLIFlag(out, "--permission-prompt-tool")
	res.SupportsPermissionMode = hasCLIFlag(out, "--permission-mode")
	res.SupportsIncludePartialMessage = hasCLIFlag(out, "--include-partial-messages")
	res.SupportsReplayUserMessages = hasCLIFlag(out, "--replay-user-messages")
	res.SupportsForwardSubagentText = hasCLIFlag(out, "--forward-subagent-text")
	res.SupportsSettingSources = hasCLIFlag(out, "--setting-sources")
	res.SupportsSettings = hasCLIFlag(out, "--settings")
	res.SupportsMCPConfig = hasCLIFlag(out, "--mcp-config")
	res.SupportsStrictMCPConfig = hasCLIFlag(out, "--strict-mcp-config")
	res.SupportsDisableSlashCommands = hasCLIFlag(out, "--disable-slash-commands")
	res.SupportsNoChrome = hasCLIFlag(out, "--no-chrome")
	res.SupportsNoSessionPersistence = hasCLIFlag(out, "--no-session-persistence")
	res.SupportsForkSession = hasCLIFlag(out, "--fork-session")
	res.SupportsAppendSystemPrompt = hasCLIFlag(out, "--append-system-prompt")
	res.SupportsAppendSystemPromptFil = hasCLIFlag(out, "--append-system-prompt-file")
	res.SupportsAddDir = hasCLIFlag(out, "--add-dir")
	res.SupportsPluginDir = hasCLIFlag(out, "--plugin-dir")
	res.SupportsPromptSuggestions = hasCLIFlag(out, "--prompt-suggestions")

	claudeProbeCacheMu.Lock()
	claudeProbeCache[cacheKey] = res
	claudeProbeCacheMu.Unlock()
	return res
}

// BuildClaudeProfile 按隔离模式构造 Claude Code 的 `claude-clean` 脱敏 `settings.json` 与内联 `--mcp-config`（design/0048 §二.2）。
func (b *IsolationProfileBuilder) BuildClaudeProfile(opts ClaudeProfileOptions) (*ClaudeIsolationProfile, error) {
	mode := contracts.NormalizeHarnessIsolationMode(opts.IsolationMode)
	result := &ClaudeIsolationProfile{
		Mode:                mode,
		InlineMCPConfigJSON: buildClaudeInlineMCPConfigJSON(opts.MCPBridge),
		SupportsMCPOverride: opts.Probe.SupportsMCPConfig && opts.Probe.SupportsStrictMCPConfig,
	}

	isManagedNonDefault := opts.Account != nil &&
		contracts.NormalizeAccountID(opts.Account.AccountID) != contracts.DefaultHarnessAccountID &&
		strings.TrimSpace(opts.Account.IsolatedDir) != ""
	if isManagedNonDefault {
		result.ClaudeConfigDir = strings.TrimSpace(opts.Account.IsolatedDir)
	}

	if mode == contracts.HarnessIsolationModePassthrough {
		if isManagedNonDefault {
			sanitizedSettings, hasSettingsAuth, _ := buildSanitizedClaudeSettings(result.ClaudeConfigDir)
			result.SanitizedSettings = sanitizedSettings
			result.HasEnvAuth = hasSettingsAuth || hasClaudeAccountEnvCredentials(opts.Account) || hasClaudeCredentialsFile(result.ClaudeConfigDir)
		} else {
			hostClaudeDir := ""
			if strings.TrimSpace(b.homeDir) != "" {
				hostClaudeDir = filepath.Join(b.homeDir, ".claude")
			}
			sanitizedSettings, hasSettingsAuth, _ := buildSanitizedClaudeSettings(hostClaudeDir)
			result.SanitizedSettings = sanitizedSettings
			result.HasEnvAuth = hasSettingsAuth || hasClaudeEnvCredentials(sanitizedSettings) || hasClaudeCredentialsFile(hostClaudeDir)
		}
		result.SupportsMCPOverride = opts.Probe.SupportsMCPConfig
		return result, nil
	}

	result.SupportsSkillIsolation = opts.Probe.SupportsSettingSources &&
		opts.Probe.SupportsSettings &&
		opts.Probe.SupportsDisableSlashCommands

	var (
		profileDir string
		rootDir    = b.stateDir
	)
	if isManagedNonDefault {
		profileDir = filepath.Join(result.ClaudeConfigDir, ".verdor-clean")
		rootDir = result.ClaudeConfigDir
	} else {
		profileDir = b.ClaudeProfileDir()
	}
	if profileDir == "" {
		return nil, fmt.Errorf("%w: unable to resolve state directory for claude-clean isolation profile", contracts.ErrPreconditionFailed)
	}
	result.ProfileDir = profileDir

	profileMu := lockAntigravityProfileDir(profileDir)
	profileMu.Lock()
	defer profileMu.Unlock()

	if err := ensureRealDirUnderRoot(rootDir, profileDir); err != nil {
		return nil, fmt.Errorf("create claude isolation profile dir %q: %w", profileDir, err)
	}

	// 严格清理任何遗留的非白名单扩展文件或软链（incidents/0007）。
	for _, forbidden := range []string{"hooks", "plugins", "skills", "commands", "mcp.json"} {
		if err := removeSubtreeInsideProfileNoFollow(profileDir, filepath.Join(profileDir, forbidden)); err != nil {
			return nil, fmt.Errorf("clean forbidden claude-clean entry %q: %w", forbidden, err)
		}
	}

	var (
		sanitizedSettings map[string]any
		hasSettingsAuth   bool
		err               error
	)
	if isManagedNonDefault {
		// 非默认托管账号严禁复制宿主机 ~/.claude/settings.json 认证信息，仅从独立 CLAUDE_CONFIG_DIR 净化。
		sanitizedSettings, hasSettingsAuth, err = buildSanitizedClaudeSettings(result.ClaudeConfigDir)
		if err != nil {
			return nil, fmt.Errorf("sanitize claude account settings: %w", err)
		}
		result.HasEnvAuth = hasSettingsAuth || hasClaudeAccountEnvCredentials(opts.Account) || hasClaudeCredentialsFile(result.ClaudeConfigDir)
	} else {
		hostClaudeDir := ""
		if strings.TrimSpace(b.homeDir) != "" {
			hostClaudeDir = filepath.Join(b.homeDir, ".claude")
		}
		sanitizedSettings, hasSettingsAuth, err = buildSanitizedClaudeSettings(hostClaudeDir)
		if err != nil {
			return nil, fmt.Errorf("sanitize claude host settings: %w", err)
		}
		result.HasEnvAuth = hasSettingsAuth || hasClaudeEnvCredentials(sanitizedSettings) || hasClaudeCredentialsFile(hostClaudeDir)
	}
	result.SanitizedSettings = sanitizedSettings
	settingsPath := filepath.Join(profileDir, "settings.json")
	if err := writeSanitizedJSONFileLocked(profileDir, settingsPath, sanitizedSettings); err != nil {
		return nil, fmt.Errorf("write claude-clean settings.json: %w", err)
	}
	result.SettingsPath = settingsPath

	if opts.Probe.SupportsSettingSources {
		result.BaseArgs = append(result.BaseArgs, "--setting-sources", "project,local")
	}
	if opts.Probe.SupportsSettings {
		result.BaseArgs = append(result.BaseArgs, "--settings", settingsPath)
	}
	if opts.Probe.SupportsDisableSlashCommands {
		result.BaseArgs = append(result.BaseArgs, "--disable-slash-commands")
	}
	if opts.Probe.SupportsNoChrome {
		result.BaseArgs = append(result.BaseArgs, "--no-chrome")
	}
	if opts.Probe.SupportsStrictMCPConfig {
		result.BaseArgs = append(result.BaseArgs, "--strict-mcp-config")
	}

	// 将 Verdor 已信任且启用的受管 Claude 完整插件目录单层软链投影到 <profileDir>/managed-plugins/，
	// 若 CLI 支持 --plugin-dir 则优先原生挂载（严禁透传宿主未受管 ~/.claude/plugins）。
	managedPluginsDir := filepath.Join(profileDir, "managed-plugins")
	mountedCount, mountErr := syncClaudeManagedPluginsLocked(profileDir, managedPluginsDir, opts.NativeExternalPlugins)
	if mountErr != nil {
		slog.Warn("sync claude managed plugins failed; continuing without native plugin mount",
			"profile_dir", profileDir,
			"error", mountErr,
		)
	} else if mountedCount > 0 && opts.Probe.SupportsPluginDir {
		result.BaseArgs = append(result.BaseArgs, "--plugin-dir", managedPluginsDir)
	}
	return result, nil
}

// ==============================
// 私有隔离投影、白名单净化与缓存状态
// ==============================

const claudeHelpProbeTimeout = 6 * time.Second

var (
	claudeProbeCacheMu sync.RWMutex
	claudeProbeCache   = make(map[string]ClaudeIsolationProbe)

	// claudeSettingsWhitelistKeys 复用 config.ClaudeSettingsWhitelistKeys，仅允许投影安全键（含 availableModels，BUG 0160）。
	// hooks / enabledPlugins / extraKnownMarketplaces / mcpServers / statusLine / permissions 一律剥离。
	claudeSettingsWhitelistKeys = config.ClaudeSettingsWhitelistKeys
)

func buildClaudeInlineMCPConfigJSON(mcpSpec *contracts.MCPBridgeSpec) string {
	if mcpSpec == nil || strings.TrimSpace(mcpSpec.EndpointURL) == "" {
		return ""
	}
	serverName := strings.TrimSpace(mcpSpec.ServerName)
	if serverName == "" {
		serverName = contracts.DefaultMCPBridgeServerName
	}
	// 严格遵守 design/0048 §二.2.2：显式声明 "type": "http" 并通过 ${VERDOR_MCP_TOKEN} 占位符引用环境变量，严禁明文入参。
	payload := map[string]any{
		"mcpServers": map[string]any{
			serverName: map[string]any{
				"type": "http",
				"url":  strings.TrimSpace(mcpSpec.EndpointURL),
				"headers": map[string]string{
					"Authorization": "Bearer ${" + contracts.EnvMCPBridgeToken + "}",
				},
			},
		},
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return ""
	}
	return string(raw)
}

func buildSanitizedClaudeSettings(hostClaudeDir string) (map[string]any, bool, error) {
	out := make(map[string]any)
	if strings.TrimSpace(hostClaudeDir) == "" {
		return out, false, nil
	}
	hostSettingsPath := filepath.Join(hostClaudeDir, "settings.json")
	info, err := os.Lstat(hostSettingsPath)
	if err != nil {
		if os.IsNotExist(err) {
			return out, false, nil
		}
		return nil, false, err
	}
	// 遵守 incidents/0007：拒绝宿主配置文件为符号链接或目录，防止读取受限外部文件。
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return out, false, nil
	}
	raw, err := os.ReadFile(hostSettingsPath)
	if err != nil {
		return nil, false, err
	}
	if len(strings.TrimSpace(string(raw))) == 0 {
		return out, false, nil
	}
	var parsed map[string]any
	if err := json.Unmarshal(raw, &parsed); err != nil {
		slog.Warn("ignore malformed host claude settings.json during sanitization",
			"path", hostSettingsPath,
			"error", err,
		)
		return out, false, nil
	}
	hasAuth := false
	for _, key := range claudeSettingsWhitelistKeys {
		val, ok := parsed[key]
		if !ok || val == nil {
			continue
		}
		out[key] = val
		if key == "apiKeyHelper" {
			if s, ok := val.(string); ok && strings.TrimSpace(s) != "" {
				hasAuth = true
			}
		}
		if key == "env" {
			if envMap, ok := val.(map[string]any); ok {
				for _, envKey := range []string{"ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "CLAUDE_CODE_OAUTH_TOKEN"} {
					if v, exists := envMap[envKey]; exists {
						if s, ok := v.(string); ok && strings.TrimSpace(s) != "" {
							hasAuth = true
						}
					}
				}
			}
		}
	}
	return out, hasAuth, nil
}

func writeSanitizedJSONFileLocked(profileDir, targetPath string, payload map[string]any) error {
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
	data, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	if err := utility.ReplaceWithPrivateTemp(profileDir, ".settings-*.tmp", targetPath, data); err != nil {
		return err
	}
	return os.Chmod(targetPath, 0o600)
}

func hasClaudeEnvCredentials(sanitizedSettings map[string]any) bool {
	for _, envKey := range []string{"ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "CLAUDE_CODE_OAUTH_TOKEN"} {
		if strings.TrimSpace(os.Getenv(envKey)) != "" {
			return true
		}
		if sanitizedSettings != nil {
			if envMap, ok := sanitizedSettings["env"].(map[string]any); ok {
				if v, exists := envMap[envKey]; exists {
					if s, ok := v.(string); ok && strings.TrimSpace(s) != "" {
						return true
					}
				}
			}
		}
	}
	return false
}

func hasClaudeCredentialsFile(hostClaudeDir string) bool {
	if strings.TrimSpace(hostClaudeDir) == "" {
		return false
	}
	for _, name := range []string{".credentials.json", "credentials.json"} {
		credPath := filepath.Join(hostClaudeDir, name)
		info, err := os.Lstat(credPath)
		if err == nil && info.Mode()&os.ModeSymlink == 0 && info.Mode().IsRegular() && info.Size() > 2 {
			return true
		}
	}
	return false
}

func hasClaudeAccountEnvCredentials(acct *contracts.ResolvedHarnessAccount) bool {
	if acct == nil {
		return false
	}
	for _, envKey := range []string{"ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "CLAUDE_CODE_OAUTH_TOKEN"} {
		if strings.TrimSpace(acct.Env[envKey]) != "" {
			return true
		}
	}
	return false
}

// syncClaudeManagedPluginsLocked 维护 `<profileDir>/managed-plugins/<plugin-id>` 单层软链，
// 仅投影经 Verdor 信任且启用的完整 Claude Code 插件目录；无插件时安全清理目录。
func syncClaudeManagedPluginsLocked(profileDir, managedDir string, plugins []contracts.NativeExternalPlugin) (int, error) {
	if err := removeSubtreeInsideProfileNoFollow(profileDir, managedDir); err != nil {
		return 0, err
	}
	var claudePlugins []contracts.NativeExternalPlugin
	for _, p := range plugins {
		if p.Ecosystem != "claude_code" || strings.TrimSpace(p.PluginID) == "" || strings.TrimSpace(p.Dir) == "" {
			continue
		}
		if st, err := os.Lstat(p.Dir); err != nil || st.Mode()&os.ModeSymlink != 0 || !st.IsDir() {
			continue
		}
		claudePlugins = append(claudePlugins, p)
	}
	if len(claudePlugins) == 0 {
		return 0, nil
	}
	if err := ensureRealDirUnderRoot(profileDir, managedDir); err != nil {
		return 0, err
	}
	mounted := 0
	for _, p := range claudePlugins {
		safeID := filepath.Base(strings.TrimSpace(p.PluginID))
		if safeID == "" || safeID == "." || safeID == ".." || strings.ContainsAny(safeID, `/\`) {
			continue
		}
		dst := filepath.Join(managedDir, safeID)
		if err := verifyPathInsideProfileNoSymlinkParents(profileDir, dst); err != nil {
			return mounted, err
		}
		if err := ensureSingleLayerSymlink(p.Dir, dst); err != nil {
			return mounted, err
		}
		mounted++
	}
	return mounted, nil
}
