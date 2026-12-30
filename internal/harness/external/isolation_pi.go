package external

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 导出 Pi 隔离探针与配置构造结构
// ==============================

// PiIsolationProbe 记录对 `pi --help` 能力与隔离 CLI 标志探测的真实支持结果。
type PiIsolationProbe struct {
	SupportsAgentDir           bool  // 支持 `--agent-dir <dir>`
	SupportsNoExtensions       bool  // 支持 `--no-extensions`
	SupportsExtensionFlag      bool  // 支持 `--extension` / `-e`
	SupportsSkillFlags         bool  // 同时支持 `--no-skills` 与 `--skill`
	SupportsNoApprove          bool  // 支持 `--no-approve`
	SupportsOffline            bool  // 支持 `--offline`
	SupportsAppendSystemPrompt bool  // 支持 `--append-system-prompt`
	SupportsNoPromptTemplates  bool  // 支持 `--no-prompt-templates`
	SupportsNoThemes           bool  // 支持 `--no-themes`
	SupportsToolsFlag          bool  // 支持 `--tools`
	SupportsExcludeToolsFlag   bool  // 支持 `--exclude-tools`
	Probed                     bool  // 标识本次探测是否成功完成帮助文本解析
	Err                        error // 探测执行失败时的诊断错误（非 nil 时调用方应诚实降级）
}

// PiProfileOptions 控制 [IsolationProfileBuilder.BuildPiProfile] 的隔离目录构造与安全校验选项。
type PiProfileOptions struct {
	IsolationMode      string                            // 目标隔离模式（"verdor_managed" 默认或 "passthrough"）
	Probe              PiIsolationProbe                  // 已探测的 Pi CLI 标志支持情况
	RequireAuth        bool                              // 当为 true 且在托管模式下未检测到任何认证或环境变量密钥时返回引导错误
	AllowExtensionsRaw string                            // 来自 settings.json 或请求选项 `allow_extensions` 的白名单原始配置
	MCPBridge          *contracts.MCPBridgeSpec          // 会话级 verdor-mcp-bridge 连接规格（仅用于自动降级写入 mcp.json）
	UseFallbackMCPFile bool                              // 为 true 时在 pi-clean/mcp.json 原子写入仅含环境变量引用的 Streamable HTTP 配置
	Account            *contracts.ResolvedHarnessAccount // 可选已解析多账号上下文（非 default 时独占 <IsolatedDir>，严禁软链宿主 auth.json）
}

// PiIsolationProfile 描述一次 Pi 会话启动应使用的隔离配置目录、附加参数、白名单扩展与诊断信息。
type PiIsolationProfile struct {
	Mode                   string   // 归一化后的生效隔离模式
	ProfileDir             string   // `verdor_managed` 模式下构造的 pi-clean 目录路径（passthrough 时为空）
	ExtraArgs              []string // 需追加到 `pi --mode rpc` 的基础隔离参数（不含会话动态 --skill 与 --append-system-prompt）
	AllowedExtensions      []string // 通过安全校验并实际放行的白名单扩展绝对路径列表
	LinkedAuthEntries      []string // 成功软链至 pi-clean 的白名单认证/模型条目列表
	HasAuth                bool     // 是否在宿主 ~/.pi/agent 或环境变量中检测到可用凭据/模型配置
	AuthDiagnostic         string   // 未检测到认证凭据时的可读中文引导提示
	Warnings               []string // `allow_extensions` 非法或缺失条目的可读诊断告警（不中断主会话）
	SupportsSkillIsolation bool     // 结合探针结果后是否具备完整 Skill 隔离能力
	NeedsAgentDirEnv       bool     // 当 CLI 不支持 `--agent-dir` 且处于托管模式时需通过 PI_CODING_AGENT_DIR 环境变量兜底隔离
}

// PiProfileDir 返回 Pi 隔离配置目录 `<stateDir>/harness-profiles/pi-clean` 的路径。
func (b *IsolationProfileBuilder) PiProfileDir() string {
	if strings.TrimSpace(b.stateDir) == "" {
		return ""
	}
	return filepath.Join(b.stateDir, "harness-profiles", "pi-clean")
}

// PiBridgeDir 返回 Pi 内嵌桥接扩展释放目录 `<stateDir>/harness-profiles/pi-bridge` 的路径。
func (b *IsolationProfileBuilder) PiBridgeDir() string {
	if strings.TrimSpace(b.stateDir) == "" {
		return ""
	}
	return filepath.Join(b.stateDir, "harness-profiles", "pi-bridge")
}

// ProbePi 探测指定 `pi` 可执行文件对隔离与扩展参数的支持情况并缓存结果。
func (b *IsolationProfileBuilder) ProbePi(ctx context.Context, binPath string) PiIsolationProbe {
	return ProbePiIsolation(ctx, binPath)
}

// ProbePiIsolation 执行 `pi --no-extensions --offline --help`（失败时回退 `pi --help`）探测 Pi CLI 标志支持，
// 按二进制路径、文件大小与修改时间在进程内缓存结果，避免宿主重扩展导致探测超时。
func ProbePiIsolation(ctx context.Context, binPath string) PiIsolationProbe {
	trimmed := strings.TrimSpace(binPath)
	if trimmed == "" {
		return PiIsolationProbe{Err: fmt.Errorf("empty pi binary path")}
	}
	cacheKey := antigravityProbeCacheKey(trimmed)
	piProbeCacheMu.RLock()
	if cached, ok := piProbeCache[cacheKey]; ok {
		piProbeCacheMu.RUnlock()
		return cached
	}
	piProbeCacheMu.RUnlock()

	if ctx == nil {
		ctx = context.Background()
	}

	// 优先以 --no-extensions --offline 探测，绕过宿主重扩展（实测 ~0.37s vs 8s+）。
	out, err := runHelpProbeWithTimeout(ctx, defaultIsolationProbeTimeout, trimmed, "--no-extensions", "--offline", "--help")
	if err != nil || !strings.Contains(out, "--") {
		if ctx.Err() == nil {
			fallbackOut, fallbackErr := runHelpProbeWithTimeout(ctx, defaultPiFallbackHelpTimeout, trimmed, "--help")
			if fallbackErr == nil && strings.Contains(fallbackOut, "--") {
				out = fallbackOut
				err = nil
			} else if err == nil {
				err = fallbackErr
			}
		}
	}

	var res PiIsolationProbe
	if err != nil {
		res.Err = err
		slog.Warn("pi --help probe failed; degrading isolation capabilities to false",
			"binary", trimmed,
			"error", err,
		)
		return res
	}

	res.Probed = true
	res.SupportsAgentDir = hasCLIFlag(out, "--agent-dir")
	res.SupportsNoExtensions = hasCLIFlag(out, "--no-extensions")
	res.SupportsExtensionFlag = hasCLIFlag(out, "--extension") || hasCLIFlag(out, "-e")
	res.SupportsSkillFlags = hasCLIFlag(out, "--no-skills") && hasCLIFlag(out, "--skill")
	res.SupportsNoApprove = hasCLIFlag(out, "--no-approve")
	res.SupportsOffline = hasCLIFlag(out, "--offline")
	res.SupportsAppendSystemPrompt = hasCLIFlag(out, "--append-system-prompt")
	res.SupportsNoPromptTemplates = hasCLIFlag(out, "--no-prompt-templates")
	res.SupportsNoThemes = hasCLIFlag(out, "--no-themes")
	res.SupportsToolsFlag = hasCLIFlag(out, "--tools")
	res.SupportsExcludeToolsFlag = hasCLIFlag(out, "--exclude-tools")

	piProbeCacheMu.Lock()
	piProbeCache[cacheKey] = res
	piProbeCacheMu.Unlock()
	return res
}

// BuildPiProfile 按隔离模式构造 Pi 的 `pi-clean` 隔离配置目录、白名单认证软链与安全扩展放行参数。
//
//   - `passthrough` 模式：绝不修改或创建任何 `pi-clean` 目录，不传递隔离参数，完整透传宿主 `~/.pi/agent`。
//   - `verdor_managed` 模式（默认）：在 `<stateDir>/harness-profiles/pi-clean` 下仅单层软链
//     `auth.json`、`models.json` 与 `models-store.json`，彻底屏蔽宿主 `extensions/`、`skills/`、`prompts/`、`themes/`、`settings.json` 等。
func (b *IsolationProfileBuilder) BuildPiProfile(opts PiProfileOptions) (*PiIsolationProfile, error) {
	mode := contracts.NormalizeHarnessIsolationMode(opts.IsolationMode)
	result := &PiIsolationProfile{
		Mode: mode,
	}

	isManagedNonDefault := opts.Account != nil &&
		contracts.NormalizeAccountID(opts.Account.AccountID) != contracts.DefaultHarnessAccountID &&
		strings.TrimSpace(opts.Account.IsolatedDir) != ""

	if mode == contracts.HarnessIsolationModePassthrough && !isManagedNonDefault {
		result.HasAuth = true
		return result, nil
	}

	result.SupportsSkillIsolation = opts.Probe.SupportsNoExtensions &&
		opts.Probe.SupportsSkillFlags &&
		(opts.Probe.SupportsAgentDir || opts.Probe.Probed)

	var (
		profileDir string
		rootDir    = b.stateDir
	)
	if isManagedNonDefault {
		profileDir = strings.TrimSpace(opts.Account.IsolatedDir)
		rootDir = filepath.Dir(profileDir)
	} else {
		profileDir = b.PiProfileDir()
	}
	if profileDir == "" {
		return nil, fmt.Errorf("%w: unable to resolve state directory for pi-clean isolation profile", contracts.ErrPreconditionFailed)
	}
	result.ProfileDir = profileDir

	hostPiAgentDir := ""
	if strings.TrimSpace(b.homeDir) != "" {
		hostPiAgentDir = filepath.Join(b.homeDir, ".pi", "agent")
	}

	// 按规范化 profileDir 持互斥锁串行化软链同步、清理与 mcp.json 原子写入，防止并发会话触发 EEXIST。
	profileMu := lockAntigravityProfileDir(profileDir)
	profileMu.Lock()
	defer profileMu.Unlock()

	if err := ensureRealDirUnderRoot(rootDir, profileDir); err != nil {
		return nil, fmt.Errorf("create pi isolation profile dir %q: %w", profileDir, err)
	}

	// 严禁任何宿主非白名单目录或可写配置文件残留于 pi-clean（单层 os.Lstat 删除，绝不追随软链）。
	for _, forbidden := range piForbiddenSubEntries {
		if err := removeSubtreeInsideProfileNoFollow(profileDir, filepath.Join(profileDir, forbidden)); err != nil {
			return nil, fmt.Errorf("clean forbidden pi-clean entry %q: %w", forbidden, err)
		}
	}

	if isManagedNonDefault {
		// 非默认托管账号严禁软链宿主机 ~/.pi/agent/auth.json，仅识别本账号目录内已有凭据与账号 Env。
		result.HasAuth = hasPiLocalAuthInDir(profileDir) || (opts.Account != nil && len(opts.Account.Env) > 0)
	} else {
		if err := pruneStaleSymlinksInDir(profileDir, piWhitelistSet); err != nil {
			return nil, fmt.Errorf("prune stale symlinks in %q: %w", profileDir, err)
		}
		linked, fileHasAuth, err := syncPiAuthSymlinks(b.homeDir, hostPiAgentDir, profileDir)
		if err != nil {
			return nil, err
		}
		result.LinkedAuthEntries = linked
		result.HasAuth = fileHasAuth || hasPiAuthEnvVar()
	}

	if opts.UseFallbackMCPFile {
		if err := writePiFallbackMCPConfigLocked(profileDir, opts.MCPBridge); err != nil {
			return nil, err
		}
	} else {
		if err := removeSubtreeInsideProfileNoFollow(profileDir, filepath.Join(profileDir, "mcp.json")); err != nil {
			return nil, fmt.Errorf("remove pi-clean mcp.json: %w", err)
		}
	}

	if !result.HasAuth {
		diag := fmt.Sprintf("Pi Coding Agent 尚未配置登录凭据或自定义模型（未在 %s 检测到有效的 auth.json / models.json，也未设置模型环境变量密钥），请先运行 `pi auth login` 完成授权，或在设置中配置模型密钥 / 切换透传模式", hostPiAgentDir)
		result.AuthDiagnostic = diag
		if opts.RequireAuth {
			return nil, fmt.Errorf("%w: pi auth required: %s", contracts.ErrPreconditionFailed, diag)
		}
		slog.Warn("pi isolation profile has no linked host auth or env credentials",
			"host_pi_agent_dir", hostPiAgentDir,
			"profile_dir", profileDir,
		)
	}

	allowedExts, extWarnings := resolvePiAllowExtensions(b.homeDir, hostPiAgentDir, opts.AllowExtensionsRaw)
	result.AllowedExtensions = allowedExts
	result.Warnings = append(result.Warnings, extWarnings...)

	// 组装确定性 CLI 隔离参数（仅拼装 Probe 已确认支持的标志）。
	if opts.Probe.SupportsAgentDir {
		result.ExtraArgs = append(result.ExtraArgs, "--agent-dir", profileDir)
	} else {
		result.NeedsAgentDirEnv = true
	}
	if opts.Probe.SupportsNoExtensions {
		result.ExtraArgs = append(result.ExtraArgs, "--no-extensions")
	}
	if opts.Probe.SupportsExtensionFlag {
		result.ExtraArgs = append(result.ExtraArgs, "-e", "builtin:mcp")
		for _, extPath := range allowedExts {
			result.ExtraArgs = append(result.ExtraArgs, "-e", extPath)
		}
	}
	if opts.Probe.SupportsSkillFlags {
		result.ExtraArgs = append(result.ExtraArgs, "--no-skills")
	}
	if opts.Probe.SupportsNoPromptTemplates {
		result.ExtraArgs = append(result.ExtraArgs, "--no-prompt-templates")
	}
	if opts.Probe.SupportsNoThemes {
		result.ExtraArgs = append(result.ExtraArgs, "--no-themes")
	}
	if opts.Probe.SupportsNoApprove {
		result.ExtraArgs = append(result.ExtraArgs, "--no-approve")
	}
	if opts.Probe.SupportsOffline {
		result.ExtraArgs = append(result.ExtraArgs, "--offline")
	}

	return result, nil
}

// WritePiFallbackMCPConfig 在 `pi-clean/mcp.json` 中原子写入指向 `verdor-mcp-bridge` 的 Streamable HTTP 配置。
//
// 鉴权请求头严格使用 `"Bearer ${VERDOR_MCP_BRIDGE_TOKEN}"` 环境变量占位符，绝不将明文 Token 写入磁盘；
// 当 `mcpSpec` 为 nil 或端点为空时安全移除已有普通文件（拒绝追随符号链接）。
func WritePiFallbackMCPConfig(profileDir string, mcpSpec *contracts.MCPBridgeSpec) error {
	trimmedDir := strings.TrimSpace(profileDir)
	if trimmedDir == "" {
		return fmt.Errorf("%w: pi profile dir is required", contracts.ErrInvalidArgument)
	}
	profileMu := lockAntigravityProfileDir(trimmedDir)
	profileMu.Lock()
	defer profileMu.Unlock()

	if err := ensureRealDir(trimmedDir); err != nil {
		return fmt.Errorf("prepare pi profile dir %q: %w", trimmedDir, err)
	}
	return writePiFallbackMCPConfigLocked(trimmedDir, mcpSpec)
}

// ==============================
// 私有 Pi 隔离白名单、安全路径校验与兜底配置辅助
// ==============================

const defaultPiFallbackHelpTimeout = 12 * time.Second

var (
	// 依据 design/0031 严格锁定的 Pi 托管隔离白名单条目，仅投影认证与模型目录。
	piWhitelistEntries = []string{
		"auth.json",
		"models.json",
		"models-store.json",
	}
	piAuthIndicatorEntries = map[string]struct{}{
		"auth.json":   {},
		"models.json": {},
	}
	piWhitelistSet = toStringSet(piWhitelistEntries)

	// 严禁在 pi-clean 中存在或映射的宿主可写配置与发现目录。
	piForbiddenSubEntries = []string{
		"extensions",
		"skills",
		"prompts",
		"themes",
		"mcp-auth.json",
		"settings.json",
		"APPEND_SYSTEM.md",
		"AGENTS.md",
		"agents",
		"sessions",
	}

	piAuthEnvVars = []string{
		"ANTHROPIC_API_KEY",
		"OPENAI_API_KEY",
		"GEMINI_API_KEY",
		"GOOGLE_API_KEY",
		"OPENROUTER_API_KEY",
		"DEEPSEEK_API_KEY",
		"MISTRAL_API_KEY",
		"GROQ_API_KEY",
		"XAI_API_KEY",
		"XLF_API_KEY",
		"AZURE_OPENAI_API_KEY",
		"MINIMAX_API_KEY",
		"ZHIPU_API_KEY",
		"MOONSHOT_API_KEY",
	}

	piProbeCacheMu sync.RWMutex
	piProbeCache   = make(map[string]PiIsolationProbe)
)

func runHelpProbeWithTimeout(ctx context.Context, timeout time.Duration, binPath string, args ...string) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if timeout <= 0 {
		timeout = defaultIsolationProbeTimeout
	}
	probeCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return runHelpProbe(probeCtx, binPath, args...)
}

func hasCLIFlag(helpOut, flag string) bool {
	if helpOut == "" || flag == "" {
		return false
	}
	start := 0
	for start < len(helpOut) {
		idx := strings.Index(helpOut[start:], flag)
		if idx < 0 {
			return false
		}
		absIdx := start + idx
		leftOK := absIdx == 0 || isFlagLeftBoundary(helpOut[absIdx-1])
		endIdx := absIdx + len(flag)
		rightOK := endIdx == len(helpOut) || isFlagRightBoundary(helpOut[endIdx])
		if leftOK && rightOK {
			return true
		}
		start = absIdx + len(flag)
	}
	return false
}

func isFlagLeftBoundary(b byte) bool {
	return b == ' ' || b == '\t' || b == '\n' || b == '\r' || b == ',' || b == '[' || b == '('
}

func isFlagRightBoundary(b byte) bool {
	return b == ' ' || b == '\t' || b == '\n' || b == '\r' || b == ',' || b == '=' || b == ']' || b == ')'
}

func syncPiAuthSymlinks(hostHomeDir, hostPiAgentDir, profileDir string) (linked []string, hasAuth bool, err error) {
	if strings.TrimSpace(hostPiAgentDir) == "" {
		return nil, false, nil
	}
	if st, statErr := os.Stat(hostPiAgentDir); statErr != nil || !st.IsDir() {
		_ = removeWhitelistedSymlinks(profileDir, "", piWhitelistEntries)
		return nil, false, nil
	}

	for _, name := range piWhitelistEntries {
		src := filepath.Join(hostPiAgentDir, name)
		dst := filepath.Join(profileDir, name)
		srcExists, srcIsDir, serr := isHostAuthSourceDir(src)
		if serr != nil {
			return nil, false, serr
		}
		if !srcExists {
			if rmErr := removeSymlinkIfPresent(dst); rmErr != nil {
				return nil, false, rmErr
			}
			continue
		}
		var linkErr error
		if !srcIsDir {
			// 仅 auth.json 允许回写宿主机；用户手写的 models.json / models-store.json 严禁反向覆盖宿主机（BUG 0181）。
			linkErr = ensureAuthFileSymlinkWithSelfHeal(authSymlinkHealOptions{
				profileDir:        profileDir,
				hostRootDir:       hostHomeDir,
				src:               src,
				dst:               dst,
				allowHostSyncBack: name == "auth.json",
			})
		} else {
			linkErr = ensureSingleLayerSymlink(src, dst)
		}
		if linkErr != nil {
			return nil, false, linkErr
		}
		linked = append(linked, name)
		if _, isIndicator := piAuthIndicatorEntries[name]; isIndicator && piFileHasEffectiveContent(src) {
			hasAuth = true
		}
	}
	return linked, hasAuth, nil
}

func piFileHasEffectiveContent(path string) bool {
	st, err := os.Stat(path)
	if err != nil || st.IsDir() || st.Size() == 0 {
		return false
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return false
	}
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("{}")) || bytes.Equal(trimmed, []byte("[]")) || bytes.Equal(trimmed, []byte("null")) {
		return false
	}
	var obj map[string]json.RawMessage
	if json.Unmarshal(trimmed, &obj) == nil {
		if len(obj) == 0 {
			return false
		}
		// 若 models.json 仅包含空的 {"providers":{}} 也视为尚未配置可用模型。
		if len(obj) == 1 {
			if provRaw, ok := obj["providers"]; ok {
				var provMap map[string]any
				if json.Unmarshal(provRaw, &provMap) == nil && len(provMap) == 0 {
					return false
				}
			}
		}
	}
	return true
}

func hasPiAuthEnvVar() bool {
	for _, name := range piAuthEnvVars {
		if strings.TrimSpace(os.Getenv(name)) != "" {
			return true
		}
	}
	return false
}

func parseAllowExtensionsList(raw string) []string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil
	}
	if strings.HasPrefix(trimmed, "[") {
		var list []string
		if err := json.Unmarshal([]byte(trimmed), &list); err == nil {
			out := make([]string, 0, len(list))
			for _, item := range list {
				if s := strings.TrimSpace(item); s != "" {
					out = append(out, s)
				}
			}
			return out
		}
	}
	fields := strings.FieldsFunc(trimmed, func(r rune) bool {
		return r == ',' || r == '\n' || r == '\r'
	})
	out := make([]string, 0, len(fields))
	for _, item := range fields {
		if s := strings.TrimSpace(item); s != "" {
			out = append(out, s)
		}
	}
	return out
}

func resolvePiAllowExtensions(homeDir, hostPiAgentDir, raw string) (resolved []string, warnings []string) {
	items := parseAllowExtensionsList(raw)
	if len(items) == 0 {
		return nil, nil
	}

	extBaseDir := ""
	if strings.TrimSpace(hostPiAgentDir) != "" {
		extBaseDir = filepath.Clean(filepath.Join(hostPiAgentDir, "extensions"))
	}
	seen := make(map[string]struct{}, len(items))

	loc := i18n.LocaleZhCN
	for _, entry := range items {
		if strings.ContainsRune(entry, '\x00') || utility.HasParentSegment(entry) {
			warnings = append(warnings, i18n.T(loc, "harness.pi_ext_skip_traversal", map[string]string{"path": entry}))
			continue
		}

		candidate := entry
		isRelativeToExtBase := false
		if candidate == "~" || strings.HasPrefix(candidate, "~/") || strings.HasPrefix(candidate, "~\\") {
			if strings.TrimSpace(homeDir) == "" {
				warnings = append(warnings, i18n.T(loc, "harness.pi_ext_skip_no_home", map[string]string{"path": entry}))
				continue
			}
			if candidate == "~" {
				warnings = append(warnings, i18n.T(loc, "harness.pi_ext_skip_home_self", map[string]string{"path": entry}))
				continue
			}
			candidate = filepath.Join(homeDir, candidate[2:])
		} else if strings.HasPrefix(candidate, "~") {
			warnings = append(warnings, i18n.T(loc, "harness.pi_ext_skip_tilde_user", map[string]string{"path": entry}))
			continue
		} else if !filepath.IsAbs(candidate) {
			if extBaseDir == "" {
				warnings = append(warnings, i18n.T(loc, "harness.pi_ext_skip_no_host_dir", map[string]string{"path": entry}))
				continue
			}
			joined := filepath.Clean(filepath.Join(extBaseDir, candidate))
			rel, relErr := filepath.Rel(extBaseDir, joined)
			if relErr != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
				warnings = append(warnings, i18n.T(loc, "harness.pi_ext_skip_out_of_bounds", map[string]string{"path": entry}))
				continue
			}
			candidate = joined
			isRelativeToExtBase = true
		}

		absPath, absErr := filepath.Abs(filepath.Clean(candidate))
		if absErr != nil {
			warnings = append(warnings, i18n.T(loc, "harness.pi_ext_skip_invalid", map[string]string{"path": entry, "error": absErr.Error()}))
			continue
		}
		if cleanHome := filepath.Clean(strings.TrimSpace(homeDir)); cleanHome != "" && absPath == cleanHome {
			warnings = append(warnings, i18n.T(loc, "harness.pi_ext_skip_home_self", map[string]string{"path": entry}))
			continue
		}
		st, err := os.Stat(absPath)
		if err != nil {
			warnings = append(warnings, i18n.T(loc, "harness.pi_ext_skip_unreadable", map[string]string{"path": entry, "error": err.Error()}))
			continue
		}
		if !st.Mode().IsRegular() && !st.IsDir() {
			warnings = append(warnings, i18n.T(loc, "harness.pi_ext_skip_not_regular", map[string]string{"path": entry}))
			continue
		}
		if isRelativeToExtBase {
			realBase, baseErr := filepath.EvalSymlinks(extBaseDir)
			realTarget, targetErr := filepath.EvalSymlinks(absPath)
			if baseErr != nil || targetErr != nil {
				errText := ""
				if baseErr != nil {
					errText = baseErr.Error()
				} else {
					errText = targetErr.Error()
				}
				warnings = append(warnings, i18n.T(loc, "harness.pi_ext_skip_symlink_err", map[string]string{"path": entry, "error": errText}))
				continue
			}
			rel, relErr := filepath.Rel(realBase, realTarget)
			if relErr != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
				warnings = append(warnings, i18n.T(loc, "harness.pi_ext_skip_symlink_escape", map[string]string{"path": entry}))
				continue
			}
		}
		if _, dup := seen[absPath]; dup {
			continue
		}
		seen[absPath] = struct{}{}
		resolved = append(resolved, absPath)
	}

	return resolved, warnings
}

func writePiFallbackMCPConfigLocked(profileDir string, mcpSpec *contracts.MCPBridgeSpec) error {
	dst := filepath.Join(profileDir, "mcp.json")
	if mcpSpec == nil || strings.TrimSpace(mcpSpec.EndpointURL) == "" {
		return removeSubtreeInsideProfileNoFollow(profileDir, dst)
	}
	if err := verifyPathInsideProfileNoSymlinkParents(profileDir, dst); err != nil {
		return err
	}

	serverName := strings.TrimSpace(mcpSpec.ServerName)
	if serverName == "" {
		serverName = contracts.DefaultMCPBridgeServerName
	}

	type fallbackMCPServer struct {
		URL         string            `json:"url"`
		Headers     map[string]string `json:"headers,omitempty"`
		Exposure    string            `json:"exposure,omitempty"`
		Description string            `json:"description,omitempty"`
	}
	payload := struct {
		MCPServers map[string]fallbackMCPServer `json:"mcpServers"`
	}{
		MCPServers: map[string]fallbackMCPServer{
			serverName: {
				URL: strings.TrimSpace(mcpSpec.EndpointURL),
				Headers: map[string]string{
					// 严禁把一次性 Bearer Token 明文落盘，Pi builtin:mcp 原生支持环境变量展开。
					"Authorization": fmt.Sprintf("Bearer ${%s}", contracts.EnvMCPBridgeToken),
				},
				Exposure:    "direct",
				Description: "Verdor managed workspace skills, plugin tools, tags, and sub-session orchestration",
			},
		},
	}

	raw, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal pi-clean mcp.json: %w", err)
	}
	raw = append(raw, '\n')

	if _, isLink, lerr := inspectIsolationLink(dst); lerr == nil && isLink {
		if rmErr := removePathWithRetry(dst); rmErr != nil {
			return fmt.Errorf("remove symlink at %q: %w", dst, rmErr)
		}
	}

	tmpFile, err := os.CreateTemp(profileDir, ".mcp.json.tmp-*")
	if err != nil {
		return fmt.Errorf("create temp pi mcp.json in %q: %w", profileDir, err)
	}
	tmpPath := tmpFile.Name()
	cleanupTmp := func() {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
	}

	if err := tmpFile.Chmod(0o600); err != nil {
		cleanupTmp()
		return fmt.Errorf("chmod temp pi mcp.json %q: %w", tmpPath, err)
	}
	if _, err := tmpFile.Write(raw); err != nil {
		cleanupTmp()
		return fmt.Errorf("write temp pi mcp.json %q: %w", tmpPath, err)
	}
	if err := tmpFile.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("close temp pi mcp.json %q: %w", tmpPath, err)
	}
	if err := os.Rename(tmpPath, dst); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("atomic rename pi mcp.json to %q: %w", dst, err)
	}
	return nil
}

func shouldRequirePiAuth(binPath string, cfg *contracts.HarnessConfigEntry, opts map[string]string) bool {
	if raw := utility.FirstNonBlank(optionValue(opts, "require_auth"), configOption(cfg, "require_auth")); raw != "" {
		return isTruthyOption(raw)
	}
	if isTruthyOption(utility.FirstNonBlank(optionValue(opts, "skip_auth_check"), configOption(cfg, "skip_auth_check"))) {
		return false
	}
	return isLikelyRealPiBinary(binPath)
}

func isLikelyRealPiBinary(binPath string) bool {
	cleaned := filepath.Clean(strings.TrimSpace(binPath))
	if cleaned == "" {
		return false
	}
	base := strings.ToLower(filepath.Base(cleaned))
	if base != "pi" && base != "pi.exe" {
		return false
	}
	tmpDir := filepath.Clean(os.TempDir())
	if tmpDir != "" && (strings.HasPrefix(cleaned, tmpDir+string(filepath.Separator)) || strings.Contains(cleaned, string(filepath.Separator)+"T"+string(filepath.Separator))) {
		return false
	}
	return true
}

func hasPiLocalAuthInDir(agentDir string) bool {
	if strings.TrimSpace(agentDir) == "" {
		return false
	}
	for _, name := range []string{"auth.json", "models.json", "models-store.json"} {
		p := filepath.Join(agentDir, name)
		info, isLink, err := inspectIsolationLink(p)
		if err == nil && !isLink && info.Mode().IsRegular() && info.Size() > 0 {
			return true
		}
	}
	return false
}
