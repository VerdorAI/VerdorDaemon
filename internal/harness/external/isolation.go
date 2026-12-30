package external

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 导出外部 Harness 隔离构造器与探测结果
// ==============================

// AntigravityIsolationProbe 记录对 `agy` CLI 能力标志探测的结果。
type AntigravityIsolationProbe struct {
	SupportsACPSkillIsolation          bool  // `agy acp --help` 同时支持 --include-default-customizations 与 --gemini-dir
	SupportsStreamDisableSlashCommands bool  // `agy --help` 支持 --disable-slash-commands
	SupportsStreamGeminiDir            bool  // `agy --help` 支持 --gemini-dir
	Probed                             bool  // 标识本次探测是否成功执行过帮助输出检查
	Err                                error // 探测执行失败时的诊断错误（非 nil 时降级为不支持）
}

// AntigravityProfileOptions 控制 [IsolationProfileBuilder.BuildAntigravityProfile] 的构建行为。
type AntigravityProfileOptions struct {
	IsolationMode string                            // 目标隔离模式（"verdor_managed" 默认或 "passthrough"）
	Protocol      string                            // 目标协议（"acp" 或 "stream-json"）
	Probe         AntigravityIsolationProbe         // 已探测的 CLI 标志支持情况
	RequireAuth   bool                              // 当为 true 且未在宿主 ~/.gemini 发现白名单认证条目时返回清晰引导错误
	Account       *contracts.ResolvedHarnessAccount // 可选已解析多账号上下文（非 default 时使用独立 <IsolatedDir>/.gemini，严禁软链宿主 ~/.gemini）
}

// AntigravityIsolationProfile 描述一次 Antigravity 会话启动应采用的隔离目录与附加 CLI 参数。
type AntigravityIsolationProfile struct {
	Mode                   string   // 归一化后的生效隔离模式
	ProfileDir             string   // `verdor_managed` 模式下构造的 agy-clean 目录路径（passthrough 时为空）
	ExtraACPArgs           []string // 需追加到 `agy acp` 的隔离参数（如 --include-default-customizations=false --gemini-dir <dir>）
	ExtraStreamArgs        []string // 需追加到 `agy` stream-json 的隔离参数（如 --disable-slash-commands）
	LinkedAuthEntries      []string // 成功软链至 agy-clean 的相对认证白名单条目列表
	HasAuth                bool     // 是否在宿主 ~/.gemini 发现并链接了至少一项合法认证条目
	AuthDiagnostic         string   // 认证缺失时的可读诊断提示
	SupportsSkillIsolation bool     // 结合探针结果后本次配置是否具备完整 Skill 隔离能力
}

// IsolationProfileBuilder 负责为外部 Harness（如 Antigravity `agy`）在宿主机状态目录下构造
// 「仅软链合法登录认证、彻底屏蔽宿主全局 Skill/MCP」的隔离配置目录。
//
// 构造器允许显式注入 homeDir 与 stateDir，便于在隔离 `$HOME` 测试中零污染验证；
// 所有清理操作严格使用单层 `os.Lstat` + `os.Remove`，绝不修改或删除用户原 `~/.gemini/` 中的任何文件。
type IsolationProfileBuilder struct {
	homeDir  string // 宿主机用户主目录绝对路径（为空时回退至 os.UserHomeDir）
	stateDir string // 守护进程宿主机状态目录（通常为 ~/.verdor/daemon/hosts/<hosthash>/state）
}

// NewIsolationProfileBuilder 创建外部 Harness 隔离目录构造器。
// 当 homeDir 为空时回退至当前进程的用户主目录；当 stateDir 为空时回退至 `<homeDir>/.verdor/daemon/state`。
func NewIsolationProfileBuilder(homeDir, stateDir string) *IsolationProfileBuilder {
	resolvedHome := strings.TrimSpace(homeDir)
	if resolvedHome == "" {
		if h, err := os.UserHomeDir(); err == nil {
			resolvedHome = h
		}
	}
	resolvedState := strings.TrimSpace(stateDir)
	if resolvedState == "" {
		if vh := strings.TrimSpace(os.Getenv("VERDOR_HOME")); vh != "" && filepath.IsAbs(vh) {
			resolvedState = filepath.Join(filepath.Clean(vh), "daemon", "state")
		} else if resolvedHome != "" {
			resolvedState = filepath.Join(resolvedHome, ".verdor", "daemon", "state")
		}
	}
	return &IsolationProfileBuilder{
		homeDir:  resolvedHome,
		stateDir: resolvedState,
	}
}

// NewIsolationProfileBuilderFromConfig 基于 [contracts.ConfigManager] 的路径布局构造隔离目录构建器。
// 优先采用 `~/.verdor/daemon/hosts/<hosthash>/state`；缺失 `StateDir` 时回退至 `<DaemonDir>/state`。
func NewIsolationProfileBuilderFromConfig(cfgMgr contracts.ConfigManager) *IsolationProfileBuilder {
	var homeDir, stateDir string
	if cfgMgr != nil {
		paths := cfgMgr.Paths()
		homeDir = strings.TrimSpace(paths.HomeDir)
		stateDir = strings.TrimSpace(paths.StateDir)
		if stateDir == "" && strings.TrimSpace(paths.DaemonDir) != "" {
			stateDir = filepath.Join(strings.TrimSpace(paths.DaemonDir), "state")
		}
	}
	return NewIsolationProfileBuilder(homeDir, stateDir)
}

// HomeDir 返回构造器解析后的宿主机用户主目录路径。
func (b *IsolationProfileBuilder) HomeDir() string {
	return b.homeDir
}

// StateDir 返回构造器解析后的宿主机状态目录路径。
func (b *IsolationProfileBuilder) StateDir() string {
	return b.stateDir
}

// AntigravityProfileDir 返回 Antigravity 隔离配置目录 `<stateDir>/harness-profiles/agy-clean` 的路径。
func (b *IsolationProfileBuilder) AntigravityProfileDir() string {
	if strings.TrimSpace(b.stateDir) == "" {
		return ""
	}
	return filepath.Join(b.stateDir, "harness-profiles", "agy-clean")
}

// ProbeAntigravity 探测指定 `agy` 可执行文件对隔离 CLI 参数的真实支持情况并缓存结果。
// 若执行 `--help` 失败或未发现所需标志，诚实返回 `SupportsACPSkillIsolation: false` 并记录告警日志，绝不伪造能力。
func (b *IsolationProfileBuilder) ProbeAntigravity(ctx context.Context, binPath string) AntigravityIsolationProbe {
	return ProbeAntigravityIsolation(ctx, binPath)
}

// BuildAntigravityProfile 按隔离模式构造 Antigravity（`agy`）的隔离目录与启动参数。
//
//   - `passthrough` 模式：不创建或修改任何隔离目录，不附加隔离 CLI 参数，完全透传宿主原有配置。
//   - `verdor_managed` 模式（默认）：在 `<stateDir>/harness-profiles/agy-clean` 下建立干净的空 `config/` 目录，
//     绝不软链宿主 `~/.gemini/config/` 与 `~/.gemini/antigravity-cli/mcp/`，仅选择性软链白名单认证与运行时条目。
func (b *IsolationProfileBuilder) BuildAntigravityProfile(opts AntigravityProfileOptions) (*AntigravityIsolationProfile, error) {
	mode := contracts.NormalizeHarnessIsolationMode(opts.IsolationMode)
	protocol := strings.ToLower(strings.TrimSpace(opts.Protocol))
	if protocol == "" {
		protocol = antigravityProtocolACP
	}

	result := &AntigravityIsolationProfile{
		Mode: mode,
	}
	if protocol == antigravityProtocolStreamJSON {
		result.SupportsSkillIsolation = opts.Probe.SupportsStreamDisableSlashCommands && opts.Probe.SupportsStreamGeminiDir
	} else {
		result.SupportsSkillIsolation = opts.Probe.SupportsACPSkillIsolation
	}

	isManagedNonDefault := opts.Account != nil &&
		contracts.NormalizeAccountID(opts.Account.AccountID) != contracts.DefaultHarnessAccountID &&
		strings.TrimSpace(opts.Account.IsolatedDir) != ""

	if mode == contracts.HarnessIsolationModePassthrough && !isManagedNonDefault {
		return result, nil
	}

	var profileDir string
	if isManagedNonDefault {
		profileDir = filepath.Join(strings.TrimSpace(opts.Account.IsolatedDir), ".gemini")
	} else {
		profileDir = b.AntigravityProfileDir()
	}
	if profileDir == "" {
		return nil, fmt.Errorf("%w: unable to resolve state directory for agy-clean isolation profile", contracts.ErrPreconditionFailed)
	}
	result.ProfileDir = profileDir

	// 按规范化 profileDir 串行化共享隔离目录构建，防止并发会话同时清理与重建软链触发 EEXIST。
	profileMu := lockAntigravityProfileDir(profileDir)
	profileMu.Lock()
	defer profileMu.Unlock()

	// 确保隔离根目录、干净的空 config/ 目录以及承载选择性软链的子目录均为真实目录。
	if err := ensureRealDir(profileDir); err != nil {
		return nil, fmt.Errorf("create agy isolation profile dir %q: %w", profileDir, err)
	}
	cleanConfigDir := filepath.Join(profileDir, "config")
	if err := ensureCleanAntigravityConfigDir(profileDir, cleanConfigDir); err != nil {
		return nil, fmt.Errorf("prepare clean config dir %q: %w", cleanConfigDir, err)
	}

	cliDir := filepath.Join(profileDir, "antigravity-cli")
	if err := ensureRealDir(cliDir); err != nil {
		return nil, fmt.Errorf("prepare agy antigravity-cli dir %q: %w", cliDir, err)
	}
	// 严禁将宿主 antigravity-cli/mcp/ 映射进隔离环境；清除任何软链/重解析点与非法宿主 MCP 条目，
	// 同时保护活跃 agy 进程为 verdor-core 网关实时落盘的纯 JSON LAZY 工具缓存（BUG 0205）。
	if err := sanitizeAntigravityMCPDir(profileDir, filepath.Join(cliDir, "mcp")); err != nil {
		return nil, fmt.Errorf("remove disallowed mcp entry: %w", err)
	}

	agDir := filepath.Join(profileDir, "antigravity")
	if err := ensureRealDir(agDir); err != nil {
		return nil, fmt.Errorf("prepare agy antigravity dir %q: %w", agDir, err)
	}

	var hostGeminiDir string
	if isManagedNonDefault {
		// 非默认托管账号严格独占自己的 .gemini 凭据目录，严禁软链宿主机 ~/.gemini/ 防止跨账号污染；
		// 运行期配合 AGY_CLI_FORCE_FILE_TOKEN_STORAGE=1 读写隔离目录内的文件令牌，不触碰系统钥匙串。
		result.HasAuth = hasAntigravityAuthInDir(profileDir) || hasAntigravityAccountEnvCreds(opts.Account)
	} else {
		// 单层清理残留的坏软链或非白名单软链，绝不触碰或删除任何源目标文件。
		if err := pruneStaleSymlinksInDir(profileDir, agyTopLevelWhitelistSet); err != nil {
			return nil, fmt.Errorf("prune stale top-level symlinks in %q: %w", profileDir, err)
		}
		if err := pruneStaleSymlinksInDir(cliDir, agyCLIWhitelistSet); err != nil {
			return nil, fmt.Errorf("prune stale antigravity-cli symlinks in %q: %w", cliDir, err)
		}
		if err := pruneStaleSymlinksInDir(agDir, agyStateWhitelistSet); err != nil {
			return nil, fmt.Errorf("prune stale antigravity symlinks in %q: %w", agDir, err)
		}

		if strings.TrimSpace(b.homeDir) != "" {
			hostGeminiDir = filepath.Join(b.homeDir, ".gemini")
		}

		linked, hasAuth, err := syncAntigravityAuthSymlinks(b.homeDir, hostGeminiDir, profileDir)
		if err != nil {
			return nil, err
		}
		result.LinkedAuthEntries = linked
		result.HasAuth = hasAuth
	}

	// 在受管隔离根目录写入最小非软链 settings.json，显式关闭外部 CLI 可能自带的后台 Shadow Git 检查点（design/0043），
	// 避免与宿主统一文件检查点产生双倍磁盘 I/O（绝不触碰宿主 ~/.gemini/settings.json）。
	managedSettingsPath := filepath.Join(profileDir, "settings.json")
	if info, isLink, lErr := inspectIsolationLink(managedSettingsPath); os.IsNotExist(lErr) || (lErr == nil && !isLink && info.Mode().IsRegular()) {
		_ = os.WriteFile(managedSettingsPath, []byte("{\"checkpointing\":{\"enabled\":false}}\n"), 0o600)
	}

	if !result.HasAuth {
		var diag string
		if isManagedNonDefault {
			acctLabel := strings.TrimSpace(opts.Account.Label)
			if acctLabel == "" {
				acctLabel = opts.Account.AccountID
			}
			diag = fmt.Sprintf("Antigravity 账号「%s」尚未登录，请在设置 → 智能体引擎中完成该账号授权", acctLabel)
		} else {
			diag = fmt.Sprintf("Antigravity 尚未登录（未在 %s 检测到认证凭据），请先运行 `agy login` 完成授权，或在设置中切换为 passthrough 模式", hostGeminiDir)
		}
		result.AuthDiagnostic = diag
		if opts.RequireAuth {
			return nil, fmt.Errorf("%w: antigravity auth required: %s", contracts.ErrPreconditionFailed, diag)
		}
		slog.Warn("antigravity isolation profile has no linked auth credentials",
			"host_gemini_dir", hostGeminiDir,
			"profile_dir", profileDir,
			"managed_account", isManagedNonDefault,
		)
	}

	if protocol == antigravityProtocolStreamJSON {
		if mode != contracts.HarnessIsolationModePassthrough && opts.Probe.SupportsStreamDisableSlashCommands {
			result.ExtraStreamArgs = append(result.ExtraStreamArgs, "--disable-slash-commands")
		}
		if opts.Probe.SupportsStreamGeminiDir || isManagedNonDefault {
			result.ExtraStreamArgs = append(result.ExtraStreamArgs, "--gemini-dir", profileDir)
		}
	} else {
		if opts.Probe.SupportsACPSkillIsolation {
			if mode != contracts.HarnessIsolationModePassthrough {
				result.ExtraACPArgs = append(result.ExtraACPArgs, "--include-default-customizations=false")
			}
			result.ExtraACPArgs = append(result.ExtraACPArgs, "--gemini-dir", profileDir)
		} else if isManagedNonDefault {
			result.ExtraACPArgs = append(result.ExtraACPArgs, "--gemini-dir", profileDir)
		}
	}

	return result, nil
}

// ProbeAntigravityIsolation 运行 `agy acp --help`（与 `agy --help`）探测 Antigravity 隔离参数支持情况，
// 并按二进制路径与文件修改元信息在进程内缓存结果，避免每次会话重复拉起子进程。
func ProbeAntigravityIsolation(ctx context.Context, binPath string) AntigravityIsolationProbe {
	trimmed := strings.TrimSpace(binPath)
	if trimmed == "" {
		return AntigravityIsolationProbe{
			Err: fmt.Errorf("empty agy binary path"),
		}
	}
	cacheKey := antigravityProbeCacheKey(trimmed)
	agyProbeCacheMu.RLock()
	if cached, ok := agyProbeCache[cacheKey]; ok {
		agyProbeCacheMu.RUnlock()
		return cached
	}
	agyProbeCacheMu.RUnlock()

	if ctx == nil {
		ctx = context.Background()
	}

	var res AntigravityIsolationProbe
	acpOut, acpErr := runHelpProbe(ctx, trimmed, "acp", "--help")
	if acpErr != nil {
		res.Err = acpErr
		slog.Warn("antigravity acp --help probe failed; degrading SupportsSkillIsolation to false",
			"binary", trimmed,
			"error", acpErr,
		)
	} else {
		res.Probed = true
		hasIncludeFlag := strings.Contains(acpOut, "--include-default-customizations")
		hasGeminiDirFlag := strings.Contains(acpOut, "--gemini-dir")
		res.SupportsACPSkillIsolation = hasIncludeFlag && hasGeminiDirFlag
		if !res.SupportsACPSkillIsolation {
			slog.Warn("antigravity acp --help does not advertise full isolation flags; degrading SupportsSkillIsolation to false",
				"binary", trimmed,
				"has_include_default_customizations", hasIncludeFlag,
				"has_gemini_dir", hasGeminiDirFlag,
			)
		}
	}

	topOut, topErr := runHelpProbe(ctx, trimmed, "--help")
	if topErr == nil {
		res.Probed = true
		res.SupportsStreamDisableSlashCommands = strings.Contains(topOut, "--disable-slash-commands")
		res.SupportsStreamGeminiDir = strings.Contains(topOut, "--gemini-dir")
	} else if res.Err == nil {
		res.Err = topErr
	}

	// 仅缓存探测完全成功（Err == nil）的结果，避免瞬时失败被永久锁定在进程缓存中。
	if res.Err == nil {
		agyProbeCacheMu.Lock()
		agyProbeCache[cacheKey] = res
		agyProbeCacheMu.Unlock()
	}
	return res
}

// ==============================
// 私有白名单定义、探测缓存与安全单层软链辅助
// ==============================

const defaultIsolationProbeTimeout = 3 * time.Second

// 依据本机 `agy` 实机探针锁定的严格认证凭据白名单条目；
// 明确排除宿主 `~/.gemini/config/`（含 skills、mcp_config.json、plugins、hooks.json、AGENTS.md）、
// `~/.gemini/antigravity-cli/mcp/` 以及可写宿主配置/运行项 `settings.json`、`bin/`、`builtin/`。
var (
	agyTopLevelAuthEntries = []string{
		"oauth_creds.json",
		"google_accounts.json",
		"auth.json",
		"users",
	}
	agyCLIAuthAndRuntimeEntries = []string{
		"installation_id", // 仅作非认证设备元数据，不计入 hasAuth
		"jetski_state.pbtxt",
		"antigravity-oauth-token",
		"antigravity-oauth-token-unified",
		"antigravity-oauth-token-unified-session",
	}
	agyStateEntries = []string{
		"antigravity_state.pbtxt",
	}

	// 认定“存在登录认证态”的严格认证凭据条目集合（严禁把 installation_id 或仅含引导/迁移标记的 pbtxt 误当已登录）。
	agyAuthIndicatorEntries = map[string]struct{}{
		"oauth_creds.json":                                {},
		"google_accounts.json":                            {},
		"auth.json":                                       {},
		"users":                                           {},
		"antigravity-cli/antigravity-oauth-token":         {},
		"antigravity-cli/antigravity-oauth-token-unified": {},
	}

	// 仅允许外部 CLI 原子刷新的纯 OAuth 令牌文件回写宿主机；非令牌状态/账号元信息文件严禁反向覆盖宿主机（BUG 0181）。
	agySyncBackAuthEntries = map[string]struct{}{
		"oauth_creds.json":                                        {},
		"auth.json":                                               {},
		"antigravity-cli/antigravity-oauth-token":                 {},
		"antigravity-cli/antigravity-oauth-token-unified":         {},
		"antigravity-cli/antigravity-oauth-token-unified-session": {},
	}

	agyTopLevelWhitelistSet = toStringSet(agyTopLevelAuthEntries)
	agyCLIWhitelistSet      = toStringSet(agyCLIAuthAndRuntimeEntries)
	agyStateWhitelistSet    = toStringSet(agyStateEntries)

	agyProbeCacheMu   sync.RWMutex
	agyProbeCache     = make(map[string]AntigravityIsolationProbe)
	agyProfileLocksMu sync.Mutex
	agyProfileLocks   = make(map[string]*sync.Mutex)
)

func lockAntigravityProfileDir(profileDir string) *sync.Mutex {
	key := filepath.Clean(profileDir)
	agyProfileLocksMu.Lock()
	defer agyProfileLocksMu.Unlock()
	mu, ok := agyProfileLocks[key]
	if !ok {
		mu = &sync.Mutex{}
		agyProfileLocks[key] = mu
	}
	return mu
}

func toStringSet(items []string) map[string]struct{} {
	set := make(map[string]struct{}, len(items))
	for _, item := range items {
		set[item] = struct{}{}
	}
	return set
}

func antigravityProbeCacheKey(binPath string) string {
	st, err := os.Stat(binPath)
	if err != nil {
		return binPath
	}
	return fmt.Sprintf("%s|%d|%d", binPath, st.Size(), st.ModTime().UnixNano())
}

func runHelpProbe(ctx context.Context, binPath string, args ...string) (string, error) {
	probeCtx, cancel := context.WithTimeout(ctx, defaultIsolationProbeTimeout)
	defer cancel()

	cmd := utility.NewHiddenCommandContext(probeCtx, binPath, args...)
	cmd.Env = enrichedProcessEnv(nil, filepath.Dir(binPath))
	out, err := cmd.CombinedOutput()
	text := string(out)
	if err != nil && strings.TrimSpace(text) == "" {
		return "", err
	}
	if err != nil && !strings.Contains(text, "Usage:") && !strings.Contains(text, "--") {
		return "", fmt.Errorf("%w: %s", err, strings.TrimSpace(text))
	}
	return text, nil
}

var (
	// 包内可测钩子：生产环境直指标准实现，单测中用于确定性模拟 Windows 句柄占用与 NTFS Junction。
	isolationHookMu            sync.RWMutex
	isolationRemoveFunc        = os.Remove
	isolationInspectLinkFunc   = inspectIsolationLinkNoFollow
	isolationBusyRetryBackoffs = []time.Duration{15 * time.Millisecond, 30 * time.Millisecond, 60 * time.Millisecond}
)

func getIsolationRemoveFunc() func(string) error {
	isolationHookMu.RLock()
	fn := isolationRemoveFunc
	isolationHookMu.RUnlock()
	return fn
}

func getIsolationInspectLinkFunc() func(string) (os.FileInfo, bool, error) {
	isolationHookMu.RLock()
	fn := isolationInspectLinkFunc
	isolationHookMu.RUnlock()
	return fn
}

func getIsolationBusyRetryBackoffs() []time.Duration {
	isolationHookMu.RLock()
	backoffs := append([]time.Duration(nil), isolationBusyRetryBackoffs...)
	isolationHookMu.RUnlock()
	return backoffs
}

func inspectIsolationLink(path string) (os.FileInfo, bool, error) {
	return getIsolationInspectLinkFunc()(path)
}

func removePathWithRetry(path string) error {
	rmFn := getIsolationRemoveFunc()
	err := rmFn(path)
	if err == nil || os.IsNotExist(err) {
		return nil
	}
	if !isIsolationBusyRemoveError(err) {
		return err
	}
	for _, backoff := range getIsolationBusyRetryBackoffs() {
		if backoff > 0 {
			time.Sleep(backoff)
		}
		err = getIsolationRemoveFunc()(path)
		if err == nil || os.IsNotExist(err) {
			return nil
		}
		if !isIsolationBusyRemoveError(err) {
			return err
		}
	}
	return err
}

func ensureRealDir(dir string) error {
	if st, isLink, err := inspectIsolationLink(dir); err == nil {
		if isLink {
			// 安全单层摘除误指向外部目录的符号链接或 Windows NTFS Junction，绝不删除目标目录。
			if rmErr := removePathWithRetry(dir); rmErr != nil {
				return rmErr
			}
		} else if !st.IsDir() {
			return fmt.Errorf("%q exists and is not a directory", dir)
		}
	} else if !os.IsNotExist(err) {
		return err
	}
	return os.MkdirAll(dir, 0o700)
}

func ensureRealDirUnderRoot(rootDir, dir string) error {
	cleanRoot := filepath.Clean(strings.TrimSpace(rootDir))
	cleanDir := filepath.Clean(strings.TrimSpace(dir))
	if cleanRoot != "" && cleanDir != "" && cleanDir != cleanRoot {
		if rel, err := filepath.Rel(cleanRoot, cleanDir); err == nil && rel != "." && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel) {
			cur := cleanRoot
			if _, isLink, lerr := inspectIsolationLink(cur); lerr == nil && isLink {
				return fmt.Errorf("root directory %q must not be a symlink", cur)
			}
			for _, seg := range strings.Split(rel, string(filepath.Separator)) {
				if seg == "" || seg == "." {
					continue
				}
				cur = filepath.Join(cur, seg)
				if st, isLink, lerr := inspectIsolationLink(cur); lerr == nil {
					if isLink {
						if cur == cleanDir {
							if rmErr := removePathWithRetry(cur); rmErr != nil {
								return rmErr
							}
						} else {
							return fmt.Errorf("ancestor directory %q must not be a symlink", cur)
						}
					} else if !st.IsDir() {
						return fmt.Errorf("%q exists and is not a directory", cur)
					}
				} else if !os.IsNotExist(lerr) {
					return lerr
				}
			}
		}
	}
	return ensureRealDir(dir)
}

func ensureCleanEmptyDir(profileDir, dir string) error {
	if err := ensureRealDir(dir); err != nil {
		return err
	}
	if err := verifyPathInsideProfileNoSymlinkParents(profileDir, dir); err != nil {
		return err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		p := filepath.Join(dir, entry.Name())
		if rmErr := removeSubtreeInsideProfileNoFollow(profileDir, p); rmErr != nil {
			return rmErr
		}
	}
	return nil
}

// ensureCleanAntigravityConfigDir 清理 agy 隔离配置目录 `<profileDir>/config`：
//   - 默认将全部条目清理为空目录（保持无占用态与既有单测 100% 洁净）；
//   - 若 Windows 上因另一活跃 agy 进程持有目录/文件监听句柄导致删除失败（isIsolationBusyRemoveError），
//     仅对经 FILE_ATTRIBUTE_REPARSE_POINT 强校验为非软链/非 NTFS Junction 且确为空的运行态骨架
//     （空 plugins/、空 projects/、空 .migrated、空对象 mcp_config.json）原地复用并记录日志；
//   - 对任何软链、NTFS Junction、非空目录或非白名单污染项一律 fail-closed 返回错误（incidents/0007、BUG 0205）。
func ensureCleanAntigravityConfigDir(profileDir, dir string) error {
	if err := ensureRealDir(dir); err != nil {
		return err
	}
	if err := verifyPathInsideProfileNoSymlinkParents(profileDir, dir); err != nil {
		return err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		name := entry.Name()
		p := filepath.Join(dir, name)
		rmErr := removeSubtreeInsideProfileNoFollow(profileDir, p)
		if rmErr == nil {
			continue
		}
		if isIsolationBusyRemoveError(rmErr) && isSafeInUseAntigravityConfigEntry(p, name) {
			slog.Warn("preserving in-use empty antigravity runtime config entry",
				"profile_dir", profileDir,
				"entry", name,
				"error", rmErr,
			)
			continue
		}
		return rmErr
	}
	return nil
}

func isSafeInUseAntigravityConfigEntry(path, name string) bool {
	st, isLink, err := inspectIsolationLink(path)
	if err != nil || isLink {
		return false
	}
	switch name {
	case "plugins", "projects":
		if !st.IsDir() {
			return false
		}
		sub, rerr := os.ReadDir(path)
		return rerr == nil && len(sub) == 0
	case ".migrated":
		return st.Mode().IsRegular() && st.Size() == 0
	case "mcp_config.json":
		if !st.Mode().IsRegular() || st.Size() > 256 {
			return false
		}
		raw, rerr := os.ReadFile(path)
		if rerr != nil {
			return false
		}
		trimmed := strings.TrimSpace(string(raw))
		if trimmed == "" || trimmed == "{}" {
			return true
		}
		var parsed map[string]any
		if json.Unmarshal([]byte(trimmed), &parsed) != nil {
			return false
		}
		if len(parsed) == 0 {
			return true
		}
		if len(parsed) == 1 {
			if srvs, ok := parsed["mcpServers"].(map[string]any); ok && len(srvs) == 0 {
				return true
			}
		}
		return false
	default:
		return false
	}
}

// sanitizeAntigravityMCPDir 净化 `<profileDir>/antigravity-cli/mcp`：
//   - 若目标自身为软链/NTFS Junction 或普通文件，直接单层摘除；
//   - 若为真实目录，仅允许保留活跃 agy 进程为 verdor-core 聚合网关生成的纯 JSON 工具 Schema 缓存目录
//     （`verdor-core/*.json`，先逐项清除其中任何非法软链/子目录/非 JSON 文件），防止多会话并发误删或撞 Windows 句柄锁；
//   - 其余一切条目（如 stale.json、第三方 MCP 目录、软链）严格清除；净化后目录已空时移除空 `mcp/` 目录（遇 Windows 占用安全放行）。
func sanitizeAntigravityMCPDir(profileDir, mcpDir string) error {
	if err := verifyPathInsideProfileNoSymlinkParents(profileDir, mcpDir); err != nil {
		return err
	}
	st, isLink, err := inspectIsolationLink(mcpDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	if isLink || !st.IsDir() {
		return removePathWithRetry(mcpDir)
	}

	entries, err := os.ReadDir(mcpDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	for _, entry := range entries {
		name := entry.Name()
		p := filepath.Join(mcpDir, name)
		if name == "verdor-core" {
			preserved, sErr := sanitizeAntigravityVerdorCoreMCPCacheDir(profileDir, p)
			if sErr != nil {
				return sErr
			}
			if preserved {
				continue
			}
		}
		if rmErr := removeSubtreeInsideProfileNoFollow(profileDir, p); rmErr != nil {
			if name == "verdor-core" && isIsolationBusyRemoveError(rmErr) {
				// 并发活跃 agy 可能在删除退避窗口内向刚判空的 verdor-core 写入了合法 *.json Schema，
				// 二次净化确认无污染后安全复用（或确认其仍为非重解析点空真目录）。
				rePreserved, reErr := sanitizeAntigravityVerdorCoreMCPCacheDir(profileDir, p)
				if reErr == nil && (rePreserved || isVerifiedEmptyRealDir(p)) {
					slog.Warn("preserving in-use antigravity verdor-core mcp dir",
						"profile_dir", profileDir,
						"error", rmErr,
					)
					continue
				}
			}
			return rmErr
		}
	}

	remaining, err := os.ReadDir(mcpDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	if len(remaining) == 0 {
		if rmErr := removePathWithRetry(mcpDir); rmErr != nil {
			if isIsolationBusyRemoveError(rmErr) && isSafeInUseAntigravityMCPDir(profileDir, mcpDir) {
				slog.Warn("preserving in-use antigravity mcp dir",
					"profile_dir", profileDir,
					"error", rmErr,
				)
				return nil
			}
			return rmErr
		}
	}
	return nil
}

// isSafeInUseAntigravityMCPDir 校验遇占用未能删除的 mcpDir 是否为空真目录，
// 或因并发活跃 agy 新建而仅含单一合法/空 verdor-core 真目录。
func isSafeInUseAntigravityMCPDir(profileDir, mcpDir string) bool {
	st, isLink, err := inspectIsolationLink(mcpDir)
	if err != nil || isLink || !st.IsDir() {
		return false
	}
	sub, rerr := os.ReadDir(mcpDir)
	if rerr != nil {
		return false
	}
	if len(sub) == 0 {
		return true
	}
	if len(sub) == 1 && sub[0].Name() == "verdor-core" {
		p := filepath.Join(mcpDir, "verdor-core")
		preserved, sErr := sanitizeAntigravityVerdorCoreMCPCacheDir(profileDir, p)
		return sErr == nil && (preserved || isVerifiedEmptyRealDir(p))
	}
	return false
}

// sanitizeAntigravityVerdorCoreMCPCacheDir 校验并净化 `antigravity-cli/mcp/verdor-core`：
// 仅当其为非重解析点真实目录且包含至少 1 个非链接常规 `.json` Schema 缓存文件时返回 preserved=true，
// 目录内夹带的任何软链/重解析点/子目录/非 JSON 污染文件一律当场清除。
func sanitizeAntigravityVerdorCoreMCPCacheDir(profileDir, dir string) (preserved bool, err error) {
	st, isLink, err := inspectIsolationLink(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, err
	}
	if isLink || !st.IsDir() {
		return false, nil
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, err
	}
	validJSONCount := 0
	for _, entry := range entries {
		name := entry.Name()
		p := filepath.Join(dir, name)
		childSt, childIsLink, cErr := inspectIsolationLink(p)
		if cErr != nil {
			if os.IsNotExist(cErr) {
				continue
			}
			return false, cErr
		}
		if !childIsLink && childSt.Mode().IsRegular() && strings.HasSuffix(strings.ToLower(name), ".json") {
			validJSONCount++
			continue
		}
		if rmErr := removeSubtreeInsideProfileNoFollow(profileDir, p); rmErr != nil {
			return false, rmErr
		}
	}
	return validJSONCount > 0, nil
}

func isVerifiedEmptyRealDir(dir string) bool {
	st, isLink, err := inspectIsolationLink(dir)
	if err != nil || isLink || !st.IsDir() {
		return false
	}
	sub, rerr := os.ReadDir(dir)
	return rerr == nil && len(sub) == 0
}

// verifyPathInsideProfileNoSymlinkParents 校验 target 严格位于 profileDir 子树内，
// 且从 profileDir 到 target 的所有已存在中间父路径均不是符号链接或 Windows 重解析点。
func verifyPathInsideProfileNoSymlinkParents(profileDir, target string) error {
	cleanProfile := filepath.Clean(profileDir)
	cleanTarget := filepath.Clean(target)
	rel, err := filepath.Rel(cleanProfile, cleanTarget)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return fmt.Errorf("%w: path %q is outside isolation profile dir %q", contracts.ErrPreconditionFailed, cleanTarget, cleanProfile)
	}
	if st, isLink, err := inspectIsolationLink(cleanProfile); err != nil {
		return err
	} else if isLink || !st.IsDir() {
		return fmt.Errorf("%w: isolation profile dir %q is not a real directory", contracts.ErrPreconditionFailed, cleanProfile)
	}

	parts := strings.Split(rel, string(filepath.Separator))
	cur := cleanProfile
	for i := 0; i < len(parts)-1; i++ {
		cur = filepath.Join(cur, parts[i])
		st, isLink, lerr := inspectIsolationLink(cur)
		if lerr != nil {
			if os.IsNotExist(lerr) {
				return nil
			}
			return lerr
		}
		if isLink || !st.IsDir() {
			return fmt.Errorf("%w: parent path %q inside isolation profile is a symlink or non-directory", contracts.ErrPreconditionFailed, cur)
		}
	}
	return nil
}

// removeSubtreeInsideProfileNoFollow 安全移除位于 profileDir 内的残留软链、重解析点、普通文件或真实子目录，
// 逐层校验，遇到符号链接或 NTFS Junction 一律仅执行单层删除，绝不追随删除外部宿主文件。
func removeSubtreeInsideProfileNoFollow(profileDir, target string) error {
	if err := verifyPathInsideProfileNoSymlinkParents(profileDir, target); err != nil {
		return err
	}
	return removeEntryNoFollow(filepath.Clean(target))
}

func removeEntryNoFollow(target string) error {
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
		if rmErr := removeEntryNoFollow(filepath.Join(target, entry.Name())); rmErr != nil {
			return rmErr
		}
	}
	return removePathWithRetry(target)
}

func removeSymlinkIfPresent(path string) error {
	_, isLink, err := inspectIsolationLink(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	if isLink {
		return removePathWithRetry(path)
	}
	return nil
}

// pruneStaleSymlinksInDir 严格按单层检查目录中的符号链接与 Windows 重解析点：
// 移除不在白名单中或目标已失效的悬空链接，绝不删除普通文件或目标源文件。
func pruneStaleSymlinksInDir(dir string, whitelist map[string]struct{}) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	for _, entry := range entries {
		name := entry.Name()
		p := filepath.Join(dir, name)
		_, isLink, lerr := inspectIsolationLink(p)
		if lerr != nil {
			if os.IsNotExist(lerr) {
				continue
			}
			return lerr
		}
		if !isLink {
			continue
		}
		if _, allowed := whitelist[name]; !allowed {
			if rmErr := removePathWithRetry(p); rmErr != nil {
				return rmErr
			}
			continue
		}
		if _, statErr := os.Stat(p); os.IsNotExist(statErr) {
			if rmErr := removePathWithRetry(p); rmErr != nil {
				return rmErr
			}
		}
	}
	return nil
}

func syncAntigravityAuthSymlinks(hostHomeDir, hostGeminiDir, profileDir string) (linked []string, hasAuth bool, err error) {
	if strings.TrimSpace(hostGeminiDir) == "" {
		return nil, false, nil
	}
	if st, statErr := os.Stat(hostGeminiDir); statErr != nil || !st.IsDir() {
		// 宿主 ~/.gemini 不存在时同步清理隔离目录中的旧白名单软链。
		_ = removeWhitelistedSymlinks(profileDir, "", agyTopLevelAuthEntries)
		_ = removeWhitelistedSymlinks(profileDir, "antigravity-cli", agyCLIAuthAndRuntimeEntries)
		_ = removeWhitelistedSymlinks(profileDir, "antigravity", agyStateEntries)
		return nil, false, nil
	}

	syncGroup := func(subDir string, names []string) error {
		for _, name := range names {
			rel := name
			if subDir != "" {
				rel = filepath.ToSlash(filepath.Join(subDir, name))
			}
			src := filepath.Join(hostGeminiDir, subDir, name)
			dst := filepath.Join(profileDir, subDir, name)
			srcExists, srcIsDir, serr := isHostAuthSourceDir(src)
			if serr != nil {
				return serr
			}
			if !srcExists {
				if rmErr := removeSymlinkIfPresent(dst); rmErr != nil {
					return rmErr
				}
				continue
			}
			var linkErr error
			if !srcIsDir {
				_, allowSyncBack := agySyncBackAuthEntries[rel]
				linkErr = ensureAuthFileSymlinkWithSelfHeal(authSymlinkHealOptions{
					profileDir:        profileDir,
					hostRootDir:       hostHomeDir,
					src:               src,
					dst:               dst,
					allowHostSyncBack: allowSyncBack,
				})
			} else {
				linkErr = ensureSingleLayerSymlink(src, dst)
			}
			if linkErr != nil {
				return linkErr
			}
			linked = append(linked, rel)
			if _, isAuth := agyAuthIndicatorEntries[rel]; isAuth {
				hasAuth = true
			}
		}
		return nil
	}

	if err := syncGroup("", agyTopLevelAuthEntries); err != nil {
		return nil, false, err
	}
	if err := syncGroup("antigravity-cli", agyCLIAuthAndRuntimeEntries); err != nil {
		return nil, false, err
	}
	if err := syncGroup("antigravity", agyStateEntries); err != nil {
		return nil, false, err
	}
	return linked, hasAuth, nil
}

func removeWhitelistedSymlinks(profileDir, subDir string, names []string) error {
	for _, name := range names {
		dst := filepath.Join(profileDir, subDir, name)
		if err := removeSymlinkIfPresent(dst); err != nil {
			return err
		}
	}
	return nil
}

const maxSelfHealAuthFileBytes int64 = 4 * 1024 * 1024

type authSymlinkHealOptions struct {
	profileDir        string // 受管隔离目录根路径（禁止越界与软链父目录）
	hostRootDir       string // 宿主机安全边界根路径（通常为 homeDir），仅校验通过后允许回写宿主机
	src               string // 宿主机目标文件路径
	dst               string // 隔离目录内待建软链路径
	allowHostSyncBack bool   // 仅纯 OAuth 刷新令牌文件允许回写宿主机，状态/用户配置文件一律为 false
}

func ensureSingleLayerSymlink(src, dst string) error {
	if _, isLink, err := inspectIsolationLink(dst); err == nil {
		if isLink {
			if existing, rerr := os.Readlink(dst); rerr == nil && existing == src {
				return nil
			}
			if rmErr := removePathWithRetry(dst); rmErr != nil {
				return rmErr
			}
		} else {
			// 目标已被普通文件/目录占据时不暴力删除，避免误伤人工放入的文件或真实目录。
			return fmt.Errorf("%w: isolation profile path %q already exists and is not a symlink", contracts.ErrIsolationProfileConflict, dst)
		}
	} else if !os.IsNotExist(err) {
		return err
	}
	return os.Symlink(src, dst)
}

// ensureAuthFileSymlinkWithSelfHeal 为受管隔离目录内的白名单认证/状态文件建立指向宿主 src 的单层软链；
// 若外部 CLI 在运行期刷新 OAuth 令牌时采用 POSIX 原子 rename 覆盖了既有软链（使 dst 变成普通文件），
// 在严格验证隔离目录路径不越界且无软链父目录后安全自愈（BUG 0181）：
//   - 仅当 allowHostSyncBack 为 true 且宿主机路径位于 hostRootDir 内且全程无软链父目录时，
//     对非空、未超 4 MiB、且不早于宿主原文件的合法令牌执行 0600 原子回写；
//   - JSON 凭据回写前强制校验 json.Valid，防止半写损坏文件污染宿主机完好原件；
//   - 若宿主机回写失败，严禁删除 dst（保留隔离目录内唯一有效的新刷新令牌并返回 nil，避免双端登录态损毁）；
//   - 软链替换采用同目录临时软链 + os.Rename 原子覆盖，消除 ENOENT 空窗与并发 EEXIST；
//   - 若 dst 为目录等非常规类型，绝不删除并返回 ErrIsolationProfileConflict。
func ensureAuthFileSymlinkWithSelfHeal(opts authSymlinkHealOptions) error {
	if err := verifyPathInsideProfileNoSymlinkParents(opts.profileDir, opts.dst); err != nil {
		return err
	}
	st, dstIsLink, err := inspectIsolationLink(opts.dst)
	if err != nil {
		if os.IsNotExist(err) {
			return os.Symlink(opts.src, opts.dst)
		}
		return err
	}
	if dstIsLink {
		if existing, rerr := os.Readlink(opts.dst); rerr == nil && existing == opts.src {
			return nil
		}
		return replaceSymlinkAtomic(opts.src, opts.dst)
	}
	if !st.Mode().IsRegular() {
		return fmt.Errorf("%w: isolation profile path %q already exists and is not a symlink or regular file", contracts.ErrIsolationProfileConflict, opts.dst)
	}

	srcSt, srcIsLink, srcErr := inspectIsolationLink(opts.src)
	if srcErr != nil {
		return fmt.Errorf("%w: isolation profile path %q already exists and host source %q is unavailable: %v", contracts.ErrIsolationProfileConflict, opts.dst, opts.src, srcErr)
	}
	if srcSt.IsDir() {
		return fmt.Errorf("%w: isolation profile path %q already exists and host source %q is a directory", contracts.ErrIsolationProfileConflict, opts.dst, opts.src)
	}

	// 宿主机源为 dotfiles 软链时：绝不回写宿主机，仅安全原子重建单层软链恢复联动。
	srcIsRegularNoLink := !srcIsLink && srcSt.Mode().IsRegular()
	syncedNewerToHost := false
	if opts.allowHostSyncBack && srcIsRegularNoLink && st.Size() > 0 && st.Size() <= maxSelfHealAuthFileBytes && !st.ModTime().Before(srcSt.ModTime()) {
		if hostPathErr := verifyPathInsideHostNoSymlinkParents(opts.hostRootDir, opts.src); hostPathErr != nil {
			slog.Warn("skipping host auth sync-back due to symlink parent or boundary check",
				"profile_dir", opts.profileDir,
				"entry", filepath.Base(opts.dst),
				"error", hostPathErr,
			)
		} else {
			dstData, readErr := os.ReadFile(opts.dst)
			if readErr != nil {
				// 无法读取可能包含最新刷新令牌的隔离文件时，严禁直接删除 dst。
				slog.Warn("preserving overwritten isolation auth file because reading it for host sync-back failed",
					"profile_dir", opts.profileDir,
					"entry", filepath.Base(opts.dst),
					"error", readErr,
				)
				return nil
			}
			hostData, hostReadErr := os.ReadFile(opts.src)
			sameContent := hostReadErr == nil && bytes.Equal(dstData, hostData)
			if len(dstData) > 0 && !sameContent {
				mustBeValidJSON := strings.EqualFold(filepath.Ext(opts.dst), ".json") || (hostReadErr == nil && len(bytes.TrimSpace(hostData)) > 0 && json.Valid(hostData))
				if mustBeValidJSON && !json.Valid(dstData) {
					slog.Warn("discarding truncated or invalid JSON isolation auth file instead of syncing to host",
						"profile_dir", opts.profileDir,
						"entry", filepath.Base(opts.dst),
					)
				} else if writeErr := writeFileAtomic0600NoFollow(opts.src, dstData); writeErr != nil {
					// 回写宿主机失败时必须保留隔离目录内唯一有效的新刷新令牌，绝不执行删除覆盖！
					slog.Warn("preserving newer isolation auth file because syncing back to host failed",
						"profile_dir", opts.profileDir,
						"entry", filepath.Base(opts.dst),
						"error", writeErr,
					)
					return nil
				} else {
					syncedNewerToHost = true
				}
			}
		}
	}

	if linkErr := replaceSymlinkAtomic(opts.src, opts.dst); linkErr != nil {
		return linkErr
	}
	slog.Info("self-healed isolation auth symlink overwritten by regular file",
		"profile_dir", opts.profileDir,
		"entry", filepath.Base(opts.dst),
		"synced_newer_to_host", syncedNewerToHost,
	)
	return nil
}

// verifyPathInsideHostNoSymlinkParents 严格验证宿主机回写目标位于 hostRootDir 内，
// 且从 hostRootDir 到 target 自身的每一级路径均不是符号链接（incidents/0007）。
func verifyPathInsideHostNoSymlinkParents(hostRootDir, target string) error {
	cleanRoot := filepath.Clean(strings.TrimSpace(hostRootDir))
	cleanTarget := filepath.Clean(strings.TrimSpace(target))
	if cleanRoot == "" || cleanTarget == "" {
		return fmt.Errorf("%w: host root directory is required for auth sync-back", contracts.ErrPreconditionFailed)
	}
	rel, err := filepath.Rel(cleanRoot, cleanTarget)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return fmt.Errorf("%w: host auth path %q is outside home root %q", contracts.ErrPreconditionFailed, cleanTarget, cleanRoot)
	}
	cur := cleanRoot
	if st, isLink, lerr := inspectIsolationLink(cur); lerr != nil {
		return lerr
	} else if isLink || !st.IsDir() {
		return fmt.Errorf("%w: host root %q is not a real directory", contracts.ErrPreconditionFailed, cur)
	}
	parts := strings.Split(rel, string(filepath.Separator))
	for i, part := range parts {
		cur = filepath.Join(cur, part)
		st, isLink, lerr := inspectIsolationLink(cur)
		if lerr != nil {
			return lerr
		}
		if isLink {
			return fmt.Errorf("%w: host auth path component %q is a symlink", contracts.ErrPreconditionFailed, cur)
		}
		isLeaf := i == len(parts)-1
		if !isLeaf && !st.IsDir() {
			return fmt.Errorf("%w: host auth parent %q is not a directory", contracts.ErrPreconditionFailed, cur)
		}
		if isLeaf && !st.Mode().IsRegular() {
			return fmt.Errorf("%w: host auth target %q is not a regular file", contracts.ErrPreconditionFailed, cur)
		}
	}
	return nil
}

// isHostAuthSourceDir 以不追随的方式检查宿主机白名单认证来源是否存在及其目标是否为目录。
// Go 1.26 Windows 下免提权 NTFS Directory Junction 的 os.Lstat 置 ModeIrregular 且 IsDir()==false，
// 检测到软链/重解析点时通过 os.Stat 识别目录目标，避免将目录联接（如 ~/.gemini/users）误送入文件分支（BUG 0205）。
func isHostAuthSourceDir(src string) (exists bool, isDir bool, err error) {
	st, isLink, lerr := inspectIsolationLink(src)
	if lerr != nil {
		if os.IsNotExist(lerr) {
			return false, false, nil
		}
		return false, false, lerr
	}
	if st.IsDir() {
		return true, true, nil
	}
	if isLink {
		if targetSt, statErr := os.Stat(src); statErr == nil && targetSt.IsDir() {
			return true, true, nil
		}
	}
	return true, false, nil
}

// replaceSymlinkAtomic 通过同目录临时软链 + os.Rename 原子替换目标路径，消除 ENOENT 空窗与并发 EEXIST。
func replaceSymlinkAtomic(src, dst string) error {
	dir := filepath.Dir(dst)
	var suffix [8]byte
	_, _ = rand.Read(suffix[:])
	tmpLink := filepath.Join(dir, ".verdor-link-"+hex.EncodeToString(suffix[:]))
	if err := os.Symlink(src, tmpLink); err != nil {
		return err
	}
	if err := os.Rename(tmpLink, dst); err != nil {
		if runtime.GOOS == "windows" {
			// Windows 上 os.Rename 覆盖既有路径可能失败，先带退避单层移除旧路径再重命名。
			if rmErr := removePathWithRetry(dst); rmErr == nil || os.IsNotExist(rmErr) {
				if retryErr := os.Rename(tmpLink, dst); retryErr == nil {
					return nil
				} else {
					_ = os.Remove(tmpLink)
					return retryErr
				}
			}
		}
		_ = os.Remove(tmpLink)
		return err
	}
	return nil
}

// writeFileAtomic0600NoFollow 以 0600 权限经同目录临时文件原子覆盖非软链常规文件，拒绝跟随符号链接或重解析点目标。
func writeFileAtomic0600NoFollow(target string, data []byte) error {
	if st, isLink, err := inspectIsolationLink(target); err == nil {
		if isLink || !st.Mode().IsRegular() {
			return fmt.Errorf("refusing to overwrite non-regular target %q", target)
		}
	} else if !os.IsNotExist(err) {
		return err
	}
	dir := filepath.Dir(target)
	tmp, err := os.CreateTemp(dir, ".verdor-auth-sync-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	// 落盘 rename 前再次复核目标仍未变为符号链接或重解析点，缩小 TOCTOU 窗口。
	if st, isLink, err := inspectIsolationLink(target); err == nil {
		if isLink || !st.Mode().IsRegular() {
			return fmt.Errorf("refusing to overwrite non-regular target %q", target)
		}
	} else if !os.IsNotExist(err) {
		return err
	}
	if err := os.Rename(tmpPath, target); err != nil {
		return err
	}
	cleanup = false
	return nil
}

func resolveIsolationMode(optMode string, cfg *contracts.HarnessConfigEntry) string {
	if strings.TrimSpace(optMode) != "" {
		return contracts.NormalizeHarnessIsolationMode(optMode)
	}
	if cfg != nil && strings.TrimSpace(cfg.IsolationMode) != "" {
		return contracts.NormalizeHarnessIsolationMode(cfg.IsolationMode)
	}
	return contracts.HarnessIsolationModeVerdorManaged
}

func shouldRequireAntigravityAuth(binPath string, cfg *contracts.HarnessConfigEntry, opts map[string]string) bool {
	if raw := utility.FirstNonBlank(optionValue(opts, "require_auth"), configOption(cfg, "require_auth")); raw != "" {
		return isTruthyOption(raw)
	}
	if isTruthyOption(utility.FirstNonBlank(optionValue(opts, "skip_auth_check"), configOption(cfg, "skip_auth_check"))) {
		return false
	}
	return isLikelyRealAgyBinary(binPath)
}

func isLikelyRealAgyBinary(binPath string) bool {
	cleaned := filepath.Clean(strings.TrimSpace(binPath))
	if cleaned == "" {
		return false
	}
	base := strings.ToLower(filepath.Base(cleaned))
	if base != "agy" && base != "agy.exe" {
		return false
	}
	tmpDir := filepath.Clean(os.TempDir())
	if tmpDir != "" && (strings.HasPrefix(cleaned, tmpDir+string(filepath.Separator)) || strings.Contains(cleaned, string(filepath.Separator)+"T"+string(filepath.Separator))) {
		return false
	}
	return true
}

func hasAntigravityAuthInDir(geminiDir string) bool {
	if strings.TrimSpace(geminiDir) == "" {
		return false
	}
	for rel := range agyAuthIndicatorEntries {
		p := filepath.Join(geminiDir, filepath.FromSlash(rel))
		info, isLink, err := inspectIsolationLink(p)
		if err != nil || isLink {
			continue
		}
		if info.IsDir() || info.Size() > 0 {
			return true
		}
	}
	return false
}

func hasAntigravityAccountEnvCreds(acct *contracts.ResolvedHarnessAccount) bool {
	if acct == nil {
		return false
	}
	for _, k := range []string{"ANTIGRAVITY_API_KEY", "GEMINI_API_KEY", "GOOGLE_API_KEY"} {
		if strings.TrimSpace(acct.Env[k]) != "" {
			return true
		}
	}
	return false
}
