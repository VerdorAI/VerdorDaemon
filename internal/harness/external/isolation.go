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
	if err := ensureCleanEmptyDir(profileDir, cleanConfigDir); err != nil {
		return nil, fmt.Errorf("prepare clean config dir %q: %w", cleanConfigDir, err)
	}

	cliDir := filepath.Join(profileDir, "antigravity-cli")
	if err := ensureRealDir(cliDir); err != nil {
		return nil, fmt.Errorf("prepare agy antigravity-cli dir %q: %w", cliDir, err)
	}
	// 严禁将宿主 antigravity-cli/mcp/ 映射进隔离环境；历史残留的软链、普通文件或子目录均在隔离目录内安全清除（绝不追随软链）。
	if err := removeSubtreeInsideProfileNoFollow(profileDir, filepath.Join(cliDir, "mcp")); err != nil {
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

		linked, hasAuth, err := syncAntigravityAuthSymlinks(hostGeminiDir, profileDir)
		if err != nil {
			return nil, err
		}
		result.LinkedAuthEntries = linked
		result.HasAuth = hasAuth
	}

	// 在受管隔离根目录写入最小非软链 settings.json，显式关闭外部 CLI 可能自带的后台 Shadow Git 检查点（design/0043），
	// 避免与宿主统一文件检查点产生双倍磁盘 I/O（绝不触碰宿主 ~/.gemini/settings.json）。
	managedSettingsPath := filepath.Join(profileDir, "settings.json")
	if info, lErr := os.Lstat(managedSettingsPath); os.IsNotExist(lErr) || (lErr == nil && info.Mode()&os.ModeSymlink == 0 && info.Mode().IsRegular()) {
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

func ensureRealDir(dir string) error {
	if st, err := os.Lstat(dir); err == nil {
		if st.Mode()&os.ModeSymlink != 0 {
			// 安全单层摘除误指向外部目录的符号链接，绝不删除目标目录。
			if rmErr := os.Remove(dir); rmErr != nil {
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
			if st, lerr := os.Lstat(cur); lerr == nil && st.Mode()&os.ModeSymlink != 0 {
				return fmt.Errorf("root directory %q must not be a symlink", cur)
			}
			for _, seg := range strings.Split(rel, string(filepath.Separator)) {
				if seg == "" || seg == "." {
					continue
				}
				cur = filepath.Join(cur, seg)
				if st, lerr := os.Lstat(cur); lerr == nil {
					if st.Mode()&os.ModeSymlink != 0 {
						if cur == cleanDir {
							if rmErr := os.Remove(cur); rmErr != nil {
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

// verifyPathInsideProfileNoSymlinkParents 校验 target 严格位于 profileDir 子树内，
// 且从 profileDir 到 target 的所有已存在中间父路径均不是符号链接。
func verifyPathInsideProfileNoSymlinkParents(profileDir, target string) error {
	cleanProfile := filepath.Clean(profileDir)
	cleanTarget := filepath.Clean(target)
	rel, err := filepath.Rel(cleanProfile, cleanTarget)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return fmt.Errorf("%w: path %q is outside isolation profile dir %q", contracts.ErrPreconditionFailed, cleanTarget, cleanProfile)
	}
	if st, err := os.Lstat(cleanProfile); err != nil {
		return err
	} else if st.Mode()&os.ModeSymlink != 0 || !st.IsDir() {
		return fmt.Errorf("%w: isolation profile dir %q is not a real directory", contracts.ErrPreconditionFailed, cleanProfile)
	}

	parts := strings.Split(rel, string(filepath.Separator))
	cur := cleanProfile
	for i := 0; i < len(parts)-1; i++ {
		cur = filepath.Join(cur, parts[i])
		st, lerr := os.Lstat(cur)
		if lerr != nil {
			if os.IsNotExist(lerr) {
				return nil
			}
			return lerr
		}
		if st.Mode()&os.ModeSymlink != 0 || !st.IsDir() {
			return fmt.Errorf("%w: parent path %q inside isolation profile is a symlink or non-directory", contracts.ErrPreconditionFailed, cur)
		}
	}
	return nil
}

// removeSubtreeInsideProfileNoFollow 安全移除位于 profileDir 内的残留软链、普通文件或真实子目录，
// 逐层 os.Lstat 校验，遇到符号链接一律仅执行单层 os.Remove，绝不追随软链删除外部宿主文件。
func removeSubtreeInsideProfileNoFollow(profileDir, target string) error {
	if err := verifyPathInsideProfileNoSymlinkParents(profileDir, target); err != nil {
		return err
	}
	return removeEntryNoFollow(filepath.Clean(target))
}

func removeEntryNoFollow(target string) error {
	st, err := os.Lstat(target)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	if st.Mode()&os.ModeSymlink != 0 || !st.IsDir() {
		if rmErr := os.Remove(target); rmErr != nil && !os.IsNotExist(rmErr) {
			return rmErr
		}
		return nil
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
	if rmErr := os.Remove(target); rmErr != nil && !os.IsNotExist(rmErr) {
		return rmErr
	}
	return nil
}

func removeSymlinkIfPresent(path string) error {
	st, err := os.Lstat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	if st.Mode()&os.ModeSymlink != 0 {
		return os.Remove(path)
	}
	return nil
}

// pruneStaleSymlinksInDir 严格按单层 os.Lstat 检查目录中的符号链接：
// 移除不在白名单中或目标已失效的悬空符号链接，绝不删除普通文件或目标源文件。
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
		st, lerr := os.Lstat(p)
		if lerr != nil {
			if os.IsNotExist(lerr) {
				continue
			}
			return lerr
		}
		if st.Mode()&os.ModeSymlink == 0 {
			continue
		}
		if _, allowed := whitelist[name]; !allowed {
			if rmErr := os.Remove(p); rmErr != nil {
				return rmErr
			}
			continue
		}
		if _, statErr := os.Stat(p); os.IsNotExist(statErr) {
			if rmErr := os.Remove(p); rmErr != nil {
				return rmErr
			}
		}
	}
	return nil
}

func syncAntigravityAuthSymlinks(hostGeminiDir, profileDir string) (linked []string, hasAuth bool, err error) {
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
			srcInfo, serr := os.Lstat(src)
			if serr != nil {
				if os.IsNotExist(serr) {
					if rmErr := removeSymlinkIfPresent(dst); rmErr != nil {
						return rmErr
					}
					continue
				}
				return serr
			}
			var linkErr error
			if srcInfo.Mode()&os.ModeSymlink == 0 && srcInfo.Mode().IsRegular() {
				linkErr = ensureAuthFileSymlinkWithSelfHeal(profileDir, src, dst)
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

func ensureSingleLayerSymlink(src, dst string) error {
	if st, err := os.Lstat(dst); err == nil {
		if st.Mode()&os.ModeSymlink != 0 {
			if existing, rerr := os.Readlink(dst); rerr == nil && existing == src {
				return nil
			}
			if rmErr := os.Remove(dst); rmErr != nil {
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

// ensureAuthFileSymlinkWithSelfHeal 为受管隔离目录内的白名单认证/状态常规文件建立指向宿主 src 的单层软链；
// 若外部 CLI 在运行期刷新 OAuth 令牌时采用 POSIX 原子 rename 覆盖了既有软链（使 dst 变成普通文件），
// 在严格验证路径位于 profileDir 内且无符号链接父目录后自动安全自愈：
// 若隔离文件比宿主机非软链原文件更新且未超 4 MiB，则先按 0600 原子回写宿主机以避免丢弃最新刷新令牌，
// 再移除隔离目录内的普通文件并重建单层软链；若 dst 为目录等非常规类型，绝不删除并返回 ErrIsolationProfileConflict（BUG 0181）。
func ensureAuthFileSymlinkWithSelfHeal(profileDir, src, dst string) error {
	if err := verifyPathInsideProfileNoSymlinkParents(profileDir, dst); err != nil {
		return err
	}
	st, err := os.Lstat(dst)
	if err != nil {
		if os.IsNotExist(err) {
			return os.Symlink(src, dst)
		}
		return err
	}
	if st.Mode()&os.ModeSymlink != 0 {
		if existing, rerr := os.Readlink(dst); rerr == nil && existing == src {
			return nil
		}
		if rmErr := os.Remove(dst); rmErr != nil {
			return rmErr
		}
		return os.Symlink(src, dst)
	}
	if !st.Mode().IsRegular() {
		return fmt.Errorf("%w: isolation profile path %q already exists and is not a symlink or regular file", contracts.ErrIsolationProfileConflict, dst)
	}

	srcSt, srcErr := os.Lstat(src)
	if srcErr != nil || srcSt.Mode()&os.ModeSymlink != 0 || !srcSt.Mode().IsRegular() {
		return fmt.Errorf("%w: isolation profile path %q already exists and host source %q is not a regular file", contracts.ErrIsolationProfileConflict, dst, src)
	}

	syncedNewerToHost := false
	if st.Size() > 0 && st.Size() <= maxSelfHealAuthFileBytes && st.ModTime().After(srcSt.ModTime()) {
		if data, readErr := os.ReadFile(dst); readErr == nil && len(data) > 0 {
			if writeErr := writeFileAtomic0600NoFollow(src, data); writeErr != nil {
				slog.Warn("failed to sync newer refreshed auth file back to host before symlink self-heal",
					"profile_dir", profileDir,
					"entry", filepath.Base(dst),
					"error", writeErr,
				)
			} else {
				syncedNewerToHost = true
			}
		}
	}

	if rmErr := os.Remove(dst); rmErr != nil {
		return rmErr
	}
	if linkErr := os.Symlink(src, dst); linkErr != nil {
		return linkErr
	}
	slog.Info("self-healed isolation auth symlink overwritten by regular file",
		"profile_dir", profileDir,
		"entry", filepath.Base(dst),
		"synced_newer_to_host", syncedNewerToHost,
	)
	return nil
}

// writeFileAtomic0600NoFollow 以 0600 权限经同目录临时文件原子覆盖非软链常规文件，拒绝跟随符号链接目标。
func writeFileAtomic0600NoFollow(target string, data []byte) error {
	if st, err := os.Lstat(target); err == nil {
		if st.Mode()&os.ModeSymlink != 0 || !st.Mode().IsRegular() {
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
		info, err := os.Lstat(p)
		if err != nil || info.Mode()&os.ModeSymlink != 0 {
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
