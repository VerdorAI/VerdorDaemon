package external

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
	"github.com/VerdorAI/VerdorDaemon/internal/supervisor"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 导出 Claude Code 原生驱动（design/0048）
// ==============================

// ClaudeCodeDriver 通过 Claude Code 原生双向 NDJSON（`claude -p --input-format stream-json --output-format stream-json --verbose`）
// 实现 [harness.Driver]、[harness.TransportStrategy]、[harness.WarmupDriver] 与 [contracts.HarnessStoragePurger]。
//
// 本驱动严格遵守 design/0046 与 design/0048 红线：绝不进入统一 ACP 池，
// 在 `verdor_managed` 模式下通过白名单净化 `claude-clean/settings.json` 与 `--settings` 保留宿主认证并屏蔽全局 Hook/插件/MCP 污染，
// 并仅通过内联 `--mcp-config` 与 `${VERDOR_MCP_TOKEN}` 占位符注入会话级 `verdor-mcp-bridge`。
type ClaudeCodeDriver struct {
	proxyMu         sync.RWMutex
	proxyMgr        *netproxy.Manager
	quotaHTTPClient *http.Client
}

// NewClaudeCodeDriver 创建 Claude Code 原生双向 `stream-json` 驱动实例。
func NewClaudeCodeDriver() *ClaudeCodeDriver {
	return &ClaudeCodeDriver{}
}

// SetNetworkProxy 注入或替换守护进程统一网络代理管理器（nil-safe），
// 同步缓存配额探针使用的 ProfileHarness 动态代理 HTTP 客户端。
func (d *ClaudeCodeDriver) SetNetworkProxy(mgr *netproxy.Manager) {
	if d == nil {
		return
	}
	var hc *http.Client
	if mgr != nil {
		hc = mgr.HTTPClient(netproxy.ProfileHarness, claudeQuotaHTTPTimeout)
	}
	d.proxyMu.Lock()
	d.proxyMgr = mgr
	d.quotaHTTPClient = hc
	d.proxyMu.Unlock()
}

func (d *ClaudeCodeDriver) networkProxy() *netproxy.Manager {
	if d == nil {
		return nil
	}
	d.proxyMu.RLock()
	mgr := d.proxyMgr
	d.proxyMu.RUnlock()
	return mgr
}

func (d *ClaudeCodeDriver) quotaClient() *http.Client {
	if d == nil {
		return nil
	}
	d.proxyMu.RLock()
	hc := d.quotaHTTPClient
	d.proxyMu.RUnlock()
	return hc
}

// Kind 返回 [corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE]。
func (d *ClaudeCodeDriver) Kind() corev1.HarnessKind {
	return corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE
}

// ProviderID 返回 Claude Code 的全局唯一规范逻辑助手标识 `"claude-code"`。
func (d *ClaudeCodeDriver) ProviderID() string {
	return "claude-code"
}

// CatalogOrder 返回 Claude Code 在原生分组中的确定性排列顺位。
func (d *ClaudeCodeDriver) CatalogOrder() int {
	return 20
}

// Name 返回当前策略的规范协议标识 `"stream-json"`（实现 [harness.TransportStrategy]）。
func (d *ClaudeCodeDriver) Name() string {
	return claudeProtocolName
}

// CatalogMetadata 返回 Claude Code 在精选目录中的展示元信息（实现 [harness.CatalogMetadataStrategy]）。
func (d *ClaudeCodeDriver) CatalogMetadata() harness.CatalogMetadata {
	return harness.CatalogMetadata{
		DisplayName: "Claude Code",
		Group:       corev1.HarnessGroup_HARNESS_GROUP_NATIVE,
		Tier:        corev1.HarnessCatalogTier_HARNESS_CATALOG_TIER_FEATURED,
		IconKey:     "claude-code",
		InstallHint: "curl -fsSL https://claude.ai/install.sh | bash",
		HomepageURL: "https://docs.anthropic.com/en/docs/claude-code/overview",
	}
}

// Probe 定位本地 `claude` 可执行文件，探测版本号与隔离参数支持情况并返回完整 [corev1.HarnessInfo]。
// 当二进制缺失或探测失败时诚实上报不可用状态与原因，绝不静默降级至其他引擎或 ACP 包装器。
func (d *ClaudeCodeDriver) Probe(ctx context.Context, cfg *contracts.HarnessConfigEntry) *corev1.HarnessInfo {
	meta := d.CatalogMetadata()
	info := &corev1.HarnessInfo{
		Kind:         corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
		Id:           "claude-code",
		DisplayName:  meta.DisplayName,
		Protocol:     claudeProtocolName,
		Group:        meta.Group,
		Tier:         meta.Tier,
		IconKey:      meta.IconKey,
		InstallState: corev1.HarnessInstallState_HARNESS_INSTALL_STATE_NOT_INSTALLED,
		InstallHint:  meta.InstallHint,
		HomepageUrl:  meta.HomepageURL,
		Capabilities: claudeCapabilities(true, true),
	}

	if cfg != nil && !cfg.Enabled {
		info.Available = false
		info.InstallState = corev1.HarnessInstallState_HARNESS_INSTALL_STATE_DISABLED
		info.UnavailableReason = "disabled in daemon settings"
		return info
	}

	binaryPath, err := resolveClaudeBinary(cfg)
	if err != nil {
		info.Available = false
		info.UnavailableReason = err.Error()
		return info
	}

	probeCtx := ctx
	if probeCtx == nil {
		probeCtx = context.Background()
	}
	probeCtx, cancel := context.WithTimeout(probeCtx, claudeProbeTimeout)
	defer cancel()

	var stdout, stderr bytes.Buffer
	probeEnv := enrichedProcessEnv(nil, filepath.Dir(binaryPath))
	cmdPath, cmdArgs := wrapWindowsCmdIfNeeded(binaryPath, []string{"--version"})
	cmd := utility.NewHiddenCommandContext(probeCtx, cmdPath, cmdArgs...)
	cmd.Env = probeEnv
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		reason := fmt.Sprintf("claude --version failed: %v", err)
		if msg := strings.TrimSpace(stderr.String()); msg != "" {
			reason = fmt.Sprintf("%s (%s)", reason, firstLine(msg))
		}
		info.Available = false
		info.UnavailableReason = reason
		return info
	}

	ver := parseCLIVersion(stdout.String())
	if ver == "" {
		ver = parseCLIVersion(stderr.String())
	}
	isoProbe := ProbeClaudeIsolation(probeCtx, binaryPath)
	skillIso := isoProbe.SupportsSettingSources && isoProbe.SupportsSettings && isoProbe.SupportsDisableSlashCommands
	mcpOverride := isoProbe.SupportsMCPConfig && isoProbe.SupportsStrictMCPConfig
	if !isoProbe.Probed {
		// 帮助探测异常时保守降级为不可声明。
		skillIso = false
		mcpOverride = false
	}

	info.Capabilities = claudeCapabilities(skillIso, mcpOverride)
	info.Available = true
	info.Version = ver
	info.InstallState = corev1.HarnessInstallState_HARNESS_INSTALL_STATE_SYSTEM_INSTALLED
	info.InstalledSource = "system"
	info.ResolvedBinary = binaryPath
	info.HasSystemBinary = true
	return info
}

// Warmup 在临时隔离目录启动轻量 `claude` 进程发送 `control_request{subtype:"initialize"}`（带 `--no-session-persistence`），
// 零 Token 消耗获取可用模型、Effort 档位、斜杠命令与认证状态，随后立即回收进程与临时目录（design/0048 §二.3）。
func (d *ClaudeCodeDriver) Warmup(
	ctx context.Context,
	cfg *contracts.HarnessConfigEntry,
	opts map[string]string,
	deps harness.DriverDeps,
) (*contracts.WarmupResult, error) {
	return d.WarmupAccount(ctx, cfg, opts, nil, deps)
}

// WarmupAccount 在指定账号的隔离 CLAUDE_CONFIG_DIR 与 env_profile 上下文中轻量预热 Claude Code（design/0068）。
func (d *ClaudeCodeDriver) WarmupAccount(
	ctx context.Context,
	cfg *contracts.HarnessConfigEntry,
	opts map[string]string,
	account *contracts.ResolvedHarnessAccount,
	deps harness.DriverDeps,
) (*contracts.WarmupResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	accountID := effectiveAccountID("", account)
	binaryPath, err := resolveClaudeBinary(cfg)
	if err != nil {
		return &contracts.WarmupResult{
			HarnessKind:  corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
			ProviderID:   "claude-code",
			AccountID:    accountID,
			Ready:        false,
			ErrorMessage: err.Error(),
		}, nil
	}

	warmupDir, err := os.MkdirTemp("", "verdor-warmup-claude-*")
	if err != nil {
		return nil, fmt.Errorf("claude warmup: create temp dir: %w", err)
	}
	defer func() { _ = os.RemoveAll(warmupDir) }()

	isoProbe := ProbeClaudeIsolation(ctx, binaryPath)
	isoMode := resolveIsolationMode(optionValue(opts, "isolation_mode"), cfg)
	isoBuilder := NewIsolationProfileBuilderFromConfig(deps.Config)
	var isoProfile *ClaudeIsolationProfile
	if isoBuilder != nil {
		isoProfile, err = isoBuilder.BuildClaudeProfile(ClaudeProfileOptions{
			IsolationMode: isoMode,
			Probe:         isoProbe,
			Account:       account,
		})
		if err != nil {
			return nil, fmt.Errorf("claude warmup: build isolation profile: %w", err)
		}
	}

	args := buildClaudeStreamArgs(claudeLaunchConfig{
		IsoProfile:      isoProfile,
		IsoProbe:        isoProbe,
		WarmupNoPersist: true,
	})
	env := buildClaudeProcessEnvWithProxy(d.networkProxy(), binaryPath, isoProfile, account, cfg, opts, nil)

	initCtx, cancel := context.WithTimeout(ctx, claudeWarmupTimeout)
	defer cancel()

	initRes, _, err := runClaudeWarmupInitialize(initCtx, deps.Supervisor, binaryPath, warmupDir, args, env)
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "strict-mcp-config") && isoProfile != nil && isoMode == contracts.HarnessIsolationModeVerdorManaged {
			// 企业托管 MCP 策略拒载 --strict-mcp-config 时去掉该标志安全重试一次。
			retryArgs := stripStrictMCPFlag(args)
			initRes, _, err = runClaudeWarmupInitialize(initCtx, deps.Supervisor, binaryPath, warmupDir, retryArgs, env)
		}
	}
	if err != nil {
		return &contracts.WarmupResult{
			HarnessKind:  corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
			ProviderID:   "claude-code",
			AccountID:    accountID,
			Ready:        false,
			ErrorMessage: err.Error(),
		}, nil
	}

	hasCreds := hasClaudeInitAuth(initRes, isoProfile, cfg, opts) || hasClaudeAccountEnvCredentials(account)
	if !hasCreds {
		return &contracts.WarmupResult{
			HarnessKind:  corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
			ProviderID:   "claude-code",
			AccountID:    accountID,
			Ready:        false,
			AuthRequired: true,
			ErrorMessage: claudeAuthRequiredHint(),
		}, nil
	}

	configuredDefault, configuredModels := extractClaudeConfiguredModelsForRun(isoProfile, account, cfg, opts)
	defaultModel := strings.TrimSpace(optionValue(opts, "model"))
	if defaultModel == "" {
		defaultModel = strings.TrimSpace(configOption(cfg, "model"))
	}
	if defaultModel == "" {
		defaultModel = configuredDefault
	}
	defaultEffort, _ := contracts.ExtractEffortFromHarnessOptions(opts)
	defaultMode := utility.FirstNonBlank(optionValue(opts, "mode"), configPermissionMode(cfg), initRes.CurrentPermissionMode)
	configOpts := buildClaudeConfigOptionsWithConfiguredLocalized(initRes, configuredModels, configuredDefault, defaultModel, utility.FirstNonBlank(defaultEffort, configOption(cfg, "thought_level"), configOption(cfg, "effort")), defaultMode, i18n.LocaleFromContext(ctx))
	return &contracts.WarmupResult{
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
		ProviderID:    "claude-code",
		AccountID:     accountID,
		Ready:         true,
		ConfigOptions: configOpts,
	}, nil
}

// Open 按 `verdor_managed` / `passthrough` 隔离策略准备 `claude-clean` 配置、内联 `--mcp-config` 与沙盒目录，
// 在 [supervisor.ProcessSupervisor] 监管下启动长驻 `claude -p --input-format stream-json --output-format stream-json` 会话，
// 完成 `initialize` 控制握手与配置项水合后返回可用的 [contracts.HarnessSession]。
func (d *ClaudeCodeDriver) Open(
	ctx context.Context,
	opts contracts.OpenSessionOptions,
	cfg *contracts.HarnessConfigEntry,
	deps harness.DriverDeps,
) (contracts.HarnessSession, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	binaryPath, err := resolveClaudeBinary(cfg)
	if err != nil {
		return nil, fmt.Errorf("claude open: %w", err)
	}

	effectiveCWD := strings.TrimSpace(opts.EffectiveCWD)
	if effectiveCWD == "" {
		effectiveCWD = strings.TrimSpace(opts.WorkspaceRoot)
	}
	if effectiveCWD == "" {
		effectiveCWD = "."
	}

	initCtx, cancelInit := withDefaultTimeout(ctx, claudeInitTimeout)
	defer cancelInit()

	isoProbe := ProbeClaudeIsolation(initCtx, binaryPath)
	isoBuilder := NewIsolationProfileBuilderFromConfig(deps.Config)
	isoMode := resolveIsolationMode(opts.IsolationMode, cfg)
	var isoProfile *ClaudeIsolationProfile
	if isoBuilder != nil {
		isoProfile, err = isoBuilder.BuildClaudeProfile(ClaudeProfileOptions{
			IsolationMode:         isoMode,
			Probe:                 isoProbe,
			MCPBridge:             opts.MCPBridge,
			Account:               opts.AccountRuntime,
			NativeExternalPlugins: opts.NativeExternalPlugins,
		})
		if err != nil {
			return nil, fmt.Errorf("claude open: isolation profile: %w", err)
		}
	}

	homeDir := ""
	if isoBuilder != nil {
		homeDir = isoBuilder.HomeDir()
	}
	if homeDir == "" {
		homeDir, _ = os.UserHomeDir()
	}

	addDirs := mergeAllowedDirs(
		opts.SandboxAllowedPaths,
		parseListOption(configOption(cfg, "add_dir")),
		parseListOption(optionValue(opts.HarnessOptions, "add_dir")),
	)
	skillsSummary := ""
	if opts.MCPBridge != nil {
		skillsSummary = opts.SkillsSummary
	}
	effectiveSysPrompt := composeEffectiveSystemPrompt(opts.Instruction.Content, opts.RegisteredReposSummary, skillsSummary)

	extSessionID := strings.TrimSpace(opts.ExternalSessionID)
	resumeMode := extSessionID != ""
	if !resumeMode {
		extSessionID = uuid.NewString()
	}

	configuredDefault, configuredModels := extractClaudeConfiguredModelsForRun(isoProfile, opts.AccountRuntime, cfg, opts.HarnessOptions)
	initialModel := utility.FirstNonBlank(optionValue(opts.HarnessOptions, "model"), opts.ModelID, configOption(cfg, "model"), configuredDefault)
	explicitMode, _ := contracts.ExtractPermissionModeFromHarnessOptions(opts.HarnessOptions)
	initialMode := utility.FirstNonBlank(explicitMode, configPermissionMode(cfg), "default")
	explicitThought, _ := contracts.ExtractEffortFromHarnessOptions(opts.HarnessOptions)
	initialThought := utility.FirstNonBlank(explicitThought, configOption(cfg, "thought_level"), configOption(cfg, "effort"), "medium")

	sup := deps.Supervisor
	if sup == nil {
		sup, err = supervisor.NewProcessSupervisor("", "claude-fallback")
		if err != nil {
			return nil, fmt.Errorf("claude open: init fallback supervisor: %w", err)
		}
	}

	launchCfg := claudeLaunchConfig{
		BinaryPath:             binaryPath,
		EffectiveCWD:           effectiveCWD,
		WorkspaceRoot:          strings.TrimSpace(opts.WorkspaceRoot),
		HomeDir:                homeDir,
		SessionID:              opts.SessionID,
		ExternalSessionID:      extSessionID,
		ResumeExisting:         resumeMode,
		IsoMode:                isoMode,
		IsoProfile:             isoProfile,
		IsoProbe:               isoProbe,
		AddDirs:                addDirs,
		AppendSystemPrompt:     effectiveSysPrompt,
		InitialModel:           initialModel,
		InitialMode:            initialMode,
		InitialThought:         initialThought,
		ConfiguredModels:       configuredModels,
		ConfiguredDefaultModel: configuredDefault,
		MCPBridge:              opts.MCPBridge,
		Account:                opts.AccountRuntime,
		Cfg:                    cfg,
		Opts:                   opts.HarnessOptions,
		ProxyMgr:               d.networkProxy(),
	}

	sess := newClaudeSession(sup, launchCfg)
	if err := sess.startAndInitialize(initCtx, false); err != nil {
		// 若宿主企业托管策略禁止 --strict-mcp-config，降级移除该标志安全重试一次并向界面发出提示。
		if strings.Contains(strings.ToLower(err.Error()), "strict-mcp-config") && isoMode == contracts.HarnessIsolationModeVerdorManaged {
			_ = sess.Close(context.Background())
			launchCfg.SkipStrictMCP = true
			sess = newClaudeSession(sup, launchCfg)
			if retryErr := sess.startAndInitialize(initCtx, false); retryErr != nil {
				_ = sess.Close(context.Background())
				return nil, retryErr
			}
			sess.emitter.EmitNotice("warning", "claude_strict_mcp_fallback", "宿主机存在企业托管 MCP 策略，已跳过 --strict-mcp-config 并保留受管认证与桥接配置")
			return sess, nil
		}
		_ = sess.Close(context.Background())
		return nil, err
	}

	return sess, nil
}

// PurgeExternalSession 实现 [contracts.HarnessStoragePurger]，安全删除 Claude 本地会话 `.jsonl` 文件、
// `file-history/<ext_sid>/` 与 `session-env/<ext_sid>/`（严格使用 `os.Lstat` 拒绝符号链接穿越，幂等返回 nil）。
func (d *ClaudeCodeDriver) PurgeExternalSession(_ context.Context, target contracts.HarnessStoragePurgeTarget) error {
	extID := strings.TrimSpace(target.ExternalSessionID)
	extPath := strings.TrimSpace(target.ExternalSessionPath)

	var prof struct {
		EffectiveCWD  string `json:"effective_cwd"`
		WorkspaceRoot string `json:"workspace_root"`
		HomeDir       string `json:"home_dir"`
	}
	if trimmed := strings.TrimSpace(target.LaunchProfileJSON); trimmed != "" && trimmed != "{}" {
		_ = json.Unmarshal([]byte(trimmed), &prof)
	}
	homeDir := strings.TrimSpace(prof.HomeDir)
	if homeDir == "" {
		homeDir, _ = os.UserHomeDir()
	}

	var errs []error
	if extPath != "" {
		if err := removeClaudeRegularFileNoSymlink(extPath); err != nil {
			errs = append(errs, err)
		}
	}

	if extID != "" {
		safeID, err := validateSafeClaudeSessionID(extID)
		if err != nil {
			return err
		}
		if homeDir != "" {
			for _, dir := range claudeProjectCandidateDirs(homeDir, prof.EffectiveCWD, prof.WorkspaceRoot) {
				if dirInfo, dErr := os.Lstat(dir); dErr == nil && dirInfo.IsDir() && dirInfo.Mode()&os.ModeSymlink == 0 {
					cand := filepath.Join(dir, safeID+".jsonl")
					if rmErr := removeClaudeRegularFileNoSymlink(cand); rmErr != nil {
						errs = append(errs, rmErr)
					}
				}
			}
			// 若未提供 EffectiveCWD（极端冷态孤儿记录），按项目根目录单层扫瞄匹配 <safeID>.jsonl。
			if strings.TrimSpace(prof.EffectiveCWD) == "" && strings.TrimSpace(prof.WorkspaceRoot) == "" {
				projectsRoot := filepath.Join(homeDir, ".claude", "projects")
				if entries, rErr := os.ReadDir(projectsRoot); rErr == nil {
					for _, ent := range entries {
						if !ent.IsDir() || ent.Type()&os.ModeSymlink != 0 {
							continue
						}
						cand := filepath.Join(projectsRoot, ent.Name(), safeID+".jsonl")
						if rmErr := removeClaudeRegularFileNoSymlink(cand); rmErr != nil {
							errs = append(errs, rmErr)
						}
					}
				}
			}
			for _, sub := range []string{"file-history", "session-env"} {
				subRoot := filepath.Join(homeDir, ".claude", sub)
				if st, sErr := os.Lstat(subRoot); sErr == nil && st.IsDir() && st.Mode()&os.ModeSymlink == 0 {
					targetDir := filepath.Join(subRoot, safeID)
					if rmErr := removeSubtreeInsideProfileNoFollow(subRoot, targetDir); rmErr != nil {
						errs = append(errs, rmErr)
					}
				}
			}
		}
	}
	return errors.Join(errs...)
}

// ==============================
// 私有探测、Warmup 握手与环境构造辅助
// ==============================

const (
	claudeProtocolName         = "stream-json"
	claudeProbeTimeout         = 5 * time.Second
	claudeWarmupTimeout        = 15 * time.Second
	claudeInitTimeout          = 20 * time.Second
	claudeGracefulCloseTimeout = 500 * time.Millisecond
	claudeInterruptWaitTimeout = 3 * time.Second
)

var (
	_ harness.Driver                  = (*ClaudeCodeDriver)(nil)
	_ harness.ProviderIDDriver        = (*ClaudeCodeDriver)(nil)
	_ harness.CatalogOrderDriver      = (*ClaudeCodeDriver)(nil)
	_ harness.CatalogMetadataStrategy = (*ClaudeCodeDriver)(nil)
	_ harness.TransportStrategy       = (*ClaudeCodeDriver)(nil)
	_ harness.WarmupDriver            = (*ClaudeCodeDriver)(nil)
	_ harness.WarmupStrategy          = (*ClaudeCodeDriver)(nil)
	_ harness.QuotaProbeDriver        = (*ClaudeCodeDriver)(nil)
	_ contracts.HarnessStoragePurger  = (*ClaudeCodeDriver)(nil)
)

func claudeCapabilities(supportsSkillIso, supportsMCPOverride bool) *corev1.HarnessCapabilities {
	return &corev1.HarnessCapabilities{
		SupportsStreaming:            true,
		SupportsToolApproval:         true,
		SupportsApprovalRewrite:      true,
		SupportsStructuredUiPrompt:   true,
		SupportsMcpOverride:          supportsMCPOverride,
		SupportsSkillIsolation:       supportsSkillIso,
		SupportsSessionResume:        true,
		SupportsSessionFork:          true,
		SupportsConversationRollback: true,
		SupportsSteer:                false,
		SupportsFollowUp:             false,
		SupportsQueueControl:         false,
		SupportsCheckpointUndo:            false,
		UsesCoreModelCatalog:              false,
		SupportsCrossProviderContinuation: false,
		SupportsNativeModelSwitch:         true,
		PromptImageCapability:             corev1.PromptImageCapability_PROMPT_IMAGE_CAPABILITY_SUPPORTED,
	}
}

func resolveClaudeBinary(cfg *contracts.HarnessConfigEntry) (string, error) {
	if cfg != nil {
		if explicit := strings.TrimSpace(cfg.BinaryPath); explicit != "" {
			resolved, err := resolveExecutable(explicit)
			if err != nil {
				return "", fmt.Errorf("configured claude binary %q is unavailable: %w", explicit, err)
			}
			return resolved, nil
		}
		if optBin := configOption(cfg, "binary_path"); optBin != "" {
			resolved, err := resolveExecutable(optBin)
			if err != nil {
				return "", fmt.Errorf("configured claude binary %q is unavailable: %w", optBin, err)
			}
			return resolved, nil
		}
	}
	var extra []string
	if home, err := os.UserHomeDir(); err == nil && strings.TrimSpace(home) != "" {
		extra = append(extra, filepath.Join(home, ".local", "bin", "claude"))
	}
	found, err := findCommandWithFallback("claude", extra...)
	if err != nil {
		return "", fmt.Errorf("claude executable not found in PATH: %w", err)
	}
	return found, nil
}

type claudeLaunchConfig struct {
	BinaryPath         string
	EffectiveCWD       string
	WorkspaceRoot      string
	HomeDir            string
	SessionID          string
	ExternalSessionID  string
	ResumeExisting     bool
	IsoMode            string
	IsoProfile         *ClaudeIsolationProfile
	IsoProbe           ClaudeIsolationProbe
	AddDirs            []string
	AppendSystemPrompt string
	InitialModel           string
	InitialMode            string
	InitialThought         string
	ConfiguredModels       []config.ClaudeConfiguredModel
	ConfiguredDefaultModel string
	MCPBridge              *contracts.MCPBridgeSpec
	Account            *contracts.ResolvedHarnessAccount
	Cfg                *contracts.HarnessConfigEntry
	Opts               map[string]string
	ProxyMgr           *netproxy.Manager
	WarmupNoPersist    bool
	SkipStrictMCP      bool
}

func buildClaudeStreamArgs(cfg claudeLaunchConfig) []string {
	args := []string{
		"-p",
		"--input-format", "stream-json",
		"--output-format", "stream-json",
		"--verbose",
	}
	if cfg.WarmupNoPersist {
		if cfg.IsoProbe.SupportsNoSessionPersistence || !cfg.IsoProbe.Probed {
			args = append(args, "--no-session-persistence")
		}
	} else {
		if cfg.IsoProbe.SupportsPermissionPromptTool || !cfg.IsoProbe.Probed {
			args = append(args, "--permission-prompt-tool", "stdio")
		}
		if cfg.IsoProbe.SupportsIncludePartialMessage || !cfg.IsoProbe.Probed {
			args = append(args, "--include-partial-messages")
		}
		if cfg.IsoProbe.SupportsPromptSuggestions {
			args = append(args, "--prompt-suggestions")
		}
		if cfg.IsoProbe.SupportsReplayUserMessages || !cfg.IsoProbe.Probed {
			args = append(args, "--replay-user-messages")
		}
		if cfg.IsoProbe.SupportsForwardSubagentText || !cfg.IsoProbe.Probed {
			args = append(args, "--forward-subagent-text")
		}
	}

	if cfg.IsoProfile != nil && cfg.IsoProfile.Mode == contracts.HarnessIsolationModeVerdorManaged {
		for _, a := range cfg.IsoProfile.BaseArgs {
			if cfg.SkipStrictMCP && a == "--strict-mcp-config" {
				continue
			}
			args = append(args, a)
		}
	}

	if cfg.IsoProfile != nil && cfg.IsoProfile.InlineMCPConfigJSON != "" {
		if cfg.IsoProbe.SupportsMCPConfig || !cfg.IsoProbe.Probed {
			args = append(args, "--mcp-config", cfg.IsoProfile.InlineMCPConfigJSON)
		}
	}

	if !cfg.WarmupNoPersist {
		if cfg.ResumeExisting && strings.TrimSpace(cfg.ExternalSessionID) != "" {
			args = append(args, "--resume", strings.TrimSpace(cfg.ExternalSessionID))
		} else if strings.TrimSpace(cfg.ExternalSessionID) != "" {
			args = append(args, "--session-id", strings.TrimSpace(cfg.ExternalSessionID))
		}
		if m := strings.TrimSpace(cfg.InitialModel); m != "" {
			args = append(args, "--model", m)
		}
		if mappedMode := mapVerdorModeToClaude(cfg.InitialMode); mappedMode != "" && mappedMode != "default" {
			if cfg.IsoProbe.SupportsPermissionMode || !cfg.IsoProbe.Probed {
				args = append(args, "--permission-mode", mappedMode)
			}
		}
		if len(cfg.AddDirs) > 0 && (cfg.IsoProbe.SupportsAddDir || !cfg.IsoProbe.Probed) {
			args = append(args, "--add-dir")
			args = append(args, cfg.AddDirs...)
		}
	}

	if cfg.Cfg != nil {
		if extra := parseArgsOption(configOption(cfg.Cfg, "args")); len(extra) > 0 {
			args = append(args, extra...)
		}
	}
	if len(cfg.Opts) > 0 {
		if extra := parseArgsOption(optionValue(cfg.Opts, "extra_args")); len(extra) > 0 {
			args = append(args, extra...)
		}
	}
	return args
}

func buildClaudeProcessEnv(
	binaryPath string,
	cfg *contracts.HarnessConfigEntry,
	opts map[string]string,
	mcpSpec *contracts.MCPBridgeSpec,
) []string {
	return buildClaudeProcessEnvWithAccount(binaryPath, nil, nil, cfg, opts, mcpSpec)
}

func buildClaudeProcessEnvWithAccount(
	binaryPath string,
	isoProfile *ClaudeIsolationProfile,
	account *contracts.ResolvedHarnessAccount,
	cfg *contracts.HarnessConfigEntry,
	opts map[string]string,
	mcpSpec *contracts.MCPBridgeSpec,
) []string {
	return buildClaudeProcessEnvWithProxy(nil, binaryPath, isoProfile, account, cfg, opts, mcpSpec)
}

func buildClaudeProcessEnvWithProxy(
	proxyMgr *netproxy.Manager,
	binaryPath string,
	isoProfile *ClaudeIsolationProfile,
	account *contracts.ResolvedHarnessAccount,
	cfg *contracts.HarnessConfigEntry,
	opts map[string]string,
	mcpSpec *contracts.MCPBridgeSpec,
) []string {
	env := buildProcessEnvWithProxy(proxyMgr, cfg, opts)
	env = enrichedProcessEnv(env, filepath.Dir(binaryPath))
	if isoProfile != nil && strings.TrimSpace(isoProfile.ClaudeConfigDir) != "" {
		env = setProcessEnvKey(env, "CLAUDE_CONFIG_DIR", strings.TrimSpace(isoProfile.ClaudeConfigDir))
	} else if isManagedNonDefaultAccount(account) {
		env = setProcessEnvKey(env, "CLAUDE_CONFIG_DIR", strings.TrimSpace(account.IsolatedDir))
	}
	env = applyAccountEnv(env, account)
	if mcpSpec != nil && strings.TrimSpace(mcpSpec.Token) != "" {
		env = setProcessEnvKey(env, contracts.EnvMCPBridgeToken, strings.TrimSpace(mcpSpec.Token))
	}
	return netproxy.FinalizeChildEnv(env)
}

func extractClaudeConfiguredModelsForRun(
	isoProfile *ClaudeIsolationProfile,
	account *contracts.ResolvedHarnessAccount,
	cfg *contracts.HarnessConfigEntry,
	opts map[string]string,
) (string, []config.ClaudeConfiguredModel) {
	var sanitized map[string]any
	if isoProfile != nil {
		sanitized = isoProfile.SanitizedSettings
	}
	envOverlay := make(map[string]string)
	addEnvMap := func(m map[string]string) {
		for k, v := range m {
			trimmedV := strings.TrimSpace(v)
			if trimmedV == "" {
				continue
			}
			if strings.HasPrefix(k, "env.") {
				envOverlay[strings.TrimPrefix(k, "env.")] = trimmedV
			} else if strings.HasPrefix(k, "env_") {
				envOverlay[strings.TrimPrefix(k, "env_")] = trimmedV
			}
		}
	}
	if cfg != nil {
		addEnvMap(cfg.Options)
	}
	addEnvMap(opts)
	if account != nil {
		for k, v := range account.Env {
			if trimmedV := strings.TrimSpace(v); trimmedV != "" {
				envOverlay[strings.TrimSpace(k)] = trimmedV
			}
		}
	}
	includeProcessEnv := !isManagedNonDefaultAccount(account)
	return config.ExtractClaudeConfiguredModels(sanitized, envOverlay, includeProcessEnv)
}

func stripStrictMCPFlag(args []string) []string {
	out := make([]string, 0, len(args))
	for _, a := range args {
		if a == "--strict-mcp-config" {
			continue
		}
		out = append(out, a)
	}
	return out
}

func runClaudeWarmupInitialize(
	ctx context.Context,
	sup *supervisor.ProcessSupervisor,
	binaryPath string,
	workDir string,
	args []string,
	env []string,
) (*claudeInitializeResult, string, error) {
	if sup == nil {
		var err error
		sup, err = supervisor.NewProcessSupervisor("", "claude-warmup")
		if err != nil {
			return nil, "", err
		}
	}
	stdinR, stdinW, err := os.Pipe()
	if err != nil {
		return nil, "", err
	}
	stdoutR, stdoutW, err := os.Pipe()
	if err != nil {
		_ = stdinR.Close()
		_ = stdinW.Close()
		return nil, "", err
	}
	stderrR, stderrW, err := os.Pipe()
	if err != nil {
		_ = stdinR.Close()
		_ = stdinW.Close()
		_ = stdoutR.Close()
		_ = stdoutW.Close()
		return nil, "", err
	}

	cmdPath, wrappedArgs := wrapWindowsCmdIfNeeded(binaryPath, args)
	mp, err := sup.StartCommand(nil, supervisor.ProcessSpec{
		Name:    cmdPath,
		Args:    wrappedArgs,
		Dir:     workDir,
		Env:     env,
		Stdin:   stdinR,
		Stdout:  stdoutW,
		Stderr:  stderrW,
		Scope:   "harness",
		Label:   "claude-warmup",
		WithTTY: false,
	})
	_ = stdinR.Close()
	_ = stdoutW.Close()
	_ = stderrW.Close()
	if err != nil {
		_ = stdinW.Close()
		_ = stdoutR.Close()
		_ = stderrR.Close()
		return nil, "", fmt.Errorf("claude warmup start: %w", err)
	}

	stderrTail := newTailBuffer(defaultStderrTailBytes)
	stderrDone := make(chan struct{})
	go func() {
		defer close(stderrDone)
		buf := make([]byte, 4096)
		for {
			n, rErr := stderrR.Read(buf)
			if n > 0 {
				_, _ = stderrTail.Write(buf[:n])
			}
			if rErr != nil {
				return
			}
		}
	}()

	reqID := "warmup-init-1"
	reqPayload := claudeOutboundControlRequest{
		Type:      "control_request",
		RequestID: reqID,
		Request:   map[string]string{"subtype": "initialize"},
	}
	rawReq, _ := json.Marshal(reqPayload)
	rawReq = append(rawReq, '\n')
	if _, wErr := stdinW.Write(rawReq); wErr != nil {
		_ = stdinW.Close()
		_ = mp.Kill()
		_ = stdoutR.Close()
		_ = stderrR.Close()
		<-stderrDone
		return nil, stderrTail.String(), fmt.Errorf("claude warmup write initialize: %w", wErr)
	}

	type initOutcome struct {
		res *claudeInitializeResult
		err error
	}
	ch := make(chan initOutcome, 1)
	go func() {
		br := bufio.NewReaderSize(stdoutR, 32*1024)
		for {
			line, lErr := br.ReadBytes('\n')
			trimmed := bytes.TrimSpace(line)
			if len(trimmed) > 0 {
				var frame claudeInboundFrame
				if json.Unmarshal(trimmed, &frame) == nil && frame.Type == "control_response" && frame.Response != nil && frame.Response.RequestID == reqID {
					if frame.Response.Subtype != "success" {
						ch <- initOutcome{err: fmt.Errorf("claude initialize rejected: %s", frame.Response.Error)}
						return
					}
					var parsed claudeInitializeResult
					if len(frame.Response.Response) > 0 {
						if uErr := json.Unmarshal(frame.Response.Response, &parsed); uErr != nil {
							ch <- initOutcome{err: fmt.Errorf("decode claude initialize payload: %w", uErr)}
							return
						}
					}
					ch <- initOutcome{res: &parsed}
					return
				}
			}
			if lErr != nil {
				ch <- initOutcome{err: fmt.Errorf("claude warmup stream closed before initialize response: %w", lErr)}
				return
			}
		}
	}()

	var out initOutcome
	select {
	case out = <-ch:
	case <-ctx.Done():
		out.err = fmt.Errorf("claude warmup timed out: %w", ctx.Err())
	}

	_ = stdinW.Close()
	waitCtx, cancelWait := context.WithTimeout(context.Background(), claudeGracefulCloseTimeout)
	waitDone := make(chan struct{})
	go func() {
		defer close(waitDone)
		_ = mp.Wait()
	}()
	select {
	case <-waitDone:
	case <-waitCtx.Done():
		_ = mp.Kill()
		<-waitDone
	}
	cancelWait()
	_ = stdoutR.Close()
	_ = stderrR.Close()
	<-stderrDone

	if out.err != nil {
		tail := strings.TrimSpace(stderrTail.String())
		if tail != "" {
			return nil, tail, fmt.Errorf("%w (stderr: %s)", out.err, tail)
		}
		return nil, "", out.err
	}
	return out.res, stderrTail.String(), nil
}

func hasClaudeInitAuth(initRes *claudeInitializeResult, isoProfile *ClaudeIsolationProfile, cfg *contracts.HarnessConfigEntry, opts map[string]string) bool {
	if initRes != nil && initRes.Account != nil {
		src := strings.TrimSpace(initRes.Account.TokenSource)
		if src != "" && !strings.EqualFold(src, "none") {
			return true
		}
	}
	if isoProfile != nil && isoProfile.HasEnvAuth {
		return true
	}
	for _, m := range []map[string]string{opts} {
		for _, k := range []string{"env.ANTHROPIC_API_KEY", "env_ANTHROPIC_API_KEY", "env.ANTHROPIC_AUTH_TOKEN", "env_ANTHROPIC_AUTH_TOKEN", "env.CLAUDE_CODE_OAUTH_TOKEN", "env_CLAUDE_CODE_OAUTH_TOKEN"} {
			if strings.TrimSpace(m[k]) != "" {
				return true
			}
		}
	}
	if cfg != nil {
		for _, k := range []string{"env.ANTHROPIC_API_KEY", "env_ANTHROPIC_API_KEY", "env.ANTHROPIC_AUTH_TOKEN", "env_ANTHROPIC_AUTH_TOKEN", "env.CLAUDE_CODE_OAUTH_TOKEN", "env_CLAUDE_CODE_OAUTH_TOKEN"} {
			if strings.TrimSpace(cfg.Options[k]) != "" {
				return true
			}
		}
	}
	return false
}

func claudeAuthRequiredHint() string {
	return "Claude Code 尚未登录或未配置 API 密钥，请在终端运行 `claude auth login` 完成认证，或在环境设置中配置 ANTHROPIC_API_KEY / ANTHROPIC_AUTH_TOKEN。"
}

func removeClaudeRegularFileNoSymlink(target string) error {
	trimmed := strings.TrimSpace(target)
	if trimmed == "" {
		return nil
	}
	info, err := os.Lstat(trimmed)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("refusing to purge symlinked claude session file %q", trimmed)
	}
	if info.IsDir() {
		return fmt.Errorf("refusing to purge directory %q as claude session file", trimmed)
	}
	if err := os.Remove(trimmed); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}
