package external

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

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
// 导出 OpenAI Codex 原生驱动（design/0049）
// ==============================

// CodexDriver 通过 OpenAI Codex CLI 原生 JSON-RPC 2.0 服务端协议（`codex app-server --stdio`）
// 实现 [harness.Driver]、[harness.TransportStrategy]、[harness.WarmupDriver]、
// [harness.PoolInvalidatableDriver]、[harness.PoolStatsDriver]、[harness.PoolHealthDriver] 与 [contracts.HarnessStoragePurger]。
//
// 本驱动严格遵守 design/0046 与 design/0049 红线：绝不进入统一 ACP 池；
// 内部通过按隔离桶复用的 [codexMuxPool] 承载单进程多 Thread 并发执行，并强制将 `MCPBridgeTokenHash`
// 纳入分桶键，杜绝跨会话 `VERDOR_MCP_TOKEN` 串号或连坐 401。
type CodexDriver struct {
	cfg      contracts.ConfigManager
	proxyMgr atomic.Pointer[netproxy.Manager]
	poolOnce sync.Once
	pool     *codexMuxPool
}

// SetNetworkProxy 注入或替换守护进程统一网络代理管理器（nil-safe）。
func (d *CodexDriver) SetNetworkProxy(mgr *netproxy.Manager) {
	if d == nil {
		return
	}
	d.proxyMgr.Store(mgr)
}

func (d *CodexDriver) networkProxy() *netproxy.Manager {
	if d == nil {
		return nil
	}
	return d.proxyMgr.Load()
}

// NewCodexDriver 创建 OpenAI Codex 原生 `app-server` 驱动实例。
func NewCodexDriver() *CodexDriver {
	return &CodexDriver{}
}

// NewCodexDriverWithConfig 创建绑定 [contracts.ConfigManager] 的 OpenAI Codex 原生驱动，
// 确保后台清理外部会话（PurgeExternalSession）使用当前隔离运行时根而非穿透宿主机 ~/.verdor。
func NewCodexDriverWithConfig(cfg contracts.ConfigManager) *CodexDriver {
	return &CodexDriver{cfg: cfg}
}

func (d *CodexDriver) muxPool() *codexMuxPool {
	d.poolOnce.Do(func() {
		d.pool = newCodexMuxPool()
	})
	return d.pool
}

// Kind 返回 [corev1.HarnessKind_HARNESS_KIND_CODEX]。
func (d *CodexDriver) Kind() corev1.HarnessKind {
	return corev1.HarnessKind_HARNESS_KIND_CODEX
}

// ProviderID 返回 Codex 的全局唯一规范逻辑助手标识 `"codex"`。
func (d *CodexDriver) ProviderID() string {
	return "codex"
}

// CatalogOrder 返回 Codex 在原生分组中的确定性排列顺位。
func (d *CodexDriver) CatalogOrder() int {
	return 30
}

// Name 返回当前策略的规范协议标识 `"app-server"`（实现 [harness.TransportStrategy]）。
func (d *CodexDriver) Name() string {
	return codexProtocolName
}

// CatalogMetadata 返回 Codex 在精选目录中的展示元信息（实现 [harness.CatalogMetadataStrategy]）。
func (d *CodexDriver) CatalogMetadata() harness.CatalogMetadata {
	return harness.CatalogMetadata{
		DisplayName: "Codex",
		Group:       corev1.HarnessGroup_HARNESS_GROUP_NATIVE,
		Tier:        corev1.HarnessCatalogTier_HARNESS_CATALOG_TIER_FEATURED,
		IconKey:     "codex",
		InstallHint: "npm install -g @openai/codex",
		HomepageURL: "https://github.com/openai/codex",
	}
}

// InvalidatePool 标记共享连接池所有桶为 draining，停止接纳新线程并在空闲后安全淘汰。
func (d *CodexDriver) InvalidatePool() {
	if d == nil {
		return
	}
	d.muxPool().InvalidateAll()
}

// InvalidateAccountPool 仅精准驱逐归属指定 accountID 的 Codex 复用连接桶，绝不波及同引擎其他账号（design/0068）。
func (d *CodexDriver) InvalidateAccountPool(accountID string) {
	if d == nil {
		return
	}
	d.muxPool().InvalidateAccount(accountID)
}

// ClosePool 优雅关闭 Codex 共享连接池内的全部子进程。
func (d *CodexDriver) ClosePool(ctx context.Context) error {
	if d == nil {
		return nil
	}
	return d.muxPool().Close(ctx)
}

// LivePooledProcessCount 返回当前 Codex 连接池中存活的外部 OS 进程数。
func (d *CodexDriver) LivePooledProcessCount() int {
	if d == nil {
		return 0
	}
	return d.muxPool().LiveProcessCount()
}

// EvictIdlePooledProcesses 回收空置超时的 Codex 共享进程。
func (d *CodexDriver) EvictIdlePooledProcesses(ctx context.Context, idleTTL time.Duration, forceCount int) int {
	if d == nil {
		return 0
	}
	return d.muxPool().EvictIdle(ctx, idleTTL, forceCount)
}

// InspectAndReclaimPooledFDs 巡检共享 Codex 子进程的打开文件描述符水位并回收超标空桶。
func (d *CodexDriver) InspectAndReclaimPooledFDs(ctx context.Context, softMaxFDs int) []contracts.PooledProcessFDStatus {
	if d == nil {
		return nil
	}
	return d.muxPool().InspectAndReclaimFDs(ctx, softMaxFDs)
}

// ForceClosePooledProcess 强制关闭指定 processKey 对应的失控 Codex 子进程。
func (d *CodexDriver) ForceClosePooledProcess(ctx context.Context, processKey string) bool {
	if d == nil {
		return false
	}
	return d.muxPool().ForceCloseProcess(ctx, processKey)
}

// SnapshotLiveHarnessPools 实现 [contracts.HarnessRuntimeSnapshotProvider]，
// 锁外导出当前 Codex 复用连接池中全部存活连接的只读快照（design/0101）。
func (d *CodexDriver) SnapshotLiveHarnessPools() []contracts.PooledHarnessSnapshot {
	if d == nil {
		return nil
	}
	return d.muxPool().SnapshotPools()
}

var _ contracts.HarnessRuntimeSnapshotProvider = (*CodexDriver)(nil)

// Probe 定位本机 `codex` 二进制，探测版本号与 `app-server` 能力并返回完整 [corev1.HarnessInfo]。
func (d *CodexDriver) Probe(ctx context.Context, cfg *contracts.HarnessConfigEntry) *corev1.HarnessInfo {
	meta := d.CatalogMetadata()
	info := &corev1.HarnessInfo{
		Kind:         corev1.HarnessKind_HARNESS_KIND_CODEX,
		Id:           "codex",
		DisplayName:  meta.DisplayName,
		Protocol:     codexProtocolName,
		Group:        meta.Group,
		Tier:         meta.Tier,
		IconKey:      meta.IconKey,
		InstallState: corev1.HarnessInstallState_HARNESS_INSTALL_STATE_NOT_INSTALLED,
		InstallHint:  meta.InstallHint,
		HomepageUrl:  meta.HomepageURL,
		Capabilities: codexCapabilities(true, true),
	}

	if cfg != nil && !cfg.Enabled {
		info.Available = false
		info.InstallState = corev1.HarnessInstallState_HARNESS_INSTALL_STATE_DISABLED
		info.UnavailableReason = "disabled in daemon settings"
		return info
	}

	binaryPath, err := resolveCodexBinary(cfg)
	if err != nil {
		info.Available = false
		info.UnavailableReason = err.Error()
		return info
	}

	probeCtx := ctx
	if probeCtx == nil {
		probeCtx = context.Background()
	}
	probeCtx, cancel := context.WithTimeout(probeCtx, codexProbeTimeout)
	defer cancel()

	var stdout, stderr bytes.Buffer
	probeEnv := enrichedProcessEnv(nil, filepath.Dir(binaryPath))
	cmdPath, cmdArgs := wrapWindowsCmdIfNeeded(binaryPath, []string{"--version"})
	cmd := utility.NewHiddenCommandContext(probeCtx, cmdPath, cmdArgs...)
	cmd.Env = probeEnv
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		reason := fmt.Sprintf("codex --version failed: %v", err)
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
	isoProbe := ProbeCodexIsolation(probeCtx, binaryPath)
	skillIso := true
	mcpOv := isoProbe.SupportsConfigFlag || !isoProbe.Probed

	info.Capabilities = codexCapabilities(skillIso, mcpOv)
	info.Available = true
	info.Version = ver
	info.InstallState = corev1.HarnessInstallState_HARNESS_INSTALL_STATE_SYSTEM_INSTALLED
	info.InstalledSource = "system"
	info.ResolvedBinary = binaryPath
	info.HasSystemBinary = true
	return info
}

// Warmup 在临时隔离目录启动轻量 `codex app-server --stdio`，按序执行 `initialize` → `initialized` →
// `model/list` + `account/read`，零 Token 消耗获取实时模型、推理档位与登录态（design/0049 §二.3）。
func (d *CodexDriver) Warmup(
	ctx context.Context,
	cfg *contracts.HarnessConfigEntry,
	opts map[string]string,
	deps harness.DriverDeps,
) (*contracts.WarmupResult, error) {
	return d.WarmupAccount(ctx, cfg, opts, nil, deps)
}

// WarmupAccount 在指定账号隔离上下文中轻量预热 Codex 实时模型与认证态（design/0068）。
func (d *CodexDriver) WarmupAccount(
	ctx context.Context,
	cfg *contracts.HarnessConfigEntry,
	opts map[string]string,
	account *contracts.ResolvedHarnessAccount,
	deps harness.DriverDeps,
) (*contracts.WarmupResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	binaryPath, err := resolveCodexBinary(cfg)
	if err != nil {
		return &contracts.WarmupResult{
			HarnessKind:  corev1.HarnessKind_HARNESS_KIND_CODEX,
			ProviderID:   "codex",
			AccountID:    effectiveAccountID("", account),
			Ready:        false,
			ErrorMessage: err.Error(),
		}, nil
	}

	warmupDir, err := os.MkdirTemp("", "verdor-warmup-codex-*")
	if err != nil {
		return nil, fmt.Errorf("codex warmup: create temp dir: %w", err)
	}
	defer func() { _ = os.RemoveAll(warmupDir) }()

	isoMode := resolveIsolationMode(optionValue(opts, "isolation_mode"), cfg)
	isoBuilder := NewIsolationProfileBuilderFromConfig(deps.Config)
	var isoProfile *CodexIsolationProfile
	if isManagedNonDefaultAccount(account) {
		if isoBuilder != nil {
			isoProfile, err = isoBuilder.BuildCodexProfile(CodexProfileOptions{
				IsolationMode: isoMode,
				Account:       account,
			})
			if err != nil {
				return nil, fmt.Errorf("codex warmup: build account isolation profile: %w", err)
			}
		}
	} else if isoBuilder != nil {
		customHome := ""
		if isoMode == contracts.HarnessIsolationModeVerdorManaged {
			customHome = filepath.Join(warmupDir, "codex-home")
		}
		isoProfile, err = isoBuilder.BuildCodexProfile(CodexProfileOptions{
			IsolationMode: isoMode,
			CustomHomeDir: customHome,
		})
		if err != nil {
			return nil, fmt.Errorf("codex warmup: build isolation profile: %w", err)
		}
	}

	args := buildCodexAppServerArgs(isoProfile, cfg, opts)
	env := buildCodexProcessEnvWithProxy(d.networkProxy(), binaryPath, isoProfile, account, cfg, opts, nil)

	initCtx, cancel := context.WithTimeout(ctx, codexWarmupTimeout)
	defer cancel()

	conn, err := startAndInitializeCodexMuxConn(initCtx, codexLaunchSpec{
		BinaryPath: binaryPath,
		WorkDir:    warmupDir,
		Args:       args,
		Env:        env,
		SessionID:  "warmup-codex",
		Supervisor: deps.Supervisor,
	}, "warmup", nil)
	if err != nil {
		return &contracts.WarmupResult{
			HarnessKind:  corev1.HarnessKind_HARNESS_KIND_CODEX,
			ProviderID:   "codex",
			AccountID:    effectiveAccountID("", account),
			Ready:        false,
			ErrorMessage: err.Error(),
		}, nil
	}
	defer func() { _ = conn.close(context.Background()) }()

	models, err := conn.listModelsCached(initCtx)
	if err != nil {
		return &contracts.WarmupResult{
			HarnessKind:  corev1.HarnessKind_HARNESS_KIND_CODEX,
			ProviderID:   "codex",
			AccountID:    effectiveAccountID("", account),
			Ready:        false,
			ErrorMessage: fmt.Sprintf("codex model/list failed: %v", err),
		}, nil
	}

	var accResp codexGetAccountResponse
	if accRaw, accErr := conn.call(initCtx, "account/read", codexGetAccountParams{RefreshToken: false}); accErr == nil && len(accRaw) > 0 {
		_ = json.Unmarshal(accRaw, &accResp)
	}
	hasAccountCreds := hasCodexAccountEnvCredentials(account) || hasCodexNativeThirdPartyAuth(isoProfile, account, cfg, opts)
	if !isManagedNonDefaultAccount(account) {
		hasAccountCreds = hasAccountCreds || hasCodexCredentialsInConfig(cfg, opts)
	}
	if codexTokenUsageChangedAccountNeedsAuth(&accResp) && !hasAccountCreds {
		return &contracts.WarmupResult{
			HarnessKind:  corev1.HarnessKind_HARNESS_KIND_CODEX,
			ProviderID:   "codex",
			AccountID:    effectiveAccountID("", account),
			Ready:        false,
			AuthRequired: true,
			ErrorMessage: codexAuthRequiredHint(),
		}, nil
	}

	var nativeCfg *config.CodexNativeModelConfig
	if isoProfile != nil {
		nativeCfg = isoProfile.NativeConfig
	}
	defaultModel := utility.FirstNonBlank(optionValue(opts, "model"), configOption(cfg, "model"))
	if defaultModel == "" && nativeCfg != nil {
		defaultModel = strings.TrimSpace(nativeCfg.DefaultModel)
	}
	explicitWarmupEffort, _ := contracts.ExtractEffortFromHarnessOptions(opts)
	defaultEffort := utility.FirstNonBlank(explicitWarmupEffort, configOption(cfg, "thought_level"), configOption(cfg, "effort"))
	if defaultEffort == "" && nativeCfg != nil {
		defaultEffort = strings.TrimSpace(nativeCfg.ModelReasoningEffort)
	}
	defaultMode := utility.FirstNonBlank(optionValue(opts, "mode"), configPermissionMode(cfg), "default")
	configOpts := buildCodexConfigOptionsWithNativeLocalized(models, nativeCfg, defaultModel, defaultEffort, defaultMode, i18n.LocaleFromContext(ctx))

	return &contracts.WarmupResult{
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CODEX,
		ProviderID:    "codex",
		AccountID:     effectiveAccountID("", account),
		Ready:         true,
		ConfigOptions: configOpts,
	}, nil
}

// Open 按 `codex-clean` 隔离策略与 `CodexBucketKey` 获取或建立多路复用连接，
// 完成账号校验与 `thread/start` / `thread/resume` 后返回绑定线程的 [contracts.HarnessSession]。
func (d *CodexDriver) Open(
	ctx context.Context,
	opts contracts.OpenSessionOptions,
	cfg *contracts.HarnessConfigEntry,
	deps harness.DriverDeps,
) (contracts.HarnessSession, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	binaryPath, err := resolveCodexBinary(cfg)
	if err != nil {
		return nil, fmt.Errorf("codex open: %w", err)
	}

	effectiveCWD := strings.TrimSpace(opts.EffectiveCWD)
	if effectiveCWD == "" {
		effectiveCWD = strings.TrimSpace(opts.WorkspaceRoot)
	}
	if effectiveCWD == "" {
		effectiveCWD = "."
	}

	initCtx, cancelInit := withDefaultTimeout(ctx, codexInitTimeout)
	defer cancelInit()

	isoMode := resolveIsolationMode(opts.IsolationMode, cfg)
	isoBuilder := NewIsolationProfileBuilderFromConfig(deps.Config)
	var isoProfile *CodexIsolationProfile
	if isoBuilder != nil {
		isoProfile, err = isoBuilder.BuildCodexProfile(CodexProfileOptions{
			IsolationMode:         isoMode,
			MCPBridge:             opts.MCPBridge,
			Account:               opts.AccountRuntime,
			NativeExternalPlugins: opts.NativeExternalPlugins,
		})
		if err != nil {
			return nil, fmt.Errorf("codex open: isolation profile: %w", err)
		}
	} else {
		isoProfile = &CodexIsolationProfile{
			Mode:               isoMode,
			ConfigOverrideArgs: buildCodexMCPConfigOverrideArgs(opts.MCPBridge),
			SupportsMCPOverrid: true,
		}
	}

	writableRoots := mergeAllowedDirs(
		[]string{effectiveCWD},
		opts.SandboxAllowedPaths,
		parseListOption(configOption(cfg, "add_dir")),
		parseListOption(optionValue(opts.HarnessOptions, "add_dir")),
	)
	explicitMode, _ := contracts.ExtractPermissionModeFromHarnessOptions(opts.HarnessOptions)
	initialMode := utility.FirstNonBlank(explicitMode, configPermissionMode(cfg), "default")
	verdorMode, approvalPolicy, sandboxMode, _ := mapVerdorModeToCodex(initialMode, writableRoots)

	args := buildCodexAppServerArgs(isoProfile, cfg, opts.HarnessOptions)
	env := buildCodexProcessEnvWithProxy(d.networkProxy(), binaryPath, isoProfile, opts.AccountRuntime, cfg, opts.HarnessOptions, opts.MCPBridge)
	codexHome := ""
	if isoProfile != nil {
		codexHome = isoProfile.CodexHomeDir
	}
	accountID := effectiveAccountID(opts.AccountID, opts.AccountRuntime)
	bucketKey := buildCodexBucketKey(accountID, binaryPath, isoMode, codexHome, opts.MCPBridge, sandboxMode, args, env)

	sup := deps.Supervisor
	if sup == nil {
		sup, err = supervisor.NewProcessSupervisor("", "codex-fallback")
		if err != nil {
			return nil, fmt.Errorf("codex open: init fallback supervisor: %w", err)
		}
	}

	// 共享 codex app-server 进程使用独立洁净临时工作目录（WorkDir 留空由 startAndInitializeCodexMuxConn 分配），
	// 避免常驻进程 CWD 锁死虚拟项目 p/<hash> 或实体 temp_clone 目录导致 Windows 下无法删除或转正；
	// 各线程真实工作目录仍通过下方 thread/start 与 thread/resume 的 CWD 字段下发（design/0105）。
	conn, err := d.muxPool().acquireConn(initCtx, codexLaunchSpec{
		BinaryPath: binaryPath,
		WorkDir:    "",
		Args:       args,
		Env:        env,
		SessionID:  opts.SessionID,
		BucketKey:  bucketKey,
		Supervisor: sup,
	})
	if err != nil {
		return nil, fmt.Errorf("codex open: acquire mux conn: %w", err)
	}

	var accResp codexGetAccountResponse
	if accRaw, accErr := conn.call(initCtx, "account/read", codexGetAccountParams{RefreshToken: false}); accErr == nil && len(accRaw) > 0 {
		_ = json.Unmarshal(accRaw, &accResp)
	}
	hasOpenCreds := hasCodexAccountEnvCredentials(opts.AccountRuntime) ||
		hasCodexNativeThirdPartyAuth(isoProfile, opts.AccountRuntime, cfg, opts.HarnessOptions)
	if !isManagedNonDefaultAccount(opts.AccountRuntime) {
		hasOpenCreds = hasOpenCreds || hasCodexCredentialsInConfig(cfg, opts.HarnessOptions)
	}
	if codexTokenUsageChangedAccountNeedsAuth(&accResp) && !hasOpenCreds {
		return nil, &contracts.AuthRequiredError{
			ProviderID:   "codex",
			ProviderName: "Codex",
			Reason:       codexAuthRequiredHint(),
		}
	}

	models, _ := conn.listModelsCached(initCtx)

	var nativeCfg *config.CodexNativeModelConfig
	if isoProfile != nil {
		nativeCfg = isoProfile.NativeConfig
	}
	overrideModel := optionValue(opts.HarnessOptions, "model")
	initialModel := utility.FirstNonBlank(overrideModel, opts.ModelID, configOption(cfg, "model"))
	if initialModel == "" && nativeCfg != nil {
		initialModel = strings.TrimSpace(nativeCfg.DefaultModel)
	}
	resolvedModelProvider := strings.TrimSpace(opts.ModelProvider)
	if overrideModel != "" && opts.ModelID != "" && !strings.EqualFold(overrideModel, strings.TrimSpace(opts.ModelID)) {
		// HarnessOptions 显式覆盖目标模型时丢弃旧模型的 ModelProvider，改按新模型重新解析。
		resolvedModelProvider = ""
	}
	if resolvedModelProvider == "" && nativeCfg != nil {
		resolvedModelProvider = nativeCfg.ResolveModelProvider(initialModel)
	}
	explicitOpenEffort, _ := contracts.ExtractEffortFromHarnessOptions(opts.HarnessOptions)
	initialThought := utility.FirstNonBlank(explicitOpenEffort, configOption(cfg, "thought_level"), configOption(cfg, "effort"))
	if initialThought == "" && nativeCfg != nil {
		initialThought = strings.TrimSpace(nativeCfg.ModelReasoningEffort)
	}
	if initialThought != "" {
		if norm := normalizeCodexThoughtLevel(initialThought); norm != "" {
			initialThought = norm
		}
	}
	skillsSummary := ""
	if opts.MCPBridge != nil {
		skillsSummary = opts.SkillsSummary
	}
	devInstr := composeEffectiveSystemPrompt(opts.Instruction.Content, opts.RegisteredReposSummary, skillsSummary)

	var threadRaw json.RawMessage
	if extID := strings.TrimSpace(opts.ExternalSessionID); extID != "" {
		threadRaw, err = conn.call(initCtx, "thread/resume", codexThreadResumeParams{
			ThreadID:              extID,
			CWD:                   effectiveCWD,
			Model:                 initialModel,
			ModelProvider:         resolvedModelProvider,
			ApprovalPolicy:        approvalPolicy,
			Sandbox:               sandboxMode,
			DeveloperInstructions: devInstr,
			ExcludeTurns:          true,
		})
	} else {
		threadRaw, err = conn.call(initCtx, "thread/start", codexThreadStartParams{
			CWD:                   effectiveCWD,
			Model:                 initialModel,
			ModelProvider:         resolvedModelProvider,
			ApprovalPolicy:        approvalPolicy,
			Sandbox:               sandboxMode,
			DeveloperInstructions: devInstr,
		})
	}
	if err != nil {
		return nil, fmt.Errorf("codex open thread: %w", err)
	}

	var threadEnv codexThreadEnvelope
	if err := json.Unmarshal(threadRaw, &threadEnv); err != nil {
		return nil, fmt.Errorf("codex decode thread response: %w", err)
	}
	threadID := strings.TrimSpace(threadEnv.Thread.ID)
	if threadID == "" {
		return nil, errors.New("codex thread response missing thread.id")
	}

	if initialModel == "" {
		initialModel = utility.FirstNonBlank(threadEnv.Model, threadEnv.Thread.Model)
	}
	if resolvedModelProvider == "" {
		resolvedModelProvider = utility.FirstNonBlank(threadEnv.ModelProvider, threadEnv.Thread.ModelProvider)
	}
	if initialThought == "" {
		initialThought = utility.FirstNonBlank(threadEnv.ReasoningEffort, threadEnv.Thread.ReasoningEffort)
	}

	sess := newCodexSession(codexSessionConfig{
		SessionID:       opts.SessionID,
		EffectiveCWD:    effectiveCWD,
		DevInstructions: devInstr,
		WritableRoots:   writableRoots,
		Conn:            conn,
		BucketHash:      bucketKey.Hash(),
		ThreadID:        threadID,
		Models:          models,
		NativeConfig:    nativeCfg,
		CurrentModel:    initialModel,
		CurrentProvider: resolvedModelProvider,
		CurrentEffort:   initialThought,
		CurrentMode:     verdorMode,
		SkillIsolation:  isoMode == contracts.HarnessIsolationModeVerdorManaged,
		MCPOverride:     isoProfile != nil && isoProfile.SupportsMCPOverrid,
		HasMCPBridge:    opts.MCPBridge != nil,
		PromoteAfter:    resolveBGTrackPromoteAfter(opts, cfg),
	})
	conn.attachThread(threadID, sess)
	return sess, nil
}

// ProbeQuota 实现 [harness.QuotaProbeDriver]（design/0056 §三.2）：
//   - 若仅配置 API Key 且无本机 ChatGPT OAuth 会话，直接返回 QUOTA_SUPPORT_KIND_PAY_AS_YOU_GO（零伪造窗口）；
//   - 否则优先零进程开销复用 codexMuxPool 活跃热连接调用 `account/rateLimits/read`；
//   - 无热连接时仅返回从 CODEX_HOME/auth.json 提取的脱敏安全元数据与 UNAVAILABLE 状态，严禁泄漏任何明文凭据。
func (d *CodexDriver) ProbeQuota(
	ctx context.Context,
	cfg *contracts.HarnessConfigEntry,
	deps harness.DriverDeps,
) (*corev1.ProviderQuotaSnapshot, error) {
	return d.ProbeAccountQuota(ctx, cfg, nil, deps)
}

// ProbeAccountQuota 实现 [harness.AccountQuotaProbeDriver]，在目标账号独立 CODEX_HOME 上下文中读取订阅配额，
// 严格按 (accountID, codexHome) 匹配池内热连接，绝不跨账号串号（design/0068）。
func (d *CodexDriver) ProbeAccountQuota(
	ctx context.Context,
	cfg *contracts.HarnessConfigEntry,
	account *contracts.ResolvedHarnessAccount,
	deps harness.DriverDeps,
) (*corev1.ProviderQuotaSnapshot, error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if ctx == nil {
		ctx = context.Background()
	}

	now := time.Now().UnixMilli()
	accountID := effectiveAccountID("", account)
	managedNonDefault := isManagedNonDefaultAccount(account)

	var (
		localMeta codexLocalAuthMeta
		codexHome string
	)
	if managedNonDefault {
		codexHome = strings.TrimSpace(account.IsolatedDir)
		localMeta = inspectCodexLocalAuthInDir(codexHome)
		if account.AuthMode == contracts.HarnessAccountAuthModeEnvProfile || (!localMeta.hasChatGPTSession && hasCodexAccountEnvCredentials(account)) {
			return &corev1.ProviderQuotaSnapshot{
				ProviderId:      "codex",
				AccountId:       accountID,
				AccountLabel:    account.Label,
				HarnessKind:     corev1.HarnessKind_HARNESS_KIND_CODEX,
				DisplayName:     "Codex",
				IconKey:         "codex",
				AuthState:       corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED,
				SupportKind:     corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_PAY_AS_YOU_GO,
				FetchStatus:     corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_UNSUPPORTED,
				PlanLabel:           "API Key",
				MaskedAccount:       localMeta.maskedEmail,
				AccountIdentityHash: localMeta.identityHash,
				DataSource:          "local",
				FetchedAtUnixMs:     now,
				StatusMessage:       "当前使用 API 密钥按量计费，无订阅配额窗口",
			}, nil
		}
	} else {
		localMeta = inspectCodexLocalAuth(cfg, deps)
		if !localMeta.hasChatGPTSession && (localMeta.hasAPIKey || hasCodexCredentialsInConfig(cfg, nil)) {
			return &corev1.ProviderQuotaSnapshot{
				ProviderId:          "codex",
				AccountId:           accountID,
				HarnessKind:         corev1.HarnessKind_HARNESS_KIND_CODEX,
				DisplayName:         "Codex",
				IconKey:             "codex",
				AuthState:           corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED,
				SupportKind:         corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_PAY_AS_YOU_GO,
				FetchStatus:         corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_UNSUPPORTED,
				PlanLabel:           "API Key",
				MaskedAccount:       localMeta.maskedEmail,
				AccountIdentityHash: localMeta.identityHash,
				DataSource:          "local",
				FetchedAtUnixMs: now,
				StatusMessage:   "当前使用 API 密钥按量计费，无订阅配额窗口",
			}, nil
		}
	}

	if d != nil {
		if live := d.muxPool().liveConnForAccount(accountID, codexHome); live != nil {
			if snap := probeCodexRateLimitsFromConn(ctx, live, localMeta, now); snap != nil {
				snap.AccountId = accountID
				return snap, nil
			}
		}
		if localMeta.hasChatGPTSession {
			if snap, ok := d.probeCodexRateLimitsShortLivedAccount(ctx, cfg, account, codexHome, deps, localMeta, now); ok && snap != nil {
				snap.AccountId = accountID
				return snap, nil
			}
		}
	}

	if localMeta.hasChatGPTSession {
		return &corev1.ProviderQuotaSnapshot{
			ProviderId:      "codex",
			AccountId:       accountID,
			HarnessKind:     corev1.HarnessKind_HARNESS_KIND_CODEX,
			DisplayName:     "Codex",
			IconKey:         "codex",
			AuthState:       corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED,
			SupportKind:     corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN,
			FetchStatus:     corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_UNAVAILABLE,
			PlanLabel:           localMeta.planLabel,
			MaskedAccount:       localMeta.maskedEmail,
			AccountIdentityHash: localMeta.identityHash,
			DataSource:          "local",
			FetchedAtUnixMs:     now,
			DiagnosticCode:      "NO_WARM_SESSION",
			StatusMessage:   "暂无活跃 Codex 会话，发起对话后将自动同步实时额度",
		}, nil
	}

	return &corev1.ProviderQuotaSnapshot{
		ProviderId:      "codex",
		AccountId:       accountID,
		HarnessKind:     corev1.HarnessKind_HARNESS_KIND_CODEX,
		DisplayName:     "Codex",
		IconKey:         "codex",
		AuthState:       corev1.HarnessAuthState_HARNESS_AUTH_STATE_REQUIRED,
		SupportKind:     corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN,
		FetchStatus:     corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_AUTH_EXPIRED,
		DataSource:      "local",
		FetchedAtUnixMs: now,
		DiagnosticCode:  "AUTH_EXPIRED",
		StatusMessage:   "尚未检测到 Codex 登录凭据，请先完成登录",
	}, nil
}

func probeCodexRateLimitsFromConn(
	ctx context.Context,
	conn *codexMuxConn,
	localMeta codexLocalAuthMeta,
	now int64,
) *corev1.ProviderQuotaSnapshot {
	if conn == nil {
		return nil
	}
	callCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	rawLimits, rpcErr := conn.call(callCtx, "account/rateLimits/read", map[string]any{})
	var accEmail, accPlan, accAuthMode string
	if rpcErr == nil && (localMeta.maskedEmail == "" || localMeta.identityHash == "" || localMeta.planLabel == "") {
		if accRaw, accErr := conn.call(callCtx, "account/read", codexGetAccountParams{RefreshToken: false}); accErr == nil && len(accRaw) > 0 {
			var accResp codexGetAccountResponse
			if json.Unmarshal(accRaw, &accResp) == nil {
				accEmail, accPlan, accAuthMode = extractCodexAccountMeta(accResp.Account)
			}
		}
	}

	if strings.EqualFold(accAuthMode, "apiKey") || strings.EqualFold(accAuthMode, "api_key") {
		return &corev1.ProviderQuotaSnapshot{
			ProviderId:      "codex",
			HarnessKind:     corev1.HarnessKind_HARNESS_KIND_CODEX,
			DisplayName:     "Codex",
			IconKey:         "codex",
			AuthState:       corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED,
			SupportKind:     corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_PAY_AS_YOU_GO,
			FetchStatus:     corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_UNSUPPORTED,
			PlanLabel:       "API Key",
			DataSource:      "rpc",
			FetchedAtUnixMs: now,
			StatusMessage:   "当前使用 API 密钥按量计费，无订阅配额窗口",
		}
	}

	if rpcErr == nil {
		if snap := parseCodexRateLimitsSnapshot(rawLimits, accEmail, "rpc"); snap != nil {
			if snap.MaskedAccount == "" {
				snap.MaskedAccount = localMeta.maskedEmail
			}
			if snap.AccountIdentityHash == "" {
				snap.AccountIdentityHash = localMeta.identityHash
			}
			if snap.PlanLabel == "" {
				snap.PlanLabel = utility.FirstNonBlank(formatCodexPlanLabel(accPlan), localMeta.planLabel)
			}
			return snap
		}
		return nil
	}

	errLower := strings.ToLower(rpcErr.Error())
	if strings.Contains(errLower, "unauth") || strings.Contains(errLower, "401") || strings.Contains(errLower, "login") {
		return &corev1.ProviderQuotaSnapshot{
			ProviderId:          "codex",
			HarnessKind:         corev1.HarnessKind_HARNESS_KIND_CODEX,
			DisplayName:         "Codex",
			IconKey:             "codex",
			AuthState:           corev1.HarnessAuthState_HARNESS_AUTH_STATE_REQUIRED,
			SupportKind:         corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN,
			FetchStatus:         corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_AUTH_EXPIRED,
			PlanLabel:           localMeta.planLabel,
			MaskedAccount:       localMeta.maskedEmail,
			AccountIdentityHash: localMeta.identityHash,
			DataSource:          "rpc",
			FetchedAtUnixMs:     now,
			DiagnosticCode:      "AUTH_EXPIRED",
			StatusMessage:       "Codex 登录凭据已失效，请重新登录后再试",
		}
	}
	return &corev1.ProviderQuotaSnapshot{
		ProviderId:          "codex",
		HarnessKind:         corev1.HarnessKind_HARNESS_KIND_CODEX,
		DisplayName:         "Codex",
		IconKey:             "codex",
		AuthState:           corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED,
		SupportKind:         corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN,
		FetchStatus:         corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_UNAVAILABLE,
		PlanLabel:           localMeta.planLabel,
		MaskedAccount:       localMeta.maskedEmail,
		AccountIdentityHash: localMeta.identityHash,
		DataSource:          "rpc",
		FetchedAtUnixMs: now,
		DiagnosticCode:  "RPC_UNAVAILABLE",
		StatusMessage:   "暂时无法从 Codex 读取订阅额度，请稍后重试",
	}
}

func (d *CodexDriver) probeCodexRateLimitsShortLived(
	ctx context.Context,
	cfg *contracts.HarnessConfigEntry,
	deps harness.DriverDeps,
	localMeta codexLocalAuthMeta,
	now int64,
) (*corev1.ProviderQuotaSnapshot, bool) {
	return d.probeCodexRateLimitsShortLivedAccount(ctx, cfg, nil, "", deps, localMeta, now)
}

func (d *CodexDriver) probeCodexRateLimitsShortLivedAccount(
	ctx context.Context,
	cfg *contracts.HarnessConfigEntry,
	account *contracts.ResolvedHarnessAccount,
	codexHome string,
	deps harness.DriverDeps,
	localMeta codexLocalAuthMeta,
	now int64,
) (*corev1.ProviderQuotaSnapshot, bool) {
	if ctx != nil && ctx.Err() != nil {
		return nil, false
	}
	binaryPath, err := resolveCodexBinary(cfg)
	if err != nil || strings.TrimSpace(binaryPath) == "" {
		return nil, false
	}
	workDir := resolveQuotaProbeHomeDir(deps)
	if workDir == "" {
		workDir = os.TempDir()
	}
	var isoProfile *CodexIsolationProfile
	if strings.TrimSpace(codexHome) != "" {
		isoProfile = &CodexIsolationProfile{CodexHomeDir: strings.TrimSpace(codexHome)}
	}
	env := buildCodexProcessEnvWithProxy(d.networkProxy(), binaryPath, isoProfile, account, cfg, nil, nil)
	sup := deps.Supervisor
	if sup == nil {
		sup, err = supervisor.NewProcessSupervisor("", "codex-quota-probe")
		if err != nil {
			return nil, false
		}
	}

	probeCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()

	conn, err := startAndInitializeCodexMuxConn(probeCtx, codexLaunchSpec{
		BinaryPath: binaryPath,
		WorkDir:    workDir,
		Args:       []string{"app-server", "--stdio"},
		Env:        env,
		SessionID:  "codex-quota-probe",
		Supervisor: sup,
	}, "codex-quota-probe", nil)
	if err != nil || conn == nil {
		return nil, false
	}
	defer func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer closeCancel()
		_ = conn.close(closeCtx)
	}()

	snap := probeCodexRateLimitsFromConn(probeCtx, conn, localMeta, now)
	return snap, snap != nil
}

// PurgeExternalSession 实现 [contracts.HarnessStoragePurger]，
// 优先通过池内活跃连接执行 `thread/delete`，冷态时启短命 `app-server` 清理目标线程，目标不存在时幂等返回 nil。
func (d *CodexDriver) PurgeExternalSession(ctx context.Context, target contracts.HarnessStoragePurgeTarget) error {
	extID := strings.TrimSpace(target.ExternalSessionID)
	if extID == "" {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	if live := d.muxPool().anyLiveConn(); live != nil {
		callCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		_, err := live.call(callCtx, "thread/delete", codexThreadIDParams{ThreadID: extID})
		cancel()
		if err == nil || isCodexThreadNotFoundError(err) {
			return nil
		}
	}

	binaryPath, err := resolveCodexBinary(nil)
	if err != nil {
		return err
	}

	var prof struct {
		EffectiveCWD  string `json:"effective_cwd"`
		WorkspaceRoot string `json:"workspace_root"`
		IsolationMode string `json:"isolation_mode"`
	}
	if trimmed := strings.TrimSpace(target.LaunchProfileJSON); trimmed != "" && trimmed != "{}" {
		_ = json.Unmarshal([]byte(trimmed), &prof)
	}
	workDir := utility.FirstNonBlank(prof.EffectiveCWD, prof.WorkspaceRoot, os.TempDir())
	var isoProfile *CodexIsolationProfile
	if contracts.NormalizeHarnessIsolationMode(prof.IsolationMode) == contracts.HarnessIsolationModeVerdorManaged {
		isoBuilder := NewIsolationProfileBuilderFromConfig(d.cfg)
		if p, bErr := isoBuilder.BuildCodexProfile(CodexProfileOptions{IsolationMode: contracts.HarnessIsolationModeVerdorManaged}); bErr == nil {
			isoProfile = p
		}
	}
	args := buildCodexAppServerArgs(isoProfile, nil, nil)
	env := buildCodexProcessEnvWithProxy(d.networkProxy(), binaryPath, isoProfile, nil, nil, nil, nil)

	purgeCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	conn, err := startAndInitializeCodexMuxConn(purgeCtx, codexLaunchSpec{
		BinaryPath: binaryPath,
		WorkDir:    workDir,
		Args:       args,
		Env:        env,
		SessionID:  "purge-" + target.OriginSessionID,
	}, "purge", nil)
	if err != nil {
		return err
	}
	defer func() { _ = conn.close(context.Background()) }()

	_, err = conn.call(purgeCtx, "thread/delete", codexThreadIDParams{ThreadID: extID})
	if err == nil || isCodexThreadNotFoundError(err) {
		return nil
	}
	return err
}

// ==============================
// 私有探测、启动参数与认证辅助
// ==============================

const (
	codexProtocolName  = "app-server"
	codexProbeTimeout  = 5 * time.Second
	codexWarmupTimeout = 15 * time.Second
	codexInitTimeout   = 20 * time.Second
)

var (
	_ harness.Driver                  = (*CodexDriver)(nil)
	_ harness.ProviderIDDriver        = (*CodexDriver)(nil)
	_ harness.CatalogOrderDriver      = (*CodexDriver)(nil)
	_ harness.CatalogMetadataStrategy = (*CodexDriver)(nil)
	_ harness.TransportStrategy       = (*CodexDriver)(nil)
	_ harness.WarmupDriver                   = (*CodexDriver)(nil)
	_ harness.AccountWarmupDriver            = (*CodexDriver)(nil)
	_ harness.WarmupStrategy                 = (*CodexDriver)(nil)
	_ harness.PoolInvalidatableDriver        = (*CodexDriver)(nil)
	_ harness.AccountPoolInvalidatableDriver = (*CodexDriver)(nil)
	_ harness.PoolStatsDriver                = (*CodexDriver)(nil)
	_ harness.PoolHealthDriver               = (*CodexDriver)(nil)
	_ harness.QuotaProbeDriver               = (*CodexDriver)(nil)
	_ harness.AccountQuotaProbeDriver        = (*CodexDriver)(nil)
	_ contracts.HarnessStoragePurger  = (*CodexDriver)(nil)
)

func codexCapabilities(supportsSkillIso, supportsMCPOverride bool) *corev1.HarnessCapabilities {
	return &corev1.HarnessCapabilities{
		SupportsStreaming:            true,
		SupportsSteer:                true,
		SupportsToolApproval:         true,
		SupportsStructuredUiPrompt:   true,
		SupportsMcpOverride:          supportsMCPOverride,
		SupportsSkillIsolation:       supportsSkillIso,
		SupportsSessionResume:        true,
		SupportsSessionFork:          true,
		SupportsConversationRollback: true,
		SupportsApprovalRewrite:      false,
		SupportsFollowUp:             false,
		SupportsQueueControl:         false,
		SupportsCheckpointUndo:            false,
		UsesCoreModelCatalog:              false,
		SupportsCrossProviderContinuation: true,
		SupportsNativeModelSwitch:         true,
		PromptImageCapability:             corev1.PromptImageCapability_PROMPT_IMAGE_CAPABILITY_SUPPORTED,
	}
}

func resolveCodexBinary(cfg *contracts.HarnessConfigEntry) (string, error) {
	if cfg != nil {
		if explicit := strings.TrimSpace(cfg.BinaryPath); explicit != "" {
			resolved, err := resolveExecutable(explicit)
			if err != nil {
				return "", fmt.Errorf("configured codex binary %q is unavailable: %w", explicit, err)
			}
			return resolved, nil
		}
		if optBin := configOption(cfg, "binary_path"); optBin != "" {
			resolved, err := resolveExecutable(optBin)
			if err != nil {
				return "", fmt.Errorf("configured codex binary %q is unavailable: %w", optBin, err)
			}
			return resolved, nil
		}
	}
	var extra []string
	if home, err := os.UserHomeDir(); err == nil && strings.TrimSpace(home) != "" {
		extra = append(extra, filepath.Join(home, ".local", "bin", "codex"))
	}
	found, err := findCommandWithFallback("codex", extra...)
	if err != nil {
		return "", fmt.Errorf("codex executable not found in PATH: %w", err)
	}
	return found, nil
}

func buildCodexAppServerArgs(
	isoProfile *CodexIsolationProfile,
	cfg *contracts.HarnessConfigEntry,
	opts map[string]string,
) []string {
	args := []string{"app-server", "--stdio"}
	if isoProfile != nil && len(isoProfile.ConfigOverrideArgs) > 0 {
		args = append(args, isoProfile.ConfigOverrideArgs...)
	}
	if cfg != nil {
		if extra := parseArgsOption(configOption(cfg, "args")); len(extra) > 0 {
			args = append(args, extra...)
		}
	}
	if len(opts) > 0 {
		if extra := parseArgsOption(optionValue(opts, "extra_args")); len(extra) > 0 {
			args = append(args, extra...)
		}
	}
	return args
}

func buildCodexProcessEnv(
	binaryPath string,
	isoProfile *CodexIsolationProfile,
	cfg *contracts.HarnessConfigEntry,
	opts map[string]string,
	mcpSpec *contracts.MCPBridgeSpec,
) []string {
	return buildCodexProcessEnvWithProxy(nil, binaryPath, isoProfile, nil, cfg, opts, mcpSpec)
}

func buildCodexProcessEnvWithProxy(
	proxyMgr *netproxy.Manager,
	binaryPath string,
	isoProfile *CodexIsolationProfile,
	account *contracts.ResolvedHarnessAccount,
	cfg *contracts.HarnessConfigEntry,
	opts map[string]string,
	mcpSpec *contracts.MCPBridgeSpec,
) []string {
	env := buildProcessEnvWithProxy(proxyMgr, cfg, opts)
	env = enrichedProcessEnv(env, filepath.Dir(binaryPath))
	if isoProfile != nil && strings.TrimSpace(isoProfile.CodexHomeDir) != "" {
		env = setProcessEnvKey(env, "CODEX_HOME", strings.TrimSpace(isoProfile.CodexHomeDir))
	}
	env = applyAccountEnv(env, account)
	if mcpSpec != nil && strings.TrimSpace(mcpSpec.Token) != "" {
		env = setProcessEnvKey(env, contracts.EnvMCPBridgeToken, strings.TrimSpace(mcpSpec.Token))
	}
	return netproxy.FinalizeChildEnv(env)
}

func hasCodexCredentialsInConfig(cfg *contracts.HarnessConfigEntry, opts map[string]string) bool {
	if hasCodexEnvCredentials() {
		return true
	}
	for _, m := range []map[string]string{opts} {
		for _, k := range []string{"env.OPENAI_API_KEY", "env_OPENAI_API_KEY", "env.CODEX_API_KEY", "env_CODEX_API_KEY"} {
			if strings.TrimSpace(m[k]) != "" {
				return true
			}
		}
	}
	if cfg != nil {
		for _, k := range []string{"env.OPENAI_API_KEY", "env_OPENAI_API_KEY", "env.CODEX_API_KEY", "env_CODEX_API_KEY"} {
			if strings.TrimSpace(cfg.Options[k]) != "" {
				return true
			}
		}
	}
	return false
}

func hasCodexNativeThirdPartyAuth(
	isoProfile *CodexIsolationProfile,
	account *contracts.ResolvedHarnessAccount,
	cfg *contracts.HarnessConfigEntry,
	opts map[string]string,
) bool {
	if isoProfile == nil || isoProfile.NativeConfig == nil {
		return false
	}
	lookup := func(key string) string {
		k := strings.TrimSpace(key)
		if k == "" {
			return ""
		}
		if account != nil {
			if v := strings.TrimSpace(account.Env[k]); v != "" {
				return v
			}
		}
		if opts != nil {
			if v := strings.TrimSpace(opts["env."+k]); v != "" {
				return v
			}
			if v := strings.TrimSpace(opts["env_"+k]); v != "" {
				return v
			}
		}
		if cfg != nil && cfg.Options != nil {
			if v := strings.TrimSpace(cfg.Options["env."+k]); v != "" {
				return v
			}
			if v := strings.TrimSpace(cfg.Options["env_"+k]); v != "" {
				return v
			}
		}
		if !isManagedNonDefaultAccount(account) {
			return strings.TrimSpace(os.Getenv(k))
		}
		return ""
	}
	return isoProfile.NativeConfig.HasThirdPartyAuth(lookup)
}

func codexAuthRequiredHint() string {
	return "OpenAI Codex 尚未登录或未配置 API 密钥，请在终端运行 `codex login` 完成授权，或在环境设置中配置 OPENAI_API_KEY。"
}

func isCodexThreadNotFoundError(err error) bool {
	if err == nil {
		return false
	}
	lower := strings.ToLower(err.Error())
	return strings.Contains(lower, "not found") || strings.Contains(lower, "does not exist") || strings.Contains(lower, "unknown thread")
}

type codexLocalAuthMeta struct {
	hasChatGPTSession bool
	hasAPIKey         bool
	maskedEmail       string
	identityHash      string
	planLabel         string
}

// inspectCodexLocalAuth 仅在局部栈内读取 CODEX_HOME/auth.json（拒绝符号链接）并立即提取脱敏元数据，
// 原始 Token 与 API Key 绝不逸出本函数。
func inspectCodexLocalAuth(cfg *contracts.HarnessConfigEntry, deps harness.DriverDeps) codexLocalAuthMeta {
	codexHome := lookupEnvOrConfigOption(cfg, "CODEX_HOME")
	if codexHome == "" {
		if homeDir := resolveQuotaProbeHomeDir(deps); homeDir != "" {
			codexHome = filepath.Join(homeDir, ".codex")
		}
	}
	return inspectCodexLocalAuthInDir(codexHome)
}

func inspectCodexLocalAuthInDir(codexHome string) codexLocalAuthMeta {
	if strings.TrimSpace(codexHome) == "" {
		return codexLocalAuthMeta{}
	}
	raw, err := readRegularFileNoSymlink(filepath.Join(codexHome, "auth.json"), quotaMaxLocalFileBytes)
	if err != nil || len(raw) == 0 {
		return codexLocalAuthMeta{}
	}

	var doc struct {
		AuthMode     string `json:"auth_mode"`
		OpenAIAPIKey string `json:"OPENAI_API_KEY"`
		PlanType     string `json:"plan_type"`
		Email        string `json:"email"`
		Tokens       *struct {
			AccessToken string `json:"access_token"`
			IDToken     string `json:"id_token"`
		} `json:"tokens"`
	}
	if json.Unmarshal(raw, &doc) != nil {
		return codexLocalAuthMeta{}
	}

	var meta codexLocalAuthMeta
	if strings.TrimSpace(doc.OpenAIAPIKey) != "" || strings.EqualFold(strings.TrimSpace(doc.AuthMode), "api_key") || strings.EqualFold(strings.TrimSpace(doc.AuthMode), "apikey") {
		meta.hasAPIKey = true
	}
	modeLower := strings.ToLower(strings.TrimSpace(doc.AuthMode))
	if modeLower == "chatgpt" || modeLower == "chatgpt_auth_tokens" ||
		(doc.Tokens != nil && (strings.TrimSpace(doc.Tokens.AccessToken) != "" || strings.TrimSpace(doc.Tokens.IDToken) != "")) {
		meta.hasChatGPTSession = true
	}

	rawEmail := strings.TrimSpace(doc.Email)
	rawPlan := strings.TrimSpace(doc.PlanType)
	if doc.Tokens != nil && strings.TrimSpace(doc.Tokens.IDToken) != "" {
		jwtEmail, jwtPlan := extractRedactedClaimsFromJWT(doc.Tokens.IDToken)
		if rawEmail == "" {
			rawEmail = jwtEmail
		}
		if rawPlan == "" {
			rawPlan = jwtPlan
		}
	}
	meta.identityHash = contracts.ComputeQuotaAccountIdentityHash("codex", rawEmail)
	meta.maskedEmail = maskQuotaAccountIdentity(rawEmail)
	meta.planLabel = formatCodexPlanLabel(rawPlan)
	return meta
}

func extractRedactedClaimsFromJWT(jwtToken string) (email string, planType string) {
	parts := strings.Split(strings.TrimSpace(jwtToken), ".")
	if len(parts) < 2 {
		return "", ""
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil || len(payload) == 0 {
		return "", ""
	}
	var claims map[string]any
	if json.Unmarshal(payload, &claims) != nil {
		return "", ""
	}
	if v, ok := claims["email"].(string); ok {
		email = strings.TrimSpace(v)
	}
	if authObj, ok := claims["https://api.openai.com/auth"].(map[string]any); ok {
		if pt, ok := authObj["chatgpt_plan_type"].(string); ok {
			planType = strings.TrimSpace(pt)
		}
	}
	return email, planType
}
