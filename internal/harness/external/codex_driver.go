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
	"strings"
	"sync"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/supervisor"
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
	poolOnce sync.Once
	pool     *codexMuxPool
}

// NewCodexDriver 创建 OpenAI Codex 原生 `app-server` 驱动实例。
func NewCodexDriver() *CodexDriver {
	return &CodexDriver{}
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
	cmd := exec.CommandContext(probeCtx, cmdPath, cmdArgs...)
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

	ver := parseCodexVersionOutput(stdout.String())
	if ver == "" {
		ver = parseCodexVersionOutput(stderr.String())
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
	if ctx == nil {
		ctx = context.Background()
	}
	binaryPath, err := resolveCodexBinary(cfg)
	if err != nil {
		return &contracts.WarmupResult{
			HarnessKind:  corev1.HarnessKind_HARNESS_KIND_CODEX,
			ProviderID:   "codex",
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
	if isoBuilder != nil && isoMode == contracts.HarnessIsolationModeVerdorManaged {
		isoProfile, err = isoBuilder.BuildCodexProfile(CodexProfileOptions{
			IsolationMode: isoMode,
			CustomHomeDir: filepath.Join(warmupDir, "codex-home"),
		})
		if err != nil {
			return nil, fmt.Errorf("codex warmup: build isolation profile: %w", err)
		}
	}

	args := buildCodexAppServerArgs(isoProfile, cfg, opts)
	env := buildCodexProcessEnv(binaryPath, isoProfile, cfg, opts, nil)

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
			Ready:        false,
			ErrorMessage: fmt.Sprintf("codex model/list failed: %v", err),
		}, nil
	}

	var accResp codexGetAccountResponse
	if accRaw, accErr := conn.call(initCtx, "account/read", codexGetAccountParams{RefreshToken: false}); accErr == nil && len(accRaw) > 0 {
		_ = json.Unmarshal(accRaw, &accResp)
	}
	if codexTokenUsageChangedAccountNeedsAuth(&accResp) && !hasCodexCredentialsInConfig(cfg, opts) {
		return &contracts.WarmupResult{
			HarnessKind:  corev1.HarnessKind_HARNESS_KIND_CODEX,
			ProviderID:   "codex",
			Ready:        false,
			AuthRequired: true,
			ErrorMessage: codexAuthRequiredHint(),
		}, nil
	}

	defaultModel := firstNonEmpty(optionValue(opts, "model"), configOption(cfg, "model"))
	defaultEffort := firstNonEmpty(optionValue(opts, "thought_level"), configOption(cfg, "thought_level"))
	defaultMode := firstNonEmpty(optionValue(opts, "mode"), configPermissionMode(cfg), "default")
	configOpts := buildCodexConfigOptions(models, defaultModel, defaultEffort, defaultMode)

	return &contracts.WarmupResult{
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CODEX,
		ProviderID:    "codex",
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

	initCtx := ctx
	if _, hasDeadline := initCtx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		initCtx, cancel = context.WithTimeout(initCtx, codexInitTimeout)
		defer cancel()
	}

	isoMode := resolveIsolationMode(opts.IsolationMode, cfg)
	isoBuilder := NewIsolationProfileBuilderFromConfig(deps.Config)
	var isoProfile *CodexIsolationProfile
	if isoBuilder != nil {
		isoProfile, err = isoBuilder.BuildCodexProfile(CodexProfileOptions{
			IsolationMode: isoMode,
			MCPBridge:     opts.MCPBridge,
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
	initialMode := firstNonEmpty(explicitMode, configPermissionMode(cfg), "default")
	verdorMode, approvalPolicy, sandboxMode, _ := mapVerdorModeToCodex(initialMode, writableRoots)

	args := buildCodexAppServerArgs(isoProfile, cfg, opts.HarnessOptions)
	env := buildCodexProcessEnv(binaryPath, isoProfile, cfg, opts.HarnessOptions, opts.MCPBridge)
	codexHome := ""
	if isoProfile != nil {
		codexHome = isoProfile.CodexHomeDir
	}
	bucketKey := buildCodexBucketKey(binaryPath, isoMode, codexHome, opts.MCPBridge, sandboxMode, args, env)

	sup := deps.Supervisor
	if sup == nil {
		sup, err = supervisor.NewProcessSupervisor("", "codex-fallback")
		if err != nil {
			return nil, fmt.Errorf("codex open: init fallback supervisor: %w", err)
		}
	}

	conn, err := d.muxPool().acquireConn(initCtx, codexLaunchSpec{
		BinaryPath: binaryPath,
		WorkDir:    effectiveCWD,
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
	if codexTokenUsageChangedAccountNeedsAuth(&accResp) && !hasCodexCredentialsInConfig(cfg, opts.HarnessOptions) {
		return nil, &contracts.AuthRequiredError{
			ProviderID:   "codex",
			ProviderName: "Codex",
			Reason:       codexAuthRequiredHint(),
		}
	}

	models, _ := conn.listModelsCached(initCtx)

	initialModel := firstNonEmpty(opts.ModelID, optionValue(opts.HarnessOptions, "model"), configOption(cfg, "model"))
	initialThought := firstNonEmpty(optionValue(opts.HarnessOptions, "thought_level"), configOption(cfg, "thought_level"))
	if initialThought != "" {
		if norm := normalizeCodexThoughtLevel(initialThought); norm != "" {
			initialThought = norm
		}
	}
	devInstr := composeEffectiveSystemPrompt(opts.Instruction.Content, opts.RegisteredReposSummary)

	var threadRaw json.RawMessage
	if extID := strings.TrimSpace(opts.ExternalSessionID); extID != "" {
		threadRaw, err = conn.call(initCtx, "thread/resume", codexThreadResumeParams{
			ThreadID:              extID,
			CWD:                   effectiveCWD,
			Model:                 initialModel,
			ModelProvider:         strings.TrimSpace(opts.ModelProvider),
			ApprovalPolicy:        approvalPolicy,
			Sandbox:               sandboxMode,
			DeveloperInstructions: devInstr,
			ExcludeTurns:          true,
		})
	} else {
		threadRaw, err = conn.call(initCtx, "thread/start", codexThreadStartParams{
			CWD:                   effectiveCWD,
			Model:                 initialModel,
			ModelProvider:         strings.TrimSpace(opts.ModelProvider),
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
		initialModel = firstNonEmpty(threadEnv.Model, threadEnv.Thread.Model)
	}
	if initialThought == "" {
		initialThought = firstNonEmpty(threadEnv.ReasoningEffort, threadEnv.Thread.ReasoningEffort)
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
		CurrentModel:    initialModel,
		CurrentEffort:   initialThought,
		CurrentMode:     verdorMode,
		SkillIsolation:  isoMode == contracts.HarnessIsolationModeVerdorManaged,
		MCPOverride:     isoProfile != nil && isoProfile.SupportsMCPOverrid,
	})
	conn.attachThread(threadID, sess)
	return sess, nil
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
		return nil
	}

	var prof struct {
		EffectiveCWD  string `json:"effective_cwd"`
		WorkspaceRoot string `json:"workspace_root"`
		IsolationMode string `json:"isolation_mode"`
	}
	if trimmed := strings.TrimSpace(target.LaunchProfileJSON); trimmed != "" && trimmed != "{}" {
		_ = json.Unmarshal([]byte(trimmed), &prof)
	}
	workDir := firstNonEmpty(prof.EffectiveCWD, prof.WorkspaceRoot, os.TempDir())
	var isoProfile *CodexIsolationProfile
	if contracts.NormalizeHarnessIsolationMode(prof.IsolationMode) == contracts.HarnessIsolationModeVerdorManaged {
		isoBuilder := NewIsolationProfileBuilder("", "")
		if p, bErr := isoBuilder.BuildCodexProfile(CodexProfileOptions{IsolationMode: contracts.HarnessIsolationModeVerdorManaged}); bErr == nil {
			isoProfile = p
		}
	}
	args := buildCodexAppServerArgs(isoProfile, nil, nil)
	env := buildCodexProcessEnv(binaryPath, isoProfile, nil, nil, nil)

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
	_ harness.WarmupDriver            = (*CodexDriver)(nil)
	_ harness.WarmupStrategy          = (*CodexDriver)(nil)
	_ harness.PoolInvalidatableDriver = (*CodexDriver)(nil)
	_ harness.PoolStatsDriver         = (*CodexDriver)(nil)
	_ harness.PoolHealthDriver        = (*CodexDriver)(nil)
	_ contracts.HarnessStoragePurger  = (*CodexDriver)(nil)

	codexVersionRe = regexp.MustCompile(`\b(\d+\.\d+\.\d+(?:[-+][A-Za-z0-9._-]+)?)\b`)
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
		SupportsCheckpointUndo:       false,
		UsesCoreModelCatalog:         false,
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

func parseCodexVersionOutput(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	if m := codexVersionRe.FindStringSubmatch(trimmed); len(m) >= 2 {
		return m[1]
	}
	return firstLine(trimmed)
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
	env := buildProcessEnv(cfg, opts)
	env = enrichedProcessEnv(env, filepath.Dir(binaryPath))
	if isoProfile != nil && strings.TrimSpace(isoProfile.CodexHomeDir) != "" {
		env = setProcessEnvKey(env, "CODEX_HOME", strings.TrimSpace(isoProfile.CodexHomeDir))
	}
	if mcpSpec != nil && strings.TrimSpace(mcpSpec.Token) != "" {
		env = setProcessEnvKey(env, contracts.EnvMCPBridgeToken, strings.TrimSpace(mcpSpec.Token))
	}
	return env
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
