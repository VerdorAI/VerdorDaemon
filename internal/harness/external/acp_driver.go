package external

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	acp "github.com/coder/acp-go-sdk"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 导出常量、驱动与入口方法
// ==============================

// EnvACPCommand 指定当 `settings.json` 未显式配置 `harnesses.acp.binary_path` 或
// `harnesses.acp.options.command` 时用于定位通用 ACP 代理可执行文件的回退环境变量名。
const EnvACPCommand = "VERDOR_ACP_COMMAND"

// ACPDriver 面向任意兼容 ACP v2 协议的代理程序实现 [harness.Driver] 接口，
// 通过 `github.com/coder/acp-go-sdk` 基于 stdio JSON-RPC 2.0 管理会话通信，
// 并持有实例私有的按隔离指纹桶复用的 ACP 共享连接池。
type ACPDriver struct {
	proxyMgr atomic.Pointer[netproxy.Manager] // 可选守护进程统一网络代理管理器（nil-safe）
	poolOnce sync.Once                        // 懒初始化实例级连接池，确保并发测试零串扰
	pool     *acpMuxPool                      // 实例级按隔离指纹桶复用的 ACP 多路复用连接池
}

// NewACPDriver 创建通用 ACP 执行引擎驱动实例。
func NewACPDriver() *ACPDriver {
	return &ACPDriver{}
}

// SetNetworkProxy 注入或替换守护进程统一网络代理管理器（nil-safe）。
func (d *ACPDriver) SetNetworkProxy(mgr *netproxy.Manager) {
	if d == nil {
		return
	}
	d.proxyMgr.Store(mgr)
}

func (d *ACPDriver) networkProxy() *netproxy.Manager {
	if d == nil {
		return nil
	}
	return d.proxyMgr.Load()
}

// InvalidatePool 标记当前驱动连接池中全部存量连接为 draining，停止接纳新会话并回收当下已空置的连接，
// 不强杀正在运行的活跃逻辑会话。
func (d *ACPDriver) InvalidatePool() {
	d.muxPool().InvalidateAll()
}

// ClosePool 优雅关闭当前驱动连接池中的全部连接并终止受管外部子进程。
func (d *ACPDriver) ClosePool(ctx context.Context) error {
	return d.muxPool().Close(ctx)
}

// LivePooledProcessCount 返回当前驱动共享连接池中存活的外部 OS 进程总数。
func (d *ACPDriver) LivePooledProcessCount() int {
	return d.muxPool().LiveProcessCount()
}

// EvictIdlePooledProcesses 按空置超时与可选强制配额回收当前驱动共享连接池中的空桶进程，
// 返回本次实际终止回收的外部进程数量。
func (d *ACPDriver) EvictIdlePooledProcesses(ctx context.Context, idleTTL time.Duration, forceCount int) int {
	return d.muxPool().EvictIdle(ctx, idleTTL, forceCount)
}

// InspectAndReclaimPooledFDs 巡检当前驱动共享连接池的打开文件描述符水位并标记超标连接退场。
func (d *ACPDriver) InspectAndReclaimPooledFDs(ctx context.Context, softMaxFDs int) []contracts.PooledProcessFDStatus {
	return d.muxPool().InspectAndReclaimPooledFDs(ctx, softMaxFDs)
}

// ForceClosePooledProcess 强制关闭指定 processKey 对应的失控共享池子进程。
func (d *ACPDriver) ForceClosePooledProcess(ctx context.Context, processKey string) bool {
	return d.muxPool().ForceClosePooledProcess(ctx, processKey)
}

// ForceCloseIsolatedTempCloneBucket 实现 [contracts.TempCloneBucketCloser]，
// 精确关闭指定 projectID 对应的独立 temp_clone 隔离桶并等待其底层 OS 进程退出，
// 绝不触碰任何普通共享桶或其他项目的进程（design/0105）。
func (d *ACPDriver) ForceCloseIsolatedTempCloneBucket(ctx context.Context, projectID string) error {
	if d == nil {
		return nil
	}
	pid := strings.TrimSpace(projectID)
	if pid == "" {
		return nil
	}
	return d.muxPool().ForceCloseWorkspaceScope(ctx, isolatedTempCloneScopePrefix+pid)
}

// SnapshotLiveHarnessPools 实现 [contracts.HarnessRuntimeSnapshotProvider]，
// 锁外导出通用 ACP 驱动共享连接池中的全部存活连接只读快照（design/0101）。
func (d *ACPDriver) SnapshotLiveHarnessPools() []contracts.PooledHarnessSnapshot {
	if d == nil {
		return nil
	}
	return d.muxPool().SnapshotPools("ACP")
}

// Kind 返回 [corev1.HarnessKind_HARNESS_KIND_ACP]。
func (d *ACPDriver) Kind() corev1.HarnessKind {
	return corev1.HarnessKind_HARNESS_KIND_ACP
}

// Probe 检查当前宿主机与配置中是否存在合法且可执行的 ACP 代理命令。
// 若配置显式禁用了 ACP、未指定命令或可执行文件不存在，返回 `Available = false` 及明确诊断原因。
func (d *ACPDriver) Probe(_ context.Context, cfg *contracts.HarnessConfigEntry) *corev1.HarnessInfo {
	info := &corev1.HarnessInfo{
		Kind:         corev1.HarnessKind_HARNESS_KIND_ACP,
		Id:           "acp",
		DisplayName:  "ACP (Agent Client Protocol)",
		Protocol:     "acp",
		Capabilities: defaultACPCapabilities(true),
	}
	if cfg != nil && !cfg.Enabled {
		info.Available = false
		info.UnavailableReason = "disabled in daemon settings"
		return info
	}

	rawCmd := resolveACPCommand(cfg, nil)
	if rawCmd == "" {
		info.Available = false
		info.UnavailableReason = fmt.Sprintf(
			"no ACP agent command configured (set harnesses.acp.binary_path, harnesses.acp.options.command, or %s)",
			EnvACPCommand,
		)
		return info
	}

	resolved, err := resolveExecutable(rawCmd)
	if err != nil {
		info.Available = false
		info.UnavailableReason = fmt.Sprintf("ACP executable %q not found: %v", rawCmd, err)
		return info
	}

	info.Available = true
	info.Version = fmt.Sprintf("acp-v%d (%s)", acp.ProtocolVersionNumber, filepath.Base(resolved))
	return info
}

// Open 在 [supervisor.ProcessSupervisor] 隔离控制下启动或按桶复用配置好的 ACP 代理子进程，
// 并完成协议 `initialize` 与 `session/resume` / `session/load` / `session/new` 握手。
// 若配置禁用或命令无法解析，直接返回包裹 [contracts.ErrPreconditionFailed] 的错误。
func (d *ACPDriver) Open(
	ctx context.Context,
	opts contracts.OpenSessionOptions,
	cfg *contracts.HarnessConfigEntry,
	deps harness.DriverDeps,
) (contracts.HarnessSession, error) {
	plan, err := prepareACPLaunchPlanWithProxy(ctx, opts, cfg, deps, d.networkProxy())
	if err != nil {
		return nil, err
	}
	if plan.forceDedicated {
		return OpenACPSession(ctx, plan.dedicatedCfg, deps)
	}
	return d.muxPool().AcquireSession(ctx, plan.acquireReq)
}

// ==============================
// 私有契约断言、能力声明与启动计划构造
// ==============================

var (
	_ harness.Driver                           = (*ACPDriver)(nil)
	_ harness.PoolInvalidatableDriver          = (*ACPDriver)(nil)
	_ harness.PoolStatsDriver                  = (*ACPDriver)(nil)
	_ harness.PoolHealthDriver                 = (*ACPDriver)(nil)
	_ contracts.HarnessStoragePurger           = (*ACPDriver)(nil)
	_ contracts.HarnessRuntimeSnapshotProvider = (*ACPDriver)(nil)
	_ contracts.TempCloneBucketCloser          = (*ACPDriver)(nil)
)

type acpDriverLaunchPlan struct {
	forceDedicated bool
	dedicatedCfg   ACPLaunchConfig
	acquireReq     acpPoolAcquireRequest
}

func (d *ACPDriver) muxPool() *acpMuxPool {
	d.poolOnce.Do(func() {
		d.pool = newACPMuxPool()
	})
	return d.pool
}

func prepareACPLaunchPlan(
	ctx context.Context,
	opts contracts.OpenSessionOptions,
	cfg *contracts.HarnessConfigEntry,
	deps harness.DriverDeps,
) (*acpDriverLaunchPlan, error) {
	return prepareACPLaunchPlanWithProxy(ctx, opts, cfg, deps, nil)
}

func prepareACPLaunchPlanWithProxy(
	ctx context.Context,
	opts contracts.OpenSessionOptions,
	cfg *contracts.HarnessConfigEntry,
	deps harness.DriverDeps,
	proxyMgr *netproxy.Manager,
) (*acpDriverLaunchPlan, error) {
	if cfg != nil && !cfg.Enabled {
		return nil, fmt.Errorf("%w: acp harness is disabled in settings", contracts.ErrPreconditionFailed)
	}

	rawCmd := resolveACPCommand(cfg, opts.HarnessOptions)
	if rawCmd == "" {
		return nil, fmt.Errorf("%w: no ACP command configured", contracts.ErrPreconditionFailed)
	}
	binPath, err := resolveExecutable(rawCmd)
	if err != nil {
		return nil, fmt.Errorf("%w: resolve ACP command %q: %v", contracts.ErrPreconditionFailed, rawCmd, err)
	}

	args := parseArgsOption(utility.FirstNonBlank(optionValue(opts.HarnessOptions, "args"), configOption(cfg, "args")))
	env := enrichedProcessEnv(buildProcessEnvWithProxy(proxyMgr, cfg, opts.HarnessOptions), filepath.Dir(binPath))
	env = netproxy.FinalizeChildEnv(applyAccountEnv(env, opts.AccountRuntime))
	isoMode := resolveIsolationMode(opts.IsolationMode, cfg)

	explicitAddDirs := parseListOption(utility.FirstNonBlank(optionValue(opts.HarnessOptions, "add_dir"), optionValue(opts.HarnessOptions, "add_dirs"), configOption(cfg, "add_dir"), configOption(cfg, "add_dirs")))
	addDirs := mergeAllowedDirs(
		explicitAddDirs,
		opts.SandboxAllowedPaths,
	)

	rawMode := utility.FirstNonBlank(
		optionValue(opts.HarnessOptions, "mode"),
		optionValue(opts.HarnessOptions, "permission_mode"),
		configPermissionMode(cfg),
	)
	autoApprove := isTruthyOption(utility.FirstNonBlank(
		optionValue(opts.HarnessOptions, "dangerously_skip_permissions"),
		configOption(cfg, "dangerously_skip_permissions"),
	)) || contracts.IsYOLOPermissionMode(rawMode)
	sandbox := isTruthyOption(utility.FirstNonBlank(optionValue(opts.HarnessOptions, "sandbox"), configOption(cfg, "sandbox")))
	agent := utility.FirstNonBlank(optionValue(opts.HarnessOptions, "agent"), configOption(cfg, "agent"))

	poolCfg := resolveHarnessPoolConfig(ctx, deps)
	enableTerminalHost := shouldEnableACPTerminalHost(opts, cfg, deps)
	forceDedicated := !poolCfg.ACPMultiplexingEnabled ||
		hasProcessPerSessionFlag(args, cfg, opts.HarnessOptions) ||
		hasCLIAddDirFlag(args)

	explicitEffort, _ := contracts.ExtractEffortFromHarnessOptions(opts.HarnessOptions)
	baseCfg := ACPLaunchConfig{
		Kind:                   corev1.HarnessKind_HARNESS_KIND_ACP,
		Command:                binPath,
		Args:                   args,
		Env:                    env,
		SessionID:              opts.SessionID,
		ProjectID:              opts.ProjectID,
		WorkspaceRoot:          opts.WorkspaceRoot,
		EffectiveCWD:           opts.EffectiveCWD,
		ExternalSessionID:      opts.ExternalSessionID,
		Label:                  "acp",
		Protocol:               "acp",
		Mode:                   rawMode,
		ModelProvider:          opts.ModelProvider,
		Model:                  utility.FirstNonBlank(optionValue(opts.HarnessOptions, "model"), opts.ModelID),
		Effort:                 utility.FirstNonBlank(explicitEffort, configOption(cfg, "effort"), configOption(cfg, "thought_level")),
		StaticAdditionalDirs:   explicitAddDirs,
		AdditionalDirs:         addDirs,
		SandboxAllowedPaths:    opts.SandboxAllowedPaths,
		BaseSystemPrompt:       composeEffectiveSystemPrompt(opts.Instruction.Content, opts.RegisteredReposSummary),
		SkillsSummary:          opts.SkillsSummary,
		MCPBridge:              opts.MCPBridge,
		AutoApprovePermissions: autoApprove,
		RestartOnModeSwitch:    true,
		EnableElicitation:      poolCfg.EnableACPElicitation,
		EnableTerminalHost:     enableTerminalHost,
		PromoteAfter:           resolveBGTrackPromoteAfter(opts, cfg),
	}

	pooledCfg := baseCfg
	pooledCfg.Args = stripSessionSpecificArgs(args)

	workspaceScope := ""
	if opts.HasTempCloneMount {
		workspaceScope = resolveAntigravityWorkspaceScope(opts.ProjectID, opts.WorkspaceRoot, opts.EffectiveCWD, true)
	}
	key := buildACPBucketKey(acpBucketKeyInput{
		Kind:               corev1.HarnessKind_HARNESS_KIND_ACP,
		BinaryPath:         binPath,
		IsolationMode:      isoMode,
		ProfileDir:         "",
		AutoApprove:        autoApprove,
		Sandbox:            sandbox,
		Agent:              agent,
		EnableElicitation:  poolCfg.EnableACPElicitation,
		EnableTerminalHost: enableTerminalHost,
		WorkspaceScope:     workspaceScope,
		Args:               pooledCfg.Args,
		Env:                env,
	})

	return &acpDriverLaunchPlan{
		forceDedicated: forceDedicated,
		dedicatedCfg:   baseCfg,
		acquireReq: acpPoolAcquireRequest{
			Key:                   key,
			LaunchCfg:             pooledCfg,
			DedicatedLaunchCfg:    baseCfg,
			MaxSessionsPerProcess: poolCfg.MaxSessionsPerACPProcess,
			Deps:                  deps,
		},
	}, nil
}

func defaultACPCapabilities(supportsResume bool) *corev1.HarnessCapabilities {
	return &corev1.HarnessCapabilities{
		SupportsSteer:           false,
		SupportsFollowUp:        false,
		SupportsApprovalRewrite: false,
		SupportsCheckpointUndo:  false,
		UsesCoreModelCatalog:    false,
		SupportsSessionResume:   supportsResume,
		SupportsStreaming:       true,
		SupportsToolApproval:    true,
		SupportsSkillIsolation:  false,
		SupportsMcpOverride:     true,
	}
}

func resolveACPCommand(cfg *contracts.HarnessConfigEntry, opts map[string]string) string {
	if v := optionValue(opts, "command"); v != "" {
		return v
	}
	if v := optionValue(opts, "binary_path"); v != "" {
		return v
	}
	if cfg != nil {
		if v := strings.TrimSpace(cfg.BinaryPath); v != "" {
			return v
		}
		if v := configOption(cfg, "command"); v != "" {
			return v
		}
	}
	return strings.TrimSpace(os.Getenv(EnvACPCommand))
}
