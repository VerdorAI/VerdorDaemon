package external

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
	"github.com/VerdorAI/VerdorDaemon/internal/supervisor"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 导出 Antigravity 驱动与入口方法
// ==============================

// AntigravityDriver 为 Google Antigravity CLI（`agy`）实现 [harness.Driver] 契约。
//
// 主选协议（`protocol = "acp"`，默认）通过 [OpenACPSession] 启动 `agy acp --stdio`，
// 仅传递经 `agy acp --help` 验证的 CLI 标志（`--sandbox`、`--agent`、`--add-dir`、
// `--dangerously-skip-permissions`、`--log-file`），并通过 ACP RPC 应用 `mode`、`model` 与 `effort`。
//
// 回退协议（`protocol = "stream-json"`）在 [supervisor.ProcessSupervisor] 隔离下启动
// `agy --input-format stream-json --output-format stream-json -p=`，转发 `--mode`、`--model`、
// `--effort`、`--sandbox`、`--agent`、`--add-dir` 与 `--conversation <external_session_id>`，
// 并使用无 64 KiB 截断限制的 `bufio.Reader.ReadBytes('\n')` 持续读取 NDJSON 事件流。
type AntigravityDriver struct {
	daemonDir string                           // 可选守护进程根目录，用于读取托管清单 ~/.verdor/daemon/acp-agents/antigravity/manifest.json
	stateDir  string                           // 可选宿主机状态根目录，用于兜底定位隔离目录（harness-profiles/agy-clean 与 harness-accounts/antigravity/acct_*）
	proxyMgr  atomic.Pointer[netproxy.Manager] // 可选守护进程统一网络代理管理器（nil-safe）
	poolOnce  sync.Once                        // 懒初始化实例级连接池，确保并发测试零串扰
	pool      *acpMuxPool                      // 实例级按隔离指纹桶复用的 Antigravity ACP 共享连接池
}

// SetStateDir 注入或更新当前宿主机状态根目录（nil-safe），供隔离快照销毁在缺省 profile 下精准路由。
func (d *AntigravityDriver) SetStateDir(stateDir string) {
	if d == nil {
		return
	}
	d.stateDir = strings.TrimSpace(stateDir)
}

// SetNetworkProxy 注入或替换守护进程统一网络代理管理器（nil-safe）。
func (d *AntigravityDriver) SetNetworkProxy(mgr *netproxy.Manager) {
	if d == nil {
		return
	}
	d.proxyMgr.Store(mgr)
}

func (d *AntigravityDriver) networkProxy() *netproxy.Manager {
	if d == nil {
		return nil
	}
	return d.proxyMgr.Load()
}

// NewAntigravityDriver 创建 Antigravity（`agy`）执行引擎驱动实例。
func NewAntigravityDriver() *AntigravityDriver {
	return &AntigravityDriver{}
}

// NewAntigravityDriverWithDir 创建绑定守护进程根目录（支持托管 agy_acp_server 双轨回退）的 Antigravity 驱动实例。
func NewAntigravityDriverWithDir(daemonDir string) *AntigravityDriver {
	return &AntigravityDriver{daemonDir: strings.TrimSpace(daemonDir)}
}

// NewAntigravityDriverWithPaths 创建同时绑定守护进程根目录与宿主机状态目录的 Antigravity 驱动实例（BUG 0197）。
func NewAntigravityDriverWithPaths(daemonDir, stateDir string) *AntigravityDriver {
	return &AntigravityDriver{
		daemonDir: strings.TrimSpace(daemonDir),
		stateDir:  strings.TrimSpace(stateDir),
	}
}

// ProviderID 返回 Antigravity 的全局唯一逻辑助手标识。
func (d *AntigravityDriver) ProviderID() string {
	return "antigravity"
}

// CatalogOrder 返回 Antigravity 在国际一线精选组中的排列顺位。
func (d *AntigravityDriver) CatalogOrder() int {
	return 10
}

// InvalidatePool 标记当前驱动连接池内所有存量连接为 draining，停止接纳新会话并回收当下已空置的连接，
// 不强杀正在运行中的活跃逻辑会话。
func (d *AntigravityDriver) InvalidatePool() {
	clearAntigravityHostLoginStatusCache()
	d.muxPool().InvalidateAll()
}

// InvalidateAccountPool 仅精准驱逐归属指定 accountID 的 Antigravity 连接桶，绝不波及同引擎其他账号（design/0068）。
func (d *AntigravityDriver) InvalidateAccountPool(accountID string) {
	clearAntigravityHostLoginStatusCache()
	d.muxPool().InvalidateAccount(accountID)
}

// ClosePool 优雅关闭当前驱动连接池中的全部连接并终止受管外部子进程。
func (d *AntigravityDriver) ClosePool(ctx context.Context) error {
	return d.muxPool().Close(ctx)
}

// LivePooledProcessCount 返回当前驱动共享连接池中存活的外部 OS 进程总数。
func (d *AntigravityDriver) LivePooledProcessCount() int {
	return d.muxPool().LiveProcessCount()
}

// EvictIdlePooledProcesses 按空置超时与可选强制配额回收当前驱动共享连接池中的空桶进程，
// 返回本次实际终止回收的外部进程数量。
func (d *AntigravityDriver) EvictIdlePooledProcesses(ctx context.Context, idleTTL time.Duration, forceCount int) int {
	return d.muxPool().EvictIdle(ctx, idleTTL, forceCount)
}

// InspectAndReclaimPooledFDs 巡检当前驱动共享连接池中各存活 `agy` 子进程的文件描述符水位，
// 触发超标进程退场并即时回收空置进程。
func (d *AntigravityDriver) InspectAndReclaimPooledFDs(ctx context.Context, softMaxFDs int) []contracts.PooledProcessFDStatus {
	return d.muxPool().InspectAndReclaimPooledFDs(ctx, softMaxFDs)
}

// ForceClosePooledProcess 强制关闭指定 processKey 对应的失控 Antigravity 共享池进程。
func (d *AntigravityDriver) ForceClosePooledProcess(ctx context.Context, processKey string) bool {
	return d.muxPool().ForceClosePooledProcess(ctx, processKey)
}

// ForceCloseIsolatedTempCloneBucket 实现 [contracts.TempCloneBucketCloser]，
// 精确关闭指定 projectID 对应的独立 temp_clone 隔离桶并等待其底层 OS 进程退出，
// 绝不触碰任何普通共享桶或其他项目的进程（design/0105）。
func (d *AntigravityDriver) ForceCloseIsolatedTempCloneBucket(ctx context.Context, projectID string) error {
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
// 锁外导出 Antigravity ACP 共享连接池中的全部存活连接只读快照（design/0101）。
func (d *AntigravityDriver) SnapshotLiveHarnessPools() []contracts.PooledHarnessSnapshot {
	if d == nil {
		return nil
	}
	return d.muxPool().SnapshotPools("Google Antigravity")
}

// Kind 返回 [corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY]。
func (d *AntigravityDriver) Kind() corev1.HarnessKind {
	return corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY
}

// Probe 定位宿主机上的 `agy` 可执行文件并通过 `agy --version` 获取真实版本号，
// 按实际配置的协议返回可用性与能力元数据，缺失或禁用时绝不静默降级至其他驱动。
func (d *AntigravityDriver) Probe(ctx context.Context, cfg *contracts.HarnessConfigEntry) *corev1.HarnessInfo {
	protoName := resolveAntigravityProtocol(cfg, nil)
	if protoName != antigravityProtocolACP && protoName != antigravityProtocolStreamJSON {
		protoName = antigravityProtocolACP
	}

	info := &corev1.HarnessInfo{
		Kind:                   corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		Id:                     "antigravity",
		DisplayName:            "Google Antigravity",
		Protocol:               protoName,
		Group:                  corev1.HarnessGroup_HARNESS_GROUP_INTERNATIONAL,
		Tier:                   corev1.HarnessCatalogTier_HARNESS_CATALOG_TIER_FEATURED,
		IconKey:                "antigravity",
		InstallState:           corev1.HarnessInstallState_HARNESS_INSTALL_STATE_NOT_INSTALLED,
		SupportsManagedInstall: true,
		HomepageUrl:            "https://antigravity.google/docs/ide/extensions",
		InstallHint:            "参见 https://antigravity.google/docs/ide/extensions 安装 agy CLI",
		Capabilities:           antigravityCapabilities(protoName),
	}
	if d.daemonDir != "" {
		info.LatestRegistryVersion = readCachedRegistryVersion(d.daemonDir, "antigravity-acp")
	}

	if cfg != nil && !cfg.Enabled {
		info.Available = false
		info.InstallState = corev1.HarnessInstallState_HARNESS_INSTALL_STATE_DISABLED
		info.UnavailableReason = "disabled in daemon settings"
		return info
	}

	resolved := resolveAntigravityLaunchTarget(cfg, nil, d.daemonDir, protoName)
	info.HasSystemBinary = resolved.hasSystemBinary
	info.ManagedVersion = resolved.managedVersion
	if resolved.err != nil {
		info.Available = false
		info.UnavailableReason = fmt.Sprintf("antigravity CLI (agy) not found: %v", resolved.err)
		return info
	}

	if resolved.source == "managed" && resolved.managedManifest != nil {
		info.Available = true
		info.Version = resolved.managedManifest.Version
		info.InstallState = corev1.HarnessInstallState_HARNESS_INSTALL_STATE_MANAGED_INSTALLED
		info.InstalledSource = "managed"
		info.ResolvedBinary = resolved.managedManifest.EntryCmd
		info.Capabilities.SupportsSkillIsolation = false
		info.Capabilities.SupportsMcpOverride = true
		return info
	}

	sysBin := resolved.binaryPath
	version, err := probeAgyVersion(ctx, sysBin)
	if err != nil {
		info.Available = false
		info.UnavailableReason = fmt.Sprintf("failed to probe %s --version: %v", sysBin, err)
		return info
	}

	isoProbe := ProbeAntigravityIsolation(ctx, sysBin)
	if protoName == antigravityProtocolStreamJSON {
		info.Capabilities.SupportsSkillIsolation = isoProbe.SupportsStreamDisableSlashCommands && isoProbe.SupportsStreamGeminiDir
		info.Capabilities.SupportsMcpOverride = false
	} else {
		info.Capabilities.SupportsSkillIsolation = isoProbe.SupportsACPSkillIsolation
		info.Capabilities.SupportsMcpOverride = true
	}

	info.Available = true
	info.Version = version
	info.InstallState = corev1.HarnessInstallState_HARNESS_INSTALL_STATE_SYSTEM_INSTALLED
	info.InstalledSource = resolved.source
	info.ResolvedBinary = sysBin
	if loggedIn, _, checked := cachedInspectAntigravityHostLoginStatusWithProxy(ctx, sysBin, d.networkProxy()); checked {
		if loggedIn {
			info.AuthState = corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED
		} else {
			info.AuthState = corev1.HarnessAuthState_HARNESS_AUTH_STATE_REQUIRED
		}
	}
	return info
}

// Open 根据生效的协议模式（主选 `acp` 或回退 `stream-json`）启动 Antigravity 会话。
// 若配置显式禁用或二进制不可用返回包裹 [contracts.ErrPreconditionFailed] 的错误；
// 若请求了未知协议名称则返回包裹 [contracts.ErrInvalidArgument] 的错误。
func (d *AntigravityDriver) Open(
	ctx context.Context,
	opts contracts.OpenSessionOptions,
	cfg *contracts.HarnessConfigEntry,
	deps harness.DriverDeps,
) (contracts.HarnessSession, error) {
	if cfg != nil && !cfg.Enabled {
		return nil, fmt.Errorf("%w: antigravity harness is disabled in settings", contracts.ErrPreconditionFailed)
	}

	protoName := resolveAntigravityProtocol(cfg, opts.HarnessOptions)
	switch protoName {
	case antigravityProtocolACP, antigravityProtocolStreamJSON:
	default:
		return nil, fmt.Errorf("%w: unsupported antigravity protocol %q (expected %q or %q)",
			contracts.ErrInvalidArgument, protoName, antigravityProtocolACP, antigravityProtocolStreamJSON)
	}

	daemonDir := d.daemonDir
	if daemonDir == "" && deps.Config != nil {
		daemonDir = strings.TrimSpace(deps.Config.Paths().DaemonDir)
	}
	resolved := resolveAntigravityLaunchTarget(cfg, opts.HarnessOptions, daemonDir, protoName)
	if resolved.err != nil {
		return nil, fmt.Errorf("%w: antigravity CLI (agy) not found: %v", contracts.ErrPreconditionFailed, resolved.err)
	}
	if resolved.source == "managed" && resolved.managedManifest != nil {
		return d.openManagedAntigravityACP(ctx, resolved.managedManifest, opts, cfg, deps)
	}

	if protoName == antigravityProtocolStreamJSON {
		return openAntigravityStreamJSONWithProxy(ctx, resolved.binaryPath, opts, cfg, deps, d.networkProxy())
	}

	return d.openAntigravityACP(ctx, resolved.binaryPath, opts, cfg, deps)
}

type antigravityLaunchTarget struct {
	source          string // "override" | "system" | "managed" | ""
	binaryPath      string
	managedManifest *ManagedAgentManifest
	hasSystemBinary bool
	managedVersion  string
	err             error
}

// resolveAntigravityLaunchTarget 为 Probe / Open / Warmup / Auth 四条路径提供唯一权威的入口解析器（P1-6）：
// 显式 binary_path 覆盖最高优先，绝不被 prefer_source=managed 覆盖；随后在 system 与 managed（仅 ACP）间按偏好择优。
func resolveAntigravityLaunchTarget(
	cfg *contracts.HarnessConfigEntry,
	harnessOpts map[string]string,
	daemonDir string,
	protoName string,
) antigravityLaunchTarget {
	managedManifest, managedErr := ReadManagedAgentManifest(daemonDir, "antigravity")
	hasManaged := managedErr == nil && managedManifest != nil && strings.TrimSpace(managedManifest.EntryCmd) != ""
	if hasManaged {
		if _, statErr := os.Stat(managedManifest.EntryCmd); statErr != nil {
			hasManaged = false
			managedManifest = nil
		}
	}
	managedVer := ""
	if hasManaged {
		managedVer = managedManifest.Version
	}

	// 1. 显式 binary_path 覆盖最高优先，绝不被 prefer_source 抢占。
	if explicit := strings.TrimSpace(utility.FirstNonBlank(optionValue(harnessOpts, "binary_path"), configBinaryPath(cfg))); explicit != "" {
		binPath, err := resolveAgyBinary(cfg, harnessOpts)
		if err != nil {
			return antigravityLaunchTarget{
				managedVersion: managedVer,
				err:            err,
			}
		}
		return antigravityLaunchTarget{
			source:          "override",
			binaryPath:      binPath,
			hasSystemBinary: true,
			managedVersion:  managedVer,
		}
	}

	sysBin, sysErr := resolveAgyBinary(nil, nil)
	hasSys := sysErr == nil && strings.TrimSpace(sysBin) != ""
	preferManaged := strings.EqualFold(strings.TrimSpace(utility.FirstNonBlank(
		optionValue(harnessOpts, "prefer_source"),
		configOption(cfg, "prefer_source"),
	)), "managed")

	if preferManaged && hasManaged && protoName == antigravityProtocolACP {
		return antigravityLaunchTarget{
			source:          "managed",
			binaryPath:      managedManifest.EntryCmd,
			managedManifest: managedManifest,
			hasSystemBinary: hasSys,
			managedVersion:  managedVer,
		}
	}
	if hasSys {
		return antigravityLaunchTarget{
			source:          "system",
			binaryPath:      sysBin,
			hasSystemBinary: true,
			managedVersion:  managedVer,
		}
	}
	if hasManaged && protoName == antigravityProtocolACP {
		return antigravityLaunchTarget{
			source:          "managed",
			binaryPath:      managedManifest.EntryCmd,
			managedManifest: managedManifest,
			hasSystemBinary: false,
			managedVersion:  managedVer,
		}
	}
	if sysErr == nil {
		sysErr = fmt.Errorf("agy binary not found")
	}
	return antigravityLaunchTarget{
		hasSystemBinary: false,
		managedVersion:  managedVer,
		err:             sysErr,
	}
}

// ==============================
// 私有常量、契约断言与启动解析辅助
// ==============================

const (
	antigravityProtocolACP        = "acp"           // 默认选用的 Antigravity ACP 通信协议标识
	antigravityProtocolStreamJSON = "stream-json"   // 回退选用的 Antigravity NDJSON 多轮流式协议标识
	defaultAgyProbeTimeout        = 5 * time.Second // 执行 agy --version 探测的最大等待时长
	defaultStreamJSONReaderBuf    = 64 * 1024       // NDJSON 标准输出流初始读缓冲大小（字节）
	defaultStreamJSONInterruptLag = 2 * time.Second // stream-json 发送中断信号后强制中止会话的宽限时长
)

var (
	_ harness.Driver                           = (*AntigravityDriver)(nil)
	_ harness.PoolInvalidatableDriver          = (*AntigravityDriver)(nil)
	_ harness.AccountPoolInvalidatableDriver   = (*AntigravityDriver)(nil)
	_ harness.AccountWarmupDriver              = (*AntigravityDriver)(nil)
	_ harness.AccountQuotaProbeDriver          = (*AntigravityDriver)(nil)
	_ harness.PoolStatsDriver                  = (*AntigravityDriver)(nil)
	_ harness.PoolHealthDriver                 = (*AntigravityDriver)(nil)
	_ contracts.HarnessStoragePurger           = (*AntigravityDriver)(nil)
	_ contracts.HarnessRuntimeSnapshotProvider = (*AntigravityDriver)(nil)
	_ contracts.TempCloneBucketCloser          = (*AntigravityDriver)(nil)
)

func (d *AntigravityDriver) muxPool() *acpMuxPool {
	d.poolOnce.Do(func() {
		d.pool = newACPMuxPool()
	})
	return d.pool
}

func (d *AntigravityDriver) openAntigravityACP(
	ctx context.Context,
	binPath string,
	opts contracts.OpenSessionOptions,
	cfg *contracts.HarnessConfigEntry,
	deps harness.DriverDeps,
) (contracts.HarnessSession, error) {
	plan, err := prepareAntigravityACPLaunchPlanWithProxy(ctx, binPath, opts, cfg, deps, d.networkProxy())
	if err != nil {
		return nil, err
	}
	if plan.forceDedicated {
		return OpenACPSession(ctx, plan.dedicatedCfg, deps)
	}
	return d.muxPool().AcquireSession(ctx, plan.acquireReq)
}

func (d *AntigravityDriver) openManagedAntigravityACP(
	ctx context.Context,
	manifest *ManagedAgentManifest,
	opts contracts.OpenSessionOptions,
	cfg *contracts.HarnessConfigEntry,
	deps harness.DriverDeps,
) (contracts.HarnessSession, error) {
	plan, err := prepareManagedAntigravityACPLaunchPlanWithProxy(ctx, manifest, opts, cfg, deps, d.networkProxy())
	if err != nil {
		return nil, err
	}
	if plan.forceDedicated {
		return OpenACPSession(ctx, plan.dedicatedCfg, deps)
	}
	return d.muxPool().AcquireSession(ctx, plan.acquireReq)
}

func prepareManagedAntigravityACPLaunchPlanWithProxy(
	ctx context.Context,
	manifest *ManagedAgentManifest,
	opts contracts.OpenSessionOptions,
	cfg *contracts.HarnessConfigEntry,
	deps harness.DriverDeps,
	proxyMgr *netproxy.Manager,
) (*acpDriverLaunchPlan, error) {
	if manifest == nil || strings.TrimSpace(manifest.EntryCmd) == "" {
		return nil, fmt.Errorf("%w: managed antigravity manifest missing entry_cmd", contracts.ErrPreconditionFailed)
	}
	// 托管版官方 antigravity-acp 二进制为独立 ACP 服务器（如 agy_acp_server.par/.exe），
	// 直接启动即可，不附加 `agy acp --stdio`，也不使用 `agy clean` 清理路径。
	args := append([]string(nil), manifest.Args...)
	extraArgs := parseArgsOption(utility.FirstNonBlank(optionValue(opts.HarnessOptions, "extra_args"), configOption(cfg, "extra_args")))
	if len(extraArgs) > 0 {
		args = append(args, extraArgs...)
	}
	cmdPath, wrappedArgs := wrapWindowsCmdIfNeeded(manifest.EntryCmd, args)
	baseEnv := enrichedProcessEnv(mergeProfileEnvSlice(buildProcessEnvWithProxy(proxyMgr, cfg, opts.HarnessOptions), manifest.Env), filepath.Dir(manifest.EntryCmd))
	env := netproxy.FinalizeChildEnv(buildAntigravityAccountRuntimeEnv(baseEnv, opts.AccountRuntime))
	accountID := effectiveAccountID(opts.AccountID, opts.AccountRuntime)
	poolCfg := resolveHarnessPoolConfig(ctx, deps)
	enableTerminalHost := shouldEnableACPTerminalHost(opts, cfg, deps)
	promoteAfter := resolveBGTrackPromoteAfter(opts, cfg)
	skipPermissions := shouldSkipPermissions(cfg, opts.HarnessOptions)
	rawMode := utility.FirstNonBlank(
		optionValue(opts.HarnessOptions, "mode"),
		optionValue(opts.HarnessOptions, "permission_mode"),
		configOption(cfg, "mode"),
		configPermissionMode(cfg),
	)
	mode := mapAgyMode(rawMode)
	model := utility.FirstNonBlank(optionValue(opts.HarnessOptions, "model"), opts.ModelID, configOption(cfg, "model"))
	explicitEffort, _ := contracts.ExtractEffortFromHarnessOptions(opts.HarnessOptions)
	effort := utility.FirstNonBlank(explicitEffort, configOption(cfg, "effort"), configOption(cfg, "thought_level"))
	explicitAddDirs := parseListOption(utility.FirstNonBlank(
		optionValue(opts.HarnessOptions, "add_dir"),
		optionValue(opts.HarnessOptions, "add_dirs"),
		configOption(cfg, "add_dir"),
		configOption(cfg, "add_dirs"),
	))
	addDirs := mergeAllowedDirs(explicitAddDirs, opts.SandboxAllowedPaths)

	launchCfg := ACPLaunchConfig{
		Kind:                       corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		ProviderID:                 "antigravity",
		Command:                    cmdPath,
		Args:                       wrappedArgs,
		Env:                        env,
		SessionID:                  opts.SessionID,
		ProjectID:                  opts.ProjectID,
		WorkspaceRoot:              opts.WorkspaceRoot,
		EffectiveCWD:               opts.EffectiveCWD,
		ExternalSessionID:          opts.ExternalSessionID,
		Label:                      "antigravity-managed-acp",
		Protocol:                   antigravityProtocolACP,
		Mode:                       mode,
		Model:                      model,
		Effort:                     effort,
		StaticAdditionalDirs:       explicitAddDirs,
		AdditionalDirs:             addDirs,
		SandboxAllowedPaths:        opts.SandboxAllowedPaths,
		AllowedLogRoots:            buildAntigravityAllowedLogRoots(opts, env, nil),
		BaseSystemPrompt:           composeEffectiveSystemPrompt(opts.Instruction.Content, opts.RegisteredReposSummary),
		SkillsSummary:              opts.SkillsSummary,
		DisableAgyMetaSystemPrompt: shouldDisableAgyMetaSystemPrompt(opts, cfg),
		MCPBridge:                  opts.MCPBridge,
		SupportsSkillIsolation:     false,
		AutoApprovePermissions:     skipPermissions,
		RestartOnModeSwitch:        false,
		EnableElicitation:          poolCfg.EnableACPElicitation,
		EnableTerminalHost:         enableTerminalHost,
		PromoteAfter:               promoteAfter,
		PurgeProfileJSON:           `{"managed":true}`,
	}

	forceDedicated := !poolCfg.ACPMultiplexingEnabled ||
		hasProcessPerSessionFlag(extraArgs, cfg, opts.HarnessOptions) ||
		len(explicitAddDirs) > 0

	key := buildACPBucketKey(acpBucketKeyInput{
		Kind:               corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		ProviderID:         "antigravity",
		AccountID:          accountID,
		BinaryPath:         cmdPath,
		IsolationMode:      "managed",
		AutoApprove:        skipPermissions,
		EnableElicitation:  poolCfg.EnableACPElicitation,
		EnableTerminalHost: enableTerminalHost,
		WorkspaceScope:     resolveAntigravityWorkspaceScope(opts.ProjectID, opts.WorkspaceRoot, opts.EffectiveCWD, opts.HasTempCloneMount),
		Args:               wrappedArgs,
		Env:                env,
	})

	return &acpDriverLaunchPlan{
		forceDedicated: forceDedicated,
		dedicatedCfg:   launchCfg,
		acquireReq: acpPoolAcquireRequest{
			Key:                   key,
			LaunchCfg:             launchCfg,
			DedicatedLaunchCfg:    launchCfg,
			MaxSessionsPerProcess: poolCfg.MaxSessionsPerACPProcess,
			Deps:                  deps,
		},
	}, nil
}

func prepareAntigravityACPLaunchPlan(
	ctx context.Context,
	binPath string,
	opts contracts.OpenSessionOptions,
	cfg *contracts.HarnessConfigEntry,
	deps harness.DriverDeps,
) (*acpDriverLaunchPlan, error) {
	return prepareAntigravityACPLaunchPlanWithProxy(ctx, binPath, opts, cfg, deps, nil)
}

func prepareAntigravityACPLaunchPlanWithProxy(
	ctx context.Context,
	binPath string,
	opts contracts.OpenSessionOptions,
	cfg *contracts.HarnessConfigEntry,
	deps harness.DriverDeps,
	proxyMgr *netproxy.Manager,
) (*acpDriverLaunchPlan, error) {
	isoProbe := ProbeAntigravityIsolation(ctx, binPath)
	isoMode := resolveIsolationMode(opts.IsolationMode, cfg)
	isoBuilder := NewIsolationProfileBuilderFromConfig(deps.Config)
	wantAuth := shouldRequireAntigravityAuth(binPath, cfg, opts.HarnessOptions)
	isNonDefault := isManagedNonDefaultAccount(opts.AccountRuntime)
	isoProfile, err := isoBuilder.BuildAntigravityProfile(AntigravityProfileOptions{
		IsolationMode: isoMode,
		Protocol:      antigravityProtocolACP,
		Probe:         isoProbe,
		RequireAuth:   wantAuth && isNonDefault,
		Account:       opts.AccountRuntime,
	})
	if err != nil {
		return nil, err
	}
	if wantAuth && !isNonDefault && !isoProfile.HasAuth {
		if loggedIn, _, checked := inspectAntigravityLoginStatusWithProxy(ctx, binPath, nil, proxyMgr); !checked || !loggedIn {
			diag := isoProfile.AuthDiagnostic
			if diag == "" {
				diag = "Antigravity 尚未登录，请先运行 `agy login` 完成授权"
			}
			return nil, fmt.Errorf("%w: antigravity auth required: %s", contracts.ErrPreconditionFailed, diag)
		}
	}

	// 仅传递经 `agy acp --help` 验证支持的标志：
	// --stdio、--include-default-customizations=false、--gemini-dir、--sandbox、--agent、--add-dir（仅 1:1 独占模式）、
	// --dangerously-skip-permissions、--log-file。
	// --mode、--model 与 --effort 不是 `agy acp` 的 CLI 标志，需写入 ACPLaunchConfig 经 RPC 下发。
	baseArgs := []string{"acp", "--stdio"}
	if len(isoProfile.ExtraACPArgs) > 0 {
		baseArgs = append(baseArgs, isoProfile.ExtraACPArgs...)
	}

	sandbox := isTruthyOption(utility.FirstNonBlank(optionValue(opts.HarnessOptions, "sandbox"), configOption(cfg, "sandbox")))
	if sandbox {
		baseArgs = append(baseArgs, "--sandbox")
	}
	agent := utility.FirstNonBlank(optionValue(opts.HarnessOptions, "agent"), configOption(cfg, "agent"))
	if agent != "" {
		baseArgs = append(baseArgs, "--agent", agent)
	}
	skipPermissions := shouldSkipPermissions(cfg, opts.HarnessOptions)
	if skipPermissions {
		baseArgs = append(baseArgs, "--dangerously-skip-permissions")
	}

	explicitAddDirs := parseListOption(utility.FirstNonBlank(
		optionValue(opts.HarnessOptions, "add_dir"),
		optionValue(opts.HarnessOptions, "add_dirs"),
		configOption(cfg, "add_dir"),
		configOption(cfg, "add_dirs"),
	))
	addDirs := mergeAllowedDirs(explicitAddDirs, opts.SandboxAllowedPaths)

	logFile := utility.FirstNonBlank(optionValue(opts.HarnessOptions, "log_file"), configOption(cfg, "log_file"))
	extraArgs := parseArgsOption(utility.FirstNonBlank(optionValue(opts.HarnessOptions, "extra_args"), configOption(cfg, "extra_args")))

	// 共享池候选参数严禁携带进程级 --add-dir（防止跨会话 OS 层目录穿透），仅通过会话级 AdditionalDirectories 下发。
	pooledArgs := append([]string(nil), baseArgs...)
	if cleanedExtra := stripSessionSpecificArgs(extraArgs); len(cleanedExtra) > 0 {
		pooledArgs = append(pooledArgs, cleanedExtra...)
	}

	// 1:1 独占模式或门禁回退时保留原生进程级 --add-dir、--log-file 与原始 extraArgs。
	dedicatedArgs := append([]string(nil), baseArgs...)
	for _, dir := range addDirs {
		dedicatedArgs = append(dedicatedArgs, "--add-dir", dir)
	}
	if logFile != "" {
		dedicatedArgs = append(dedicatedArgs, "--log-file", logFile)
	}
	if len(extraArgs) > 0 {
		dedicatedArgs = append(dedicatedArgs, extraArgs...)
	}

	poolCfg := resolveHarnessPoolConfig(ctx, deps)
	enableTerminalHost := shouldEnableACPTerminalHost(opts, cfg, deps)
	promoteAfter := resolveBGTrackPromoteAfter(opts, cfg)
	forceDedicated := !poolCfg.ACPMultiplexingEnabled ||
		hasProcessPerSessionFlag(extraArgs, cfg, opts.HarnessOptions) ||
		len(explicitAddDirs) > 0 ||
		hasCLIAddDirFlag(extraArgs)

	rawMode := utility.FirstNonBlank(
		optionValue(opts.HarnessOptions, "mode"),
		optionValue(opts.HarnessOptions, "permission_mode"),
		configOption(cfg, "mode"),
		configPermissionMode(cfg),
	)
	mode := mapAgyMode(rawMode)
	model := utility.FirstNonBlank(optionValue(opts.HarnessOptions, "model"), opts.ModelID, configOption(cfg, "model"))
	explicitEffort, _ := contracts.ExtractEffortFromHarnessOptions(opts.HarnessOptions)
	effort := utility.FirstNonBlank(explicitEffort, configOption(cfg, "effort"), configOption(cfg, "thought_level"))
	baseEnv := enrichedProcessEnv(buildProcessEnvWithProxy(proxyMgr, cfg, opts.HarnessOptions), filepath.Dir(binPath))
	env := netproxy.FinalizeChildEnv(buildAntigravityAccountRuntimeEnv(baseEnv, opts.AccountRuntime))
	accountID := effectiveAccountID(opts.AccountID, opts.AccountRuntime)

	baseLaunchCfg := ACPLaunchConfig{
		Kind:                       corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		ProviderID:                 "antigravity",
		Command:                    binPath,
		Env:                        env,
		SessionID:                  opts.SessionID,
		ProjectID:                  opts.ProjectID,
		WorkspaceRoot:              opts.WorkspaceRoot,
		EffectiveCWD:               opts.EffectiveCWD,
		ExternalSessionID:          opts.ExternalSessionID,
		Label:                      "antigravity-acp",
		Protocol:                   antigravityProtocolACP,
		Mode:                       mode,
		Model:                      model,
		Effort:                     effort,
		StaticAdditionalDirs:       explicitAddDirs,
		AdditionalDirs:             addDirs,
		SandboxAllowedPaths:        opts.SandboxAllowedPaths,
		AllowedLogRoots:            buildAntigravityAllowedLogRoots(opts, env, isoProfile),
		BaseSystemPrompt:           composeEffectiveSystemPrompt(opts.Instruction.Content, opts.RegisteredReposSummary),
		SkillsSummary:              opts.SkillsSummary,
		DisableAgyMetaSystemPrompt: shouldDisableAgyMetaSystemPrompt(opts, cfg),
		MCPBridge:                  opts.MCPBridge,
		SupportsSkillIsolation:     isoProfile.SupportsSkillIsolation,
		AutoApprovePermissions:     skipPermissions,
		RestartOnModeSwitch:        true,
		EnableElicitation:          poolCfg.EnableACPElicitation,
		EnableTerminalHost:         enableTerminalHost,
		PromoteAfter:               promoteAfter,
		PurgeProfileJSON:           buildAntigravityPurgeProfileJSON(binPath, accountID, isoProfile),
	}

	pooledCfg := baseLaunchCfg
	pooledCfg.Args = pooledArgs

	dedicatedCfg := baseLaunchCfg
	dedicatedCfg.Args = dedicatedArgs

	key := buildACPBucketKey(acpBucketKeyInput{
		Kind:               corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		ProviderID:         "antigravity",
		AccountID:          accountID,
		BinaryPath:         binPath,
		IsolationMode:      isoProfile.Mode,
		ProfileDir:         isoProfile.ProfileDir,
		AutoApprove:        skipPermissions,
		Sandbox:            sandbox,
		Agent:              agent,
		EnableElicitation:  poolCfg.EnableACPElicitation,
		EnableTerminalHost: enableTerminalHost,
		WorkspaceScope:     resolveAntigravityWorkspaceScope(opts.ProjectID, opts.WorkspaceRoot, opts.EffectiveCWD, opts.HasTempCloneMount),
		Args:               pooledArgs,
		Env:                env,
	})

	return &acpDriverLaunchPlan{
		forceDedicated: forceDedicated,
		dedicatedCfg:   dedicatedCfg,
		acquireReq: acpPoolAcquireRequest{
			Key:                   key,
			LaunchCfg:             pooledCfg,
			DedicatedLaunchCfg:    dedicatedCfg,
			MaxSessionsPerProcess: poolCfg.MaxSessionsPerACPProcess,
			Deps:                  deps,
		},
	}, nil
}

func openAntigravityStreamJSON(
	ctx context.Context,
	binPath string,
	opts contracts.OpenSessionOptions,
	cfg *contracts.HarnessConfigEntry,
	deps harness.DriverDeps,
) (contracts.HarnessSession, error) {
	return openAntigravityStreamJSONWithProxy(ctx, binPath, opts, cfg, deps, nil)
}

func openAntigravityStreamJSONWithProxy(
	ctx context.Context,
	binPath string,
	opts contracts.OpenSessionOptions,
	cfg *contracts.HarnessConfigEntry,
	deps harness.DriverDeps,
	proxyMgr *netproxy.Manager,
) (contracts.HarnessSession, error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}

	workspaceRoot := strings.TrimSpace(opts.WorkspaceRoot)
	effectiveCWD := strings.TrimSpace(opts.EffectiveCWD)
	if effectiveCWD == "" {
		effectiveCWD = workspaceRoot
	}
	if workspaceRoot == "" {
		workspaceRoot = effectiveCWD
	}
	if workspaceRoot == "" {
		wd, err := os.Getwd()
		if err != nil {
			return nil, fmt.Errorf("resolve working directory: %w", err)
		}
		workspaceRoot = wd
		effectiveCWD = wd
	}
	var err error
	if workspaceRoot, err = filepath.Abs(workspaceRoot); err != nil {
		return nil, fmt.Errorf("resolve absolute workspace root: %w", err)
	}
	if effectiveCWD, err = filepath.Abs(effectiveCWD); err != nil {
		return nil, fmt.Errorf("resolve absolute cwd: %w", err)
	}

	sup := deps.Supervisor
	if sup == nil {
		sup, err = supervisor.NewProcessSupervisor("", "ephemeral")
		if err != nil {
			return nil, fmt.Errorf("create fallback process supervisor: %w", err)
		}
	}

	stdinR, stdinW, err := os.Pipe()
	if err != nil {
		return nil, fmt.Errorf("create stdin pipe: %w", err)
	}
	stdoutR, stdoutW, err := os.Pipe()
	if err != nil {
		_ = stdinR.Close()
		_ = stdinW.Close()
		return nil, fmt.Errorf("create stdout pipe: %w", err)
	}

	stderrBuf := newTailBuffer(defaultStderrTailBytes)
	isoProbe := ProbeAntigravityIsolation(ctx, binPath)
	isoMode := resolveIsolationMode(opts.IsolationMode, cfg)
	wantAuth := shouldRequireAntigravityAuth(binPath, cfg, opts.HarnessOptions)
	isNonDefault := isManagedNonDefaultAccount(opts.AccountRuntime)
	isoProfile, isoErr := NewIsolationProfileBuilderFromConfig(deps.Config).BuildAntigravityProfile(AntigravityProfileOptions{
		IsolationMode: isoMode,
		Protocol:      antigravityProtocolStreamJSON,
		Probe:         isoProbe,
		RequireAuth:   wantAuth && isNonDefault,
		Account:       opts.AccountRuntime,
	})
	if isoErr != nil {
		_ = stdinR.Close()
		_ = stdinW.Close()
		_ = stdoutR.Close()
		_ = stdoutW.Close()
		return nil, isoErr
	}
	if wantAuth && !isNonDefault && !isoProfile.HasAuth {
		if loggedIn, _, checked := inspectAntigravityLoginStatusWithProxy(ctx, binPath, nil, proxyMgr); !checked || !loggedIn {
			_ = stdinR.Close()
			_ = stdinW.Close()
			_ = stdoutR.Close()
			_ = stdoutW.Close()
			diag := isoProfile.AuthDiagnostic
			if diag == "" {
				diag = "Antigravity 尚未登录，请先运行 `agy login` 完成授权"
			}
			return nil, fmt.Errorf("%w: antigravity auth required: %s", contracts.ErrPreconditionFailed, diag)
		}
	}

	args := buildAgyStreamJSONArgs(opts, cfg)
	if len(isoProfile.ExtraStreamArgs) > 0 {
		args = append(args, isoProfile.ExtraStreamArgs...)
	}

	streamBaseEnv := enrichedProcessEnv(buildProcessEnvWithProxy(proxyMgr, cfg, opts.HarnessOptions), filepath.Dir(binPath))
	streamEnv := netproxy.FinalizeChildEnv(buildAntigravityAccountRuntimeEnv(streamBaseEnv, opts.AccountRuntime))
	mp, err := sup.StartCommand(context.Background(), supervisor.ProcessSpec{
		Name:      binPath,
		Args:      args,
		Dir:       effectiveCWD,
		Env:       streamEnv,
		Stdin:     stdinR,
		Stdout:    stdoutW,
		Stderr:    stderrBuf,
		Scope:     "harness",
		SessionID: opts.SessionID,
		Label:     "antigravity-stream-json",
	})
	_ = stdinR.Close()
	_ = stdoutW.Close()
	if err != nil {
		_ = stdinW.Close()
		_ = stdoutR.Close()
		return nil, fmt.Errorf("start antigravity stream-json process %q: %w", binPath, err)
	}

	streamCaps := antigravityCapabilities(antigravityProtocolStreamJSON)
	streamCaps.SupportsSkillIsolation = isoProfile.SupportsSkillIsolation

	extID := strings.TrimSpace(opts.ExternalSessionID)
	sess := &antigravityStreamSession{
		sessionID:         strings.TrimSpace(opts.SessionID),
		workspaceRoot:     workspaceRoot,
		effectiveCWD:      effectiveCWD,
		allowedLogRoots:   buildAntigravityAllowedLogRoots(opts, streamEnv, isoProfile),
		externalSessionID: extID,
		// stream-json 模式无 MCP 工具通道，严禁拼入 SkillsSummary 防模型幻觉，但修复补齐 Instruction.Content（design/0095）。
		pendingSystemPrompt: composeEffectiveSystemPrompt(opts.Instruction.Content, opts.RegisteredReposSummary),
		summaryInjected:     opts.Restoring && extID != "",
		caps:                streamCaps,
		proc:                mp,
		stdinW:              stdinW,
		stdoutR:             stdoutR,
		stderrBuf:           stderrBuf,
		events:              make(chan contracts.CanonicalEvent, defaultEventBufSize),
		toolCallNames:       make(map[string]string),
		closedCh:            make(chan struct{}),
		eventsClosed:        make(chan struct{}),
		readDone:            make(chan struct{}),
		watchDone:           make(chan struct{}),
	}
	sess.initBGTracker(resolveBGTrackPromoteAfter(opts, cfg), nil)

	go sess.readLoop()
	go sess.watchProcess()

	return sess, nil
}

func antigravityCapabilities(protoName string) *corev1.HarnessCapabilities {
	if protoName == antigravityProtocolStreamJSON {
		return &corev1.HarnessCapabilities{
			SupportsSteer:           false,
			SupportsFollowUp:        false,
			SupportsApprovalRewrite: false,
			SupportsCheckpointUndo:  false,
			UsesCoreModelCatalog:    false,
			SupportsSessionResume:   true,
			SupportsStreaming:       true,
			SupportsToolApproval:    false,
			SupportsSkillIsolation:  false,
			SupportsMcpOverride:     false,
			PromptImageCapability:   corev1.PromptImageCapability_PROMPT_IMAGE_CAPABILITY_SUPPORTED,
		}
	}
	return &corev1.HarnessCapabilities{
		SupportsSteer:                     false,
		SupportsFollowUp:                  false,
		SupportsApprovalRewrite:           false,
		SupportsCheckpointUndo:            false,
		UsesCoreModelCatalog:              false,
		SupportsSessionResume:             true,
		SupportsStreaming:                 true,
		SupportsToolApproval:              true,
		SupportsSkillIsolation:            false,
		SupportsMcpOverride:               true,
		SupportsConversationRollback:      true,
		SupportsCrossProviderContinuation: true,
		SupportsNativeModelSwitch:         true,
		PromptImageCapability:             corev1.PromptImageCapability_PROMPT_IMAGE_CAPABILITY_SUPPORTED,
	}
}

func buildACPAllowedLogRoots(cfg ACPLaunchConfig, workspaceRoot, effectiveCWD string, allowedPaths []string) []string {
	seen := make(map[string]struct{})
	var roots []string
	addRoot := func(raw string) {
		p := strings.TrimSpace(raw)
		if p == "" || !filepath.IsAbs(p) {
			return
		}
		clean := filepath.Clean(p)
		if _, dup := seen[clean]; dup {
			return
		}
		seen[clean] = struct{}{}
		roots = append(roots, clean)
	}

	for _, r := range cfg.AllowedLogRoots {
		addRoot(r)
	}
	addRoot(workspaceRoot)
	addRoot(effectiveCWD)
	for _, p := range allowedPaths {
		addRoot(p)
	}
	return roots
}

func buildAntigravityAllowedLogRoots(opts contracts.OpenSessionOptions, env []string, isoProfile *AntigravityIsolationProfile) []string {
	seen := make(map[string]struct{})
	var roots []string
	addRoot := func(raw string) {
		p := strings.TrimSpace(raw)
		if p == "" || !filepath.IsAbs(p) {
			return
		}
		clean := filepath.Clean(p)
		if _, dup := seen[clean]; dup {
			return
		}
		seen[clean] = struct{}{}
		roots = append(roots, clean)
	}
	// 严格收窄至 antigravity-cli 下的日志子目录（brain / log / persistent_terminals），
	// 绝不放行直接存放 OAuth 凭据（antigravity-oauth-token / oauth_creds.json）的父级目录。
	addAntigravityCLISubdirs := func(cliRoot string) {
		base := strings.TrimSpace(cliRoot)
		if base == "" || !filepath.IsAbs(base) {
			return
		}
		addRoot(filepath.Join(base, "brain"))
		addRoot(filepath.Join(base, "log"))
		addRoot(filepath.Join(base, "persistent_terminals"))
	}

	addRoot(opts.WorkspaceRoot)
	addRoot(opts.EffectiveCWD)
	for _, p := range opts.SandboxAllowedPaths {
		addRoot(p)
	}
	if isoProfile != nil && strings.TrimSpace(isoProfile.ProfileDir) != "" {
		addAntigravityCLISubdirs(filepath.Join(strings.TrimSpace(isoProfile.ProfileDir), "antigravity-cli"))
	}
	if opts.AccountRuntime != nil && strings.TrimSpace(opts.AccountRuntime.IsolatedDir) != "" {
		iso := strings.TrimSpace(opts.AccountRuntime.IsolatedDir)
		addAntigravityCLISubdirs(filepath.Join(iso, ".gemini", "antigravity-cli"))
		addAntigravityCLISubdirs(filepath.Join(iso, "antigravity-cli"))
	}
	for _, kv := range env {
		k, v, ok := strings.Cut(kv, "=")
		if !ok {
			continue
		}
		v = strings.TrimSpace(v)
		switch strings.ToUpper(strings.TrimSpace(k)) {
		case "GEMINI_CLI_HOME", "ANTIGRAVITY_CLI_HOME", "GEMINI_DIR":
			addAntigravityCLISubdirs(filepath.Join(v, "antigravity-cli"))
			addAntigravityCLISubdirs(v)
		case "HOME", "USERPROFILE":
			addAntigravityCLISubdirs(filepath.Join(v, ".gemini", "antigravity-cli"))
		}
	}
	if homeDir, err := os.UserHomeDir(); err == nil && strings.TrimSpace(homeDir) != "" {
		addAntigravityCLISubdirs(filepath.Join(homeDir, ".gemini", "antigravity-cli"))
	}
	return roots
}

func resolveAntigravityProtocol(cfg *contracts.HarnessConfigEntry, opts map[string]string) string {
	p := strings.ToLower(utility.FirstNonBlank(
		optionValue(opts, "protocol"),
		configOption(cfg, "protocol"),
	))
	if p == "" {
		return antigravityProtocolACP
	}
	return p
}

func resolveAgyBinary(cfg *contracts.HarnessConfigEntry, opts map[string]string) (string, error) {
	if explicit := utility.FirstNonBlank(optionValue(opts, "binary_path"), optionValue(opts, "command")); explicit != "" {
		return resolveExecutable(explicit)
	}
	if cfg != nil && strings.TrimSpace(cfg.BinaryPath) != "" {
		// 配置了显式 binary_path 时严禁静默回退到 PATH 检索，避免掩盖路径配置错误。
		return resolveExecutable(cfg.BinaryPath)
	}

	var extra []string
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		extra = append(extra, filepath.Join(home, ".local", "bin", "agy"))
	}
	if resolved, err := findCommandWithFallback("agy", extra...); err == nil {
		return resolved, nil
	}
	return "", errors.New("executable \"agy\" not found in PATH or common user bin directories")
}

func probeAgyVersion(ctx context.Context, binPath string) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	probeCtx, cancel := context.WithTimeout(ctx, defaultAgyProbeTimeout)
	defer cancel()

	cmd := utility.NewHiddenCommandContext(probeCtx, binPath, "--version")
	cmd.Env = enrichedProcessEnv(nil, filepath.Dir(binPath))
	out, err := cmd.CombinedOutput()
	if err != nil {
		trimmed := strings.TrimSpace(string(out))
		if trimmed != "" {
			return "", fmt.Errorf("%w: %s", err, trimmed)
		}
		return "", err
	}
	for _, line := range strings.Split(string(out), "\n") {
		if trimmed := strings.TrimSpace(line); trimmed != "" {
			return trimmed, nil
		}
	}
	return "unknown", nil
}

func mapAgyMode(mode string) string {
	trimmed := strings.ToLower(strings.TrimSpace(mode))
	if trimmed == "" || trimmed == "default" || contracts.IsYOLOPermissionMode(trimmed) {
		return ""
	}
	switch trimmed {
	case "accept-edits", "accept_edits", "auto", "plan":
		if strings.EqualFold(mode, "accept_edits") {
			return "accept-edits"
		}
		return trimmed
	default:
		return strings.TrimSpace(mode)
	}
}

func shouldSkipPermissions(cfg *contracts.HarnessConfigEntry, opts map[string]string) bool {
	if raw := utility.FirstNonBlank(
		optionValue(opts, "dangerously_skip_permissions"),
		configOption(cfg, "dangerously_skip_permissions"),
	); raw != "" {
		if isTruthyOption(raw) {
			return true
		}
		if strings.EqualFold(strings.TrimSpace(raw), "false") || strings.TrimSpace(raw) == "0" {
			return false
		}
	}
	permMode := utility.FirstNonBlank(
		optionValue(opts, "mode"),
		optionValue(opts, "permission_mode"),
		configPermissionMode(cfg),
	)
	return contracts.IsYOLOPermissionMode(permMode)
}
