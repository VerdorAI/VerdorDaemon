package external

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	acp "github.com/coder/acp-go-sdk"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
	"github.com/VerdorAI/VerdorDaemon/internal/supervisor"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 导出托管清单结构与声明式 ACP 驱动
// ==============================

const (
	defaultFingerprintTimeout = 1500 * time.Millisecond
	managedAgentsDirName      = "acp-agents"
	managedManifestFileName   = "manifest.json"
	registryCacheFileName     = "acp-registry.json"
)

// ManagedAgentManifest 记录由 [ACPManagedInstaller] 原子写入 `~/.verdor/daemon/acp-agents/<provider_id>/manifest.json` 的托管版本清单。
type ManagedAgentManifest struct {
	ProviderID       string            `json:"provider_id"`                 // 逻辑助手标识
	RegistryID       string            `json:"registry_id,omitempty"`       // 官方 ACP Registry ID
	Version          string            `json:"version"`                     // 当前激活版本号
	DistributionKind string            `json:"distribution_kind"`           // binary | npm-prefix | uv-tool
	EntryCmd         string            `json:"entry_cmd"`                   // 规范化绝对可执行入口路径
	Args             []string          `json:"args,omitempty"`              // 托管入口默认启动参数
	Env              map[string]string `json:"env,omitempty"`               // 托管入口默认环境变量
	SHA256           string            `json:"sha256,omitempty"`            // 原始归档 SHA-256（无签名确认时为空）
	InstalledUnixMs  int64             `json:"installed_unix_ms,omitempty"` // 安装完成时间（Unix 毫秒）
}

// ACPProfileDriver 为 24 款精选原生态 ACP 软件及用户自定义具名 ACP 代理（`custom:<slug>`）提供统一声明式驱动实现，
// 共享 [OpenACPSession] 与实例级按隔离指纹桶复用的 [acpMuxPool]。
type ACPProfileDriver struct {
	profile    ACPProviderProfile
	customSpec *contracts.CustomACPProviderSpec // 非 nil 时表示用户自定义具名 ACP 代理
	isCustom   bool
	daemonDir  string                           // 可选守护进程根目录，供探测托管清单 ~/.verdor/daemon/acp-agents/<id>/manifest.json
	proxyMgr   atomic.Pointer[netproxy.Manager] // 可选守护进程统一网络代理管理器（nil-safe）

	poolOnce          sync.Once
	pool              *acpMuxPool
	dedicatedFallback atomic.Bool // 复用桶二次建会非取消失败后自动退回 1:1 独占

	authStateMu         sync.RWMutex
	authState           corev1.HarnessAuthState
	authMethods         []contracts.AuthMethodSpec
	canLogout           bool
	observedPromptImage corev1.PromptImageCapability
}

// SetNetworkProxy 注入或替换守护进程统一网络代理管理器（nil-safe）。
func (d *ACPProfileDriver) SetNetworkProxy(mgr *netproxy.Manager) {
	if d == nil {
		return
	}
	d.proxyMgr.Store(mgr)
}

func (d *ACPProfileDriver) networkProxy() *netproxy.Manager {
	if d == nil {
		return nil
	}
	return d.proxyMgr.Load()
}

// NewACPProfileDriver 基于静态精选 [ACPProviderProfile] 构造声明式 ACP 驱动实例。
func NewACPProfileDriver(profile ACPProviderProfile, daemonDir string) *ACPProfileDriver {
	return &ACPProfileDriver{
		profile:   cloneACPProviderProfile(profile),
		daemonDir: strings.TrimSpace(daemonDir),
		authState: corev1.HarnessAuthState_HARNESS_AUTH_STATE_UNKNOWN,
	}
}

// NewCustomACPProfileDriver 基于 settings.json 中的 [contracts.CustomACPProviderSpec] 构造具名自定义 ACP 驱动实例。
func NewCustomACPProfileDriver(slug string, spec contracts.CustomACPProviderSpec, daemonDir string) *ACPProfileDriver {
	cleanSlug := strings.ToLower(strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(slug), "custom:")))
	pid := "custom:" + cleanSlug
	displayName := strings.TrimSpace(spec.DisplayName)
	if displayName == "" {
		displayName = cleanSlug
	}
	policy := ACPMultiplexDedicatedOnly
	if spec.AllowMultiplexing {
		policy = ACPMultiplexAutoByCapability
	}
	cp := spec
	cp.Args = append([]string(nil), spec.Args...)
	cp.Env = maps.Clone(spec.Env)
	return &ACPProfileDriver{
		profile: ACPProviderProfile{
			ProviderID:         pid,
			DisplayName:        displayName,
			Group:              corev1.HarnessGroup_HARNESS_GROUP_CUSTOM,
			Tier:               corev1.HarnessCatalogTier_HARNESS_CATALOG_TIER_FEATURED,
			Order:              1000,
			ACPArgs:            append([]string(nil), spec.Args...),
			DefaultEnv:         cp.Env,
			MultiplexingPolicy: policy,
			IconKey:            "custom-acp",
		},
		customSpec: &cp,
		isCustom:   true,
		daemonDir:  strings.TrimSpace(daemonDir),
		authState:  corev1.HarnessAuthState_HARNESS_AUTH_STATE_UNKNOWN,
	}
}

// RegisterCuratedACPDrivers 向 [harness.Registry] 批量注册除 Antigravity 外的 24 款精选原生态 ACP 驱动，
// 并按需加载已持久化的 custom_acp_providers 以及历史 VERDOR_ACP_COMMAND（迁为 custom:legacy-acp）。
func RegisterCuratedACPDrivers(reg *harness.Registry, cfgMgr contracts.ConfigManager) {
	RegisterCuratedACPDriversWithProxy(reg, cfgMgr, nil)
}

// RegisterCuratedACPDriversWithProxy 向 [harness.Registry] 批量注册精选与自定义 ACP 驱动并注入统一网络代理管理器。
func RegisterCuratedACPDriversWithProxy(reg *harness.Registry, cfgMgr contracts.ConfigManager, proxyMgr *netproxy.Manager) {
	if reg == nil {
		return
	}
	daemonDir := ""
	if cfgMgr != nil {
		daemonDir = strings.TrimSpace(cfgMgr.Paths().DaemonDir)
	}
	for _, profile := range CuratedACPProfiles() {
		if profile.ProviderID == "antigravity" {
			// Antigravity 由专属双轨 AntigravityDriver 承接（保留 agy-clean 隔离与 agy clean 回收）。
			continue
		}
		drv := NewACPProfileDriver(profile, daemonDir)
		drv.SetNetworkProxy(proxyMgr)
		reg.Register(drv)
	}

	var settingsCfg *contracts.SettingsConfig
	if cfgMgr != nil {
		if cfg, err := cfgMgr.Settings(context.Background()); err == nil {
			settingsCfg = cfg
		}
	}
	if settingsCfg != nil {
		for slug, spec := range settingsCfg.CustomACPProviders {
			drv := NewCustomACPProfileDriver(slug, spec, daemonDir)
			drv.SetNetworkProxy(proxyMgr)
			reg.Register(drv)
		}
	}

	// 兼容存量 VERDOR_ACP_COMMAND 或 harnesses.acp.binary_path 配置：仅在显式非空时自动迁移为 custom:legacy-acp，
	// 未配置时彻底不再注册幽灵 "acp" 引擎。
	var legacyCmd string
	var legacyArgs []string
	var legacyEnabled = true
	if settingsCfg != nil {
		if entry, ok := settingsCfg.Harnesses["acp"]; ok {
			legacyCmd = utility.FirstNonBlank(strings.TrimSpace(entry.BinaryPath), strings.TrimSpace(entry.Options["command"]))
			legacyArgs = parseArgsOption(entry.Options["args"])
			legacyEnabled = entry.Enabled
		}
	}
	if legacyCmd == "" {
		legacyCmd = strings.TrimSpace(os.Getenv(EnvACPCommand))
	}
	if legacyCmd != "" {
		if _, exists := reg.DriverByProviderID("custom:legacy-acp"); !exists {
			drv := NewCustomACPProfileDriver("legacy-acp", contracts.CustomACPProviderSpec{
				DisplayName:       "自定义外部助手（迁移）",
				Command:           legacyCmd,
				Args:              legacyArgs,
				AllowMultiplexing: false,
				Enabled:           legacyEnabled,
			}, daemonDir)
			drv.SetNetworkProxy(proxyMgr)
			reg.Register(drv)
		}
	}
}

// Kind 返回 [corev1.HarnessKind_HARNESS_KIND_ACP]。
func (d *ACPProfileDriver) Kind() corev1.HarnessKind {
	return corev1.HarnessKind_HARNESS_KIND_ACP
}

// ProviderID 返回当前驱动负责的规范逻辑助手标识。
func (d *ACPProfileDriver) ProviderID() string {
	return d.profile.ProviderID
}

// CatalogOrder 返回同分组同层级内的确定性排列顺位。
func (d *ACPProfileDriver) CatalogOrder() int {
	return d.profile.Order
}

// Profile 返回当前驱动关联的只读 [ACPProviderProfile] 副本。
func (d *ACPProfileDriver) Profile() ACPProviderProfile {
	return cloneACPProviderProfile(d.profile)
}

// InvalidatePool 标记当前驱动共享连接池为 draining 并回收空置桶，同时复位旧二进制的观测能力缓存（BUG 0206）。
func (d *ACPProfileDriver) InvalidatePool() {
	d.authStateMu.Lock()
	d.observedPromptImage = corev1.PromptImageCapability_PROMPT_IMAGE_CAPABILITY_UNSPECIFIED
	d.authStateMu.Unlock()
	d.muxPool().InvalidateAll()
}

// ClosePool 优雅关闭当前驱动共享连接池中的全部子进程。
func (d *ACPProfileDriver) ClosePool(ctx context.Context) error {
	return d.muxPool().Close(ctx)
}

// LivePooledProcessCount 返回当前驱动共享连接池存活 OS 进程数。
func (d *ACPProfileDriver) LivePooledProcessCount() int {
	return d.muxPool().LiveProcessCount()
}

// EvictIdlePooledProcesses 按空置超时或配额回收空桶子进程。
func (d *ACPProfileDriver) EvictIdlePooledProcesses(ctx context.Context, idleTTL time.Duration, forceCount int) int {
	return d.muxPool().EvictIdle(ctx, idleTTL, forceCount)
}

// InspectAndReclaimPooledFDs 巡检当前驱动共享连接池的打开文件描述符水位并标记超标连接退场。
func (d *ACPProfileDriver) InspectAndReclaimPooledFDs(ctx context.Context, softMaxFDs int) []contracts.PooledProcessFDStatus {
	return d.muxPool().InspectAndReclaimPooledFDs(ctx, softMaxFDs)
}

// ForceClosePooledProcess 强制关闭指定 processKey 对应的失控共享池子进程。
func (d *ACPProfileDriver) ForceClosePooledProcess(ctx context.Context, processKey string) bool {
	return d.muxPool().ForceClosePooledProcess(ctx, processKey)
}

// ForceCloseIsolatedTempCloneBucket 实现 [contracts.TempCloneBucketCloser]，
// 精确关闭指定 projectID 对应的独立 temp_clone 隔离桶并等待其底层 OS 进程退出，
// 绝不触碰任何普通共享桶或其他项目的进程（design/0105）。
func (d *ACPProfileDriver) ForceCloseIsolatedTempCloneBucket(ctx context.Context, projectID string) error {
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
// 锁外导出当前精选或自定义 ACP 驱动共享连接池中的全部存活连接只读快照（design/0101）。
func (d *ACPProfileDriver) SnapshotLiveHarnessPools() []contracts.PooledHarnessSnapshot {
	if d == nil {
		return nil
	}
	return d.muxPool().SnapshotPools(d.profile.DisplayName)
}

// RecordObservedAuthState 供认证协调器或握手过程回写最新观测到的认证态与方法清单。
func (d *ACPProfileDriver) RecordObservedAuthState(state corev1.HarnessAuthState, methods []contracts.AuthMethodSpec, canLogout bool) {
	if d == nil {
		return
	}
	d.authStateMu.Lock()
	d.authState = state
	if methods != nil {
		d.authMethods = append([]contracts.AuthMethodSpec(nil), methods...)
	}
	d.canLogout = canLogout
	d.authStateMu.Unlock()
}

// SnapshotAuthMethods 返回最近观测到的完整内部认证方式列表（含 terminal Args/Env）。
func (d *ACPProfileDriver) SnapshotAuthMethods() (corev1.HarnessAuthState, []contracts.AuthMethodSpec, bool) {
	if d == nil {
		return corev1.HarnessAuthState_HARNESS_AUTH_STATE_UNKNOWN, nil, false
	}
	d.authStateMu.RLock()
	defer d.authStateMu.RUnlock()
	cp := make([]contracts.AuthMethodSpec, len(d.authMethods))
	copy(cp, d.authMethods)
	return d.authState, cp, d.canLogout
}

// RecordObservedPromptImage 回写最近一次 ACP initialize 握手观测到的内联图片 Prompt 块能力（BUG 0206）。
func (d *ACPProfileDriver) RecordObservedPromptImage(supported bool) {
	if d == nil {
		return
	}
	d.authStateMu.Lock()
	d.observedPromptImage = promptImageCapabilityFromBool(supported)
	d.authStateMu.Unlock()
}

// ObservedPromptImageCapability 返回最近观测到的内联图片 Prompt 能力（未握手观测前为 UNSPECIFIED）。
func (d *ACPProfileDriver) ObservedPromptImageCapability() corev1.PromptImageCapability {
	if d == nil {
		return corev1.PromptImageCapability_PROMPT_IMAGE_CAPABILITY_UNSPECIFIED
	}
	d.authStateMu.RLock()
	defer d.authStateMu.RUnlock()
	return d.observedPromptImage
}

func (d *ACPProfileDriver) recordObservedSessionCapabilities(sess contracts.HarnessSession) {
	if d == nil || sess == nil {
		return
	}
	caps := sess.Capabilities()
	if caps == nil {
		return
	}
	switch caps.GetPromptImageCapability() {
	case corev1.PromptImageCapability_PROMPT_IMAGE_CAPABILITY_SUPPORTED:
		d.RecordObservedPromptImage(true)
	case corev1.PromptImageCapability_PROMPT_IMAGE_CAPABILITY_UNSUPPORTED:
		d.RecordObservedPromptImage(false)
	}
}

// Probe 按 Local-First 五级解析链执行零网络、零无关子进程的轻量探测并返回完整 [corev1.HarnessInfo]。
func (d *ACPProfileDriver) Probe(ctx context.Context, cfg *contracts.HarnessConfigEntry) *corev1.HarnessInfo {
	authState, authMethods, canLogout := d.SnapshotAuthMethods()
	protoMethods := make([]*corev1.HarnessAuthMethod, 0, len(authMethods))
	for _, m := range authMethods {
		protoMethods = append(protoMethods, m.ToProto())
	}

	onDemandRunner := d.profile.OnDemandRunner()
	caps := defaultACPCapabilities(true)
	if d.profile.NonStreamingOutput {
		caps.SupportsStreaming = false
	}
	if obsImg := d.ObservedPromptImageCapability(); obsImg != corev1.PromptImageCapability_PROMPT_IMAGE_CAPABILITY_UNSPECIFIED {
		caps.PromptImageCapability = obsImg
	}
	info := &corev1.HarnessInfo{
		Kind:                   corev1.HarnessKind_HARNESS_KIND_ACP,
		Id:                     d.profile.ProviderID,
		DisplayName:            d.profile.DisplayName,
		Protocol:               "acp",
		Group:                  d.profile.Group,
		Tier:                   d.profile.Tier,
		IconKey:                d.profile.IconKey,
		InstallState:           corev1.HarnessInstallState_HARNESS_INSTALL_STATE_NOT_INSTALLED,
		AuthState:              authState,
		AuthMethods:            protoMethods,
		SupportsLogout:         canLogout,
		IsCustom:               d.isCustom,
		InstallHint:            d.profile.InstallHint,
		HomepageUrl:            d.profile.HomepageURL,
		SupportsOnDemandLaunch: onDemandRunner != "",
		OnDemandRunner:         onDemandRunner,
		SupportsManagedInstall: !d.isCustom && d.profile.SupportsManagedInstallForOS(runtime.GOOS),
		Capabilities:           caps,
	}
	if !d.isCustom && d.daemonDir != "" {
		if d.profile.UsesDirectNPMManagedInstall() {
			if latestVer := readCachedDirectNPMVersion(d.daemonDir, d.profile.ProviderID); latestVer != "" {
				info.LatestRegistryVersion = latestVer
			}
		} else if latestVer := readCachedRegistryVersion(d.daemonDir, d.profile.RegistryID); latestVer != "" {
			info.LatestRegistryVersion = latestVer
		}
	}

	if cfg != nil && !cfg.Enabled {
		info.Available = false
		info.InstallState = corev1.HarnessInstallState_HARNESS_INSTALL_STATE_DISABLED
		info.UnavailableReason = "disabled in daemon settings"
		return info
	}

	resolved := d.resolveTarget(ctx, cfg, nil, false)
	info.HasSystemBinary = resolved.HasSystemBinary
	info.ManagedVersion = resolved.ManagedVersion
	info.ResolvedBinary = resolved.BinaryPath
	info.InstalledSource = resolved.Source

	if resolved.Err != nil || strings.TrimSpace(resolved.BinaryPath) == "" {
		info.Available = false
		info.InstallState = corev1.HarnessInstallState_HARNESS_INSTALL_STATE_NOT_INSTALLED
		if resolved.Err != nil {
			info.UnavailableReason = resolved.Err.Error()
		} else {
			info.UnavailableReason = fmt.Sprintf("%s is not installed locally", d.profile.DisplayName)
		}
		return info
	}

	info.Available = true
	switch resolved.Source {
	case "override", "system":
		info.InstallState = corev1.HarnessInstallState_HARNESS_INSTALL_STATE_SYSTEM_INSTALLED
	case "managed":
		info.InstallState = corev1.HarnessInstallState_HARNESS_INSTALL_STATE_MANAGED_INSTALLED
	case "npx", "uvx":
		info.InstallState = corev1.HarnessInstallState_HARNESS_INSTALL_STATE_ON_DEMAND_ENABLED
	default:
		info.InstallState = corev1.HarnessInstallState_HARNESS_INSTALL_STATE_SYSTEM_INSTALLED
	}

	if resolved.ManagedVersion != "" && resolved.Source == "managed" {
		info.Version = resolved.ManagedVersion
	} else {
		info.Version = fmt.Sprintf("acp-v%d (%s)", acp.ProtocolVersionNumber, filepath.Base(resolved.BinaryPath))
	}
	return info
}

// Open 按 Local-First 解析可执行入口并基于按 ProviderID 隔离的共享池（或保守 1:1 独占）启动 ACP 会话。
func (d *ACPProfileDriver) Open(
	ctx context.Context,
	opts contracts.OpenSessionOptions,
	cfg *contracts.HarnessConfigEntry,
	deps harness.DriverDeps,
) (contracts.HarnessSession, error) {
	plan, err := d.prepareLaunchPlan(ctx, opts, cfg, deps)
	if err != nil {
		return nil, err
	}
	if plan.forceDedicated || d.dedicatedFallback.Load() {
		sess, openErr := OpenACPSession(ctx, plan.dedicatedCfg, deps)
		if openErr != nil {
			return nil, openErr
		}
		d.recordObservedSessionCapabilities(sess)
		return sess, nil
	}
	sess, err := d.muxPool().AcquireSession(ctx, plan.acquireReq)
	if err != nil {
		// 若共享池二次建会失败且非取消/认证错误，自动记运行时 dedicatedFallback 并回落 1:1 独占重试一次。
		if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, contracts.ErrAuthRequired) {
			d.dedicatedFallback.Store(true)
			sess, openErr := OpenACPSession(ctx, plan.dedicatedCfg, deps)
			if openErr != nil {
				return nil, openErr
			}
			d.recordObservedSessionCapabilities(sess)
			return sess, nil
		}
		return nil, err
	}
	d.recordObservedSessionCapabilities(sess)
	return sess, nil
}

// Warmup 执行无副作用建会前预热探测，获取实时模型/模式配置项及潜在的 -32000 认证要求与认证方式列表。
func (d *ACPProfileDriver) Warmup(
	ctx context.Context,
	cfg *contracts.HarnessConfigEntry,
	opts map[string]string,
	deps harness.DriverDeps,
) (*contracts.WarmupResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	plan, err := d.prepareLaunchPlan(ctx, contracts.OpenSessionOptions{
		HarnessKind:    corev1.HarnessKind_HARNESS_KIND_ACP,
		ProviderID:     d.profile.ProviderID,
		HarnessOptions: opts,
	}, cfg, deps)
	if err != nil {
		return &contracts.WarmupResult{
			HarnessKind:  corev1.HarnessKind_HARNESS_KIND_ACP,
			ProviderID:   d.profile.ProviderID,
			Ready:        false,
			ErrorMessage: err.Error(),
		}, nil
	}

	probeCfg := plan.dedicatedCfg
	tmpDir, err := os.MkdirTemp("", "verdor-acp-warmup-*")
	if err != nil {
		return nil, fmt.Errorf("create warmup temp dir: %w", err)
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()
	probeCfg.WorkspaceRoot = tmpDir
	probeCfg.EffectiveCWD = tmpDir
	probeCfg.SessionID = "warmup-" + d.profile.ProviderID

	res, err := warmupACPLaunchConfigWithAuth(ctx, probeCfg, deps, d)
	if err != nil {
		return nil, err
	}
	res.ProviderID = d.profile.ProviderID
	return res, nil
}

// PurgeExternalSession 经连接池清理远端会话；无热连接时保留任务等待重试。
func (d *ACPProfileDriver) PurgeExternalSession(ctx context.Context, target contracts.HarnessStoragePurgeTarget) error {
	if strings.TrimSpace(target.ExternalSessionID) == "" {
		return nil
	}
	// 复用已有 ACP 清理机制。
	return purgeACPSessionFromPool(ctx, d.muxPool(), target.ExternalSessionID)
}

// ==============================
// 私有 Local-First 解析、指纹核验与启动构造
// ==============================

var (
	_ harness.Driver                           = (*ACPProfileDriver)(nil)
	_ harness.ProviderIDDriver                 = (*ACPProfileDriver)(nil)
	_ harness.CatalogOrderDriver               = (*ACPProfileDriver)(nil)
	_ harness.WarmupDriver                     = (*ACPProfileDriver)(nil)
	_ harness.PoolInvalidatableDriver          = (*ACPProfileDriver)(nil)
	_ harness.PoolStatsDriver                  = (*ACPProfileDriver)(nil)
	_ contracts.HarnessStoragePurger           = (*ACPProfileDriver)(nil)
	_ contracts.HarnessRuntimeSnapshotProvider = (*ACPProfileDriver)(nil)
	_ contracts.TempCloneBucketCloser          = (*ACPProfileDriver)(nil)
)

type resolvedACPLaunchTarget struct {
	BinaryPath      string
	Args            []string
	AuthBaseCmd     string   // 未经 Windows .cmd 包装的原始入口命令（供 terminal 认证复用）
	AuthPrefixArgs  []string // 需在 terminal 认证参数之前保留的固定前缀参数（如 npx --yes <pkg> 或 uvx <pkg>）
	ExtraEnv        map[string]string
	Source          string // "override" | "system" | "managed" | "npx" | "uvx" | ""
	HasSystemBinary bool
	ManagedVersion  string
	Err             error
}

func (d *ACPProfileDriver) muxPool() *acpMuxPool {
	d.poolOnce.Do(func() {
		d.pool = newACPMuxPool()
	})
	return d.pool
}

func (d *ACPProfileDriver) resolveDaemonDir(deps harness.DriverDeps) string {
	if deps.Config != nil {
		if dir := strings.TrimSpace(deps.Config.Paths().DaemonDir); dir != "" {
			return dir
		}
	}
	return d.daemonDir
}

func (d *ACPProfileDriver) resolveTarget(
	ctx context.Context,
	cfg *contracts.HarnessConfigEntry,
	opts map[string]string,
	autoApprove bool,
) resolvedACPLaunchTarget {
	// 自定义具名代理直接解析用户声明命令。
	if d.isCustom && d.customSpec != nil {
		rawCmd := utility.FirstNonBlank(
			optionValue(opts, "binary_path"),
			optionValue(opts, "command"),
			configBinaryPath(cfg),
			d.customSpec.Command,
		)
		if rawCmd == "" {
			return resolvedACPLaunchTarget{Err: fmt.Errorf("custom ACP provider %q has empty command", d.profile.ProviderID)}
		}
		resolved, err := resolveExecutable(rawCmd)
		if err != nil {
			return resolvedACPLaunchTarget{Err: err}
		}
		args := append([]string(nil), d.customSpec.Args...)
		if extra := parseArgsOption(utility.FirstNonBlank(optionValue(opts, "args"), configOption(cfg, "args"))); len(extra) > 0 {
			args = extra
		}
		cmd, finalArgs := wrapWindowsCmdIfNeeded(resolved, args)
		return resolvedACPLaunchTarget{
			BinaryPath:      cmd,
			Args:            finalArgs,
			AuthBaseCmd:     resolved,
			ExtraEnv:        d.customSpec.Env,
			Source:          "override",
			HasSystemBinary: true,
		}
	}

	// 1. 显式 binary_path 覆盖（最高优先级，绝不静默回退）。
	if explicit := utility.FirstNonBlank(optionValue(opts, "binary_path"), optionValue(opts, "command"), configBinaryPath(cfg)); explicit != "" {
		resolved, err := resolveExecutable(explicit)
		if err != nil {
			return resolvedACPLaunchTarget{Err: fmt.Errorf("configured binary_path %q not found: %v", explicit, err)}
		}
		args := append([]string(nil), d.profile.ACPArgs...)
		if overrideArgs := parseArgsOption(utility.FirstNonBlank(optionValue(opts, "args"), configOption(cfg, "args"))); len(overrideArgs) > 0 {
			args = overrideArgs
		}
		args = normalizeACPProviderLaunchArgs(d.profile.ProviderID, args, autoApprove)
		cmd, finalArgs := wrapWindowsCmdIfNeeded(resolved, args)
		return resolvedACPLaunchTarget{
			BinaryPath:  cmd,
			Args:        finalArgs,
			AuthBaseCmd: resolved,
			ExtraEnv:    d.profile.DefaultEnv,
			Source:      "override",
		}
	}

	// 同时探测本机系统版与托管版，便于准确上报 has_system_binary / managed_version 并支持 prefer_source 切换。
	sysBin := findSystemCandidateBinary(ctx, d.profile.BinaryCandidates, d.profile.FingerprintKeywords)
	managedManifest, managedErr := ReadManagedAgentManifest(d.daemonDir, d.profile.ProviderID)
	hasManaged := managedErr == nil && managedManifest != nil && strings.TrimSpace(managedManifest.EntryCmd) != ""
	if hasManaged {
		if _, statErr := os.Stat(managedManifest.EntryCmd); statErr != nil {
			hasManaged = false
		}
	}
	managedVer := ""
	if hasManaged {
		managedVer = managedManifest.Version
	}

	preferSource := strings.ToLower(strings.TrimSpace(utility.FirstNonBlank(
		optionValue(opts, "prefer_source"),
		configOption(cfg, "prefer_source"),
	)))

	makeSystemResult := func() resolvedACPLaunchTarget {
		args := append([]string(nil), d.profile.ACPArgs...)
		if extra := parseArgsOption(utility.FirstNonBlank(optionValue(opts, "extra_args"), configOption(cfg, "extra_args"))); len(extra) > 0 {
			args = append(args, extra...)
		}
		args = normalizeACPProviderLaunchArgs(d.profile.ProviderID, args, autoApprove)
		cmd, finalArgs := wrapWindowsCmdIfNeeded(sysBin, args)
		return resolvedACPLaunchTarget{
			BinaryPath:      cmd,
			Args:            finalArgs,
			AuthBaseCmd:     sysBin,
			ExtraEnv:        d.profile.DefaultEnv,
			Source:          "system",
			HasSystemBinary: true,
			ManagedVersion:  managedVer,
		}
	}
	makeManagedResult := func() resolvedACPLaunchTarget {
		args := append([]string(nil), managedManifest.Args...)
		if len(args) == 0 && managedManifest.DistributionKind != ACPInstallCarrierBinary {
			args = append([]string(nil), d.profile.ACPArgs...)
		}
		if extra := parseArgsOption(utility.FirstNonBlank(optionValue(opts, "extra_args"), configOption(cfg, "extra_args"))); len(extra) > 0 {
			args = append(args, extra...)
		}
		args = normalizeACPProviderLaunchArgs(d.profile.ProviderID, args, autoApprove)
		mergedEnv := utility.MergeStringMaps(d.profile.DefaultEnv, managedManifest.Env)
		cmd, finalArgs := wrapWindowsCmdIfNeeded(managedManifest.EntryCmd, args)
		return resolvedACPLaunchTarget{
			BinaryPath:      cmd,
			Args:            finalArgs,
			AuthBaseCmd:     managedManifest.EntryCmd,
			ExtraEnv:        mergedEnv,
			Source:          "managed",
			HasSystemBinary: sysBin != "",
			ManagedVersion:  managedVer,
		}
	}

	// 2 & 3. 默认严格 Local-First（系统本机优先于托管版）；仅当用户显式 prefer_source=managed 时反转。
	if preferSource == "managed" && hasManaged {
		return makeManagedResult()
	}
	if sysBin != "" {
		return makeSystemResult()
	}
	if hasManaged {
		return makeManagedResult()
	}

	// 4. 显式按需 npx / uvx 运行模式（默认关闭，须用户主动勾选 launch_mode）。
	launchMode := strings.ToLower(strings.TrimSpace(utility.FirstNonBlank(
		optionValue(opts, "launch_mode"),
		configOption(cfg, "launch_mode"),
	)))
	if launchMode == "npx" && strings.TrimSpace(d.profile.NPXPackage) != "" {
		npxBin, err := findCommandWithFallback("npx")
		if err != nil {
			return resolvedACPLaunchTarget{
				Err: fmt.Errorf("npx runner not found in PATH (Node.js >= 20 required for %s)", d.profile.DisplayName),
			}
		}
		prefix := []string{"--yes", d.profile.NPXPackage}
		acpArgs := normalizeACPProviderLaunchArgs(d.profile.ProviderID, d.profile.ACPArgs, autoApprove)
		args := append(append([]string(nil), prefix...), acpArgs...)
		cmd, finalArgs := wrapWindowsCmdIfNeeded(npxBin, args)
		return resolvedACPLaunchTarget{
			BinaryPath:     cmd,
			Args:           finalArgs,
			AuthBaseCmd:    npxBin,
			AuthPrefixArgs: prefix,
			ExtraEnv:       d.profile.DefaultEnv,
			Source:         "npx",
		}
	}
	if launchMode == "uvx" && strings.TrimSpace(d.profile.UVXPackage) != "" {
		uvxBin, err := findCommandWithFallback("uvx")
		if err != nil {
			return resolvedACPLaunchTarget{
				Err: fmt.Errorf("uvx runner not found in PATH (uv required for %s)", d.profile.DisplayName),
			}
		}
		prefix := []string{d.profile.UVXPackage}
		acpArgs := normalizeACPProviderLaunchArgs(d.profile.ProviderID, d.profile.ACPArgs, autoApprove)
		args := append(append([]string(nil), prefix...), acpArgs...)
		cmd, finalArgs := wrapWindowsCmdIfNeeded(uvxBin, args)
		return resolvedACPLaunchTarget{
			BinaryPath:     cmd,
			Args:           finalArgs,
			AuthBaseCmd:    uvxBin,
			AuthPrefixArgs: prefix,
			ExtraEnv:       d.profile.DefaultEnv,
			Source:         "uvx",
		}
	}

	// 5. 未安装态（零子进程拉起，诚实返回安装提示）。
	return resolvedACPLaunchTarget{
		HasSystemBinary: false,
		ManagedVersion:  managedVer,
		Err:             fmt.Errorf("%s not found locally (install via Verdor managed installer or: %s)", d.profile.DisplayName, d.profile.InstallHint),
	}
}

// normalizeACPProviderLaunchArgs 对具名 ACP 引擎的启动参数按协议与权限模式进行规范化；
// 必须在 wrapWindowsCmdIfNeeded 之前调用，确保 system / managed（含存量固化 manifest.json）/ npx / override 全路径一致（BUG 0205）。
func normalizeACPProviderLaunchArgs(providerID string, baseArgs []string, autoApprove bool) []string {
	out := append([]string(nil), baseArgs...)
	if !strings.EqualFold(strings.TrimSpace(providerID), "grok") {
		return out
	}
	agentIdx := -1
	stdioIdx := -1
	for i, arg := range out {
		if agentIdx < 0 {
			if arg == "agent" {
				agentIdx = i
			}
			continue
		}
		if arg == "stdio" {
			stdioIdx = i
			break
		}
	}
	if agentIdx < 0 || stdioIdx <= agentIdx {
		return out
	}
	hasLeaderFlag := false
	hasAlwaysApprove := false
	for _, arg := range out[agentIdx+1 : stdioIdx] {
		switch arg {
		case "--leader", "--no-leader":
			hasLeaderFlag = true
		case "--always-approve":
			hasAlwaysApprove = true
		}
	}
	var insert []string
	if !hasLeaderFlag {
		// 强制隔离用户 ~/.grok/config.toml 可能开启的 use_leader=true，防止不同 AutoApprove 桶共享全局 leader 进程。
		insert = append(insert, "--no-leader")
	}
	if autoApprove && !hasAlwaysApprove {
		// grok CLI 要求 --always-approve 位于 agent 之后、stdio 之前（放在 stdio 后会报错退出）。
		insert = append(insert, "--always-approve")
	}
	if len(insert) == 0 {
		return out
	}
	res := make([]string, 0, len(out)+len(insert))
	res = append(res, out[:stdioIdx]...)
	res = append(res, insert...)
	res = append(res, out[stdioIdx:]...)
	return res
}

func (d *ACPProfileDriver) prepareLaunchPlan(
	ctx context.Context,
	opts contracts.OpenSessionOptions,
	cfg *contracts.HarnessConfigEntry,
	deps harness.DriverDeps,
) (*acpDriverLaunchPlan, error) {
	if cfg != nil && !cfg.Enabled {
		return nil, fmt.Errorf("%w: harness %s is disabled in settings", contracts.ErrPreconditionFailed, d.profile.ProviderID)
	}
	if dir := d.resolveDaemonDir(deps); dir != "" && d.daemonDir == "" {
		d.daemonDir = dir
	}

	rawMode := utility.FirstNonBlank(
		optionValue(opts.HarnessOptions, "mode"),
		optionValue(opts.HarnessOptions, "permission_mode"),
		configPermissionMode(cfg),
	)
	autoApprove := isTruthyOption(utility.FirstNonBlank(
		optionValue(opts.HarnessOptions, "dangerously_skip_permissions"),
		configOption(cfg, "dangerously_skip_permissions"),
	)) || contracts.IsYOLOPermissionMode(rawMode)

	target := d.resolveTarget(ctx, cfg, opts.HarnessOptions, autoApprove)
	if target.Err != nil || strings.TrimSpace(target.BinaryPath) == "" {
		return nil, fmt.Errorf("%w: %v", contracts.ErrPreconditionFailed, target.Err)
	}

	env := enrichedProcessEnv(mergeProfileEnvSlice(buildProcessEnvWithProxy(d.networkProxy(), cfg, opts.HarnessOptions), target.ExtraEnv), filepath.Dir(target.BinaryPath))
	env = netproxy.FinalizeChildEnv(applyAccountEnv(env, opts.AccountRuntime))
	isoMode := resolveIsolationMode(opts.IsolationMode, cfg)
	explicitAddDirs := parseListOption(utility.FirstNonBlank(
		optionValue(opts.HarnessOptions, "add_dir"),
		optionValue(opts.HarnessOptions, "add_dirs"),
		configOption(cfg, "add_dir"),
		configOption(cfg, "add_dirs"),
	))
	addDirs := mergeAllowedDirs(explicitAddDirs, opts.SandboxAllowedPaths)

	sandbox := isTruthyOption(utility.FirstNonBlank(optionValue(opts.HarnessOptions, "sandbox"), configOption(cfg, "sandbox")))
	agent := utility.FirstNonBlank(optionValue(opts.HarnessOptions, "agent"), configOption(cfg, "agent"))

	poolCfg := resolveHarnessPoolConfig(ctx, deps)
	enableTerminalHost := shouldEnableACPTerminalHost(opts, cfg, deps)
	forceDedicated := !poolCfg.ACPMultiplexingEnabled ||
		d.profile.MultiplexingPolicy == ACPMultiplexDedicatedOnly ||
		d.dedicatedFallback.Load() ||
		hasProcessPerSessionFlag(target.Args, cfg, opts.HarnessOptions) ||
		hasCLIAddDirFlag(target.Args)

	explicitEffort, _ := contracts.ExtractEffortFromHarnessOptions(opts.HarnessOptions)
	baseCfg := ACPLaunchConfig{
		Kind:                   corev1.HarnessKind_HARNESS_KIND_ACP,
		ProviderID:             d.profile.ProviderID,
		Command:                target.BinaryPath,
		Args:                   target.Args,
		Env:                    env,
		SessionID:              opts.SessionID,
		ProjectID:              opts.ProjectID,
		WorkspaceRoot:          opts.WorkspaceRoot,
		EffectiveCWD:           opts.EffectiveCWD,
		ExternalSessionID:      opts.ExternalSessionID,
		Label:                  d.profile.ProviderID,
		Protocol:               "acp",
		Mode:                   rawMode,
		ModelProvider:          opts.ModelProvider,
		Model:                  utility.FirstNonBlank(optionValue(opts.HarnessOptions, "model"), opts.ModelID),
		Effort:                 utility.FirstNonBlank(explicitEffort, configOption(cfg, "effort"), configOption(cfg, "thought_level")),
		NonStreamingOutput:     d.profile.NonStreamingOutput,
		StaticAdditionalDirs:   explicitAddDirs,
		AdditionalDirs:         addDirs,
		SandboxAllowedPaths:    opts.SandboxAllowedPaths,
		BaseSystemPrompt:       composeEffectiveSystemPrompt(opts.Instruction.Content, opts.RegisteredReposSummary),
		SkillsSummary:          opts.SkillsSummary,
		MCPBridge:              opts.MCPBridge,
		SupportsSkillIsolation: false,
		AutoApprovePermissions: autoApprove,
		RestartOnModeSwitch:    true,
		EnableElicitation:      poolCfg.EnableACPElicitation,
		EnableTerminalHost:     enableTerminalHost,
		PromoteAfter:           resolveBGTrackPromoteAfter(opts, cfg),
	}

	pooledCfg := baseCfg
	pooledCfg.Args = stripSessionSpecificArgs(target.Args)

	workspaceScope := ""
	if opts.HasTempCloneMount {
		workspaceScope = resolveAntigravityWorkspaceScope(opts.ProjectID, opts.WorkspaceRoot, opts.EffectiveCWD, true)
	}
	key := buildACPBucketKey(acpBucketKeyInput{
		Kind:               corev1.HarnessKind_HARNESS_KIND_ACP,
		ProviderID:         d.profile.ProviderID,
		BinaryPath:         target.BinaryPath,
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

// ==============================
// 托管清单读写、系统 PATH 探测与指纹缓存辅助
// ==============================

// ManagedAgentsRootDir 返回 `~/.verdor/daemon/acp-agents` 托管根目录路径。
func ManagedAgentsRootDir(daemonDir string) string {
	dir := strings.TrimSpace(daemonDir)
	if dir == "" {
		if vh := strings.TrimSpace(os.Getenv("VERDOR_HOME")); vh != "" && filepath.IsAbs(vh) {
			dir = filepath.Join(filepath.Clean(vh), "daemon")
		} else if home, err := os.UserHomeDir(); err == nil && home != "" {
			dir = filepath.Join(home, ".verdor", "daemon")
		}
	}
	if dir == "" {
		return ""
	}
	return filepath.Join(dir, managedAgentsDirName)
}

// ReadManagedAgentManifest 安全读取指定 providerID 的托管 manifest.json（拒绝符号链接）。
func ReadManagedAgentManifest(daemonDir, providerID string) (*ManagedAgentManifest, error) {
	root := ManagedAgentsRootDir(daemonDir)
	pid := contracts.NormalizeProviderID(providerID)
	if root == "" || pid == "" {
		return nil, os.ErrNotExist
	}
	manifestPath := filepath.Join(root, pid, managedManifestFileName)
	st, err := os.Lstat(manifestPath)
	if err != nil {
		return nil, err
	}
	if st.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("%w: managed manifest %q must not be a symlink", contracts.ErrConfigInvalid, manifestPath)
	}
	raw, err := os.ReadFile(manifestPath)
	if err != nil {
		return nil, err
	}
	var m ManagedAgentManifest
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, err
	}
	if strings.TrimSpace(m.EntryCmd) == "" {
		return nil, fmt.Errorf("managed manifest %q has empty entry_cmd", manifestPath)
	}
	return &m, nil
}

func readCachedRegistryVersion(daemonDir, registryID string) string {
	if strings.TrimSpace(daemonDir) == "" || strings.TrimSpace(registryID) == "" {
		return ""
	}
	cachePath := filepath.Join(daemonDir, "cache", registryCacheFileName)
	doc, ok := readFreshRegistryCache(cachePath, 365*24*time.Hour)
	if !ok || doc == nil {
		return ""
	}
	if entry, found := doc.findByID(registryID); found {
		return strings.TrimSpace(entry.Version)
	}
	return ""
}

func configBinaryPath(cfg *contracts.HarnessConfigEntry) string {
	if cfg == nil {
		return ""
	}
	return strings.TrimSpace(cfg.BinaryPath)
}

var (
	fingerprintCacheMu sync.RWMutex
	fingerprintCache   = make(map[string]bool)
)

func findSystemCandidateBinary(ctx context.Context, candidates []string, keywords []string) string {
	for _, cand := range candidates {
		name := strings.TrimSpace(cand)
		if name == "" {
			continue
		}
		matched, err := findCommandWithFallback(name)
		if err != nil || matched == "" {
			continue
		}
		if len(keywords) > 0 && !verifyBinaryFingerprint(ctx, matched, keywords) {
			continue
		}
		return matched
	}
	return ""
}

func verifyBinaryFingerprint(ctx context.Context, binPath string, keywords []string) bool {
	absPath, modTime, size := resolveBinaryFingerprint(binPath)
	cacheKey := fmt.Sprintf("%s|%d|%d|%s", absPath, modTime, size, strings.Join(keywords, ","))

	fingerprintCacheMu.RLock()
	if ok, cached := fingerprintCache[cacheKey]; cached {
		fingerprintCacheMu.RUnlock()
		return ok
	}
	fingerprintCacheMu.RUnlock()

	if ctx == nil {
		ctx = context.Background()
	}
	probeCtx, cancel := context.WithTimeout(ctx, defaultFingerprintTimeout)
	defer cancel()

	cmdPath, args := wrapWindowsCmdIfNeeded(binPath, []string{"--help"})
	cmd := utility.NewHiddenCommandContext(probeCtx, cmdPath, args...)
	cmd.Env = enrichedProcessEnv(nil, filepath.Dir(binPath))
	out, _ := cmd.CombinedOutput()
	lower := strings.ToLower(string(out))
	matched := false
	for _, kw := range keywords {
		if strings.Contains(lower, strings.ToLower(strings.TrimSpace(kw))) {
			matched = true
			break
		}
	}

	fingerprintCacheMu.Lock()
	fingerprintCache[cacheKey] = matched
	fingerprintCacheMu.Unlock()
	return matched
}

func wrapWindowsCmdIfNeeded(binPath string, args []string) (string, []string) {
	if runtime.GOOS != "windows" {
		return binPath, args
	}
	lower := strings.ToLower(strings.TrimSpace(binPath))
	if strings.HasSuffix(lower, ".cmd") || strings.HasSuffix(lower, ".bat") {
		wrapped := make([]string, 0, len(args)+2)
		wrapped = append(wrapped, "/c", binPath)
		wrapped = append(wrapped, args...)
		return "cmd.exe", wrapped
	}
	return binPath, args
}

func mergeProfileEnvSlice(base []string, extra map[string]string) []string {
	if len(extra) == 0 {
		return base
	}
	if len(base) == 0 {
		base = os.Environ()
	}
	out := make([]string, 0, len(base)+len(extra))
	existingExact := make(map[string]struct{}, len(base))
	existingFold := make(map[string]struct{}, len(base))
	for _, kv := range base {
		k, _, ok := strings.Cut(kv, "=")
		if !ok || k == "" {
			continue
		}
		out = append(out, kv)
		existingExact[k] = struct{}{}
		existingFold[strings.ToUpper(k)] = struct{}{}
	}
	keys := make([]string, 0, len(extra))
	for k := range extra {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		trimmed := strings.TrimSpace(k)
		if trimmed == "" {
			continue
		}
		if _, exists := existingExact[trimmed]; exists {
			continue
		}
		if (runtime.GOOS == "windows" || isCaseInsensitiveProxyEnvKey(trimmed)) {
			if _, exists := existingFold[strings.ToUpper(trimmed)]; exists {
				continue
			}
		}
		out = append(out, trimmed+"="+extra[k])
		existingExact[trimmed] = struct{}{}
		existingFold[strings.ToUpper(trimmed)] = struct{}{}
	}
	return out
}

func purgeACPSessionFromPool(ctx context.Context, pool *acpMuxPool, externalSessionID string) error {
	extID := strings.TrimSpace(externalSessionID)
	if pool == nil || extID == "" {
		return fmt.Errorf("ACP purge connection or session ID unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var liveConns []*acpMuxConnection
	pool.mu.RLock()
	for _, b := range pool.buckets {
		for _, c := range b.conns {
			if c == nil {
				continue
			}
			c.mu.Lock()
			alive := !c.exited && !c.closed && !c.closing
			c.mu.Unlock()
			if alive {
				liveConns = append(liveConns, c)
			}
		}
	}
	pool.mu.RUnlock()

	if len(liveConns) == 0 {
		return fmt.Errorf("no live ACP connection for purge")
	}
	var lastErr error = contracts.ErrUnsupported
	for _, c := range liveConns {
		if !c.supportsDelete || c.conn == nil {
			continue
		}
		delCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		_, err := c.conn.DeleteSession(delCtx, acp.DeleteSessionRequest{
			SessionId: acp.SessionId(extID),
		})
		cancel()
		if err == nil {
			return nil
		}
		lower := strings.ToLower(err.Error())
		if strings.Contains(lower, "-32601") || strings.Contains(lower, "method not found") {
			continue
		}
		if strings.Contains(lower, "not found") || strings.Contains(lower, "does not exist") || strings.Contains(lower, "unknown session") {
			return nil
		}
		lastErr = err
	}
	return lastErr
}

// buildACPAuthRequiredError 将 ACP -32000 认证错误包装为结构化 *contracts.AuthRequiredError，
// 附带当前 provider_id 与 initialize 阶段声明的认证方式列表，供 CreateSessionStream 下发引导卡片并绕过复用降级。
func buildACPAuthRequiredError(providerID, fallbackName string, err error, rawMethods []acp.AuthMethod) error {
	pid := contracts.NormalizeProviderID(providerID)
	name := strings.TrimSpace(fallbackName)
	if prof, ok := LookupCuratedACPProfile(pid); ok {
		name = prof.DisplayName
	}
	if name == "" {
		name = pid
	}
	specs := extractACPAuthMethodSpecs(rawMethods)
	protoMethods := make([]*corev1.HarnessAuthMethod, 0, len(specs))
	for _, s := range specs {
		protoMethods = append(protoMethods, s.ToProto())
	}
	return &contracts.AuthRequiredError{
		ProviderID:   pid,
		ProviderName: name,
		Reason:       err.Error(),
		AuthMethods:  protoMethods,
	}
}

// warmupACPLaunchConfigWithAuth 在临时目录起一次独立 ACP 握手与 session/new，捕获 -32000 认证要求并透传 authMethods。
func warmupACPLaunchConfigWithAuth(
	ctx context.Context,
	cfg ACPLaunchConfig,
	deps harness.DriverDeps,
	drv *ACPProfileDriver,
) (*contracts.WarmupResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	workspaceRoot, effectiveCWD, err := normalizeACPWorkspacePaths(cfg.WorkspaceRoot, cfg.EffectiveCWD)
	if err != nil {
		return nil, err
	}
	sup, err := resolveACPSupervisor(deps)
	if err != nil {
		return nil, err
	}
	stdinR, stdinW, err := os.Pipe()
	if err != nil {
		return nil, fmt.Errorf("create warmup stdin pipe: %w", err)
	}
	stdoutR, stdoutW, err := os.Pipe()
	if err != nil {
		_ = stdinR.Close()
		_ = stdinW.Close()
		return nil, fmt.Errorf("create warmup stdout pipe: %w", err)
	}
	warmupEnv := cfg.Env
	if len(warmupEnv) > 0 {
		warmupEnv = netproxy.FinalizeChildEnv(warmupEnv)
	}
	stderrBuf := newTailBuffer(defaultStderrTailBytes)
	mp, err := sup.StartCommand(context.Background(), supervisor.ProcessSpec{
		Name:      cfg.Command,
		Args:      cfg.Args,
		Dir:       effectiveCWD,
		Env:       warmupEnv,
		Stdin:     stdinR,
		Stdout:    stdoutW,
		Stderr:    stderrBuf,
		Scope:     "harness-warmup",
		SessionID: cfg.SessionID,
		Label:     cfg.Label,
	})
	_ = stdinR.Close()
	_ = stdoutW.Close()
	if err != nil {
		_ = stdinW.Close()
		_ = stdoutR.Close()
		return &contracts.WarmupResult{
			HarnessKind:  cfg.Kind,
			ProviderID:   cfg.ProviderID,
			Ready:        false,
			ErrorMessage: fmt.Sprintf("start warmup process: %v", err),
		}, nil
	}
	defer func() {
		_ = stdinW.Close()
		_ = stdoutR.Close()
		waitCh := make(chan struct{})
		go func() {
			_ = mp.Wait()
			close(waitCh)
		}()
		select {
		case <-waitCh:
		case <-time.After(500 * time.Millisecond):
			_ = mp.Kill()
			<-waitCh
		}
	}()

	dummySess := &acpSession{
		kind:          cfg.Kind,
		providerID:    cfg.ProviderID,
		workspaceRoot: workspaceRoot,
		effectiveCWD:  effectiveCWD,
		allowedPaths:  []string{effectiveCWD},
		events:        make(chan contracts.CanonicalEvent, 8),
	}
	conn := acp.NewClientSideConnection(&acpClientHandler{sess: dummySess}, stdinW, stdoutR)
	conn.SetLogger(newACPSDKLogger("acp_warmup", cfg.ProviderID, cfg.Label))
	warmupCfg := cfg
	warmupCfg.EnableTerminalHost = false
	initResp, err := initACPConnection(ctx, conn, warmupCfg)
	if err != nil {
		return &contracts.WarmupResult{
			HarnessKind:  cfg.Kind,
			ProviderID:   cfg.ProviderID,
			Ready:        false,
			ErrorMessage: formatACPErrorWithStderr("initialize", err, stderrBuf),
		}, nil
	}

	authSpecs := extractACPAuthMethodSpecs(initResp.AuthMethods)
	canLogout := initResp.AgentCapabilities.Auth.Logout != nil
	protoMethods := make([]*corev1.HarnessAuthMethod, 0, len(authSpecs))
	for _, m := range authSpecs {
		protoMethods = append(protoMethods, m.ToProto())
	}
	observedCaps := buildACPObservedCapabilities(cfg.Kind, initResp, cfg.NonStreamingOutput, cfg.SupportsSkillIsolation)
	if drv != nil {
		drv.RecordObservedPromptImage(initResp.AgentCapabilities.PromptCapabilities.Image)
	}

	newResp, err := conn.NewSession(ctx, acp.NewSessionRequest{
		Cwd:        effectiveCWD,
		McpServers: []acp.McpServer{},
	})
	if err != nil {
		if isACPAuthRequiredError(err) {
			if drv != nil {
				drv.RecordObservedAuthState(corev1.HarnessAuthState_HARNESS_AUTH_STATE_REQUIRED, authSpecs, canLogout)
			}
			return &contracts.WarmupResult{
				HarnessKind:  cfg.Kind,
				ProviderID:   cfg.ProviderID,
				Ready:        false,
				AuthRequired: true,
				ErrorMessage: err.Error(),
				AuthMethods:  protoMethods,
				Capabilities: observedCaps,
			}, nil
		}
		return &contracts.WarmupResult{
			HarnessKind:  cfg.Kind,
			ProviderID:   cfg.ProviderID,
			Ready:        false,
			ErrorMessage: formatACPErrorWithStderr("session/new", err, stderrBuf),
			AuthMethods:  protoMethods,
			Capabilities: observedCaps,
		}, nil
	}

	initialOpts := convertACPConfigOptions(newResp.ConfigOptions, cfg.AutoApprovePermissions)
	if newResp.SessionId != "" {
		initialOpts = probeACPPerModelEffortsViaSetter(ctx, initialOpts, func(probeCtx context.Context, modelOptionID, modelValue string) ([]*corev1.SessionConfigOption, error) {
			resp, setErr := conn.SetSessionConfigOption(probeCtx, acp.SetSessionConfigOptionRequest{
				ValueId: &acp.SetSessionConfigOptionValueId{
					SessionId: newResp.SessionId,
					ConfigId:  acp.SessionConfigId(modelOptionID),
					Value:     acp.SessionConfigValueId(modelValue),
				},
			})
			if setErr != nil {
				return nil, setErr
			}
			if len(resp.ConfigOptions) == 0 {
				return nil, nil
			}
			return convertACPConfigOptions(resp.ConfigOptions, cfg.AutoApprovePermissions), nil
		})
	}

	if initResp.AgentCapabilities.SessionCapabilities.Close != nil && newResp.SessionId != "" {
		closeCtx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
		_, _ = conn.CloseSession(closeCtx, acp.CloseSessionRequest{SessionId: newResp.SessionId})
		cancel()
	}
	if drv != nil {
		drv.RecordObservedAuthState(corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED, authSpecs, canLogout)
	}
	return &contracts.WarmupResult{
		HarnessKind:   cfg.Kind,
		ProviderID:    cfg.ProviderID,
		Ready:         true,
		ConfigOptions: initialOpts,
		AuthMethods:   protoMethods,
		Capabilities:  observedCaps,
	}, nil
}

func formatACPErrorWithStderr(stage string, err error, stderrBuf *tailBuffer) string {
	if err == nil {
		return ""
	}
	if stderrBuf != nil {
		if tail := strings.TrimSpace(stderrBuf.String()); tail != "" {
			return fmt.Sprintf("acp %s failed: %v (stderr: %s)", stage, err, tail)
		}
	}
	return fmt.Sprintf("acp %s failed: %v", stage, err)
}

// extractACPAuthMethodSpecs 按 acp-go-sdk@v0.20.0 Tagged Union 真实签名解包 AuthMethod（保留 Terminal.Args 与 Env）。
func extractACPAuthMethodSpecs(raw []acp.AuthMethod) []contracts.AuthMethodSpec {
	if len(raw) == 0 {
		return nil
	}
	out := make([]contracts.AuthMethodSpec, 0, len(raw))
	for _, m := range raw {
		switch {
		case m.Terminal != nil:
			desc := ""
			if m.Terminal.Description != nil {
				desc = *m.Terminal.Description
			}
			var envCopy map[string]string
			if len(m.Terminal.Env) > 0 {
				envCopy = maps.Clone(m.Terminal.Env)
			}
			out = append(out, contracts.AuthMethodSpec{
				ID:          string(m.Terminal.Id),
				Name:        m.Terminal.Name,
				Description: desc,
				Type:        "terminal",
				Args:        append([]string(nil), m.Terminal.Args...),
				Env:         envCopy,
			})
		case m.Agent != nil:
			desc := ""
			if m.Agent.Description != nil {
				desc = *m.Agent.Description
			}
			out = append(out, contracts.AuthMethodSpec{
				ID:          string(m.Agent.Id),
				Name:        m.Agent.Name,
				Description: desc,
				Type:        "agent",
			})
		}
	}
	return out
}

func isACPAuthRequiredError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, contracts.ErrAuthRequired) {
		return true
	}
	var reqErr *acp.RequestError
	if errors.As(err, &reqErr) && reqErr != nil && reqErr.Code == -32000 {
		return true
	}
	lower := strings.ToLower(err.Error())
	return strings.Contains(lower, "authentication required") || strings.Contains(lower, "-32000")
}
