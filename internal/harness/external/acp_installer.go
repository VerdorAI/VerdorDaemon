package external

import (
	"archive/tar"
	"archive/zip"
	"compress/bzip2"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 公开配置、错误码与托管安装器构造
// ==============================

// 托管安装器公开默认常量与机器可读错误码（design/0046 §6）。
const (
	DefaultACPRegistryURL       = "https://cdn.agentclientprotocol.com/registry/v1/latest/registry.json"
	DefaultDirectNPMRegistryURL = "https://registry.npmjs.org"
	directNPMCacheFileName      = "acp-npm-direct.json"
	defaultRegistryTTL          = 6 * time.Hour
	directNPMFetchTimeout       = 10 * time.Second
	maxDirectNPMResponseBytes   = 1 * 1024 * 1024   // npm 版本元信息响应严格上限 1 MiB
	maxArchiveBytes             = 512 * 1024 * 1024 // 单次下载严格上限 512 MiB
	maxExtractedFileBytes       = 512 * 1024 * 1024 // 单文件解压防 zip bomb 上限 512 MiB
	maxExtractedFiles           = 4096              // 单包解压文件数上限

	InstallErrInvalidProvider   = "INVALID_PROVIDER"
	InstallErrUnsupportedOS     = "UNSUPPORTED_OS"
	InstallErrInstallInProgress = "INSTALL_IN_PROGRESS"
	InstallErrRegistryFetch     = "REGISTRY_FETCH_FAILED"
	InstallErrDownloadFailed    = "DOWNLOAD_FAILED"
	InstallErrUnverified        = "UNVERIFIED_REQUIRED"
	InstallErrChecksumMismatch  = "CHECKSUM_MISMATCH"
	InstallErrExtractFailed     = "EXTRACT_FAILED"
	InstallErrMissingRuntime    = "MISSING_RUNTIME"
	InstallErrPackageInstall    = "PACKAGE_INSTALL_FAILED"
	InstallErrRemoteDisabled    = "REMOTE_UPDATE_DISABLED"
)

// ACPManagedInstallerOptions 定义构造 [ACPManagedInstaller] 所需依赖与可选测试覆写项。
type ACPManagedInstallerOptions struct {
	Registry                 *harness.Registry            // 所属 Harness 注册表（用于安装/卸载后精准失效与池排空）
	Config                   contracts.ConfigManager      // 配置管理器（提供 DaemonDir）
	DaemonDir                string                       // 可选守护进程目录覆写（为空时取 Config.Paths().DaemonDir）
	RegistryURL              string                       // 可选官方 Registry URL 覆写（为空时走 DefaultACPRegistryURL）
	DirectNPMRegistryURL     string                       // 可选白名单直连 npm 源 URL 覆写（测试注入或默认读取 NPM_CONFIG_REGISTRY / registry.npmjs.org）
	HTTPClient               *http.Client                 // 可选自定义 HTTP 客户端（测试注入 TLS Client）
	NetworkProxy             *netproxy.Manager            // 可选守护进程统一网络代理管理器（未传 HTTPClient 时按 ProfileHarness/ScopeHarness 生效）
	HasActiveTurn            func() bool                  // 可选全局活跃对话回合检查回调（向后兼容旧单测）
	HasActiveTurnForProvider func(providerID string) bool // 可选按目标 provider_id 精确检查活跃回合回调（优先使用）
	AllowInsecureHTTPForTest bool                         // 仅供本仓单测启用，生产恒为 false
	GOOS                     string                       // 可选目标 OS 覆写（测试跨平台逻辑）
	GOARCH                   string                       // 可选目标架构覆写（测试跨平台逻辑）
}

// ACPManagedInstaller 实现 [contracts.HarnessInstallerProvider]，提供 Local-First 边界内的按需托管安装、
// 安全校验卸载与官方 Registry 白名单版本检查。
//
// 严格遵循 design/0046 红线：
//   - 绝不静默后台下载，仅在用户显式触发 InstallHarness 时落盘至 ~/.verdor/daemon/acp-agents/<id>/；
//   - 仅消费 25 款精选白名单，拒绝 claude-acp / codex-acp / 企业项；
//   - 全链路纯 Go 标准库（CGO_ENABLED=0），零新增第三方依赖。
type ACPManagedInstaller struct {
	reg                      *harness.Registry
	cfg                      contracts.ConfigManager
	daemonDir                string
	registryURL              string
	directNPMRegistryURL     string
	proxyMu                  sync.RWMutex
	proxyMgr                 *netproxy.Manager
	hasCustomHTTPClient      bool
	httpClient               *http.Client
	hasActiveTurn            func() bool
	hasActiveTurnForProvider func(providerID string) bool
	allowInsecureHTTPForTest bool
	goos                     string
	goarch                   string

	inflight sync.Map // map[string]struct{} 按 provider_id 单飞互斥锁
}

// NewACPManagedInstaller 根据 opts 构造托管安装器实例。
func NewACPManagedInstaller(opts ACPManagedInstallerOptions) *ACPManagedInstaller {
	regURL := strings.TrimSpace(opts.RegistryURL)
	if regURL == "" {
		regURL = DefaultACPRegistryURL
	}
	daemonDir := strings.TrimSpace(opts.DaemonDir)
	if daemonDir == "" && opts.Config != nil {
		daemonDir = strings.TrimSpace(opts.Config.Paths().DaemonDir)
	}
	inst := &ACPManagedInstaller{
		reg:                      opts.Registry,
		cfg:                      opts.Config,
		daemonDir:                daemonDir,
		registryURL:              regURL,
		directNPMRegistryURL:     strings.TrimRight(strings.TrimSpace(opts.DirectNPMRegistryURL), "/"),
		proxyMgr:                 opts.NetworkProxy,
		hasCustomHTTPClient:      opts.HTTPClient != nil,
		hasActiveTurn:            opts.HasActiveTurn,
		hasActiveTurnForProvider: opts.HasActiveTurnForProvider,
		allowInsecureHTTPForTest: opts.AllowInsecureHTTPForTest,
		goos:                     strings.TrimSpace(opts.GOOS),
		goarch:                   strings.TrimSpace(opts.GOARCH),
	}
	if opts.HTTPClient != nil {
		inst.httpClient = inst.wrapDownloadHTTPClient(*opts.HTTPClient)
	} else {
		inst.httpClient = inst.buildManagedHTTPClient(opts.NetworkProxy)
	}
	return inst
}

// SetNetworkProxy 动态注入或替换守护进程统一网络代理管理器（nil-safe）。
// 当构造期未显式传入自定义测试 HTTPClient 时，自动切换为 ProfileHarness 动态代理传输层并保留 HTTPS 重定向防降级校验。
func (i *ACPManagedInstaller) SetNetworkProxy(mgr *netproxy.Manager) {
	if i == nil {
		return
	}
	var nextClient *http.Client
	if !i.hasCustomHTTPClient {
		nextClient = i.buildManagedHTTPClient(mgr)
	}
	i.proxyMu.Lock()
	i.proxyMgr = mgr
	if nextClient != nil {
		i.httpClient = nextClient
	}
	i.proxyMu.Unlock()
}

func (i *ACPManagedInstaller) networkProxy() *netproxy.Manager {
	if i == nil {
		return nil
	}
	i.proxyMu.RLock()
	mgr := i.proxyMgr
	i.proxyMu.RUnlock()
	return mgr
}

func (i *ACPManagedInstaller) currentHTTPClient() *http.Client {
	if i == nil {
		return &http.Client{Timeout: 5 * time.Minute}
	}
	i.proxyMu.RLock()
	hc := i.httpClient
	i.proxyMu.RUnlock()
	if hc == nil {
		return i.buildManagedHTTPClient(i.networkProxy())
	}
	return hc
}

func (i *ACPManagedInstaller) buildManagedHTTPClient(mgr *netproxy.Manager) *http.Client {
	base := http.Client{Timeout: 5 * time.Minute}
	if mgr != nil {
		base.Transport = mgr.Transport(netproxy.ProfileHarness, 0)
	}
	return i.wrapDownloadHTTPClient(base)
}

func (i *ACPManagedInstaller) wrapDownloadHTTPClient(clientCopy http.Client) *http.Client {
	// 复制 HTTPClient 并强制逐跳 CheckRedirect 校验 HTTPS，封堵 HTTPS -> HTTP 重定向降级。
	prevCheck := clientCopy.CheckRedirect
	clientCopy.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if len(via) >= 10 {
			return fmt.Errorf("stopped after 10 redirects")
		}
		if err := i.validateDownloadURL(req.URL.String()); err != nil {
			return err
		}
		if prevCheck != nil {
			return prevCheck(req, via)
		}
		return nil
	}
	return &clientCopy
}

// InstallHarness 实现 [contracts.HarnessInstallerProvider.InstallHarness]，按白名单流式安装或升级指定助手。
func (i *ACPManagedInstaller) InstallHarness(
	ctx context.Context,
	req *corev1.InstallHarnessRequest,
	emit func(*corev1.InstallHarnessResponse) error,
) error {
	if req == nil {
		return fmt.Errorf("%w: request is required", contracts.ErrInvalidArgument)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	pid := contracts.NormalizeProviderID(req.GetProviderId())
	send := func(frame *corev1.InstallHarnessResponse) error {
		if emit == nil || frame == nil {
			return nil
		}
		if frame.ProviderId == "" {
			frame.ProviderId = pid
		}
		return emit(frame)
	}
	sendFail := func(code, msg, targetVer string) error {
		return send(&corev1.InstallHarnessResponse{
			ProviderId:    pid,
			Stage:         corev1.HarnessInstallStage_HARNESS_INSTALL_STAGE_FAILED,
			TargetVersion: targetVer,
			Message:       msg,
			ErrorCode:     code,
		})
	}

	profile, ok := lookupCuratedOrAntigravityInstallProfile(pid)
	if !ok {
		return sendFail(InstallErrInvalidProvider, fmt.Sprintf("provider %q is not in curated ACP managed catalog", pid), "")
	}
	if i.isUnsupportedOS(profile) {
		return sendFail(InstallErrUnsupportedOS, fmt.Sprintf("%s does not support %s", profile.DisplayName, i.targetOS()), "")
	}

	if _, loaded := i.inflight.LoadOrStore(pid, struct{}{}); loaded {
		return sendFail(InstallErrInstallInProgress, fmt.Sprintf("%s is already being installed or uninstalled", profile.DisplayName), "")
	}
	defer i.inflight.Delete(pid)

	loc := i18n.LocaleFromContext(ctx)
	if err := send(&corev1.InstallHarnessResponse{
		ProviderId: pid,
		Stage:      corev1.HarnessInstallStage_HARNESS_INSTALL_STAGE_RESOLVING,
		Message:    i18n.T(loc, "harness.install_resolving", map[string]string{"name": profile.DisplayName}),
	}); err != nil {
		return err
	}

	agentEntry, err := i.resolveInstallEntry(ctx, profile, req.GetForceReinstall())
	if err != nil {
		return sendFail(InstallErrRegistryFetch, err.Error(), "")
	}

	daemonDir := i.resolveDaemonDir()
	if daemonDir == "" {
		return sendFail(InstallErrExtractFailed, "daemon directory is unavailable", agentEntry.Version)
	}
	if err := ensureSafeManagedRoot(daemonDir); err != nil {
		return sendFail(InstallErrExtractFailed, fmt.Sprintf("prepare managed root: %v", err), agentEntry.Version)
	}

	// 已安装同版本且未指定 force_reinstall 时直接返回 READY。
	if !req.GetForceReinstall() {
		if existing, mErr := ReadManagedAgentManifest(daemonDir, pid); mErr == nil && existing != nil && existing.Version == agentEntry.Version {
			if _, sErr := os.Stat(existing.EntryCmd); sErr == nil {
				return send(&corev1.InstallHarnessResponse{
					ProviderId:      pid,
					Stage:           corev1.HarnessInstallStage_HARNESS_INSTALL_STAGE_READY,
					ProgressPercent: 100,
					TargetVersion:   existing.Version,
					Message:         i18n.T(loc, "harness.install_already_ready", map[string]string{"name": profile.DisplayName, "version": existing.Version}),
				})
			}
		}
	}

	safeID := profile.ProviderID
	targetDir, err := safeJoinUnder(ManagedAgentsRootDir(daemonDir), safeID)
	if err != nil {
		return sendFail(InstallErrExtractFailed, err.Error(), agentEntry.Version)
	}
	if err := rejectIfSymlink(targetDir); err != nil {
		return sendFail(InstallErrExtractFailed, err.Error(), agentEntry.Version)
	}
	if err := os.MkdirAll(targetDir, 0o700); err != nil {
		return sendFail(InstallErrExtractFailed, fmt.Sprintf("prepare agent dir: %v", err), agentEntry.Version)
	}
	_ = os.Chmod(targetDir, 0o700)

	// 在最终不可变版本目录内直接落盘与校验，彻底消除升级空窗期与 uv-tool Python shebang 搬移失效问题。
	versionDirName := fmt.Sprintf("v-%s-%d", sanitizeVersionSegment(agentEntry.Version), time.Now().UnixNano())
	versionDir, err := safeJoinUnder(targetDir, versionDirName)
	if err != nil {
		return sendFail(InstallErrExtractFailed, err.Error(), agentEntry.Version)
	}
	if err := os.MkdirAll(versionDir, 0o700); err != nil {
		return sendFail(InstallErrExtractFailed, fmt.Sprintf("create version dir: %v", err), agentEntry.Version)
	}
	_ = os.Chmod(versionDir, 0o700)
	cleanupVersionDir := true
	defer func() {
		if cleanupVersionDir {
			_ = os.RemoveAll(versionDir)
		}
	}()

	var manifest *ManagedAgentManifest
	switch i.resolveInstallKind(profile, agentEntry) {
	case "binary":
		manifest, err = i.installBinary(ctx, profile, agentEntry, versionDir, versionDir, req.GetAllowUnverified(), send)
	case "npm-prefix":
		manifest, err = i.installNPMPrefix(ctx, profile, agentEntry, versionDir, versionDir, send)
	case "uv-tool":
		manifest, err = i.installUVTool(ctx, profile, agentEntry, versionDir, versionDir, send)
	default:
		return sendFail(InstallErrUnsupportedOS, fmt.Sprintf("no supported managed distribution for %s on %s/%s", profile.DisplayName, i.targetOS(), i.targetArch()), agentEntry.Version)
	}
	if err != nil {
		var codeErr *installCodeError
		if errors.As(err, &codeErr) {
			return sendFail(codeErr.code, codeErr.msg, agentEntry.Version)
		}
		return sendFail(InstallErrExtractFailed, err.Error(), agentEntry.Version)
	}

	// 原子替换 manifest.json（零入口消失窗口），随后仅标记旧复用桶 draining，不关闭 sync.Once 复用池。
	if err := writeManagedManifestAtomic(targetDir, manifest); err != nil {
		return sendFail(InstallErrExtractFailed, fmt.Sprintf("commit manifest: %v", err), agentEntry.Version)
	}
	cleanupVersionDir = false

	i.invalidateProviderForUpgrade(safeID)
	pruneOldVersionDirs(targetDir, versionDirName)

	return send(&corev1.InstallHarnessResponse{
		ProviderId:      safeID,
		Stage:           corev1.HarnessInstallStage_HARNESS_INSTALL_STAGE_READY,
		ProgressPercent: 100,
		TargetVersion:   manifest.Version,
		Message:         i18n.T(loc, "harness.install_completed", map[string]string{"name": profile.DisplayName, "version": manifest.Version}),
	})
}

// UninstallHarness 实现 [contracts.HarnessInstallerProvider.UninstallHarness]，
// 严格校验精选白名单与托管根直属子目录边界后移除 ~/.verdor/daemon/acp-agents/<id>/，绝不触碰系统 PATH，并返回回退来源。
func (i *ACPManagedInstaller) UninstallHarness(ctx context.Context, rawProviderID string) (*corev1.UninstallHarnessResponse, error) {
	return i.UninstallHarnessWithOptions(ctx, &corev1.UninstallHarnessRequest{
		ProviderId: rawProviderID,
	})
}

// UninstallHarnessWithOptions 实现 [contracts.HarnessMigrationInstallerProvider.UninstallHarnessWithOptions]（design/0068）：
// 当 req.MigrateConfigToSystem 为 true 时，保留该引擎的全部业务配置（启用态、隔离模式、引擎选项、多账号列表），
// 清除 prefer_source=managed 与指向托管目录内的 binary_path，安全回收托管目录并回探本机版本状态。
func (i *ACPManagedInstaller) UninstallHarnessWithOptions(ctx context.Context, req *corev1.UninstallHarnessRequest) (*corev1.UninstallHarnessResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if req == nil {
		return nil, fmt.Errorf("%w: request is required", contracts.ErrInvalidArgument)
	}
	pid := contracts.NormalizeProviderID(req.GetProviderId())
	if pid == "" {
		return nil, fmt.Errorf("%w: provider_id is required", contracts.ErrInvalidArgument)
	}
	// P0 安全防线：卸载必须与安装共用 25 款精选白名单，彻底杜绝路径穿越与越界递归删除。
	profile, ok := lookupCuratedOrAntigravityInstallProfile(pid)
	if !ok {
		return nil, fmt.Errorf("%w: provider %q is not in curated ACP managed catalog", contracts.ErrInvalidArgument, pid)
	}
	safeID := profile.ProviderID
	migrateToSystem := req.GetMigrateConfigToSystem()

	if i.isTargetProviderBusy(safeID) {
		return nil, fmt.Errorf("%w: active turn in progress; wait until turns for %s settle before uninstalling", contracts.ErrPreconditionFailed, safeID)
	}
	if _, loaded := i.inflight.LoadOrStore(safeID, struct{}{}); loaded {
		return nil, fmt.Errorf("%w: %s install/uninstall is already in progress", contracts.ErrPreconditionFailed, safeID)
	}
	defer i.inflight.Delete(safeID)

	daemonDir := i.resolveDaemonDir()
	if daemonDir == "" {
		return nil, fmt.Errorf("%w: daemon directory unavailable", contracts.ErrPreconditionFailed)
	}
	if err := rejectIfSymlink(daemonDir); err != nil {
		return nil, fmt.Errorf("%w: %v", contracts.ErrPreconditionFailed, err)
	}
	managedRoot := ManagedAgentsRootDir(daemonDir)
	if err := rejectIfSymlink(managedRoot); err != nil {
		return nil, fmt.Errorf("%w: %v", contracts.ErrPreconditionFailed, err)
	}
	targetDir, err := safeJoinUnder(managedRoot, safeID)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", contracts.ErrInvalidArgument, err)
	}
	if filepath.Dir(targetDir) != filepath.Clean(managedRoot) {
		return nil, fmt.Errorf("%w: target path escapes managed root", contracts.ErrInvalidArgument)
	}
	if err := rejectIfSymlink(targetDir); err != nil {
		return nil, fmt.Errorf("%w: %v", contracts.ErrPreconditionFailed, err)
	}

	var (
		configMigrated bool
		migratedFields []string
	)
	if migrateToSystem {
		// 迁移前确认本机确实存在系统版程序，避免误删唯一托管副本。
		if !i.hasSystemInstallAvailable(ctx, safeID) {
			return nil, fmt.Errorf("%w: no local system installation found for %s; cannot migrate from managed copy", contracts.ErrPreconditionFailed, safeID)
		}
		if acctMgr, ok := i.cfg.(contracts.HarnessAccountConfigManager); ok && acctMgr != nil {
			fields, merr := acctMgr.MigrateManagedHarnessConfigToSystem(ctx, safeID, targetDir)
			if merr != nil {
				return nil, fmt.Errorf("migrate managed harness config for %s: %w", safeID, merr)
			}
			configMigrated = true
			migratedFields = fields
		}
	}

	loc := i18n.LocaleFromContext(ctx)
	if _, statErr := os.Stat(targetDir); errors.Is(statErr, os.ErrNotExist) {
		i.invalidateAndEvictIdleProvider(ctx, safeID)
		fallback := i.detectFallbackSource(ctx, safeID)
		msg := i18n.T(loc, "harness.uninstall_missing", nil)
		if configMigrated {
			msg = i18n.T(loc, "harness.uninstall_migrated_missing", nil)
		}
		return &corev1.UninstallHarnessResponse{
			ProviderId:     safeID,
			Uninstalled:    false,
			FallbackSource: fallback,
			Message:        msg,
			ConfigMigrated: configMigrated,
			MigratedFields: migratedFields,
		}, nil
	}

	i.invalidateAndEvictIdleProvider(ctx, safeID)
	if err := removeDirWithRetry(targetDir, 5, 150*time.Millisecond); err != nil {
		return nil, fmt.Errorf("remove managed directory %s: %w", safeID, err)
	}
	i.invalidateAndEvictIdleProvider(ctx, safeID)

	fallback := i.detectFallbackSource(ctx, safeID)
	requiresReauth := false
	if migrateToSystem && i.reg != nil {
		if infos, lerr := i.reg.ListHarnesses(ctx, true); lerr == nil {
			for _, info := range infos {
				if info != nil && contracts.NormalizeProviderID(info.GetId()) == safeID {
					if info.GetAuthState() == corev1.HarnessAuthState_HARNESS_AUTH_STATE_REQUIRED {
						requiresReauth = true
					}
					break
				}
			}
		}
	}

	msg := i18n.T(loc, "harness.uninstall_done", nil)
	if configMigrated && fallback == "system" {
		msg = i18n.T(loc, "harness.uninstall_migrated_system", nil)
	} else if fallback == "system" {
		msg = i18n.T(loc, "harness.uninstall_fallback_system", nil)
	}
	return &corev1.UninstallHarnessResponse{
		ProviderId:         safeID,
		Uninstalled:        true,
		FallbackSource:     fallback,
		Message:            msg,
		ConfigMigrated:     configMigrated,
		MigratedFields:     migratedFields,
		RequiresReauthHint: requiresReauth,
	}, nil
}

func (i *ACPManagedInstaller) hasSystemInstallAvailable(ctx context.Context, safeID string) bool {
	if i.detectFallbackSource(ctx, safeID) == "system" {
		return true
	}
	if i.reg != nil {
		if infos, err := i.reg.ListHarnesses(ctx, true); err == nil {
			for _, info := range infos {
				if info != nil && contracts.NormalizeProviderID(info.GetId()) == safeID && info.GetHasSystemBinary() {
					return true
				}
			}
		}
	}
	return false
}

// CheckHarnessCatalogUpdates 实现 [contracts.HarnessInstallerProvider.CheckHarnessCatalogUpdates]，
// 刷新或读取精选白名单缓存并返回 25 款精选最新版本号及升级状态（含白名单直连 npm-prefix 源单条容错隔离）。
func (i *ACPManagedInstaller) CheckHarnessCatalogUpdates(ctx context.Context, forceRefresh bool) (*corev1.CheckHarnessCatalogUpdatesResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	doc, err := i.loadRegistryDoc(ctx, forceRefresh)
	if err != nil {
		return nil, fmt.Errorf("check harness catalog updates: %w", err)
	}
	daemonDir := i.resolveDaemonDir()
	profiles := CuratedACPProfiles()
	entries := make([]*corev1.HarnessCatalogVersionEntry, 0, len(profiles))
	for _, p := range profiles {
		latest := ""
		distKind := p.InstallCarrier
		if p.UsesDirectNPMManagedInstall() {
			// 单条 npm 查询失败仅降级留空/读旧缓存，绝不阻断其余 24 款官方 Registry 条目（design/0046）。
			if ver, npmErr := i.fetchDirectNPMLatestVersion(ctx, p, forceRefresh); npmErr == nil {
				latest = strings.TrimSpace(ver)
			}
			distKind = ACPInstallCarrierNPMPrefix
		} else if entry, ok := doc.findByID(p.RegistryID); ok {
			latest = strings.TrimSpace(entry.Version)
			if k := i.resolveInstallKind(p, entry); k != "" {
				distKind = k
			}
		}
		managedVer := ""
		if m, mErr := ReadManagedAgentManifest(daemonDir, p.ProviderID); mErr == nil && m != nil {
			managedVer = strings.TrimSpace(m.Version)
		}
		hasUpdate := managedVer != "" && latest != "" && managedVer != latest
		entries = append(entries, &corev1.HarnessCatalogVersionEntry{
			ProviderId:       p.ProviderID,
			RegistryId:       p.RegistryID,
			LatestVersion:    latest,
			ManagedVersion:   managedVer,
			HasUpdate:        hasUpdate,
			DistributionKind: distKind,
		})
	}
	return &corev1.CheckHarnessCatalogUpdatesResponse{
		UpdatedUnixMs: doc.UpdatedUnixMs,
		Entries:       entries,
	}, nil
}

// ==============================
// 私有 Registry 白名单结构与缓存读写
// ==============================

var (
	_ contracts.HarnessInstallerProvider          = (*ACPManagedInstaller)(nil)
	_ contracts.HarnessMigrationInstallerProvider = (*ACPManagedInstaller)(nil)
)

type installCodeError struct {
	code string
	msg  string
}

// Error 实现 [error]，返回带结构化错误码前缀的安装失败描述。
func (e *installCodeError) Error() string {
	return e.code + ": " + e.msg
}

type acpRegistryDocument struct {
	Version       string             `json:"version,omitempty"`
	UpdatedUnixMs int64              `json:"updated_unix_ms,omitempty"`
	Agents        []acpRegistryAgent `json:"agents"`
}

type acpRegistryAgent struct {
	ID           string                  `json:"id"`
	Name         string                  `json:"name,omitempty"`
	Version      string                  `json:"version"`
	Description  string                  `json:"description,omitempty"`
	Repository   string                  `json:"repository,omitempty"`
	Distribution acpRegistryDistribution `json:"distribution"`
}

type acpRegistryDistribution struct {
	Binary map[string]acpBinaryTarget `json:"binary,omitempty"`
	NPX    *acpPackageTarget          `json:"npx,omitempty"`
	UVX    *acpPackageTarget          `json:"uvx,omitempty"`
}

type acpBinaryTarget struct {
	Archive string            `json:"archive"`
	Cmd     string            `json:"cmd"`
	Args    []string          `json:"args,omitempty"`
	Env     map[string]string `json:"env,omitempty"`
	SHA256  string            `json:"sha256,omitempty"`
}

type acpPackageTarget struct {
	Package string            `json:"package"`
	Args    []string          `json:"args,omitempty"`
	Env     map[string]string `json:"env,omitempty"`
}

func (d *acpRegistryDocument) findByID(registryID string) (acpRegistryAgent, bool) {
	if d == nil {
		return acpRegistryAgent{}, false
	}
	for _, a := range d.Agents {
		if strings.EqualFold(strings.TrimSpace(a.ID), strings.TrimSpace(registryID)) {
			return a, true
		}
	}
	return acpRegistryAgent{}, false
}

func (i *ACPManagedInstaller) loadRegistryDoc(ctx context.Context, forceRefresh bool) (*acpRegistryDocument, error) {
	cachePath := ""
	if dir := i.resolveDaemonDir(); dir != "" {
		cachePath = filepath.Join(dir, "cache", "acp-registry.json")
	}

	if !forceRefresh && cachePath != "" {
		if cached, ok := readFreshRegistryCache(cachePath, defaultRegistryTTL); ok {
			return cached, nil
		}
	}

	if err := i.validateDownloadURL(i.registryURL); err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, i.registryURL, nil)
	if err != nil {
		return nil, fmt.Errorf("create registry request: %w", err)
	}
	req.Header.Set("User-Agent", "VerdorDaemon-ACP-Installer/1.0")
	resp, err := i.currentHTTPClient().Do(req)
	if err != nil {
		// 离线兜底：若存在旧缓存则降级读取
		if cachePath != "" {
			if cached, ok := readFreshRegistryCache(cachePath, 365*24*time.Hour); ok {
				return cached, nil
			}
		}
		return nil, fmt.Errorf("request registry: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("registry HTTP %d", resp.StatusCode)
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, 16*1024*1024))
	if err != nil {
		return nil, fmt.Errorf("read registry body: %w", err)
	}
	var raw acpRegistryDocument
	if err := json.Unmarshal(body, &raw); err != nil {
		return nil, fmt.Errorf("decode registry json: %w", err)
	}

	// 严格按 25 款精选白名单过滤（带 RegistryID 的 24 款走官方 Registry），杜绝 claude-acp / codex-acp / 企业项进入缓存或安装管线。
	allowSet := curatedACPRegistryIDSet()
	filtered := &acpRegistryDocument{
		Version:       raw.Version,
		UpdatedUnixMs: time.Now().UnixMilli(),
		Agents:        make([]acpRegistryAgent, 0, len(allowSet)),
	}
	for _, a := range raw.Agents {
		if _, allowed := allowSet[strings.ToLower(strings.TrimSpace(a.ID))]; allowed {
			filtered.Agents = append(filtered.Agents, a)
		}
	}
	sort.Slice(filtered.Agents, func(a, b int) bool {
		return filtered.Agents[a].ID < filtered.Agents[b].ID
	})

	if cachePath != "" {
		_ = writeRegistryCacheAtomic(cachePath, filtered)
	}
	return filtered, nil
}

func readFreshRegistryCache(cachePath string, ttl time.Duration) (*acpRegistryDocument, bool) {
	if err := rejectIfSymlink(cachePath); err != nil {
		return nil, false
	}
	info, err := os.Stat(cachePath)
	if err != nil || info.IsDir() {
		return nil, false
	}
	if time.Since(info.ModTime()) > ttl {
		return nil, false
	}
	raw, err := os.ReadFile(cachePath)
	if err != nil {
		return nil, false
	}
	var doc acpRegistryDocument
	if err := json.Unmarshal(raw, &doc); err != nil || len(doc.Agents) == 0 {
		return nil, false
	}
	if doc.UpdatedUnixMs == 0 {
		doc.UpdatedUnixMs = info.ModTime().UnixMilli()
	}
	return &doc, true
}

func writeRegistryCacheAtomic(cachePath string, doc *acpRegistryDocument) error {
	cacheDir := filepath.Dir(cachePath)
	if err := os.MkdirAll(cacheDir, 0o700); err != nil {
		return err
	}
	_ = os.Chmod(cacheDir, 0o700)
	if err := rejectIfSymlink(cachePath); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return err
	}
	tmpPath := cachePath + ".tmp"
	if err := os.WriteFile(tmpPath, raw, 0o600); err != nil {
		return err
	}
	return os.Rename(tmpPath, cachePath)
}

// ==============================
// 私有三类分发安装实现（binary / npm-prefix / uv-tool）
// ==============================

func (i *ACPManagedInstaller) installBinary(
	ctx context.Context,
	profile ACPProviderProfile,
	entry acpRegistryAgent,
	stagingDir string,
	finalTargetDir string,
	allowUnverified bool,
	send func(*corev1.InstallHarnessResponse) error,
) (*ManagedAgentManifest, error) {
	platKey := i.platformKey()
	binTarget, ok := entry.Distribution.Binary[platKey]
	if !ok || strings.TrimSpace(binTarget.Archive) == "" {
		return nil, &installCodeError{
			code: InstallErrUnsupportedOS,
			msg:  fmt.Sprintf("%s does not provide binary distribution for %s", profile.DisplayName, platKey),
		}
	}
	archiveURL := strings.TrimSpace(binTarget.Archive)
	if err := i.validateDownloadURL(archiveURL); err != nil {
		return nil, &installCodeError{code: InstallErrDownloadFailed, msg: err.Error()}
	}

	loc := i18n.LocaleFromContext(ctx)
	expectedSHA := strings.ToLower(strings.TrimSpace(binTarget.SHA256))
	if expectedSHA == "" && !allowUnverified {
		return nil, &installCodeError{
			code: InstallErrUnverified,
			msg:  i18n.T(loc, "harness.install_unverified_sha", map[string]string{"name": profile.DisplayName, "version": entry.Version, "url": archiveURL}),
		}
	}

	tmpArchive := filepath.Join(stagingDir, ".download-archive")
	gotSHA, err := i.downloadWithProgress(ctx, archiveURL, tmpArchive, entry.Version, send)
	if err != nil {
		return nil, &installCodeError{code: InstallErrDownloadFailed, msg: err.Error()}
	}
	defer func() { _ = os.Remove(tmpArchive) }()

	if err := send(&corev1.InstallHarnessResponse{
		Stage:           corev1.HarnessInstallStage_HARNESS_INSTALL_STAGE_VERIFYING,
		ProgressPercent: 75,
		TargetVersion:   entry.Version,
		Message:         i18n.T(loc, "harness.install_verifying", nil),
	}); err != nil {
		return nil, err
	}
	if expectedSHA != "" && !strings.EqualFold(gotSHA, expectedSHA) {
		return nil, &installCodeError{
			code: InstallErrChecksumMismatch,
			msg:  i18n.T(loc, "harness.install_sha_mismatch", map[string]string{"expected": expectedSHA, "actual": gotSHA}),
		}
	}

	if err := send(&corev1.InstallHarnessResponse{
		Stage:           corev1.HarnessInstallStage_HARNESS_INSTALL_STAGE_EXTRACTING,
		ProgressPercent: 85,
		TargetVersion:   entry.Version,
		Message:         i18n.T(loc, "harness.install_extracting", nil),
	}); err != nil {
		return nil, err
	}

	relCmd := normalizeRegistryCmdPath(binTarget.Cmd)
	lowerURL := strings.ToLower(stripURLQuery(archiveURL))
	switch {
	case strings.HasSuffix(lowerURL, ".zip"):
		if err := extractZipSafe(tmpArchive, stagingDir); err != nil {
			return nil, &installCodeError{code: InstallErrExtractFailed, msg: err.Error()}
		}
	case strings.HasSuffix(lowerURL, ".tar.gz") || strings.HasSuffix(lowerURL, ".tgz"):
		if err := extractTarGzipSafe(tmpArchive, stagingDir); err != nil {
			return nil, &installCodeError{code: InstallErrExtractFailed, msg: err.Error()}
		}
	case strings.HasSuffix(lowerURL, ".tar.bz2") || strings.HasSuffix(lowerURL, ".tbz2"):
		if err := extractTarBzip2Safe(tmpArchive, stagingDir); err != nil {
			return nil, &installCodeError{code: InstallErrExtractFailed, msg: err.Error()}
		}
	default:
		// 裸二进制分发（如 gitlab-duo 的 duo-darwin-arm64）
		destRel := relCmd
		if destRel == "" {
			destRel = filepath.Base(stripURLQuery(archiveURL))
		}
		destPath, err := safeJoinUnder(stagingDir, destRel)
		if err != nil {
			return nil, &installCodeError{code: InstallErrExtractFailed, msg: err.Error()}
		}
		if err := os.MkdirAll(filepath.Dir(destPath), 0o700); err != nil {
			return nil, &installCodeError{code: InstallErrExtractFailed, msg: err.Error()}
		}
		if err := copyFileContents(tmpArchive, destPath, 0o755); err != nil {
			return nil, &installCodeError{code: InstallErrExtractFailed, msg: err.Error()}
		}
	}

	if relCmd == "" {
		return nil, &installCodeError{code: InstallErrExtractFailed, msg: "registry binary target missing cmd"}
	}
	stagedEntryPath, err := safeJoinUnder(stagingDir, relCmd)
	if err != nil {
		return nil, &installCodeError{code: InstallErrExtractFailed, msg: err.Error()}
	}
	if _, err := os.Stat(stagedEntryPath); err != nil {
		return nil, &installCodeError{code: InstallErrExtractFailed, msg: fmt.Sprintf("extracted entrypoint %q not found", relCmd)}
	}
	if i.targetOS() != "windows" {
		_ = os.Chmod(stagedEntryPath, 0o755)
	}
	if i.targetOS() == "darwin" {
		clearMacOSQuarantine(stagingDir)
	}

	finalEntryPath := filepath.Join(finalTargetDir, relCmd)
	args := append([]string(nil), binTarget.Args...)
	if len(args) == 0 && len(profile.ACPArgs) > 0 && profile.ProviderID != "antigravity" {
		args = append([]string(nil), profile.ACPArgs...)
	}
	env := utility.MergeStringMaps(profile.DefaultEnv, binTarget.Env)
	return &ManagedAgentManifest{
		ProviderID:       profile.ProviderID,
		RegistryID:       profile.RegistryID,
		Version:          entry.Version,
		DistributionKind: ACPInstallCarrierBinary,
		EntryCmd:         finalEntryPath,
		Args:             args,
		Env:              env,
		SHA256:           gotSHA,
		InstalledUnixMs:  time.Now().UnixMilli(),
	}, nil
}

func (i *ACPManagedInstaller) installNPMPrefix(
	ctx context.Context,
	profile ACPProviderProfile,
	entry acpRegistryAgent,
	stagingDir string,
	finalTargetDir string,
	send func(*corev1.InstallHarnessResponse) error,
) (*ManagedAgentManifest, error) {
	if entry.Distribution.NPX == nil || strings.TrimSpace(entry.Distribution.NPX.Package) == "" {
		return nil, &installCodeError{code: InstallErrUnsupportedOS, msg: fmt.Sprintf("%s has no npm package metadata", profile.DisplayName)}
	}
	loc := i18n.LocaleFromContext(ctx)
	npmPath, err := findCommandWithFallback("npm")
	if err != nil {
		return nil, &installCodeError{
			code: InstallErrMissingRuntime,
			msg:  i18n.T(loc, "harness.install_missing_npm", nil),
		}
	}

	pkgSpec := strings.TrimSpace(entry.Distribution.NPX.Package)
	if err := send(&corev1.InstallHarnessResponse{
		Stage:           corev1.HarnessInstallStage_HARNESS_INSTALL_STAGE_INSTALLING_PACKAGES,
		ProgressPercent: 35,
		TargetVersion:   entry.Version,
		Message:         i18n.T(loc, "harness.install_npm_running", map[string]string{"pkg": pkgSpec}),
	}); err != nil {
		return nil, err
	}

	npmCmd, npmArgs := wrapWindowsCmdIfNeeded(npmPath, []string{"install", "--prefix", stagingDir, "--no-save", "--no-audit", "--no-fund", pkgSpec})
	cmd := utility.NewHiddenCommandContext(ctx, npmCmd, npmArgs...)
	cmd.Dir = stagingDir
	cmd.Env = netproxy.FinalizeChildEnv(enrichedProcessEnv(applyHarnessProxyBaseEnv(i.networkProxy()), filepath.Dir(npmPath)))
	out, runErr := cmd.CombinedOutput()
	if runErr != nil {
		rawOut := string(out)
		msg := i18n.T(loc, "harness.install_npm_failed", map[string]string{"error": runErr.Error(), "output": truncateOutput(rawOut, 400)})
		lowerOut := strings.ToLower(rawOut)
		if strings.Contains(lowerOut, "ebadengine") || strings.Contains(lowerOut, "unsupported engine") {
			if profile.ProviderID == "deepseek-harness" {
				msg = msg + " (DeepSeek Harness requires Node.js ^24.22.3 || >=26.13.1)"
			}
		}
		return nil, &installCodeError{
			code: InstallErrPackageInstall,
			msg:  msg,
		}
	}

	pkgName := stripNPMPackageVersion(pkgSpec)
	binRel, err := resolveNPMInstalledBin(stagingDir, pkgName, profile.NPXBinName, i.targetOS() == "windows")
	if err != nil {
		return nil, &installCodeError{code: InstallErrPackageInstall, msg: err.Error()}
	}
	finalEntryPath := filepath.Join(finalTargetDir, binRel)
	args := append([]string(nil), entry.Distribution.NPX.Args...)
	if len(args) == 0 {
		args = append([]string(nil), profile.ACPArgs...)
	}
	env := utility.MergeStringMaps(profile.DefaultEnv, entry.Distribution.NPX.Env)
	return &ManagedAgentManifest{
		ProviderID:       profile.ProviderID,
		RegistryID:       profile.RegistryID,
		Version:          entry.Version,
		DistributionKind: ACPInstallCarrierNPMPrefix,
		EntryCmd:         finalEntryPath,
		Args:             args,
		Env:              env,
		InstalledUnixMs:  time.Now().UnixMilli(),
	}, nil
}

func (i *ACPManagedInstaller) installUVTool(
	ctx context.Context,
	profile ACPProviderProfile,
	entry acpRegistryAgent,
	stagingDir string,
	finalTargetDir string,
	send func(*corev1.InstallHarnessResponse) error,
) (*ManagedAgentManifest, error) {
	if entry.Distribution.UVX == nil || strings.TrimSpace(entry.Distribution.UVX.Package) == "" {
		return nil, &installCodeError{code: InstallErrUnsupportedOS, msg: fmt.Sprintf("%s has no uv package metadata", profile.DisplayName)}
	}
	uvPath, err := findCommandWithFallback("uv")
	if err != nil {
		return nil, &installCodeError{
			code: InstallErrMissingRuntime,
			msg:  "未检测到系统 uv 运行时，请先安装 uv (https://docs.astral.sh/uv/) 后重试",
		}
	}

	pkgSpec := strings.TrimSpace(entry.Distribution.UVX.Package)
	if err := send(&corev1.InstallHarnessResponse{
		Stage:           corev1.HarnessInstallStage_HARNESS_INSTALL_STAGE_INSTALLING_PACKAGES,
		ProgressPercent: 35,
		TargetVersion:   entry.Version,
		Message:         fmt.Sprintf("正在独立目录安装 Python 工具 %s", pkgSpec),
	}); err != nil {
		return nil, err
	}

	toolsDir := filepath.Join(stagingDir, "tools")
	binDir := filepath.Join(stagingDir, "bin")
	if err := os.MkdirAll(toolsDir, 0o700); err != nil {
		return nil, &installCodeError{code: InstallErrPackageInstall, msg: err.Error()}
	}
	if err := os.MkdirAll(binDir, 0o700); err != nil {
		return nil, &installCodeError{code: InstallErrPackageInstall, msg: err.Error()}
	}

	cmd := utility.NewHiddenCommandContext(ctx, uvPath, "tool", "install", "--force", pkgSpec)
	cmd.Dir = stagingDir
	uvEnv := enrichedProcessEnv(applyHarnessProxyBaseEnv(i.networkProxy()), filepath.Dir(uvPath))
	uvEnv = setProcessEnvKey(uvEnv, "UV_TOOL_DIR", toolsDir)
	uvEnv = setProcessEnvKey(uvEnv, "UV_TOOL_BIN_DIR", binDir)
	cmd.Env = netproxy.FinalizeChildEnv(uvEnv)
	out, runErr := cmd.CombinedOutput()
	if runErr != nil {
		return nil, &installCodeError{
			code: InstallErrPackageInstall,
			msg:  fmt.Sprintf("uv tool install 失败: %v (%s)", runErr, truncateOutput(string(out), 400)),
		}
	}

	binName := strings.TrimSpace(profile.UVXBinName)
	if binName == "" {
		binName = stripPythonPackageVersion(pkgSpec)
	}
	if i.targetOS() == "windows" && !strings.HasSuffix(strings.ToLower(binName), ".exe") {
		binName += ".exe"
	}
	stagedBin := filepath.Join(binDir, binName)
	if _, err := os.Stat(stagedBin); err != nil {
		// 回退扫描 binDir 中首个可执行文件
		if entries, rErr := os.ReadDir(binDir); rErr == nil {
			for _, e := range entries {
				if !e.IsDir() {
					binName = e.Name()
					stagedBin = filepath.Join(binDir, binName)
					break
				}
			}
		}
	}
	if _, err := os.Stat(stagedBin); err != nil {
		return nil, &installCodeError{code: InstallErrPackageInstall, msg: fmt.Sprintf("uv tool binary %q not found in %s", binName, binDir)}
	}

	finalEntryPath := filepath.Join(finalTargetDir, "bin", binName)
	args := append([]string(nil), entry.Distribution.UVX.Args...)
	if len(args) == 0 {
		args = append([]string(nil), profile.ACPArgs...)
	}
	env := utility.MergeStringMaps(profile.DefaultEnv, entry.Distribution.UVX.Env)
	return &ManagedAgentManifest{
		ProviderID:       profile.ProviderID,
		RegistryID:       profile.RegistryID,
		Version:          entry.Version,
		DistributionKind: ACPInstallCarrierUVTool,
		EntryCmd:         finalEntryPath,
		Args:             args,
		Env:              env,
		InstalledUnixMs:  time.Now().UnixMilli(),
	}, nil
}

// ==============================
// 私有安全下载、解压、npm bin 解析与原子切换辅助
// ==============================

func (i *ACPManagedInstaller) downloadWithProgress(
	ctx context.Context,
	rawURL string,
	destPath string,
	targetVersion string,
	send func(*corev1.InstallHarnessResponse) error,
) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return "", fmt.Errorf("create download request: %w", err)
	}
	req.Header.Set("User-Agent", "VerdorDaemon-ACP-Installer/1.0")
	resp, err := i.currentHTTPClient().Do(req)
	if err != nil {
		return "", fmt.Errorf("download %s: %w", rawURL, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("download HTTP %d", resp.StatusCode)
	}
	if resp.ContentLength > maxArchiveBytes {
		return "", fmt.Errorf("archive exceeds max allowed size (%d bytes)", maxArchiveBytes)
	}

	f, err := os.OpenFile(destPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return "", err
	}
	defer func() { _ = f.Close() }()

	hasher := sha256.New()
	reader := io.LimitReader(resp.Body, maxArchiveBytes+1)
	buf := make([]byte, 64*1024)
	var downloaded uint64
	total := uint64(0)
	if resp.ContentLength > 0 {
		total = uint64(resp.ContentLength)
	}
	lastReportPct := uint32(0)
	lastReportTime := time.Time{}

	for {
		n, readErr := reader.Read(buf)
		if n > 0 {
			downloaded += uint64(n)
			if downloaded > maxArchiveBytes {
				return "", fmt.Errorf("download exceeded max size limit (%d MiB)", maxArchiveBytes/(1024*1024))
			}
			chunk := buf[:n]
			if _, wErr := f.Write(chunk); wErr != nil {
				return "", wErr
			}
			_, _ = hasher.Write(chunk)

			pct := uint32(10)
			if total > 0 {
				pct = uint32(10 + (downloaded*60)/total)
				if pct > 70 {
					pct = 70
				}
			}
			if pct != lastReportPct || time.Since(lastReportTime) >= 400*time.Millisecond {
				lastReportPct = pct
				lastReportTime = time.Now()
				if err := send(&corev1.InstallHarnessResponse{
					Stage:           corev1.HarnessInstallStage_HARNESS_INSTALL_STAGE_DOWNLOADING,
					ProgressPercent: pct,
					DownloadedBytes: downloaded,
					TotalBytes:      total,
					TargetVersion:   targetVersion,
					Message:         "正在下载安装包",
				}); err != nil {
					return "", err
				}
			}
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return "", readErr
		}
	}
	if err := f.Sync(); err != nil {
		return "", err
	}
	return hex.EncodeToString(hasher.Sum(nil)), nil
}

func extractZipSafe(archivePath, destDir string) error {
	zr, err := zip.OpenReader(archivePath)
	if err != nil {
		return fmt.Errorf("open zip: %w", err)
	}
	defer func() { _ = zr.Close() }()
	if len(zr.File) > maxExtractedFiles {
		return fmt.Errorf("zip contains too many entries (%d)", len(zr.File))
	}
	for _, f := range zr.File {
		if f.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("zip entry %q is a symlink (rejected for security)", f.Name)
		}
		targetPath, err := safeJoinUnder(destDir, f.Name)
		if err != nil {
			return err
		}
		if f.FileInfo().IsDir() {
			if err := os.MkdirAll(targetPath, 0o700); err != nil {
				return err
			}
			continue
		}
		if err := os.MkdirAll(filepath.Dir(targetPath), 0o700); err != nil {
			return err
		}
		rc, err := f.Open()
		if err != nil {
			return err
		}
		mode := f.Mode() & 0o777
		if mode == 0 {
			mode = 0o644
		}
		wErr := writeLimitedFile(targetPath, rc, mode)
		_ = rc.Close()
		if wErr != nil {
			return wErr
		}
	}
	return nil
}

func extractTarGzipSafe(archivePath, destDir string) error {
	f, err := os.Open(archivePath)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	gz, err := gzip.NewReader(f)
	if err != nil {
		return fmt.Errorf("open gzip: %w", err)
	}
	defer func() { _ = gz.Close() }()
	return extractTarStreamSafe(tar.NewReader(gz), destDir)
}

func extractTarBzip2Safe(archivePath, destDir string) error {
	f, err := os.Open(archivePath)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	bz := bzip2.NewReader(f)
	return extractTarStreamSafe(tar.NewReader(bz), destDir)
}

func extractTarStreamSafe(tr *tar.Reader, destDir string) error {
	count := 0
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return fmt.Errorf("read tar entry: %w", err)
		}
		count++
		if count > maxExtractedFiles {
			return fmt.Errorf("tar archive exceeds max file count (%d)", maxExtractedFiles)
		}
		switch hdr.Typeflag {
		case tar.TypeSymlink, tar.TypeLink:
			return fmt.Errorf("tar entry %q is a link/symlink (rejected for security)", hdr.Name)
		case tar.TypeDir:
			targetPath, err := safeJoinUnder(destDir, hdr.Name)
			if err != nil {
				return err
			}
			if err := os.MkdirAll(targetPath, 0o700); err != nil {
				return err
			}
		case tar.TypeReg:
			targetPath, err := safeJoinUnder(destDir, hdr.Name)
			if err != nil {
				return err
			}
			if err := os.MkdirAll(filepath.Dir(targetPath), 0o700); err != nil {
				return err
			}
			mode := os.FileMode(hdr.Mode) & 0o777
			if mode == 0 {
				mode = 0o644
			}
			if err := writeLimitedFile(targetPath, tr, mode); err != nil {
				return err
			}
		}
	}
}

func writeLimitedFile(destPath string, src io.Reader, mode os.FileMode) error {
	out, err := os.OpenFile(destPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, mode)
	if err != nil {
		return err
	}
	defer func() { _ = out.Close() }()
	n, err := io.Copy(out, io.LimitReader(src, maxExtractedFileBytes+1))
	if err != nil {
		return err
	}
	if n > maxExtractedFileBytes {
		return fmt.Errorf("extracted file %q exceeds max allowed size", filepath.Base(destPath))
	}
	return nil
}

func safeJoinUnder(baseDir, rawRel string) (string, error) {
	cleanedRel := strings.ReplaceAll(strings.TrimSpace(rawRel), "\\", "/")
	if cleanedRel == "" {
		return "", fmt.Errorf("empty relative path")
	}
	if strings.HasPrefix(cleanedRel, "/") || filepath.IsAbs(cleanedRel) {
		return "", fmt.Errorf("path traversal rejected (absolute path): %q", rawRel)
	}
	clean := filepath.Clean(filepath.FromSlash(cleanedRel))
	if clean == "." || clean == ".." || strings.HasPrefix(clean, ".."+string(os.PathSeparator)) {
		return "", fmt.Errorf("path traversal rejected: %q", rawRel)
	}
	absBase, err := filepath.Abs(baseDir)
	if err != nil {
		return "", err
	}
	joined := filepath.Join(absBase, clean)
	if !utility.IsPathWithinBase(joined, absBase) {
		return "", fmt.Errorf("path traversal rejected: %q", rawRel)
	}
	return joined, nil
}

func resolveNPMInstalledBin(stagingDir, pkgName, preferredBin string, isWindows bool) (string, error) {
	binCandidates := make([]string, 0, 4)
	if strings.TrimSpace(preferredBin) != "" {
		binCandidates = append(binCandidates, strings.TrimSpace(preferredBin))
	}

	// 读取 node_modules/<pkg>/package.json 中的 "bin"（兼容 string 与 map[string]string）。
	pkgJSONPath := filepath.Join(stagingDir, "node_modules", filepath.FromSlash(pkgName), "package.json")
	if raw, err := os.ReadFile(pkgJSONPath); err == nil {
		var pkg struct {
			Name string          `json:"name"`
			Bin  json.RawMessage `json:"bin"`
		}
		if json.Unmarshal(raw, &pkg) == nil && len(pkg.Bin) > 0 {
			var single string
			if json.Unmarshal(pkg.Bin, &single) == nil && strings.TrimSpace(single) != "" {
				// 字符串形式时，可执行文件名取包短名（去掉 @scope/）。
				shortName := pkgName
				if idx := strings.LastIndex(shortName, "/"); idx >= 0 {
					shortName = shortName[idx+1:]
				}
				binCandidates = append(binCandidates, shortName)
			} else {
				var mapping map[string]string
				if json.Unmarshal(pkg.Bin, &mapping) == nil && len(mapping) > 0 {
					keys := make([]string, 0, len(mapping))
					for k := range mapping {
						keys = append(keys, k)
					}
					sort.Strings(keys)
					binCandidates = append(binCandidates, keys...)
				}
			}
		}
	}

	dotBinDir := filepath.Join(stagingDir, "node_modules", ".bin")
	for _, name := range binCandidates {
		if name == "" {
			continue
		}
		candidates := []string{name}
		if isWindows {
			candidates = []string{name + ".cmd", name + ".exe", name}
		}
		for _, c := range candidates {
			full := filepath.Join(dotBinDir, c)
			if info, err := os.Stat(full); err == nil && !info.IsDir() {
				return filepath.Join("node_modules", ".bin", c), nil
			}
		}
	}

	// 兜底：若 .bin 目录下仅有一个可执行入口则直接选用。
	if entries, err := os.ReadDir(dotBinDir); err == nil {
		for _, e := range entries {
			if e.IsDir() {
				continue
			}
			name := e.Name()
			if isWindows && !strings.HasSuffix(strings.ToLower(name), ".cmd") {
				continue
			}
			return filepath.Join("node_modules", ".bin", name), nil
		}
	}
	return "", fmt.Errorf("unable to locate installed npm binary for %s under node_modules/.bin", pkgName)
}

func stripNPMPackageVersion(spec string) string {
	s := strings.TrimSpace(spec)
	if s == "" {
		return ""
	}
	if strings.HasPrefix(s, "@") {
		if idx := strings.LastIndex(s, "@"); idx > 0 {
			return s[:idx]
		}
		return s
	}
	if idx := strings.Index(s, "@"); idx > 0 {
		return s[:idx]
	}
	return s
}

func stripPythonPackageVersion(spec string) string {
	s := strings.TrimSpace(spec)
	for _, sep := range []string{"==", ">=", "<=", "~=", "!=", "@"} {
		if idx := strings.Index(s, sep); idx > 0 {
			s = s[:idx]
		}
	}
	return strings.TrimSpace(s)
}

func writeManagedManifest(dir string, m *ManagedAgentManifest) error {
	raw, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, managedManifestFileName), raw, 0o600)
}

func atomicReplaceManagedDir(stagingDir, targetDir string) error {
	backupDir := ""
	if _, err := os.Stat(targetDir); err == nil {
		backupDir = targetDir + ".old-" + fmt.Sprintf("%d", time.Now().UnixNano())
		if err := renameWithRetry(targetDir, backupDir, 5, 150*time.Millisecond); err != nil {
			return fmt.Errorf("backup existing managed dir: %w", err)
		}
	}
	if err := renameWithRetry(stagingDir, targetDir, 5, 150*time.Millisecond); err != nil {
		if backupDir != "" {
			_ = os.Rename(backupDir, targetDir)
		}
		return fmt.Errorf("activate staging dir: %w", err)
	}
	if backupDir != "" {
		_ = removeDirWithRetry(backupDir, 3, 100*time.Millisecond)
	}
	return nil
}

func renameWithRetry(oldPath, newPath string, attempts int, delay time.Duration) error {
	var err error
	for idx := 0; idx < attempts; idx++ {
		if err = os.Rename(oldPath, newPath); err == nil {
			return nil
		}
		time.Sleep(delay)
	}
	return err
}

func removeDirWithRetry(path string, attempts int, delay time.Duration) error {
	var err error
	for idx := 0; idx < attempts; idx++ {
		if err = os.RemoveAll(path); err == nil {
			return nil
		}
		time.Sleep(delay)
	}
	return err
}

func ensureSafeManagedRoot(daemonDir string) error {
	if err := rejectIfSymlink(daemonDir); err != nil {
		return err
	}
	root := ManagedAgentsRootDir(daemonDir)
	if err := rejectIfSymlink(root); err != nil {
		return err
	}
	if err := os.MkdirAll(root, 0o700); err != nil {
		return err
	}
	return os.Chmod(root, 0o700)
}

func rejectIfSymlink(path string) error {
	if strings.TrimSpace(path) == "" {
		return nil
	}
	fi, err := os.Lstat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("symlink path rejected for security: %s", path)
	}
	return nil
}

func (i *ACPManagedInstaller) validateDownloadURL(raw string) error {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return fmt.Errorf("invalid URL %q: %w", raw, err)
	}
	if strings.EqualFold(u.Scheme, "https") {
		return nil
	}
	if i.allowInsecureHTTPForTest && strings.EqualFold(u.Scheme, "http") {
		return nil
	}
	return fmt.Errorf("non-HTTPS download URL rejected: %q", raw)
}

func (i *ACPManagedInstaller) resolveDaemonDir() string {
	if i.daemonDir != "" {
		return i.daemonDir
	}
	if i.cfg != nil {
		return strings.TrimSpace(i.cfg.Paths().DaemonDir)
	}
	return ""
}

func (i *ACPManagedInstaller) targetOS() string {
	if i.goos != "" {
		return strings.ToLower(i.goos)
	}
	return runtime.GOOS
}

func (i *ACPManagedInstaller) targetArch() string {
	if i.goarch != "" {
		return strings.ToLower(i.goarch)
	}
	return runtime.GOARCH
}

func (i *ACPManagedInstaller) platformKey() string {
	osPart := i.targetOS()
	archPart := i.targetArch()
	switch archPart {
	case "arm64", "aarch64":
		archPart = "aarch64"
	case "amd64", "x86_64", "x64":
		archPart = "x86_64"
	}
	return osPart + "-" + archPart
}

func (i *ACPManagedInstaller) isUnsupportedOS(profile ACPProviderProfile) bool {
	cur := i.targetOS()
	for _, u := range profile.UnsupportedOS {
		if strings.EqualFold(strings.TrimSpace(u), cur) {
			return true
		}
	}
	return false
}

func (i *ACPManagedInstaller) resolveInstallKind(profile ACPProviderProfile, entry acpRegistryAgent) string {
	if _, ok := entry.Distribution.Binary[i.platformKey()]; ok {
		return "binary"
	}
	if entry.Distribution.NPX != nil && strings.TrimSpace(entry.Distribution.NPX.Package) != "" {
		return "npm-prefix"
	}
	if entry.Distribution.UVX != nil && strings.TrimSpace(entry.Distribution.UVX.Package) != "" {
		return "uv-tool"
	}
	return ""
}

func (i *ACPManagedInstaller) isTargetProviderBusy(pid string) bool {
	if i.hasActiveTurnForProvider != nil {
		return i.hasActiveTurnForProvider(pid)
	}
	if i.hasActiveTurn != nil {
		return i.hasActiveTurn()
	}
	return false
}

// invalidateProviderForUpgrade 仅清空探测缓存并标记旧复用桶 draining，不关闭底层复用池（避免 sync.Once 池永久报 closed）。
func (i *ACPManagedInstaller) invalidateProviderForUpgrade(pid string) {
	if i.reg == nil {
		return
	}
	i.reg.InvalidateProvider(pid)
}

// invalidateAndEvictIdleProvider 在卸载无活跃回合的托管版本时失效探测并立刻回收所有空闲复用连接（保持池仍可复用）。
func (i *ACPManagedInstaller) invalidateAndEvictIdleProvider(ctx context.Context, pid string) {
	if i.reg == nil {
		return
	}
	i.reg.InvalidateProvider(pid)
	if drv, ok := i.reg.DriverByProviderID(pid); ok {
		if evictor, ok := drv.(interface {
			EvictIdlePooledProcesses(ctx context.Context, idleTTL time.Duration, forceCount int) int
		}); ok {
			evictCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			_ = evictor.EvictIdlePooledProcesses(evictCtx, 0, 128)
			cancel()
		}
	}
}

func writeManagedManifestAtomic(agentDir string, m *ManagedAgentManifest) error {
	raw, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	finalPath := filepath.Join(agentDir, managedManifestFileName)
	if err := rejectIfSymlink(finalPath); err != nil {
		return err
	}
	tmpPath := fmt.Sprintf("%s.tmp-%d", finalPath, time.Now().UnixNano())
	if err := os.WriteFile(tmpPath, raw, 0o600); err != nil {
		return err
	}
	if err := renameWithRetry(tmpPath, finalPath, 5, 100*time.Millisecond); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return nil
}

func sanitizeVersionSegment(raw string) string {
	var b strings.Builder
	for _, r := range strings.TrimSpace(raw) {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '.' || r == '-' || r == '_':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	out := strings.Trim(b.String(), "._-")
	if out == "" {
		return "latest"
	}
	if len(out) > 40 {
		out = out[:40]
	}
	return out
}

func pruneOldVersionDirs(agentDir, keepDirName string) {
	entries, err := os.ReadDir(agentDir)
	if err != nil {
		return
	}
	for _, e := range entries {
		if !e.IsDir() || !strings.HasPrefix(e.Name(), "v-") || e.Name() == keepDirName {
			continue
		}
		_ = os.RemoveAll(filepath.Join(agentDir, e.Name()))
	}
}

func (i *ACPManagedInstaller) detectFallbackSource(ctx context.Context, pid string) string {
	if i.reg == nil {
		return "not_installed"
	}
	infos, err := i.reg.ListHarnessesWithOptions(ctx, true, false)
	if err != nil {
		return "not_installed"
	}
	for _, info := range infos {
		if info != nil && contracts.NormalizeProviderID(info.GetId()) == pid {
			switch info.GetInstallState() {
			case corev1.HarnessInstallState_HARNESS_INSTALL_STATE_SYSTEM_INSTALLED:
				return "system"
			case corev1.HarnessInstallState_HARNESS_INSTALL_STATE_MANAGED_INSTALLED:
				return "managed"
			case corev1.HarnessInstallState_HARNESS_INSTALL_STATE_ON_DEMAND_ENABLED:
				return "on_demand"
			}
		}
	}
	return "not_installed"
}

func lookupCuratedOrAntigravityInstallProfile(pid string) (ACPProviderProfile, bool) {
	return LookupCuratedACPProfile(pid)
}

func curatedACPRegistryIDSet() map[string]struct{} {
	profiles := CuratedACPProfiles()
	out := make(map[string]struct{}, len(profiles))
	for _, p := range profiles {
		if rid := strings.ToLower(strings.TrimSpace(p.RegistryID)); rid != "" {
			out[rid] = struct{}{}
		}
	}
	return out
}

func normalizeRegistryCmdPath(raw string) string {
	s := strings.TrimSpace(raw)
	s = strings.ReplaceAll(s, "\\", "/")
	s = strings.TrimPrefix(s, "./")
	return filepath.FromSlash(s)
}

func stripURLQuery(raw string) string {
	if idx := strings.IndexAny(raw, "?#"); idx >= 0 {
		return raw[:idx]
	}
	return raw
}

func copyFileContents(src, dst string, mode os.FileMode) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer func() { _ = in.Close() }()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, mode)
	if err != nil {
		return err
	}
	copyErr, _ := utility.CopyAndClose(out, in)
	return copyErr
}

func clearMacOSQuarantine(dir string) {
	if runtime.GOOS != "darwin" {
		return
	}
	xattrPath, err := exec.LookPath("xattr")
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = exec.CommandContext(ctx, xattrPath, "-dr", "com.apple.quarantine", dir).Run()
}

func truncateOutput(s string, maxLen int) string {
	s = strings.TrimSpace(s)
	if len(s) <= maxLen {
		return s
	}
	return s[:maxLen] + "..."
}
