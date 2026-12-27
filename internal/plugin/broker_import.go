package plugin

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
	"github.com/VerdorAI/VerdorDaemon/internal/plugin/importer"
	"github.com/VerdorAI/VerdorDaemon/internal/rpcerr"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 导出外部插件扫描、预览、安装、更新与卸载入口
// ==============================

// ScanLocalExternalPlugins 只读扫描宿主机 `~/.claude/plugins/` 与 `~/.codex/` 缓存目录，
// 返回可导入外部插件列表及与本地已安装插件的匹配状态。
func (b *Broker) ScanLocalExternalPlugins(ctx context.Context, req *corev1.ScanLocalExternalPluginsRequest) (*corev1.ScanLocalExternalPluginsResponse, error) {
	includeDisabled := true
	if req != nil {
		includeDisabled = req.GetIncludeDisabled()
	}
	pluginsDir := b.primaryGlobalPluginDir()
	candidates, warnings, err := importer.ScanLocalExternalPluginsLocalized(b.resolveHomeDir(), pluginsDir, includeDisabled, i18n.LocaleFromContext(ctx))
	if err != nil {
		return nil, status.Errorf(codes.Internal, "scan local external plugins: %v", err)
	}
	resp := &corev1.ScanLocalExternalPluginsResponse{
		Warnings: warnings,
	}
	for _, c := range candidates {
		resp.Candidates = append(resp.Candidates, c.ToProto())
	}
	return resp, nil
}

// InspectExternalPlugin 探测外部插件路径、Git 仓库或市场 URL，生成兼容性明细、命令预览与环境变量需求。
func (b *Broker) InspectExternalPlugin(ctx context.Context, req *corev1.InspectExternalPluginRequest) (*corev1.InspectExternalPluginResponse, error) {
	if req == nil || strings.TrimSpace(req.GetLocation()) == "" {
		return nil, status.Error(codes.InvalidArgument, "location is required")
	}
	resolved, err := importer.ResolveSourceWithOptions(ctx, req.GetSourceKind(), req.GetLocation(), req.GetPluginSelector(), b.resolveStagingDir(), b.importerFetchOptions())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "%v", err)
	}
	if resolved.Cleanup != nil {
		defer resolved.Cleanup()
	}

	ins, err := importer.InspectResolvedSourceLocalized(resolved, b.primaryGlobalPluginDir(), b.loadSecretsByPluginID, i18n.LocaleFromContext(ctx))
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "%v", err)
	}
	return &corev1.InspectExternalPluginResponse{
		Inspection: ins.ToProto(),
	}, nil
}

// InstallExternalPlugin 将指定外部插件转换并原子落盘至 `~/.verdor/daemon/plugins/<plugin-id>/`，
// 按需持久化隔离凭据至 `plugin-data/<plugin-id>/secrets.json` 并落盘权限信任状态。
func (b *Broker) InstallExternalPlugin(ctx context.Context, req *corev1.InstallExternalPluginRequest) (*corev1.InstallExternalPluginResponse, error) {
	if req == nil || strings.TrimSpace(req.GetLocation()) == "" {
		return nil, status.Error(codes.InvalidArgument, "location is required")
	}
	pluginsDir := b.primaryGlobalPluginDir()
	if pluginsDir == "" {
		return nil, status.Error(codes.FailedPrecondition, "global plugins directory is not configured")
	}

	resolved, err := importer.ResolveSourceWithOptions(ctx, req.GetSourceKind(), req.GetLocation(), req.GetPluginSelector(), b.resolveStagingDir(), b.importerFetchOptions())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "%v", err)
	}
	if resolved.Cleanup != nil {
		defer resolved.Cleanup()
	}

	ins, err := importer.InspectResolvedSourceLocalized(resolved, pluginsDir, b.loadSecretsByPluginID, i18n.LocaleFromContext(ctx))
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "%v", err)
	}
	if len(ins.MarketplaceEntries) > 0 && strings.TrimSpace(req.GetPluginSelector()) == "" {
		return nil, status.Error(codes.InvalidArgument, "location is a marketplace catalog; specify plugin_selector")
	}

	pluginID := strings.TrimSpace(req.GetPluginId())
	if pluginID == "" {
		pluginID = ins.SuggestedPluginID
	}
	if !pluginIDRegex.MatchString(pluginID) || IsReservedPluginID(pluginID) {
		return nil, status.Errorf(codes.InvalidArgument, "invalid or reserved plugin_id %q", pluginID)
	}

	// 覆写更新时继承已有秘钥，再合并本次新传入的 env_values。
	mergedEnv := make(map[string]string)
	if existing, lErr := b.loadSecretsByPluginID(pluginID); lErr == nil {
		for k, v := range existing {
			mergedEnv[k] = v
		}
	}
	for k, v := range req.GetEnvValues() {
		key := strings.TrimSpace(k)
		if key != "" && strings.TrimSpace(v) != "" {
			mergedEnv[key] = v
		}
	}

	var validatedManifest *Manifest
	var validatedHash string
	_, err = importer.MaterializeAndInstall(importer.InstallOptions{
		Inspection:        ins,
		PluginID:          pluginID,
		PluginsDir:        pluginsDir,
		PluginDataDir:     b.resolveDataDirRoot(),
		EnvValues:         mergedEnv,
		OverwriteExisting: req.GetOverwriteExisting(),
		SaveSecrets:       SavePluginSecrets,
		ValidateStaged: func(stagedDir string) error {
			m, h, lErr := LoadManifest(stagedDir, false)
			if lErr != nil {
				return lErr
			}
			validatedManifest = m
			validatedHash = h
			return nil
		},
	})
	if err != nil {
		if strings.Contains(err.Error(), "already exists") {
			return nil, status.Errorf(codes.AlreadyExists, "%v", err)
		}
		return nil, status.Errorf(codes.FailedPrecondition, "%v", err)
	}

	trusted := !ins.RequiresExecutionApproval || req.GetApproveExecution()
	now := time.Now().UnixMilli()
	var granted []string
	if trusted {
		granted = FilterNonSensitivePermissions(validatedManifest.Permissions)
	}
	grantRec := &contracts.PluginGrantRecord{
		WorkspaceRoot:      "",
		PluginID:           pluginID,
		ManifestHash:       validatedHash,
		GrantedPermissions: granted,
		Trusted:            trusted,
		Enabled:            trusted,
		UpdatedUnixMs:      now,
	}
	if trusted {
		grantRec.TrustedUnixMs = now
	}
	if uErr := b.grants.Upsert(ctx, grantRec); uErr != nil {
		return nil, status.Errorf(codes.Internal, "save plugin grant: %v", uErr)
	}

	b.notifyPluginsChanged()
	dp, findErr := b.findPlugin(ctx, "", pluginID)
	var info *corev1.PluginInfo
	if findErr == nil && dp != nil {
		pluginsEnabled, _ := b.pluginsSettings(ctx)
		info = b.toPluginInfo(ctx, dp, pluginsEnabled)
	}
	if b.cfg.Notices != nil && info != nil {
		b.cfg.Notices.PublishPluginStateChanged(&corev1.PluginStateChangedNotice{
			PluginId:     info.GetPluginId(),
			State:        info.GetState(),
			Trusted:      info.GetTrusted(),
			Enabled:      info.GetEnabled(),
			Reason:       "external_installed",
			ManifestHash: info.GetManifestHash(),
			Severity:     "info",
		})
	}
	return &corev1.InstallExternalPluginResponse{
		Plugin:     info,
		Inspection: ins.ToProto(),
	}, nil
}

// UpdateImportedPlugin 按 `.verdor-import.json` 记录的来源重新拉取检查或应用更新。
func (b *Broker) UpdateImportedPlugin(ctx context.Context, req *corev1.UpdateImportedPluginRequest) (*corev1.UpdateImportedPluginResponse, error) {
	if req == nil || strings.TrimSpace(req.GetPluginId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "plugin_id is required")
	}
	pluginID := strings.TrimSpace(req.GetPluginId())
	pluginsDir := b.primaryGlobalPluginDir()
	if pluginsDir == "" {
		return nil, status.Error(codes.FailedPrecondition, "global plugins directory is not configured")
	}
	pluginDir := filepath.Join(pluginsDir, pluginID)
	origin, err := importer.LoadImportOrigin(pluginDir)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "load import origin for %q: %v", pluginID, err)
	}
	if origin == nil {
		return nil, status.Errorf(codes.FailedPrecondition, "plugin %q was not installed from an external source", pluginID)
	}

	srcKind := importer.SourceKindFromString(origin.Source.Kind)
	resolved, err := importer.ResolveSourceWithOptions(ctx, srcKind, origin.Source.Location, origin.Source.PluginSelector, b.resolveStagingDir(), b.importerFetchOptions())
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "resolve upstream source for %q: %v", pluginID, err)
	}
	if resolved.Cleanup != nil {
		defer resolved.Cleanup()
	}

	ins, err := importer.InspectResolvedSourceLocalized(resolved, pluginsDir, b.loadSecretsByPluginID, i18n.LocaleFromContext(ctx))
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "%v", err)
	}

	updateAvailable := (ins.SourceRevision != "" && ins.SourceRevision != origin.Source.Revision) ||
		(ins.Version != "" && ins.Version != origin.Source.Version)

	if req.GetCheckOnly() {
		dp, _ := b.findPlugin(ctx, "", pluginID)
		var info *corev1.PluginInfo
		if dp != nil {
			pluginsEnabled, _ := b.pluginsSettings(ctx)
			info = b.toPluginInfo(ctx, dp, pluginsEnabled)
		}
		return &corev1.UpdateImportedPluginResponse{
			UpdateAvailable: updateAvailable,
			Updated:         false,
			Plugin:          info,
			Inspection:      ins.ToProto(),
		}, nil
	}

	instResp, instErr := b.InstallExternalPlugin(ctx, &corev1.InstallExternalPluginRequest{
		SourceKind:        srcKind,
		Location:          origin.Source.Location,
		PluginSelector:    origin.Source.PluginSelector,
		PluginId:          pluginID,
		EnvValues:         req.GetEnvValues(),
		ApproveExecution:  req.GetApproveExecution(),
		OverwriteExisting: true,
	})
	if instErr != nil {
		return nil, instErr
	}
	return &corev1.UpdateImportedPluginResponse{
		UpdateAvailable: updateAvailable,
		Updated:         true,
		Plugin:          instResp.GetPlugin(),
		Inspection:      instResp.GetInspection(),
	}, nil
}

// UninstallPlugin 停止并删除全局已安装的插件目录（拒删内置、工作区随仓与只读外部发现插件）及对应授权记录。
func (b *Broker) UninstallPlugin(ctx context.Context, req *corev1.UninstallPluginRequest) (*corev1.UninstallPluginResponse, error) {
	if req == nil || strings.TrimSpace(req.GetPluginId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "plugin_id is required")
	}
	pluginID := strings.TrimSpace(req.GetPluginId())

	// 严禁对只读外部标准目录发现的插件执行物理删除（design/0087）；先检查是否命中只读外部插件。
	pluginsDir := b.primaryGlobalPluginDir()
	hasManagedDir := false
	if pluginsDir != "" && pluginIDRegex.MatchString(pluginID) && !IsReservedPluginID(pluginID) {
		if _, statErr := os.Lstat(filepath.Join(pluginsDir, pluginID)); statErr == nil {
			hasManagedDir = true
		}
	}
	if !hasManagedDir {
		_, all := b.discover(ctx, "")
		for _, dp := range all {
			if dp == nil || dp.manifest == nil || !dp.readonlyExternal {
				continue
			}
			if dp.manifest.ID == pluginID || dp.originKey == pluginID {
				return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
					contracts.ErrInvalidArgument,
					contracts.ReasonExternalCapabilityReadonlyUninstallForbid,
					fmt.Sprintf("read-only external plugin %q cannot be uninstalled; disable it in Verdor instead", pluginID),
					map[string]string{
						"plugin_id":  dp.manifest.ID,
						"origin_key": dp.originKey,
					},
				))
			}
		}
	}

	if !pluginIDRegex.MatchString(pluginID) || IsReservedPluginID(pluginID) {
		return nil, status.Errorf(codes.InvalidArgument, "invalid or reserved plugin_id %q", pluginID)
	}

	if pluginsDir == "" {
		return nil, status.Error(codes.FailedPrecondition, "global plugins directory is not configured")
	}
	targetDir := filepath.Join(pluginsDir, pluginID)
	st, err := os.Lstat(targetDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, status.Errorf(codes.NotFound, "global plugin %q not found", pluginID)
		}
		return nil, status.Errorf(codes.Internal, "stat plugin %q: %v", pluginID, err)
	}
	if st.Mode()&os.ModeSymlink != 0 || !st.IsDir() {
		return nil, status.Errorf(codes.FailedPrecondition, "plugin path %q is not a regular directory", targetDir)
	}

	b.grpcSup.StopPlugin("", pluginID)
	if rmErr := os.RemoveAll(targetDir); rmErr != nil {
		return nil, status.Errorf(codes.Internal, "remove plugin directory %q: %v", targetDir, rmErr)
	}
	_ = b.grants.Delete(ctx, "", pluginID)

	if req.GetPurgeData() {
		dataDir := b.resolveDataDir(pluginID)
		if dataDir != "" {
			_ = os.RemoveAll(dataDir)
		}
	}

	if b.cfg.Notices != nil {
		b.cfg.Notices.PublishPluginStateChanged(&corev1.PluginStateChangedNotice{
			PluginId: pluginID,
			State:    corev1.PluginLifecycleState_PLUGIN_LIFECYCLE_STATE_STOPPED,
			Trusted:  false,
			Enabled:  false,
			Reason:   "uninstalled",
			Severity: "info",
		})
	}
	b.notifyPluginsChanged()
	return &corev1.UninstallPluginResponse{
		Removed:  true,
		PluginId: pluginID,
	}, nil
}

// ==============================
// 私有路径解析与宿主刷新回调辅助
// ==============================

func (b *Broker) primaryGlobalPluginDir() string {
	dirs := b.resolveGlobalDirs()
	if len(dirs) == 0 {
		return ""
	}
	return dirs[0]
}

func (b *Broker) resolveDataDirRoot() string {
	base := strings.TrimSpace(b.cfg.PluginDataDir)
	if base == "" && b.cfg.ConfigManager != nil {
		base = strings.TrimSpace(b.cfg.ConfigManager.Paths().PluginDataDir)
	}
	if base == "" {
		base = filepath.Join(os.TempDir(), "verdor-plugin-data")
	}
	return base
}

func (b *Broker) resolveHomeDir() string {
	b.extMu.RLock()
	override := b.homeDirOverride
	b.extMu.RUnlock()
	if override != "" {
		return override
	}
	if h := strings.TrimSpace(b.cfg.HomeDir); h != "" {
		return h
	}
	if b.cfg.ConfigManager != nil {
		if h := strings.TrimSpace(b.cfg.ConfigManager.Paths().HomeDir); h != "" {
			return h
		}
	}
	h, _ := os.UserHomeDir()
	return h
}

func (b *Broker) resolveStagingDir() string {
	if s := strings.TrimSpace(b.cfg.StagingDir); s != "" {
		return s
	}
	if b.cfg.ConfigManager != nil && strings.TrimSpace(b.cfg.ConfigManager.Paths().StateDir) != "" {
		return filepath.Join(b.cfg.ConfigManager.Paths().StateDir, "plugin-import-staging")
	}
	return filepath.Join(os.TempDir(), "verdor-plugin-import-staging")
}

func (b *Broker) loadSecretsByPluginID(pluginID string) (map[string]string, error) {
	return LoadPluginSecrets(b.resolveDataDir(pluginID))
}

func (b *Broker) importerFetchOptions() importer.FetchOptions {
	if b == nil {
		return importer.FetchOptions{}
	}
	b.proxyMu.RLock()
	mgr := b.proxyMgr
	httpCli := b.proxyImportClient
	b.proxyMu.RUnlock()
	if mgr == nil {
		return importer.FetchOptions{}
	}
	return importer.FetchOptions{
		HTTPClient: httpCli,
		GitEnv:     mgr.ApplyProcessEnv(os.Environ(), netproxy.ScopeApp),
	}
}

func (b *Broker) notifyPluginsChanged() {
	if b.cfg.OnPluginsChanged != nil {
		b.cfg.OnPluginsChanged()
	}
}
