package plugin

import (
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/plugin/importer"
	"github.com/VerdorAI/VerdorDaemon/internal/plugin/market"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 私有插件发现、信任评估与状态转换
// ==============================

type discoveredPlugin struct {
	manifest      *Manifest                          // 解析后的插件清单（校验失败时包含基础占位信息）
	manifestHash  string                             // 清单与入口文件联合计算的 SHA-256 哈希
	dir           string                             // 插件根目录路径（含 manifest.json 与 ui/）
	assetsFS      fs.FS                              // 内置插件单二进制嵌入式资产文件系统（优先于 dir）
	entrypoint    string                             // 已解析且受限在 dir 内的入口二进制/WASM 绝对路径
	dataDir       string                             // 分配给该插件的数据持久化目录
	source        string                             // 插件来源："global"、"workspace" 或 "builtin"
	workspaceRoot string                             // 关联的工作区根路径（仅 workspace 插件非空）
	trust         TrustEvaluation                    // 当前计算得到的信任、启用与授权权限评估结果
	loadErr       string                             // 清单加载或入口校验失败时的错误说明
	builtinServer pluginv1.VerdorPluginServiceServer // 内置插件直接绑定的内存服务实现
	builtinEntry  *BuiltinPluginEntry                // 内置插件原始注册规格（用于启停钩子与默认启用策略）
}

func (b *Broker) pluginsSettings(ctx context.Context) (enabled bool, disabledIDs []string) {
	if b.cfg.ConfigManager == nil {
		return true, nil
	}
	settings, err := b.cfg.ConfigManager.Settings(ctx)
	if err != nil || settings == nil || settings.Plugins == nil {
		return true, nil
	}
	return settings.Plugins.IsEnabled(), settings.Plugins.DisabledPlugins
}

func (b *Broker) resolveGlobalDirs() []string {
	if len(b.cfg.GlobalPluginDirs) > 0 {
		return b.cfg.GlobalPluginDirs
	}
	if b.cfg.ConfigManager == nil {
		return nil
	}
	if dir := strings.TrimSpace(b.cfg.ConfigManager.Paths().PluginsDir); dir != "" {
		return []string{dir}
	}
	return nil
}

func (b *Broker) resolveDataDir(pluginID string) string {
	base := strings.TrimSpace(b.cfg.PluginDataDir)
	if base == "" && b.cfg.ConfigManager != nil {
		base = strings.TrimSpace(b.cfg.ConfigManager.Paths().PluginDataDir)
	}
	if base == "" {
		base = filepath.Join(os.TempDir(), "verdor-plugin-data")
	}
	return filepath.Join(base, pluginID)
}

// discover 扫描内置、全局与工作区插件目录，并为每个候选插件完成清单哈希校验与信任评估。
func (b *Broker) discover(ctx context.Context, workspaceRoot string) (bool, []*discoveredPlugin) {
	pluginsEnabled, disabledIDs := b.pluginsSettings(ctx)
	wsRoot := strings.TrimSpace(workspaceRoot)
	if wsRoot != "" {
		wsRoot = filepath.Clean(wsRoot)
	}

	byKey := make(map[string]*discoveredPlugin)

	// 1. 官方内部内置插件（verdor-* 保留通道）。
	b.mu.RLock()
	for id, entry := range b.builtins {
		hash := ComputeBuiltinManifestHash(entry.ManifestRaw, entry.Manifest.Version)
		trust := b.grants.EvaluateWithOptions(ctx, "builtin", "", entry.Manifest, hash, disabledIDs, !entry.DefaultDisabled)
		byKey["builtin:"+id] = &discoveredPlugin{
			manifest:      entry.Manifest,
			manifestHash:  hash,
			dir:           entry.UIDir,
			assetsFS:      entry.AssetsFS,
			dataDir:       b.resolveDataDir(id),
			source:        "builtin",
			trust:         trust,
			builtinServer: entry.Server,
			builtinEntry:  entry,
		}
	}
	b.mu.RUnlock()

	// 2. 全局插件目录（~/.verdor/daemon/plugins/）。
	for _, globalDir := range b.resolveGlobalDirs() {
		entries, err := os.ReadDir(globalDir)
		if err != nil {
			continue
		}
		for _, ent := range entries {
			if !ent.IsDir() || strings.HasPrefix(ent.Name(), ".") {
				continue
			}
			pluginDir := filepath.Join(globalDir, ent.Name())
			dp := b.loadDirPlugin(ctx, pluginDir, "global", "", disabledIDs)
			if dp == nil {
				continue
			}
			key := "global:" + dp.manifest.ID
			if _, exists := byKey[key]; !exists {
				byKey[key] = dp
			}
		}
	}

	// 3. 工作区局部插件（<workspace>/.verdor/plugins/<id>/）。
	if wsRoot != "" {
		wsPluginDir := filepath.Join(wsRoot, ".verdor", "plugins")
		if entries, err := os.ReadDir(wsPluginDir); err == nil {
			for _, ent := range entries {
				if !ent.IsDir() || strings.HasPrefix(ent.Name(), ".") {
					continue
				}
				pluginDir := filepath.Join(wsPluginDir, ent.Name())
				dp := b.loadDirPlugin(ctx, pluginDir, "workspace", wsRoot, disabledIDs)
				if dp == nil {
					continue
				}
				if dp.trust.HashMismatch && b.cfg.Notices != nil {
					b.cfg.Notices.PublishPluginStateChanged(&corev1.PluginStateChangedNotice{
						PluginId:      dp.manifest.ID,
						WorkspaceRoot: wsRoot,
						State:         corev1.PluginLifecycleState_PLUGIN_LIFECYCLE_STATE_UNTRUSTED,
						Trusted:       false,
						Enabled:       false,
						Reason:        dp.trust.Reason,
						ManifestHash:  dp.manifestHash,
					})
				}
				byKey["workspace:"+dp.manifest.ID] = dp
			}
		}
	}

	out := make([]*discoveredPlugin, 0, len(byKey))
	for _, dp := range byKey {
		out = append(out, dp)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].manifest.ID != out[j].manifest.ID {
			return out[i].manifest.ID < out[j].manifest.ID
		}
		return out[i].source < out[j].source
	})
	return pluginsEnabled, out
}

func (b *Broker) loadDirPlugin(
	ctx context.Context,
	pluginDir string,
	source string,
	workspaceRoot string,
	disabledIDs []string,
) *discoveredPlugin {
	m, hash, err := LoadManifest(pluginDir, false)
	if err != nil {
		// 将畸形清单或越权保留前缀作为错误状态条目保留展示，便于界面呈现具体诊断信息。
		baseID := filepath.Base(pluginDir)
		return &discoveredPlugin{
			manifest: &Manifest{
				SchemaVersion: 1,
				ID:            baseID,
				DisplayName:   baseID,
				Version:       "0.0.0",
			},
			dir:           pluginDir,
			source:        source,
			workspaceRoot: workspaceRoot,
			trust:         TrustEvaluation{Trusted: false, Enabled: false, Reason: err.Error()},
			loadErr:       err.Error(),
		}
	}

	var absEntry string
	if m.Runtime.Kind == "grpc" || m.Runtime.Kind == "wasm" {
		absEntry, err = ResolveEntrypointPath(pluginDir, m.Runtime.Entrypoint)
		if err != nil {
			return &discoveredPlugin{
				manifest:      m,
				manifestHash:  hash,
				dir:           pluginDir,
				source:        source,
				workspaceRoot: workspaceRoot,
				trust:         TrustEvaluation{Trusted: false, Enabled: false, Reason: err.Error()},
				loadErr:       err.Error(),
			}
		}
	}

	trust := b.grants.Evaluate(ctx, source, workspaceRoot, m, hash, disabledIDs)
	return &discoveredPlugin{
		manifest:      m,
		manifestHash:  hash,
		dir:           pluginDir,
		entrypoint:    absEntry,
		dataDir:       b.resolveDataDir(m.ID),
		source:        source,
		workspaceRoot: workspaceRoot,
		trust:         trust,
	}
}

func (b *Broker) findPlugin(ctx context.Context, workspaceRoot, pluginID string) (*discoveredPlugin, error) {
	pluginsEnabled, all := b.discover(ctx, workspaceRoot)
	if !pluginsEnabled {
		return nil, status.Error(codes.FailedPrecondition, "plugins are globally disabled in settings.json")
	}
	id := strings.TrimSpace(pluginID)
	var fallback *discoveredPlugin
	for _, dp := range all {
		if dp.manifest.ID != id {
			continue
		}
		if dp.source == "workspace" && strings.TrimSpace(workspaceRoot) != "" {
			return dp, nil
		}
		if fallback == nil {
			fallback = dp
		}
	}
	if fallback == nil {
		return nil, status.Errorf(codes.NotFound, "plugin %q not found", id)
	}
	return fallback, nil
}

func (b *Broker) requireExecutable(dp *discoveredPlugin) error {
	if dp == nil {
		return status.Error(codes.NotFound, "plugin not found")
	}
	if dp.loadErr != "" {
		return status.Errorf(codes.FailedPrecondition, "plugin %q failed validation: %s", dp.manifest.ID, dp.loadErr)
	}
	if !dp.trust.Trusted {
		return status.Errorf(codes.PermissionDenied, "plugin %q is untrusted: %s", dp.manifest.ID, dp.trust.Reason)
	}
	if !dp.trust.Enabled {
		return status.Errorf(codes.FailedPrecondition, "plugin %q is disabled: %s", dp.manifest.ID, dp.trust.Reason)
	}
	if tripped, cause := b.grpcSup.IsTripped(dp.workspaceRoot, dp.manifest.ID); tripped {
		return status.Errorf(codes.FailedPrecondition, "plugin %q disabled by circuit breaker: %s", dp.manifest.ID, cause)
	}
	return nil
}

func (dp *discoveredPlugin) sessionAuth() *PluginSessionAuth {
	return &PluginSessionAuth{
		PluginID:           dp.manifest.ID,
		WorkspaceRoot:      dp.workspaceRoot,
		DataDir:            dp.dataDir,
		Manifest:           dp.manifest,
		GrantedPermissions: append([]string(nil), dp.trust.GrantedPermissions...),
		Scope: InvocationScope{
			GrantRevision: dp.trust.GrantRevision,
		},
	}
}

func (dp *discoveredPlugin) sessionAuthWithScope(scope InvocationScope) *PluginSessionAuth {
	auth := dp.sessionAuth()
	return auth.WithInvocationScope(scope)
}

func (b *Broker) toPluginInfo(dp *discoveredPlugin, pluginsEnabled bool) *corev1.PluginInfo {
	m := dp.manifest
	state := corev1.PluginLifecycleState_PLUGIN_LIFECYCLE_STATE_READY
	lastErr := dp.loadErr

	tripped, tripCause := b.grpcSup.IsTripped(dp.workspaceRoot, m.ID)
	switch {
	case dp.loadErr != "":
		state = corev1.PluginLifecycleState_PLUGIN_LIFECYCLE_STATE_ERROR
	case !dp.trust.Trusted:
		state = corev1.PluginLifecycleState_PLUGIN_LIFECYCLE_STATE_UNTRUSTED
		if lastErr == "" {
			lastErr = dp.trust.Reason
		}
	case !pluginsEnabled || !dp.trust.Enabled || tripped:
		state = corev1.PluginLifecycleState_PLUGIN_LIFECYCLE_STATE_DISABLED
		if tripped {
			lastErr = tripCause
		} else if lastErr == "" {
			lastErr = dp.trust.Reason
		}
	}

	var srcKind corev1.PluginSourceKind
	switch dp.source {
	case "global":
		srcKind = corev1.PluginSourceKind_PLUGIN_SOURCE_KIND_GLOBAL
	case "workspace":
		srcKind = corev1.PluginSourceKind_PLUGIN_SOURCE_KIND_WORKSPACE
	case "builtin":
		srcKind = corev1.PluginSourceKind_PLUGIN_SOURCE_KIND_BUILTIN
	}

	var rtKind corev1.PluginRuntimeKind
	switch m.Runtime.Kind {
	case "grpc":
		rtKind = corev1.PluginRuntimeKind_PLUGIN_RUNTIME_KIND_GRPC
	case "wasm":
		rtKind = corev1.PluginRuntimeKind_PLUGIN_RUNTIME_KIND_WASM
	case "mcp":
		rtKind = corev1.PluginRuntimeKind_PLUGIN_RUNTIME_KIND_MCP
	case "assets":
		rtKind = corev1.PluginRuntimeKind_PLUGIN_RUNTIME_KIND_ASSETS
	case "builtin":
		rtKind = corev1.PluginRuntimeKind_PLUGIN_RUNTIME_KIND_BUILTIN
	}

	info := &corev1.PluginInfo{
		PluginId:                    m.ID,
		DisplayName:                 m.DisplayName,
		Version:                     m.Version,
		Description:                 m.Description,
		Source:                      srcKind,
		WorkspaceRoot:               dp.workspaceRoot,
		RuntimeKind:                 rtKind,
		State:                       state,
		Trusted:                     dp.trust.Trusted,
		Enabled:                     pluginsEnabled && dp.trust.Enabled && !tripped,
		ManifestHash:                dp.manifestHash,
		LastError:                   lastErr,
		AbilitiesProvides:           append([]string(nil), m.Abilities.Provides...),
		AbilitiesUses:               append([]string(nil), m.Abilities.Uses...),
		Permissions:                 append([]string(nil), m.Permissions...),
		GrantedPermissions:          append([]string(nil), dp.trust.GrantedPermissions...),
		IconAssetPath:               m.Icon,
		GrantRevision:               dp.trust.GrantRevision,
		PendingSensitivePermissions: append([]string(nil), dp.trust.PendingSensitivePermissions...),
		RequiresPermissionReview:    dp.trust.RequiresPermissionReview,
		SupportsMention:             m.HasProvidedAbility(pluginsdk.AbilityContextMention),
		SupportsCommitMessage:       m.HasProvidedAbility(pluginsdk.AbilityGitCommitMessage),
	}
	if dp.source == "builtin" && dp.assetsFS != nil {
		info.ReadmeRelPath = findEmbeddedReadmeRelPath(dp.assetsFS)
	} else if dp.dir != "" && dp.source != "builtin" {
		var comps []importer.BundleComponent
		var readmeRel string
		if origin, oErr := importer.LoadImportOrigin(dp.dir); oErr == nil && origin != nil {
			info.Origin = origin.ToProtoOrigin()
			comps = origin.Components
			readmeRel = origin.ReadmeRelPath
		}
		if len(comps) == 0 {
			scannedComps, scannedReadme := importer.InspectBundleDir(dp.dir)
			comps = scannedComps
			if readmeRel == "" {
				readmeRel = scannedReadme
			}
		}
		for _, c := range comps {
			info.BundleComponents = append(info.BundleComponents, c.ToProto())
		}
		info.ReadmeRelPath = readmeRel
		if mOrigin, mErr := market.LoadMarketOrigin(dp.dir); mErr == nil && mOrigin != nil {
			info.MarketOrigin = mOrigin.ToProto()
		}
	}

	if m.RightSide != nil && m.HasProvidedAbility(pluginsdk.AbilityUIRightSide) {
		sheetEnabled, sheetPolicy, ratio := m.EffectiveSheetConfig()
		title := m.RightSide.Title
		if title == "" {
			title = m.DisplayName
		}
		uiMode := m.RightSide.UIMode
		if uiMode == "" {
			uiMode = "declarative"
		}
		info.RightSide = &corev1.PluginRightSideInfo{
			Register:          m.RightSide.Register,
			Title:             title,
			Icon:              m.RightSide.Icon,
			UiMode:            uiMode,
			Entry:             m.RightSide.Entry,
			SheetEnabled:      sheetEnabled,
			SheetPolicy:       sheetPolicy,
			DefaultWidthRatio: ratio,
			MobileFallback:    m.RightSide.MobileFallback,
			TuiFallback:       m.RightSide.TuiFallback,
		}
	}

	for _, t := range m.Tools {
		info.Tools = append(info.Tools, &corev1.PluginToolInfo{
			Name:             t.Name,
			QualifiedName:    QualifiedToolName(m.ID, t.Name),
			Description:      t.Description,
			RequiresApproval: t.RequiresApproval,
			InputSchemaJson:  string(t.InputSchema),
		})
	}
	for _, lr := range m.Links {
		info.Links = append(info.Links, &corev1.PluginLinkRuleInfo{
			Id:       lr.ID,
			Patterns: append([]string(nil), lr.Patterns...),
			Icon:     lr.Icon,
		})
	}
	return info
}
