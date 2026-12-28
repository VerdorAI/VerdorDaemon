package plugin

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/VerdorAI/VerdorDaemon/internal/plugin/importer"
	"github.com/VerdorAI/VerdorDaemon/internal/plugin/market"
	"github.com/VerdorAI/VerdorDaemon/internal/redact"
	"github.com/VerdorAI/VerdorDaemon/internal/rpcerr"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// 私有插件发现、信任评估与状态转换
// ==============================

type discoveredPlugin struct {
	manifest               *Manifest                          // 解析后的插件清单（校验失败时包含基础占位信息）
	manifestHash           string                             // 清单与入口文件联合计算的 SHA-256 哈希
	dir                    string                             // 插件根目录路径（含 manifest.json 与 ui/）
	assetsFS               fs.FS                              // 内置插件单二进制嵌入式资产文件系统（优先于 dir）
	entrypoint             string                             // 已解析且受限在 dir 内的入口二进制/WASM 绝对路径
	dataDir                string                             // 分配给该插件的数据持久化目录
	source                 string                             // 插件来源："global"、"workspace" 或 "builtin"
	workspaceRoot          string                             // 关联的工作区根路径（仅 workspace 插件非空）
	trust                  TrustEvaluation                    // 当前计算得到的信任、启用与授权权限评估结果
	loadErr                string                             // 清单加载或入口校验失败时的错误说明
	builtinServer          pluginv1.VerdorPluginServiceServer // 内置插件直接绑定的内存服务实现
	builtinEntry           *BuiltinPluginEntry                // 内置插件原始注册规格（用于启停钩子与默认启用策略）
	originEcosystem        string                             // 来源生态："verdor" | "agents" | "claude_code" | "codex" | "custom"
	readonlyExternal       bool                               // 标记为外部标准目录只读发现插件（绝不进入 NativeExternalPlugins）
	originKey              string                             // SQLite external_discovery_overrides 稳定主键
	discoveryApprovalState string                             // "active" | "needs_approval" | "discovered" | "disabled_by_user"
	shadowedEcosystems     []string                           // 被本插件按确定性优先级覆盖去重的低优先级生态列表
	sourceSHA256           string                             // 只读外部插件目录的确定性 SHA-256 指纹
	hasNativeHooks         bool                               // 标识检测到原生 hooks/（只读模式下完全跳过执行）
	externalRiskClass      string                             // 外部发现风险分级："safe" | "exec"
	externalKey            string                             // 外部导入/发现稳定键（如 "superpowers@ai-marketplace"），用于精确去重
	dedupSlug              string                             // 归一化插件短名，用于跨生态同名覆盖去重
	bundleComponents       []importer.BundleComponent         // 只读外部插件在有界扫描期提取的组件清单
	readmeRelPath          string                             // 只读外部插件的 README 相对路径
	assetRootRel           string                             // 只读外部静态包的资产根目录相对路径（默认 "."，标准插件使用 "ui"）
	allowedAssetFiles      map[string]struct{}                // 只读外部静态包的精确相对文件名白名单（防泄露目录内其他文件）
	synthesizedViews       map[string]*pluginv1.ViewDocument  // 只读发现期在内存中合成的声明式 SDUI 视图缓存（零写盘原目录）
}

func (b *Broker) pluginsSettings(ctx context.Context) (enabled bool, disabledIDs []string) {
	resolved := b.ResolveMarketplaceSettings(ctx)
	enabled = resolved.PluginsEnabled
	if b.cfg.ConfigManager == nil {
		return enabled, nil
	}
	settings, err := b.cfg.ConfigManager.Settings(ctx)
	if err != nil || settings == nil || settings.Plugins == nil {
		return enabled, nil
	}
	return enabled, settings.Plugins.DisabledPlugins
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

// discover 扫描内置、托管全局、工作区及受控只读外部标准目录插件，并完成确定性优先级去重与信任评估。
func (b *Broker) discover(ctx context.Context, workspaceRoot string) (bool, []*discoveredPlugin) {
	enabled, list, _ := b.discoverWithStats(ctx, workspaceRoot)
	return enabled, list
}

func (b *Broker) discoverWithStats(ctx context.Context, workspaceRoot string) (bool, []*discoveredPlugin, uint32) {
	resolved := b.ResolveMarketplaceSettings(ctx)
	pluginsEnabled, disabledIDs := b.pluginsSettings(ctx)
	wsRoot := strings.TrimSpace(workspaceRoot)
	if wsRoot != "" {
		wsRoot = filepath.Clean(wsRoot)
	}

	byKey := make(map[string]*discoveredPlugin)
	winnersBySlug := make(map[string]*discoveredPlugin)
	winnersByExtKey := make(map[string]*discoveredPlugin)
	registerWinner := func(dp *discoveredPlugin) {
		if dp == nil || dp.manifest == nil {
			return
		}
		if slug := strings.ToLower(strings.TrimSpace(dp.dedupSlug)); slug != "" {
			if _, exists := winnersBySlug[slug]; !exists {
				winnersBySlug[slug] = dp
			}
		}
		if idSlug := strings.ToLower(strings.TrimSpace(dp.manifest.ID)); idSlug != "" {
			if _, exists := winnersBySlug[idSlug]; !exists {
				winnersBySlug[idSlug] = dp
			}
		}
		if ek := strings.ToLower(strings.TrimSpace(dp.externalKey)); ek != "" {
			if _, exists := winnersByExtKey[ek]; !exists {
				winnersByExtKey[ek] = dp
			}
			if idx := strings.IndexByte(ek, '@'); idx > 0 {
				shortSlug := sanitizeExternalPluginSlug(ek[:idx])
				if _, exists := winnersBySlug[shortSlug]; !exists {
					winnersBySlug[shortSlug] = dp
				}
			}
		}
	}

	// 1. 官方内部内置插件（verdor-* 保留通道，最高优先级）。
	b.mu.RLock()
	builtinIDs := make([]string, 0, len(b.builtins))
	for id := range b.builtins {
		builtinIDs = append(builtinIDs, id)
	}
	sort.Strings(builtinIDs)
	for _, id := range builtinIDs {
		entry := b.builtins[id]
		hash := ComputeBuiltinManifestHash(entry.ManifestRaw, entry.Manifest.Version)
		trust := b.grants.EvaluateWithOptions(ctx, "builtin", "", entry.Manifest, hash, disabledIDs, entry.Manifest.BuiltinDefaultEnabled())
		dp := &discoveredPlugin{
			manifest:        entry.Manifest,
			manifestHash:    hash,
			dir:             entry.UIDir,
			assetsFS:        entry.AssetsFS,
			dataDir:         b.resolveDataDir(id),
			source:          "builtin",
			trust:           trust,
			builtinServer:   entry.Server,
			builtinEntry:    entry,
			originEcosystem: contracts.OriginEcosystemVerdor,
			dedupSlug:       strings.ToLower(strings.TrimSpace(id)),
		}
		byKey["builtin:"+id] = dp
		registerWinner(dp)
	}
	b.mu.RUnlock()

	// 2. 全局托管插件目录（~/.verdor/daemon/plugins/）。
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
			dp.originEcosystem = contracts.OriginEcosystemVerdor
			dp.dedupSlug = strings.ToLower(strings.TrimSpace(dp.manifest.ID))
			if origin, oErr := importer.LoadImportOrigin(pluginDir); oErr == nil && origin != nil {
				dp.externalKey = strings.TrimSpace(origin.ExternalKey)
			}
			key := "global:" + dp.manifest.ID
			if _, exists := byKey[key]; !exists {
				byKey[key] = dp
				registerWinner(dp)
			}
		}
	}

	// 3. 工作区局部插件（<workspace>/.verdor/plugins/<id>/，受 auto_discover_workspace 控制，恒 Default-Deny）。
	if wsRoot != "" && resolved.AutoDiscoverWorkspace {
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
				dp.originEcosystem = contracts.OriginEcosystemVerdor
				dp.dedupSlug = strings.ToLower(strings.TrimSpace(dp.manifest.ID))
				if origin, oErr := importer.LoadImportOrigin(pluginDir); oErr == nil && origin != nil {
					dp.externalKey = strings.TrimSpace(origin.ExternalKey)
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
						Severity:      "warning",
						ErrorReason:   string(contracts.ReasonPluginManifestHashMismatch),
						ErrorMetadata: redact.SanitizeErrorMetadata(map[string]string{
							"plugin_id":   dp.manifest.ID,
							"plugin_name": pluginDisplayName(dp, dp.manifest.ID),
						}),
					})
				}
				byKey["workspace:"+dp.manifest.ID] = dp
				registerWinner(dp)
			}
		}
	}

	// 4. 只读外部标准目录插件（确定性优先级：.agents > .claude > .codex > customDirs）。
	var suppressedDuplicates uint32
	extCandidates := b.scanRawExternalPlugins(ctx, resolved)
	if len(extCandidates) > 0 {
		overrides := b.loadExternalOverridesMap(ctx, wsRoot)
		for _, extDP := range extCandidates {
			if extDP == nil || extDP.manifest == nil {
				continue
			}
			var winner *discoveredPlugin
			if ek := strings.ToLower(strings.TrimSpace(extDP.externalKey)); ek != "" {
				winner = winnersByExtKey[ek]
			}
			if winner == nil {
				winner = winnersBySlug[strings.ToLower(strings.TrimSpace(extDP.dedupSlug))]
			}
			if winner != nil {
				winner.shadowedEcosystems = appendUniqueEcosystem(winner.shadowedEcosystems, extDP.originEcosystem)
				suppressedDuplicates++
				continue
			}

			approvalState, trust := evaluateExternalDiscoveryState(
				resolved,
				extDP.externalRiskClass,
				extDP.sourceSHA256,
				overrides[extDP.originKey],
			)
			extDP.discoveryApprovalState = approvalState
			extDP.trust = trust
			byKey["external:"+extDP.originKey] = extDP
			registerWinner(extDP)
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
		if out[i].source != out[j].source {
			return out[i].source < out[j].source
		}
		return out[i].originKey < out[j].originKey
	})
	return pluginsEnabled, out, suppressedDuplicates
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
		absEntry, err = resolveEntrypointForOS(runtime.GOOS, m.Runtime.Kind, pluginDir, m.Runtime.Entrypoint)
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

func pluginDisplayName(dp *discoveredPlugin, fallbackID string) string {
	if dp != nil && dp.manifest != nil {
		if name := strings.TrimSpace(dp.manifest.DisplayName); name != "" {
			return name
		}
		if id := strings.TrimSpace(dp.manifest.ID); id != "" {
			return id
		}
	}
	return strings.TrimSpace(fallbackID)
}

func classifyPluginResponseFailure(dp *discoveredPlugin, fallbackID, errMsg string) (string, map[string]string) {
	trimmed := strings.TrimSpace(errMsg)
	if trimmed == "" {
		return "", nil
	}
	lower := strings.ToLower(trimmed)
	pluginID := strings.TrimSpace(fallbackID)
	if dp != nil && dp.manifest != nil && strings.TrimSpace(dp.manifest.ID) != "" {
		pluginID = strings.TrimSpace(dp.manifest.ID)
	}
	meta := redact.SanitizeErrorMetadata(map[string]string{
		"plugin_name": pluginDisplayName(dp, pluginID),
		"plugin_id":   pluginID,
		"detail":      trimmed,
	})
	switch {
	case strings.Contains(trimmed, "访问令牌") ||
		strings.Contains(trimmed, "无权访问") ||
		strings.Contains(trimmed, "身份验证失败") ||
		strings.Contains(lower, "plugin_secret_required") ||
		strings.Contains(lower, "unauthorized") ||
		strings.Contains(lower, "http 401") ||
		strings.Contains(lower, "status 401") ||
		strings.Contains(lower, "access token") ||
		strings.Contains(lower, "secret required") ||
		strings.Contains(lower, "token required"):
		return string(contracts.ReasonPluginSecretRequired), meta
	case strings.Contains(lower, "plugin_permission_denied") ||
		strings.Contains(lower, "lacks permission") ||
		strings.Contains(lower, "permission denied") ||
		strings.Contains(trimmed, "缺少所需权限"):
		return string(contracts.ReasonPluginPermissionDenied), meta
	case strings.Contains(lower, "rate limit") ||
		strings.Contains(lower, "secondary rate limit") ||
		strings.Contains(lower, "too many requests") ||
		strings.Contains(lower, "429") ||
		strings.Contains(trimmed, "请求过于频繁") ||
		strings.Contains(trimmed, "频率"):
		return string(contracts.ReasonPluginRateLimited), meta
	case strings.Contains(lower, "not found") ||
		strings.Contains(lower, "404") ||
		strings.Contains(trimmed, "未关联") ||
		strings.Contains(trimmed, "找不到") ||
		strings.Contains(trimmed, "不存在"):
		return string(contracts.ReasonNotFound), meta
	default:
		return string(contracts.ReasonPluginDataQueryFailed), meta
	}
}

func (b *Broker) findPlugin(ctx context.Context, workspaceRoot, pluginID string) (*discoveredPlugin, error) {
	pluginsEnabled, all := b.discover(ctx, workspaceRoot)
	id := strings.TrimSpace(pluginID)
	if !pluginsEnabled {
		return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonPluginDisabled,
			"plugins are globally disabled in settings.json",
			map[string]string{"plugin_name": id, "plugin_id": id},
		))
	}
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
		return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
			contracts.ErrNotFound,
			contracts.ReasonPluginNotFound,
			fmt.Sprintf("plugin %q not found", id),
			map[string]string{"plugin_name": id, "plugin_id": id},
		))
	}
	return fallback, nil
}

func (b *Broker) requireExecutable(dp *discoveredPlugin) error {
	return b.requireExecutableCtx(context.Background(), dp)
}

func (b *Broker) requireExecutableCtx(ctx context.Context, dp *discoveredPlugin) error {
	if dp == nil {
		return rpcerr.ToStatus(ctx, contracts.NewCodedError(
			contracts.ErrNotFound,
			contracts.ReasonPluginNotFound,
			"plugin not found",
			nil,
		))
	}
	meta := map[string]string{
		"plugin_name": pluginDisplayName(dp, dp.manifest.ID),
		"plugin_id":   dp.manifest.ID,
	}
	if dp.loadErr != "" {
		return rpcerr.ToStatus(ctx, contracts.NewCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonPluginDisabled,
			fmt.Sprintf("plugin %q failed validation: %s", dp.manifest.ID, dp.loadErr),
			meta,
		))
	}
	if !dp.trust.Trusted {
		return rpcerr.ToStatus(ctx, contracts.NewCodedError(
			contracts.ErrPermissionDenied,
			contracts.ReasonPluginUntrusted,
			fmt.Sprintf("plugin %q is untrusted: %s", dp.manifest.ID, dp.trust.Reason),
			meta,
		))
	}
	if !dp.trust.Enabled {
		return rpcerr.ToStatus(ctx, contracts.NewCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonPluginDisabled,
			fmt.Sprintf("plugin %q is disabled: %s", dp.manifest.ID, dp.trust.Reason),
			meta,
		))
	}
	if tripped, cause := b.grpcSup.IsTripped(dp.workspaceRoot, dp.manifest.ID); tripped {
		return rpcerr.ToStatus(ctx, contracts.NewCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonPluginDisabled,
			fmt.Sprintf("plugin %q disabled by circuit breaker: %s", dp.manifest.ID, cause),
			meta,
		))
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

func (b *Broker) toPluginInfo(ctx context.Context, dp *discoveredPlugin, pluginsEnabled bool) *corev1.PluginInfo {
	m := dp.manifest
	locale := i18n.LocaleFromContext(ctx)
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

	originEco := strings.TrimSpace(dp.originEcosystem)
	if originEco == "" {
		originEco = contracts.OriginEcosystemVerdor
	}
	info := &corev1.PluginInfo{
		PluginId:                    m.ID,
		DisplayName:                 m.LocalizedDisplayName(locale),
		Version:                     m.Version,
		Description:                 m.LocalizedDescription(locale),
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
		SupportsBoardTracking:       m.HasProvidedAbility(pluginsdk.AbilityBoardStatus),
		OriginEcosystem:             originEco,
		ReadonlyExternal:            dp.readonlyExternal,
		OriginKey:                   dp.originKey,
		DiscoveryApprovalState:      dp.discoveryApprovalState,
		SourceSha256:                dp.sourceSHA256,
		HasNativeHooks:              dp.hasNativeHooks,
	}
	if dp.source == "builtin" {
		info.ReleaseStage = m.BuiltinStage()
		info.DefaultEnabled = m.BuiltinDefaultEnabled()
		switch dp.trust.EnabledMode {
		case contracts.PluginEnabledModeDefault:
			info.EnabledMode = corev1.PluginEnabledMode_PLUGIN_ENABLED_MODE_DEFAULT
		case contracts.PluginEnabledModeExplicit:
			info.EnabledMode = corev1.PluginEnabledMode_PLUGIN_ENABLED_MODE_EXPLICIT
		}
	}
	if len(dp.shadowedEcosystems) > 0 {
		info.ShadowedEcosystems = append([]string(nil), dp.shadowedEcosystems...)
	}
	if dp.readonlyExternal {
		for _, c := range dp.bundleComponents {
			info.BundleComponents = append(info.BundleComponents, c.ToProto())
		}
		info.ReadmeRelPath = dp.readmeRelPath
	} else if dp.source == "builtin" && dp.assetsFS != nil {
		info.ReadmeRelPath = findEmbeddedReadmeRelPath(dp.assetsFS)
		for _, c := range extractEmbeddedSkillComponents(dp.assetsFS, dp.manifest.EffectiveSkillDirs()) {
			info.BundleComponents = append(info.BundleComponents, c.ToProto())
		}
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

	if rs := pluginRightSideToCore(m, locale); rs != nil {
		info.RightSide = rs
	}
	if wins := pluginWindowsToCore(m, locale); len(wins) > 0 {
		info.Windows = wins
	}

	for _, t := range m.Tools {
		info.Tools = append(info.Tools, &corev1.PluginToolInfo{
			Name:             t.Name,
			QualifiedName:    QualifiedToolName(m.ID, t.Name),
			Description:      m.LocalizedToolDescription(locale, t.Name, t.Description),
			RequiresApproval: t.RequiresApproval,
			InputSchemaJson:  string(t.InputSchema),
		})
	}
	info.Links = pluginLinkRulesToCore(m.Links)
	return info
}
