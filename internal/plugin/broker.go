package plugin

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	pluginv1 "github.com/zephyr-agentic/ZephyrDaemon/gen/verdor/plugin/v1"
	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/preview"
	"github.com/zephyr-agentic/ZephyrDaemon/pkg/pluginsdk"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	toolCallTimeout      = 30 * time.Second
	actionInvokeTimeout  = 30 * time.Second
	viewFetchTimeout     = 10 * time.Second
	tuiRenderTimeout     = 5 * time.Second
	linkCardTimeout      = 3 * time.Second
	boardStatusTimeout   = 5 * time.Second
)

var (
	_ preview.PluginLinkCardResolver = (*Broker)(nil)
	_ contracts.PluginToolRuntime    = (*Broker)(nil)
)

// BuiltinPluginEntry registers an official internal verdor-* plugin directly in-process.
// External directories are strictly forbidden from using reserved prefixes.
type BuiltinPluginEntry struct {
	Manifest *Manifest
	Server   pluginv1.VerdorPluginServiceServer
	UIDir    string
}

// BrokerConfig configures the central PluginBroker.
type BrokerConfig struct {
	ConfigManager    contracts.ConfigManager
	Store            contracts.Store
	Notices          NoticePublisher
	PromptSink       SessionPromptSink
	GlobalPluginDirs []string
	PluginDataDir    string
	SocketDir        string
	HostVersion      string
	McpInvoker       McpToolInvoker
	GrpcConfig       GrpcSupervisorConfig
	CallbackOptions  []HostCallbackOption
}

type discoveredPlugin struct {
	manifest      *Manifest
	manifestHash  string
	dir           string
	entrypoint    string
	dataDir       string
	source        string // "global" | "workspace" | "builtin"
	workspaceRoot string
	trust         TrustEvaluation
	loadErr       string
	builtinServer pluginv1.VerdorPluginServiceServer
}

// Broker is VerdorDaemon's central plugin registry, trust guard, and multi-runtime dispatcher.
type Broker struct {
	cfg      BrokerConfig
	grants   *GrantManager
	callback *HostCallbackHub
	grpcSup  *GrpcSupervisor
	wasmRT   *WasmRuntime
	mcpAdapt *McpAdapter

	mu       sync.RWMutex
	builtins map[string]*BuiltinPluginEntry
}

// NewBroker constructs a PluginBroker ready to discover and dispatch plugins.
func NewBroker(cfg BrokerConfig) *Broker {
	grants := NewGrantManager(cfg.Store)
	callback := NewHostCallbackHub(cfg.Notices, cfg.PromptSink, cfg.CallbackOptions...)

	grpcCfg := cfg.GrpcConfig
	if grpcCfg.HostVersion == "" {
		grpcCfg.HostVersion = cfg.HostVersion
	}
	if grpcCfg.SocketDir == "" {
		grpcCfg.SocketDir = cfg.SocketDir
	}
	if grpcCfg.SocketDir == "" && cfg.ConfigManager != nil {
		grpcCfg.SocketDir = cfg.ConfigManager.Paths().StateDir
	}

	b := &Broker{
		cfg:      cfg,
		grants:   grants,
		callback: callback,
		wasmRT:   NewWasmRuntime(callback),
		mcpAdapt: NewMcpAdapter(cfg.ConfigManager, cfg.McpInvoker),
		builtins: make(map[string]*BuiltinPluginEntry),
	}

	origTrip := grpcCfg.OnCircuitTrip
	grpcCfg.OnCircuitTrip = func(pluginID, workspaceRoot, reason string) {
		if cfg.Notices != nil {
			cfg.Notices.PublishPluginStateChanged(&corev1.PluginStateChangedNotice{
				PluginId:      pluginID,
				WorkspaceRoot: workspaceRoot,
				State:         corev1.PluginLifecycleState_PLUGIN_LIFECYCLE_STATE_DISABLED,
				Trusted:       true,
				Enabled:       false,
				Reason:        reason,
			})
		}
		if origTrip != nil {
			origTrip(pluginID, workspaceRoot, reason)
		}
	}
	b.grpcSup = NewGrpcSupervisor(callback, grpcCfg)
	return b
}

// CallbackHub exposes the HostCallbackHub for tests and wiring.
func (b *Broker) CallbackHub() *HostCallbackHub {
	return b.callback
}

// GrpcSupervisor exposes the underlying GrpcSupervisor for diagnostics/tests.
func (b *Broker) GrpcSupervisor() *GrpcSupervisor {
	return b.grpcSup
}

// RegisterBuiltin registers an official internal plugin (allowing verdor-* prefix).
func (b *Broker) RegisterBuiltin(entry BuiltinPluginEntry) error {
	if entry.Manifest == nil || entry.Server == nil {
		return errors.New("builtin plugin requires manifest and server")
	}
	if err := ValidateManifest(entry.Manifest, true); err != nil {
		return err
	}
	b.mu.Lock()
	b.builtins[entry.Manifest.ID] = &entry
	b.mu.Unlock()
	return nil
}

// Close shuts down all running plugin subprocesses, WASM caches, and the callback hub.
func (b *Broker) Close() error {
	var errs []error
	if b.grpcSup != nil {
		if err := b.grpcSup.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if b.wasmRT != nil {
		if err := b.wasmRT.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if b.callback != nil {
		if err := b.callback.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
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
	p := b.cfg.ConfigManager.Paths()
	var dirs []string
	for _, candidate := range []string{p.VerdorPluginsDir, p.PluginsDir} {
		if strings.TrimSpace(candidate) != "" && !slices.Contains(dirs, candidate) {
			dirs = append(dirs, candidate)
		}
	}
	return dirs
}

func (b *Broker) resolveDataDir(pluginID string) string {
	base := strings.TrimSpace(b.cfg.PluginDataDir)
	if base == "" && b.cfg.ConfigManager != nil {
		p := b.cfg.ConfigManager.Paths()
		if p.VerdorPluginDataDir != "" {
			base = p.VerdorPluginDataDir
		} else {
			base = p.PluginDataDir
		}
	}
	if base == "" {
		base = filepath.Join(os.TempDir(), "verdor-plugin-data")
	}
	return filepath.Join(base, pluginID)
}

// discover scans built-in, global, and workspace plugins and evaluates trust for each.
func (b *Broker) discover(ctx context.Context, workspaceRoot string) (bool, []*discoveredPlugin) {
	pluginsEnabled, disabledIDs := b.pluginsSettings(ctx)
	wsRoot := strings.TrimSpace(workspaceRoot)
	if wsRoot != "" {
		wsRoot = filepath.Clean(wsRoot)
	}

	byKey := make(map[string]*discoveredPlugin)

	// 1. Official internal built-in plugins (verdor-* reserved channel).
	b.mu.RLock()
	for id, entry := range b.builtins {
		hash := "builtin:" + entry.Manifest.Version
		trust := b.grants.Evaluate(ctx, "builtin", "", entry.Manifest, hash, disabledIDs)
		byKey["builtin:"+id] = &discoveredPlugin{
			manifest:      entry.Manifest,
			manifestHash:  hash,
			dir:           entry.UIDir,
			dataDir:       b.resolveDataDir(id),
			source:        "builtin",
			trust:         trust,
			builtinServer: entry.Server,
		}
	}
	b.mu.RUnlock()

	// 2. Global plugins (~/.verdor/daemon/plugins/ & ~/.zephyr/daemon/plugins/).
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

	// 3. Workspace-local plugins (<workspace>/.verdor/plugins/<id>/).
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
		// Surface malformed manifests or reserved-prefix violations as error entries
		// using directory basename if valid, otherwise skip safely.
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
		GrantedPermissions: dp.trust.GrantedPermissions,
	}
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
	}

	info := &corev1.PluginInfo{
		PluginId:           m.ID,
		DisplayName:        m.DisplayName,
		Version:            m.Version,
		Description:        m.Description,
		Source:             srcKind,
		WorkspaceRoot:      dp.workspaceRoot,
		RuntimeKind:        rtKind,
		State:              state,
		Trusted:            dp.trust.Trusted,
		Enabled:            pluginsEnabled && dp.trust.Enabled && !tripped,
		ManifestHash:       dp.manifestHash,
		LastError:          lastErr,
		AbilitiesProvides:  append([]string(nil), m.Abilities.Provides...),
		AbilitiesUses:      append([]string(nil), m.Abilities.Uses...),
		Permissions:        append([]string(nil), m.Permissions...),
		GrantedPermissions: append([]string(nil), dp.trust.GrantedPermissions...),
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

// --- PluginService RPC implementations ---

// ListPlugins discovers plugins and returns their metadata and trust states.
func (b *Broker) ListPlugins(ctx context.Context, req *corev1.ListPluginsRequest) (*corev1.ListPluginsResponse, error) {
	wsRoot := ""
	includeDisabled := true
	if req != nil {
		wsRoot = req.GetWorkspaceRoot()
		includeDisabled = req.GetIncludeDisabled()
	}
	pluginsEnabled, all := b.discover(ctx, wsRoot)
	resp := &corev1.ListPluginsResponse{
		PluginsEnabled: pluginsEnabled,
	}
	for _, dp := range all {
		info := b.toPluginInfo(dp, pluginsEnabled)
		if !includeDisabled && !info.GetEnabled() && info.GetState() != corev1.PluginLifecycleState_PLUGIN_LIFECYCLE_STATE_UNTRUSTED {
			continue
		}
		resp.Plugins = append(resp.Plugins, info)
	}
	return resp, nil
}

// SetPluginTrust persists a hash-pinned trust/enablement decision and emits PluginStateChangedNotice.
func (b *Broker) SetPluginTrust(ctx context.Context, req *corev1.SetPluginTrustRequest) (*corev1.SetPluginTrustResponse, error) {
	if req == nil || strings.TrimSpace(req.GetPluginId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "plugin_id is required")
	}

	pluginsEnabled, all := b.discover(ctx, req.GetWorkspaceRoot())
	var target *discoveredPlugin
	for _, dp := range all {
		if dp.manifest.ID != strings.TrimSpace(req.GetPluginId()) {
			continue
		}
		if req.GetWorkspaceRoot() != "" && dp.source == "workspace" {
			target = dp
			break
		}
		if target == nil {
			target = dp
		}
	}
	if target == nil {
		return nil, status.Errorf(codes.NotFound, "plugin %q not found", req.GetPluginId())
	}
	if target.loadErr != "" {
		return nil, status.Errorf(codes.FailedPrecondition, "cannot trust invalid plugin %q: %s", target.manifest.ID, target.loadErr)
	}
	if req.GetTrusted() && req.GetManifestHash() != "" && req.GetManifestHash() != target.manifestHash {
		return nil, status.Errorf(codes.FailedPrecondition, "manifest_hash mismatch (client=%s current=%s); refresh and review changes", req.GetManifestHash(), target.manifestHash)
	}

	grantScope := ""
	if target.source == "workspace" {
		grantScope = target.workspaceRoot
	}
	grantedPerms := req.GetGrantedPermissions()
	if req.GetTrusted() && len(grantedPerms) == 0 {
		grantedPerms = append([]string(nil), target.manifest.Permissions...)
	}
	grantedPerms = filterDeclaredPermissions(target.manifest.Permissions, grantedPerms)

	now := time.Now().UnixMilli()
	rec := &contracts.PluginGrantRecord{
		WorkspaceRoot:      grantScope,
		PluginID:           target.manifest.ID,
		ManifestHash:       target.manifestHash,
		GrantedPermissions: grantedPerms,
		Trusted:            req.GetTrusted(),
		Enabled:            req.GetTrusted() && req.GetEnabled(),
		UpdatedUnixMs:      now,
	}
	if rec.Trusted {
		rec.TrustedUnixMs = now
	}
	if err := b.grants.Upsert(ctx, rec); err != nil {
		return nil, status.Errorf(codes.Internal, "save plugin trust: %v", err)
	}

	if !rec.Trusted || !rec.Enabled {
		b.grpcSup.StopPlugin(target.workspaceRoot, target.manifest.ID)
	} else {
		b.grpcSup.ResetCircuit(target.workspaceRoot, target.manifest.ID)
	}

	// Re-evaluate fresh state.
	target.trust = TrustEvaluation{
		Trusted:            rec.Trusted,
		Enabled:            rec.Enabled,
		GrantedPermissions: rec.GrantedPermissions,
	}
	info := b.toPluginInfo(target, pluginsEnabled)

	if b.cfg.Notices != nil {
		b.cfg.Notices.PublishPluginStateChanged(&corev1.PluginStateChangedNotice{
			PluginId:      info.GetPluginId(),
			WorkspaceRoot: info.GetWorkspaceRoot(),
			State:         info.GetState(),
			Trusted:       info.GetTrusted(),
			Enabled:       info.GetEnabled(),
			ManifestHash:  info.GetManifestHash(),
		})
	}
	return &corev1.SetPluginTrustResponse{Plugin: info}, nil
}

// ReadPluginAsset serves a static ui/ file for a trusted, enabled plugin providing ui.iframe@v1.
func (b *Broker) ReadPluginAsset(ctx context.Context, req *corev1.ReadPluginAssetRequest) (*corev1.ReadPluginAssetResponse, error) {
	if req == nil || strings.TrimSpace(req.GetPluginId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "plugin_id is required")
	}
	dp, err := b.findPlugin(ctx, req.GetWorkspaceRoot(), req.GetPluginId())
	if err != nil {
		return nil, err
	}
	if err := b.requireExecutable(dp); err != nil {
		return nil, err
	}
	if !dp.manifest.HasProvidedAbility(pluginsdk.AbilityUIIframe) {
		return nil, status.Errorf(codes.PermissionDenied, "plugin %q does not declare ui.iframe@v1", dp.manifest.ID)
	}
	resp, err := ReadSandboxedAsset(dp.dir, dp.manifestHash, req.GetAssetPath(), req.GetIfNoneMatch())
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, status.Errorf(codes.NotFound, "%v", err)
		}
		return nil, status.Errorf(codes.InvalidArgument, "%v", err)
	}
	return resp, nil
}

// GetPluginView fetches an SDUI ViewDocument with (known_layout_hash, known_data_rev) negotiation.
func (b *Broker) GetPluginView(ctx context.Context, req *corev1.GetPluginViewRequest) (*corev1.GetPluginViewResponse, error) {
	if req == nil || strings.TrimSpace(req.GetPluginId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "plugin_id is required")
	}
	dp, err := b.findPlugin(ctx, req.GetWorkspaceRoot(), req.GetPluginId())
	if err != nil {
		return nil, err
	}
	if err := b.requireExecutable(dp); err != nil {
		return nil, err
	}
	if !dp.manifest.HasProvidedAbility(pluginsdk.AbilityUISDUI) {
		return nil, status.Errorf(codes.Unimplemented, "plugin %q does not provide ui.sdui@v1", dp.manifest.ID)
	}

	slot := strings.TrimSpace(req.GetSlot())
	if slot == "" {
		slot = "compact"
	}
	pageSize := req.GetPageSize()
	if pageSize == 0 {
		pageSize = 30
	}
	if pageSize > 50 {
		pageSize = 50
	}

	pReq := &pluginv1.GetViewRequest{
		ViewId:          req.GetViewId(),
		KnownLayoutHash: req.GetKnownLayoutHash(),
		KnownDataRev:    req.GetKnownDataRev(),
		Slot:            slot,
		WorkspaceRoot:   req.GetWorkspaceRoot(),
		SessionId:       req.GetSessionId(),
		Cursor:          req.GetCursor(),
		PageSize:        pageSize,
	}

	callCtx, cancel := context.WithTimeout(ctx, viewFetchTimeout)
	defer cancel()

	pResp, err := b.dispatchGetView(callCtx, dp, pReq)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "plugin %q GetView failed: %v", dp.manifest.ID, err)
	}

	// Ensure deterministic layout_hash / NOT_MODIFIED fallback even if plugin didn't populate hash.
	if !pResp.GetNotModified() && pResp.GetDocument() != nil {
		if pResp.Document.LayoutHash == "" {
			pResp.Document.LayoutHash = pluginsdk.ComputeLayoutHash(pResp.Document)
		}
		if req.GetKnownLayoutHash() != "" && req.GetKnownLayoutHash() == pResp.Document.LayoutHash {
			if req.GetKnownDataRev() > 0 && req.GetKnownDataRev() == pResp.Document.DataRev {
				return &corev1.GetPluginViewResponse{NotModified: true}, nil
			}
			pResp.LayoutUnchanged = true
			pResp.Document.Root = nil
		}
	}

	return &corev1.GetPluginViewResponse{
		NotModified:     pResp.GetNotModified(),
		LayoutUnchanged: pResp.GetLayoutUnchanged(),
		Document:        pluginViewDocToCore(pResp.GetDocument()),
		Patches:         pluginViewPatchesToCore(pResp.GetPatches()),
	}, nil
}

// InvokePluginAction executes an explicit UI action or cursor pagination request with <= 30s timeout.
func (b *Broker) InvokePluginAction(ctx context.Context, req *corev1.InvokePluginActionRequest) (*corev1.InvokePluginActionResponse, error) {
	if req == nil || strings.TrimSpace(req.GetPluginId()) == "" || strings.TrimSpace(req.GetActionId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "plugin_id and action_id are required")
	}
	dp, err := b.findPlugin(ctx, req.GetWorkspaceRoot(), req.GetPluginId())
	if err != nil {
		return nil, err
	}
	if err := b.requireExecutable(dp); err != nil {
		return nil, err
	}

	pReq := &pluginv1.InvokeActionRequest{
		ViewId:        req.GetViewId(),
		ActionId:      req.GetActionId(),
		PayloadJson:   req.GetPayloadJson(),
		StateJson:     req.GetStateJson(),
		SessionId:     req.GetSessionId(),
		WorkspaceRoot: req.GetWorkspaceRoot(),
		Cursor:        req.GetCursor(),
		PageSize:      req.GetPageSize(),
	}

	callCtx, cancel := context.WithTimeout(ctx, actionInvokeTimeout)
	defer cancel()

	pResp, err := b.dispatchInvokeAction(callCtx, dp, pReq)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "plugin %q InvokeAction failed: %v", dp.manifest.ID, err)
	}

	openSheet := pResp.GetOpenSheet()
	if openSheet {
		sheetEnabled, _, _ := dp.manifest.EffectiveSheetConfig()
		if !sheetEnabled {
			openSheet = false
		}
	}

	return &corev1.InvokePluginActionResponse{
		Ok:              pResp.GetOk(),
		ResultJson:      pResp.GetResultJson(),
		ErrorMessage:    pResp.GetErrorMessage(),
		Patches:         pluginViewPatchesToCore(pResp.GetPatches()),
		UpdatedDocument: pluginViewDocToCore(pResp.GetUpdatedDocument()),
		ComposeQuote:    pResp.GetComposeQuote(),
		OpenSheet:       openSheet,
		CloseSheet:      pResp.GetCloseSheet(),
		FocusItemId:     pResp.GetFocusItemId(),
	}, nil
}

// RenderPluginTui invokes a ui.tui_canvas@v1 plugin, sanitizing dangerous escape sequences
// and enforcing the <= 256 KiB single-frame ceiling.
func (b *Broker) RenderPluginTui(ctx context.Context, req *corev1.RenderPluginTuiRequest) (*corev1.RenderPluginTuiResponse, error) {
	if req == nil || strings.TrimSpace(req.GetPluginId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "plugin_id is required")
	}
	dp, err := b.findPlugin(ctx, req.GetWorkspaceRoot(), req.GetPluginId())
	if err != nil {
		return nil, err
	}
	if err := b.requireExecutable(dp); err != nil {
		return nil, err
	}
	if !dp.manifest.HasProvidedAbility(pluginsdk.AbilityUITuiCanvas) {
		return nil, status.Errorf(codes.Unimplemented, "plugin %q does not provide ui.tui_canvas@v1", dp.manifest.ID)
	}

	pReq := &pluginv1.RenderTuiRequest{
		ViewId:        req.GetViewId(),
		Cols:          req.GetCols(),
		Rows:          req.GetRows(),
		KeyEvent:      req.GetKeyEvent(),
		StateJson:     req.GetStateJson(),
		LastFrameRev:  req.GetLastFrameRev(),
		WorkspaceRoot: req.GetWorkspaceRoot(),
	}

	callCtx, cancel := context.WithTimeout(ctx, tuiRenderTimeout)
	defer cancel()

	pResp, err := b.dispatchRenderTui(callCtx, dp, pReq)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "plugin %q RenderTui failed: %v", dp.manifest.ID, err)
	}

	out := &corev1.RenderPluginTuiResponse{
		FrameRev:       pResp.GetFrameRev(),
		AnsiFrame:      SanitizeAnsiFrame(pResp.GetAnsiFrame()),
		CloseRequested: pResp.GetCloseRequested(),
		ComposeQuote:   pResp.GetComposeQuote(),
	}
	for _, dr := range pResp.GetDirtyRows() {
		if dr == nil {
			continue
		}
		out.DirtyRows = append(out.DirtyRows, &corev1.PluginTuiDirtyRow{
			Row:      dr.GetRow(),
			AnsiLine: SanitizeAnsiFrame(dr.GetAnsiLine()),
		})
	}
	return out, nil
}

// ListPluginBoardStatus aggregates compact semantic status rows from enabled board.status@v1 plugins.
func (b *Broker) ListPluginBoardStatus(ctx context.Context, req *corev1.ListPluginBoardStatusRequest) (*corev1.ListPluginBoardStatusResponse, error) {
	wsRoot := ""
	if req != nil {
		wsRoot = req.GetWorkspaceRoot()
	}
	pluginsEnabled, all := b.discover(ctx, wsRoot)
	resp := &corev1.ListPluginBoardStatusResponse{}
	if !pluginsEnabled {
		return resp, nil
	}

	for _, dp := range all {
		if b.requireExecutable(dp) != nil || !dp.manifest.HasProvidedAbility(pluginsdk.AbilityBoardStatus) {
			continue
		}
		callCtx, cancel := context.WithTimeout(ctx, boardStatusTimeout)
		bsResp, err := b.dispatchBoardStatus(callCtx, dp, &pluginv1.GetBoardStatusRequest{
			WorkspaceRoot: wsRoot,
		})
		cancel()
		if err != nil || bsResp == nil {
			continue
		}
		for _, item := range bsResp.GetItems() {
			if item == nil {
				continue
			}
			resp.Items = append(resp.Items, &corev1.PluginBoardStatusItem{
				PluginId: dp.manifest.ID,
				Id:       item.GetId(),
				Label:    item.GetLabel(),
				Value:    item.GetValue(),
				Tone:     normalizeSemanticTone(item.GetTone()),
				Detail:   item.GetDetail(),
				ActionId: item.GetActionId(),
			})
		}
	}
	return resp, nil
}

// --- preview.PluginLinkCardResolver implementation (link.card@v1) ---

// ResolveLinkCard checks enabled, trusted link.card@v1 plugins whose declared URL patterns match req.Url.
func (b *Broker) ResolveLinkCard(ctx context.Context, req *corev1.PreviewLinkRequest) (*corev1.PreviewLinkResponse, bool, error) {
	if req == nil || strings.TrimSpace(req.GetUrl()) == "" {
		return nil, false, nil
	}
	pluginsEnabled, all := b.discover(ctx, req.GetWorkspaceId())
	if !pluginsEnabled {
		return nil, false, nil
	}

	rawURL := strings.TrimSpace(req.GetUrl())
	for _, dp := range all {
		if b.requireExecutable(dp) != nil || !dp.manifest.HasProvidedAbility(pluginsdk.AbilityLinkCard) {
			continue
		}
		if !matchesAnyLinkRule(dp.manifest.Links, rawURL) {
			continue
		}

		callCtx, cancel := context.WithTimeout(ctx, linkCardTimeout)
		pResp, err := b.dispatchResolveLinkCard(callCtx, dp, &pluginv1.ResolveLinkCardRequest{
			Url:           rawURL,
			WorkspaceRoot: req.GetWorkspaceId(),
			Locale:        req.GetLocale(),
		})
		cancel()
		if err != nil {
			return &corev1.PreviewLinkResponse{
				Ok:            false,
				Source:        corev1.PreviewLinkSource_PREVIEW_LINK_SOURCE_PLUGIN,
				PluginId:      dp.manifest.ID,
				FailureReason: err.Error(),
			}, true, err
		}
		if pResp == nil || !pResp.GetMatched() {
			continue
		}
		return &corev1.PreviewLinkResponse{
			Ok:            pResp.GetOk(),
			Source:        corev1.PreviewLinkSource_PREVIEW_LINK_SOURCE_PLUGIN,
			PluginId:      dp.manifest.ID,
			Card:          pluginLinkCardToCore(pResp.GetCard()),
			FailureReason: pResp.GetFailureReason(),
		}, true, nil
	}
	return nil, false, nil
}

func matchesAnyLinkRule(rules []LinkRuleConfig, rawURL string) bool {
	for _, rule := range rules {
		for _, pattern := range rule.Patterns {
			if MatchURLPattern(pattern, rawURL) {
				return true
			}
		}
	}
	return false
}

// --- contracts.PluginToolRuntime implementation (ai.tools@v1) ---

// ListAITools returns all authorized plugin AI tools formatted as plugin__<id>__<tool>.
func (b *Broker) ListAITools(ctx context.Context, workspaceRoot string) ([]contracts.PluginToolSpec, error) {
	pluginsEnabled, all := b.discover(ctx, workspaceRoot)
	if !pluginsEnabled {
		return nil, nil
	}
	var out []contracts.PluginToolSpec
	for _, dp := range all {
		if b.requireExecutable(dp) != nil || !dp.manifest.HasProvidedAbility(pluginsdk.AbilityAITools) {
			continue
		}
		for _, t := range dp.manifest.Tools {
			out = append(out, contracts.PluginToolSpec{
				PluginID:         dp.manifest.ID,
				ToolName:         t.Name,
				QualifiedName:    QualifiedToolName(dp.manifest.ID, t.Name),
				Description:      t.Description,
				RequiresApproval: t.RequiresApproval,
				InputSchemaJSON:  string(t.InputSchema),
			})
		}
	}
	return out, nil
}

// ExecuteAITool routes a plugin__<id>__<tool> invocation to its runtime with a 30s timeout.
func (b *Broker) ExecuteAITool(ctx context.Context, workspaceRoot, sessionID, qualifiedName, inputJSON string) (string, error) {
	pluginID, toolName, ok := ParseQualifiedToolName(qualifiedName)
	if !ok {
		return "", fmt.Errorf("invalid qualified plugin tool name %q", qualifiedName)
	}
	dp, err := b.findPlugin(ctx, workspaceRoot, pluginID)
	if err != nil {
		return "", err
	}
	if err := b.requireExecutable(dp); err != nil {
		return "", err
	}
	if !dp.manifest.HasProvidedAbility(pluginsdk.AbilityAITools) {
		return "", fmt.Errorf("plugin %q does not provide ai.tools@v1", pluginID)
	}

	callCtx, cancel := context.WithTimeout(ctx, toolCallTimeout)
	defer cancel()

	pResp, err := b.dispatchCallTool(callCtx, dp, &pluginv1.CallToolRequest{
		ToolName:      toolName,
		InputJson:     inputJSON,
		SessionId:     sessionID,
		WorkspaceRoot: workspaceRoot,
	})
	if err != nil {
		return "", err
	}
	if !pResp.GetOk() {
		msg := pResp.GetErrorMessage()
		if msg == "" {
			msg = "plugin tool execution failed"
		}
		return "", errors.New(msg)
	}
	if pResp.GetOutputJson() != "" {
		return pResp.GetOutputJson(), nil
	}
	return pResp.GetOutputText(), nil
}

// --- Runtime Dispatch Helpers (builtin / grpc / wasm / mcp) ---

func (b *Broker) dispatchCallTool(ctx context.Context, dp *discoveredPlugin, req *pluginv1.CallToolRequest) (*pluginv1.CallToolResponse, error) {
	if dp.builtinServer != nil {
		return dp.builtinServer.CallTool(ctx, req)
	}
	switch dp.manifest.Runtime.Kind {
	case "grpc":
		client, _, err := b.grpcSup.EnsureClient(ctx, dp.sessionAuth(), dp.entrypoint)
		if err != nil {
			return nil, err
		}
		return client.CallTool(ctx, req)
	case "wasm":
		var resp pluginv1.CallToolResponse
		if err := b.wasmRT.Invoke(ctx, dp.sessionAuth(), dp.entrypoint, wasmFnCallTool, req, &resp); err != nil {
			return nil, err
		}
		return &resp, nil
	case "mcp":
		return b.mcpAdapt.CallTool(ctx, dp.manifest, req)
	default:
		return nil, fmt.Errorf("unsupported runtime kind %q", dp.manifest.Runtime.Kind)
	}
}

func (b *Broker) dispatchGetView(ctx context.Context, dp *discoveredPlugin, req *pluginv1.GetViewRequest) (*pluginv1.GetViewResponse, error) {
	if dp.builtinServer != nil {
		return dp.builtinServer.GetView(ctx, req)
	}
	switch dp.manifest.Runtime.Kind {
	case "grpc":
		client, _, err := b.grpcSup.EnsureClient(ctx, dp.sessionAuth(), dp.entrypoint)
		if err != nil {
			return nil, err
		}
		return client.GetView(ctx, req)
	case "wasm":
		var resp pluginv1.GetViewResponse
		if err := b.wasmRT.Invoke(ctx, dp.sessionAuth(), dp.entrypoint, wasmFnGetView, req, &resp); err != nil {
			return nil, err
		}
		return &resp, nil
	default:
		return nil, fmt.Errorf("runtime %q does not support GetView", dp.manifest.Runtime.Kind)
	}
}

func (b *Broker) dispatchInvokeAction(ctx context.Context, dp *discoveredPlugin, req *pluginv1.InvokeActionRequest) (*pluginv1.InvokeActionResponse, error) {
	if dp.builtinServer != nil {
		return dp.builtinServer.InvokeAction(ctx, req)
	}
	switch dp.manifest.Runtime.Kind {
	case "grpc":
		client, _, err := b.grpcSup.EnsureClient(ctx, dp.sessionAuth(), dp.entrypoint)
		if err != nil {
			return nil, err
		}
		return client.InvokeAction(ctx, req)
	case "wasm":
		var resp pluginv1.InvokeActionResponse
		if err := b.wasmRT.Invoke(ctx, dp.sessionAuth(), dp.entrypoint, wasmFnInvokeAction, req, &resp); err != nil {
			return nil, err
		}
		return &resp, nil
	default:
		return nil, fmt.Errorf("runtime %q does not support InvokeAction", dp.manifest.Runtime.Kind)
	}
}

func (b *Broker) dispatchRenderTui(ctx context.Context, dp *discoveredPlugin, req *pluginv1.RenderTuiRequest) (*pluginv1.RenderTuiResponse, error) {
	if dp.builtinServer != nil {
		return dp.builtinServer.RenderTui(ctx, req)
	}
	switch dp.manifest.Runtime.Kind {
	case "grpc":
		client, _, err := b.grpcSup.EnsureClient(ctx, dp.sessionAuth(), dp.entrypoint)
		if err != nil {
			return nil, err
		}
		return client.RenderTui(ctx, req)
	case "wasm":
		var resp pluginv1.RenderTuiResponse
		if err := b.wasmRT.Invoke(ctx, dp.sessionAuth(), dp.entrypoint, wasmFnRenderTui, req, &resp); err != nil {
			return nil, err
		}
		return &resp, nil
	default:
		return nil, fmt.Errorf("runtime %q does not support RenderTui", dp.manifest.Runtime.Kind)
	}
}

func (b *Broker) dispatchResolveLinkCard(ctx context.Context, dp *discoveredPlugin, req *pluginv1.ResolveLinkCardRequest) (*pluginv1.ResolveLinkCardResponse, error) {
	if dp.builtinServer != nil {
		return dp.builtinServer.ResolveLinkCard(ctx, req)
	}
	switch dp.manifest.Runtime.Kind {
	case "grpc":
		client, _, err := b.grpcSup.EnsureClient(ctx, dp.sessionAuth(), dp.entrypoint)
		if err != nil {
			return nil, err
		}
		return client.ResolveLinkCard(ctx, req)
	case "wasm":
		var resp pluginv1.ResolveLinkCardResponse
		if err := b.wasmRT.Invoke(ctx, dp.sessionAuth(), dp.entrypoint, wasmFnResolveLinkCard, req, &resp); err != nil {
			return nil, err
		}
		return &resp, nil
	default:
		return &pluginv1.ResolveLinkCardResponse{Matched: false}, nil
	}
}

func (b *Broker) dispatchBoardStatus(ctx context.Context, dp *discoveredPlugin, req *pluginv1.GetBoardStatusRequest) (*pluginv1.GetBoardStatusResponse, error) {
	if dp.builtinServer != nil {
		return dp.builtinServer.GetBoardStatus(ctx, req)
	}
	switch dp.manifest.Runtime.Kind {
	case "grpc":
		client, _, err := b.grpcSup.EnsureClient(ctx, dp.sessionAuth(), dp.entrypoint)
		if err != nil {
			return nil, err
		}
		return client.GetBoardStatus(ctx, req)
	case "wasm":
		var resp pluginv1.GetBoardStatusResponse
		if err := b.wasmRT.Invoke(ctx, dp.sessionAuth(), dp.entrypoint, wasmFnGetBoardStatus, req, &resp); err != nil {
			return nil, err
		}
		return &resp, nil
	default:
		return &pluginv1.GetBoardStatusResponse{}, nil
	}
}
