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
	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/rpcerr"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 导出 PluginService 与链接卡片 RPC 入口
// ==============================

// ListPlugins 发现所有内置、全局及可选工作区插件，并返回其元数据、能力声明、哈希与信任状态。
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
		info := b.toPluginInfo(ctx, dp, pluginsEnabled)
		if !includeDisabled && !info.GetEnabled() && info.GetState() != corev1.PluginLifecycleState_PLUGIN_LIFECYCLE_STATE_UNTRUSTED {
			continue
		}
		resp.Plugins = append(resp.Plugins, info)
	}
	return resp, nil
}

// SetPluginTrust 持久化带清单哈希锁定的信任与启用决策，按需停止或重置对应子进程熔断器，
// 并广播 [corev1.PluginStateChangedNotice]。
func (b *Broker) SetPluginTrust(ctx context.Context, req *corev1.SetPluginTrustRequest) (*corev1.SetPluginTrustResponse, error) {
	if req == nil || strings.TrimSpace(req.GetPluginId()) == "" {
		return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonInvalidArgument,
			"plugin_id is required",
			nil,
		).WithViolations(contracts.NewFieldViolation("plugin_id", contracts.ReasonInvalidArgument, nil)))
	}

	pluginsEnabled, all := b.discover(ctx, req.GetWorkspaceRoot())
	reqPluginID := strings.TrimSpace(req.GetPluginId())
	var target *discoveredPlugin
	for _, dp := range all {
		if dp.manifest.ID != reqPluginID {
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
		return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
			contracts.ErrNotFound,
			contracts.ReasonPluginNotFound,
			fmt.Sprintf("plugin %q not found", reqPluginID),
			map[string]string{"plugin_name": reqPluginID, "plugin_id": reqPluginID},
		))
	}
	if target.readonlyExternal {
		return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonInvalidArgument,
			fmt.Sprintf("read-only external plugin %q must be managed via SetExternalCapabilityDecision", target.manifest.ID),
			map[string]string{"plugin_id": target.manifest.ID, "origin_key": target.originKey},
		))
	}
	if target.loadErr != "" {
		return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonPluginDisabled,
			fmt.Sprintf("cannot trust invalid plugin %q: %s", target.manifest.ID, target.loadErr),
			map[string]string{"plugin_name": pluginDisplayName(target, target.manifest.ID), "plugin_id": target.manifest.ID},
		))
	}
	if req.GetTrusted() && req.GetManifestHash() != "" && req.GetManifestHash() != target.manifestHash {
		return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonPluginManifestHashMismatch,
			fmt.Sprintf("manifest_hash mismatch (client=%s current=%s); refresh and review changes", req.GetManifestHash(), target.manifestHash),
			map[string]string{"plugin_name": pluginDisplayName(target, target.manifest.ID), "plugin_id": target.manifest.ID},
		))
	}

	grantScope := ""
	if target.source == "workspace" {
		grantScope = target.workspaceRoot
	}
	prevGrant, prevErr := b.grants.Get(ctx, grantScope, target.manifest.ID)
	hasPrev := prevErr == nil && prevGrant != nil
	if prevErr != nil && !errors.Is(prevErr, contracts.ErrNotFound) {
		return nil, status.Errorf(codes.Internal, "load existing plugin grant: %v", prevErr)
	}

	// 按 design/0088 §数据与接口 4 权威裁决矩阵解析 enabled_override_op、权限集合与拒绝集。
	var (
		grantedPerms []string
		deniedPerms  []string
		enabledMode  string
		nextEnabled  bool
	)
	op := req.GetEnabledOverrideOp()
	switch op {
	case corev1.PluginEnabledOverrideOp_PLUGIN_ENABLED_OVERRIDE_OP_UNSPECIFIED,
		corev1.PluginEnabledOverrideOp_PLUGIN_ENABLED_OVERRIDE_OP_SET_EXPLICIT:
		enabledMode = contracts.PluginEnabledModeExplicit
		nextEnabled = req.GetTrusted() && req.GetEnabled()
		if req.GetTrusted() {
			grantedPerms = filterDeclaredPermissions(target.manifest.Permissions, req.GetGrantedPermissions())
			deniedPerms = computeDeniedPermissions(target.manifest.Permissions, grantedPerms)
		}
	case corev1.PluginEnabledOverrideOp_PLUGIN_ENABLED_OVERRIDE_OP_PRESERVE:
		if !req.GetTrusted() {
			enabledMode = contracts.PluginEnabledModeExplicit
			nextEnabled = false
		} else {
			grantedPerms = filterDeclaredPermissions(target.manifest.Permissions, req.GetGrantedPermissions())
			deniedPerms = computeDeniedPermissions(target.manifest.Permissions, grantedPerms)
			switch target.source {
			case "builtin":
				if !hasPrev || contracts.NormalizePluginEnabledMode(prevGrant.EnabledMode) == contracts.PluginEnabledModeDefault {
					enabledMode = contracts.PluginEnabledModeDefault
					nextEnabled = target.manifest.BuiltinDefaultEnabled()
				} else {
					enabledMode = contracts.PluginEnabledModeExplicit
					nextEnabled = prevGrant.Trusted && prevGrant.Enabled
				}
			case "global":
				enabledMode = contracts.PluginEnabledModeExplicit
				if !hasPrev {
					nextEnabled = true
				} else {
					nextEnabled = prevGrant.Trusted && prevGrant.Enabled
				}
			case "workspace":
				enabledMode = contracts.PluginEnabledModeExplicit
				if !hasPrev || !prevGrant.Trusted {
					nextEnabled = req.GetEnabled()
				} else {
					nextEnabled = prevGrant.Enabled
				}
			default:
				enabledMode = contracts.PluginEnabledModeExplicit
				nextEnabled = req.GetEnabled()
			}
		}
	case corev1.PluginEnabledOverrideOp_PLUGIN_ENABLED_OVERRIDE_OP_FOLLOW_DEFAULT:
		if target.source != "builtin" || !req.GetTrusted() {
			return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
				contracts.ErrInvalidArgument,
				contracts.ReasonInvalidArgument,
				"FOLLOW_DEFAULT is only supported for trusted built-in plugins",
				map[string]string{"plugin_id": target.manifest.ID},
			))
		}
		enabledMode = contracts.PluginEnabledModeDefault
		nextEnabled = target.manifest.BuiltinDefaultEnabled()
		if len(req.GetGrantedPermissions()) > 0 {
			grantedPerms = filterDeclaredPermissions(target.manifest.Permissions, req.GetGrantedPermissions())
			deniedPerms = computeDeniedPermissions(target.manifest.Permissions, grantedPerms)
		} else if hasPrev && prevGrant.Trusted {
			grantedPerms = filterDeclaredPermissions(target.manifest.Permissions, prevGrant.GrantedPermissions)
			deniedPerms = append([]string(nil), prevGrant.DeniedPermissions...)
		} else {
			// 无旧记录或曾被撤信恢复默认时，回填内置出厂全量声明权限，杜绝零权限空壳。
			grantedPerms = append([]string(nil), target.manifest.Permissions...)
			deniedPerms = nil
		}
	default:
		return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonInvalidArgument,
			fmt.Sprintf("unsupported enabled_override_op %d", op),
			map[string]string{"plugin_id": target.manifest.ID},
		))
	}

	now := time.Now().UnixMilli()
	rec := &contracts.PluginGrantRecord{
		WorkspaceRoot:      grantScope,
		PluginID:           target.manifest.ID,
		ManifestHash:       target.manifestHash,
		GrantedPermissions: grantedPerms,
		DeniedPermissions:  deniedPerms,
		Trusted:            req.GetTrusted(),
		Enabled:            nextEnabled,
		EnabledMode:        enabledMode,
		UpdatedUnixMs:      now,
	}
	if rec.Trusted {
		rec.TrustedUnixMs = now
	}
	if err := b.grants.Upsert(ctx, rec); err != nil {
		return nil, status.Errorf(codes.Internal, "save plugin trust: %v", err)
	}

	// 落盘后统一重新经 GrantManager 评估（含 disabled_plugins 硬禁用检查），废止手拼 TrustEvaluation。
	pluginsEnabled, disabledIDs := b.pluginsSettings(ctx)
	defaultEnabled := false
	if target.source == "builtin" {
		defaultEnabled = target.manifest.BuiltinDefaultEnabled()
	}
	target.trust = b.grants.EvaluateWithOptions(
		ctx,
		target.source,
		target.workspaceRoot,
		target.manifest,
		target.manifestHash,
		disabledIDs,
		defaultEnabled,
	)

	if target.source == "builtin" {
		// 无论停用、恢复默认还是权限变更重激活，在独立生命周期锁下先停用再按门禁按需激活。
		b.reactivateBuiltin(ctx, target, pluginsEnabled)
	} else if !pluginsEnabled || !target.trust.Trusted || !target.trust.Enabled {
		b.grpcSup.StopPlugin(target.workspaceRoot, target.manifest.ID)
	} else {
		// 授权变更后停止旧子进程以便下次调用使用新 GrantRevision 与新权限集合重新握手签发令牌。
		b.grpcSup.StopPlugin(target.workspaceRoot, target.manifest.ID)
		b.grpcSup.ResetCircuit(target.workspaceRoot, target.manifest.ID)
		if target.manifest.Runtime.Kind == "wasm" && strings.TrimSpace(target.entrypoint) != "" && b.wasmRT != nil {
			b.wasmRT.PrecompileAsync(target.entrypoint)
		}
	}

	info := b.toPluginInfo(ctx, target, pluginsEnabled)

	if b.cfg.Notices != nil {
		b.cfg.Notices.PublishPluginStateChanged(&corev1.PluginStateChangedNotice{
			PluginId:      info.GetPluginId(),
			WorkspaceRoot: info.GetWorkspaceRoot(),
			State:         info.GetState(),
			Trusted:       info.GetTrusted(),
			Enabled:       info.GetEnabled(),
			Reason:        "trust_updated",
			ManifestHash:  info.GetManifestHash(),
			GrantRevision: rec.GrantRevision,
			Severity:      "info",
		})
	}
	b.notifyPluginsChanged()
	return &corev1.SetPluginTrustResponse{Plugin: info}, nil
}

// RescanMarketplaceCapabilities 触发市场源与外部标准目录能力的即时重扫，并返回最新实时生效指标（design/0087）。
func (b *Broker) RescanMarketplaceCapabilities(
	ctx context.Context,
	req *corev1.RescanMarketplaceCapabilitiesRequest,
) (*corev1.RescanMarketplaceCapabilitiesResponse, error) {
	wsRoot := ""
	refreshRemote := false
	if req != nil {
		wsRoot = strings.TrimSpace(req.GetWorkspaceRoot())
		if wsRoot != "" {
			wsRoot = filepath.Clean(wsRoot)
		}
		refreshRemote = req.GetRefreshRemoteMarkets()
	}

	if b.callback != nil {
		b.callback.invalidateGHCLIAuthCache()
	}
	if refreshRemote {
		b.marketService().InvalidateAllCaches()
		_, _ = b.marketService().ListSources(ctx, &corev1.ListMarketSourcesRequest{Refresh: true})
	}

	b.extMu.RLock()
	agg := b.rescanAggregator
	b.extMu.RUnlock()
	if agg != nil {
		metrics, warnings := agg(ctx, wsRoot, refreshRemote)
		if metrics == nil {
			metrics = &corev1.MarketplaceLiveMetrics{LastScannedUnixMs: time.Now().UnixMilli()}
		}
		return &corev1.RescanMarketplaceCapabilitiesResponse{
			LiveMetrics: metrics,
			Warnings:    warnings,
		}, nil
	}

	activePlugins, pendingApprovals, suppressed := b.ListExternalPluginSummaryStats(ctx, wsRoot)
	activeMarkets := b.marketService().CountEnabledSources(ctx)
	return &corev1.RescanMarketplaceCapabilitiesResponse{
		LiveMetrics: &corev1.MarketplaceLiveMetrics{
			ActivePlugins:        activePlugins,
			ActiveMarkets:        activeMarkets,
			PendingApprovals:     pendingApprovals,
			SuppressedDuplicates: suppressed,
			LastScannedUnixMs:    time.Now().UnixMilli(),
		},
	}, nil
}

// SetExternalCapabilityDecision 持久化用户在幽篁侧对单条只读外部发现能力（插件/MCP/技能/本机市场源）的审批或停用决策，
// 绝不改写宿主机原目录或污染 settings.json；在 approved=true 时强制校验 expected_source_sha256 防 TOCTOU（design/0087）。
func (b *Broker) SetExternalCapabilityDecision(
	ctx context.Context,
	req *corev1.SetExternalCapabilityDecisionRequest,
) (*corev1.SetExternalCapabilityDecisionResponse, error) {
	if req == nil || strings.TrimSpace(req.GetOriginKey()) == "" {
		return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonInvalidArgument,
			"origin_key is required",
			nil,
		).WithViolations(contracts.NewFieldViolation("origin_key", contracts.ReasonInvalidArgument, nil)))
	}

	originKey := strings.TrimSpace(req.GetOriginKey())
	wsRoot := strings.TrimSpace(req.GetWorkspaceRoot())
	if wsRoot != "" {
		wsRoot = filepath.Clean(wsRoot)
	}
	kind := strings.ToLower(strings.TrimSpace(req.GetCapabilityKind()))
	if kind == "" {
		kind = inferExternalCapabilityKind(originKey)
	}
	switch kind {
	case contracts.ExternalCapabilityKindPlugin,
		contracts.ExternalCapabilityKindMCP,
		contracts.ExternalCapabilityKindSkill,
		contracts.ExternalCapabilityKindMarketSource:
	default:
		return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonInvalidArgument,
			fmt.Sprintf("unsupported capability_kind %q", req.GetCapabilityKind()),
			map[string]string{"origin_key": originKey},
		))
	}

	eco := strings.ToLower(strings.TrimSpace(req.GetOriginEcosystem()))
	if eco == "" {
		eco = inferExternalEcosystemFromKey(originKey)
	}

	store := b.effectiveOverrideStore()
	var existing *contracts.ExternalDiscoveryOverride
	if prev, err := store.GetExternalDiscoveryOverride(ctx, wsRoot, originKey); err == nil && prev != nil {
		existing = prev
	}

	approved := false
	enabled := true
	sourceSHA := ""
	if existing != nil {
		approved = existing.Approved
		enabled = existing.Enabled
		sourceSHA = existing.SourceSHA256
		if eco == "" {
			eco = existing.OriginEcosystem
		}
	}

	resolved := b.ResolveMarketplaceSettings(ctx)
	var matchedPlugin *discoveredPlugin
	if kind == contracts.ExternalCapabilityKindPlugin {
		for _, dp := range b.scanRawExternalPlugins(ctx, resolved) {
			if dp != nil && dp.originKey == originKey {
				matchedPlugin = dp
				break
			}
		}
		if matchedPlugin != nil && eco == "" {
			eco = matchedPlugin.originEcosystem
		}
	}

	if req.Approved != nil && req.GetApproved() {
		expectedSHA := strings.TrimSpace(req.GetExpectedSourceSha256())
		switch kind {
		case contracts.ExternalCapabilityKindPlugin:
			if matchedPlugin == nil {
				return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
					contracts.ErrNotFound,
					contracts.ReasonPluginNotFound,
					fmt.Sprintf("external plugin %q not found", originKey),
					map[string]string{"origin_key": originKey},
				))
			}
			if expectedSHA == "" || expectedSHA != matchedPlugin.sourceSHA256 {
				return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
					contracts.ErrPreconditionFailed,
					contracts.ReasonExternalCapabilityHashMismatch,
					fmt.Sprintf("source_sha256 mismatch for %q; refresh and review changes", originKey),
					map[string]string{"origin_key": originKey},
				))
			}
			sourceSHA = matchedPlugin.sourceSHA256
		case contracts.ExternalCapabilityKindMCP, contracts.ExternalCapabilityKindSkill:
			b.extMu.RLock()
			verifier := b.externalHashVerifier
			b.extMu.RUnlock()
			if verifier != nil {
				currentSHA, found, vErr := verifier(ctx, wsRoot, kind, originKey)
				if vErr != nil {
					return nil, status.Errorf(codes.Internal, "verify external capability hash: %v", vErr)
				}
				if !found {
					return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
						contracts.ErrNotFound,
						contracts.ReasonNotFound,
						fmt.Sprintf("external %s %q not found", kind, originKey),
						map[string]string{"origin_key": originKey},
					))
				}
				if expectedSHA == "" || expectedSHA != strings.TrimSpace(currentSHA) {
					return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
						contracts.ErrPreconditionFailed,
						contracts.ReasonExternalCapabilityHashMismatch,
						fmt.Sprintf("source_sha256 mismatch for %q; refresh and review changes", originKey),
						map[string]string{"origin_key": originKey},
					))
				}
				sourceSHA = strings.TrimSpace(currentSHA)
			} else if expectedSHA != "" {
				sourceSHA = expectedSHA
			} else {
				return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
					contracts.ErrPreconditionFailed,
					contracts.ReasonExternalCapabilityHashMismatch,
					fmt.Sprintf("expected_source_sha256 is required to approve %q", originKey),
					map[string]string{"origin_key": originKey},
				))
			}
		default:
			if expectedSHA != "" {
				sourceSHA = expectedSHA
			}
		}
	}

	if req.Approved != nil {
		approved = req.GetApproved()
		if approved && req.Enabled == nil {
			enabled = true
		}
	}
	if req.Enabled != nil {
		enabled = req.GetEnabled()
	}
	if eco == "" {
		eco = contracts.OriginEcosystemCustom
	}

	saved, err := store.UpsertExternalDiscoveryOverride(ctx, &contracts.ExternalDiscoveryOverride{
		WorkspaceRoot:   wsRoot,
		OriginKey:       originKey,
		CapabilityKind:  kind,
		OriginEcosystem: eco,
		SourceSHA256:    sourceSHA,
		Approved:        approved,
		Enabled:         enabled,
		UpdatedUnixMs:   time.Now().UnixMilli(),
	})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "save external capability decision: %v", err)
	}

	if kind == contracts.ExternalCapabilityKindMarketSource {
		srcID := strings.TrimPrefix(originKey, "market_source:")
		b.marketService().InvalidateSourceCache(srcID)
	}

	approvalState := contracts.DiscoveryApprovalActive
	switch {
	case !saved.Enabled:
		approvalState = contracts.DiscoveryApprovalDisabledByUser
	case kind == contracts.ExternalCapabilityKindPlugin && matchedPlugin != nil:
		approvalState, _ = evaluateExternalDiscoveryState(resolved, matchedPlugin.externalRiskClass, matchedPlugin.sourceSHA256, saved)
	case kind == contracts.ExternalCapabilityKindMarketSource:
		approvalState = contracts.DiscoveryApprovalActive
	case !saved.Approved:
		approvalState = contracts.DiscoveryApprovalNeedsApproval
	}

	noticePluginID := originKey
	noticeState := corev1.PluginLifecycleState_PLUGIN_LIFECYCLE_STATE_READY
	if matchedPlugin != nil && matchedPlugin.manifest != nil {
		noticePluginID = matchedPlugin.manifest.ID
	}
	switch approvalState {
	case contracts.DiscoveryApprovalDisabledByUser, contracts.DiscoveryApprovalDiscovered:
		noticeState = corev1.PluginLifecycleState_PLUGIN_LIFECYCLE_STATE_DISABLED
	case contracts.DiscoveryApprovalNeedsApproval:
		noticeState = corev1.PluginLifecycleState_PLUGIN_LIFECYCLE_STATE_UNTRUSTED
	}

	if b.cfg.Notices != nil {
		b.cfg.Notices.PublishPluginStateChanged(&corev1.PluginStateChangedNotice{
			PluginId:      noticePluginID,
			WorkspaceRoot: wsRoot,
			State:         noticeState,
			Trusted:       saved.Approved || approvalState == contracts.DiscoveryApprovalActive,
			Enabled:       saved.Enabled && approvalState == contracts.DiscoveryApprovalActive,
			Reason:        "external_decision_updated",
			ManifestHash:  saved.SourceSHA256,
			GrantRevision: saved.DecisionRev,
			Severity:      "info",
		})
	}

	b.notifyPluginsChanged()
	b.extMu.RLock()
	onChanged := b.onExternalDecisionChanged
	b.extMu.RUnlock()
	if onChanged != nil {
		onChanged(ctx)
	}

	return &corev1.SetExternalCapabilityDecisionResponse{
		OriginKey:     saved.OriginKey,
		ApprovalState: approvalState,
		Approved:      saved.Approved,
		Enabled:       saved.Enabled,
		DecisionRev:   saved.DecisionRev,
	}, nil
}

func inferExternalCapabilityKind(originKey string) string {
	switch {
	case strings.HasPrefix(originKey, "plugin:"):
		return contracts.ExternalCapabilityKindPlugin
	case strings.HasPrefix(originKey, "mcp:"):
		return contracts.ExternalCapabilityKindMCP
	case strings.HasPrefix(originKey, "skill:"):
		return contracts.ExternalCapabilityKindSkill
	case strings.HasPrefix(originKey, "market_source:"):
		return contracts.ExternalCapabilityKindMarketSource
	default:
		return ""
	}
}

func inferExternalEcosystemFromKey(originKey string) string {
	parts := strings.Split(originKey, ":")
	if len(parts) >= 3 && parts[0] != "market_source" {
		return strings.ToLower(strings.TrimSpace(parts[1]))
	}
	if strings.HasPrefix(originKey, "market_source:local-codex-") {
		return contracts.OriginEcosystemCodex
	}
	if strings.HasPrefix(originKey, "market_source:local-claude-") {
		return contracts.OriginEcosystemClaudeCode
	}
	return ""
}

// ListPendingPluginApprovals 列举当前待用户决议的宿主插件动作审批单。
func (b *Broker) ListPendingPluginApprovals(_ context.Context, req *corev1.ListPendingPluginApprovalsRequest) (*corev1.ListPendingPluginApprovalsResponse, error) {
	projectID := ""
	pluginID := ""
	if req != nil {
		projectID = req.GetProjectId()
		pluginID = req.GetPluginId()
	}
	return &corev1.ListPendingPluginApprovalsResponse{
		Approvals: b.approvals.ListPending(projectID, pluginID),
	}, nil
}

// ResolvePluginApproval 由用户批准或拒绝一张待决宿主插件动作审批单。
func (b *Broker) ResolvePluginApproval(_ context.Context, req *corev1.ResolvePluginApprovalRequest) (*corev1.ResolvePluginApprovalResponse, error) {
	if req == nil || strings.TrimSpace(req.GetApprovalId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "approval_id is required")
	}
	info, err := b.approvals.Resolve(req.GetApprovalId(), req.GetApprove(), req.GetReason())
	if err != nil {
		if errors.Is(err, ErrPluginApprovalNotFound) {
			return nil, status.Error(codes.NotFound, err.Error())
		}
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	return &corev1.ResolvePluginApprovalResponse{Approval: info}, nil
}

// ReadPluginAsset 为已信任且声明 `ui.iframe@v1` 能力的启用插件安全读取 `ui/` 静态资源文件。
func (b *Broker) ReadPluginAsset(ctx context.Context, req *corev1.ReadPluginAssetRequest) (*corev1.ReadPluginAssetResponse, error) {
	if req == nil || strings.TrimSpace(req.GetPluginId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "plugin_id is required")
	}
	dp, err := b.findPlugin(ctx, req.GetWorkspaceRoot(), req.GetPluginId())
	if err != nil {
		return nil, err
	}
	if err := b.requireExecutableCtx(ctx, dp); err != nil {
		return nil, err
	}
	if !dp.manifest.HasProvidedAbility(pluginsdk.AbilityUIIframe) {
		return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
			contracts.ErrPermissionDenied,
			contracts.ReasonPluginPermissionDenied,
			fmt.Sprintf("plugin %q does not declare ui.iframe@v1", dp.manifest.ID),
			map[string]string{
				"plugin_name": pluginDisplayName(dp, dp.manifest.ID),
				"plugin_id":   dp.manifest.ID,
				"permission":  pluginsdk.AbilityUIIframe,
			},
		))
	}
	var resp *corev1.ReadPluginAssetResponse
	if dp.assetsFS != nil {
		resp, err = ReadSandboxedAssetFS(dp.assetsFS, dp.manifestHash, req.GetAssetPath(), req.GetIfNoneMatch())
	} else {
		resp, err = ReadSandboxedAsset(dp.dir, dp.manifestHash, req.GetAssetPath(), req.GetIfNoneMatch())
	}
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, status.Errorf(codes.NotFound, "%v", err)
		}
		return nil, status.Errorf(codes.InvalidArgument, "%v", err)
	}
	return resp, nil
}

// ReadPluginAssetChunk 在安全沙盒内按 <= 1 MiB 分片流式读取上限 64 MiB 的插件静态资源（design/0091）。
//
// 放行声明了 `ui.iframe@v1`、`ui.window@v1` 或 `ui.sdui@v1` 的已信任启用插件；
// 标准插件经 os.OpenRoot 锁定 `<pluginDir>/ui/`，内置插件兼容嵌入式 `assetsFS`，
// 只读外部静态包按 `assetRootRel` + `allowedAssetFiles` 精确文件名白名单放行。
func (b *Broker) ReadPluginAssetChunk(ctx context.Context, req *corev1.ReadPluginAssetChunkRequest) (*corev1.ReadPluginAssetChunkResponse, error) {
	if req == nil || strings.TrimSpace(req.GetPluginId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "plugin_id is required")
	}
	dp, err := b.findPlugin(ctx, req.GetWorkspaceRoot(), req.GetPluginId())
	if err != nil {
		return nil, err
	}
	if err := b.requireExecutableCtx(ctx, dp); err != nil {
		return nil, err
	}
	if !dp.manifest.HasProvidedAbility(pluginsdk.AbilityUIIframe) &&
		!dp.manifest.HasProvidedAbility(pluginsdk.AbilityUIWindow) &&
		!dp.manifest.HasProvidedAbility(pluginsdk.AbilityUISDUI) {
		return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
			contracts.ErrPermissionDenied,
			contracts.ReasonPluginPermissionDenied,
			fmt.Sprintf("plugin %q does not declare ui.iframe@v1, ui.window@v1, or ui.sdui@v1", dp.manifest.ID),
			map[string]string{
				"plugin_name": pluginDisplayName(dp, dp.manifest.ID),
				"plugin_id":   dp.manifest.ID,
				"permission":  pluginsdk.AbilityUIWindow,
			},
		))
	}

	var resp *corev1.ReadPluginAssetChunkResponse
	switch {
	case dp.assetsFS != nil:
		resp, err = ReadSandboxedAssetChunkFS(dp.assetsFS, dp.manifestHash, req.GetAssetPath(), req.GetOffset(), req.GetMaxBytes(), req.GetIfNoneMatch())
	case len(dp.allowedAssetFiles) > 0:
		baseDir := dp.dir
		if relRoot := strings.TrimSpace(dp.assetRootRel); relRoot != "" && relRoot != "." {
			if !isSafeManifestRelPath(relRoot) {
				return nil, status.Errorf(codes.InvalidArgument, "invalid asset root %q", dp.assetRootRel)
			}
			baseDir = filepath.Join(dp.dir, relRoot)
		}
		resp, err = ReadSandboxedAssetChunkFromDir(baseDir, dp.manifestHash, req.GetAssetPath(), dp.allowedAssetFiles, req.GetOffset(), req.GetMaxBytes(), req.GetIfNoneMatch())
	default:
		resp, err = ReadSandboxedAssetChunk(dp.dir, dp.manifestHash, req.GetAssetPath(), req.GetOffset(), req.GetMaxBytes(), req.GetIfNoneMatch())
	}

	if err != nil {
		switch {
		case errors.Is(err, ErrPluginAssetTooLarge):
			return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
				contracts.ErrInvalidArgument,
				contracts.ReasonPluginAssetTooLarge,
				err.Error(),
				map[string]string{
					"plugin_name": pluginDisplayName(dp, dp.manifest.ID),
					"plugin_id":   dp.manifest.ID,
					"asset_path":  strings.TrimSpace(req.GetAssetPath()),
				},
			))
		case errors.Is(err, ErrPluginAssetForbidden):
			return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
				contracts.ErrPermissionDenied,
				contracts.ReasonPluginPermissionDenied,
				err.Error(),
				map[string]string{
					"plugin_name": pluginDisplayName(dp, dp.manifest.ID),
					"plugin_id":   dp.manifest.ID,
					"asset_path":  strings.TrimSpace(req.GetAssetPath()),
				},
			))
		case errors.Is(err, os.ErrNotExist):
			return nil, status.Errorf(codes.NotFound, "%v", err)
		default:
			return nil, status.Errorf(codes.InvalidArgument, "%v", err)
		}
	}
	return resp, nil
}

// ReportPluginWindowState 接收客户端宿主上报的本机已打开插件独立窗口脱敏快照，
// 按 `(client_id, workspace_root, plugin_id)` 隔离写入回调中心内存快照表（design/0091）。
func (b *Broker) ReportPluginWindowState(_ context.Context, req *corev1.ReportPluginWindowStateRequest) (*corev1.ReportPluginWindowStateResponse, error) {
	if req == nil || strings.TrimSpace(req.GetPluginId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "plugin_id is required")
	}
	if b.callback != nil {
		b.callback.ReportPluginWindowState(req.GetClientId(), req.GetWorkspaceRoot(), req.GetPluginId(), req.GetWindows())
	}
	return &corev1.ReportPluginWindowStateResponse{Ok: true}, nil
}

// ReadPluginBundleFile 安全只读预览已安装或内置插件包内的文档文件（README.md、skills/*/SKILL.md、commands/*.md 等）。
func (b *Broker) ReadPluginBundleFile(ctx context.Context, req *corev1.ReadPluginBundleFileRequest) (*corev1.ReadPluginBundleFileResponse, error) {
	if req == nil || strings.TrimSpace(req.GetPluginId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "plugin_id is required")
	}
	dp, err := b.findPlugin(ctx, req.GetWorkspaceRoot(), req.GetPluginId())
	if err != nil {
		return nil, err
	}
	var resp *corev1.ReadPluginBundleFileResponse
	if dp.assetsFS != nil {
		resp, err = ReadSandboxedBundleFileFS(dp.assetsFS, req.GetRelPath())
	} else {
		if dp.dir == "" {
			return nil, status.Errorf(codes.NotFound, "plugin %q has no readable bundle directory", dp.manifest.ID)
		}
		resp, err = ReadSandboxedBundleFile(dp.dir, req.GetRelPath())
	}
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, status.Errorf(codes.NotFound, "%v", err)
		}
		return nil, status.Errorf(codes.InvalidArgument, "%v", err)
	}
	return resp, nil
}

// GetPluginSecretStatus 查询指定插件清单中声明的各个 `secret:<key>` 凭据的配置状态（永不返回明文）。
func (b *Broker) GetPluginSecretStatus(ctx context.Context, req *corev1.GetPluginSecretStatusRequest) (*corev1.GetPluginSecretStatusResponse, error) {
	if req == nil || strings.TrimSpace(req.GetPluginId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "plugin_id is required")
	}
	dp, err := b.findPlugin(ctx, req.GetWorkspaceRoot(), req.GetPluginId())
	if err != nil {
		return nil, err
	}
	return &corev1.GetPluginSecretStatusResponse{
		Keys: b.buildPluginSecretKeyStatuses(ctx, dp),
	}, nil
}

// SetPluginSecrets 校验键名白名单后原子更新或删除插件隔离目录中的 `<pluginDataDir>/secrets.json`（0600 拒软链），
// 仅返回各声明键的最新配置状态（永不返回明文）。
func (b *Broker) SetPluginSecrets(ctx context.Context, req *corev1.SetPluginSecretsRequest) (*corev1.SetPluginSecretsResponse, error) {
	if req == nil || strings.TrimSpace(req.GetPluginId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "plugin_id is required")
	}
	dp, err := b.findPlugin(ctx, req.GetWorkspaceRoot(), req.GetPluginId())
	if err != nil {
		return nil, err
	}
	declared := dp.manifest.DeclaredSecretKeys()
	allowed := make(map[string]struct{}, len(declared))
	for _, k := range declared {
		allowed[k] = struct{}{}
	}

	for rawKey := range req.GetSetValues() {
		k := strings.TrimSpace(rawKey)
		if _, ok := allowed[k]; !ok {
			return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
				contracts.ErrPermissionDenied,
				contracts.ReasonPluginPermissionDenied,
				fmt.Sprintf("secret key %q is not declared in plugin %q manifest permissions", k, dp.manifest.ID),
				map[string]string{
					"plugin_name": pluginDisplayName(dp, dp.manifest.ID),
					"plugin_id":   dp.manifest.ID,
					"permission":  "secret:" + k,
				},
			))
		}
	}
	for _, rawKey := range req.GetDeleteKeys() {
		k := strings.TrimSpace(rawKey)
		if _, ok := allowed[k]; !ok {
			return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
				contracts.ErrPermissionDenied,
				contracts.ReasonPluginPermissionDenied,
				fmt.Sprintf("secret key %q is not declared in plugin %q manifest permissions", k, dp.manifest.ID),
				map[string]string{
					"plugin_name": pluginDisplayName(dp, dp.manifest.ID),
					"plugin_id":   dp.manifest.ID,
					"permission":  "secret:" + k,
				},
			))
		}
	}

	b.secretsMu.Lock()
	if b.callback != nil {
		b.callback.authMu.Lock()
	}
	unlockSecrets := func() {
		if b.callback != nil {
			b.callback.authMu.Unlock()
		}
		b.secretsMu.Unlock()
	}

	current, err := LoadPluginSecrets(dp.dataDir)
	if err != nil {
		unlockSecrets()
		return nil, status.Errorf(codes.Internal, "load plugin secrets: %v", err)
	}
	accounts, accErr := LoadPluginAuthAccounts(dp.dataDir)
	if accErr != nil {
		unlockSecrets()
		return nil, status.Errorf(codes.Internal, "load plugin auth accounts: %v", accErr)
	}
	if current == nil {
		current = make(map[string]string)
	}
	if accounts == nil {
		accounts = make(map[string]*pluginv1.PluginAuthAccountMeta)
	}
	accountsMutated := false
	nowMs := time.Now().UnixMilli()
	deletedGHSecret := false
	for _, rawKey := range req.GetDeleteKeys() {
		k := strings.TrimSpace(rawKey)
		if dp.manifest.ID == ghCLIPluginID && k == ghCLISecretKey {
			deletedGHSecret = true
		}
		delete(current, k)
		if _, exists := accounts[k]; exists {
			delete(accounts, k)
			accountsMutated = true
		}
	}
	for rawKey, val := range req.GetSetValues() {
		k := strings.TrimSpace(rawKey)
		if strings.TrimSpace(val) == "" {
			if dp.manifest.ID == ghCLIPluginID && k == ghCLISecretKey {
				deletedGHSecret = true
			}
			delete(current, k)
			if _, exists := accounts[k]; exists {
				delete(accounts, k)
				accountsMutated = true
			}
			continue
		}
		if dp.manifest.ID == ghCLIPluginID && k == ghCLISecretKey {
			deletedGHSecret = false
		}
		current[k] = val
		// 用户在市场页手动覆盖 PAT 时，清除旧 OAuth 登录名并记为 auth_method="pat" 以免误导。
		accounts[k] = &pluginv1.PluginAuthAccountMeta{
			AuthMethod:    "pat",
			UpdatedUnixMs: nowMs,
		}
		accountsMutated = true
	}
	if deletedGHSecret && b.callback != nil && b.callback.ghCLIAuth != nil {
		accounts[ghCLISecretKey] = &pluginv1.PluginAuthAccountMeta{
			AuthMethod:    ghCLIDisabledAuthMethodMark,
			UpdatedUnixMs: nowMs,
		}
		accountsMutated = true
	}
	saveErr := SavePluginSecrets(dp.dataDir, current)
	if saveErr == nil && accountsMutated {
		saveErr = SavePluginAuthAccounts(dp.dataDir, accounts)
	}
	unlockSecrets()
	if saveErr != nil {
		return nil, status.Errorf(codes.Internal, "save plugin secrets: %v", saveErr)
	}
	if deletedGHSecret && b.callback != nil && b.callback.ghCLIAuth != nil {
		b.callback.setGHCLIDisabledSetting(dp.dataDir, true)
		b.callback.invalidateGHCLIAuthCache()
	} else if dp.manifest.ID == ghCLIPluginID && b.callback != nil {
		b.callback.invalidateGHCLIAuthCache()
	}
	statuses := b.buildPluginSecretKeyStatuses(ctx, dp)
	b.InvalidateActivationCache(dp.manifest.ID)

	if b.cfg.Notices != nil {
		b.cfg.Notices.PublishPluginUiEffect(&corev1.PluginUiEffectNotice{
			PluginId:          dp.manifest.ID,
			WorkspaceRoot:     dp.workspaceRoot,
			ViewId:            "main",
			RefreshView:       true,
			RefreshActivation: true,
		})
	}
	b.notifyPluginsChanged()

	return &corev1.SetPluginSecretsResponse{
		Keys: statuses,
	}, nil
}

func (b *Broker) buildPluginSecretKeyStatuses(ctx context.Context, dp *discoveredPlugin) []*corev1.PluginSecretKeyStatus {
	if ctx == nil {
		ctx = context.Background()
	}
	declared := dp.manifest.DeclaredSecretKeys()
	if len(declared) == 0 {
		return nil
	}
	if b.callback != nil {
		b.callback.authMu.Lock()
	}
	vals, modMs, _ := LoadPluginSecretsWithMeta(dp.dataDir)
	accounts, _ := LoadPluginAuthAccounts(dp.dataDir)
	if b.callback != nil {
		b.callback.authMu.Unlock()
	}

	out := make([]*corev1.PluginSecretKeyStatus, 0, len(declared))
	for _, key := range declared {
		v, ok := vals[key]
		configured := ok && strings.TrimSpace(v) != ""
		updated := int64(0)
		authMethod := ""
		accountLogin := ""
		accountHost := ""
		if configured {
			updated = modMs
			if meta := accounts[key]; meta != nil {
				authMethod = strings.TrimSpace(meta.GetAuthMethod())
				accountLogin = strings.TrimSpace(meta.GetAccountLogin())
				accountHost = strings.TrimSpace(meta.GetHost())
				if meta.GetUpdatedUnixMs() > 0 {
					updated = meta.GetUpdatedUnixMs()
				}
			}
		} else if dp.manifest.ID == ghCLIPluginID && key == ghCLISecretKey && b.callback != nil {
			if snap, disabled := b.callback.resolveGHCLIAuthForDataDir(ctx, dp.dataDir); snap.Available && strings.TrimSpace(snap.Token) != "" {
				accountLogin = strings.TrimSpace(snap.Login)
				accountHost = strings.TrimSpace(snap.Host)
				if !disabled {
					configured = true
					authMethod = "gh_cli"
				} else {
					authMethod = "gh_cli_available"
				}
			}
		}
		out = append(out, &corev1.PluginSecretKeyStatus{
			Key:           key,
			Configured:    configured,
			UpdatedUnixMs: updated,
			AuthMethod:    authMethod,
			AccountLogin:  accountLogin,
			AccountHost:   accountHost,
		})
	}
	return out
}

// GetPluginView 拉取声明式 SDUI 视图文档，并结合 `(known_layout_hash, known_data_rev)` 协商增量与 NotModified。
//
// 强制单次调用超时为 10 秒、默认每页 30 条（上限 50 条）；即使插件未自行填充 LayoutHash，
// 宿主机也会兜底计算并在命中未变更条件时剥离重复视图树。
func (b *Broker) GetPluginView(ctx context.Context, req *corev1.GetPluginViewRequest) (*corev1.GetPluginViewResponse, error) {
	if req == nil || strings.TrimSpace(req.GetPluginId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "plugin_id is required")
	}
	wsRoot := b.resolveEffectiveDraftWorkspaceRoot(ctx, req.GetWorkspaceRoot(), req.GetSessionId(), req.GetRepoIds())
	dp, err := b.findPlugin(ctx, wsRoot, req.GetPluginId())
	if err != nil {
		return nil, err
	}
	if err := b.requireExecutableCtx(ctx, dp); err != nil {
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
		WorkspaceRoot:   wsRoot,
		SessionId:       req.GetSessionId(),
		Cursor:          req.GetCursor(),
		PageSize:        pageSize,
		Locale:          resolvePluginLocale(ctx, ""),
	}

	if err := b.precompileWasmPlugin(ctx, dp); err != nil {
		return nil, status.Errorf(codes.Internal, "plugin %q GetView failed: %v", dp.manifest.ID, err)
	}

	callCtx, cancel := context.WithTimeout(ctx, viewFetchTimeout)
	defer cancel()

	pResp, err := b.dispatchGetView(callCtx, dp, pReq, req.GetRepoIds())
	if err != nil {
		return nil, status.Errorf(codes.Internal, "plugin %q GetView failed: %v", dp.manifest.ID, err)
	}

	// 即使插件未填充 layout_hash，也由宿主兜底生成并执行 NOT_MODIFIED / 布局未变裁剪。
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

// InvokePluginAction 在 30 秒超时内执行插件显式交互动作或游标分页加载，并根据清单 Sheet 策略裁剪 OpenSheet 标记。
func (b *Broker) InvokePluginAction(ctx context.Context, req *corev1.InvokePluginActionRequest) (*corev1.InvokePluginActionResponse, error) {
	if req == nil || strings.TrimSpace(req.GetPluginId()) == "" || strings.TrimSpace(req.GetActionId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "plugin_id and action_id are required")
	}
	wsRoot := b.resolveEffectiveDraftWorkspaceRoot(ctx, req.GetWorkspaceRoot(), req.GetSessionId(), req.GetRepoIds())
	dp, err := b.findPlugin(ctx, wsRoot, req.GetPluginId())
	if err != nil {
		return nil, err
	}
	if err := b.requireExecutableCtx(ctx, dp); err != nil {
		return nil, err
	}

	pReq := &pluginv1.InvokeActionRequest{
		ViewId:        req.GetViewId(),
		ActionId:      req.GetActionId(),
		PayloadJson:   req.GetPayloadJson(),
		StateJson:     req.GetStateJson(),
		SessionId:     req.GetSessionId(),
		WorkspaceRoot: wsRoot,
		Cursor:        req.GetCursor(),
		PageSize:      req.GetPageSize(),
		Locale:        resolvePluginLocale(ctx, ""),
	}

	if err := b.precompileWasmPlugin(ctx, dp); err != nil {
		return nil, status.Errorf(codes.Internal, "plugin %q InvokeAction failed: %v", dp.manifest.ID, err)
	}

	callCtx, cancel := context.WithTimeout(ctx, actionInvokeTimeout)
	defer cancel()

	pResp, err := b.dispatchInvokeAction(callCtx, dp, pReq, req.GetRepoIds())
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

	var navTarget *corev1.PluginUiNavigateTarget
	if pResp.GetNavigateTarget() != nil {
		auth := b.resolveAuthForCall(ctx, dp, wsRoot, req.GetSessionId(), req.GetRepoIds()...)
		auth = b.attachArtifactViewScope(ctx, dp, auth, req.GetViewId())
		auth = enforceUnboundDraftSandbox(auth, req.GetSessionId())
		validatedNav, navErr := validateAndConvertNavigateTarget(ctx, auth, pResp.GetNavigateTarget(), false)
		if navErr != nil {
			return nil, navErr
		}
		navTarget = validatedNav
	}

	resp := &corev1.InvokePluginActionResponse{
		Ok:              pResp.GetOk(),
		ResultJson:      pResp.GetResultJson(),
		ErrorMessage:    pResp.GetErrorMessage(),
		Patches:         pluginViewPatchesToCore(pResp.GetPatches()),
		UpdatedDocument: pluginViewDocToCore(pResp.GetUpdatedDocument()),
		ComposeQuote:    pResp.GetComposeQuote(),
		OpenSheet:       openSheet,
		CloseSheet:      pResp.GetCloseSheet(),
		FocusItemId:     pResp.GetFocusItemId(),
		NavigateTarget:  navTarget,
	}
	if !resp.Ok {
		if reason, meta := classifyPluginResponseFailure(dp, dp.manifest.ID, resp.ErrorMessage); reason != "" {
			resp.ErrorReason = reason
			resp.ErrorMetadata = meta
		}
	}
	return resp, nil
}

// QueryPluginData 按 `data_key` 并发拉取插件切片数据（如 PR 文件清单、单文件按需 Diff 等），
// 并支持 `known_etag` -> `NotModified`（304）协商以消除冗余序列化与网络开销（design/0078 v2）。
func (b *Broker) QueryPluginData(ctx context.Context, req *corev1.QueryPluginDataRequest) (*corev1.QueryPluginDataResponse, error) {
	if req == nil || strings.TrimSpace(req.GetPluginId()) == "" || strings.TrimSpace(req.GetDataKey()) == "" {
		return nil, status.Error(codes.InvalidArgument, "plugin_id and data_key are required")
	}
	wsRoot := b.resolveEffectiveDraftWorkspaceRoot(ctx, req.GetWorkspaceRoot(), req.GetSessionId(), req.GetRepoIds())
	dp, err := b.findPlugin(ctx, wsRoot, req.GetPluginId())
	if err != nil {
		return nil, err
	}
	if err := b.requireExecutableCtx(ctx, dp); err != nil {
		return nil, err
	}
	if !dp.manifest.HasProvidedAbility(pluginsdk.AbilityUISDUI) {
		return nil, status.Errorf(codes.Unimplemented, "plugin %q does not provide ui.sdui@v1", dp.manifest.ID)
	}
	if err := b.precompileWasmPlugin(ctx, dp); err != nil {
		return nil, status.Errorf(codes.Internal, "plugin %q QueryData failed: %v", dp.manifest.ID, err)
	}

	pReq := &pluginv1.QueryDataRequest{
		WorkspaceRoot: wsRoot,
		SessionId:     req.GetSessionId(),
		DataKey:       strings.TrimSpace(req.GetDataKey()),
		ParamsJson:    req.GetParamsJson(),
		KnownEtag:     strings.TrimSpace(req.GetKnownEtag()),
		Locale:        resolvePluginLocale(ctx, req.GetLocale()),
	}

	callCtx, cancel := context.WithTimeout(ctx, dataQueryTimeout)
	defer cancel()

	pResp, err := b.dispatchQueryData(callCtx, dp, pReq, req.GetRepoIds())
	if err != nil {
		if status.Code(err) == codes.Unimplemented || errors.Is(err, ErrWasmExportNotFound) {
			return nil, status.Errorf(codes.Unimplemented, "plugin %q does not implement QueryData", dp.manifest.ID)
		}
		return nil, status.Errorf(codes.Internal, "plugin %q QueryData failed: %v", dp.manifest.ID, err)
	}

	knownEtag := strings.TrimSpace(req.GetKnownEtag())
	respEtag := strings.TrimSpace(pResp.GetEtag())
	if pResp.GetNotModified() || (knownEtag != "" && respEtag != "" && knownEtag == respEtag) {
		return &corev1.QueryPluginDataResponse{
			NotModified:  true,
			Etag:         utility.FirstNonBlank(respEtag, knownEtag),
			StaleAfterMs: pResp.GetStaleAfterMs(),
		}, nil
	}

	out := &corev1.QueryPluginDataResponse{
		NotModified:  false,
		Etag:         respEtag,
		PayloadJson:  pResp.GetPayloadJson(),
		StaleAfterMs: pResp.GetStaleAfterMs(),
	}
	if errMsg := strings.TrimSpace(pResp.GetErrorMessage()); errMsg != "" {
		if reason, meta := classifyPluginResponseFailure(dp, dp.manifest.ID, errMsg); reason != "" {
			out.ErrorReason = reason
			out.ErrorMetadata = meta
		}
	}
	return out, nil
}

// RenderPluginTui 调用提供 `ui.tui_canvas@v1` 的插件生成终端画布帧，通过 [SanitizeAnsiFrame]
// 剥离危险转义序列并将单帧与脏行负载限制在 256 KiB 以内（超时上限 5 秒）。
func (b *Broker) RenderPluginTui(ctx context.Context, req *corev1.RenderPluginTuiRequest) (*corev1.RenderPluginTuiResponse, error) {
	if req == nil || strings.TrimSpace(req.GetPluginId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "plugin_id is required")
	}
	dp, err := b.findPlugin(ctx, req.GetWorkspaceRoot(), req.GetPluginId())
	if err != nil {
		return nil, err
	}
	if err := b.requireExecutableCtx(ctx, dp); err != nil {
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
		Locale:        resolvePluginLocale(ctx, ""),
	}

	if err := b.precompileWasmPlugin(ctx, dp); err != nil {
		return nil, status.Errorf(codes.Internal, "plugin %q RenderTui failed: %v", dp.manifest.ID, err)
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

// ListPluginBoardStatus 从全部可执行且声明 `board.status@v1` 的插件收集紧凑状态摘要行（单插件超时 5 秒）。
// 透传当前请求的 session_id，并自动填充本地化 PluginDisplayName；单个插件失败时静默跳过。
func (b *Broker) ListPluginBoardStatus(ctx context.Context, req *corev1.ListPluginBoardStatusRequest) (*corev1.ListPluginBoardStatusResponse, error) {
	wsRoot := ""
	sessionID := ""
	if req != nil {
		wsRoot = req.GetWorkspaceRoot()
		sessionID = strings.TrimSpace(req.GetSessionId())
	}
	pluginsEnabled, all := b.discover(ctx, wsRoot)
	resp := &corev1.ListPluginBoardStatusResponse{}
	if !pluginsEnabled {
		return resp, nil
	}

	locale := resolvePluginLocale(ctx, "")
	for _, dp := range all {
		if b.requireExecutable(dp) != nil || !dp.manifest.HasProvidedAbility(pluginsdk.AbilityBoardStatus) {
			continue
		}
		if err := b.precompileWasmPlugin(ctx, dp); err != nil {
			continue
		}
		callCtx, cancel := context.WithTimeout(ctx, boardStatusTimeout)
		bsResp, err := b.dispatchBoardStatus(callCtx, dp, &pluginv1.GetBoardStatusRequest{
			WorkspaceRoot: wsRoot,
			Locale:        locale,
			SessionId:     sessionID,
		})
		cancel()
		if err != nil || bsResp == nil {
			continue
		}
		displayName := dp.manifest.LocalizedDisplayName(locale)
		sheetEnabled, _, _ := dp.manifest.EffectiveSheetConfig()
		for _, item := range bsResp.GetItems() {
			if converted := pluginBoardStatusItemToCore(dp.manifest.ID, displayName, item, sheetEnabled); converted != nil {
				resp.Items = append(resp.Items, converted)
			}
		}
	}
	return resp, nil
}

// TrackPluginBoardStatus 向提供 `board.status@v1` 的指定插件登记当前会话的看板追踪状态项（如人工拖拽置顶或显式关联）。
// 强制要求 session_id 非空，杜绝无会话草稿态污染全局看板追踪键（design/0102）。
func (b *Broker) TrackPluginBoardStatus(ctx context.Context, req *corev1.TrackPluginBoardStatusRequest) (*corev1.TrackPluginBoardStatusResponse, error) {
	if req == nil || strings.TrimSpace(req.GetPluginId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "plugin_id is required")
	}
	if strings.TrimSpace(req.GetSessionId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}
	dp, err := b.findPlugin(ctx, req.GetWorkspaceRoot(), req.GetPluginId())
	if err != nil {
		return nil, err
	}
	if err := b.requireExecutableCtx(ctx, dp); err != nil {
		return nil, err
	}
	if !dp.manifest.HasProvidedAbility(pluginsdk.AbilityBoardStatus) {
		return nil, status.Errorf(codes.Unimplemented, "plugin %q does not provide board.status@v1", dp.manifest.ID)
	}
	if err := b.precompileWasmPlugin(ctx, dp); err != nil {
		return nil, status.Errorf(codes.Internal, "plugin %q TrackBoardStatus failed: %v", dp.manifest.ID, err)
	}

	locale := resolvePluginLocale(ctx, req.GetLocale())
	pReq := &pluginv1.TrackBoardStatusRequest{
		WorkspaceRoot: req.GetWorkspaceRoot(),
		SessionId:     strings.TrimSpace(req.GetSessionId()),
		TargetKey:     strings.TrimSpace(req.GetTargetKey()),
		CanonicalUrl:  strings.TrimSpace(req.GetCanonicalUrl()),
		RuleId:        strings.TrimSpace(req.GetRuleId()),
		Params:        req.GetParams(),
		DisplayHint:   req.GetDisplayHint(),
		Source:        strings.TrimSpace(req.GetSource()),
		Locale:        locale,
	}

	callCtx, cancel := context.WithTimeout(ctx, boardStatusTimeout)
	defer cancel()

	pResp, err := b.dispatchTrackBoardStatus(callCtx, dp, pReq)
	if err != nil {
		if status.Code(err) == codes.Unimplemented || errors.Is(err, ErrWasmExportNotFound) {
			return nil, status.Errorf(codes.Unimplemented, "plugin %q does not support board status tracking", dp.manifest.ID)
		}
		return nil, status.Errorf(codes.Internal, "plugin %q TrackBoardStatus failed: %v", dp.manifest.ID, err)
	}

	displayName := dp.manifest.LocalizedDisplayName(locale)
	sheetEnabled, _, _ := dp.manifest.EffectiveSheetConfig()
	out := &corev1.TrackPluginBoardStatusResponse{
		Ok:   pResp.GetOk(),
		Item: pluginBoardStatusItemToCore(dp.manifest.ID, displayName, pResp.GetItem(), sheetEnabled),
	}
	for _, it := range pResp.GetItems() {
		if converted := pluginBoardStatusItemToCore(dp.manifest.ID, displayName, it, sheetEnabled); converted != nil {
			out.Items = append(out.Items, converted)
		}
	}
	if !out.Ok {
		errMsg := strings.TrimSpace(pResp.GetErrorMessage())
		if errMsg == "" {
			errMsg = "plugin TrackBoardStatus failed"
		}
		if reason, meta := classifyPluginResponseFailure(dp, dp.manifest.ID, errMsg); reason != "" {
			out.ErrorReason = reason
			out.ErrorMetadata = meta
		}
	}
	return out, nil
}

// UntrackPluginBoardStatus 从提供 `board.status@v1` 的指定插件移除当前会话中已登记的看板追踪状态项。
// 强制要求 session_id 非空，杜绝无会话草稿态污染全局看板追踪键（design/0102）。
func (b *Broker) UntrackPluginBoardStatus(ctx context.Context, req *corev1.UntrackPluginBoardStatusRequest) (*corev1.UntrackPluginBoardStatusResponse, error) {
	if req == nil || strings.TrimSpace(req.GetPluginId()) == "" || strings.TrimSpace(req.GetItemId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "plugin_id and item_id are required")
	}
	if strings.TrimSpace(req.GetSessionId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}
	dp, err := b.findPlugin(ctx, req.GetWorkspaceRoot(), req.GetPluginId())
	if err != nil {
		return nil, err
	}
	if err := b.requireExecutableCtx(ctx, dp); err != nil {
		return nil, err
	}
	if !dp.manifest.HasProvidedAbility(pluginsdk.AbilityBoardStatus) {
		return nil, status.Errorf(codes.Unimplemented, "plugin %q does not provide board.status@v1", dp.manifest.ID)
	}
	if err := b.precompileWasmPlugin(ctx, dp); err != nil {
		return nil, status.Errorf(codes.Internal, "plugin %q UntrackBoardStatus failed: %v", dp.manifest.ID, err)
	}

	locale := resolvePluginLocale(ctx, req.GetLocale())
	pReq := &pluginv1.UntrackBoardStatusRequest{
		WorkspaceRoot: req.GetWorkspaceRoot(),
		SessionId:     strings.TrimSpace(req.GetSessionId()),
		ItemId:        strings.TrimSpace(req.GetItemId()),
		Locale:        locale,
	}

	callCtx, cancel := context.WithTimeout(ctx, boardStatusTimeout)
	defer cancel()

	pResp, err := b.dispatchUntrackBoardStatus(callCtx, dp, pReq)
	if err != nil {
		if status.Code(err) == codes.Unimplemented || errors.Is(err, ErrWasmExportNotFound) {
			return nil, status.Errorf(codes.Unimplemented, "plugin %q does not support board status tracking", dp.manifest.ID)
		}
		return nil, status.Errorf(codes.Internal, "plugin %q UntrackBoardStatus failed: %v", dp.manifest.ID, err)
	}

	displayName := dp.manifest.LocalizedDisplayName(locale)
	sheetEnabled, _, _ := dp.manifest.EffectiveSheetConfig()
	out := &corev1.UntrackPluginBoardStatusResponse{
		Ok: pResp.GetOk(),
	}
	for _, it := range pResp.GetItems() {
		if converted := pluginBoardStatusItemToCore(dp.manifest.ID, displayName, it, sheetEnabled); converted != nil {
			out.Items = append(out.Items, converted)
		}
	}
	if !out.Ok {
		errMsg := strings.TrimSpace(pResp.GetErrorMessage())
		if errMsg == "" {
			errMsg = "plugin UntrackBoardStatus failed"
		}
		if reason, meta := classifyPluginResponseFailure(dp, dp.manifest.ID, errMsg); reason != "" {
			out.ErrorReason = reason
			out.ErrorMetadata = meta
		}
	}
	return out, nil
}

// ResolveLinkCard 实现 [preview.PluginLinkCardResolver]，在 3 秒超时内查找首个命中 req.Url
// 声明式模式的已信任 `link.card@v1` 插件并返回渲染卡片。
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

		var (
			pResp *pluginv1.ResolveLinkCardResponse
			err   error
		)
		if err = b.precompileWasmPlugin(ctx, dp); err == nil {
			callCtx, cancel := context.WithTimeout(ctx, linkCardTimeout)
			pResp, err = b.dispatchResolveLinkCard(callCtx, dp, &pluginv1.ResolveLinkCardRequest{
				Url:           rawURL,
				WorkspaceRoot: req.GetWorkspaceId(),
				Locale:        resolvePluginLocale(ctx, req.GetLocale()),
			})
			cancel()
		}
		if err != nil {
			reason, meta := rpcerr.ExtractErrorReason(err)
			if reason == "" {
				if cReason, cMeta := classifyPluginResponseFailure(dp, dp.manifest.ID, err.Error()); cReason != "" {
					reason = contracts.ErrorReason(cReason)
					meta = cMeta
				}
			}
			return &corev1.PreviewLinkResponse{
				Ok:            false,
				Source:        corev1.PreviewLinkSource_PREVIEW_LINK_SOURCE_PLUGIN,
				PluginId:      dp.manifest.ID,
				FailureReason: err.Error(),
				ErrorReason:   string(reason),
				ErrorMetadata: meta,
			}, true, err
		}
		if pResp == nil || !pResp.GetMatched() {
			continue
		}
		out := &corev1.PreviewLinkResponse{
			Ok:            pResp.GetOk(),
			Source:        corev1.PreviewLinkSource_PREVIEW_LINK_SOURCE_PLUGIN,
			PluginId:      dp.manifest.ID,
			Card:          pluginLinkCardToCore(pResp.GetCard()),
			FailureReason: pResp.GetFailureReason(),
		}
		if !out.Ok {
			if reason, meta := classifyPluginResponseFailure(dp, dp.manifest.ID, out.FailureReason); reason != "" {
				out.ErrorReason = reason
				out.ErrorMetadata = meta
			}
		}
		return out, true, nil
	}
	return nil, false, nil
}

// ==============================
// 私有 RPC 超时与 URL 模式匹配辅助
// ==============================

// 各类插件界面与卡片 RPC 的调用超时上限。
const (
	actionInvokeTimeout = 30 * time.Second // UI 动作执行与分页调用超时上限
	viewFetchTimeout    = 10 * time.Second // SDUI 视图拉取调用超时上限
	dataQueryTimeout    = 15 * time.Second // 按需切片数据查询调用超时上限（design/0078 v2）
	tuiRenderTimeout    = 5 * time.Second  // TUI 画布渲染调用超时上限
	linkCardTimeout     = 3 * time.Second  // 链接卡片解析调用超时上限
	boardStatusTimeout  = 5 * time.Second  // 状态面板摘要与登记操作调用超时上限
)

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
