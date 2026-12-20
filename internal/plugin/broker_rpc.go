package plugin

import (
	"context"
	"errors"
	"os"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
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
		info := b.toPluginInfo(dp, pluginsEnabled)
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
	// Phase 0 安全红线：彻底废止空 GrantedPermissions 静默全授语义，仅授予用户显式批准且在清单中声明的权限。
	grantedPerms := filterDeclaredPermissions(target.manifest.Permissions, req.GetGrantedPermissions())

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
		// 授权变更后停止旧子进程以便下次调用使用新 GrantRevision 与新权限集合重新握手签发令牌。
		b.grpcSup.StopPlugin(target.workspaceRoot, target.manifest.ID)
		b.grpcSup.ResetCircuit(target.workspaceRoot, target.manifest.ID)
	}

	// 使用新落盘的授权记录原地刷新插件视图信息；用户刚刚针对当前 manifestHash 提交了显式决策，
	// 因此已信任插件不再重复触发待审阅横幅（未授予的敏感权限仍保留在 PendingSensitivePermissions 供随时按需开启）。
	pendingSensitive := missingSensitivePermissions(target.manifest.Permissions, rec.GrantedPermissions)
	target.trust = TrustEvaluation{
		Trusted:                     rec.Trusted,
		Enabled:                     rec.Enabled,
		GrantRevision:               rec.GrantRevision,
		GrantedPermissions:          rec.GrantedPermissions,
		PendingSensitivePermissions: pendingSensitive,
		RequiresPermissionReview:    !rec.Trusted && len(pendingSensitive) > 0,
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
			GrantRevision: rec.GrantRevision,
		})
	}
	b.notifyPluginsChanged()
	return &corev1.SetPluginTrustResponse{Plugin: info}, nil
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

// ReadPluginBundleFile 安全只读预览已安装插件包内的文档文件（README.md、SKILL.md、commands/*.md、agents/*.md 等）。
func (b *Broker) ReadPluginBundleFile(ctx context.Context, req *corev1.ReadPluginBundleFileRequest) (*corev1.ReadPluginBundleFileResponse, error) {
	if req == nil || strings.TrimSpace(req.GetPluginId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "plugin_id is required")
	}
	dp, err := b.findPlugin(ctx, req.GetWorkspaceRoot(), req.GetPluginId())
	if err != nil {
		return nil, err
	}
	if dp.dir == "" {
		return nil, status.Errorf(codes.NotFound, "plugin %q has no readable bundle directory", dp.manifest.ID)
	}
	resp, err := ReadSandboxedBundleFile(dp.dir, req.GetRelPath())
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, status.Errorf(codes.NotFound, "%v", err)
		}
		return nil, status.Errorf(codes.InvalidArgument, "%v", err)
	}
	return resp, nil
}

// GetPluginView 拉取声明式 SDUI 视图文档，并结合 `(known_layout_hash, known_data_rev)` 协商增量与 NotModified。
//
// 强制单次调用超时为 10 秒、默认每页 30 条（上限 50 条）；即使插件未自行填充 LayoutHash，
// 宿主机也会兜底计算并在命中未变更条件时剥离重复视图树。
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

// ListPluginBoardStatus 从全部可执行且声明 `board.status@v1` 的插件收集紧凑状态摘要行（单插件超时 5 秒）。
// 单个插件拉取失败时静默跳过，以免影响其余健康插件展示。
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

// ==============================
// 私有 RPC 超时与 URL 模式匹配辅助
// ==============================

// 各类插件界面与卡片 RPC 的调用超时上限。
const (
	actionInvokeTimeout = 30 * time.Second // UI 动作执行与分页调用超时上限
	viewFetchTimeout    = 10 * time.Second // SDUI 视图拉取调用超时上限
	tuiRenderTimeout    = 5 * time.Second  // TUI 画布渲染调用超时上限
	linkCardTimeout     = 3 * time.Second  // 链接卡片解析调用超时上限
	boardStatusTimeout  = 5 * time.Second  // 状态面板摘要拉取调用超时上限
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
