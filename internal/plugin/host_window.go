package plugin

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"sort"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
	"google.golang.org/protobuf/proto"
)

// ==============================
// 导出独立窗口调度配额常量与通知扩展接口（design/0091）
// ==============================

// host.window@v1 单插件并发窗口配额、冷却限流与在途窗口安全上限常量（design/0091 §2.3）。
const (
	MaxPluginOpenWindows         = 3                // 单插件并发独立窗口总上限（panel + overlay）
	MaxPluginOpenOverlays        = 1                // 单插件并发 overlay 无边框透明悬浮窗上限
	PluginWindowAutoOpenCooldown = 15 * time.Second // 非手势（user_initiated == false）后台新开窗冷却时间
	maxWindowInitialStateBytes   = 64 * 1024        // initial_state_json 允许的最大字节长度（64 KiB）
	maxReportedWindowsPerPlugin  = 16               // 单次 ReportPluginWindowState 接受的最大窗口条目数
	pendingWindowOpenTTL         = 30 * time.Second // 未收到客户端回执前的在途开窗记录有效期
)

// PluginWindowNoticePublisher 为可选的通知发布器扩展接口，用于经 NoticeService 非阻塞扇出
// NoticeFrame #37（[corev1.PluginWindowCommandNotice]）。
type PluginWindowNoticePublisher interface {
	PublishPluginWindowCommand(*corev1.PluginWindowCommandNotice)
}

// ==============================
// 导出 host.window@v1 宿主回调处理器（4 个全 Unary RPC）
// ==============================

// OpenPluginWindow 供 gRPC 子进程插件经令牌鉴权调用 host.window@v1 创建或激活独立窗口。
func (h *HostCallbackHub) OpenPluginWindow(ctx context.Context, req *pluginv1.OpenPluginWindowRequest) (*pluginv1.OpenPluginWindowResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.OpenPluginWindowForAuth(ctx, auth, req)
}

// UpdatePluginWindow 供 gRPC 子进程插件经令牌鉴权更新本插件已打开的独立窗口元数据或摘要。
func (h *HostCallbackHub) UpdatePluginWindow(ctx context.Context, req *pluginv1.UpdatePluginWindowRequest) (*pluginv1.UpdatePluginWindowResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.UpdatePluginWindowForAuth(ctx, auth, req)
}

// ClosePluginWindow 供 gRPC 子进程插件经令牌鉴权关闭本插件指定的独立窗口。
func (h *HostCallbackHub) ClosePluginWindow(ctx context.Context, req *pluginv1.ClosePluginWindowRequest) (*pluginv1.ClosePluginWindowResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.ClosePluginWindowForAuth(ctx, auth, req)
}

// ListPluginWindows 供 gRPC 子进程插件经令牌鉴权查询当前客户端上严格归属本插件的独立窗口快照。
func (h *HostCallbackHub) ListPluginWindows(ctx context.Context, req *pluginv1.ListPluginWindowsRequest) (*pluginv1.ListPluginWindowsResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.ListPluginWindowsForAuth(ctx, auth, req)
}

// OpenPluginWindowForAuth 校验 `host.window@v1`、后台/未登记蓝图所需的 Default-Deny `window:manage`、
// 单插件并发窗口配额（总计 <= 3 且 overlay <= 1）与非手势 15 秒冷却限流后，
// 经 NoticeService 非阻塞扇出 [corev1.PluginWindowCommandNotice]。
func (h *HostCallbackHub) OpenPluginWindowForAuth(
	_ context.Context,
	auth *PluginSessionAuth,
	req *pluginv1.OpenPluginWindowRequest,
) (*pluginv1.OpenPluginWindowResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostWindow, "") {
		return nil, windowPluginErr(
			pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			contracts.ReasonPluginWindowForbidden,
			fmt.Sprintf("plugin %q did not declare %s", auth.PluginID, pluginsdk.AbilityHostWindow),
		)
	}
	if req == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "open plugin window request is required")
	}

	windowKey := strings.TrimSpace(req.GetWindowKey())
	if !windowKeyRegex.MatchString(windowKey) {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT,
			fmt.Sprintf("invalid window_key %q", req.GetWindowKey()))
	}

	bpKey := strings.TrimSpace(req.GetBlueprintKey())
	var bp *PluginWindowBlueprint
	if bpKey != "" {
		if !windowKeyRegex.MatchString(bpKey) {
			return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT,
				fmt.Sprintf("invalid blueprint_key %q", req.GetBlueprintKey()))
		}
		bp = auth.Manifest.FindWindowBlueprint(bpKey)
		if bp == nil {
			return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT,
				fmt.Sprintf("blueprint_key %q is not declared in manifest.windows", bpKey))
		}
	} else {
		bp = auth.Manifest.FindWindowBlueprint(windowKey)
		if bp != nil {
			bpKey = bp.WindowKey
		}
	}

	// 后台无手势触发或打开未在 manifest.windows 预登记的动态 windowKey，必须显式获授 Default-Deny window:manage。
	if !req.GetUserInitiated() || bp == nil {
		if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostWindow, "window:manage") {
			return nil, windowPluginErr(
				pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
				contracts.ReasonPluginWindowForbidden,
				fmt.Sprintf("plugin %q lacks window:manage permission", auth.PluginID),
			)
		}
	}

	preset := strings.ToLower(strings.TrimSpace(req.GetPreset()))
	if preset == "" && bp != nil {
		preset = bp.Preset
	}
	if preset == "" {
		preset = pluginsdk.WindowPresetPanel
	}
	if preset != pluginsdk.WindowPresetPanel && preset != pluginsdk.WindowPresetOverlay {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT,
			fmt.Sprintf("invalid preset %q (expected panel or overlay)", req.GetPreset()))
	}

	entry := strings.TrimSpace(req.GetEntry())
	if entry != "" && !isSafeManifestRelPath(entry) {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT,
			fmt.Sprintf("invalid entry %q", req.GetEntry()))
	}
	if entry == "" && bp != nil {
		entry = bp.Entry
	}

	viewID := strings.TrimSpace(req.GetViewId())
	if viewID == "" && bp != nil {
		viewID = bp.ViewID
	}

	stateJSON := strings.TrimSpace(req.GetInitialStateJson())
	if stateJSON != "" {
		if len(stateJSON) > maxWindowInitialStateBytes {
			return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT,
				fmt.Sprintf("initial_state_json exceeds %d byte limit", maxWindowInitialStateBytes))
		}
		if !json.Valid([]byte(stateJSON)) {
			return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "initial_state_json must be valid JSON")
		}
	}

	sessionID := strings.TrimSpace(req.GetSessionId())
	if auth.Scope.IsDraftScope && sessionID != "" {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH,
			"session_id is forbidden in welcome draft scope")
	}
	if bound := strings.TrimSpace(auth.Scope.BoundSessionID); bound != "" {
		if sessionID != "" && sessionID != bound {
			return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH,
				fmt.Sprintf("window session %q does not match bound invocation scope session", sessionID))
		}
		sessionID = bound
	}

	title := strings.TrimSpace(req.GetTitle())
	if title == "" && bp != nil {
		title = bp.Title
	}
	if title == "" {
		title = strings.TrimSpace(auth.Manifest.DisplayName)
	}

	width := req.GetPreferredWidth()
	height := req.GetPreferredHeight()
	if width > 0 || height > 0 {
		width, height = clampRequestedWindowDimensions(preset, width, height)
	}

	alwaysOnTop := req.AlwaysOnTop
	if alwaysOnTop == nil && bp != nil {
		alwaysOnTop = boolPtrCopy(bp.EffectiveAlwaysOnTop())
	}
	resizable := req.Resizable
	if resizable == nil && bp != nil {
		resizable = boolPtrCopy(bp.EffectiveResizable())
	}

	ws := normalizeWindowWorkspace(auth.WorkspaceRoot)
	scopeID := pluginWindowScopeString(ws, auth.PluginID)
	now := h.currentWindowTime()

	h.windowMu.Lock()
	h.pruneExpiredPendingOpensLocked(scopeID, now)
	openMap := h.effectiveOpenWindowsLocked(ws, auth.PluginID)
	_, alreadyOpen := openMap[windowKey]
	if !alreadyOpen {
		if len(openMap) >= MaxPluginOpenWindows {
			h.windowMu.Unlock()
			return nil, windowPluginErr(
				pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_QUOTA_EXCEEDED,
				contracts.ReasonPluginWindowQuotaExceeded,
				fmt.Sprintf("plugin %q reached max concurrent open windows (%d)", auth.PluginID, MaxPluginOpenWindows),
			)
		}
		if preset == pluginsdk.WindowPresetOverlay {
			overlayCount := 0
			for _, win := range openMap {
				if win.preset == pluginsdk.WindowPresetOverlay {
					overlayCount++
				}
			}
			if overlayCount >= MaxPluginOpenOverlays {
				h.windowMu.Unlock()
				return nil, windowPluginErr(
					pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_QUOTA_EXCEEDED,
					contracts.ReasonPluginWindowQuotaExceeded,
					fmt.Sprintf("plugin %q reached max concurrent overlay windows (%d)", auth.PluginID, MaxPluginOpenOverlays),
				)
			}
		}
		if !req.GetUserInitiated() {
			if h.windowCooldowns == nil {
				h.windowCooldowns = make(map[string]time.Time)
			}
			if last, ok := h.windowCooldowns[scopeID]; ok && now.Sub(last) < PluginWindowAutoOpenCooldown {
				h.windowMu.Unlock()
				return nil, windowPluginErr(
					pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_RATE_LIMITED,
					contracts.ReasonPluginWindowRateLimited,
					fmt.Sprintf("plugin %q non-gesture window open is rate limited (%s cooldown)", auth.PluginID, PluginWindowAutoOpenCooldown),
				)
			}
			h.windowCooldowns[scopeID] = now
		}
	}

	if h.windowPendingOpens == nil {
		h.windowPendingOpens = make(map[string]map[string]pendingPluginWindow)
	}
	if h.windowPendingOpens[scopeID] == nil {
		h.windowPendingOpens[scopeID] = make(map[string]pendingPluginWindow)
	}
	h.windowPendingOpens[scopeID][windowKey] = pendingPluginWindow{
		preset:    preset,
		createdAt: now,
	}
	h.windowMu.Unlock()

	h.publishPluginWindowCommand(&corev1.PluginWindowCommandNotice{
		PluginId:        auth.PluginID,
		WorkspaceRoot:   ws,
		SessionId:       sessionID,
		Op:              "open",
		WindowKey:       windowKey,
		Preset:          preset,
		BlueprintKey:    bpKey,
		Title:           title,
		ViewId:          viewID,
		Entry:           entry,
		StateJson:       stateJSON,
		PreferredWidth:  width,
		PreferredHeight: height,
		AlwaysOnTop:     alwaysOnTop,
		Resizable:       resizable,
		UserInitiated:   req.GetUserInitiated(),
	})

	return &pluginv1.OpenPluginWindowResponse{
		Ok:        true,
		WindowKey: windowKey,
	}, nil
}

// UpdatePluginWindowForAuth 校验 `host.window@v1` 与目标窗口归属当前插件后，
// 广播 `op="update"` 窗口控制指令（完整透传 visible、summary 与 refresh_view）；
// 当目标窗口不存在或归属其他插件时返回 [contracts.ReasonPluginWindowNotFound]。
func (h *HostCallbackHub) UpdatePluginWindowForAuth(
	_ context.Context,
	auth *PluginSessionAuth,
	req *pluginv1.UpdatePluginWindowRequest,
) (*pluginv1.UpdatePluginWindowResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostWindow, "") {
		return nil, windowPluginErr(
			pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			contracts.ReasonPluginWindowForbidden,
			fmt.Sprintf("plugin %q did not declare %s", auth.PluginID, pluginsdk.AbilityHostWindow),
		)
	}
	if req == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "update plugin window request is required")
	}

	windowKey := strings.TrimSpace(req.GetWindowKey())
	if !windowKeyRegex.MatchString(windowKey) {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT,
			fmt.Sprintf("invalid window_key %q", req.GetWindowKey()))
	}

	ws := normalizeWindowWorkspace(auth.WorkspaceRoot)
	scopeID := pluginWindowScopeString(ws, auth.PluginID)
	now := h.currentWindowTime()

	h.windowMu.Lock()
	h.pruneExpiredPendingOpensLocked(scopeID, now)
	openMap := h.effectiveOpenWindowsLocked(ws, auth.PluginID)
	existing, ok := openMap[windowKey]
	h.windowMu.Unlock()
	if !ok {
		return nil, windowPluginErr(
			pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_NOT_FOUND,
			contracts.ReasonPluginWindowNotFound,
			fmt.Sprintf("open window %q not found for plugin %q", windowKey, auth.PluginID),
		)
	}

	var width, height uint32
	if req.Width != nil {
		width = req.GetWidth()
	}
	if req.Height != nil {
		height = req.GetHeight()
	}
	width, height = clampRequestedWindowDimensions(existing.preset, width, height)

	notice := &corev1.PluginWindowCommandNotice{
		PluginId:        auth.PluginID,
		WorkspaceRoot:   ws,
		SessionId:       strings.TrimSpace(auth.Scope.BoundSessionID),
		Op:              "update",
		WindowKey:       windowKey,
		Preset:          existing.preset,
		Title:           strings.TrimSpace(req.GetTitle()),
		PreferredWidth:  width,
		PreferredHeight: height,
		AlwaysOnTop:     req.AlwaysOnTop,
		Visible:         req.Visible,
		Summary:         pluginWindowSummaryToCore(req.GetSummary()),
		RefreshView:     req.GetRefreshView(),
	}
	h.publishPluginWindowCommand(notice)

	return &pluginv1.UpdatePluginWindowResponse{Ok: true}, nil
}

// ClosePluginWindowForAuth 强制校验 `host.window@v1` 与 Default-Deny `window:manage` 及窗口归属权，
// 拒绝跨插件关闭并在清理本地快照后广播 `op="close"` 指令。
func (h *HostCallbackHub) ClosePluginWindowForAuth(
	_ context.Context,
	auth *PluginSessionAuth,
	req *pluginv1.ClosePluginWindowRequest,
) (*pluginv1.ClosePluginWindowResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostWindow, "window:manage") {
		return nil, windowPluginErr(
			pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			contracts.ReasonPluginWindowForbidden,
			fmt.Sprintf("plugin %q lacks window:manage permission (%s)", auth.PluginID, pluginsdk.AbilityHostWindow),
		)
	}
	if req == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "close plugin window request is required")
	}

	windowKey := strings.TrimSpace(req.GetWindowKey())
	if !windowKeyRegex.MatchString(windowKey) {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT,
			fmt.Sprintf("invalid window_key %q", req.GetWindowKey()))
	}

	ws := normalizeWindowWorkspace(auth.WorkspaceRoot)
	scopeID := pluginWindowScopeString(ws, auth.PluginID)
	now := h.currentWindowTime()

	h.windowMu.Lock()
	h.pruneExpiredPendingOpensLocked(scopeID, now)
	openMap := h.effectiveOpenWindowsLocked(ws, auth.PluginID)
	existing, ok := openMap[windowKey]
	if !ok {
		h.windowMu.Unlock()
		return nil, windowPluginErr(
			pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_NOT_FOUND,
			contracts.ReasonPluginWindowNotFound,
			fmt.Sprintf("open window %q not found for plugin %q", windowKey, auth.PluginID),
		)
	}
	if pending := h.windowPendingOpens[scopeID]; pending != nil {
		delete(pending, windowKey)
		if len(pending) == 0 {
			delete(h.windowPendingOpens, scopeID)
		}
	}
	for k, list := range h.windowStates {
		if k.workspaceRoot != ws || k.pluginID != auth.PluginID {
			continue
		}
		filtered := list[:0]
		for _, snap := range list {
			if snap != nil && snap.GetWindowKey() != windowKey {
				filtered = append(filtered, snap)
			}
		}
		if len(filtered) == 0 {
			delete(h.windowStates, k)
		} else {
			h.windowStates[k] = filtered
		}
	}
	h.windowMu.Unlock()

	h.publishPluginWindowCommand(&corev1.PluginWindowCommandNotice{
		PluginId:      auth.PluginID,
		WorkspaceRoot: ws,
		SessionId:     strings.TrimSpace(auth.Scope.BoundSessionID),
		Op:            "close",
		WindowKey:     windowKey,
		Preset:        existing.preset,
	})

	return &pluginv1.ClosePluginWindowResponse{Ok: true}, nil
}

// ListPluginWindowsForAuth 校验 `host.window@v1` 后，严格按当前 `(workspace_root, plugin_id)` 隔离返回
// 客户端上报的独立窗口脱敏快照列表（按 window_key 排序，绝不泄露其他插件窗口）。
func (h *HostCallbackHub) ListPluginWindowsForAuth(
	_ context.Context,
	auth *PluginSessionAuth,
	_ *pluginv1.ListPluginWindowsRequest,
) (*pluginv1.ListPluginWindowsResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostWindow, "") {
		return nil, windowPluginErr(
			pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			contracts.ReasonPluginWindowForbidden,
			fmt.Sprintf("plugin %q did not declare %s", auth.PluginID, pluginsdk.AbilityHostWindow),
		)
	}

	ws := normalizeWindowWorkspace(auth.WorkspaceRoot)
	h.windowMu.RLock()
	merged := make(map[string]*pluginv1.PluginOpenWindowSnapshot)
	for k, list := range h.windowStates {
		if k.workspaceRoot != ws || k.pluginID != auth.PluginID {
			continue
		}
		for _, snap := range list {
			if snap == nil {
				continue
			}
			wk := strings.TrimSpace(snap.GetWindowKey())
			if wk == "" {
				continue
			}
			prev, exists := merged[wk]
			if !exists || (!prev.GetVisible() && snap.GetVisible()) || (!prev.GetFocused() && snap.GetFocused()) {
				merged[wk] = proto.Clone(snap).(*pluginv1.PluginOpenWindowSnapshot)
			}
		}
	}
	h.windowMu.RUnlock()

	keys := make([]string, 0, len(merged))
	for wk := range merged {
		keys = append(keys, wk)
	}
	sort.Strings(keys)

	windows := make([]*pluginv1.PluginOpenWindowSnapshot, 0, len(keys))
	for _, wk := range keys {
		windows = append(windows, merged[wk])
	}
	return &pluginv1.ListPluginWindowsResponse{Windows: windows}, nil
}

// ReportPluginWindowState 写入并覆盖指定 `(client_id, workspace_root, plugin_id)` 的内存态窗口快照表，
// 同时清理该插件的在途开窗占位，使后续配额与列表查询以客户端实报状态为权威真源。
func (h *HostCallbackHub) ReportPluginWindowState(
	clientID, workspaceRoot, pluginID string,
	windows []*corev1.PluginOpenWindowInstance,
) {
	if h == nil {
		return
	}
	pid := strings.TrimSpace(pluginID)
	if pid == "" {
		return
	}
	cid := strings.TrimSpace(clientID)
	if cid == "" {
		cid = "default"
	}
	ws := normalizeWindowWorkspace(workspaceRoot)

	key := pluginWindowScopeKey{
		clientID:      cid,
		workspaceRoot: ws,
		pluginID:      pid,
	}
	scopeID := pluginWindowScopeString(ws, pid)

	var snaps []*pluginv1.PluginOpenWindowSnapshot
	seen := make(map[string]struct{}, len(windows))
	for _, inst := range windows {
		if inst == nil || len(snaps) >= maxReportedWindowsPerPlugin {
			continue
		}
		wk := strings.TrimSpace(inst.GetWindowKey())
		if !windowKeyRegex.MatchString(wk) {
			continue
		}
		if _, dup := seen[wk]; dup {
			continue
		}
		seen[wk] = struct{}{}
		preset := strings.ToLower(strings.TrimSpace(inst.GetPreset()))
		if preset != pluginsdk.WindowPresetOverlay {
			preset = pluginsdk.WindowPresetPanel
		}
		snaps = append(snaps, &pluginv1.PluginOpenWindowSnapshot{
			WindowKey:     wk,
			Preset:        preset,
			Title:         strings.TrimSpace(inst.GetTitle()),
			Visible:       inst.GetVisible(),
			Focused:       inst.GetFocused(),
			AlwaysOnTop:   inst.GetAlwaysOnTop(),
			LogicalWidth:  inst.GetLogicalWidth(),
			LogicalHeight: inst.GetLogicalHeight(),
		})
	}

	h.windowMu.Lock()
	if h.windowStates == nil {
		h.windowStates = make(map[pluginWindowScopeKey][]*pluginv1.PluginOpenWindowSnapshot)
	}
	if len(snaps) == 0 {
		delete(h.windowStates, key)
	} else {
		h.windowStates[key] = snaps
	}
	delete(h.windowPendingOpens, scopeID)
	h.windowMu.Unlock()
}

// ==============================
// 私有窗口快照键、配额合并与通知发射辅助
// ==============================

type pluginWindowScopeKey struct {
	clientID      string
	workspaceRoot string
	pluginID      string
}

type pendingPluginWindow struct {
	preset    string
	createdAt time.Time
}

type effectiveOpenWindow struct {
	preset string
}

func normalizeWindowWorkspace(ws string) string {
	trimmed := strings.TrimSpace(ws)
	if trimmed == "" {
		return ""
	}
	return filepath.Clean(trimmed)
}

func pluginWindowScopeString(ws, pluginID string) string {
	return ws + "\x00" + strings.TrimSpace(pluginID)
}

func (h *HostCallbackHub) currentWindowTime() time.Time {
	if h != nil && h.nowFn != nil {
		return h.nowFn()
	}
	return time.Now()
}

func (h *HostCallbackHub) pruneExpiredPendingOpensLocked(scopeID string, now time.Time) {
	pending := h.windowPendingOpens[scopeID]
	if len(pending) == 0 {
		return
	}
	for wk, entry := range pending {
		if now.Sub(entry.createdAt) > pendingWindowOpenTTL {
			delete(pending, wk)
		}
	}
	if len(pending) == 0 {
		delete(h.windowPendingOpens, scopeID)
	}
}

func (h *HostCallbackHub) effectiveOpenWindowsLocked(ws, pluginID string) map[string]effectiveOpenWindow {
	out := make(map[string]effectiveOpenWindow)
	for k, list := range h.windowStates {
		if k.workspaceRoot != ws || k.pluginID != pluginID {
			continue
		}
		for _, snap := range list {
			if snap == nil {
				continue
			}
			wk := strings.TrimSpace(snap.GetWindowKey())
			if wk == "" {
				continue
			}
			preset := strings.ToLower(strings.TrimSpace(snap.GetPreset()))
			if preset != pluginsdk.WindowPresetOverlay {
				preset = pluginsdk.WindowPresetPanel
			}
			out[wk] = effectiveOpenWindow{preset: preset}
		}
	}
	scopeID := pluginWindowScopeString(ws, pluginID)
	for wk, entry := range h.windowPendingOpens[scopeID] {
		if _, exists := out[wk]; !exists {
			out[wk] = effectiveOpenWindow{preset: entry.preset}
		}
	}
	return out
}

func (h *HostCallbackHub) clearPluginWindowState(workspaceRoot, pluginID string) {
	ws := normalizeWindowWorkspace(workspaceRoot)
	pid := strings.TrimSpace(pluginID)
	if pid == "" {
		return
	}
	h.windowMu.Lock()
	for k := range h.windowStates {
		if k.pluginID != pid {
			continue
		}
		if ws == "" || k.workspaceRoot == ws {
			delete(h.windowStates, k)
		}
	}
	for scopeID := range h.windowPendingOpens {
		if strings.HasSuffix(scopeID, "\x00"+pid) && (ws == "" || scopeID == pluginWindowScopeString(ws, pid)) {
			delete(h.windowPendingOpens, scopeID)
		}
	}
	for scopeID := range h.windowCooldowns {
		if strings.HasSuffix(scopeID, "\x00"+pid) && (ws == "" || scopeID == pluginWindowScopeString(ws, pid)) {
			delete(h.windowCooldowns, scopeID)
		}
	}
	h.windowMu.Unlock()
}

func (h *HostCallbackHub) publishPluginWindowCommand(notice *corev1.PluginWindowCommandNotice) {
	if h == nil || h.notices == nil || notice == nil {
		return
	}
	if pub, ok := h.notices.(PluginWindowNoticePublisher); ok && pub != nil {
		pub.PublishPluginWindowCommand(notice)
	}
}

func clampRequestedWindowDimensions(preset string, width, height uint32) (uint32, uint32) {
	if preset == pluginsdk.WindowPresetOverlay {
		if width > 0 {
			width = clampUint32Range(width, MinOverlayWindowSize, MaxOverlayWindowSize)
		}
		if height > 0 {
			height = clampUint32Range(height, MinOverlayWindowSize, MaxOverlayWindowSize)
		}
		return width, height
	}
	if width > 0 && width < MinPanelWindowWidth {
		width = MinPanelWindowWidth
	}
	if height > 0 && height < MinPanelWindowHeight {
		height = MinPanelWindowHeight
	}
	return width, height
}

func windowPluginErr(code pluginv1.PluginErrorCode, reason contracts.ErrorReason, msg string) error {
	return pluginErrInfo(&pluginv1.PluginErrorInfo{
		Code:       code,
		Message:    msg,
		DetailJson: fmt.Sprintf(`{"reason":%q}`, reason),
	})
}
