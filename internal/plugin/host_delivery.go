package plugin

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// 导出 host.events@v1 与 host.session_delivery@v1 宿主回调处理器
// ==============================

// SetEventRouter 将统一事件路由器注入 [HostCallbackHub]，用于处理事件订阅与发布带 origin_plugin_id 的防循环事件。
func (h *HostCallbackHub) SetEventRouter(router *PluginEventRouter) {
	h.mu.Lock()
	h.events = router
	h.mu.Unlock()
}

func (h *HostCallbackHub) eventRouter() *PluginEventRouter {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.events
}

// UpdateEventSubscription 校验 gRPC 入站令牌后委托 [HostCallbackHub.UpdateEventSubscriptionForAuth]。
func (h *HostCallbackHub) UpdateEventSubscription(ctx context.Context, req *pluginv1.UpdateEventSubscriptionRequest) (*pluginv1.UpdateEventSubscriptionResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.UpdateEventSubscriptionForAuth(ctx, auth, req)
}

// UpdateEventSubscriptionForAuth 更新当前插件订阅的事件域并协商恢复游标。
func (h *HostCallbackHub) UpdateEventSubscriptionForAuth(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.UpdateEventSubscriptionRequest) (*pluginv1.UpdateEventSubscriptionResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if err := rejectIfDraftScope(auth); err != nil {
		return nil, err
	}
	router := h.eventRouter()
	if router == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "plugin event router unavailable")
	}
	return router.UpdateSubscription(ctx, auth, req)
}

// GetEventRecoveryState 校验 gRPC 入站令牌后委托 [HostCallbackHub.GetEventRecoveryStateForAuth]。
func (h *HostCallbackHub) GetEventRecoveryState(ctx context.Context, req *pluginv1.GetEventRecoveryStateRequest) (*pluginv1.GetEventRecoveryStateResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.GetEventRecoveryStateForAuth(ctx, auth, req)
}

// GetEventRecoveryStateForAuth 查询当前插件事件邮箱的游标与缺口恢复状态。
func (h *HostCallbackHub) GetEventRecoveryStateForAuth(_ context.Context, auth *PluginSessionAuth, _ *pluginv1.GetEventRecoveryStateRequest) (*pluginv1.GetEventRecoveryStateResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	router := h.eventRouter()
	if router == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "plugin event router unavailable")
	}
	return router.GetRecoveryState(auth)
}

// DeliverSessionTurn 校验 gRPC 入站令牌后委托 [HostCallbackHub.DeliverSessionTurnForAuth]。
func (h *HostCallbackHub) DeliverSessionTurn(ctx context.Context, req *pluginv1.DeliverSessionTurnRequest) (*pluginv1.DeliverSessionTurnResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.DeliverSessionTurnForAuth(ctx, auth, req)
}

// DeliverSessionTurnForAuth 执行 `host.session_delivery@v1` 受控投递：
// 严格仅开放 AUTO / ENQUEUE 意图、要求插件幂等键、校验绑定作用域并记录本插件自有投递所有权，
// 同时向事件路由器发射带 origin_plugin_id 标记的防自触发事件。
func (h *HostCallbackHub) DeliverSessionTurnForAuth(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.DeliverSessionTurnRequest) (*pluginv1.DeliverSessionTurnResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if err := rejectIfDraftScope(auth); err != nil {
		return nil, err
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostSessionDelivery, "session:deliver") {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q lacks session:deliver permission (host.session_delivery@v1)", auth.PluginID))
	}
	if req == nil || strings.TrimSpace(req.GetPrompt()) == "" {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "prompt is required")
	}
	idemKey := strings.TrimSpace(req.GetIdempotencyKey())
	if idemKey == "" {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "idempotency_key is required")
	}
	intent := req.GetIntent()
	if intent == pluginv1.PluginDeliveryIntent_PLUGIN_DELIVERY_INTENT_UNSPECIFIED {
		intent = pluginv1.PluginDeliveryIntent_PLUGIN_DELIVERY_INTENT_AUTO
	}
	if intent != pluginv1.PluginDeliveryIntent_PLUGIN_DELIVERY_INTENT_AUTO &&
		intent != pluginv1.PluginDeliveryIntent_PLUGIN_DELIVERY_INTENT_ENQUEUE {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "only AUTO and ENQUEUE intents are allowed")
	}
	sessionID, err := auth.resolveSessionID(req.GetSessionId())
	if err != nil {
		return nil, err
	}

	// 插件级幂等缓存命中则直接去重返回，避免重复排队。
	ownKey := deliveryOwnKey(auth.PluginID, sessionID, idemKey)
	h.deliveryMu.Lock()
	if h.ownDeliveries == nil {
		h.ownDeliveries = make(map[string]*ownedPluginDelivery)
	}
	if prev, ok := h.ownDeliveries[ownKey]; ok {
		h.deliveryMu.Unlock()
		return &pluginv1.DeliverSessionTurnResponse{
			Ok:           true,
			DeliveryId:   prev.deliveryID,
			TurnId:       prev.turnID,
			Status:       prev.status,
			Deduplicated: true,
		}, nil
	}
	h.deliveryMu.Unlock()

	backend := h.domainProviders().SessionDelivery
	if backend == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "session delivery backend unavailable")
	}
	resp, err := backend.DeliverSessionTurn(ctx, auth.PluginID, auth.Scope.ProjectID, sessionID, req.GetPrompt(), req.GetMentions(), intent, idemKey)
	if err != nil {
		return nil, mapDomainErr(err)
	}

	nowMs := time.Now().UnixMilli()
	rec := &ownedPluginDelivery{
		pluginID:       auth.PluginID,
		sessionID:      sessionID,
		deliveryID:     resp.GetDeliveryId(),
		idempotencyKey: idemKey,
		turnID:         resp.GetTurnId(),
		status:         resp.GetStatus(),
		createdUnixMs:  nowMs,
		updatedUnixMs:  nowMs,
	}
	h.deliveryMu.Lock()
	h.ownDeliveries[ownKey] = rec
	h.deliveryMu.Unlock()

	if router := h.eventRouter(); router != nil {
		payload, _ := json.Marshal(map[string]any{
			"delivery_id": rec.deliveryID,
			"turn_id":     rec.turnID,
			"status":      rec.status,
		})
		router.Publish(&pluginv1.PluginEventEnvelope{
			Domain:         "events:delivery",
			EventType:      "DeliveryQueued",
			ProjectId:      auth.Scope.ProjectID,
			SessionId:      sessionID,
			OriginPluginId: auth.PluginID,
			OccurredUnixMs: nowMs,
			PayloadJson:    string(payload),
		})
	}
	return resp, nil
}

// GetDeliveryResult 校验 gRPC 入站令牌后委托 [HostCallbackHub.GetDeliveryResultForAuth]。
func (h *HostCallbackHub) GetDeliveryResult(ctx context.Context, req *pluginv1.GetDeliveryResultRequest) (*pluginv1.GetDeliveryResultResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.GetDeliveryResultForAuth(ctx, auth, req)
}

// GetDeliveryResultForAuth 仅允许查询当前插件自有投递记录的结果，严格隔离其他插件或用户投递。
func (h *HostCallbackHub) GetDeliveryResultForAuth(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.GetDeliveryResultRequest) (*pluginv1.GetDeliveryResultResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if err := rejectIfDraftScope(auth); err != nil {
		return nil, err
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostSessionDelivery, "session:delivery_read") {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q lacks session:delivery_read permission (host.session_delivery@v1)", auth.PluginID))
	}
	sessionID, err := auth.resolveSessionID(req.GetSessionId())
	if err != nil {
		return nil, err
	}
	idemKey := strings.TrimSpace(req.GetIdempotencyKey())
	deliveryID := strings.TrimSpace(req.GetDeliveryId())
	if idemKey == "" && deliveryID == "" {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "delivery_id or idempotency_key is required")
	}

	// 先查本插件所有权缓存，再向后端查询最新状态。
	var owned *ownedPluginDelivery
	h.deliveryMu.Lock()
	for _, rec := range h.ownDeliveries {
		if rec.pluginID != auth.PluginID || rec.sessionID != sessionID {
			continue
		}
		if (idemKey != "" && rec.idempotencyKey == idemKey) || (deliveryID != "" && rec.deliveryID == deliveryID) {
			cp := *rec
			owned = &cp
			break
		}
	}
	h.deliveryMu.Unlock()

	if backend := h.domainProviders().SessionDelivery; backend != nil {
		queryIdem := idemKey
		if queryIdem == "" && owned != nil {
			queryIdem = owned.idempotencyKey
		}
		if bResp, bErr := backend.GetDeliveryResult(ctx, auth.PluginID, auth.Scope.ProjectID, sessionID, deliveryID, queryIdem); bErr == nil && bResp != nil && bResp.GetFound() {
			return bResp, nil
		}
	}

	if owned == nil {
		return &pluginv1.GetDeliveryResultResponse{Found: false}, nil
	}
	return &pluginv1.GetDeliveryResultResponse{
		Found:          true,
		DeliveryId:     owned.deliveryID,
		IdempotencyKey: owned.idempotencyKey,
		TurnId:         owned.turnID,
		Status:         owned.status,
		CreatedUnixMs:  owned.createdUnixMs,
		UpdatedUnixMs:  owned.updatedUnixMs,
	}, nil
}

// GetDeliveryQueue 校验 gRPC 入站令牌后委托 [HostCallbackHub.GetDeliveryQueueForAuth]。
func (h *HostCallbackHub) GetDeliveryQueue(ctx context.Context, req *pluginv1.GetDeliveryQueueRequest) (*pluginv1.GetDeliveryQueueResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.GetDeliveryQueueForAuth(ctx, auth, req)
}

// GetDeliveryQueueForAuth 返回脱敏投递队列视图：本插件自有项返回明细，他人项仅返回聚合计数。
func (h *HostCallbackHub) GetDeliveryQueueForAuth(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.GetDeliveryQueueRequest) (*pluginv1.GetDeliveryQueueResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if err := rejectIfDraftScope(auth); err != nil {
		return nil, err
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostSessionDelivery, "session:queue_read") {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q lacks session:queue_read permission (host.session_delivery@v1)", auth.PluginID))
	}
	sessionID, err := auth.resolveSessionID(req.GetSessionId())
	if err != nil {
		return nil, err
	}

	var total uint32
	if backend := h.domainProviders().SessionDelivery; backend != nil {
		if bResp, bErr := backend.GetDeliveryQueue(ctx, auth.PluginID, auth.Scope.ProjectID, sessionID); bErr == nil && bResp != nil {
			total = bResp.GetTotalQueued()
		}
	}

	h.deliveryMu.Lock()
	var ownItems []*pluginv1.PluginOwnedDeliveryItem
	var pos uint32
	for _, rec := range h.ownDeliveries {
		if rec.pluginID != auth.PluginID || rec.sessionID != sessionID {
			continue
		}
		pos++
		ownItems = append(ownItems, &pluginv1.PluginOwnedDeliveryItem{
			DeliveryId:     rec.deliveryID,
			IdempotencyKey: rec.idempotencyKey,
			Status:         rec.status,
			Position:       pos,
			CreatedUnixMs:  rec.createdUnixMs,
		})
	}
	h.deliveryMu.Unlock()

	if total < uint32(len(ownItems)) {
		total = uint32(len(ownItems))
	}
	otherCount := total - uint32(len(ownItems))
	return &pluginv1.GetDeliveryQueueResponse{
		TotalQueued:      total,
		OtherQueuedCount: otherCount,
		OwnItems:         ownItems,
	}, nil
}

// ==============================
// 私有插件投递所有权追踪结构
// ==============================

type ownedPluginDelivery struct {
	pluginID       string
	sessionID      string
	deliveryID     string
	idempotencyKey string
	turnID         string
	status         string
	createdUnixMs  int64
	updatedUnixMs  int64
}

func deliveryOwnKey(pluginID, sessionID, idemKey string) string {
	return strings.TrimSpace(pluginID) + "\x00" + strings.TrimSpace(sessionID) + "\x00" + strings.TrimSpace(idemKey)
}
