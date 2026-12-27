package browser

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/google/uuid"
)

// ==============================
// Client-Attached 浏览器控制枢纽（design/0061）
// ==============================

const (
	defaultBrowserCmdTimeout = 30 * time.Second
	clientSendQueueCapacity  = 64
)

// BridgeHubOptions 配置 [ClientBridgeHub] 的窄依赖回调（零反向依赖 internal/daemon）。
type BridgeHubOptions struct {
	ConfigManager               contracts.ConfigManager
	PublishNotice               func(payload any) // 可选：向 NoticeBus 广播脱敏 BrowserControlStateNotice
	OnTemporaryReleaseCompleted func(sessionID, tabID, displayHost, title, reason string)
}

type attachedBrowserClient struct {
	clientID             string
	clientKind           string
	connectionGeneration uint64
	capabilities         []string
	maxSurfaces          uint32
	activeSessionID      string
	sendCh               chan *corev1.BrowserDaemonFrame
	doneCh               chan struct{}
	closeOnce            sync.Once
}

func (c *attachedBrowserClient) enqueue(frame *corev1.BrowserDaemonFrame) bool {
	if c == nil || frame == nil {
		return false
	}
	select {
	case <-c.doneCh:
		return false
	default:
	}
	select {
	case c.sendCh <- frame:
		return true
	case <-c.doneCh:
		return false
	default:
		return false
	}
}

func (c *attachedBrowserClient) close() {
	c.closeOnce.Do(func() { close(c.doneCh) })
}

type boundTabRecord struct {
	clientID             string
	connectionGeneration uint64
	binding              contracts.BrowserTabBinding
}

type pendingBrowserRequest struct {
	clientID             string
	connectionGeneration uint64
	sessionID            string
	tabID                string
	respCh               chan contracts.BrowserCommandResponse
}

// ClientBridgeHub 管理在线 Electron 桌面端双向浏览器控制流，并实现 [contracts.BrowserBackend]。
//
// 安全与并发不变式：
//   - 每条双向流使用单写协程 + 有界发送队列（64），严禁多协程并发写同一 gRPC Stream；
//   - 针对已有 tab_id 的动作严格按 (clientID, connectionGeneration, sessionID, tabID, controlEpoch) 精确路由，绝不跨端回落；
//   - 当全局开关关闭、调用方 ctx 取消或客户端断线时，立即 fail-fast 并下发 CancelBrowserCommand。
type ClientBridgeHub struct {
	cfgMgr                 contracts.ConfigManager
	publishNotice          func(any)
	onTempReleaseCompleted func(sessionID, tabID, displayHost, title, reason string)

	stateRev atomic.Uint64

	mu       sync.RWMutex
	clients  map[string]*attachedBrowserClient
	tabs     map[string]*boundTabRecord // key = sessionTabKey(ownerSessionID, tabID)，仅存放受控/暂停态绑定
	openTabs map[string]*boundTabRecord // key = sessionTabKey(ownerSessionID, tabID)，存放桌面端已打开的空闲标签（AI 可按需直选控制）
	pending  map[string]*pendingBrowserRequest
}

var _ contracts.BrowserBackend = (*ClientBridgeHub)(nil)

func sessionTabMapKey(sessionID, tabID string) string {
	return strings.TrimSpace(sessionID) + "\x00" + strings.TrimSpace(tabID)
}

// NewClientBridgeHub 构造 [ClientBridgeHub] 实例。
func NewClientBridgeHub(opts BridgeHubOptions) *ClientBridgeHub {
	return &ClientBridgeHub{
		cfgMgr:                 opts.ConfigManager,
		publishNotice:          opts.PublishNotice,
		onTempReleaseCompleted: opts.OnTemporaryReleaseCompleted,
		clients:                make(map[string]*attachedBrowserClient),
		tabs:                   make(map[string]*boundTabRecord),
		openTabs:               make(map[string]*boundTabRecord),
		pending:                make(map[string]*pendingBrowserRequest),
	}
}

// OnBrowserSettingsChanged 实现 config.BrowserSettingsHook：
// 当 settings.browser.browser_use_enabled 关闭时，立即中止全部在途指令并向桌面端撤销受控租约。
func (h *ClientBridgeHub) OnBrowserSettingsChanged(ctx context.Context) {
	if h == nil || h.isBrowserUseEnabled(ctx) {
		return
	}
	h.RevokeAll(ctx, "settings_disabled")
}

// AttachStream 接管一条 BrowserService.AttachBrowserClient 双向流直至对端断开或 ctx 取消。
func (h *ClientBridgeHub) AttachStream(stream corev1.BrowserService_AttachBrowserClientServer) error {
	if stream == nil {
		return fmt.Errorf("%w: stream is nil", contracts.ErrInvalidArgument)
	}
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	hello := first.GetHello()
	if hello == nil || strings.TrimSpace(hello.GetClientId()) == "" {
		return fmt.Errorf("%w: first frame must be BrowserClientHello with client_id", contracts.ErrInvalidArgument)
	}
	clientID := strings.TrimSpace(hello.GetClientId())
	kind := strings.TrimSpace(hello.GetClientKind())
	if kind == "" {
		kind = "desktop_electron"
	}
	gen := hello.GetConnectionGeneration()
	if gen == 0 {
		gen = uint64(time.Now().UnixNano())
	}

	client := &attachedBrowserClient{
		clientID:             clientID,
		clientKind:           kind,
		connectionGeneration: gen,
		capabilities:         append([]string(nil), hello.GetCapabilities()...),
		maxSurfaces:          hello.GetMaxSurfaces(),
		activeSessionID:      strings.TrimSpace(hello.GetActiveSessionId()),
		sendCh:               make(chan *corev1.BrowserDaemonFrame, clientSendQueueCapacity),
		doneCh:               make(chan struct{}),
	}

	h.registerClient(client, hello.GetInitialTabs())
	defer h.unregisterClient(client)

	// 单写协程：唯一允许调用 stream.Send 的执行单元。
	writeErrCh := make(chan error, 1)
	go func() {
		for {
			select {
			case <-client.doneCh:
				writeErrCh <- nil
				return
			case <-stream.Context().Done():
				writeErrCh <- stream.Context().Err()
				return
			case frame := <-client.sendCh:
				if frame == nil {
					continue
				}
				if sendErr := stream.Send(frame); sendErr != nil {
					writeErrCh <- sendErr
					return
				}
			}
		}
	}()

	// 独立读循环。
	for {
		frame, recvErr := stream.Recv()
		if recvErr != nil {
			client.close()
			<-writeErrCh
			return recvErr
		}
		h.handleClientFrame(client, frame)
	}
}

// ExecuteCommand 实现 [contracts.BrowserBackend]，向匹配的在线桌面端下发原子浏览器指令并等待回执。
func (h *ClientBridgeHub) ExecuteCommand(ctx context.Context, req contracts.BrowserCommandRequest) (contracts.BrowserCommandResponse, error) {
	if !h.isBrowserUseEnabled(ctx) {
		return contracts.BrowserCommandResponse{}, contracts.ErrBrowserUseDisabled
	}
	sessionID := strings.TrimSpace(req.SessionID)
	if sessionID == "" {
		return contracts.BrowserCommandResponse{}, fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}
	action := strings.TrimSpace(req.Action)
	if action == "" {
		return contracts.BrowserCommandResponse{}, fmt.Errorf("%w: action is required", contracts.ErrInvalidArgument)
	}
	if strings.TrimSpace(req.RequestID) == "" {
		req.RequestID = "bcmd_" + uuid.NewString()
	}

	client, resolvedTabID, expectedEpoch, err := h.resolveTargetClient(sessionID, strings.TrimSpace(req.TabID), action)
	if err != nil {
		return contracts.BrowserCommandResponse{}, err
	}
	if req.TabID == "" && resolvedTabID != "" {
		req.TabID = resolvedTabID
	}
	if req.ExpectedControlEpoch == 0 && expectedEpoch > 0 {
		req.ExpectedControlEpoch = expectedEpoch
	}

	isUnboundedWait := action == "temporary_release"
	var (
		callCtx   context.Context
		cancel    context.CancelFunc
		timeoutMs uint32
	)
	if isUnboundedWait {
		// temporary_release 在对话回合未结束期间持续等待用户完成操作，不设 30s 短超时上限。
		callCtx, cancel = context.WithCancel(ctx)
		timeoutMs = 0
	} else {
		timeout := defaultBrowserCmdTimeout
		if req.TimeoutMs > 0 {
			timeout = time.Duration(req.TimeoutMs) * time.Millisecond
		}
		callCtx, cancel = context.WithTimeout(ctx, timeout)
		timeoutMs = uint32(timeout.Milliseconds())
	}
	defer cancel()

	pending := &pendingBrowserRequest{
		clientID:             client.clientID,
		connectionGeneration: client.connectionGeneration,
		sessionID:            sessionID,
		tabID:                strings.TrimSpace(req.TabID),
		respCh:               make(chan contracts.BrowserCommandResponse, 1),
	}

	var awakenedBinding *contracts.BrowserTabBinding
	h.mu.Lock()
	h.pending[req.RequestID] = pending
	if action != "open" && action != "list_tabs" && action != "close_tab" && action != "temporary_release" && strings.TrimSpace(req.TabID) != "" {
		if rec, ok := h.tabs[sessionTabMapKey(sessionID, req.TabID)]; ok &&
			rec.binding.OwnerSessionID == sessionID &&
			(rec.binding.ControlState == contracts.BrowserControlStateAgentStandby || isTempReleasedBinding(rec.binding)) {
			rec.binding.ControlState = contracts.BrowserControlStateAgentControlled
			rec.binding.PauseReason = ""
			cp := rec.binding
			awakenedBinding = &cp
		}
	}
	h.mu.Unlock()
	if awakenedBinding != nil {
		h.emitTabNotice(*awakenedBinding)
	}
	defer func() {
		h.mu.Lock()
		delete(h.pending, req.RequestID)
		h.mu.Unlock()
	}()

	frame := &corev1.BrowserDaemonFrame{
		Payload: &corev1.BrowserDaemonFrame_CommandRequest{
			CommandRequest: &corev1.BrowserCommandRequest{
				RequestId:            req.RequestID,
				SessionId:            sessionID,
				TabId:                strings.TrimSpace(req.TabID),
				Action:               action,
				PayloadJson:          req.PayloadJSON,
				TimeoutMs:            timeoutMs,
				ExpectedControlEpoch: req.ExpectedControlEpoch,
			},
		},
	}
	if !client.enqueue(frame) {
		return contracts.BrowserCommandResponse{}, contracts.ErrBrowserClientUnavailable
	}

	select {
	case resp := <-pending.respCh:
		if !resp.OK {
			return resp, mapBrowserErrorCode(resp.ErrorCode, resp.ErrorMessage)
		}
		return resp, nil
	case <-client.doneCh:
		return contracts.BrowserCommandResponse{}, contracts.ErrBrowserClientUnavailable
	case <-callCtx.Done():
		reason := "caller_cancelled"
		if errors.Is(callCtx.Err(), context.DeadlineExceeded) {
			reason = "timeout"
		}
		_ = client.enqueue(&corev1.BrowserDaemonFrame{
			Payload: &corev1.BrowserDaemonFrame_CancelCommand{
				CancelCommand: &corev1.CancelBrowserCommand{
					RequestId: req.RequestID,
					Reason:    reason,
				},
			},
		})
		return contracts.BrowserCommandResponse{}, callCtx.Err()
	}
}

// Status 返回指定会话视角下的在线桌面端可用性、总开关及已绑定标签列表。
func (h *ClientBridgeHub) Status(ctx context.Context, sessionID string) contracts.BrowserControlStatusSummary {
	sessionID = strings.TrimSpace(sessionID)
	h.mu.RLock()
	desktopAvailable := false
	for _, c := range h.clients {
		if c.clientKind == "desktop_electron" {
			desktopAvailable = true
			break
		}
	}
	var sessionTabs []contracts.BrowserTabBinding
	for _, rec := range h.tabs {
		if sessionID == "" || rec.binding.OwnerSessionID == sessionID {
			sessionTabs = append(sessionTabs, rec.binding)
		}
	}
	h.mu.RUnlock()

	return contracts.BrowserControlStatusSummary{
		DesktopClientAvailable: desktopAvailable,
		BrowserUseEnabled:      h.isBrowserUseEnabled(ctx),
		FullCDPEnabled:         h.isFullCDPEnabled(ctx),
		SessionTabs:            sessionTabs,
	}
}

// UpdateTabControl 向持有目标标签页的桌面端下发暂停/恢复/收回指令（移交由桌面端本机发起并经 tab_state_changed 上报）。
func (h *ClientBridgeHub) UpdateTabControl(ctx context.Context, sessionID, tabID, action string) (contracts.BrowserTabBinding, error) {
	sessionID = strings.TrimSpace(sessionID)
	tabID = strings.TrimSpace(tabID)
	action = strings.ToLower(strings.TrimSpace(action))
	if sessionID == "" || tabID == "" {
		return contracts.BrowserTabBinding{}, fmt.Errorf("%w: session_id and tab_id are required", contracts.ErrInvalidArgument)
	}
	switch action {
	case "pause", "resume", "reclaim", "standby":
	case "handoff":
		return contracts.BrowserTabBinding{}, fmt.Errorf("%w: manual tab handoff must be initiated locally on the desktop window", contracts.ErrPermissionDenied)
	default:
		return contracts.BrowserTabBinding{}, fmt.Errorf("%w: unsupported browser tab action %q", contracts.ErrInvalidArgument, action)
	}

	h.mu.Lock()
	tabKey := sessionTabMapKey(sessionID, tabID)
	rec, ok := h.tabs[tabKey]
	if !ok || rec.binding.OwnerSessionID != sessionID {
		h.mu.Unlock()
		return contracts.BrowserTabBinding{}, contracts.ErrBrowserTabNotFound
	}
	client := h.clients[rec.clientID]
	if client == nil || client.connectionGeneration != rec.connectionGeneration {
		h.mu.Unlock()
		return contracts.BrowserTabBinding{}, contracts.ErrBrowserClientUnavailable
	}
	prevBinding := rec.binding
	var cancelReqIDs []string
	switch action {
	case "pause":
		rec.binding.ControlState = contracts.BrowserControlStatePausedByHuman
		rec.binding.ControlEpoch++
		rec.binding.PauseReason = "paused_by_user"
	case "resume":
		rec.binding.ControlState = contracts.BrowserControlStateAgentControlled
		rec.binding.ControlEpoch++
		rec.binding.PauseReason = ""
	case "standby":
		if rec.binding.ControlState == contracts.BrowserControlStateAgentControlled {
			rec.binding.ControlState = contracts.BrowserControlStateAgentStandby
			rec.binding.PauseReason = "turn_settled"
		}
	case "reclaim":
		rec.binding.ControlState = contracts.BrowserControlStateIdle
		rec.binding.ControlEpoch++
		rec.binding.PauseReason = "reclaimed"
		delete(h.tabs, tabKey)
	}
	if action == "pause" || action == "reclaim" {
		for reqID, p := range h.pending {
			if p.sessionID == sessionID && (p.tabID == tabID || p.tabID == "") && p.clientID == client.clientID {
				cancelReqIDs = append(cancelReqIDs, reqID)
			}
		}
	}
	updated := rec.binding
	h.mu.Unlock()

	if !client.enqueue(&corev1.BrowserDaemonFrame{
		Payload: &corev1.BrowserDaemonFrame_ControlDirective{
			ControlDirective: &corev1.UpdateBrowserTabControlRequest{
				SessionId: sessionID,
				TabId:     tabID,
				Action:    action,
			},
		},
	}) {
		// 下发失败时回滚乐观状态变更，避免 Daemon 与桌面端失步。
		h.mu.Lock()
		if action == "reclaim" {
			h.tabs[tabKey] = &boundTabRecord{
				clientID:             rec.clientID,
				connectionGeneration: rec.connectionGeneration,
				binding:              prevBinding,
			}
		} else if cur, exists := h.tabs[tabKey]; exists && cur == rec {
			cur.binding = prevBinding
		}
		h.mu.Unlock()
		return contracts.BrowserTabBinding{}, contracts.ErrBrowserClientUnavailable
	}
	for _, reqID := range cancelReqIDs {
		_ = client.enqueue(&corev1.BrowserDaemonFrame{
			Payload: &corev1.BrowserDaemonFrame_CancelCommand{
				CancelCommand: &corev1.CancelBrowserCommand{
					RequestId: reqID,
					Reason:    "tab_" + action,
				},
			},
		})
	}
	h.emitTabNotice(updated)
	return updated, nil
}

// StandbySession 在单轮对话结束或中断时，将该会话名下无在途指令且处于活跃受控态（agent_controlled）的标签页
// 降级为灰色待命锁定态（agent_standby），保留会话归属与页面输入屏蔽。
func (h *ClientBridgeHub) StandbySession(_ context.Context, sessionID, reason string) {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return
	}
	reason = strings.TrimSpace(reason)
	if reason == "" {
		reason = "turn_settled"
	}
	type standbyItem struct {
		client  *attachedBrowserClient
		binding contracts.BrowserTabBinding
	}
	var items []standbyItem

	h.mu.Lock()
	busyTabs := make(map[string]bool)
	sessionHasWildcardPending := false
	for _, p := range h.pending {
		if p.sessionID == sessionID {
			if p.tabID == "" {
				sessionHasWildcardPending = true
			} else {
				busyTabs[p.tabID] = true
			}
		}
	}
	if !sessionHasWildcardPending {
		for _, rec := range h.tabs {
			if rec.binding.OwnerSessionID != sessionID {
				continue
			}
			if rec.binding.ControlState != contracts.BrowserControlStateAgentControlled {
				continue
			}
			if busyTabs[rec.binding.TabID] {
				continue
			}
			c := h.clients[rec.clientID]
			if c == nil || c.connectionGeneration != rec.connectionGeneration {
				continue
			}
			rec.binding.ControlState = contracts.BrowserControlStateAgentStandby
			rec.binding.PauseReason = reason
			items = append(items, standbyItem{client: c, binding: rec.binding})
		}
	}
	h.mu.Unlock()

	for _, it := range items {
		_ = it.client.enqueue(&corev1.BrowserDaemonFrame{
			Payload: &corev1.BrowserDaemonFrame_ControlDirective{
				ControlDirective: &corev1.UpdateBrowserTabControlRequest{
					SessionId: sessionID,
					TabId:     it.binding.TabID,
					Action:    "standby",
				},
			},
		})
		h.emitTabNotice(it.binding)
	}
}

// ReleaseSession 在会话删除或归档时释放该会话名下的全部受控标签页并通知桌面端解除附着。
func (h *ClientBridgeHub) ReleaseSession(_ context.Context, sessionID string) {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return
	}
	type releaseCancel struct {
		client *attachedBrowserClient
		reqID  string
	}
	type releaseItem struct {
		client  *attachedBrowserClient
		binding contracts.BrowserTabBinding
	}
	var cancels []releaseCancel
	var items []releaseItem

	h.mu.Lock()
	for reqID, p := range h.pending {
		if p.sessionID == sessionID {
			delete(h.pending, reqID)
			if c := h.clients[p.clientID]; c != nil && c.connectionGeneration == p.connectionGeneration {
				cancels = append(cancels, releaseCancel{client: c, reqID: reqID})
			}
			select {
			case p.respCh <- contracts.BrowserCommandResponse{
				RequestID:    reqID,
				OK:           false,
				ErrorCode:    "TAB_NOT_FOUND",
				ErrorMessage: "session released",
			}:
			default:
			}
		}
	}
	for tabKey, rec := range h.tabs {
		if rec.binding.OwnerSessionID != sessionID {
			continue
		}
		delete(h.tabs, tabKey)
		if c := h.clients[rec.clientID]; c != nil {
			items = append(items, releaseItem{client: c, binding: rec.binding})
		}
	}
	for tabKey, rec := range h.openTabs {
		if rec.binding.OwnerSessionID == sessionID {
			delete(h.openTabs, tabKey)
		}
	}
	h.mu.Unlock()

	for _, c := range cancels {
		_ = c.client.enqueue(&corev1.BrowserDaemonFrame{
			Payload: &corev1.BrowserDaemonFrame_CancelCommand{
				CancelCommand: &corev1.CancelBrowserCommand{
					RequestId: c.reqID,
					Reason:    "session_released",
				},
			},
		})
	}

	for _, it := range items {
		_ = it.client.enqueue(&corev1.BrowserDaemonFrame{
			Payload: &corev1.BrowserDaemonFrame_ControlDirective{
				ControlDirective: &corev1.UpdateBrowserTabControlRequest{
					SessionId: sessionID,
					TabId:     it.binding.TabID,
					Action:    "reclaim",
				},
			},
		})
		it.binding.ControlState = contracts.BrowserControlStateIdle
		it.binding.PauseReason = "session_released"
		h.emitTabNotice(it.binding)
	}
}

// RevokeAll 在全局开关关闭时取消所有在途指令并向全部在线桌面端下发解除绑定。
func (h *ClientBridgeHub) RevokeAll(_ context.Context, reason string) {
	if strings.TrimSpace(reason) == "" {
		reason = "settings_disabled"
	}
	type cancelItem struct {
		client *attachedBrowserClient
		reqID  string
	}
	type reclaimItem struct {
		client  *attachedBrowserClient
		binding contracts.BrowserTabBinding
	}
	var cancels []cancelItem
	var reclaims []reclaimItem

	h.mu.Lock()
	for reqID, p := range h.pending {
		delete(h.pending, reqID)
		if c := h.clients[p.clientID]; c != nil {
			cancels = append(cancels, cancelItem{client: c, reqID: reqID})
		}
		select {
		case p.respCh <- contracts.BrowserCommandResponse{
			RequestID:    reqID,
			OK:           false,
			ErrorCode:    "BROWSER_USE_DISABLED",
			ErrorMessage: "browser use disabled",
		}:
		default:
		}
	}
	for tabID, rec := range h.tabs {
		delete(h.tabs, tabID)
		if c := h.clients[rec.clientID]; c != nil {
			reclaims = append(reclaims, reclaimItem{client: c, binding: rec.binding})
		}
	}
	h.mu.Unlock()

	for _, c := range cancels {
		_ = c.client.enqueue(&corev1.BrowserDaemonFrame{
			Payload: &corev1.BrowserDaemonFrame_CancelCommand{
				CancelCommand: &corev1.CancelBrowserCommand{
					RequestId: c.reqID,
					Reason:    reason,
				},
			},
		})
	}
	for _, r := range reclaims {
		_ = r.client.enqueue(&corev1.BrowserDaemonFrame{
			Payload: &corev1.BrowserDaemonFrame_ControlDirective{
				ControlDirective: &corev1.UpdateBrowserTabControlRequest{
					SessionId: r.binding.OwnerSessionID,
					TabId:     r.binding.TabID,
					Action:    "reclaim",
				},
			},
		})
		r.binding.ControlState = contracts.BrowserControlStateIdle
		r.binding.PauseReason = reason
		h.emitTabNotice(r.binding)
	}
}

// ResolveBindingForSession 在审批发起前解析并冻结当前会话目标标签页的精确绑定快照（支持显式或唯一隐式 tab_id，含已打开的空闲标签）。
func (h *ClientBridgeHub) ResolveBindingForSession(sessionID, tabID string) (contracts.BrowserTabBinding, error) {
	sessionID = strings.TrimSpace(sessionID)
	tabID = strings.TrimSpace(tabID)
	h.mu.RLock()
	defer h.mu.RUnlock()

	if tabID != "" {
		tabKey := sessionTabMapKey(sessionID, tabID)
		if rec, ok := h.tabs[tabKey]; ok && rec.binding.OwnerSessionID == sessionID {
			if rec.binding.ControlState == contracts.BrowserControlStatePausedByHuman && !isTempReleasedBinding(rec.binding) {
				return contracts.BrowserTabBinding{}, contracts.ErrBrowserPausedByHuman
			}
			if rec.binding.ControlState == contracts.BrowserControlStatePausedByDevTool {
				return contracts.BrowserTabBinding{}, contracts.ErrBrowserDevToolsAttached
			}
			if !isAgentOwnedOrTempReleased(rec.binding) {
				return contracts.BrowserTabBinding{}, contracts.ErrBrowserTabNotFound
			}
			return rec.binding, nil
		}
		if rec, ok := h.openTabs[tabKey]; ok && rec.binding.OwnerSessionID == sessionID {
			if c := h.clients[rec.clientID]; c != nil && c.connectionGeneration == rec.connectionGeneration {
				return rec.binding, nil
			}
			return contracts.BrowserTabBinding{}, contracts.ErrBrowserClientUnavailable
		}
		return contracts.BrowserTabBinding{}, contracts.ErrBrowserTabNotFound
	}

	var matched []contracts.BrowserTabBinding
	for _, rec := range h.tabs {
		if rec.binding.OwnerSessionID != sessionID {
			continue
		}
		if isAgentOwnedOrTempReleased(rec.binding) {
			if c := h.clients[rec.clientID]; c != nil && c.connectionGeneration == rec.connectionGeneration {
				matched = append(matched, rec.binding)
			}
		}
	}
	if len(matched) == 1 {
		return matched[0], nil
	}
	if len(matched) > 1 {
		return contracts.BrowserTabBinding{}, fmt.Errorf("%w: session has multiple controlled tabs; specify tab_id explicitly", contracts.ErrInvalidArgument)
	}
	var openMatched []contracts.BrowserTabBinding
	for _, rec := range h.openTabs {
		if rec.binding.OwnerSessionID != sessionID {
			continue
		}
		if c := h.clients[rec.clientID]; c != nil && c.connectionGeneration == rec.connectionGeneration {
			openMatched = append(openMatched, rec.binding)
		}
	}
	if len(openMatched) == 1 {
		return openMatched[0], nil
	}
	if len(openMatched) > 1 {
		return contracts.BrowserTabBinding{}, fmt.Errorf("%w: session has multiple open tabs; call verdor_browser_list_tabs and specify tab_id explicitly", contracts.ErrInvalidArgument)
	}
	return contracts.BrowserTabBinding{}, contracts.ErrBrowserTabNotFound
}

// VerifyBindingSnapshot 在审批通过后强一致性复核目标标签页归属、控制代次与所在主机是否未发生漂移。
func (h *ClientBridgeHub) VerifyBindingSnapshot(sessionID, tabID string, expectedEpoch uint64, expectedHost string) error {
	sessionID = strings.TrimSpace(sessionID)
	tabID = strings.TrimSpace(tabID)
	expectedHost = strings.TrimSpace(expectedHost)
	if tabID == "" {
		return contracts.ErrBrowserTabNotFound
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	tabKey := sessionTabMapKey(sessionID, tabID)
	rec, ok := h.tabs[tabKey]
	if ok && rec.binding.OwnerSessionID == sessionID {
		if isTempReleasedBinding(rec.binding) {
			if expectedEpoch > 0 && rec.binding.ControlEpoch != expectedEpoch {
				return contracts.ErrBrowserPausedByHuman
			}
			return nil
		}
		if rec.binding.ControlState == contracts.BrowserControlStatePausedByHuman {
			return contracts.ErrBrowserPausedByHuman
		}
		if rec.binding.ControlState == contracts.BrowserControlStatePausedByDevTool {
			return contracts.ErrBrowserDevToolsAttached
		}
		if !isAgentOwnedState(rec.binding.ControlState) {
			return contracts.ErrBrowserTabNotFound
		}
		if expectedEpoch > 0 && rec.binding.ControlEpoch != expectedEpoch {
			return contracts.ErrBrowserPausedByHuman
		}
		if expectedHost != "" && !strings.EqualFold(strings.TrimSpace(rec.binding.DisplayHost), expectedHost) {
			return contracts.ErrBrowserPausedByHuman
		}
		return nil
	}
	if openRec, openOK := h.openTabs[tabKey]; openOK && openRec.binding.OwnerSessionID == sessionID {
		if expectedEpoch > 0 {
			return contracts.ErrBrowserPausedByHuman
		}
		if expectedHost != "" && !strings.EqualFold(strings.TrimSpace(openRec.binding.DisplayHost), expectedHost) {
			return contracts.ErrBrowserPausedByHuman
		}
		return nil
	}
	return contracts.ErrBrowserTabNotFound
}

// VerifyBindingForSession 校验指定会话是否仍拥有目标 tab_id 的有效受控绑定及控制代次（兼容薄封装）。
func (h *ClientBridgeHub) VerifyBindingForSession(sessionID, tabID string, expectedEpoch uint64) error {
	return h.VerifyBindingSnapshot(sessionID, tabID, expectedEpoch, "")
}

// ==============================
// 私有连接注册、消息处理与客户端仲裁
// ==============================

func (h *ClientBridgeHub) registerClient(client *attachedBrowserClient, initialTabs []*corev1.BrowserTabBinding) {
	h.mu.Lock()
	prev := h.clients[client.clientID]
	if prev != nil && client.connectionGeneration > prev.connectionGeneration && len(initialTabs) > 0 {
		// 热切流无损交接（design/0082）：先在新代次下原子迁移/刷新 tabs 与 openTabs 并替换客户端句柄，
		// 再清理旧代次残留并关闭旧流，杜绝切链瞬间产生 TAB_NOT_FOUND 或 CLIENT_DISCONNECTED。
		h.clients[client.clientID] = client
		h.applyTabSnapshotLocked(client, initialTabs)
		h.cleanupClientStateLocked(prev)
		prev.close()
		h.mu.Unlock()
		return
	}
	if prev != nil {
		prev.close()
		h.cleanupClientStateLocked(prev)
	}
	h.clients[client.clientID] = client
	if len(initialTabs) > 0 {
		h.applyTabSnapshotLocked(client, initialTabs)
	}
	h.mu.Unlock()
}

func (h *ClientBridgeHub) applyTabSnapshotLocked(client *attachedBrowserClient, tabs []*corev1.BrowserTabBinding) {
	reportedControlled := make(map[string]struct{}, len(tabs))
	reportedOpen := make(map[string]struct{}, len(tabs))
	for _, tb := range tabs {
		if tb == nil || strings.TrimSpace(tb.GetTabId()) == "" {
			continue
		}
		binding := protoToBinding(tb)
		if binding.OwnerSessionID == "" {
			continue
		}
		tabKey := sessionTabMapKey(binding.OwnerSessionID, binding.TabID)
		if binding.ControlState == contracts.BrowserControlStateIdle {
			if existing, ok := h.openTabs[tabKey]; ok && existing.clientID != client.clientID {
				continue
			}
			reportedOpen[tabKey] = struct{}{}
			h.openTabs[tabKey] = &boundTabRecord{
				clientID:             client.clientID,
				connectionGeneration: client.connectionGeneration,
				binding:              binding,
			}
			continue
		}
		if existing, ok := h.tabs[tabKey]; ok && existing.clientID != client.clientID {
			continue
		} else if ok && binding.ControlEpoch < existing.binding.ControlEpoch {
			// 保留更高控制代次，同时将归属代次平滑升迁至当前新连接，防止旧连接退场清理误删。
			existing.connectionGeneration = client.connectionGeneration
			reportedControlled[tabKey] = struct{}{}
			delete(h.openTabs, tabKey)
			continue
		}
		reportedControlled[tabKey] = struct{}{}
		delete(h.openTabs, tabKey)
		h.tabs[tabKey] = &boundTabRecord{
			clientID:             client.clientID,
			connectionGeneration: client.connectionGeneration,
			binding:              binding,
		}
	}
	for tabKey, rec := range h.tabs {
		if rec.clientID == client.clientID && rec.connectionGeneration == client.connectionGeneration {
			if _, stillAlive := reportedControlled[tabKey]; !stillAlive {
				delete(h.tabs, tabKey)
			}
		}
	}
	for tabKey, rec := range h.openTabs {
		if rec.clientID == client.clientID && rec.connectionGeneration == client.connectionGeneration {
			if _, stillAlive := reportedOpen[tabKey]; !stillAlive {
				delete(h.openTabs, tabKey)
			}
		}
	}
}

func (h *ClientBridgeHub) unregisterClient(client *attachedBrowserClient) {
	client.close()
	h.mu.Lock()
	if cur := h.clients[client.clientID]; cur == client {
		delete(h.clients, client.clientID)
	}
	h.cleanupClientStateLocked(client)
	h.mu.Unlock()
}

func (h *ClientBridgeHub) cleanupClientStateLocked(client *attachedBrowserClient) {
	for tabKey, rec := range h.tabs {
		if rec.clientID == client.clientID && rec.connectionGeneration == client.connectionGeneration {
			delete(h.tabs, tabKey)
		}
	}
	for tabKey, rec := range h.openTabs {
		if rec.clientID == client.clientID && rec.connectionGeneration == client.connectionGeneration {
			delete(h.openTabs, tabKey)
		}
	}
	for reqID, p := range h.pending {
		if p.clientID == client.clientID && p.connectionGeneration == client.connectionGeneration {
			delete(h.pending, reqID)
			select {
			case p.respCh <- contracts.BrowserCommandResponse{
				RequestID:    reqID,
				OK:           false,
				ErrorCode:    "CLIENT_DISCONNECTED",
				ErrorMessage: "desktop browser client disconnected",
			}:
			default:
			}
		}
	}
}

func (h *ClientBridgeHub) handleClientFrame(client *attachedBrowserClient, frame *corev1.BrowserClientFrame) {
	if frame == nil {
		return
	}
	h.mu.RLock()
	isCurrent := h.clients[client.clientID] == client
	h.mu.RUnlock()
	if !isCurrent {
		return
	}

	switch p := frame.GetPayload().(type) {
	case *corev1.BrowserClientFrame_Heartbeat:
		hb := p.Heartbeat
		if hb == nil {
			return
		}
		if hb.GetConnectionGeneration() > 0 && hb.GetConnectionGeneration() != client.connectionGeneration {
			return
		}
		h.mu.Lock()
		if h.clients[client.clientID] != client {
			h.mu.Unlock()
			return
		}
		client.activeSessionID = strings.TrimSpace(hb.GetActiveSessionId())
		// 按心跳快照对账本客户端名下的受控标签与已打开空闲标签，支持重连后恢复且绝不越权修改其他客户端标签。
		h.applyTabSnapshotLocked(client, hb.GetTabs())
		h.mu.Unlock()
	case *corev1.BrowserClientFrame_TabStateChanged:
		tb := p.TabStateChanged
		if tb == nil || strings.TrimSpace(tb.GetTabId()) == "" {
			return
		}
		binding := protoToBinding(tb)
		completedReason, isTempReleaseCompleted := contracts.ExtractBrowserTempReleaseCompletedReason(binding.PauseReason)
		if isTempReleaseCompleted {
			binding.PauseReason = ""
		}
		var (
			shouldEmit             bool
			triggerPostTurnResume  bool
			onCompletedCallback    func(sessionID, tabID, displayHost, title, reason string)
		)
		h.mu.Lock()
		if h.clients[client.clientID] != client {
			h.mu.Unlock()
			return
		}
		tabKey := sessionTabMapKey(binding.OwnerSessionID, binding.TabID)
		existing, exists := h.tabs[tabKey]
		if exists && existing.clientID != client.clientID {
			h.mu.Unlock()
			return
		}
		if exists && existing.connectionGeneration == client.connectionGeneration && binding.ControlEpoch < existing.binding.ControlEpoch {
			h.mu.Unlock()
			return
		}
		if binding.ControlState == contracts.BrowserControlStateIdle || binding.OwnerSessionID == "" {
			if exists {
				delete(h.tabs, tabKey)
			}
			if binding.OwnerSessionID == "" || binding.PauseReason == "surface_destroyed" || binding.PauseReason == "closed_by_agent" || binding.PauseReason == "lru_evicted" {
				delete(h.openTabs, tabKey)
			} else if binding.HandedOffFromUser || binding.DisplayHost != "" {
				// 取消控制后标签仍停留在桌面浏览器中，回归空闲可选集合供 AI 下次按需挑选。
				idleBinding := binding
				idleBinding.ControlState = contracts.BrowserControlStateIdle
				idleBinding.ControlEpoch = 0
				idleBinding.PauseReason = ""
				h.openTabs[tabKey] = &boundTabRecord{
					clientID:             client.clientID,
					connectionGeneration: client.connectionGeneration,
					binding:              idleBinding,
				}
			}
			shouldEmit = true
		} else {
			delete(h.openTabs, tabKey)
			h.tabs[tabKey] = &boundTabRecord{
				clientID:             client.clientID,
				connectionGeneration: client.connectionGeneration,
				binding:              binding,
			}
			shouldEmit = true
			if isTempReleaseCompleted && binding.OwnerSessionID != "" && h.onTempReleaseCompleted != nil {
				hasInflight := false
				for _, pend := range h.pending {
					if pend.sessionID == binding.OwnerSessionID && (pend.tabID == "" || pend.tabID == binding.TabID) {
						hasInflight = true
						break
					}
				}
				if !hasInflight {
					triggerPostTurnResume = true
					onCompletedCallback = h.onTempReleaseCompleted
				}
			}
		}
		h.mu.Unlock()
		if shouldEmit {
			h.emitTabNotice(binding)
		}
		if triggerPostTurnResume && onCompletedCallback != nil {
			go onCompletedCallback(binding.OwnerSessionID, binding.TabID, binding.DisplayHost, binding.Title, completedReason)
		}
	case *corev1.BrowserClientFrame_CommandResponse:
		cr := p.CommandResponse
		if cr == nil || strings.TrimSpace(cr.GetRequestId()) == "" {
			return
		}
		h.mu.RLock()
		pending := h.pending[cr.GetRequestId()]
		h.mu.RUnlock()
		if pending == nil || pending.clientID != client.clientID || pending.connectionGeneration != client.connectionGeneration {
			return
		}
		select {
		case pending.respCh <- contracts.BrowserCommandResponse{
			RequestID:    cr.GetRequestId(),
			OK:           cr.GetOk(),
			ErrorCode:    cr.GetErrorCode(),
			ErrorMessage: cr.GetErrorMessage(),
			ResultJSON:   cr.GetResultJson(),
			ImagePNG:     cr.GetImagePng(),
		}:
		default:
		}
	}
}

func (h *ClientBridgeHub) resolveTargetClient(sessionID, tabID, action string) (*attachedBrowserClient, string, uint64, error) {
	h.mu.RLock()
	defer h.mu.RUnlock()

	// 1. 已有 tab_id 动作严格按 (sessionID, tabID) 精确路由（优先受控绑定，其次已打开空闲标签按需自动接管），绝不跨端回落（P0-11）。
	if tabID != "" && action != "list_tabs" {
		tabKey := sessionTabMapKey(sessionID, tabID)
		if rec, ok := h.tabs[tabKey]; ok && rec.binding.OwnerSessionID == sessionID {
			if rec.binding.ControlState == contracts.BrowserControlStatePausedByHuman && !isTempReleasedBinding(rec.binding) {
				return nil, "", 0, contracts.ErrBrowserPausedByHuman
			}
			if rec.binding.ControlState == contracts.BrowserControlStatePausedByDevTool {
				return nil, "", 0, contracts.ErrBrowserDevToolsAttached
			}
			if !isAgentOwnedOrTempReleased(rec.binding) {
				return nil, "", 0, contracts.ErrBrowserTabNotFound
			}
			client := h.clients[rec.clientID]
			if client == nil || client.connectionGeneration != rec.connectionGeneration {
				return nil, "", 0, contracts.ErrBrowserClientUnavailable
			}
			expected := rec.binding.ControlEpoch
			if isTempReleasedBinding(rec.binding) {
				// 临时释放态在桌面端自动重附着时会递增 controlEpoch，此处不锁死旧代次以允许桌面端无缝接管。
				expected = 0
			}
			return client, tabID, expected, nil
		}
		if rec, ok := h.openTabs[tabKey]; ok && rec.binding.OwnerSessionID == sessionID {
			client := h.clients[rec.clientID]
			if client == nil || client.connectionGeneration != rec.connectionGeneration {
				return nil, "", 0, contracts.ErrBrowserClientUnavailable
			}
			return client, tabID, 0, nil
		}
		return nil, "", 0, contracts.ErrBrowserTabNotFound
	}

	// 2. 未指定 tab_id 且非 open / list_tabs 动作：
	//    优先匹配本会话唯一受控标签；若无受控标签则回落匹配本会话唯一已打开空闲标签，多标签时要求显式指定 tab_id。
	if action != "open" && action != "list_tabs" {
		var matched []*boundTabRecord
		var matchedClients []*attachedBrowserClient
		for _, rec := range h.tabs {
			if rec.binding.OwnerSessionID != sessionID {
				continue
			}
			c := h.clients[rec.clientID]
			if c == nil || c.connectionGeneration != rec.connectionGeneration {
				continue
			}
			matched = append(matched, rec)
			matchedClients = append(matchedClients, c)
		}
		if len(matched) == 1 {
			rec := matched[0]
			if rec.binding.ControlState == contracts.BrowserControlStatePausedByHuman && !isTempReleasedBinding(rec.binding) {
				return nil, "", 0, contracts.ErrBrowserPausedByHuman
			}
			if rec.binding.ControlState == contracts.BrowserControlStatePausedByDevTool {
				return nil, "", 0, contracts.ErrBrowserDevToolsAttached
			}
			if !isAgentOwnedOrTempReleased(rec.binding) {
				return nil, "", 0, contracts.ErrBrowserTabNotFound
			}
			expected := rec.binding.ControlEpoch
			if isTempReleasedBinding(rec.binding) {
				expected = 0
			}
			return matchedClients[0], rec.binding.TabID, expected, nil
		}
		if len(matched) > 1 {
			return nil, "", 0, fmt.Errorf("%w: multiple controlled tabs belong to this session; please pass tab_id", contracts.ErrInvalidArgument)
		}

		var openMatched []*boundTabRecord
		var openClients []*attachedBrowserClient
		for _, rec := range h.openTabs {
			if rec.binding.OwnerSessionID != sessionID {
				continue
			}
			c := h.clients[rec.clientID]
			if c == nil || c.connectionGeneration != rec.connectionGeneration {
				continue
			}
			openMatched = append(openMatched, rec)
			openClients = append(openClients, c)
		}
		if len(openMatched) == 1 {
			return openClients[0], openMatched[0].binding.TabID, 0, nil
		}
		if len(openMatched) > 1 {
			return nil, "", 0, fmt.Errorf("%w: multiple open tabs belong to this session; call verdor_browser_list_tabs and pass tab_id", contracts.ErrInvalidArgument)
		}
		return nil, "", 0, contracts.ErrBrowserTabNotFound
	}

	// 3. open / list_tabs 动作：优先沿用本会话所在客户端（含受控或已打开标签） -> 按 active_session_id 匹配 -> 唯一在线 desktop_electron 客户端。
	var ownedClients []*attachedBrowserClient
	seenOwned := make(map[string]struct{})
	collectOwned := func(source map[string]*boundTabRecord) {
		for _, rec := range source {
			if rec.binding.OwnerSessionID != sessionID {
				continue
			}
			if c := h.clients[rec.clientID]; c != nil && c.connectionGeneration == rec.connectionGeneration {
				if _, dup := seenOwned[c.clientID]; !dup {
					seenOwned[c.clientID] = struct{}{}
					ownedClients = append(ownedClients, c)
				}
			}
		}
	}
	collectOwned(h.tabs)
	collectOwned(h.openTabs)
	if len(ownedClients) == 1 {
		return ownedClients[0], "", 0, nil
	}

	var activeMatches []*attachedBrowserClient
	var desktopClients []*attachedBrowserClient
	for _, c := range h.clients {
		if c.clientKind != "desktop_electron" {
			continue
		}
		desktopClients = append(desktopClients, c)
		if c.activeSessionID == sessionID {
			activeMatches = append(activeMatches, c)
		}
	}
	if len(activeMatches) == 1 {
		return activeMatches[0], "", 0, nil
	}
	if len(activeMatches) > 1 {
		return nil, "", 0, contracts.ErrBrowserAmbiguousClient
	}
	if len(desktopClients) == 0 {
		return nil, "", 0, contracts.ErrBrowserClientUnavailable
	}
	if len(desktopClients) == 1 {
		return desktopClients[0], "", 0, nil
	}
	return nil, "", 0, contracts.ErrBrowserAmbiguousClient
}

func (h *ClientBridgeHub) isBrowserUseEnabled(ctx context.Context) bool {
	if h.cfgMgr == nil {
		return true
	}
	s, err := h.cfgMgr.Settings(ctx)
	if err != nil {
		return false
	}
	if s == nil {
		return true
	}
	return contracts.ResolveBrowserUseEnabled(s.Browser)
}

func (h *ClientBridgeHub) isFullCDPEnabled(ctx context.Context) bool {
	if h.cfgMgr == nil {
		return false
	}
	s, err := h.cfgMgr.Settings(ctx)
	if err != nil || s == nil {
		return false
	}
	return contracts.ResolveEnableFullCDPAccess(s.Browser)
}

func (h *ClientBridgeHub) emitTabNotice(binding contracts.BrowserTabBinding) {
	if h.publishNotice == nil {
		return
	}
	rev := h.stateRev.Add(1)
	h.publishNotice(&corev1.BrowserControlStateNotice{
		SessionId:     binding.OwnerSessionID,
		TabId:         binding.TabID,
		ControlState:  bindingStateToProto(binding.ControlState),
		ControlEpoch:  binding.ControlEpoch,
		StateRevision: rev,
		DisplayHost:   binding.DisplayHost,
		PauseReason:   binding.PauseReason,
	})
}

func protoToBinding(tb *corev1.BrowserTabBinding) contracts.BrowserTabBinding {
	return contracts.BrowserTabBinding{
		TabID:             strings.TrimSpace(tb.GetTabId()),
		OwnerSessionID:    strings.TrimSpace(tb.GetOwnerSessionId()),
		HandedOffFromUser: tb.GetHandedOffFromUser(),
		ControlState:      protoStateToBinding(tb.GetControlState()),
		ControlEpoch:      tb.GetControlEpoch(),
		DisplayHost:       strings.TrimSpace(tb.GetDisplayHost()),
		Title:             strings.TrimSpace(tb.GetTitle()),
		PauseReason:       strings.TrimSpace(tb.GetPauseReason()),
	}
}

func isAgentOwnedState(st contracts.BrowserControlState) bool {
	return st == contracts.BrowserControlStateAgentControlled ||
		st == contracts.BrowserControlStateAgentStandby
}

func isTempReleasedBinding(b contracts.BrowserTabBinding) bool {
	if b.ControlState != contracts.BrowserControlStatePausedByHuman {
		return false
	}
	_, ok := contracts.ExtractBrowserTempReleaseReason(b.PauseReason)
	return ok
}

func isAgentOwnedOrTempReleased(b contracts.BrowserTabBinding) bool {
	return isAgentOwnedState(b.ControlState) || isTempReleasedBinding(b)
}

func protoStateToBinding(st corev1.BrowserControlState) contracts.BrowserControlState {
	switch st {
	case corev1.BrowserControlState_BROWSER_CONTROL_STATE_AGENT_CONTROLLED:
		return contracts.BrowserControlStateAgentControlled
	case corev1.BrowserControlState_BROWSER_CONTROL_STATE_AGENT_STANDBY:
		return contracts.BrowserControlStateAgentStandby
	case corev1.BrowserControlState_BROWSER_CONTROL_STATE_PAUSED_BY_HUMAN:
		return contracts.BrowserControlStatePausedByHuman
	case corev1.BrowserControlState_BROWSER_CONTROL_STATE_PAUSED_BY_DEVTOOLS:
		return contracts.BrowserControlStatePausedByDevTool
	default:
		return contracts.BrowserControlStateIdle
	}
}

func bindingStateToProto(st contracts.BrowserControlState) corev1.BrowserControlState {
	switch st {
	case contracts.BrowserControlStateAgentControlled:
		return corev1.BrowserControlState_BROWSER_CONTROL_STATE_AGENT_CONTROLLED
	case contracts.BrowserControlStateAgentStandby:
		return corev1.BrowserControlState_BROWSER_CONTROL_STATE_AGENT_STANDBY
	case contracts.BrowserControlStatePausedByHuman:
		return corev1.BrowserControlState_BROWSER_CONTROL_STATE_PAUSED_BY_HUMAN
	case contracts.BrowserControlStatePausedByDevTool:
		return corev1.BrowserControlState_BROWSER_CONTROL_STATE_PAUSED_BY_DEVTOOLS
	default:
		return corev1.BrowserControlState_BROWSER_CONTROL_STATE_IDLE
	}
}

func mapBrowserErrorCode(code, msg string) error {
	switch strings.ToUpper(strings.TrimSpace(code)) {
	case "PAUSED_BY_HUMAN":
		return fmt.Errorf("%w: %s", contracts.ErrBrowserPausedByHuman, msg)
	case "DEVTOOLS_ATTACHED", "PAUSED_BY_DEVTOOLS":
		return fmt.Errorf("%w: %s", contracts.ErrBrowserDevToolsAttached, msg)
	case "PERMISSION_DENIED":
		return fmt.Errorf("%w: %s", contracts.ErrPermissionDenied, msg)
	case "STALE_REF":
		return fmt.Errorf("%w: %s", contracts.ErrBrowserStaleRef, msg)
	case "DIALOG_OPEN":
		return fmt.Errorf("%w: %s", contracts.ErrBrowserDialogOpen, msg)
	case "TAB_NOT_FOUND":
		return fmt.Errorf("%w: %s", contracts.ErrBrowserTabNotFound, msg)
	case "BROWSER_USE_DISABLED":
		return fmt.Errorf("%w: %s", contracts.ErrBrowserUseDisabled, msg)
	case "CLIENT_DISCONNECTED":
		return fmt.Errorf("%w: %s", contracts.ErrBrowserClientUnavailable, msg)
	default:
		if strings.TrimSpace(msg) != "" {
			return errors.New(msg)
		}
		if strings.TrimSpace(code) != "" {
			return errors.New(code)
		}
		return errors.New("browser command failed")
	}
}
