package computer

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 常量与错误码定义（C1/C2/C3/C5 安全基线）
// ==============================

const (
	defaultTicketTTL        = 30 * time.Second
	defaultLeaseIdleTimeout = 120 * time.Second
	defaultLeaseHardTimeout = 10 * time.Minute
	defaultHeartbeatTimeout = 6 * time.Second // 2s 心跳周期下连续 3 次缺失即撤销

	clientSendQueueCapacity   = 64
	priorityQueueCapacity     = 16
	maxTerminatedLeaseHistory = 64

	callerBambooTopLevel = "bamboo_top_level"
)

// ComputerStartTurnInput 描述 StartTurn 预检通过后请求 Daemon 开启受控回合的入参。
type ComputerStartTurnInput struct {
	SessionID         string
	ClientCmdID       string
	SubmitTurn        *corev1.SubmitTurnCommand
	TargetAlias       string
	TargetFingerprint string
	OnTurnAllocated   func(ctx context.Context, turnID, harnessKind string) (*contracts.ComputerTurnCredential, error)
}

// ComputerStartTurnResult 描述 Daemon 成功分配并启动受控回合的结果。
type ComputerStartTurnResult struct {
	TurnID string
	Seq    uint64
}

// ComputerTurnStarter 抽象在不直接引入 internal/daemon 的前提下启动受控顶层回合的能力。
type ComputerTurnStarter interface {
	StartComputerTurn(ctx context.Context, req ComputerStartTurnInput) (ComputerStartTurnResult, error)
}

// BridgeHubOptions 配置 BridgeHub 的全部外部依赖。
type BridgeHubOptions struct {
	ConfigManager        contracts.ConfigManager
	PublishNotice        func(any)
	OnAllowedAppsChanged func()
	Clock                Clock
	TurnStarter          ComputerTurnStarter
	TokenIssuer          contracts.MCPTurnTokenIssuer
}

// ==============================
// 内部连接、票据与单窗口租约状态机
// ==============================

type preparedTicket struct {
	ticket               string
	sessionID            string
	clientID             string
	connectionGeneration uint64
	clientCmdID          string
	targetAlias          string
	targetFingerprint    string
	contentDigestSHA256  string
	idleTimeout          time.Duration
	hardTimeout          time.Duration
	expiresAt            time.Time
	expiryTimer          Timer
}

type pendingOperation struct {
	requestID               string
	operation               string
	controlEpoch            uint64
	respCh                  chan *corev1.ComputerCommandResponse
	sawAwaitingConfirmation bool
	enteredActiveDispatch   bool
	canceled                bool
}

type activeComputerLease struct {
	leaseID              string
	sessionID            string
	turnID               string
	clientID             string
	connectionGeneration uint64
	controlEpoch         uint64
	caller               string
	harnessKind          string
	appID                string
	targetAlias          string
	targetFingerprint    string
	state                contracts.ComputerControlState
	firstObserveRequired bool
	lastDeliveryUnknown  bool
	revoked              bool
	stopErr              error
	readyCh              chan struct{}
	revokeCh             chan struct{}
	idleTimeout          time.Duration
	hardDeadline         time.Time
	idleTimer            Timer
	hardTimer            Timer
	pending              *pendingOperation
	client               *attachedDesktopClient
}

type attachedDesktopClient struct {
	clientID             string
	generation           uint64
	clientGeneration     uint64
	capabilities         *corev1.ComputerCapabilities
	screenLocked         bool
	independentStopReady bool
	lastHeartbeatAt      time.Time
	heartbeatTimer       Timer

	ctx        context.Context
	cancel     context.CancelCauseFunc
	sendCh     chan *corev1.ComputerDaemonFrame
	cancelCh   chan *corev1.ComputerCancelCommand
	revokeCh   chan *corev1.ComputerRevokeLease
	doneCh     chan struct{}
	writerDone chan struct{}
	closeOnce  sync.Once

	mu       sync.Mutex
	closed   bool
	closeErr error
}

type terminatedLeaseRecord struct {
	leaseID              string
	sessionID            string
	turnID               string
	connectionGeneration uint64
	controlEpoch         uint64
	caller               string
	err                  error
	pendingSettlement    bool
}

// ==============================
// BridgeHub 核心实现
// ==============================

// BridgeHub 实现本机唯一可信桌面客户端的 UDS 双向控制流、预检票据、单窗口租约与逐轮调用仲裁。
// 实现 contracts.ComputerBackend 与 config.ComputerSettingsHook 语义。
type BridgeHub struct {
	cfgMgr               contracts.ConfigManager
	publishNotice        func(any)
	onAllowedAppsChanged func()
	clock                Clock

	mu                     sync.Mutex
	turnStarter            ComputerTurnStarter
	tokenIssuer            contracts.MCPTurnTokenIssuer
	activeClient           *attachedDesktopClient
	nextConnGeneration     uint64
	nextControlEpoch       uint64
	nextStateRevision      uint64
	startingTurnSessionID  string
	bindingSessionID       string
	controlPending         map[string]*pendingOperation
	tickets                map[string]*preparedTicket
	sessionInvalidationSeq map[string]uint64
	activeLease            *activeComputerLease
	terminatedOrder        []string
	terminatedLeases       map[string]terminatedLeaseRecord
}

var _ contracts.ComputerBackend = (*BridgeHub)(nil)

// NewBridgeHub 创建 Computer Use 本机控制仲裁中枢。
func NewBridgeHub(opts BridgeHubOptions) *BridgeHub {
	clk := opts.Clock
	if clk == nil {
		clk = RealClock{}
	}
	return &BridgeHub{
		cfgMgr:                 opts.ConfigManager,
		publishNotice:          opts.PublishNotice,
		onAllowedAppsChanged:   opts.OnAllowedAppsChanged,
		clock:                  clk,
		turnStarter:            opts.TurnStarter,
		tokenIssuer:            opts.TokenIssuer,
		controlPending:         make(map[string]*pendingOperation),
		tickets:                make(map[string]*preparedTicket),
		sessionInvalidationSeq: make(map[string]uint64),
		terminatedLeases:       make(map[string]terminatedLeaseRecord),
	}
}

// SetTurnStarter 在组装完成后注入受控回合启动器。
func (h *BridgeHub) SetTurnStarter(ts ComputerTurnStarter) {
	h.mu.Lock()
	h.turnStarter = ts
	h.mu.Unlock()
}

// SetTokenIssuer 在组装完成后注入逐轮受限 MCP 令牌签发器。
func (h *BridgeHub) SetTokenIssuer(issuer contracts.MCPTurnTokenIssuer) {
	h.mu.Lock()
	h.tokenIssuer = issuer
	h.mu.Unlock()
}

// OnComputerSettingsChanged 响应宿主机配置变更；当总开关被关闭时立即撤销全部占用与预检票据，
// 当当前受控窗口所属软件已从已授权软件白名单移除时亦立即撤销该活跃租约。
func (h *BridgeHub) OnComputerSettingsChanged(ctx context.Context) {
	if !h.isComputerUseEnabled(ctx) {
		h.RevokeAll(ctx, "computer_use_disabled")
		return
	}
	allowed := h.allowedAppsSet(ctx)
	var effects []revocationEffect
	h.mu.Lock()
	if h.activeLease != nil && !h.activeLease.revoked && h.activeLease.appID != "" {
		if _, ok := allowed[h.activeLease.appID]; !ok {
			effects = h.revokeActiveLeaseLocked("app_authorization_revoked", contracts.ErrComputerStopped, contracts.ComputerControlStateStopped)
		}
	}
	h.mu.Unlock()
	h.applyRevocationEffects(ctx, effects)
}

// Capabilities 返回当前已连接桌面客户端上报的能力声明拷贝；未连接时返回 nil。
func (h *BridgeHub) Capabilities() *corev1.ComputerCapabilities {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.activeClient == nil || h.activeClient.capabilities == nil {
		return nil
	}
	return cloneCapabilities(h.activeClient.capabilities)
}

// Status 返回对调用方脱敏的本机 Computer Use 能力与当前占用状态摘要。
func (h *BridgeHub) Status(ctx context.Context, auth contracts.MCPCallAuthContext) contracts.ComputerStatusSummary {
	enabled := h.isComputerUseEnabled(ctx)
	imagesEnabled := h.areImagesEnabled(ctx)
	allowedApps := h.allowedApps(ctx)

	h.mu.Lock()
	defer h.mu.Unlock()

	summary := contracts.ComputerStatusSummary{
		ComputerUseEnabled:  enabled,
		ImagesEnabled:       imagesEnabled,
		LocalClientAttached: h.activeClient != nil && !h.activeClient.isClosed(),
		ControlEpoch:        h.nextControlEpoch,
		State:               contracts.ComputerControlStateIdle,
		AllowedApps:         allowedApps,
	}
	if h.activeClient != nil && h.activeClient.capabilities != nil && len(h.activeClient.capabilities.GetMissingRequirements()) > 0 {
		summary.MissingRequirements = append([]string(nil), h.activeClient.capabilities.GetMissingRequirements()...)
	}
	if h.activeLease != nil && !h.activeLease.revoked {
		summary.State = h.activeLease.state
		summary.ControlEpoch = h.activeLease.controlEpoch
		// 仅对本租约合法调用方或无会话限制的管理面查询透出占用会话与别名；跨会话不透出窗口细节。
		if auth.SessionID == "" || auth.SessionID == h.activeLease.sessionID {
			summary.ActiveLeaseID = h.activeLease.leaseID
			summary.ActiveSessionID = h.activeLease.sessionID
			summary.ActiveTurnID = h.activeLease.turnID
			summary.TargetAlias = h.activeLease.targetAlias
		} else {
			summary.TargetAlias = "occupied"
		}
	}
	return summary
}

// VerifyTurnCaller 校验调用方凭据归属：
// - 存在活跃租约时，仅匹配租约持有者放行（保持跨会话隔离与 Bamboo/Session C2 隔离）；
// - 无活跃租约且无未结算人工接管暂停时，放行顶层外部会话凭据（Session）与自主逐轮凭据（auto:*），
//   允许模型按需执行 status / list_windows / select_window / open_app；
// - 传统固定租约逐轮凭据仍严格匹配当前活跃租约（保持向后兼容）。
func (h *BridgeHub) VerifyTurnCaller(ctx context.Context, auth contracts.MCPCallAuthContext) error {
	if !h.isComputerUseEnabled(ctx) {
		return contracts.ErrComputerUseDisabled
	}
	if strings.TrimSpace(auth.SessionID) == "" {
		return contracts.ErrComputerCallerUnauthorized
	}
	if auth.Scope != contracts.MCPTokenScopeSession && auth.Scope != contracts.MCPTokenScopeComputerTurn {
		return contracts.ErrComputerCallerUnauthorized
	}

	h.mu.Lock()
	defer h.mu.Unlock()

	if h.activeLease == nil {
		if err, ok := h.lookupTerminatedLeaseErrLocked(auth); ok {
			return err
		}
		if auth.Scope == contracts.MCPTokenScopeSession || (auth.Scope == contracts.MCPTokenScopeComputerTurn && isAutonomousTurnAuth(auth)) {
			return nil
		}
		slog.Warn("computer.verify", "reason", "no_active_lease", "scope", auth.Scope)
		return contracts.ErrComputerCallerUnauthorized
	}
	if !matchesLeaseAuth(h.activeLease, auth) {
		slog.Warn("computer.verify", "reason", "credential_mismatch", "scope", auth.Scope, "session_match", h.activeLease.sessionID == auth.SessionID)
		return contracts.ErrComputerCallerUnauthorized
	}
	if h.activeLease.revoked {
		if h.activeLease.stopErr != nil {
			return h.activeLease.stopErr
		}
		return contracts.ErrComputerStopped
	}
	return nil
}

// ==============================
// UDS 本地桌面控制流接入与心跳看门狗
// ==============================

// AttachStream 接管来自本机 UDS 可信图形会话的 Desktop 控制双工流。
func (h *BridgeHub) AttachStream(stream corev1.ComputerService_AttachComputerClientServer) error {
	if stream == nil {
		return contracts.ErrComputerUnavailable
	}
	ctx := stream.Context()
	if err := isLocalGraphicalPeerAllowed(ctx); err != nil {
		return err
	}

	firstFrame, err := stream.Recv()
	if err != nil {
		return err
	}
	hello := firstFrame.GetHello()
	if hello == nil {
		return fmt.Errorf("computer attach: first frame must be hello")
	}
	if hello.GetProtocolVersion() != contracts.ProtocolVersion {
		return fmt.Errorf("computer attach: unsupported protocol version %d", hello.GetProtocolVersion())
	}
	clientID := strings.TrimSpace(hello.GetClientId())
	if clientID == "" {
		return fmt.Errorf("computer attach: empty client_id")
	}

	streamCtx, cancelCause := context.WithCancelCause(ctx)
	client := &attachedDesktopClient{
		clientID:             clientID,
		clientGeneration:     hello.GetConnectionGeneration(),
		capabilities:         cloneCapabilities(hello.GetCapabilities()),
		independentStopReady: hello.GetCapabilities().GetIndependentStopReady(),
		lastHeartbeatAt:      h.clock.Now(),
		ctx:                  streamCtx,
		cancel:               cancelCause,
		sendCh:               make(chan *corev1.ComputerDaemonFrame, clientSendQueueCapacity),
		cancelCh:             make(chan *corev1.ComputerCancelCommand, priorityQueueCapacity),
		revokeCh:             make(chan *corev1.ComputerRevokeLease, priorityQueueCapacity),
		doneCh:               make(chan struct{}),
		writerDone:           make(chan struct{}),
	}
	if hello.GetCapabilities() == nil {
		client.independentStopReady = true
	}

	h.registerClient(client)
	defer h.unregisterClient(client)

	go h.runClientWriter(stream, client)

	var startWG sync.WaitGroup
	defer func() {
		client.closeWithError(contracts.ErrComputerUnavailable)
		startWG.Wait()
		<-client.writerDone
	}()

	type recvResult struct {
		frame *corev1.ComputerClientFrame
		err   error
	}
	recvCh := make(chan recvResult, 1)
	go func() {
		for {
			f, rErr := stream.Recv()
			select {
			case recvCh <- recvResult{frame: f, err: rErr}:
			case <-client.ctx.Done():
				return
			}
			if rErr != nil {
				return
			}
		}
	}()

	for {
		var res recvResult
		select {
		case <-client.ctx.Done():
			if cause := context.Cause(client.ctx); cause != nil {
				return cause
			}
			return client.ctx.Err()
		case res = <-recvCh:
		}
		if res.err != nil {
			if client.ctx.Err() != nil {
				if cause := context.Cause(client.ctx); cause != nil {
					return cause
				}
			}
			if errors.Is(res.err, io.EOF) {
				return nil
			}
			return res.err
		}

		frame := res.frame
		switch payload := frame.GetPayload().(type) {
		case *corev1.ComputerClientFrame_Hello:
			return fmt.Errorf("computer attach: unexpected duplicate hello frame")
		case *corev1.ComputerClientFrame_Heartbeat:
			h.handleHeartbeat(client, payload.Heartbeat)
		case *corev1.ComputerClientFrame_PrepareTurn:
			h.handlePrepareTurn(client.ctx, client, payload.PrepareTurn)
		case *corev1.ComputerClientFrame_StartTurn:
			h.dispatchStartTurn(client.ctx, client, payload.StartTurn, &startWG)
		case *corev1.ComputerClientFrame_LeaseState:
			h.handleLeaseStateUpdate(client, payload.LeaseState)
		case *corev1.ComputerClientFrame_CommandResponse:
			h.handleCommandResponse(client, payload.CommandResponse)
		default:
			return fmt.Errorf("computer attach: unknown client frame payload")
		}
	}
}

func (h *BridgeHub) registerClient(client *attachedDesktopClient) {
	var (
		prevClient    *attachedDesktopClient
		revokeEffects []revocationEffect
	)

	h.mu.Lock()
	if h.activeClient != nil && h.activeClient != client {
		prevClient = h.activeClient
		revokeEffects = append(revokeEffects, h.revokeClientResourcesLocked(prevClient, "client_reattached", contracts.ErrComputerUnavailable)...)
	}
	h.nextConnGeneration++
	client.generation = h.nextConnGeneration
	h.activeClient = client
	client.heartbeatTimer = h.clock.AfterFunc(defaultHeartbeatTimeout, func() {
		h.onHeartbeatTimeout(client)
	})
	h.mu.Unlock()

	if prevClient != nil {
		prevClient.closeWithError(contracts.ErrComputerUnavailable)
	}
	h.applyRevocationEffects(context.Background(), revokeEffects)
}

func (h *BridgeHub) unregisterClient(client *attachedDesktopClient) {
	var revokeEffects []revocationEffect

	h.mu.Lock()
	if client.heartbeatTimer != nil {
		client.heartbeatTimer.Stop()
		client.heartbeatTimer = nil
	}
	revokeEffects = h.revokeClientResourcesLocked(client, "client_detached", contracts.ErrComputerUnavailable)
	if h.activeClient == client {
		h.activeClient = nil
	}
	h.mu.Unlock()

	client.closeWithError(contracts.ErrComputerUnavailable)
	h.applyRevocationEffects(context.Background(), revokeEffects)
}

func (h *BridgeHub) runClientWriter(stream corev1.ComputerService_AttachComputerClientServer, client *attachedDesktopClient) {
	defer close(client.writerDone)

	sendFrame := func(frame *corev1.ComputerDaemonFrame) bool {
		if err := stream.Send(frame); err != nil {
			client.closeWithError(err)
			return false
		}
		return true
	}

	for {
		// 优先清空取消指令与撤销通知，避免正常队列阻塞紧急停机控制帧。
		select {
		case cancelCmd := <-client.cancelCh:
			if !sendFrame(&corev1.ComputerDaemonFrame{
				Payload: &corev1.ComputerDaemonFrame_CancelCommand{CancelCommand: cancelCmd},
			}) {
				return
			}
			continue
		case revokeCmd := <-client.revokeCh:
			if !sendFrame(&corev1.ComputerDaemonFrame{
				Payload: &corev1.ComputerDaemonFrame_RevokeLease{RevokeLease: revokeCmd},
			}) {
				return
			}
			continue
		default:
		}

		select {
		case <-client.doneCh:
			// 尽量在断开前把已排队的取消与撤销帧发出（非阻塞排空）。
			for {
				select {
				case cancelCmd := <-client.cancelCh:
					_ = stream.Send(&corev1.ComputerDaemonFrame{
						Payload: &corev1.ComputerDaemonFrame_CancelCommand{CancelCommand: cancelCmd},
					})
				case revokeCmd := <-client.revokeCh:
					_ = stream.Send(&corev1.ComputerDaemonFrame{
						Payload: &corev1.ComputerDaemonFrame_RevokeLease{RevokeLease: revokeCmd},
					})
				default:
					return
				}
			}
		case cancelCmd := <-client.cancelCh:
			if !sendFrame(&corev1.ComputerDaemonFrame{
				Payload: &corev1.ComputerDaemonFrame_CancelCommand{CancelCommand: cancelCmd},
			}) {
				return
			}
		case revokeCmd := <-client.revokeCh:
			if !sendFrame(&corev1.ComputerDaemonFrame{
				Payload: &corev1.ComputerDaemonFrame_RevokeLease{RevokeLease: revokeCmd},
			}) {
				return
			}
		case frame := <-client.sendCh:
			if !sendFrame(frame) {
				return
			}
		}
	}
}

func (h *BridgeHub) handleHeartbeat(client *attachedDesktopClient, hb *corev1.ComputerClientHeartbeat) {
	if hb == nil {
		return
	}

	var revokeEffects []revocationEffect
	var notice *corev1.ComputerControlStateNotice

	h.mu.Lock()
	if h.activeClient != client || client.isClosed() {
		h.mu.Unlock()
		return
	}
	if hb.GetConnectionGeneration() != 0 && client.clientGeneration != 0 && hb.GetConnectionGeneration() != client.clientGeneration {
		h.mu.Unlock()
		return
	}

	client.lastHeartbeatAt = h.clock.Now()
	if client.heartbeatTimer != nil {
		client.heartbeatTimer.Reset(defaultHeartbeatTimeout)
	}

	client.independentStopReady = hb.GetIndependentStopReady()
	if hb.GetScreenLocked() {
		client.screenLocked = true
		revokeEffects = append(revokeEffects, h.revokeClientResourcesLocked(client, "screen_locked", contracts.ErrComputerPaused)...)
	} else {
		client.screenLocked = false
	}

	// 注意：心跳仅维持连接存活感测，绝不续期 idleTimer 或 hardTimer！
	lease := h.activeLease
	if lease != nil && lease.client == client && !lease.revoked {
		if !hb.GetIndependentStopReady() {
			revokeEffects = append(revokeEffects, h.revokeActiveLeaseLocked("independent_stop_unavailable", contracts.ErrComputerStopped, contracts.ComputerControlStateStopped)...)
		} else if hb.GetActiveLeaseId() == lease.leaseID && hb.GetControlEpoch() == lease.controlEpoch {
			switch hb.GetState() {
			case corev1.ComputerControlState_COMPUTER_CONTROL_STATE_PAUSED_BY_HUMAN:
				revokeEffects = append(revokeEffects, h.applyHumanInterferenceLocked(lease, contracts.ComputerControlStatePausedByHuman, "paused_by_human", contracts.ErrComputerPaused)...)
			case corev1.ComputerControlState_COMPUTER_CONTROL_STATE_STOPPED:
				revokeEffects = append(revokeEffects, h.revokeActiveLeaseLocked("stopped_by_client", contracts.ErrComputerStopped, contracts.ComputerControlStateStopped)...)
			case corev1.ComputerControlState_COMPUTER_CONTROL_STATE_UNKNOWN:
				notice = h.markLeaseUnknownLocked(lease, "delivery_unknown")
			}
		}
	}
	h.mu.Unlock()

	if notice != nil {
		h.emitNotice(notice)
	}
	h.applyRevocationEffects(context.Background(), revokeEffects)
}

func (h *BridgeHub) onHeartbeatTimeout(client *attachedDesktopClient) {
	var revokeEffects []revocationEffect

	h.mu.Lock()
	if h.activeClient != client || client.isClosed() {
		h.mu.Unlock()
		return
	}
	if h.clock.Now().Sub(client.lastHeartbeatAt) < defaultHeartbeatTimeout {
		h.mu.Unlock()
		return
	}
	revokeEffects = h.revokeClientResourcesLocked(client, "heartbeat_timeout", contracts.ErrComputerUnavailable)
	if h.activeClient == client {
		h.activeClient = nil
	}
	h.mu.Unlock()

	client.closeWithError(contracts.ErrComputerUnavailable)
	h.applyRevocationEffects(context.Background(), revokeEffects)
}

// ==============================
// PrepareTurn / StartTurn 预检绑定与单次消耗状态机（C1）
// ==============================

func (h *BridgeHub) handlePrepareTurn(ctx context.Context, client *attachedDesktopClient, req *corev1.ComputerPrepareTurnRequest) {
	if req == nil {
		return
	}
	resp := &corev1.ComputerPrepareTurnResponse{
		PrepareId: req.GetPrepareId(),
	}

	if !h.isComputerUseEnabled(ctx) {
		resp.ErrorCode = "computer_use_disabled"
		resp.ErrorMessage = contracts.ErrComputerUseDisabled.Error()
		h.enqueueResponse(client, &corev1.ComputerDaemonFrame{
			Payload: &corev1.ComputerDaemonFrame_PrepareTurnResponse{PrepareTurnResponse: resp},
		})
		return
	}

	sessionID := strings.TrimSpace(req.GetSessionId())
	clientCmdID := strings.TrimSpace(req.GetClientCmdId())
	targetAlias := strings.TrimSpace(req.GetTargetAlias())
	targetFP := strings.TrimSpace(req.GetTargetFingerprint())
	digestHex := strings.ToLower(strings.TrimSpace(req.GetContentDigestSha256()))

	if sessionID == "" || clientCmdID == "" || targetAlias == "" || targetFP == "" || !isValidSHA256Hex(digestHex) {
		resp.ErrorCode = "invalid_request"
		resp.ErrorMessage = "prepare_turn requires session_id, client_cmd_id, target_alias, target_fingerprint, and 64-char content_digest_sha256"
		h.enqueueResponse(client, &corev1.ComputerDaemonFrame{
			Payload: &corev1.ComputerDaemonFrame_PrepareTurnResponse{PrepareTurnResponse: resp},
		})
		return
	}

	ticketSecret, err := generateRandomHexToken(32)
	if err != nil {
		resp.ErrorCode = "internal_error"
		resp.ErrorMessage = "failed to mint commit_ticket"
		h.enqueueResponse(client, &corev1.ComputerDaemonFrame{
			Payload: &corev1.ComputerDaemonFrame_PrepareTurnResponse{PrepareTurnResponse: resp},
		})
		return
	}

	idleTimeout := resolveTimeout(req.GetIdleTimeoutMs(), defaultLeaseIdleTimeout)
	hardTimeout := resolveTimeout(req.GetHardTimeoutMs(), defaultLeaseHardTimeout)
	if idleTimeout > hardTimeout {
		idleTimeout = hardTimeout
	}
	ticketTTL := defaultTicketTTL
	if req.GetHardTimeoutMs() > 0 && hardTimeout < ticketTTL {
		ticketTTL = hardTimeout
	}

	h.mu.Lock()
	if h.activeClient != client || client.isClosed() {
		h.mu.Unlock()
		resp.ErrorCode = "client_detached"
		resp.ErrorMessage = contracts.ErrComputerUnavailable.Error()
		h.enqueueResponse(client, &corev1.ComputerDaemonFrame{
			Payload: &corev1.ComputerDaemonFrame_PrepareTurnResponse{PrepareTurnResponse: resp},
		})
		return
	}
	if client.screenLocked {
		h.mu.Unlock()
		resp.ErrorCode = "screen_locked"
		resp.ErrorMessage = contracts.ErrComputerPaused.Error()
		h.enqueueResponse(client, &corev1.ComputerDaemonFrame{
			Payload: &corev1.ComputerDaemonFrame_PrepareTurnResponse{PrepareTurnResponse: resp},
		})
		return
	}
	if h.activeLease != nil || h.startingTurnSessionID != "" {
		h.mu.Unlock()
		resp.ErrorCode = "desktop_busy"
		resp.ErrorMessage = contracts.ErrComputerBusy.Error()
		h.enqueueResponse(client, &corev1.ComputerDaemonFrame{
			Payload: &corev1.ComputerDaemonFrame_PrepareTurnResponse{PrepareTurnResponse: resp},
		})
		return
	}

	now := h.clock.Now()
	t := &preparedTicket{
		ticket:               ticketSecret,
		sessionID:            sessionID,
		clientID:             client.clientID,
		connectionGeneration: client.generation,
		clientCmdID:          clientCmdID,
		targetAlias:          targetAlias,
		targetFingerprint:    targetFP,
		contentDigestSHA256:  digestHex,
		idleTimeout:          idleTimeout,
		hardTimeout:          hardTimeout,
		expiresAt:            now.Add(ticketTTL),
	}
	t.expiryTimer = h.clock.AfterFunc(ticketTTL, func() {
		h.expireTicket(ticketSecret)
	})
	h.tickets[ticketSecret] = t
	h.mu.Unlock()

	resp.Ok = true
	resp.CommitTicket = ticketSecret
	resp.ExpiresInMs = uint32(ticketTTL / time.Millisecond)
	h.enqueueResponse(client, &corev1.ComputerDaemonFrame{
		Payload: &corev1.ComputerDaemonFrame_PrepareTurnResponse{PrepareTurnResponse: resp},
	})
}

func (h *BridgeHub) expireTicket(ticketSecret string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if t, ok := h.tickets[ticketSecret]; ok {
		if !h.clock.Now().Before(t.expiresAt) {
			delete(h.tickets, ticketSecret)
		}
	}
}

func (h *BridgeHub) dispatchStartTurn(ctx context.Context, client *attachedDesktopClient, req *corev1.ComputerStartTurnRequest, wg *sync.WaitGroup) {
	if req == nil {
		return
	}
	failStart := func(code, msg string) {
		h.enqueueResponse(client, &corev1.ComputerDaemonFrame{
			Payload: &corev1.ComputerDaemonFrame_StartTurnResponse{
				StartTurnResponse: &corev1.ComputerStartTurnResponse{
					StartId:      req.GetStartId(),
					Ok:           false,
					ErrorCode:    code,
					ErrorMessage: msg,
				},
			},
		})
	}

	ticketSecret := strings.TrimSpace(req.GetCommitTicket())
	sessionID := strings.TrimSpace(req.GetSessionId())
	clientCmdID := strings.TrimSpace(req.GetClientCmdId())

	h.mu.Lock()
	// 原子单次尝试消费：无论后续条件是否成立，立即从映射中删除票据，杜绝任何重放。
	var ticket *preparedTicket
	if ticketSecret != "" {
		ticket = h.tickets[ticketSecret]
		delete(h.tickets, ticketSecret)
		if ticket != nil && ticket.expiryTimer != nil {
			ticket.expiryTimer.Stop()
		}
	}

	if h.activeClient != client || client.isClosed() {
		h.mu.Unlock()
		failStart("client_detached", contracts.ErrComputerUnavailable.Error())
		return
	}
	if !h.isComputerUseEnabled(ctx) {
		h.mu.Unlock()
		failStart("computer_use_disabled", contracts.ErrComputerUseDisabled.Error())
		return
	}
	if client.screenLocked {
		h.mu.Unlock()
		failStart("screen_locked", contracts.ErrComputerPaused.Error())
		return
	}
	if ticket == nil {
		h.mu.Unlock()
		failStart("invalid_ticket", "commit_ticket missing, expired, or already consumed")
		return
	}
	if h.clock.Now().After(ticket.expiresAt) {
		h.mu.Unlock()
		failStart("ticket_expired", "commit_ticket has expired")
		return
	}
	if ticket.connectionGeneration != client.generation {
		h.mu.Unlock()
		failStart("generation_mismatch", "start_turn arrived on a different connection generation")
		return
	}
	if sessionID == "" || ticket.sessionID != sessionID || clientCmdID == "" || ticket.clientCmdID != clientCmdID {
		h.mu.Unlock()
		failStart("binding_mismatch", "session_id or client_cmd_id does not match prepared ticket")
		return
	}
	if !req.GetLocalLockAcquired() || !req.GetIndependentStopReady() || !req.GetVisibleIndicatorReady() {
		h.mu.Unlock()
		failStart("preconditions_failed", "local_lock_acquired, independent_stop_ready, and visible_indicator_ready must all be true")
		return
	}
	if req.GetSubmitTurn() == nil {
		h.mu.Unlock()
		failStart("invalid_submit_turn", "submit_turn payload is required")
		return
	}
	actualDigest := ComputeSubmitTurnDigest(req.GetSubmitTurn())
	if subtle.ConstantTimeCompare([]byte(actualDigest), []byte(ticket.contentDigestSHA256)) != 1 {
		h.mu.Unlock()
		failStart("digest_mismatch", "submit_turn digest does not match prepared content_digest_sha256")
		return
	}
	if h.activeLease != nil || h.startingTurnSessionID != "" {
		h.mu.Unlock()
		failStart("desktop_busy", contracts.ErrComputerBusy.Error())
		return
	}
	if h.turnStarter == nil || h.tokenIssuer == nil {
		h.mu.Unlock()
		failStart("unavailable", "computer turn starter or token issuer is not configured")
		return
	}

	h.startingTurnSessionID = sessionID
	invalidSeqAtStart := h.sessionInvalidationSeq[sessionID]
	turnStarter := h.turnStarter
	tokenIssuer := h.tokenIssuer
	h.mu.Unlock()

	wg.Add(1)
	go func() {
		defer wg.Done()
		h.completeStartTurn(ctx, client, req, ticket, invalidSeqAtStart, turnStarter, tokenIssuer)
	}()
}

func (h *BridgeHub) completeStartTurn(
	ctx context.Context,
	client *attachedDesktopClient,
	req *corev1.ComputerStartTurnRequest,
	ticket *preparedTicket,
	invalidSeqAtStart uint64,
	turnStarter ComputerTurnStarter,
	tokenIssuer contracts.MCPTurnTokenIssuer,
) {
	sessionID := ticket.sessionID
	var (
		allocatedLease *activeComputerLease
		issuedTurnID   string
		cleanedUp      bool
	)

	cleanupPartial := func(reason string) {
		var effects []revocationEffect
		h.mu.Lock()
		if h.startingTurnSessionID == sessionID {
			h.startingTurnSessionID = ""
		}
		if allocatedLease != nil && h.activeLease == allocatedLease {
			effects = append(effects, h.revokeActiveLeaseLocked(reason, contracts.ErrComputerStopped, contracts.ComputerControlStateStopped)...)
		}
		h.mu.Unlock()
		if issuedTurnID != "" && tokenIssuer != nil {
			tokenIssuer.RevokeComputerTurnToken(sessionID, issuedTurnID)
		}
		h.applyRevocationEffects(context.Background(), effects)
		cleanedUp = true
	}

	res, err := turnStarter.StartComputerTurn(ctx, ComputerStartTurnInput{
		SessionID:         sessionID,
		ClientCmdID:       req.GetClientCmdId(),
		SubmitTurn:        req.GetSubmitTurn(),
		TargetAlias:       ticket.targetAlias,
		TargetFingerprint: ticket.targetFingerprint,
		OnTurnAllocated: func(allocCtx context.Context, turnID, harnessKind string) (*contracts.ComputerTurnCredential, error) {
			if strings.TrimSpace(turnID) == "" {
				return nil, fmt.Errorf("empty turn_id")
			}
			caller, callerOK := resolveTopLevelCaller(harnessKind)
			if !callerOK {
				return nil, contracts.ErrUnsupported
			}

			h.mu.Lock()
			if h.activeClient != client || client.isClosed() {
				h.mu.Unlock()
				return nil, contracts.ErrComputerUnavailable
			}
			if !h.isComputerUseEnabled(allocCtx) {
				h.mu.Unlock()
				return nil, contracts.ErrComputerUseDisabled
			}
			if client.screenLocked {
				h.mu.Unlock()
				return nil, contracts.ErrComputerPaused
			}
			if h.sessionInvalidationSeq[sessionID] != invalidSeqAtStart || h.startingTurnSessionID != sessionID {
				h.mu.Unlock()
				return nil, contracts.ErrComputerStopped
			}
			if h.activeLease != nil {
				h.mu.Unlock()
				return nil, contracts.ErrComputerBusy
			}

			h.nextControlEpoch++
			epoch := h.nextControlEpoch
			leaseID := "cu_lease_" + uuid.NewString()
			now := h.clock.Now()
			lease := &activeComputerLease{
				leaseID:              leaseID,
				sessionID:            sessionID,
				turnID:               turnID,
				clientID:             client.clientID,
				connectionGeneration: client.generation,
				controlEpoch:         epoch,
				caller:               caller,
				harnessKind:          harnessKind,
				targetAlias:          ticket.targetAlias,
				targetFingerprint:    ticket.targetFingerprint,
				state:                contracts.ComputerControlStateActive,
				firstObserveRequired: true,
				readyCh:              make(chan struct{}),
				revokeCh:             make(chan struct{}),
				idleTimeout:          ticket.idleTimeout,
				hardDeadline:         now.Add(ticket.hardTimeout),
				client:               client,
			}
			h.activeLease = lease
			slog.Info("computer.start", "external", caller != callerBambooTopLevel)
			allocatedLease = lease
			issuedTurnID = turnID
			h.mu.Unlock()

			binding := contracts.ComputerTurnTokenBinding{
				SessionID:            sessionID,
				TurnID:               turnID,
				LeaseID:              leaseID,
				ConnectionGeneration: client.generation,
				ControlEpoch:         epoch,
				Caller:               caller,
				HarnessKind:          harnessKind,
			}
			cred, issueErr := tokenIssuer.IssueComputerTurnToken(binding)
			if issueErr != nil {
				h.mu.Lock()
				if h.activeLease == lease {
					h.activeLease = nil
					lease.revoked = true
					lease.state = contracts.ComputerControlStateStopped
					lease.stopErr = contracts.ErrComputerStopped
					close(lease.revokeCh)
					close(lease.readyCh)
				}
				h.mu.Unlock()
				allocatedLease = nil
				return nil, issueErr
			}

			h.mu.Lock()
			if h.activeLease != lease || lease.revoked || h.activeClient != client || client.isClosed() {
				h.mu.Unlock()
				tokenIssuer.RevokeComputerTurnToken(sessionID, turnID)
				return nil, contracts.ErrComputerStopped
			}
			// 启动不可被心跳或人工确认等待延期的租约空闲计时器与硬上限计时器。
			lease.idleTimer = h.clock.AfterFunc(lease.idleTimeout, func() {
				h.onLeaseIdleTimeout(lease)
			})
			lease.hardTimer = h.clock.AfterFunc(ticket.hardTimeout, func() {
				h.onLeaseHardTimeout(lease)
			})
			h.mu.Unlock()

			return &cred, nil
		},
	})

	if err != nil {
		cleanupPartial("start_turn_failed")
		h.enqueueResponse(client, &corev1.ComputerDaemonFrame{
			Payload: &corev1.ComputerDaemonFrame_StartTurnResponse{
				StartTurnResponse: &corev1.ComputerStartTurnResponse{
					StartId:      req.GetStartId(),
					Ok:           false,
					ErrorCode:    errorCodeFromErr(err),
					ErrorMessage: err.Error(),
				},
			},
		})
		return
	}

	var (
		notice      *corev1.ComputerControlStateNotice
		leaseID     string
		turnID      string
		epoch       uint64
		stillActive bool
	)
	h.mu.Lock()
	if h.startingTurnSessionID == sessionID {
		h.startingTurnSessionID = ""
	}
	if allocatedLease != nil && h.activeLease == allocatedLease && !allocatedLease.revoked {
		stillActive = true
		leaseID = allocatedLease.leaseID
		turnID = allocatedLease.turnID
		epoch = allocatedLease.controlEpoch
		notice = h.buildNoticeLocked(allocatedLease, contracts.ComputerControlStateActive, "started")
	}
	h.mu.Unlock()

	if !stillActive {
		if !cleanedUp {
			cleanupPartial("start_turn_superseded")
		}
		h.enqueueResponse(client, &corev1.ComputerDaemonFrame{
			Payload: &corev1.ComputerDaemonFrame_StartTurnResponse{
				StartTurnResponse: &corev1.ComputerStartTurnResponse{
					StartId:      req.GetStartId(),
					Ok:           false,
					ErrorCode:    "lease_revoked",
					ErrorMessage: contracts.ErrComputerStopped.Error(),
				},
			},
		})
		return
	}

	// 严格保证 StartTurnResponse 先进入 FIFO sendCh，随后关闭 readyCh 放行首个工具调用。
	h.enqueueResponse(client, &corev1.ComputerDaemonFrame{
		Payload: &corev1.ComputerDaemonFrame_StartTurnResponse{
			StartTurnResponse: &corev1.ComputerStartTurnResponse{
				StartId:      req.GetStartId(),
				Ok:           true,
				LeaseId:      leaseID,
				TurnId:       turnID,
				ControlEpoch: epoch,
				Seq:          res.Seq,
			},
		},
	})
	close(allocatedLease.readyCh)
	if notice != nil {
		h.emitNotice(notice)
	}
}

// ==============================
// 工具操作执行与接管/断连精确判定（C1/C2/C5）
// ==============================

// ExecuteOperation 在校验调用方归属后执行 status/list_windows/select_window/open_app/observe/act/release。
func (h *BridgeHub) ExecuteOperation(ctx context.Context, params contracts.ComputerToolCallParams) (contracts.ComputerToolCallOutcome, error) {
	if !h.isComputerUseEnabled(ctx) {
		return contracts.ComputerToolCallOutcome{}, contracts.ErrComputerUseDisabled
	}
	if params.Auth.Scope != contracts.MCPTokenScopeComputerTurn && params.Auth.Scope != contracts.MCPTokenScopeSession {
		return contracts.ComputerToolCallOutcome{}, contracts.ErrComputerCallerUnauthorized
	}
	if strings.TrimSpace(params.Auth.SessionID) == "" {
		return contracts.ComputerToolCallOutcome{}, contracts.ErrComputerCallerUnauthorized
	}

	if params.Operation == "status" || params.Operation == "select_window" || params.Operation == "open_app" {
		// Windows 安全桌面是瞬时状态，不能从租约或首次握手推断。切窗前也要先探测，
		// 避免在安全桌面等待时提前撤销原窗口租约。
		h.mu.Lock()
		windows := h.activeClient != nil && h.activeClient.capabilities.GetPlatform() == "win32"
		h.mu.Unlock()
		if windows {
			if _, err := h.executeListWindows(ctx, params.Auth); err != nil {
				// status 查询仅对 UAC 等待或锁屏/接管短路；RDP session_unavailable 等其他错误继续落入
				// executeAutonomousStatus 以保留完整结构化诊断（含 missing_requirements）。
				if params.Operation != "status" ||
					errors.Is(err, contracts.ErrComputerAwaitingElevation) ||
					errors.Is(err, contracts.ErrComputerPaused) {
					return contracts.ComputerToolCallOutcome{}, err
				}
			}
		}
	}
	switch params.Operation {
	case "status":
		return h.executeAutonomousStatus(ctx, params.Auth)
	case "list_windows":
		return h.executeListWindows(ctx, params.Auth)
	case "select_window", "open_app":
		return h.executeSelectOrOpenWindow(ctx, params)
	case "release", "observe", "act":
		lease, err := h.lookupAuthorizedLease(params.Auth)
		if err != nil {
			return contracts.ComputerToolCallOutcome{}, err
		}
		select {
		case <-lease.readyCh:
		case <-lease.revokeCh:
			return contracts.ComputerToolCallOutcome{}, h.leaseStopErr(lease)
		case <-ctx.Done():
			return contracts.ComputerToolCallOutcome{}, ctx.Err()
		}
		if params.Operation == "release" {
			return h.executeReleaseOperation(ctx, params.Auth, lease)
		}
		return h.executeRemoteOperation(ctx, params, lease)
	default:
		return contracts.ComputerToolCallOutcome{}, fmt.Errorf("%w: unknown computer operation %q", contracts.ErrUnsupported, params.Operation)
	}
}

func (h *BridgeHub) lookupAuthorizedLease(auth contracts.MCPCallAuthContext) (*activeComputerLease, error) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.activeLease == nil {
		if err, ok := h.lookupTerminatedLeaseErrLocked(auth); ok {
			return nil, err
		}
		if auth.Scope == contracts.MCPTokenScopeSession || isAutonomousTurnAuth(auth) {
			return nil, contracts.ErrComputerNoActiveWindow
		}
		return nil, contracts.ErrComputerCallerUnauthorized
	}
	if !matchesLeaseAuth(h.activeLease, auth) {
		if auth.Scope == contracts.MCPTokenScopeSession || isAutonomousTurnAuth(auth) {
			return nil, contracts.ErrComputerBusy
		}
		return nil, contracts.ErrComputerCallerUnauthorized
	}
	return h.activeLease, nil
}

func (h *BridgeHub) executeAutonomousStatus(ctx context.Context, auth contracts.MCPCallAuthContext) (contracts.ComputerToolCallOutcome, error) {
	// 传统固定租约令牌保持既有严格校验语义。
	if auth.Scope == contracts.MCPTokenScopeComputerTurn && !isAutonomousTurnAuth(auth) {
		lease, err := h.lookupAuthorizedLease(auth)
		if err != nil {
			return contracts.ComputerToolCallOutcome{}, err
		}
		select {
		case <-lease.readyCh:
		case <-lease.revokeCh:
			return contracts.ComputerToolCallOutcome{}, h.leaseStopErr(lease)
		case <-ctx.Done():
			return contracts.ComputerToolCallOutcome{}, ctx.Err()
		}
		return h.executeStatusOperation(ctx, auth, lease)
	}

	allowedApps := h.allowedApps(ctx)
	imagesEnabled := h.areImagesEnabled(ctx)

	h.mu.Lock()
	if !h.isComputerUseEnabled(ctx) {
		h.mu.Unlock()
		return contracts.ComputerToolCallOutcome{}, contracts.ErrComputerUseDisabled
	}
	if h.activeLease == nil {
		if err, ok := h.lookupTerminatedLeaseErrLocked(auth); ok {
			h.mu.Unlock()
			return contracts.ComputerToolCallOutcome{}, err
		}
	}
	if h.activeLease != nil && !h.activeLease.revoked {
		if !matchesLeaseAuth(h.activeLease, auth) {
			h.mu.Unlock()
			return contracts.ComputerToolCallOutcome{}, contracts.ErrComputerCallerUnauthorized
		}
		lease := h.activeLease
		h.mu.Unlock()
		select {
		case <-lease.readyCh:
		case <-lease.revokeCh:
			return contracts.ComputerToolCallOutcome{}, h.leaseStopErr(lease)
		case <-ctx.Done():
			return contracts.ComputerToolCallOutcome{}, ctx.Err()
		}
		return h.executeStatusOperation(ctx, auth, lease)
	}

	clientAttached := h.activeClient != nil && !h.activeClient.isClosed()
	busyByOther := h.activeLease != nil && !h.activeLease.revoked && h.activeLease.sessionID != auth.SessionID
	var platform, sessionType string
	var missingReqs []string
	if h.activeClient != nil && h.activeClient.capabilities != nil {
		platform = h.activeClient.capabilities.GetPlatform()
		sessionType = h.activeClient.capabilities.GetSessionType()
		missingReqs = append([]string(nil), h.activeClient.capabilities.GetMissingRequirements()...)
	}
	h.mu.Unlock()

	if allowedApps == nil {
		allowedApps = []string{}
	}
	payload := struct {
		ComputerUseEnabled  bool                           `json:"computer_use_enabled"`
		LocalClientAttached bool                           `json:"local_client_attached"`
		ImagesEnabled       bool                           `json:"images_enabled"`
		WindowBound         bool                           `json:"window_bound"`
		BusyByOtherSession  bool                           `json:"busy_by_other_session,omitempty"`
		State               contracts.ComputerControlState `json:"state"`
		AllowedApps         []string                       `json:"allowed_apps"`
		Platform            string                         `json:"platform,omitempty"`
		SessionType         string                         `json:"session_type,omitempty"`
		MissingRequirements []string                       `json:"missing_requirements,omitempty"`
		Hint                string                         `json:"hint"`
	}{
		ComputerUseEnabled:  true,
		LocalClientAttached: clientAttached,
		ImagesEnabled:       imagesEnabled,
		WindowBound:         false,
		BusyByOtherSession:  busyByOther,
		State:               contracts.ComputerControlStateIdle,
		AllowedApps:         allowedApps,
		Platform:            platform,
		SessionType:         sessionType,
		MissingRequirements: missingReqs,
		Hint:                "Call verdor_computer_list_windows to inspect open desktop windows, verdor_computer_select_window to select one, or verdor_computer_open_app to launch an installed app. First-time access to any app prompts the user once and remembers the grant.",
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return contracts.ComputerToolCallOutcome{}, err
	}
	return contracts.ComputerToolCallOutcome{
		Delivery:   contracts.ComputerDeliveryNotDispatched,
		ResultJSON: string(raw),
	}, nil
}

func (h *BridgeHub) executeListWindows(ctx context.Context, auth contracts.MCPCallAuthContext) (contracts.ComputerToolCallOutcome, error) {
	h.mu.Lock()
	if !h.isComputerUseEnabled(ctx) {
		h.mu.Unlock()
		return contracts.ComputerToolCallOutcome{}, contracts.ErrComputerUseDisabled
	}
	if h.activeLease == nil {
		if err, ok := h.lookupTerminatedLeaseErrLocked(auth); ok {
			h.mu.Unlock()
			return contracts.ComputerToolCallOutcome{}, err
		}
	} else if !h.activeLease.revoked && !matchesLeaseAuth(h.activeLease, auth) {
		h.mu.Unlock()
		return contracts.ComputerToolCallOutcome{}, contracts.ErrComputerCallerUnauthorized
	}
	client := h.activeClient
	if client == nil || client.isClosed() {
		h.mu.Unlock()
		return contracts.ComputerToolCallOutcome{}, contracts.ErrComputerUnavailable
	}
	if client.screenLocked {
		h.mu.Unlock()
		return contracts.ComputerToolCallOutcome{}, contracts.ErrComputerPaused
	}

	reqID := "cu_list_" + uuid.NewString()
	pending := &pendingOperation{
		requestID: reqID,
		operation: "list_windows",
		respCh:    make(chan *corev1.ComputerCommandResponse, 1),
	}
	h.controlPending[reqID] = pending

	remainingMs := uint32(15_000)
	if dl, ok := ctx.Deadline(); ok {
		if d := dl.Sub(h.clock.Now()); d > 0 && d < 15*time.Second {
			remainingMs = uint32(d / time.Millisecond)
			if remainingMs == 0 {
				remainingMs = 1
			}
		}
	}
	cmdFrame := &corev1.ComputerDaemonFrame{
		Payload: &corev1.ComputerDaemonFrame_CommandRequest{
			CommandRequest: &corev1.ComputerCommandRequest{
				RequestId:   reqID,
				SessionId:   auth.SessionID,
				TurnId:      auth.TurnID,
				Operation:   "list_windows",
				PayloadJson: "{}",
				RemainingMs: remainingMs,
			},
		},
	}
	h.mu.Unlock()

	defer h.deleteControlPending(reqID, pending)

	if !client.tryEnqueueFrame(cmdFrame) {
		return contracts.ComputerToolCallOutcome{}, contracts.ErrComputerUnavailable
	}

	select {
	case resp := <-pending.respCh:
		if resp == nil {
			return contracts.ComputerToolCallOutcome{}, contracts.ErrComputerUnavailable
		}
		if !resp.GetOk() {
			return contracts.ComputerToolCallOutcome{
				Delivery:     contracts.ComputerDeliveryNotDispatched,
				ErrorCode:    resp.GetErrorCode(),
				ErrorMessage: resp.GetErrorMessage(),
			}, mapComputerErrorCode(resp.GetErrorCode(), resp.GetErrorMessage())
		}
		return contracts.ComputerToolCallOutcome{
			Delivery:   contracts.ComputerDeliveryNotDispatched,
			ResultJSON: resp.GetResultJson(),
		}, nil
	case <-client.doneCh:
		return contracts.ComputerToolCallOutcome{}, contracts.ErrComputerUnavailable
	case <-ctx.Done():
		return contracts.ComputerToolCallOutcome{}, ctx.Err()
	}
}

func (h *BridgeHub) executeSelectOrOpenWindow(ctx context.Context, params contracts.ComputerToolCallParams) (contracts.ComputerToolCallOutcome, error) {
	auth := params.Auth
	var prevEffects []revocationEffect

	h.mu.Lock()
	if !h.isComputerUseEnabled(ctx) {
		h.mu.Unlock()
		return contracts.ComputerToolCallOutcome{}, contracts.ErrComputerUseDisabled
	}
	if h.activeLease == nil {
		if err, ok := h.lookupTerminatedLeaseErrLocked(auth); ok {
			h.mu.Unlock()
			return contracts.ComputerToolCallOutcome{}, err
		}
	}
	client := h.activeClient
	if client == nil || client.isClosed() {
		h.mu.Unlock()
		return contracts.ComputerToolCallOutcome{}, contracts.ErrComputerUnavailable
	}
	if client.screenLocked {
		h.mu.Unlock()
		return contracts.ComputerToolCallOutcome{}, contracts.ErrComputerPaused
	}
	if h.startingTurnSessionID != "" || h.bindingSessionID != "" {
		h.mu.Unlock()
		return contracts.ComputerToolCallOutcome{}, contracts.ErrComputerBusy
	}
	if h.activeLease != nil && !h.activeLease.revoked {
		if !matchesLeaseAuth(h.activeLease, auth) {
			h.mu.Unlock()
			return contracts.ComputerToolCallOutcome{}, contracts.ErrComputerCallerUnauthorized
		}
		// 同一会话切换目标软件/窗口时，先干净释放旧窗口租约。
		prevEffects = h.revokeActiveLeaseLocked("switched_window", contracts.ErrComputerStopped, contracts.ComputerControlStateStopped)
	}

	h.bindingSessionID = auth.SessionID
	h.nextControlEpoch++
	epoch := h.nextControlEpoch
	leaseID := "cu_lease_" + uuid.NewString()
	reqID := "cu_bind_" + uuid.NewString()
	pending := &pendingOperation{
		requestID:    reqID,
		operation:    params.Operation,
		controlEpoch: epoch,
		respCh:       make(chan *corev1.ComputerCommandResponse, 1),
	}
	h.controlPending[reqID] = pending

	remainingMs := uint32(70_000)
	if dl, ok := ctx.Deadline(); ok {
		if d := dl.Sub(h.clock.Now()); d > 0 && d < 70*time.Second {
			remainingMs = uint32(d / time.Millisecond)
			if remainingMs == 0 {
				remainingMs = 1
			}
		}
	}
	cmdFrame := &corev1.ComputerDaemonFrame{
		Payload: &corev1.ComputerDaemonFrame_CommandRequest{
			CommandRequest: &corev1.ComputerCommandRequest{
				RequestId:    reqID,
				LeaseId:      leaseID,
				SessionId:    auth.SessionID,
				TurnId:       auth.TurnID,
				ControlEpoch: epoch,
				Operation:    params.Operation,
				PayloadJson:  params.ArgumentsJSON,
				RemainingMs:  remainingMs,
			},
		},
	}
	h.mu.Unlock()

	h.applyRevocationEffects(ctx, prevEffects)

	clearBinding := func() {
		h.mu.Lock()
		if h.bindingSessionID == auth.SessionID {
			h.bindingSessionID = ""
		}
		if cur, ok := h.controlPending[reqID]; ok && cur == pending {
			delete(h.controlPending, reqID)
		}
		h.mu.Unlock()
	}

	if !client.tryEnqueueFrame(cmdFrame) {
		clearBinding()
		return contracts.ComputerToolCallOutcome{}, contracts.ErrComputerUnavailable
	}

	var resp *corev1.ComputerCommandResponse
	select {
	case resp = <-pending.respCh:
	case <-client.doneCh:
		clearBinding()
		return contracts.ComputerToolCallOutcome{}, contracts.ErrComputerUnavailable
	case <-ctx.Done():
		client.enqueueCancel(&corev1.ComputerCancelCommand{
			RequestId: reqID,
			LeaseId:   leaseID,
			Reason:    "caller_canceled",
		})
		clearBinding()
		return contracts.ComputerToolCallOutcome{}, ctx.Err()
	}

	if resp == nil {
		clearBinding()
		return contracts.ComputerToolCallOutcome{}, contracts.ErrComputerUnavailable
	}
	if !resp.GetOk() {
		clearBinding()
		return contracts.ComputerToolCallOutcome{
			Delivery:     contracts.ComputerDeliveryNotDispatched,
			ErrorCode:    resp.GetErrorCode(),
			ErrorMessage: resp.GetErrorMessage(),
		}, mapComputerErrorCode(resp.GetErrorCode(), resp.GetErrorMessage())
	}

	var meta struct {
		Bound                *bool  `json:"bound"`
		AppID                string `json:"app_id"`
		AppName              string `json:"app_name"`
		TargetAlias          string `json:"target_alias"`
		TargetFingerprint    string `json:"target_fingerprint"`
		NewlyAuthorizedAppID string `json:"newly_authorized_app_id"`
	}
	_ = json.Unmarshal([]byte(resp.GetResultJson()), &meta)

	if grantedID := contracts.NormalizeComputerAppID(meta.NewlyAuthorizedAppID); grantedID != "" {
		if err := h.persistAllowedApp(ctx, grantedID); err != nil {
			slog.Warn("computer.persist_allowed_app_failed", "error", err)
		}
	}

	isBound := true
	if meta.Bound != nil {
		isBound = *meta.Bound
	}
	if !isBound {
		clearBinding()
		return contracts.ComputerToolCallOutcome{
			Delivery:   contracts.ComputerDeliveryNotDispatched,
			ResultJSON: resp.GetResultJson(),
		}, nil
	}

	now := h.clock.Now()
	caller := strings.TrimSpace(auth.Caller)
	if caller == "" {
		if auth.Scope == contracts.MCPTokenScopeSession {
			caller = "external_top_level"
		} else {
			caller = callerBambooTopLevel
		}
	}
	alias := strings.TrimSpace(meta.TargetAlias)
	if alias == "" {
		alias = strings.TrimSpace(meta.AppName)
	}
	if alias == "" {
		alias = "desktop_window"
	}

	var notice *corev1.ComputerControlStateNotice
	h.mu.Lock()
	if h.bindingSessionID == auth.SessionID {
		h.bindingSessionID = ""
	}
	if cur, ok := h.controlPending[reqID]; ok && cur == pending {
		delete(h.controlPending, reqID)
	}
	if h.activeClient != client || client.isClosed() || !h.isComputerUseEnabled(ctx) {
		h.mu.Unlock()
		client.enqueueRevoke(&corev1.ComputerRevokeLease{
			LeaseId:   leaseID,
			SessionId: auth.SessionID,
			TurnId:    auth.TurnID,
			Reason:    "bind_aborted",
		})
		return contracts.ComputerToolCallOutcome{}, contracts.ErrComputerUnavailable
	}

	lease := &activeComputerLease{
		leaseID:              leaseID,
		sessionID:            auth.SessionID,
		turnID:               auth.TurnID,
		clientID:             client.clientID,
		connectionGeneration: client.generation,
		controlEpoch:         epoch,
		caller:               caller,
		appID:                contracts.NormalizeComputerAppID(meta.AppID),
		targetAlias:          alias,
		targetFingerprint:    strings.TrimSpace(meta.TargetFingerprint),
		state:                contracts.ComputerControlStateActive,
		firstObserveRequired: true,
		readyCh:              make(chan struct{}),
		revokeCh:             make(chan struct{}),
		idleTimeout:          defaultLeaseIdleTimeout,
		hardDeadline:         now.Add(defaultLeaseHardTimeout),
		client:               client,
	}
	close(lease.readyCh)
	lease.idleTimer = h.clock.AfterFunc(defaultLeaseIdleTimeout, func() {
		h.onLeaseIdleTimeout(lease)
	})
	lease.hardTimer = h.clock.AfterFunc(defaultLeaseHardTimeout, func() {
		h.onLeaseHardTimeout(lease)
	})
	h.activeLease = lease
	notice = h.buildNoticeLocked(lease, contracts.ComputerControlStateActive, "started")
	h.mu.Unlock()

	if notice != nil {
		h.emitNotice(notice)
	}
	return contracts.ComputerToolCallOutcome{
		Delivery:   contracts.ComputerDeliveryDispatched,
		ResultJSON: resp.GetResultJson(),
	}, nil
}

func (h *BridgeHub) deleteControlPending(reqID string, pending *pendingOperation) {
	h.mu.Lock()
	if cur, ok := h.controlPending[reqID]; ok && cur == pending {
		delete(h.controlPending, reqID)
	}
	h.mu.Unlock()
}

func (h *BridgeHub) executeStatusOperation(ctx context.Context, auth contracts.MCPCallAuthContext, lease *activeComputerLease) (contracts.ComputerToolCallOutcome, error) {
	h.mu.Lock()
	if !h.isComputerUseEnabled(ctx) {
		h.mu.Unlock()
		return contracts.ComputerToolCallOutcome{}, contracts.ErrComputerUseDisabled
	}
	if h.activeLease != lease || !matchesLeaseAuth(lease, auth) {
		if err, ok := h.lookupTerminatedLeaseErrLocked(auth); ok {
			h.mu.Unlock()
			return contracts.ComputerToolCallOutcome{}, err
		}
		h.mu.Unlock()
		return contracts.ComputerToolCallOutcome{}, contracts.ErrComputerCallerUnauthorized
	}
	if lease.revoked {
		err := lease.stopErr
		if err == nil {
			err = contracts.ErrComputerStopped
		}
		h.mu.Unlock()
		return contracts.ComputerToolCallOutcome{}, err
	}
	allowedApps := h.allowedApps(ctx)
	if allowedApps == nil {
		allowedApps = []string{}
	}
	payload := struct {
		ComputerUseEnabled   bool                           `json:"computer_use_enabled"`
		WindowBound          bool                           `json:"window_bound"`
		LeaseID              string                         `json:"lease_id"`
		State                contracts.ComputerControlState `json:"state"`
		ControlEpoch         uint64                         `json:"control_epoch"`
		TargetAlias          string                         `json:"target_alias"`
		AppID                string                         `json:"app_id,omitempty"`
		FirstObserveRequired bool                           `json:"first_observe_required"`
		LastDeliveryUnknown  bool                           `json:"last_delivery_unknown"`
		LocalClientAttached  bool                           `json:"local_client_attached"`
		ImagesEnabled        bool                           `json:"images_enabled"`
		AllowedApps          []string                       `json:"allowed_apps"`
	}{
		ComputerUseEnabled:   true,
		WindowBound:          true,
		LeaseID:              lease.leaseID,
		State:                lease.state,
		ControlEpoch:         lease.controlEpoch,
		TargetAlias:          lease.targetAlias,
		AppID:                lease.appID,
		FirstObserveRequired: lease.firstObserveRequired,
		LastDeliveryUnknown:  lease.lastDeliveryUnknown,
		LocalClientAttached:  lease.client != nil && !lease.client.isClosed(),
		ImagesEnabled:        h.areImagesEnabled(ctx),
		AllowedApps:          allowedApps,
	}
	h.mu.Unlock()

	raw, err := json.Marshal(payload)
	if err != nil {
		return contracts.ComputerToolCallOutcome{}, err
	}
	return contracts.ComputerToolCallOutcome{
		Delivery:   contracts.ComputerDeliveryNotDispatched,
		ResultJSON: string(raw),
	}, nil
}

func (h *BridgeHub) executeReleaseOperation(ctx context.Context, auth contracts.MCPCallAuthContext, lease *activeComputerLease) (contracts.ComputerToolCallOutcome, error) {
	var effects []revocationEffect

	h.mu.Lock()
	if !h.isComputerUseEnabled(ctx) {
		h.mu.Unlock()
		return contracts.ComputerToolCallOutcome{}, contracts.ErrComputerUseDisabled
	}
	if h.activeLease != lease || !matchesLeaseAuth(lease, auth) {
		if err, ok := h.lookupTerminatedLeaseErrLocked(auth); ok {
			h.mu.Unlock()
			return contracts.ComputerToolCallOutcome{}, err
		}
		h.mu.Unlock()
		return contracts.ComputerToolCallOutcome{}, contracts.ErrComputerCallerUnauthorized
	}
	if lease.revoked {
		err := lease.stopErr
		if err == nil {
			err = contracts.ErrComputerStopped
		}
		h.mu.Unlock()
		return contracts.ComputerToolCallOutcome{}, err
	}
	effects = h.revokeActiveLeaseLocked("released_by_agent", contracts.ErrComputerStopped, contracts.ComputerControlStateStopped)
	h.mu.Unlock()

	h.applyRevocationEffects(ctx, effects)
	return contracts.ComputerToolCallOutcome{
		Delivery:   contracts.ComputerDeliveryNotDispatched,
		ResultJSON: `{"released":true}`,
	}, nil
}

func (h *BridgeHub) executeRemoteOperation(ctx context.Context, params contracts.ComputerToolCallParams, lease *activeComputerLease) (contracts.ComputerToolCallOutcome, error) {
	var (
		client      *attachedDesktopClient
		pending     *pendingOperation
		remainingMs uint32
	)

	h.mu.Lock()
	if !h.isComputerUseEnabled(ctx) {
		h.mu.Unlock()
		return contracts.ComputerToolCallOutcome{}, contracts.ErrComputerUseDisabled
	}
	if h.activeLease != lease || !matchesLeaseAuth(lease, params.Auth) {
		if err, ok := h.lookupTerminatedLeaseErrLocked(params.Auth); ok {
			h.mu.Unlock()
			return contracts.ComputerToolCallOutcome{}, err
		}
		h.mu.Unlock()
		return contracts.ComputerToolCallOutcome{}, contracts.ErrComputerCallerUnauthorized
	}
	if lease.revoked {
		err := lease.stopErr
		if err == nil {
			err = contracts.ErrComputerStopped
		}
		h.mu.Unlock()
		return contracts.ComputerToolCallOutcome{}, err
	}
	if lease.lastDeliveryUnknown || lease.state == contracts.ComputerControlStateUnknown {
		h.mu.Unlock()
		return contracts.ComputerToolCallOutcome{Delivery: contracts.ComputerDeliveryUnknown}, contracts.ErrComputerDeliveryUnknown
	}
	switch lease.state {
	case contracts.ComputerControlStatePausedByHuman:
		h.mu.Unlock()
		return contracts.ComputerToolCallOutcome{}, contracts.ErrComputerPaused
	case contracts.ComputerControlStateStopped:
		h.mu.Unlock()
		return contracts.ComputerToolCallOutcome{}, contracts.ErrComputerStopped
	}
	if params.Operation == "act" && lease.firstObserveRequired {
		h.mu.Unlock()
		return contracts.ComputerToolCallOutcome{Delivery: contracts.ComputerDeliveryNotDispatched}, contracts.ErrComputerStaleSnapshot
	}
	if lease.pending != nil {
		h.mu.Unlock()
		return contracts.ComputerToolCallOutcome{}, contracts.ErrComputerBusy
	}
	client = lease.client
	if client == nil || client.isClosed() {
		h.mu.Unlock()
		return contracts.ComputerToolCallOutcome{}, contracts.ErrComputerUnavailable
	}

	remaining := lease.hardDeadline.Sub(h.clock.Now())
	if remaining <= 0 {
		effects := h.revokeActiveLeaseLocked("hard_timeout", contracts.ErrComputerStopped, contracts.ComputerControlStateStopped)
		h.mu.Unlock()
		h.applyRevocationEffects(ctx, effects)
		return contracts.ComputerToolCallOutcome{}, contracts.ErrComputerStopped
	}
	if dl, ok := ctx.Deadline(); ok {
		if ctxRem := dl.Sub(h.clock.Now()); ctxRem < remaining {
			remaining = ctxRem
		}
	}
	if remaining <= 0 {
		h.mu.Unlock()
		return contracts.ComputerToolCallOutcome{}, context.DeadlineExceeded
	}
	remainingMs = uint32(remaining / time.Millisecond)
	if remainingMs == 0 {
		remainingMs = 1
	}

	reqID := "cu_req_" + uuid.NewString()
	pending = &pendingOperation{
		requestID:    reqID,
		operation:    params.Operation,
		controlEpoch: lease.controlEpoch,
		respCh:       make(chan *corev1.ComputerCommandResponse, 1),
	}
	lease.pending = pending
	cmdFrame := &corev1.ComputerDaemonFrame{
		Payload: &corev1.ComputerDaemonFrame_CommandRequest{
			CommandRequest: &corev1.ComputerCommandRequest{
				RequestId:    reqID,
				LeaseId:      lease.leaseID,
				SessionId:    lease.sessionID,
				TurnId:       lease.turnID,
				ControlEpoch: lease.controlEpoch,
				Operation:    params.Operation,
				PayloadJson:  params.ArgumentsJSON,
				RemainingMs:  remainingMs,
				IncludeImage: params.IncludeImage,
			},
		},
	}
	h.mu.Unlock()

	if !client.tryEnqueueFrame(cmdFrame) {
		h.clearPendingIfMatch(lease, pending)
		return contracts.ComputerToolCallOutcome{}, contracts.ErrComputerUnavailable
	}

	select {
	case resp := <-pending.respCh:
		return h.finalizeCommandResponse(ctx, lease, pending, resp)
	case <-lease.revokeCh:
		// 竞态补偿：撤销前若响应帧已同时就绪，优先读取明确响应避免误判 unknown。
		select {
		case resp := <-pending.respCh:
			return h.finalizeCommandResponse(ctx, lease, pending, resp)
		default:
		}
		return h.handlePendingInterrupted(ctx, lease, pending, h.leaseStopErr(lease))
	case <-client.doneCh:
		select {
		case resp := <-pending.respCh:
			return h.finalizeCommandResponse(ctx, lease, pending, resp)
		default:
		}
		return h.handlePendingInterrupted(ctx, lease, pending, contracts.ErrComputerUnavailable)
	case <-ctx.Done():
		client.enqueueCancel(&corev1.ComputerCancelCommand{
			RequestId: pending.requestID,
			LeaseId:   lease.leaseID,
			Reason:    "caller_canceled",
		})
		return h.handlePendingCanceled(ctx, lease, pending, ctx.Err())
	}
}

func (h *BridgeHub) handlePendingInterrupted(_ context.Context, lease *activeComputerLease, pending *pendingOperation, baseErr error) (contracts.ComputerToolCallOutcome, error) {
	h.mu.Lock()
	if lease.pending == pending {
		lease.pending = nil
	}
	if pending.operation == "act" {
		if pending.enteredActiveDispatch || !pending.sawAwaitingConfirmation {
			lease.lastDeliveryUnknown = true
			lease.state = contracts.ComputerControlStateUnknown
			h.recordTerminatedLeaseLocked(lease, contracts.ErrComputerDeliveryUnknown)
			h.mu.Unlock()
			return contracts.ComputerToolCallOutcome{Delivery: contracts.ComputerDeliveryUnknown}, contracts.ErrComputerDeliveryUnknown
		}
		h.mu.Unlock()
		return contracts.ComputerToolCallOutcome{Delivery: contracts.ComputerDeliveryNotDispatched}, baseErr
	}
	h.mu.Unlock()
	return contracts.ComputerToolCallOutcome{Delivery: contracts.ComputerDeliveryNotDispatched}, baseErr
}

func (h *BridgeHub) handlePendingCanceled(_ context.Context, lease *activeComputerLease, pending *pendingOperation, cancelErr error) (contracts.ComputerToolCallOutcome, error) {
	var notice *corev1.ComputerControlStateNotice

	h.mu.Lock()
	pending.canceled = true
	if lease.pending == pending {
		lease.pending = nil
	}
	if pending.operation == "act" && (pending.enteredActiveDispatch || !pending.sawAwaitingConfirmation) {
		notice = h.markLeaseUnknownLocked(lease, "delivery_unknown")
		h.mu.Unlock()
		if notice != nil {
			h.emitNotice(notice)
		}
		return contracts.ComputerToolCallOutcome{Delivery: contracts.ComputerDeliveryUnknown}, contracts.ErrComputerDeliveryUnknown
	}
	h.mu.Unlock()
	return contracts.ComputerToolCallOutcome{Delivery: contracts.ComputerDeliveryNotDispatched}, cancelErr
}

func (h *BridgeHub) finalizeCommandResponse(ctx context.Context, lease *activeComputerLease, pending *pendingOperation, resp *corev1.ComputerCommandResponse) (contracts.ComputerToolCallOutcome, error) {
	delivery := protoDeliveryToContract(resp.GetDelivery())
	var notice *corev1.ComputerControlStateNotice

	h.mu.Lock()
	if lease.pending == pending {
		lease.pending = nil
	}
	if resp == nil {
		if pending.operation == "act" {
			notice = h.markLeaseUnknownLocked(lease, "delivery_unknown")
			h.mu.Unlock()
			if notice != nil {
				h.emitNotice(notice)
			}
			return contracts.ComputerToolCallOutcome{Delivery: contracts.ComputerDeliveryUnknown}, contracts.ErrComputerDeliveryUnknown
		}
		h.mu.Unlock()
		return contracts.ComputerToolCallOutcome{}, contracts.ErrComputerUnavailable
	}

	if delivery == contracts.ComputerDeliveryUnknown {
		notice = h.markLeaseUnknownLocked(lease, "delivery_unknown")
		h.mu.Unlock()
		if notice != nil {
			h.emitNotice(notice)
		}
		return contracts.ComputerToolCallOutcome{
			Delivery:     contracts.ComputerDeliveryUnknown,
			ErrorCode:    resp.GetErrorCode(),
			ErrorMessage: resp.GetErrorMessage(),
		}, contracts.ErrComputerDeliveryUnknown
	}

	if !resp.GetOk() {
		mappedErr := mapComputerErrorCode(resp.GetErrorCode(), resp.GetErrorMessage())
		var revokeEffects []revocationEffect
		switch {
		case errors.Is(mappedErr, contracts.ErrComputerPaused):
			revokeEffects = h.applyHumanInterferenceLocked(lease, contracts.ComputerControlStatePausedByHuman, "paused_by_human", contracts.ErrComputerPaused)
		case errors.Is(mappedErr, contracts.ErrComputerStopped):
			revokeEffects = h.revokeActiveLeaseLocked("stopped_by_client", contracts.ErrComputerStopped, contracts.ComputerControlStateStopped)
		case errors.Is(mappedErr, contracts.ErrComputerTargetLost):
			revokeEffects = h.revokeActiveLeaseLocked("target_lost", contracts.ErrComputerTargetLost, contracts.ComputerControlStateStopped)
		}
		h.mu.Unlock()
		h.applyRevocationEffects(ctx, revokeEffects)
		return contracts.ComputerToolCallOutcome{
			Delivery:     delivery,
			ErrorCode:    resp.GetErrorCode(),
			ErrorMessage: resp.GetErrorMessage(),
		}, mappedErr
	}

	// observe 仅在同租约、同控制代次下正常成功返回且未被接管或撤销时，才允许清除首次观察前置要求。
	if h.activeLease == lease && !lease.revoked && lease.controlEpoch == pending.controlEpoch &&
		(lease.state == contracts.ComputerControlStateActive || lease.state == contracts.ComputerControlStateAwaitingConfirmation) {
		if pending.operation == "observe" {
			lease.firstObserveRequired = false
		}
		lease.state = contracts.ComputerControlStateActive
		h.resetIdleTimerLocked(lease)
	}
	h.mu.Unlock()

	if !h.isComputerUseEnabled(ctx) {
		return contracts.ComputerToolCallOutcome{}, contracts.ErrComputerUseDisabled
	}

	return contracts.ComputerToolCallOutcome{
		Delivery:      delivery,
		ErrorCode:     resp.GetErrorCode(),
		ErrorMessage:  resp.GetErrorMessage(),
		ResultJSON:    resp.GetResultJson(),
		ImagePNG:      resp.GetImagePng(),
		ImageMimeType: resp.GetImageMimeType(),
	}, nil
}

func (h *BridgeHub) handleLeaseStateUpdate(client *attachedDesktopClient, update *corev1.ComputerLeaseStateUpdate) {
	if update == nil {
		return
	}

	var (
		notice        *corev1.ComputerControlStateNotice
		revokeEffects []revocationEffect
	)

	h.mu.Lock()
	if h.activeClient != client || client.isClosed() {
		h.mu.Unlock()
		return
	}
	lease := h.activeLease
	if lease == nil || lease.client != client || lease.leaseID != update.GetLeaseId() || lease.controlEpoch != update.GetControlEpoch() || lease.revoked {
		h.mu.Unlock()
		return
	}

	if !update.GetTargetAlive() {
		revokeEffects = h.revokeActiveLeaseLocked("target_lost", contracts.ErrComputerTargetLost, contracts.ComputerControlStateStopped)
		h.mu.Unlock()
		h.applyRevocationEffects(context.Background(), revokeEffects)
		return
	}

	switch update.GetState() {
	case corev1.ComputerControlState_COMPUTER_CONTROL_STATE_AWAITING_CONFIRMATION:
		if lease.pending != nil {
			lease.pending.sawAwaitingConfirmation = true
		}
		// 严格遵守：等待人工确认期间绝不重置 idleTimer 或 hardTimer！
		lease.state = contracts.ComputerControlStateAwaitingConfirmation
		notice = h.buildNoticeLocked(lease, contracts.ComputerControlStateAwaitingConfirmation, sanitizeNoticeReason(update.GetReason(), "awaiting_confirmation"))
	case corev1.ComputerControlState_COMPUTER_CONTROL_STATE_ACTIVE:
		if lease.pending != nil && lease.pending.sawAwaitingConfirmation {
			lease.pending.enteredActiveDispatch = true
		}
		lease.state = contracts.ComputerControlStateActive
		notice = h.buildNoticeLocked(lease, contracts.ComputerControlStateActive, sanitizeNoticeReason(update.GetReason(), "active"))
	case corev1.ComputerControlState_COMPUTER_CONTROL_STATE_PAUSED_BY_HUMAN:
		revokeEffects = h.applyHumanInterferenceLocked(lease, contracts.ComputerControlStatePausedByHuman, sanitizeNoticeReason(update.GetReason(), "paused_by_human"), contracts.ErrComputerPaused)
	case corev1.ComputerControlState_COMPUTER_CONTROL_STATE_STOPPED:
		revokeEffects = h.revokeActiveLeaseLocked(sanitizeNoticeReason(update.GetReason(), "stopped_by_human"), contracts.ErrComputerStopped, contracts.ComputerControlStateStopped)
	case corev1.ComputerControlState_COMPUTER_CONTROL_STATE_UNKNOWN:
		notice = h.markLeaseUnknownLocked(lease, "delivery_unknown")
	}
	h.mu.Unlock()

	if notice != nil {
		h.emitNotice(notice)
	}
	h.applyRevocationEffects(context.Background(), revokeEffects)
}

func (h *BridgeHub) handleCommandResponse(client *attachedDesktopClient, resp *corev1.ComputerCommandResponse) {
	if resp == nil {
		return
	}

	h.mu.Lock()
	if h.activeClient != client || client.isClosed() {
		h.mu.Unlock()
		return
	}
	if ctrlPending, ok := h.controlPending[resp.GetRequestId()]; ok && ctrlPending != nil && !ctrlPending.canceled {
		delete(h.controlPending, resp.GetRequestId())
		h.mu.Unlock()
		select {
		case ctrlPending.respCh <- resp:
		default:
		}
		return
	}
	lease := h.activeLease
	if lease == nil || lease.leaseID != resp.GetLeaseId() || lease.controlEpoch != resp.GetControlEpoch() {
		h.mu.Unlock()
		return
	}
	pending := lease.pending
	if pending == nil || pending.requestID != resp.GetRequestId() || pending.canceled {
		h.mu.Unlock()
		return
	}
	lease.pending = nil
	h.mu.Unlock()

	select {
	case pending.respCh <- resp:
	default:
	}
}

// ==============================
// 撤销、超时与防重入清理（C1/C2/C5）
// ==============================

// InvalidatePreparedForSession 销毁指定会话尚未兑换的全部预检票据并推进控制代次。
func (h *BridgeHub) InvalidatePreparedForSession(sessionID, _ string) {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return
	}
	h.mu.Lock()
	h.sessionInvalidationSeq[sessionID]++
	h.deletePreparedTicketsForSessionLocked(sessionID)
	h.mu.Unlock()
}

// RevokeTurn 立即撤销指定会话与轮次的活跃租约、预检票据及一次性 MCP 令牌。
func (h *BridgeHub) RevokeTurn(ctx context.Context, sessionID, turnID, reason string) {
	sessionID = strings.TrimSpace(sessionID)
	turnID = strings.TrimSpace(turnID)
	if sessionID == "" {
		return
	}

	var (
		effects     []revocationEffect
		tokenIssuer contracts.MCPTurnTokenIssuer
	)

	h.mu.Lock()
	h.sessionInvalidationSeq[sessionID]++
	h.deletePreparedTicketsForSessionLocked(sessionID)
	tokenIssuer = h.tokenIssuer
	for id, rec := range h.terminatedLeases {
		if rec.sessionID == sessionID && (turnID == "" || rec.turnID == turnID) && rec.pendingSettlement {
			rec.pendingSettlement = false
			h.terminatedLeases[id] = rec
		}
	}
	if h.activeLease != nil && h.activeLease.sessionID == sessionID && (turnID == "" || h.activeLease.turnID == "" || h.activeLease.turnID == turnID) {
		effects = h.revokeActiveLeaseLocked(sanitizeNoticeReason(reason, "turn_revoked"), contracts.ErrComputerStopped, contracts.ComputerControlStateStopped)
	}
	h.mu.Unlock()

	if tokenIssuer != nil {
		if turnID != "" {
			tokenIssuer.RevokeComputerTurnToken(sessionID, turnID)
		} else {
			tokenIssuer.RevokeSessionComputerTurnTokens(sessionID)
		}
	}
	h.applyRevocationEffects(ctx, effects)
}

// RevokeSession 释放指定会话名下全部预检票据、活跃占用与逐轮令牌。
func (h *BridgeHub) RevokeSession(ctx context.Context, sessionID, reason string) {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return
	}

	var (
		effects     []revocationEffect
		tokenIssuer contracts.MCPTurnTokenIssuer
	)

	h.mu.Lock()
	h.sessionInvalidationSeq[sessionID]++
	h.deletePreparedTicketsForSessionLocked(sessionID)
	tokenIssuer = h.tokenIssuer
	if h.activeLease != nil && h.activeLease.sessionID == sessionID {
		effects = h.revokeActiveLeaseLocked(sanitizeNoticeReason(reason, "session_revoked"), contracts.ErrComputerStopped, contracts.ComputerControlStateStopped)
	}
	h.mu.Unlock()

	if tokenIssuer != nil {
		tokenIssuer.RevokeSessionComputerTurnTokens(sessionID)
	}
	h.applyRevocationEffects(ctx, effects)
}

// RevokeAll 立即撤销全局全部预检票据、活跃桌面占用与所有逐轮令牌。
func (h *BridgeHub) RevokeAll(ctx context.Context, reason string) {
	var (
		effects     []revocationEffect
		tokenIssuer contracts.MCPTurnTokenIssuer
		sessionIDs  []string
	)

	h.mu.Lock()
	tokenIssuer = h.tokenIssuer
	for k, t := range h.tickets {
		if t.expiryTimer != nil {
			t.expiryTimer.Stop()
		}
		h.sessionInvalidationSeq[t.sessionID]++
		sessionIDs = append(sessionIDs, t.sessionID)
		delete(h.tickets, k)
	}
	if h.activeLease != nil {
		sessionIDs = append(sessionIDs, h.activeLease.sessionID)
		effects = h.revokeActiveLeaseLocked(sanitizeNoticeReason(reason, "revoked_all"), contracts.ErrComputerStopped, contracts.ComputerControlStateStopped)
	}
	h.mu.Unlock()

	if tokenIssuer != nil {
		seen := make(map[string]struct{}, len(sessionIDs))
		for _, sid := range sessionIDs {
			if sid == "" {
				continue
			}
			if _, ok := seen[sid]; ok {
				continue
			}
			seen[sid] = struct{}{}
			tokenIssuer.RevokeSessionComputerTurnTokens(sid)
		}
	}
	h.applyRevocationEffects(ctx, effects)
}

func (h *BridgeHub) onLeaseIdleTimeout(lease *activeComputerLease) {
	var effects []revocationEffect

	h.mu.Lock()
	if h.activeLease == lease && !lease.revoked {
		if h.clock.Now().Before(lease.hardDeadline) {
			effects = h.revokeActiveLeaseLocked("idle_timeout", contracts.ErrComputerStopped, contracts.ComputerControlStateStopped)
		} else {
			effects = h.revokeActiveLeaseLocked("hard_timeout", contracts.ErrComputerStopped, contracts.ComputerControlStateStopped)
		}
	}
	h.mu.Unlock()

	h.applyRevocationEffects(context.Background(), effects)
}

func (h *BridgeHub) onLeaseHardTimeout(lease *activeComputerLease) {
	var effects []revocationEffect

	h.mu.Lock()
	if h.activeLease == lease && !lease.revoked {
		effects = h.revokeActiveLeaseLocked("hard_timeout", contracts.ErrComputerStopped, contracts.ComputerControlStateStopped)
	}
	h.mu.Unlock()

	h.applyRevocationEffects(context.Background(), effects)
}

type revocationEffect struct {
	sessionID   string
	turnID      string
	leaseID     string
	reason      string
	client      *attachedDesktopClient
	notice      *corev1.ComputerControlStateNotice
	tokenIssuer contracts.MCPTurnTokenIssuer
}

func (h *BridgeHub) revokeClientResourcesLocked(client *attachedDesktopClient, reason string, stopErr error) []revocationEffect {
	for k, t := range h.tickets {
		if t.connectionGeneration == client.generation || t.clientID == client.clientID {
			if t.expiryTimer != nil {
				t.expiryTimer.Stop()
			}
			h.sessionInvalidationSeq[t.sessionID]++
			delete(h.tickets, k)
		}
	}
	if h.activeLease != nil && h.activeLease.client == client && !h.activeLease.revoked {
		return h.revokeActiveLeaseLocked(reason, stopErr, contracts.ComputerControlStateStopped)
	}
	return nil
}

func (h *BridgeHub) applyHumanInterferenceLocked(lease *activeComputerLease, state contracts.ComputerControlState, reason string, stopErr error) []revocationEffect {
	// 如果已跨过派发点仍无确认结果，升级为 UNKNOWN 阻断后续动作。
	if lease.pending != nil && lease.pending.operation == "act" && lease.pending.enteredActiveDispatch {
		notice := h.markLeaseUnknownLocked(lease, "delivery_unknown")
		var effects []revocationEffect
		if notice != nil {
			effects = append(effects, revocationEffect{notice: notice})
		}
		return effects
	}
	// 人工接管立即撤销本轮后续动作能力。
	return h.revokeActiveLeaseLocked(reason, stopErr, state)
}

func (h *BridgeHub) revokeActiveLeaseLocked(reason string, stopErr error, finalState contracts.ComputerControlState) []revocationEffect {
	lease := h.activeLease
	if lease == nil {
		return nil
	}
	h.activeLease = nil
	h.nextControlEpoch++

	if lease.idleTimer != nil {
		lease.idleTimer.Stop()
		lease.idleTimer = nil
	}
	if lease.hardTimer != nil {
		lease.hardTimer.Stop()
		lease.hardTimer = nil
	}

	slog.Info("computer.revoke", "state", finalState, "paused", errors.Is(stopErr, contracts.ErrComputerPaused))
	lease.revoked = true
	if lease.pending != nil && lease.pending.operation == "act" && lease.pending.enteredActiveDispatch {
		lease.lastDeliveryUnknown = true
		finalState = contracts.ComputerControlStateUnknown
		stopErr = contracts.ErrComputerDeliveryUnknown
		reason = "delivery_unknown"
	}
	if finalState == "" {
		finalState = contracts.ComputerControlStateStopped
	}
	if stopErr == nil {
		stopErr = contracts.ErrComputerStopped
	}
	lease.state = finalState
	lease.stopErr = stopErr
	h.recordTerminatedLeaseLocked(lease, stopErr)

	select {
	case <-lease.revokeCh:
	default:
		close(lease.revokeCh)
	}
	select {
	case <-lease.readyCh:
	default:
		close(lease.readyCh)
	}

	notice := h.buildNoticeLocked(lease, finalState, reason)
	return []revocationEffect{{
		sessionID:   lease.sessionID,
		turnID:      lease.turnID,
		leaseID:     lease.leaseID,
		reason:      reason,
		client:      lease.client,
		notice:      notice,
		tokenIssuer: h.tokenIssuer,
	}}
}

func (h *BridgeHub) markLeaseUnknownLocked(lease *activeComputerLease, reason string) *corev1.ComputerControlStateNotice {
	lease.lastDeliveryUnknown = true
	lease.state = contracts.ComputerControlStateUnknown
	lease.stopErr = contracts.ErrComputerDeliveryUnknown
	h.recordTerminatedLeaseLocked(lease, contracts.ErrComputerDeliveryUnknown)
	return h.buildNoticeLocked(lease, contracts.ComputerControlStateUnknown, reason)
}

func (h *BridgeHub) applyRevocationEffects(ctx context.Context, effects []revocationEffect) {
	for _, eff := range effects {
		if eff.tokenIssuer != nil && eff.sessionID != "" && eff.turnID != "" {
			eff.tokenIssuer.RevokeComputerTurnToken(eff.sessionID, eff.turnID)
		}
		if eff.client != nil && eff.leaseID != "" && !eff.client.isClosed() {
			eff.client.enqueueRevoke(&corev1.ComputerRevokeLease{
				LeaseId:   eff.leaseID,
				SessionId: eff.sessionID,
				TurnId:    eff.turnID,
				Reason:    eff.reason,
			})
		}
		if eff.notice != nil {
			h.emitNotice(eff.notice)
		}
	}
}

func (h *BridgeHub) deletePreparedTicketsForSessionLocked(sessionID string) {
	for k, t := range h.tickets {
		if t.sessionID == sessionID {
			if t.expiryTimer != nil {
				t.expiryTimer.Stop()
			}
			delete(h.tickets, k)
		}
	}
}

func (h *BridgeHub) resetIdleTimerLocked(lease *activeComputerLease) {
	if lease.idleTimer == nil {
		return
	}
	remaining := lease.hardDeadline.Sub(h.clock.Now())
	if remaining <= 0 {
		return
	}
	nextIdle := lease.idleTimeout
	if remaining < nextIdle {
		nextIdle = remaining
	}
	lease.idleTimer.Reset(nextIdle)
}

func (h *BridgeHub) clearPendingIfMatch(lease *activeComputerLease, pending *pendingOperation) {
	h.mu.Lock()
	if lease.pending == pending {
		lease.pending = nil
	}
	h.mu.Unlock()
}

func (h *BridgeHub) leaseStopErr(lease *activeComputerLease) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if lease.stopErr != nil {
		return lease.stopErr
	}
	return contracts.ErrComputerStopped
}

func (h *BridgeHub) buildNoticeLocked(lease *activeComputerLease, state contracts.ComputerControlState, reason string) *corev1.ComputerControlStateNotice {
	h.nextStateRevision++
	return &corev1.ComputerControlStateNotice{
		LeaseId:       lease.leaseID,
		SessionId:     lease.sessionID,
		TurnId:        lease.turnID,
		State:         contractStateToProto(state),
		ControlEpoch:  lease.controlEpoch,
		TargetAlias:   lease.targetAlias,
		Reason:        reason,
		StateRevision: h.nextStateRevision,
	}
}

func (h *BridgeHub) emitNotice(notice *corev1.ComputerControlStateNotice) {
	if notice == nil || h.publishNotice == nil {
		return
	}
	h.publishNotice(notice)
}

func (h *BridgeHub) enqueueResponse(client *attachedDesktopClient, frame *corev1.ComputerDaemonFrame) {
	if client == nil || frame == nil || client.isClosed() {
		return
	}
	if !client.tryEnqueueFrame(frame) {
		client.closeWithError(contracts.ErrComputerUnavailable)
	}
}

func (h *BridgeHub) recordTerminatedLeaseLocked(lease *activeComputerLease, err error) {
	if lease == nil || lease.leaseID == "" {
		return
	}
	if _, exists := h.terminatedLeases[lease.leaseID]; !exists {
		h.terminatedOrder = append(h.terminatedOrder, lease.leaseID)
		if len(h.terminatedOrder) > maxTerminatedLeaseHistory {
			evict := h.terminatedOrder[0]
			h.terminatedOrder = h.terminatedOrder[1:]
			delete(h.terminatedLeases, evict)
		}
	}
	h.terminatedLeases[lease.leaseID] = terminatedLeaseRecord{
		leaseID:              lease.leaseID,
		sessionID:            lease.sessionID,
		turnID:               lease.turnID,
		connectionGeneration: lease.connectionGeneration,
		controlEpoch:         lease.controlEpoch,
		caller:               lease.caller,
		err:                  err,
		pendingSettlement:    errors.Is(err, contracts.ErrComputerPaused),
	}
}

func (h *BridgeHub) lookupTerminatedLeaseErrLocked(auth contracts.MCPCallAuthContext) (error, bool) {
	// Session 凭据没有 leaseID；回报本会话尚未结算的人工接管暂停。
	if auth.Scope == contracts.MCPTokenScopeSession && auth.SessionID != "" {
		for i := len(h.terminatedOrder) - 1; i >= 0; i-- {
			rec := h.terminatedLeases[h.terminatedOrder[i]]
			if rec.sessionID != auth.SessionID {
				continue
			}
			if rec.pendingSettlement && rec.caller != "" && rec.caller != callerBambooTopLevel {
				return contracts.ErrComputerPaused, true
			}
			break
		}
		return nil, false
	}
	// 自主逐轮凭据（auto:*）在人工接管暂停后，同样在轮次结算前持续回报 ErrComputerPaused。
	if isAutonomousTurnAuth(auth) && auth.SessionID != "" && auth.TurnID != "" {
		for i := len(h.terminatedOrder) - 1; i >= 0; i-- {
			rec := h.terminatedLeases[h.terminatedOrder[i]]
			if rec.sessionID != auth.SessionID || rec.turnID != auth.TurnID {
				continue
			}
			if rec.pendingSettlement {
				return contracts.ErrComputerPaused, true
			}
			break
		}
		return nil, false
	}
	if auth.LeaseID == "" {
		return nil, false
	}
	rec, ok := h.terminatedLeases[auth.LeaseID]
	if !ok {
		return nil, false
	}
	if rec.sessionID != auth.SessionID ||
		rec.turnID != auth.TurnID ||
		rec.connectionGeneration != auth.ConnectionGeneration ||
		rec.controlEpoch != auth.ControlEpoch ||
		rec.caller != auth.Caller {
		return nil, false
	}
	if rec.err == nil {
		return contracts.ErrComputerStopped, true
	}
	return rec.err, true
}

func (h *BridgeHub) isComputerUseEnabled(ctx context.Context) bool {
	if h.cfgMgr == nil {
		return false
	}
	summary, err := h.cfgMgr.ConfigSummary(ctx)
	if err != nil || summary == nil || summary.ComputerUseEnabled == nil {
		return false
	}
	return *summary.ComputerUseEnabled
}

func (h *BridgeHub) areImagesEnabled(ctx context.Context) bool {
	if !h.isComputerUseEnabled(ctx) || h.cfgMgr == nil {
		return false
	}
	summary, err := h.cfgMgr.ConfigSummary(ctx)
	if err != nil || summary == nil || summary.ComputerUseImagesEnabled == nil {
		return false
	}
	return *summary.ComputerUseImagesEnabled
}

func (h *BridgeHub) allowedApps(ctx context.Context) []string {
	if h.cfgMgr == nil {
		return nil
	}
	if cfg, err := h.cfgMgr.Settings(ctx); err == nil && cfg != nil && cfg.ComputerUse != nil {
		return contracts.ResolveComputerUseAllowedApps(cfg.ComputerUse)
	}
	summary, err := h.cfgMgr.ConfigSummary(ctx)
	if err != nil || summary == nil || summary.ComputerUseAllowedApps == nil {
		return nil
	}
	ids := summary.ComputerUseAllowedApps.GetAppIds()
	if len(ids) == 0 {
		return nil
	}
	out := make([]string, 0, len(ids))
	for _, raw := range ids {
		if norm := contracts.NormalizeComputerAppID(raw); norm != "" {
			out = append(out, norm)
		}
	}
	return out
}

func (h *BridgeHub) allowedAppsSet(ctx context.Context) map[string]struct{} {
	apps := h.allowedApps(ctx)
	set := make(map[string]struct{}, len(apps))
	for _, id := range apps {
		set[id] = struct{}{}
	}
	return set
}

func (h *BridgeHub) persistAllowedApp(ctx context.Context, rawAppID string) error {
	appID := contracts.NormalizeComputerAppID(rawAppID)
	if appID == "" || h.cfgMgr == nil {
		return nil
	}
	existing := h.allowedApps(ctx)
	for _, id := range existing {
		if id == appID {
			return nil
		}
	}
	next := make([]string, 0, len(existing)+1)
	next = append(next, existing...)
	next = append(next, appID)
	if _, err := h.cfgMgr.UpdateSettings(ctx, contracts.SettingsPatch{
		ComputerUse: &contracts.ComputerUseConfig{
			AllowedApps: &next,
		},
	}); err != nil {
		return err
	}
	if h.onAllowedAppsChanged != nil {
		h.onAllowedAppsChanged()
	}
	return nil
}

// ==============================
// attachedDesktopClient 通道辅助与通用映射函数
// ==============================

func (c *attachedDesktopClient) isClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

func (c *attachedDesktopClient) closeWithError(err error) {
	c.closeOnce.Do(func() {
		c.mu.Lock()
		c.closed = true
		c.closeErr = err
		if c.heartbeatTimer != nil {
			c.heartbeatTimer.Stop()
			c.heartbeatTimer = nil
		}
		c.mu.Unlock()
		close(c.doneCh)
		if c.cancel != nil {
			c.cancel(err)
		}
	})
}

func (c *attachedDesktopClient) tryEnqueueFrame(frame *corev1.ComputerDaemonFrame) bool {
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
		// 仅允许有界缓冲队列（64）；慢消费者不阻塞仲裁中枢互斥锁。
		return false
	}
}

func (c *attachedDesktopClient) enqueueCancel(cmd *corev1.ComputerCancelCommand) {
	if cmd == nil {
		return
	}
	select {
	case <-c.doneCh:
		return
	case c.cancelCh <- cmd:
	default:
	}
}

func (c *attachedDesktopClient) enqueueRevoke(cmd *corev1.ComputerRevokeLease) {
	if cmd == nil {
		return
	}
	select {
	case <-c.doneCh:
		return
	case c.revokeCh <- cmd:
	default:
	}
}

func isLocalGraphicalPeerAllowed(ctx context.Context) error {
	if contracts.RequestOriginFromContext(ctx) != contracts.OriginLocalUDS {
		return contracts.ErrComputerLocalPeerDenied
	}
	peer, ok := contracts.LocalPeerInfoFromContext(ctx)
	if !ok || !peer.Verified || !peer.GraphicalSessionVerified || peer.ScreenLocked || isRelayExecutable(peer.ExecutablePath) {
		return contracts.ErrComputerLocalPeerDenied
	}
	return nil
}

func isRelayExecutable(execPath string) bool {
	base := strings.ToLower(strings.TrimSpace(filepath.Base(execPath)))
	switch base {
	case "ssh", "sshd", "sshd-session", "socat", "nc", "ncat", "netcat", "stunnel", "autossh", "tmux", "screen":
		return true
	default:
		return false
	}
}

func resolveTopLevelCaller(harnessKind string) (string, bool) {
	normalized := strings.ToLower(strings.TrimSpace(harnessKind))
	normalized = strings.TrimPrefix(normalized, "harness_kind_")
	switch normalized {
	case "", "unspecified":
		return "", false
	case "bamboo":
		return callerBambooTopLevel, true
	default:
		return normalized + "_top_level", true
	}
}

func isAutonomousTurnAuth(auth contracts.MCPCallAuthContext) bool {
	return auth.Scope == contracts.MCPTokenScopeComputerTurn &&
		strings.HasPrefix(strings.TrimSpace(auth.LeaseID), contracts.ComputerAutonomousLeasePrefix)
}

func matchesLeaseAuth(lease *activeComputerLease, auth contracts.MCPCallAuthContext) bool {
	if lease == nil {
		return false
	}
	switch auth.Scope {
	case contracts.MCPTokenScopeComputerTurn:
		if isAutonomousTurnAuth(auth) {
			return lease.sessionID == auth.SessionID &&
				(lease.turnID == "" || lease.turnID == auth.TurnID) &&
				lease.caller == auth.Caller
		}
		return lease.leaseID == auth.LeaseID &&
			lease.sessionID == auth.SessionID &&
			lease.turnID == auth.TurnID &&
			lease.connectionGeneration == auth.ConnectionGeneration &&
			lease.controlEpoch == auth.ControlEpoch &&
			lease.caller == auth.Caller
	case contracts.MCPTokenScopeSession:
		// 外部顶层引擎（Antigravity/ACP、Claude Code、Codex、Pi 等）通过会话级 MCP Token 回连，
		// 仅允许操作归属于本会话的非 Bamboo 活跃桌面租约（保持子会话与跨会话隔离）。
		return auth.SessionID != "" &&
			lease.sessionID == auth.SessionID &&
			lease.caller != "" &&
			lease.caller != callerBambooTopLevel
	default:
		return false
	}
}

func resolveTimeout(ms uint32, maxDefault time.Duration) time.Duration {
	if ms == 0 {
		return maxDefault
	}
	d := time.Duration(ms) * time.Millisecond
	if d > maxDefault {
		return maxDefault
	}
	if d < time.Millisecond {
		return time.Millisecond
	}
	return d
}

func isValidSHA256Hex(s string) bool {
	if len(s) != 64 {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil
}

func generateRandomHexToken(byteLen int) (string, error) {
	buf := make([]byte, byteLen)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf), nil
}

func cloneCapabilities(in *corev1.ComputerCapabilities) *corev1.ComputerCapabilities {
	if in == nil {
		return nil
	}
	return proto.CloneOf(in)
}

func contractStateToProto(s contracts.ComputerControlState) corev1.ComputerControlState {
	switch s {
	case contracts.ComputerControlStateIdle:
		return corev1.ComputerControlState_COMPUTER_CONTROL_STATE_IDLE
	case contracts.ComputerControlStateActive:
		return corev1.ComputerControlState_COMPUTER_CONTROL_STATE_ACTIVE
	case contracts.ComputerControlStateAwaitingConfirmation:
		return corev1.ComputerControlState_COMPUTER_CONTROL_STATE_AWAITING_CONFIRMATION
	case contracts.ComputerControlStatePausedByHuman:
		return corev1.ComputerControlState_COMPUTER_CONTROL_STATE_PAUSED_BY_HUMAN
	case contracts.ComputerControlStateStopped:
		return corev1.ComputerControlState_COMPUTER_CONTROL_STATE_STOPPED
	case contracts.ComputerControlStateUnknown:
		return corev1.ComputerControlState_COMPUTER_CONTROL_STATE_UNKNOWN
	default:
		return corev1.ComputerControlState_COMPUTER_CONTROL_STATE_UNSPECIFIED
	}
}

func protoDeliveryToContract(d corev1.ComputerDeliveryOutcome) contracts.ComputerDeliveryOutcome {
	switch d {
	case corev1.ComputerDeliveryOutcome_COMPUTER_DELIVERY_OUTCOME_NOT_DISPATCHED:
		return contracts.ComputerDeliveryNotDispatched
	case corev1.ComputerDeliveryOutcome_COMPUTER_DELIVERY_OUTCOME_DISPATCHED:
		return contracts.ComputerDeliveryDispatched
	case corev1.ComputerDeliveryOutcome_COMPUTER_DELIVERY_OUTCOME_UNKNOWN:
		return contracts.ComputerDeliveryUnknown
	default:
		return contracts.ComputerDeliveryNotDispatched
	}
}

func mapComputerErrorCode(code, message string) error {
	switch strings.ToLower(strings.TrimSpace(code)) {
	case "computer_use_disabled":
		return contracts.ErrComputerUseDisabled
	case "unavailable", "client_detached", "missing_permission":
		return contracts.ErrComputerUnavailable
	case "busy":
		return contracts.ErrComputerBusy
	case "target_lost":
		return contracts.ErrComputerTargetLost
	case "stale_snapshot":
		return contracts.ErrComputerStaleSnapshot
	case "awaiting_elevation", "uac_elevation_prompt":
		return contracts.ErrComputerAwaitingElevation
	case "elevated_target":
		return contracts.ErrComputerElevatedTarget
	case "paused_by_human", "paused", "screen_locked":
		return contracts.ErrComputerPaused
	case "denied", "user_denied":
		return contracts.ErrComputerDenied
	case "stopped", "revoked":
		return contracts.ErrComputerStopped
	case "delivery_unknown", "unknown":
		return contracts.ErrComputerDeliveryUnknown
	case "unauthorized":
		return contracts.ErrComputerCallerUnauthorized
	case "local_peer_denied":
		return contracts.ErrComputerLocalPeerDenied
	default:
		if strings.TrimSpace(message) != "" {
			return errors.New(message)
		}
		return contracts.ErrComputerUnavailable
	}
}

func errorCodeFromErr(err error) string {
	switch {
	case errors.Is(err, contracts.ErrComputerUseDisabled):
		return "computer_use_disabled"
	case errors.Is(err, contracts.ErrComputerBusy):
		return "busy"
	case errors.Is(err, contracts.ErrComputerTargetLost):
		return "target_lost"
	case errors.Is(err, contracts.ErrComputerStaleSnapshot):
		return "stale_snapshot"
	case errors.Is(err, contracts.ErrComputerAwaitingElevation):
		return "awaiting_elevation"
	case errors.Is(err, contracts.ErrComputerElevatedTarget):
		return "elevated_target"
	case errors.Is(err, contracts.ErrComputerPaused):
		return "paused_by_human"
	case errors.Is(err, contracts.ErrComputerDenied):
		return "denied"
	case errors.Is(err, contracts.ErrComputerStopped):
		return "stopped"
	case errors.Is(err, contracts.ErrComputerDeliveryUnknown):
		return "delivery_unknown"
	case errors.Is(err, contracts.ErrComputerCallerUnauthorized):
		return "unauthorized"
	case errors.Is(err, contracts.ErrComputerLocalPeerDenied):
		return "local_peer_denied"
	default:
		return "unavailable"
	}
}

func sanitizeNoticeReason(raw, fallback string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "started", "active", "awaiting_confirmation", "paused_by_human", "stopped",
		"stopped_by_human", "stopped_by_client", "released_by_agent", "idle_timeout",
		"hard_timeout", "heartbeat_timeout", "screen_locked", "target_lost",
		"delivery_unknown", "turn_settled", "ordinary_command", "session_cleanup",
		"daemon_shutdown", "computer_use_disabled", "app_authorization_revoked",
		"switched_window", "client_detached", "client_reattached",
		"independent_stop_unavailable", "interrupt", "mid_turn_cutover":
		return strings.ToLower(strings.TrimSpace(raw))
	default:
		return fallback
	}
}
