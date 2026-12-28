package daemon

import (
	"context"
	"errors"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// ComputerService 本机专用 gRPC 服务端适配器（仅挂载于 UDS 插件）
// ==============================

// ComputerServiceHub 定义 [ComputerServer] 所需的后端仲裁与能力查询最小契约，
// 保持 internal/daemon 对 internal/computer 实现包的零耦合。
type ComputerServiceHub interface {
	contracts.ComputerBackend
	// AttachStream 接管已通过本机图形 UDS 核验的客户端双向控制流直至断连或取消。
	AttachStream(stream corev1.ComputerService_AttachComputerClientServer) error
	// Capabilities 返回当前本机桌面环境探测到的 Computer Use 可用操作能力快照。
	Capabilities() *corev1.ComputerCapabilities
}

// ComputerServer 实现 verdor.core.v1.ComputerServiceServer，并强制校验 OriginLocalUDS 与本机图形会话凭据。
type ComputerServer struct {
	corev1.UnimplementedComputerServiceServer
	hub ComputerServiceHub
}

// NewComputerServer 创建绑定本机 Computer Use 控制中枢的 [ComputerServer] 实例。
func NewComputerServer(hub ComputerServiceHub) *ComputerServer {
	return &ComputerServer{hub: hub}
}

// AttachComputerClient 仅允许经由本机 UDS 且通过图形登录会话校验的桌面客户端接入双向控制流。
func (s *ComputerServer) AttachComputerClient(stream corev1.ComputerService_AttachComputerClientServer) error {
	if stream == nil || s == nil || s.hub == nil {
		return status.Error(codes.Unavailable, "computer use backend unavailable")
	}
	if err := ensureLocalGraphicalUDSPeer(stream.Context()); err != nil {
		return err
	}
	if err := s.hub.AttachStream(stream); err != nil {
		return mapComputerGRPCError(err)
	}
	return nil
}

// GetComputerControlStatus 查询本机 Computer Use 能力开关与当前租约脱敏状态；非可信本机 UDS 节点一律拒绝。
func (s *ComputerServer) GetComputerControlStatus(ctx context.Context, req *corev1.GetComputerControlStatusRequest) (*corev1.GetComputerControlStatusResponse, error) {
	if err := ensureLocalGraphicalUDSPeer(ctx); err != nil {
		return nil, err
	}
	if s == nil || s.hub == nil {
		return &corev1.GetComputerControlStatusResponse{
			State: corev1.ComputerControlState_COMPUTER_CONTROL_STATE_IDLE,
		}, nil
	}

	sessionID := ""
	if req != nil {
		sessionID = strings.TrimSpace(req.GetSessionId())
	}
	summary := s.hub.Status(ctx, contracts.MCPCallAuthContext{SessionID: sessionID})
	return &corev1.GetComputerControlStatusResponse{
		ComputerUseEnabled:  summary.ComputerUseEnabled,
		ImagesEnabled:       summary.ImagesEnabled,
		LocalClientAttached: summary.LocalClientAttached,
		Capabilities:        s.hub.Capabilities(),
		ActiveLeaseId:       summary.ActiveLeaseID,
		ActiveSessionId:     summary.ActiveSessionID,
		ActiveTurnId:        summary.ActiveTurnID,
		State:               contractComputerStateToProto(summary.State),
		ControlEpoch:        summary.ControlEpoch,
		TargetAlias:         summary.TargetAlias,
		AllowedApps:         summary.AllowedApps,
	}, nil
}

// ==============================
// 私有本机对端校验与状态映射辅助
// ==============================

func ensureLocalGraphicalUDSPeer(ctx context.Context) error {
	if contracts.RequestOriginFromContext(ctx) != contracts.OriginLocalUDS {
		return status.Error(codes.PermissionDenied, contracts.ErrComputerLocalPeerDenied.Error())
	}
	peer, ok := contracts.LocalPeerInfoFromContext(ctx)
	if !ok || !peer.Verified || !peer.GraphicalSessionVerified || peer.ScreenLocked {
		return status.Error(codes.PermissionDenied, contracts.ErrComputerLocalPeerDenied.Error())
	}
	return nil
}

func contractComputerStateToProto(s contracts.ComputerControlState) corev1.ComputerControlState {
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

func mapComputerGRPCError(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, contracts.ErrComputerLocalPeerDenied),
		errors.Is(err, contracts.ErrComputerCallerUnauthorized),
		errors.Is(err, contracts.ErrComputerDenied):
		return status.Error(codes.PermissionDenied, err.Error())
	case errors.Is(err, contracts.ErrComputerUseDisabled),
		errors.Is(err, contracts.ErrComputerPaused),
		errors.Is(err, contracts.ErrComputerStopped),
		errors.Is(err, contracts.ErrComputerStaleSnapshot),
		errors.Is(err, contracts.ErrComputerDeliveryUnknown):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, contracts.ErrComputerBusy),
		errors.Is(err, contracts.ErrComputerTargetLost),
		errors.Is(err, contracts.ErrComputerUnavailable):
		return status.Error(codes.Unavailable, err.Error())
	default:
		return mapDomainError(err)
	}
}
