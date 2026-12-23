package daemon

import (
	"context"
	"errors"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/browser"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// BrowserService gRPC 服务端适配器（design/0061）
// ==============================

// BrowserServer 实现 verdor.core.v1.BrowserServiceServer，将桌面端双向附着流与控制状态查询委托至 [browser.ClientBridgeHub]。
type BrowserServer struct {
	corev1.UnimplementedBrowserServiceServer
	hub *browser.ClientBridgeHub
}

// NewBrowserServer 创建绑定 hub 的 [BrowserServer] 实例。
func NewBrowserServer(hub *browser.ClientBridgeHub) *BrowserServer {
	return &BrowserServer{hub: hub}
}

// AttachBrowserClient 接入在线 Electron 桌面端双向控制流。
func (s *BrowserServer) AttachBrowserClient(stream corev1.BrowserService_AttachBrowserClientServer) error {
	if s == nil || s.hub == nil {
		return status.Error(codes.Unavailable, "browser bridge hub unavailable")
	}
	if err := s.hub.AttachStream(stream); err != nil {
		return mapBrowserGRPCError(normalizeStreamError(stream.Context(), err))
	}
	return nil
}

// GetBrowserControlStatus 查询当前在线桌面端可用性、开关状态与目标会话的已绑定标签页列表。
func (s *BrowserServer) GetBrowserControlStatus(ctx context.Context, req *corev1.GetBrowserControlStatusRequest) (*corev1.GetBrowserControlStatusResponse, error) {
	if s == nil || s.hub == nil {
		return &corev1.GetBrowserControlStatusResponse{}, nil
	}
	summary := s.hub.Status(ctx, req.GetSessionId())
	tabs := make([]*corev1.BrowserTabBinding, 0, len(summary.SessionTabs))
	for _, tb := range summary.SessionTabs {
		tabs = append(tabs, bindingToProto(tb))
	}
	return &corev1.GetBrowserControlStatusResponse{
		DesktopClientAvailable: summary.DesktopClientAvailable,
		BrowserUseEnabled:      summary.BrowserUseEnabled,
		FullCdpEnabled:         summary.FullCDPEnabled,
		SessionTabs:            tabs,
	}, nil
}

// UpdateBrowserTabControl 执行用户发起的暂停、恢复或收回控制权动作。
func (s *BrowserServer) UpdateBrowserTabControl(ctx context.Context, req *corev1.UpdateBrowserTabControlRequest) (*corev1.UpdateBrowserTabControlResponse, error) {
	if s == nil || s.hub == nil {
		return nil, status.Error(codes.Unavailable, "browser bridge hub unavailable")
	}
	updated, err := s.hub.UpdateTabControl(ctx, req.GetSessionId(), req.GetTabId(), req.GetAction())
	if err != nil {
		return nil, mapBrowserGRPCError(err)
	}
	return &corev1.UpdateBrowserTabControlResponse{
		Tab: bindingToProto(updated),
	}, nil
}

func bindingToProto(tb contracts.BrowserTabBinding) *corev1.BrowserTabBinding {
	st := corev1.BrowserControlState_BROWSER_CONTROL_STATE_IDLE
	switch tb.ControlState {
	case contracts.BrowserControlStateAgentControlled:
		st = corev1.BrowserControlState_BROWSER_CONTROL_STATE_AGENT_CONTROLLED
	case contracts.BrowserControlStateAgentStandby:
		st = corev1.BrowserControlState_BROWSER_CONTROL_STATE_AGENT_STANDBY
	case contracts.BrowserControlStatePausedByHuman:
		st = corev1.BrowserControlState_BROWSER_CONTROL_STATE_PAUSED_BY_HUMAN
	case contracts.BrowserControlStatePausedByDevTool:
		st = corev1.BrowserControlState_BROWSER_CONTROL_STATE_PAUSED_BY_DEVTOOLS
	}
	return &corev1.BrowserTabBinding{
		TabId:             tb.TabID,
		OwnerSessionId:    tb.OwnerSessionID,
		HandedOffFromUser: tb.HandedOffFromUser,
		ControlState:      st,
		ControlEpoch:      tb.ControlEpoch,
		DisplayHost:       tb.DisplayHost,
		Title:             tb.Title,
		PauseReason:       tb.PauseReason,
	}
}

func mapBrowserGRPCError(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, contracts.ErrInvalidArgument):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, contracts.ErrPermissionDenied):
		return status.Error(codes.PermissionDenied, err.Error())
	case errors.Is(err, contracts.ErrBrowserTabNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, contracts.ErrBrowserClientUnavailable), errors.Is(err, contracts.ErrBrowserUseDisabled):
		return status.Error(codes.FailedPrecondition, err.Error())
	default:
		return mapDomainError(err)
	}
}
