package daemon

import (
	"context"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 导出 AutomationService gRPC 适配器
// ==============================

// AutomationServer 实现 `verdor.core.v1.AutomationService`，将 gRPC / Connect-Web 请求委托给 [contracts.AutomationService]。
type AutomationServer struct {
	corev1.UnimplementedAutomationServiceServer
	svc contracts.AutomationService
}

// NewAutomationServer 构造绑定 svc 的 [AutomationServer] 实例。
func NewAutomationServer(svc contracts.AutomationService) *AutomationServer {
	return &AutomationServer{svc: svc}
}

func (s *AutomationServer) ListAutomations(ctx context.Context, req *corev1.ListAutomationsRequest) (*corev1.ListAutomationsResponse, error) {
	if s == nil || s.svc == nil {
		return nil, status.Error(codes.Unavailable, "automation service is not initialized")
	}
	resp, err := s.svc.ListAutomations(ctx, req)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return resp, nil
}

func (s *AutomationServer) GetAutomation(ctx context.Context, req *corev1.GetAutomationRequest) (*corev1.GetAutomationResponse, error) {
	if s == nil || s.svc == nil {
		return nil, status.Error(codes.Unavailable, "automation service is not initialized")
	}
	resp, err := s.svc.GetAutomation(ctx, req)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return resp, nil
}

func (s *AutomationServer) CreateAutomation(ctx context.Context, req *corev1.CreateAutomationRequest) (*corev1.CreateAutomationResponse, error) {
	if s == nil || s.svc == nil {
		return nil, status.Error(codes.Unavailable, "automation service is not initialized")
	}
	resp, err := s.svc.CreateAutomation(ctx, req)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return resp, nil
}

func (s *AutomationServer) UpdateAutomation(ctx context.Context, req *corev1.UpdateAutomationRequest) (*corev1.UpdateAutomationResponse, error) {
	if s == nil || s.svc == nil {
		return nil, status.Error(codes.Unavailable, "automation service is not initialized")
	}
	resp, err := s.svc.UpdateAutomation(ctx, req)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return resp, nil
}

func (s *AutomationServer) DeleteAutomation(ctx context.Context, req *corev1.DeleteAutomationRequest) (*corev1.DeleteAutomationResponse, error) {
	if s == nil || s.svc == nil {
		return nil, status.Error(codes.Unavailable, "automation service is not initialized")
	}
	resp, err := s.svc.DeleteAutomation(ctx, req)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return resp, nil
}

func (s *AutomationServer) PreviewAutomationSchedule(ctx context.Context, req *corev1.PreviewAutomationScheduleRequest) (*corev1.PreviewAutomationScheduleResponse, error) {
	if s == nil || s.svc == nil {
		return nil, status.Error(codes.Unavailable, "automation service is not initialized")
	}
	resp, err := s.svc.PreviewAutomationSchedule(ctx, req)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return resp, nil
}

func (s *AutomationServer) RunAutomation(ctx context.Context, req *corev1.RunAutomationRequest) (*corev1.RunAutomationResponse, error) {
	if s == nil || s.svc == nil {
		return nil, status.Error(codes.Unavailable, "automation service is not initialized")
	}
	resp, err := s.svc.RunAutomation(ctx, req)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return resp, nil
}

func (s *AutomationServer) ListAutomationRuns(ctx context.Context, req *corev1.ListAutomationRunsRequest) (*corev1.ListAutomationRunsResponse, error) {
	if s == nil || s.svc == nil {
		return nil, status.Error(codes.Unavailable, "automation service is not initialized")
	}
	resp, err := s.svc.ListAutomationRuns(ctx, req)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return resp, nil
}

func (s *AutomationServer) GetAutomationRun(ctx context.Context, req *corev1.GetAutomationRunRequest) (*corev1.GetAutomationRunResponse, error) {
	if s == nil || s.svc == nil {
		return nil, status.Error(codes.Unavailable, "automation service is not initialized")
	}
	resp, err := s.svc.GetAutomationRun(ctx, req)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return resp, nil
}

func (s *AutomationServer) RotateAutomationWebhookSecret(ctx context.Context, req *corev1.RotateAutomationWebhookSecretRequest) (*corev1.RotateAutomationWebhookSecretResponse, error) {
	if s == nil || s.svc == nil {
		return nil, status.Error(codes.Unavailable, "automation service is not initialized")
	}
	resp, err := s.svc.RotateAutomationWebhookSecret(ctx, req)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return resp, nil
}
