package daemon

import (
	"context"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 导出外部引擎流式认证与注销 RPC
// ==============================

// StartHarnessAuth 以服务端流式响应编排指定外部引擎的 agent OAuth 或 terminal 隔离 PTY 认证闭环。
func (s *NodeServer) StartHarnessAuth(req *corev1.StartHarnessAuthRequest, stream corev1.NodeService_StartHarnessAuthServer) error {
	if stream == nil {
		return status.Error(codes.InvalidArgument, "stream is required")
	}
	if req == nil || contracts.NormalizeProviderID(req.GetProviderId()) == "" {
		return status.Error(codes.InvalidArgument, "provider_id is required")
	}
	if s.harnesses == nil {
		return status.Error(codes.Unimplemented, "harness registry is not configured")
	}
	authProv, ok := s.harnesses.(contracts.HarnessAuthProvider)
	if !ok {
		return status.Error(codes.Unimplemented, "harness authentication coordinator is not configured")
	}
	return authProv.StartHarnessAuth(stream.Context(), req.GetProviderId(), req.GetMethodId(), func(frame *corev1.StartHarnessAuthResponse) error {
		if err := stream.Send(frame); err != nil {
			return err
		}
		if frame != nil &&
			(frame.GetStage() == corev1.HarnessAuthStage_HARNESS_AUTH_STAGE_COMPLETED || frame.GetCompleted()) {
			pid := contracts.NormalizeProviderID(req.GetProviderId())
			if s.onAuthChanged != nil {
				s.onAuthChanged(stream.Context(), pid)
			}
			if s.noticeBus != nil {
				s.noticeBus.PublishHarnessCatalogChanged(pid, "auth_updated")
			}
		}
		return nil
	})
}

// LogoutHarness 调用指定外部引擎的标准协议注销能力（若支持）并排空对应复用连接池。
func (s *NodeServer) LogoutHarness(ctx context.Context, req *corev1.LogoutHarnessRequest) (*corev1.LogoutHarnessResponse, error) {
	if req == nil || contracts.NormalizeProviderID(req.GetProviderId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "provider_id is required")
	}
	if s.harnesses == nil {
		return nil, status.Error(codes.Unimplemented, "harness registry is not configured")
	}
	authProv, ok := s.harnesses.(contracts.HarnessAuthProvider)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "harness authentication coordinator is not configured")
	}
	resp, err := authProv.LogoutHarness(ctx, req.GetProviderId())
	if err != nil {
		return nil, mapDomainError(err)
	}
	pid := contracts.NormalizeProviderID(req.GetProviderId())
	if s.onAuthChanged != nil {
		s.onAuthChanged(ctx, pid)
	}
	if s.noticeBus != nil {
		s.noticeBus.PublishHarnessCatalogChanged(pid, "logged_out")
	}
	return resp, nil
}
