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
	pid := contracts.NormalizeProviderID(req.GetProviderId())
	aid := contracts.NormalizeAccountID(req.GetAccountId())
	onFrame := func(frame *corev1.StartHarnessAuthResponse) error {
		if frame != nil && frame.AccountId == "" {
			frame.AccountId = aid
		}
		if err := stream.Send(frame); err != nil {
			return normalizeStreamError(stream.Context(), err)
		}
		if frame != nil &&
			(frame.GetStage() == corev1.HarnessAuthStage_HARNESS_AUTH_STAGE_COMPLETED || frame.GetCompleted()) {
			notifyAID := contracts.NormalizeAccountID(frame.GetAccountId())
			if s.onAccountAuthChanged != nil {
				s.onAccountAuthChanged(stream.Context(), pid, notifyAID)
			} else if s.onAuthChanged != nil {
				s.onAuthChanged(stream.Context(), pid)
			}
			if s.noticeBus != nil {
				s.noticeBus.PublishHarnessAccountCatalogChanged(pid, notifyAID, "auth_updated")
			}
		}
		return nil
	}
	if acctAuth, ok := s.harnesses.(contracts.HarnessAccountAuthProvider); ok {
		return normalizeStreamError(stream.Context(), acctAuth.StartHarnessAccountAuth(stream.Context(), pid, aid, req.GetMethodId(), onFrame))
	}
	authProv, ok := s.harnesses.(contracts.HarnessAuthProvider)
	if !ok {
		return status.Error(codes.Unimplemented, "harness authentication coordinator is not configured")
	}
	return normalizeStreamError(stream.Context(), authProv.StartHarnessAuth(stream.Context(), pid, req.GetMethodId(), onFrame))
}

// LogoutHarness 调用指定外部引擎的标准协议注销能力（若支持）并排空对应复用连接池。
func (s *NodeServer) LogoutHarness(ctx context.Context, req *corev1.LogoutHarnessRequest) (*corev1.LogoutHarnessResponse, error) {
	if req == nil || contracts.NormalizeProviderID(req.GetProviderId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "provider_id is required")
	}
	if s.harnesses == nil {
		return nil, status.Error(codes.Unimplemented, "harness registry is not configured")
	}
	pid := contracts.NormalizeProviderID(req.GetProviderId())
	aid := contracts.NormalizeAccountID(req.GetAccountId())
	var (
		resp *corev1.LogoutHarnessResponse
		err  error
	)
	if acctAuth, ok := s.harnesses.(contracts.HarnessAccountAuthProvider); ok {
		resp, err = acctAuth.LogoutHarnessAccount(ctx, pid, aid)
	} else if authProv, ok := s.harnesses.(contracts.HarnessAuthProvider); ok {
		resp, err = authProv.LogoutHarness(ctx, pid)
	} else {
		return nil, status.Error(codes.Unimplemented, "harness authentication coordinator is not configured")
	}
	if err != nil {
		return nil, mapDomainError(err)
	}
	if resp != nil && resp.AccountId == "" {
		resp.AccountId = aid
	}
	if s.onAccountAuthChanged != nil {
		s.onAccountAuthChanged(ctx, pid, aid)
	} else if s.onAuthChanged != nil {
		s.onAuthChanged(ctx, pid)
	}
	if s.noticeBus != nil {
		s.noticeBus.PublishHarnessAccountCatalogChanged(pid, aid, "logged_out")
	}
	return resp, nil
}
