package daemon

import (
	"context"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/usage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 导出 UsageService gRPC 适配器与阈值通知发布
// ==============================

// UsageServer 实现 `verdor.core.v1.UsageService`，将 gRPC / Connect-Web 请求安全委托给 [usage.QuotaManager]。
type UsageServer struct {
	corev1.UnimplementedUsageServiceServer
	manager *usage.QuotaManager
}

// NewUsageServer 构造绑定 manager 的 [UsageServer] 实例。
func NewUsageServer(manager *usage.QuotaManager) *UsageServer {
	return &UsageServer{manager: manager}
}

// GetUsageOverview 返回当前节点所有已登录智能体的实时订阅配额与本地消耗统计总览。
func (s *UsageServer) GetUsageOverview(ctx context.Context, req *corev1.GetUsageOverviewRequest) (*corev1.GetUsageOverviewResponse, error) {
	if s == nil || s.manager == nil {
		return nil, status.Error(codes.Unavailable, "usage service is not initialized")
	}
	resp, err := s.manager.GetOverview(ctx, req)
	if err != nil {
		return nil, status.Error(codes.Internal, usage.SanitizeText(err.Error()))
	}
	return resp, nil
}

// RefreshProviderQuota 触发受单飞与冷却保护的上游订阅配额按需刷新。
func (s *UsageServer) RefreshProviderQuota(ctx context.Context, req *corev1.RefreshProviderQuotaRequest) (*corev1.RefreshProviderQuotaResponse, error) {
	if s == nil || s.manager == nil {
		return nil, status.Error(codes.Unavailable, "usage service is not initialized")
	}
	resp, err := s.manager.Refresh(ctx, req)
	if err != nil {
		return nil, status.Error(codes.Internal, usage.SanitizeText(err.Error()))
	}
	return resp, nil
}

// GetProviderUsageDetail 返回单个智能体的全量额度窗口、模型分布与高消耗会话明细。
func (s *UsageServer) GetProviderUsageDetail(ctx context.Context, req *corev1.GetProviderUsageDetailRequest) (*corev1.GetProviderUsageDetailResponse, error) {
	if s == nil || s.manager == nil {
		return nil, status.Error(codes.Unavailable, "usage service is not initialized")
	}
	if req == nil || req.ProviderId == "" {
		return nil, status.Error(codes.InvalidArgument, "provider_id is required")
	}
	resp, err := s.manager.GetProviderDetail(ctx, req)
	if err != nil {
		return nil, status.Error(codes.Internal, usage.SanitizeText(err.Error()))
	}
	return resp, nil
}

// PublishQuotaThreshold 广播订阅额度跨越 85%/95% 高水位的轻量预警通知；b 为 nil 时忽略。
func (b *NoticeBus) PublishQuotaThreshold(ev contracts.QuotaThresholdEvent) {
	if b == nil || ev.ProviderID == "" {
		return
	}
	b.Publish(&corev1.QuotaThresholdNotice{
		ProviderId:     ev.ProviderID,
		AccountId:      ev.AccountID,
		AccountLabel:   ev.AccountLabel,
		DisplayName:    ev.DisplayName,
		WindowId:       ev.WindowID,
		UsedPercent:    ev.UsedPercent,
		ResetsAtUnixMs: ev.ResetsAtUnixMs,
		Level:          ev.Level,
	})
}
