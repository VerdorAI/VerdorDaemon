package daemon

import (
	"context"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 导出托管安装、卸载与目录更新检查 RPC
// ==============================

// InstallHarness 接收客户端显式触发的托管安装请求，校验远程访问守卫后委托给
// [contracts.HarnessInstallerProvider.InstallHarness] 流式推送进度帧。
func (s *NodeServer) InstallHarness(req *corev1.InstallHarnessRequest, stream corev1.NodeService_InstallHarnessServer) error {
	if stream == nil {
		return status.Error(codes.InvalidArgument, "stream is required")
	}
	if req == nil || contracts.NormalizeProviderID(req.GetProviderId()) == "" {
		return status.Error(codes.InvalidArgument, "provider_id is required")
	}
	ctx := stream.Context()
	pid := contracts.NormalizeProviderID(req.GetProviderId())

	// 远程通道必须经宿主机显式开启 update.allow_remote_update=true，防止远程越权在宿主机安装可执行文件。
	_, allowRemote := s.resolveUpdateSettings(ctx)
	if contracts.IsRemoteOrigin(ctx) && !allowRemote {
		return stream.Send(&corev1.InstallHarnessResponse{
			ProviderId: pid,
			Stage:      corev1.HarnessInstallStage_HARNESS_INSTALL_STAGE_FAILED,
			Message:    "remote harness installation is disabled by host settings (update.allow_remote_update=false)",
			ErrorCode:  UpdateErrRemoteDisabled,
		})
	}

	if s.harnesses == nil {
		return status.Error(codes.Unimplemented, "harness registry is not configured")
	}
	inst, ok := s.harnesses.(contracts.HarnessInstallerProvider)
	if !ok {
		return status.Error(codes.Unimplemented, "harness managed installer is not configured")
	}
	return normalizeStreamError(ctx, inst.InstallHarness(ctx, req, func(frame *corev1.InstallHarnessResponse) error {
		if err := stream.Send(frame); err != nil {
			return normalizeStreamError(ctx, err)
		}
		if s.noticeBus != nil && frame != nil &&
			frame.GetStage() == corev1.HarnessInstallStage_HARNESS_INSTALL_STAGE_READY {
			s.noticeBus.PublishHarnessCatalogChanged(pid, "installed")
		}
		return nil
	}))
}

// UninstallHarness 校验远程访问守卫后卸载指定助手的幽篁托管目录（绝不触碰系统 PATH）。
func (s *NodeServer) UninstallHarness(ctx context.Context, req *corev1.UninstallHarnessRequest) (*corev1.UninstallHarnessResponse, error) {
	if req == nil || contracts.NormalizeProviderID(req.GetProviderId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "provider_id is required")
	}
	_, allowRemote := s.resolveUpdateSettings(ctx)
	if contracts.IsRemoteOrigin(ctx) && !allowRemote {
		return nil, status.Error(codes.PermissionDenied, "remote harness uninstall is disabled by host settings (update.allow_remote_update=false)")
	}
	if s.harnesses == nil {
		return nil, status.Error(codes.Unimplemented, "harness registry is not configured")
	}
	var (
		resp *corev1.UninstallHarnessResponse
		err  error
	)
	if migInst, ok := s.harnesses.(contracts.HarnessMigrationInstallerProvider); ok {
		resp, err = migInst.UninstallHarnessWithOptions(ctx, req)
	} else if inst, ok := s.harnesses.(contracts.HarnessInstallerProvider); ok {
		if req.GetMigrateConfigToSystem() {
			return nil, status.Error(codes.Unimplemented, "harness config migration to system is not supported by current installer")
		}
		resp, err = inst.UninstallHarness(ctx, req.GetProviderId())
	} else {
		return nil, status.Error(codes.Unimplemented, "harness managed installer is not configured")
	}
	if err != nil {
		return nil, mapDomainError(err)
	}
	if s.noticeBus != nil {
		action := "uninstalled"
		if resp != nil && resp.GetConfigMigrated() {
			action = "migrated_to_system"
		}
		s.noticeBus.PublishHarnessCatalogChanged(contracts.NormalizeProviderID(req.GetProviderId()), action)
	}
	return resp, nil
}

// CheckHarnessCatalogUpdates 查询或刷新官方精选白名单缓存并返回 24 款助手的最新版本号。
func (s *NodeServer) CheckHarnessCatalogUpdates(ctx context.Context, req *corev1.CheckHarnessCatalogUpdatesRequest) (*corev1.CheckHarnessCatalogUpdatesResponse, error) {
	if s.harnesses == nil {
		return &corev1.CheckHarnessCatalogUpdatesResponse{}, nil
	}
	inst, ok := s.harnesses.(contracts.HarnessInstallerProvider)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "harness managed installer is not configured")
	}
	forceRefresh := false
	if req != nil {
		forceRefresh = req.GetForceRefresh()
	}
	resp, err := inst.CheckHarnessCatalogUpdates(ctx, forceRefresh)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return resp, nil
}
