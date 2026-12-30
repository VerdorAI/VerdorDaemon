package daemon

import (
	"context"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 导出原生任务管理器只读监控 RPC（design/0101）
// ==============================

// GetRuntimeMonitorSnapshot 返回当前节点的单次只读运行时观测快照（design/0101）。
//
// 本 RPC 严格只读且仅依赖 [contracts.RuntimeMonitor] 契约，未注入监控实现时返回 [codes.Unimplemented]。
func (s *NodeServer) GetRuntimeMonitorSnapshot(
	ctx context.Context,
	req *corev1.GetRuntimeMonitorSnapshotRequest,
) (*corev1.GetRuntimeMonitorSnapshotResponse, error) {
	if s == nil || s.runtimeMonitor == nil {
		return nil, status.Error(codes.Unimplemented, "runtime monitor is not configured")
	}
	includeChildProcesses := true
	if req != nil {
		includeChildProcesses = req.GetIncludeChildProcesses()
	}
	snap, err := s.runtimeMonitor.GetSnapshot(ctx, includeChildProcesses)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return &corev1.GetRuntimeMonitorSnapshotResponse{
		Snapshot: snap,
	}, nil
}

// WatchRuntimeMonitor 按客户端请求的采样周期持续推送只读运行时观测快照（design/0101）。
//
// 客户端断流或取消时立即释放订阅，最后一个订阅者退出后底层采样循环停表归零；
// 未注入监控实现时返回 [codes.Unimplemented]。
func (s *NodeServer) WatchRuntimeMonitor(
	req *corev1.WatchRuntimeMonitorRequest,
	stream corev1.NodeService_WatchRuntimeMonitorServer,
) error {
	if s == nil || s.runtimeMonitor == nil {
		return status.Error(codes.Unimplemented, "runtime monitor is not configured")
	}
	if stream == nil {
		return status.Error(codes.InvalidArgument, "stream is required")
	}
	var (
		intervalMs            uint32
		includeChildProcesses = true
	)
	if req != nil {
		intervalMs = req.GetIntervalMs()
		includeChildProcesses = req.GetIncludeChildProcesses()
	}

	ch, cancel, err := s.runtimeMonitor.Subscribe(stream.Context(), intervalMs, includeChildProcesses)
	if err != nil {
		return mapDomainError(err)
	}
	defer cancel()

	for {
		select {
		case <-stream.Context().Done():
			return nil
		case snap, ok := <-ch:
			if !ok {
				return nil
			}
			if snap == nil {
				continue
			}
			if err := stream.Send(snap); err != nil {
				return err
			}
		}
	}
}

// SampleLocalClientProcesses 仅允许本机 UDS/Named Pipe 来源调用，且强制校验内核核验的本机对端 PID，
// 仅放行调用方自身及其子孙进程树，返回与宿主机任务管理器/活动监视器一致的原生只读资源采样（design/0101）。
func (s *NodeServer) SampleLocalClientProcesses(
	ctx context.Context,
	req *corev1.SampleLocalClientProcessesRequest,
) (*corev1.SampleLocalClientProcessesResponse, error) {
	if s == nil || s.runtimeMonitor == nil {
		return nil, status.Error(codes.Unimplemented, "runtime monitor is not configured")
	}
	if contracts.RequestOriginFromContext(ctx) != contracts.OriginLocalUDS {
		return nil, status.Error(codes.PermissionDenied, "SampleLocalClientProcesses is restricted to local transport")
	}
	peerInfo, ok := contracts.LocalPeerInfoFromContext(ctx)
	if !ok || !peerInfo.Verified || peerInfo.PID <= 0 {
		return nil, status.Error(codes.PermissionDenied, "verified local peer PID is required")
	}
	rawPIDs := req.GetPids()
	if len(rawPIDs) > 64 {
		return nil, status.Error(codes.InvalidArgument, "too many pids requested (max 64)")
	}
	pids := make([]int, 0, len(rawPIDs))
	for _, p := range rawPIDs {
		if p > 0 {
			pids = append(pids, int(p))
		}
	}
	resp, err := s.runtimeMonitor.SampleLocalClientProcesses(ctx, int(peerInfo.PID), pids)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return resp, nil
}
