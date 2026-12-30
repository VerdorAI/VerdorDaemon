package daemon

import (
	"context"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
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
