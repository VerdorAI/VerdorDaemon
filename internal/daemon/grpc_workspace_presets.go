package daemon

import (
	"context"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/rpcerr"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 导出虚拟工作区预设 gRPC 处理器（design/0051）
// ==============================

// ListWorkspacePresets 返回本设备全部有序清单，不读取目录或创建投影。
func (s *ProjectServer) ListWorkspacePresets(ctx context.Context, _ *corev1.ListWorkspacePresetsRequest) (*corev1.ListWorkspacePresetsResponse, error) {
	pm, ok := s.pm.(contracts.WorkspacePresetManager)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "workspace presets unavailable")
	}
	presets, err := pm.ListWorkspacePresets(ctx)
	if err != nil {
		return nil, rpcerr.ToStatus(ctx, err)
	}
	out := &corev1.ListWorkspacePresetsResponse{}
	for _, preset := range presets {
		out.Presets = append(out.Presets, presetProto(preset))
	}
	return out, nil
}

// SaveWorkspacePreset 新建或按版本更新设备侧清单，不同步已展开的会话。
func (s *ProjectServer) SaveWorkspacePreset(ctx context.Context, req *corev1.SaveWorkspacePresetRequest) (*corev1.SaveWorkspacePresetResponse, error) {
	pm, ok := s.pm.(contracts.WorkspacePresetManager)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "workspace presets unavailable")
	}
	preset, err := pm.SaveWorkspacePreset(ctx, contracts.SaveWorkspacePresetInput{
		WorkspaceID:      req.GetWorkspaceId(),
		ExpectedRevision: req.GetExpectedRevision(),
		Name:             req.GetName(),
		Description:      req.GetDescription(),
		Pinned:           req.GetPinned(),
		RepoIDs:          req.GetRepoIds(),
	})
	if err != nil {
		return nil, rpcerr.ToStatus(ctx, err)
	}
	return &corev1.SaveWorkspacePresetResponse{Preset: presetProto(preset)}, nil
}

// DeleteWorkspacePreset 仅删除该版本的清单，保留项目库和会话挂载。
func (s *ProjectServer) DeleteWorkspacePreset(ctx context.Context, req *corev1.DeleteWorkspacePresetRequest) (*corev1.DeleteWorkspacePresetResponse, error) {
	pm, ok := s.pm.(contracts.WorkspacePresetManager)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "workspace presets unavailable")
	}
	deleted, err := pm.DeleteWorkspacePreset(ctx, req.GetWorkspaceId(), req.GetExpectedRevision())
	if err != nil {
		return nil, rpcerr.ToStatus(ctx, err)
	}
	return &corev1.DeleteWorkspacePresetResponse{Deleted: deleted}, nil
}

// AddWorkspaceToSession 追加一组项目，沿用单项通知协议，每批只刷新一次会话池。
func (s *ProjectServer) AddWorkspaceToSession(ctx context.Context, req *corev1.AddWorkspaceToSessionRequest) (*corev1.AddWorkspaceToSessionResponse, error) {
	pm, ok := s.pm.(contracts.WorkspaceAdder)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "workspace addition unavailable")
	}
	result, err := pm.AddWorkspaceToSession(ctx, contracts.AddWorkspaceInput{
		SessionID: req.GetSessionId(), ExpectedProjectID: req.GetExpectedProjectId(),
		WorkspaceID: req.GetWorkspaceId(), ExpectedRevision: req.GetExpectedRevision(),
	})
	// 补偿失败时只广播已核实的残留项，仍向调用者返回错误。
	out := &corev1.AddWorkspaceToSessionResponse{}
	if result != nil {
		out.Project = result.Details.ToProto()
		out.ExistingRepoIds = result.ExistingRepoIDs
		var summaries []string
		for _, mt := range result.Added {
			_, summary := s.publishTopologyChange(contracts.MountRevisionActionAttach, result.Details, mt, "")
			summaries = append(summaries, summary)
			out.AddedRepoIds = append(out.AddedRepoIds, mt.RepoID)
		}
		if s.pool != nil && len(summaries) > 0 {
			s.pool.NotifyProjectTopologyChanged(out.Project.ProjectId, strings.Join(summaries, "\n- "))
		}
	}
	if err != nil {
		return nil, rpcerr.ToStatus(ctx, err)
	}
	return out, nil
}

// ==============================
// 私有工作区预设线协议投影辅助
// ==============================

func presetProto(p *contracts.WorkspacePresetRecord) *corev1.WorkspacePreset {
	return &corev1.WorkspacePreset{
		WorkspaceId:   p.WorkspaceID,
		Name:          p.Name,
		Description:   p.Description,
		Pinned:        p.Pinned,
		Revision:      p.Revision,
		RepoIds:       append([]string(nil), p.RepoIDs...),
		CreatedUnixMs: p.CreatedUnixMs,
		UpdatedUnixMs: p.UpdatedUnixMs,
	}
}
