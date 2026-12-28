package project

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出虚拟工作区预设管理方法（design/0051）
// ==============================

var _ contracts.WorkspacePresetManager = (*Manager)(nil)

// ListWorkspacePresets 按规范化名称列出预设，不访问成员目录。
func (m *Manager) ListWorkspacePresets(ctx context.Context) ([]*contracts.WorkspacePresetRecord, error) {
	store, err := m.workspacePresetStore()
	if err != nil {
		return nil, err
	}
	return store.ListWorkspacePresets(ctx)
}

// SaveWorkspacePreset 新建或按期望版本替换预设（允许空成员草稿）；与注销登记、批量加入互斥。
func (m *Manager) SaveWorkspacePreset(ctx context.Context, in contracts.SaveWorkspacePresetInput) (*contracts.WorkspacePresetRecord, error) {
	store, err := m.workspacePresetStore()
	if err != nil {
		return nil, err
	}
	id := strings.TrimSpace(in.WorkspaceID)
	if (id == "") != (in.ExpectedRevision == 0) || (id == "" && in.WorkspaceID != "") {
		return nil, contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonInvalidArgument,
			"workspace_id and expected_revision must be supplied together",
			nil,
		).WithViolations(contracts.NewFieldViolation("workspace_id", contracts.ReasonInvalidArgument, nil))
	}
	name := strings.TrimSpace(in.Name)
	if name == "" || !utf8.ValidString(name) || utf8.RuneCountInString(name) > 64 || strings.IndexFunc(name, unicode.IsControl) >= 0 {
		return nil, contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonInvalidArgument,
			"name must contain 1–64 Unicode characters without control characters",
			nil,
		).WithViolations(contracts.NewFieldViolation("name", contracts.ReasonInvalidArgument, nil))
	}
	description := strings.TrimSpace(in.Description)
	if !utf8.ValidString(description) || utf8.RuneCountInString(description) > 200 || strings.IndexFunc(description, unicode.IsControl) >= 0 {
		return nil, contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonInvalidArgument,
			"description must contain at most 200 Unicode characters without control characters",
			nil,
		).WithViolations(contracts.NewFieldViolation("description", contracts.ReasonInvalidArgument, nil))
	}
	ids := make([]string, len(in.RepoIDs))
	seen := make(map[string]bool, len(ids))
	for i, raw := range in.RepoIDs {
		repoID := strings.TrimSpace(raw)
		if repoID == "" || seen[repoID] {
			return nil, contracts.NewCodedError(
				contracts.ErrInvalidArgument,
				contracts.ReasonInvalidArgument,
				fmt.Sprintf("empty or duplicate repo_ids[%d]: %q", i, repoID),
				nil,
			).WithViolations(contracts.NewFieldViolation("repo_ids", contracts.ReasonInvalidArgument, nil))
		}
		ids[i] = repoID
		seen[repoID] = true
	}
	m.topoMu.Lock()
	defer m.topoMu.Unlock()
	if id == "" {
		id = m.newID()
	}
	rec, err := store.SaveWorkspacePreset(ctx, contracts.WorkspacePresetRecord{
		WorkspaceID:   id,
		Name:          name,
		Description:   description,
		Pinned:        in.Pinned,
		RepoIDs:       ids,
		UpdatedUnixMs: m.now().UnixMilli(),
	}, in.ExpectedRevision)
	if err != nil {
		meta := map[string]string{"workspace_name": name}
		switch {
		case errors.Is(err, contracts.ErrWorkspacePresetNameTaken):
			return nil, contracts.WrapCodedError(
				contracts.ErrWorkspacePresetNameTaken,
				contracts.ReasonPresetNameTaken,
				err,
				fmt.Sprintf("workspace preset name %q already exists", name),
				meta,
			).WithViolations(contracts.NewFieldViolation("name", contracts.ReasonPresetNameTaken, meta))
		case errors.Is(err, contracts.ErrWorkspacePresetConflict):
			return nil, contracts.WrapCodedError(
				contracts.ErrWorkspacePresetConflict,
				contracts.ReasonPresetRevisionMismatch,
				err,
				fmt.Sprintf("workspace preset %q revision mismatch", name),
				meta,
			)
		default:
			return nil, err
		}
	}
	return rec, nil
}

// DeleteWorkspacePreset 仅删除匹配版本；已不存在时返回 false。
func (m *Manager) DeleteWorkspacePreset(ctx context.Context, workspaceID string, expectedRevision uint64) (bool, error) {
	store, err := m.workspacePresetStore()
	if err != nil {
		return false, err
	}
	id := strings.TrimSpace(workspaceID)
	if id == "" || expectedRevision == 0 {
		return false, contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonInvalidArgument,
			"workspace_id and expected_revision are required",
			nil,
		).WithViolations(contracts.NewFieldViolation("workspace_id", contracts.ReasonInvalidArgument, nil))
	}
	m.topoMu.Lock()
	defer m.topoMu.Unlock()
	deleted, err := store.DeleteWorkspacePreset(ctx, id, expectedRevision)
	if err != nil && errors.Is(err, contracts.ErrWorkspacePresetConflict) {
		wsName := id
		if cur, gErr := store.GetWorkspacePreset(ctx, id); gErr == nil && cur != nil && strings.TrimSpace(cur.Name) != "" {
			wsName = strings.TrimSpace(cur.Name)
		}
		return false, contracts.WrapCodedError(
			contracts.ErrWorkspacePresetConflict,
			contracts.ReasonPresetRevisionMismatch,
			err,
			fmt.Sprintf("workspace preset %q revision mismatch", wsName),
			map[string]string{"workspace_name": wsName},
		)
	}
	return deleted, err
}

// ==============================
// 私有预设仓储获取与持锁版本校验辅助
// ==============================

func (m *Manager) workspacePresetStore() (contracts.WorkspacePresetStore, error) {
	store, ok := m.store.(contracts.WorkspacePresetStore)
	if !ok {
		return nil, contracts.ErrUnsupported
	}
	return store, nil
}

// getWorkspacePresetLocked 由持有 topoMu 的批量加入路径调用，禁止静默采用更新后的成员。
func (m *Manager) getWorkspacePresetLocked(ctx context.Context, id string, expectedRevision uint64) (*contracts.WorkspacePresetRecord, error) {
	store, err := m.workspacePresetStore()
	if err != nil {
		return nil, err
	}
	id = strings.TrimSpace(id)
	if id == "" || expectedRevision == 0 {
		return nil, contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonInvalidArgument,
			"workspace_id and expected_revision are required",
			nil,
		).WithViolations(contracts.NewFieldViolation("workspace_id", contracts.ReasonInvalidArgument, nil))
	}
	rec, err := store.GetWorkspacePreset(ctx, id)
	if err != nil {
		return nil, err
	}
	if rec.Revision != expectedRevision {
		wsName := strings.TrimSpace(rec.Name)
		if wsName == "" {
			wsName = id
		}
		return nil, contracts.NewCodedError(
			contracts.ErrWorkspacePresetConflict,
			contracts.ReasonPresetRevisionMismatch,
			fmt.Sprintf("workspace preset %q revision mismatch", wsName),
			map[string]string{"workspace_name": wsName},
		)
	}
	return rec, nil
}
