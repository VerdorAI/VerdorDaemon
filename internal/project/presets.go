package project

import (
	"context"
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

var _ contracts.WorkspacePresetManager = (*Manager)(nil)

func (m *Manager) workspacePresetStore() (contracts.WorkspacePresetStore, error) {
	store, ok := m.store.(contracts.WorkspacePresetStore)
	if !ok {
		return nil, contracts.ErrUnsupported
	}
	return store, nil
}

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
		return nil, fmt.Errorf("%w: workspace_id and expected_revision must be supplied together", contracts.ErrInvalidArgument)
	}
	name := strings.TrimSpace(in.Name)
	if name == "" || !utf8.ValidString(name) || utf8.RuneCountInString(name) > 64 || strings.IndexFunc(name, unicode.IsControl) >= 0 {
		return nil, fmt.Errorf("%w: name must contain 1–64 Unicode characters without control characters", contracts.ErrInvalidArgument)
	}
	description := strings.TrimSpace(in.Description)
	if !utf8.ValidString(description) || utf8.RuneCountInString(description) > 200 || strings.IndexFunc(description, unicode.IsControl) >= 0 {
		return nil, fmt.Errorf("%w: description must contain at most 200 Unicode characters without control characters", contracts.ErrInvalidArgument)
	}
	ids := make([]string, len(in.RepoIDs))
	seen := make(map[string]bool, len(ids))
	for i, raw := range in.RepoIDs {
		repoID := strings.TrimSpace(raw)
		if repoID == "" || seen[repoID] {
			return nil, fmt.Errorf("%w: empty or duplicate repo_ids[%d]: %q", contracts.ErrInvalidArgument, i, repoID)
		}
		ids[i] = repoID
		seen[repoID] = true
	}
	m.topoMu.Lock()
	defer m.topoMu.Unlock()
	if id == "" {
		id = m.newID()
	}
	return store.SaveWorkspacePreset(ctx, contracts.WorkspacePresetRecord{
		WorkspaceID:   id,
		Name:          name,
		Description:   description,
		Pinned:        in.Pinned,
		RepoIDs:       ids,
		UpdatedUnixMs: m.now().UnixMilli(),
	}, in.ExpectedRevision)
}

// DeleteWorkspacePreset 仅删除匹配版本；已不存在时返回 false。
func (m *Manager) DeleteWorkspacePreset(ctx context.Context, workspaceID string, expectedRevision uint64) (bool, error) {
	store, err := m.workspacePresetStore()
	if err != nil {
		return false, err
	}
	id := strings.TrimSpace(workspaceID)
	if id == "" || expectedRevision == 0 {
		return false, fmt.Errorf("%w: workspace_id and expected_revision are required", contracts.ErrInvalidArgument)
	}
	m.topoMu.Lock()
	defer m.topoMu.Unlock()
	return store.DeleteWorkspacePreset(ctx, id, expectedRevision)
}

// getWorkspacePresetLocked 由持有 topoMu 的批量加入路径调用，禁止静默采用更新后的成员。
func (m *Manager) getWorkspacePresetLocked(ctx context.Context, id string, expectedRevision uint64) (*contracts.WorkspacePresetRecord, error) {
	store, err := m.workspacePresetStore()
	if err != nil {
		return nil, err
	}
	id = strings.TrimSpace(id)
	if id == "" || expectedRevision == 0 {
		return nil, fmt.Errorf("%w: workspace_id and expected_revision are required", contracts.ErrInvalidArgument)
	}
	rec, err := store.GetWorkspacePreset(ctx, id)
	if err != nil {
		return nil, err
	}
	if rec.Revision != expectedRevision {
		return nil, contracts.ErrWorkspacePresetConflict
	}
	return rec, nil
}
