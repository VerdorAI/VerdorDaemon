package contracts

import (
	"context"
	"errors"
)

var (
	// ErrWorkspacePresetConflict 表示预设已被其他请求修改。
	ErrWorkspacePresetConflict = errors.New("workspace preset revision conflict")
	// ErrWorkspacePresetNameTaken 表示设备上已有同名预设。
	ErrWorkspacePresetNameTaken = errors.New("workspace preset name already taken")
)

// WorkspacePresetRecord 保存设备级预设；RepoIDs 按加入顺序保留已失效的软引用。
type WorkspacePresetRecord struct {
	WorkspaceID   string
	Name          string
	Description   string
	Pinned        bool
	RepoIDs       []string
	Revision      uint64
	CreatedUnixMs int64
	UpdatedUnixMs int64
}

// SaveWorkspacePresetInput 仅在 ID 为空且期望版本为零时表示创建。
type SaveWorkspacePresetInput struct {
	WorkspaceID      string
	Name             string
	Description      string
	Pinned           bool
	RepoIDs          []string
	ExpectedRevision uint64
}

// WorkspacePresetManager 管理设备侧预设，不改变现有会话与挂载。
type WorkspacePresetManager interface {
	ListWorkspacePresets(ctx context.Context) ([]*WorkspacePresetRecord, error)
	SaveWorkspacePreset(ctx context.Context, in SaveWorkspacePresetInput) (*WorkspacePresetRecord, error)
	DeleteWorkspacePreset(ctx context.Context, workspaceID string, expectedRevision uint64) (bool, error)
}

// WorkspacePresetStore 在同一事务内校验登记、比较版本并替换有序成员。
type WorkspacePresetStore interface {
	ListWorkspacePresets(ctx context.Context) ([]*WorkspacePresetRecord, error)
	GetWorkspacePreset(ctx context.Context, workspaceID string) (*WorkspacePresetRecord, error)
	// SaveWorkspacePreset 接收已分配 ID 的记录；期望版本为零时仅允许插入。
	SaveWorkspacePreset(ctx context.Context, rec WorkspacePresetRecord, expectedRevision uint64) (*WorkspacePresetRecord, error)
	DeleteWorkspacePreset(ctx context.Context, workspaceID string, expectedRevision uint64) (bool, error)
}
