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

// WorkspacePresetRecord 保存设备级预设；RepoIDs 按加入顺序保留已失效的软引用（design/0051）。
type WorkspacePresetRecord struct {
	WorkspaceID   string   // 虚拟工作区预设唯一标识
	Name          string   // 设备内大小写不敏感唯一的展示名称
	Description   string   // 可选工作区用途说明（不超过 200 字符）
	Pinned        bool     // 是否在项目侧栏置顶展示
	RepoIDs       []string // 按用户排序排列的成员已登记仓库 ID 列表
	Revision      uint64   // 乐观锁递增版本号
	CreatedUnixMs int64    // 创建时间的 Unix 毫秒时间戳
	UpdatedUnixMs int64    // 最近更新时间的 Unix 毫秒时间戳
}

// SaveWorkspacePresetInput 仅在 ID 为空且期望版本为零时表示创建。
type SaveWorkspacePresetInput struct {
	WorkspaceID      string   // 目标预设 ID（新建时留空）
	Name             string   // 预设展示名称（1..64 Unicode 字符）
	Description      string   // 可选描述文本（0..200 Unicode 字符）
	Pinned           bool     // 是否置顶
	RepoIDs          []string // 目标有序成员仓库 ID 列表（允许空草稿）
	ExpectedRevision uint64   // 更新时的乐观锁期望版本（新建时必须为 0）
}

// WorkspacePresetManager 管理设备侧预设，不改变现有会话与挂载。
type WorkspacePresetManager interface {
	// ListWorkspacePresets 按规范化名称升序返回设备上的全部虚拟工作区预设。
	ListWorkspacePresets(ctx context.Context) ([]*WorkspacePresetRecord, error)
	// SaveWorkspacePreset 校验输入与乐观锁版本后新建或替换保存工作区预设。
	SaveWorkspacePreset(ctx context.Context, in SaveWorkspacePresetInput) (*WorkspacePresetRecord, error)
	// DeleteWorkspacePreset 按期望版本号删除预设；目标已不存在时幂等返回 false, nil。
	DeleteWorkspacePreset(ctx context.Context, workspaceID string, expectedRevision uint64) (bool, error)
}

// WorkspacePresetStore 在同一事务内校验登记、比较版本并替换有序成员。
type WorkspacePresetStore interface {
	// ListWorkspacePresets 查询全部预设及其有序成员仓库列表。
	ListWorkspacePresets(ctx context.Context) ([]*WorkspacePresetRecord, error)
	// GetWorkspacePreset 按 workspaceID 读取单个预设定义；不存在返回 [ErrNotFound]。
	GetWorkspacePreset(ctx context.Context, workspaceID string) (*WorkspacePresetRecord, error)
	// SaveWorkspacePreset 接收已分配 ID 的记录；期望版本为零时仅允许插入。
	SaveWorkspacePreset(ctx context.Context, rec WorkspacePresetRecord, expectedRevision uint64) (*WorkspacePresetRecord, error)
	// DeleteWorkspacePreset 校验版本后删除预设并级联清理成员关系，返回是否命中删除。
	DeleteWorkspacePreset(ctx context.Context, workspaceID string, expectedRevision uint64) (bool, error)
}
