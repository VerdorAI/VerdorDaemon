package contracts

import (
	"context"
	"errors"
)

var (
	// ErrMountOutcomeUnknown 表示挂载失败后无法确认磁盘与数据库已恢复一致。
	ErrMountOutcomeUnknown = errors.New("mount outcome unknown; refresh the project before retrying")
	// ErrSubSessionPreset 禁止通过主会话批量入口绕过子会话作用域仲裁。
	ErrSubSessionPreset = errors.New("workspace presets cannot expand a subsession")
)

// AddWorkspaceInput 绑定用户看到的会话、投影和预设版本，不接受客户端提供的路径。
type AddWorkspaceInput struct {
	SessionID         string // 目标独占主会话 ID
	ExpectedProjectID string // 客户端观测到的当前虚拟项目 ID（防并发换绑）
	WorkspaceID       string // 待批量追加的虚拟工作区预设 ID
	ExpectedRevision  uint64 // 预设乐观锁期望版本号
}

// AddWorkspaceResult 中 Added 仅包含本次创建的挂载，供通知层保留单项事件兼容性。
type AddWorkspaceResult struct {
	Details         *ProjectDetails       // 更新后的虚拟项目完整详情快照
	Added           []*ProjectMountRecord // 本次新追加成功的挂载记录列表
	ExistingRepoIDs []string              // 执行前已在投影中存在的成员仓库 ID 列表
}

// WorkspaceAdder 在核对会话独占归属后，只补充当前投影中缺少的项目（design/0051）。
type WorkspaceAdder interface {
	// AddWorkspaceToSession 在持拓扑锁与会话归属锁保护下向独占主会话批量补齐工作区预设缺项。
	AddWorkspaceToSession(context.Context, AddWorkspaceInput) (*AddWorkspaceResult, error)
}

// SessionBindingGuard 在回调结束前阻止会话换绑、新增共享者或删除。回调不可写会话归属。
type SessionBindingGuard interface {
	// WithStableSessionBindings 持归属读锁执行回调，确保窗口内会话与虚拟项目绑定关系稳定不变。
	WithStableSessionBindings(func() error) error
}
