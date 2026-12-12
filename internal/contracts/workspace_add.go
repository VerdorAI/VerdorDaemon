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
	SessionID, ExpectedProjectID, WorkspaceID string
	ExpectedRevision                          uint64
}

// AddWorkspaceResult 中 Added 仅包含本次创建的挂载，供通知层保留单项事件兼容性。
type AddWorkspaceResult struct {
	Details         *ProjectDetails
	Added           []*ProjectMountRecord
	ExistingRepoIDs []string
}

// WorkspaceAdder 在核对会话独占归属后，只补充当前投影中缺少的项目（设计 0051）。
type WorkspaceAdder interface {
	AddWorkspaceToSession(context.Context, AddWorkspaceInput) (*AddWorkspaceResult, error)
}

// SessionBindingGuard 在回调结束前阻止会话换绑、新增共享者或删除。回调不可写会话归属。
type SessionBindingGuard interface {
	WithStableSessionBindings(func() error) error
}
