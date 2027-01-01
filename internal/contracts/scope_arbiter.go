package contracts

import "context"

// ==============================
// SubSession 作用域裁决常量与决策类型
// ==============================

// ScopeDecisionKind 表示 ScopeArbiter 对子会话虚拟项目挂载/热切请求的裁决结果分类。
type ScopeDecisionKind string

const (
	ScopeDecisionAutoAllow     ScopeDecisionKind = "auto_allow"     // 落于父会话授权范围内或仅收缩自身，默许免审批直通
	ScopeDecisionNeedsApproval ScopeDecisionKind = "needs_approval" // 超出父会话当前范围但命中项目库白名单，须弹窗审批后父子同开
	ScopeDecisionDenied        ScopeDecisionKind = "denied"         // 越权或前置条件不满足（如未登记于 registered_repos），直接拒绝
)

// ==============================
// 作用域评估、父子同开与级联卸载契约
// ==============================

// SubSessionMountEvalRequest 封装子会话发起虚拟项目挂载、Worktree 切换或卸载时的作用域评估请求。
type SubSessionMountEvalRequest struct {
	ParentSessionID     string // 发起方顶层父会话 ID
	ParentProjectID     string // 父会话绑定的虚拟项目 ID（存量单仓父会话可为空）
	ParentWorkspaceRoot string // 存量单仓父会话的物理工作区根路径（ParentProjectID 为空时兜底上限）
	SubSessionID        string // 子会话 ID
	SubProjectID        string // 子会话绑定的虚拟项目 ID
	Action              string // 动作类型："attach" | "switch_worktree" | "detach"
	RepoID              string // 目标已登记项目库 ID（attach 时使用）
	MountID             string // 目标挂载 ID（switch_worktree / detach 时使用）
	TargetWorktreePath  string // switch_worktree 切换至已有 Worktree 的物理路径（与 CreateBranch/ResetToOrigin 互斥）
	CreateBranch        string // switch_worktree 新建隔离分支名（与 TargetWorktreePath/ResetToOrigin 互斥）
	BaseRef             string // switch_worktree 新建分支的基线引用
	ResetToOrigin       bool   // switch_worktree 回切主仓 origin_root_path（与 TargetWorktreePath/CreateBranch 互斥）
}

// SubSessionAttachInScopeRequest 封装在父作用域互斥临界区内原子校验并执行父范围内子挂载的请求。
type SubSessionAttachInScopeRequest struct {
	ParentSessionID     string // 顶层父会话 ID
	ParentProjectID     string // 父会话绑定的虚拟项目 ID（存量单仓父会话可为空）
	ParentWorkspaceRoot string // 存量单仓父会话物理根目录（ParentProjectID 为空时兜底）
	SubSessionID        string // 子会话 ID
	SubProjectID        string // 子会话绑定的虚拟项目 ID
	RepoID              string // 目标已登记项目库 ID
	MountAlias          string // 可选挂载别名
	WorktreePath        string // 可选显式已有 Worktree 路径（仅限明确授权的 RPC 调用）
	WorktreeBranch      string // 可选与 WorktreePath 对应的分支名
}

// SubSessionSwitchWorktreeRequest 封装在父作用域锁与单仓 Worktree 配额锁保护下执行子会话热切 Worktree 的请求。
type SubSessionSwitchWorktreeRequest struct {
	ParentSessionID     string // 顶层父会话 ID
	ParentProjectID     string // 父会话绑定的虚拟项目 ID（存量单仓父会话可为空）
	ParentWorkspaceRoot string // 存量单仓父会话物理根目录（ParentProjectID 为空时兜底）
	SubSessionID        string // 子会话 ID
	SubProjectID        string // 子会话绑定的虚拟项目 ID
	MountID             string // 子项目目标挂载 ID
	TargetWorktreePath  string // 切换至已有 Worktree 的物理路径（三动作互斥）
	CreateBranch        string // 新建隔离 Worktree 分支名（必须满足 verdor/sub-* 规范，三动作互斥）
	BaseRef             string // 新建分支基线引用
	ResetToOrigin       bool   // 回切主仓 origin_root_path（三动作互斥）
	Force               bool   // 是否跳过底层通用活跃写锁检查（由调用方完成排他写锁校验时传入 true）
}

// ScopeDecision 描述 ScopeArbiter 返回的作用域判定结论与父子联动元数据。
type ScopeDecision struct {
	Kind                   ScopeDecisionKind // 裁决结果：auto_allow / needs_approval / denied
	Reason                 string            // 人类可读的判定理由或拒绝说明
	RepoID                 string            // 规范化定位到的项目库 ID
	MountAlias             string            // 建议或命中的挂载别名
	SyncProjectIDs         []string          // 需要同步扩权的虚拟项目 ID 列表（通常为 [parent_project_id, sub_project_id]）
	ExpandsParentScope     bool              // 为 true 时表示审批允许后将同步扩展父会话挂载范围
	ResolvedWorktreeBranch string            // 默许新开隔离 Worktree 时收敛后的受控分支名
}

// SyncExpandRequest 封装越界审批允许后「先父后子」原子同步扩权编排的输入参数。
type SyncExpandRequest struct {
	ParentSessionID string // 顶层父会话 ID
	ParentProjectID string // 父会话绑定的虚拟项目 ID
	SubSessionID    string // 发起申请的子会话 ID
	SubProjectID    string // 子会话绑定的虚拟项目 ID
	RepoID          string // 目标已登记项目库 ID
	MountAlias      string // 可选挂载别名
	WorktreePath    string // 可选子会话显式指定的既有 Worktree 物理路径
	WorktreeBranch  string // 可选既有 Worktree 分支名
	CreateBranch    string // 可选为子会话新建的隔离 Worktree 分支名
	BaseRef         string // 可选创建 Worktree 时的基线引用
}

// SyncExpandResult 描述「先父后子」原子同步扩权完成后的父子虚拟项目状态与挂载记录。
type SyncExpandResult struct {
	ParentDetails    *ProjectDetails     // 扩权后的父虚拟项目详情
	ParentMount      *ProjectMountRecord // 父项目目标挂载记录（若父已有则幂等复用）
	ParentReused     bool                // 为 true 时表示审批等待期间父项目已挂载该仓库而幂等复用
	SubDetails       *ProjectDetails     // 扩权后的子虚拟项目详情
	SubMount         *ProjectMountRecord // 子项目新建挂载记录
	SyncedProjectIDs []string            // 本次同步涉及的虚拟项目 ID 列表
}

// CascadeDetachResult 描述父会话卸载目标仓库并级联摘除后代子会话对应挂载的结果。
// 即使中途发生错误，仍携带已实际摘除的子项目与父项目状态以便上层刷新活 ACP / Skill / 拓扑。
type CascadeDetachResult struct {
	ParentDetails           *ProjectDetails // 卸载完成后的父虚拟项目详情（若父已卸载则反映最新状态）
	ParentDetached          bool            // 本次调用是否已实际摘除父项目目标挂载
	DetachedChildProjectIDs []string        // 实际被级联摘除该仓库的子虚拟项目 ID 列表
}

// ScopeArbiter 冻结 SubSession 单层派生模型与虚拟项目作用域委派/父子同开的核心裁决契约。
//
// Wave 1A（internal/project）负责实现本接口；Wave 1B（internal/daemon）仅依赖本接口
// 执行派生子集校验、越界审批双路由、Check-at-Resolve 同步扩权与父卸载级联摘除。
type ScopeArbiter interface {
	// EvaluateSubSessionMount 根据父会话活跃挂载集合与项目库白名单裁决子会话的挂载/Worktree/卸载请求。
	EvaluateSubSessionMount(ctx context.Context, req SubSessionMountEvalRequest) (*ScopeDecision, error)

	// ExecuteSyncExpand 在单次原子编排中按「先父后子」顺序同步挂载目标仓库；任一步失败即补偿回滚。
	ExecuteSyncExpand(ctx context.Context, req SyncExpandRequest) (*SyncExpandResult, error)

	// CascadeDetachFromChildren 校验父与相关子会话活跃写锁后，按「先子后父」顺序级联摘除目标仓库挂载。
	CascadeDetachFromChildren(ctx context.Context, parentProjectID string, childProjectIDs []string, repoID string, force bool) (*CascadeDetachResult, error)
}
