package contracts

import (
	"context"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
)

// WorkspaceManager 负责工作区边界校验、@mention 路径补全、Git 状态检查、worktree 管理与技能列表发现。
type WorkspaceManager interface {
	// ValidateRoot 验证 workspaceRoot 为已存在的绝对目录并返回解析符号链接后的规范化路径。
	ValidateRoot(ctx context.Context, workspaceRoot string) (string, error)

	// CompleteMention 扫描工作区可见文件并按查询串匹配返回排序后的 @mention 候选路径（支持 limit 限流）。
	CompleteMention(ctx context.Context, workspaceRoot, query string, limit uint32) ([]*corev1.MentionCandidate, error)

	// GitStatus 查询指定工作区根目录的 Git 仓库状态、分支与工作区变更摘要。
	GitStatus(ctx context.Context, workspaceRoot string) (*corev1.GetGitStatusResponse, error)

	// ListWorktrees 列出工作区关联的所有 Git worktree 信息。
	ListWorktrees(ctx context.Context, workspaceRoot string) ([]*corev1.WorktreeInfo, error)

	// CreateWorktree 基于 baseRef 在指定分支与目标路径下为工作区创建新的 Git worktree。
	CreateWorktree(ctx context.Context, workspaceRoot, branch, baseRef, targetPath string) (*corev1.WorktreeInfo, error)

	// RemoveWorktree 移除工作区关联的指定 Git worktree（当 force 为 false 且存在未提交变更时应拒绝操作）。
	RemoveWorktree(ctx context.Context, workspaceRoot, worktreePath string, force bool) error

	// IsDirty 检测指定 Git 工作目录是否存在未提交的本地修改。
	IsDirty(ctx context.Context, dir string) (bool, error)

	// ListSkills 发现并解析工作区及用户级技能目录中的可用技能描述列表。
	ListSkills(ctx context.Context, workspaceRoot string) ([]*corev1.SkillInfo, error)
}
