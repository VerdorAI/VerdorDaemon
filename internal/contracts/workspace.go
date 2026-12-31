package contracts

import (
	"context"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// WriteWorkspaceFileOptions 控制 [WorkspaceManager.WriteWorkspaceFile] 的缺失新建与强制覆盖策略。
type WriteWorkspaceFileOptions struct {
	CreateIfMissing bool // 当目标文件不存在且 expectedSHA256 为空（或 ForceOverwrite=true）时允许原子新建
	ForceOverwrite  bool // 忽略 expectedSHA256 冲突校验并直接覆盖目标常规文件
}

// WorkspaceManager 负责工作区边界校验、@mention 路径补全、文件读取与监听、Git 读写、Worktree 管理与技能发现。
type WorkspaceManager interface {
	// ValidateRoot 验证 workspaceRoot 为已存在的绝对目录并返回解析符号链接后的规范化路径。
	ValidateRoot(ctx context.Context, workspaceRoot string) (string, error)

	// CompleteMention 扫描工作区可见文件并按查询串匹配返回排序后的 @mention 候选路径（支持 limit 限流）。
	CompleteMention(ctx context.Context, workspaceRoot, query string, limit uint32) ([]*corev1.MentionCandidate, error)

	// GitStatus 查询指定工作区根目录的 Git 仓库状态、分支与工作区变更摘要。
	GitStatus(ctx context.Context, workspaceRoot string) (*corev1.GetGitStatusResponse, error)

	// GetFileDiff 返回指定文件的统一补丁、统计信息与截断标记。
	GetFileDiff(ctx context.Context, workspaceRoot, relativePath string, staged bool, contextLines, maxBytes uint32) (*corev1.GetFileDiffResponse, error)

	// GetFileDiffContents 返回指定文件双侧（或未合并冲突三阶段）的完整 UTF-8 原文、缺失标记与工作树 SHA-256。
	GetFileDiffContents(ctx context.Context, req *corev1.GetFileDiffContentsRequest) (*corev1.GetFileDiffContentsResponse, error)

	// ListGitCommits 分页列出指定 Git 仓库的提交历史、拓扑父关系、引用装饰及可选分支引用清单。
	ListGitCommits(ctx context.Context, req *corev1.ListGitCommitsRequest) (*corev1.ListGitCommitsResponse, error)

	// GetGitCommitDetail 返回指定提交的完整元数据、提交说明正文与相对指定父提交的变更文件列表。
	GetGitCommitDetail(ctx context.Context, req *corev1.GetGitCommitDetailRequest) (*corev1.GetGitCommitDetailResponse, error)

	// GetGitCommitFileDiff 返回指定提交下单个文件相对指定父提交的统一补丁与行数统计。
	GetGitCommitFileDiff(ctx context.Context, req *corev1.GetGitCommitFileDiffRequest) (*corev1.GetFileDiffResponse, error)

	// StageWorkspaceFiles 暂存或取消暂存指定文件，空 paths 应用于整个工作区。
	StageWorkspaceFiles(ctx context.Context, workspaceRoot string, paths []string, unstage bool) (*corev1.GetGitStatusResponse, error)

	// DiscardWorkspaceFiles 丢弃指定文件的工作区变更并保留暂存区，paths 必须非空。
	DiscardWorkspaceFiles(ctx context.Context, workspaceRoot string, paths []string) (*corev1.GetGitStatusResponse, error)

	// CommitWorkspaceChanges 提交暂存区或修订 HEAD，返回提交哈希与最新 Git 状态。
	CommitWorkspaceChanges(ctx context.Context, workspaceRoot, message string, amend bool) (string, *corev1.GetGitStatusResponse, error)

	// ListDirectory 返回指定相对目录的单层条目，空 relativeDir 表示工作区根。
	ListDirectory(ctx context.Context, workspaceRoot, relativeDir string, includeIgnored bool) (*corev1.ListDirectoryResponse, error)

	// ReadWorkspaceFile 返回文件元数据和分页文本或受限的完整位图预览。
	ReadWorkspaceFile(ctx context.Context, workspaceRoot, relativePath string, offsetBytes, maxBytes uint32, allowBinaryImage bool) (*corev1.ReadWorkspaceFileResponse, error)

	// WriteWorkspaceFile 在工作区边界内将 UTF-8 文本原子写回常规文件（支持 expectedSHA256 乐观锁校验、缺失新建与强制覆盖）。
	WriteWorkspaceFile(ctx context.Context, workspaceRoot, relativePath, textContent, expectedSHA256 string, opts WriteWorkspaceFileOptions) (*corev1.WriteWorkspaceFileResponse, error)

	// ReadExternalFile 在受控只读预览语义下读取选中工作区之外的常规文件元数据与分页文本或白名单位图。
	ReadExternalFile(ctx context.Context, targetPath string, offsetBytes, maxBytes uint32, allowBinaryImage bool) (*corev1.ReadExternalFileResponse, error)

	// WatchWorkspaceDirs 替换指定工作区的活跃目录监听集合。
	WatchWorkspaceDirs(ctx context.Context, workspaceRoot string, relativeDirs []string, includeGitDir bool) (*corev1.WatchWorkspaceDirsResponse, error)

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

	// ScanLocalSkills 只读扫描本机常见技能目录及可选工作区中的合法 SKILL.md 候选并去重标注托管状态。
	ScanLocalSkills(ctx context.Context, workspaceRoot string) ([]*corev1.LocalSkillCandidate, error)

	// ImportSkill 将本地目录或 Git 仓库中的合法技能防软链逃逸地原子导入至全局或工作区托管目录。
	ImportSkill(ctx context.Context, req *corev1.ImportSkillRequest) (*corev1.ImportSkillResponse, error)
}

// ValidatedRemoteGitURL 描述经安全校验并规范化后的远端 Git URL 解析结果（design/0105）。
type ValidatedRemoteGitURL struct {
	NormalizedURL     string // 规范化后的远端地址（绝不含明文凭据）
	Scheme            string // "https" | "http" | "ssh" | "scp"
	Host              string // 解析出的主机名（含可选端口）
	DefaultAlias      string // 从仓库末段推导的默认安全挂载别名
	InsecureTransport bool   // true 表示使用了明文 http:// 传输，界面与审批卡须强制警示
}

// CloneRemoteRepoInput 封装安全隔离远端 Git 克隆参数（design/0105）。
type CloneRemoteRepoInput struct {
	RemoteURL  string                                                 // 远端 Git URL
	CloneRef   string                                                 // 可选目标分支 / Tag / 40 位 Commit SHA
	Depth      uint32                                                 // 浅克隆深度（0 使用默认 1；FullClone=true 时忽略）
	FullClone  bool                                                   // 是否完整克隆
	TargetDir  string                                                 // 目标临时目录绝对路径（须尚未存在）
	OnProgress func(stage string, percent uint32, detail string)      // 可选进度回调
}

// CloneRemoteRepoResult 封装远端克隆完成后的元数据快照。
type CloneRemoteRepoResult struct {
	NormalizedURL     string // 规范化远端 URL
	HeadCommitSHA     string // 检出后的 HEAD 提交 SHA
	ActiveBranch      string // 当前分支名（detached HEAD 时为空）
	CloneDepth        uint32 // 实际应用的克隆深度（0=完整）
	InsecureTransport bool   // 是否采用明文 http:// 传输
	GitCommonDir      string // 克隆体 .git 公共目录绝对路径
}

// LightWorktreeEntry 表示仅通过单次 porcelain 解析得到的轻量 Worktree 条目（不触发逐树 git status）。
type LightWorktreeEntry struct {
	Path       string // Worktree 物理绝对路径
	Branch     string // 关联分支名（detached 时为空）
	HeadCommit string // HEAD 提交 SHA
	Bare       bool   // 是否为裸仓条目
	Locked     bool   // 是否处于 git worktree locked 中间态
	Prunable   bool   // 是否为悬空可清理条目
}

// TempCloneWorkspaceOps 定义远端临时克隆、三合一脏检、强制释放目录监听与轻量 Worktree 探测的可选扩展契约（design/0105）。
type TempCloneWorkspaceOps interface {
	// ValidateRemoteGitURL 校验并规范化远端 Git URL，拦截 file://、本地路径、userinfo 凭据、ext:: 与选项注入。
	ValidateRemoteGitURL(rawURL string) (*ValidatedRemoteGitURL, error)

	// CloneRemoteRepo 在受控安全标志、并发限流、代理环境与进程组取消管理下克隆远端仓库至 TargetDir。
	CloneRemoteRepo(ctx context.Context, req CloneRemoteRepoInput) (*CloneRemoteRepoResult, error)

	// InspectTempClone 对指定实体临时克隆目录执行三合一 Fail-Closed 未保存改动检测。
	InspectTempClone(ctx context.Context, cloneDir string) (*TempCloneInspectResult, error)

	// ForceUnwatchRoot 立即关闭命中 targetPath 及其子树的全部目录监听与底层 os.OpenRoot 句柄。
	ForceUnwatchRoot(targetPath string) error

	// ListWorktreesPorcelainLight 仅运行单次只读 worktree list --porcelain，绝不并发触发逐树 git status。
	ListWorktreesPorcelainLight(ctx context.Context, workspaceRoot string) ([]LightWorktreeEntry, error)
}
