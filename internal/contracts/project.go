package contracts

import (
	"context"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// ==============================
// 虚拟项目域常量与枚举取值
// ==============================

// 虚拟项目布局模式与挂载状态常量，对应 SQLite 与 Protobuf 字符串取值约束。
const (
	ProjectLayoutEmpty  = "empty"  // 0 挂载纯对话虚拟项目
	ProjectLayoutSingle = "single" // 单仓库挂载虚拟项目
	ProjectLayoutMulti  = "multi"  // 多仓库联合挂载虚拟项目

	MountStatusActive   = "active"   // 挂载软链/Junction 正常就绪
	MountStatusMissing  = "missing"  // 原始物理目录缺失（悬空告警）
	MountStatusDetached = "detached" // 已从虚拟项目卸载（仅保留历史审计）

	MountRevisionActionAttach          = "attach"           // 挂载仓库（主仓、已有 Worktree 或直接新建 Worktree）
	MountRevisionActionBatchAttach     = "batch_attach"     // 批量挂载仓库或批量创建 Worktree 并直接挂入
	MountRevisionActionAttachWorkspace = "attach_workspace" // 按虚拟工作区预设整组挂入（支持可选统一分支 Worktree）
	MountRevisionActionSwitchWorktree  = "switch_worktree"  // 原子热切 Worktree 或回切主仓
	MountRevisionActionDetach          = "detach"           // 卸载单个挂载
	MountRevisionActionBatchDetach     = "batch_detach"     // 批量卸载指定挂载或仓库
	MountRevisionActionDetachWorkspace = "detach_workspace" // 按虚拟工作区预设卸载成员挂载或清空当前虚拟项目全部挂载

	MaxMountAliasRunes = 32 // 投影子目录挂载别名最大字符数
	ProjectHashLength  = 16 // 虚拟项目短哈希长度（对应 p/<hash>/）
)

// ==============================
// 领域持久化记录与视图结构体
// ==============================

// RepoGitMeta 描述已登记项目目录的本地 .git 与远端托管平台探测元数据。
type RepoGitMeta struct {
	IsGitRepo     bool   `json:"is_git_repo,omitempty"`    // 标识该目录是否为有效的 Git 仓库
	HostKind      string `json:"host_kind,omitempty"`      // "github" | "gitlab" | "gitea" | "bitbucket" | "local" | "none"
	RemoteOwner   string `json:"remote_owner,omitempty"`   // 托管平台所有者/组织名
	RemoteRepo    string `json:"remote_repo,omitempty"`    // 仓库名
	RemoteWebURL  string `json:"remote_web_url,omitempty"` // 规范化网页浏览地址
	CurrentBranch string `json:"current_branch,omitempty"` // 当前活跃分支名
}

// ToProto 将 RepoGitMeta 转换为线协议结构 *corev1.RepoGitMeta。
func (g *RepoGitMeta) ToProto() *corev1.RepoGitMeta {
	if g == nil {
		return nil
	}
	return &corev1.RepoGitMeta{
		IsGitRepo:     g.IsGitRepo,
		HostKind:      g.HostKind,
		RemoteOwner:   g.RemoteOwner,
		RemoteRepo:    g.RemoteRepo,
		RemoteWebUrl:  g.RemoteWebURL,
		CurrentBranch: g.CurrentBranch,
	}
}

// RepoContextFile 描述项目根目录中发现的协作规则或说明文件（如 AGENTS.md / CLAUDE.md / README.md）。
type RepoContextFile struct {
	Name      string // 发现的规则或说明文件名（如 AGENTS.md）
	Path      string // 相对仓库根路径或规范化展示路径
	SizeBytes int64  // 文件当前字节大小
}

// RegisteredRepoInspection 封装单项目详情实时探测快照（对应 InspectRegisteredRepo）。
type RegisteredRepoInspection struct {
	Repo          *RegisteredRepoRecord // 刷新元数据后的已登记项目库记录
	PathExists    bool                  // 原始物理目录当前是否存在且可访问
	RuleFiles     []RepoContextFile     // 在项目根目录发现的协作规则与说明文件清单
	ProjectSkills []string              // 在项目内发现的项目级技能名称列表
}

// RepoTagRefRecord 表示已登记项目关联的全局标签库实体投影（对应 corev1.RepoTagRef，依据 design/0082）。
type RepoTagRefRecord struct {
	TagID      string // 全局标签唯一 ID
	Name       string // 全局标签展示名称
	Icon       string // 规范化后的 Lucide kebab-case 图标短名
	ColorToken string // 规范化后的幽篁纸墨 6 档语义色系标识
}

// ToProto 将 RepoTagRefRecord 转换为线协议结构 *corev1.RepoTagRef。
func (r *RepoTagRefRecord) ToProto() *corev1.RepoTagRef {
	if r == nil {
		return nil
	}
	return &corev1.RepoTagRef{
		TagId:      r.TagID,
		Name:       r.Name,
		Icon:       NormalizeTagIcon(r.Icon),
		ColorToken: NormalizeTagColorToken(r.ColorToken),
	}
}

// BatchUpdateRepoTagsResult 封装批量更新已登记项目全局标签绑定的原子执行统计（design/0082）。
type BatchUpdateRepoTagsResult struct {
	UpdatedRepoIDs    []string // 实际发生标签变更的已登记项目 ID 列表
	UpdatedCount      uint32   // 实际发生标签变更的已登记项目数量
	SkippedLimitCount uint32   // 因触及单项目 MaxRepoTags（12）上限而跳过追加的项目数
}

// RegisteredRepoRecord 表示用户通过「项目」板块显式登记的受管本地目录白名单条目。
type RegisteredRepoRecord struct {
	Revision           uint64              // 登记时为 1，每次写入递增
	DescriptionPending bool                // 仅登记响应使用，不持久化
	RepoID             string              // 项目库唯一 ID
	DisplayName        string              // 面向界面的展示名称
	OriginRootPath     string              // 原始物理目录绝对路径（登记后锁定不可修改）
	NormalizedPathKey  string              // 跨平台规范化比对键（EvalSymlinks + 斜杠/大小写归一化）
	Description        string              // 仓库用途简述（供 AI 感知可用项目库）
	Tags               []string            // 语义标签名称列表（与 TagRefs 双向同步，SQLite 以 tags_json 镜像存储）
	TagRefs            []*RepoTagRefRecord // 关联的全局标签库实体投影列表（design/0082）
	CreatedUnixMs      int64               // 登记创建 Unix 毫秒时间戳
	UpdatedUnixMs      int64               // 最近更新 Unix 毫秒时间戳
	GitMeta            *RepoGitMeta        // 可选：.git 与托管平台探测缓存元数据
	IconDataURL        string              // 可选：本地缓存图标 Data URL（不入库 SQLite，由本地缓存文件按需填充）
	IconSource         string              // 可选：图标来源（"" | "github"）
}

// ToProto 将 RegisteredRepoRecord 转换为线协议结构 *corev1.RegisteredRepo。
func (r *RegisteredRepoRecord) ToProto() *corev1.RegisteredRepo {
	if r == nil {
		return nil
	}
	var tagRefs []*corev1.RepoTagRef
	if len(r.TagRefs) > 0 {
		tagRefs = make([]*corev1.RepoTagRef, 0, len(r.TagRefs))
		for _, ref := range r.TagRefs {
			if ref != nil {
				tagRefs = append(tagRefs, ref.ToProto())
			}
		}
	}
	return &corev1.RegisteredRepo{
		Revision:       r.Revision,
		RepoId:         r.RepoID,
		DisplayName:    r.DisplayName,
		OriginRootPath: r.OriginRootPath,
		Description:    r.Description,
		Tags:           append([]string(nil), r.Tags...),
		TagRefs:        tagRefs,
		CreatedUnixMs:  r.CreatedUnixMs,
		UpdatedUnixMs:  r.UpdatedUnixMs,
		GitMeta:        r.GitMeta.ToProto(),
		IconDataUrl:    r.IconDataURL,
		IconSource:     r.IconSource,
	}
}

// ProjectRecord 表示单个虚拟项目空间（对应 ~/.verdor/daemon/p/<project_hash>/）。
type ProjectRecord struct {
	ProjectID      string // 虚拟项目唯一 ID
	ProjectHash    string // 16 位稳定十六进制短哈希（对应 p/<hash>/ 目录名）
	DisplayName    string // 虚拟项目显示名称
	LayoutMode     string // 布局模式："empty" | "single" | "multi"
	ProjectionDir  string // 投影父实目录绝对路径（~/.verdor/daemon/p/<hash>）
	CreatedUnixMs  int64  // 创建 Unix 毫秒时间戳
	UpdatedUnixMs  int64  // 最近变更 Unix 毫秒时间戳
	ArchivedUnixMs int64  // 归档 Unix 毫秒时间戳（未归档为 0）
}

// ToSummary 将 ProjectRecord 与其关联的活跃/悬空挂载切片投影为 *corev1.ProjectSummary。
func (p *ProjectRecord) ToSummary(mounts []*ProjectMountRecord) *corev1.ProjectSummary {
	if p == nil {
		return nil
	}
	protoMounts := make([]*corev1.ProjectMount, 0, len(mounts))
	for _, m := range mounts {
		if m != nil && m.Status != MountStatusDetached {
			protoMounts = append(protoMounts, m.ToProto())
		}
	}
	return &corev1.ProjectSummary{
		ProjectId:      p.ProjectID,
		ProjectHash:    p.ProjectHash,
		DisplayName:    p.DisplayName,
		LayoutMode:     p.LayoutMode,
		ProjectionDir:  p.ProjectionDir,
		Mounts:         protoMounts,
		CreatedUnixMs:  p.CreatedUnixMs,
		UpdatedUnixMs:  p.UpdatedUnixMs,
		ArchivedUnixMs: p.ArchivedUnixMs,
	}
}

// ProjectMountRecord 表示虚拟项目内单个子软链/Junction 挂载记录。
type ProjectMountRecord struct {
	MountID              string // 挂载条目唯一 ID
	ProjectID            string // 所属虚拟项目 ID
	RepoID               string // 来源项目库 ID（可为空以兼容旧单仓自动包装；不建强外键）
	MountAlias           string // 投影目录内子软链/Junction 名称（<= 32 字符）
	OriginRootPath       string // 原始物理目录绝对路径
	ActiveTargetPath     string // 当前实际指向路径（主仓或活跃 Worktree）
	ActiveWorktreeBranch string // 当前活跃 Worktree 分支名（主仓未切换时可为空）
	GitCommonDir         string // 共享 .git 目录绝对路径（供 OS 沙盒授权）
	IsWorktree           bool   // 当前指向是否为独立 Worktree（对应 SQLite INTEGER 0/1）
	SortOrder            int32  // 挂载排序权重
	Status               string // 挂载健康状态："active" | "missing" | "detached"
	AttachedUnixMs       int64  // 首次挂载 Unix 毫秒时间戳
	DetachedUnixMs       int64  // 卸载 Unix 毫秒时间戳（活跃态为 0）
}

// ToProto 将 ProjectMountRecord 转换为线协议结构 *corev1.ProjectMount。
func (m *ProjectMountRecord) ToProto() *corev1.ProjectMount {
	if m == nil {
		return nil
	}
	return &corev1.ProjectMount{
		MountId:              m.MountID,
		RepoId:               m.RepoID,
		MountAlias:           m.MountAlias,
		OriginRootPath:       m.OriginRootPath,
		ActiveTargetPath:     m.ActiveTargetPath,
		ActiveWorktreeBranch: m.ActiveWorktreeBranch,
		Status:               m.Status,
		IsWorktree:           m.IsWorktree,
		SortOrder:            m.SortOrder,
	}
}

// ProjectMountRevisionRecord 表示不可变的挂载拓扑与目标路径历史时间窗记录，用于历史消息回放精确还原物理路径。
type ProjectMountRevisionRecord struct {
	RevisionID          string // 历史版本记录唯一 ID
	ProjectID           string // 所属虚拟项目 ID
	MountID             string // 所属挂载 ID
	MountAlias          string // 该时间窗内使用的挂载别名
	TargetPath          string // 该时间窗内实际指向的物理路径
	WorktreeBranch      string // 该时间窗内的 Worktree 分支名
	Action              string // 变更动作："attach" | "switch_worktree" | "detach"
	EffectiveFromUnixMs int64  // 生效起始 Unix 毫秒时间戳（含）
	EffectiveToUnixMs   int64  // 生效结束 Unix 毫秒时间戳（0 表示当前仍生效）
}

// ProjectProjectionManager 是项目投影的可选归档能力，不改变会话的归档状态。
// targets 按 mount ID 指定绝对路径，未指定的挂载沿用现有目标。
type ProjectProjectionManager interface {
	// ArchiveProjectProjection 归档指定虚拟项目的物理投影目录并单层摘除挂载入口（严禁触碰原始仓库）。
	ArchiveProjectProjection(ctx context.Context, id string) error
	// RestoreProjectProjection 重建指定虚拟项目的物理投影目录与挂载软链/Junction；targets 可覆盖指定 mountID 的目标路径。
	RestoreProjectProjection(ctx context.Context, id string, targets map[string]string) error
}

// ProjectDetails 聚合虚拟项目元数据与其当前挂载记录（保留 GitCommonDir 等内部沙盒字段）。
type ProjectDetails struct {
	Project *ProjectRecord        // 虚拟项目主记录
	Mounts  []*ProjectMountRecord // 挂载记录列表
}

// ToProto 将 ProjectDetails 转换为 *corev1.ProjectSummary。
func (d *ProjectDetails) ToProto() *corev1.ProjectSummary {
	if d == nil || d.Project == nil {
		return nil
	}
	return d.Project.ToSummary(d.Mounts)
}

// PathTranslationResult 表示单条路径在虚拟投影空间与真实物理路径之间的转义结果。
type PathTranslationResult struct {
	InputPath      string // 原始输入路径
	TranslatedPath string // 转义后的目标路径（未命中时保留 InputPath）
	MountID        string // 命中的挂载 ID
	MountAlias     string // 命中的挂载别名
	Matched        bool   // 是否成功命中合法挂载或历史时间窗
}

// ToProto 将 PathTranslationResult 转换为 *corev1.TranslatedPathEntry。
func (r PathTranslationResult) ToProto() *corev1.TranslatedPathEntry {
	return &corev1.TranslatedPathEntry{
		InputPath:      r.InputPath,
		TranslatedPath: r.TranslatedPath,
		MountId:        r.MountID,
		MountAlias:     r.MountAlias,
		Matched:        r.Matched,
	}
}

// ProjectHealthIssue 描述巡检发现的悬空挂载或失效目标路径异常项。
type ProjectHealthIssue struct {
	ProjectID  string // 所属虚拟项目 ID
	MountID    string // 异常挂载 ID
	MountAlias string // 挂载别名
	RepoID     string // 来源项目库 ID
	TargetPath string // 失效的目标物理路径
	Status     string // 巡检后状态（通常为 "missing"）
	Reason     string // 人类可读失败原因（如 ENOENT）
}

// ==============================
// 项目管理输入参数与写锁回调契约
// ==============================

// RepoAssistanceStore 提供项目库单字段条件写，不允许以整行更新降级替代。
type RepoAssistanceStore interface {
	// RenameRegisteredRepo 在期望版本 revision 匹配时仅更新项目展示名并递增 revision；版本冲突返回 [ErrPreconditionFailed]。
	RenameRegisteredRepo(ctx context.Context, repoID string, revision uint64, name string, nowMs int64) (*RegisteredRepoRecord, error)
	// FillRepoDescription 仅当目标版本匹配且原描述为空时补填自动生成的项目描述，返回是否实际写入。
	FillRepoDescription(ctx context.Context, repoID string, revision uint64, description string, nowMs int64) (bool, error)
}

// RepoNaming 是项目库用户确认接口，不授予挂载工具写权限。
type RepoNaming interface {
	// SuggestRepoName 为指定已登记项目生成建议展示名草稿及当前乐观锁 revision，不直接落库。
	SuggestRepoName(ctx context.Context, repoID string) (string, uint64, error)
	// ApplyRepoName 按用户确认的 revision 条件应用新项目展示名并返回最新项目记录。
	ApplyRepoName(ctx context.Context, repoID string, revision uint64, name string) (*RegisteredRepoRecord, error)
}

// RepoDescriptionSuggester 为已有项目提供按需简介建议，仅返回草稿不直接落库。
type RepoDescriptionSuggester interface {
	// SuggestRepoDescription 按需为指定已登记项目生成简介草稿及当前乐观锁 revision，不修改持久化记录。
	SuggestRepoDescription(ctx context.Context, repoID string) (string, uint64, error)
}

// RegisterRepoInput 封装向项目库登记合法本地仓库的请求参数。
type RegisterRepoInput struct {
	GenerateDescription bool     // 仅本次登记明确授权
	OriginRootPath      string   // 本地物理目录绝对路径
	DisplayName         string   // 可选显示名称（为空默认取路径末段目录名）
	Description         string   // 可选仓库简述
	Tags                []string // 可选兼容标签名称列表（当 TagIDs 为空时按名解析或按需新建全局标签）
	TagIDs              []string // 可选全局标签 ID 列表（非空时优先按 tag_id 绑定，design/0082）
}

// UpdateRegisteredRepoInput 封装更新已登记项目库条目的局部补丁参数。
type UpdateRegisteredRepoInput struct {
	ExpectedRevision uint64   // 旧客户端为零，仍以服务端读到的版本做条件更新
	RepoID           string   // 目标项目库 ID
	DisplayName      string   // 非空时更新显示名称
	OriginRootPath   string   // 非空时重定位物理路径并刷新规范化比对键
	Description      string   // 更新后的描述文本
	Tags             []string // 更新后的兼容标签名称列表（需配合 UpdateTags 使用，仅在 UpdateTagIDs=false 时生效）
	UpdateTags       bool     // 为 true 且 UpdateTagIDs=false 时按 Tags 名称解析/新建并覆写绑定（允许清空）
	TagIDs           []string // 更新后的全局标签 ID 列表（需配合 UpdateTagIDs 使用，design/0082）
	UpdateTagIDs     bool     // 为 true 时按 TagIDs 替换项目标签绑定并同步 tags_json 镜像（允许清空）
}

// AttachProjectMountInput 封装向既有虚拟项目动态挂载项目库仓库的请求参数。
type AttachProjectMountInput struct {
	ProjectID      string // 目标虚拟项目 ID
	RepoID         string // 来源项目库 ID（必命中 registered_repos）
	MountAlias     string // 可选挂载别名（<= 32 字符，为空时自动生成并消重）
	WorktreePath   string // 可选直接挂载的已有 Git Worktree 路径（与 CreateBranch 互斥）
	WorktreeBranch string // 可选已有 Worktree 分支名
	CreateBranch   string // 可选：非空时先基于 BaseRef 创建受控隔离 Git Worktree 再直接作为并行挂载加入（与 WorktreePath 互斥）
	BaseRef        string // 可选：创建新 Worktree 时的基线引用
}

// SwitchMountWorktreeInput 封装对已挂载仓库执行原子 Worktree 热切换的请求参数。
type SwitchMountWorktreeInput struct {
	ProjectID          string // 目标虚拟项目 ID
	MountID            string // 目标挂载 ID
	TargetWorktreePath string // 切往已有 Worktree 的路径
	CreateBranch       string // 非空时基于 BaseRef 新建 Worktree 后立即原子切换
	BaseRef            string // 创建新 Worktree 时的基线引用
	ResetToOrigin      bool   // 为 true 时回切至主仓 OriginRootPath
	Force              bool   // 为 true 时覆盖活跃 Turn 写锁检查
}

// ActiveWriteChecker 用于在执行热切 Worktree 或卸载挂载前查询指定虚拟项目/挂载是否正处于活跃 Turn 写入中。
// 返回 active=true 时，ProjectManager 在未设置 force=true 时必须返回 [ErrPreconditionFailed]。
type ActiveWriteChecker func(ctx context.Context, projectID, mountID string) (active bool, activeTurnID string, err error)

// ==============================
// 存储层与核心项目管理器冻结接口
// ==============================

// ProjectStore 定义虚拟项目空间相关的 SQLite 单写者持久化契约（由 [SQLiteStore] 实现并组合至 [Store]）。
type ProjectStore interface {
	// CreateRegisteredRepo 插入一条项目库登记记录；若主键或 normalized_path_key 冲突则返回 [ErrAlreadyExists]。
	CreateRegisteredRepo(ctx context.Context, rec *RegisteredRepoRecord) error

	// GetRegisteredRepo 按 repoID 检索项目库条目；不存在时返回 [ErrNotFound]。
	GetRegisteredRepo(ctx context.Context, repoID string) (*RegisteredRepoRecord, error)

	// GetRegisteredRepoByNormalizedKey 按规范化路径键检索项目库条目；不存在时返回 [ErrNotFound]。
	GetRegisteredRepoByNormalizedKey(ctx context.Context, normalizedKey string) (*RegisteredRepoRecord, error)

	// ListRegisteredRepos 按关键字（匹配 display_name/origin_root_path/description）过滤并列举全部已登记项目库。
	ListRegisteredRepos(ctx context.Context, query string) ([]*RegisteredRepoRecord, error)

	// UpdateRegisteredRepo 按 rec.Revision 条件更新并回填新版本；版本冲突返回 [ErrPreconditionFailed]，不存在返回 [ErrNotFound]，路径键冲突返回 [ErrAlreadyExists]。
	UpdateRegisteredRepo(ctx context.Context, rec *RegisteredRepoRecord) error

	// DeleteRegisteredRepo 从 registered_repos 移除指定项目库条目（不影响既有 project_mounts 历史）；不存在时返回 [ErrNotFound]。
	DeleteRegisteredRepo(ctx context.Context, repoID string) error

	// GetRepoTags 按绑定创建时间升序返回指定已登记项目的全局标签绑定投影列表（design/0082）。
	GetRepoTags(ctx context.Context, repoID string) ([]*RepoTagRefRecord, error)

	// ReplaceRepoTags 在单事务内将指定项目的全局标签绑定替换为 tagIDs（上限 [MaxRepoTags]），
	// 并同步刷新 registered_repos.tags_json 镜像，返回最新标签投影列表（design/0082）。
	ReplaceRepoTags(ctx context.Context, repoID string, tagIDs []string) ([]*RepoTagRefRecord, error)

	// BatchUpdateRepoTags 在单事务内对一批已登记项目（上限 [MaxBatchTargets]）批量追加或移除全局标签，
	// 超过单项目 [MaxRepoTags] 上限时跳过追加并计数，并同步刷新受影响项目的 tags_json 镜像（design/0082）。
	BatchUpdateRepoTags(ctx context.Context, repoIDs, addTagIDs, removeTagIDs []string) (*BatchUpdateRepoTagsResult, error)

	// CreateProject 插入一条虚拟项目记录；主键或 project_hash 冲突时返回 [ErrAlreadyExists]。
	CreateProject(ctx context.Context, rec *ProjectRecord) error

	// GetProject 按 projectID 查询虚拟项目记录；不存在时返回 [ErrNotFound]。
	GetProject(ctx context.Context, projectID string) (*ProjectRecord, error)

	// GetProjectByHash 按 16 位 projectHash 查询虚拟项目记录；不存在时返回 [ErrNotFound]。
	GetProjectByHash(ctx context.Context, projectHash string) (*ProjectRecord, error)

	// ListProjects 按 updated_unix_ms 倒序分页列举虚拟项目及总行数。
	ListProjects(ctx context.Context, includeArchived bool, limit, offset uint32) ([]*ProjectRecord, uint32, error)

	// UpdateProject 更新虚拟项目名称、布局模式、归档时间戳等可变字段；目标不存在时返回 [ErrNotFound]。
	UpdateProject(ctx context.Context, rec *ProjectRecord) error

	// DeleteProject 删除指定虚拟项目并依托外键级联清理其挂载与修订历史；目标不存在时返回 [ErrNotFound]。
	DeleteProject(ctx context.Context, projectID string) error

	// CreateProjectMount 在单事务内插入挂载记录并写入初始 attach 历史时间窗记录；别名冲突时返回 [ErrAlreadyExists]。
	CreateProjectMount(ctx context.Context, rec *ProjectMountRecord, rev *ProjectMountRevisionRecord) error

	// GetProjectMount 按 mountID 查询单条挂载记录；不存在时返回 [ErrNotFound]。
	GetProjectMount(ctx context.Context, mountID string) (*ProjectMountRecord, error)

	// ListProjectMounts 按 sort_order 升序返回指定虚拟项目的挂载列表；includeDetached 为 false 时过滤已卸载项。
	ListProjectMounts(ctx context.Context, projectID string, includeDetached bool) ([]*ProjectMountRecord, error)

	// ListActiveProjectMounts 返回全部非 detached 状态的挂载记录（用于启动健康巡检）。
	ListActiveProjectMounts(ctx context.Context) ([]*ProjectMountRecord, error)

	// UpdateProjectMountTarget 在单事务内更新挂载的目标路径、Worktree 分支与状态，并关闭旧修订窗口写入新修订记录。
	UpdateProjectMountTarget(
		ctx context.Context,
		mountID string,
		activeTargetPath string,
		activeWorktreeBranch string,
		gitCommonDir string,
		isWorktree bool,
		status string,
		updatedUnixMs int64,
		closePrevRevisionUnixMs int64,
		nextRev *ProjectMountRevisionRecord,
	) error

	// UpdateProjectMountStatus 更新指定挂载的健康状态（如 "active" 与 "missing" 互转）。
	UpdateProjectMountStatus(ctx context.Context, mountID, status string) error

	// DetachProjectMount 在单事务内将挂载标记为 detached，关闭当前开放修订时间窗并写入 detach 审计记录。
	DetachProjectMount(ctx context.Context, mountID string, detachedUnixMs int64, detachRev *ProjectMountRevisionRecord) error

	// ListProjectMountRevisions 按 effective_from_unix_ms 倒序列举虚拟项目的全部挂载历史时间窗。
	ListProjectMountRevisions(ctx context.Context, projectID string) ([]*ProjectMountRevisionRecord, error)

	// FindProjectMountRevisionAt 按 projectID、mountAlias 与消息时间戳查询当时生效的历史时间窗记录；未命中返回 [ErrNotFound]。
	FindProjectMountRevisionAt(ctx context.Context, projectID, mountAlias string, atUnixMs int64) (*ProjectMountRevisionRecord, error)

	// ListSessionsByProject 按 updated_unix_ms 倒序分页列举绑定指定 projectID 的受管会话及总行数。
	ListSessionsByProject(ctx context.Context, projectID string, limit, offset uint32) ([]*SessionRecord, uint32, error)
}

// RepoMetadataStore 定义只更新项目 .git 与图标元数据而不递增用户编辑 revision 的可选存储扩展契约。
type RepoMetadataStore interface {
	// UpdateRegisteredRepoMetadata 静默刷新指定项目的 Git 元数据与图标来源，不递增用户乐观锁 revision。
	UpdateRegisteredRepoMetadata(ctx context.Context, repoID string, gitMeta *RepoGitMeta, iconSource string) error
}

// RepoInspector 定义单项目详情页实时探测 .git、规则文件与项目级技能的可选扩展契约。
type RepoInspector interface {
	// InspectRegisteredRepo 实时探测指定项目的物理目录存在性、Git 元数据、规则文件与项目级技能，refreshIcon 控制是否刷新图标缓存。
	InspectRegisteredRepo(ctx context.Context, repoID string, refreshIcon bool) (*RegisteredRepoInspection, error)
}

// ProjectManager 冻结虚拟项目空间（p/<hash>/）、项目库白名单与双向 PathTranslator 的核心业务契约。
//
// Wave 1A（internal/project）负责实现本接口；Wave 1B（internal/{daemon,workspace,harness,app}）
// 仅依赖本接口完成 gRPC 暴露、会话创建、AI 审批挂载、os.OpenRoot 真根解析与沙盒授权。
type ProjectManager interface {
	// RegisterRepo 校验并登记本地项目目录至 registered_repos 白名单（强拦 ~/.verdor/ 与自包含环路）。
	RegisterRepo(ctx context.Context, req RegisterRepoInput) (*RegisteredRepoRecord, error)

	// ListRegisteredRepos 按可选关键字过滤列举已登记项目库条目。
	ListRegisteredRepos(ctx context.Context, query string) ([]*RegisteredRepoRecord, error)

	// UpdateRegisteredRepo 更新项目库元信息或重定位物理目录路径。
	UpdateRegisteredRepo(ctx context.Context, req UpdateRegisteredRepoInput) (*RegisteredRepoRecord, error)

	// UnregisterRepo 从项目库移除登记条目（不破坏既有虚拟项目与历史路径回放）。
	UnregisterRepo(ctx context.Context, repoID string) (bool, error)

	// BatchUpdateRepoTags 对一批已登记项目批量追加或移除全局标签绑定并同步 tags_json 镜像（design/0082）。
	BatchUpdateRepoTags(ctx context.Context, repoIDs, addTagIDs, removeTagIDs []string) (*BatchUpdateRepoTagsResult, error)

	// CreateProject 创建虚拟项目及 p/<hash>/ 实目录（initialRepoIDs 为空时创建 0 挂载空沙盒）。
	CreateProject(ctx context.Context, displayName string, initialRepoIDs []string) (*ProjectDetails, error)

	// ListProjects 分页列举虚拟项目及其挂载摘要。
	ListProjects(ctx context.Context, includeArchived bool, limit, offset uint32) ([]*ProjectDetails, uint32, error)

	// GetProject 查询指定虚拟项目的完整元数据与挂载列表。
	GetProject(ctx context.Context, projectID string) (*ProjectDetails, error)

	// RenameProject 更新指定虚拟项目的展示名并原子刷新投影目录内的 .verdor-project.json 快照。
	RenameProject(ctx context.Context, projectID, displayName string) (*ProjectDetails, error)

	// DeleteProject 归档或删除虚拟项目（仅安全单层摘除投影子软链/Junction 与投影目录，严禁追随删除用户原仓）。
	DeleteProject(ctx context.Context, projectID string, archiveOnly bool) (bool, error)

	// AttachProjectMount 校验 repoID 命中项目库后，原子创建子软链/NTFS Junction 并落盘挂载修订历史。
	AttachProjectMount(ctx context.Context, req AttachProjectMountInput) (*ProjectDetails, *ProjectMountRecord, error)

	// DetachProjectMount 校验活跃写锁后，安全单层摘除子软链/Junction 并标记挂载为 detached。
	DetachProjectMount(ctx context.Context, projectID, mountID string, force bool) (*ProjectDetails, error)

	// SwitchMountWorktree 校验活跃写锁后，原子热切挂载指向的 Worktree（或回切主仓 origin_root_path）。
	SwitchMountWorktree(ctx context.Context, req SwitchMountWorktreeInput) (*ProjectDetails, *ProjectMountRecord, error)

	// TranslateProjectPaths 批量执行虚拟投影路径与真实物理路径之间的双向转义（支持历史时间窗 atUnixMs）。
	TranslateProjectPaths(ctx context.Context, projectID string, direction corev1.PathTranslateDirection, paths []string, atUnixMs int64) ([]PathTranslationResult, error)

	// TranslateVirtualToReal 将单条虚拟投影路径（或投影相对路径）按当前挂载或 atUnixMs 历史窗口还原为原始物理路径。
	TranslateVirtualToReal(ctx context.Context, projectID, inputPath string, atUnixMs int64) (PathTranslationResult, error)

	// TranslateRealToVirtual 将单条真实物理路径转义为当前虚拟项目内的 <mount_alias>/<rel> 路径。
	TranslateRealToVirtual(ctx context.Context, projectID, inputPath string) (PathTranslationResult, error)

	// ResolveAuthorizedMountPath 校验并解析位于投影根目录内的路径，返回所属 projectID、合法活跃挂载及仓内相对路径，
	// 供 WorkspaceService 对 active_target_path 独立开启 Go 1.25 os.OpenRoot 并拦截跨仓或 ../ 逃逸。
	ResolveAuthorizedMountPath(ctx context.Context, virtualOrProjPath string) (projectID string, mount *ProjectMountRecord, relPath string, err error)

	// EnsureLegacyWorkspaceProject 为旧客户端仅传 workspace_root 创建会话时关联或自动包装单挂载虚拟项目。
	EnsureLegacyWorkspaceProject(ctx context.Context, workspaceRoot, worktreePath, worktreeBranch string) (*ProjectDetails, error)

	// BuildRegisteredReposSummary 构建注入会话 System Prompt 的轻量已登记项目库摘要（不含未挂载仓文件内容）。
	BuildRegisteredReposSummary(ctx context.Context) (string, error)

	// CheckMountsHealth 巡检指定项目（为空时巡检全量非 detached 挂载）的目标物理目录可达性并更新 status。
	CheckMountsHealth(ctx context.Context, projectID string) ([]ProjectHealthIssue, error)

	// SetActiveWriteChecker 注入来自 DaemonCorePool 的活跃 Turn 写锁检查回调，防止热切或卸载导致单轮写入撕裂。
	SetActiveWriteChecker(checker ActiveWriteChecker)
}
