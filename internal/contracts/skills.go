package contracts

import (
	"context"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// ==============================
// 动态 Skill 发现、热插拔与边界常量
// ==============================

// Skill 作用域标识与渐进披露安全上限常量。
const (
	// SkillScopeProject 表示来源为虚拟项目挂载仓库或工作区 `.verdor/skills/`、`.agents/skills/` 的技能。
	SkillScopeProject = "project"
	// SkillScopeUser 表示来源为用户全局 `~/.verdor/daemon/skills/` 的技能。
	SkillScopeUser = "user"
	// SkillScopePlugin 表示来源为已启用插件包 `skills/` 目录的只读技能。
	SkillScopePlugin = "plugin"

	// MaxSkillReadBytes 限制单次 `verdor_read_skill` 读取正文或参考文件的硬上限（256 KiB）。
	MaxSkillReadBytes = 256 * 1024
	// MaxSkillDeltaEntries 限制单轮 Turn 前置 `[Verdor Skills Updated]` 增量索引的最大展示条目数。
	MaxSkillDeltaEntries = 32
)

// ==============================
// 领域记录与增量状态结构体
// ==============================

// SkillRecord 描述经过四级优先级汇聚去重后的单个技能元信息及其会话启停状态。
type SkillRecord struct {
	Name             string // 技能唯一标识名称（同名按优先级去重）
	Description      string // 从 SKILL.md Frontmatter 提取的简明功能描述
	Scope            string // 来源作用域："project" | "user" | "plugin"
	OriginPath       string // 源 SKILL.md 文件的绝对路径
	SkillDir         string // 源技能根目录绝对路径（供 os.OpenRoot 沙箱校验与软链投射）
	SourceSkillsRoot string // 发现该技能的受信任 skills 来源根目录绝对路径（供 ReadSkill 逐级 OpenRoot 防软链替换）
	Enabled          bool   // 在目标会话或工作区上下文中是否处于启用状态
	HasReferences    bool   // 源技能目录下是否存在 references/ 附属参考资料目录
	SourceRepoID           string   // 来源已登记项目库 ID（全局或插件来源时为空）
	SourcePluginID         string   // 若来自插件或市场安装，记录归属插件 ID（design/0037）
	SourcePluginBuiltin    bool     // 所属插件是否为官方内置插件（Bucket 2 置顶依据，design/0095）
	SourcePluginHasAITools bool     // 所属插件是否提供 ai.tools@v1 能力（Bucket 2 归类依据，design/0095）
	SourceMarketID         string   // 若来自市场安装，记录 "<source_id>/<listing_id>"（design/0037）
	OriginEcosystem        string   // 来源生态："verdor" | "agents" | "claude_code" | "codex" | "custom"（design/0087）
	OriginScope            string   // 来源作用域："global" | "workspace"（design/0087）
	ReadonlyExternal       bool     // 标记来自外部标准目录的只读自动发现技能（design/0087）
	OriginKey              string   // SQLite external_discovery_overrides 稳定主键（design/0087）
	DiscoveryApprovalState string   // "active" | "needs_approval" | "discovered" | "disabled_by_user"（design/0087）
	ShadowedEcosystems     []string // 被本技能覆盖去重的低优先级生态来源列表（design/0087）
	SourceSHA256           string   // SKILL.md 文件 SHA-256 指纹（design/0087）
}

// ToProto 将 [SkillRecord] 投影为线协议结构 [*corev1.SkillInfo]。
func (r SkillRecord) ToProto() *corev1.SkillInfo {
	out := &corev1.SkillInfo{
		Name:                   r.Name,
		Description:            r.Description,
		Scope:                  r.Scope,
		Path:                   r.OriginPath,
		Enabled:                r.Enabled,
		HasReferences:          r.HasReferences,
		SourcePluginId:         r.SourcePluginID,
		SourceMarketId:         r.SourceMarketID,
		OriginEcosystem:        r.OriginEcosystem,
		ReadonlyExternal:       r.ReadonlyExternal,
		OriginKey:              r.OriginKey,
		DiscoveryApprovalState: r.DiscoveryApprovalState,
		SourceSha256:           r.SourceSHA256,
		OriginScope:            r.OriginScope,
	}
	if len(r.ShadowedEcosystems) > 0 {
		out.ShadowedEcosystems = append([]string(nil), r.ShadowedEcosystems...)
	}
	return out
}

// SkillRecordsToProto 按原顺序投影技能记录，空输入返回非 nil 空切片。
func SkillRecordsToProto(records []SkillRecord) []*corev1.SkillInfo {
	out := make([]*corev1.SkillInfo, 0, len(records))
	for _, r := range records {
		out = append(out, r.ToProto())
	}
	return out
}

// SessionSkillState 快照记录指定会话的显式 Skill 开关状态与实际生效技能集合。
type SessionSkillState struct {
	SessionID     string        // 守护进程内部受管会话 ID
	ProjectID     string        // 关联的虚拟项目 ID（存量单仓会话为空）
	WorkspaceRoot string        // 工作区根目录或虚拟项目投影路径
	EnabledNames  []string      // 会话级显式启用的技能名称列表
	DisabledNames []string      // 会话级显式禁用的技能名称列表
	ActiveSkills  []SkillRecord // 当前实际生效的技能快照（仅含 Enabled == true 或完整解析视图）
}

// SessionSkillDelta 描述自上一轮 Turn 消费以来会话有效 Skill 集合的新增与移除差集。
type SessionSkillDelta struct {
	Added        []SkillRecord // 本次增量新增启用的技能列表（仅含摘要，不携带正文）
	Removed      []string      // 本次增量被禁用或因卸载失效的技能名称列表
	TotalEnabled int           // 变更后当前会话已启用的技能总数
}

// HasChanges 返回本次增量差集中是否包含至少一项新增或移除变更。
func (d *SessionSkillDelta) HasChanges() bool {
	return d != nil && (len(d.Added) > 0 || len(d.Removed) > 0)
}

// SkillReadResult 承载经 `os.OpenRoot` 安全边界读取后的技能正文或参考资料内容。
type SkillReadResult struct {
	Name         string   // 目标技能名称
	ResourcePath string   // 实际读取的相对路径（默认 "SKILL.md" 或 "references/..."）
	Content      string   // UTF-8 文本正文（受 [MaxSkillReadBytes] 截断保护）
	Truncated    bool     // 内容超过单次读取上限时为 true
	References   []string // 该技能 `references/` 目录下可用的相对参考文件路径列表
}

// ==============================
// SkillRegistry 跨模块共享契约接口
// ==============================

// SkillRegistry 负责多源 Skill 汇聚发现、会话级开关仲裁、通道 A 软链投射、通道 B 差集追踪与安全读取。
type SkillRegistry interface {
	// Discover 按「活跃挂载仓 > 全局 > 已启用插件」顺序汇聚去重，返回可见技能列表（不含会话开关覆写）。
	Discover(ctx context.Context, workspaceRoot, projectID string) ([]SkillRecord, error)

	// ResolveSessionSkills 结合指定会话的显式开关状态解析完整技能视图，并刷新该会话的基准快照。
	ResolveSessionSkills(ctx context.Context, sessionID, projectID, workspaceRoot string) ([]SkillRecord, error)

	// UpdateSessionSkills 应用会话级显式启用与禁用名单，返回变更后当前会话实际生效的技能列表并记录增量差集。
	UpdateSessionSkills(ctx context.Context, sessionID, projectID, workspaceRoot string, enabledNames, disabledNames []string) ([]SkillRecord, error)

	// ProjectSessionSkills 执行通道 A 投射：将当前会话启用的技能以单层软链/Junction 投射至 projectionDir/.agents/skills/。
	// 当 projectID 为空或 projectionDir 为空时跳过磁盘投射，仅返回当前生效技能集合。
	ProjectSessionSkills(ctx context.Context, sessionID, projectID, projectionDir string) ([]SkillRecord, error)

	// CleanupSessionSkills 安全摘除 projectionDir/.agents/skills/ 下的单层软链/Junction 并释放会话级内存状态。
	// 实现必须严格使用单层摘除，绝不删除源技能目录中的任何文件。
	CleanupSessionSkills(ctx context.Context, sessionID, projectionDir string) error

	// ReadSkill 使用 os.OpenRoot(skillDir) 安全读取当前会话已启用技能的 SKILL.md 或 references/ 指定子文件。
	// 若目标技能未启用、不存在或路径企图逃逸 skillDir，必须返回错误。
	ReadSkill(ctx context.Context, sessionID, name, resourcePath string) (*SkillReadResult, error)

	// ConsumeSessionDelta 原子读取并清空指定会话自上次消费以来的 Skill 增删差集（用于 Turn 前置增量索引）。
	ConsumeSessionDelta(ctx context.Context, sessionID string) (*SessionSkillDelta, error)

	// InvalidateProject 使指定虚拟项目的技能发现缓存失效（供挂载仓库、卸载或热切 Worktree 后联动调用）。
	InvalidateProject(projectID string)
}

// SkillsSummaryBuildResult 描述为单会话构造的系统提示词技能优先引导摘要及其统计指标（design/0095）。
type SkillsSummaryBuildResult struct {
	PromptText     string   // 拼入 SystemPrompt 的最终技能索引与优先读取契约文本（<= 12 KiB）
	TotalEnabled   int      // 当前会话可见且启用的技能总数（已扣除 passthrough 同生态抑制）
	DetailedCount  int      // 输出单行完整描述的技能数（<= 32）
	OverflowCount  int      // 折叠入紧凑纯名称尾表或超出尾表的技能数
	EstimatedBytes int      // PromptText 的 UTF-8 字节数
	CompactNames   []string // 优先技能名列表（Bucket 1+2 前 8 项），供 Tier C 压缩后极简重锚使用
}

// SkillContentReader 是可选扩展接口，供市场详情面板只读预览任意已发现技能的 SKILL.md 正文与参考文档列表（design/0037）。
type SkillContentReader interface {
	// ReadDiscoveredSkill 按受信任可信根逐层防软链校验，安全读取已发现技能的正文（受 MaxSkillReadBytes 限制）。
	ReadDiscoveredSkill(ctx context.Context, workspaceRoot, projectID, sessionID, name, scope, resourcePath string) (*SkillReadResult, SkillRecord, error)
}

// SessionSkillSummaryBuilder 是 [SkillRegistry] 的可选扩展接口，提供三档分桶系统提示词摘要构造、
// 首轮基线对齐与子会话显式开关继承能力（design/0095）。
type SessionSkillSummaryBuilder interface {
	// BuildSessionSkillsSummary 按三档优先级分桶为指定会话构造系统提示词技能摘要（硬限 12 KiB，不内联正文）。
	BuildSessionSkillsSummary(ctx context.Context, sessionID, projectID, workspaceRoot string) (*SkillsSummaryBuildResult, error)

	// AlignSessionBaseline 将指定会话的通道 B 差集基线对齐到当前生效技能集合，避免首轮系统提示词与通道 B 重复注入。
	AlignSessionBaseline(ctx context.Context, sessionID string) error

	// CloneSessionOverrides 将父会话的显式启用与禁用技能覆写表克隆至子会话，防止父会话禁用项在子会话复活。
	CloneSessionOverrides(parentSessionID, childSessionID string)
}

// VisibleSessionSkillsLister 是 [SkillRegistry] 的可选扩展接口，返回经会话开关与 passthrough 同生态抑制过滤后的可见技能集合（design/0095）。
type VisibleSessionSkillsLister interface {
	// ListVisibleSessionSkills 解析指定会话当前生效且未被同生态抑制的技能列表。
	ListVisibleSessionSkills(ctx context.Context, sessionID, projectID, workspaceRoot string) ([]SkillRecord, error)
}
