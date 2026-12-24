package contracts

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"unicode/utf8"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// ==============================
// 全局标签与上下文变更常量与白名单
// ==============================

// 全局标签数量上限、名称长度、Lucide 图标规范、批量操作上限、来源取值与上下文变更队列常量（依据 design/0027、design/0082）。
const (
	MaxSessionTags               = 8   // 单条会话最多允许绑定的标签数
	MaxRepoTags                  = 12  // 单个已登记项目最多允许绑定的全局标签数（design/0082）
	MaxAITagsPerCall             = 3   // AI 单次调用 verdor_manage_session_tags 最多新增的标签数
	MaxTagNameRunes              = 16  // 标签展示名称最大字符数（按 Unicode 码点计数）
	MaxTagIconLength             = 64  // 全局标签 Lucide kebab-case 图标短名最大长度（design/0082）
	MaxTagReasonRunes            = 80  // AI 打标归因说明最大字符数（按 Unicode 码点计数）
	MaxContextDeltaInjectEntries = 12  // 单轮前置提示最多展开明细条数，超出合并汇总
	MaxBatchTagDefs              = 100 // 单次批量删除全局标签定义的数量上限（design/0082）
	MaxMergeSourceTags           = 50  // 单次合并全局标签的源标签数量上限（design/0082）
	MaxBatchTargets              = 200 // 单次批量更新对话或项目标签的目标对象数量上限（design/0082）

	TagOriginUser = "user" // 用户主动打标来源
	TagOriginAI   = "ai"   // AI 经内置 MCP 工具协同打标来源

	DefaultTagIcon       = "tag"     // 默认兜底的 Lucide 图标名
	DefaultTagColorToken = "neutral" // 默认兜底的纸墨语义色系

	ContextDeltaCategoryProject    = "project"    // 关联项目挂载变更
	ContextDeltaCategoryTag        = "tag"        // 会话标签变更
	ContextDeltaCategoryFile       = "file"       // 常驻附件文件变更
	ContextDeltaCategorySkill      = "skill"      // 动态技能启停变更
	ContextDeltaCategoryWorkspace  = "workspace"  // 工作区文件检查点仅还原文件或归档迁移变更
	ContextDeltaCategorySubSession = "subsession" // 子会话人工介入归还后的增量进展同步

	ContextDeltaOpAdd    = "add"    // 新增/关联/启用操作
	ContextDeltaOpRemove = "remove" // 移除/卸载/停用操作
)

// tagIconKebabPattern 校验全套 Lucide 线性图标的 kebab-case 短名（小写字母与数字分段，单连字符连接，依据 design/0082）。
var tagIconKebabPattern = regexp.MustCompile(`^[a-z0-9]+(?:-[a-z0-9]+)*$`)

var allowedTagColorSet = map[string]struct{}{
	"neutral":   {},
	"bamboo":    {},
	"lapis":     {},
	"amber":     {},
	"vermilion": {},
	"plum":      {},
}

// ==============================
// 标签与上下文变更契约结构体
// ==============================

// TagDefinitionRecord 表示全软件统一复用的全局标签定义记录（对应 session_tag_definitions 表，同时服务于对话与项目，依据 design/0082）。
type TagDefinitionRecord struct {
	TagID         string // 标签全局唯一 ID
	Name          string // 标签展示名称（去首尾空白后 1..16 rune）
	NameNorm      string // 小写归一化名称（用于全局不区分大小写唯一约束）
	Icon          string // 安全校验后的 Lucide kebab-case 线性图标短名
	ColorToken    string // 幽篁纸墨 6 档语义色系标识
	CreatedUnixMs int64  // 创建 Unix 毫秒时间戳
	UpdatedUnixMs int64  // 最近更新 Unix 毫秒时间戳
	SessionCount  uint32 // 绑定此标签的活跃（未归档）对话数（只读聚合）
	RepoCount     uint32 // 绑定此标签的已授权项目数（只读聚合）
}

// ToProto 将 TagDefinitionRecord 转换为线协议结构 *corev1.SessionTagDefinition。
func (r *TagDefinitionRecord) ToProto() *corev1.SessionTagDefinition {
	if r == nil {
		return nil
	}
	return &corev1.SessionTagDefinition{
		TagId:         r.TagID,
		Name:          r.Name,
		Icon:          NormalizeTagIcon(r.Icon),
		ColorToken:    NormalizeTagColorToken(r.ColorToken),
		CreatedUnixMs: r.CreatedUnixMs,
		UpdatedUnixMs: r.UpdatedUnixMs,
		SessionCount:  r.SessionCount,
		RepoCount:     r.RepoCount,
	}
}

// BatchDeleteTagDefinitionsResult 封装单事务批量删除全局标签定义的原子执行统计（design/0082）。
type BatchDeleteTagDefinitionsResult struct {
	DeletedTagIDs           []string // 实际删除的全局标签定义 ID 列表
	DeletedCount            uint32   // 实际删除的全局标签定义数量
	AffectedSessionCount    uint32   // 发生解绑的去重会话数
	AffectedRepoCount       uint32   // 发生解绑的去重项目数
	DetachedSessionBindings uint32   // 级联清理的会话标签绑定总条数
	DetachedRepoBindings    uint32   // 级联清理的项目标签绑定总条数
}

// MergeTagDefinitionsResult 封装多源标签原子合并至目标保留标签的执行结果（design/0082）。
type MergeTagDefinitionsResult struct {
	TargetTag            *TagDefinitionRecord // 合并完成后的目标保留标签定义（含最新聚合计数）
	MergedSourceCount    uint32               // 实际合并并移除的源标签数量
	AffectedSessionCount uint32               // 发生标签迁入或去重解绑的去重会话数
	AffectedRepoCount    uint32               // 发生标签迁入或去重解绑的去重项目数
}

// SessionTagBatchChange 记录单条会话在批量改标操作中的净增删明细，
// 供守护进程池补写 session_context_deltas 与遵循 design/0067 静默 AI 自动改标。
type SessionTagBatchChange struct {
	SessionID string                     // 发生标签变更的会话 ID
	Added     []*SessionTagBindingRecord // 本次净新增的标签绑定
	Removed   []*SessionTagBindingRecord // 本次净移除的标签绑定（保留原 Origin 供识别 AI 标注）
}

// BatchUpdateSessionTagsResult 封装批量更新对话标签的原子执行统计与逐会话净变更明细（design/0082）。
type BatchUpdateSessionTagsResult struct {
	UpdatedCount         uint32                   // 实际发生标签变更的会话数
	SkippedArchivedCount uint32                   // 因不存在或已归档只读而跳过的会话数
	SkippedLimitCount    uint32                   // 因触及单会话 MaxSessionTags 上限而跳过追加的会话数
	Changes              []*SessionTagBatchChange // 实际发生变更的逐会话净增删明细
}

// SessionTagBindingRecord 表示单条会话与标签定义的绑定关系及独立来源元数据（对应 session_tag_bindings 表）。
type SessionTagBindingRecord struct {
	SessionID     string // 所属会话 ID
	TagID         string // 关联的标签定义 ID
	Name          string // 关联标签定义的展示名（JOIN 查询填充）
	Icon          string // 关联标签定义的图标名（JOIN 查询填充）
	ColorToken    string // 关联标签定义的色系标识（JOIN 查询填充）
	Origin        string // 标注来源："user" | "ai"
	TaggedByModel string // 仅 origin=="ai" 时记录的模型标识
	Reason        string // 仅 origin=="ai" 时记录的简短归因说明
	CreatedUnixMs int64  // 绑定创建 Unix 毫秒时间戳
}

// ToProto 将 SessionTagBindingRecord 转换为线协议结构 *corev1.SessionTagBinding。
func (r *SessionTagBindingRecord) ToProto() *corev1.SessionTagBinding {
	if r == nil {
		return nil
	}
	return &corev1.SessionTagBinding{
		TagId:         r.TagID,
		Name:          r.Name,
		Icon:          NormalizeTagIcon(r.Icon),
		ColorToken:    NormalizeTagColorToken(r.ColorToken),
		Origin:        TagOriginToProto(r.Origin),
		TaggedByModel: r.TaggedByModel,
		Reason:        r.Reason,
		CreatedUnixMs: r.CreatedUnixMs,
	}
}

// ContextDeltaRecord 表示待随下一轮用户发言前置拼接的会话上下文变更记录（对应 session_context_deltas 表）。
type ContextDeltaRecord struct {
	DeltaID        string // 变更记录唯一 ID
	SessionID      string // 所属会话 ID
	Category       string // 变更维度："project" | "tag" | "file" | "skill"
	Op             string // 操作方向："add" | "remove"
	TargetKey      string // 实体去重/抵消键（如 repo_id / tag_id / path / skill_name）
	DisplayLabel   string // 面向自然语言前置提示的展示名称
	CreatedUnixMs  int64  // 记录创建 Unix 毫秒时间戳
	ConsumedTurnID string // 已消费的回合 ID（空字符串表示尚未消费）
}

// SessionBasicMetadataUpdate 封装对会话基础元数据的局部更新补丁（所有指针为 nil 表示跳过不更新）。
type SessionBasicMetadataUpdate struct {
	Title         *string            // 非 nil 时覆写会话标题
	TitleSource   SessionTitleSource // 仅随 Title 写入；零值表示普通命名
	ExpectedTitle string             // 自动命名时校验原始标题，防止覆盖并发改名
	Pinned        *bool              // 非 nil 时覆写置顶状态
	UserRenamed   *bool              // 非 nil 时同步更新用户手工重命名标记
	LastReadSeq   *uint64            // 非 nil 时覆写已读事件位点
	ProjectID     *string            // 非 nil 时覆写关联虚拟项目 ID（允许置空切回自由对话）
	WorkspaceRoot *string            // 非 nil 时覆写主工作区根目录
	EffectiveCWD  *string            // 非 nil 时覆写有效工作目录
	UpdatedUnixMs int64              // 可选更新时间；为 0 时仅在内容级字段变更时自动补填当前时间
}

// EffectiveTitleSource 兼容仅设置 UserRenamed 的手工改名调用方。
func (u SessionBasicMetadataUpdate) EffectiveTitleSource() SessionTitleSource {
	if u.UserRenamed != nil && *u.UserRenamed {
		return SessionTitleSourceUser
	}
	return u.TitleSource
}

// ==============================
// 标签与上下文变更存储接口契约
// ==============================

// TagAndContextDeltaStore 定义会话标签定义/绑定与上下文变更队列的持久化接口（组合至 [Store]）。
type TagAndContextDeltaStore interface {
	// UpdateSessionBasicMetadata 按局部补丁更新会话的 title、pinned、last_read_seq 或项目绑定字段；
	// 会话不存在时返回 [ErrNotFound]。
	UpdateSessionBasicMetadata(ctx context.Context, sessionID string, upd SessionBasicMetadataUpdate) error

	// ListTagDefinitions 按创建时间升序返回全局所有会话标签定义。
	ListTagDefinitions(ctx context.Context) ([]*TagDefinitionRecord, error)

	// GetTagDefinition 按 tagID 查询单条标签定义；不存在时返回 [ErrNotFound]。
	GetTagDefinition(ctx context.Context, tagID string) (*TagDefinitionRecord, error)

	// GetTagDefinitionByName 按大小写不敏感的名称查询单条标签定义；不存在时返回 [ErrNotFound]。
	GetTagDefinitionByName(ctx context.Context, name string) (*TagDefinitionRecord, error)

	// UpsertTagDefinition 创建（tagID 为空）或编辑（tagID 非空）一条全局标签定义；
	// 名称非法返回 [ErrInvalidArgument]，与其他定义重名返回 [ErrAlreadyExists]，编辑目标不存在返回 [ErrNotFound]。
	UpsertTagDefinition(ctx context.Context, rec *TagDefinitionRecord) (*TagDefinitionRecord, error)

	// DeleteTagDefinition 删除全局标签定义并级联清理其会话与项目绑定、同步刷新受影响项目 tags_json 镜像；目标不存在时返回 [ErrNotFound]。
	DeleteTagDefinition(ctx context.Context, tagID string) error

	// BatchDeleteTagDefinitions 在单事务内批量删除全局标签定义（上限 [MaxBatchTagDefs]），
	// 级联清理会话与项目绑定并同步刷新受影响项目的 tags_json 镜像（design/0082）。
	BatchDeleteTagDefinitions(ctx context.Context, tagIDs []string) (*BatchDeleteTagDefinitionsResult, error)

	// MergeTagDefinitions 在单事务内将多个源标签（上限 [MaxMergeSourceTags]）原子合并至 targetTagID，
	// 安全迁移会话（含 8 标签满载会话）与项目绑定并自动去重、删除源标签定义并刷新受影响项目 tags_json 镜像（design/0082）。
	MergeTagDefinitions(ctx context.Context, sourceTagIDs []string, targetTagID string) (*MergeTagDefinitionsResult, error)

	// BatchUpdateSessionTags 在单事务内对一批目标会话（上限 [MaxBatchTargets]）执行批量打标与移标，
	// 跳过不存在或已归档只读会话、守卫单会话 [MaxSessionTags] 上限并返回逐会话净增删明细（design/0082）。
	BatchUpdateSessionTags(ctx context.Context, sessionIDs, addTagIDs, removeTagIDs []string) (*BatchUpdateSessionTagsResult, error)

	// GetSessionTags 按绑定创建时间升序返回指定会话的全部标签绑定（含展示名、图标、色系与来源）。
	GetSessionTags(ctx context.Context, sessionID string) ([]*SessionTagBindingRecord, error)

	// ReplaceUserSessionTags 将指定会话的标签集合替换为 tagIDs，保留既有交集绑定的原来源元数据，
	// 新增项以 origin="user" 落盘，返回本次净新增、净移除及最终完整绑定列表。
	ReplaceUserSessionTags(ctx context.Context, sessionID string, tagIDs []string) (added, removed, current []*SessionTagBindingRecord, err error)

	// AddSessionTags 向指定会话追加若干标签绑定（幂等跳过已绑定项，严格守卫单会话上限 8 个标签），
	// 返回最新完整绑定列表。
	AddSessionTags(ctx context.Context, sessionID string, bindings []*SessionTagBindingRecord) ([]*SessionTagBindingRecord, error)

	// RemoveSessionTags 从指定会话解除指定 tagIDs 的绑定关系（不删全局标签定义），返回最新完整绑定列表。
	RemoveSessionTags(ctx context.Context, sessionID string, tagIDs []string) ([]*SessionTagBindingRecord, error)

	// RecordContextDelta 向会话未消费上下文变更队列写入一条记录，并在同事务内执行同轮反向抵消（Net-Delta Compaction）与同向去重。
	RecordContextDelta(ctx context.Context, rec *ContextDeltaRecord) error

	// ListPendingContextDeltas 按创建时间升序返回指定会话尚未被任何回合消费的上下文变更记录。
	ListPendingContextDeltas(ctx context.Context, sessionID string) ([]*ContextDeltaRecord, error)

	// ConsumeContextDeltas 将指定会话当前所有未消费的上下文变更标记为由 turnID 消费。
	ConsumeContextDeltas(ctx context.Context, sessionID, turnID string) error

	// CountPendingContextDeltas 返回指定会话当前未消费的上下文净变更条目数。
	CountPendingContextDeltas(ctx context.Context, sessionID string) (uint32, error)
}

// ==============================
// 标签与变更字段校验与规范化助手
// ==============================

// NormalizeTagName 清洗并校验标签展示名称（去首尾空白后须在 1..16 rune 之间），返回展示名与小写归一化键。
func NormalizeTagName(raw string) (display string, norm string, err error) {
	display = strings.TrimSpace(raw)
	n := utf8.RuneCountInString(display)
	if n == 0 {
		return "", "", fmt.Errorf("%w: tag name cannot be empty", ErrInvalidArgument)
	}
	if n > MaxTagNameRunes {
		return "", "", fmt.Errorf("%w: tag name exceeds maximum length of %d characters", ErrInvalidArgument, MaxTagNameRunes)
	}
	return display, strings.ToLower(display), nil
}

// TruncateTagNameRunes 清洗存量或旧客户端传入的标签字符串：去首尾空白，跳过空串，
// 超过 [MaxTagNameRunes]（16 rune）时按 Unicode 码点截断并再次去空白，返回展示名、小写归一化键与是否有效。
func TruncateTagNameRunes(raw string) (display string, norm string, ok bool) {
	display = strings.TrimSpace(raw)
	if display == "" {
		return "", "", false
	}
	if utf8.RuneCountInString(display) > MaxTagNameRunes {
		runes := []rune(display)
		display = strings.TrimSpace(string(runes[:MaxTagNameRunes]))
		if display == "" {
			return "", "", false
		}
	}
	return display, strings.ToLower(display), true
}

// NormalizeTagIcon 按严格 kebab-case 规则规范化全套 Lucide 图标短名（依据 design/0082）：
// 去除首尾空白并转小写，仅允许匹配 ^[a-z0-9]+(?:-[a-z0-9]+)*$ 且长度在 1..64 字节内的合法名称；
// 空值或非法格式静默兜底为 [DefaultTagIcon]（"tag"）。
func NormalizeTagIcon(raw string) string {
	key := strings.ToLower(strings.TrimSpace(raw))
	if len(key) == 0 || len(key) > MaxTagIconLength || !tagIconKebabPattern.MatchString(key) {
		return DefaultTagIcon
	}
	return key
}

// NormalizeTagColorToken 按 6 档幽篁纸墨语义色白名单规范化色系标识；未知或空值静默兜底为 "neutral"。
func NormalizeTagColorToken(raw string) string {
	key := strings.ToLower(strings.TrimSpace(raw))
	if _, ok := allowedTagColorSet[key]; ok {
		return key
	}
	return DefaultTagColorToken
}

// NormalizeTagOrigin 规范化标签来源字符串，仅允许 "user" 或 "ai"（其余值回落 "user"）。
func NormalizeTagOrigin(raw string) string {
	if strings.EqualFold(strings.TrimSpace(raw), TagOriginAI) {
		return TagOriginAI
	}
	return TagOriginUser
}

// TagOriginToProto 将存储层标签来源字符串映射为 Protobuf 枚举 [corev1.TagOrigin]。
func TagOriginToProto(origin string) corev1.TagOrigin {
	switch strings.ToLower(strings.TrimSpace(origin)) {
	case TagOriginAI:
		return corev1.TagOrigin_TAG_ORIGIN_AI
	case TagOriginUser:
		return corev1.TagOrigin_TAG_ORIGIN_USER
	default:
		return corev1.TagOrigin_TAG_ORIGIN_UNSPECIFIED
	}
}

// CloneSessionTagBindings 深拷贝 Protobuf 标签绑定切片，避免并发读写或共享底层数组污染。
func CloneSessionTagBindings(src []*corev1.SessionTagBinding) []*corev1.SessionTagBinding {
	if len(src) == 0 {
		return nil
	}
	out := make([]*corev1.SessionTagBinding, 0, len(src))
	for _, item := range src {
		if item == nil {
			continue
		}
		out = append(out, &corev1.SessionTagBinding{
			TagId:         item.GetTagId(),
			Name:          item.GetName(),
			Icon:          item.GetIcon(),
			ColorToken:    item.GetColorToken(),
			Origin:        item.GetOrigin(),
			TaggedByModel: item.GetTaggedByModel(),
			Reason:        item.GetReason(),
			CreatedUnixMs: item.GetCreatedUnixMs(),
		})
	}
	return out
}

// ValidateContextDeltaCategory 校验上下文变更维度是否处于受控集合内。
func ValidateContextDeltaCategory(category string) (string, error) {
	c := strings.ToLower(strings.TrimSpace(category))
	switch c {
	case ContextDeltaCategoryProject, ContextDeltaCategoryTag, ContextDeltaCategoryFile, ContextDeltaCategorySkill, ContextDeltaCategoryWorkspace, ContextDeltaCategorySubSession:
		return c, nil
	default:
		return "", fmt.Errorf("%w: unsupported context delta category %q", ErrInvalidArgument, category)
	}
}

// ValidateContextDeltaOp 校验上下文变更操作方向是否为 "add" 或 "remove"。
func ValidateContextDeltaOp(op string) (string, error) {
	o := strings.ToLower(strings.TrimSpace(op))
	switch o {
	case ContextDeltaOpAdd, ContextDeltaOpRemove:
		return o, nil
	default:
		return "", fmt.Errorf("%w: unsupported context delta op %q", ErrInvalidArgument, op)
	}
}
