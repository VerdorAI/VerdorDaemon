package contracts

import (
	"context"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// CapabilitySessionPlansV1 用于 NodeService.Handshake 声明守护进程支持一等执行计划契约（design/0075），
// 供客户端无歧义区分「旧版 Daemon 不支持 plans 字段」与「新版 Daemon 显式清空后 plans 为空数组」。
const CapabilitySessionPlansV1 = "session_plans.v1"

// ==============================
// SubSession 谱系与运行态常量
// ==============================

// SubSession 单层派生限制、单父并发上限与生命周期运行态取值常量。
const (
	MaxSubSessionDepth             uint32 = 1 // 严格单层派生深度上限（仅 depth=0 顶层会话可派生子会话）
	DefaultMaxSubSessionsPerParent        = 8 // 单父会话默认允许并发活跃运行的子会话数上限

	SubSessionStateRunning         = "running"          // 子会话正在执行任务
	SubSessionStateWaitingApproval = "waiting_approval" // 子会话挂起等待越界或工具审批
	SubSessionStateCompleted       = "completed"        // 子会话已完成执行
	SubSessionStateFailed          = "failed"           // 子会话执行失败终结
	SubSessionStateCancelled       = "cancelled"        // 子会话已被主动中止

	// SQLite sessions.control_mode 持久层整数编码（与 design/0044 §数据与接口 对齐）。
	ControlModeDBUserStandard  int32 = 0 // 常规用户主导会话
	ControlModeDBAIManaged     int32 = 1 // AI 优先托管态（SubSession 默认及首轮后台 NewSession）
	ControlModeDBUserTakenOver int32 = 2 // 用户临时介入态
)

// NormalizeSessionControlMode 返回规范化后的会话控制权枚举；未指定时按谱系兜底推导。
func NormalizeSessionControlMode(mode corev1.SessionControlMode, subDepth uint32, parentSessionID string) corev1.SessionControlMode {
	switch mode {
	case corev1.SessionControlMode_SESSION_CONTROL_MODE_USER_STANDARD,
		corev1.SessionControlMode_SESSION_CONTROL_MODE_AI_MANAGED,
		corev1.SessionControlMode_SESSION_CONTROL_MODE_USER_TAKEN_OVER:
		return mode
	default:
		if subDepth >= 1 || parentSessionID != "" {
			return corev1.SessionControlMode_SESSION_CONTROL_MODE_AI_MANAGED
		}
		return corev1.SessionControlMode_SESSION_CONTROL_MODE_USER_STANDARD
	}
}

// SessionControlModeFromDB 将 SQLite sessions.control_mode 整数值映射为 Protobuf 枚举。
func SessionControlModeFromDB(v int32) corev1.SessionControlMode {
	switch v {
	case ControlModeDBAIManaged:
		return corev1.SessionControlMode_SESSION_CONTROL_MODE_AI_MANAGED
	case ControlModeDBUserTakenOver:
		return corev1.SessionControlMode_SESSION_CONTROL_MODE_USER_TAKEN_OVER
	default:
		return corev1.SessionControlMode_SESSION_CONTROL_MODE_USER_STANDARD
	}
}

// SessionControlModeToDB 将 Protobuf 控制权枚举映射为 SQLite sessions.control_mode 整数值。
func SessionControlModeToDB(mode corev1.SessionControlMode) int32 {
	switch mode {
	case corev1.SessionControlMode_SESSION_CONTROL_MODE_AI_MANAGED:
		return ControlModeDBAIManaged
	case corev1.SessionControlMode_SESSION_CONTROL_MODE_USER_TAKEN_OVER:
		return ControlModeDBUserTakenOver
	default:
		return ControlModeDBUserStandard
	}
}

// SessionControlModeString 将控制权枚举转为 MCP JSON 返回使用的蛇形标识串。
func SessionControlModeString(mode corev1.SessionControlMode) string {
	switch mode {
	case corev1.SessionControlMode_SESSION_CONTROL_MODE_AI_MANAGED:
		return "ai_managed"
	case corev1.SessionControlMode_SESSION_CONTROL_MODE_USER_TAKEN_OVER:
		return "user_taken_over"
	default:
		return "user_standard"
	}
}

// UsageTotals 表示会话累计消耗的 Token 数量与美元费用统计。
type UsageTotals struct {
	InputTokens      uint64  `json:"input_tokens"`       // 累计输入 Token 数
	OutputTokens     uint64  `json:"output_tokens"`      // 累计输出 Token 数
	CacheReadTokens  uint64  `json:"cache_read_tokens"`  // 累计命中提示缓存读取的 Token 数
	CacheWriteTokens uint64  `json:"cache_write_tokens"` // 累计写入提示缓存的 Token 数
	ThoughtTokens    uint64  `json:"thought_tokens"`     // 累计推理思考消耗的 Token 数
	CostUSD          float64 `json:"cost_usd"`           // 累计折算美元费用
}

// ToProto 将 UsageTotals 转换为 Protobuf 线协议结构 *corev1.UsageMetrics。
func (u UsageTotals) ToProto() *corev1.UsageMetrics {
	return &corev1.UsageMetrics{
		InputTokens:      u.InputTokens,
		OutputTokens:     u.OutputTokens,
		CacheReadTokens:  u.CacheReadTokens,
		CacheWriteTokens: u.CacheWriteTokens,
		ThoughtTokens:    u.ThoughtTokens,
		CostUsd:          u.CostUSD,
	}
}

// ContextBreakdownSubItem 描述上下文窗口单个一级分类下的有界二级构成明细（design/0095）。
//
// 多语言解耦约定：Label 仅存放语言无关专有名词（如 "verdor-github-help"、"GitHub"、"stitch"），
// 严禁写入中英文结构性文案；所有结构性名称由客户端按 Kind 与计数走 i18n 渲染。
type ContextBreakdownSubItem struct {
	Key         string `json:"key"`                    // 稳定机器键（如 "skill:verdor-github-help" / "plugin:verdor-github" / "mcp:stitch"）
	Label       string `json:"label,omitempty"`        // 仅放语言无关专有名词（结构性名称留空由客户端按 kind 翻译）
	Kind        string `json:"kind"`                   // 结构性分类键（instruction/repos/env_preamble/skill_index/skill_delta/skill_body/builtin_tools/plugin_tools/external_mcp/messages/summary/tool_output/tool_input/reasoning/other）
	Tokens      uint64 `json:"tokens"`                 // 该二级细项估算或校准后的 Token 占用
	ItemCount   uint32 `json:"item_count,omitempty"`   // 汇总条目总数（如工具数、消息数）
	ActiveCount uint32 `json:"active_count,omitempty"` // 激活/已读条目数（如 Lazy 已激活工具数、已读技能数）
}

// ToProto 将 ContextBreakdownSubItem 转换为 Protobuf 线协议结构。
func (s ContextBreakdownSubItem) ToProto() *corev1.ContextBreakdownSubItem {
	return &corev1.ContextBreakdownSubItem{
		Key:         s.Key,
		Label:       s.Label,
		Kind:        s.Kind,
		Tokens:      s.Tokens,
		ItemCount:   s.ItemCount,
		ActiveCount: s.ActiveCount,
	}
}

// ContextCategoryBreakdown 描述六大互斥一级上下文分类中的单个分类及其 Top 8 + other 二级明细（design/0095）。
type ContextCategoryBreakdown struct {
	Category     corev1.ContextCategory    `json:"category"`                 // 一级分类枚举（1..6）
	Tokens       uint64                    `json:"tokens"`                   // 校准后该分类占据的 Token 数
	Estimated    bool                      `json:"estimated,omitempty"`      // 标记该分类是否基于启发式估算而非精确分词
	ToolLoadMode corev1.ToolSchemaLoadMode `json:"tool_load_mode,omitempty"` // 仅 TOOLS_AND_MCP 使用：EAGER 或 LAZY
	ItemCount    uint32                    `json:"item_count,omitempty"`     // 该分类下的总条目数
	ActiveCount  uint32                    `json:"active_count,omitempty"`   // 该分类下的激活/已读条目数
	SubItems     []ContextBreakdownSubItem `json:"sub_items,omitempty"`      // Top 8 + optional "other" 二级构成明细
}

// ToProto 将 ContextCategoryBreakdown 转换为 Protobuf 线协议结构。
func (c ContextCategoryBreakdown) ToProto() *corev1.ContextCategoryBreakdown {
	out := &corev1.ContextCategoryBreakdown{
		Category:     c.Category,
		Tokens:       c.Tokens,
		Estimated:    c.Estimated,
		ToolLoadMode: c.ToolLoadMode,
		ItemCount:    c.ItemCount,
		ActiveCount:  c.ActiveCount,
	}
	if len(c.SubItems) > 0 {
		out.SubItems = make([]*corev1.ContextBreakdownSubItem, len(c.SubItems))
		for i, sub := range c.SubItems {
			out.SubItems[i] = sub.ToProto()
		}
	}
	return out
}

// Clone 返回 ContextCategoryBreakdown 的深拷贝。
func (c ContextCategoryBreakdown) Clone() ContextCategoryBreakdown {
	cp := c
	if len(c.SubItems) > 0 {
		cp.SubItems = append([]ContextBreakdownSubItem(nil), c.SubItems...)
	}
	return cp
}

// ContextCompositionBreakdown 描述当前生效上下文窗口的六大分类守恒构成快照（design/0095）。
type ContextCompositionBreakdown struct {
	Mode                corev1.ContextBreakdownMode `json:"mode"`                           // 计量与校准模式
	AnchoredTotalTokens uint64                      `json:"anchored_total_tokens"`          // 守恒锚定总水位 U（ESTIMATED_ONLY 时等于预估和）
	RawEstimatedTokens  uint64                      `json:"raw_estimated_tokens,omitempty"` // 校准前前五类原始估算总和 S
	Categories          []ContextCategoryBreakdown  `json:"categories,omitempty"`           // 固定顺序的六大分类明细
}

// ToProto 将 ContextCompositionBreakdown 转换为 Protobuf 线协议结构；接收器为 nil 时返回 nil。
func (b *ContextCompositionBreakdown) ToProto() *corev1.ContextCompositionBreakdown {
	if b == nil {
		return nil
	}
	out := &corev1.ContextCompositionBreakdown{
		Mode:                b.Mode,
		AnchoredTotalTokens: b.AnchoredTotalTokens,
		RawEstimatedTokens:  b.RawEstimatedTokens,
	}
	if len(b.Categories) > 0 {
		out.Categories = make([]*corev1.ContextCategoryBreakdown, len(b.Categories))
		for i, cat := range b.Categories {
			out.Categories[i] = cat.ToProto()
		}
	}
	return out
}

// Clone 返回 ContextCompositionBreakdown 的深拷贝；接收器为 nil 时返回 nil。
func (b *ContextCompositionBreakdown) Clone() *ContextCompositionBreakdown {
	if b == nil {
		return nil
	}
	cp := *b
	if len(b.Categories) > 0 {
		cp.Categories = make([]ContextCategoryBreakdown, len(b.Categories))
		for i, cat := range b.Categories {
			cp.Categories[i] = cat.Clone()
		}
	}
	return &cp
}

// ContextCompositionFromProto 将线协议 [*corev1.ContextCompositionBreakdown] 还原为领域值对象。
func ContextCompositionFromProto(pb *corev1.ContextCompositionBreakdown) *ContextCompositionBreakdown {
	if pb == nil {
		return nil
	}
	out := &ContextCompositionBreakdown{
		Mode:                pb.GetMode(),
		AnchoredTotalTokens: pb.GetAnchoredTotalTokens(),
		RawEstimatedTokens:  pb.GetRawEstimatedTokens(),
	}
	if cats := pb.GetCategories(); len(cats) > 0 {
		out.Categories = make([]ContextCategoryBreakdown, 0, len(cats))
		for _, c := range cats {
			if c == nil {
				continue
			}
			item := ContextCategoryBreakdown{
				Category:     c.GetCategory(),
				Tokens:       c.GetTokens(),
				Estimated:    c.GetEstimated(),
				ToolLoadMode: c.GetToolLoadMode(),
				ItemCount:    c.GetItemCount(),
				ActiveCount:  c.GetActiveCount(),
			}
			if subs := c.GetSubItems(); len(subs) > 0 {
				item.SubItems = make([]ContextBreakdownSubItem, 0, len(subs))
				for _, s := range subs {
					if s == nil {
						continue
					}
					item.SubItems = append(item.SubItems, ContextBreakdownSubItem{
						Key:         s.GetKey(),
						Label:       s.GetLabel(),
						Kind:        s.GetKind(),
						Tokens:      s.GetTokens(),
						ItemCount:   s.GetItemCount(),
						ActiveCount: s.GetActiveCount(),
					})
				}
			}
			out.Categories = append(out.Categories, item)
		}
	}
	return out
}

// ContextWindowSnapshot 表示当前单步真实生效的上下文窗口占用水位（严格与会话累计计费解耦）。
type ContextWindowSnapshot struct {
	UsedTokens       uint64                       `json:"used_tokens"`                  // 当前生效上下文窗口已用 Token 数
	MaxTokens        uint64                       `json:"max_tokens,omitempty"`         // 引擎实时上报的上下文上限（0 表示未上报）
	InputTokens      uint64                       `json:"input_tokens,omitempty"`       // 最近单步未命中缓存输入 Token
	OutputTokens     uint64                       `json:"output_tokens,omitempty"`      // 最近单步输出 Token
	ThoughtTokens    uint64                       `json:"thought_tokens,omitempty"`     // 最近单步推理思考 Token
	CacheReadTokens  uint64                       `json:"cache_read_tokens,omitempty"`  // 最近单步缓存命中读取 Token
	CacheWriteTokens uint64                       `json:"cache_write_tokens,omitempty"` // 最近单步缓存写入 Token
	Compacted        bool                         `json:"compacted,omitempty"`          // 是否为自动或手动 Compact 后的重置校准快照
	Composition      *ContextCompositionBreakdown `json:"composition,omitempty"`        // 六大分类上下文窗口构成拆解（design/0095）
}

// ToProto 将 ContextWindowSnapshot 转换为 Protobuf 线协议结构 *corev1.ContextWindowMetrics。
func (c *ContextWindowSnapshot) ToProto() *corev1.ContextWindowMetrics {
	if c == nil {
		return nil
	}
	return &corev1.ContextWindowMetrics{
		UsedTokens:       c.UsedTokens,
		MaxTokens:        c.MaxTokens,
		InputTokens:      c.InputTokens,
		OutputTokens:     c.OutputTokens,
		ThoughtTokens:    c.ThoughtTokens,
		CacheReadTokens:  c.CacheReadTokens,
		CacheWriteTokens: c.CacheWriteTokens,
		Compacted:        c.Compacted,
		Composition:      c.Composition.ToProto(),
	}
}

// ContextWindowSnapshotFromProto 将线协议 [*corev1.ContextWindowMetrics] 还原为领域值对象。
func ContextWindowSnapshotFromProto(pb *corev1.ContextWindowMetrics) *ContextWindowSnapshot {
	if pb == nil {
		return nil
	}
	return &ContextWindowSnapshot{
		UsedTokens:       pb.GetUsedTokens(),
		MaxTokens:        pb.GetMaxTokens(),
		InputTokens:      pb.GetInputTokens(),
		OutputTokens:     pb.GetOutputTokens(),
		ThoughtTokens:    pb.GetThoughtTokens(),
		CacheReadTokens:  pb.GetCacheReadTokens(),
		CacheWriteTokens: pb.GetCacheWriteTokens(),
		Compacted:        pb.GetCompacted(),
		Composition:      ContextCompositionFromProto(pb.GetComposition()),
	}
}

// Clone 返回 ContextWindowSnapshot 的深拷贝指针；接收器为 nil 时返回 nil。
func (c *ContextWindowSnapshot) Clone() *ContextWindowSnapshot {
	if c == nil {
		return nil
	}
	cp := *c
	cp.Composition = c.Composition.Clone()
	return &cp
}

// SingleStepContextWindow 从单步 LLM 请求的用量构造当前生效的上下文窗口快照。
func SingleStepContextWindow(u UsageTotals) *ContextWindowSnapshot {
	used := u.InputTokens + u.OutputTokens + u.CacheReadTokens + u.CacheWriteTokens
	return &ContextWindowSnapshot{
		UsedTokens:       used,
		InputTokens:      u.InputTokens,
		OutputTokens:     u.OutputTokens,
		ThoughtTokens:    u.ThoughtTokens,
		CacheReadTokens:  u.CacheReadTokens,
		CacheWriteTokens: u.CacheWriteTokens,
	}
}

// SessionTitleSource 记录当前标题的生成来源；手工改名保护由 UserRenamed 独立表达。
type SessionTitleSource int

const (
	SessionTitleSourceDefault SessionTitleSource = 0 // 存量、默认或创建时指定
	SessionTitleSourceHarness SessionTitleSource = 1 // 外部引擎提供
	SessionTitleSourceBamboo  SessionTitleSource = 2 // Bamboo 内置能力生成
	SessionTitleSourceUser    SessionTitleSource = 3 // 用户手动改名
)

// IsAutomatic 判断标题写入是否需要自动命名的并发保护。
func (s SessionTitleSource) IsAutomatic() bool {
	return s == SessionTitleSourceHarness || s == SessionTitleSourceBamboo
}

// SessionRecord 表示持久化存储在 SQLite 中的受管会话元数据行。
type SessionRecord struct {
	HasArchiveSnapshot       bool                          // 是否保存最近一次归档快照（恢复后仍保留）
	ArchiveWorktreeState     corev1.ArchiveWorktreeState   // 快照中各挂载汇总的工作树状态
	ArchivedUnixMs           int64                         // 归档时间戳（毫秒），0 表示未归档
	SessionID                string                        // 会话全局唯一标识符
	ProjectID                string                        // 关联的虚拟项目 ID（存量单仓会话为空字符串）
	WorkspaceID              string                        // 建会时记录的来源工作区 ID（空表示未通过工作区创建，删除工作区不级联清除）
	ParentSessionID          string                        // 发起派生的顶层父会话 ID（顶层会话为空字符串）
	ForkedFromSessionID      string                        // 原生分叉来源的源会话 ID（非分叉会话为空字符串）
	SubSessionDepth          uint32                        // 会话派生深度（0=顶层会话，1=SubSession）
	SubSessionState          string                        // 子会话运行态（顶层为空，子会话取 SubSessionState* 常量）
	SpawnPurpose             string                        // 父会话派发该子会话时声明的任务目的摘要
	ControlMode              corev1.SessionControlMode     // 会话输入与编排控制权归属状态（USER_STANDARD / AI_MANAGED / USER_TAKEN_OVER）
	ControlUpdatedUnixMs     int64                         // 最近一次控制权变更时间戳（毫秒）
	TakeoverStartSeq         uint64                        // 最近一次人工临时介入起始事件序号（用于归还时提炼增量摘要）
	SpawnedBySessionID       string                        // 经 create_new_session 派生的顶层会话溯源 ID（非此来源为空）
	HandoverToUser           bool                          // 为 true 时在首轮 TurnSettled 后自动从 AI_MANAGED 转交为 USER_STANDARD
	Title                    string                        // 会话展示标题
	TitleSource              SessionTitleSource            // 当前标题来源
	TitleIsPreview           bool                          // 标识初始标题为客户端首条消息截断预览，允许自动标题安全替换
	WorkspaceRoot            string                        // 规范化后的工作区根目录绝对路径
	EffectiveCWD             string                        // 实际执行命令时的工作目录（可为工作树目录）
	WorktreePath             string                        // 关联的 Git worktree 路径（未绑定时为空）
	WorktreeBranch           string                        // 关联的 Git worktree 分支名（未绑定时为空）
	HarnessKind              corev1.HarnessKind            // 该会话绑定的执行引擎类型
	ProviderID               string                        // 该会话绑定的全局唯一逻辑助手标识（design/0046）
	AccountID                string                        // 该会话绑定的账号 ID（design/0068，空读层归为 "default"）
	AccountLabel             string                        // 会话展示用账号别名（由读层或运行时填充）
	HarnessCapabilities      *corev1.HarnessCapabilities   // 执行引擎声明的能力集合快照
	ConfigOptions            []*corev1.SessionConfigOption // 会话运行时动态配置项快照（如 model、thought_level、mode）
	ExternalSessionID        string                        // 外部执行引擎维护的会话 ID（用于恢复续接）
	Instruction              InstructionSnapshot           // 创建会话时冻结的全局指令快照
	ModelProvider            string                        // 会话默认或当前使用的模型提供商 ID
	ModelID                  string                        // 会话默认或当前使用的模型 ID
	LatestSeq                uint64                        // 当前会话已持久化的最新事件序号（从 1 单调递增）
	ActiveTurnID             string                        // 正在执行的回合 ID（空闲时为空）
	TurnStatus               corev1.TurnStatus             // 当前回合状态枚举
	UndoCount                uint32                        // 可回退检查点次数
	RedoCount                uint32                        // 当前可重做回退步数（与 RedoStackJSON 同事务原子同步）
	RedoStackJSON            string                        // 持久化重做栈 JSON（[]RollbackRedoEntry），支持跨重启零损 /redo 及冷态删除零泄漏
	Usage                    UsageTotals                   // 会话累计 Token 与费用消耗
	Tags                     []*corev1.SessionTagBinding   // 当前会话绑定的语义标签列表（含来源元数据）
	LastReadSeq              uint64                        // 持久化已读事件位点
	PendingContextDeltaCount uint32                        // 待随下一轮发言注入的未消费上下文变更数
	Pinned                   bool                          // 是否置顶显示
	UserRenamed              bool                          // 标识用户是否已手工重命名会话标题；为 true 时禁止自动标题与代理建议标题覆写
	CompactedThroughSeq      uint64                        // 最近一次 Bamboo 上下文压缩覆盖到的事件序号
	CompactionSummary        string                        // 最近一次 Bamboo 上下文压缩生成的摘要正文（休眠冷恢复续聊使用）
	AutoTagState             int                           // 自动打标状态：0=未执行、1=已自动推荐、2=用户移除后不再自动回打
	ActiveSegmentID          uint64                        // 当前活跃运行段编号（未切段存量会话为 0 或 1，design/0050）
	SegmentCount             uint32                        // 当前会话累计运行段数量（未切段为 0 或 1，>1 表示发生过跨渠道接续）
	PendingContinuationID    string                        // 当前未收敛接续操作 ID（空闲为空）
	ContinuationState        corev1.ContinuationPhase      // 当前未收敛接续阶段（空闲为 UNSPECIFIED）
	EditDiffAdditions        uint32                        // 本会话全部活跃追踪文件的未提交净新增行数（design/0098）
	EditDiffDeletions        uint32                        // 本会话全部活跃追踪文件的未提交净删除行数（design/0098）
	EditDiffFiles            uint32                        // 本会话当前仍有未提交差异的活跃追踪文件总数（design/0098）
	EditDiffUpdatedUnixMs    int64                         // 最近一次核销或回写差异汇总的 Unix 毫秒时间戳（归零态保留非零戳防前端复活）
	CreatedUnixMs            int64                         // 会话创建时的 Unix 毫秒时间戳
	UpdatedUnixMs            int64                         // 会话最近变更时的 Unix 毫秒时间戳
}

// ToSummary 将 SessionRecord 投影为线协议摘要 *corev1.SessionSummary。
// 若接收器 r 为 nil，则直接返回 nil；其中全局指令会经由 [InstructionSnapshot.Meta] 剥离正文；
// 当编辑差异四项统计中任意一项非零时填充 EditDiff（核销归零后仍保留非零 UpdatedUnixMs）。
func (r *SessionRecord) ToSummary() *corev1.SessionSummary {
	if r == nil {
		return nil
	}
	var editDiff *corev1.SessionEditDiffSummary
	if r.EditDiffAdditions > 0 || r.EditDiffDeletions > 0 || r.EditDiffFiles > 0 || r.EditDiffUpdatedUnixMs > 0 {
		editDiff = &corev1.SessionEditDiffSummary{
			Additions:     r.EditDiffAdditions,
			Deletions:     r.EditDiffDeletions,
			FilesChanged:  r.EditDiffFiles,
			UpdatedUnixMs: r.EditDiffUpdatedUnixMs,
		}
	}
	return &corev1.SessionSummary{
		SessionId:                r.SessionID,
		Title:                    r.Title,
		WorkspaceRoot:            r.WorkspaceRoot,
		EffectiveCwd:             r.EffectiveCWD,
		WorktreePath:             r.WorktreePath,
		WorktreeBranch:           r.WorktreeBranch,
		HarnessKind:              r.HarnessKind,
		ProviderId:               ResolveEffectiveProviderID(r.ProviderID, r.HarnessKind),
		AccountId:                NormalizeAccountID(r.AccountID),
		AccountLabel:             r.AccountLabel,
		HarnessCapabilities:      r.HarnessCapabilities,
		ExternalSessionId:        r.ExternalSessionID,
		InstructionMeta:          r.Instruction.Meta(),
		LatestSeq:                r.LatestSeq,
		ActiveTurnId:             r.ActiveTurnID,
		TurnStatus:               r.TurnStatus,
		CreatedUnixMs:            r.CreatedUnixMs,
		UpdatedUnixMs:            r.UpdatedUnixMs,
		ArchivedUnixMs:           r.ArchivedUnixMs,
		HasArchiveSnapshot:       r.HasArchiveSnapshot,
		ArchiveWorktreeState:     r.ArchiveWorktreeState,
		ModelProvider:            r.ModelProvider,
		ModelId:                  r.ModelID,
		UndoCount:                r.UndoCount,
		RedoCount:                r.RedoCount,
		ProjectId:                r.ProjectID,
		WorkspaceId:              r.WorkspaceID,
		ParentSessionId:          r.ParentSessionID,
		ForkedFromSessionId:      r.ForkedFromSessionID,
		SubsessionDepth:          r.SubSessionDepth,
		SubsessionState:          r.SubSessionState,
		SpawnPurpose:             r.SpawnPurpose,
		ControlMode:              NormalizeSessionControlMode(r.ControlMode, r.SubSessionDepth, r.ParentSessionID),
		SpawnedBySessionId:       r.SpawnedBySessionID,
		ControlUpdatedUnixMs:     r.ControlUpdatedUnixMs,
		ConfigOptions:            CloneSessionConfigOptions(r.ConfigOptions),
		Tags:                     CloneSessionTagBindings(r.Tags),
		LastReadSeq:              r.LastReadSeq,
		PendingContextDeltaCount: r.PendingContextDeltaCount,
		Pinned:                   r.Pinned,
		ActiveSegmentId:          r.ActiveSegmentID,
		SegmentCount:             r.SegmentCount,
		PendingContinuationId:    r.PendingContinuationID,
		ContinuationState:        r.ContinuationState,
		EditDiff:                 editDiff,
	}
}

// StoredEvent 表示单条已持久化且按会话内 seq 严格定序的会话事件帧。
type StoredEvent struct {
	SessionID       string                     // 所属会话 ID
	Seq             uint64                     // 会话内单调递增的事件序号
	TurnID          string                     // 所属回合 ID
	EventType       string                     // 事件类型分类标识（如 text_delta、turn_settled）
	TimestampUnixMs int64                      // 事件发生时的 Unix 毫秒时间戳
	Frame           *corev1.SessionServerFrame // 解码或待编码的 Protobuf 服务端事件帧
	PayloadBytes    []byte                     // 序列化后的 frame_proto 原始字节荷载
}

// StoredMessage 保存携带结构化内容块（文本、思考、工具调用与工具结果）的会话消息。
type StoredMessage struct {
	RequestedModel     *corev1.RequestedModel // 本轮请求模型；旧消息和非推理消息为空
	MessageID          string                 // 消息全局唯一标识符
	SessionID          string                 // 所属会话 ID
	TurnID             string                 // 所属回合 ID
	Role               corev1.MessageRole     // 消息角色（用户、助手或系统）
	Blocks             []*corev1.ContentBlock // 按顺序排列的结构化内容块切片
	Seq                uint64                 // 与该消息关联落盘的事件序号
	CreatedUnixMs      int64                  // 消息创建时的 Unix 毫秒时间戳
	SegmentID          uint64                 // 所属运行段 ID（design/0050；存量未分段为 0）
	SegmentProviderID  string                 // 该轮所属运行段的规范渠道 ID（design/0050）
	SegmentAccountID   string                 // 该轮所属运行段的规范账号 ID（design/0068）
	SegmentHarnessKind corev1.HarnessKind     // 该轮所属运行段的执行引擎枚举（design/0050）
}

// ToProto 将 StoredMessage 转换为 Protobuf 线协议结构 *corev1.StoredMessage。
// 若接收器 m 为 nil，则返回 nil。
func (m *StoredMessage) ToProto() *corev1.StoredMessage {
	if m == nil {
		return nil
	}
	return &corev1.StoredMessage{
		RequestedModel:     m.RequestedModel,
		MessageId:          m.MessageID,
		SessionId:          m.SessionID,
		TurnId:             m.TurnID,
		Role:               m.Role,
		Blocks:             m.Blocks,
		Seq:                m.Seq,
		CreatedUnixMs:      m.CreatedUnixMs,
		SegmentId:          m.SegmentID,
		SegmentProviderId:  m.SegmentProviderID,
		SegmentAccountId:   m.SegmentAccountID,
		SegmentHarnessKind: m.SegmentHarnessKind,
	}
}

// ApprovalRecord 追踪 SQLite 中持久化的一条人机协同（HITL）工具调用审批生命周期记录。
type ApprovalRecord struct {
	ApprovalID             string                      // 审批请求全局唯一标识符
	SessionID              string                      // 所属会话 ID
	OriginSessionID        string                      // 发起该审批的子会话 ID（顶层自身发起时为空）
	SyncProjectIDs         []string                    // 越界审批通过后同步开启挂载的虚拟项目 ID 列表
	ExpandsParentScope     bool                        // 标识该审批通过后是否同步扩展父会话挂载范围
	TurnID                 string                      // 发起审批的回合 ID
	ToolCallID             string                      // 对应的工具调用 ID
	ToolName               string                      // 待审批的工具名称
	InputJSON              string                      // 原始工具调用参数 JSON 字符串
	Reason                 string                      // 触发审批的原因描述
	SupportsRewrite        bool                        // 标识该工具审批是否支持在批准时改写输入参数
	InteractionKind        string                      // 非二元交互形态（""/"approval" | "confirm" | "select" | "input" | "editor"）
	InteractionOptions     []string                    // select 单选列表提供给用户的候选项列表
	InteractionPlaceholder string                      // input/editor 单行或多行输入的占位提示文本
	InteractionPrefill     string                      // input/editor 默认预填文本
	SubagentID             string                      // 发起该审批的外部子代理 ID（空表示顶层父会话）
	SubagentTitle          string                      // 外部子代理展示标题（供审批卡片显式归属）
	ElicitationID          string                      // ACP Elicitation 征询标识
	ElicitationURL         string                      // ACP URL Mode Elicitation 外部跳转链接
	OriginHarnessKind      corev1.HarnessKind          // 跨会话审批发起源会话的执行引擎类型
	OriginModelID          string                      // 跨会话审批发起源会话的模型标识
	OriginTitle            string                      // 跨会话审批发起源会话的任务标题
	DecisionContext        string                      // 跨会话审批触发前提取的自包含前置进展摘要（<= 200 字符）
	NativeExecutionID      string                      // 可选纯内存字段：关联的 mcpbridge 执行现场 ID（供 Actor O(1) 回溯真实 ToolCallID，不写 SQLite）
	Status                 string                      // 审批生命周期状态，取值为 "pending" 或 "resolved"
	Decision               corev1.ApprovalDecisionKind // 裁决结果枚举（允许、拒绝等）
	UpdatedInputJSON       string                      // 批准且改写后生效的新工具参数 JSON
	DecisionReason         string                      // 审批人填写的裁决备注原因
	ResolvedByClientID     string                      // 率先完成裁决的客户端 ID
	CreatedUnixMs          int64                       // 审批请求创建时的 Unix 毫秒时间戳
	ResolvedUnixMs         int64                       // 审批完成裁决时的 Unix 毫秒时间戳（未裁决时为 0）
}

// ToPendingProto 将 ApprovalRecord 转换为线协议待处理审批结构 *corev1.PendingApproval。
// 若接收器 a 为 nil，则返回 nil。
func (a *ApprovalRecord) ToPendingProto() *corev1.PendingApproval {
	if a == nil {
		return nil
	}
	return &corev1.PendingApproval{
		ApprovalId:         a.ApprovalID,
		SessionId:          a.SessionID,
		TurnId:             a.TurnID,
		ToolCallId:         a.ToolCallID,
		ToolName:           a.ToolName,
		InputJson:          a.InputJSON,
		Reason:             a.Reason,
		SupportsRewrite:    a.SupportsRewrite,
		CreatedUnixMs:      a.CreatedUnixMs,
		OriginSessionId:    a.OriginSessionID,
		SyncProjectIds:     append([]string(nil), a.SyncProjectIDs...),
		ExpandsParentScope: a.ExpandsParentScope,
		InteractionKind:    a.InteractionKind,
		Options:            append([]string(nil), a.InteractionOptions...),
		Placeholder:        a.InteractionPlaceholder,
		Prefill:            a.InteractionPrefill,
		SubagentId:         a.SubagentID,
		SubagentTitle:      a.SubagentTitle,
		ElicitationId:      a.ElicitationID,
		ElicitationUrl:     a.ElicitationURL,
		OriginHarnessKind:  a.OriginHarnessKind,
		OriginModelId:      a.OriginModelID,
		OriginTitle:        a.OriginTitle,
		DecisionContext:    a.DecisionContext,
	}
}

// ListSessionsFilter 封装分页检索会话列表时的多维度过滤参数。
type ListSessionsFilter struct {
	Query              string                      // 标题或标签名称子串，不区分大小写
	ArchiveFilter      corev1.SessionArchiveFilter // 未指定时排除已归档会话
	WorkspaceRoot      string                      // 可选工作区根路径过滤
	ProjectID          string                      // 可选虚拟项目 ID 过滤
	ParentSessionID    string                      // 非空时仅返回该父会话派生的子会话
	IncludeSubsessions bool                        // 为 false 且 ParentSessionID 为空时，仅返回顶层会话
	Limit              uint32                      // 分页大小（0 表示不限条数）
	Offset             uint32                      // 分页偏移量
}

// SessionArchiveStore 是可选归档能力，不要求基础 Store 或测试替身实现。
// 调用方传入父子完整快照集，代次为递增的 ArchivedUnixMs，FrozenLatestSeq 必须匹配当前水位。
type SessionArchiveStore interface {
	// ArchiveSessions 在单事务内为父子整组会话写入归档代次时间戳与归档快照（校验 FrozenLatestSeq 水位防并发写入撕裂）。
	ArchiveSessions(ctx context.Context, snapshots []*corev1.SessionArchiveSnapshot) error
	// UnarchiveSession 清除指定会话的归档时间戳，使其恢复为可写活跃态（保留最近一次归档快照供查询）。
	UnarchiveSession(ctx context.Context, id string) error
	// GetSessionArchiveSnapshot 查询指定会话最近一次持久化的归档快照；不存在时返回 [ErrNotFound]。
	GetSessionArchiveSnapshot(ctx context.Context, id string) (*corev1.SessionArchiveSnapshot, error)
	// UpdateSessionArchiveSnapshot 覆盖更新指定会话的归档快照（如工作树回收或补丁状态演进后回写）。
	UpdateSessionArchiveSnapshot(ctx context.Context, snapshot *corev1.SessionArchiveSnapshot) error
	// CompactArchivedSessions 压缩清理早于 beforeMs 的已归档会话冗余事件流（保留对话正文 messages）。
	CompactArchivedSessions(ctx context.Context, beforeMs int64) error
	// ListExpiredArchiveSnapshots 列举在 nowMs 前已超过快照保留期的归档快照，最多返回 limit 条。
	ListExpiredArchiveSnapshots(ctx context.Context, nowMs int64, limit int) ([]*corev1.SessionArchiveSnapshot, error)
	// MarkArchiveSnapshotPurged 在归档代次 generationMs 匹配时标记快照已过期清理并原子更新快照元数据，返回是否命中更新。
	MarkArchiveSnapshotPurged(ctx context.Context, sessionID string, generationMs, purgedMs int64, updated *corev1.SessionArchiveSnapshot) (bool, error)
}

// SessionStatusUpdate 指定在 [Store.AppendEventTx] 同一事务内随事件同步更新的可变会话字段。
// 所有指针字段均采用 nil 表示跳过不更新、非 nil 表示覆写（UsageDelta 为增量累加）。
type SessionStatusUpdate struct {
	ActiveTurnID         *string                        // 非 nil 时覆写当前活跃回合 ID
	TurnStatus           *corev1.TurnStatus             // 非 nil 时覆写当前回合状态
	ExternalSessionID    *string                        // 非 nil 时覆写外部执行引擎会话 ID
	UndoCount            *uint32                        // 非 nil 时覆写可撤销检查点计数
	RedoCount            *uint32                        // 非 nil 时覆写可重做步数
	RedoStackJSON        *string                        // 非 nil 时覆写持久化重做栈 JSON
	UsageDelta           *UsageTotals                   // 非 nil 时按字段增量累加至会话累计用量
	ConfigOptions        *[]*corev1.SessionConfigOption // 非 nil 时覆写会话动态配置项快照
	ModelProvider        *string                        // 非 nil 时同步覆写会话当前模型供应方 ID
	ModelID              *string                        // 非 nil 时同步覆写会话当前模型 ID
	ControlMode          *corev1.SessionControlMode     // 非 nil 时原子更新控制权状态
	ControlUpdatedUnixMs *int64                         // 非 nil 时原子更新控制权变更时间戳
	TakeoverStartSeq     *uint64                        // 非 nil 时原子更新临时接管起始事件序号
	HandoverToUser       *bool                          // 非 nil 时原子更新首轮自动交接开关
	ExpectedSegmentID    *uint64                        // 非 nil 且会话已建段时，仅当当前活跃段匹配才允许更新外部句柄与记账（design/0050）
	SegmentProviderID    *string                        // 非 nil 时显式指定本条用量归属的段渠道 ID
	SegmentHarnessKind   *corev1.HarnessKind            // 非 nil 时显式指定本条用量归属的段引擎类型
	SegmentAccountID     *string                        // 非 nil 时显式指定本条用量归属的账号 ID（design/0068）
	UpdatedUnixMs        int64                          // 可选更新时间（为 0 时使用当前时间）
}

// CommitTurnParams 封装受理一条用户新回合时执行的原子写入参数。
type CommitTurnParams struct {
	SessionID       string         // 目标会话 ID
	TurnID          string         // 新建用户回合 ID
	ClientCmdID     string         // 客户端幂等命令 ID
	ClientID        string         // 发起请求的客户端 ID
	DeliveryIDs     []string       // 与新回合同事务绑定的 pending 投递命令 ID
	Message         *StoredMessage // 可选随回合一起持久化的用户消息
	Event           *StoredEvent   // 可选自定义事件；为 nil 时默认构造 UserTurnCommittedEvent
	TimestampUnixMs int64          // 统一写入时间戳（为 0 时使用当前时间）
}

// CommitHandoffTurnParams 封装前景异步等待态（`WAITING_ASYNC`）无损热交接的单一原子写事务参数：
// 在一次 SQLite 写事务内同时完成旧回合结算、新回合落盘、运行段登记与指定上下文增量消费，
// 杜绝跨事务部分提交导致 SQLite、Actor 与底层引擎三方状态撕裂。
type CommitHandoffTurnParams struct {
	SessionID               string               // 目标会话 ID
	SettleEvent             *StoredEvent         // 旧回合 turn_settled 持久化事件
	SettleMessage           *StoredMessage       // 旧回合收尾助手消息（可选）
	SettleStatusUpdate      *SessionStatusUpdate // 旧回合结算状态与用量增量（可选）
	CommitTurn              CommitTurnParams     // 新回合落盘与运行态切换参数
	TurnSegment             *TurnSegmentRecord   // 可选新回合归属运行段快照（SegmentID > 0 时同事务落库）
	ConsumedContextDeltaIDs []string             // 仅消费本次拼装 Prompt 实际读取的上下文增量 ID 列表
}

// CommitHandoffTurnResult 返回热交接原子事务连续分配的两个单调事件序号。
type CommitHandoffTurnResult struct {
	SettleSeq uint64 // 旧回合 turn_settled 事件序号
	CommitSeq uint64 // 新回合 user_turn_committed 事件序号
}

// HandoffTurnStore 是 [Store] 的可选扩展接口，提供热交接单事务原子持久化能力。
type HandoffTurnStore interface {
	// CommitHandoffTurnTx 在单次 SQLite 写事务内原子完成旧回合结算、新回合落盘、运行段登记与指定上下文增量消费。
	CommitHandoffTurnTx(ctx context.Context, params CommitHandoffTurnParams) (CommitHandoffTurnResult, error)
}

// SessionSnapshotData 聚合在单次只读事务中从持久化存储读取的一致会话状态快照。
type SessionSnapshotData struct {
	Recap               *corev1.SessionRecap               // 独立回顾，不计入消息窗口
	Session             *SessionRecord                     // 会话元数据主体
	LatestSeq           uint64                             // 读取时刻的会话最新事件序号
	Messages            []*StoredMessage                   // 按序号升序排列的近期会话结构化消息窗口
	Deliveries          []DeliveryRecord                   // 按受理顺序排列的待发、投递中及结果未知的记录
	PendingApprovals    []*ApprovalRecord                  // 仍处于 pending 状态的待裁决审批列表
	RecentEvents        []*StoredEvent                     // 按序号升序排列的最近事件窗口切片
	HasMoreMessages     bool                               // 是否存在比当前快照窗口更早的持久化历史消息
	OldestMessageSeq    uint64                             // 当前窗口最早一条消息的事件序号（用于游标向前分页）
	ExternalSubagents   []*corev1.ExternalSubagentSnapshot // 从持久化事件流水水合的外部子代理快照列表
	AvailableCommands   []*corev1.SlashCommandInfo         // 最近一次引擎上报的可用斜杠命令列表
	ContinuationMarkers []*corev1.ContinuationMarker       // 当前消息窗口覆盖的永久切换标记（design/0050）
	ActiveContinuation  *corev1.ContinuationOperation      // 当前未收敛接续操作快照（design/0050）
	ComposerDraft       *corev1.ComposerDraft              // 会话当前未发送的持久化输入框草稿（BUG 0133）
	RightSideState      *corev1.SessionRightSideState      // 会话持久化 Right Side 协作面板状态（design/0063）
	Plans               []*corev1.SessionPlanSnapshot      // 会话活跃执行计划权威最新快照列表（design/0075，按更新时间倒序）
}

// PlanStore 是 [Store] 的可选扩展接口，用于在单写锁单事务内原子落盘 plan_updated 帧并维护 session_plans 权威快照表（design/0075）。
type PlanStore interface {
	// AppendPlanEventTx 在单事务内分配全局单调 nextSeq，以 nextSeq 覆写 plan.Revision 与事件帧，
	// 同步写入 events（plan_updated）并在 session_plans 执行 UPSERT（removed=false）或 DELETE（removed=true）。
	AppendPlanEventTx(ctx context.Context, sessionID string, event *StoredEvent, plan *corev1.SessionPlanSnapshot, removed bool) (uint64, error)

	// ListSessionPlans 返回指定会话当前全部活跃执行计划权威快照（按 updated_unix_ms DESC, revision DESC 排序）。
	ListSessionPlans(ctx context.Context, sessionID string) ([]*corev1.SessionPlanSnapshot, error)
}

// SessionMessagesPage 表示按游标向前分页加载的历史结构化消息切片。
type SessionMessagesPage struct {
	Messages            []*StoredMessage             // 按序号升序排列的本页结构化消息列表
	HasMore             bool                         // 是否仍存在更早的消息记录
	OldestSeq           uint64                       // 本页最早一条消息的事件序号（下一页传入 before_seq）
	ContinuationMarkers []*corev1.ContinuationMarker // 本页消息范围内的永久切换标记（design/0050）
}

// Store 是 VerdorDaemon 的单拥有者 SQLite 持久化契约，保证每会话事件的严格单调序号与原子事务语义。
type Store interface {
	ProjectStore
	TagAndContextDeltaStore
	RollbackStore

	// CreateSession 插入一条新的会话记录；若会话 ID 已存在则返回 [ErrAlreadyExists]。
	CreateSession(ctx context.Context, rec *SessionRecord) error

	// GetSession 按 sessionID 检索单条会话记录；不存在时返回 [ErrNotFound]。
	GetSession(ctx context.Context, sessionID string) (*SessionRecord, error)

	// ListSessions 按更新时间倒序分页列举会话（workspaceRoot 非空时仅返回对应工作区），并返回总记录数。
	ListSessions(ctx context.Context, workspaceRoot string, limit, offset uint32) ([]*SessionRecord, uint32, error)

	// ListSessionsFiltered 按多维度过滤条件分页列举会话（默认不平铺 SubSession），并返回总记录数。
	ListSessionsFiltered(ctx context.Context, filter ListSessionsFilter) ([]*SessionRecord, uint32, error)

	// UpdateSessionMeta 更新既有会话的可变元数据字段；目标不存在时返回 [ErrNotFound]。
	UpdateSessionMeta(ctx context.Context, rec *SessionRecord) error

	// UpdateSessionSubSessionState 更新指定子会话的运行态字段；目标不存在时返回 [ErrNotFound]。
	UpdateSessionSubSessionState(ctx context.Context, sessionID, state string) error

	// ListChildSessions 按创建时间倒序列举指定父会话派生的全部子会话。
	ListChildSessions(ctx context.Context, parentSessionID string) ([]*SessionRecord, error)

	// CountActiveChildSessions 统计指定父会话下处于活跃运行态（running/waiting_approval）的子会话数。
	CountActiveChildSessions(ctx context.Context, parentSessionID string) (uint32, error)

	// DeleteSession 删除指定会话并级联清理其消息、事件与审批记录；目标不存在时返回 [ErrNotFound]。
	DeleteSession(ctx context.Context, sessionID string) error

	// AppendEventTx 在单个事务内为 sessionID 原子分配下一个单调递增 seq，
	// 写入事件（及可选的结构化消息与会话状态变更），并返回新分配的 seq。
	AppendEventTx(ctx context.Context, sessionID string, event *StoredEvent, msg *StoredMessage, statusUpdate *SessionStatusUpdate) (uint64, error)

	// UpdateMessageAndAppendEventTx 在单一写事务内按 (sessionID, messageID) 原位更新已落盘消息的
	// blocks_proto 与可选 turn_id（严禁修改 messages.seq），并同步分配单调递增 seq 追加关联事件与可选会话状态更新（design/0104）。
	UpdateMessageAndAppendEventTx(ctx context.Context, sessionID, messageID string, updatedBlocks []*corev1.ContentBlock, bindTurnID *string, event *StoredEvent, statusUpdate *SessionStatusUpdate) (uint64, error)

	// CommitTurnTx 在单个事务内原子持久化新受理的用户回合（写入用户消息、UserTurnCommittedEvent 并置会话为运行中）。
	CommitTurnTx(ctx context.Context, params CommitTurnParams) (uint64, error)

	// ListEventsAfter 按 seq 升序返回 sessionID 在 afterSeq 之后的持久化事件；limit 大于 0 时限制最大返回条数。
	ListEventsAfter(ctx context.Context, sessionID string, afterSeq uint64, limit int) ([]*StoredEvent, error)

	// GetSnapshotData 在单次只读事务内读取包含会话元数据、近期消息窗口、待审批项与最近事件的一致快照。
	GetSnapshotData(ctx context.Context, sessionID string, recentEventLimit uint32) (*SessionSnapshotData, error)

	// GetSnapshotDataWindow 在单次只读事务内按显式消息窗口上限与近期事件上限读取一致快照。
	GetSnapshotDataWindow(ctx context.Context, sessionID string, recentMessageLimit, recentEventLimit uint32) (*SessionSnapshotData, error)

	// LoadSessionRuntimeSnapshots 从指定会话的事件流水中只读水合外部子代理快照与最新可用斜杠命令列表；
	// 当 hasActiveTurn 为 false 时，将残留的 running 或 requires_action 状态自动收敛为 unknown。
	LoadSessionRuntimeSnapshots(ctx context.Context, sessionID string, hasActiveTurn bool) ([]*corev1.ExternalSubagentSnapshot, []*corev1.SlashCommandInfo, error)

	// ListSessionMessages 按游标向前分页读取指定会话的历史消息（beforeSeq 为 0 时从最新开始，>0 时返回 seq < beforeSeq 的记录）。
	ListSessionMessages(ctx context.Context, sessionID string, beforeSeq uint64, limit uint32) (*SessionMessagesPage, error)

	// RecordApproval 插入一条新的待处理 HITL 工具审批记录；主键冲突时返回 [ErrAlreadyExists]。
	RecordApproval(ctx context.Context, rec *ApprovalRecord) error

	// ResolveApproval 在事务内以先决胜出语义原子将 pending 审批转为 resolved；
	// 返回最终生效记录，若已有其他客户端率先完成裁决则 alreadyResolved 为 true。
	ResolveApproval(ctx context.Context, approvalID string, decision ApprovalDecision, resolvedByClientID string, resolvedUnixMs int64) (*ApprovalRecord, bool, error)

	// ListPendingApprovals 返回指定会话中所有尚未裁决的审批记录，按创建时间升序排列。
	ListPendingApprovals(ctx context.Context, sessionID string) ([]*ApprovalRecord, error)

	// UpsertPluginGrant 按 (workspace_root, plugin_id) 插入或更新插件哈希锁定授权记录。
	UpsertPluginGrant(ctx context.Context, rec *PluginGrantRecord) error

	// GetPluginGrant 按工作区根路径与插件 ID 获取对应的插件授权记录；不存在时返回 [ErrNotFound]。
	GetPluginGrant(ctx context.Context, workspaceRoot, pluginID string) (*PluginGrantRecord, error)

	// ListPluginGrants 返回匹配 workspaceRoot 的插件授权记录（workspaceRoot 为空时返回全量记录）。
	ListPluginGrants(ctx context.Context, workspaceRoot string) ([]*PluginGrantRecord, error)

	// DeletePluginGrant 删除指定工作区与插件 ID 对应的授权记录。
	DeletePluginGrant(ctx context.Context, workspaceRoot, pluginID string) error

	// IntegrityCheck 执行存储层一致性与结构完整性校验。
	IntegrityCheck(ctx context.Context) error

	// Close 关闭底层数据库连接并释放持有资源。
	Close() error
}

// ActiveTurnSessionStore 是 [Store] 的可选轻量扩展接口，用于在守护进程启动阶段精准检索残留非空 ActiveTurnID 的会话，
// 避免全量加载全部历史会话的指令正文与元数据。
type ActiveTurnSessionStore interface {
	// ListSessionsWithActiveTurn 返回当前持久化表内 active_turn_id 非空的全部会话（含顶层与子会话、活跃与已归档）。
	ListSessionsWithActiveTurn(ctx context.Context) ([]*SessionRecord, error)
}

// MessageBlocksUpdater 是 [Store] 的可选扩展接口，用于在回合结算后收到迟到的工具入参或工具名富化帧时，
// 按 (sessionID, messageID) 原位更新已落盘消息的 blocks_proto，避免冷加载丢失 AskQuestion 载荷（BUG 0204）。
type MessageBlocksUpdater interface {
	// UpdateMessageBlocks 按 (sessionID, msg.MessageID) 原位覆盖已落盘消息的序列化内容块。
	UpdateMessageBlocks(ctx context.Context, sessionID string, msg *StoredMessage) error
}

// SessionContextWindowRecoveryStore 是 [Store] 的可选扩展接口，依托既有 events(session_id, event_type, seq)
// 索引以零 Schema 变更实现休眠快照补齐与压缩水位冷恢复（design/0095）。
type SessionContextWindowRecoveryStore interface {
	// FindLatestActiveContextWindow 按 seq 降序查找归属于当前存活主线回合的最新权威上下文窗口快照。
	// allowedTurnIDs 为空时直接返回 nil；preferredTurnID 非空时优先匹配最新存活回合（防止回退/重做后旧回合补发帧遮蔽恢复回合）；
	// minSeqExclusive > 0 时遇 seq <= minSeqExclusive 立即终止扫描，绝不穿透压缩边界读取压缩前的旧虚高水位。
	FindLatestActiveContextWindow(ctx context.Context, sessionID string, allowedTurnIDs map[string]struct{}, preferredTurnID string, minSeqExclusive uint64) (*ContextWindowSnapshot, error)
	// FindLatestCompletedCompactionEvent 查找当前活跃段内未被后续非 FILES_ONLY 回退越过的最新一条
	// status=="completed" 的 compaction_updated 事件序号与摘要。
	FindLatestCompletedCompactionEvent(ctx context.Context, sessionID string, maxActiveMsgSeq uint64, sessionCompactedThroughSeq uint64) (seq uint64, summary string, err error)
}
