package plan

import (
	"strings"
	"unicode/utf8"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出常量与枚举类型
// ==============================

// EntryStatus 表示规范化后的单条执行步骤五态枚举（design/0075）。
type EntryStatus string

// 规范五态步骤状态常量。
const (
	StatusPending    EntryStatus = "pending"     // 尚未开始执行的待办步骤。
	StatusInProgress EntryStatus = "in_progress" // 当前正在推进执行中的步骤（允许多步并行）。
	StatusCompleted  EntryStatus = "completed"   // 已顺利完成的步骤。
	StatusSkipped    EntryStatus = "skipped"     // 明确跳过或取消、不阻塞完成的步骤。
	StatusFailed     EntryStatus = "failed"      // 执行失败且需显式警示的步骤。
)

// PlanKind 区分结构化步骤清单与自由文本 Markdown 方案文档（design/0075）。
type PlanKind string

// 计划载体形态常量。
const (
	KindChecklist PlanKind = "checklist" // 结构化有序步骤进度清单。
	KindMarkdown  PlanKind = "markdown"  // 自由文本 Markdown 方案提案文档。
)

// SourceTier 定义计划更新来源的权威优先级，数值越高越权威（design/0075）。
type SourceTier int

// 四档计划权威源优先级常量。
const (
	SourceWidgetHeuristic SourceTier = 10 // Pi setWidget 等文本启发式解析来源。
	SourceToolStructured  SourceTier = 20 // update_steps / TodoWrite / TaskCreate 等工具载荷来源。
	SourceBridgeExtension SourceTier = 30 // Pi verdor_bridge.mjs 托管注入工具来源。
	SourceProtocolNative  SourceTier = 40 // ACP plan/plan_update、Codex turn/plan/updated、Bamboo 原生来源。
)

// 单会话计划与单字段容量硬上限常量（design/0075）。
const (
	DefaultPlanID       = "default" // 默认主计划槽位标识。
	MaxPlansPerSession  = 16        // 单会话最多保留的活跃计划槽位总数。
	MaxEntriesPerPlan   = 100       // 单份计划最多保留的步骤条目总数。
	MaxTitleRunes       = 512       // 单条步骤正文、活跃文案、计划标题等短字段最大 UTF-8 字符数。
	MaxDescriptionRunes = 2048      // 单条步骤详情与文件路径字段最大 UTF-8 字符数。
	MaxExplanationRunes = 1024      // 计划变更说明最大 UTF-8 字符数。
	MaxMarkdownRunes    = 65536     // Markdown 方案文档正文最大 UTF-8 字符数（64 KiB 字符护栏）。
)

// ==============================
// 导出数据结构与转换函数
// ==============================

// Entry 表示规范化后的单条执行步骤（design/0075）。
type Entry struct {
	ID          string      // 步骤唯一标识（如 Claude taskId 或位置序号）。
	Content     string      // 步骤展示正文。
	ActiveLabel string      // 可选进行中动名词文案（如 Claude activeForm）。
	Description string      // 可选步骤详细说明。
	Status      EntryStatus // 规范五态状态。
	Priority    string      // 可选优先级："" | "low" | "medium" | "high"。
	BlockedBy   []string    // 可选前置依赖步骤 ID 列表。
	Owner       string      // 可选执行归属标识（如子代理名称）。
}

// Clone 返回当前步骤条目的深拷贝，避免调用方共享可变 BlockedBy 切片。
func (e Entry) Clone() Entry {
	cp := e
	if len(e.BlockedBy) > 0 {
		cp.BlockedBy = append([]string(nil), e.BlockedBy...)
	} else {
		cp.BlockedBy = nil
	}
	return cp
}

// Snapshot 表示某个 (SubagentID, PlanID) 槽位的规范化计划快照（design/0075）。
type Snapshot struct {
	PlanID          string     // 计划槽位标识，空值默认归一为 [DefaultPlanID]。
	SubagentID      string     // 归属外部子代理 ID，主会话为空字符串。
	Kind            PlanKind   // 计划载体形态，空值默认归一为 [KindChecklist]。
	Title           string     // 可选计划标题。
	Explanation     string     // 可选计划变更说明（如 Codex explanation）。
	Entries         []Entry    // 结构化步骤清单（[KindChecklist] 形态使用）。
	MarkdownContent string     // 自由文本方案正文（[KindMarkdown] 形态使用）。
	FilePath        string     // 可选关联方案文件路径（如 ACP Markdown.Path）。
	TurnID          string     // 产生本次更新的回合 ID。
	Source          SourceTier // 本次快照的来源权威优先级。
	Removed         bool       // true 表示显式清空或移除该计划槽位（M06 语义）。
	Revision        uint64     // Tracker 本地调试修订号（落盘权威 revision 由 SessionActor 以 nextSeq 覆写）。
	UpdatedUnixMs   int64      // 计划快照更新 Unix 毫秒时间戳。
}

// Clone 返回当前计划快照的完整深拷贝。
func (s Snapshot) Clone() Snapshot {
	cp := s
	if len(s.Entries) > 0 {
		cp.Entries = make([]Entry, len(s.Entries))
		for i, entry := range s.Entries {
			cp.Entries[i] = entry.Clone()
		}
	} else if s.Entries != nil {
		cp.Entries = []Entry{}
	}
	return cp
}

// ToContract 将当前快照深拷贝转换为纯标准库契约结构 [contracts.PlanSnapshot]。
func (s Snapshot) ToContract() *contracts.PlanSnapshot {
	planID := normalizePlanID(s.PlanID)
	kind := normalizePlanKind(s.Kind)
	out := &contracts.PlanSnapshot{
		PlanID:          planID,
		SubagentID:      strings.TrimSpace(s.SubagentID),
		Kind:            string(kind),
		Title:           s.Title,
		Explanation:     s.Explanation,
		MarkdownContent: s.MarkdownContent,
		FilePath:        s.FilePath,
		TurnID:          strings.TrimSpace(s.TurnID),
		Removed:         s.Removed,
		Revision:        s.Revision,
		UpdatedUnixMs:   s.UpdatedUnixMs,
	}
	if len(s.Entries) > 0 {
		out.Entries = make([]contracts.PlanEntry, len(s.Entries))
		for i, entry := range s.Entries {
			ce := contracts.PlanEntry{
				ID:          entry.ID,
				Content:     entry.Content,
				ActiveLabel: entry.ActiveLabel,
				Description: entry.Description,
				Status:      string(NormalizeStatus(string(entry.Status))),
				Priority:    entry.Priority,
				Owner:       entry.Owner,
			}
			if len(entry.BlockedBy) > 0 {
				ce.BlockedBy = append([]string(nil), entry.BlockedBy...)
			}
			out.Entries[i] = ce
		}
	}
	return out
}

// NormalizeStatus 将各执行引擎异构的步骤状态字符串归一化为规范五态 [EntryStatus]。
// 未识别或空字符串一律安全回退为 [StatusPending]。
func NormalizeStatus(raw string) EntryStatus {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "done", "completed", "complete", "finished", "success", "succeeded":
		return StatusCompleted
	case "in_progress", "in-progress", "inprogress", "running", "active":
		return StatusInProgress
	case "skipped", "skip", "omitted", "cancelled", "canceled":
		return StatusSkipped
	case "failed", "fail", "error", "errored":
		return StatusFailed
	default:
		return StatusPending
	}
}

// FromProtoSnapshot 将持久化或线协议层 [corev1.SessionPlanSnapshot] 转换为薄封装 [Snapshot]。
// 当 pb 为 nil 时返回零值与 false，供休眠唤醒、Rollback/Redo 同步与状态重灌复用。
func FromProtoSnapshot(pb *corev1.SessionPlanSnapshot) (Snapshot, bool) {
	if pb == nil {
		return Snapshot{}, false
	}
	kind := KindChecklist
	if pb.GetKind() == corev1.PlanKind_PLAN_KIND_MARKDOWN {
		kind = KindMarkdown
	}
	pbEntries := pb.GetEntries()
	var entries []Entry
	if len(pbEntries) > 0 {
		entries = make([]Entry, 0, len(pbEntries))
		for _, item := range pbEntries {
			if item == nil {
				continue
			}
			var blockedBy []string
			if rawDeps := item.GetBlockedBy(); len(rawDeps) > 0 {
				blockedBy = append([]string(nil), rawDeps...)
			}
			entries = append(entries, Entry{
				ID:          item.GetId(),
				Content:     item.GetContent(),
				ActiveLabel: item.GetActiveLabel(),
				Description: item.GetDescription(),
				Status:      protoStatusToEntryStatus(item.GetStatus()),
				Priority:    item.GetPriority(),
				BlockedBy:   blockedBy,
				Owner:       item.GetOwner(),
			})
		}
	}
	snap := Snapshot{
		PlanID:          normalizePlanID(pb.GetPlanId()),
		SubagentID:      strings.TrimSpace(pb.GetSubagentId()),
		Kind:            kind,
		Title:           pb.GetTitle(),
		Explanation:     pb.GetExplanation(),
		Entries:         entries,
		MarkdownContent: pb.GetMarkdownContent(),
		FilePath:        pb.GetFilePath(),
		TurnID:          strings.TrimSpace(pb.GetTurnId()),
		Revision:        pb.GetRevision(),
		UpdatedUnixMs:   pb.GetUpdatedUnixMs(),
	}
	return normalizeSnapshot(snap), true
}

// ==============================
// 私有规范化与截断辅助函数
// ==============================

func protoStatusToEntryStatus(status corev1.PlanEntryStatus) EntryStatus {
	switch status {
	case corev1.PlanEntryStatus_PLAN_ENTRY_STATUS_IN_PROGRESS:
		return StatusInProgress
	case corev1.PlanEntryStatus_PLAN_ENTRY_STATUS_COMPLETED:
		return StatusCompleted
	case corev1.PlanEntryStatus_PLAN_ENTRY_STATUS_SKIPPED:
		return StatusSkipped
	case corev1.PlanEntryStatus_PLAN_ENTRY_STATUS_FAILED:
		return StatusFailed
	default:
		return StatusPending
	}
}

func normalizePlanID(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return DefaultPlanID
	}
	return truncateRunes(trimmed, MaxTitleRunes)
}

func normalizePlanKind(raw PlanKind) PlanKind {
	switch strings.ToLower(strings.TrimSpace(string(raw))) {
	case string(KindMarkdown):
		return KindMarkdown
	default:
		return KindChecklist
	}
}

func normalizePriority(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "low":
		return "low"
	case "medium", "med":
		return "medium"
	case "high":
		return "high"
	default:
		return ""
	}
}

func normalizeStringList(items []string, maxItemRunes int) []string {
	if len(items) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(items))
	out := make([]string, 0, len(items))
	for _, raw := range items {
		v := strings.TrimSpace(raw)
		if v == "" {
			continue
		}
		v = truncateRunes(v, maxItemRunes)
		if _, dup := seen[v]; dup {
			continue
		}
		seen[v] = struct{}{}
		out = append(out, v)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func normalizeEntry(e Entry) Entry {
	return Entry{
		ID:          truncateRunes(strings.TrimSpace(e.ID), MaxTitleRunes),
		Content:     truncateRunes(strings.TrimSpace(e.Content), MaxTitleRunes),
		ActiveLabel: truncateRunes(strings.TrimSpace(e.ActiveLabel), MaxTitleRunes),
		Description: truncateRunes(strings.TrimSpace(e.Description), MaxDescriptionRunes),
		Status:      NormalizeStatus(string(e.Status)),
		Priority:    normalizePriority(e.Priority),
		BlockedBy:   normalizeStringList(e.BlockedBy, MaxTitleRunes),
		Owner:       truncateRunes(strings.TrimSpace(e.Owner), MaxTitleRunes),
	}
}

func normalizeSnapshot(snap Snapshot) Snapshot {
	out := Snapshot{
		PlanID:          normalizePlanID(snap.PlanID),
		SubagentID:      truncateRunes(strings.TrimSpace(snap.SubagentID), MaxTitleRunes),
		Kind:            normalizePlanKind(snap.Kind),
		Title:           truncateRunes(strings.TrimSpace(snap.Title), MaxTitleRunes),
		Explanation:     truncateRunes(strings.TrimSpace(snap.Explanation), MaxExplanationRunes),
		MarkdownContent: truncateRunes(snap.MarkdownContent, MaxMarkdownRunes),
		FilePath:        truncateRunes(strings.TrimSpace(snap.FilePath), MaxDescriptionRunes),
		TurnID:          truncateRunes(strings.TrimSpace(snap.TurnID), MaxTitleRunes),
		Source:          snap.Source,
		Removed:         snap.Removed,
		Revision:        snap.Revision,
		UpdatedUnixMs:   snap.UpdatedUnixMs,
	}
	if len(snap.Entries) > 0 {
		limit := len(snap.Entries)
		if limit > MaxEntriesPerPlan {
			limit = MaxEntriesPerPlan
		}
		out.Entries = make([]Entry, limit)
		for i := 0; i < limit; i++ {
			out.Entries[i] = normalizeEntry(snap.Entries[i])
		}
	}
	return out
}

// truncateRunes 按 UTF-8 字符数安全截断字符串；超限时保留前 maxRunes-1 个字符并追加省略号 "…"。
func truncateRunes(s string, maxRunes int) string {
	if maxRunes <= 0 || s == "" {
		return ""
	}
	if len(s) <= maxRunes {
		return s
	}
	if utf8.RuneCountInString(s) <= maxRunes {
		return s
	}
	if maxRunes == 1 {
		return "…"
	}
	runes := []rune(s)
	return string(runes[:maxRunes-1]) + "…"
}
