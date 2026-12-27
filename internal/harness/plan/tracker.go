package plan

import (
	"slices"
	"sort"
	"strings"
	"sync"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// ==============================
// 导出状态机类型与方法
// ==============================

// Tracker 维护单个执行引擎会话的多槽位计划归约状态机（design/0075）。
//
// 所有导出方法均并发安全且不启动任何后台 goroutine，支持权威源优先级压制、
// M06 显式空数组清空、内容等价防抖、容量硬上限淘汰及持久化快照重灌。
type Tracker struct {
	mu                  sync.Mutex
	currentTurnID       string
	slots               map[slotKey]Snapshot
	turnHighWaterSource map[slotKey]SourceTier
	nextRevision        uint64
}

// NewTracker 创建一个空的并发安全 [Tracker] 实例。
func NewTracker() *Tracker {
	return &Tracker{
		slots:               make(map[slotKey]Snapshot),
		turnHighWaterSource: make(map[slotKey]SourceTier),
	}
}

// BeginTurn 登记新一轮对话的回合标识，并重置全部槽位的回合权威源高水位。
// 既有活跃计划槽位本身会被保留，以便跨轮自然衔接或被新计划替换。
func (t *Tracker) BeginTurn(turnID string) {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.currentTurnID = strings.TrimSpace(turnID)
	clear(t.turnHighWaterSource)
}

// ApplyReplace 将全量计划快照归约写入对应 `(SubagentID, PlanID)` 槽位。
//
// 归约规则按顺序执行：
//
//   - 默认补齐 PlanID（[DefaultPlanID]）、Kind（[KindChecklist]）及空 TurnID；
//   - 检查回合权威源高水位：若本回合该槽位已见过严格更高 [SourceTier]，静默返回 false；
//   - 执行 [MaxEntriesPerPlan] 与单字段 UTF-8 截断护栏；
//   - 若为 [KindChecklist] 且步骤数组为空或显式设置 Removed=true，按 M06 语义删除既有槽位
//     并返回 Removed=true 快照（槽位本就不存在时跳过发射返回 false）；
//   - 若与既有槽位内容完全等价（忽略 UpdatedUnixMs、Revision、Source 与 TurnID），
//     防抖跳过并返回 false；
//   - 新槽位超过 [MaxPlansPerSession] 时按最旧 UpdatedUnixMs 优先淘汰非默认槽位。
func (t *Tracker) ApplyReplace(snap Snapshot) (Snapshot, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()

	norm := normalizeSnapshot(snap)
	if norm.TurnID == "" && t.currentTurnID != "" {
		norm.TurnID = t.currentTurnID
	}

	key := slotKey{
		subagentID: norm.SubagentID,
		planID:     norm.PlanID,
	}
	if !t.acceptSourceLocked(key, norm.Source) {
		return Snapshot{}, false
	}

	if norm.Removed || (norm.Kind == KindChecklist && len(norm.Entries) == 0) {
		return t.removeSlotLocked(key, norm.TurnID, norm.Source, norm.UpdatedUnixMs)
	}

	if prev, exists := t.slots[key]; exists {
		if snapshotsContentEqual(prev, norm) {
			return Snapshot{}, false
		}
	} else if len(t.slots) >= MaxPlansPerSession {
		t.evictOldestSlotLocked()
	}

	t.nextRevision++
	norm.Revision = t.nextRevision
	norm.Removed = false
	t.slots[key] = norm.Clone()
	return norm.Clone(), true
}

// ApplyRemove 显式移除指定 `(subagentID, planID)` 计划槽位。
// 该操作受回合 [SourceTier] 高水位保护；仅当目标槽位原本存在时返回 Removed=true 快照与 true。
func (t *Tracker) ApplyRemove(subagentID, planID string, source SourceTier, nowMs int64) (Snapshot, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()

	key := slotKey{
		subagentID: truncateRunes(strings.TrimSpace(subagentID), MaxTitleRunes),
		planID:     normalizePlanID(planID),
	}
	if !t.acceptSourceLocked(key, source) {
		return Snapshot{}, false
	}
	return t.removeSlotLocked(key, t.currentTurnID, source, nowMs)
}

// SyncFromProto 清空内部槽位与回合高水位，并用持久化权威计划快照列表重灌状态机。
// 重灌过程不会提升 turnHighWaterSource，供原位 Rollback/Redo 或休眠恢复后无缝承接后续更新。
func (t *Tracker) SyncFromProto(plans []*corev1.SessionPlanSnapshot) {
	t.mu.Lock()
	defer t.mu.Unlock()

	clear(t.slots)
	clear(t.turnHighWaterSource)

	for _, pb := range plans {
		snap, ok := FromProtoSnapshot(pb)
		if !ok {
			continue
		}
		if snap.Kind == KindChecklist && len(snap.Entries) == 0 {
			continue
		}
		key := slotKey{
			subagentID: snap.SubagentID,
			planID:     snap.PlanID,
		}
		if _, exists := t.slots[key]; !exists && len(t.slots) >= MaxPlansPerSession {
			t.evictOldestSlotLocked()
		}
		if snap.Revision > t.nextRevision {
			t.nextRevision = snap.Revision
		}
		snap.Removed = false
		t.slots[key] = snap.Clone()
	}
}

// Reset 清空全部活跃计划槽位、回合高水位与当前回合标识。
func (t *Tracker) Reset() {
	t.mu.Lock()
	defer t.mu.Unlock()

	clear(t.slots)
	clear(t.turnHighWaterSource)
	t.currentTurnID = ""
}

// Snapshot 查询指定 `(subagentID, planID)` 槽位的当前计划深拷贝；不存在时返回 false。
func (t *Tracker) Snapshot(subagentID, planID string) (Snapshot, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()

	key := slotKey{
		subagentID: truncateRunes(strings.TrimSpace(subagentID), MaxTitleRunes),
		planID:     normalizePlanID(planID),
	}
	snap, ok := t.slots[key]
	if !ok {
		return Snapshot{}, false
	}
	return snap.Clone(), true
}

// Snapshots 返回当前全部活跃计划槽位的确定性排序深拷贝列表。
func (t *Tracker) Snapshots() []Snapshot {
	t.mu.Lock()
	defer t.mu.Unlock()

	if len(t.slots) == 0 {
		return nil
	}
	keys := make([]slotKey, 0, len(t.slots))
	for k := range t.slots {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].subagentID != keys[j].subagentID {
			return keys[i].subagentID < keys[j].subagentID
		}
		return keys[i].planID < keys[j].planID
	})
	out := make([]Snapshot, len(keys))
	for i, k := range keys {
		out[i] = t.slots[k].Clone()
	}
	return out
}

// ==============================
// 私有槽位键与归约辅助实现
// ==============================

type slotKey struct {
	subagentID string
	planID     string
}

func (t *Tracker) acceptSourceLocked(key slotKey, source SourceTier) bool {
	if hw, exists := t.turnHighWaterSource[key]; exists {
		if source < hw {
			return false
		}
		if source > hw {
			t.turnHighWaterSource[key] = source
		}
		return true
	}
	t.turnHighWaterSource[key] = source
	return true
}

func (t *Tracker) removeSlotLocked(key slotKey, turnID string, source SourceTier, nowMs int64) (Snapshot, bool) {
	prev, exists := t.slots[key]
	if !exists {
		return Snapshot{}, false
	}
	delete(t.slots, key)
	t.nextRevision++
	return Snapshot{
		PlanID:        key.planID,
		SubagentID:    key.subagentID,
		Kind:          prev.Kind,
		TurnID:        turnID,
		Source:        source,
		Removed:       true,
		Revision:      t.nextRevision,
		UpdatedUnixMs: nowMs,
	}, true
}

// evictOldestSlotLocked 按最旧 UpdatedUnixMs 淘汰一个槽位。
// 优先淘汰 planID != DefaultPlanID 的槽位；若全部槽位均为 default，则保护主会话默认槽位。
func (t *Tracker) evictOldestSlotLocked() {
	if len(t.slots) == 0 {
		return
	}
	victim, found := t.pickOldestLocked(func(k slotKey) bool {
		return k.planID != DefaultPlanID
	})
	if !found {
		victim, found = t.pickOldestLocked(func(k slotKey) bool {
			return !(k.subagentID == "" && k.planID == DefaultPlanID)
		})
	}
	if !found {
		victim, found = t.pickOldestLocked(func(slotKey) bool { return true })
	}
	if found {
		delete(t.slots, victim)
	}
}

func (t *Tracker) pickOldestLocked(eligible func(slotKey) bool) (slotKey, bool) {
	var (
		victimKey  slotKey
		victimSnap Snapshot
		found      bool
	)
	for k, snap := range t.slots {
		if !eligible(k) {
			continue
		}
		if !found || isOlderSlot(k, snap, victimKey, victimSnap) {
			victimKey = k
			victimSnap = snap
			found = true
		}
	}
	return victimKey, found
}

func isOlderSlot(ak slotKey, a Snapshot, bk slotKey, b Snapshot) bool {
	if a.UpdatedUnixMs != b.UpdatedUnixMs {
		return a.UpdatedUnixMs < b.UpdatedUnixMs
	}
	if a.Revision != b.Revision {
		return a.Revision < b.Revision
	}
	if ak.subagentID != bk.subagentID {
		return ak.subagentID < bk.subagentID
	}
	return ak.planID < bk.planID
}

func snapshotsContentEqual(a, b Snapshot) bool {
	if a.PlanID != b.PlanID ||
		a.SubagentID != b.SubagentID ||
		a.Kind != b.Kind ||
		a.Title != b.Title ||
		a.Explanation != b.Explanation ||
		a.MarkdownContent != b.MarkdownContent ||
		a.FilePath != b.FilePath {
		return false
	}
	return entriesEqual(a.Entries, b.Entries)
}

func entriesEqual(a, b []Entry) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].ID != b[i].ID ||
			a[i].Content != b[i].Content ||
			a[i].ActiveLabel != b[i].ActiveLabel ||
			a[i].Description != b[i].Description ||
			a[i].Status != b[i].Status ||
			a[i].Priority != b[i].Priority ||
			a[i].Owner != b[i].Owner ||
			!slices.Equal(a[i].BlockedBy, b[i].BlockedBy) {
			return false
		}
	}
	return true
}
