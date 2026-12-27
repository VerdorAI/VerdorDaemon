package plan

import (
	"strconv"
	"strings"
)

// ==============================
// 导出 Codex 协议结构与归一化函数
// ==============================

// CodexPlanStep 描述 Codex `turn/plan/updated` 通知中的单条步骤载荷（design/0075）。
type CodexPlanStep struct {
	Step   string `json:"step"`
	Status string `json:"status"`
}

// CodexTurnPlanParams 描述 Codex `turn/plan/updated` 通知的完整参数结构（design/0075）。
type CodexTurnPlanParams struct {
	ThreadID    string          `json:"threadId"`
	TurnID      string          `json:"turnId"`
	Explanation string          `json:"explanation"`
	Plan        []CodexPlanStep `json:"plan"`
}

// NormalizeCodexPlan 将 Codex `turn/plan/updated` 通知转换为规范化 [Snapshot]。
//
// 状态枚举自动经 [NormalizeStatus] 归一（如 camelCase `inProgress` 映射为 [StatusInProgress]）；
// 当有效步骤为空数组时返回 `Removed=true` 的清空快照（遵循 M06 语义）。
func NormalizeCodexPlan(subagentID, turnID string, explanation string, steps []CodexPlanStep, nowMs int64) Snapshot {
	entries := make([]Entry, 0, len(steps))
	for _, step := range steps {
		content := strings.TrimSpace(step.Step)
		if content == "" {
			continue
		}
		entries = append(entries, Entry{
			ID:      strconv.Itoa(len(entries) + 1),
			Content: content,
			Status:  NormalizeStatus(step.Status),
		})
	}
	snap := Snapshot{
		PlanID:        DefaultPlanID,
		SubagentID:    strings.TrimSpace(subagentID),
		Kind:          KindChecklist,
		Explanation:   strings.TrimSpace(explanation),
		Entries:       entries,
		TurnID:        strings.TrimSpace(turnID),
		Source:        SourceProtocolNative,
		Removed:       len(entries) == 0,
		UpdatedUnixMs: nowMs,
	}
	return normalizeSnapshot(snap)
}

// NormalizeCodexMarkdownPlan 将 Codex 实验性 `item/plan/delta` 或 `PlanThreadItem` 提案正文
// 归一化为独立分槽的 [KindMarkdown] 快照（固定 `PlanID = "proposed:" + itemID`），
// 与常规 `default` 步骤清单严格隔离（design/0075）。
func NormalizeCodexMarkdownPlan(subagentID, turnID, itemID, title, markdown string, nowMs int64) Snapshot {
	snap := Snapshot{
		PlanID:          "proposed:" + strings.TrimSpace(itemID),
		SubagentID:      strings.TrimSpace(subagentID),
		Kind:            KindMarkdown,
		Title:           strings.TrimSpace(title),
		MarkdownContent: markdown,
		TurnID:          strings.TrimSpace(turnID),
		Source:          SourceProtocolNative,
		UpdatedUnixMs:   nowMs,
	}
	return normalizeSnapshot(snap)
}
