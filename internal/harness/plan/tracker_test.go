package plan_test

import (
	"fmt"
	"strings"
	"sync"
	"testing"
	"unicode/utf8"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/plan"
)

func TestNormalizeStatusAndProtoRoundTrip(t *testing.T) {
	cases := []struct {
		raw  string
		want plan.EntryStatus
	}{
		{"done", plan.StatusCompleted}, {"Completed", plan.StatusCompleted}, {"finished", plan.StatusCompleted}, {"success", plan.StatusCompleted},
		{"in_progress", plan.StatusInProgress}, {"in-progress", plan.StatusInProgress}, {"inProgress", plan.StatusInProgress}, {"RUNNING", plan.StatusInProgress}, {"active", plan.StatusInProgress},
		{"skipped", plan.StatusSkipped}, {"skip", plan.StatusSkipped}, {"omitted", plan.StatusSkipped}, {"cancelled", plan.StatusSkipped}, {"canceled", plan.StatusSkipped},
		{"failed", plan.StatusFailed}, {"fail", plan.StatusFailed}, {"error", plan.StatusFailed}, {"errored", plan.StatusFailed},
		{"pending", plan.StatusPending}, {"unknown_value", plan.StatusPending}, {"   ", plan.StatusPending},
	}
	for _, tc := range cases {
		if got := plan.NormalizeStatus(tc.raw); got != tc.want {
			t.Errorf("NormalizeStatus(%q) = %q, want %q", tc.raw, got, tc.want)
		}
	}
	if _, ok := plan.FromProtoSnapshot(nil); ok {
		t.Fatalf("FromProtoSnapshot(nil) = true, want false")
	}

	pb := &corev1.SessionPlanSnapshot{
		PlanId: "sprint-1", SubagentId: "sub-alpha", Kind: corev1.PlanKind_PLAN_KIND_CHECKLIST,
		Title: "Refactor transport", Explanation: "Split into observable steps", TurnId: "turn-7", Revision: 42, UpdatedUnixMs: 1735000001234,
		Entries: []*corev1.SessionPlanEntry{
			{Id: "e1", Content: "Audit", ActiveLabel: "Auditing", Description: "Inspect frames", Status: corev1.PlanEntryStatus_PLAN_ENTRY_STATUS_COMPLETED, Priority: "high", Owner: "planner"},
			{Id: "e2", Content: "Patch", Status: corev1.PlanEntryStatus_PLAN_ENTRY_STATUS_IN_PROGRESS, BlockedBy: []string{"e1"}},
			{Id: "e3", Content: "Skip shim", Status: corev1.PlanEntryStatus_PLAN_ENTRY_STATUS_SKIPPED},
			{Id: "e4", Content: "Verify hook", Status: corev1.PlanEntryStatus_PLAN_ENTRY_STATUS_FAILED},
		},
	}
	snap, ok := plan.FromProtoSnapshot(pb)
	if !ok || snap.PlanID != "sprint-1" || snap.SubagentID != "sub-alpha" || snap.Kind != plan.KindChecklist {
		t.Fatalf("FromProtoSnapshot failed: ok=%v snap=%+v", ok, snap)
	}
	if len(snap.Entries) != 4 || snap.Entries[0].Status != plan.StatusCompleted || snap.Entries[1].Status != plan.StatusInProgress ||
		snap.Entries[2].Status != plan.StatusSkipped || snap.Entries[3].Status != plan.StatusFailed {
		t.Fatalf("unexpected entry statuses: %+v", snap.Entries)
	}
	contract := snap.ToContract()
	if contract.PlanID != "sprint-1" || contract.TurnID != "turn-7" || contract.Revision != 42 ||
		len(contract.Entries) != 4 || contract.Entries[1].BlockedBy[0] != "e1" || contract.Entries[0].ActiveLabel != "Auditing" {
		t.Fatalf("unexpected contract conversion: %+v", contract)
	}
	contract.Entries[1].BlockedBy[0] = "mutated"
	if snap.Entries[1].BlockedBy[0] != "e1" {
		t.Fatalf("ToContract shared mutable BlockedBy slice")
	}
}

func TestTrackerSourceTierPriorityAndTurnReset(t *testing.T) {
	tr := plan.NewTracker()
	tr.BeginTurn("turn-1")

	nativeSnap, changed := tr.ApplyReplace(plan.Snapshot{
		Entries: []plan.Entry{{ID: "1", Content: "Native step", Status: plan.StatusInProgress}},
		Source:  plan.SourceProtocolNative, UpdatedUnixMs: 1000,
	})
	if !changed || nativeSnap.PlanID != plan.DefaultPlanID || nativeSnap.TurnID != "turn-1" {
		t.Fatalf("native replace failed: changed=%v snap=%+v", changed, nativeSnap)
	}

	// 同回合更低优先级来源均须被静默压制。
	for _, low := range []plan.SourceTier{plan.SourceBridgeExtension, plan.SourceToolStructured, plan.SourceWidgetHeuristic} {
		if _, ok := tr.ApplyReplace(plan.Snapshot{
			Entries: []plan.Entry{{ID: "1", Content: "Shadow step", Status: plan.StatusPending}},
			Source:  low, UpdatedUnixMs: 1100,
		}); ok {
			t.Fatalf("low source %d should be suppressed by SourceProtocolNative", low)
		}
	}

	// 子代理槽位与主会话槽位高水位隔离。
	if sub, ok := tr.ApplyReplace(plan.Snapshot{
		SubagentID: "sub-1", Entries: []plan.Entry{{ID: "1", Content: "Subagent step", Status: plan.StatusPending}},
		Source: plan.SourceToolStructured, UpdatedUnixMs: 1200,
	}); !ok || sub.SubagentID != "sub-1" {
		t.Fatalf("subagent slot should be isolated: ok=%v snap=%+v", ok, sub)
	}

	// 新回合重置高水位，低优先级来源可重新生效。
	tr.BeginTurn("turn-2")
	if next, ok := tr.ApplyReplace(plan.Snapshot{
		Entries: []plan.Entry{{ID: "1", Content: "Turn 2 tool step", Status: plan.StatusCompleted}},
		Source:  plan.SourceToolStructured, UpdatedUnixMs: 2000,
	}); !ok || next.TurnID != "turn-2" || next.Entries[0].Content != "Turn 2 tool step" {
		t.Fatalf("BeginTurn did not reset high-water source: ok=%v snap=%+v", ok, next)
	}
}

func TestTrackerM06EmptyClearAndApplyRemove(t *testing.T) {
	tr := plan.NewTracker()
	tr.BeginTurn("turn-1")

	// 不存在槽位收到空数组不发射，但仍抬升回合高水位。
	if _, ok := tr.ApplyReplace(plan.Snapshot{Kind: plan.KindChecklist, Entries: []plan.Entry{}, Source: plan.SourceProtocolNative, UpdatedUnixMs: 100}); ok {
		t.Fatalf("empty replace on absent slot should not emit")
	}
	if _, ok := tr.ApplyReplace(plan.Snapshot{Entries: []plan.Entry{{ID: "1", Content: "Blocked", Status: plan.StatusPending}}, Source: plan.SourceToolStructured, UpdatedUnixMs: 110}); ok {
		t.Fatalf("lower source should stay suppressed after higher-source empty clear")
	}

	// 存在槽位收到显式空数组触发 M06 移除并输出 Removed=true。
	tr.BeginTurn("turn-2")
	if _, ok := tr.ApplyReplace(plan.Snapshot{Entries: []plan.Entry{{ID: "1", Content: "Build", Status: plan.StatusInProgress}}, Source: plan.SourceProtocolNative, UpdatedUnixMs: 200}); !ok {
		t.Fatalf("expected initial plan to be stored")
	}
	removed, ok := tr.ApplyReplace(plan.Snapshot{Kind: plan.KindChecklist, Entries: []plan.Entry{}, Source: plan.SourceProtocolNative, UpdatedUnixMs: 250})
	if !ok || !removed.Removed || removed.PlanID != plan.DefaultPlanID || removed.Kind != plan.KindChecklist {
		t.Fatalf("M06 empty array should emit Removed=true: ok=%v snap=%+v", ok, removed)
	}
	if _, exists := tr.Snapshot("", plan.DefaultPlanID); exists {
		t.Fatalf("slot should be deleted after M06 empty clear")
	}

	// ApplyRemove 受高水位保护并保留被删 Markdown 槽位 Kind。
	if _, ok := tr.ApplyReplace(plan.Snapshot{
		PlanID: "proposed:item-9", Kind: plan.KindMarkdown, MarkdownContent: "# Proposal",
		Source: plan.SourceProtocolNative, UpdatedUnixMs: 300,
	}); !ok {
		t.Fatalf("expected markdown slot to be stored")
	}
	if _, ok := tr.ApplyRemove("", "proposed:item-9", plan.SourceToolStructured, 310); ok {
		t.Fatalf("ApplyRemove from lower source should be suppressed")
	}
	rmMD, ok := tr.ApplyRemove("", "proposed:item-9", plan.SourceProtocolNative, 320)
	if !ok || !rmMD.Removed || rmMD.Kind != plan.KindMarkdown {
		t.Fatalf("ApplyRemove should delete markdown slot: ok=%v snap=%+v", ok, rmMD)
	}
	if _, ok := tr.ApplyRemove("", "proposed:item-9", plan.SourceProtocolNative, 330); ok {
		t.Fatalf("second ApplyRemove on absent slot should return false")
	}
}

func TestTrackerContentDeduplication(t *testing.T) {
	tr := plan.NewTracker()
	tr.BeginTurn("turn-1")

	base := plan.Snapshot{
		Explanation: "Initial plan",
		Entries: []plan.Entry{
			{ID: "1", Content: "Analyze", Status: plan.StatusCompleted},
			{ID: "2", Content: "Implement", ActiveLabel: "Implementing", Status: plan.StatusInProgress, BlockedBy: []string{"1"}},
		},
		Source: plan.SourceToolStructured, UpdatedUnixMs: 1000,
	}
	if first, ok := tr.ApplyReplace(base); !ok || first.Revision != 1 {
		t.Fatalf("first ApplyReplace failed: ok=%v rev=%d", ok, first.Revision)
	}

	// 内容等价但来源更高的更新跳过发射，同时仍提升高水位压制后续低源覆盖。
	dup := base.Clone()
	dup.Source, dup.UpdatedUnixMs, dup.Revision = plan.SourceProtocolNative, 1500, 999
	if _, ok := tr.ApplyReplace(dup); ok {
		t.Fatalf("content-identical snapshot should be deduplicated")
	}
	if _, ok := tr.ApplyReplace(plan.Snapshot{
		Entries: []plan.Entry{{ID: "1", Content: "Low overwrite", Status: plan.StatusFailed}},
		Source:  plan.SourceToolStructured, UpdatedUnixMs: 1600,
	}); ok {
		t.Fatalf("high-water raised during deduplicated native update should block lower source")
	}

	updated := base.Clone()
	updated.Source, updated.UpdatedUnixMs = plan.SourceProtocolNative, 1700
	updated.Entries[1].Status = plan.StatusCompleted
	if second, ok := tr.ApplyReplace(updated); !ok || second.Revision != 2 || second.Entries[1].Status != plan.StatusCompleted {
		t.Fatalf("status change should emit new revision: ok=%v snap=%+v", ok, second)
	}
}

func TestTrackerCapacityAndRuneTruncation(t *testing.T) {
	tr := plan.NewTracker()
	tr.BeginTurn("turn-cap")

	if _, ok := tr.ApplyReplace(plan.Snapshot{
		PlanID: plan.DefaultPlanID, Entries: []plan.Entry{{ID: "1", Content: "Primary default", Status: plan.StatusInProgress}},
		Source: plan.SourceProtocolNative, UpdatedUnixMs: 10,
	}); !ok {
		t.Fatalf("failed to seed default slot")
	}
	for i := 1; i < plan.MaxPlansPerSession; i++ {
		if _, ok := tr.ApplyReplace(plan.Snapshot{
			PlanID: fmt.Sprintf("extra-%02d", i), Entries: []plan.Entry{{ID: "1", Content: fmt.Sprintf("Extra %d", i), Status: plan.StatusPending}},
			Source: plan.SourceProtocolNative, UpdatedUnixMs: int64(100 + i),
		}); !ok {
			t.Fatalf("failed to add slot extra-%02d", i)
		}
	}
	if _, ok := tr.ApplyReplace(plan.Snapshot{
		PlanID: "extra-overflow", Entries: []plan.Entry{{ID: "1", Content: "Overflow", Status: plan.StatusPending}},
		Source: plan.SourceProtocolNative, UpdatedUnixMs: 500,
	}); !ok {
		t.Fatalf("expected overflow slot to be inserted after eviction")
	}
	if got := len(tr.Snapshots()); got != plan.MaxPlansPerSession {
		t.Fatalf("slot count = %d, want %d", got, plan.MaxPlansPerSession)
	}
	if _, ok := tr.Snapshot("", plan.DefaultPlanID); !ok {
		t.Fatalf("default slot must be protected during eviction")
	}
	if _, ok := tr.Snapshot("", "extra-01"); ok {
		t.Fatalf("oldest non-default slot extra-01 should be evicted")
	}

	manyEntries := make([]plan.Entry, plan.MaxEntriesPerPlan+15)
	longCN, longDesc := strings.Repeat("幽篁步骤", 200), strings.Repeat("详情说明", 700)
	for i := range manyEntries {
		manyEntries[i] = plan.Entry{ID: fmt.Sprintf("%d", i+1), Content: longCN, Description: longDesc, Status: plan.StatusPending}
	}
	clipped, ok := tr.ApplyReplace(plan.Snapshot{
		PlanID: plan.DefaultPlanID, Title: longCN, Explanation: strings.Repeat("变更原因", 400),
		Entries: manyEntries, Source: plan.SourceProtocolNative, UpdatedUnixMs: 600,
	})
	if !ok || len(clipped.Entries) != plan.MaxEntriesPerPlan {
		t.Fatalf("entries clipping failed: ok=%v len=%d", ok, len(clipped.Entries))
	}
	if utf8.RuneCountInString(clipped.Title) != plan.MaxTitleRunes || !strings.HasSuffix(clipped.Title, "…") || !utf8.ValidString(clipped.Title) {
		t.Fatalf("Title truncation invalid: runes=%d", utf8.RuneCountInString(clipped.Title))
	}
	if utf8.RuneCountInString(clipped.Explanation) != plan.MaxExplanationRunes || !strings.HasSuffix(clipped.Explanation, "…") {
		t.Fatalf("Explanation truncation invalid: runes=%d", utf8.RuneCountInString(clipped.Explanation))
	}
	if utf8.RuneCountInString(clipped.Entries[0].Description) != plan.MaxDescriptionRunes || !strings.HasSuffix(clipped.Entries[0].Description, "…") {
		t.Fatalf("Description truncation invalid: runes=%d", utf8.RuneCountInString(clipped.Entries[0].Description))
	}
}

func TestTrackerSyncFromProtoAndReset(t *testing.T) {
	tr := plan.NewTracker()
	tr.BeginTurn("turn-old")
	tr.ApplyReplace(plan.Snapshot{
		Entries: []plan.Entry{{ID: "1", Content: "Stale", Status: plan.StatusInProgress}},
		Source:  plan.SourceProtocolNative, UpdatedUnixMs: 100,
	})

	tr.SyncFromProto([]*corev1.SessionPlanSnapshot{{
		PlanId: plan.DefaultPlanID, Kind: corev1.PlanKind_PLAN_KIND_CHECKLIST, TurnId: "turn-restored", Revision: 15, UpdatedUnixMs: 900,
		Entries: []*corev1.SessionPlanEntry{{Id: "1", Content: "Restored", Status: corev1.PlanEntryStatus_PLAN_ENTRY_STATUS_PENDING}},
	}})

	// SyncFromProto 不提升高水位，重灌后最低优先级源仍可更新且本地 revision 单调递增。
	next, ok := tr.ApplyReplace(plan.Snapshot{
		Entries: []plan.Entry{{ID: "1", Content: "Restored", Status: plan.StatusCompleted}},
		Source:  plan.SourceWidgetHeuristic, UpdatedUnixMs: 950,
	})
	if !ok || next.Revision <= 15 || next.Entries[0].Status != plan.StatusCompleted {
		t.Fatalf("post-sync update failed: ok=%v snap=%+v", ok, next)
	}
	tr.Reset()
	if len(tr.Snapshots()) != 0 {
		t.Fatalf("Reset should clear all snapshots")
	}
}

func TestTrackerConcurrentAccess(t *testing.T) {
	tr := plan.NewTracker()
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 60; i++ {
				if i%15 == 0 {
					tr.BeginTurn(fmt.Sprintf("turn-%d-%d", id, i))
				}
				tr.ApplyReplace(plan.Snapshot{
					PlanID:  fmt.Sprintf("plan-%d", id%4),
					Entries: []plan.Entry{{ID: "1", Content: fmt.Sprintf("Work %d-%d", id, i), Status: plan.StatusInProgress}},
					Source:  plan.SourceTier((i%4 + 1) * 10), UpdatedUnixMs: int64(i + 1),
				})
				_ = tr.Snapshots()
				if i%10 == 0 {
					tr.ApplyRemove("", fmt.Sprintf("plan-%d", id%4), plan.SourceProtocolNative, int64(i+2))
				}
			}
		}(w)
	}
	wg.Wait()
	tr.Reset()
	if got := len(tr.Snapshots()); got != 0 {
		t.Fatalf("expected empty tracker after Reset, got %d", got)
	}
}
