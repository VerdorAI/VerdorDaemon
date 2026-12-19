package automation

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
)

func TestWakeupCoalescingNonBlocking(t *testing.T) {
	// nil 接收者安全无 panic。
	var nilWakeup *Wakeup
	nilWakeup.Trigger()
	if nilWakeup.C() != nil {
		t.Fatalf("expected nil channel from nil Wakeup")
	}

	w := NewWakeup()
	for i := 0; i < 100; i++ {
		w.Trigger()
	}

	select {
	case <-w.C():
	default:
		t.Fatalf("expected 1 coalesced wakeup signal")
	}

	select {
	case <-w.C():
		t.Fatalf("expected channel drained after single read")
	default:
	}

	// 消费后可再次触发。
	w.Trigger()
	select {
	case <-w.C():
	default:
		t.Fatalf("expected second wakeup signal after drain")
	}
}

func TestRuleValidationAndRejection(t *testing.T) {
	now := time.Date(2026, 12, 20, 9, 0, 0, 0, time.UTC)

	validCases := []struct {
		name string
		rule contracts.AutomationTimeRule
	}{
		{
			name: "future_at",
			rule: contracts.AutomationTimeRule{Kind: contracts.AutomationTimeRuleAt, AtUnixMs: now.Add(time.Minute).UnixMilli(), Timezone: "UTC"},
		},
		{
			name: "every_exact_poll_interval",
			rule: contracts.AutomationTimeRule{Kind: contracts.AutomationTimeRuleEvery, EverySeconds: 5, Timezone: "Asia/Shanghai"},
		},
		{
			name: "cron_weekday_morning",
			rule: contracts.AutomationTimeRule{Kind: contracts.AutomationTimeRuleCron, CronExpr: "0 9 * * 1-5", Timezone: "Asia/Shanghai"},
		},
		{
			name: "cron_named_months_and_sunday_7",
			rule: contracts.AutomationTimeRule{Kind: contracts.AutomationTimeRuleCron, CronExpr: "*/15 8-18 1,15 JAN,JUL 7", Timezone: "America/New_York"},
		},
	}
	for _, tc := range validCases {
		t.Run("valid_"+tc.name, func(t *testing.T) {
			if err := ValidateTimeRule(tc.rule, now, contracts.DefaultAutomationPollInterval); err != nil {
				t.Fatalf("expected valid rule %+v, got error: %v", tc.rule, err)
			}
		})
	}

	invalidCases := []struct {
		name string
		rule contracts.AutomationTimeRule
	}{
		{
			name: "at_in_past",
			rule: contracts.AutomationTimeRule{Kind: contracts.AutomationTimeRuleAt, AtUnixMs: now.Add(-time.Second).UnixMilli()},
		},
		{
			name: "every_shorter_than_poll_interval",
			rule: contracts.AutomationTimeRule{Kind: contracts.AutomationTimeRuleEvery, EverySeconds: 4},
		},
		{
			name: "cron_six_fields",
			rule: contracts.AutomationTimeRule{Kind: contracts.AutomationTimeRuleCron, CronExpr: "0 0 9 * * *"},
		},
		{
			name: "cron_inline_tz",
			rule: contracts.AutomationTimeRule{Kind: contracts.AutomationTimeRuleCron, CronExpr: "CRON_TZ=UTC 0 9 * * *"},
		},
		{
			name: "cron_descriptor_every",
			rule: contracts.AutomationTimeRule{Kind: contracts.AutomationTimeRuleCron, CronExpr: "@every 5m"},
		},
		{
			name: "cron_descriptor_daily",
			rule: contracts.AutomationTimeRule{Kind: contracts.AutomationTimeRuleCron, CronExpr: "@daily"},
		},
		{
			name: "cron_invalid_timezone",
			rule: contracts.AutomationTimeRule{Kind: contracts.AutomationTimeRuleCron, CronExpr: "0 9 * * *", Timezone: "Mars/Olympus"},
		},
		{
			name: "cron_local_timezone_rejected",
			rule: contracts.AutomationTimeRule{Kind: contracts.AutomationTimeRuleCron, CronExpr: "0 9 * * *", Timezone: "Local"},
		},
		{
			name: "cron_out_of_range",
			rule: contracts.AutomationTimeRule{Kind: contracts.AutomationTimeRuleCron, CronExpr: "60 9 * * *"},
		},
		{
			name: "cron_impossible_feb_31",
			rule: contracts.AutomationTimeRule{Kind: contracts.AutomationTimeRuleCron, CronExpr: "0 9 31 2 *"},
		},
	}
	for _, tc := range invalidCases {
		t.Run("invalid_"+tc.name, func(t *testing.T) {
			err := ValidateTimeRule(tc.rule, now, contracts.DefaultAutomationPollInterval)
			if err == nil {
				t.Fatalf("expected invalid rule %+v to fail validation", tc.rule)
			}
			if !errors.Is(err, contracts.ErrInvalidArgument) {
				t.Fatalf("expected ErrInvalidArgument, got: %v", err)
			}
		})
	}
}

func TestRuleDSTPreviewAndAnchorAlignment(t *testing.T) {
	// 1. America/New_York 春季夏令时跳变（2026-03-08 02:00 跳至 03:00）：02:30 不存在，必须跳过 3 月 8 日。
	springBefore := time.Date(2026, 3, 8, 5, 0, 0, 0, time.UTC) // 2026-03-08 00:00 EST
	springPreview := PreviewSchedule(contracts.AutomationTimeRule{
		Kind:     contracts.AutomationTimeRuleCron,
		CronExpr: "30 2 * * *",
		Timezone: "America/New_York",
	}, springBefore, 3)
	if !springPreview.Valid || len(springPreview.UpcomingUnixMs) != 3 {
		t.Fatalf("spring DST preview failed: %+v", springPreview)
	}
	nyLoc, _ := time.LoadLocation("America/New_York")
	firstSpring := time.UnixMilli(springPreview.UpcomingUnixMs[0]).In(nyLoc)
	if firstSpring.Month() != time.March || firstSpring.Day() != 9 || firstSpring.Hour() != 2 || firstSpring.Minute() != 30 {
		t.Fatalf("expected spring-forward to skip Mar 8 and fire on Mar 9 02:30 EDT, got %s", firstSpring.Format(time.RFC3339))
	}
	if springPreview.TimezoneOffsets[0] != "-04:00" {
		t.Fatalf("expected -04:00 offset after spring-forward, got %q", springPreview.TimezoneOffsets[0])
	}

	// 2. America/New_York 秋季夏令时回拨（2026-11-01 01:59 EDT -> 01:00 EST）：
	// 01:30 出现两个不同 UTC 瞬间（05:30 UTC -04:00 与 06:30 UTC -05:00），预览必须均展示并标明不同偏移。
	fallBefore := time.Date(2026, 11, 1, 4, 0, 0, 0, time.UTC) // 2026-11-01 00:00 EDT
	fallPreview := PreviewSchedule(contracts.AutomationTimeRule{
		Kind:     contracts.AutomationTimeRuleCron,
		CronExpr: "30 1 * * *",
		Timezone: "America/New_York",
	}, fallBefore, 3)
	if !fallPreview.Valid || len(fallPreview.UpcomingUnixMs) != 3 {
		t.Fatalf("fall DST preview failed: %+v", fallPreview)
	}
	wantFall0 := time.Date(2026, 11, 1, 5, 30, 0, 0, time.UTC).UnixMilli()
	wantFall1 := time.Date(2026, 11, 1, 6, 30, 0, 0, time.UTC).UnixMilli()
	wantFall2 := time.Date(2026, 11, 2, 6, 30, 0, 0, time.UTC).UnixMilli()
	if fallPreview.UpcomingUnixMs[0] != wantFall0 || fallPreview.UpcomingUnixMs[1] != wantFall1 || fallPreview.UpcomingUnixMs[2] != wantFall2 {
		t.Fatalf("fall-back UTC instants mismatch:\n got=%v\nwant=[%d %d %d]",
			fallPreview.UpcomingUnixMs, wantFall0, wantFall1, wantFall2)
	}
	if fallPreview.TimezoneOffsets[0] != "-04:00" || fallPreview.TimezoneOffsets[1] != "-05:00" || fallPreview.TimezoneOffsets[2] != "-05:00" {
		t.Fatalf("expected offsets [-04:00 -05:00 -05:00], got %v", fallPreview.TimezoneOffsets)
	}

	// 3. every 锚点推进：09:00:03 起每小时一次，在 09:00:05 核对后下一点严格保持 10:00:03。
	anchor := time.Date(2026, 12, 20, 9, 0, 3, 0, time.UTC)
	sched := contracts.AutomationSchedule{
		ScheduleID:    "s_anchor",
		AnchorUnixMs:  anchor.UnixMilli(),
		TriggerConfig: contracts.AutomationTriggerConfig{Time: &contracts.AutomationTimeRule{Kind: contracts.AutomationTimeRuleEvery, EverySeconds: 3600, Timezone: "UTC"}},
	}
	nextMs, err := NextAfter(sched, anchor.Add(2*time.Second))
	if err != nil {
		t.Fatalf("NextAfter every failed: %v", err)
	}
	if nextMs != anchor.Add(time.Hour).UnixMilli() {
		t.Fatalf("expected 10:00:03 (%d), got %d", anchor.Add(time.Hour).UnixMilli(), nextMs)
	}
}

type stubReconciler struct {
	called int
}

func (r *stubReconciler) ReconcileInFlightRuns(_ context.Context) error {
	r.called++
	return nil
}

func TestDurableSourceClaimDueConfigToggleAndReconcile(t *testing.T) {
	ctx := context.Background()
	store, err := storage.Open(filepath.Join(t.TempDir(), "source.sqlite3"))
	if err != nil {
		t.Fatalf("open storage: %v", err)
	}
	defer func() { _ = store.Close() }()

	enabled := false
	maxConc := 1
	rec := &stubReconciler{}
	var observedRuns []contracts.AutomationRun

	src, err := NewDurableSource(store,
		WithConfigReader(func() *contracts.AutomationConfig {
			return &contracts.AutomationConfig{
				Enabled:           &enabled,
				MaxConcurrentRuns: &maxConc,
			}
		}),
		WithReconciler(rec),
		WithRunsObserver(func(runs []contracts.AutomationRun) {
			observedRuns = append(observedRuns, runs...)
		}),
	)
	if err != nil {
		t.Fatalf("NewDurableSource failed: %v", err)
	}

	if err := src.Reconcile(ctx); err != nil || rec.called != 1 {
		t.Fatalf("Reconcile hook failed: called=%d err=%v", rec.called, err)
	}

	dueAt := time.Date(2026, 12, 20, 9, 0, 3, 0, time.UTC)
	for _, id := range []string{"src_s1", "src_s2"} {
		if _, err := store.CreateAutomationSchedule(ctx, contracts.AutomationSchedule{
			ScheduleID:    id,
			Enabled:       true,
			Title:         id,
			TriggerKind:   contracts.AutomationTriggerTime,
			TriggerConfig: contracts.AutomationTriggerConfig{Time: &contracts.AutomationTimeRule{Kind: contracts.AutomationTimeRuleEvery, EverySeconds: 3600, Timezone: "UTC"}},
			AnchorUnixMs:  dueAt.UnixMilli(),
			NextUnixMs:    dueAt.UnixMilli(),
			CreatedUnixMs: dueAt.UnixMilli(),
			UpdatedUnixMs: dueAt.UnixMilli(),
		}); err != nil {
			t.Fatalf("create %s: %v", id, err)
		}
	}

	// 1. 总开关关闭时：零认领、零写库。
	items, err := src.ClaimDue(ctx, dueAt.Add(2*time.Second), 5)
	if err != nil || len(items) != 0 {
		t.Fatalf("expected 0 items when automation disabled, got %d err=%v", len(items), err)
	}

	// 2. 开启总开关但全局并发上限为 1：仅认领 1 条，另一条保留游标留待下轮。
	enabled = true
	items, err = src.ClaimDue(ctx, dueAt.Add(2*time.Second), 5)
	if err != nil || len(items) != 1 {
		t.Fatalf("expected 1 claimed item under maxConcurrent=1, got %d err=%v", len(items), err)
	}
	if items[0].TargetKey != ScheduledTurnComponentKey || items[0].Fire.RunID == "" || items[0].Fire.AttemptNo != 1 {
		t.Fatalf("unexpected ClaimedItem payload: %+v", items[0])
	}
	if len(observedRuns) != 1 {
		t.Fatalf("expected observer to receive 1 run, got %d", len(observedRuns))
	}

	// 3. 通过 DurableSource.RecordComponentResult 释放 claimed（模拟 Activator 拒绝）后，第二条得以被认领。
	if err := src.RecordComponentResult(ctx, items[0].Fire.RunID, 1, contracts.AutomationRunStateFailed, "activator_rejected", "busy", dueAt.Add(3*time.Second)); err != nil {
		t.Fatalf("RecordComponentResult failed: %v", err)
	}
	items2, err := src.ClaimDue(ctx, dueAt.Add(4*time.Second), 5)
	if err != nil || len(items2) != 1 || items2[0].Fire.ScheduleID == items[0].Fire.ScheduleID {
		t.Fatalf("expected second schedule claimed after first released slot, got %+v err=%v", items2, err)
	}
}
