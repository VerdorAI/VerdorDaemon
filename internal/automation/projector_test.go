package automation

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/background"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
)

func TestSessionProjectorThreeWayLinkageAndHistoryRoundTrip(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	store, err := storage.Open(filepath.Join(dir, "verdor.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	now := time.Date(2026, 12, 23, 8, 0, 0, 0, time.UTC)
	svc, err := NewService(ServiceOptions{
		Repo:        store,
		SecretStore: NewSecretStore(dir),
		NowFn:       func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}

	const sessA = "sess_proj_A"
	const sessB = "sess_proj_B"

	// 路线 1：target_session_id = sessA（existing_session 模式，通过 AutomationService 创建 -> 主键以 auto_ 开头！）
	respTarget, err := svc.CreateAutomation(ctx, &corev1.CreateAutomationRequest{
		Input: &corev1.AutomationScheduleInput{
			Title:           "Target Linked Cron",
			Enabled:         true,
			TriggerKind:     corev1.AutomationTriggerKind_AUTOMATION_TRIGGER_KIND_TIME,
			SessionMode:     corev1.AutomationSessionMode_AUTOMATION_SESSION_MODE_EXISTING_SESSION,
			TargetSessionId: sessA,
			InstructionText: "Check target repo health",
			TimeRule: &corev1.AutomationTimeRuleConfig{
				Kind:         corev1.AutomationTimeRuleKind_AUTOMATION_TIME_RULE_KIND_EVERY,
				EverySeconds: 300,
				Timezone:     "UTC",
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateAutomation target: %v", err)
	}
	targetSchedID := respTarget.GetSchedule().GetScheduleId()

	// 路线 2：created_by_session_id = sessA（new_session 模式，经 Context 透传发起会话 ID，且暂停态 -> CANCELLED）
	respCreated, err := svc.CreateAutomation(
		contracts.WithAutomationCreatorSessionID(ctx, sessA),
		&corev1.CreateAutomationRequest{
			Input: &corev1.AutomationScheduleInput{
				Title:           "Creator Linked Manual",
				Enabled:         false,
				TriggerKind:     corev1.AutomationTriggerKind_AUTOMATION_TRIGGER_KIND_MANUAL,
				SessionMode:     corev1.AutomationSessionMode_AUTOMATION_SESSION_MODE_NEW_SESSION,
				InstructionText: "Run manual audit",
			},
		},
	)
	if err != nil {
		t.Fatalf("CreateAutomation creator: %v", err)
	}
	creatorSchedID := respCreated.GetSchedule().GetScheduleId()

	// 路线 3：仅通过 schedule_runs / automation_run_sessions 关联到 sessA（测试自定义非 auto_ 前缀主键）
	runLinkedSched, err := store.CreateAutomationSchedule(ctx, contracts.AutomationSchedule{
		ScheduleID:      "sched_run_linked",
		Enabled:         true,
		Title:           "Run Linked Schedule",
		TriggerKind:     contracts.AutomationTriggerManual,
		RuleExpr:        "manual",
		Timezone:        "UTC",
		SessionMode:     contracts.AutomationSessionModeNew,
		InstructionText: "Generate daily digest",
		CreatedUnixMs:   now.UnixMilli(),
		UpdatedUnixMs:   now.UnixMilli(),
	})
	if err != nil {
		t.Fatalf("CreateAutomationSchedule run-linked: %v", err)
	}

	// 写入一条待消费手动事件并认领，再绑定运行会话 sessA（模拟正在运行中的自动化 -> RUNNING）。
	if _, _, err := store.EnqueueAutomationEvent(ctx, contracts.AutomationEvent{
		EventID:        "aevt_1",
		ScheduleID:     runLinkedSched.ScheduleID,
		Revision:       runLinkedSched.Revision,
		Source:         contracts.AutomationTriggerManual,
		TriggerKey:     "manual:run_1",
		State:          contracts.AutomationEventStatePending,
		ReceivedUnixMs: now.UnixMilli(),
		ExpiresUnixMs:  now.Add(10 * time.Minute).UnixMilli(),
	}); err != nil {
		t.Fatalf("EnqueueAutomationEvent: %v", err)
	}
	claimed, _, err := store.ClaimDueAutomationWork(ctx, now, 10, 4, time.Minute, nil)
	if err != nil || len(claimed) != 1 {
		t.Fatalf("ClaimDueAutomationWork: len=%d err=%v", len(claimed), err)
	}
	runID := claimed[0].RunID
	if ok, _, err := store.TransitionAutomationRunDispatching(ctx, runID, 1, runLinkedSched.Revision, "cmd_auto_1", now.UnixMilli()+100); err != nil || !ok {
		t.Fatalf("TransitionAutomationRunDispatching: ok=%v err=%v", ok, err)
	}
	if err := store.BindAutomationRunSession(ctx, runID, sessA); err != nil {
		t.Fatalf("BindAutomationRunSession: %v", err)
	}

	// 无关计划（关联 sessB，不应出现在 sessA 投影中）。
	if _, err := svc.CreateAutomation(
		contracts.WithAutomationCreatorSessionID(ctx, sessB),
		&corev1.CreateAutomationRequest{
			Input: &corev1.AutomationScheduleInput{
				Title:           "Unrelated Schedule",
				Enabled:         true,
				TriggerKind:     corev1.AutomationTriggerKind_AUTOMATION_TRIGGER_KIND_MANUAL,
				SessionMode:     corev1.AutomationSessionMode_AUTOMATION_SESSION_MODE_NEW_SESSION,
				InstructionText: "Belongs to sessB",
			},
		},
	); err != nil {
		t.Fatalf("CreateAutomation unrelated: %v", err)
	}

	// 验证三路并集投影。
	projector := svc.SessionProjector()
	tasks, err := projector.ListSessionAutomationTasks(ctx, sessA)
	if err != nil {
		t.Fatalf("ListSessionAutomationTasks: %v", err)
	}
	if len(tasks) != 3 {
		t.Fatalf("expected 3 linked automation tasks for %s, got %d: %+v", sessA, len(tasks), tasks)
	}

	byAutoID := make(map[string]*corev1.BackgroundTaskSummary, len(tasks))
	for _, item := range tasks {
		if item.GetCategory() != corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER ||
			item.GetLogFormat() != corev1.TaskLogFormat_TASK_LOG_FORMAT_STRUCTURED_TIMELINE ||
			item.GetSourceEngine() != "automation" {
			t.Fatalf("unexpected automation projection metadata: %+v", item)
		}
		caps := item.GetCapabilities()
		if caps.GetCanWriteInput() || caps.GetCanResizeViewport() || caps.GetCanStopDirectly() || caps.GetCanRequestAgentStop() {
			t.Fatalf("automation projection must have all-false capabilities, got %+v", caps)
		}
		meta := item.GetScheduleMeta()
		if meta == nil || !meta.GetDurable() || meta.GetAutomationId() == "" {
			t.Fatalf("expected durable ScheduleMeta with AutomationId, got %+v", meta)
		}
		byAutoID[meta.GetAutomationId()] = item
	}

	// 1. target_session_id 启用定时计划 -> SCHEDULED + 非零 NextFireUnixMs。
	tTask := byAutoID[targetSchedID]
	if tTask == nil || tTask.GetStatus() != corev1.TaskStatus_TASK_STATUS_SCHEDULED ||
		tTask.GetScheduleMeta().GetNextFireUnixMs() <= 0 ||
		tTask.GetTaskId() != "auto_"+targetSchedID {
		t.Fatalf("unexpected target-linked projection: %+v", tTask)
	}

	// 2. created_by_session_id 暂停计划 -> CANCELLED。
	cTask := byAutoID[creatorSchedID]
	if cTask == nil || cTask.GetStatus() != corev1.TaskStatus_TASK_STATUS_CANCELLED ||
		cTask.GetTaskId() != "auto_"+creatorSchedID {
		t.Fatalf("unexpected creator-linked projection: %+v", cTask)
	}

	// 3. run/automation_run_sessions 正在执行中的计划 -> RUNNING + FireCount==1。
	rTask := byAutoID[runLinkedSched.ScheduleID]
	if rTask == nil || rTask.GetStatus() != corev1.TaskStatus_TASK_STATUS_RUNNING ||
		rTask.GetScheduleMeta().GetFireCount() != 1 ||
		rTask.GetTaskId() != "auto_sched_run_linked" {
		t.Fatalf("unexpected run-linked projection: %+v", rTask)
	}

	// 验证经由 BackgroundManager.GetBackgroundTaskHistory 的完整无损往返：
	// (a) 自身带 auto_ 前缀的主键（auto_<uuid> -> TaskId="auto_auto_<uuid>"）
	bgMgr := background.NewBackgroundManager(background.ManagerConfig{DaemonEpoch: "ep-proj"})
	bgMgr.SetRuntimeDeps(background.RuntimeDeps{AutoProjector: projector})

	histAutoPrefixed, err := bgMgr.GetBackgroundTaskHistory(ctx, &corev1.GetBackgroundTaskHistoryRequest{
		TaskId: tTask.GetTaskId(),
	})
	if err != nil || histAutoPrefixed.GetTask().GetScheduleMeta().GetAutomationId() != targetSchedID {
		t.Fatalf("GetBackgroundTaskHistory(%q) failed: resp=%+v err=%v", tTask.GetTaskId(), histAutoPrefixed, err)
	}
	// 即使直接传入原始带 auto_ 前缀的 scheduleID 也能兜底命中。
	histAutoRaw, err := bgMgr.GetBackgroundTaskHistory(ctx, &corev1.GetBackgroundTaskHistoryRequest{
		TaskId: targetSchedID,
	})
	if err != nil || histAutoRaw.GetTask().GetScheduleMeta().GetAutomationId() != targetSchedID {
		t.Fatalf("GetBackgroundTaskHistory raw %q fallback failed: resp=%+v err=%v", targetSchedID, histAutoRaw, err)
	}

	// (b) 带运行与尝试记录的计划：校验事件按时间升序输出且 LinkedSessionId 从 automation_run_sessions 补齐！
	histRuns, err := bgMgr.GetBackgroundTaskHistory(ctx, &corev1.GetBackgroundTaskHistoryRequest{
		TaskId: rTask.GetTaskId(),
	})
	if err != nil {
		t.Fatalf("GetBackgroundTaskHistory(%q): %v", rTask.GetTaskId(), err)
	}
	if len(histRuns.GetEvents()) != 2 {
		t.Fatalf("expected 2 timeline events (1 run + 1 attempt), got %d: %+v", len(histRuns.GetEvents()), histRuns.GetEvents())
	}
	if histRuns.GetEvents()[0].GetLinkedSessionId() != sessA || histRuns.GetEvents()[1].GetLinkedSessionId() != sessA {
		t.Fatalf("expected linked_session_id=%q on timeline events, got %+v", sessA, histRuns.GetEvents())
	}
	if histRuns.GetEvents()[0].GetTimestampUnixMs() > histRuns.GetEvents()[1].GetTimestampUnixMs() {
		t.Fatalf("expected chronological ascending events, got %+v", histRuns.GetEvents())
	}

	// (c) 逻辑删除计划后仍可查看历史（状态映射为 CANCELLED / schedule_deleted），不存在 ID 返回 ErrNotFound。
	if _, err := svc.DeleteAutomation(ctx, &corev1.DeleteAutomationRequest{
		ScheduleId:       targetSchedID,
		ExpectedRevision: respTarget.GetSchedule().GetRevision(),
	}); err != nil {
		t.Fatalf("DeleteAutomation: %v", err)
	}
	delSummary, _, err := projector.GetAutomationTaskHistory(ctx, targetSchedID, 50)
	if err != nil || delSummary.GetStatus() != corev1.TaskStatus_TASK_STATUS_CANCELLED || delSummary.GetStatusReason() != "schedule_deleted" {
		t.Fatalf("expected deleted schedule history accessible as CANCELLED, got summary=%+v err=%v", delSummary, err)
	}
	if _, _, err := projector.GetAutomationTaskHistory(ctx, "auto_nonexistent_id", 50); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("expected ErrNotFound for unknown schedule, got %v", err)
	}
}
