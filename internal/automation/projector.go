package automation

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"unicode/utf8"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 会话关联自动化只读任务投影器（design/0081）
// ==============================

const (
	automationTaskIDPrefix        = "auto_"
	defaultAutomationHistoryLimit = 200
	maxAutomationRunScanLimit     = 200
	maxPromptSummaryRunes         = 160
)

// SessionProjector 实现 [contracts.SessionAutomationProjector]，将与指定会话存在三路关联
// （目标投递会话、聊天发起创建会话或任一运行/运行会话绑定记录）的自动化计划及其运行/尝试流水
// 只读投影为 [corev1.BackgroundTaskSummary] 与结构化 [corev1.TaskTimelineEvent] 列表。
type SessionProjector struct {
	repo contracts.AutomationRepository
}

var _ contracts.SessionAutomationProjector = (*SessionProjector)(nil)

// NewSessionProjector 构造基于 repo 的自动化会话只读投影器。
func NewSessionProjector(repo contracts.AutomationRepository) *SessionProjector {
	return &SessionProjector{repo: repo}
}

// AutomationTaskID 返回给定 scheduleID 对应的后台只读任务展示 ID（恒定采用 `auto_<scheduleID>` 编码，
// 确保自身已带 `auto_` 前缀的计划 ID 与普通 ID 均可 100% 无损往返）。
func AutomationTaskID(scheduleID string) string {
	return automationTaskIDPrefix + strings.TrimSpace(scheduleID)
}

// ListSessionAutomationTasks 按三路会话关联查询未删除的自动化计划，并投影为只读调度任务摘要。
func (p *SessionProjector) ListSessionAutomationTasks(ctx context.Context, sessionID string) ([]*corev1.BackgroundTaskSummary, error) {
	if p == nil || p.repo == nil {
		return nil, nil
	}
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return nil, nil
	}

	schedules, err := p.repo.ListSessionLinkedAutomationSchedules(ctx, sid)
	if err != nil {
		return nil, err
	}
	if len(schedules) == 0 {
		return nil, nil
	}

	out := make([]*corev1.BackgroundTaskSummary, 0, len(schedules))
	for _, sc := range schedules {
		runs, _, runErr := p.repo.ListAutomationRuns(ctx, contracts.AutomationRunFilter{
			ScheduleID: sc.ScheduleID,
			Limit:      maxAutomationRunScanLimit,
		})
		var latest *contracts.AutomationRun
		var fireCount uint32
		if runErr == nil && len(runs) > 0 {
			cp := runs[0]
			latest = &cp
			fireCount = uint32(len(runs))
		} else if lr, lErr := p.repo.GetLatestAutomationRunBySchedule(ctx, sc.ScheduleID); lErr == nil && lr != nil {
			latest = lr
			fireCount = 1
		}
		out = append(out, projectScheduleSummary(sc, sid, latest, fireCount))
	}
	return out, nil
}

// GetAutomationTaskHistory 返回指定自动化计划的任务摘要及其历次触发/尝试时间线事件（按时间升序）。
//
// 支持查看已逻辑删除计划的历史证据（includeDeleted=true）；同时兼容传入规范 `scheduleID`、
// 经上层剥离一次 `auto_` 后的裸后缀（针对本身以 `auto_` 开头的计划 ID）以及完整 `auto_<scheduleID>`。
func (p *SessionProjector) GetAutomationTaskHistory(
	ctx context.Context,
	scheduleID string,
	limit int,
) (*corev1.BackgroundTaskSummary, []*corev1.TaskTimelineEvent, error) {
	if p == nil || p.repo == nil {
		return nil, nil, contracts.ErrNotFound
	}
	sc, err := p.resolveSchedule(ctx, scheduleID)
	if err != nil {
		return nil, nil, err
	}

	runs, _, err := p.repo.ListAutomationRuns(ctx, contracts.AutomationRunFilter{
		ScheduleID: sc.ScheduleID,
		Limit:      maxAutomationRunScanLimit,
	})
	if err != nil {
		return nil, nil, err
	}

	var latest *contracts.AutomationRun
	if len(runs) > 0 {
		cp := runs[0]
		latest = &cp
	}

	summarySessionID := resolveSchedulePrimarySessionID(*sc, latest)
	summary := projectScheduleSummary(*sc, summarySessionID, latest, uint32(len(runs)))

	type sortableEvent struct {
		ev       *corev1.TaskTimelineEvent
		tieOrder int // 0 = run 事件优先，1 = attempt 事件随后
	}
	collected := make([]sortableEvent, 0, len(runs)*2)

	for _, run := range runs {
		linkedSID := strings.TrimSpace(run.SessionID)
		if linkedSID == "" {
			if boundSID, bErr := p.repo.GetAutomationRunSessionID(ctx, run.RunID); bErr == nil && strings.TrimSpace(boundSID) != "" {
				linkedSID = strings.TrimSpace(boundSID)
			}
		}

		runTS := pickRunTimestamp(run)
		collected = append(collected, sortableEvent{
			ev: &corev1.TaskTimelineEvent{
				EventId:         "arun_" + run.RunID,
				Kind:            "run_" + strings.TrimSpace(run.State),
				Summary:         formatAutomationRunSummary(run),
				Detail:          formatAutomationRunDetail(run),
				LinkedSessionId: linkedSID,
				TimestampUnixMs: runTS,
			},
			tieOrder: 0,
		})

		_, attempts, attErr := p.repo.GetAutomationRun(ctx, run.RunID)
		if attErr != nil || len(attempts) == 0 {
			continue
		}
		for _, att := range attempts {
			attTS := att.FinishedUnixMs
			if attTS <= 0 {
				attTS = att.StartedUnixMs
			}
			if attTS <= 0 {
				attTS = runTS
			}
			collected = append(collected, sortableEvent{
				ev: &corev1.TaskTimelineEvent{
					EventId:         fmt.Sprintf("aatt_%s_%d", run.RunID, att.AttemptNo),
					Kind:            "attempt_" + strings.TrimSpace(att.State),
					Summary:         formatAutomationAttemptSummary(att),
					Detail:          formatAutomationAttemptDetail(att),
					LinkedSessionId: linkedSID,
					TimestampUnixMs: attTS,
				},
				tieOrder: 1,
			})
		}
	}

	sort.Slice(collected, func(i, j int) bool {
		if collected[i].ev.TimestampUnixMs != collected[j].ev.TimestampUnixMs {
			return collected[i].ev.TimestampUnixMs < collected[j].ev.TimestampUnixMs
		}
		if collected[i].tieOrder != collected[j].tieOrder {
			return collected[i].tieOrder < collected[j].tieOrder
		}
		return collected[i].ev.EventId < collected[j].ev.EventId
	})

	effectiveLimit := limit
	if effectiveLimit <= 0 {
		effectiveLimit = defaultAutomationHistoryLimit
	}
	if len(collected) > effectiveLimit {
		collected = collected[len(collected)-effectiveLimit:]
	}

	events := make([]*corev1.TaskTimelineEvent, 0, len(collected))
	for _, item := range collected {
		events = append(events, item.ev)
	}
	return summary, events, nil
}

// ==============================
// 私有计划查找、状态映射与事件格式化辅助
// ==============================

func (p *SessionProjector) resolveSchedule(ctx context.Context, rawID string) (*contracts.AutomationSchedule, error) {
	id := strings.TrimSpace(rawID)
	if id == "" {
		return nil, fmt.Errorf("%w: schedule_id is required", contracts.ErrInvalidArgument)
	}
	sc, err := p.repo.GetAutomationSchedule(ctx, id, true)
	if err == nil && sc != nil {
		return sc, nil
	}
	if !errors.Is(err, contracts.ErrNotFound) {
		return nil, err
	}

	// 兼容两类调用形态：
	// 1. 计划自身主键以 auto_ 开头（如 auto_<uuid>）且调用方直接传了原始主键、经上层剥离一次 auto_ 后只剩 <uuid>；
	// 2. 调用方直接向投影器传入了 auto_<scheduleID> 展示任务 ID。
	var fallbackID string
	if strings.HasPrefix(id, automationTaskIDPrefix) {
		fallbackID = strings.TrimPrefix(id, automationTaskIDPrefix)
	} else {
		fallbackID = automationTaskIDPrefix + id
	}
	if fallbackID != "" && fallbackID != id {
		if sc2, err2 := p.repo.GetAutomationSchedule(ctx, fallbackID, true); err2 == nil && sc2 != nil {
			return sc2, nil
		}
	}
	return nil, contracts.ErrNotFound
}

func projectScheduleSummary(
	sc contracts.AutomationSchedule,
	sessionID string,
	latestRun *contracts.AutomationRun,
	fireCount uint32,
) *corev1.BackgroundTaskSummary {
	status, statusReason, finishedMs := mapAutomationStatus(sc, latestRun)
	nextFire := sc.NextUnixMs
	if !sc.Enabled || sc.DeletedUnixMs > 0 {
		nextFire = 0
	}

	updatedMs := sc.UpdatedUnixMs
	if latestRun != nil {
		if latestRun.TriggeredUnixMs > updatedMs {
			updatedMs = latestRun.TriggeredUnixMs
		}
		if latestRun.StartedUnixMs > updatedMs {
			updatedMs = latestRun.StartedUnixMs
		}
		if latestRun.FinishedUnixMs > updatedMs {
			updatedMs = latestRun.FinishedUnixMs
		}
	}
	if updatedMs <= 0 {
		updatedMs = sc.CreatedUnixMs
	}

	title := strings.TrimSpace(sc.Title)
	if title == "" {
		title = sc.ScheduleID
	}

	return &corev1.BackgroundTaskSummary{
		TaskId:         AutomationTaskID(sc.ScheduleID),
		SessionId:      strings.TrimSpace(sessionID),
		WorkspaceRoot:  strings.TrimSpace(sc.WorkspaceRoot),
		Scope:          corev1.TaskScope_TASK_SCOPE_SESSION,
		Category:       corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER,
		LogFormat:      corev1.TaskLogFormat_TASK_LOG_FORMAT_STRUCTURED_TIMELINE,
		Status:         status,
		StatusReason:   statusReason,
		Title:          title,
		Kind:           "automation",
		Command:        strings.TrimSpace(sc.RuleExpr),
		SourceEngine:   "automation",
		ExternalTaskId: sc.ScheduleID,
		Capabilities:   &corev1.TaskCapabilities{},
		ScheduleMeta: &corev1.TaskScheduleMeta{
			Kind:           automationScheduleMetaKind(sc),
			Expression:     strings.TrimSpace(sc.RuleExpr),
			Timezone:       strings.TrimSpace(sc.Timezone),
			PromptSummary:  truncateRunesEllipsis(sc.InstructionText, maxPromptSummaryRunes),
			Recurring:      isAutomationScheduleRecurring(sc),
			Durable:        true,
			NextFireUnixMs: nextFire,
			FireCount:      fireCount,
			AutomationId:   sc.ScheduleID,
		},
		CreatedUnixMs:  sc.CreatedUnixMs,
		UpdatedUnixMs:  updatedMs,
		FinishedUnixMs: finishedMs,
	}
}

func mapAutomationStatus(sc contracts.AutomationSchedule, latestRun *contracts.AutomationRun) (corev1.TaskStatus, string, int64) {
	if sc.DeletedUnixMs > 0 {
		return corev1.TaskStatus_TASK_STATUS_CANCELLED, "schedule_deleted", sc.DeletedUnixMs
	}
	if latestRun != nil && contracts.IsAutomationRunActiveState(latestRun.State) {
		return corev1.TaskStatus_TASK_STATUS_RUNNING, strings.TrimSpace(latestRun.State), 0
	}
	if sc.Enabled {
		reason := ""
		if latestRun != nil && strings.TrimSpace(latestRun.State) != "" {
			reason = "last_" + strings.TrimSpace(latestRun.State)
		}
		return corev1.TaskStatus_TASK_STATUS_SCHEDULED, reason, 0
	}
	finishedMs := sc.UpdatedUnixMs
	if latestRun != nil && latestRun.FinishedUnixMs > finishedMs {
		finishedMs = latestRun.FinishedUnixMs
	}
	return corev1.TaskStatus_TASK_STATUS_CANCELLED, "schedule_paused", finishedMs
}

func resolveSchedulePrimarySessionID(sc contracts.AutomationSchedule, latestRun *contracts.AutomationRun) string {
	if s := strings.TrimSpace(sc.TargetSessionID); s != "" {
		return s
	}
	if s := strings.TrimSpace(sc.CreatedBySessionID); s != "" {
		return s
	}
	if latestRun != nil {
		if s := strings.TrimSpace(latestRun.SessionID); s != "" {
			return s
		}
	}
	return ""
}

func automationScheduleMetaKind(sc contracts.AutomationSchedule) string {
	if sc.TriggerKind == contracts.AutomationTriggerTime && sc.TriggerConfig.Time != nil {
		if k := strings.TrimSpace(sc.TriggerConfig.Time.Kind); k != "" {
			return k
		}
	}
	if k := strings.TrimSpace(sc.TriggerKind); k != "" {
		return k
	}
	return "automation"
}

func isAutomationScheduleRecurring(sc contracts.AutomationSchedule) bool {
	switch sc.TriggerKind {
	case contracts.AutomationTriggerTime:
		if sc.TriggerConfig.Time != nil && sc.TriggerConfig.Time.Kind == contracts.AutomationTimeRuleAt {
			return false
		}
		return true
	case contracts.AutomationTriggerGit, contracts.AutomationTriggerWebhook:
		return true
	default:
		return false
	}
}

func pickRunTimestamp(run contracts.AutomationRun) int64 {
	if run.TriggeredUnixMs > 0 {
		return run.TriggeredUnixMs
	}
	if run.StartedUnixMs > 0 {
		return run.StartedUnixMs
	}
	if run.ScheduledUnixMs > 0 {
		return run.ScheduledUnixMs
	}
	return run.FinishedUnixMs
}

func formatAutomationRunSummary(run contracts.AutomationRun) string {
	src := strings.TrimSpace(run.Source)
	if src == "" {
		src = "automation"
	}
	st := strings.TrimSpace(run.State)
	if st == "" {
		st = "unknown"
	}
	base := fmt.Sprintf("[%s] %s", src, st)
	if msg := strings.TrimSpace(run.ReasonMessage); msg != "" {
		return base + ": " + msg
	}
	if code := strings.TrimSpace(run.ReasonCode); code != "" {
		return base + " (" + code + ")"
	}
	return base
}

func formatAutomationRunDetail(run contracts.AutomationRun) string {
	parts := make([]string, 0, 5)
	if run.RunID != "" {
		parts = append(parts, "run_id="+run.RunID)
	}
	if run.TriggerKey != "" {
		parts = append(parts, "trigger_key="+run.TriggerKey)
	}
	if run.AttemptNo > 0 {
		parts = append(parts, fmt.Sprintf("attempt=%d", run.AttemptNo))
	}
	if run.TurnID != "" {
		parts = append(parts, "turn_id="+run.TurnID)
	}
	if run.ReasonCode != "" {
		parts = append(parts, "reason_code="+run.ReasonCode)
	}
	return strings.Join(parts, " | ")
}

func formatAutomationAttemptSummary(att contracts.AutomationAttempt) string {
	st := strings.TrimSpace(att.State)
	if st == "" {
		st = "unknown"
	}
	base := fmt.Sprintf("Attempt #%d: %s", att.AttemptNo, st)
	if msg := strings.TrimSpace(att.ReasonMessage); msg != "" {
		return base + " — " + msg
	}
	if code := strings.TrimSpace(att.ReasonCode); code != "" {
		return base + " (" + code + ")"
	}
	return base
}

func formatAutomationAttemptDetail(att contracts.AutomationAttempt) string {
	parts := make([]string, 0, 4)
	if att.ClientCmdID != "" {
		parts = append(parts, "cmd_id="+att.ClientCmdID)
	}
	if att.TurnID != "" {
		parts = append(parts, "turn_id="+att.TurnID)
	}
	if att.ReasonCode != "" {
		parts = append(parts, "reason_code="+att.ReasonCode)
	}
	return strings.Join(parts, " | ")
}

func truncateRunesEllipsis(s string, maxRunes int) string {
	trimmed := strings.TrimSpace(s)
	if maxRunes <= 0 || utf8.RuneCountInString(trimmed) <= maxRunes {
		return trimmed
	}
	runes := []rune(trimmed)
	if maxRunes <= 1 {
		return string(runes[:maxRunes])
	}
	return string(runes[:maxRunes-1]) + "…"
}
