package automation

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type fakeSessionHost struct {
	mu              sync.Mutex
	createdReqs     []*corev1.CreateSessionRequest
	submittedReqs   []*corev1.SendSessionCommandRequest
	probes          map[string]*SessionProbe
	cmdResults      map[string]*corev1.GetSessionCommandResultResponse
	terminalTurns   map[string]corev1.TurnStatus
	submitErrs      []error
	nextSessSeq     int
	nextTurnSeq     int
}

func newFakeSessionHost() *fakeSessionHost {
	return &fakeSessionHost{
		probes:        make(map[string]*SessionProbe),
		cmdResults:    make(map[string]*corev1.GetSessionCommandResultResponse),
		terminalTurns: make(map[string]corev1.TurnStatus),
	}
}

func (f *fakeSessionHost) CreateAutomationSession(_ context.Context, req *corev1.CreateSessionRequest) (*corev1.CreateSessionResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nextSessSeq++
	sid := "sess_auto_" + string(rune('0'+f.nextSessSeq))
	f.createdReqs = append(f.createdReqs, req)
	return &corev1.CreateSessionResponse{
		Session: &corev1.SessionSummary{SessionId: sid},
	}, nil
}

func (f *fakeSessionHost) SubmitAutomationTurn(_ context.Context, req *corev1.SendSessionCommandRequest) (*corev1.SendSessionCommandResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.submittedReqs = append(f.submittedReqs, req)
	if len(f.submitErrs) > 0 {
		err := f.submitErrs[0]
		f.submitErrs = f.submitErrs[1:]
		if err != nil {
			return nil, err
		}
	}
	f.nextTurnSeq++
	tid := "turn_auto_" + string(rune('0'+f.nextTurnSeq))
	f.cmdResults[req.GetSessionId()+"|"+req.GetClientCmdId()] = &corev1.GetSessionCommandResultResponse{
		Found:       true,
		TurnId:      tid,
		ClientCmdId: req.GetClientCmdId(),
	}
	return &corev1.SendSessionCommandResponse{TurnId: tid}, nil
}

func (f *fakeSessionHost) GetSessionCommandResult(_ context.Context, req *corev1.GetSessionCommandResultRequest) (*corev1.GetSessionCommandResultResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if r, ok := f.cmdResults[req.GetSessionId()+"|"+req.GetClientCmdId()]; ok {
		return r, nil
	}
	return &corev1.GetSessionCommandResultResponse{Found: false, ClientCmdId: req.GetClientCmdId()}, nil
}

func (f *fakeSessionHost) ProbeSession(_ context.Context, sessionID string) (*SessionProbe, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if p, ok := f.probes[sessionID]; ok {
		cp := *p
		return &cp, nil
	}
	return &SessionProbe{Exists: false}, nil
}

func (f *fakeSessionHost) CheckTurnTerminalState(_ context.Context, sessionID, turnID string) (bool, corev1.TurnStatus, string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if st, ok := f.terminalTurns[sessionID+"|"+turnID]; ok {
		return true, st, "", nil
	}
	return false, corev1.TurnStatus_TURN_STATUS_UNSPECIFIED, "", nil
}

func openTestAutomationService(t *testing.T, now time.Time, host *fakeSessionHost) (*Service, *storage.SQLiteStore, *time.Time) {
	t.Helper()
	dir := t.TempDir()
	store, err := storage.Open(filepath.Join(dir, "verdor.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	curNow := now
	maxConc := 4
	svc, err := NewService(ServiceOptions{
		Repo: store,
		ConfigReader: func() *contracts.AutomationConfig {
			return &contracts.AutomationConfig{MaxConcurrentRuns: &maxConc}
		},
		SecretStore: NewSecretStore(dir),
		SessionHost: host,
		NowFn:       func() time.Time { return curNow },
	})
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	return svc, store, &curNow
}

func TestExecutorNewSessionRetryAndIdempotentSessionBind(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, 6, 1, 9, 0, 0, 0, time.UTC)
	host := newFakeSessionHost()
	// 第 1 次提交触发瞬态错误，第 2 次重试应复用同一 sessionID 并成功。
	host.submitErrs = []error{status.Error(codes.Unavailable, "rate limit Retry-After: 45"), nil}

	svc, store, curNow := openTestAutomationService(t, base, host)
	created, err := svc.CreateAutomation(ctx, &corev1.CreateAutomationRequest{
		Input: &corev1.AutomationScheduleInput{
			Title:           "每日代码体检",
			Enabled:         true,
			TriggerKind:     corev1.AutomationTriggerKind_AUTOMATION_TRIGGER_KIND_TIME,
			TimeRule:        &corev1.AutomationTimeRuleConfig{Kind: corev1.AutomationTimeRuleKind_AUTOMATION_TIME_RULE_KIND_EVERY, EverySeconds: 60, Timezone: "UTC"},
			SessionMode:     corev1.AutomationSessionMode_AUTOMATION_SESSION_MODE_NEW_SESSION,
			InstructionText: "请检查测试覆盖率",
			MaxRetries:      2,
		},
	})
	if err != nil {
		t.Fatalf("CreateAutomation: %v", err)
	}

	*curNow = base.Add(61 * time.Second)
	items, err := svc.Source().ClaimDue(ctx, *curNow, 4)
	if err != nil || len(items) != 1 {
		t.Fatalf("ClaimDue got len=%d err=%v", len(items), err)
	}
	if err := svc.Executor().ExecuteFire(ctx, items[0].Fire); err != nil {
		t.Fatalf("ExecuteFire #1: %v", err)
	}

	runAfterFirst, _, err := store.GetAutomationRun(ctx, items[0].Fire.RunID)
	if err != nil {
		t.Fatalf("GetAutomationRun: %v", err)
	}
	if runAfterFirst.State != contracts.AutomationRunStateRetryWait {
		t.Fatalf("expected retry_wait, got %s", runAfterFirst.State)
	}
	if runAfterFirst.RetryUnixMs != curNow.Add(45*time.Second).UnixMilli() {
		t.Fatalf("expected Retry-After 45s respected, got delta=%dms", runAfterFirst.RetryUnixMs-curNow.UnixMilli())
	}

	// 前进 46s，认领第 2 次尝试并成功提交；验证未创建第二个会话。
	*curNow = curNow.Add(46 * time.Second)
	retryItems, err := svc.Source().ClaimDue(ctx, *curNow, 4)
	if err != nil || len(retryItems) != 1 {
		t.Fatalf("ClaimDue retry got len=%d err=%v", len(retryItems), err)
	}
	if retryItems[0].Fire.AttemptNo != 2 {
		t.Fatalf("expected attempt 2, got %d", retryItems[0].Fire.AttemptNo)
	}
	if err := svc.Executor().ExecuteFire(ctx, retryItems[0].Fire); err != nil {
		t.Fatalf("ExecuteFire #2: %v", err)
	}
	if len(host.createdReqs) != 1 {
		t.Fatalf("expected exactly 1 session created across retries, got %d", len(host.createdReqs))
	}

	runRunning, _, _ := store.GetAutomationRun(ctx, items[0].Fire.RunID)
	if runRunning.State != contracts.AutomationRunStateRunning || runRunning.TurnID == "" {
		t.Fatalf("expected running with turn_id, got state=%s turn=%q", runRunning.State, runRunning.TurnID)
	}
	isOrigin, _ := store.IsAutomationOriginatedSession(ctx, runRunning.SessionID)
	if !isOrigin {
		t.Fatalf("expected automation-originated session marker for %s", runRunning.SessionID)
	}

	svc.OnSessionTurnSettled(ctx, runRunning.SessionID, runRunning.TurnID, corev1.TurnStatus_TURN_STATUS_COMPLETED, "")
	runDone, _, _ := store.GetAutomationRun(ctx, items[0].Fire.RunID)
	if runDone.State != contracts.AutomationRunStateSucceeded {
		t.Fatalf("expected succeeded after turn settled, got %s", runDone.State)
	}
	if created.GetSchedule().GetScheduleId() == "" {
		t.Fatal("empty schedule_id")
	}
}

func TestExecutorExistingSessionBusySkipAndModelOverrideReject(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)
	host := newFakeSessionHost()
	host.probes["sess_user_1"] = &SessionProbe{
		Exists:                       true,
		Busy:                         true,
		BusyReason:                   "active_turn",
		HarnessKind:                  corev1.HarnessKind_HARNESS_KIND_CODEX,
		ModelID:                      "gpt-5",
		SupportsPerTurnModelOverride: false,
	}

	svc, store, curNow := openTestAutomationService(t, base, host)
	created, err := svc.CreateAutomation(ctx, &corev1.CreateAutomationRequest{
		Input: &corev1.AutomationScheduleInput{
			Title:           "既有会话忙跳过测试",
			Enabled:         false, // 暂停态也允许手动测试且不自动恢复
			TriggerKind:     corev1.AutomationTriggerKind_AUTOMATION_TRIGGER_KIND_MANUAL,
			SessionMode:     corev1.AutomationSessionMode_AUTOMATION_SESSION_MODE_EXISTING_SESSION,
			TargetSessionId: "sess_user_1",
			ModelId:         "gpt-5-mini",
			InstructionText: "总结进度",
		},
	})
	if err != nil {
		t.Fatalf("CreateAutomation: %v", err)
	}
	schedID := created.GetSchedule().GetScheduleId()

	// 手动幂等测试：同 request_id 二次调用去重。
	r1, err := svc.RunAutomation(ctx, &corev1.RunAutomationRequest{ScheduleId: schedID, RequestId: "req-1"})
	if err != nil || r1.GetDeduplicated() {
		t.Fatalf("RunAutomation #1 err=%v dup=%v", err, r1.GetDeduplicated())
	}
	r2, err := svc.RunAutomation(ctx, &corev1.RunAutomationRequest{ScheduleId: schedID, RequestId: "req-1"})
	if err != nil || !r2.GetDeduplicated() {
		t.Fatalf("RunAutomation #2 expected deduplicated=true, err=%v dup=%v", err, r2.GetDeduplicated())
	}

	items, err := svc.Source().ClaimDue(ctx, *curNow, 4)
	if err != nil || len(items) != 1 {
		t.Fatalf("ClaimDue manual got len=%d err=%v", len(items), err)
	}
	if err := svc.Executor().ExecuteFire(ctx, items[0].Fire); err != nil {
		t.Fatalf("ExecuteFire busy: %v", err)
	}
	run1, _, _ := store.GetAutomationRun(ctx, items[0].Fire.RunID)
	if run1.State != contracts.AutomationRunStateSkipped || run1.ReasonCode != "session_busy" {
		t.Fatalf("expected skipped/session_busy, got %s/%s", run1.State, run1.ReasonCode)
	}

	// 会话变空闲后，因 Codex 不支持无副作用单轮覆盖模型，应诚实失败且不改写原会话。
	host.probes["sess_user_1"].Busy = false
	if _, err := svc.RunAutomation(ctx, &corev1.RunAutomationRequest{ScheduleId: schedID, RequestId: "req-2"}); err != nil {
		t.Fatalf("RunAutomation #3: %v", err)
	}
	items2, _ := svc.Source().ClaimDue(ctx, *curNow, 4)
	if len(items2) != 1 {
		t.Fatalf("expected 1 item, got %d", len(items2))
	}
	_ = svc.Executor().ExecuteFire(ctx, items2[0].Fire)
	run2, _, _ := store.GetAutomationRun(ctx, items2[0].Fire.RunID)
	if run2.State != contracts.AutomationRunStateFailed || run2.ReasonCode != "model_override_unsupported" {
		t.Fatalf("expected failed/model_override_unsupported, got %s/%s", run2.State, run2.ReasonCode)
	}
	// 确认手动测试没有改变暂停态。
	sc, _ := store.GetAutomationSchedule(ctx, schedID, false)
	if sc.Enabled {
		t.Fatal("manual test run must not auto-resume a paused schedule")
	}
}

func TestExecutorCrashReconcileFourPoints(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	host := newFakeSessionHost()
	svc, store, curNow := openTestAutomationService(t, base, host)

	// 准备 3 条不同计划，分别构造 claimed(超窗)、dispatching(无证据->unknown)、running(已落盘终态->succeeded)。
	makeSched := func(title string) string {
		resp, err := svc.CreateAutomation(ctx, &corev1.CreateAutomationRequest{
			Input: &corev1.AutomationScheduleInput{
				Title:           title,
				Enabled:         true,
				TriggerKind:     corev1.AutomationTriggerKind_AUTOMATION_TRIGGER_KIND_TIME,
				TimeRule:        &corev1.AutomationTimeRuleConfig{Kind: corev1.AutomationTimeRuleKind_AUTOMATION_TIME_RULE_KIND_EVERY, EverySeconds: 60, Timezone: "UTC"},
				SessionMode:     corev1.AutomationSessionMode_AUTOMATION_SESSION_MODE_NEW_SESSION,
				InstructionText: "巡检",
			},
		})
		if err != nil {
			t.Fatalf("create %s: %v", title, err)
		}
		return resp.GetSchedule().GetScheduleId()
	}
	sClaimed := makeSched("S1")
	sDisp := makeSched("S2")
	sRun := makeSched("S3")

	*curNow = base.Add(65 * time.Second)
	items, err := svc.Source().ClaimDue(ctx, *curNow, 10)
	if err != nil || len(items) != 3 {
		t.Fatalf("ClaimDue 3 items got len=%d err=%v", len(items), err)
	}

	bySched := map[string]ClaimedItem{}
	for _, it := range items {
		bySched[it.Fire.ScheduleID] = it
	}
	// S2 推进到 dispatching 后模拟崩溃（无回执）。
	disp := bySched[sDisp].Fire
	ok, _, err := store.TransitionAutomationRunDispatching(ctx, disp.RunID, disp.AttemptNo, disp.Revision, FormatAutomationClientCmdID(disp.RunID, disp.AttemptNo), curNow.UnixMilli())
	if err != nil || !ok {
		t.Fatalf("transition dispatching: ok=%v err=%v", ok, err)
	}
	// S3 推进到 running，并在假宿主上标记该回合已落盘 COMPLETED 终态。
	runFire := bySched[sRun].Fire
	_, _, _ = store.TransitionAutomationRunDispatching(ctx, runFire.RunID, runFire.AttemptNo, runFire.Revision, FormatAutomationClientCmdID(runFire.RunID, runFire.AttemptNo), curNow.UnixMilli())
	_ = store.MarkAutomationRunSubmitted(ctx, runFire.RunID, runFire.AttemptNo, "sess_s3", "turn_s3", curNow.UnixMilli())
	host.terminalTurns["sess_s3|turn_s3"] = corev1.TurnStatus_TURN_STATUS_COMPLETED

	// 模拟 10 分钟后重启恢复（超过 5m lateGrace）。
	*curNow = curNow.Add(10 * time.Minute)
	if err := svc.Executor().ReconcileInFlightRuns(ctx); err != nil {
		t.Fatalf("ReconcileInFlightRuns: %v", err)
	}

	r1, _, _ := store.GetAutomationRun(ctx, bySched[sClaimed].Fire.RunID)
	if r1.State != contracts.AutomationRunStateMissed {
		t.Fatalf("expected claimed past lateGrace -> missed, got %s", r1.State)
	}
	r2, _, _ := store.GetAutomationRun(ctx, disp.RunID)
	if r2.State != contracts.AutomationRunStateUnknown {
		t.Fatalf("expected dispatching without receipt -> unknown, got %s", r2.State)
	}
	r3, _, _ := store.GetAutomationRun(ctx, runFire.RunID)
	if r3.State != contracts.AutomationRunStateSucceeded {
		t.Fatalf("expected running with persisted completed turn -> succeeded, got %s", r3.State)
	}
}

func TestWebhookSecretOneTimeAndFileMode(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	store, err := storage.Open(filepath.Join(dir, "verdor.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	svc, err := NewService(ServiceOptions{
		Repo:        store,
		SecretStore: NewSecretStore(dir),
	})
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}

	created, err := svc.CreateAutomation(ctx, &corev1.CreateAutomationRequest{
		Input: &corev1.AutomationScheduleInput{
			Title:           "发布 Webhook",
			Enabled:         true,
			TriggerKind:     corev1.AutomationTriggerKind_AUTOMATION_TRIGGER_KIND_WEBHOOK,
			SessionMode:     corev1.AutomationSessionMode_AUTOMATION_SESSION_MODE_NEW_SESSION,
			InstructionText: "生成发布说明",
		},
	})
	if err != nil {
		t.Fatalf("CreateAutomation webhook: %v", err)
	}
	if created.GetWebhookSecret() == "" {
		t.Fatal("expected one-time webhook secret on creation")
	}

	info, err := os.Stat(filepath.Join(dir, "automation-secrets.json"))
	if err != nil {
		t.Fatalf("stat secrets file: %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("expected 0600 secrets file perm, got %o", info.Mode().Perm())
	}

	rot, err := svc.RotateAutomationWebhookSecret(ctx, &corev1.RotateAutomationWebhookSecretRequest{
		ScheduleId:       created.GetSchedule().GetScheduleId(),
		ExpectedRevision: created.GetSchedule().GetRevision(),
	})
	if err != nil {
		t.Fatalf("RotateAutomationWebhookSecret: %v", err)
	}
	if rot.GetWebhookSecret() == "" || rot.GetWebhookSecret() == created.GetWebhookSecret() {
		t.Fatal("expected rotated secret to differ from initial secret")
	}
}
