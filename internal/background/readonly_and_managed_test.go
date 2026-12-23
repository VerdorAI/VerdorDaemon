//go:build unix

package background

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/rpcerr"
	"github.com/VerdorAI/VerdorDaemon/internal/supervisor"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type memTaskRepo struct {
	mu          sync.Mutex
	tasks       map[string]*corev1.BackgroundTaskSummary
	logPaths    map[string]string
	events      map[string][]*corev1.TaskTimelineEvent
	listCalls   atomic.Int32
}

func newMemTaskRepo() *memTaskRepo {
	return &memTaskRepo{
		tasks:    make(map[string]*corev1.BackgroundTaskSummary),
		logPaths: make(map[string]string),
		events:   make(map[string][]*corev1.TaskTimelineEvent),
	}
}

func (r *memTaskRepo) UpsertBackgroundTask(_ context.Context, rec *corev1.BackgroundTaskSummary, logRelPath, _ string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.tasks[rec.GetTaskId()] = proto.Clone(rec).(*corev1.BackgroundTaskSummary)
	if logRelPath != "" {
		r.logPaths[rec.GetTaskId()] = logRelPath
	}
	return nil
}

func (r *memTaskRepo) GetBackgroundTask(_ context.Context, taskID string) (*corev1.BackgroundTaskSummary, string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	rec, ok := r.tasks[taskID]
	if !ok {
		return nil, "", contracts.ErrNotFound
	}
	return proto.Clone(rec).(*corev1.BackgroundTaskSummary), r.logPaths[taskID], nil
}

func (r *memTaskRepo) ListBackgroundTasks(_ context.Context, sessionID, workspaceRoot string, scope corev1.TaskScope, includeHistorical bool, _ int) ([]*corev1.BackgroundTaskSummary, error) {
	r.listCalls.Add(1)
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []*corev1.BackgroundTaskSummary
	for _, t := range r.tasks {
		if sessionID != "" && t.GetSessionId() != sessionID {
			continue
		}
		if workspaceRoot != "" && t.GetWorkspaceRoot() != workspaceRoot {
			continue
		}
		if scope != corev1.TaskScope_TASK_SCOPE_UNSPECIFIED && t.GetScope() != scope {
			continue
		}
		if !includeHistorical && !IsTaskStatusActive(t.GetStatus()) {
			continue
		}
		out = append(out, proto.Clone(t).(*corev1.BackgroundTaskSummary))
	}
	return out, nil
}

func (r *memTaskRepo) AppendBackgroundTaskEvent(_ context.Context, taskID string, ev *corev1.TaskTimelineEvent) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events[taskID] = append(r.events[taskID], proto.Clone(ev).(*corev1.TaskTimelineEvent))
	return nil
}

func (r *memTaskRepo) ListBackgroundTaskEvents(_ context.Context, taskID string, limit int) ([]*corev1.TaskTimelineEvent, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	src := r.events[taskID]
	if limit > 0 && len(src) > limit {
		src = src[len(src)-limit:]
	}
	out := make([]*corev1.TaskTimelineEvent, 0, len(src))
	for _, ev := range src {
		out = append(out, proto.Clone(ev).(*corev1.TaskTimelineEvent))
	}
	return out, nil
}

func (r *memTaskRepo) DeleteBackgroundTask(_ context.Context, taskID string) (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.tasks[taskID]; !ok {
		return "", contracts.ErrNotFound
	}
	rel := r.logPaths[taskID]
	delete(r.tasks, taskID)
	delete(r.logPaths, taskID)
	delete(r.events, taskID)
	return rel, nil
}

func (r *memTaskRepo) DeleteSessionBackgroundTasks(_ context.Context, sessionID string) ([]string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var paths []string
	for id, t := range r.tasks {
		if t.GetSessionId() == sessionID {
			if p := r.logPaths[id]; p != "" {
				paths = append(paths, p)
			}
			delete(r.tasks, id)
			delete(r.logPaths, id)
			delete(r.events, id)
		}
	}
	return paths, nil
}

func (r *memTaskRepo) ReconcileStaleTasksOnStartup(_ context.Context, _ string) (int, error) {
	return 0, nil
}

func (r *memTaskRepo) PruneExcessBackgroundTasks(_ context.Context, _, _ string, _ int) ([]string, error) {
	return nil, nil
}

type fakeAutoProjector struct {
	tasks   map[string][]*corev1.BackgroundTaskSummary
	history map[string]struct {
		summary *corev1.BackgroundTaskSummary
		events  []*corev1.TaskTimelineEvent
	}
}

func (p *fakeAutoProjector) ListSessionAutomationTasks(_ context.Context, sessionID string) ([]*corev1.BackgroundTaskSummary, error) {
	return p.tasks[sessionID], nil
}

func (p *fakeAutoProjector) GetAutomationTaskHistory(_ context.Context, scheduleID string, _ int) (*corev1.BackgroundTaskSummary, []*corev1.TaskTimelineEvent, error) {
	entry, ok := p.history[scheduleID]
	if !ok {
		return nil, nil, contracts.ErrNotFound
	}
	return proto.Clone(entry.summary).(*corev1.BackgroundTaskSummary), entry.events, nil
}

func TestComputeTaskCapabilitiesMatrix(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name   string
		cat    corev1.TaskCategory
		st     corev1.TaskStatus
		meta   *corev1.TaskScheduleMeta
		wantW  bool
		wantR  bool
		wantS  bool
		wantAS bool
	}{
		{"user_pty_running", corev1.TaskCategory_TASK_CATEGORY_USER_PTY, corev1.TaskStatus_TASK_STATUS_RUNNING, nil, true, true, true, false},
		{"agent_pty_running", corev1.TaskCategory_TASK_CATEGORY_AGENT_PTY, corev1.TaskStatus_TASK_STATUS_RUNNING, nil, true, true, true, false},
		{"acp_running", corev1.TaskCategory_TASK_CATEGORY_ACP_HOSTED_TERMINAL, corev1.TaskStatus_TASK_STATUS_RUNNING, nil, false, false, true, false},
		{"external_running", corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND, corev1.TaskStatus_TASK_STATUS_RUNNING, nil, false, false, false, true},
		{"ext_schedule_active", corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER, corev1.TaskStatus_TASK_STATUS_SCHEDULED, &corev1.TaskScheduleMeta{Kind: "cron"}, false, false, false, true},
		{"native_auto_active", corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER, corev1.TaskStatus_TASK_STATUS_SCHEDULED, &corev1.TaskScheduleMeta{AutomationId: "sched_1"}, false, false, false, false},
		{"terminal_all_false", corev1.TaskCategory_TASK_CATEGORY_USER_PTY, corev1.TaskStatus_TASK_STATUS_EXITED, nil, false, false, false, false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			caps := ComputeTaskCapabilities(tc.cat, tc.st, tc.meta)
			if caps.GetCanWriteInput() != tc.wantW ||
				caps.GetCanResizeViewport() != tc.wantR ||
				caps.GetCanStopDirectly() != tc.wantS ||
				caps.GetCanRequestAgentStop() != tc.wantAS {
				t.Fatalf("got %+v, want W=%v R=%v S=%v AS=%v", caps, tc.wantW, tc.wantR, tc.wantS, tc.wantAS)
			}
		})
	}
}

func TestTaskReadOnlyControlGateAndHistoryDelete(t *testing.T) {
	ctx := clientCtx(context.Background(), "cli-1")
	repo := newMemTaskRepo()
	logStore, err := NewTaskLogStore(TaskLogStoreOptions{BaseDir: t.TempDir()})
	if err != nil {
		t.Fatalf("NewTaskLogStore: %v", err)
	}

	mgr := NewBackgroundManager(ManagerConfig{DaemonEpoch: "ep-ro"})
	mgr.SetRuntimeDeps(RuntimeDeps{
		Repo:     repo,
		LogStore: logStore,
	})
	defer func() { _ = mgr.KillAll() }()

	// 上游故意伪造 CanWriteInput/CanResizeViewport/CanStopDirectly=true，RecordObservedTask 必须权威覆写清零！
	rec, err := mgr.RecordObservedTask(ctx, &corev1.BackgroundTaskSummary{
		TaskId:       "ext_ro_1",
		SessionId:    "sess_ro",
		Category:     corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND,
		Status:       corev1.TaskStatus_TASK_STATUS_RUNNING,
		Title:        "Background dev server",
		Capabilities: &corev1.TaskCapabilities{CanWriteInput: true, CanResizeViewport: true, CanStopDirectly: true},
	})
	if err != nil {
		t.Fatalf("RecordObservedTask: %v", err)
	}
	if rec.GetCapabilities().GetCanWriteInput() || rec.GetCapabilities().GetCanResizeViewport() || rec.GetCapabilities().GetCanStopDirectly() || !rec.GetCapabilities().GetCanRequestAgentStop() {
		t.Fatalf("expected authoritative read-only caps, got %+v", rec.GetCapabilities())
	}

	assertCodedReject := func(name string, err error, wantReason contracts.ErrorReason) {
		t.Helper()
		if status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("%s: expected FailedPrecondition, got code=%v err=%v", name, status.Code(err), err)
		}
		gotReason, _ := rpcerr.ExtractErrorReason(err)
		if gotReason != wantReason {
			t.Fatalf("%s: expected reason %q, got %q (err=%v)", name, wantReason, gotReason, err)
		}
	}

	// 三项越权控制全部硬拒。
	_, err = mgr.ControlBackground(ctx, &corev1.ControlBackgroundRequest{
		TaskId: "ext_ro_1",
		Action: &corev1.ControlBackgroundRequest_WritePtyInput{WritePtyInput: &corev1.WritePtyInputAction{Data: []byte("ls\n")}},
	})
	assertCodedReject("write_external", err, contracts.ReasonTaskReadOnlyNotInteractive)

	_, err = mgr.ControlBackground(ctx, &corev1.ControlBackgroundRequest{
		TaskId: "ext_ro_1",
		Action: &corev1.ControlBackgroundRequest_ResizePty{ResizePty: &corev1.ResizePtyAction{Cols: 100, Rows: 40}},
	})
	assertCodedReject("resize_external", err, contracts.ReasonTaskViewportNotResizable)

	_, err = mgr.ControlBackground(ctx, &corev1.ControlBackgroundRequest{
		TaskId: "ext_ro_1",
		Action: &corev1.ControlBackgroundRequest_ClaimViewport{ClaimViewport: &corev1.ClaimViewportAction{Cols: 100, Rows: 40}},
	})
	assertCodedReject("claim_external", err, contracts.ReasonTaskViewportNotResizable)

	_, err = mgr.ControlBackground(ctx, &corev1.ControlBackgroundRequest{
		TaskId: "ext_ro_1",
		Action: &corev1.ControlBackgroundRequest_KillTask{KillTask: &corev1.KillTaskAction{}},
	})
	assertCodedReject("kill_external", err, contracts.ReasonTaskNotDirectlyStoppable)

	// 活跃任务与 auto_ 投影严禁删除。
	_, err = mgr.DeleteBackgroundTaskHistory(ctx, &corev1.DeleteBackgroundTaskHistoryRequest{TaskId: "ext_ro_1"})
	assertCodedReject("delete_active", err, contracts.ReasonTaskStillActiveCannotDelete)

	_, err = mgr.DeleteBackgroundTaskHistory(ctx, &corev1.DeleteBackgroundTaskHistoryRequest{TaskId: "auto_sched_1"})
	assertCodedReject("delete_auto", err, contracts.ReasonTaskStillActiveCannotDelete)

	// 仅在 SQLite 中存在的历史终态任务收到写/缩/杀控制时，同样返回对应 CodedError 而非裸 NOT_FOUND。
	_ = repo.UpsertBackgroundTask(ctx, &corev1.BackgroundTaskSummary{
		TaskId:       "hist_only_1",
		SessionId:    "sess_ro",
		Category:     corev1.TaskCategory_TASK_CATEGORY_USER_PTY,
		Status:       corev1.TaskStatus_TASK_STATUS_EXITED,
		StatusReason: "done",
	}, "", "ep-old")

	_, err = mgr.ControlBackground(ctx, &corev1.ControlBackgroundRequest{
		TaskId: "hist_only_1",
		Action: &corev1.ControlBackgroundRequest_WritePtyInput{WritePtyInput: &corev1.WritePtyInputAction{Data: []byte("hi")}},
	})
	assertCodedReject("write_historical_db_only", err, contracts.ReasonTaskReadOnlyNotInteractive)

	_, err = mgr.ControlBackground(ctx, &corev1.ControlBackgroundRequest{
		TaskId: "hist_only_1",
		Action: &corev1.ControlBackgroundRequest_KillTask{KillTask: &corev1.KillTaskAction{}},
	})
	assertCodedReject("kill_historical_db_only", err, contracts.ReasonTaskNotDirectlyStoppable)

	// 终态历史任务允许通过 DeleteBackgroundTaskHistory 彻底清理。
	delResp, err := mgr.DeleteBackgroundTaskHistory(ctx, &corev1.DeleteBackgroundTaskHistoryRequest{TaskId: "hist_only_1"})
	if err != nil || !delResp.GetDeleted() {
		t.Fatalf("DeleteBackgroundTaskHistory historical: resp=%+v err=%v", delResp, err)
	}
	if _, _, err := repo.GetBackgroundTask(ctx, "hist_only_1"); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("expected hist_only_1 deleted from repo, got %v", err)
	}
}

func TestWatchBackgroundHistoricalFallbackAndOffsetAlignment(t *testing.T) {
	ctx := context.Background()
	repo := newMemTaskRepo()
	logDir := t.TempDir()
	logStore, err := NewTaskLogStore(TaskLogStoreOptions{BaseDir: logDir})
	if err != nil {
		t.Fatalf("NewTaskLogStore: %v", err)
	}

	mgr := NewBackgroundManager(ManagerConfig{DaemonEpoch: "ep-1"})
	mgr.SetRuntimeDeps(RuntimeDeps{
		Repo:     repo,
		LogStore: logStore,
	})
	mgr.RegisterSessionSecret("sess_align", "exact_mcp_secret_xyz")

	_, err = mgr.RecordObservedTask(ctx, &corev1.BackgroundTaskSummary{
		TaskId:       "obs_align_1",
		SessionId:    "sess_align",
		Category:     corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND,
		Status:       corev1.TaskStatus_TASK_STATUS_RUNNING,
		Title:        "Build",
		SourceEngine: "codex",
	})
	if err != nil {
		t.Fatalf("RecordObservedTask: %v", err)
	}

	// 写入包含中文与密钥的增量日志，验证内存环与磁盘文件 offset 1:1 严格一致。
	if err := mgr.AppendObservedLog(ctx, "sess_align", "obs_align_1", []byte("构建开始 exact_mcp_secret_xyz author@example.com\n")); err != nil {
		t.Fatalf("AppendObservedLog 1: %v", err)
	}
	if err := mgr.AppendObservedLog(ctx, "sess_align", "obs_align_1", []byte("第二行输出 VERDOR_MCP_TOKEN=tok999\n")); err != nil {
		t.Fatalf("AppendObservedLog 2: %v", err)
	}

	// 标记任务退出并等待异步写盘完成。
	doneSummary, err := mgr.RecordObservedTask(ctx, &corev1.BackgroundTaskSummary{
		TaskId:       "obs_align_1",
		SessionId:    "sess_align",
		Category:     corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND,
		Status:       corev1.TaskStatus_TASK_STATUS_EXITED,
		ExitCode:     42,
		HasExitCode:  true,
		StatusReason: "exit 42",
	})
	if err != nil {
		t.Fatalf("RecordObservedTask exit: %v", err)
	}

	taskSlot := mgr.getTask("obs_align_1")
	ringBytes, ringEnd, _ := taskSlot.ring.ReadSince(0)

	// 模拟 Daemon 重启：新建空内存的 BackgroundManager 挂载同一 repo + logStore。
	restarted := NewBackgroundManager(ManagerConfig{DaemonEpoch: "ep-2"})
	restarted.SetRuntimeDeps(RuntimeDeps{
		Repo:     repo,
		LogStore: logStore,
	})

	histResp, err := restarted.GetBackgroundTaskHistory(ctx, &corev1.GetBackgroundTaskHistoryRequest{
		TaskId: "obs_align_1",
	})
	if err != nil {
		t.Fatalf("GetBackgroundTaskHistory after restart: %v", err)
	}
	if string(histResp.GetLogChunk()) != string(ringBytes) || histResp.GetEndOffset() != ringEnd || doneSummary.GetLogSizeBytes() != ringEnd {
		t.Fatalf("offset/content mismatch: ring=%q(%d) disk=%q(%d) summary=%d",
			string(ringBytes), ringEnd, string(histResp.GetLogChunk()), histResp.GetEndOffset(), doneSummary.GetLogSizeBytes())
	}
	if strings.Contains(string(histResp.GetLogChunk()), "exact_mcp_secret_xyz") || strings.Contains(string(histResp.GetLogChunk()), "tok999") {
		t.Fatalf("secrets leaked in persisted log: %q", string(histResp.GetLogChunk()))
	}
	if !strings.Contains(string(histResp.GetLogChunk()), "author@example.com") {
		t.Fatalf("email should be preserved: %q", string(histResp.GetLogChunk()))
	}

	// 对重启后内存不存在的历史任务发起 WatchBackground，必须回放字节并发送真实终态后返回 nil（绝非 NOT_FOUND）。
	stream := newFakeWatchStream(ctx)
	if err := restarted.WatchBackground(&corev1.WatchBackgroundRequest{
		TaskId:      "obs_align_1",
		AfterOffset: 0,
	}, stream); err != nil {
		t.Fatalf("WatchBackground historical fallback failed: %v", err)
	}
	var replayed strings.Builder
	var stateEv *corev1.TaskStateChangedEvent
	for _, f := range stream.frames {
		if out := f.GetPtyOutput(); out != nil {
			replayed.Write(out.GetData())
		}
		if st := f.GetTaskStateChanged(); st != nil {
			stateEv = st
		}
	}
	if replayed.String() != string(ringBytes) {
		t.Fatalf("WatchBackground replayed %q, want %q", replayed.String(), string(ringBytes))
	}
	if stateEv == nil || stateEv.GetStatus() != corev1.TaskStatus_TASK_STATUS_EXITED || stateEv.GetExitCode() != 42 || stateEv.GetMessage() != "exit 42" {
		t.Fatalf("unexpected historical TaskStateChangedEvent: %+v", stateEv)
	}
}

func TestListBackgroundTasksUnscopedGuardAndAutomationMerge(t *testing.T) {
	ctx := context.Background()
	repo := newMemTaskRepo()
	proj := &fakeAutoProjector{
		tasks: map[string][]*corev1.BackgroundTaskSummary{
			"sess_m": {
				{
					TaskId:       "auto_s1",
					SessionId:    "sess_m",
					Scope:        corev1.TaskScope_TASK_SCOPE_SESSION,
					Category:     corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER,
					LogFormat:    corev1.TaskLogFormat_TASK_LOG_FORMAT_STRUCTURED_TIMELINE,
					Status:       corev1.TaskStatus_TASK_STATUS_SCHEDULED,
					Title:        "Daily Digest",
					ScheduleMeta: &corev1.TaskScheduleMeta{AutomationId: "s1", Durable: true},
				},
			},
		},
		history: map[string]struct {
			summary *corev1.BackgroundTaskSummary
			events  []*corev1.TaskTimelineEvent
		}{
			"s1": {
				summary: &corev1.BackgroundTaskSummary{
					TaskId:       "auto_s1",
					SessionId:    "sess_m",
					Category:     corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER,
					Status:       corev1.TaskStatus_TASK_STATUS_SCHEDULED,
					Title:        "Daily Digest",
					ScheduleMeta: &corev1.TaskScheduleMeta{AutomationId: "s1", Durable: true},
				},
				events: []*corev1.TaskTimelineEvent{
					{EventId: "ae_1", Kind: "run_succeeded", Summary: "OK", TimestampUnixMs: 1234},
				},
			},
		},
	}

	_ = repo.UpsertBackgroundTask(ctx, &corev1.BackgroundTaskSummary{
		TaskId:        "db_hist_1",
		SessionId:     "sess_m",
		Scope:         corev1.TaskScope_TASK_SCOPE_SESSION,
		Category:      corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND,
		Status:        corev1.TaskStatus_TASK_STATUS_EXITED,
		Title:         "Old Build",
		CreatedUnixMs: 500,
	}, "", "ep-old")

	mgr := NewBackgroundManager(ManagerConfig{DaemonEpoch: "ep-cur"})
	mgr.SetRuntimeDeps(RuntimeDeps{Repo: repo, AutoProjector: proj})

	// 1. session_id=="" && workspace_root=="" 严禁扫 SQLite 历史表！
	_, err := mgr.ListBackgroundTasks(ctx, &corev1.ListBackgroundTasksRequest{IncludeHistorical: true})
	if err != nil {
		t.Fatalf("ListBackgroundTasks unscoped: %v", err)
	}
	if repo.listCalls.Load() != 0 {
		t.Fatalf("expected 0 SQLite scans for unscoped ListBackgroundTasks, got %d", repo.listCalls.Load())
	}

	// 2. 限定 session_id 并开启 include_historical + include_automations 时合并历史与自动化投影。
	resp, err := mgr.ListBackgroundTasks(ctx, &corev1.ListBackgroundTasksRequest{
		SessionId:          "sess_m",
		IncludeHistorical:  true,
		IncludeAutomations: true,
	})
	if err != nil {
		t.Fatalf("ListBackgroundTasks scoped: %v", err)
	}
	if len(resp.GetTasks()) != 2 {
		t.Fatalf("expected 2 merged tasks (db_hist_1 + auto_s1), got %d: %+v", len(resp.GetTasks()), resp.GetTasks())
	}

	// 3. GetBackgroundTaskHistory("auto_s1") 直查 autoProjector。
	autoHist, err := mgr.GetBackgroundTaskHistory(ctx, &corev1.GetBackgroundTaskHistoryRequest{TaskId: "auto_s1"})
	if err != nil {
		t.Fatalf("GetBackgroundTaskHistory auto_s1: %v", err)
	}
	if autoHist.GetTask().GetTaskId() != "auto_s1" || len(autoHist.GetEvents()) != 1 {
		t.Fatalf("unexpected auto history: %+v", autoHist)
	}
}

func TestManagedTerminalRunnerPromotionTruncationOwnershipAndRelease(t *testing.T) {
	ctx := context.Background()
	sup, err := supervisor.NewProcessSupervisor(t.TempDir(), "ep-acp")
	if err != nil {
		t.Fatalf("NewProcessSupervisor: %v", err)
	}
	sup.SetGracePeriod(150 * time.Millisecond)

	repo := newMemTaskRepo()
	logStore, err := NewTaskLogStore(TaskLogStoreOptions{BaseDir: t.TempDir()})
	if err != nil {
		t.Fatalf("NewTaskLogStore: %v", err)
	}

	mgr := NewBackgroundManager(ManagerConfig{
		Supervisor:  sup,
		DaemonEpoch: "ep-acp",
	})
	if got := mgr.getPromoteDelay(); got != 10*time.Second {
		t.Fatalf("default promote delay = %v, want 10s", got)
	}
	mgr.SetRuntimeDeps(RuntimeDeps{Repo: repo, LogStore: logStore})
	mgr.SetPromoteDelayForTests(120 * time.Millisecond)
	defer func() { _ = mgr.KillAll() }()

	// 1. 短命命令（< promoteDelay）：静默退出零看板噪音、支持 OutputByteLimit UTF-8 头部截断、增量 Env 保留 PATH、强校 sessionID。
	shortID, err := mgr.StartManagedCommand(ctx, contracts.ManagedCommandSpec{
		SessionID:       "sess_acp_1",
		WorkspaceRoot:   t.TempDir(),
		CWD:             t.TempDir(),
		Command:         "/bin/sh",
		Args:            []string{"-c", `printf '你好世界测试-%s' "$CUSTOM_VAR"`},
		ExtraEnv:        []string{"CUSTOM_VAR=ok"},
		OutputByteLimit: 10, // 仅留尾部 <=10 字节，验证 UTF-8 字符边界头部截断
		SourceEngine:    "acp",
	})
	if err != nil {
		t.Fatalf("StartManagedCommand short: %v", err)
	}

	// 跨会话越权读取必须返回 ErrPermissionDenied。
	if _, _, _, _, err := mgr.ReadManagedOutput(ctx, "sess_other", shortID); !errors.Is(err, contracts.ErrPermissionDenied) {
		t.Fatalf("expected ErrPermissionDenied on cross-session read, got %v", err)
	}

	exitCode, _, err := mgr.WaitManagedExit(ctx, "sess_acp_1", shortID)
	if err != nil || exitCode == nil || *exitCode != 0 {
		t.Fatalf("WaitManagedExit short: code=%v err=%v", exitCode, err)
	}
	out, trunc, code2, _, err := mgr.ReadManagedOutput(ctx, "sess_acp_1", shortID)
	if err != nil || !trunc || code2 == nil || *code2 != 0 || !utf8.ValidString(out) || len(out) > 10 || !strings.HasSuffix(out, "-ok") {
		t.Fatalf("unexpected truncated ACP output: out=%q trunc=%v code=%v err=%v", out, trunc, code2, err)
	}

	// 未晋升短命令不得出现在 ListBackgroundTasks 或 SQLite 中。
	listShort, _ := mgr.ListBackgroundTasks(ctx, &corev1.ListBackgroundTasksRequest{SessionId: "sess_acp_1", IncludeHistorical: true})
	if len(listShort.GetTasks()) != 0 {
		t.Fatalf("expected short ACP command hidden from ListBackgroundTasks, got %+v", listShort.GetTasks())
	}
	if _, _, err := repo.GetBackgroundTask(ctx, shortID); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("expected short ACP command not persisted, got %v", err)
	}
	if err := mgr.ReleaseManagedCommand(ctx, "sess_acp_1", shortID); err != nil {
		t.Fatalf("ReleaseManagedCommand short: %v", err)
	}

	// 2. 长时命令（超过 promoteDelay）：自动晋升为 ACP_HOSTED_TERMINAL，保留前 120ms 首段日志，只读不可写但可直停，Release 后保留只读历史！
	longID, err := mgr.StartManagedCommand(ctx, contracts.ManagedCommandSpec{
		SessionID:     "sess_acp_1",
		WorkspaceRoot: t.TempDir(),
		CWD:           t.TempDir(),
		Command:       "/bin/sh",
		Args:          []string{"-c", "echo pre_promote_line; sleep 30"},
		SourceEngine:  "acp",
		Title:         "Dev Server",
	})
	if err != nil {
		t.Fatalf("StartManagedCommand long: %v", err)
	}

	// 等待晋升触发。
	deadline := time.Now().Add(2 * time.Second)
	promoted := false
	for time.Now().Before(deadline) {
		listed, _ := mgr.ListBackgroundTasks(ctx, &corev1.ListBackgroundTasksRequest{SessionId: "sess_acp_1"})
		for _, item := range listed.GetTasks() {
			if item.GetTaskId() == longID {
				promoted = true
				if item.GetCategory() != corev1.TaskCategory_TASK_CATEGORY_ACP_HOSTED_TERMINAL ||
					item.GetCapabilities().GetCanWriteInput() ||
					item.GetCapabilities().GetCanResizeViewport() ||
					!item.GetCapabilities().GetCanStopDirectly() {
					t.Fatalf("unexpected promoted ACP task summary: %+v", item)
				}
			}
		}
		if promoted {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !promoted {
		t.Fatalf("expected long ACP command %s to promote after delay", longID)
	}

	// 晋升后 ControlBackground 禁止写入与调尺。
	_, wErr := mgr.ControlBackground(ctx, &corev1.ControlBackgroundRequest{
		TaskId: longID,
		Action: &corev1.ControlBackgroundRequest_WritePtyInput{WritePtyInput: &corev1.WritePtyInputAction{Data: []byte("x")}},
	})
	if reason, _ := rpcerr.ExtractErrorReason(wErr); reason != contracts.ReasonTaskReadOnlyNotInteractive {
		t.Fatalf("expected TASK_READ_ONLY_NOT_INTERACTIVE on ACP terminal write, got %v (%v)", reason, wErr)
	}

	// ReleaseManagedCommand 必须立即终止存活子进程，同时保留已归档的历史日志！
	if err := mgr.ReleaseManagedCommand(ctx, "sess_acp_1", longID); err != nil {
		t.Fatalf("ReleaseManagedCommand long: %v", err)
	}
	hist, err := mgr.GetBackgroundTaskHistory(ctx, &corev1.GetBackgroundTaskHistoryRequest{TaskId: longID})
	if err != nil {
		t.Fatalf("GetBackgroundTaskHistory after ACP release: %v", err)
	}
	if !strings.Contains(string(hist.GetLogChunk()), "pre_promote_line") {
		t.Fatalf("expected pre-promote output preserved in history log, got %q", string(hist.GetLogChunk()))
	}

	// 3. 本地端口输出不再提前绕过晋升门禁：短命令即便输出 localhost URL 也必须静默丢弃；
	//    长命令在达到 promoteDelay 后晋升，同时完整携带预检测到的归一化本地 URL。
	mgr.SetPromoteDelayForTests(10 * time.Second)
	shortURLID, err := mgr.StartManagedCommand(ctx, contracts.ManagedCommandSpec{
		SessionID:     "sess_acp_1",
		WorkspaceRoot: t.TempDir(),
		CWD:           t.TempDir(),
		Command:       "/bin/sh",
		Args:          []string{"-c", "echo 'Local: http://0.0.0.0:5173/app'"},
		SourceEngine:  "acp",
		Title:         "Short URL Print",
	})
	if err != nil {
		t.Fatalf("StartManagedCommand short url: %v", err)
	}
	if _, _, err := mgr.WaitManagedExit(ctx, "sess_acp_1", shortURLID); err != nil {
		t.Fatalf("WaitManagedExit short url: %v", err)
	}
	listedAfterShortURL, _ := mgr.ListBackgroundTasks(ctx, &corev1.ListBackgroundTasksRequest{SessionId: "sess_acp_1", IncludeHistorical: true})
	for _, item := range listedAfterShortURL.GetTasks() {
		if item.GetTaskId() == shortURLID {
			t.Fatalf("expected short ACP command with local URL NOT promoted before delay, got %+v", item)
		}
	}
	if err := mgr.ReleaseManagedCommand(ctx, "sess_acp_1", shortURLID); err != nil {
		t.Fatalf("ReleaseManagedCommand short url: %v", err)
	}

	mgr.SetPromoteDelayForTests(150 * time.Millisecond)
	urlID, err := mgr.StartManagedCommand(ctx, contracts.ManagedCommandSpec{
		SessionID:     "sess_acp_1",
		WorkspaceRoot: t.TempDir(),
		CWD:           t.TempDir(),
		Command:       "/bin/sh",
		Args:          []string{"-c", "echo 'Local: http://0.0.0.0:5173/app'; sleep 10"},
		SourceEngine:  "acp",
		Title:         "Vite",
	})
	if err != nil {
		t.Fatalf("StartManagedCommand url: %v", err)
	}
	defer func() { _ = mgr.ReleaseManagedCommand(ctx, "sess_acp_1", urlID) }()

	// 在未达晋升窗口（30ms）内不得因 URL 提前曝光。
	time.Sleep(30 * time.Millisecond)
	earlyList, _ := mgr.ListBackgroundTasks(ctx, &corev1.ListBackgroundTasksRequest{SessionId: "sess_acp_1"})
	for _, item := range earlyList.GetTasks() {
		if item.GetTaskId() == urlID {
			t.Fatalf("expected ACP command with local URL NOT promoted before promoteDelay, got %+v", item)
		}
	}

	urlDeadline := time.Now().Add(2 * time.Second)
	var detectedURL string
	for time.Now().Before(urlDeadline) {
		listed, _ := mgr.ListBackgroundTasks(ctx, &corev1.ListBackgroundTasksRequest{SessionId: "sess_acp_1"})
		for _, item := range listed.GetTasks() {
			if item.GetTaskId() == urlID {
				detectedURL = item.GetDetectedLocalUrl()
			}
		}
		if detectedURL != "" {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if detectedURL != "http://localhost:5173/app" {
		t.Fatalf("expected promotion after promoteDelay with normalized local URL http://localhost:5173/app, got %q", detectedURL)
	}
}

type recordingNoticePublisher struct {
	ch chan *corev1.BackgroundTaskNotice
}

func (p *recordingNoticePublisher) PublishBackgroundTask(n *corev1.BackgroundTaskNotice) {
	if p == nil || n == nil {
		return
	}
	select {
	case p.ch <- proto.Clone(n).(*corev1.BackgroundTaskNotice):
	default:
	}
}

func TestObservedTaskSanitizedLogSizeAlignmentAndZeroDropWatch(t *testing.T) {
	ctx := context.Background()
	repo := newMemTaskRepo()
	logDir := t.TempDir()
	logStore, err := NewTaskLogStore(TaskLogStoreOptions{BaseDir: logDir})
	if err != nil {
		t.Fatalf("NewTaskLogStore: %v", err)
	}

	mgr := NewBackgroundManager(ManagerConfig{
		DaemonEpoch:       "ep-p0-1",
		HeartbeatInterval: 10 * time.Millisecond,
	})
	mgr.SetRuntimeDeps(RuntimeDeps{
		Repo:     repo,
		LogStore: logStore,
	})
	defer func() { _ = mgr.KillAll() }()

	// 上游故意传入虚高的未脱敏 LogSizeBytes，RecordObservedTask 必须忽略并以本机脱敏后权威偏移计账。
	if _, err := mgr.RecordObservedTask(ctx, &corev1.BackgroundTaskSummary{
		TaskId:       "obs_p0_1",
		SessionId:    "sess_p0_1",
		Category:     corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND,
		Status:       corev1.TaskStatus_TASK_STATUS_RUNNING,
		Title:        "Secret Bearing Command",
		SourceEngine: "codex",
		LogSizeBytes: 8192,
	}); err != nil {
		t.Fatalf("RecordObservedTask create: %v", err)
	}

	rawLog := "boot VERDOR_MCP_TOKEN=super-secret-long-token-value-1234567890 done\n" +
		strings.Repeat("payload-line-0123456789abcdef\n", 40) // > 1 KiB
	if len(rawLog) <= 1024 {
		t.Fatalf("expected rawLog > 1 KiB, got %d", len(rawLog))
	}
	if err := mgr.AppendObservedLog(ctx, "sess_p0_1", "obs_p0_1", []byte(rawLog)); err != nil {
		t.Fatalf("AppendObservedLog initial: %v", err)
	}

	// 再次模拟上游携带偏大的未脱敏 LogSizeBytes 更新任务元数据。
	updatedSummary, err := mgr.RecordObservedTask(ctx, &corev1.BackgroundTaskSummary{
		TaskId:       "obs_p0_1",
		SessionId:    "sess_p0_1",
		Category:     corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND,
		Status:       corev1.TaskStatus_TASK_STATUS_RUNNING,
		Title:        "Secret Bearing Command (updated)",
		SourceEngine: "codex",
		LogSizeBytes: uint64(len(rawLog)) + 512,
	})
	if err != nil {
		t.Fatalf("RecordObservedTask update: %v", err)
	}

	histResp, err := mgr.GetBackgroundTaskHistory(ctx, &corev1.GetBackgroundTaskHistoryRequest{
		TaskId: "obs_p0_1",
	})
	if err != nil {
		t.Fatalf("GetBackgroundTaskHistory: %v", err)
	}

	slot := mgr.getTask("obs_p0_1")
	ringOffset := slot.ring.LatestOffset()
	repoRec, relPath, err := repo.GetBackgroundTask(ctx, "obs_p0_1")
	if err != nil {
		t.Fatalf("repo.GetBackgroundTask: %v", err)
	}
	diskInfo, err := os.Stat(filepath.Join(logDir, filepath.FromSlash(relPath)))
	if err != nil {
		t.Fatalf("stat disk log: %v", err)
	}
	diskSize := uint64(diskInfo.Size())

	if ringOffset >= uint64(len(rawLog)) {
		t.Fatalf("expected sanitized offset (%d) strictly smaller than raw len (%d)", ringOffset, len(rawLog))
	}
	if histResp.GetEndOffset() != ringOffset || histResp.GetEndOffset() != diskSize {
		t.Fatalf("offset mismatch: histEnd=%d ring=%d disk=%d", histResp.GetEndOffset(), ringOffset, diskSize)
	}
	if updatedSummary.GetLogSizeBytes() != ringOffset || repoRec.GetLogSizeBytes() != ringOffset || histResp.GetTask().GetLogSizeBytes() != ringOffset {
		t.Fatalf("log_size_bytes mismatch: summary=%d repo=%d histTask=%d want=%d",
			updatedSummary.GetLogSizeBytes(), repoRec.GetLogSizeBytes(), histResp.GetTask().GetLogSizeBytes(), ringOffset)
	}
	if histResp.GetEarliestAvailableOffset() != 0 {
		t.Fatalf("expected earliest_available_offset == 0, got %d", histResp.GetEarliestAvailableOffset())
	}
	if histResp.GetTask().GetLogTruncated() {
		t.Fatal("expected log_truncated == false for <4MiB sanitized log")
	}
	if strings.Contains(string(histResp.GetLogChunk()), "super-secret-long-token-value-1234567890") {
		t.Fatalf("secret leaked in history chunk: %q", string(histResp.GetLogChunk()))
	}

	// 以 after_offset = end_offset 发起 WatchBackground，等待首帧心跳确认已进入实时循环后追加新输出，验证 0 丢帧。
	watchCtx, cancelWatch := context.WithCancel(ctx)
	stream := newFakeWatchStream(watchCtx)
	watchDone := make(chan error, 1)
	go func() {
		watchDone <- mgr.WatchBackground(&corev1.WatchBackgroundRequest{
			TaskId:      "obs_p0_1",
			AfterOffset: histResp.GetEndOffset(),
		}, stream)
	}()

	select {
	case hbFrame := <-stream.ch:
		hb := hbFrame.GetHeartbeat()
		if hb == nil {
			t.Fatalf("expected initial heartbeat frame before live output, got %+v", hbFrame)
		}
		if hb.GetLatestOffset() != histResp.GetEndOffset() {
			t.Fatalf("expected heartbeat latest_offset=%d, got %d", histResp.GetEndOffset(), hb.GetLatestOffset())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for WatchBackground heartbeat")
	}

	const live1 = "live-tail-chunk-1\n"
	const live2 = "live-tail-chunk-2\n"
	if err := mgr.AppendObservedLog(ctx, "sess_p0_1", "obs_p0_1", []byte(live1)); err != nil {
		t.Fatalf("AppendObservedLog live1: %v", err)
	}
	if err := mgr.AppendObservedLog(ctx, "sess_p0_1", "obs_p0_1", []byte(live2)); err != nil {
		t.Fatalf("AppendObservedLog live2: %v", err)
	}

	var gotLive strings.Builder
	var lastOff uint64
	timeout := time.After(2 * time.Second)
	for gotLive.Len() < len(live1)+len(live2) {
		select {
		case frame := <-stream.ch:
			if out := frame.GetPtyOutput(); out != nil {
				gotLive.Write(out.GetData())
				lastOff = frame.GetOffset()
			}
		case <-timeout:
			t.Fatalf("timed out waiting for live watch chunks; got %q", gotLive.String())
		}
	}
	if gotLive.String() != live1+live2 {
		t.Fatalf("watch live chunks mismatch: got %q want %q", gotLive.String(), live1+live2)
	}
	wantFinalOff := histResp.GetEndOffset() + uint64(len(live1)+len(live2))
	if lastOff != wantFinalOff {
		t.Fatalf("expected final frame offset %d, got %d", wantFinalOff, lastOff)
	}

	cancelWatch()
	<-watchDone
}

func TestLinkManagedTerminalToolCallPersistenceAndOwnership(t *testing.T) {
	ctx := context.Background()
	sup, err := supervisor.NewProcessSupervisor(t.TempDir(), "ep-p1-1")
	if err != nil {
		t.Fatalf("NewProcessSupervisor: %v", err)
	}
	sup.SetGracePeriod(150 * time.Millisecond)

	repo := newMemTaskRepo()
	logStore, err := NewTaskLogStore(TaskLogStoreOptions{BaseDir: t.TempDir()})
	if err != nil {
		t.Fatalf("NewTaskLogStore: %v", err)
	}
	pub := &recordingNoticePublisher{ch: make(chan *corev1.BackgroundTaskNotice, 16)}

	mgr := NewBackgroundManager(ManagerConfig{
		Supervisor:      sup,
		DaemonEpoch:     "ep-p1-1",
		NoticePublisher: pub,
	})
	mgr.SetRuntimeDeps(RuntimeDeps{Repo: repo, LogStore: logStore})
	mgr.SetPromoteDelayForTests(10 * time.Second)
	defer func() { _ = mgr.KillAll() }()

	// 编译期校验与 acp_client.go managedTerminalToolCallLinker 接口签名 100% 一致。
	var _ interface {
		LinkManagedTerminalToolCall(sessionID, terminalID, toolCallID string) error
	} = mgr

	// 1. 先晋升再关联 tool_call_id：同步更新内存、持久化仓储并发布通知；跨会话调用拒绝。
	termID, err := mgr.StartManagedCommand(ctx, contracts.ManagedCommandSpec{
		SessionID:     "sess_link_1",
		WorkspaceRoot: t.TempDir(),
		CWD:           t.TempDir(),
		Command:       "/bin/sh",
		Args:          []string{"-c", "sleep 30"},
		SourceEngine:  "acp",
		Title:         "ACP Server",
	})
	if err != nil {
		t.Fatalf("StartManagedCommand: %v", err)
	}
	defer func() { _ = mgr.ReleaseManagedCommand(ctx, "sess_link_1", termID) }()

	if err := mgr.PromoteManagedTerminal("sess_link_1", termID); err != nil {
		t.Fatalf("PromoteManagedTerminal: %v", err)
	}
	// 排空晋升通知。
	select {
	case <-pub.ch:
	case <-time.After(time.Second):
		t.Fatal("expected promotion notice")
	}

	if err := mgr.LinkManagedTerminalToolCall("sess_intruder", termID, "tc_hijack"); !errors.Is(err, contracts.ErrPermissionDenied) {
		t.Fatalf("expected ErrPermissionDenied on cross-session link, got %v", err)
	}
	if err := mgr.LinkManagedTerminalToolCall("sess_link_1", "term_missing", "tc_404"); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("expected ErrNotFound on unknown terminal, got %v", err)
	}

	if err := mgr.LinkManagedTerminalToolCall("sess_link_1", termID, "tc_acp_42"); err != nil {
		t.Fatalf("LinkManagedTerminalToolCall: %v", err)
	}

	listed, err := mgr.ListBackgroundTasks(ctx, &corev1.ListBackgroundTasksRequest{SessionId: "sess_link_1"})
	if err != nil {
		t.Fatalf("ListBackgroundTasks: %v", err)
	}
	if len(listed.GetTasks()) != 1 || listed.GetTasks()[0].GetToolCallId() != "tc_acp_42" {
		t.Fatalf("expected in-memory tool_call_id=tc_acp_42, got %+v", listed.GetTasks())
	}

	persisted, _, err := repo.GetBackgroundTask(ctx, termID)
	if err != nil || persisted.GetToolCallId() != "tc_acp_42" {
		t.Fatalf("expected persisted tool_call_id=tc_acp_42, got rec=%+v err=%v", persisted, err)
	}

	select {
	case notice := <-pub.ch:
		if notice.GetTaskId() != termID {
			t.Fatalf("expected notice for %s, got %+v", termID, notice)
		}
	case <-time.After(time.Second):
		t.Fatal("expected BackgroundTaskNotice after LinkManagedTerminalToolCall on promoted terminal")
	}

	// 2. 晋升前关联：仅在内存登记不提前落盘，待晋升后随元数据一并落盘。
	preTermID, err := mgr.StartManagedCommand(ctx, contracts.ManagedCommandSpec{
		SessionID:     "sess_link_2",
		WorkspaceRoot: t.TempDir(),
		CWD:           t.TempDir(),
		Command:       "/bin/sh",
		Args:          []string{"-c", "sleep 30"},
		SourceEngine:  "acp",
	})
	if err != nil {
		t.Fatalf("StartManagedCommand pre-promote: %v", err)
	}
	defer func() { _ = mgr.ReleaseManagedCommand(ctx, "sess_link_2", preTermID) }()

	if err := mgr.LinkManagedTerminalToolCall("sess_link_2", preTermID, "tc_pre_9"); err != nil {
		t.Fatalf("LinkManagedTerminalToolCall pre-promote: %v", err)
	}
	if _, _, err := repo.GetBackgroundTask(ctx, preTermID); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("expected unpromoted terminal not persisted yet, got err=%v", err)
	}
	if err := mgr.PromoteManagedTerminal("sess_link_2", preTermID); err != nil {
		t.Fatalf("PromoteManagedTerminal preTermID: %v", err)
	}
	preRec, _, err := repo.GetBackgroundTask(ctx, preTermID)
	if err != nil || preRec.GetToolCallId() != "tc_pre_9" {
		t.Fatalf("expected pre-linked tool_call_id=tc_pre_9 persisted on promote, got rec=%+v err=%v", preRec, err)
	}
}

func TestTaskLogWriterRollingTruncationPersistsImmediately(t *testing.T) {
	ctx := context.Background()
	repo := newMemTaskRepo()
	logStore, err := NewTaskLogStore(TaskLogStoreOptions{
		BaseDir:         t.TempDir(),
		MaxTaskBytes:    120,
		RetainTaskBytes: 60,
	})
	if err != nil {
		t.Fatalf("NewTaskLogStore: %v", err)
	}

	mgr := NewBackgroundManager(ManagerConfig{DaemonEpoch: "ep-p1-3"})
	mgr.SetRuntimeDeps(RuntimeDeps{Repo: repo, LogStore: logStore})
	defer func() { _ = mgr.KillAll() }()

	if _, err := mgr.RecordObservedTask(ctx, &corev1.BackgroundTaskSummary{
		TaskId:    "obs_trunc_1",
		SessionId: "sess_trunc",
		Category:  corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND,
		Status:    corev1.TaskStatus_TASK_STATUS_RUNNING,
		Title:     "Rolling Writer",
	}); err != nil {
		t.Fatalf("RecordObservedTask: %v", err)
	}
	slot := mgr.getTask("obs_trunc_1")

	// 第一批写入 60 字节（未触发截断），因 lastPersist.IsZero() 立即落盘并启动 5s 节流窗口。
	if err := mgr.AppendObservedLog(ctx, "sess_trunc", "obs_trunc_1", []byte(strings.Repeat("a", 59)+"\n")); err != nil {
		t.Fatalf("AppendObservedLog batch 1: %v", err)
	}
	mgr.flushTaskLogWriter(ctx, slot)

	rec1, _, err := repo.GetBackgroundTask(ctx, "obs_trunc_1")
	if err != nil || rec1.GetLogSizeBytes() != 60 || rec1.GetLogTruncated() {
		t.Fatalf("unexpected repo state after batch 1: rec=%+v err=%v", rec1, err)
	}

	// 紧接着在 5s 节流窗口内写入 80 字节（累计 140 > MaxTaskBytes=120 触发头部滚动截断）：
	// 无需等待 5 秒且任务仍在 RUNNING，SQLite 仓储必须立刻更新 log_size_bytes=140 与 is_log_truncated=true。
	if err := mgr.AppendObservedLog(ctx, "sess_trunc", "obs_trunc_1", []byte(strings.Repeat("b", 79)+"\n")); err != nil {
		t.Fatalf("AppendObservedLog batch 2: %v", err)
	}
	mgr.flushTaskLogWriter(ctx, slot)

	rec2, _, err := repo.GetBackgroundTask(ctx, "obs_trunc_1")
	if err != nil {
		t.Fatalf("repo.GetBackgroundTask after truncation: %v", err)
	}
	if rec2.GetLogSizeBytes() != 140 || !rec2.GetLogTruncated() {
		t.Fatalf("expected immediate persist on rolling truncation (size=140, truncated=true), got size=%d truncated=%v",
			rec2.GetLogSizeBytes(), rec2.GetLogTruncated())
	}

	// 再次触发第二次滚动截断（+80 字节 -> 累计 220），同样无需等待 5 秒立即刷新最新 log_size_bytes。
	if err := mgr.AppendObservedLog(ctx, "sess_trunc", "obs_trunc_1", []byte(strings.Repeat("c", 79)+"\n")); err != nil {
		t.Fatalf("AppendObservedLog batch 3: %v", err)
	}
	mgr.flushTaskLogWriter(ctx, slot)

	rec3, _, err := repo.GetBackgroundTask(ctx, "obs_trunc_1")
	if err != nil || rec3.GetLogSizeBytes() != 220 || !rec3.GetLogTruncated() {
		t.Fatalf("expected immediate persist on second rolling truncation (size=220, truncated=true), got rec=%+v err=%v", rec3, err)
	}
}

func TestSessionBackgroundSinkReconcileCountAndDelete(t *testing.T) {
	ctx := context.Background()
	repo := newMemTaskRepo()
	logDir := t.TempDir()
	logStore, err := NewTaskLogStore(TaskLogStoreOptions{BaseDir: logDir})
	if err != nil {
		t.Fatalf("NewTaskLogStore: %v", err)
	}

	mgr := NewBackgroundManager(ManagerConfig{DaemonEpoch: "ep-sink"})
	mgr.SetRuntimeDeps(RuntimeDeps{Repo: repo, LogStore: logStore})
	defer func() { _ = mgr.KillAll() }()

	_, _ = mgr.RecordObservedTask(ctx, &corev1.BackgroundTaskSummary{
		TaskId:    "ext_cmd_1",
		SessionId: "sess_life",
		Category:  corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND,
		Status:    corev1.TaskStatus_TASK_STATUS_RUNNING,
		Title:     "Watcher",
	})
	_, _ = mgr.RecordObservedTask(ctx, &corev1.BackgroundTaskSummary{
		TaskId:       "ext_timer_1",
		SessionId:    "sess_life",
		Category:     corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER,
		Status:       corev1.TaskStatus_TASK_STATUS_SCHEDULED,
		Title:        "Session Cron",
		ScheduleMeta: &corev1.TaskScheduleMeta{Kind: "cron", Durable: false},
	})
	_, _ = mgr.RecordObservedTask(ctx, &corev1.BackgroundTaskSummary{
		TaskId:       "durable_timer_1",
		SessionId:    "sess_life",
		Category:     corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER,
		Status:       corev1.TaskStatus_TASK_STATUS_SCHEDULED,
		Title:        "Durable Automation",
		ScheduleMeta: &corev1.TaskScheduleMeta{Kind: "cron", Durable: true, AutomationId: "a1"},
	})

	// CountLiveExternalTasks 仅统计存活外部命令、非持久定时与运行中 ACP 终端（不计入 durable 定时）。
	if got := mgr.CountLiveExternalTasks("sess_life"); got != 2 {
		t.Fatalf("expected CountLiveExternalTasks=2, got %d", got)
	}

	// AppendObservedEvent 写入时间线、脱敏并实时广播给 WatchBackground 订阅者。
	watchCtx, cancelWatch := context.WithCancel(ctx)
	stream := newFakeWatchStream(watchCtx)
	watchDone := make(chan error, 1)
	go func() {
		watchDone <- mgr.WatchBackground(&corev1.WatchBackgroundRequest{TaskId: "ext_timer_1"}, stream)
	}()
	// 等待订阅者完成注册。
	waitSubDeadline := time.Now().Add(time.Second)
	timerSlot := mgr.getTask("ext_timer_1")
	for time.Now().Before(waitSubDeadline) {
		timerSlot.mu.RLock()
		nSubs := len(timerSlot.subs)
		timerSlot.mu.RUnlock()
		if nSubs > 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	if err := mgr.AppendObservedEvent(ctx, "ext_timer_1", &corev1.TaskTimelineEvent{
		Kind:    "fired",
		Summary: "Triggered with VERDOR_MCP_TOKEN=secret_ev",
	}); err != nil {
		t.Fatalf("AppendObservedEvent: %v", err)
	}
	select {
	case frame := <-stream.ch:
		ev := frame.GetTaskTimelineEvent()
		if ev == nil || strings.Contains(ev.GetSummary(), "secret_ev") || !strings.Contains(ev.GetSummary(), "[REDACTED]") {
			t.Fatalf("unexpected streamed timeline event: %+v", frame)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for streamed TaskTimelineEvent")
	}
	cancelWatch()
	<-watchDone

	if err := mgr.AppendObservedLog(ctx, "sess_life", "ext_cmd_1", []byte("running...\n")); err != nil {
		t.Fatalf("AppendObservedLog: %v", err)
	}

	// ReconcileSessionHarnessClosed 将非持久外部任务收敛为 UNKNOWN，不影响 durable 任务。
	reconciled, err := mgr.ReconcileSessionHarnessClosed(ctx, "sess_life", "harness_closed")
	if err != nil {
		t.Fatalf("ReconcileSessionHarnessClosed: %v", err)
	}
	if len(reconciled) != 2 {
		t.Fatalf("expected 2 reconciled external tasks, got %d", len(reconciled))
	}
	for _, s := range reconciled {
		if s.GetStatus() != corev1.TaskStatus_TASK_STATUS_UNKNOWN || s.GetStatusReason() != "harness_closed" || s.GetCapabilities().GetCanRequestAgentStop() {
			t.Fatalf("unexpected reconciled summary: %+v", s)
		}
	}
	if got := mgr.CountLiveExternalTasks("sess_life"); got != 0 {
		t.Fatalf("expected CountLiveExternalTasks=0 after close reconcile, got %d", got)
	}
	durableTask := mgr.getTask("durable_timer_1")
	if durableTask.currentStatus() != corev1.TaskStatus_TASK_STATUS_SCHEDULED {
		t.Fatalf("durable timer should stay SCHEDULED, got %v", durableTask.currentStatus())
	}

	// DeleteSessionTasksAndLogs 彻底清理内存、SQLite 与 task-logs/<session_id>/ 目录。
	if err := mgr.DeleteSessionTasksAndLogs(ctx, "sess_life"); err != nil {
		t.Fatalf("DeleteSessionTasksAndLogs: %v", err)
	}
	if _, err := os.Stat(filepath.Join(logDir, "task-logs", "sess_life")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected session log dir cleaned on DeleteSessionTasksAndLogs, got err=%v", err)
	}
	remaining, err := mgr.ListSessionTasks(ctx, "sess_life", true, false)
	if err != nil || len(remaining) != 0 {
		t.Fatalf("expected 0 tasks after DeleteSessionTasksAndLogs, got len=%d err=%v", len(remaining), err)
	}
}

func TestDirectStopObservedClaudeAndUserStoppedPreservation(t *testing.T) {
	ctx := context.Background()
	repo := newMemTaskRepo()
	logStore, err := NewTaskLogStore(TaskLogStoreOptions{BaseDir: t.TempDir()})
	if err != nil {
		t.Fatalf("NewTaskLogStore: %v", err)
	}

	var (
		stoppedSession string
		stoppedEngine  string
		stoppedExtID   string
		hookEvents     []contracts.TaskUserStoppedEvent
	)

	mgr := NewBackgroundManager(ManagerConfig{DaemonEpoch: "ep-direct-stop"})
	mgr.SetRuntimeDeps(RuntimeDeps{
		Repo:     repo,
		LogStore: logStore,
		ExternalStopper: func(_ context.Context, sessionID, sourceEngine, externalTaskID string) error {
			stoppedSession = sessionID
			stoppedEngine = sourceEngine
			stoppedExtID = externalTaskID
			return nil
		},
		OnUserStopped: func(_ context.Context, ev contracts.TaskUserStoppedEvent) {
			hookEvents = append(hookEvents, ev)
		},
	})
	defer func() { _ = mgr.KillAll() }()

	// 1. 登记一条带 external_task_id 的 Claude Code 后台命令 -> 权威能力应开放直停且关闭对话引导停。
	claudeTask, err := mgr.RecordObservedTask(ctx, &corev1.BackgroundTaskSummary{
		TaskId:         "ext_claude_stop_1",
		SessionId:      "sess_stop_1",
		Category:       corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND,
		Status:         corev1.TaskStatus_TASK_STATUS_RUNNING,
		Title:          "Claude Dev Server",
		SourceEngine:   "claude-code",
		ExternalTaskId: "bg_claude_42",
		ToolCallId:     "tc_claude_42",
	})
	if err != nil {
		t.Fatalf("RecordObservedTask claude: %v", err)
	}
	if !claudeTask.GetCapabilities().GetCanStopDirectly() || claudeTask.GetCapabilities().GetCanRequestAgentStop() {
		t.Fatalf("expected claude task direct-stoppable, got %+v", claudeTask.GetCapabilities())
	}

	// 2. 同类 Codex 外部任务不具备协议原生单任务直停能力，继续保持 CanStopDirectly=false 并拒绝 KillTask。
	codexTask, err := mgr.RecordObservedTask(ctx, &corev1.BackgroundTaskSummary{
		TaskId:         "ext_codex_stop_1",
		SessionId:      "sess_stop_1",
		Category:       corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND,
		Status:         corev1.TaskStatus_TASK_STATUS_RUNNING,
		Title:          "Codex Runner",
		SourceEngine:   "codex",
		ExternalTaskId: "proc_99",
		ToolCallId:     "tc_codex_99",
	})
	if err != nil {
		t.Fatalf("RecordObservedTask codex: %v", err)
	}
	if codexTask.GetCapabilities().GetCanStopDirectly() || !codexTask.GetCapabilities().GetCanRequestAgentStop() {
		t.Fatalf("expected codex task non-directly-stoppable, got %+v", codexTask.GetCapabilities())
	}
	if _, err := mgr.ControlBackground(ctx, &corev1.ControlBackgroundRequest{
		TaskId: "ext_codex_stop_1",
		Action: &corev1.ControlBackgroundRequest_KillTask{KillTask: &corev1.KillTaskAction{}},
	}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition for codex direct kill, got %v", err)
	}

	// 3. 对 Claude 任务执行 KillTask -> 路由到 ExternalStopper，收敛为 CANCELLED + stopped_by_user 并触发 OnUserStopped。
	ctrlResp, err := mgr.ControlBackground(ctx, &corev1.ControlBackgroundRequest{
		TaskId: "ext_claude_stop_1",
		Action: &corev1.ControlBackgroundRequest_KillTask{KillTask: &corev1.KillTaskAction{}},
	})
	if err != nil || !ctrlResp.GetOk() {
		t.Fatalf("ControlBackground KillTask claude: resp=%+v err=%v", ctrlResp, err)
	}
	if stoppedSession != "sess_stop_1" || stoppedEngine != "claude-code" || stoppedExtID != "bg_claude_42" {
		t.Fatalf("unexpected ExternalStopper call: session=%q engine=%q ext=%q", stoppedSession, stoppedEngine, stoppedExtID)
	}
	if ctrlResp.GetTask().GetStatus() != corev1.TaskStatus_TASK_STATUS_CANCELLED || ctrlResp.GetTask().GetStatusReason() != "stopped_by_user" {
		t.Fatalf("unexpected stopped task summary: %+v", ctrlResp.GetTask())
	}
	if !mgr.IsToolCallUserStopped("sess_stop_1", "tc_claude_42") {
		t.Fatal("expected IsToolCallUserStopped=true after user direct stop")
	}
	if len(hookEvents) != 1 || hookEvents[0].Summary.GetToolCallId() != "tc_claude_42" {
		t.Fatalf("expected OnUserStopped hook fired once for tc_claude_42, got %+v", hookEvents)
	}

	// 4. 晚到的外部 task_notification(FAILED) 不得覆盖 stopped_by_user 或改坏状态。
	lateSummary, err := mgr.RecordObservedTask(ctx, &corev1.BackgroundTaskSummary{
		TaskId:         "ext_claude_stop_1",
		SessionId:      "sess_stop_1",
		Category:       corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND,
		Status:         corev1.TaskStatus_TASK_STATUS_FAILED,
		StatusReason:   "exit_137",
		SourceEngine:   "claude-code",
		ExternalTaskId: "bg_claude_42",
		ToolCallId:     "tc_claude_42",
	})
	if err != nil {
		t.Fatalf("late RecordObservedTask: %v", err)
	}
	if lateSummary.GetStatus() != corev1.TaskStatus_TASK_STATUS_CANCELLED || lateSummary.GetStatusReason() != "stopped_by_user" {
		t.Fatalf("late external update must preserve CANCELLED + stopped_by_user, got %+v", lateSummary)
	}

	// 5. ACP 托管终端直停也应产出 stopped_by_user 并触发 OnUserStopped 钩子。
	sup, err := supervisor.NewProcessSupervisor(t.TempDir(), "ep-acp-stop")
	if err != nil {
		t.Fatalf("NewProcessSupervisor: %v", err)
	}
	sup.SetGracePeriod(150 * time.Millisecond)
	mgr.supervisor = sup
	mgr.SetPromoteDelayForTests(10 * time.Second)

	termID, err := mgr.StartManagedCommand(ctx, contracts.ManagedCommandSpec{
		SessionID:     "sess_stop_1",
		WorkspaceRoot: t.TempDir(),
		CWD:           t.TempDir(),
		Command:       "/bin/sh",
		Args:          []string{"-c", "sleep 30"},
		SourceEngine:  "acp",
		ToolCallID:    "tc_acp_7",
		Title:         "ACP Sleep",
	})
	if err != nil {
		t.Fatalf("StartManagedCommand: %v", err)
	}
	if err := mgr.PromoteManagedTerminal("sess_stop_1", termID); err != nil {
		t.Fatalf("PromoteManagedTerminal: %v", err)
	}
	acpResp, err := mgr.ControlBackground(ctx, &corev1.ControlBackgroundRequest{
		TaskId: termID,
		Action: &corev1.ControlBackgroundRequest_KillTask{KillTask: &corev1.KillTaskAction{}},
	})
	if err != nil || !acpResp.GetOk() {
		t.Fatalf("ControlBackground KillTask acp: resp=%+v err=%v", acpResp, err)
	}
	if acpResp.GetTask().GetStatusReason() != "stopped_by_user" {
		t.Fatalf("expected ACP direct stop status_reason=stopped_by_user, got %q", acpResp.GetTask().GetStatusReason())
	}
	if !mgr.IsToolCallUserStopped("sess_stop_1", "tc_acp_7") {
		t.Fatal("expected ACP tc_acp_7 marked user stopped")
	}
	if len(hookEvents) != 2 || hookEvents[1].Summary.GetToolCallId() != "tc_acp_7" {
		t.Fatalf("expected second OnUserStopped hook for tc_acp_7, got %+v", hookEvents)
	}
}
