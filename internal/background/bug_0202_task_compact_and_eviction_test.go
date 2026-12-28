package background

import (
	"bytes"
	"context"
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/protobuf/proto"
)

type captureBackgroundStream struct {
	corev1.BackgroundService_WatchBackgroundServer
	ctx    context.Context
	frames []*corev1.BackgroundServerFrame
}

func (s *captureBackgroundStream) Context() context.Context { return s.ctx }
func (s *captureBackgroundStream) Send(frame *corev1.BackgroundServerFrame) error {
	s.frames = append(s.frames, frame)
	return nil
}

func TestBug0202RingCompactAndExitedTaskPruningProtectsScheduled(t *testing.T) {
	ring := NewByteRingBuffer(DefaultRingBufferBytes)
	payload := bytes.Repeat([]byte("A"), 200*1024)
	tailMarker := []byte("TAIL_END")
	ring.Write(payload)
	latest := ring.Write(tailMarker)

	// 退出后将 2 MiB 底层切片缩容至 64 KiB，保持 totalOffset 单调不变。
	ring.Compact(exitedTaskRingKeepBytes)
	if cap(ring.buf) > exitedTaskRingKeepBytes {
		t.Fatalf("expected compacted ring cap <= %d, got %d", exitedTaskRingKeepBytes, cap(ring.buf))
	}
	if ring.LatestOffset() != latest {
		t.Fatalf("expected latest offset %d preserved after Compact, got %d", latest, ring.LatestOffset())
	}
	data, endOff, truncated := ring.ReadSince(0)
	if endOff != latest || !truncated {
		t.Fatalf("expected truncated read up to %d, got endOff=%d truncated=%v", latest, endOff, truncated)
	}
	if len(data) != exitedTaskRingKeepBytes || !bytes.HasSuffix(data, tailMarker) {
		t.Fatalf("expected %d tail bytes ending with %q, got len=%d", exitedTaskRingKeepBytes, tailMarker, len(data))
	}

	// 空缓冲 Compact 直接释放底层切片。
	emptyRing := NewByteRingBuffer(DefaultRingBufferBytes)
	emptyRing.Compact(exitedTaskRingKeepBytes)
	if emptyRing.buf != nil {
		t.Fatalf("expected empty ring buffer to release backing slice on Compact")
	}

	// 测试 pruneExitedTasks：严格按 !IsTaskStatusActive 保护 RUNNING 与 SCHEDULED 任务不被误淘汰。
	mgr := NewBackgroundManager(ManagerConfig{})
	now := time.Now().UnixMilli()
	oldTs := now - (2 * time.Hour).Milliseconds()
	mgr.tasks["bg_running"] = &managedTask{id: "bg_running", status: corev1.TaskStatus_TASK_STATUS_RUNNING, updatedUnixMs: oldTs, subs: make(map[uint64]*backgroundSubscriber)}
	mgr.tasks["bg_scheduled"] = &managedTask{id: "bg_scheduled", status: corev1.TaskStatus_TASK_STATUS_SCHEDULED, updatedUnixMs: oldTs, subs: make(map[uint64]*backgroundSubscriber)}
	mgr.tasks["bg_watched"] = &managedTask{id: "bg_watched", status: corev1.TaskStatus_TASK_STATUS_EXITED, updatedUnixMs: oldTs, subs: map[uint64]*backgroundSubscriber{1: {}}}
	mgr.tasks["bg_expired"] = &managedTask{id: "bg_expired", status: corev1.TaskStatus_TASK_STATUS_EXITED, updatedUnixMs: now - (exitedTaskRetentionTTL + time.Minute).Milliseconds(), subs: make(map[uint64]*backgroundSubscriber)}
	for i := 0; i < 40; i++ {
		id := fmt.Sprintf("bg_recent_%02d", i)
		mgr.tasks[id] = &managedTask{id: id, status: corev1.TaskStatus_TASK_STATUS_EXITED, updatedUnixMs: now - int64(40-i)*1000, subs: make(map[uint64]*backgroundSubscriber)}
	}
	mgr.pruneExitedTasks(now)

	if mgr.tasks["bg_running"] == nil || mgr.tasks["bg_scheduled"] == nil || mgr.tasks["bg_watched"] == nil {
		t.Fatal("expected RUNNING, SCHEDULED, and watched exited tasks to be preserved")
	}
	if mgr.tasks["bg_expired"] != nil || mgr.tasks["bg_recent_00"] != nil || mgr.tasks["bg_recent_07"] != nil {
		t.Fatal("expected expired and overflow exited tasks to be evicted")
	}
	if mgr.tasks["bg_recent_08"] == nil || mgr.tasks["bg_recent_39"] == nil {
		t.Fatal("expected newest 32 exited tasks to be retained")
	}
}

func TestBug0202WatchBackgroundFallsBackToDiskLogAfterRingCompact(t *testing.T) {
	ctx := context.Background()
	logStore, err := NewTaskLogStore(TaskLogStoreOptions{BaseDir: t.TempDir()})
	if err != nil {
		t.Fatalf("NewTaskLogStore: %v", err)
	}
	mgr := NewBackgroundManager(ManagerConfig{})
	mgr.SetRuntimeDeps(RuntimeDeps{LogStore: logStore})

	// 构造一个 150 KiB（大于 64 KiB 缩容阈值但小于 256 KiB 默认历史尾窗）的观测任务日志。
	headMarker := []byte("HEAD_MARKER_0001\n")
	middle := bytes.Repeat([]byte("M"), 150*1024)
	tailMarker := []byte("\nTAIL_MARKER_9999")
	fullLog := make([]byte, 0, len(headMarker)+len(middle)+len(tailMarker))
	fullLog = append(fullLog, headMarker...)
	fullLog = append(fullLog, middle...)
	fullLog = append(fullLog, tailMarker...)

	taskID := "bg_obs_compact_disk"
	if _, err := mgr.RecordObservedTask(ctx, &corev1.BackgroundTaskSummary{
		TaskId:        taskID,
		SessionId:     "sess-disk",
		WorkspaceRoot: "/tmp/ws",
		Scope:         corev1.TaskScope_TASK_SCOPE_SESSION,
		Category:      corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND,
		LogFormat:     corev1.TaskLogFormat_TASK_LOG_FORMAT_ANSI_STREAM,
		Status:        corev1.TaskStatus_TASK_STATUS_RUNNING,
		Title:         "long task",
	}); err != nil {
		t.Fatalf("RecordObservedTask running: %v", err)
	}
	if err := mgr.AppendObservedLog(ctx, "sess-disk", taskID, fullLog); err != nil {
		t.Fatalf("AppendObservedLog: %v", err)
	}
	if _, err := mgr.RecordObservedTask(ctx, &corev1.BackgroundTaskSummary{
		TaskId:       taskID,
		SessionId:    "sess-disk",
		Status:       corev1.TaskStatus_TASK_STATUS_EXITED,
		StatusReason: "done",
	}); err != nil {
		t.Fatalf("RecordObservedTask exited: %v", err)
	}

	task := mgr.getTask(taskID)
	if task == nil || task.ring == nil {
		t.Fatal("expected exited task retained in memory with compacted ring")
	}
	if cap(task.ring.buf) > exitedTaskRingKeepBytes {
		t.Fatalf("expected ring compacted to <= %d bytes, got %d", exitedTaskRingKeepBytes, cap(task.ring.buf))
	}

	// 1. afterOffset=0：内存环已被截断，WatchBackground 必须自动转走磁盘滚存完整回放全部 150+ KiB 日志。
	streamAll := &captureBackgroundStream{ctx: ctx}
	if err := mgr.WatchBackground(&corev1.WatchBackgroundRequest{
		TaskId:      taskID,
		AfterOffset: 0,
	}, streamAll); err != nil {
		t.Fatalf("WatchBackground(afterOffset=0): %v", err)
	}
	var gotAll bytes.Buffer
	sawTerminal := false
	for _, f := range streamAll.frames {
		if out := f.GetPtyOutput(); out != nil {
			gotAll.Write(out.GetData())
		}
		if st := f.GetTaskStateChanged(); st != nil && st.GetStatus() == corev1.TaskStatus_TASK_STATUS_EXITED {
			sawTerminal = true
		}
	}
	if !sawTerminal {
		t.Fatal("expected terminal TaskStateChanged frame")
	}
	if !bytes.Equal(gotAll.Bytes(), fullLog) {
		t.Fatalf("expected full disk replay (%d bytes), got %d bytes (headOk=%v tailOk=%v)",
			len(fullLog), gotAll.Len(), bytes.HasPrefix(gotAll.Bytes(), headMarker), bytes.HasSuffix(gotAll.Bytes(), tailMarker))
	}

	// 2. afterOffset=1000（早于 64 KiB 尾部窗口）：同样从磁盘精准续播 [1000..end]。
	const resumeAt = 1000
	streamResume := &captureBackgroundStream{ctx: ctx}
	if err := mgr.WatchBackground(&corev1.WatchBackgroundRequest{
		TaskId:      taskID,
		AfterOffset: resumeAt,
	}, streamResume); err != nil {
		t.Fatalf("WatchBackground(afterOffset=1000): %v", err)
	}
	var gotResume bytes.Buffer
	for _, f := range streamResume.frames {
		if out := f.GetPtyOutput(); out != nil {
			gotResume.Write(out.GetData())
		}
	}
	if !bytes.Equal(gotResume.Bytes(), fullLog[resumeAt:]) {
		t.Fatalf("expected exact disk replay from offset %d (%d bytes), got %d bytes",
			resumeAt, len(fullLog)-resumeAt, gotResume.Len())
	}
}

type bug0202TaskRepo struct {
	contracts.BackgroundTaskRepository
	mu       sync.Mutex
	tasks    map[string]*corev1.BackgroundTaskSummary
	logPaths map[string]string
}

func newBug0202TaskRepo() *bug0202TaskRepo {
	return &bug0202TaskRepo{tasks: make(map[string]*corev1.BackgroundTaskSummary), logPaths: make(map[string]string)}
}
func (r *bug0202TaskRepo) UpsertBackgroundTask(_ context.Context, rec *corev1.BackgroundTaskSummary, logRelPath, _ string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.tasks[rec.GetTaskId()] = proto.Clone(rec).(*corev1.BackgroundTaskSummary)
	if logRelPath != "" {
		r.logPaths[rec.GetTaskId()] = logRelPath
	}
	return nil
}
func (r *bug0202TaskRepo) GetBackgroundTask(_ context.Context, taskID string) (*corev1.BackgroundTaskSummary, string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	rec, ok := r.tasks[taskID]
	if !ok {
		return nil, "", contracts.ErrNotFound
	}
	return proto.Clone(rec).(*corev1.BackgroundTaskSummary), r.logPaths[taskID], nil
}
func (r *bug0202TaskRepo) PruneExcessBackgroundTasks(_ context.Context, _, _ string, _ int) ([]string, error) {
	return nil, nil
}

func TestBug0202EmptyRingCompactWriteAndExpiredObservedReload(t *testing.T) {
	// 1. 空环 Compact 后再次 Write 必须按需恢复容量且完整读回，非空环缩容后再写 >64 KiB 也须保序扩容。
	emptyRing := NewByteRingBuffer(DefaultRingBufferBytes)
	emptyRing.Compact(exitedTaskRingKeepBytes)
	if emptyRing.buf != nil || emptyRing.capacity != 0 {
		t.Fatalf("expected empty ring released on Compact, got len=%d cap=%d", len(emptyRing.buf), emptyRing.capacity)
	}
	firstWrite := []byte("recovered-after-empty-compact\n")
	endOff := emptyRing.Write(firstWrite)
	if got, readEnd, trunc := emptyRing.ReadSince(0); readEnd != endOff || trunc || !bytes.Equal(got, firstWrite) {
		t.Fatalf("empty-compact recovery failed: got=%q end=%d want=%d trunc=%v", got, readEnd, endOff, trunc)
	}
	growRing := NewByteRingBuffer(DefaultRingBufferBytes)
	seed, extra := bytes.Repeat([]byte("S"), 100*1024), bytes.Repeat([]byte("N"), 90*1024)
	growRing.Write(seed)
	growRing.Compact(exitedTaskRingKeepBytes)
	finalOff := growRing.Write(extra)
	if readBack, readEnd, trunc := growRing.ReadSince(uint64(len(seed) - exitedTaskRingKeepBytes)); readEnd != finalOff || trunc || len(readBack) != exitedTaskRingKeepBytes+len(extra) {
		t.Fatalf("compacted ring regrowth failed: len=%d want=%d trunc=%v", len(readBack), exitedTaskRingKeepBytes+len(extra), trunc)
	}

	// 2. AppendObservedLog 回载 >30 分钟老终态任务不自驱逐（不报 ErrNotFound），并追加落盘。
	ctx := context.Background()
	logStore, err := NewTaskLogStore(TaskLogStoreOptions{BaseDir: t.TempDir()})
	if err != nil {
		t.Fatalf("NewTaskLogStore: %v", err)
	}
	repo := newBug0202TaskRepo()
	mgr := NewBackgroundManager(ManagerConfig{})
	mgr.SetRuntimeDeps(RuntimeDeps{Repo: repo, LogStore: logStore})

	oldTaskID := "obs_expired_30m"
	relPath, err := RelPathForTask("sess-old", "/tmp/ws", oldTaskID)
	if err != nil {
		t.Fatalf("RelPathForTask: %v", err)
	}
	oldChunk, lateChunk := []byte("historical-line-1\n"), []byte("late-reloaded-line-2\n")
	if _, err := logStore.Append(relPath, oldChunk); err != nil {
		t.Fatalf("seed disk log: %v", err)
	}
	expiredTs := time.Now().Add(-2 * time.Hour).UnixMilli()
	_ = repo.UpsertBackgroundTask(ctx, &corev1.BackgroundTaskSummary{
		TaskId: oldTaskID, SessionId: "sess-old", WorkspaceRoot: "/tmp/ws",
		Scope: corev1.TaskScope_TASK_SCOPE_SESSION, Category: corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND,
		LogFormat: corev1.TaskLogFormat_TASK_LOG_FORMAT_ANSI_STREAM, Status: corev1.TaskStatus_TASK_STATUS_EXITED,
		CreatedUnixMs: expiredTs, UpdatedUnixMs: expiredTs, LogSizeBytes: uint64(len(oldChunk)), StatusReason: "done",
	}, relPath, "epoch-prev")
	if err := mgr.AppendObservedLog(ctx, "sess-old", oldTaskID, lateChunk); err != nil {
		t.Fatalf("AppendObservedLog on >30m expired task failed: %v", err)
	}
	if mgr.getTask(oldTaskID) == nil {
		t.Fatal("expected reloaded historical task slot retained in memory")
	}
	wantCombined := append(append([]byte(nil), oldChunk...), lateChunk...)
	if diskBytes, _, _, _, _, rErr := logStore.ReadRange(relPath, uint64(len(wantCombined)), 0, DefaultHistoryTailBytes, 0, 0); rErr != nil || !bytes.Equal(diskBytes, wantCombined) {
		t.Fatalf("expected disk log %q, got %q err=%v", wantCombined, diskBytes, rErr)
	}

	// 3. 复用槽从终态切回活跃态后，已关闭 logWriter 须安全重开继续追加落盘。
	reopenID := "obs_reopen_writer"
	mustRecord := func(st corev1.TaskStatus) {
		t.Helper()
		if _, err := mgr.RecordObservedTask(ctx, &corev1.BackgroundTaskSummary{
			TaskId: reopenID, SessionId: "sess-reopen", WorkspaceRoot: "/tmp/ws", Status: st,
		}); err != nil {
			t.Fatalf("RecordObservedTask(%v): %v", st, err)
		}
	}
	mustRecord(corev1.TaskStatus_TASK_STATUS_RUNNING)
	if err := mgr.AppendObservedLog(ctx, "sess-reopen", reopenID, []byte("part1\n")); err != nil {
		t.Fatalf("AppendObservedLog part1: %v", err)
	}
	mustRecord(corev1.TaskStatus_TASK_STATUS_EXITED)
	mustRecord(corev1.TaskStatus_TASK_STATUS_RUNNING)
	if err := mgr.AppendObservedLog(ctx, "sess-reopen", reopenID, []byte("part2\n")); err != nil {
		t.Fatalf("AppendObservedLog part2: %v", err)
	}
	mustRecord(corev1.TaskStatus_TASK_STATUS_EXITED)
	reopenRel, _ := RelPathForTask("sess-reopen", "/tmp/ws", reopenID)
	if reopenDisk, _, _, _, _, rErr := logStore.ReadRange(reopenRel, 12, 0, DefaultHistoryTailBytes, 0, 0); rErr != nil || string(reopenDisk) != "part1\npart2\n" {
		t.Fatalf("expected reopened logWriter to append cleanly, got %q err=%v", reopenDisk, rErr)
	}
}

func TestBug0202ConcurrentWatchBackgroundAndExitCompactNoDataLoss(t *testing.T) {
	ctx := context.Background()
	logStore, err := NewTaskLogStore(TaskLogStoreOptions{BaseDir: t.TempDir()})
	if err != nil {
		t.Fatalf("NewTaskLogStore: %v", err)
	}
	mgr := NewBackgroundManager(ManagerConfig{})
	mgr.SetRuntimeDeps(RuntimeDeps{LogStore: logStore})

	head, body, tail := []byte("CONCURRENT_HEAD_0001\n"), bytes.Repeat([]byte("X"), 150*1024), []byte("\nCONCURRENT_TAIL_9999")
	fullLog := append(append(append([]byte(nil), head...), body...), tail...)

	for iter := 0; iter < 12; iter++ {
		taskID := fmt.Sprintf("bg_race_compact_%02d", iter)
		if _, err := mgr.RecordObservedTask(ctx, &corev1.BackgroundTaskSummary{
			TaskId: taskID, SessionId: "sess-race", WorkspaceRoot: "/tmp/ws",
			Status: corev1.TaskStatus_TASK_STATUS_RUNNING, Title: "concurrent exit watch",
		}); err != nil {
			t.Fatalf("iter %d RecordObservedTask running: %v", iter, err)
		}
		if err := mgr.AppendObservedLog(ctx, "sess-race", taskID, fullLog); err != nil {
			t.Fatalf("iter %d AppendObservedLog: %v", iter, err)
		}

		start := make(chan struct{})
		stream := &captureBackgroundStream{ctx: ctx}
		var wg sync.WaitGroup
		var watchErr, exitErr error
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			if iter%2 == 1 {
				runtime.Gosched()
			}
			_, exitErr = mgr.RecordObservedTask(ctx, &corev1.BackgroundTaskSummary{
				TaskId: taskID, SessionId: "sess-race", Status: corev1.TaskStatus_TASK_STATUS_EXITED, StatusReason: "completed",
			})
		}()
		go func() {
			defer wg.Done()
			<-start
			if iter%2 == 0 {
				runtime.Gosched()
			}
			watchErr = mgr.WatchBackground(&corev1.WatchBackgroundRequest{TaskId: taskID, AfterOffset: 0}, stream)
		}()
		close(start)
		wg.Wait()
		if exitErr != nil || watchErr != nil {
			t.Fatalf("iter %d errors: exitErr=%v watchErr=%v", iter, exitErr, watchErr)
		}

		var got bytes.Buffer
		var lastOutOff uint64
		sawTerminal := false
		for _, f := range stream.frames {
			if out := f.GetPtyOutput(); out != nil {
				if f.GetOffset() <= lastOutOff {
					t.Fatalf("iter %d non-monotonic output offset %d <= %d", iter, f.GetOffset(), lastOutOff)
				}
				lastOutOff = f.GetOffset()
				got.Write(out.GetData())
			}
			if st := f.GetTaskStateChanged(); st != nil && st.GetStatus() == corev1.TaskStatus_TASK_STATUS_EXITED {
				sawTerminal = true
			}
		}
		if !sawTerminal || !bytes.Equal(got.Bytes(), fullLog) {
			t.Fatalf("iter %d lost >64KiB output under concurrent Compact: got=%d want=%d terminal=%v headOk=%v tailOk=%v",
				iter, got.Len(), len(fullLog), sawTerminal, bytes.HasPrefix(got.Bytes(), head), bytes.HasSuffix(got.Bytes(), tail))
		}
	}
}
