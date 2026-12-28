package background

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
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

	mgr.tasks["bg_running"] = &managedTask{
		id:            "bg_running",
		status:        corev1.TaskStatus_TASK_STATUS_RUNNING,
		updatedUnixMs: now - (2 * time.Hour).Milliseconds(),
		subs:          make(map[uint64]*backgroundSubscriber),
	}
	mgr.tasks["bg_scheduled"] = &managedTask{
		id:            "bg_scheduled",
		status:        corev1.TaskStatus_TASK_STATUS_SCHEDULED,
		updatedUnixMs: now - (2 * time.Hour).Milliseconds(),
		subs:          make(map[uint64]*backgroundSubscriber),
	}
	mgr.tasks["bg_watched"] = &managedTask{
		id:            "bg_watched",
		status:        corev1.TaskStatus_TASK_STATUS_EXITED,
		updatedUnixMs: now - (2 * time.Hour).Milliseconds(),
		subs:          map[uint64]*backgroundSubscriber{1: {}},
	}
	mgr.tasks["bg_expired"] = &managedTask{
		id:            "bg_expired",
		status:        corev1.TaskStatus_TASK_STATUS_EXITED,
		updatedUnixMs: now - (exitedTaskRetentionTTL + time.Minute).Milliseconds(),
		subs:          make(map[uint64]*backgroundSubscriber),
	}
	for i := 0; i < 40; i++ {
		id := fmt.Sprintf("bg_recent_%02d", i)
		mgr.tasks[id] = &managedTask{
			id:            id,
			status:        corev1.TaskStatus_TASK_STATUS_EXITED,
			updatedUnixMs: now - int64(40-i)*1000,
			subs:          make(map[uint64]*backgroundSubscriber),
		}
	}

	mgr.pruneExitedTasks(now)

	if mgr.tasks["bg_running"] == nil {
		t.Fatal("expected TASK_STATUS_RUNNING task to be preserved")
	}
	if mgr.tasks["bg_scheduled"] == nil {
		t.Fatal("expected TASK_STATUS_SCHEDULED task NOT to be evicted")
	}
	if mgr.tasks["bg_watched"] == nil {
		t.Fatal("expected watched exited task to be preserved")
	}
	if mgr.tasks["bg_expired"] != nil {
		t.Fatal("expected TTL-expired exited task to be evicted")
	}
	if mgr.tasks["bg_recent_00"] != nil || mgr.tasks["bg_recent_07"] != nil {
		t.Fatal("expected oldest exited tasks beyond retention cap to be evicted")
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
