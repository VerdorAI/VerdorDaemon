//go:build unix

package daemon

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc"
)

type fakeBgWatchStream struct {
	grpc.ServerStream
	ctx    context.Context
	mu     sync.Mutex
	chunks strings.Builder
	frames []*corev1.BackgroundServerFrame
	notify chan struct{}
}

func newFakeBgWatchStream(ctx context.Context) *fakeBgWatchStream {
	return &fakeBgWatchStream{
		ctx:    ctx,
		notify: make(chan struct{}, 16),
	}
}

func (f *fakeBgWatchStream) Context() context.Context { return f.ctx }

func (f *fakeBgWatchStream) Send(frame *corev1.BackgroundServerFrame) error {
	f.mu.Lock()
	f.frames = append(f.frames, frame)
	if out := frame.GetPtyOutput(); out != nil {
		f.chunks.Write(out.GetData())
	}
	f.mu.Unlock()
	select {
	case f.notify <- struct{}{}:
	default:
	}
	return nil
}

func (f *fakeBgWatchStream) output() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.chunks.String()
}

func TestSessionActor_WatchBackgroundImmediatelyAfterTaskUpdatedHasZeroNotFoundRace(t *testing.T) {
	ctx := context.Background()
	store, bgMgr, _ := openTestBgManagerAndStore(t, "ep-live-race")

	nowMs := time.Now().UnixMilli()
	rec := &contracts.SessionRecord{
		SessionID:     "sess_live_race",
		Title:         "Live Preview Race",
		WorkspaceRoot: t.TempDir(),
		EffectiveCWD:  t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		ProviderID:    "antigravity",
		ActiveTurnID:  "turn-1",
		TurnStatus:    corev1.TurnStatus_TURN_STATUS_RUNNING,
		CreatedUnixMs: nowMs,
		UpdatedUnixMs: nowMs,
	}
	if err := store.CreateSession(ctx, rec); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	h := newMockHarnessSession(corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, &corev1.HarnessCapabilities{
		SupportsStreaming: true,
	})
	actor := NewSessionActor(SessionActorConfig{
		Session:        rec,
		Harness:        h,
		Store:          store,
		BackgroundSink: bgMgr,
		DaemonEpoch:    "ep-live-race",
	})
	t.Cleanup(func() { _ = actor.Close(context.Background()) })

	watchCtx, cancelWatch := context.WithCancel(withClient(ctx, "desktop", "cli-live"))
	defer cancelWatch()
	sessStream := newFakeSessionStream(watchCtx, false)
	sessWatchDone := make(chan error, 1)
	go func() {
		sessWatchDone <- actor.WatchSession(0, sessStream)
	}()

	select {
	case f := <-sessStream.recvCh:
		if f.GetWatchAttached() == nil {
			t.Fatalf("expected WatchAttached first, got %+v", f)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for WatchAttached")
	}

	// 发射运行中任务更新 + 初始日志分片。
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventBackgroundTaskUpdated,
		TurnID:          "turn-1",
		TimestampUnixMs: nowMs + 10,
		BackgroundTask: &corev1.BackgroundTaskSummary{
			TaskId:       "ext_live_race_1",
			Category:     corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND,
			Status:       corev1.TaskStatus_TASK_STATUS_RUNNING,
			Title:        "Live Build",
			Command:      "pnpm build",
			SourceEngine: "antigravity",
		},
	}
	h.events <- contracts.CanonicalEvent{
		Kind:                   contracts.CanonicalEventBackgroundTaskLogChunk,
		TurnID:                 "turn-1",
		BackgroundTaskID:       "ext_live_race_1",
		BackgroundTaskLogChunk: []byte("live chunk 1\n"),
	}

	// 收到 BackgroundTaskUpdated 的同一瞬间立刻发起 WatchBackground（零 sleep）：
	// 绝不可因 RecordObservedTask 尚未执行而返回 NOT_FOUND。
	select {
	case f := <-sessStream.recvCh:
		if f.GetBackgroundTaskUpdated().GetTaskId() != "ext_live_race_1" {
			t.Fatalf("unexpected frame: %+v", f)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for BackgroundTaskUpdated")
	}

	bgCtx, cancelBg := context.WithCancel(withClient(ctx, "desktop", "cli-live"))
	defer cancelBg()
	bgStream := newFakeBgWatchStream(bgCtx)
	bgErrCh := make(chan error, 1)
	go func() {
		bgErrCh <- bgMgr.WatchBackground(&corev1.WatchBackgroundRequest{
			TaskId:      "ext_live_race_1",
			AfterOffset: 0,
		}, bgStream)
	}()

	// 任务仍处于 RUNNING 时，再推入第二块实时日志，验证客户端实时收到两段输出而无需等任务结束。
	h.events <- contracts.CanonicalEvent{
		Kind:                   contracts.CanonicalEventBackgroundTaskLogChunk,
		TurnID:                 "turn-1",
		BackgroundTaskID:       "ext_live_race_1",
		BackgroundTaskLogChunk: []byte("live chunk 2\n"),
	}

	waitBgCondition(t, 2*time.Second, "live chunks delivered before completion", func() bool {
		select {
		case err := <-bgErrCh:
			t.Fatalf("WatchBackground exited prematurely (possible NOT_FOUND race): %v", err)
		default:
		}
		out := bgStream.output()
		return strings.Contains(out, "live chunk 1\n") && strings.Contains(out, "live chunk 2\n")
	})

	cancelBg()
	<-bgErrCh
	cancelWatch()
	<-sessWatchDone
}
