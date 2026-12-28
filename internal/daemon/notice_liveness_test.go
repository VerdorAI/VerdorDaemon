package daemon

import (
	"context"
	"runtime"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type livenessNoticeStream struct {
	grpc.ServerStream
	ctx    context.Context
	frames chan *corev1.NoticeFrame
}

func (s *livenessNoticeStream) Context() context.Context { return s.ctx }

func (s *livenessNoticeStream) Send(frame *corev1.NoticeFrame) error {
	select {
	case s.frames <- frame:
		return nil
	case <-s.ctx.Done():
		return s.ctx.Err()
	}
}

func TestNoticeBusHeartbeatIntervalDefaults(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name  string
		input time.Duration
		want  time.Duration
	}{
		{name: "zero_falls_back_to_15s", input: 0, want: 15 * time.Second},
		{name: "negative_falls_back_to_15s", input: -5 * time.Second, want: 15 * time.Second},
		{name: "explicit_positive_preserved", input: 45 * time.Millisecond, want: 45 * time.Millisecond},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			bus := NewNoticeBus("epoch-liveness-default", tc.input)
			defer bus.Close()

			if bus.heartbeatInterval != tc.want {
				t.Fatalf("NewNoticeBus(epoch, %v).heartbeatInterval = %v, want %v", tc.input, bus.heartbeatInterval, tc.want)
			}
		})
	}
}

func TestNoticeBusWatchNoticesEmitsImmediateAndPeriodicHeartbeats(t *testing.T) {
	t.Parallel()

	const (
		wantEpoch = "epoch-liveness-periodic-0094"
		interval  = 35 * time.Millisecond
	)

	bus := NewNoticeBus(wantEpoch, interval)
	defer bus.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	stream := &livenessNoticeStream{
		ctx:    ctx,
		frames: make(chan *corev1.NoticeFrame, 16),
	}

	done := make(chan error, 1)
	startedAt := time.Now()
	go func() {
		done <- bus.WatchNotices(&corev1.WatchNoticesRequest{}, stream)
	}()

	// 1. 建连后应立即收到首帧 NoticeHeartbeat，且附带正确的 daemon_epoch 与初始恢复摘要。
	var first *corev1.NoticeFrame
	select {
	case first = <-stream.frames:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for immediate initial NoticeHeartbeat")
	}
	if first.GetNoticeId() != 0 {
		t.Fatalf("initial heartbeat notice_id = %d, want 0", first.GetNoticeId())
	}
	if first.GetTimestampUnixMs() <= 0 {
		t.Fatalf("initial heartbeat timestamp_unix_ms = %d, want > 0", first.GetTimestampUnixMs())
	}
	firstHB := first.GetHeartbeat()
	if firstHB == nil {
		t.Fatalf("expected initial NoticeHeartbeat frame, got %+v", first)
	}
	if firstHB.GetDaemonEpoch() != wantEpoch {
		t.Fatalf("initial heartbeat daemon_epoch = %q, want %q", firstHB.GetDaemonEpoch(), wantEpoch)
	}
	rec := firstHB.GetRecovery()
	if rec == nil || rec.GetDaemonEpoch() != wantEpoch || !rec.GetReplayComplete() || rec.GetSnapshotRequired() {
		t.Fatalf("unexpected initial heartbeat recovery metadata: %+v", rec)
	}

	// 2. 随后应按自定义周期持续下发携带相同 daemon_epoch 的周期心跳帧。
	const periodicCount = 3
	prevTs := first.GetTimestampUnixMs()
	periodicStart := time.Now()
	for i := 0; i < periodicCount; i++ {
		select {
		case frame := <-stream.frames:
			if frame.GetNoticeId() != 0 {
				t.Fatalf("periodic heartbeat #%d notice_id = %d, want 0", i+1, frame.GetNoticeId())
			}
			hb := frame.GetHeartbeat()
			if hb == nil {
				t.Fatalf("periodic frame #%d expected NoticeHeartbeat, got %+v", i+1, frame)
			}
			if hb.GetDaemonEpoch() != wantEpoch {
				t.Fatalf("periodic heartbeat #%d daemon_epoch = %q, want %q", i+1, hb.GetDaemonEpoch(), wantEpoch)
			}
			if frame.GetTimestampUnixMs() < prevTs {
				t.Fatalf("periodic heartbeat #%d timestamp regressed: got %d < prev %d", i+1, frame.GetTimestampUnixMs(), prevTs)
			}
			prevTs = frame.GetTimestampUnixMs()
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for periodic NoticeHeartbeat #%d (elapsed %v)", i+1, time.Since(startedAt))
		}
	}
	// 3 次周期心跳至少应经历约 2 个以上完整周期，防止误退化为无节流忙等发送。
	if elapsed := time.Since(periodicStart); elapsed < 2*interval {
		t.Fatalf("received %d periodic heartbeats too fast (%v < %v); expected ticker pacing at %v", periodicCount, elapsed, 2*interval, interval)
	}

	cancel()
	select {
	case err := <-done:
		if got := status.Code(err); got != codes.Canceled {
			t.Fatalf("WatchNotices exit code = %v (err=%v), want codes.Canceled", got, err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for WatchNotices to stop after cancel")
	}
}

func TestNoticeBusWatchNoticesCancelNoGoroutineLeak(t *testing.T) {
	// 本用例测量进程级 Goroutine 数量，不标记 t.Parallel() 以避免受并行测试干扰。
	const (
		subscriberCount = 16
		interval        = 20 * time.Millisecond
	)

	bus := NewNoticeBus("epoch-liveness-leak-check", interval)
	defer bus.Close()

	runtime.GC()
	runtime.Gosched()
	baseline := runtime.NumGoroutine()

	cancels := make([]context.CancelFunc, 0, subscriberCount)
	errCh := make(chan error, subscriberCount)
	var wg sync.WaitGroup

	for i := 0; i < subscriberCount; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		cancels = append(cancels, cancel)
		stream := &livenessNoticeStream{
			ctx:    ctx,
			frames: make(chan *corev1.NoticeFrame, 8),
		}

		wg.Add(1)
		go func(st *livenessNoticeStream) {
			defer wg.Done()
			errCh <- bus.WatchNotices(&corev1.WatchNoticesRequest{}, st)
		}(stream)

		select {
		case first := <-stream.frames:
			if first.GetHeartbeat() == nil {
				t.Fatalf("subscriber %d expected initial heartbeat, got %+v", i, first)
			}
		case <-time.After(2 * time.Second):
			for _, c := range cancels {
				c()
			}
			t.Fatalf("subscriber %d timed out waiting for initial heartbeat", i)
		}
	}

	bus.mu.RLock()
	activeBeforeCancel := len(bus.subs)
	bus.mu.RUnlock()
	if activeBeforeCancel != subscriberCount {
		t.Fatalf("active subscribers before cancel = %d, want %d", activeBeforeCancel, subscriberCount)
	}

	for _, cancel := range cancels {
		cancel()
	}

	waitDone := make(chan struct{})
	go func() {
		wg.Wait()
		close(waitDone)
	}()
	select {
	case <-waitDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for all canceled WatchNotices subscribers to exit")
	}

	close(errCh)
	for err := range errCh {
		if got := status.Code(err); got != codes.Canceled {
			t.Fatalf("canceled WatchNotices returned code %v (err=%v), want codes.Canceled", got, err)
		}
	}

	bus.mu.RLock()
	activeAfterCancel := len(bus.subs)
	bus.mu.RUnlock()
	if activeAfterCancel != 0 {
		t.Fatalf("active subscribers after cancel = %d, want 0", activeAfterCancel)
	}

	// 允许 Go runtime 瞬时后台调度协程微幅抖动（<= 2），若每个订阅者泄漏 goroutine 将立刻超过基线 +16。
	deadline := time.Now().Add(2 * time.Second)
	for {
		runtime.GC()
		runtime.Gosched()
		current := runtime.NumGoroutine()
		if current <= baseline+2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("possible goroutine leak after canceling %d WatchNotices streams: before=%d after=%d", subscriberCount, baseline, current)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
