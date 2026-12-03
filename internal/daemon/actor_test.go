//go:build unix

package daemon

import (
	"context"
	"fmt"
	"testing"
	"time"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestSlowConsumerBackpressureCircuitBreaker(t *testing.T) {
	store := newMemStore()
	var hSess *mockHarnessSession
	provider := &mockHarnessProvider{
		factory: func(opts contracts.OpenSessionOptions) *mockHarnessSession {
			hSess = newMockHarnessSession(opts.HarnessKind, &corev1.HarnessCapabilities{SupportsStreaming: true})
			return hSess
		},
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:             store,
		Harnesses:         provider,
		DaemonEpoch:       "epoch-slow-1",
		HeartbeatInterval: 30 * time.Second,
		SubscriberBufSize: SessionSubscriberQueueSize, // 256 帧有界缓冲
	})
	defer func() { _ = pool.Close(context.Background()) }()

	resp, err := pool.CreateSession(context.Background(), &corev1.CreateSessionRequest{
		WorkspaceRoot: t.TempDir(),
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sid := resp.GetSession().GetSessionId()

	// 3 个订阅者：s1 与 s2 正常消费，s3 故意阻塞模拟慢消费者。
	ctx1, c1 := context.WithCancel(withClient(context.Background(), "cli", "healthy-1"))
	defer c1()
	ctx2, c2 := context.WithCancel(withClient(context.Background(), "desktop", "healthy-2"))
	defer c2()
	ctx3, c3 := context.WithCancel(withClient(context.Background(), "web", "slow-3"))
	defer c3()

	s1 := newFakeSessionStream(ctx1, false)
	s2 := newFakeSessionStream(ctx2, false)
	s3 := newFakeSessionStream(ctx3, true) // 收到首个非附着帧时阻塞

	errCh3 := make(chan error, 1)
	go func() { _ = pool.WatchSession(&corev1.WatchSessionRequest{SessionId: sid}, s1) }()
	go func() { _ = pool.WatchSession(&corev1.WatchSessionRequest{SessionId: sid}, s2) }()
	go func() { errCh3 <- pool.WatchSession(&corev1.WatchSessionRequest{SessionId: sid}, s3) }()

	for _, st := range []*fakeSessionStream{s1, s2, s3} {
		select {
		case f := <-st.recvCh:
			if f.GetWatchAttached() == nil {
				t.Fatalf("expected WatchAttached")
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timeout waiting WatchAttached")
		}
	}

	// 突发灌入 320 帧（超过 256 帧缓冲容量）触发 s3 背压断路。
	const totalFrames = 320
	for i := 0; i < totalFrames; i++ {
		hSess.events <- contracts.CanonicalEvent{
			Kind:      contracts.CanonicalEventTextDelta,
			TurnID:    "t1",
			ItemID:    "item-1",
			TextDelta: fmt.Sprintf("chunk-%d", i),
		}
	}

	// 两个健康订阅者均应无阻塞地接收全部 320 帧且序列号严格单调递增。
	for idx, st := range []*fakeSessionStream{s1, s2} {
		var prevSeq uint64
		for i := 0; i < totalFrames; i++ {
			select {
			case f := <-st.recvCh:
				if f.GetTextDelta() == nil {
					t.Fatalf("healthy-%d frame %d expected TextDelta, got %T", idx+1, i, f.Event)
				}
				if f.GetSeq() <= prevSeq {
					t.Fatalf("healthy-%d non-monotonic seq: prev=%d cur=%d", idx+1, prevSeq, f.GetSeq())
				}
				prevSeq = f.GetSeq()
			case <-time.After(4 * time.Second):
				t.Fatalf("healthy-%d stalled at frame %d/%d", idx+1, i, totalFrames)
			}
		}
	}

	// 解除慢消费者 s3 阻塞，使其写协程接收 StreamGapEvent 并以 ResourceExhausted 退出。
	close(s3.blockCh)

	select {
	case err3 := <-errCh3:
		if status.Code(err3) != codes.ResourceExhausted {
			t.Fatalf("expected slow consumer exit with codes.ResourceExhausted, got %v", err3)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timeout waiting slow consumer circuit-breaker exit")
	}

	s3.mu.Lock()
	sawGap := false
	for _, f := range s3.frames {
		if f.GetStreamGap() != nil {
			sawGap = true
			if f.GetStreamGap().GetLatestSeq() == 0 {
				t.Fatalf("expected StreamGapEvent with non-zero LatestSeq, got %+v", f.GetStreamGap())
			}
		}
	}
	s3.mu.Unlock()
	if !sawGap {
		t.Fatal("expected slow consumer to receive StreamGapEvent before disconnect")
	}
}

func TestHonestDegradationReturnsUnimplemented(t *testing.T) {
	store := newMemStore()
	provider := &mockHarnessProvider{
		factory: func(opts contracts.OpenSessionOptions) *mockHarnessSession {
			// 构造不支持 Steer、FollowUp 与 CheckpointUndo 的外部 Harness 替身。
			return newMockHarnessSession(opts.HarnessKind, &corev1.HarnessCapabilities{
				SupportsSteer:          false,
				SupportsFollowUp:       false,
				SupportsCheckpointUndo: false,
			})
		},
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:       store,
		Harnesses:   provider,
		DaemonEpoch: "epoch-degrade-1",
	})
	defer func() { _ = pool.Close(context.Background()) }()

	resp, err := pool.CreateSession(context.Background(), &corev1.CreateSessionRequest{
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sid := resp.GetSession().GetSessionId()

	_, err = pool.SendSessionCommand(context.Background(), &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "steer-1",
		Command: &corev1.SendSessionCommandRequest_Steer{
			Steer: &corev1.SteerCommand{Text: "change plan"},
		},
	})
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("expected codes.Unimplemented for Steer, got %v", err)
	}

	_, err = pool.SendSessionCommand(context.Background(), &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "followup-1",
		Command: &corev1.SendSessionCommandRequest_FollowUp{
			FollowUp: &corev1.FollowUpCommand{Text: "next task"},
		},
	})
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("expected codes.Unimplemented for FollowUp, got %v", err)
	}

	_, err = pool.SendSessionCommand(context.Background(), &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "undo-1",
		Command: &corev1.SendSessionCommandRequest_SlashCommand{
			SlashCommand: &corev1.SlashCommand{Name: "/undo"},
		},
	})
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("expected codes.Unimplemented for /undo, got %v", err)
	}

	// /status 命令仍应正常工作并广播 SlashCommandOutputEvent。
	ack, err := pool.SendSessionCommand(context.Background(), &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "status-1",
		Command: &corev1.SendSessionCommandRequest_SlashCommand{
			SlashCommand: &corev1.SlashCommand{Name: "/status"},
		},
	})
	if err != nil || ack.GetStatus() != corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED {
		t.Fatalf("expected /status accepted, got ack=%+v err=%v", ack, err)
	}
}
