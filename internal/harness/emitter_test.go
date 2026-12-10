package harness_test

import (
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
)

func TestEventEmitter_ConcurrentEmitAndClose_FullBufferNoDeadlockOrPanic(t *testing.T) {
	em := harness.NewEventEmitter(4)
	em.SetExternalSessionID("ext-race")
	em.BeginTurn("turn-race")

	const (
		writers = 32
		closers = 100
	)

	var writeWG sync.WaitGroup
	writeWG.Add(writers)
	for i := 0; i < writers; i++ {
		go func(id int) {
			defer writeWG.Done()
			for j := 0; j < 200; j++ {
				em.EmitText("item", "chunk")
				if id%2 == 0 {
					em.EmitNotice("info", "tick", "msg")
				}
			}
		}(i)
	}

	// 短暂让写协程把容量为 4 的缓冲打满并进入阻塞等待态，再触发并发 Close。
	time.Sleep(5 * time.Millisecond)

	var closeWG sync.WaitGroup
	closeWG.Add(closers)
	for i := 0; i < closers; i++ {
		go func() {
			defer closeWG.Done()
			em.Close()
		}()
	}

	done := make(chan struct{})
	go func() {
		writeWG.Wait()
		closeWG.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("deadlock detected while concurrently emitting into full buffer and closing EventEmitter")
	}

	if !em.Closed() {
		t.Fatal("expected EventEmitter.Closed() == true after Close")
	}
	select {
	case <-em.ClosedChan():
	default:
		t.Fatal("expected ClosedChan() to be closed")
	}

	// 关闭后继续发射不应 panic 或阻塞，且通道必须可自然排空结束。
	em.EmitText("late", "ignored")
	em.EmitSettled(corev1.TurnStatus_TURN_STATUS_COMPLETED, "")
	for range em.Events() {
	}
}

func TestEventEmitter_ScopedTextDedupAndTurnSettledIdempotency(t *testing.T) {
	em := harness.NewEventEmitter(32)
	em.SetExternalSessionID("ext-1")
	em.BeginTurn("turn-1")

	sub := em.WithSubagent("sub_1")
	sub.EmitText("sub-item", "substream-delta")
	sub.EmitFinalTextIfEmpty("sub-item", "substream-full-should-skip")

	// 子代理流发过文本，绝不能误吞父主对话流的 EmitFinalTextIfEmpty。
	em.EmitFinalTextIfEmpty("parent-item", "parent-full-text")
	// 父流刚刚已经补发过文本，再次补发应被跳过。
	em.EmitFinalTextIfEmpty("parent-item", "parent-duplicate-should-skip")

	// 显式扩展字段（如 LinkedSubagentID、RecognitionTier）必须原样保留。
	em.Emit(contracts.CanonicalEvent{
		Kind:             contracts.CanonicalEventToolCallStarted,
		ToolCallID:       "tc-1",
		ToolName:         "Agent",
		LinkedSubagentID: "sub_1",
		RecognitionTier:  "acp_native",
	})

	// 单回合 EmitSettled 必须严格幂等只发射一次。
	em.EmitSettled(corev1.TurnStatus_TURN_STATUS_COMPLETED, "")
	em.EmitSettled(corev1.TurnStatus_TURN_STATUS_FAILED, "duplicate-should-skip")

	// 开启下一回合后，流式防重表与结算幂等标志应重置。
	em.BeginTurn("turn-2")
	em.EmitText("p2", "delta-1")
	em.EmitFinalTextIfEmpty("p2", "full-2-should-skip")
	em.EmitSettled(corev1.TurnStatus_TURN_STATUS_COMPLETED, "")
	em.Close()

	var events []contracts.CanonicalEvent
	for ev := range em.Events() {
		events = append(events, ev)
	}

	if len(events) != 6 {
		t.Fatalf("expected 6 emitted events, got %d: %+v", len(events), events)
	}

	// 1. 子代理流文本增量（自动注入 SubagentID、TurnID、ExternalSessionID 与时间戳）
	if events[0].Kind != contracts.CanonicalEventTextDelta || events[0].SubagentID != "sub_1" || events[0].TextDelta != "substream-delta" {
		t.Fatalf("unexpected event[0]: %+v", events[0])
	}
	if events[0].TurnID != "turn-1" || events[0].ExternalSessionID != "ext-1" || events[0].TimestampUnixMs == 0 {
		t.Fatalf("expected metadata auto-populated on event[0], got %+v", events[0])
	}

	// 2. 父主对话流成功补发整段文本（未受 sub_1 影响）
	if events[1].Kind != contracts.CanonicalEventTextDelta || events[1].SubagentID != "" || events[1].TextDelta != "parent-full-text" {
		t.Fatalf("unexpected event[1]: %+v", events[1])
	}

	// 3. 扩展字段透传保持原样
	if events[2].Kind != contracts.CanonicalEventToolCallStarted || events[2].LinkedSubagentID != "sub_1" || events[2].RecognitionTier != "acp_native" {
		t.Fatalf("expected extended fields preserved on event[2], got %+v", events[2])
	}

	// 4. turn-1 仅有一条结算事件
	if events[3].Kind != contracts.CanonicalEventTurnSettled || events[3].TurnID != "turn-1" || events[3].TurnStatus != corev1.TurnStatus_TURN_STATUS_COMPLETED {
		t.Fatalf("unexpected event[3]: %+v", events[3])
	}

	// 5. turn-2 流式增量
	if events[4].Kind != contracts.CanonicalEventTextDelta || events[4].TurnID != "turn-2" || events[4].TextDelta != "delta-1" {
		t.Fatalf("unexpected event[4]: %+v", events[4])
	}

	// 6. turn-2 结算事件
	if events[5].Kind != contracts.CanonicalEventTurnSettled || events[5].TurnID != "turn-2" || events[5].TurnStatus != corev1.TurnStatus_TURN_STATUS_COMPLETED {
		t.Fatalf("unexpected event[5]: %+v", events[5])
	}
}
