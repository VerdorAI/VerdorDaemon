package external

import (
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func newTestPiSessionForRetry(turnID string) *piSession {
	s := &piSession{
		events:       make(chan contracts.CanonicalEvent, 64),
		activeTurnID: turnID,
	}
	return s
}

func drainPiEvents(s *piSession) []contracts.CanonicalEvent {
	var out []contracts.CanonicalEvent
	for {
		select {
		case ev := <-s.events:
			out = append(out, ev)
		default:
			return out
		}
	}
}

func replayPiJSONL(s *piSession, lines []string) []contracts.CanonicalEvent {
	for _, line := range lines {
		s.handleStdoutLine([]byte(line))
	}
	return drainPiEvents(s)
}

func collectSettledEvents(events []contracts.CanonicalEvent) []contracts.CanonicalEvent {
	var settled []contracts.CanonicalEvent
	for _, ev := range events {
		if ev.Kind == contracts.CanonicalEventTurnSettled {
			settled = append(settled, ev)
		}
	}
	return settled
}

func TestBug0142PiAutoRetrySettlementMatrix(t *testing.T) {
	t.Run("single retry succeeds settles COMPLETED without stale error and emits retry notices", func(t *testing.T) {
		s := newTestPiSessionForRetry("turn-single-retry")
		// 确认在 message_end / agent_end / auto_retry_end 均不会提前结算
		preSettled := replayPiJSONL(s, []string{
			`{"type":"message_update","assistantMessageEvent":{"type":"error","error":"temporary 503"}}`,
			`{"type":"message_end","message":{"role":"assistant","stopReason":"error","errorMessage":"temporary 503"}}`,
			`{"type":"auto_retry_start","attempt":1,"maxAttempts":3,"errorMessage":"temporary 503"}`,
			`{"type":"agent_end","willRetry":true}`,
			`{"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":"回答完毕"}}`,
			`{"type":"message_end","message":{"role":"assistant","stopReason":"stop"}}`,
			`{"type":"auto_retry_end","success":true}`,
		})
		if got := collectSettledEvents(preSettled); len(got) != 0 {
			t.Fatalf("must not settle before agent_settled, got %+v", got)
		}

		// 仅有 agent_settled 触发唯一一次结算
		afterSettled := replayPiJSONL(s, []string{
			`{"type":"agent_settled","aborted":false}`,
		})
		settled := collectSettledEvents(afterSettled)
		if len(settled) != 1 {
			t.Fatalf("expected exactly 1 settled event, got %d: %+v", len(settled), settled)
		}
		if settled[0].TurnStatus != corev1.TurnStatus_TURN_STATUS_COMPLETED || settled[0].ErrorMessage != "" {
			t.Fatalf("expected COMPLETED with empty error, got status=%v err=%q", settled[0].TurnStatus, settled[0].ErrorMessage)
		}

		var sawRetryStart, sawRetrySuccess, sawAnswer bool
		for _, ev := range preSettled {
			if ev.Kind == contracts.CanonicalEventSystemNotice && ev.NoticeCode == "pi_auto_retry" {
				sawRetryStart = true
			}
			if ev.Kind == contracts.CanonicalEventSystemNotice && ev.NoticeCode == "pi_auto_retry_succeeded" {
				sawRetrySuccess = true
			}
			if ev.Kind == contracts.CanonicalEventTextDelta && ev.TextDelta == "回答完毕" {
				sawAnswer = true
			}
		}
		if !sawRetryStart || !sawRetrySuccess || !sawAnswer {
			t.Fatalf("expected diagnostic retry notices and answer text: start=%v success=%v answer=%v", sawRetryStart, sawRetrySuccess, sawAnswer)
		}
	})

	t.Run("multiple retries then toolUse then stop settles COMPLETED", func(t *testing.T) {
		s := newTestPiSessionForRetry("turn-multi-retry")
		events := replayPiJSONL(s, []string{
			`{"type":"message_end","message":{"role":"assistant","stopReason":"error","errorMessage":"503 first"}}`,
			`{"type":"auto_retry_start","attempt":1,"maxAttempts":3,"errorMessage":"503 first"}`,
			`{"type":"message_end","message":{"role":"assistant","stopReason":"error","errorMessage":"429 second"}}`,
			`{"type":"auto_retry_start","attempt":2,"maxAttempts":3,"errorMessage":"429 second"}`,
			`{"type":"message_end","message":{"role":"assistant","stopReason":"toolUse"}}`,
			`{"type":"auto_retry_end","success":true}`,
			`{"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":"最终完成"}}`,
			`{"type":"message_end","message":{"role":"assistant","stopReason":"stop"}}`,
			`{"type":"agent_settled","aborted":false}`,
		})
		settled := collectSettledEvents(events)
		if len(settled) != 1 || settled[0].TurnStatus != corev1.TurnStatus_TURN_STATUS_COMPLETED || settled[0].ErrorMessage != "" {
			t.Fatalf("expected single COMPLETED without error, got %+v", settled)
		}
	})

	t.Run("retry exhausted settles FAILED with finalError", func(t *testing.T) {
		s := newTestPiSessionForRetry("turn-exhausted")
		events := replayPiJSONL(s, []string{
			`{"type":"message_end","message":{"role":"assistant","stopReason":"error","errorMessage":"temporary 503"}}`,
			`{"type":"auto_retry_start","attempt":1,"maxAttempts":2,"errorMessage":"temporary 503"}`,
			`{"type":"message_end","message":{"role":"assistant","stopReason":"error","errorMessage":"still 503"}}`,
			`{"type":"auto_retry_end","success":false,"finalError":"retry exhausted"}`,
			`{"type":"agent_settled","aborted":false}`,
		})
		settled := collectSettledEvents(events)
		if len(settled) != 1 || settled[0].TurnStatus != corev1.TurnStatus_TURN_STATUS_FAILED || settled[0].ErrorMessage != "retry exhausted" {
			t.Fatalf("expected FAILED(retry exhausted), got %+v", settled)
		}
	})

	t.Run("partial text output followed by final error must still settle FAILED", func(t *testing.T) {
		s := newTestPiSessionForRetry("turn-partial-fail")
		events := replayPiJSONL(s, []string{
			`{"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":"已经输出一半"}}`,
			`{"type":"message_update","assistantMessageEvent":{"type":"error","error":"upstream stream broken"}}`,
			`{"type":"message_end","message":{"role":"assistant","stopReason":"error","errorMessage":"upstream stream broken"}}`,
			`{"type":"agent_settled","aborted":false}`,
		})
		settled := collectSettledEvents(events)
		if len(settled) != 1 || settled[0].TurnStatus != corev1.TurnStatus_TURN_STATUS_FAILED || settled[0].ErrorMessage != "upstream stream broken" {
			t.Fatalf("must not infer success from text_delta alone, got %+v", settled)
		}
	})

	t.Run("new error after successful retry must settle FAILED with new error", func(t *testing.T) {
		s := newTestPiSessionForRetry("turn-fail-after-retry")
		events := replayPiJSONL(s, []string{
			`{"type":"message_end","message":{"role":"assistant","stopReason":"error","errorMessage":"transient 503"}}`,
			`{"type":"auto_retry_start","attempt":1,"maxAttempts":3,"errorMessage":"transient 503"}`,
			`{"type":"message_end","message":{"role":"assistant","stopReason":"toolUse"}}`,
			`{"type":"auto_retry_end","success":true}`,
			`{"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":"继续执行后报错"}}`,
			`{"type":"message_update","assistantMessageEvent":{"type":"error","error":"context window exceeded"}}`,
			`{"type":"message_end","message":{"role":"assistant","stopReason":"error","errorMessage":"context window exceeded"}}`,
			`{"type":"agent_settled","aborted":false}`,
		})
		settled := collectSettledEvents(events)
		if len(settled) != 1 || settled[0].TurnStatus != corev1.TurnStatus_TURN_STATUS_FAILED || settled[0].ErrorMessage != "context window exceeded" {
			t.Fatalf("expected FAILED(context window exceeded), got %+v", settled)
		}
	})

	t.Run("user abort during or after retry settles ABORTED", func(t *testing.T) {
		s := newTestPiSessionForRetry("turn-aborted")
		events := replayPiJSONL(s, []string{
			`{"type":"message_end","message":{"role":"assistant","stopReason":"error","errorMessage":"temporary 503"}}`,
			`{"type":"auto_retry_start","attempt":1,"maxAttempts":3,"errorMessage":"temporary 503"}`,
			`{"type":"agent_settled","aborted":true}`,
		})
		settled := collectSettledEvents(events)
		if len(settled) != 1 || settled[0].TurnStatus != corev1.TurnStatus_TURN_STATUS_ABORTED || settled[0].ErrorMessage != "" {
			t.Fatalf("expected ABORTED with empty error, got %+v", settled)
		}
	})
}
