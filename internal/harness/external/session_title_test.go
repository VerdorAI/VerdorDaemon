package external

import (
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
)

func TestSessionTitleNotifications(t *testing.T) {
	check := func(t *testing.T, events <-chan contracts.CanonicalEvent) {
		t.Helper()
		if len(events) != 1 {
			t.Fatalf("expected one title, got %d events", len(events))
		}
		if ev := <-events; ev.Kind != contracts.CanonicalEventSessionInfoUpdated || ev.SessionTitle != "标题" {
			t.Fatalf("unexpected event: %+v", ev)
		}
	}
	t.Run("codex", func(t *testing.T) {
		s := &codexSession{emitter: harness.NewEventEmitter(8)}
		s.emitter.SetExternalSessionID("a")
		for _, raw := range []string{`{"threadId":"b","threadName":"foreign"}`, `{"threadId":"a","threadName":null}`, `{"threadId":"a","threadName":" 标题 "}`} {
			s.handleServerNotification("thread/name/updated", []byte(raw))
		}
		check(t, s.emitter.Events())
	})
	t.Run("claude", func(t *testing.T) {
		s := &claudeSession{emitter: harness.NewEventEmitter(8)}
		s.emitter.SetExternalSessionID("a")
		s.handleInboundLine([]byte(`{"type":"system","subtype":"session_title_changed","session_id":"b","title":"foreign"}`))
		s.handleInboundLine([]byte(`{"type":"system","subtype":"session_title_changed","session_id":"a","parent_tool_use_id":"tool","title":"child"}`))
		s.handleInboundLine([]byte(`{"type":"system","subtype":"session_title_changed","session_id":"a","title":" 标题 "}`))
		check(t, s.emitter.Events())
	})
	t.Run("pi", func(t *testing.T) {
		s := &piSession{events: make(chan contracts.CanonicalEvent, 8)}
		s.handleStdoutLine([]byte(`{"type":"session_info_changed","name":" "}`))
		s.handleStdoutLine([]byte(`{"type":"session_info_changed","name":" 标题 "}`))
		check(t, s.events)
	})
}
