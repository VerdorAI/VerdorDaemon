package external

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestPiLiveToolTargets(t *testing.T) {
	s := &piSession{activeTurnID: "turn", events: make(chan contracts.CanonicalEvent, 16), toolStartTimes: make(map[string]time.Time)}
	update := func(raw string) {
		s.handleStdoutLine([]byte(`{"type":"message_update","assistantMessageEvent":` + raw + `}`))
	}
	want := func(id, name, input string) {
		t.Helper()
		select {
		case ev := <-s.events:
			if ev.Kind != contracts.CanonicalEventToolCallStarted || ev.TurnID != "turn" || ev.ToolCallID != id || ev.ToolName != name || ev.InputJSON != input {
				t.Fatalf("unexpected event: %+v", ev)
			}
		default:
			t.Fatalf("missing immediate event for %s: %s", id, input)
		}
	}
	update(`{"type":"toolcall_start","id":"a","toolName":"edit","contentIndex":1}`)
	update(`{"type":"toolcall_start","id":"b","toolName":"write","contentIndex":2}`)
	want("a", "edit", "{}")
	want("b", "write", "{}")
	update(`{"type":"toolcall_delta","contentIndex":1,"delta":"{\"nested\":{\"path\":\"wrong\"},\"path\":\"src/\\u4e"}`)
	update(`{"type":"toolcall_delta","contentIndex":2,"delta":"{\"path\":\"B.go\",\"content\":\""}`)
	want("b", "write", `{"path":"B.go"}`)
	update(`{"type":"toolcall_delta","contentIndex":1,"delta":"2d\\\"A.go"}`)
	if len(s.events) != 0 {
		t.Fatal("reported incomplete path")
	}
	update(`{"type":"toolcall_delta","contentIndex":1,"delta":"\""}`)
	want("a", "edit", `{"path":"src/中\"A.go"}`)
	update(`{"type":"toolcall_end","contentIndex":2,"toolCall":{"id":"b","name":"write","arguments":{"path":"B.go","content":"secret"}}}`)
	update(`{"type":"toolcall_end","contentIndex":1,"toolCall":{"id":"a","name":"edit","arguments":{"path":"C.go"}}}`)
	want("a", "edit", `{"path":"C.go"}`)
	update(`{"type":"toolcall_delta","contentIndex":1,"delta":"{\"path\":\"late\"}"}`)
	s.handleStdoutLine([]byte(`{"type":"tool_execution_start","toolCallId":"a","toolName":"edit","args":{"path":"C.go","edits":[]}}`))
	want("a", "edit", `{"path":"C.go","edits":[]}`)
	update(`{"type":"toolcall_end","contentIndex":3,"toolCall":{"id":"r","name":"read","arguments":{"path":"R"}}}`)
	want("r", "read", `{"path":"R"}`)
}

func TestPiLivePatchHeader(t *testing.T) {
	stream := piToolStream{name: "apply_patch"}
	if path := stream.appendArguments(`{"input":"*** Begin Patch\n*** Add File: new`); path != "" {
		t.Fatalf("incomplete header: %q", path)
	}
	if path := stream.appendArguments(`.go\n+package main`); path != "new.go" {
		t.Fatalf("complete header: %q", path)
	}
}

func TestPiLivePathAfterLargeBody(t *testing.T) {
	var stream piToolStream
	body, _ := json.Marshal(strings.Repeat(`{"path":"fake"}`, 10000))
	if got := stream.appendArguments(`{"content":` + string(body) + `,"file_path":"new.go"`); got != "new.go" {
		t.Fatalf("late target = %q", got)
	}
}
