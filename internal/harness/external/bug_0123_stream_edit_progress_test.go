package external

import (
	"testing"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
)

func TestAntigravityStreamToolStartAndEditProgress(t *testing.T) {
	now := time.UnixMilli(1_700_000_000_000)
	s := &antigravityStreamSession{
		events: make(chan contracts.CanonicalEvent, 16),
		activeTurn: &activeTurnState{
			id: "turn-agy-1",
		},
		toolArgTracker: harness.NewToolArgStreamTracker(harness.ToolArgStreamTrackerOptions{
			Now: func() time.Time { return now },
		}),
	}

	// 1. content_block_start 立即结束思考并占位。
	s.handleNDJSONLine([]byte(`{"type":"stream_event","event":{"type":"content_block_start","index":1,"content_block":{"type":"tool_use","id":"tc-agy-1","name":"write_to_file"}}}`))
	ev1 := <-s.events
	if ev1.Kind != contracts.CanonicalEventToolCallStarted || ev1.ToolCallID != "tc-agy-1" || ev1.InputJSON != "{}" {
		t.Fatalf("expected immediate placeholder ToolCallStarted, got %+v", ev1)
	}

	// 2. input_json_delta 解析出目标路径并在 >= 300ms 时发射 ToolEditProgress。
	now = now.Add(400 * time.Millisecond)
	s.handleNDJSONLine([]byte(`{"type":"stream_event","event":{"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"{\"TargetFile\":\"notes.md\",\"CodeContent\":\"# Title\\nBody line\\n\"}"}}}`))
	evPath := <-s.events
	if evPath.Kind != contracts.CanonicalEventToolCallStarted || evPath.InputJSON != `{"path":"notes.md"}` {
		t.Fatalf("expected path ToolCallStarted, got %+v", evPath)
	}
	evProg := <-s.events
	if evProg.Kind != contracts.CanonicalEventToolEditProgress || evProg.ToolEditProgress == nil {
		t.Fatalf("expected ToolEditProgress, got %+v", evProg)
	}
	if evProg.ToolEditProgress.TargetPath != "notes.md" || evProg.ToolEditProgress.AddedLines < 2 {
		t.Fatalf("unexpected progress payload: %+v", evProg.ToolEditProgress)
	}

	// 3. content_block_stop 清理在途流状态。
	s.handleNDJSONLine([]byte(`{"type":"stream_event","event":{"type":"content_block_stop","index":1}}}`))
}

func TestClaudeStreamToolStartProgressAndStartTimePreservation(t *testing.T) {
	now := time.UnixMilli(1_700_000_000_000)
	s := newClaudeSession(nil, claudeLaunchConfig{})
	s.activeTurnID = "turn-claude-1"
	s.emitter.BeginTurn("turn-claude-1")
	s.toolArgTracker = harness.NewToolArgStreamTracker(harness.ToolArgStreamTrackerOptions{
		Now: func() time.Time { return now },
	})

	// 1. content_block_start 发出占位。
	s.handleStreamEventFrame(claudeInboundFrame{
		Type: "stream_event",
		Event: &claudeStreamEventPayload{
			Type:  "content_block_start",
			Index: 0,
			ContentBlock: &claudeStreamContentInfo{
				Type: "tool_use",
				ID:   "tu-cl-1",
				Name: "Edit",
			},
		},
	})
	ev1 := <-s.Events()
	if ev1.Kind != contracts.CanonicalEventToolCallStarted || ev1.ToolCallID != "tu-cl-1" || ev1.ToolName != "Edit" {
		t.Fatalf("unexpected start event: %+v", ev1)
	}

	// 2. input_json_delta 超过 300ms 发射路径 + 进度。
	now = now.Add(450 * time.Millisecond)
	s.handleStreamEventFrame(claudeInboundFrame{
		Type: "stream_event",
		Event: &claudeStreamEventPayload{
			Type:  "content_block_delta",
			Index: 0,
			Delta: &claudeStreamDeltaInfo{
				Type:        "input_json_delta",
				PartialJSON: `{"file_path":"src/app.go","old_string":"old\n","new_string":"new1\nnew2\n"}`,
			},
		},
	})
	evPath := <-s.Events()
	if evPath.Kind != contracts.CanonicalEventToolCallStarted || evPath.InputJSON != `{"path":"src/app.go"}` {
		t.Fatalf("expected path ToolCallStarted, got %+v", evPath)
	}
	evProg := <-s.Events()
	if evProg.Kind != contracts.CanonicalEventToolEditProgress || evProg.ToolEditProgress == nil {
		t.Fatalf("expected ToolEditProgress, got %+v", evProg)
	}
	if evProg.ToolEditProgress.AddedLines < 2 || evProg.ToolEditProgress.RemovedLines < 1 {
		t.Fatalf("unexpected claude progress counts: %+v", evProg.ToolEditProgress)
	}

	// 3. handleAssistantFrame 收到完整 tool_use 时应保留更早的流式起始时间戳（而非覆写为 time.Now()）。
	s.handleAssistantFrame(claudeInboundFrame{
		Type: "assistant",
		Message: &claudeMessagePayload{
			ID: "msg-1",
			Content: []claudeContentBlock{{
				Type:  "tool_use",
				ID:    "tu-cl-1",
				Name:  "Edit",
				Input: []byte(`{"file_path":"src/app.go","old_string":"old\n","new_string":"new1\nnew2\n"}`),
			}},
		},
	})
	s.stateMu.Lock()
	savedStart := s.toolStartTimes["tu-cl-1"]
	s.stateMu.Unlock()
	if !savedStart.Equal(time.UnixMilli(1_700_000_000_000)) {
		t.Fatalf("expected preserved earliest streaming start time, got %v", savedStart)
	}
}
