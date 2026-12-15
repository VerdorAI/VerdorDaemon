package daemon

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
)

func TestBug0130FastEditStreamStopEmitsFullInputBelow300ms(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	tracker := harness.NewToolArgStreamTracker(harness.ToolArgStreamTrackerOptions{
		Now: func() time.Time { return now },
	})

	startEvents := tracker.Start("0", "tc-fast-1", "edit_file", "turn-1", "", "")
	if len(startEvents) != 1 || startEvents[0].InputJSON != "{}" {
		t.Fatalf("unexpected start events: %+v", startEvents)
	}

	// 在 < 300ms（50ms）内快速传完完整 Edits 载荷：不应触发 ToolEditProgress，
	// 但 StopEvents 必须在闭合时吐出完整 JSON，供前端与落库稳定计算 +xxx -yyy。
	now = now.Add(50 * time.Millisecond)
	fullPayload := `{"Path":"/repo/src/app.ts","Edits":[{"Target":"const a = 1;","Replacement":"const a = 2;\nconst b = 3;"}]}`
	deltaEvents := tracker.AppendDelta("0", fullPayload)
	for _, ev := range deltaEvents {
		if ev.Kind == contracts.CanonicalEventToolEditProgress {
			t.Fatalf("expected no progress callback below 300ms, got %+v", ev)
		}
	}

	stopEvents := tracker.StopEvents("0")
	if len(stopEvents) != 1 {
		t.Fatalf("expected 1 full ToolCallStarted from StopEvents, got %+v", stopEvents)
	}
	if stopEvents[0].Kind != contracts.CanonicalEventToolCallStarted || stopEvents[0].ToolCallID != "tc-fast-1" {
		t.Fatalf("unexpected stop event: %+v", stopEvents[0])
	}
	var parsed map[string]any
	if err := json.Unmarshal([]byte(stopEvents[0].InputJSON), &parsed); err != nil {
		t.Fatalf("invalid json from StopEvents: %v", err)
	}
	if _, ok := parsed["Edits"]; !ok {
		t.Fatalf("expected Edits preserved in StopEvents InputJSON, got %s", stopEvents[0].InputJSON)
	}
}

func TestBug0130ActorBackfillsLateRichInputAndPreservesAgainstSamePathStub(t *testing.T) {
	a := &SessionActor{ring: newFrameRing(16), activeToolCalls: make(map[string]struct{})}
	a.acc.reset("turn-fast")

	// 1. 先到占位 {} -> {"path":"src/a.ts"} -> tool_result 极快完成
	a.handleHarnessEvent(contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventToolCallStarted,
		TurnID:     "turn-fast",
		ToolCallID: "tc-1",
		ToolName:   "edit_file",
		InputJSON:  "{}",
	})
	a.handleHarnessEvent(contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventToolCallStarted,
		TurnID:     "turn-fast",
		ToolCallID: "tc-1",
		ToolName:   "edit_file",
		InputJSON:  `{"path":"src/a.ts"}`,
	})
	a.handleHarnessEvent(contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventToolCallCompleted,
		TurnID:     "turn-fast",
		ToolCallID: "tc-1",
		ToolName:   "edit_file",
		Output:     "ok",
	})
	if len(a.activeToolCalls) != 0 {
		t.Fatalf("expected completed tool removed from activeToolCalls")
	}

	// 2. 晚到的完整编辑载荷必须原位回填 ToolUse.InputJson 并发出富化帧，且绝不重新激活 activeToolCalls
	seqBeforeBackfill := a.ring.LatestSeq()
	richInput := `{"Path":"src/a.ts","Edits":[{"Target":"old","Replacement":"new1\nnew2"}]}`
	a.handleHarnessEvent(contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventToolCallStarted,
		TurnID:     "turn-fast",
		ToolCallID: "tc-1",
		ToolName:   "edit_file",
		InputJSON:  richInput,
	})
	if len(a.activeToolCalls) != 0 {
		t.Fatalf("late backfill must not revive activeToolCalls")
	}
	if len(a.acc.blocks) != 2 {
		t.Fatalf("expected exactly 2 blocks (ToolUse + ToolResult), got %d", len(a.acc.blocks))
	}
	if got := a.acc.blocks[0].GetToolUse().GetInputJson(); got != richInput {
		t.Fatalf("expected backfilled InputJson %s, got %s", richInput, got)
	}
	frames, _ := a.ring.SliceAfter(seqBeforeBackfill)
	if len(frames) != 1 || frames[0].GetToolCallStarted().GetInputJson() != richInput {
		t.Fatalf("expected enrichment frame with richInput, got %+v", frames)
	}

	// 3. 之后若再收到同路径精简占位 {"path":"src/a.ts"}，必须被 PreserveToolPath / IsRicherToolInput 拦截，绝不覆写完整载荷
	seqBeforeStub := a.ring.LatestSeq()
	a.handleHarnessEvent(contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventToolCallStarted,
		TurnID:     "turn-fast",
		ToolCallID: "tc-1",
		ToolName:   "edit_file",
		InputJSON:  `{"path":"src/a.ts"}`,
	})
	if a.ring.LatestSeq() != seqBeforeStub {
		t.Fatalf("expected duplicate stub ignored after rich backfill")
	}
	if got := a.acc.blocks[0].GetToolUse().GetInputJson(); got != richInput {
		t.Fatalf("stub overwrote rich input: got %s", got)
	}
	if preserved := harness.PreserveToolPath(richInput, `{"path":"src/a.ts"}`); preserved != richInput {
		t.Fatalf("PreserveToolPath downgraded same-path stub: got %s", preserved)
	}
}
