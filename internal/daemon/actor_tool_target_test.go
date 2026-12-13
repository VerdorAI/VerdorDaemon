package daemon

import (
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestActorLiveToolTarget(t *testing.T) {
	a := &SessionActor{ring: newFrameRing(16), activeToolCalls: make(map[string]struct{})}
	a.acc.reset("turn")
	ev := contracts.CanonicalEvent{Kind: contracts.CanonicalEventToolCallStarted, TurnID: "turn", ToolName: "edit", ToolCallID: "id"}
	for _, step := range []struct{ input, want string }{
		{`{}`, `{}`},
		{`{"path":"A"}`, `{"path":"A"}`},
		{`null`, `{"path":"A"}`},
		{`{"edits":[]}`, `{"edits":[],"path":"A"}`},
		{`{"path":"B"}`, `{"path":"B"}`},
		{`{}`, `{"path":"B"}`},
	} {
		ev.InputJSON = step.input
		seq := a.ring.LatestSeq()
		a.handleHarnessEvent(ev)
		frames, _ := a.ring.SliceAfter(seq)
		if len(frames) != 1 || frames[0].GetToolCallStarted().GetInputJson() != step.want || len(a.acc.blocks) != 1 || a.acc.blocks[0].GetToolUse().GetInputJson() != step.want {
			t.Fatalf("input %s: frames=%v blocks=%v", step.input, frames, a.acc.blocks)
		}
	}
	a.handleHarnessEvent(contracts.CanonicalEvent{Kind: contracts.CanonicalEventToolCallCompleted, TurnID: "turn", ToolCallID: "id"})
	seq := a.ring.LatestSeq()
	ev.InputJSON = `{"path":"late"}`
	a.handleHarnessEvent(ev)
	if a.ring.LatestSeq() != seq || len(a.activeToolCalls) != 0 || len(a.acc.blocks) != 2 || a.acc.blocks[0].GetToolUse().GetInputJson() != `{"path":"B"}` {
		t.Fatal("late start revived completed call")
	}
	ev.SubagentID = "other"
	a.handleHarnessEvent(ev)
	if a.ring.LatestSeq() != seq+1 {
		t.Fatal("unrelated subagent was suppressed")
	}
}
