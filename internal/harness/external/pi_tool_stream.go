package external

import (
	"encoding/json"
	"strconv"
	"strings"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
)

type piStreamCall struct {
	ID        string                     `json:"id"`
	Name      string                     `json:"name"`
	Arguments map[string]json.RawMessage `json:"arguments"`
}

// piToolStream 保留供既有单测调用的单流路径解析轻量包装，底层委托给 [harness.ToolArgStreamTracker]。
type piToolStream struct {
	name    string
	tracker *harness.ToolArgStreamTracker
	inited  bool
}

func (s *piToolStream) appendArguments(delta string) string {
	if !s.inited {
		s.inited = true
		s.tracker = harness.NewToolArgStreamTracker(harness.ToolArgStreamTrackerOptions{})
		_ = s.tracker.Start("0", "single", s.name, "", "", "")
	}
	for _, ev := range s.tracker.AppendDelta("0", delta) {
		if ev.Kind == contracts.CanonicalEventToolCallStarted && ev.InputJSON != "" && ev.InputJSON != "{}" {
			var obj map[string]string
			if json.Unmarshal([]byte(ev.InputJSON), &obj) == nil && obj["path"] != "" {
				return obj["path"]
			}
		}
	}
	return ""
}

func (s *piSession) ensureToolArgTrackerLocked() *harness.ToolArgStreamTracker {
	if s.toolArgTracker == nil {
		s.toolArgTracker = harness.NewToolArgStreamTracker(harness.ToolArgStreamTrackerOptions{})
	}
	return s.toolArgTracker
}

// Pi RPC 删除了 SDK 的 partial 快照，delta 只有消息内索引，不能按最近一次调用归属。
func (s *piSession) handleToolStream(ev *piAssistantMessageEvent) {
	s.stateMu.Lock()
	events := s.toolStreamUpdatesLocked(ev)
	s.stateMu.Unlock()
	for _, item := range events {
		s.emit(item)
	}
}

func (s *piSession) toolStreamUpdatesLocked(ev *piAssistantMessageEvent) []contracts.CanonicalEvent {
	tracker := s.ensureToolArgTrackerLocked()
	key := strconv.Itoa(ev.ContentIndex)
	switch ev.Type {
	case "toolcall_start":
		id := strings.TrimSpace(ev.ID)
		if id == "" {
			return nil
		}
		return tracker.Start(key, id, ev.ToolName, s.activeTurnID, "", "")
	case "toolcall_delta":
		return tracker.AppendDelta(key, ev.Delta)
	case "toolcall_end":
		call := ev.ToolCall
		if call == nil || call.ID == "" {
			return nil
		}
		return tracker.Finish(key, call.ID, call.Name, s.activeTurnID, "", "", call.Arguments)
	default:
		return nil
	}
}
