package external

import (
	"encoding/json"
	"strings"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
)

type piStreamCall struct {
	ID        string                     `json:"id"`
	Name      string                     `json:"name"`
	Arguments map[string]json.RawMessage `json:"arguments"`
}

type piToolStream struct {
	id, name, path string
	depth          int
	started, done  bool
	quoted, escape bool
	member         []byte
	lines          int
}

// Pi RPC 删除了 SDK 的 partial 快照，delta 只有消息内索引，不能按最近一次调用归属。
func (s *piSession) handleToolStream(ev *piAssistantMessageEvent) {
	s.stateMu.Lock()
	update := s.toolStreamUpdateLocked(ev)
	s.stateMu.Unlock()
	if update != nil {
		s.emit(*update)
	}
}

func (s *piSession) toolStreamUpdateLocked(ev *piAssistantMessageEvent) *contracts.CanonicalEvent {
	idx := ev.ContentIndex
	stream := s.toolStreams[idx]
	if s.preparedToolCalls == nil {
		s.preparedToolCalls = make(map[string]bool)
	}
	var path string
	switch ev.Type {
	case "toolcall_start":
		id := strings.TrimSpace(ev.ID)
		if id == "" || s.preparedToolCalls[id] {
			return nil
		}
		if s.toolStreams == nil {
			s.toolStreams = make(map[int]*piToolStream)
		}
		stream = &piToolStream{id: id, name: ev.ToolName}
		s.toolStreams[idx] = stream
	case "toolcall_delta":
		if stream == nil {
			return nil
		}
		path = stream.appendArguments(ev.Delta)
	case "toolcall_end":
		call := ev.ToolCall
		if call == nil || call.ID == "" || (stream != nil && stream.id != call.ID) {
			return nil
		}
		delete(s.toolStreams, idx)
		if stream == nil {
			if s.preparedToolCalls[call.ID] {
				return nil
			}
			stream = &piToolStream{id: call.ID, name: call.Name}
		}
		path = stream.target(call.Arguments)
	}
	if s.preparedToolCalls[stream.id] && (path == "" || path == stream.path) {
		return nil
	}
	s.preparedToolCalls[stream.id] = true
	stream.path = path
	input := "{}"
	if path != "" {
		raw, _ := json.Marshal(map[string]string{"path": path})
		input = string(raw)
	}
	return &contracts.CanonicalEvent{
		Kind: contracts.CanonicalEventToolCallStarted, TurnID: s.activeTurnID,
		ToolCallID: stream.id, ToolName: stream.name, InputJSON: input,
	}
}

// 单次扫描，按顶层逗号切分；只在字符串闭合时校验完整键值对。
// 大段正文超过上限后直接跳过，不随每帧重解析，也不妨碍后置路径。
func (s *piToolStream) appendArguments(delta string) string {
	const maxMember = 64 << 10
	var path string
	for i := 0; i < len(delta); i++ {
		c := delta[i]
		if s.done {
			break
		}
		if !s.started {
			if c == ' ' || c == '\t' || c == '\r' || c == '\n' {
				continue
			}
			s.started, s.done = true, c != '{'
			s.depth = 1
			continue
		}
		if len(s.member) <= maxMember {
			s.member = append(s.member, c)
		}
		if s.quoted {
			if s.escape {
				s.escape = false
				if c == 'n' && s.depth == 1 && s.name == "apply_patch" && len(s.member) <= maxMember {
					s.lines++
					if s.lines == 2 && path == "" {
						path = s.memberTarget(append(s.member, '"'))
					}
				}
			} else if c == '\\' {
				s.escape = true
			} else if c == '"' {
				s.quoted = false
				if s.depth == 1 && len(s.member) <= maxMember {
					if target := s.memberTarget(s.member); target != "" {
						path = target
					}
				}
			}
			continue
		}
		switch c {
		case '"':
			s.quoted = true
		case '{', '[':
			s.depth++
		case '}', ']':
			s.depth--
			s.done = s.depth == 0
		case ',':
			if s.depth == 1 {
				s.member = s.member[:0]
				s.lines = 0
			}
		}
	}
	return path
}

func (s *piToolStream) memberTarget(member []byte) string {
	var obj map[string]json.RawMessage
	raw := append(append([]byte{'{'}, member...), '}')
	if json.Unmarshal(raw, &obj) != nil {
		return ""
	}
	return s.target(obj)
}

func (s *piToolStream) target(obj map[string]json.RawMessage) string {
	if path := harness.ToolInputPath(obj); path != "" || s.name != "apply_patch" {
		return path
	}
	// 只认标准补丁的首个完整文件头，不从正文或半截行猜测文件名。
	for _, key := range []string{"patch", "patchText", "patch_text", "input"} {
		var patch string
		if json.Unmarshal(obj[key], &patch) != nil {
			continue
		}
		begin, rest, _ := strings.Cut(patch, "\n")
		header, _, complete := strings.Cut(rest, "\n")
		if !complete || strings.TrimSpace(begin) != "*** Begin Patch" {
			continue
		}
		for _, prefix := range []string{"*** Update File: ", "*** Add File: ", "*** Delete File: "} {
			if path, ok := strings.CutPrefix(header, prefix); ok {
				return strings.TrimSpace(path)
			}
		}
	}
	return ""
}
