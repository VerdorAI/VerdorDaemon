package harness

import (
	"encoding/json"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出常量与流式工具参数追踪器
// ==============================

const (
	// DefaultToolEditProgressMinElapsed 定义编辑类工具流式生成触发回调进度的最短持续时长。
	DefaultToolEditProgressMinElapsed = 300 * time.Millisecond
	// DefaultToolEditProgressInterval 定义单次工具流式编辑进度回调的节流发送间隔。
	DefaultToolEditProgressInterval = 350 * time.Millisecond
	// MaxToolEditPreviewBytes 限制单帧实时预览片段的最大 UTF-8 字节数（8 KiB）。
	MaxToolEditPreviewBytes = 8 << 10
)

// ToolArgStreamTrackerOptions 配置 [ToolArgStreamTracker] 的节流阈值与时钟源。
type ToolArgStreamTrackerOptions struct {
	MinElapsed       time.Duration   // 触发编辑进度回调的最短耗时阈值；非正数时取默认值 300ms
	ThrottleInterval time.Duration   // 进度回调节流周期；非正数时取默认值 350ms
	MaxPreviewBytes  int             // 预览片段 UTF-8 字节上限；非正数时取默认值 8 KiB
	Now              func() time.Time // 可选时钟函数，便于单测确定性控制时间推进
}

// ToolArgStreamTracker 在工具调用参数流式生成阶段执行单遍增量扫描，
// 为多款外部驱动（Antigravity / Claude Code / Pi）提供统一的三阶段事件发射：
//  1. 参数流启动时立即发出首个 [contracts.CanonicalEventToolCallStarted]（结束“思考中”并锚定真实起始时刻）；
//  2. 一旦增量解析出目标文件路径，立即补充发射带 path 的 [contracts.CanonicalEventToolCallStarted]；
//  3. 对于文件写入/编辑类工具，当耗时 >= 300ms 时按 ~350ms 节流发射瞬时 [contracts.CanonicalEventToolEditProgress]。
//
// 本类型非并发安全，调用方须在单协程或持有外部互斥锁时调用。
type ToolArgStreamTracker struct {
	minElapsed       time.Duration
	throttleInterval time.Duration
	maxPreviewBytes  int
	nowFn            func() time.Time

	streams    map[string]*activeToolArgStream
	prepared   map[string]bool
	startTimes map[string]time.Time
}

// NewToolArgStreamTracker 根据 opts 构造一个 [ToolArgStreamTracker] 实例。
func NewToolArgStreamTracker(opts ToolArgStreamTrackerOptions) *ToolArgStreamTracker {
	minElapsed := opts.MinElapsed
	if minElapsed <= 0 {
		minElapsed = DefaultToolEditProgressMinElapsed
	}
	interval := opts.ThrottleInterval
	if interval <= 0 {
		interval = DefaultToolEditProgressInterval
	}
	maxPreview := opts.MaxPreviewBytes
	if maxPreview <= 0 {
		maxPreview = MaxToolEditPreviewBytes
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	return &ToolArgStreamTracker{
		minElapsed:       minElapsed,
		throttleInterval: interval,
		maxPreviewBytes:  maxPreview,
		nowFn:            nowFn,
		streams:          make(map[string]*activeToolArgStream),
		prepared:         make(map[string]bool),
		startTimes:       make(map[string]time.Time),
	}
}

// Reset 清空所有在途参数流与已发射记录（通常在回合开始或结束时调用）。
func (t *ToolArgStreamTracker) Reset() {
	if t == nil {
		return
	}
	clear(t.streams)
	clear(t.prepared)
	clear(t.startTimes)
}

// ClearActiveStreams 仅清空当前消息内按索引跟踪的在途参数流，保留已发过占位事件的 ID 与起始时间。
func (t *ToolArgStreamTracker) ClearActiveStreams() {
	if t == nil {
		return
	}
	clear(t.streams)
}

// StartTime 返回指定 toolCallID 首次进入流式参数阶段时的锚定时间戳。
func (t *ToolArgStreamTracker) StartTime(toolCallID string) (time.Time, bool) {
	if t == nil || toolCallID == "" {
		return time.Time{}, false
	}
	ts, ok := t.startTimes[toolCallID]
	return ts, ok
}

// ConsumeStartTime 取出并删除指定 toolCallID 的锚定起始时间戳。
func (t *ToolArgStreamTracker) ConsumeStartTime(toolCallID string) (time.Time, bool) {
	if t == nil || toolCallID == "" {
		return time.Time{}, false
	}
	ts, ok := t.startTimes[toolCallID]
	if ok {
		delete(t.startTimes, toolCallID)
	}
	return ts, ok
}

// MarkStarted 外部在未经过流式参数直接收到完整工具调用时登记其 ID，避免后续重复占位发射。
func (t *ToolArgStreamTracker) MarkStarted(toolCallID string) {
	if t == nil || toolCallID == "" {
		return
	}
	t.prepared[toolCallID] = true
	if _, ok := t.startTimes[toolCallID]; !ok {
		t.startTimes[toolCallID] = t.nowFn()
	}
}

// Start 在工具调用参数块刚打开（content_block_start / toolcall_start）时调用。
// 若该 toolCallID 尚未发出过 ToolCallStarted，立即返回首个占位启动事件并记录起始时间。
func (t *ToolArgStreamTracker) Start(
	streamKey, toolCallID, toolName, turnID, subagentID, parentToolCallID string,
) []contracts.CanonicalEvent {
	id := strings.TrimSpace(toolCallID)
	if id == "" || t.prepared[id] {
		return nil
	}
	now := t.nowFn()
	if _, exists := t.startTimes[id]; !exists {
		t.startTimes[id] = now
	}
	s := &activeToolArgStream{
		id:               id,
		name:             strings.TrimSpace(toolName),
		turnID:           turnID,
		subagentID:       subagentID,
		parentToolCallID: parentToolCallID,
		isEditTool:       IsStreamingEditTool(toolName),
		startedAt:        now,
		maxPreviewBytes:  t.maxPreviewBytes,
	}
	t.streams[streamKey] = s
	t.prepared[id] = true

	return []contracts.CanonicalEvent{{
		Kind:             contracts.CanonicalEventToolCallStarted,
		TurnID:           turnID,
		ToolCallID:       id,
		ToolName:         s.name,
		InputJSON:        "{}",
		SubagentID:       subagentID,
		ParentToolCallID: parentToolCallID,
		TimestampUnixMs:  now.UnixMilli(),
	}}
}

// AppendDelta 向指定 streamKey 喂入一段增量 JSON 参数片段（input_json_delta / toolcall_delta）。
// 返回本片段触发的规范事件（可能包含首次解析出路径的 ToolCallStarted 以及节流后的 ToolEditProgress）。
func (t *ToolArgStreamTracker) AppendDelta(streamKey, partialJSON string) []contracts.CanonicalEvent {
	if partialJSON == "" {
		return nil
	}
	s := t.streams[streamKey]
	if s == nil {
		return nil
	}

	prevPath := s.path
	s.appendDelta(partialJSON)

	now := t.nowFn()
	var events []contracts.CanonicalEvent
	if s.path != "" && s.path != prevPath {
		raw, _ := json.Marshal(map[string]string{"path": s.path})
		events = append(events, contracts.CanonicalEvent{
			Kind:             contracts.CanonicalEventToolCallStarted,
			TurnID:           s.turnID,
			ToolCallID:       s.id,
			ToolName:         s.name,
			InputJSON:        string(raw),
			SubagentID:       s.subagentID,
			ParentToolCallID: s.parentToolCallID,
			TimestampUnixMs:  now.UnixMilli(),
		})
	}

	if ev := t.maybeBuildProgressEvent(s, now); ev != nil {
		events = append(events, *ev)
	}
	return events
}

// Finish 在参数块闭合（content_block_stop / toolcall_end）时清理在途流状态；
// 若提供了完整 argsObj 且此前未发出过路径或未触发过 Start，补发带路径的 ToolCallStarted。
func (t *ToolArgStreamTracker) Finish(
	streamKey, toolCallID, toolName, turnID, subagentID, parentToolCallID string,
	argsObj map[string]json.RawMessage,
) []contracts.CanonicalEvent {
	s := t.streams[streamKey]
	id := strings.TrimSpace(toolCallID)
	if s != nil {
		if id != "" && s.id != id {
			return nil
		}
		id = s.id
		delete(t.streams, streamKey)
	}
	if id == "" {
		return nil
	}

	now := t.nowFn()
	var events []contracts.CanonicalEvent

	name := strings.TrimSpace(toolName)
	if s != nil && name == "" {
		name = s.name
	}
	prevPath := ""
	if s != nil {
		prevPath = s.path
		if turnID == "" {
			turnID = s.turnID
		}
		if subagentID == "" {
			subagentID = s.subagentID
		}
		if parentToolCallID == "" {
			parentToolCallID = s.parentToolCallID
		}
	}

	path := extractTargetPath(name, argsObj)
	alreadyPrepared := t.prepared[id]
	if !alreadyPrepared || (path != "" && path != prevPath) {
		t.prepared[id] = true
		if _, exists := t.startTimes[id]; !exists {
			t.startTimes[id] = now
		}
		input := "{}"
		if path != "" {
			raw, _ := json.Marshal(map[string]string{"path": path})
			input = string(raw)
		}
		events = append(events, contracts.CanonicalEvent{
			Kind:             contracts.CanonicalEventToolCallStarted,
			TurnID:           turnID,
			ToolCallID:       id,
			ToolName:         name,
			InputJSON:        input,
			SubagentID:       subagentID,
			ParentToolCallID: parentToolCallID,
			TimestampUnixMs:  now.UnixMilli(),
		})
	}
	return events
}

// Stop 在只收到块索引闭合信号（如 Anthropic content_block_stop）时释放对应在途流状态。
func (t *ToolArgStreamTracker) Stop(streamKey string) {
	delete(t.streams, streamKey)
}

// StopEvents 在块索引闭合时释放对应在途流状态；若为编辑类工具且已缓冲到合法非占位完整 JSON 入参，
// 立即补发完整 ToolCallStarted，防止短耗时编辑（<300ms）先于 assistant 帧完成时丢失变更行统计（BUG 0130）。
func (t *ToolArgStreamTracker) StopEvents(streamKey string) []contracts.CanonicalEvent {
	s := t.streams[streamKey]
	if s == nil {
		return nil
	}
	delete(t.streams, streamKey)
	if !s.isEditTool || s.rawJSONOverflow || len(s.rawJSONBuf) == 0 {
		return nil
	}
	trimmed := strings.TrimSpace(string(s.rawJSONBuf))
	if IsStubToolInput(trimmed) {
		return nil
	}
	var obj map[string]json.RawMessage
	if json.Unmarshal([]byte(trimmed), &obj) != nil || len(obj) == 0 {
		return nil
	}
	if s.path != "" && ToolInputPath(obj) == "" {
		obj["path"], _ = json.Marshal(s.path)
		if merged, err := json.Marshal(obj); err == nil {
			trimmed = string(merged)
		}
	}
	now := t.nowFn()
	return []contracts.CanonicalEvent{{
		Kind:             contracts.CanonicalEventToolCallStarted,
		TurnID:           s.turnID,
		ToolCallID:       s.id,
		ToolName:         s.name,
		InputJSON:        trimmed,
		SubagentID:       s.subagentID,
		ParentToolCallID: s.parentToolCallID,
		TimestampUnixMs:  now.UnixMilli(),
	}}
}

// IsStreamingEditTool 判断工具名称是否属于文件写入、替换或补丁类编辑工具。
func IsStreamingEditTool(rawName string) bool {
	norm := normalizeToolShortName(rawName)
	if norm == "" {
		return false
	}
	switch norm {
	case "write", "write_file", "writefile", "write_to_file", "create_file", "createfile",
		"edit", "edit_file", "editfile",
		"replace_file_content", "multi_replace_file_content",
		"str_replace", "str_replace_editor", "str_replace_based_edit_tool",
		"apply_patch", "patch", "patch_file",
		"notebook_edit", "notebookedit":
		return true
	default:
		return false
	}
}

// ==============================
// 私有流式 JSON 单遍解析与预览窗口
// ==============================

type streamFieldRole uint8

const (
	fieldRoleNone streamFieldRole = iota
	fieldRolePath
	fieldRoleAddText
	fieldRoleRemoveText
	fieldRolePatchText
)

type activeToolArgStream struct {
	id               string
	name             string
	turnID           string
	subagentID       string
	parentToolCallID string
	isEditTool       bool
	startedAt        time.Time
	maxPreviewBytes  int

	path string

	// JSON 对象单遍流式状态机
	started       bool
	done          bool
	depth         int
	depth2IsArray bool
	inString      bool
	escape        bool
	inUnicodeHex  bool
	unicodeHexBuf [4]byte
	unicodeHexLen int
	highSurrogate rune

	expectingKey  bool
	expectingVal  bool
	sawColon      bool
	inKeyString   bool
	inValString   bool
	keyBuf        []byte
	curKey        string
	curRole       streamFieldRole
	pathValBuf    []byte
	patchLineBuf  []byte
	patchLineNum  int
	patchHeaderOK bool

	// 实时编辑统计与有界预览
	addedLines       uint32
	removedLines     uint32
	addHasChars      bool
	removeHasChars   bool
	streamedBytes    uint64
	previewBuf       []byte
	previewTruncated bool
	hasAddPreview    bool
	rawJSONBuf       []byte
	rawJSONOverflow  bool

	// 节流状态
	lastEmitAt    time.Time
	lastEmitBytes uint64
	lastEmitAdd   uint32
	lastEmitRem   uint32
}

func (t *ToolArgStreamTracker) maybeBuildProgressEvent(s *activeToolArgStream, now time.Time) *contracts.CanonicalEvent {
	if !s.isEditTool || s.streamedBytes == 0 {
		return nil
	}
	elapsed := now.Sub(s.startedAt)
	if elapsed < t.minElapsed {
		return nil
	}
	if !s.lastEmitAt.IsZero() && now.Sub(s.lastEmitAt) < t.throttleInterval {
		return nil
	}
	if s.streamedBytes == s.lastEmitBytes && s.addedLines == s.lastEmitAdd && s.removedLines == s.lastEmitRem {
		return nil
	}

	s.lastEmitAt = now
	s.lastEmitBytes = s.streamedBytes
	s.lastEmitAdd = s.addedLines
	s.lastEmitRem = s.removedLines

	snippet := trimLeadingBrokenUTF8(s.previewBuf)
	return &contracts.CanonicalEvent{
		Kind:             contracts.CanonicalEventToolEditProgress,
		TurnID:           s.turnID,
		ToolCallID:       s.id,
		ToolName:         s.name,
		SubagentID:       s.subagentID,
		ParentToolCallID: s.parentToolCallID,
		TimestampUnixMs:  now.UnixMilli(),
		ToolEditProgress: &contracts.ToolEditProgressSnapshot{
			TargetPath:       s.path,
			AddedLines:       s.addedLines,
			RemovedLines:     s.removedLines,
			StreamedBytes:    s.streamedBytes,
			ElapsedMs:        elapsed.Milliseconds(),
			PreviewSnippet:   snippet,
			PreviewTruncated: s.previewTruncated,
		},
	}
}

const maxRawEditInputBytes = 512 * 1024

func (s *activeToolArgStream) appendDelta(delta string) {
	if s.isEditTool && !s.rawJSONOverflow {
		if len(s.rawJSONBuf)+len(delta) <= maxRawEditInputBytes {
			s.rawJSONBuf = append(s.rawJSONBuf, delta...)
		} else {
			s.rawJSONOverflow = true
			s.rawJSONBuf = nil
		}
	}
	for i := 0; i < len(delta); i++ {
		c := delta[i]
		if s.done {
			break
		}
		if !s.started {
			if isJSONSpace(c) {
				continue
			}
			s.started = true
			if c != '{' {
				s.done = true
				break
			}
			s.depth = 1
			s.expectingKey = true
			continue
		}

		if s.inString {
			s.consumeStringByte(c)
			continue
		}

		switch c {
		case '"':
			s.inString = true
			s.escape = false
			s.inUnicodeHex = false
			s.unicodeHexLen = 0
			s.highSurrogate = 0
			activeObj := s.depth == 1 || (s.depth == 3 && s.depth2IsArray)
			if s.expectingKey && activeObj {
				s.inKeyString = true
				s.inValString = false
				s.keyBuf = s.keyBuf[:0]
			} else if s.expectingVal && activeObj {
				s.inKeyString = false
				s.inValString = true
				s.beginValueString()
			} else {
				s.inKeyString = false
				s.inValString = false
			}
		case ':':
			if s.depth == 1 || (s.depth == 3 && s.depth2IsArray) {
				s.sawColon = true
				s.expectingKey = false
				s.expectingVal = true
			}
		case ',':
			if s.depth == 1 || (s.depth == 3 && s.depth2IsArray) {
				s.curKey = ""
				s.curRole = fieldRoleNone
				s.sawColon = false
				s.expectingVal = false
				s.expectingKey = true
			}
		case '{':
			s.depth++
			if s.depth == 2 {
				s.depth2IsArray = false
			} else if s.depth == 3 && s.depth2IsArray {
				s.curKey = ""
				s.curRole = fieldRoleNone
				s.sawColon = false
				s.expectingVal = false
				s.expectingKey = true
			}
		case '[':
			s.depth++
			if s.depth == 2 {
				s.depth2IsArray = true
			}
			s.expectingKey = false
			s.expectingVal = false
		case '}', ']':
			s.depth--
			if s.depth <= 0 {
				s.done = true
			} else if s.depth == 1 {
				s.depth2IsArray = false
				s.expectingKey = false
				s.expectingVal = false
			} else if s.depth == 3 && s.depth2IsArray {
				s.expectingKey = false
				s.expectingVal = false
			}
		}
	}
}

func (s *activeToolArgStream) beginValueString() {
	s.curRole = classifyStreamField(s.name, s.curKey, s.depth)
	if s.curRole == fieldRolePath {
		s.pathValBuf = s.pathValBuf[:0]
	} else if s.curRole == fieldRolePatchText {
		s.patchLineBuf = s.patchLineBuf[:0]
		s.patchLineNum = 0
		s.patchHeaderOK = false
	} else if s.curRole == fieldRoleAddText {
		s.addHasChars = false
	} else if s.curRole == fieldRoleRemoveText {
		s.removeHasChars = false
	}
}

func (s *activeToolArgStream) consumeStringByte(c byte) {
	if s.inUnicodeHex {
		s.unicodeHexBuf[s.unicodeHexLen] = c
		s.unicodeHexLen++
		if s.unicodeHexLen == 4 {
			s.inUnicodeHex = false
			s.unicodeHexLen = 0
			if v, err := strconv.ParseUint(string(s.unicodeHexBuf[:]), 16, 32); err == nil {
				r := rune(v)
				if s.highSurrogate != 0 {
					if utf16.IsSurrogate(r) {
						combined := utf16.DecodeRune(s.highSurrogate, r)
						s.highSurrogate = 0
						s.emitDecodedRune(combined)
						return
					}
					s.emitDecodedRune(s.highSurrogate)
					s.highSurrogate = 0
				}
				if r >= 0xD800 && r <= 0xDBFF {
					s.highSurrogate = r
					return
				}
				s.emitDecodedRune(r)
			}
		}
		return
	}

	if s.escape {
		s.escape = false
		if s.highSurrogate != 0 && c != 'u' {
			s.emitDecodedRune(s.highSurrogate)
			s.highSurrogate = 0
		}
		switch c {
		case '"', '\\', '/':
			s.emitDecodedByte(c)
		case 'n':
			s.emitDecodedByte('\n')
		case 'r':
			s.emitDecodedByte('\r')
		case 't':
			s.emitDecodedByte('\t')
		case 'b':
			s.emitDecodedByte('\b')
		case 'f':
			s.emitDecodedByte('\f')
		case 'u':
			s.inUnicodeHex = true
			s.unicodeHexLen = 0
		default:
			s.emitDecodedByte(c)
		}
		return
	}

	if c == '\\' {
		s.escape = true
		return
	}
	if s.highSurrogate != 0 {
		s.emitDecodedRune(s.highSurrogate)
		s.highSurrogate = 0
	}
	if c == '"' {
		s.inString = false
		s.finishString()
		return
	}
	s.emitDecodedByte(c)
}

func (s *activeToolArgStream) emitDecodedRune(r rune) {
	var buf [utf8.UTFMax]byte
	n := utf8.EncodeRune(buf[:], r)
	for i := 0; i < n; i++ {
		s.emitDecodedByte(buf[i])
	}
}

func (s *activeToolArgStream) emitDecodedByte(b byte) {
	if s.inKeyString {
		if len(s.keyBuf) < 128 {
			s.keyBuf = append(s.keyBuf, b)
		}
		return
	}
	if !s.inValString {
		return
	}
	switch s.curRole {
	case fieldRolePath:
		if len(s.pathValBuf) < 4096 {
			s.pathValBuf = append(s.pathValBuf, b)
		}
	case fieldRoleAddText:
		s.streamedBytes++
		if !s.addHasChars {
			s.addHasChars = true
			s.addedLines++
		}
		if b == '\n' {
			s.addedLines++
		}
		if !s.hasAddPreview {
			s.previewBuf = s.previewBuf[:0]
			s.previewTruncated = false
			s.hasAddPreview = true
		}
		s.appendPreviewByte(b)
	case fieldRoleRemoveText:
		s.streamedBytes++
		if !s.removeHasChars {
			s.removeHasChars = true
			s.removedLines++
		}
		if b == '\n' {
			s.removedLines++
		}
		if !s.hasAddPreview {
			s.appendPreviewByte(b)
		}
	case fieldRolePatchText:
		s.streamedBytes++
		if b == '\n' {
			s.consumePatchLine(string(s.patchLineBuf))
			s.patchLineBuf = s.patchLineBuf[:0]
		} else if len(s.patchLineBuf) < 4096 {
			s.patchLineBuf = append(s.patchLineBuf, b)
		}
		s.appendPreviewByte(b)
	}
}

func (s *activeToolArgStream) finishString() {
	if s.inKeyString {
		s.curKey = string(s.keyBuf)
		s.inKeyString = false
		s.expectingKey = false
		return
	}
	if s.inValString {
		switch s.curRole {
		case fieldRolePath:
			if candidate := strings.TrimSpace(string(s.pathValBuf)); candidate != "" && s.path == "" {
				s.path = candidate
			}
		case fieldRolePatchText:
			if len(s.patchLineBuf) > 0 {
				s.consumePatchLine(string(s.patchLineBuf))
				s.patchLineBuf = s.patchLineBuf[:0]
			}
		}
		s.inValString = false
		s.expectingVal = false
	}
}

func (s *activeToolArgStream) consumePatchLine(line string) {
	s.patchLineNum++
	trimmed := strings.TrimSpace(line)
	if s.patchLineNum == 1 && trimmed == "*** Begin Patch" {
		s.patchHeaderOK = true
		return
	}
	if s.patchHeaderOK && s.path == "" {
		for _, prefix := range []string{"*** Update File: ", "*** Add File: ", "*** Delete File: "} {
			if target, ok := strings.CutPrefix(line, prefix); ok {
				if clean := strings.TrimSpace(target); clean != "" {
					s.path = clean
				}
				return
			}
		}
	}
	if strings.HasPrefix(line, "+") && !strings.HasPrefix(line, "+++") {
		s.addedLines++
	} else if strings.HasPrefix(line, "-") && !strings.HasPrefix(line, "---") {
		s.removedLines++
	}
}

func (s *activeToolArgStream) appendPreviewByte(b byte) {
	s.previewBuf = append(s.previewBuf, b)
	if len(s.previewBuf) <= s.maxPreviewBytes {
		return
	}
	s.previewTruncated = true
	// 超出 8KB 上限时仅保留尾部滚动窗口，保证用户实时看到最新正在流出的代码片段。
	excess := len(s.previewBuf) - s.maxPreviewBytes
	// 优先对齐到窗口后的第一个换行边界，避免预览首行截断成半行。
	if nl := indexByteAfter(s.previewBuf, '\n', excess); nl >= 0 && nl < len(s.previewBuf)-1 {
		excess = nl + 1
	}
	copy(s.previewBuf, s.previewBuf[excess:])
	s.previewBuf = s.previewBuf[:len(s.previewBuf)-excess]
}

func indexByteAfter(buf []byte, target byte, start int) int {
	for i := start; i < len(buf); i++ {
		if buf[i] == target {
			return i
		}
	}
	return -1
}

func trimLeadingBrokenUTF8(buf []byte) string {
	for len(buf) > 0 && !utf8.Valid(buf[:min(len(buf), utf8.UTFMax)]) {
		buf = buf[1:]
	}
	return string(buf)
}

func classifyStreamField(toolName, rawKey string, depth int) streamFieldRole {
	key := strings.ToLower(strings.TrimSpace(rawKey))
	if key == "" {
		return fieldRoleNone
	}
	if depth == 1 && ToolPathKey(key) {
		return fieldRolePath
	}
	normTool := normalizeToolShortName(toolName)
	if normTool == "apply_patch" || normTool == "patch" || normTool == "patch_file" {
		switch key {
		case "patch", "patchtext", "patch_text", "diff", "input":
			return fieldRolePatchText
		}
	}
	if !IsStreamingEditTool(toolName) {
		return fieldRoleNone
	}
	switch key {
	case "content", "file_content", "filecontent", "code_content", "codecontent",
		"new_content", "newcontent", "new_string", "newstring", "new_str", "newstr",
		"replacement", "replacement_content", "replacementcontent", "replace", "new_text", "newtext",
		"new_source", "newsource", "text":
		return fieldRoleAddText
	case "old_string", "oldstring", "old_str", "oldstr",
		"target", "target_content", "targetcontent", "search", "old_text", "oldtext":
		return fieldRoleRemoveText
	default:
		return fieldRoleNone
	}
}

func extractTargetPath(toolName string, obj map[string]json.RawMessage) string {
	if len(obj) == 0 {
		return ""
	}
	if path := ToolInputPath(obj); path != "" {
		return path
	}
	normTool := normalizeToolShortName(toolName)
	if normTool != "apply_patch" && normTool != "patch" && normTool != "patch_file" {
		return ""
	}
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
			if target, ok := strings.CutPrefix(header, prefix); ok {
				return strings.TrimSpace(target)
			}
		}
	}
	return ""
}

func normalizeToolShortName(raw string) string {
	norm := strings.ToLower(strings.TrimSpace(raw))
	if norm == "" {
		return ""
	}
	if idx := strings.LastIndex(norm, "__"); idx >= 0 {
		norm = norm[idx+2:]
	}
	if idx := strings.LastIndex(norm, ":"); idx >= 0 {
		norm = norm[idx+1:]
	}
	return norm
}

func isJSONSpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\r' || c == '\n'
}
