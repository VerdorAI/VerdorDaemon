package plan

import (
	"regexp"
	"strconv"
	"strings"
)

// ==============================
// 导出 Pi Widget 启发式解析函数
// ==============================

// StripANSI 剥离文本中的 ANSI 转义控制序列（含 CSI 色彩/样式码与 OSC 控制码）。
func StripANSI(s string) string {
	if !strings.ContainsRune(s, '\x1b') {
		return s
	}
	cleaned := ansiOSCRegex.ReplaceAllString(s, "")
	return ansiCSIRegex.ReplaceAllString(cleaned, "")
}

// ParsePiWidget 启发式识别并解析 Pi `extension_ui_request: setWidget` 中的任务进度清单（design/0075）。
//
// 仅当 widgetKey 匹配任务类关键字（如 plan-todos、todos、tasks、steps、todo、plan，忽略大小写）
// 或全部非空行均符合标准复选框格式时才返回 recognized=true；普通状态栏/统计类 Widget 严格返回
// recognized=false 以避免误报。命中任务类 widgetKey 且 lines 为空或全为空白时，返回 isRemove=true
// 与 `PlanID = "widget:" + widgetKey` 的移除快照。
func ParsePiWidget(subagentID, turnID, widgetKey string, lines []string, nowMs int64) (snap Snapshot, isRemove bool, recognized bool) {
	key := strings.TrimSpace(widgetKey)
	if key == "" {
		return Snapshot{}, false, false
	}

	keyMatch := isTaskWidgetKey(key)
	planID := "widget:" + key

	nonEmpty := make([]string, 0, len(lines))
	for _, rawLine := range lines {
		line := strings.TrimSpace(StripANSI(rawLine))
		if line != "" {
			nonEmpty = append(nonEmpty, line)
		}
	}

	if len(nonEmpty) == 0 {
		if !keyMatch {
			return Snapshot{}, false, false
		}
		removed := Snapshot{
			PlanID:        planID,
			SubagentID:    strings.TrimSpace(subagentID),
			Kind:          KindChecklist,
			TurnID:        strings.TrimSpace(turnID),
			Source:        SourceWidgetHeuristic,
			Removed:       true,
			UpdatedUnixMs: nowMs,
		}
		return normalizeSnapshot(removed), true, true
	}

	checkboxEntries := make([]Entry, 0, len(nonEmpty))
	var headerTitle string
	for idx, line := range nonEmpty {
		entry, ok := parseWidgetCheckboxLine(line)
		if ok {
			checkboxEntries = append(checkboxEntries, entry)
			continue
		}
		if idx == 0 && keyMatch {
			headerTitle = line
		}
	}

	allCheckbox := len(checkboxEntries) == len(nonEmpty)
	if !allCheckbox && !keyMatch {
		return Snapshot{}, false, false
	}

	var entries []Entry
	switch {
	case len(checkboxEntries) > 0:
		entries = checkboxEntries
	case keyMatch:
		headerTitle = ""
		entries = make([]Entry, 0, len(nonEmpty))
		for _, line := range nonEmpty {
			content := strings.TrimSpace(stripListMarker(line))
			if content == "" {
				continue
			}
			entries = append(entries, Entry{
				Content: content,
				Status:  StatusPending,
			})
		}
	}

	if len(entries) == 0 {
		return Snapshot{}, false, false
	}
	for i := range entries {
		entries[i].ID = strconv.Itoa(i + 1)
	}

	result := Snapshot{
		PlanID:        planID,
		SubagentID:    strings.TrimSpace(subagentID),
		Kind:          KindChecklist,
		Title:         headerTitle,
		Entries:       entries,
		TurnID:        strings.TrimSpace(turnID),
		Source:        SourceWidgetHeuristic,
		UpdatedUnixMs: nowMs,
	}
	return normalizeSnapshot(result), false, true
}

// ==============================
// 私有正则与复选框解析辅助函数
// ==============================

var (
	ansiOSCRegex     = regexp.MustCompile(`\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)`)
	ansiCSIRegex     = regexp.MustCompile(`\x1b\[[0-9;?]*[ -/]*[@-~]`)
	listMarkerRegex  = regexp.MustCompile(`^(?:[-*•·]\s+|\d+[.)]\s+)`)
	bracketBoxRegex  = regexp.MustCompile(`^\[([^\]]*)\]\s*(.+)$`)
	unicodeBoxPrefix = []struct {
		prefix string
		status EntryStatus
	}{
		{"☑", StatusCompleted},
		{"✅", StatusCompleted},
		{"✓", StatusCompleted},
		{"✔", StatusCompleted},
		{"☐", StatusPending},
		{"⬜", StatusPending},
		{"○", StatusPending},
		{"▶", StatusInProgress},
		{"◐", StatusInProgress},
		{"⏳", StatusInProgress},
		{"🔄", StatusInProgress},
		{"✗", StatusFailed},
		{"✘", StatusFailed},
		{"❌", StatusFailed},
		{"⊘", StatusSkipped},
	}
)

func isTaskWidgetKey(key string) bool {
	lower := strings.ToLower(strings.TrimSpace(key))
	switch lower {
	case "plan-todos", "plan_todos", "todos", "todo", "tasks", "task", "steps", "step", "plan", "checklist":
		return true
	}
	tokens := strings.FieldsFunc(lower, func(r rune) bool {
		return r == '-' || r == '_' || r == ':' || r == '/' || r == '.' || r == ' '
	})
	for _, tok := range tokens {
		switch tok {
		case "todo", "todos", "task", "tasks", "step", "steps", "plan", "checklist":
			return true
		}
	}
	return false
}

func stripListMarker(line string) string {
	return listMarkerRegex.ReplaceAllString(strings.TrimSpace(line), "")
}

func parseWidgetCheckboxLine(line string) (Entry, bool) {
	body := strings.TrimSpace(stripListMarker(line))
	if body == "" {
		return Entry{}, false
	}

	if matches := bracketBoxRegex.FindStringSubmatch(body); len(matches) == 3 {
		marker := strings.ToLower(strings.TrimSpace(matches[1]))
		content := strings.TrimSpace(matches[2])
		if content == "" {
			return Entry{}, false
		}
		if status, ok := parseBracketMarker(marker); ok {
			return Entry{Content: content, Status: status}, true
		}
		return Entry{}, false
	}

	for _, item := range unicodeBoxPrefix {
		if strings.HasPrefix(body, item.prefix) {
			content := strings.TrimSpace(strings.TrimPrefix(body, item.prefix))
			if content == "" {
				return Entry{}, false
			}
			return Entry{Content: content, Status: item.status}, true
		}
	}
	return Entry{}, false
}

func parseBracketMarker(marker string) (EntryStatus, bool) {
	switch marker {
	case "x", "✓", "✔":
		return StatusCompleted, true
	case "", " ":
		return StatusPending, true
	case ">", "~", "●", "•", "*":
		return StatusInProgress, true
	case "-", "s":
		return StatusSkipped, true
	case "!", "✗", "✘":
		return StatusFailed, true
	default:
		return "", false
	}
}
