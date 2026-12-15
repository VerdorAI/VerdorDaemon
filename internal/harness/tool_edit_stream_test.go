package harness

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestToolArgStreamTrackerShortEditNoProgress(t *testing.T) {
	now := time.UnixMilli(1_700_000_000_000)
	tracker := NewToolArgStreamTracker(ToolArgStreamTrackerOptions{
		Now: func() time.Time { return now },
	})

	startEvs := tracker.Start("0", "tc-1", "write_file", "turn-1", "", "")
	if len(startEvs) != 1 || startEvs[0].Kind != contracts.CanonicalEventToolCallStarted || startEvs[0].InputJSON != "{}" {
		t.Fatalf("unexpected start events: %+v", startEvs)
	}

	now = now.Add(100 * time.Millisecond)
	evs := tracker.AppendDelta("0", `{"path":"README.md","content":"hello\nworld"}`)
	if len(evs) != 1 || evs[0].Kind != contracts.CanonicalEventToolCallStarted {
		t.Fatalf("expected only path enrichment event below 300ms, got %+v", evs)
	}
	if !strings.Contains(evs[0].InputJSON, `"README.md"`) {
		t.Fatalf("expected target path in input json, got %s", evs[0].InputJSON)
	}
}

func TestToolArgStreamTrackerLongEditThrottleAndPreviewCap(t *testing.T) {
	now := time.UnixMilli(1_700_000_000_000)
	tracker := NewToolArgStreamTracker(ToolArgStreamTrackerOptions{
		MinElapsed:       300 * time.Millisecond,
		ThrottleInterval: 350 * time.Millisecond,
		MaxPreviewBytes:  64,
		Now:              func() time.Time { return now },
	})

	_ = tracker.Start("0", "tc-edit", "replace_file_content", "turn-1", "", "")
	now = now.Add(150 * time.Millisecond)
	evs := tracker.AppendDelta("0", `{"TargetFile":"src/main.ts","TargetContent":"old1\nold2","ReplacementContent":"line1\n`)
	if len(evs) != 1 || evs[0].Kind != contracts.CanonicalEventToolCallStarted {
		t.Fatalf("expected path event before 300ms, got %+v", evs)
	}

	// 达到 320ms (>= 300ms) 应发出首条节流进度。
	now = now.Add(170 * time.Millisecond)
	evs = tracker.AppendDelta("0", `line2\nline3\n`)
	if len(evs) != 1 || evs[0].Kind != contracts.CanonicalEventToolEditProgress {
		t.Fatalf("expected first progress event at 320ms, got %+v", evs)
	}
	p := evs[0].ToolEditProgress
	if p == nil || p.TargetPath != "src/main.ts" || p.RemovedLines != 2 || p.AddedLines < 3 || p.ElapsedMs != 320 {
		t.Fatalf("unexpected first progress snapshot: %+v", p)
	}

	// 间隔 100ms (< 350ms) 不得重复发出。
	now = now.Add(100 * time.Millisecond)
	if evs := tracker.AppendDelta("0", `line4\n`); len(evs) != 0 {
		t.Fatalf("expected throttled silence within 350ms, got %+v", evs)
	}

	// 超过 350ms 且注入超出 MaxPreviewBytes 的多字节 UTF-8 文本，应截断并保持 UTF-8 合法。
	now = now.Add(300 * time.Millisecond)
	longChunk := strings.Repeat("中文行内容测试12345\\n", 8)
	evs = tracker.AppendDelta("0", longChunk+`"}`)
	if len(evs) != 1 || evs[0].Kind != contracts.CanonicalEventToolEditProgress {
		t.Fatalf("expected second progress event after throttle window, got %+v", evs)
	}
	p2 := evs[0].ToolEditProgress
	if !p2.PreviewTruncated || len(p2.PreviewSnippet) > 64 || !utf8.ValidString(p2.PreviewSnippet) {
		t.Fatalf("expected bounded valid UTF-8 truncated preview, got len=%d truncated=%v valid=%v",
			len(p2.PreviewSnippet), p2.PreviewTruncated, utf8.ValidString(p2.PreviewSnippet))
	}
}

func TestToolArgStreamTrackerMultiReplaceAndNonEditTool(t *testing.T) {
	now := time.UnixMilli(1_700_000_000_000)
	tracker := NewToolArgStreamTracker(ToolArgStreamTrackerOptions{
		Now: func() time.Time { return now },
	})

	// multi_replace_file_content 嵌套 ReplacementChunks 数组。
	_ = tracker.Start("m", "tc-multi", "multi_replace_file_content", "t1", "", "")
	now = now.Add(400 * time.Millisecond)
	evs := tracker.AppendDelta("m", `{"TargetFile":"doc.md","ReplacementChunks":[{"TargetContent":"a\nb","ReplacementContent":"x\ny\nz"}]}`)
	var gotProgress *contracts.ToolEditProgressSnapshot
	for _, ev := range evs {
		if ev.Kind == contracts.CanonicalEventToolEditProgress {
			gotProgress = ev.ToolEditProgress
		}
	}
	if gotProgress == nil || gotProgress.TargetPath != "doc.md" || gotProgress.RemovedLines != 2 || gotProgress.AddedLines != 3 {
		t.Fatalf("unexpected multi_replace progress: %+v", gotProgress)
	}

	// 非编辑工具即使耗时超过 300ms 也不应发出编辑进度。
	_ = tracker.Start("r", "tc-read", "read_file", "t1", "", "")
	now = now.Add(500 * time.Millisecond)
	evs = tracker.AppendDelta("r", `{"path":"README.md","content":"ignored"}`)
	for _, ev := range evs {
		if ev.Kind == contracts.CanonicalEventToolEditProgress {
			t.Fatalf("non-edit tool must not emit ToolEditProgress: %+v", ev)
		}
	}

	// apply_patch 补丁行统计。
	_ = tracker.Start("p", "tc-patch", "apply_patch", "t1", "", "")
	now = now.Add(400 * time.Millisecond)
	patchBody, _ := json.Marshal("*** Begin Patch\n*** Update File: pkg/a.go\n@@ -1,2 +1,3 @@\n-old\n+new1\n+new2\n*** End Patch\n")
	evs = tracker.AppendDelta("p", `{"patch":`+string(patchBody)+`}`)
	var patchProg *contracts.ToolEditProgressSnapshot
	for _, ev := range evs {
		if ev.Kind == contracts.CanonicalEventToolEditProgress {
			patchProg = ev.ToolEditProgress
		}
	}
	if patchProg == nil || patchProg.TargetPath != "pkg/a.go" || patchProg.AddedLines != 2 || patchProg.RemovedLines != 1 {
		t.Fatalf("unexpected apply_patch progress: %+v", patchProg)
	}
}
