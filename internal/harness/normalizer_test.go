package harness_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/VerdorAI/VerdorDaemon/internal/harness"
)

type trackingNormalizer struct {
	lines   []string
	flushed int
}

func (n *trackingNormalizer) Feed(raw []byte, emit *harness.EventEmitter) error {
	var payload struct {
		Text string `json:"text"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return err
	}
	n.lines = append(n.lines, payload.Text)
	emit.EmitText("", payload.Text)
	return nil
}

func (n *trackingNormalizer) Flush(_ *harness.EventEmitter) error {
	n.flushed++
	return nil
}

func TestReadLineFrames_LargeLineOver64KiBAndMaxFrameGuard(t *testing.T) {
	ctx := context.Background()
	largeText := strings.Repeat("幽篁A", 90*1024/7) // > 90 KiB，远超 bufio.Scanner 默认 64 KiB 上限
	line1, err := json.Marshal(map[string]string{"text": largeText})
	if err != nil {
		t.Fatalf("marshal large line: %v", err)
	}
	if len(line1) <= 64*1024 {
		t.Fatalf("expected large line > 64KiB, got %d", len(line1))
	}
	// 包含 CRLF、空行以及无末尾换行符的最后一行。
	input := append([]byte{}, line1...)
	input = append(input, []byte("\r\n\n   \n{\"text\":\"tail-no-newline\"}")...)

	em := harness.NewEventEmitter(16)
	norm := &trackingNormalizer{}
	if err := harness.ReadLineFrames(ctx, bytes.NewReader(input), 0, em, norm); err != nil {
		t.Fatalf("ReadLineFrames failed on >64KiB line: %v", err)
	}
	em.Close()

	if norm.flushed != 1 {
		t.Fatalf("expected Flush called once, got %d", norm.flushed)
	}
	if len(norm.lines) != 2 || norm.lines[0] != largeText || norm.lines[1] != "tail-no-newline" {
		t.Fatalf("unexpected decoded lines count=%d", len(norm.lines))
	}

	// 验证超过自定义 maxFrameBytes 时触发 ErrFrameTooLarge 保护。
	oversized := strings.Repeat("x", 128) + "\n{\"text\":\"after\"}\n"
	em2 := harness.NewEventEmitter(8)
	defer em2.Close()
	err = harness.ReadLineFrames(ctx, strings.NewReader(oversized), 64, em2, harness.JSONLineNormalizerFunc(func(line []byte, _ *harness.EventEmitter) error {
		return nil
	}))
	if !errors.Is(err, harness.ErrFrameTooLarge) {
		t.Fatalf("expected ErrFrameTooLarge, got %v", err)
	}
}

type tinyChunkReader struct {
	data      []byte
	offset    int
	stepSizes []int
	stepIdx   int
}

func (r *tinyChunkReader) Read(p []byte) (int, error) {
	if r.offset >= len(r.data) {
		return 0, io.EOF
	}
	step := r.stepSizes[r.stepIdx%len(r.stepSizes)]
	r.stepIdx++
	if step > len(p) {
		step = len(p)
	}
	rem := len(r.data) - r.offset
	if step > rem {
		step = rem
	}
	n := copy(p[:step], r.data[r.offset:r.offset+step])
	r.offset += n
	return n, nil
}

func TestStreamUTF8Chunks_SplitMultibyteRunesAcrossTinyReads(t *testing.T) {
	want := "嘿嘿~ 幽篁守护内核多形态输出归一化测试 💖🎮🍫 (´∀｀)"
	reader := &tinyChunkReader{
		data:      []byte(want),
		stepSizes: []int{1, 2, 1, 3, 2}, // 刻意在每个多字节中文与 4 字节 Emoji 中间切断
	}

	em := harness.NewEventEmitter(128)
	if err := harness.StreamUTF8Chunks(context.Background(), reader, em, harness.PlainTextNormalizer{ItemID: "plain-1"}); err != nil {
		t.Fatalf("StreamUTF8Chunks failed: %v", err)
	}
	em.Close()

	var got strings.Builder
	for ev := range em.Events() {
		if !utf8.ValidString(ev.TextDelta) || strings.ContainsRune(ev.TextDelta, utf8.RuneError) {
			t.Fatalf("received corrupted UTF-8 delta: %q", ev.TextDelta)
		}
		if ev.ItemID != "plain-1" {
			t.Fatalf("expected ItemID plain-1, got %q", ev.ItemID)
		}
		got.WriteString(ev.TextDelta)
	}
	if got.String() != want {
		t.Fatalf("joined UTF-8 output mismatch:\nwant: %q\ngot:  %q", want, got.String())
	}
}

func TestReadSSEFrames_MultilineDataCommentsAndDoneSentinel(t *testing.T) {
	stream := strings.Join([]string{
		": keep-alive comment",
		"event: delta",
		"id: evt-1",
		"data: line-one",
		"data: line-two",
		"",
		"data: {\"ok\":true}",
		"",
		"data: [DONE]",
		"",
		"data: should-not-be-delivered",
		"",
	}, "\n")

	var events []harness.SSEEvent
	err := harness.ReadSSEFrames(context.Background(), strings.NewReader(stream), 4096, func(ev harness.SSEEvent) error {
		events = append(events, ev)
		return nil
	})
	if err != nil {
		t.Fatalf("ReadSSEFrames failed: %v", err)
	}
	if len(events) != 2 {
		t.Fatalf("expected 2 SSE events before [DONE], got %d: %+v", len(events), events)
	}
	if events[0].Event != "delta" || events[0].ID != "evt-1" || string(events[0].Data) != "line-one\nline-two" {
		t.Fatalf("unexpected first SSE event: %+v", events[0])
	}
	if events[1].Event != "message" || string(events[1].Data) != `{"ok":true}` {
		t.Fatalf("unexpected second SSE event: %+v", events[1])
	}

	// 验证多行 data 累积超出 maxFrameBytes 时精确返回 ErrFrameTooLarge。
	hugeSSE := "data: " + strings.Repeat("a", 40) + "\ndata: " + strings.Repeat("b", 40) + "\n\n"
	err = harness.ReadSSEFrames(context.Background(), strings.NewReader(hugeSSE), 64, func(_ harness.SSEEvent) error {
		return nil
	})
	if !errors.Is(err, harness.ErrFrameTooLarge) {
		t.Fatalf("expected ErrFrameTooLarge for oversized SSE payload, got %v", err)
	}
}
