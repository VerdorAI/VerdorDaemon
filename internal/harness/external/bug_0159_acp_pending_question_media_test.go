package external

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	acp "github.com/coder/acp-go-sdk"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

type capturedACPPrompt struct {
	ID     int64
	Blocks []map[string]any
}

func startRawACPPipeSession(t *testing.T) (*acpSession, *bufio.Scanner, io.WriteCloser, func()) {
	t.Helper()
	requestsR, requestsW := io.Pipe()
	responsesR, responsesW := io.Pipe()

	mux := &acpMuxConnection{sessions: map[acp.SessionId]*acpSession{}}
	s := &acpSession{
		kind:              corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		providerID:        "antigravity",
		externalSessionID: "ext-sess-0159",
		caps:              &corev1.HarnessCapabilities{SupportsSteer: true},
		agyTurnUsage:      true,
		events:            make(chan contracts.CanonicalEvent, 64),
		toolCalls:         make(map[string]*trackedToolCall),
		pendingApprovals:  make(map[string]*pendingApproval),
		closedCh:          make(chan struct{}),
		eventsClosed:      make(chan struct{}),
	}
	mux.sessions["ext-sess-0159"] = s
	s.conn = acp.NewClientSideConnection(&acpMuxClientHandler{conn: mux}, requestsW, responsesR)

	scanner := bufio.NewScanner(requestsR)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)

	cleanup := func() {
		_ = requestsW.Close()
		_ = responsesW.Close()
		_ = requestsR.Close()
		_ = responsesR.Close()
	}
	t.Cleanup(cleanup)
	return s, scanner, responsesW, cleanup
}

func readNextACPPrompt(t *testing.T, scanner *bufio.Scanner) capturedACPPrompt {
	t.Helper()
	type wirePrompt struct {
		ID     int64  `json:"id"`
		Method string `json:"method"`
		Params struct {
			Prompt []map[string]any `json:"prompt"`
		} `json:"params"`
	}
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var req wirePrompt
		if err := json.Unmarshal([]byte(line), &req); err != nil {
			t.Fatalf("unmarshal wire request %q: %v", line, err)
		}
		if req.Method == "session/prompt" {
			return capturedACPPrompt{ID: req.ID, Blocks: req.Params.Prompt}
		}
	}
	t.Fatalf("ACP request stream closed unexpectedly (err=%v)", scanner.Err())
	return capturedACPPrompt{}
}

func TestBug0159_ACPPendingQuestionMediaTwoStageUnblockAndDelivery(t *testing.T) {
	s, scanner, responses, _ := startRawACPPipeSession(t)
	imgBytes := []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n', 0x00, 0x00}
	wantImgB64 := base64.StdEncoding.EncodeToString(imgBytes)

	serverDone := make(chan struct{})
	go func() {
		defer close(serverDone)
		// 1. 收到带图片的原始 Prompt：模拟 agy 1.6.0 精确返回 JSON-RPC -32602 拒收
		p1 := readNextACPPrompt(t, scanner)
		hasImg1 := false
		for _, b := range p1.Blocks {
			if b["type"] == "image" {
				hasImg1 = true
			}
		}
		if !hasImg1 {
			t.Errorf("expected initial prompt to contain image block, got %+v", p1.Blocks)
		}
		_, _ = fmt.Fprintf(responses,
			`{"jsonrpc":"2.0","id":%d,"error":{"code":-32602,"message":"Media attachments can't answer the agent's pending question; reply in text"}}`+"\n",
			p1.ID,
		)

		// 2. 驱动自动进入阶段一：必须发送纯文本解封 Prompt（零 image 块且保留用户文本）
		p2 := readNextACPPrompt(t, scanner)
		if len(p2.Blocks) != 1 || p2.Blocks[0]["type"] != "text" {
			t.Errorf("expected stage-1 unblock prompt to be text-only, got %+v", p2.Blocks)
		}
		stage1Text, _ := p2.Blocks[0]["text"].(string)
		if !strings.Contains(stage1Text, "我给你附上截图了") {
			t.Errorf("expected stage-1 text to retain user prompt, got %q", stage1Text)
		}
		// 模拟 agy 解除 ask_question 并返回阶段一应答
		_, _ = fmt.Fprintln(responses,
			`{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"ext-sess-0159","update":{"sessionUpdate":"tool_call_update","toolCallId":"tc-ask-1","title":"ask_question","status":"completed","rawOutput":"A1: 我给你附上截图了"}}}`)
		_, _ = fmt.Fprintln(responses,
			`{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"ext-sess-0159","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"好的，等待图片。"}}}}`)
		_, _ = fmt.Fprintf(responses,
			`{"jsonrpc":"2.0","id":%d,"result":{"stopReason":"end_turn","usage":{"inputTokens":120,"outputTokens":25,"totalTokens":145}}}`+"\n",
			p2.ID,
		)

		// 3. 驱动紧接着发送阶段二：必须携带原始 base64 图片块与用户文本
		p3 := readNextACPPrompt(t, scanner)
		foundImg := false
		foundText := false
		for _, b := range p3.Blocks {
			if b["type"] == "image" && b["data"] == wantImgB64 && b["mimeType"] == "image/png" {
				foundImg = true
			}
			if b["type"] == "text" {
				if txt, _ := b["text"].(string); strings.Contains(txt, "我给你附上截图了") {
					foundText = true
				}
			}
		}
		if !foundImg || !foundText {
			t.Errorf("expected stage-2 follow-up prompt to include original image and text, got %+v", p3.Blocks)
		}
		_, _ = fmt.Fprintln(responses,
			`{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"ext-sess-0159","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"我看到截图里的错位了，马上修复。"}}}}`)
		_, _ = fmt.Fprintf(responses,
			`{"jsonrpc":"2.0","id":%d,"result":{"stopReason":"end_turn","usage":{"inputTokens":480,"outputTokens":75,"totalTokens":555}}}`+"\n",
			p3.ID,
		)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	handle, err := s.StartTurn(ctx, contracts.TurnInput{
		TurnID:             "turn-0159-img",
		Prompt:             "我给你附上截图了",
		WaitingForDecision: true,
		Attachments: []contracts.TurnAttachment{
			{
				Name:     "screenshot.png",
				MimeType: "image/png",
				Kind:     corev1.AttachmentKind_ATTACHMENT_KIND_IMAGE,
				Data:     imgBytes,
			},
		},
	})
	if err != nil {
		t.Fatalf("StartTurn with pending-question image failed: %v", err)
	}
	if handle.TurnID != "turn-0159-img" {
		t.Fatalf("unexpected TurnID: %q", handle.TurnID)
	}

	var texts []string
	var settled *contracts.CanonicalEvent
	deadline := time.After(5 * time.Second)
	for settled == nil {
		select {
		case ev := <-s.events:
			if ev.Kind == contracts.CanonicalEventTextDelta {
				texts = append(texts, ev.TextDelta)
			}
			if ev.Kind == contracts.CanonicalEventTurnSettled {
				cp := ev
				settled = &cp
			}
		case <-deadline:
			t.Fatal("timed out waiting for turn settlement")
		}
	}
	<-serverDone

	if settled.TurnStatus != corev1.TurnStatus_TURN_STATUS_COMPLETED {
		t.Fatalf("expected COMPLETED, got %v (err=%q)", settled.TurnStatus, settled.ErrorMessage)
	}
	if settled.Usage == nil || settled.Usage.InputTokens != 600 || settled.Usage.OutputTokens != 100 {
		t.Fatalf("expected merged stage-1 + stage-2 usage (600/100), got %+v", settled.Usage)
	}
	joined := strings.Join(texts, "")
	if !strings.Contains(joined, "我看到截图里的错位了") {
		t.Fatalf("expected model response after viewing screenshot, got %q", joined)
	}
}

func TestBug0159_ACPPendingQuestionForcedRejectionFailsPreflightCleanly(t *testing.T) {
	s, scanner, responses, _ := startRawACPPipeSession(t)
	imgBytes := []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n'}

	go func() {
		// 强制拒单路径：直发与阶段一解封均被上游零输出 -32602 拒收
		p1 := readNextACPPrompt(t, scanner)
		_, _ = fmt.Fprintf(responses,
			`{"jsonrpc":"2.0","id":%d,"error":{"code":-32602,"message":"Media attachments can't answer the agent's pending question; reply in text"}}`+"\n",
			p1.ID,
		)
		p2 := readNextACPPrompt(t, scanner)
		_, _ = fmt.Fprintf(responses,
			`{"jsonrpc":"2.0","id":%d,"error":{"code":-32602,"message":"Media attachments can't answer the agent's pending question; reply in text"}}`+"\n",
			p2.ID,
		)

		// 紧接着允许一条纯文本回复正常通过，验证活跃槽位已立即释放
		p3 := readNextACPPrompt(t, scanner)
		_, _ = fmt.Fprintf(responses, `{"jsonrpc":"2.0","id":%d,"result":{"stopReason":"end_turn"}}`+"\n", p3.ID)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err := s.StartTurn(ctx, contracts.TurnInput{
		TurnID:             "turn-0159-reject",
		Prompt:             "附带截图",
		WaitingForDecision: true,
		Attachments: []contracts.TurnAttachment{
			{
				Name:     "shot.png",
				MimeType: "image/png",
				Kind:     corev1.AttachmentKind_ATTACHMENT_KIND_IMAGE,
				Data:     imgBytes,
			},
		},
	})
	if err == nil {
		t.Fatal("expected StartTurn to fail synchronously on forced preflight rejection")
	}
	if !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("expected wrapped ErrPreconditionFailed, got %v", err)
	}
	if !strings.Contains(err.Error(), "当前提问仅支持纯文本回复") {
		t.Fatalf("expected user-facing Chinese error, got %q", err.Error())
	}

	// 零幽灵结算帧：不向 Actor 发射 TurnSettled
	select {
	case ev := <-s.events:
		t.Fatalf("expected no emitted events on preflight rejection, got %+v", ev)
	case <-time.After(50 * time.Millisecond):
	}

	// 紧接着发送纯文本回复必须立即受理，不能被残留的 activeTurn 卡住
	if _, err := s.StartTurn(ctx, contracts.TurnInput{
		TurnID:             "turn-0159-text-ok",
		Prompt:             "选 A 方案",
		WaitingForDecision: true,
	}); err != nil {
		t.Fatalf("follow-up text StartTurn after preflight rejection failed: %v", err)
	}
	select {
	case ev := <-s.events:
		if ev.Kind != contracts.CanonicalEventTurnSettled || ev.TurnStatus != corev1.TurnStatus_TURN_STATUS_COMPLETED {
			t.Fatalf("unexpected follow-up event: %+v", ev)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for follow-up text turn settlement")
	}
}
