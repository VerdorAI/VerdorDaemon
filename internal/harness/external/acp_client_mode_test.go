package external

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	acp "github.com/coder/acp-go-sdk"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestACPClientCurrentModeUpdateSilentlySyncsWithoutSystemNotice(t *testing.T) {
	sess := &acpSession{
		events: make(chan contracts.CanonicalEvent, 8),
		configOptions: []*corev1.SessionConfigOption{
			{
				Id:           "mode",
				Name:         "权限模式",
				Category:     "mode",
				Kind:         "select",
				CurrentValue: "default",
				Choices: []*corev1.SessionConfigChoice{
					{Value: "default", Label: "默认"},
					{Value: "accept-edits", Label: "自动编辑"},
				},
			},
		},
		closedCh: make(chan struct{}),
	}
	handler := &acpClientHandler{sess: sess}

	err := handler.SessionUpdate(context.Background(), acp.SessionNotification{
		Update: acp.SessionUpdate{
			CurrentModeUpdate: &acp.SessionCurrentModeUpdate{
				CurrentModeId: "accept-edits",
			},
		},
	})
	if err != nil {
		t.Fatalf("SessionUpdate(CurrentModeUpdate) failed: %v", err)
	}

	select {
	case ev := <-sess.events:
		if ev.Kind == contracts.CanonicalEventSystemNotice {
			t.Fatalf("expected NO CanonicalEventSystemNotice for CurrentModeUpdate, got %+v", ev)
		}
		if ev.Kind != contracts.CanonicalEventConfigOptionsUpdated {
			t.Fatalf("expected CanonicalEventConfigOptionsUpdated, got %s", ev.Kind)
		}
		if len(ev.ConfigOptions) != 1 || ev.ConfigOptions[0].GetCurrentValue() != "accept-edits" {
			t.Fatalf("expected synced mode accept-edits, got %+v", ev.ConfigOptions)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for CanonicalEventConfigOptionsUpdated")
	}

	// YOLO 模式下忽略底层默认模式的覆盖，同时仍不发射系统日志。
	sess.mu.Lock()
	sess.autoApprovePermissions = true
	sess.configOptions[0].CurrentValue = "yolo"
	sess.mu.Unlock()

	if err := handler.SessionUpdate(context.Background(), acp.SessionNotification{
		Update: acp.SessionUpdate{
			CurrentModeUpdate: &acp.SessionCurrentModeUpdate{
				CurrentModeId: "default",
			},
		},
	}); err != nil {
		t.Fatalf("SessionUpdate(CurrentModeUpdate in YOLO) failed: %v", err)
	}

	select {
	case ev := <-sess.events:
		t.Fatalf("expected no event in YOLO mode on CurrentModeUpdate, got %+v", ev)
	default:
	}
}

func TestACPClientToolCallLocationsAndDeferredRawInput(t *testing.T) {
	sess := &acpSession{
		events:    make(chan contracts.CanonicalEvent, 16),
		toolCalls: make(map[string]*trackedToolCall),
		closedCh:  make(chan struct{}),
	}
	handler := &acpClientHandler{sess: sess}

	line := int64(42)
	toolName := "read_file"
	if err := handler.SessionUpdate(context.Background(), acp.SessionNotification{
		Update: acp.SessionUpdate{
			ToolCall: &acp.SessionUpdateToolCall{
				ToolCallId: "tc-loc-1",
				Name:       &toolName,
				Title:      "read_file",
				Kind:       acp.ToolKindRead,
				Locations: []acp.ToolCallLocation{
					{Path: "/Users/dev/VerdorDocument/bugs/README.md", Line: &line},
				},
			},
		},
	}); err != nil {
		t.Fatalf("SessionUpdate(ToolCall with Locations) failed: %v", err)
	}

	ev1 := <-sess.events
	if ev1.Kind != contracts.CanonicalEventToolCallStarted {
		t.Fatalf("expected CanonicalEventToolCallStarted, got %s", ev1.Kind)
	}
	if !strings.Contains(ev1.InputJSON, "/Users/dev/VerdorDocument/bugs/README.md") {
		t.Fatalf("expected InputJSON to include location path, got %q", ev1.InputJSON)
	}

	// 位置单独更新时替换旧路径，随后只补充参数也不能丢失路径。
	for _, upd := range []*acp.SessionToolCallUpdate{
		{ToolCallId: "tc-loc-1", Locations: acp.PatchSet([]acp.ToolCallLocation{{Path: "next.go"}})},
		{ToolCallId: "tc-loc-1", RawInput: acp.PatchSet(json.RawMessage(`{"limit":3}`))},
	} {
		if err := handler.SessionUpdate(t.Context(), acp.SessionNotification{Update: acp.SessionUpdate{ToolCallUpdate: upd}}); err != nil {
			t.Fatal(err)
		}
		select {
		case ev := <-sess.events:
			if ev.Kind != contracts.CanonicalEventToolCallStarted || ev.ToolCallID != "tc-loc-1" || !strings.Contains(ev.InputJSON, `"path":"next.go"`) || strings.Contains(ev.InputJSON, `"line"`) {
				t.Fatalf("unexpected location update: %+v", ev)
			}
		default:
			t.Fatal("missing live location update")
		}
	}

	// 场景 2：初始 ToolCall 无入参，后续 ToolCallUpdate 才补充 RawInput 与 Locations
	editName := "edit_file"
	if err := handler.SessionUpdate(context.Background(), acp.SessionNotification{
		Update: acp.SessionUpdate{
			ToolCall: &acp.SessionUpdateToolCall{
				ToolCallId: "tc-deferred-2",
				Name:       &editName,
				Title:      "edit_file",
				Kind:       acp.ToolKindEdit,
			},
		},
	}); err != nil {
		t.Fatalf("SessionUpdate(ToolCall empty) failed: %v", err)
	}
	ev2Start := <-sess.events
	if ev2Start.Kind != contracts.CanonicalEventToolCallStarted {
		t.Fatalf("expected initial ToolCallStarted, got %s", ev2Start.Kind)
	}

	if err := handler.SessionUpdate(context.Background(), acp.SessionNotification{
		Update: acp.SessionUpdate{
			ToolCallUpdate: &acp.SessionToolCallUpdate{
				ToolCallId: "tc-deferred-2",
				RawInput:   acp.PatchSet(json.RawMessage(`{"Path":"/Users/dev/VerdorDesktop/src/app.ts"}`)),
				Status:     acp.PatchSet(acp.ToolCallStatusCompleted),
				RawOutput:  acp.PatchSet(json.RawMessage(`"ok"`)),
			},
		},
	}); err != nil {
		t.Fatalf("SessionUpdate(ToolCallUpdate with deferred RawInput) failed: %v", err)
	}

	ev2Enriched := <-sess.events
	if ev2Enriched.Kind != contracts.CanonicalEventToolCallStarted {
		t.Fatalf("expected enriched ToolCallStarted before completion, got %s", ev2Enriched.Kind)
	}
	if !strings.Contains(ev2Enriched.InputJSON, "/Users/dev/VerdorDesktop/src/app.ts") {
		t.Fatalf("expected deferred RawInput path, got %q", ev2Enriched.InputJSON)
	}
	ev2Done := <-sess.events
	if ev2Done.Kind != contracts.CanonicalEventToolCallCompleted {
		t.Fatalf("expected ToolCallCompleted, got %s", ev2Done.Kind)
	}
}

func TestACPClientToolCallUpdateEnrichesGenericNameToAskQuestion(t *testing.T) {
	sess := &acpSession{
		events:    make(chan contracts.CanonicalEvent, 8),
		toolCalls: make(map[string]*trackedToolCall),
		closedCh:  make(chan struct{}),
	}
	handler := &acpClientHandler{sess: sess}

	askInput := json.RawMessage(`{"questions":[{"question":"是否继续？","options":["继续","取消"]}]}`)
	if err := handler.SessionUpdate(context.Background(), acp.SessionNotification{
		Update: acp.SessionUpdate{
			ToolCall: &acp.SessionUpdateToolCall{
				ToolCallId: "tc-ask-generic-1",
				Title:      "",
				Kind:       acp.ToolKindOther,
				RawInput:   askInput,
			},
		},
	}); err != nil {
		t.Fatalf("SessionUpdate(ToolCall generic) failed: %v", err)
	}
	evStart := <-sess.events
	if evStart.Kind != contracts.CanonicalEventToolCallStarted || evStart.ToolName != string(acp.ToolKindOther) {
		t.Fatalf("expected initial generic ToolCallStarted, got %+v", evStart)
	}

	if err := handler.SessionUpdate(context.Background(), acp.SessionNotification{
		Update: acp.SessionUpdate{
			ToolCallUpdate: &acp.SessionToolCallUpdate{
				ToolCallId: "tc-ask-generic-1",
				Title:      acp.PatchSet("ask_question"),
				Status:     acp.PatchSet(acp.ToolCallStatusCompleted),
			},
		},
	}); err != nil {
		t.Fatalf("SessionUpdate(ToolCallUpdate ask_question) failed: %v", err)
	}

	evEnriched := <-sess.events
	if evEnriched.Kind != contracts.CanonicalEventToolCallStarted || evEnriched.ToolName != "ask_question" {
		t.Fatalf("expected enriched ToolCallStarted(ask_question) before completion, got %+v", evEnriched)
	}
	if !strings.Contains(evEnriched.InputJSON, "是否继续？") {
		t.Fatalf("expected enriched ToolCallStarted to preserve ask_question input, got %q", evEnriched.InputJSON)
	}
	evDone := <-sess.events
	if evDone.Kind != contracts.CanonicalEventToolCallCompleted || evDone.ToolName != "ask_question" {
		t.Fatalf("expected ToolCallCompleted(ask_question), got %+v", evDone)
	}
}
