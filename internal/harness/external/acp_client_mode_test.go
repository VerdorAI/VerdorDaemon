package external

import (
	"context"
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
