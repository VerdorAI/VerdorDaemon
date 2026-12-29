package mcpbridge

import (
	"context"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestRouterFinalizeNativeProjectionRecognizesGRPCCanceledCode(t *testing.T) {
	obs := &recordingNativeObserver{}
	router := NewRouter()
	router.SetNativeToolObserver(obs)
	if err := router.RegisterTool(contracts.MCPToolDefinition{
		Name:   "plugin__demo__long_task",
		Source: "plugin",
	}, func(context.Context, contracts.MCPToolCallRequest) (contracts.MCPToolCallResult, error) {
		return contracts.MCPToolCallResult{
			Content: "canceled by upstream",
			IsError: true,
		}, status.Error(codes.Canceled, "upstream canceled")
	}); err != nil {
		t.Fatalf("RegisterTool: %v", err)
	}

	res, err := router.CallTool(context.Background(), contracts.MCPToolCallRequest{
		SessionID:     "sess_cancel_1",
		ToolName:      "plugin__demo__long_task",
		ArgumentsJSON: `{}`,
	})
	if status.Code(err) != codes.Canceled {
		t.Fatalf("expected codes.Canceled, got %v", err)
	}
	if res.NativeProjection.GetPhase() != corev1.NativeToolPhase_NATIVE_TOOL_PHASE_CANCELLED {
		t.Fatalf("expected CANCELLED phase for codes.Canceled, got %v", res.NativeProjection.GetPhase())
	}
	events := obs.snapshot()
	if len(events) < 2 || events[len(events)-1].Meta.GetPhase() != corev1.NativeToolPhase_NATIVE_TOOL_PHASE_CANCELLED {
		t.Fatalf("expected Completed event with CANCELLED phase, got %+v", events)
	}
}
