package daemon

import (
	"context"
	"errors"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc"
)

type bug0107WatchStream struct {
	grpc.ServerStream
	ctx context.Context
	ch  chan *corev1.SessionServerFrame
}

func (s *bug0107WatchStream) Context() context.Context { return s.ctx }
func (s *bug0107WatchStream) Send(frame *corev1.SessionServerFrame) error {
	select {
	case s.ch <- frame:
		return nil
	case <-s.ctx.Done():
		return s.ctx.Err()
	}
}

func TestBug0107_ApprovalResolveNonBlockingAndExecutionFailureVisible(t *testing.T) {
	ctx := context.Background()
	broker := NewApprovalBroker(nil)
	sideEffectStarted := make(chan struct{}, 1)
	releaseSideEffect := make(chan struct{})

	actor := NewSessionActor(SessionActorConfig{
		Session: &contracts.SessionRecord{
			SessionID:   "sess-0107",
			HarnessKind: corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		},
		Approvals: broker,
		OnResolveMountApproval: func(execCtx context.Context, approvalID string, decision contracts.ApprovalDecision) (bool, error) {
			select {
			case sideEffectStarted <- struct{}{}:
			default:
			}
			select {
			case <-releaseSideEffect:
				return true, errors.New("plugin side effect exploded")
			case <-execCtx.Done():
				return true, execCtx.Err()
			}
		},
	})
	defer func() { _ = actor.Close(ctx) }()

	if err := broker.Register(ctx, &contracts.ApprovalRecord{
		ApprovalID: "apr-0107-1",
		SessionID:  "sess-0107",
		TurnID:     "turn-1",
		ToolCallID: "tc-1",
		ToolName:   "plugin__demo__deploy",
	}); err != nil {
		t.Fatalf("Register approval: %v", err)
	}

	watchCtx, watchCancel := context.WithCancel(ctx)
	defer watchCancel()
	stream := &bug0107WatchStream{ctx: watchCtx, ch: make(chan *corev1.SessionServerFrame, 64)}
	go func() {
		_ = actor.WatchSession(0, stream)
	}()

	// 等待 WatchAttached 帧确认订阅已建立
	select {
	case frame := <-stream.ch:
		if frame.GetWatchAttached() == nil {
			t.Fatalf("expected WatchAttached first frame, got %+v", frame)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for WatchAttached")
	}

	start := time.Now()
	ack, err := actor.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   "sess-0107",
		ClientCmdId: "cmd-apr-0107-1",
		Command: &corev1.SendSessionCommandRequest_ResolveApproval{
			ResolveApproval: &corev1.ResolveApprovalCommand{
				ApprovalId: "apr-0107-1",
				Decision:   corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
			},
		},
	}, ClientIdentity{ID: "desktop-1", Kind: "desktop"})
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("ResolveApproval returned error: %v", err)
	}
	if elapsed > 200*time.Millisecond {
		t.Fatalf("ResolveApproval blocked actor loop for %v", elapsed)
	}
	if ack.GetStatus() != corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED {
		t.Fatalf("unexpected ack status: %v", ack.GetStatus())
	}
	if ack.GetApprovalExecution().GetState() != corev1.ApprovalExecutionState_APPROVAL_EXECUTION_STATE_PENDING {
		t.Fatalf("expected initial PENDING approval execution, got %+v", ack.GetApprovalExecution())
	}

	// 确认副作用 Worker 已在后台运行，但 Actor 主循环仍能立即响应并发查询（控制面零冻结）。
	select {
	case <-sideEffectStarted:
	case <-time.After(2 * time.Second):
		t.Fatalf("side effect worker did not start")
	}

	queryStart := time.Now()
	resDuringRun, err := actor.GetCommandResult(ctx, "cmd-apr-0107-1")
	if err != nil {
		t.Fatalf("GetCommandResult while worker blocked failed: %v", err)
	}
	if time.Since(queryStart) > 200*time.Millisecond {
		t.Fatalf("Actor control plane was blocked during side effect execution")
	}
	if !resDuringRun.GetFound() {
		t.Fatalf("expected command result found")
	}

	// 释放副作用让其返回错误，验证 ApprovalExecutionChangedEvent 广播 FAILED 与失败原因。
	close(releaseSideEffect)

	var seenFailed *corev1.ApprovalExecution
	deadline := time.After(2 * time.Second)
	for seenFailed == nil {
		select {
		case frame := <-stream.ch:
			if ev := frame.GetApprovalExecutionChanged(); ev != nil {
				exec := ev.GetExecution()
				if exec.GetApprovalId() == "apr-0107-1" &&
					exec.GetState() == corev1.ApprovalExecutionState_APPROVAL_EXECUTION_STATE_FAILED {
					seenFailed = exec
				}
			}
		case <-deadline:
			t.Fatalf("timed out waiting for APPROVAL_EXECUTION_STATE_FAILED event")
		}
	}
	if seenFailed.GetFailureReason() != "plugin side effect exploded" {
		t.Fatalf("unexpected failure reason: %q", seenFailed.GetFailureReason())
	}

	// 验证 GetCommandResult 与 SnapshotApprovalExecutions 均可查到权威失败态与原因。
	resAfter, err := actor.GetCommandResult(ctx, "cmd-apr-0107-1")
	if err != nil {
		t.Fatalf("GetCommandResult after failure: %v", err)
	}
	if resAfter.GetOperationState() != corev1.CommandOperationState_COMMAND_OPERATION_STATE_FAILED {
		t.Fatalf("expected COMMAND_OPERATION_STATE_FAILED, got %v", resAfter.GetOperationState())
	}
	if resAfter.GetApprovalExecution().GetState() != corev1.ApprovalExecutionState_APPROVAL_EXECUTION_STATE_FAILED ||
		resAfter.GetApprovalExecution().GetFailureReason() != "plugin side effect exploded" {
		t.Fatalf("unexpected command result approval_execution: %+v", resAfter.GetApprovalExecution())
	}

	execs := actor.SnapshotApprovalExecutions()
	if len(execs) != 1 || execs[0].GetState() != corev1.ApprovalExecutionState_APPROVAL_EXECUTION_STATE_FAILED {
		t.Fatalf("unexpected SnapshotApprovalExecutions: %+v", execs)
	}
}
