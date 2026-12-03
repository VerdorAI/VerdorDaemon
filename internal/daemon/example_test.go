package daemon_test

import (
	"context"
	"fmt"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/daemon"
)

func ExampleListSlashCommandsForCapabilities() {
	cmds := daemon.ListSlashCommandsForCapabilities(&corev1.HarnessCapabilities{
		SupportsCheckpointUndo: false,
	})
	for _, cmd := range cmds {
		fmt.Printf("%s available=%v\n", cmd.GetName(), cmd.GetAvailable())
	}

	// Output:
	// /help available=true
	// /status available=true
	// /cost available=true
	// /clear available=true
	// /undo available=false
	// /redo available=false
}

func ExampleNewApprovalBroker() {
	ctx := context.Background()
	broker := daemon.NewApprovalBroker(nil)

	if err := broker.Register(ctx, &contracts.ApprovalRecord{
		ApprovalID: "apr-1",
		SessionID:  "sess-1",
		ToolCallID: "tc-1",
		ToolName:   "bash",
	}); err != nil {
		fmt.Println("register error:", err)
		return
	}

	rec, already, err := broker.Resolve(ctx, "sess-1", "apr-1", contracts.ApprovalDecision{
		Kind: corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
	}, "client-desktop")
	fmt.Printf("first: err=%v already=%v winner=%s decision=%s\n",
		err, already, rec.ResolvedByClientID, rec.Decision.String())

	// Output:
	// first: err=<nil> already=false winner=client-desktop decision=APPROVAL_DECISION_KIND_ALLOW
}

func ExampleNewNoticeBus() {
	bus := daemon.NewNoticeBus("epoch-example", 0)
	defer bus.Close()

	frame := bus.Publish(&corev1.DaemonStatusNotice{
		DaemonEpoch: "epoch-example",
		Level:       "info",
		Message:     "ready",
	})
	fmt.Printf("notice_id=%d level=%s\n", frame.GetNoticeId(), frame.GetDaemonStatus().GetLevel())

	// Output:
	// notice_id=1 level=info
}
