package workspace_test

import (
	"context"
	"errors"
	"fmt"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/workspace"
)

func ExampleNewManager() {
	mgr := workspace.NewManager(workspace.WithDaemonDir("/tmp/verdor-example"))
	_, err := mgr.ValidateRoot(context.Background(), "relative/path")
	fmt.Println("is_invalid_arg:", errors.Is(err, contracts.ErrInvalidArgument))

	// Output:
	// is_invalid_arg: true
}

func ExampleNewWorkspaceServiceHandler() {
	mgr := workspace.NewManager(workspace.WithDaemonDir("/tmp/verdor-example"))
	resolver := func(_ context.Context, sessionID string) (*corev1.HarnessCapabilities, error) {
		return &corev1.HarnessCapabilities{
			SupportsCheckpointUndo: sessionID == "with-undo",
			UsesCoreModelCatalog:   false,
		}, nil
	}

	handler := workspace.NewWorkspaceServiceHandler(mgr, resolver)
	resp, err := handler.ListCommands(context.Background(), &corev1.ListCommandsRequest{
		SessionId: "no-undo",
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	for _, cmd := range resp.GetCommands() {
		fmt.Println(cmd.GetName())
	}

	// Output:
	// /compact
	// /permission
	// /status
	// /cost
	// /clear
	// /help
}
