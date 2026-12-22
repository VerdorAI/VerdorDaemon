package external

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	acp "github.com/coder/acp-go-sdk"
)

func TestACPSessionExecuteSlashCommandPreservesCaseAndMatchesCaseInsensitively(t *testing.T) {
	t.Parallel()

	sess := &acpSession{
		availableCommands: []acp.AvailableCommand{
			{Name: "review", Description: "Review files"},
		},
		activeTurn: &activeTurnState{id: "turn-busy"},
	}

	// 1. 未命中时保留用户原始大小写且不叠双斜杠。
	_, _, err := sess.ExecuteSlashCommand(context.Background(), "/Home/User/Downloads/Example.log")
	if !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
	if !strings.Contains(err.Error(), "unknown slash command /Home/User/Downloads/Example.log") {
		t.Fatalf("expected original case preserved in error, got %q", err.Error())
	}

	_, _, errDouble := sess.ExecuteSlashCommand(context.Background(), "//Home/User/Downloads/Example.log")
	if !errors.Is(errDouble, contracts.ErrNotFound) || strings.Contains(errDouble.Error(), "//Home/") {
		t.Fatalf("expected single slash in error, got %v", errDouble)
	}

	// 2. 大小写无关命中已公布命令 /Review（因模拟忙态返回 ErrPreconditionFailed 而非 ErrNotFound）。
	_, _, busyErr := sess.ExecuteSlashCommand(context.Background(), "/Review main.go")
	if !errors.Is(busyErr, contracts.ErrPreconditionFailed) {
		t.Fatalf("expected case-insensitive match hitting ErrPreconditionFailed when busy, got %v", busyErr)
	}
}
