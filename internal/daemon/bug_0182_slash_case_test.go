package daemon

import (
	"context"
	"strings"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestHandleSlashCommandPreservesOriginalCaseWhileMatchingCaseInsensitively(t *testing.T) {
	t.Parallel()

	provider := &mockHarnessProvider{
		factory: func(opts contracts.OpenSessionOptions) *mockHarnessSession {
			return newMockHarnessSession(opts.HarnessKind, &corev1.HarnessCapabilities{
				SupportsStreaming: true,
			})
		},
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:       newMemStore(),
		Harnesses:   provider,
		DaemonEpoch: "epoch-bug-0182",
	})
	t.Cleanup(func() { _ = pool.Close(context.Background()) })

	created, err := pool.CreateSession(context.Background(), &corev1.CreateSessionRequest{
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sid := created.GetSession().GetSessionId()

	// 1. 大小写无关匹配内置 /status，同时回显保留用户原始大小写与单前导斜杠。
	statusAck, err := pool.SendSessionCommand(context.Background(), &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "bug-0182-status-case",
		Command: &corev1.SendSessionCommandRequest_SlashCommand{
			SlashCommand: &corev1.SlashCommand{Name: "/Status"},
		},
	})
	if err != nil {
		t.Fatalf("SendSessionCommand(/Status): %v", err)
	}
	if !strings.Contains(statusAck.GetMessage(), "session="+sid) {
		t.Fatalf("expected /Status to match builtin /status, got message=%q", statusAck.GetMessage())
	}

	// 2. 未命中命令时，回显 Command 与错误输出均保留原始大小写且不叠双斜杠。
	unknownAck, err := pool.SendSessionCommand(context.Background(), &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "bug-0182-unknown-case",
		Command: &corev1.SendSessionCommandRequest_SlashCommand{
			SlashCommand: &corev1.SlashCommand{Name: "//Home/User/Downloads/Example.log"},
		},
	})
	if err != nil {
		t.Fatalf("SendSessionCommand(unknown): %v", err)
	}
	if !strings.Contains(unknownAck.GetMessage(), "/Home/User/Downloads/Example.log") {
		t.Fatalf("expected original case preserved in error message, got %q", unknownAck.GetMessage())
	}
	if strings.Contains(unknownAck.GetMessage(), "//Home/") {
		t.Fatalf("expected single leading slash, got %q", unknownAck.GetMessage())
	}

	snap, err := pool.GetSessionSnapshot(context.Background(), &corev1.GetSessionSnapshotRequest{
		SessionId: sid,
	})
	if err != nil {
		t.Fatalf("GetSessionSnapshot: %v", err)
	}
	var sawStatusCmd, sawUnknownCmd string
	for _, ev := range snap.GetRecentEvents() {
		out := ev.GetSlashCommandOutput()
		if out == nil {
			continue
		}
		if !out.GetIsError() && strings.Contains(out.GetOutput(), "session="+sid) {
			sawStatusCmd = out.GetCommand()
		}
		if out.GetIsError() && strings.Contains(out.GetOutput(), "/Home/User/Downloads/Example.log") {
			sawUnknownCmd = out.GetCommand()
		}
	}
	if sawStatusCmd != "/Status" {
		t.Fatalf("expected SlashCommandOutput.Command=/Status, got %q", sawStatusCmd)
	}
	if sawUnknownCmd != "/Home/User/Downloads/Example.log" {
		t.Fatalf("expected SlashCommandOutput.Command=/Home/User/Downloads/Example.log, got %q", sawUnknownCmd)
	}
}
