package daemon

import (
	"context"
	"path/filepath"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestSessionServerComposerDraftRPCAndSnapshot(t *testing.T) {
	ctx := context.Background()
	store, err := storage.Open(filepath.Join(t.TempDir(), "verdor.db"))
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer func() { _ = store.Close() }()

	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     "sess_rpc_draft",
		Title:         "RPC Draft",
		WorkspaceRoot: "/tmp/ws",
		CreatedUnixMs: 1000,
		UpdatedUnixMs: 1000,
	}); err != nil {
		t.Fatalf("create session: %v", err)
	}

	pool := &DaemonCorePool{store: store}
	server := NewSessionServer(pool)

	if _, err := server.GetComposerDraft(ctx, &corev1.GetComposerDraftRequest{}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for empty draft_key, got %v", err)
	}

	draftKey := contracts.SessionDraftKey("sess_rpc_draft")
	upResp, err := server.UpsertComposerDraft(ctx, &corev1.UpsertComposerDraftRequest{
		Draft: &corev1.ComposerDraft{
			DraftKey:  draftKey,
			SessionId: "sess_rpc_draft",
			Markup:    "草稿持久化测试",
		},
	})
	if err != nil || upResp.GetDraft().GetMarkup() != "草稿持久化测试" {
		t.Fatalf("upsert draft failed: resp=%+v err=%v", upResp, err)
	}

	getResp, err := server.GetComposerDraft(ctx, &corev1.GetComposerDraftRequest{DraftKey: draftKey})
	if err != nil || getResp.GetDraft().GetMarkup() != "草稿持久化测试" {
		t.Fatalf("get draft failed: resp=%+v err=%v", getResp, err)
	}

	snapResp, err := server.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: "sess_rpc_draft"})
	if err != nil {
		t.Fatalf("get session snapshot failed: %v", err)
	}
	if snapResp.GetComposerDraft().GetMarkup() != "草稿持久化测试" {
		t.Fatalf("snapshot did not include persisted draft: %+v", snapResp.GetComposerDraft())
	}

	if _, err := server.DeleteComposerDraft(ctx, &corev1.DeleteComposerDraftRequest{DraftKey: draftKey}); err != nil {
		t.Fatalf("delete draft failed: %v", err)
	}
	afterDel, err := server.GetComposerDraft(ctx, &corev1.GetComposerDraftRequest{DraftKey: draftKey})
	if err != nil || afterDel.GetDraft() != nil {
		t.Fatalf("expected nil draft after delete, got resp=%+v err=%v", afterDel, err)
	}
}
