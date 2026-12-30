package storage

import (
	"context"
	"path/filepath"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestSQLiteStoreCountUnarchivedTopLevelSessions(t *testing.T) {
	ctx := context.Background()
	store, err := Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	// 2 条未归档顶层会话 + 1 条派生子会话 + 1 条已归档顶层会话。
	for _, rec := range []*contracts.SessionRecord{
		{SessionID: "top-1", WorkspaceRoot: "/tmp/ws", HarnessKind: corev1.HarnessKind_HARNESS_KIND_BAMBOO, ProviderID: "bamboo"},
		{SessionID: "top-2", WorkspaceRoot: "/tmp/ws", HarnessKind: corev1.HarnessKind_HARNESS_KIND_BAMBOO, ProviderID: "bamboo"},
		{SessionID: "sub-1", WorkspaceRoot: "/tmp/ws", ParentSessionID: "top-1", SubSessionDepth: 1, HarnessKind: corev1.HarnessKind_HARNESS_KIND_BAMBOO, ProviderID: "bamboo"},
		{SessionID: "arch-1", WorkspaceRoot: "/tmp/ws", HarnessKind: corev1.HarnessKind_HARNESS_KIND_BAMBOO, ProviderID: "bamboo"},
	} {
		if err := store.CreateSession(ctx, rec); err != nil {
			t.Fatalf("CreateSession(%s): %v", rec.SessionID, err)
		}
	}
	if err := store.ArchiveSessions(ctx, []*corev1.SessionArchiveSnapshot{{
		SessionId:      "arch-1",
		ArchivedUnixMs: 1700000000000,
	}}); err != nil {
		t.Fatalf("ArchiveSessions: %v", err)
	}

	got, err := store.CountUnarchivedTopLevelSessions(ctx)
	if err != nil {
		t.Fatalf("CountUnarchivedTopLevelSessions: %v", err)
	}
	if got != 2 {
		t.Fatalf("CountUnarchivedTopLevelSessions = %d, want 2", got)
	}
}
