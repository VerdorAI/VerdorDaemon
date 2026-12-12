package storage

import (
	"errors"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestDeleteSessionWithPurgesAtomicity(t *testing.T) {
	ctx := t.Context()
	store, path := openTestStore(t)
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID: "s", Title: "delete", WorkspaceRoot: "/tmp", EffectiveCWD: "/tmp",
		HarnessKind: corev1.HarnessKind_HARNESS_KIND_PI, ExternalSessionID: "main",
	}); err != nil {
		t.Fatal(err)
	}
	main := contracts.PendingExternalPurge{PurgeID: "p", OriginSessionID: "s", ExternalSessionID: "main"}
	checkRollback := func(tasks ...contracts.PendingExternalPurge) {
		t.Helper()
		if err := store.DeleteSessionWithPurges(ctx, "s", tasks); err == nil {
			t.Fatal("expected delete to fail")
		}
		if _, err := store.GetSession(ctx, "s"); err != nil {
			t.Fatal(err)
		}
		if items, err := store.ListDueExternalPurges(ctx, 0, 10); err != nil || len(items) != 0 {
			t.Fatalf("partial outbox: %+v, err=%v", items, err)
		}
	}
	checkRollback(main, contracts.PendingExternalPurge{})
	checkRollback(main, main) // INSERT OR IGNORE 不得吞掉主键冲突。
	if _, err := store.sqlDB.ExecContext(ctx, `CREATE TRIGGER fail_delete BEFORE DELETE ON sessions BEGIN SELECT RAISE(ABORT, 'blocked'); END`); err != nil {
		t.Fatal(err)
	}
	checkRollback(main)
	if _, err := store.sqlDB.ExecContext(ctx, `DROP TRIGGER fail_delete`); err != nil {
		t.Fatal(err)
	}
	if err := store.DeleteSessionWithPurges(ctx, "s", []contracts.PendingExternalPurge{main}); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if _, err := reopened.GetSession(ctx, "s"); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("session survived delete: %v", err)
	}
	if items, err := reopened.ListDueExternalPurges(ctx, 0, 10); err != nil || len(items) != 1 || items[0].PurgeID != main.PurgeID {
		t.Fatalf("restart lost outbox: %+v, err=%v", items, err)
	}
}
