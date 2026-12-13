package harness_test

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/daemon"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
)

type deletePurgerFunc func(context.Context, contracts.HarnessStoragePurgeTarget) error

func (f deletePurgerFunc) PurgeExternalSession(ctx context.Context, target contracts.HarnessStoragePurgeTarget) error {
	return f(ctx, target)
}

func TestDeletePurgeFastPathAndReplay(t *testing.T) {
	ctx := t.Context()
	store, err := storage.Open(filepath.Join(t.TempDir(), "outbox.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	items := []contracts.PendingExternalPurge{
		{PurgeID: "a", OriginSessionID: "s", ExternalSessionID: "ok"},
		{PurgeID: "b", OriginSessionID: "s", ExternalSessionID: "unsupported"},
		{PurgeID: "c", OriginSessionID: "s", ExternalSessionID: "retry"},
	}
	if err := store.EnqueueExternalPurges(ctx, items); err != nil {
		t.Fatal(err)
	}
	transient := true
	worker := harness.NewExternalPurgeWorker(store, deletePurgerFunc(func(_ context.Context, target contracts.HarnessStoragePurgeTarget) error {
		switch target.ExternalSessionID {
		case "unsupported":
			return contracts.ErrUnsupported
		case "retry":
			if transient {
				return context.DeadlineExceeded
			}
		}
		return nil
	}))
	for i, want := range []error{nil, contracts.ErrUnsupported, context.DeadlineExceeded} {
		if err := worker.PurgeNow(ctx, items[i]); !errors.Is(err, want) {
			t.Fatalf("fast purge %d: %v, want %v", i, err, want)
		}
	}
	pending, err := store.ListDueExternalPurges(ctx, 0, 10)
	if err != nil || len(pending) != 1 || pending[0].PurgeID != "c" {
		t.Fatalf("unexpected pending tasks: %+v, err=%v", pending, err)
	}
	transient = false
	if n := worker.DrainOnce(ctx); n != 1 {
		t.Fatalf("replayed %d, want 1", n)
	}
	if n := worker.DrainOnce(ctx); n != 0 {
		t.Fatalf("duplicate replay: %d", n)
	}
}

func TestDeleteSessionExternalPurgeStatus(t *testing.T) {
	ctx := t.Context()
	store, err := storage.Open(filepath.Join(t.TempDir(), "delete.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	worker := harness.NewExternalPurgeWorker(store, deletePurgerFunc(func(ctx context.Context, target contracts.HarnessStoragePurgeTarget) error {
		if _, err := store.GetSession(ctx, target.OriginSessionID); !errors.Is(err, contracts.ErrNotFound) {
			t.Errorf("purge before commit: %v", err)
		}
		switch target.ExternalSessionID {
		case "unsupported":
			return contracts.ErrUnsupported
		case "retry":
			return context.DeadlineExceeded
		}
		return nil
	}))
	pool := daemon.NewDaemonCorePool(daemon.CorePoolConfig{
		Store: store, ExternalPurgeWorker: worker, RollbackFactory: harness.NewRollbackCoordinatorFactory(),
	})
	defer pool.Close(ctx)
	for _, tc := range []struct {
		id           string
		status       corev1.ExternalPurgeStatus
		done, queued uint32
	}{
		{"", corev1.ExternalPurgeStatus_EXTERNAL_PURGE_STATUS_NOT_APPLICABLE, 0, 0},
		{"ok", corev1.ExternalPurgeStatus_EXTERNAL_PURGE_STATUS_COMPLETED, 1, 0},
		{"unsupported", corev1.ExternalPurgeStatus_EXTERNAL_PURGE_STATUS_UNSUPPORTED_BY_AGENT, 0, 0},
		{"retry", corev1.ExternalPurgeStatus_EXTERNAL_PURGE_STATUS_QUEUED_RETRY, 0, 1},
	} {
		sid := "session-" + tc.id
		if err := store.CreateSession(ctx, &contracts.SessionRecord{
			SessionID: sid, Title: sid, WorkspaceRoot: t.TempDir(), HarnessKind: corev1.HarnessKind_HARNESS_KIND_ACP, ExternalSessionID: tc.id,
		}); err != nil {
			t.Fatal(err)
		}
		resp, err := pool.DeleteSession(ctx, &corev1.DeleteSessionRequest{SessionId: sid})
		if err != nil || !resp.GetDeleted() || resp.GetExternalPurgeStatus() != tc.status || resp.GetPurgedExternalCount() != tc.done || resp.GetQueuedExternalCount() != tc.queued {
			t.Fatalf("delete %q: %v, err=%v", sid, resp, err)
		}
	}
}

func TestDeletePurgeRejectsCorruptRedo(t *testing.T) {
	store, err := storage.Open(filepath.Join(t.TempDir(), "redo.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	rec := &contracts.SessionRecord{SessionID: "s", RedoStackJSON: "[{"}
	if _, err := harness.CollectAllRollbackPurges(t.Context(), store, rec, nil); err == nil {
		t.Fatal("corrupt redo stack must block permanent deletion")
	}
}
