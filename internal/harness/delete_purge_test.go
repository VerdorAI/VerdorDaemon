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

type batchPurgerStub struct {
	batchCalls int
	fn         func([]contracts.HarnessStoragePurgeTarget) map[int]error
}

func (b *batchPurgerStub) PurgeExternalSession(context.Context, contracts.HarnessStoragePurgeTarget) error {
	return errors.New("unexpected single purge when batch purger is available")
}

func (b *batchPurgerStub) PurgeExternalSessionsBatch(_ context.Context, targets []contracts.HarnessStoragePurgeTarget) map[int]error {
	b.batchCalls++
	return b.fn(targets)
}

func TestExternalPurgeWorkerBatchDrainPartialFailureIsolation(t *testing.T) {
	ctx := t.Context()
	store, err := storage.Open(filepath.Join(t.TempDir(), "batch_outbox.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	items := []contracts.PendingExternalPurge{
		{PurgeID: "p1", OriginSessionID: "s1", ProviderID: "antigravity", HarnessKind: corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, ExternalSessionID: "ok-1"},
		{PurgeID: "p2", OriginSessionID: "s1", ProviderID: "antigravity", HarnessKind: corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, ExternalSessionID: "fail-1"},
		{PurgeID: "p3", OriginSessionID: "s1", ProviderID: "antigravity", HarnessKind: corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, ExternalSessionID: "ok-2"},
	}
	if err := store.EnqueueExternalPurges(ctx, items); err != nil {
		t.Fatal(err)
	}
	stub := &batchPurgerStub{
		fn: func(targets []contracts.HarnessStoragePurgeTarget) map[int]error {
			errs := make(map[int]error)
			for i, tgt := range targets {
				if tgt.ExternalSessionID == "fail-1" {
					errs[i] = errors.New("simulated left snapshot on disk")
				}
			}
			return errs
		},
	}
	worker := harness.NewExternalPurgeWorker(store, stub, harness.WithPurgeBatchPace(0))
	completed := worker.DrainOnce(ctx)
	if completed != 2 {
		t.Fatalf("expected 2 succeeded items in batch, got %d", completed)
	}
	if stub.batchCalls != 1 {
		t.Fatalf("expected 1 batched purge call, got %d", stub.batchCalls)
	}
	// 仅 fail-1 被退避重排，ok-1 / ok-2 已结清删除。
	dueLater, err := store.ListDueExternalPurges(ctx, 1<<62, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(dueLater) != 1 || dueLater[0].ExternalSessionID != "fail-1" || dueLater[0].AttemptCount != 1 {
		t.Fatalf("expected only fail-1 rescheduled with attempt=1, got %+v", dueLater)
	}
}
