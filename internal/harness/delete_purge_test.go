package harness_test

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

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

func TestExternalPurgeWorkerContinuesPastFullUnsupportedBatchAndCancelsOnStop(t *testing.T) {
	ctx := t.Context()

	// 1. P1-4.3：前 32 条全为 ErrUnsupported，后 3 条为正常任务；Start 后 drainUntilIdle 必须连续排空全部 35 条。
	store1, err := storage.Open(filepath.Join(t.TempDir(), "unsupported_full_batch.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer store1.Close()

	var batchItems []contracts.PendingExternalPurge
	for i := 0; i < 35; i++ {
		extID := fmt.Sprintf("unsupported-%02d", i)
		if i >= 32 {
			extID = fmt.Sprintf("ok-%02d", i)
		}
		batchItems = append(batchItems, contracts.PendingExternalPurge{
			PurgeID:           fmt.Sprintf("p-%02d", i),
			OriginSessionID:   "s-batch",
			ProviderID:        "antigravity",
			HarnessKind:       corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
			ExternalSessionID: extID,
		})
	}
	if err := store1.EnqueueExternalPurges(ctx, batchItems); err != nil {
		t.Fatal(err)
	}

	var okCleared atomic.Int32
	stub1 := &batchPurgerStub{
		fn: func(targets []contracts.HarnessStoragePurgeTarget) map[int]error {
			errs := make(map[int]error)
			for i, tgt := range targets {
				if len(tgt.ExternalSessionID) >= 11 && tgt.ExternalSessionID[:11] == "unsupported" {
					errs[i] = contracts.ErrUnsupported
				} else {
					okCleared.Add(1)
				}
			}
			return errs
		},
	}
	worker1 := harness.NewExternalPurgeWorker(store1, stub1,
		harness.WithPurgePollInterval(1*time.Hour),
		harness.WithPurgeBatchPace(0),
	)
	worker1.Start(ctx)
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if okCleared.Load() == 3 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	worker1.Stop()
	if got := okCleared.Load(); got != 3 {
		t.Fatalf("P1-4.3 violation: expected drainUntilIdle to advance past 32 ErrUnsupported items and clear 3 ok items, got %d", got)
	}
	rem1, err := store1.ListDueExternalPurges(ctx, 1<<62, 64)
	if err != nil || len(rem1) != 0 {
		t.Fatalf("expected outbox completely drained, got %+v err=%v", rem1, err)
	}

	// 2. P1-4：Stop() 必须立即取消正在执行的 45s 批次且不把停机中断计入失败重试退避！
	store2, err := storage.Open(filepath.Join(t.TempDir(), "stop_cancel_batch.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer store2.Close()

	if err := store2.EnqueueExternalPurges(ctx, []contracts.PendingExternalPurge{
		{PurgeID: "p-hang-1", OriginSessionID: "s-stop", ProviderID: "antigravity", HarnessKind: corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, ExternalSessionID: "hang-1"},
		{PurgeID: "p-hang-2", OriginSessionID: "s-stop", ProviderID: "antigravity", HarnessKind: corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, ExternalSessionID: "hang-2"},
	}); err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{}, 1)
	stopStub := &ctxAwareBatchPurgerStub{
		fn: func(bctx context.Context, targets []contracts.HarnessStoragePurgeTarget) map[int]error {
			select {
			case entered <- struct{}{}:
			default:
			}
			<-bctx.Done()
			errs := make(map[int]error, len(targets))
			for i := range targets {
				errs[i] = bctx.Err()
			}
			return errs
		},
	}
	worker2 := harness.NewExternalPurgeWorker(store2, stopStub, harness.WithPurgePollInterval(1*time.Hour))
	worker2.Start(ctx)
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for worker2 batch start")
	}
	stopStart := time.Now()
	worker2.Stop()
	if elapsed := time.Since(stopStart); elapsed > 1500*time.Millisecond {
		t.Fatalf("Stop() blocked waiting for in-flight 45s batch: took %v", elapsed)
	}
	rem2, err := store2.ListDueExternalPurges(ctx, 1<<62, 10)
	if err != nil || len(rem2) != 2 {
		t.Fatalf("expected both canceled items preserved for next startup, got %+v err=%v", rem2, err)
	}
	for _, it := range rem2 {
		if it.AttemptCount != 0 {
			t.Fatalf("shutdown cancellation must not increment AttemptCount backoff, got %+v", it)
		}
	}
}

type ctxAwareBatchPurgerStub struct {
	fn func(context.Context, []contracts.HarnessStoragePurgeTarget) map[int]error
}

func (s *ctxAwareBatchPurgerStub) PurgeExternalSession(context.Context, contracts.HarnessStoragePurgeTarget) error {
	return errors.New("unexpected single purge")
}

func (s *ctxAwareBatchPurgerStub) PurgeExternalSessionsBatch(ctx context.Context, targets []contracts.HarnessStoragePurgeTarget) map[int]error {
	return s.fn(ctx, targets)
}
