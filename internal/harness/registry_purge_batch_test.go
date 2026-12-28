package harness

import (
	"context"
	"errors"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

type stubHangSinglePurgeDriver struct {
	providerID string
	kind       corev1.HarnessKind
}

func (d *stubHangSinglePurgeDriver) Kind() corev1.HarnessKind { return d.kind }
func (d *stubHangSinglePurgeDriver) ProviderID() string       { return d.providerID }
func (d *stubHangSinglePurgeDriver) Probe(context.Context, *contracts.HarnessConfigEntry) *corev1.HarnessInfo {
	return &corev1.HarnessInfo{Kind: d.kind}
}
func (d *stubHangSinglePurgeDriver) Open(context.Context, contracts.OpenSessionOptions, *contracts.HarnessConfigEntry, DriverDeps) (contracts.HarnessSession, error) {
	return nil, contracts.ErrUnsupported
}
func (d *stubHangSinglePurgeDriver) PurgeExternalSession(ctx context.Context, _ contracts.HarnessStoragePurgeTarget) error {
	<-ctx.Done()
	return ctx.Err()
}

type stubFastBatchPurgeDriver struct {
	providerID string
	kind       corev1.HarnessKind
	purgedIDs  []string
}

func (d *stubFastBatchPurgeDriver) Kind() corev1.HarnessKind { return d.kind }
func (d *stubFastBatchPurgeDriver) ProviderID() string       { return d.providerID }
func (d *stubFastBatchPurgeDriver) Probe(context.Context, *contracts.HarnessConfigEntry) *corev1.HarnessInfo {
	return &corev1.HarnessInfo{Kind: d.kind}
}
func (d *stubFastBatchPurgeDriver) Open(context.Context, contracts.OpenSessionOptions, *contracts.HarnessConfigEntry, DriverDeps) (contracts.HarnessSession, error) {
	return nil, contracts.ErrUnsupported
}
func (d *stubFastBatchPurgeDriver) PurgeExternalSession(context.Context, contracts.HarnessStoragePurgeTarget) error {
	return nil
}
func (d *stubFastBatchPurgeDriver) PurgeExternalSessionsBatch(ctx context.Context, targets []contracts.HarnessStoragePurgeTarget) map[int]error {
	errs := make(map[int]error)
	for i, tgt := range targets {
		if ctx.Err() != nil {
			errs[i] = ctx.Err()
			continue
		}
		d.purgedIDs = append(d.purgedIDs, tgt.ExternalSessionID)
	}
	return errs
}

func TestRegistryPurgeExternalSessionsBatchIsolatesSingleItemTimeoutAndCanceledCtx(t *testing.T) {
	orig := fallbackSinglePurgeItemTimeout
	fallbackSinglePurgeItemTimeout = 40 * time.Millisecond
	t.Cleanup(func() { fallbackSinglePurgeItemTimeout = orig })

	hangDrv := &stubHangSinglePurgeDriver{providerID: "hang-acp", kind: corev1.HarnessKind_HARNESS_KIND_ACP}
	fastDrv := &stubFastBatchPurgeDriver{providerID: "antigravity", kind: corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY}

	reg := NewRegistry(DriverDeps{}, hangDrv, fastDrv)

	targets := []contracts.HarnessStoragePurgeTarget{
		{ProviderID: "hang-acp", HarnessKind: corev1.HarnessKind_HARNESS_KIND_ACP, ExternalSessionID: "hung-1"},
		{ProviderID: "antigravity", HarnessKind: corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, ExternalSessionID: "agy-1"},
		{ProviderID: "antigravity", HarnessKind: corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, ExternalSessionID: "agy-2"},
	}

	// 1. P1-4.1：挂死的非批量驱动仅触发单条 40ms 子超时，绝不耗尽外层 5s 批次预算或饿死后续 Antigravity 批量清理。
	batchCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	start := time.Now()
	errs := reg.PurgeExternalSessionsBatch(batchCtx, targets)
	elapsed := time.Since(start)
	if elapsed > 1*time.Second {
		t.Fatalf("single hung non-batch driver stalled batch for %v", elapsed)
	}
	if !errors.Is(errs[0], context.DeadlineExceeded) {
		t.Fatalf("expected hung non-batch item to fail with DeadlineExceeded, got %v", errs[0])
	}
	if errs[1] != nil || errs[2] != nil {
		t.Fatalf("expected subsequent antigravity batch items to succeed, got %v", errs)
	}
	if len(fastDrv.purgedIDs) != 2 {
		t.Fatalf("expected 2 antigravity items purged, got %v", fastDrv.purgedIDs)
	}

	// 2. 外层 ctx 已取消时，所有未执行项必须显式返回 context.Canceled（绝不留 nil 误当作成功结清）。
	canceledCtx, cancelNow := context.WithCancel(context.Background())
	cancelNow()
	cancelErrs := reg.PurgeExternalSessionsBatch(canceledCtx, targets)
	for i := range targets {
		if !errors.Is(cancelErrs[i], context.Canceled) {
			t.Fatalf("expected item %d marked context.Canceled on canceled batch ctx, got %v", i, cancelErrs[i])
		}
	}
}
