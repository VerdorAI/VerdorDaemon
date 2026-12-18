package usage

import (
	"context"
	"math"
	"sync/atomic"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/protobuf/proto"
)

func TestQuotaManager_PartialPatchPreservesSiblingObservationTime(t *testing.T) {
	t.Parallel()

	base := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	clock := newFakeClock(base)
	mgr := NewQuotaManager(ManagerDeps{Now: clock.Now})

	t0 := base.UnixMilli()
	mgr.RecordObserved(context.Background(), "codex", &corev1.ProviderQuotaSnapshot{
		ProviderId:      "codex",
		MaskedAccount:   "a***@verdor.dev",
		DataSource:      "rpc",
		FetchedAtUnixMs: t0,
		WindowsComplete: proto.Bool(true),
		Windows: []*corev1.QuotaWindow{
			{WindowId: "five_hour", UsedPercent: 24, WindowDurationMins: 300, ResetsAtUnixMs: t0 + 3_600_000, ObservedAtUnixMs: t0},
			{WindowId: "seven_day", UsedPercent: 88, WindowDurationMins: 10080, ResetsAtUnixMs: t0 + 86_400_000, ObservedAtUnixMs: t0},
		},
	})

	clock.Advance(2 * time.Minute)
	t1 := clock.Now().UnixMilli()
	mgr.RecordObserved(context.Background(), "codex", &corev1.ProviderQuotaSnapshot{
		ProviderId:      "codex",
		DataSource:      "live_stream",
		FetchedAtUnixMs: t1,
		WindowsComplete: proto.Bool(false),
		Windows: []*corev1.QuotaWindow{
			{WindowId: "five_hour", UsedPercent: 30, WindowDurationMins: 300, ResetsAtUnixMs: t0 + 3_600_000, ObservedAtUnixMs: t1},
		},
	})

	detail, err := mgr.GetProviderDetail(context.Background(), &corev1.GetProviderUsageDetailRequest{ProviderId: "codex"})
	if err != nil {
		t.Fatalf("GetProviderDetail failed: %v", err)
	}
	snap := detail.GetSnapshot()
	if snap.WindowsComplete == nil || !*snap.WindowsComplete {
		t.Fatalf("expected merged snapshot to retain windows_complete=true, got %v", snap.WindowsComplete)
	}
	if len(snap.Windows) != 2 {
		t.Fatalf("expected both windows preserved after single-window patch, got %d", len(snap.Windows))
	}
	if snap.Windows[0].UsedPercent != 30 || snap.Windows[0].ObservedAtUnixMs != t1 {
		t.Fatalf("expected five_hour patched to 30%% at t1, got %+v", snap.Windows[0])
	}
	if snap.Windows[1].UsedPercent != 88 || snap.Windows[1].ObservedAtUnixMs != t0 {
		t.Fatalf("expected seven_day untouched at t0=%d, got %+v", t0, snap.Windows[1])
	}
}

func TestQuotaManager_InFlightProbeDoesNotOverwriteFresherPatchOrSwitchedAccount(t *testing.T) {
	t.Parallel()

	base := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	clock := newFakeClock(base)

	probeStarted := make(chan struct{})
	releaseProbe := make(chan struct{})
	var mgr *QuotaManager
	mgr = NewQuotaManager(ManagerDeps{
		Now: clock.Now,
		ProbeProvider: func(_ context.Context, _ string) (*corev1.ProviderQuotaSnapshot, error) {
			close(probeStarted)
			<-releaseProbe
			return &corev1.ProviderQuotaSnapshot{
				ProviderId:      "codex",
				MaskedAccount:   "a***@verdor.dev",
				DataSource:      "rpc",
				FetchedAtUnixMs: base.UnixMilli(),
				WindowsComplete: proto.Bool(true),
				Windows: []*corev1.QuotaWindow{
					{WindowId: "seven_day", UsedPercent: 80, WindowDurationMins: 10080, ObservedAtUnixMs: base.UnixMilli()},
				},
			}, nil
		},
	})

	// 场景 1：探测在途期间收到更新的实时补丁，探测返回后不得把新值盖回旧值。
	done := make(chan struct{})
	go func() {
		_, _ = mgr.Refresh(context.Background(), &corev1.RefreshProviderQuotaRequest{ProviderId: "codex", Force: true})
		close(done)
	}()

	<-probeStarted
	clock.Advance(10 * time.Second)
	patchMs := clock.Now().UnixMilli()
	mgr.RecordObserved(context.Background(), "codex", &corev1.ProviderQuotaSnapshot{
		ProviderId:      "codex",
		MaskedAccount:   "a***@verdor.dev",
		DataSource:      "live_stream",
		FetchedAtUnixMs: patchMs,
		WindowsComplete: proto.Bool(false),
		Windows: []*corev1.QuotaWindow{
			{WindowId: "seven_day", UsedPercent: 85, WindowDurationMins: 10080, ObservedAtUnixMs: patchMs},
		},
	})
	close(releaseProbe)
	<-done

	detail, err := mgr.GetProviderDetail(context.Background(), &corev1.GetProviderUsageDetailRequest{ProviderId: "codex"})
	if err != nil {
		t.Fatalf("GetProviderDetail failed: %v", err)
	}
	if got := detail.GetSnapshot().GetWindows()[0].GetUsedPercent(); got != 85 {
		t.Fatalf("expected fresher patch 85%% preserved over older in-flight probe, got %v", got)
	}

	// 场景 2：探测在途期间调用 InvalidateProvider（退出/切账号），迟到旧响应必须被丢弃且告警键重置。
	probeStarted2 := make(chan struct{})
	releaseProbe2 := make(chan struct{})
	var alertCount atomic.Int32
	mgr2 := NewQuotaManager(ManagerDeps{
		Now: clock.Now,
		OnThreshold: func(_ contracts.QuotaThresholdEvent) {
			alertCount.Add(1)
		},
		ProbeProvider: func(_ context.Context, _ string) (*corev1.ProviderQuotaSnapshot, error) {
			close(probeStarted2)
			<-releaseProbe2
			return &corev1.ProviderQuotaSnapshot{
				ProviderId:      "codex",
				MaskedAccount:   "old***@verdor.dev",
				WindowsComplete: proto.Bool(true),
				Windows: []*corev1.QuotaWindow{
					{WindowId: "seven_day", UsedPercent: 96, WindowDurationMins: 10080, ResetsAtUnixMs: patchMs + 3_600_000},
				},
			}, nil
		},
	})

	done2 := make(chan struct{})
	go func() {
		_, _ = mgr2.Refresh(context.Background(), &corev1.RefreshProviderQuotaRequest{ProviderId: "codex", Force: true})
		close(done2)
	}()

	<-probeStarted2
	mgr2.InvalidateProvider(context.Background(), "codex")
	close(releaseProbe2)
	<-done2

	detail2, err := mgr2.GetProviderDetail(context.Background(), &corev1.GetProviderUsageDetailRequest{ProviderId: "codex"})
	if err != nil {
		t.Fatalf("GetProviderDetail failed: %v", err)
	}
	if len(detail2.GetSnapshot().GetWindows()) != 0 {
		t.Fatalf("expected invalidated provider to drop stale in-flight windows, got %+v", detail2.GetSnapshot().GetWindows())
	}
	if alertCount.Load() != 0 {
		t.Fatalf("expected zero threshold alerts for invalidated stale probe, got %d", alertCount.Load())
	}
}

func TestQuotaManager_InvalidWindowMarksIncompleteAndSanitizesGroupFields(t *testing.T) {
	t.Parallel()

	base := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	clock := newFakeClock(base)
	mgr := NewQuotaManager(ManagerDeps{Now: clock.Now})

	mgr.RecordObserved(context.Background(), "antigravity", &corev1.ProviderQuotaSnapshot{
		ProviderId:      "antigravity",
		WindowsComplete: proto.Bool(true),
		Windows: []*corev1.QuotaWindow{
			{
				WindowId:           "g1:5h",
				GroupId:            "Bearer secret-token",
				ScopeModel:         "alice@verdor.dev",
				ApplicableModelIds: []string{"gemini-2.5-pro", "sk-live-secret123456"},
				UsedPercent:        40,
				WindowDurationMins: 300,
			},
			{
				WindowId:           "g1:broken",
				UsedPercent:        math.NaN(),
				WindowDurationMins: 10080,
			},
		},
	})

	detail, err := mgr.GetProviderDetail(context.Background(), &corev1.GetProviderUsageDetailRequest{ProviderId: "antigravity"})
	if err != nil {
		t.Fatalf("GetProviderDetail failed: %v", err)
	}
	snap := detail.GetSnapshot()
	if snap.WindowsComplete == nil || *snap.WindowsComplete {
		t.Fatalf("expected windows_complete=false when invalid window dropped, got %v", snap.WindowsComplete)
	}
	if len(snap.Windows) != 1 {
		t.Fatalf("expected 1 valid window kept, got %d", len(snap.Windows))
	}
	w := snap.Windows[0]
	if w.GroupId != "[REDACTED]" || w.ScopeModel != "a***@verdor.dev" || w.ApplicableModelIds[1] != "[REDACTED]" {
		t.Fatalf("expected group/model fields sanitized, got group=%q scope=%q models=%v", w.GroupId, w.ScopeModel, w.ApplicableModelIds)
	}
}

func TestQuotaManager_ColdStartLiveCandidateInclusionAndUnsignedFilter(t *testing.T) {
	t.Parallel()
	clock := newFakeClock(time.UnixMilli(1_750_000_000_000))
	mgr := NewQuotaManager(ManagerDeps{
		Now: clock.Now,
		ListHarnesses: func(context.Context) []*corev1.HarnessInfo {
			return []*corev1.HarnessInfo{
				{
					Id:          "codex",
					Kind:        corev1.HarnessKind_HARNESS_KIND_CODEX,
					DisplayName: "Codex",
					Available:   true,
					AuthState:   corev1.HarnessAuthState_HARNESS_AUTH_STATE_UNSPECIFIED,
				},
				{
					Id:          "claude-code",
					Kind:        corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
					DisplayName: "Claude Code",
					Available:   true,
					AuthState:   corev1.HarnessAuthState_HARNESS_AUTH_STATE_UNSPECIFIED,
				},
			}
		},
		ProbeProvider: func(_ context.Context, pid string) (*corev1.ProviderQuotaSnapshot, error) {
			if pid == "codex" {
				return &corev1.ProviderQuotaSnapshot{
					ProviderId:      "codex",
					AuthState:       corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED,
					SupportKind:     corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN,
					FetchStatus:     corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_OK,
					PlanLabel:       "Pro Lite",
					WindowsComplete: proto.Bool(true),
					Windows: []*corev1.QuotaWindow{
						{WindowId: "seven_day", Label: "7 天", UsedPercent: 30, WindowDurationMins: 10080, IsPrimary: true},
					},
				}, nil
			}
			return &corev1.ProviderQuotaSnapshot{
				ProviderId:  "claude-code",
				AuthState:   corev1.HarnessAuthState_HARNESS_AUTH_STATE_REQUIRED,
				SupportKind: corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN,
				FetchStatus: corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_AUTH_EXPIRED,
			}, nil
		},
	})

	ov, err := mgr.GetOverview(context.Background(), &corev1.GetUsageOverviewRequest{})
	if err != nil {
		t.Fatalf("GetOverview failed: %v", err)
	}
	if len(ov.Providers) != 1 || ov.Providers[0].GetProviderId() != "codex" {
		t.Fatalf("expected only authenticated codex in overview, got %+v", ov.Providers)
	}
	if ov.UnsignedProviderCount != 1 {
		t.Fatalf("expected unauthenticated claude-code counted as unsigned=1, got %d", ov.UnsignedProviderCount)
	}
}
