package usage

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestStaggeredMultiAccountRefreshSerialAndBackoff(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	var (
		mu             sync.Mutex
		sleepDurations []time.Duration
		probeOrder     []string
		inFlight       atomic.Int32
		maxInFlight    atomic.Int32
	)

	mgr := NewQuotaManager(ManagerDeps{
		Now: func() time.Time { return now },
		JitterRand: func(max time.Duration) time.Duration {
			return max / 2 // 确定性抖动
		},
		Sleep: func(c context.Context, d time.Duration) error {
			mu.Lock()
			sleepDurations = append(sleepDurations, d)
			mu.Unlock()
			return c.Err()
		},
		ListHarnesses: func(_ context.Context) []*corev1.HarnessInfo {
			return []*corev1.HarnessInfo{
				{
					Id:          "antigravity",
					Kind:        corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
					DisplayName: "Antigravity",
					Available:   true,
					AuthState:   corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED,
					Accounts: []*corev1.HarnessAccountSummary{
						{AccountId: "default", Label: "本机默认账号", Enabled: true, AuthState: corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED},
						{AccountId: "work", Label: "工作号", Enabled: true, AuthState: corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED},
						{AccountId: "spare", Label: "备用号", Enabled: true, AuthState: corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED},
					},
				},
			}
		},
		ProbeAccount: func(_ context.Context, providerID, accountID string) (*corev1.ProviderQuotaSnapshot, error) {
			cur := inFlight.Add(1)
			for {
				prev := maxInFlight.Load()
				if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
					break
				}
			}
			defer inFlight.Add(-1)

			mu.Lock()
			probeOrder = append(probeOrder, providerID+"@"+accountID)
			mu.Unlock()

			return &corev1.ProviderQuotaSnapshot{
				ProviderId:   providerID,
				AccountId:    accountID,
				DisplayName:  "Antigravity",
				AuthState:    corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED,
				SupportKind:  corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN,
				FetchStatus:  corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_OK,
				Windows:      []*corev1.QuotaWindow{{WindowId: "5h", UsedPercent: 25, IsPrimary: true}},
			}, nil
		},
	})

	resp, err := mgr.Refresh(ctx, &corev1.RefreshProviderQuotaRequest{
		ProviderId: "antigravity",
		Force:      true,
	})
	if err != nil {
		t.Fatalf("Refresh failed: %v", err)
	}
	if maxInFlight.Load() != 1 {
		t.Fatalf("expected per-provider max concurrency=1, got %d", maxInFlight.Load())
	}
	if resp.GetRefreshedCount() != 3 {
		t.Fatalf("expected 3 refreshed accounts, got %d", resp.GetRefreshedCount())
	}
	// 第 1 个账号立即探测，第 2、3 个账号各触发 1 次错峰等待（共 2 次 Sleep）。
	if len(sleepDurations) != 2 {
		t.Fatalf("expected 2 stagger sleeps for 3 real probes, got %d (%v)", len(sleepDurations), sleepDurations)
	}
	expectedDelay := 1800*time.Millisecond + 600*time.Millisecond // Antigravity base 1.8s + half of 1.2s jitter
	for i, d := range sleepDurations {
		if d != expectedDelay {
			t.Fatalf("sleep[%d] = %v, want %v", i, d, expectedDelay)
		}
	}
	if len(probeOrder) != 3 {
		t.Fatalf("expected 3 probes, got %v", probeOrder)
	}

	// 再次非强制刷新：全部处于冷却期，应全部跳过且零 Sleep！
	sleepDurations = nil
	resp2, err := mgr.Refresh(ctx, &corev1.RefreshProviderQuotaRequest{
		ProviderId: "antigravity",
		Force:      false,
	})
	if err != nil {
		t.Fatalf("second Refresh failed: %v", err)
	}
	if resp2.GetSkippedCooldownCount() != 3 || resp2.GetRefreshedCount() != 0 {
		t.Fatalf("expected 3 skipped cooldown, got refreshed=%d skipped=%d", resp2.GetRefreshedCount(), resp2.GetSkippedCooldownCount())
	}
	if len(sleepDurations) != 0 {
		t.Fatalf("skipped cooldown accounts must NOT trigger stagger sleep, got %v", sleepDurations)
	}
}

func TestStaggeredRefresh429ShortCircuitsRemainingAccounts(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	var probed []string
	mgr := NewQuotaManager(ManagerDeps{
		Now:   func() time.Time { return now },
		Sleep: func(c context.Context, _ time.Duration) error { return c.Err() },
		ListHarnesses: func(_ context.Context) []*corev1.HarnessInfo {
			return []*corev1.HarnessInfo{
				{
					Id:          "claude-code",
					Kind:        corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
					DisplayName: "Claude Code",
					Available:   true,
					AuthState:   corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED,
					Accounts: []*corev1.HarnessAccountSummary{
						{AccountId: "default", Label: "本机默认账号", Enabled: true, AuthState: corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED},
						{AccountId: "team", Label: "团队号", Enabled: true, AuthState: corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED},
						{AccountId: "backup", Label: "备用号", Enabled: true, AuthState: corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED},
					},
				},
			}
		},
		ProbeAccount: func(_ context.Context, providerID, accountID string) (*corev1.ProviderQuotaSnapshot, error) {
			probed = append(probed, accountID)
			return &corev1.ProviderQuotaSnapshot{
				ProviderId:  providerID,
				AccountId:   accountID,
				DisplayName: "Claude Code",
				AuthState:   corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED,
				SupportKind: corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN,
				FetchStatus: corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_RATE_LIMITED,
			}, nil
		},
	})

	resp, err := mgr.Refresh(ctx, &corev1.RefreshProviderQuotaRequest{
		ProviderId: "claude-code",
		Force:      true,
	})
	if err != nil {
		t.Fatalf("Refresh failed: %v", err)
	}
	if len(probed) != 1 || probed[0] != "default" {
		t.Fatalf("expected 429 on first account to short-circuit remaining accounts, probed=%v", probed)
	}
	if len(resp.GetProviders()) != 3 {
		t.Fatalf("expected 3 snapshots returned (1 rate-limited + 2 skipped), got %d", len(resp.GetProviders()))
	}
}

func TestStaggeredRefreshRespectsContextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	var probed int
	mgr := NewQuotaManager(ManagerDeps{
		Now: func() time.Time { return now },
		Sleep: func(c context.Context, _ time.Duration) error {
			cancel()
			return c.Err()
		},
		ListHarnesses: func(_ context.Context) []*corev1.HarnessInfo {
			return []*corev1.HarnessInfo{
				{
					Id:          "codex",
					Kind:        corev1.HarnessKind_HARNESS_KIND_CODEX,
					DisplayName: "Codex",
					Available:   true,
					AuthState:   corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED,
					Accounts: []*corev1.HarnessAccountSummary{
						{AccountId: "default", Label: "本机默认账号", Enabled: true, AuthState: corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED},
						{AccountId: "work", Label: "工作号", Enabled: true, AuthState: corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED},
					},
				},
			}
		},
		ProbeAccount: func(_ context.Context, providerID, accountID string) (*corev1.ProviderQuotaSnapshot, error) {
			probed++
			return &corev1.ProviderQuotaSnapshot{
				ProviderId:  providerID,
				AccountId:   accountID,
				DisplayName: "Codex",
				AuthState:   corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED,
				SupportKind: corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN,
				FetchStatus: corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_OK,
			}, nil
		},
	})

	_, err := mgr.Refresh(ctx, &corev1.RefreshProviderQuotaRequest{
		ProviderId: "codex",
		Force:      true,
	})
	if err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("unexpected error: %v", err)
	}
	if probed != 1 {
		t.Fatalf("expected cancellation during stagger wait to prevent 2nd probe, probed=%d", probed)
	}
	_ = contracts.DefaultHarnessAccountID
}
