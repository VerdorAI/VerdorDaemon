package usage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/protobuf/proto"
)

type fakeUsageStore struct {
	mu       sync.Mutex
	cache    map[string]contracts.UsageQuotaCacheEntry
	overview *contracts.UsageOverviewAggregation
	details  map[string]*contracts.ProviderUsageDetailAggregation
	upserts  []contracts.UsageQuotaCacheEntry
}

func newFakeUsageStore() *fakeUsageStore {
	return &fakeUsageStore{
		cache:   make(map[string]contracts.UsageQuotaCacheEntry),
		details: make(map[string]*contracts.ProviderUsageDetailAggregation),
	}
}

func (s *fakeUsageStore) QueryUsageOverview(_ context.Context, _ int64, _ int32) (*contracts.UsageOverviewAggregation, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.overview, nil
}

func (s *fakeUsageStore) QueryProviderUsageDetail(_ context.Context, providerID string, _ int64, _ int32) (*contracts.ProviderUsageDetailAggregation, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.details[providerID], nil
}

func (s *fakeUsageStore) UpsertQuotaCache(_ context.Context, entry contracts.UsageQuotaCacheEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	copied := entry
	copied.SnapshotProto = append([]byte(nil), entry.SnapshotProto...)
	s.cache[entry.ProviderID] = copied
	s.upserts = append(s.upserts, copied)
	return nil
}

func (s *fakeUsageStore) ListQuotaCache(_ context.Context) ([]contracts.UsageQuotaCacheEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]contracts.UsageQuotaCacheEntry, 0, len(s.cache))
	for _, v := range s.cache {
		copied := v
		copied.SnapshotProto = append([]byte(nil), v.SnapshotProto...)
		out = append(out, copied)
	}
	return out, nil
}

func (s *fakeUsageStore) allPersistedBlobs() [][]byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([][]byte, 0, len(s.upserts))
	for _, u := range s.upserts {
		out = append(out, append([]byte(nil), u.SnapshotProto...))
	}
	return out
}

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock(t time.Time) *fakeClock {
	return &fakeClock{now: t}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func TestMaskAccountAndSanitizeText(t *testing.T) {
	t.Parallel()

	cases := []struct {
		in   string
		want string
	}{
		{"", ""},
		{"   ", ""},
		{"alice@verdor.dev", "a***@verdor.dev"},
		{"  alice.smith@company.com  ", "a***@company.com"},
		{"a@verdor.dev", "***@verdor.dev"},
		{"ab@verdor.dev", "a***@verdor.dev"},
		{"a***@verdor.dev", "a***@verdor.dev"},
		{"org_verdor_production", "or***on"},
		{"team", "team"},
	}
	for _, tc := range cases {
		if got := MaskAccount(tc.in); got != tc.want {
			t.Errorf("MaskAccount(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}

	raw := "Authorization: Bearer sk-ant-oat01-SECRET123\n" +
		"Cookie: sid=topsecret\n" +
		"err Bearer sk-ant-oat01-SECRET123 for alice.smith@company.com with sk-proj-XYZ999 " +
		"gho_12345678 ghu_abcdefgh ghp_999999 ya29.abc_def_123 access_token=tok1 refresh_token=tok2"
	sanitized := SanitizeText(raw)
	forbidden := []string{
		"sk-ant-oat01-SECRET123",
		"SECRET123",
		"alice.smith@company.com",
		"alice.smith",
		"sk-proj-XYZ999",
		"XYZ999",
		"gho_12345678",
		"ghu_abcdefgh",
		"ghp_999999",
		"ya29.abc_def_123",
		"tok1",
		"tok2",
		"topsecret",
	}
	for _, secret := range forbidden {
		if strings.Contains(sanitized, secret) {
			t.Fatalf("SanitizeText leaked %q in %q", secret, sanitized)
		}
	}
	if !strings.Contains(sanitized, "a***@company.com") {
		t.Fatalf("expected masked email in sanitized output, got %q", sanitized)
	}
	// 幂等性校验
	if again := SanitizeText(sanitized); again != sanitized {
		t.Fatalf("SanitizeText not idempotent:\nfirst:  %q\nsecond: %q", sanitized, again)
	}
}

func TestComputePacingAndApplyWindowPacing(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	// 5 小时窗口（300 分钟），还剩 2.5 小时重置 => elapsedPct = 50%
	resetsAt := now.Add(150 * time.Minute).UnixMilli()

	if got := ComputePacing(90, 300, resetsAt, now); got != corev1.QuotaPacingState_QUOTA_PACING_STATE_CRITICAL {
		t.Fatalf("expected CRITICAL at 90%%, got %v", got)
	}
	if got := ComputePacing(65, 300, resetsAt, now); got != corev1.QuotaPacingState_QUOTA_PACING_STATE_FAST {
		t.Fatalf("expected FAST at 65%% > 50%%+10%%, got %v", got)
	}
	if got := ComputePacing(60, 300, resetsAt, now); got != corev1.QuotaPacingState_QUOTA_PACING_STATE_STEADY {
		t.Fatalf("expected STEADY at 60%% <= 50%%+10%%, got %v", got)
	}
	// 未知时长/重置时间回落逻辑
	if got := ComputePacing(75, 0, 0, now); got != corev1.QuotaPacingState_QUOTA_PACING_STATE_FAST {
		t.Fatalf("expected fallback FAST at 75%%, got %v", got)
	}
	if got := ComputePacing(74.9, 0, 0, now); got != corev1.QuotaPacingState_QUOTA_PACING_STATE_STEADY {
		t.Fatalf("expected fallback STEADY at 74.9%%, got %v", got)
	}

	snap := &corev1.ProviderQuotaSnapshot{
		Windows: []*corev1.QuotaWindow{
			{WindowId: "five_hour", UsedPercent: 68, WindowDurationMins: 300, ResetsAtUnixMs: resetsAt},
			{WindowId: "seven_day", UsedPercent: 20, Pacing: corev1.QuotaPacingState_QUOTA_PACING_STATE_CRITICAL},
		},
	}
	ApplyWindowPacing(snap, now)
	if snap.Windows[0].Pacing != corev1.QuotaPacingState_QUOTA_PACING_STATE_FAST {
		t.Fatalf("expected ApplyWindowPacing to compute FAST, got %v", snap.Windows[0].Pacing)
	}
	if snap.Windows[1].Pacing != corev1.QuotaPacingState_QUOTA_PACING_STATE_CRITICAL {
		t.Fatalf("expected ApplyWindowPacing to preserve explicit pacing, got %v", snap.Windows[1].Pacing)
	}
}

func TestQuotaManager_SingleflightCoalescing(t *testing.T) {
	t.Parallel()

	clock := newFakeClock(time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC))
	var probeCalls atomic.Int32
	gate := make(chan struct{})
	started := make(chan struct{}, 1)

	mgr := NewQuotaManager(ManagerDeps{
		Now: clock.Now,
		ProbeProvider: func(_ context.Context, providerID string) (*corev1.ProviderQuotaSnapshot, error) {
			probeCalls.Add(1)
			select {
			case started <- struct{}{}:
			default:
			}
			<-gate
			return &corev1.ProviderQuotaSnapshot{
				ProviderId:  providerID,
				SupportKind: corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN,
				FetchStatus: corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_OK,
				Windows: []*corev1.QuotaWindow{
					{WindowId: "five_hour", UsedPercent: 42, WindowDurationMins: 300, ResetsAtUnixMs: clock.Now().Add(2 * time.Hour).UnixMilli()},
				},
			}, nil
		},
	})

	const concurrency = 10
	var wg sync.WaitGroup
	errs := make(chan error, concurrency)
	resps := make([]*corev1.RefreshProviderQuotaResponse, concurrency)

	// 先启动 1 个领跑请求确保探测进入阻塞，再同时放出其余 9 个并发请求。
	wg.Add(1)
	go func() {
		defer wg.Done()
		resp, err := mgr.Refresh(context.Background(), &corev1.RefreshProviderQuotaRequest{ProviderId: "codex"})
		if err != nil {
			errs <- err
			return
		}
		resps[0] = resp
	}()
	<-started

	for i := 1; i < concurrency; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			resp, err := mgr.Refresh(context.Background(), &corev1.RefreshProviderQuotaRequest{ProviderId: "codex"})
			if err != nil {
				errs <- err
				return
			}
			resps[idx] = resp
		}(i)
	}

	// 短暂让其余 goroutine 进入 singleflight 等待队列后放行探测。
	time.Sleep(30 * time.Millisecond)
	close(gate)
	wg.Wait()
	close(errs)

	for err := range errs {
		t.Fatalf("unexpected refresh error: %v", err)
	}
	if got := probeCalls.Load(); got != 1 {
		t.Fatalf("expected singleflight to coalesce 10 refreshes into 1 probe call, got %d", got)
	}
	for i, resp := range resps {
		if resp == nil || len(resp.Providers) != 1 || len(resp.Providers[0].Windows) != 1 {
			t.Fatalf("caller %d received invalid response: %+v", i, resp)
		}
		if resp.Providers[0].Windows[0].UsedPercent != 42 {
			t.Fatalf("caller %d got used_percent=%v, want 42", i, resp.Providers[0].Windows[0].UsedPercent)
		}
	}
}

func TestQuotaManager_MinCooldown60s(t *testing.T) {
	t.Parallel()

	clock := newFakeClock(time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC))
	var probeCalls atomic.Int32

	mgr := NewQuotaManager(ManagerDeps{
		Now: clock.Now,
		ProbeProvider: func(_ context.Context, providerID string) (*corev1.ProviderQuotaSnapshot, error) {
			n := probeCalls.Add(1)
			return &corev1.ProviderQuotaSnapshot{
				ProviderId:  providerID,
				SupportKind: corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN,
				FetchStatus: corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_OK,
				Windows: []*corev1.QuotaWindow{
					{WindowId: "five_hour", UsedPercent: float64(10 * n)},
				},
			}, nil
		},
	})

	// 第 1 次刷新放行
	r1, err := mgr.Refresh(context.Background(), &corev1.RefreshProviderQuotaRequest{
		ProviderId: "claude-code",
		Force:      true,
	})
	if err != nil {
		t.Fatalf("first refresh failed: %v", err)
	}
	if r1.RefreshedCount != 1 || r1.SkippedCooldownCount != 0 {
		t.Fatalf("unexpected first refresh counts: refreshed=%d skipped=%d", r1.RefreshedCount, r1.SkippedCooldownCount)
	}

	// 45s 后再次刷新（仍在 60s 硬冷却内，即便 Force=true 仍须拦截）
	clock.Advance(45 * time.Second)
	r2, err := mgr.Refresh(context.Background(), &corev1.RefreshProviderQuotaRequest{
		ProviderId: "claude-code",
		Force:      true,
	})
	if err != nil {
		t.Fatalf("second refresh failed: %v", err)
	}
	if r2.RefreshedCount != 0 || r2.SkippedCooldownCount != 1 {
		t.Fatalf("expected cooldown skip, got refreshed=%d skipped=%d", r2.RefreshedCount, r2.SkippedCooldownCount)
	}
	if probeCalls.Load() != 1 {
		t.Fatalf("expected probe count to stay 1 during cooldown, got %d", probeCalls.Load())
	}

	// 超过 60s 后再次手动刷新（Force=true）应立即放行
	clock.Advance(16 * time.Second)
	r3, err := mgr.Refresh(context.Background(), &corev1.RefreshProviderQuotaRequest{
		ProviderId: "claude-code",
		Force:      true,
	})
	if err != nil {
		t.Fatalf("third refresh failed: %v", err)
	}
	if r3.RefreshedCount != 1 || r3.SkippedCooldownCount != 0 || probeCalls.Load() != 2 {
		t.Fatalf("expected refresh after 60s cooldown, got refreshed=%d skipped=%d calls=%d", r3.RefreshedCount, r3.SkippedCooldownCount, probeCalls.Load())
	}
}

func TestQuotaManager_RateLimit429PreservesCacheAndBackoffs(t *testing.T) {
	t.Parallel()

	clock := newFakeClock(time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC))
	store := newFakeUsageStore()
	var step atomic.Int32

	mgr := NewQuotaManager(ManagerDeps{
		Store: store,
		Now:   clock.Now,
		ProbeProvider: func(_ context.Context, providerID string) (*corev1.ProviderQuotaSnapshot, error) {
			switch step.Add(1) {
			case 1:
				return &corev1.ProviderQuotaSnapshot{
					ProviderId:    providerID,
					PlanLabel:     "Max 5x",
					MaskedAccount: "alice@verdor.dev",
					SupportKind:   corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN,
					FetchStatus:   corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_OK,
					Windows: []*corev1.QuotaWindow{
						{WindowId: "five_hour", UsedPercent: 55, WindowDurationMins: 300},
						{WindowId: "seven_day", UsedPercent: 25, WindowDurationMins: 10080},
					},
				}, nil
			case 2:
				// 无 Retry-After => 指数退避第 1 档 5m
				return nil, &RateLimitError{DiagnosticCode: "UPSTREAM_429", Message: "too many requests"}
			case 3:
				// 无 Retry-After => 指数退避第 2 档 15m
				return nil, &RateLimitError{DiagnosticCode: "UPSTREAM_429"}
			case 4:
				// 无 Retry-After => 指数退避第 3 档 30m
				return nil, &RateLimitError{DiagnosticCode: "UPSTREAM_429"}
			default:
				// 显式 Retry-After => 尊重上游 8m
				return nil, &RateLimitError{RetryAfter: 8 * time.Minute, DiagnosticCode: "UPSTREAM_429"}
			}
		},
	})

	// 1. 首次成功拉取并缓存双窗口
	r1, err := mgr.Refresh(context.Background(), &corev1.RefreshProviderQuotaRequest{ProviderId: "claude-code", Force: true})
	if err != nil || len(r1.Providers) != 1 || len(r1.Providers[0].Windows) != 2 {
		t.Fatalf("initial refresh unexpected: err=%v resp=%+v", err, r1)
	}

	// 2. 过了 180s 最小冷却后命中首次 429（期望退避 5m，且保留旧窗口）
	clock.Advance(181 * time.Second)
	t429First := clock.Now()
	r2, err := mgr.Refresh(context.Background(), &corev1.RefreshProviderQuotaRequest{ProviderId: "claude-code", Force: true})
	if err != nil || len(r2.Providers) != 1 {
		t.Fatalf("first 429 refresh unexpected: err=%v resp=%+v", err, r2)
	}
	snap2 := r2.Providers[0]
	if snap2.FetchStatus != corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_RATE_LIMITED {
		t.Fatalf("expected RATE_LIMITED, got %v", snap2.FetchStatus)
	}
	if len(snap2.Windows) != 2 || snap2.Windows[0].UsedPercent != 55 || snap2.Windows[1].UsedPercent != 25 {
		t.Fatalf("expected previous windows preserved on 429, got %+v", snap2.Windows)
	}
	if want := t429First.Add(5 * time.Minute).UnixMilli(); snap2.CooldownUntilUnixMs != want {
		t.Fatalf("first 429 backoff cooldown=%d, want %d (5m)", snap2.CooldownUntilUnixMs, want)
	}

	// 退避期间再次刷新必须跳过
	clock.Advance(2 * time.Minute)
	rSkip, err := mgr.Refresh(context.Background(), &corev1.RefreshProviderQuotaRequest{ProviderId: "claude-code", Force: true})
	if err != nil || rSkip.SkippedCooldownCount != 1 || rSkip.RefreshedCount != 0 {
		t.Fatalf("expected skipped during 429 backoff, got err=%v resp=%+v", err, rSkip)
	}

	// 3. 第 2 次 429 => 退避 15m
	clock.Advance(4 * time.Minute)
	t429Second := clock.Now()
	r3, err := mgr.Refresh(context.Background(), &corev1.RefreshProviderQuotaRequest{ProviderId: "claude-code", Force: true})
	if err != nil {
		t.Fatalf("second 429 refresh error: %v", err)
	}
	if want := t429Second.Add(15 * time.Minute).UnixMilli(); r3.Providers[0].CooldownUntilUnixMs != want {
		t.Fatalf("second 429 backoff cooldown=%d, want %d (15m)", r3.Providers[0].CooldownUntilUnixMs, want)
	}

	// 4. 第 3 次 429 => 退避 30m
	clock.Advance(16 * time.Minute)
	t429Third := clock.Now()
	r4, err := mgr.Refresh(context.Background(), &corev1.RefreshProviderQuotaRequest{ProviderId: "claude-code", Force: true})
	if err != nil {
		t.Fatalf("third 429 refresh error: %v", err)
	}
	if want := t429Third.Add(30 * time.Minute).UnixMilli(); r4.Providers[0].CooldownUntilUnixMs != want {
		t.Fatalf("third 429 backoff cooldown=%d, want %d (30m)", r4.Providers[0].CooldownUntilUnixMs, want)
	}

	// 5. 显式 Retry-After = 8m
	clock.Advance(31 * time.Minute)
	t429Explicit := clock.Now()
	r5, err := mgr.Refresh(context.Background(), &corev1.RefreshProviderQuotaRequest{ProviderId: "claude-code", Force: true})
	if err != nil {
		t.Fatalf("explicit retry-after 429 error: %v", err)
	}
	if want := t429Explicit.Add(8 * time.Minute).UnixMilli(); r5.Providers[0].CooldownUntilUnixMs != want {
		t.Fatalf("explicit retry-after cooldown=%d, want %d (8m)", r5.Providers[0].CooldownUntilUnixMs, want)
	}
	if len(r5.Providers[0].Windows) != 2 {
		t.Fatalf("expected windows preserved across all 429 retries, got %+v", r5.Providers[0].Windows)
	}
}

func TestQuotaManager_CredentialRedactionRegression(t *testing.T) {
	t.Parallel()

	clock := newFakeClock(time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC))
	store := newFakeUsageStore()
	callIdx := 0

	mgr := NewQuotaManager(ManagerDeps{
		Store: store,
		Now:   clock.Now,
		ProbeProvider: func(_ context.Context, providerID string) (*corev1.ProviderQuotaSnapshot, error) {
			callIdx++
			if callIdx == 1 {
				return &corev1.ProviderQuotaSnapshot{
					ProviderId:     providerID,
					SupportKind:    corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN,
					FetchStatus:    corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_OK,
					PlanLabel:      "Pro (sk-proj-XYZ999)",
					MaskedAccount:  "alice.smith@company.com",
					StatusMessage:  "ok via Bearer sk-ant-oat01-SECRET123 for alice.smith@company.com",
					DiagnosticCode: "DIAG_sk-proj-XYZ999",
					Windows: []*corev1.QuotaWindow{
						{WindowId: "five_hour", Label: "5h sk-proj-XYZ999", UsedPercent: 30},
					},
				}, nil
			}
			return nil, fmt.Errorf("http error: Authorization: Bearer sk-ant-oat01-SECRET123 user alice.smith@company.com key sk-proj-XYZ999")
		},
	})

	r1, err := mgr.Refresh(context.Background(), &corev1.RefreshProviderQuotaRequest{ProviderId: "codex", Force: true})
	if err != nil {
		t.Fatalf("first refresh failed: %v", err)
	}

	clock.Advance(31 * time.Second)
	r2, err := mgr.Refresh(context.Background(), &corev1.RefreshProviderQuotaRequest{ProviderId: "codex", Force: true})
	if err != nil {
		t.Fatalf("second refresh failed: %v", err)
	}
	if r2.Providers[0].FetchStatus != corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_STALE {
		t.Fatalf("expected STALE on transient probe error with existing cache, got %v", r2.Providers[0].FetchStatus)
	}

	forbidden := [][]byte{
		[]byte("Bearer sk-ant-oat01-SECRET123"),
		[]byte("sk-ant-oat01-SECRET123"),
		[]byte("SECRET123"),
		[]byte("alice.smith@company.com"),
		[]byte("alice.smith"),
		[]byte("sk-proj-XYZ999"),
		[]byte("XYZ999"),
	}

	rawR1, err := proto.Marshal(r1)
	if err != nil {
		t.Fatalf("marshal r1 failed: %v", err)
	}
	rawR2, err := proto.Marshal(r2)
	if err != nil {
		t.Fatalf("marshal r2 failed: %v", err)
	}

	payloads := append([][]byte{rawR1, rawR2}, store.allPersistedBlobs()...)
	for i, blob := range payloads {
		for _, secret := range forbidden {
			if bytes.Contains(blob, secret) {
				t.Fatalf("payload[%d] leaked forbidden secret %q", i, string(secret))
			}
		}
	}

	if got := r1.Providers[0].MaskedAccount; got != "a***@company.com" {
		t.Fatalf("expected masked account a***@company.com, got %q", got)
	}
	for _, msg := range []string{r1.Providers[0].StatusMessage, r2.Providers[0].StatusMessage, r1.Providers[0].DiagnosticCode, r1.Providers[0].PlanLabel} {
		for _, secret := range forbidden {
			if strings.Contains(msg, string(secret)) {
				t.Fatalf("field %q leaked secret %q", msg, string(secret))
			}
		}
	}
}

func TestQuotaManager_ThresholdNotificationOncePerCycleAndUnlocked(t *testing.T) {
	t.Parallel()

	clock := newFakeClock(time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC))
	var (
		mu     sync.Mutex
		events []contracts.QuotaThresholdEvent
		mgr    *QuotaManager
	)

	mgr = NewQuotaManager(ManagerDeps{
		Now: clock.Now,
		OnThreshold: func(ev contracts.QuotaThresholdEvent) {
			// 在回调内部反向调用需要获取 mgr.mu 的方法；若持锁触发 OnThreshold 将立即死锁。
			if _, err := mgr.GetProviderDetail(context.Background(), &corev1.GetProviderUsageDetailRequest{
				ProviderId: ev.ProviderID,
			}); err != nil {
				t.Errorf("re-entrant GetProviderDetail inside OnThreshold failed: %v", err)
			}
			mu.Lock()
			events = append(events, ev)
			mu.Unlock()
		},
	})

	cycle1Reset := clock.Now().Add(3 * time.Hour).UnixMilli()
	cycle2Reset := clock.Now().Add(8 * time.Hour).UnixMilli()

	observe := func(pct float64, resetsAt int64) {
		mgr.RecordObserved(context.Background(), "claude-code", &corev1.ProviderQuotaSnapshot{
			ProviderId:  "claude-code",
			DisplayName: "Claude Code",
			SupportKind: corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN,
			Windows: []*corev1.QuotaWindow{
				{WindowId: "five_hour", UsedPercent: pct, WindowDurationMins: 300, ResetsAtUnixMs: resetsAt},
			},
		})
	}

	observe(80, cycle1Reset) // < 85%: 不触发
	observe(85, cycle1Reset) // 首次 >= 85%: 触发 warning #1
	observe(90, cycle1Reset) // 同周期重复 >= 85%: 不触发
	observe(95, cycle1Reset) // 首次 >= 95%: 触发 critical #1
	observe(99, cycle1Reset) // 同周期重复 >= 95%: 不触发
	observe(88, cycle1Reset) // 同周期回落到 88%: 不补发 warning

	// 重置周期推进后重新计数
	observe(86, cycle2Reset) // 新周期首次 >= 85%: 触发 warning #2
	observe(96, cycle2Reset) // 新周期首次 >= 95%: 触发 critical #2

	mu.Lock()
	defer mu.Unlock()
	if len(events) != 4 {
		t.Fatalf("expected 4 threshold events across 2 cycles, got %d: %+v", len(events), events)
	}
	wantLevels := []string{"warning", "critical", "warning", "critical"}
	wantResets := []int64{cycle1Reset, cycle1Reset, cycle2Reset, cycle2Reset}
	for i := range events {
		if events[i].Level != wantLevels[i] || events[i].ResetsAtUnixMs != wantResets[i] {
			t.Fatalf("event[%d] = (%s, %d), want (%s, %d)", i, events[i].Level, events[i].ResetsAtUnixMs, wantLevels[i], wantResets[i])
		}
	}
}

func TestQuotaManager_HonestDegradationAndOverviewDetail(t *testing.T) {
	t.Parallel()

	clock := newFakeClock(time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC))
	store := newFakeUsageStore()
	store.overview = &contracts.UsageOverviewAggregation{
		Summary: &corev1.UsageLocalSummary{
			Total: &corev1.UsageMetrics{InputTokens: 1000, OutputTokens: 500, CostUsd: 1.25},
		},
		ByProvider: map[string]*contracts.UsageProviderRangeTotals{
			"bamboo": {
				ProviderID:   "bamboo",
				Usage:        &corev1.UsageMetrics{InputTokens: 600, OutputTokens: 300, CostUsd: 0.75},
				TurnCount:    5,
				SessionCount: 2,
			},
			"opencode": {
				ProviderID:   "opencode",
				Usage:        &corev1.UsageMetrics{InputTokens: 400, OutputTokens: 200, CostUsd: 0.50},
				TurnCount:    3,
				SessionCount: 1,
			},
		},
		TopModels: []*corev1.ModelUsageRow{
			{ProviderId: "bamboo", ModelId: "gpt-5", TurnCount: 5},
			{ProviderId: "opencode", ModelId: "qwen-coder", TurnCount: 3},
		},
	}
	store.details["bamboo"] = &contracts.ProviderUsageDetailAggregation{
		RangeTotals: store.overview.ByProvider["bamboo"],
		Models:      []*corev1.ModelUsageRow{{ProviderId: "bamboo", ModelId: "gpt-5", TurnCount: 5}},
		TopSessions: []*corev1.TopUsageSessionRow{{SessionId: "s-1", Title: "Refactor"}},
		DailyBuckets: []*corev1.UsageDailyBucket{
			{DayKey: "2026-12-13", TurnCount: 5},
		},
	}

	var probedIDs []string
	mgr := NewQuotaManager(ManagerDeps{
		Store: store,
		Now:   clock.Now,
		ListHarnesses: func(_ context.Context) []*corev1.HarnessInfo {
			return []*corev1.HarnessInfo{
				{
					Id:          "codex",
					Kind:        corev1.HarnessKind_HARNESS_KIND_CODEX,
					DisplayName: "Codex",
					IconKey:     "codex",
					AuthState:   corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED,
				},
				{
					Id:          "opencode",
					Kind:        corev1.HarnessKind_HARNESS_KIND_ACP,
					DisplayName: "OpenCode",
					IconKey:     "opencode",
					AuthState:   corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED,
				},
				{
					Id:          "gemini",
					Kind:        corev1.HarnessKind_HARNESS_KIND_ACP,
					DisplayName: "Gemini CLI",
					IconKey:     "gemini",
					AuthState:   corev1.HarnessAuthState_HARNESS_AUTH_STATE_REQUIRED,
				},
			}
		},
		IsBambooConfigured: func(_ context.Context) bool { return true },
		ProbeProvider: func(_ context.Context, providerID string) (*corev1.ProviderQuotaSnapshot, error) {
			probedIDs = append(probedIDs, providerID)
			return &corev1.ProviderQuotaSnapshot{
				ProviderId:  providerID,
				SupportKind: corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN,
				FetchStatus: corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_OK,
				Windows: []*corev1.QuotaWindow{
					{WindowId: "five_hour", UsedPercent: 18, WindowDurationMins: 300},
				},
			}, nil
		},
	})

	ov, err := mgr.GetOverview(context.Background(), &corev1.GetUsageOverviewRequest{
		Range: corev1.UsageTimeRange_USAGE_TIME_RANGE_7D,
	})
	if err != nil {
		t.Fatalf("GetOverview failed: %v", err)
	}
	if ov.UnsignedProviderCount != 1 {
		t.Fatalf("expected UnsignedProviderCount=1 (gemini), got %d", ov.UnsignedProviderCount)
	}
	if len(probedIDs) != 1 || probedIDs[0] != "codex" {
		t.Fatalf("expected only signed-in live-plan codex to be probed, got %v", probedIDs)
	}
	if len(ov.Providers) != 3 {
		t.Fatalf("expected 3 providers (codex, bamboo, opencode), got %d", len(ov.Providers))
	}

	// 排序校验：LIVE_PLAN -> PAY_AS_YOU_GO -> LOCAL_ONLY
	if ov.Providers[0].ProviderId != "codex" || ov.Providers[0].SupportKind != corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN {
		t.Fatalf("expected codex LIVE_PLAN first, got %+v", ov.Providers[0])
	}
	bamboo := ov.Providers[1]
	if bamboo.ProviderId != "bamboo" ||
		bamboo.SupportKind != corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_PAY_AS_YOU_GO ||
		bamboo.FetchStatus != corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_UNSUPPORTED ||
		len(bamboo.Windows) != 0 ||
		bamboo.RangeTurnCount != 5 {
		t.Fatalf("unexpected bamboo degradation: %+v", bamboo)
	}
	opencode := ov.Providers[2]
	if opencode.ProviderId != "opencode" ||
		opencode.SupportKind != corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LOCAL_ONLY ||
		opencode.FetchStatus != corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_UNSUPPORTED ||
		len(opencode.Windows) != 0 ||
		opencode.RangeTurnCount != 3 {
		t.Fatalf("unexpected opencode degradation: %+v", opencode)
	}

	// TopModels 应补全 DisplayName 与 IconKey
	if len(ov.TopModels) != 2 || ov.TopModels[0].ProviderDisplayName != "Bamboo" || ov.TopModels[0].IconKey != "bamboo" {
		t.Fatalf("expected enriched TopModels, got %+v", ov.TopModels)
	}
	if ov.TopModels[1].ProviderDisplayName != "OpenCode" || ov.TopModels[1].IconKey != "opencode" {
		t.Fatalf("expected enriched opencode TopModels row, got %+v", ov.TopModels[1])
	}

	// GetProviderDetail 校验与空参数校验
	detail, err := mgr.GetProviderDetail(context.Background(), &corev1.GetProviderUsageDetailRequest{
		ProviderId: "bamboo",
		Range:      corev1.UsageTimeRange_USAGE_TIME_RANGE_30D,
	})
	if err != nil {
		t.Fatalf("GetProviderDetail failed: %v", err)
	}
	if detail.Snapshot == nil || detail.Snapshot.SupportKind != corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_PAY_AS_YOU_GO || len(detail.Snapshot.Windows) != 0 {
		t.Fatalf("unexpected detail snapshot: %+v", detail.Snapshot)
	}
	if len(detail.Models) != 1 || len(detail.TopSessions) != 1 || len(detail.DailyBuckets) != 1 {
		t.Fatalf("unexpected detail lists: models=%d sessions=%d buckets=%d", len(detail.Models), len(detail.TopSessions), len(detail.DailyBuckets))
	}

	if _, err := mgr.GetProviderDetail(context.Background(), &corev1.GetProviderUsageDetailRequest{}); !errors.Is(err, contracts.ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for empty provider_id, got %v", err)
	}
}

func TestQuotaManager_LoadCacheRestoresCooldownAndSanitizes(t *testing.T) {
	t.Parallel()

	clock := newFakeClock(time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC))
	store := newFakeUsageStore()
	rawBlob, err := proto.Marshal(&corev1.ProviderQuotaSnapshot{
		ProviderId:    "claude-code",
		SupportKind:   corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN,
		FetchStatus:   corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_OK,
		MaskedAccount: "alice.smith@company.com",
		Windows:       []*corev1.QuotaWindow{{WindowId: "five_hour", UsedPercent: 40}},
	})
	if err != nil {
		t.Fatalf("marshal seed failed: %v", err)
	}
	_ = store.UpsertQuotaCache(context.Background(), contracts.UsageQuotaCacheEntry{
		ProviderID:          "claude-code",
		SnapshotProto:       rawBlob,
		FetchedAtUnixMs:     clock.Now().UnixMilli(),
		CooldownUntilUnixMs: clock.Now().Add(150 * time.Second).UnixMilli(),
		UpdatedUnixMs:       clock.Now().UnixMilli(),
	})

	var probeCalls atomic.Int32
	mgr := NewQuotaManager(ManagerDeps{
		Store: store,
		Now:   clock.Now,
		ProbeProvider: func(_ context.Context, _ string) (*corev1.ProviderQuotaSnapshot, error) {
			probeCalls.Add(1)
			return nil, errors.New("should not be called while persisted cooldown is active")
		},
	})
	if err := mgr.LoadCache(context.Background()); err != nil {
		t.Fatalf("LoadCache failed: %v", err)
	}

	resp, err := mgr.Refresh(context.Background(), &corev1.RefreshProviderQuotaRequest{
		ProviderId: "claude-code",
		Force:      true,
	})
	if err != nil {
		t.Fatalf("Refresh failed: %v", err)
	}
	if resp.SkippedCooldownCount != 1 || probeCalls.Load() != 0 {
		t.Fatalf("expected persisted cooldown to block refresh, got skipped=%d calls=%d", resp.SkippedCooldownCount, probeCalls.Load())
	}
	if resp.Providers[0].MaskedAccount != "a***@company.com" {
		t.Fatalf("expected LoadCache to sanitize masked account, got %q", resp.Providers[0].MaskedAccount)
	}
}

func TestQuotaManager_AutoRefreshAfter5MinTTLAndPeriodicPoll(t *testing.T) {
	t.Parallel()

	clock := newFakeClock(time.Date(2026, 12, 22, 1, 0, 0, 0, time.UTC))
	var probeCalls atomic.Int32

	mgr := NewQuotaManager(ManagerDeps{
		Now: clock.Now,
		ListHarnesses: func(context.Context) []*corev1.HarnessInfo {
			return []*corev1.HarnessInfo{
				{
					Id:          "antigravity",
					Kind:        corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
					DisplayName: "Antigravity",
					Available:   true,
					AuthState:   corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED,
				},
			}
		},
		ProbeProvider: func(_ context.Context, providerID string) (*corev1.ProviderQuotaSnapshot, error) {
			n := probeCalls.Add(1)
			return &corev1.ProviderQuotaSnapshot{
				ProviderId:  providerID,
				SupportKind: corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN,
				FetchStatus: corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_OK,
				Windows: []*corev1.QuotaWindow{
					{WindowId: "five_hour", UsedPercent: float64(15 * n), WindowDurationMins: 300, ResetsAtUnixMs: clock.Now().Add(4 * time.Hour).UnixMilli()},
				},
			}, nil
		},
	})

	// 1. 首次打开用量总览触发冷启动拉取
	if _, err := mgr.GetOverview(context.Background(), &corev1.GetUsageOverviewRequest{}); err != nil {
		t.Fatalf("initial GetOverview failed: %v", err)
	}
	if probeCalls.Load() != 1 {
		t.Fatalf("expected 1 initial probe, got %d", probeCalls.Load())
	}

	// 2. 3 分钟后再次打开总览或非强制刷新：未超 5 分钟 TTL，直接命中缓存零上游请求
	clock.Advance(3 * time.Minute)
	if _, err := mgr.GetOverview(context.Background(), &corev1.GetUsageOverviewRequest{}); err != nil {
		t.Fatalf("fresh GetOverview failed: %v", err)
	}
	if resp, err := mgr.Refresh(context.Background(), &corev1.RefreshProviderQuotaRequest{ProviderId: "antigravity", Force: false}); err != nil || resp.SkippedCooldownCount != 1 {
		t.Fatalf("expected non-force Refresh within 5m TTL to reuse cache, err=%v resp=%+v", err, resp)
	}
	if probeCalls.Load() != 1 {
		t.Fatalf("expected probe count to stay 1 within 5m TTL, got %d", probeCalls.Load())
	}

	// 3. 满 5 分钟后再打开总览：自动刷新
	clock.Advance(2*time.Minute + time.Second)
	if _, err := mgr.GetOverview(context.Background(), &corev1.GetUsageOverviewRequest{}); err != nil {
		t.Fatalf("stale GetOverview failed: %v", err)
	}
	if probeCalls.Load() != 2 {
		t.Fatalf("expected GetOverview after 5m TTL to auto-refresh, got %d", probeCalls.Load())
	}

	// 4. 再过 5 分钟调用 GetProviderDetail 与非强制 Refresh：同样自动刷新
	clock.Advance(5*time.Minute + time.Second)
	if _, err := mgr.GetProviderDetail(context.Background(), &corev1.GetProviderUsageDetailRequest{ProviderId: "antigravity"}); err != nil {
		t.Fatalf("stale GetProviderDetail failed: %v", err)
	}
	if probeCalls.Load() != 3 {
		t.Fatalf("expected GetProviderDetail after 5m TTL to auto-refresh, got %d", probeCalls.Load())
	}

	// 5. 推进 30 分钟启动周期性自动刷新协程，确认自动触发后台拉取且可干净停止
	clock.Advance(30 * time.Minute)
	stop := mgr.StartAutoRefresh(context.Background(), 15*time.Millisecond)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && probeCalls.Load() < 4 {
		time.Sleep(10 * time.Millisecond)
	}
	stop()
	if probeCalls.Load() < 4 {
		t.Fatalf("expected StartAutoRefresh to trigger background refresh, got %d", probeCalls.Load())
	}
}

func TestResolveUsageWindowBounds_SixRanges(t *testing.T) {
	t.Parallel()

	// UTC+8 本地时间 2026-12-25 16:30:00 -> UTC 2026-12-25 08:30:00
	cst := time.FixedZone("CST", 8*3600)
	now := time.Date(2026, 12, 25, 16, 30, 0, 0, cst).UTC()
	expectedTodayStart := time.Date(2026, 12, 25, 0, 0, 0, 0, cst).UnixMilli()
	expectedYesterdayStart := time.Date(2026, 12, 24, 0, 0, 0, 0, cst).UnixMilli()

	today := resolveUsageWindowBounds(corev1.UsageTimeRange_USAGE_TIME_RANGE_TODAY, now, 480)
	if today.SinceUnixMs != expectedTodayStart || today.UntilUnixMs != 0 || !today.HourlyBuckets {
		t.Fatalf("unexpected TODAY bounds: %+v (want since=%d)", today, expectedTodayStart)
	}

	yesterday := resolveUsageWindowBounds(corev1.UsageTimeRange_USAGE_TIME_RANGE_YESTERDAY, now, 480)
	if yesterday.SinceUnixMs != expectedYesterdayStart || yesterday.UntilUnixMs != expectedTodayStart || !yesterday.HourlyBuckets {
		t.Fatalf("unexpected YESTERDAY bounds: %+v (want [%d, %d))", yesterday, expectedYesterdayStart, expectedTodayStart)
	}

	last24h := resolveUsageWindowBounds(corev1.UsageTimeRange_USAGE_TIME_RANGE_24H, now, 480)
	if last24h.SinceUnixMs != now.Add(-24*time.Hour).UnixMilli() || last24h.UntilUnixMs != 0 || !last24h.HourlyBuckets {
		t.Fatalf("unexpected 24H bounds: %+v", last24h)
	}

	d7 := resolveUsageWindowBounds(corev1.UsageTimeRange_USAGE_TIME_RANGE_7D, now, 480)
	if d7.SinceUnixMs != now.Add(-7*24*time.Hour).UnixMilli() || d7.HourlyBuckets {
		t.Fatalf("unexpected 7D bounds: %+v", d7)
	}

	// 历史已退役的枚举值 3（原 ALL）必须被强制收敛至 30 天有界窗口，绝不允许 SinceUnixMs == 0 无界全表扫描
	legacyTag3 := resolveUsageWindowBounds(corev1.UsageTimeRange(3), now, 480)
	if legacyTag3.SinceUnixMs != now.Add(-30*24*time.Hour).UnixMilli() || legacyTag3.HourlyBuckets {
		t.Fatalf("expected legacy tag 3 capped to 30D bounded window, got %+v", legacyTag3)
	}
}
