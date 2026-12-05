package harness_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
)

// ==============================
// 测试桩配置管理器与假驱动实现
// ==============================

type stubConfigManager struct {
	contracts.ConfigManager
	mu       sync.RWMutex              // 保护动态更新的 settings 快照
	settings *contracts.SettingsConfig // 测试注入的当前配置对象
}

func (m *stubConfigManager) Settings(_ context.Context) (*contracts.SettingsConfig, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.settings == nil {
		return &contracts.SettingsConfig{}, nil
	}
	cp := *m.settings
	if m.settings.Harnesses != nil {
		cp.Harnesses = make(map[string]contracts.HarnessConfigEntry, len(m.settings.Harnesses))
		for k, v := range m.settings.Harnesses {
			cp.Harnesses[k] = v
		}
	}
	return &cp, nil
}

func (m *stubConfigManager) setSettings(s *contracts.SettingsConfig) {
	m.mu.Lock()
	m.settings = s
	m.mu.Unlock()
}

type fakeDriver struct {
	kind       corev1.HarnessKind // 声明的假引擎类型
	probeCalls atomic.Int32       // 统计 Probe 调用次数，验证缓存命中语义
	openCalls  atomic.Int32       // 统计 Open 调用次数，验证无静默降级

	mu          sync.Mutex                    // 保护测试运行中可变的探测结果字段
	available   bool                          // 模拟返回的可用性标志
	version     string                        // 模拟返回的版本字符串
	reason      string                        // 模拟返回的不可用原因
	caps        *corev1.HarnessCapabilities   // 模拟声明的能力位图
	lastOpenCfg *contracts.HarnessConfigEntry // 记录最近一次传入 Open 的配置副本
}

func (d *fakeDriver) Kind() corev1.HarnessKind { return d.kind }

func (d *fakeDriver) Probe(_ context.Context, _ *contracts.HarnessConfigEntry) *corev1.HarnessInfo {
	d.probeCalls.Add(1)
	d.mu.Lock()
	defer d.mu.Unlock()
	return &corev1.HarnessInfo{
		Kind:              d.kind,
		DisplayName:       d.kind.String(),
		Available:         d.available,
		Version:           d.version,
		UnavailableReason: d.reason,
		Capabilities:      d.caps,
		Protocol:          "fake",
	}
}

func (d *fakeDriver) Open(_ context.Context, _ contracts.OpenSessionOptions, cfg *contracts.HarnessConfigEntry, _ harness.DriverDeps) (contracts.HarnessSession, error) {
	d.openCalls.Add(1)
	d.mu.Lock()
	d.lastOpenCfg = cfg
	d.mu.Unlock()
	return &fakeSession{kind: d.kind, caps: d.caps, events: make(chan contracts.CanonicalEvent)}, nil
}

type fakeSession struct {
	kind   corev1.HarnessKind            // 所属假引擎类型
	caps   *corev1.HarnessCapabilities   // 能力位图快照
	events chan contracts.CanonicalEvent // 只读事件输出通道
}

func (s *fakeSession) Kind() corev1.HarnessKind                  { return s.kind }
func (s *fakeSession) Capabilities() *corev1.HarnessCapabilities { return s.caps }
func (s *fakeSession) ExternalSessionID() string                 { return "fake-ext-1" }
func (s *fakeSession) StartTurn(_ context.Context, in contracts.TurnInput) (contracts.TurnHandle, error) {
	return contracts.TurnHandle{TurnID: in.TurnID, ExternalSessionID: "fake-ext-1"}, nil
}
func (s *fakeSession) Steer(_ context.Context, _ string) error    { return contracts.ErrUnsupported }
func (s *fakeSession) FollowUp(_ context.Context, _ string) error { return contracts.ErrUnsupported }
func (s *fakeSession) Interrupt(_ context.Context, _, _ string) error {
	return nil
}
func (s *fakeSession) ResolveApproval(_ context.Context, _ string, _ contracts.ApprovalDecision) error {
	return contracts.ErrUnsupported
}
func (s *fakeSession) Events() <-chan contracts.CanonicalEvent { return s.events }
func (s *fakeSession) Close(_ context.Context) error           { return nil }

// ==============================
// 注册表探测缓存与无静默降级测试用例
// ==============================

func TestRegistryListHarnessesAndForceProbe(t *testing.T) {
	cfgMgr := &stubConfigManager{
		settings: &contracts.SettingsConfig{
			Harnesses: map[string]contracts.HarnessConfigEntry{
				"acp": {
					Enabled:    true,
					BinaryPath: "/usr/local/bin/mock-acp",
				},
				"antigravity": {
					Enabled: true,
				},
			},
		},
	}

	acpDrv := &fakeDriver{
		kind:      corev1.HarnessKind_HARNESS_KIND_ACP,
		available: true,
		version:   "1.0.0",
		caps: &corev1.HarnessCapabilities{
			SupportsStreaming:     true,
			SupportsToolApproval:  true,
			SupportsSessionResume: true,
			SupportsSteer:         false,
			SupportsFollowUp:      false,
		},
	}
	agyDrv := &fakeDriver{
		kind:      corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		available: true,
		version:   "1.5.21",
		caps: &corev1.HarnessCapabilities{
			SupportsStreaming:     true,
			SupportsToolApproval:  true,
			SupportsSessionResume: true,
		},
	}

	reg := harness.NewRegistry(harness.DriverDeps{Config: cfgMgr}, agyDrv, acpDrv)
	ctx := context.Background()

	// 首次调用分别探测两个驱动。
	list, err := reg.ListHarnesses(ctx, false)
	if err != nil {
		t.Fatalf("ListHarnesses failed: %v", err)
	}
	if len(list) != 2 {
		t.Fatalf("expected 2 harnesses, got %d", len(list))
	}
	// 按 HarnessKind 枚举数值升序排列（ACP=2、ANTIGRAVITY=3）。
	if list[0].Kind != corev1.HarnessKind_HARNESS_KIND_ACP || list[1].Kind != corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY {
		t.Fatalf("unexpected ordering: %v, %v", list[0].Kind, list[1].Kind)
	}
	if list[0].Id != "acp" || !list[0].Available || !list[0].Capabilities.SupportsStreaming || list[0].Capabilities.SupportsSteer {
		t.Fatalf("unexpected ACP info: %+v", list[0])
	}
	if list[1].Id != "antigravity" || list[1].Version != "1.5.21" {
		t.Fatalf("unexpected Antigravity info: %+v", list[1])
	}
	if acpDrv.probeCalls.Load() != 1 || agyDrv.probeCalls.Load() != 1 {
		t.Fatalf("expected 1 probe call each, got acp=%d agy=%d", acpDrv.probeCalls.Load(), agyDrv.probeCalls.Load())
	}

	// forceProbe=false 的第二次调用命中内部缓存。
	if _, err := reg.ListHarnesses(ctx, false); err != nil {
		t.Fatalf("cached ListHarnesses failed: %v", err)
	}
	if acpDrv.probeCalls.Load() != 1 || agyDrv.probeCalls.Load() != 1 {
		t.Fatalf("expected cached probe results, got acp=%d agy=%d", acpDrv.probeCalls.Load(), agyDrv.probeCalls.Load())
	}

	// 修改调用方拿到的切片副本不得污染内部缓存。
	list[0].Version = "mutated"
	listAgain, err := reg.ListHarnesses(ctx, false)
	if err != nil {
		t.Fatalf("ListHarnesses after mutate failed: %v", err)
	}
	if listAgain[0].Version != "1.0.0" {
		t.Fatalf("cache was mutated by caller: got %q", listAgain[0].Version)
	}

	// forceProbe=true 强制刷新两个驱动的探测结果。
	acpDrv.mu.Lock()
	acpDrv.version = "2.0.0"
	acpDrv.mu.Unlock()

	refreshed, err := reg.ListHarnesses(ctx, true)
	if err != nil {
		t.Fatalf("forceProbe ListHarnesses failed: %v", err)
	}
	if refreshed[0].Version != "2.0.0" {
		t.Fatalf("expected refreshed version 2.0.0, got %q", refreshed[0].Version)
	}
	if acpDrv.probeCalls.Load() != 2 || agyDrv.probeCalls.Load() != 2 {
		t.Fatalf("expected 2 probe calls each after forceProbe, got acp=%d agy=%d", acpDrv.probeCalls.Load(), agyDrv.probeCalls.Load())
	}
}

func TestRegistryRejectsMissingUnavailableOrDisabledWithoutSilentFallback(t *testing.T) {
	cfgMgr := &stubConfigManager{
		settings: &contracts.SettingsConfig{
			Harnesses: map[string]contracts.HarnessConfigEntry{
				"acp": {
					Enabled: false,
				},
				"antigravity": {
					Enabled: true,
				},
				"pi": {
					Enabled: true,
				},
			},
		},
	}

	availablePi := &fakeDriver{
		kind:      corev1.HarnessKind_HARNESS_KIND_PI,
		available: true,
		version:   "1.0.0",
		caps:      &corev1.HarnessCapabilities{SupportsStreaming: true, SupportsSteer: true},
	}
	disabledACP := &fakeDriver{
		kind:      corev1.HarnessKind_HARNESS_KIND_ACP,
		available: true, // 即使驱动声明可用，注册表也必须强制执行 settings.Enabled=false。
		version:   "1.0.0",
	}
	missingAgy := &fakeDriver{
		kind:      corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		available: false,
		reason:    "agy binary not found",
	}

	reg := harness.NewRegistry(harness.DriverDeps{Config: cfgMgr}, availablePi, disabledACP, missingAgy)
	ctx := context.Background()

	// 1. 未注册引擎（Bamboo）必须返回 ErrPreconditionFailed，不得静默回退至 Pi。
	if _, err := reg.OpenSession(ctx, contracts.OpenSessionOptions{
		HarnessKind: corev1.HarnessKind_HARNESS_KIND_BAMBOO,
	}); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed for unregistered harness, got %v", err)
	}

	// 2. 未指定引擎类型必须返回 ErrPreconditionFailed。
	if _, err := reg.OpenSession(ctx, contracts.OpenSessionOptions{
		HarnessKind: corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED,
	}); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed for unspecified harness, got %v", err)
	}

	// 3. 已禁用引擎（ACP）必须上报 Available=false 且 OpenSession 失败。
	infos, err := reg.ListHarnesses(ctx, true)
	if err != nil {
		t.Fatalf("ListHarnesses failed: %v", err)
	}
	for _, info := range infos {
		if info.Kind == corev1.HarnessKind_HARNESS_KIND_ACP {
			if info.Available || info.UnavailableReason == "" {
				t.Fatalf("expected disabled ACP to report Available=false with reason, got %+v", info)
			}
		}
		if info.Kind == corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY {
			if info.Available || info.UnavailableReason != "agy binary not found" {
				t.Fatalf("expected missing Antigravity to report Available=false with reason, got %+v", info)
			}
		}
	}

	if _, err := reg.OpenSession(ctx, contracts.OpenSessionOptions{
		HarnessKind: corev1.HarnessKind_HARNESS_KIND_ACP,
	}); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed for disabled ACP, got %v", err)
	}

	// 4. 不可用引擎（Antigravity）必须返回 ErrPreconditionFailed。
	if _, err := reg.OpenSession(ctx, contracts.OpenSessionOptions{
		HarnessKind: corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
	}); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed for unavailable Antigravity, got %v", err)
	}

	// 确认可用的 Pi 驱动从未被静默降级调用。
	if availablePi.openCalls.Load() != 0 {
		t.Fatalf("silent fallback occurred: Pi driver openCalls=%d", availablePi.openCalls.Load())
	}

	// 5. 显式请求可用的 Pi 成功打开会话。
	sess, err := reg.OpenSession(ctx, contracts.OpenSessionOptions{
		HarnessKind: corev1.HarnessKind_HARNESS_KIND_PI,
	})
	if err != nil {
		t.Fatalf("expected Pi OpenSession to succeed, got %v", err)
	}
	if sess.Kind() != corev1.HarnessKind_HARNESS_KIND_PI {
		t.Fatalf("expected Pi session, got %v", sess.Kind())
	}
	if availablePi.openCalls.Load() != 1 {
		t.Fatalf("expected 1 open call on Pi, got %d", availablePi.openCalls.Load())
	}

	// 6. 动态更新配置应在下一次非强制 ListHarnesses(ctx, false) 时自动使旧缓存失效。
	cfgMgr.setSettings(&contracts.SettingsConfig{
		Harnesses: map[string]contracts.HarnessConfigEntry{
			"acp":         {Enabled: true},
			"antigravity": {Enabled: true},
			"pi":          {Enabled: false},
		},
	})
	updated, err := reg.ListHarnesses(ctx, false)
	if err != nil {
		t.Fatalf("ListHarnesses after config change failed: %v", err)
	}
	for _, info := range updated {
		if info.Kind == corev1.HarnessKind_HARNESS_KIND_ACP && !info.Available {
			t.Fatalf("expected ACP to become available after enabling in settings, got %+v", info)
		}
		if info.Kind == corev1.HarnessKind_HARNESS_KIND_PI && info.Available {
			t.Fatalf("expected Pi to become unavailable after disabling in settings, got %+v", info)
		}
	}
}

type fakeWarmupDriver struct {
	*fakeDriver
	warmupCalls atomic.Int32
	warmupDelay time.Duration
	warmupFn    func(ctx context.Context) (*contracts.WarmupResult, error)
}

func (d *fakeWarmupDriver) Warmup(ctx context.Context, _ *contracts.HarnessConfigEntry, _ map[string]string, _ harness.DriverDeps) (*contracts.WarmupResult, error) {
	d.warmupCalls.Add(1)
	if d.warmupDelay > 0 {
		select {
		case <-time.After(d.warmupDelay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if d.warmupFn != nil {
		return d.warmupFn(ctx)
	}
	return &contracts.WarmupResult{
		HarnessKind: d.kind,
		Ready:       true,
		ConfigOptions: []*corev1.SessionConfigOption{
			{
				Id:           "model",
				Category:     "model",
				Kind:         "select",
				CurrentValue: "gemini-4-hydrogen",
				Choices: []*corev1.SessionConfigChoice{
					{Value: "gemini-4-hydrogen", Label: "Gemini 4 Hydrogen"},
				},
			},
			{
				Id:           "thought_level",
				Category:     "thought_level",
				Kind:         "select",
				CurrentValue: "high",
				Choices: []*corev1.SessionConfigChoice{
					{Value: "low", Label: "Low"},
					{Value: "high", Label: "High"},
				},
			},
		},
	}, nil
}

func TestRegistryWarmupHarnessSingleflightAndCache(t *testing.T) {
	cfgMgr := &stubConfigManager{
		settings: &contracts.SettingsConfig{
			Harnesses: map[string]contracts.HarnessConfigEntry{
				"antigravity": {Enabled: true},
			},
		},
	}
	drv := &fakeWarmupDriver{
		fakeDriver: &fakeDriver{
			kind:      corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
			available: true,
			version:   "1.5.21",
		},
		warmupDelay: 40 * time.Millisecond,
	}
	reg := harness.NewRegistry(harness.DriverDeps{Config: cfgMgr}, drv)

	// 1. 并发 4 次预热应合并为单飞 1 次探测。
	const callers = 4
	results := make([]*contracts.WarmupResult, callers)
	errs := make([]error, callers)
	var wg sync.WaitGroup
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx], errs[idx] = reg.WarmupHarness(context.Background(), corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, nil, false)
		}(i)
	}
	wg.Wait()

	for i := 0; i < callers; i++ {
		if errs[i] != nil {
			t.Fatalf("caller %d error: %v", i, errs[i])
		}
		if results[i] == nil || !results[i].Ready || len(results[i].ConfigOptions) != 2 {
			t.Fatalf("caller %d unexpected result: %+v", i, results[i])
		}
	}
	if drv.warmupCalls.Load() != 1 {
		t.Fatalf("expected 1 singleflight warmup call, got %d", drv.warmupCalls.Load())
	}

	// 2. 紧接着再次非强制调用应直接命中缓存（FromCache=true）。
	cached, err := reg.WarmupHarness(context.Background(), corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, nil, false)
	if err != nil || !cached.FromCache || len(cached.ConfigOptions) != 2 {
		t.Fatalf("expected cached warmup result, got res=%+v err=%v", cached, err)
	}
	if drv.warmupCalls.Load() != 1 {
		t.Fatalf("expected cache hit without new warmup call, got %d", drv.warmupCalls.Load())
	}

	// 3. forceRefresh=true 触发重新探测。
	refreshed, err := reg.WarmupHarness(context.Background(), corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, nil, true)
	if err != nil || refreshed.FromCache {
		t.Fatalf("expected fresh warmup result, got res=%+v err=%v", refreshed, err)
	}
	if drv.warmupCalls.Load() != 2 {
		t.Fatalf("expected 2 warmup calls after forceRefresh, got %d", drv.warmupCalls.Load())
	}
}
