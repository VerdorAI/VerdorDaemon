package harness_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
)

type richStrategySession struct {
	demoSession
	slashCommands []*corev1.SlashCommandInfo
	compacted     bool
}

func (s *richStrategySession) ListSlashCommands(_ context.Context) ([]*corev1.SlashCommandInfo, error) {
	return s.slashCommands, nil
}

func (s *richStrategySession) ExecuteSlashCommand(_ context.Context, _ string) (bool, string, error) {
	return true, "ok", nil
}

func (s *richStrategySession) Compact(_ context.Context, _ string) (*contracts.ContextWindowSnapshot, error) {
	s.compacted = true
	return &contracts.ContextWindowSnapshot{UsedTokens: 100, Compacted: true}, nil
}

type fakeTransportStrategy struct {
	name             string
	available        bool
	unavailReason    string
	warmupModel      string
	liveProcs        int32
	invalidatedCount int32
	closedCount      int32
	evictedCount     int32
	returnRichSess   bool
	openCount        int32
}

func (s *fakeTransportStrategy) Name() string { return s.name }

func (s *fakeTransportStrategy) Probe(_ context.Context, _ *contracts.HarnessConfigEntry) *corev1.HarnessInfo {
	return &corev1.HarnessInfo{
		Available:         s.available,
		UnavailableReason: s.unavailReason,
		Version:           s.name + "-1.0",
		Capabilities:      &corev1.HarnessCapabilities{SupportsStreaming: true},
	}
}

func (s *fakeTransportStrategy) Open(_ context.Context, opts contracts.OpenSessionOptions, _ *contracts.HarnessConfigEntry, _ harness.DriverDeps) (contracts.HarnessSession, error) {
	atomic.AddInt32(&s.openCount, 1)
	base := demoSession{
		kind:   opts.HarnessKind,
		extID:  s.name + ":" + opts.SessionID,
		events: make(chan contracts.CanonicalEvent),
	}
	if s.returnRichSess {
		return &richStrategySession{
			demoSession: base,
			slashCommands: []*corev1.SlashCommandInfo{
				{Name: "compact", Description: "compact context"},
			},
		}, nil
	}
	return &base, nil
}

func (s *fakeTransportStrategy) Warmup(_ context.Context, _ *contracts.HarnessConfigEntry, _ map[string]string, _ harness.DriverDeps) (*contracts.WarmupResult, error) {
	return &contracts.WarmupResult{
		Ready: true,
		ConfigOptions: []*corev1.SessionConfigOption{
			{Id: "model", CurrentValue: s.warmupModel},
		},
	}, nil
}

func (s *fakeTransportStrategy) InvalidatePool() {
	atomic.AddInt32(&s.invalidatedCount, 1)
}

func (s *fakeTransportStrategy) ClosePool(_ context.Context) error {
	atomic.AddInt32(&s.closedCount, 1)
	atomic.StoreInt32(&s.liveProcs, 0)
	return nil
}

func (s *fakeTransportStrategy) LivePooledProcessCount() int {
	return int(atomic.LoadInt32(&s.liveProcs))
}

func (s *fakeTransportStrategy) EvictIdlePooledProcesses(_ context.Context, idleTTL time.Duration, forceCount int) int {
	live := int(atomic.LoadInt32(&s.liveProcs))
	if live == 0 {
		return 0
	}
	evict := 0
	if idleTTL > 0 {
		evict = 1
	} else if forceCount > 0 {
		evict = forceCount
		if evict > live {
			evict = live
		}
	}
	if evict > 0 {
		atomic.AddInt32(&s.liveProcs, -int32(evict))
		atomic.AddInt32(&s.evictedCount, int32(evict))
	}
	return evict
}

func TestStrategyDriver_RoutingNoSilentFallbackPoolBroadcastAndOptionalInterfaces(t *testing.T) {
	ctx := context.Background()

	acpStrat := &fakeTransportStrategy{
		name:        "acp",
		available:   true,
		warmupModel: "model-via-acp",
		liveProcs:   3,
	}
	rpcStrat := &fakeTransportStrategy{
		name:           "rpc",
		available:      true,
		warmupModel:    "model-via-rpc",
		liveProcs:      1,
		returnRichSess: true,
	}
	brokenStrat := &fakeTransportStrategy{
		name:          "broken",
		available:     false,
		unavailReason: "broken binary missing",
	}

	drv := harness.NewStrategyDriver(
		corev1.HarnessKind_HARNESS_KIND_CODEX,
		"acp",
		nil,
		acpStrat,
		rpcStrat,
		brokenStrat,
	)

	cfgMgr := &stubConfigManager{
		settings: &contracts.SettingsConfig{
			Harnesses: map[string]contracts.HarnessConfigEntry{
				"codex": {
					Enabled: true,
					Options: map[string]string{"protocol": "acp"},
				},
			},
		},
	}

	reg := harness.NewRegistry(harness.DriverDeps{Config: cfgMgr}, drv)

	// 1. 默认按 settings.json 探测为 acp 策略。
	infos, err := reg.ListHarnesses(ctx, false)
	if err != nil || len(infos) != 1 || infos[0].Protocol != "acp" || !infos[0].Available {
		t.Fatalf("expected available acp probe, got infos=%+v err=%v", infos, err)
	}

	// 2. 会话级覆盖为 rpc 策略：打开成功且可选扩展接口（SlashCommandsSession / CompactableSession）100% 保留。
	rpcSess, err := reg.OpenSession(ctx, contracts.OpenSessionOptions{
		SessionID:      "sess-rpc",
		HarnessKind:    corev1.HarnessKind_HARNESS_KIND_CODEX,
		HarnessOptions: map[string]string{"protocol": "rpc"},
	})
	if err != nil {
		t.Fatalf("OpenSession rpc override failed: %v", err)
	}
	defer func() { _ = rpcSess.Close(ctx) }()
	if rpcSess.ExternalSessionID() != "rpc:sess-rpc" {
		t.Fatalf("unexpected external session id: %q", rpcSess.ExternalSessionID())
	}
	slashSess, ok := rpcSess.(contracts.SlashCommandsSession)
	if !ok {
		t.Fatal("expected SlashCommandsSession optional interface preserved through StrategyDriver")
	}
	cmds, _ := slashSess.ListSlashCommands(ctx)
	if len(cmds) != 1 || cmds[0].Name != "compact" {
		t.Fatalf("unexpected slash commands: %+v", cmds)
	}
	compactSess, ok := rpcSess.(contracts.CompactableSession)
	if !ok {
		t.Fatal("expected CompactableSession optional interface preserved through StrategyDriver")
	}
	if cw, err := compactSess.Compact(ctx, ""); err != nil || !cw.Compacted {
		t.Fatalf("expected CompactableSession to work, got cw=%+v err=%v", cw, err)
	}

	// 3. 零静默降级红线：指定未知策略返回 ErrInvalidArgument，指定不可用策略返回 ErrPreconditionFailed，均绝不回退到 acp。
	_, unknownErr := reg.OpenSession(ctx, contracts.OpenSessionOptions{
		SessionID:      "sess-unknown",
		HarnessKind:    corev1.HarnessKind_HARNESS_KIND_CODEX,
		HarnessOptions: map[string]string{"protocol": "gprc-typo"},
	})
	if !errors.Is(unknownErr, contracts.ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for unknown strategy, got %v", unknownErr)
	}

	_, brokenErr := reg.OpenSession(ctx, contracts.OpenSessionOptions{
		SessionID:      "sess-broken",
		HarnessKind:    corev1.HarnessKind_HARNESS_KIND_CODEX,
		HarnessOptions: map[string]string{"protocol": "broken"},
	})
	if !errors.Is(brokenErr, contracts.ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed for unavailable override strategy, got %v", brokenErr)
	}
	if atomic.LoadInt32(&acpStrat.openCount) != 0 {
		t.Fatalf("acp strategy must never be called as silent fallback, openCount=%d", acpStrat.openCount)
	}

	// 4. Warmup 按会话级协议精确分流，不串缓存。
	wRes, err := reg.WarmupHarness(ctx, corev1.HarnessKind_HARNESS_KIND_CODEX, map[string]string{"protocol": "rpc"}, false)
	if err != nil || !wRes.Ready || len(wRes.ConfigOptions) != 1 || wRes.ConfigOptions[0].CurrentValue != "model-via-rpc" {
		t.Fatalf("unexpected rpc warmup result: %+v err=%v", wRes, err)
	}

	// 5. 运行期将全局配置从 acp 切换为 rpc：Registry 探测指纹自动刷新，且池统计/失效/回收/关停仍广播覆盖旧 acp 池。
	cfgMgr.setSettings(&contracts.SettingsConfig{
		Harnesses: map[string]contracts.HarnessConfigEntry{
			"codex": {
				Enabled: true,
				Options: map[string]string{"protocol": "rpc"},
			},
		},
	})
	infosAfter, err := reg.ListHarnesses(ctx, false)
	if err != nil || len(infosAfter) != 1 || infosAfter[0].Protocol != "rpc" {
		t.Fatalf("expected probe fingerprint refresh to rpc, got %+v err=%v", infosAfter, err)
	}

	if live := reg.LivePooledProcessCount(); live != 4 {
		t.Fatalf("expected total live pooled processes 4 (acp 3 + rpc 1), got %d", live)
	}

	reg.InvalidateKind(corev1.HarnessKind_HARNESS_KIND_CODEX)
	if atomic.LoadInt32(&acpStrat.invalidatedCount) != 1 || atomic.LoadInt32(&rpcStrat.invalidatedCount) != 1 {
		t.Fatalf("expected InvalidatePool broadcast to all strategies, got acp=%d rpc=%d", acpStrat.invalidatedCount, rpcStrat.invalidatedCount)
	}

	evicted := reg.EvictIdlePooledProcesses(ctx, time.Minute, 1)
	if evicted != 3 { // idleTTL 各回收 1 个（共 2 个）+ forceCount 回收 1 个（acp 剩余 2 -> 1）
		t.Fatalf("expected 3 evicted processes across strategies, got %d", evicted)
	}

	if err := reg.Close(ctx); err != nil {
		t.Fatalf("Registry.Close failed: %v", err)
	}
	if atomic.LoadInt32(&acpStrat.closedCount) != 1 || atomic.LoadInt32(&rpcStrat.closedCount) != 1 || reg.LivePooledProcessCount() != 0 {
		t.Fatalf("expected ClosePool broadcast to all strategies and 0 live procs, got acpClose=%d rpcClose=%d live=%d",
			acpStrat.closedCount, rpcStrat.closedCount, reg.LivePooledProcessCount())
	}
}

type metadataStrategy struct {
	fakeTransportStrategy
	providerID string
	order      int
	meta       harness.CatalogMetadata
}

func (m *metadataStrategy) ProviderID() string { return m.providerID }
func (m *metadataStrategy) CatalogOrder() int  { return m.order }
func (m *metadataStrategy) CatalogMetadata() harness.CatalogMetadata {
	return m.meta
}

func TestStrategyDriver_DelegatesMetadataAndNeverLeaksSnakeCaseClaudeID(t *testing.T) {
	strat := &metadataStrategy{
		fakeTransportStrategy: fakeTransportStrategy{name: "stream-json", available: true},
		providerID:            "claude-code",
		order:                 20,
		meta: harness.CatalogMetadata{
			DisplayName: "Claude Code",
			Group:       corev1.HarnessGroup_HARNESS_GROUP_NATIVE,
			Tier:        corev1.HarnessCatalogTier_HARNESS_CATALOG_TIER_FEATURED,
			IconKey:     "claude-code",
		},
	}
	drv := harness.NewStrategyDriver(corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE, "stream-json", nil, strat)
	if drv.ProviderID() != "claude-code" || drv.CatalogOrder() != 20 {
		t.Fatalf("unexpected delegated id=%q order=%d", drv.ProviderID(), drv.CatalogOrder())
	}

	disabled := drv.Probe(context.Background(), &contracts.HarnessConfigEntry{Enabled: false})
	if disabled.GetId() != "claude-code" || disabled.GetDisplayName() != "Claude Code" ||
		disabled.GetGroup() != corev1.HarnessGroup_HARNESS_GROUP_NATIVE ||
		disabled.GetTier() != corev1.HarnessCatalogTier_HARNESS_CATALOG_TIER_FEATURED {
		t.Fatalf("disabled StrategyDriver leaked or dropped metadata: %+v", disabled)
	}

	unknown := drv.Probe(context.Background(), &contracts.HarnessConfigEntry{
		Enabled: true,
		Options: map[string]string{"protocol": "nonexistent"},
	})
	if unknown.GetId() != "claude-code" || unknown.GetDisplayName() != "Claude Code" {
		t.Fatalf("unknown strategy branch leaked or dropped metadata: %+v", unknown)
	}
}

type quotaCapableStrategy struct {
	fakeTransportStrategy
	snap *corev1.ProviderQuotaSnapshot
}

func (q *quotaCapableStrategy) ProbeQuota(_ context.Context, _ *contracts.HarnessConfigEntry, _ harness.DriverDeps) (*corev1.ProviderQuotaSnapshot, error) {
	return q.snap, nil
}

func TestStrategyDriver_ProbeQuotaForwarding(t *testing.T) {
	quotaStrat := &quotaCapableStrategy{
		fakeTransportStrategy: fakeTransportStrategy{name: "app-server", available: true},
		snap: &corev1.ProviderQuotaSnapshot{
			ProviderId: "codex",
			PlanLabel:  "Plus",
			DataSource: "rpc",
		},
	}
	plainStrat := &fakeTransportStrategy{name: "legacy", available: true}

	drv := harness.NewStrategyDriver(
		corev1.HarnessKind_HARNESS_KIND_CODEX,
		"app-server",
		nil,
		quotaStrat,
		plainStrat,
	)
	reg := harness.NewRegistry(harness.DriverDeps{}, drv)
	snap, err := reg.ProbeQuota(context.Background(), "codex")
	if err != nil {
		t.Fatalf("expected StrategyDriver to forward ProbeQuota, got err=%v", err)
	}
	if snap.GetProviderId() != "codex" || snap.GetPlanLabel() != "Plus" {
		t.Fatalf("unexpected forwarded snapshot: %+v", snap)
	}

	plainOnly := harness.NewStrategyDriver(
		corev1.HarnessKind_HARNESS_KIND_PI,
		"legacy",
		nil,
		plainStrat,
	)
	regPlain := harness.NewRegistry(harness.DriverDeps{}, plainOnly)
	if _, err := regPlain.ProbeQuota(context.Background(), "pi"); !errors.Is(err, contracts.ErrQuotaUnsupported) {
		t.Fatalf("expected ErrQuotaUnsupported when no strategy implements QuotaProbeDriver, got %v", err)
	}
}
