package config

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestHarnessPoolConfigDefaultsAndValidation(t *testing.T) {
	ctx := context.Background()
	mgr := newTestManager(t)

	// 1. 旧版 settings.json 不含 harness_pool 字段时加载成功，并按默认阈值归一化。
	if err := os.WriteFile(mgr.Paths().SettingsFile, []byte(`{"default_provider":"openai"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	settings, err := mgr.Settings(ctx)
	if err != nil {
		t.Fatalf("read legacy settings failed: %v", err)
	}
	if settings.HarnessPool != nil {
		t.Fatalf("expected nil HarnessPool for legacy settings, got %+v", settings.HarnessPool)
	}
	resolved := ResolveHarnessPoolConfig(settings.HarnessPool)
	if !resolved.LazyWakeupOnWatch ||
		resolved.IdleHarnessTTL != 600*time.Second ||
		resolved.IdleActorTTL != 1800*time.Second ||
		resolved.IdleBucketTTL != 300*time.Second ||
		resolved.MaxLiveHarnessProcesses != 8 ||
		!resolved.ACPMultiplexingEnabled ||
		resolved.MaxSessionsPerACPProcess != 8 ||
		resolved.EnableACPElicitation {
		t.Fatalf("unexpected default resolved harness pool config: %+v", resolved)
	}

	// 2. 显式配置 0 / -1 禁用自动回收与软上限，以及布尔关闭/开启开关。
	rawCustom := `{
  "harness_pool": {
    "lazy_wakeup_on_watch": false,
    "idle_harness_ttl_seconds": 0,
    "idle_actor_ttl_seconds": -1,
    "idle_bucket_ttl_seconds": 120,
    "max_live_harness_processes": 0,
    "acp_multiplexing_enabled": false,
    "max_sessions_per_acp_process": 4,
    "enable_acp_elicitation": true
  }
}`
	if err := os.WriteFile(mgr.Paths().SettingsFile, []byte(rawCustom), 0o600); err != nil {
		t.Fatal(err)
	}
	settings, err = mgr.Settings(ctx)
	if err != nil {
		t.Fatalf("read custom harness_pool failed: %v", err)
	}
	resolved = ResolveHarnessPoolConfig(settings.HarnessPool)
	if resolved.LazyWakeupOnWatch ||
		resolved.IdleHarnessTTL != 0 ||
		resolved.IdleActorTTL != 0 ||
		resolved.IdleBucketTTL != 120*time.Second ||
		resolved.MaxLiveHarnessProcesses != 0 ||
		resolved.ACPMultiplexingEnabled ||
		resolved.MaxSessionsPerACPProcess != 4 ||
		!resolved.EnableACPElicitation {
		t.Fatalf("unexpected custom resolved harness pool config: %+v", resolved)
	}

	// 显式关闭 enable_acp_elicitation=false 时保持 false。
	if err := os.WriteFile(mgr.Paths().SettingsFile, []byte(`{"harness_pool":{"enable_acp_elicitation":false}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	settings, err = mgr.Settings(ctx)
	if err != nil {
		t.Fatalf("read explicit false enable_acp_elicitation failed: %v", err)
	}
	if settings.HarnessPool == nil || settings.HarnessPool.EnableACPElicitation == nil || *settings.HarnessPool.EnableACPElicitation {
		t.Fatalf("expected non-nil pointer false for enable_acp_elicitation, got %+v", settings.HarnessPool)
	}
	if ResolveHarnessPoolConfig(settings.HarnessPool).EnableACPElicitation {
		t.Fatal("expected resolved EnableACPElicitation=false")
	}

	// 3. 拒绝 camelCase 键名与异常负值/超限值。
	badCases := []struct {
		name string
		raw  string
	}{
		{
			name: "camelCase outer key",
			raw:  `{"harnessPool":{"idle_harness_ttl_seconds":60}}`,
		},
		{
			name: "camelCase inner key",
			raw:  `{"harness_pool":{"idleHarnessTtlSeconds":60}}`,
		},
		{
			name: "camelCase enable_acp_elicitation",
			raw:  `{"harness_pool":{"enableAcpElicitation":true}}`,
		},
		{
			name: "invalid negative ttl below -1",
			raw:  `{"harness_pool":{"idle_harness_ttl_seconds":-2}}`,
		},
		{
			name: "invalid negative max processes below -1",
			raw:  `{"harness_pool":{"max_live_harness_processes":-5}}`,
		},
		{
			name: "zero max sessions per acp process",
			raw:  `{"harness_pool":{"max_sessions_per_acp_process":0}}`,
		},
		{
			name: "excessive max sessions per acp process",
			raw:  `{"harness_pool":{"max_sessions_per_acp_process":999}}`,
		},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(mgr.Paths().SettingsFile, []byte(tc.raw), 0o600); err != nil {
				t.Fatal(err)
			}
			_, err := mgr.Settings(ctx)
			if !errors.Is(err, contracts.ErrConfigInvalid) {
				t.Fatalf("expected ErrConfigInvalid for %s, got %v", tc.name, err)
			}
		})
	}
}
