package external_test

import (
	"context"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/external"
	"github.com/VerdorAI/VerdorDaemon/internal/supervisor"
)

// TestBug0206_ACPProfileDriverPromptImageWarmupAndProbeCacheRefresh 验证 BUG 0206：
//  1. 握手前静态 Probe 返回 PROMPT_IMAGE_CAPABILITY_UNSPECIFIED；
//  2. Warmup 握手实测 promptCapabilities.image 后在 WarmupResult.Capabilities 返回权威三态，
//     并仅失效 Registry.probeCache 使后续 ListHarnesses(forceProbe=false) 立即呈现最新能力；
//  3. Open 会话建会同样将实测 PromptImageCapability 写入 Session.Capabilities() 并刷新观测态。
func TestBug0206_ACPProfileDriverPromptImageWarmupAndProbeCacheRefresh(t *testing.T) {
	cases := []struct {
		name         string
		providerID   string
		promptImage  string
		wantCap      corev1.PromptImageCapability
	}{
		{
			name:        "opencode_advertises_image_true",
			providerID:  "opencode",
			promptImage: "1",
			wantCap:     corev1.PromptImageCapability_PROMPT_IMAGE_CAPABILITY_SUPPORTED,
		},
		{
			name:        "text_only_acp_advertises_image_false",
			providerID:  "custom:text-only-acp",
			promptImage: "0",
			wantCap:     corev1.PromptImageCapability_PROMPT_IMAGE_CAPABILITY_UNSUPPORTED,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("VERDOR_MOCK_ACP_PROMPT_IMAGE", tc.promptImage)

			scriptPath := createMockWrapperScript(t, "acp")
			sup, supErr := supervisor.NewProcessSupervisor(t.TempDir(), "bug-0206")
			if supErr != nil {
				t.Fatalf("NewProcessSupervisor: %v", supErr)
			}
			sup.SetGracePeriod(200 * time.Millisecond)
			defer func() { _ = sup.KillAll() }()

			var drv *external.ACPProfileDriver
			if tc.providerID == "opencode" {
				profile, ok := external.LookupCuratedACPProfile("opencode")
				if !ok {
					t.Fatalf("expected curated opencode profile")
				}
				profile.BinaryCandidates = []string{scriptPath}
				profile.ACPArgs = nil
				drv = external.NewACPProfileDriver(profile, t.TempDir())
			} else {
				drv = external.NewCustomACPProfileDriver("text-only-acp", contracts.CustomACPProviderSpec{
					DisplayName: "Text Only ACP",
					Command:     scriptPath,
				}, t.TempDir())
			}
			defer func() { _ = drv.ClosePool(context.Background()) }()

			reg := harness.NewRegistry(harness.DriverDeps{Supervisor: sup})
			reg.Register(drv)

			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()

			// 1. 首次静态探测尚未握手：必须保持 UNSPECIFIED（同时填入 probeCache）。
			beforeList, err := reg.ListHarnesses(ctx, false)
			if err != nil || len(beforeList) != 1 {
				t.Fatalf("ListHarnesses(before) = (%+v, %v)", beforeList, err)
			}
			if got := beforeList[0].GetCapabilities().GetPromptImageCapability(); got != corev1.PromptImageCapability_PROMPT_IMAGE_CAPABILITY_UNSPECIFIED {
				t.Fatalf("initial probe PromptImageCapability = %v, want UNSPECIFIED", got)
			}

			// 2. Warmup 握手：结果直接携带实测 Capabilities，且立即刷新 probeCache。
			warmRes, err := reg.WarmupHarnessByProvider(ctx, tc.providerID, corev1.HarnessKind_HARNESS_KIND_ACP, nil, true)
			if err != nil {
				t.Fatalf("WarmupHarnessByProvider err = %v", err)
			}
			if warmRes == nil || !warmRes.Ready {
				t.Fatalf("WarmupHarnessByProvider not ready: %+v", warmRes)
			}
			if got := warmRes.Capabilities.GetPromptImageCapability(); got != tc.wantCap {
				t.Fatalf("WarmupResult.Capabilities.PromptImageCapability = %v, want %v", got, tc.wantCap)
			}

			// 3. forceProbe=false 也应读到刷新后的实测值（而非永久卡在冷启动 UNSPECIFIED 缓存）。
			afterWarmList, err := reg.ListHarnesses(ctx, false)
			if err != nil || len(afterWarmList) != 1 {
				t.Fatalf("ListHarnesses(after warmup) = (%+v, %v)", afterWarmList, err)
			}
			if got := afterWarmList[0].GetCapabilities().GetPromptImageCapability(); got != tc.wantCap {
				t.Fatalf("ListHarnesses(after warmup, cached) PromptImageCapability = %v, want %v", got, tc.wantCap)
			}

			// 4. OpenSession 建会同样写入 Session.Capabilities()。
			wsDir := t.TempDir()
			sess, err := reg.OpenSession(ctx, contracts.OpenSessionOptions{
				SessionID:     "sess-bug-0206-" + tc.name,
				ProviderID:    tc.providerID,
				HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
				WorkspaceRoot: wsDir,
				EffectiveCWD:  wsDir,
			})
			if err != nil {
				t.Fatalf("OpenSession err = %v", err)
			}
			defer func() { _ = sess.Close(context.Background()) }()

			if got := sess.Capabilities().GetPromptImageCapability(); got != tc.wantCap {
				t.Fatalf("Session.Capabilities().PromptImageCapability = %v, want %v", got, tc.wantCap)
			}

			// 5. P1-3：InvalidateProvider / InvalidatePool 必须复位旧二进制观测值，防止改配置或升级后残留过时能力。
			reg.InvalidateProvider(tc.providerID)
			afterInvList, err := reg.ListHarnesses(ctx, false)
			if err != nil || len(afterInvList) != 1 {
				t.Fatalf("ListHarnesses(after invalidate) = (%+v, %v)", afterInvList, err)
			}
			if got := afterInvList[0].GetCapabilities().GetPromptImageCapability(); got != corev1.PromptImageCapability_PROMPT_IMAGE_CAPABILITY_UNSPECIFIED {
				t.Fatalf("PromptImageCapability after InvalidateProvider = %v, want UNSPECIFIED", got)
			}
		})
	}
}

// TestBug0206_ACPDriverWarmupViaPoolPropagatesPromptImageCapability 验证 ACPDriver.Warmup 经 acpMuxPool.WarmupViaPool
// 首次建池与二次复用热连接路径均准确返回实测 PromptImageCapability。
func TestBug0206_ACPDriverWarmupViaPoolPropagatesPromptImageCapability(t *testing.T) {
	t.Setenv("VERDOR_MOCK_ACP_MCP_HTTP", "1")
	t.Setenv("VERDOR_MOCK_ACP_PROMPT_IMAGE", "1")

	scriptPath := createMockWrapperScript(t, "acp")
	sup, err := supervisor.NewProcessSupervisor(t.TempDir(), "bug-0206-pool")
	if err != nil {
		t.Fatalf("NewProcessSupervisor: %v", err)
	}
	sup.SetGracePeriod(200 * time.Millisecond)
	defer func() { _ = sup.KillAll() }()

	drv := external.NewACPDriver()
	defer func() { _ = drv.ClosePool(context.Background()) }()

	cfg := &contracts.HarnessConfigEntry{
		Enabled:    true,
		BinaryPath: scriptPath,
	}
	deps := harness.DriverDeps{Supervisor: sup}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// 首次 WarmupViaPool：拉起热连接并留存池中。
	first, err := drv.Warmup(ctx, cfg, nil, deps)
	if err != nil || first == nil || !first.Ready {
		t.Fatalf("first ACPDriver.Warmup = (%+v, %v)", first, err)
	}
	if got := first.Capabilities.GetPromptImageCapability(); got != corev1.PromptImageCapability_PROMPT_IMAGE_CAPABILITY_SUPPORTED {
		t.Fatalf("first WarmupViaPool PromptImageCapability = %v, want SUPPORTED", got)
	}

	// 二次 WarmupViaPool：直接复用同桶热连接，仍须准确返回 SUPPORTED。
	second, err := drv.Warmup(ctx, cfg, nil, deps)
	if err != nil || second == nil || !second.Ready {
		t.Fatalf("second ACPDriver.Warmup = (%+v, %v)", second, err)
	}
	if got := second.Capabilities.GetPromptImageCapability(); got != corev1.PromptImageCapability_PROMPT_IMAGE_CAPABILITY_SUPPORTED {
		t.Fatalf("second WarmupViaPool PromptImageCapability = %v, want SUPPORTED", got)
	}
}
