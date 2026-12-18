package external

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
)

func newTestGrokDriver(t *testing.T) *ACPProfileDriver {
	t.Helper()
	for _, profile := range curatedACPProfiles {
		if profile.ProviderID == "grok" {
			return NewACPProfileDriver(profile, "")
		}
	}
	t.Fatal("grok profile not found in curatedACPProfiles")
	return nil
}

func writeFakeGrokScript(t *testing.T, billingReply string, authReply string, subReply string) string {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("shell fake grok script skipped on windows")
	}
	dir := t.TempDir()
	scriptPath := filepath.Join(dir, "fake-grok")
	content := `#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"agentCapabilities":{}}}\n'
      ;;
    *'"method":"_x.ai/auth/info"'*)
      printf '{"jsonrpc":"2.0","id":2,%s}\n' '` + authReply + `'
      ;;
    *'"method":"_x.ai/auth/check_subscription"'*)
      printf '{"jsonrpc":"2.0","id":3,%s}\n' '` + subReply + `'
      ;;
    *'"method":"_x.ai/billing"'*)
      printf '{"jsonrpc":"2.0","id":4,%s}\n' '` + billingReply + `'
      exit 0
      ;;
    *'"method":"session/'*|*'"method":"authenticate"'*)
      echo "FORBIDDEN_METHOD" >&2
      exit 99
      ;;
  esac
done
`
	if err := os.WriteFile(scriptPath, []byte(content), 0o700); err != nil {
		t.Fatalf("write fake grok script: %v", err)
	}
	return scriptPath
}

func TestGrokQuota_ShortLivedACPProbe_WeeklyAndExtraUsage(t *testing.T) {
	t.Parallel()

	bin := writeFakeGrokScript(
		t,
		`"result":{"config":{"creditUsagePercent":36.5,"currentPeriod":{"start":"2026-12-14T00:00:00Z","end":"2026-12-21T00:00:00Z"},"monthlyLimit":100,"onDemandCap":50,"onDemandUsed":12.5,"isUnifiedBillingUser":true},"on_demand_enabled":true,"subscription_tier":"supergrok_plus"}`,
		`"result":{"methodId":"grok.com","email":"konata@verdor.dev"}`,
		`"result":{"authenticated":true,"meta":{"subscription_tier_display":"SuperGrok Plus"}}`,
	)

	drv := newTestGrokDriver(t)
	cfg := &contracts.HarnessConfigEntry{
		Enabled:    true,
		BinaryPath: bin,
	}
	snap, err := drv.ProbeQuota(context.Background(), cfg, harness.DriverDeps{})
	if err != nil {
		t.Fatalf("ProbeQuota failed: %v", err)
	}
	if snap.GetProviderId() != "grok" || snap.GetPlanLabel() != "SuperGrok Plus" {
		t.Fatalf("unexpected provider/plan: id=%q plan=%q", snap.GetProviderId(), snap.GetPlanLabel())
	}
	if snap.GetMaskedAccount() != "k***@verdor.dev" {
		t.Fatalf("expected masked email k***@verdor.dev, got %q", snap.GetMaskedAccount())
	}
	if snap.GetAuthState() != corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED ||
		snap.GetSupportKind() != corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN ||
		snap.GetFetchStatus() != corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_OK {
		t.Fatalf("unexpected status: auth=%v support=%v fetch=%v", snap.GetAuthState(), snap.GetSupportKind(), snap.GetFetchStatus())
	}
	if snap.WindowsComplete == nil || !*snap.WindowsComplete {
		t.Fatalf("expected windows_complete=true, got %v", snap.WindowsComplete)
	}
	if len(snap.Windows) != 1 {
		t.Fatalf("expected 1 window, got %d", len(snap.Windows))
	}
	w := snap.Windows[0]
	if w.GetWindowId() != "seven_day" || w.GetWindowDurationMins() != 10080 || w.GetUsedPercent() != 36.5 || w.GetResetsAtUnixMs() <= 0 {
		t.Fatalf("unexpected weekly window: %+v", w)
	}
	if snap.ExtraUsage == nil || !snap.ExtraUsage.GetEnabled() || snap.ExtraUsage.GetUsedAmount() != 12.5 || snap.ExtraUsage.GetLimitAmount() != 50 {
		t.Fatalf("unexpected extra usage: %+v", snap.ExtraUsage)
	}
}

func TestGrokQuota_MonthlyHistoryFallbackAndUnknownReset(t *testing.T) {
	t.Parallel()

	raw := []byte(`{
		"config": {
			"monthlyLimit": 200,
			"currentPeriod": {"start": "2026-12-01", "end": "not-a-date"},
			"history": [{"includedUsed": 50, "totalUsed": 50}]
		},
		"subscription_tier": "premium"
	}`)
	snap := parseGrokBillingSnapshot(
		raw,
		grokAuthInfoPayload{MethodID: "grok.com"},
		grokCheckSubscriptionPayload{},
		"Grok Build",
		"grok",
		1_750_000_000_000,
	)
	if snap == nil {
		t.Fatal("expected valid snapshot from history fallback")
	}
	if snap.GetPlanLabel() != "Premium" {
		t.Fatalf("expected Premium plan label, got %q", snap.GetPlanLabel())
	}
	if len(snap.Windows) != 1 || snap.Windows[0].GetUsedPercent() != 25 || snap.Windows[0].GetResetsAtUnixMs() != 0 {
		t.Fatalf("unexpected fallback window: %+v", snap.Windows)
	}
}

func TestGrokQuota_AuthRequired_APIKey_AndOldCLIFallback(t *testing.T) {
	t.Parallel()

	t.Run("auth required without api key returns AUTH_EXPIRED", func(t *testing.T) {
		bin := writeFakeGrokScript(
			t,
			`"error":{"code":-32000,"message":"Authentication required","data":"Billing data requires auth with grok.com."}`,
			`"result":{"methodId":"xai.api_key"}`,
			`"result":{"authenticated":false,"meta":null}`,
		)
		drv := newTestGrokDriver(t)
		snap, err := drv.ProbeQuota(context.Background(), &contracts.HarnessConfigEntry{Enabled: true, BinaryPath: bin}, harness.DriverDeps{})
		if err != nil {
			t.Fatalf("ProbeQuota err: %v", err)
		}
		if snap.GetAuthState() != corev1.HarnessAuthState_HARNESS_AUTH_STATE_REQUIRED ||
			snap.GetFetchStatus() != corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_AUTH_EXPIRED {
			t.Fatalf("expected AUTH_EXPIRED/REQUIRED, got auth=%v fetch=%v", snap.GetAuthState(), snap.GetFetchStatus())
		}
	})

	t.Run("auth required with XAI_API_KEY returns PAY_AS_YOU_GO", func(t *testing.T) {
		bin := writeFakeGrokScript(
			t,
			`"error":{"code":-32000,"message":"Authentication required"}`,
			`"result":{"methodId":"xai.api_key"}`,
			`"result":{"authenticated":false,"meta":null}`,
		)
		drv := newTestGrokDriver(t)
		snap, err := drv.ProbeQuota(context.Background(), &contracts.HarnessConfigEntry{
			Enabled:    true,
			BinaryPath: bin,
			Options:    map[string]string{"env.XAI_API_KEY": "xai-test-only-placeholder"},
		}, harness.DriverDeps{})
		if err != nil {
			t.Fatalf("ProbeQuota err: %v", err)
		}
		if snap.GetSupportKind() != corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_PAY_AS_YOU_GO || snap.GetPlanLabel() != "API Key" {
			t.Fatalf("expected PAY_AS_YOU_GO/API Key, got support=%v plan=%q", snap.GetSupportKind(), snap.GetPlanLabel())
		}
	})

	t.Run("wrapped object prepaidBalance {val:0} and USAGE_PERIOD_TYPE_WEEKLY", func(t *testing.T) {
		raw := []byte(`{
			"config": {
				"creditUsagePercent": 24.0,
				"currentPeriod": {
					"type": "USAGE_PERIOD_TYPE_WEEKLY",
					"start": "2026-12-12T03:37:09.209+00:00",
					"end": "2026-12-19T03:37:09.209+00:00"
				},
				"prepaidBalance": {"val": 0},
				"isUnifiedBillingUser": true,
				"billingPeriodStart": "2026-12-12T03:37:09.209+00:00",
				"billingPeriodEnd": "2026-12-19T03:37:09.209+00:00"
			}
		}`)
		snap := parseGrokBillingSnapshot(
			raw,
			grokAuthInfoPayload{MethodID: "cached_token", Email: "konata@verdor.dev"},
			grokCheckSubscriptionPayload{
				Authenticated: true,
				Meta: &struct {
					SubscriptionTier        string `json:"subscription_tier"`
					SubscriptionTierCamel   string `json:"subscriptionTier"`
					SubscriptionTierDisplay string `json:"subscription_tier_display"`
					Tier                    string `json:"tier"`
					Plan                    string `json:"plan"`
				}{SubscriptionTier: "supergrok"},
			},
			"Grok Build",
			"grok",
			1_750_000_000_000,
		)
		if snap == nil || snap.GetPlanLabel() != "SuperGrok" || len(snap.Windows) != 1 {
			t.Fatalf("expected valid SuperGrok weekly snapshot, got %+v", snap)
		}
		if snap.Windows[0].GetWindowId() != "seven_day" || snap.Windows[0].GetUsedPercent() != 24 || snap.Windows[0].GetResetsAtUnixMs() <= 0 {
			t.Fatalf("unexpected weekly window: %+v", snap.Windows[0])
		}
	})

	t.Run("old CLI -32601 degrades honestly to LOCAL_ONLY", func(t *testing.T) {
		bin := writeFakeGrokScript(
			t,
			`"error":{"code":-32601,"message":"Method not found","data":"unknown ACP extension method: x.ai/billing"}`,
			`"result":{"methodId":"grok.com"}`,
			`"result":{"authenticated":true,"meta":null}`,
		)
		drv := newTestGrokDriver(t)
		snap, err := drv.ProbeQuota(context.Background(), &contracts.HarnessConfigEntry{Enabled: true, BinaryPath: bin}, harness.DriverDeps{})
		if err != nil {
			t.Fatalf("ProbeQuota err: %v", err)
		}
		if snap.GetSupportKind() != corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LOCAL_ONLY {
			t.Fatalf("expected LOCAL_ONLY fallback, got %v", snap.GetSupportKind())
		}
	})
}
