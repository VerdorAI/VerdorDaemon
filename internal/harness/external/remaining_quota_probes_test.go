package external

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
)

func TestCodexProtocol_SingleSevenDayPrimaryWindowAndOrdinaryUsageDisallowed(t *testing.T) {
	t.Parallel()

	payload := json.RawMessage(`{
		"rateLimits": {
			"limitId": "codex",
			"primary": {
				"usedPercent": 82,
				"windowDurationMins": 10080,
				"resetsAt": 1798100000
			},
			"ordinaryUsageAllowed": false,
			"planType": "plus"
		}
	}`)

	snap := parseCodexRateLimitsSnapshot(payload, "user@verdor.dev", "rpc")
	if snap == nil {
		t.Fatal("expected non-nil snapshot")
	}
	if snap.WindowsComplete == nil || !*snap.WindowsComplete {
		t.Fatalf("expected windows_complete=true for rpc snapshot, got %v", snap.WindowsComplete)
	}
	if len(snap.Windows) != 1 {
		t.Fatalf("expected exactly 1 window, got %d", len(snap.Windows))
	}
	w := snap.Windows[0]
	if w.WindowId != "seven_day" || w.WindowDurationMins != 10080 || w.UsedPercent != 82 || w.Label != "7 天" {
		t.Fatalf("expected 10080m primary mapped to seven_day/7 天, got %+v", w)
	}
	if w.ObservedAtUnixMs <= 0 {
		t.Fatalf("expected positive observed_at_unix_ms, got %d", w.ObservedAtUnixMs)
	}
	if snap.DiagnosticCode != "ORDINARY_USAGE_DISALLOWED" {
		t.Fatalf("expected ORDINARY_USAGE_DISALLOWED diagnostic, got %q", snap.DiagnosticCode)
	}

	patch := parseCodexRateLimitsSnapshot(payload, "", "live_stream")
	if patch == nil || patch.WindowsComplete == nil || *patch.WindowsComplete {
		t.Fatalf("expected live_stream notification to carry windows_complete=false, got %+v", patch)
	}
}

func TestCodexDriver_ColdStartShortLivedQuotaProbeNoTurnCreated(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell mock script test runs on POSIX")
	}

	tmpDir := t.TempDir()
	codexHome := filepath.Join(tmpDir, ".codex")
	if err := os.MkdirAll(codexHome, 0o700); err != nil {
		t.Fatalf("mkdir codex home: %v", err)
	}
	if err := os.WriteFile(filepath.Join(codexHome, "auth.json"), []byte(`{"auth_mode":"chatgpt","tokens":{"access_token":"tok"}}`), 0o600); err != nil {
		t.Fatalf("write auth.json: %v", err)
	}

	logFile := filepath.Join(tmpDir, "methods.log")
	mockBin := filepath.Join(tmpDir, "mock-codex")
	script := `#!/bin/sh
while IFS= read -r line; do
  echo "$line" >> "` + logFile + `"
  case "$line" in
    *'"method":"initialize"'*)
      id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9][0-9]*\).*/\1/p')
      printf '{"jsonrpc":"2.0","id":%s,"result":{"userAgent":"mock-codex"}}\n' "$id"
      ;;
    *'"method":"account/rateLimits/read"'*)
      id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9][0-9]*\).*/\1/p')
      printf '{"jsonrpc":"2.0","id":%s,"result":{"rateLimits":{"limitId":"codex","planType":"plus","primary":{"usedPercent":82,"windowDurationMins":10080,"resetsAt":1798100000}}}}\n' "$id"
      ;;
    *'"method":"account/read"'*)
      id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9][0-9]*\).*/\1/p')
      printf '{"jsonrpc":"2.0","id":%s,"result":{"account":{"type":"chatgpt","email":"cold@verdor.dev","planType":"plus"}}}\n' "$id"
      ;;
  esac
done
`
	if err := os.WriteFile(mockBin, []byte(script), 0o755); err != nil {
		t.Fatalf("write mock codex: %v", err)
	}

	drv := NewCodexDriver()
	defer func() { _ = drv.ClosePool(context.Background()) }()

	t.Setenv("CODEX_HOME", codexHome)
	cfg := &contracts.HarnessConfigEntry{
		Enabled:    true,
		BinaryPath: mockBin,
	}
	deps := harness.DriverDeps{
		Config: &quotaTestConfigManager{homeDir: tmpDir},
	}

	snap, err := drv.ProbeQuota(context.Background(), cfg, deps)
	if err != nil {
		t.Fatalf("ProbeQuota failed: %v", err)
	}
	if snap == nil || snap.FetchStatus != corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_OK {
		t.Fatalf("expected OK snapshot from cold-start probe, got %+v", snap)
	}
	if len(snap.Windows) != 1 || snap.Windows[0].WindowId != "seven_day" || snap.Windows[0].UsedPercent != 82 {
		t.Fatalf("expected single 7d window at 82%% used, got %+v", snap.Windows)
	}
	if snap.PlanLabel != "Plus" || snap.MaskedAccount != "c***@verdor.dev" {
		t.Fatalf("unexpected metadata: plan=%q account=%q", snap.PlanLabel, snap.MaskedAccount)
	}
	if drv.LivePooledProcessCount() != 0 {
		t.Fatalf("expected short-lived probe not to leave pooled processes, got %d", drv.LivePooledProcessCount())
	}

	logBytes, err := os.ReadFile(logFile)
	if err != nil {
		t.Fatalf("read methods log: %v", err)
	}
	logText := string(logBytes)
	if strings.Contains(logText, "thread/start") || strings.Contains(logText, "turn/start") {
		t.Fatalf("cold-start quota probe must never start thread or turn, got log: %s", logText)
	}
}

func TestAntigravityUsageJSON_TwoGroupsFourWindowsAndMissingResetTime(t *testing.T) {
	t.Parallel()

	nowMs := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC).UnixMilli()
	raw := []byte(`{
		"status": "SUCCESS",
		"num_turns": 0,
		"usage": {"total_tokens": 0},
		"command": {
			"name": "usage",
			"data": {
				"plan": "Google AI",
				"groups": [
					{
						"name": "Gemini Models",
						"buckets": [
							{"id": "5h", "window": "5h", "remaining_fraction": 0.72, "reset_time": "2026-12-18T13:08:00Z"},
							{"id": "weekly", "window": "weekly", "remaining_fraction": 0.81, "reset_time": "2026-12-21T12:00:00Z"}
						]
					},
					{
						"name": "Claude and GPT models",
						"buckets": [
							{"id": "5h", "window": "5h", "remaining_fraction": 0.04, "reset_time": "unknown"},
							{"id": "weekly", "window": "weekly", "remaining_fraction": 0.56, "reset_time": null}
						]
					}
				]
			}
		}
	}`)

	snap := parseAntigravityUsageJSON(raw, nowMs)
	if snap == nil {
		t.Fatal("expected non-nil Antigravity snapshot")
	}
	if snap.SupportKind != corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN || snap.FetchStatus != corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_OK {
		t.Fatalf("unexpected support/status: %v / %v", snap.SupportKind, snap.FetchStatus)
	}
	if snap.WindowsComplete == nil || !*snap.WindowsComplete {
		t.Fatalf("expected windows_complete=true, got %v", snap.WindowsComplete)
	}
	if len(snap.Windows) != 4 {
		t.Fatalf("expected 4 distinct windows across 2 groups, got %d", len(snap.Windows))
	}
	if snap.Windows[0].GroupId == snap.Windows[2].GroupId || snap.Windows[0].WindowId == snap.Windows[2].WindowId {
		t.Fatalf("expected isolated group/window IDs across groups: %+v vs %+v", snap.Windows[0], snap.Windows[2])
	}
	if snap.Windows[0].UsedPercent != 28 || snap.Windows[0].WindowDurationMins != 300 || snap.Windows[0].ResetsAtUnixMs <= 0 {
		t.Fatalf("unexpected Gemini 5h window: %+v", snap.Windows[0])
	}
	if snap.Windows[2].UsedPercent != 96 || snap.Windows[2].ResetsAtUnixMs != 0 || len(snap.Windows[2].ApplicableModelIds) != 0 {
		t.Fatalf("unexpected Claude/GPT 5h window: %+v", snap.Windows[2])
	}
}

func TestAntigravityTierCapabilityAndAuthenticateParse(t *testing.T) {
	t.Parallel()

	initRaw := []byte(`{"agentCapabilities":{"_meta":{"antigravity":{"tier":true}}}}`)
	if !antigravitySupportsTierCapability(initRaw) {
		t.Fatal("expected tier capability detected as true")
	}

	authRaw := []byte(`{"_meta":{"antigravity":{"tier":{"name":"Google AI Ultra","id":"g1-ultra-tier","upgradeUri":""}}}}`)
	if got := parseAntigravityTierFromAuthenticate(authRaw); got != "Google AI Ultra" {
		t.Fatalf("expected Google AI Ultra, got %q", got)
	}

	fallbackRaw := []byte(`{"_meta":{"antigravity":{"tier":{"name":"","id":"g1-pro-tier"}}}}`)
	if got := parseAntigravityTierFromAuthenticate(fallbackRaw); got != "Google AI Pro" {
		t.Fatalf("expected Google AI Pro fallback, got %q", got)
	}
}
