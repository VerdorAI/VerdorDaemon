package external

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
)

type quotaTestConfigManager struct {
	contracts.ConfigManager
	homeDir  string
	settings *contracts.SettingsConfig
}

func (m *quotaTestConfigManager) Paths() contracts.Paths {
	return contracts.Paths{
		HomeDir:   m.homeDir,
		DaemonDir: filepath.Join(m.homeDir, ".verdor", "daemon"),
		StateDir:  filepath.Join(m.homeDir, ".verdor", "daemon", "state"),
	}
}

func (m *quotaTestConfigManager) Settings(_ context.Context) (*contracts.SettingsConfig, error) {
	if m.settings == nil {
		return &contracts.SettingsConfig{}, nil
	}
	return m.settings, nil
}

func assertNoSecretLeak(t *testing.T, snap *corev1.ProviderQuotaSnapshot, err error, secrets ...string) {
	t.Helper()
	var serialized string
	if snap != nil {
		raw, mErr := protojson.Marshal(snap)
		if mErr != nil {
			t.Fatalf("protojson.Marshal snapshot: %v", mErr)
		}
		serialized = string(raw) + " " + snap.String()
	}
	errStr := ""
	if err != nil {
		errStr = err.Error()
	}
	for _, secret := range secrets {
		if secret == "" {
			continue
		}
		if strings.Contains(serialized, secret) {
			t.Fatalf("credential leak detected in snapshot: secret %q appeared in %s", secret, serialized)
		}
		if strings.Contains(errStr, secret) {
			t.Fatalf("credential leak detected in error: secret %q appeared in %s", secret, errStr)
		}
	}
}

func TestCodexProtocol_ParseRateLimitsReadAndUpdated(t *testing.T) {
	readPayload := json.RawMessage(`{
		"rateLimits": {
			"limitId": "codex",
			"limitName": "Codex",
			"primary": {
				"usedPercent": 42.5,
				"windowDurationMins": 300,
				"resetsAt": 1797600000
			},
			"secondary": {
				"usedPercent": 19,
				"windowDurationMins": 10080,
				"resetsAt": 1798100000
			},
			"credits": {
				"hasCredits": true,
				"unlimited": false,
				"balance": "12.50"
			},
			"planType": "plus"
		},
		"rateLimitsByLimitId": {
			"codex": {
				"limitId": "codex",
				"primary": {"usedPercent": 42.5, "windowDurationMins": 300, "resetsAt": 1797600000}
			},
			"gpt-5.3-codex-spark": {
				"limitId": "gpt-5.3-codex-spark",
				"limitName": "GPT-5.3 Codex Spark",
				"primary": {"usedPercent": 65, "windowDurationMins": 300, "resetsAt": 1797600000},
				"secondary": {"usedPercent": 22, "windowDurationMins": 10080, "resetsAt": 1798100000}
			}
		}
	}`)

	snap := parseCodexRateLimitsSnapshot(readPayload, "alice@verdor.dev", "rpc")
	if snap == nil {
		t.Fatal("expected non-nil snapshot from account/rateLimits/read payload")
	}
	if snap.ProviderId != "codex" || snap.PlanLabel != "Plus" || snap.DataSource != "rpc" {
		t.Fatalf("unexpected header metadata: provider=%q plan=%q source=%q", snap.ProviderId, snap.PlanLabel, snap.DataSource)
	}
	if snap.MaskedAccount != "a***@verdor.dev" {
		t.Fatalf("expected masked email a***@verdor.dev, got %q", snap.MaskedAccount)
	}
	assertNoSecretLeak(t, snap, nil, "alice@verdor.dev")

	if len(snap.Windows) != 4 {
		t.Fatalf("expected 4 windows (2 primary + 2 spark sub-buckets), got %d: %+v", len(snap.Windows), snap.Windows)
	}
	wFive := snap.Windows[0]
	wSeven := snap.Windows[1]
	if wFive.WindowId != "five_hour" || !wFive.IsPrimary || wFive.UsedPercent != 42.5 || wFive.ResetsAtUnixMs != 1797600000*1000 {
		t.Fatalf("unexpected primary five_hour window: %+v", wFive)
	}
	if wSeven.WindowId != "seven_day" || !wSeven.IsPrimary || wSeven.UsedPercent != 19 || wSeven.WindowDurationMins != 10080 {
		t.Fatalf("unexpected primary seven_day window: %+v", wSeven)
	}
	if snap.Windows[2].IsPrimary || snap.Windows[3].IsPrimary {
		t.Fatalf("expected rateLimitsByLimitId extra buckets to have is_primary=false: %+v %+v", snap.Windows[2], snap.Windows[3])
	}
	if snap.Windows[2].ScopeModel != "GPT-5.3 Codex Spark" || snap.Windows[2].UsedPercent != 65 {
		t.Fatalf("unexpected spark primary bucket: %+v", snap.Windows[2])
	}
	if snap.ExtraUsage == nil || !snap.ExtraUsage.Enabled || snap.ExtraUsage.RemainingCredits != 12.50 {
		t.Fatalf("unexpected credits mapping: %+v", snap.ExtraUsage)
	}

	// 验证 account/rateLimits/updated 通知（snake_case + 毫秒时间戳）与 codexSession 旁路事件发射。
	updatedNotif := json.RawMessage(`{
		"rate_limits": {
			"primary": {"used_percent": 77, "window_duration_mins": 300, "resets_at": 1797600000000},
			"secondary": {"used_percent": 31, "window_duration_mins": 10080, "resets_at": 1798100000000},
			"plan_type": "pro"
		}
	}`)
	sess := newCodexSession(codexSessionConfig{
		SessionID: "sess-quota-codex",
		ThreadID:  "thread-1",
	})
	defer func() { _ = sess.Close(context.Background()) }()

	sess.handleServerNotification("account/rateLimits/updated", updatedNotif)
	select {
	case ev := <-sess.Events():
		if ev.Kind != contracts.CanonicalEventQuotaObserved || ev.QuotaObserved == nil {
			t.Fatalf("expected CanonicalEventQuotaObserved, got %+v", ev)
		}
		if ev.QuotaObserved.PlanLabel != "Pro" || ev.QuotaObserved.DataSource != "live_stream" {
			t.Fatalf("unexpected observed quota metadata: %+v", ev.QuotaObserved)
		}
		if len(ev.QuotaObserved.Windows) != 2 || ev.QuotaObserved.Windows[0].UsedPercent != 77 || ev.QuotaObserved.Windows[0].ResetsAtUnixMs != 1797600000000 {
			t.Fatalf("unexpected observed windows: %+v", ev.QuotaObserved.Windows)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for Codex CanonicalEventQuotaObserved")
	}
}

func TestCodexDriver_ProbeQuota_APIKeyAndLocalAuthNoSecretLeak(t *testing.T) {
	t.Setenv("CODEX_HOME", "")
	t.Setenv("CODEX_API_KEY", "")
	t.Setenv("OPENAI_API_KEY", "sk-proj-SUPERSECRET-CODEX-KEY")

	tmpHome := t.TempDir()
	deps := harness.DriverDeps{Config: &quotaTestConfigManager{homeDir: tmpHome}}
	drv := NewCodexDriver()

	// 1. 纯 API Key 模式 -> PAY_AS_YOU_GO，无伪造窗口，零密钥泄漏。
	snap, err := drv.ProbeQuota(context.Background(), nil, deps)
	if err != nil {
		t.Fatalf("ProbeQuota API key mode failed: %v", err)
	}
	if snap.SupportKind != corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_PAY_AS_YOU_GO ||
		snap.FetchStatus != corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_UNSUPPORTED ||
		snap.PlanLabel != "API Key" || len(snap.Windows) != 0 {
		t.Fatalf("unexpected API key snapshot: %+v", snap)
	}
	assertNoSecretLeak(t, snap, err, "sk-proj-SUPERSECRET-CODEX-KEY")

	// 2. ChatGPT auth.json 存在但无热连接 -> 返回安全脱敏元数据 + UNAVAILABLE，绝不泄漏 token 或原邮箱。
	t.Setenv("OPENAI_API_KEY", "")
	codexDir := filepath.Join(tmpHome, ".codex")
	if err := os.MkdirAll(codexDir, 0o700); err != nil {
		t.Fatalf("mkdir .codex: %v", err)
	}
	jwtPayload := base64.RawURLEncoding.EncodeToString([]byte(`{"email":"bob@verdor.dev","https://api.openai.com/auth":{"chatgpt_plan_type":"plus"}}`))
	fakeJWT := "eyJhbGciOiJSUzI1NiJ9." + jwtPayload + ".fakesig"
	secretAccess := "eyJ-SUPERSECRET-CODEX-ACCESS"
	authJSON := fmt.Sprintf(`{"auth_mode":"chatgpt","tokens":{"access_token":%q,"id_token":%q}}`, secretAccess, fakeJWT)
	if err := os.WriteFile(filepath.Join(codexDir, "auth.json"), []byte(authJSON), 0o600); err != nil {
		t.Fatalf("write auth.json: %v", err)
	}

	// 隔离二进制路径以验证无可用可执行文件时的离线冷启动降级行为（不触达宿主机真实账号）。
	snap2, err := drv.ProbeQuota(context.Background(), &contracts.HarnessConfigEntry{
		Enabled:    true,
		BinaryPath: filepath.Join(tmpHome, "nonexistent-codex-bin"),
	}, deps)
	if err != nil {
		t.Fatalf("ProbeQuota cold chatgpt mode failed: %v", err)
	}
	if snap2.SupportKind != corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN ||
		snap2.FetchStatus != corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_UNAVAILABLE ||
		snap2.PlanLabel != "Plus" || snap2.MaskedAccount != "b***@verdor.dev" {
		t.Fatalf("unexpected cold chatgpt snapshot: %+v", snap2)
	}
	assertNoSecretLeak(t, snap2, err, secretAccess, fakeJWT, "bob@verdor.dev")
}

func TestClaudeProtocol_ParseRateLimitEventAndSessionEmit(t *testing.T) {
	// 1. 嵌套 rate_limit_info 形态（混合 0..1 与 0..100 百分比 + RFC3339 与 unix seconds）。
	rawNested := json.RawMessage(`{
		"type": "rate_limit_event",
		"rate_limit_info": {
			"five_hour": {"utilization": 0.78, "resets_at": "2026-12-13T18:00:00Z"},
			"seven_day": {"utilization": 34, "resets_at": 1797600000},
			"seven_day_sonnet": {"utilization": 0.28, "resets_at": "2026-12-18T00:00:00Z"},
			"seven_day_opus": {"utilization": 12.5, "resets_at": "2026-12-18T00:00:00Z"},
			"extra_usage": {"is_enabled": true, "used_amount": 4.25, "limit_amount": 50.0, "currency": "USD"}
		}
	}`)
	snap := parseClaudeRateLimitEvent(rawNested)
	if snap == nil {
		t.Fatal("expected non-nil snapshot from nested rate_limit_event")
	}
	if len(snap.Windows) != 4 {
		t.Fatalf("expected 4 windows, got %d: %+v", len(snap.Windows), snap.Windows)
	}
	if snap.Windows[0].WindowId != "five_hour" || !snap.Windows[0].IsPrimary || snap.Windows[0].UsedPercent != 78 {
		t.Fatalf("unexpected five_hour window: %+v", snap.Windows[0])
	}
	wantRFC3339Ms, _ := time.Parse(time.RFC3339, "2026-12-13T18:00:00Z")
	if snap.Windows[0].ResetsAtUnixMs != wantRFC3339Ms.UnixMilli() {
		t.Fatalf("five_hour resets_at = %d, want %d", snap.Windows[0].ResetsAtUnixMs, wantRFC3339Ms.UnixMilli())
	}
	if snap.Windows[1].WindowId != "seven_day" || !snap.Windows[1].IsPrimary || snap.Windows[1].UsedPercent != 34 || snap.Windows[1].ResetsAtUnixMs != 1797600000*1000 {
		t.Fatalf("unexpected seven_day window: %+v", snap.Windows[1])
	}
	if snap.Windows[2].WindowId != "seven_day_sonnet" || snap.Windows[2].IsPrimary || snap.Windows[2].UsedPercent != 28 {
		t.Fatalf("unexpected seven_day_sonnet window: %+v", snap.Windows[2])
	}
	if snap.Windows[3].WindowId != "seven_day_opus" || snap.Windows[3].IsPrimary || snap.Windows[3].UsedPercent != 12.5 {
		t.Fatalf("unexpected seven_day_opus window: %+v", snap.Windows[3])
	}
	if snap.ExtraUsage == nil || !snap.ExtraUsage.Enabled || snap.ExtraUsage.UsedAmount != 4.25 || snap.ExtraUsage.LimitAmount != 50.0 {
		t.Fatalf("unexpected extra_usage: %+v", snap.ExtraUsage)
	}

	// 2. 单窗口扁平 rate_limit_info 形态 + claudeSession 被动发射 CanonicalEventQuotaObserved。
	rawSingle := []byte(`{"type":"rate_limit_event","rate_limit_info":{"rateLimitType":"five_hour","utilization":0.91,"resetsAt":1797600000}}`)
	sess := newClaudeSession(nil, claudeLaunchConfig{SessionID: "sess-claude-rl"})
	sess.initResult = &claudeInitializeResult{Account: &claudeAccountInfo{Email: "dev@verdor.dev"}}
	defer func() { _ = sess.Close(context.Background()) }()

	sess.handleInboundLine(rawSingle)
	select {
	case ev := <-sess.Events():
		if ev.Kind != contracts.CanonicalEventQuotaObserved || ev.QuotaObserved == nil {
			t.Fatalf("expected CanonicalEventQuotaObserved, got %+v", ev)
		}
		if ev.QuotaObserved.MaskedAccount != "d***@verdor.dev" {
			t.Fatalf("expected masked email d***@verdor.dev, got %q", ev.QuotaObserved.MaskedAccount)
		}
		if len(ev.QuotaObserved.Windows) != 1 || ev.QuotaObserved.Windows[0].UsedPercent != 91 {
			t.Fatalf("unexpected single-window quota: %+v", ev.QuotaObserved.Windows)
		}
		assertNoSecretLeak(t, ev.QuotaObserved, nil, "dev@verdor.dev")
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for Claude CanonicalEventQuotaObserved")
	}
}

func TestClaudeDriver_ProbeQuota_HTTP200_429_401_SymlinkAndZeroLeak(t *testing.T) {
	const secretToken = "sk-ant-oat01-SUPERSECRET"

	origURL := claudeOAuthUsageURL
	origKeychain := claudeKeychainReader
	origClient := claudeQuotaHTTPClient
	t.Cleanup(func() {
		claudeOAuthUsageURL = origURL
		claudeKeychainReader = origKeychain
		claudeQuotaHTTPClient = origClient
	})

	t.Setenv("ANTHROPIC_API_KEY", "")
	t.Setenv("ANTHROPIC_AUTH_TOKEN", "")
	t.Setenv("CLAUDE_CODE_OAUTH_TOKEN", "")

	// 屏蔽真实 macOS Keychain，确保测试完全隔离宿主机凭据。
	claudeKeychainReader = func(_ context.Context) ([]byte, error) {
		return nil, os.ErrNotExist
	}

	writeCreds := func(homeDir string) {
		t.Helper()
		claudeDir := filepath.Join(homeDir, ".claude")
		if err := os.MkdirAll(claudeDir, 0o700); err != nil {
			t.Fatalf("mkdir .claude: %v", err)
		}
		payload := fmt.Sprintf(`{"claudeAiOauth":{"accessToken":%q,"subscriptionType":"max","rateLimitTier":"default_claude_max_5x"}}`, secretToken)
		if err := os.WriteFile(filepath.Join(claudeDir, ".credentials.json"), []byte(payload), 0o600); err != nil {
			t.Fatalf("write .credentials.json: %v", err)
		}
	}

	drv := NewClaudeCodeDriver()

	t.Run("200 OK with strict zero-credential-leak", func(t *testing.T) {
		tmpHome := t.TempDir()
		writeCreds(tmpHome)

		var gotAuth, gotBeta, gotUA string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotAuth = r.Header.Get("Authorization")
			gotBeta = r.Header.Get("anthropic-beta")
			gotUA = r.Header.Get("User-Agent")
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{
				"five_hour": {"utilization": 42.0, "resets_at": "2026-12-13T20:00:00Z"},
				"seven_day": {"utilization": 18.5, "resets_at": "2026-12-18T00:00:00Z"},
				"seven_day_sonnet": {"utilization": 15.0, "resets_at": "2026-12-18T00:00:00Z"},
				"seven_day_opus": {"utilization": 5.0, "resets_at": "2026-12-18T00:00:00Z"},
				"extra_usage": {"is_enabled": true, "used_amount": 3.5, "limit_amount": 100.0, "currency": "USD"}
			}`))
		}))
		defer srv.Close()

		claudeOAuthUsageURL = srv.URL
		claudeQuotaHTTPClient = srv.Client()

		deps := harness.DriverDeps{Config: &quotaTestConfigManager{homeDir: tmpHome}}
		snap, err := drv.ProbeQuota(context.Background(), nil, deps)
		if err != nil {
			t.Fatalf("ProbeQuota 200 failed: %v", err)
		}
		if gotAuth != "Bearer "+secretToken {
			t.Fatalf("expected Bearer auth header, got %q", gotAuth)
		}
		if gotBeta != claudeOAuthBetaHeader || !strings.HasPrefix(gotUA, "claude-code/") {
			t.Fatalf("unexpected headers: beta=%q ua=%q", gotBeta, gotUA)
		}
		if snap.FetchStatus != corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_OK ||
			snap.DataSource != "oauth_api" ||
			snap.PlanLabel != "Max 5x" ||
			len(snap.Windows) != 4 {
			t.Fatalf("unexpected 200 snapshot: %+v", snap)
		}
		assertNoSecretLeak(t, snap, err, secretToken, srv.URL)
	})

	t.Run("429 Rate Limited respects Retry-After and leaks zero secrets", func(t *testing.T) {
		tmpHome := t.TempDir()
		writeCreds(tmpHome)

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Retry-After", "240")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":"rate_limited","token_echo":"` + secretToken + `"}`))
		}))
		defer srv.Close()

		claudeOAuthUsageURL = srv.URL
		claudeQuotaHTTPClient = srv.Client()

		before := time.Now().UnixMilli()
		deps := harness.DriverDeps{Config: &quotaTestConfigManager{homeDir: tmpHome}}
		snap, err := drv.ProbeQuota(context.Background(), nil, deps)
		if err != nil {
			t.Fatalf("ProbeQuota 429 returned err: %v", err)
		}
		if snap.FetchStatus != corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_RATE_LIMITED ||
			snap.DiagnosticCode != "UPSTREAM_429" ||
			snap.CooldownUntilUnixMs < before+200*1000 {
			t.Fatalf("unexpected 429 snapshot: %+v", snap)
		}
		assertNoSecretLeak(t, snap, err, secretToken, srv.URL)
	})

	t.Run("401 Auth Expired leaks zero secrets", func(t *testing.T) {
		tmpHome := t.TempDir()
		writeCreds(tmpHome)

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"invalid_token","echo":"` + secretToken + `"}`))
		}))
		defer srv.Close()

		claudeOAuthUsageURL = srv.URL
		claudeQuotaHTTPClient = srv.Client()

		deps := harness.DriverDeps{Config: &quotaTestConfigManager{homeDir: tmpHome}}
		snap, err := drv.ProbeQuota(context.Background(), nil, deps)
		if err != nil {
			t.Fatalf("ProbeQuota 401 returned err: %v", err)
		}
		if snap.FetchStatus != corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_AUTH_EXPIRED ||
			snap.DiagnosticCode != "AUTH_EXPIRED" {
			t.Fatalf("unexpected 401 snapshot: %+v", snap)
		}
		assertNoSecretLeak(t, snap, err, secretToken, srv.URL)
	})

	t.Run("Symlink rejection on .credentials.json", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("symlink creation requires elevated privilege on Windows")
		}
		tmpHome := t.TempDir()
		outsideDir := t.TempDir()
		realTarget := filepath.Join(outsideDir, "real-creds.json")
		payload := fmt.Sprintf(`{"claudeAiOauth":{"accessToken":%q}}`, secretToken)
		if err := os.WriteFile(realTarget, []byte(payload), 0o600); err != nil {
			t.Fatalf("write realTarget: %v", err)
		}
		claudeDir := filepath.Join(tmpHome, ".claude")
		if err := os.MkdirAll(claudeDir, 0o700); err != nil {
			t.Fatalf("mkdir .claude: %v", err)
		}
		if err := os.Symlink(realTarget, filepath.Join(claudeDir, ".credentials.json")); err != nil {
			t.Fatalf("symlink .credentials.json: %v", err)
		}

		var hits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			hits.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()

		claudeOAuthUsageURL = srv.URL
		claudeQuotaHTTPClient = srv.Client()

		deps := harness.DriverDeps{Config: &quotaTestConfigManager{homeDir: tmpHome}}
		snap, err := drv.ProbeQuota(context.Background(), nil, deps)
		if err != nil {
			t.Fatalf("ProbeQuota symlink returned err: %v", err)
		}
		if hits.Load() != 0 {
			t.Fatalf("expected 0 HTTP calls when .credentials.json is symlink, got %d", hits.Load())
		}
		if snap.FetchStatus != corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_AUTH_EXPIRED ||
			snap.DiagnosticCode != "CREDENTIALS_SYMLINK_REJECTED" {
			t.Fatalf("unexpected symlink snapshot: %+v", snap)
		}
		assertNoSecretLeak(t, snap, err, secretToken, srv.URL)
	})

	t.Run("API key only mode returns PAY_AS_YOU_GO", func(t *testing.T) {
		tmpHome := t.TempDir()
		cfg := &contracts.HarnessConfigEntry{
			Enabled: true,
			Options: map[string]string{"env.ANTHROPIC_API_KEY": "sk-ant-api03-SUPERSECRET"},
		}
		deps := harness.DriverDeps{Config: &quotaTestConfigManager{homeDir: tmpHome}}
		snap, err := drv.ProbeQuota(context.Background(), cfg, deps)
		if err != nil {
			t.Fatalf("ProbeQuota API key mode failed: %v", err)
		}
		if snap.SupportKind != corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_PAY_AS_YOU_GO ||
			snap.PlanLabel != "API Key" ||
			len(snap.Windows) != 0 {
			t.Fatalf("unexpected API key snapshot: %+v", snap)
		}
		assertNoSecretLeak(t, snap, err, "sk-ant-api03-SUPERSECRET")
	})
}

func TestAntigravityGeminiCopilot_HonestProbeQuota(t *testing.T) {
	t.Setenv("ANTIGRAVITY_API_KEY", "")
	t.Setenv("GEMINI_API_KEY", "")
	t.Setenv("GOOGLE_API_KEY", "")
	t.Setenv("GH_TOKEN", "")
	t.Setenv("GITHUB_TOKEN", "")
	t.Setenv("COPILOT_GITHUB_TOKEN", "")

	tmpHome := t.TempDir()
	deps := harness.DriverDeps{Config: &quotaTestConfigManager{homeDir: tmpHome}}

	// Antigravity: API key mode vs local-only mode.
	agy := NewAntigravityDriver()
	agyAPI, err := agy.ProbeQuota(context.Background(), &contracts.HarnessConfigEntry{
		Enabled: true,
		Options: map[string]string{"env.GEMINI_API_KEY": "AIza-SUPERSECRET"},
	}, deps)
	if err != nil || agyAPI.SupportKind != corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_PAY_AS_YOU_GO || len(agyAPI.Windows) != 0 {
		t.Fatalf("unexpected antigravity API key snapshot: snap=%+v err=%v", agyAPI, err)
	}
	assertNoSecretLeak(t, agyAPI, err, "AIza-SUPERSECRET")

	// 隔离二进制路径以验证旧版或无 agy 可执行文件时的纯本地降级行为（不触达宿主机真实账号）。
	agyLocal, err := agy.ProbeQuota(context.Background(), &contracts.HarnessConfigEntry{
		Enabled:    true,
		BinaryPath: filepath.Join(tmpHome, "nonexistent-agy-bin"),
	}, deps)
	if err != nil || agyLocal.SupportKind != corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LOCAL_ONLY || len(agyLocal.Windows) != 0 {
		t.Fatalf("unexpected antigravity local snapshot: snap=%+v err=%v", agyLocal, err)
	}

	// Gemini CLI ACP driver: API key mode vs local-only.
	geminiProfile, ok := LookupCuratedACPProfile("gemini")
	if !ok {
		t.Fatal("gemini profile missing from curated catalog")
	}
	geminiDrv := NewACPProfileDriver(geminiProfile, "")
	gemSnap, err := geminiDrv.ProbeQuota(context.Background(), nil, deps)
	if err != nil || gemSnap.SupportKind != corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LOCAL_ONLY || len(gemSnap.Windows) != 0 {
		t.Fatalf("unexpected gemini local snapshot: snap=%+v err=%v", gemSnap, err)
	}

	// Copilot ACP driver: local-only, zero fabricated windows.
	copilotProfile, ok := LookupCuratedACPProfile("copilot")
	if !ok {
		t.Fatal("copilot profile missing from curated catalog")
	}
	copilotDrv := NewACPProfileDriver(copilotProfile, "")
	copSnap, err := copilotDrv.ProbeQuota(context.Background(), nil, deps)
	if err != nil || copSnap.SupportKind != corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LOCAL_ONLY || len(copSnap.Windows) != 0 {
		t.Fatalf("unexpected copilot local snapshot: snap=%+v err=%v", copSnap, err)
	}

	// 其余 ACP 助手返回 ErrQuotaUnsupported。
	cursorProfile, ok := LookupCuratedACPProfile("cursor")
	if !ok {
		t.Fatal("cursor profile missing from curated catalog")
	}
	cursorDrv := NewACPProfileDriver(cursorProfile, "")
	if _, err := cursorDrv.ProbeQuota(context.Background(), nil, deps); !errors.Is(err, contracts.ErrQuotaUnsupported) {
		t.Fatalf("expected ErrQuotaUnsupported for cursor ACP driver, got %v", err)
	}
}

type nonQuotaTestDriver struct {
	pid string
}

func (d *nonQuotaTestDriver) Kind() corev1.HarnessKind {
	return corev1.HarnessKind_HARNESS_KIND_PI
}

func (d *nonQuotaTestDriver) ProviderID() string {
	return d.pid
}

func (d *nonQuotaTestDriver) Probe(_ context.Context, _ *contracts.HarnessConfigEntry) *corev1.HarnessInfo {
	return &corev1.HarnessInfo{Id: d.pid, Kind: d.Kind(), Available: true}
}

func (d *nonQuotaTestDriver) Open(_ context.Context, _ contracts.OpenSessionOptions, _ *contracts.HarnessConfigEntry, _ harness.DriverDeps) (contracts.HarnessSession, error) {
	return nil, contracts.ErrUnsupported
}

type stubQuotaTestDriver struct {
	nonQuotaTestDriver
	gotCfg  *contracts.HarnessConfigEntry
	gotDeps harness.DriverDeps
}

func (d *stubQuotaTestDriver) ProbeQuota(_ context.Context, cfg *contracts.HarnessConfigEntry, deps harness.DriverDeps) (*corev1.ProviderQuotaSnapshot, error) {
	d.gotCfg = cfg
	d.gotDeps = deps
	if cfg != nil && cfg.Options != nil {
		// 修改收到的副本，验证注册表进行了深拷贝，不污染原始配置。
		cfg.Options["mutated"] = "yes"
	}
	return &corev1.ProviderQuotaSnapshot{
		SupportKind: corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN,
		FetchStatus: corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_OK,
	}, nil
}

func TestRegistry_ProbeQuota_UnsupportedAndDeepCloneDispatch(t *testing.T) {
	origOpts := map[string]string{"model": "test-model"}
	cfgMgr := &quotaTestConfigManager{
		homeDir: t.TempDir(),
		settings: &contracts.SettingsConfig{
			Harnesses: map[string]contracts.HarnessConfigEntry{
				"quota-stub": {
					Enabled: true,
					Options: origOpts,
				},
			},
		},
	}

	plain := &nonQuotaTestDriver{pid: "pi"}
	quotaDrv := &stubQuotaTestDriver{nonQuotaTestDriver: nonQuotaTestDriver{pid: "quota-stub"}}
	reg := harness.NewRegistry(harness.DriverDeps{Config: cfgMgr}, plain, quotaDrv)

	if _, err := reg.ProbeQuota(context.Background(), "pi"); !errors.Is(err, contracts.ErrQuotaUnsupported) {
		t.Fatalf("expected ErrQuotaUnsupported for non-QuotaProbeDriver, got %v", err)
	}
	if _, err := reg.ProbeQuota(context.Background(), "non-existent"); !errors.Is(err, contracts.ErrQuotaUnsupported) {
		t.Fatalf("expected ErrQuotaUnsupported for unregistered provider, got %v", err)
	}

	snap, err := reg.ProbeQuota(context.Background(), "quota-stub")
	if err != nil {
		t.Fatalf("ProbeQuota on stubQuotaTestDriver failed: %v", err)
	}
	if snap == nil || snap.ProviderId != "quota-stub" || snap.HarnessKind != corev1.HarnessKind_HARNESS_KIND_PI {
		t.Fatalf("expected registry to backfill ProviderId & HarnessKind, got %+v", snap)
	}
	if quotaDrv.gotDeps.Config != cfgMgr {
		t.Fatal("expected DriverDeps.Config to be forwarded")
	}
	if quotaDrv.gotCfg == nil || quotaDrv.gotCfg.Options["model"] != "test-model" {
		t.Fatalf("expected cloned config options, got %+v", quotaDrv.gotCfg)
	}
	if _, leaked := origOpts["mutated"]; leaked {
		t.Fatal("registry did not deep-clone HarnessConfigEntry before calling ProbeQuota")
	}
}
