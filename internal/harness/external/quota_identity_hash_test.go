package external

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
)

func TestExternalQuotaProbesComputePreRedactionAccountIdentityHash(t *testing.T) {
	// 1. Antigravity: inspectAntigravityObservedIdentity 与 ProbeAccountQuota 脱敏前计算哈希。
	agyHome := t.TempDir()
	gemDir := filepath.Join(agyHome, ".gemini")
	if err := os.MkdirAll(gemDir, 0o700); err != nil {
		t.Fatalf("MkdirAll .gemini: %v", err)
	}
	if err := os.WriteFile(filepath.Join(gemDir, "google_accounts.json"), []byte(`{"active":"alice@verdor.dev"}`), 0o600); err != nil {
		t.Fatalf("write google_accounts.json: %v", err)
	}
	masked, hash := inspectAntigravityObservedIdentity(gemDir)
	wantAgyHash := contracts.ComputeQuotaAccountIdentityHash("antigravity", "alice@verdor.dev")
	if masked != "a***@verdor.dev" || hash != wantAgyHash {
		t.Fatalf("inspectAntigravityObservedIdentity = (%q, %q), want (%q, %q)", masked, hash, "a***@verdor.dev", wantAgyHash)
	}

	// 2. Codex: 本地 auth.json 与实时协议解析均在脱敏前计算哈希。
	codexDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(codexDir, "auth.json"), []byte(`{"auth_mode":"chatgpt","email":"bob@verdor.dev","plan_type":"plus","tokens":{"access_token":"tok"}}`), 0o600); err != nil {
		t.Fatalf("write codex auth.json: %v", err)
	}
	meta := inspectCodexLocalAuthInDir(codexDir)
	wantCodexHash := contracts.ComputeQuotaAccountIdentityHash("codex", "bob@verdor.dev")
	if meta.maskedEmail != "b***@verdor.dev" || meta.identityHash != wantCodexHash {
		t.Fatalf("inspectCodexLocalAuthInDir = (masked=%q, hash=%q), want (b***@verdor.dev, %q)", meta.maskedEmail, meta.identityHash, wantCodexHash)
	}
	codexSnap := parseCodexRateLimitsSnapshot(json.RawMessage(`{"rateLimits":{"primary":{"usedPercent":25,"windowDurationMins":300,"resetsAt":1800000000}}}`), "bob@verdor.dev", "rpc")
	if codexSnap == nil || codexSnap.GetAccountIdentityHash() != wantCodexHash || codexSnap.GetMaskedAccount() != "b***@verdor.dev" {
		t.Fatalf("parseCodexRateLimitsSnapshot mismatch: %+v", codexSnap)
	}

	// 3. Grok: parseGrokBillingSnapshot 在脱敏前计算哈希。
	grokSnap := parseGrokBillingSnapshot(
		json.RawMessage(`{"config":{"creditUsagePercent":40}}`),
		grokAuthInfoPayload{Email: "carol@verdor.dev"},
		grokCheckSubscriptionPayload{},
		"Grok Build",
		"grok",
		time.Now().UnixMilli(),
	)
	wantGrokHash := contracts.ComputeQuotaAccountIdentityHash("grok", "carol@verdor.dev")
	if grokSnap == nil || grokSnap.GetAccountIdentityHash() != wantGrokHash || grokSnap.GetMaskedAccount() != "c***@verdor.dev" {
		t.Fatalf("parseGrokBillingSnapshot mismatch: %+v", grokSnap)
	}

	// 4. Claude Code: ProbeAccountQuota (OAuth JSON 含 email) 与 claudeSession 实时限流帧均写入脱敏前哈希。
	origURL := claudeOAuthUsageURL
	origKeychain := claudeKeychainReader
	defer func() {
		claudeOAuthUsageURL = origURL
		claudeKeychainReader = origKeychain
	}()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"five_hour":{"utilization":30,"resets_at":"2026-12-26T00:00:00Z"}}`))
	}))
	defer srv.Close()
	claudeOAuthUsageURL = srv.URL
	claudeKeychainReader = func(_ context.Context) ([]byte, error) {
		return []byte(`{"claudeAiOauth":{"accessToken":"tok-claude","subscriptionType":"pro","email":"dave@verdor.dev"}}`), nil
	}
	claudeDrv := NewClaudeCodeDriver()
	claudeSnap, err := claudeDrv.ProbeAccountQuota(context.Background(), nil, nil, harness.DriverDeps{})
	wantClaudeHash := contracts.ComputeQuotaAccountIdentityHash("claude-code", "dave@verdor.dev")
	if err != nil || claudeSnap == nil {
		t.Fatalf("Claude ProbeAccountQuota failed: %v", err)
	}
	if claudeSnap.GetAccountIdentityHash() != wantClaudeHash || claudeSnap.GetMaskedAccount() != "d***@verdor.dev" {
		t.Fatalf("Claude ProbeAccountQuota identity mismatch: hash=%q masked=%q want=(%q, d***@verdor.dev)",
			claudeSnap.GetAccountIdentityHash(), claudeSnap.GetMaskedAccount(), wantClaudeHash)
	}

	// claudeSession.handleRateLimitEventFrame 同步在脱敏前填充 AccountIdentityHash。
	emitter := harness.NewEventEmitter(8)
	defer emitter.Close()
	cs := &claudeSession{
		emitter: emitter,
		initResult: &claudeInitializeResult{
			Account: &claudeAccountInfo{Email: "dave@verdor.dev"},
		},
	}
	cs.handleRateLimitEventFrame([]byte(`{"type":"rate_limit_event","rate_limit_info":{"five_hour":{"utilization":15}}}`))
	select {
	case ev := <-emitter.Events():
		if ev.Kind != contracts.CanonicalEventQuotaObserved || ev.QuotaObserved == nil {
			t.Fatalf("expected QuotaObserved event, got %+v", ev)
		}
		if ev.QuotaObserved.GetAccountIdentityHash() != wantClaudeHash || ev.QuotaObserved.GetMaskedAccount() != "d***@verdor.dev" {
			t.Fatalf("claudeSession rate_limit_event identity mismatch: %+v", ev.QuotaObserved)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for claudeSession QuotaObserved event")
	}
}

var _ = (*corev1.ProviderQuotaSnapshot)(nil)
