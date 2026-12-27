package redact

import (
	"strings"
	"testing"
)

func TestSanitizeTextWithOptions_SecretsAndIdempotency(t *testing.T) {
	t.Parallel()

	raw := strings.Join([]string{
		"Authorization: Bearer sk-ant-oat01-SECRET123",
		"Cookie: session=topsecret_cookie",
		"hub relay token=vhubn_abc1234567890xyz",
		"pair=verdor://hub/pair?hub=https://hub.verdor.dev&code=PAIR999888&name=mac",
		"proxy=https://alice:superpass@proxy.internal:8080/api",
		"jwt=eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.abcDEF1234567890",
		"aws=AKIAIOSFODNN7EXAMPLE",
		"-----BEGIN PRIVATE KEY-----\nMIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC\n-----END PRIVATE KEY-----",
		"email=alice.smith@company.com access_token=tok_secret_1 refresh_token=tok_secret_2",
		"path=/Users/xiaolfeng/.verdor/daemon/logs/daemon.log win=C:\\Users\\xiaolfeng\\.verdor\\daemon.log",
	}, "\n")

	cleaned, hits := SanitizeTextWithOptions(raw, Options{
		MaskHomeDir: true,
		HomeDirs:    []string{"/Users/xiaolfeng"},
	})
	if hits == 0 {
		t.Fatal("expected positive redaction hit count")
	}

	forbidden := []string{
		"SECRET123",
		"topsecret_cookie",
		"vhubn_abc1234567890xyz",
		"PAIR999888",
		"superpass",
		"eyJhbGciOiJIUzI1NiJ9",
		"AKIAIOSFODNN7EXAMPLE",
		"MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC",
		"alice.smith@company.com",
		"tok_secret_1",
		"tok_secret_2",
		"/Users/xiaolfeng",
		`C:\Users\xiaolfeng`,
	}
	for _, secret := range forbidden {
		if strings.Contains(cleaned, secret) {
			t.Fatalf("SanitizeTextWithOptions leaked %q in:\n%s", secret, cleaned)
		}
	}

	if !strings.Contains(cleaned, "a***@company.com") {
		t.Fatalf("expected masked email in cleaned output:\n%s", cleaned)
	}
	if !strings.Contains(cleaned, "~/.verdor/daemon/logs/daemon.log") {
		t.Fatalf("expected masked unix home path in cleaned output:\n%s", cleaned)
	}
	if !strings.Contains(cleaned, `~\.verdor\daemon.log`) {
		t.Fatalf("expected masked windows home path in cleaned output:\n%s", cleaned)
	}

	// 二次清洗必须完全幂等且不再累加命中次数。
	again, secondHits := SanitizeTextWithOptions(cleaned, Options{
		MaskHomeDir: true,
		HomeDirs:    []string{"/Users/xiaolfeng"},
	})
	if again != cleaned {
		t.Fatalf("SanitizeTextWithOptions not idempotent:\nfirst:\n%s\nsecond:\n%s", cleaned, again)
	}
	if secondHits != 0 {
		t.Fatalf("expected 0 hits on second pass, got %d", secondHits)
	}
}

func TestSanitizeSecretsWithoutEmail_MasksMCPTokenAndPreservesEmail(t *testing.T) {
	t.Parallel()

	raw := strings.Join([]string{
		"Author: Alice <author@example.com>",
		"export VERDOR_MCP_TOKEN=mcp_secret_token_998877",
		"export ALL_PROXY=socks4a://secret_token_only@127.0.0.1:1080",
		"export HTTP_PROXY=http://vprx:deadbeef01234567@127.0.0.1:54321",
		"mcp_token=inner_secret_4455",
		"Authorization: Bearer top_secret_bearer_123",
	}, "\n")

	cleaned, hits := SanitizeSecretsWithoutEmail(raw)
	if hits < 5 {
		t.Fatalf("expected at least 5 redaction hits, got %d in:\n%s", hits, cleaned)
	}
	if !strings.Contains(cleaned, "author@example.com") {
		t.Fatalf("expected email to be preserved verbatim, got:\n%s", cleaned)
	}
	for _, secret := range []string{"mcp_secret_token_998877", "inner_secret_4455", "top_secret_bearer_123", "secret_token_only", "deadbeef01234567"} {
		if strings.Contains(cleaned, secret) {
			t.Fatalf("SanitizeSecretsWithoutEmail leaked %q in:\n%s", secret, cleaned)
		}
	}
	if !strings.Contains(cleaned, "VERDOR_MCP_TOKEN=[REDACTED]") || !strings.Contains(cleaned, "mcp_token=[REDACTED]") {
		t.Fatalf("expected KV secret placeholders in:\n%s", cleaned)
	}

	again, secondHits := SanitizeSecretsWithoutEmail(cleaned)
	if again != cleaned || secondHits != 0 {
		t.Fatalf("expected idempotent second pass (hits=0), got hits=%d out=%q", secondHits, again)
	}
}

func TestSanitizeURLUserInfo_PasswordWithAtSignAndMultipleURLs(t *testing.T) {
	t.Parallel()

	raw := strings.Join([]string{
		"proxy=http://alice:P@ssw0rd!@proxy.corp:8080/v1",
		"pair=http://u:p@a@h1:8080 and https://u2:p2@h2:443/path",
		"socks=socks5://u:p@@1@127.0.0.1:1080",
		"plain=http://proxy.corp:8080/v1 mail=bob@example.com",
	}, "\n")

	cleaned, hits := SanitizeSecretsWithoutEmail(raw)
	if hits < 4 {
		t.Fatalf("expected at least 4 URL userinfo hits, got %d in:\n%s", hits, cleaned)
	}
	for _, leaked := range []string{"P@ssw0rd!", "ssw0rd!", "u:p@a", "p@a", "u2:p2", "p@@1"} {
		if strings.Contains(cleaned, leaked) {
			t.Fatalf("URL userinfo redaction leaked %q in:\n%s", leaked, cleaned)
		}
	}
	for _, want := range []string{
		"proxy=http://[REDACTED]@proxy.corp:8080/v1",
		"pair=http://[REDACTED]@h1:8080 and https://[REDACTED]@h2:443/path",
		"socks=socks5://[REDACTED]@127.0.0.1:1080",
		"plain=http://proxy.corp:8080/v1 mail=bob@example.com",
	} {
		if !strings.Contains(cleaned, want) {
			t.Fatalf("expected %q in cleaned output:\n%s", want, cleaned)
		}
	}

	// 二次清洗严格幂等且不再计命中。
	again, secondHits := SanitizeSecretsWithoutEmail(cleaned)
	if again != cleaned || secondHits != 0 {
		t.Fatalf("expected idempotent second pass (hits=0), got hits=%d out=%q", secondHits, again)
	}
}
