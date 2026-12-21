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
