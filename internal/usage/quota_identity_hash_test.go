package usage

import (
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestQuotaAccountIdentityHashSanitizeMergeAndChangeDetection(t *testing.T) {
	t.Parallel()

	// 1. ComputeQuotaAccountIdentityHash 规范化、区分不同账号且拒绝已脱敏文本。
	hAlice := contracts.ComputeQuotaAccountIdentityHash("Codex", "  Alice@Verdor.dev ")
	hAliceLower := contracts.ComputeQuotaAccountIdentityHash("codex", "alice@verdor.dev")
	hAlex := contracts.ComputeQuotaAccountIdentityHash("codex", "alex@verdor.dev")
	if !contracts.IsValidQuotaAccountIdentityHash(hAlice) {
		t.Fatalf("expected valid 32-char lowercase hex hash, got %q", hAlice)
	}
	if hAlice != hAliceLower {
		t.Fatalf("expected case/whitespace normalization to yield identical hash: %q vs %q", hAlice, hAliceLower)
	}
	if hAlice == hAlex {
		t.Fatalf("distinct emails must produce distinct hashes")
	}
	if got := contracts.ComputeQuotaAccountIdentityHash("codex", "a***@verdor.dev"); got != "" {
		t.Fatalf("already-masked email with '*' must return empty hash, got %q", got)
	}
	if got := contracts.ComputeQuotaAccountIdentityHash("codex", "a•••@verdor.dev"); got != "" {
		t.Fatalf("already-masked email with '•' must return empty hash, got %q", got)
	}
	if got := contracts.ComputeQuotaAccountIdentityHash("", "alice@verdor.dev"); got != "" {
		t.Fatalf("empty provider must return empty hash, got %q", got)
	}

	// 2. SanitizeSnapshot：保留合法 32-hex 哈希、在脱敏前兜底补算、剥离非法哈希值。
	rawSnap := &corev1.ProviderQuotaSnapshot{
		ProviderId:    "codex",
		MaskedAccount: "alice@verdor.dev",
	}
	sanitized := SanitizeSnapshot(rawSnap)
	if sanitized.GetAccountIdentityHash() != hAlice {
		t.Fatalf("expected fallback hash %q computed before redaction, got %q", hAlice, sanitized.GetAccountIdentityHash())
	}
	if sanitized.GetMaskedAccount() != "a***@verdor.dev" {
		t.Fatalf("expected masked account a***@verdor.dev, got %q", sanitized.GetMaskedAccount())
	}

	// 已带合法哈希 + 已脱敏 MaskedAccount 时必须原样保留。
	preHashed := SanitizeSnapshot(&corev1.ProviderQuotaSnapshot{
		ProviderId:          "codex",
		MaskedAccount:       "a***@verdor.dev",
		AccountIdentityHash: hAlex,
	})
	if preHashed.GetAccountIdentityHash() != hAlex {
		t.Fatalf("expected valid AccountIdentityHash preserved, got %q", preHashed.GetAccountIdentityHash())
	}

	// 非法哈希（如明文邮箱或长度错误）必须被剥离。
	invalidHash := SanitizeSnapshot(&corev1.ProviderQuotaSnapshot{
		ProviderId:          "codex",
		MaskedAccount:       "a***@verdor.dev",
		AccountIdentityHash: "not-a-valid-32-hex-hash",
	})
	if invalidHash.GetAccountIdentityHash() != "" {
		t.Fatalf("expected invalid AccountIdentityHash stripped, got %q", invalidHash.GetAccountIdentityHash())
	}

	// 3. mergePreservedMeta 必须保留 AccountIdentityHash，防止局部更新丢哈希。
	dst := &corev1.ProviderQuotaSnapshot{ProviderId: "codex"}
	mergePreservedMeta(dst, preHashed)
	if dst.GetAccountIdentityHash() != hAlex || dst.GetMaskedAccount() != "a***@verdor.dev" {
		t.Fatalf("mergePreservedMeta failed to preserve identity metadata: hash=%q masked=%q",
			dst.GetAccountIdentityHash(), dst.GetMaskedAccount())
	}

	// 4. isAccountIdentityChanged：即便两账号脱敏结果同为 a***@verdor.dev，哈希不同也必须判定账号已切换。
	prev := &corev1.ProviderQuotaSnapshot{
		ProviderId:          "codex",
		MaskedAccount:       "a***@verdor.dev",
		AccountIdentityHash: hAlice,
	}
	nextSameMaskDiffAccount := &corev1.ProviderQuotaSnapshot{
		ProviderId:          "codex",
		MaskedAccount:       "a***@verdor.dev",
		AccountIdentityHash: hAlex,
	}
	if !isAccountIdentityChanged(prev, nextSameMaskDiffAccount) {
		t.Fatal("expected isAccountIdentityChanged=true when AccountIdentityHash differs despite identical MaskedAccount")
	}
	nextSameHash := &corev1.ProviderQuotaSnapshot{
		ProviderId:          "codex",
		MaskedAccount:       "a***@verdor.dev",
		AccountIdentityHash: hAlice,
	}
	if isAccountIdentityChanged(prev, nextSameHash) {
		t.Fatal("expected isAccountIdentityChanged=false when AccountIdentityHash matches")
	}

	// 缺少哈希时回退对比 MaskedAccount。
	legacyPrev := &corev1.ProviderQuotaSnapshot{ProviderId: "codex", MaskedAccount: "a***@verdor.dev"}
	legacyNext := &corev1.ProviderQuotaSnapshot{ProviderId: "codex", MaskedAccount: "b***@verdor.dev"}
	if !isAccountIdentityChanged(legacyPrev, legacyNext) {
		t.Fatal("expected fallback MaskedAccount comparison to detect change")
	}
}
