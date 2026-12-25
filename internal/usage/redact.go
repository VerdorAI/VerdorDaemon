package usage

import (
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/redact"
	"google.golang.org/protobuf/proto"
)

// ==============================
// 导出凭据脱敏与快照清洗函数
// ==============================

// MaskAccount 将原始账号标识脱敏为适合向客户端展示的掩码文本（design/0056 §三.1）。
// 具体规则统一委托至 [redact.MaskAccount]。
func MaskAccount(raw string) string {
	return redact.MaskAccount(raw)
}

// SanitizeText 清洗状态提示、错误文案或诊断码中的敏感凭据、请求头与完整邮箱（design/0056 §四.4）。
// 具体规则统一委托至 [redact.SanitizeText]。
func SanitizeText(raw string) string {
	return redact.SanitizeText(raw)
}

// SanitizeSnapshot 深拷贝并全面清洗 [corev1.ProviderQuotaSnapshot]，确保零明文凭据进入
// 内存缓存、SQLite `usage_quota_cache`、日志或 gRPC 响应（design/0056 §三.1）。
//
// 当 in 为 nil 时安全返回 nil；不会修改调用方传入的原始结构体。
func SanitizeSnapshot(in *corev1.ProviderQuotaSnapshot) *corev1.ProviderQuotaSnapshot {
	if in == nil {
		return nil
	}
	out, ok := proto.Clone(in).(*corev1.ProviderQuotaSnapshot)
	if !ok || out == nil {
		return nil
	}
	// 优先保留探针脱敏前计算好的合法 32 位小写 hex account_identity_hash；
	// 否则剥离非法值，并在 MaskedAccount 尚未脱敏时先兜底补算再执行掩码脱敏（design/0082）。
	rawHash := strings.ToLower(strings.TrimSpace(out.AccountIdentityHash))
	if contracts.IsValidQuotaAccountIdentityHash(rawHash) {
		out.AccountIdentityHash = rawHash
	} else {
		out.AccountIdentityHash = ""
		if out.MaskedAccount != "" {
			if fallback := contracts.ComputeQuotaAccountIdentityHash(out.ProviderId, out.MaskedAccount); fallback != "" {
				out.AccountIdentityHash = fallback
			}
		}
	}
	if out.MaskedAccount != "" {
		trimmed := strings.TrimSpace(out.MaskedAccount)
		if strings.Contains(trimmed, "***") {
			out.MaskedAccount = SanitizeText(trimmed)
		} else {
			out.MaskedAccount = MaskAccount(trimmed)
		}
	}
	out.StatusMessage = SanitizeText(out.StatusMessage)
	out.DiagnosticCode = SanitizeText(out.DiagnosticCode)
	out.PlanLabel = SanitizeText(out.PlanLabel)
	out.DisplayName = SanitizeText(out.DisplayName)
	out.DataSource = SanitizeText(out.DataSource)
	for _, w := range out.Windows {
		if w == nil {
			continue
		}
		w.Label = SanitizeText(w.Label)
		w.ScopeModel = SanitizeText(w.ScopeModel)
		w.GroupId = SanitizeText(w.GroupId)
		for i, modelID := range w.ApplicableModelIds {
			w.ApplicableModelIds[i] = SanitizeText(modelID)
		}
	}
	return out
}
