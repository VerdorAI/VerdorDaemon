package usage

import (
	"regexp"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"google.golang.org/protobuf/proto"
)

// ==============================
// 导出凭据脱敏与快照清洗函数
// ==============================

// MaskAccount 将原始账号标识脱敏为适合向客户端展示的掩码文本（design/0056 §三.1）。
//
// 邮箱形态（如 "alice@verdor.dev"）统一掩码为 "a***@verdor.dev"；单字符本地部分掩码为
// "***@domain" 以确保绝不暴露完整邮箱。非邮箱长字符串（超过 6 个字符）仅保留首尾各 2 个字符
// 并在中间填充 "***"；空字符串或纯空白返回 ""。若输入本身携带明文凭据或令牌片段，则先剥离为
// "[REDACTED]"。
func MaskAccount(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	// 先剥离显式密钥/令牌，避免将秘密片段的首尾字符误作普通账号保留。
	if cleaned := sanitizeSecretsOnly(s); cleaned != s {
		return cleaned
	}
	// 纯邮箱形态：<local>@<domain>
	if !strings.ContainsAny(s, " \t\r\n") {
		if at := strings.LastIndex(s, "@"); at > 0 && at < len(s)-1 {
			local := s[:at]
			domain := s[at+1:]
			if strings.Contains(local, "***") {
				return local + "@" + domain
			}
			runes := []rune(local)
			if len(runes) <= 1 {
				return "***@" + domain
			}
			return string(runes[0]) + "***@" + domain
		}
	}
	// 含空白或嵌套邮箱的复合文本先执行全文清洗。
	s = SanitizeText(s)
	if strings.Contains(s, "***") || strings.Contains(s, redactedPlaceholder) {
		return s
	}
	runes := []rune(s)
	if len(runes) > 6 {
		return string(runes[:2]) + "***" + string(runes[len(runes)-2:])
	}
	return s
}

// SanitizeText 清洗状态提示、错误文案或诊断码中的敏感凭据、请求头与完整邮箱（design/0056 §四.4）。
//
// 自动剥离 `Authorization`、`x-api-key`、`Cookie`/`Set-Cookie`、`Bearer <token>`、
// `sk-*`/`sk-ant-*`、`gho_*`/`ghu_*`/`ghp_*`/`github_pat_*`、`ya29.*`、JWT、
// `access_token`/`refresh_token` 键值对，并将文本中的完整邮箱替换为 [MaskAccount] 掩码。
// 对已脱敏文本（如 "a***@verdor.dev" 或 "[REDACTED]"）具备幂等性。
func SanitizeText(raw string) string {
	if raw == "" {
		return ""
	}
	out := sanitizeSecretsOnly(raw)
	out = reEmailAddress.ReplaceAllStringFunc(out, MaskAccount)
	return out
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

// ==============================
// 私有正则规则与内部清洗辅助函数
// ==============================

const redactedPlaceholder = "[REDACTED]"

var (
	// HTTP 鉴权与 Cookie 请求头整行剥离。
	reAuthHeader   = regexp.MustCompile(`(?i)\b(?:Authorization|Proxy-Authorization|x-api-key)\s*:\s*[^\r\n]+`)
	reCookieHeader = regexp.MustCompile(`(?i)\b(?:Set-)?Cookie\s*:\s*[^\r\n]+`)
	// Bearer 令牌片段。
	reBearerToken = regexp.MustCompile(`(?i)\bBearer\s+[^\s"',;)\]}]+`)
	// URL 查询参数、表单或 JSON 中的 OAuth / API 凭据键值对。
	reKVSecret = regexp.MustCompile(`(?i)\b(?:access_token|refresh_token|id_token|api_key|client_secret|session_token|oauth_token)\s*[:=]\s*"?[^\s"',;&}\]]+"?`)
	// 常见云厂商与智能体前缀密钥（sk-ant-* / sk-proj-* / sk-* / gho_* / ghu_* / ghp_* / ya29.* / Google API Key / JWT）。
	reTokenPrefix = regexp.MustCompile(`sk-(?:ant|proj|live|test|svcacct)-[A-Za-z0-9._-]+|\bsk-[A-Za-z0-9._-]{4,}|(?:gh[opusr]_|github_pat_)[A-Za-z0-9_]+|ya29\.[A-Za-z0-9._-]+|AIza[A-Za-z0-9_-]{16,}|\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\b`)
	// 完整邮箱地址（本地部分不含 '*'，天然跳过已脱敏的 "a***@domain"）。
	reEmailAddress = regexp.MustCompile(`\b[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}\b`)
)

func sanitizeSecretsOnly(raw string) string {
	out := reAuthHeader.ReplaceAllString(raw, redactedPlaceholder)
	out = reCookieHeader.ReplaceAllString(out, redactedPlaceholder)
	out = reBearerToken.ReplaceAllString(out, redactedPlaceholder)
	out = reKVSecret.ReplaceAllString(out, redactedPlaceholder)
	out = reTokenPrefix.ReplaceAllString(out, redactedPlaceholder)
	return out
}
