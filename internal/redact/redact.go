package redact

import (
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

// ==============================
// 导出常量、选项类型与脱敏函数
// ==============================

// Placeholder 是凭据与密钥片段被清除后的统一占位标记。
const Placeholder = "[REDACTED]"

// Options 控制 [SanitizeTextWithOptions] 的脱敏行为。
type Options struct {
	// MaskHomeDir 为 true 时，将已知宿主用户主目录及常见平台用户目录段替换为 `~`。
	MaskHomeDir bool
	// HomeDirs 为可选显式宿主主目录列表（例如当前用户的真实 HOME 与规范化路径），
	// 仅在 MaskHomeDir 为 true 时生效。
	HomeDirs []string
}

// MaskAccount 将原始账号标识脱敏为适合向客户端展示的掩码文本（design/0056 §三.1）。
//
// 邮箱形态（如 "alice@verdor.dev"）统一掩码为 "a***@verdor.dev"；单字符本地部分掩码为
// "***@domain" 以确保绝不暴露完整邮箱。非邮箱长字符串（超过 6 个字符）仅保留首尾各 2 个字符
// 并在中间填充 "***"；空字符串或纯空白返回 ""。若输入本身携带明文凭据或令牌片段，则先剥离为
// [Placeholder]。
func MaskAccount(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if cleaned, _ := sanitizeSecretsOnly(s); cleaned != s {
		return cleaned
	}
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
	s = SanitizeText(s)
	if strings.Contains(s, "***") || strings.Contains(s, Placeholder) {
		return s
	}
	runes := []rune(s)
	if len(runes) > 6 {
		return string(runes[:2]) + "***" + string(runes[len(runes)-2:])
	}
	return s
}

// SanitizeText 以默认选项清洗状态提示、日志正文或诊断文案中的敏感凭据与完整邮箱。
func SanitizeText(raw string) string {
	cleaned, _ := SanitizeTextWithOptions(raw, Options{})
	return cleaned
}

// SanitizeSecretsWithoutEmail 清洗文本中的敏感凭据与密钥片段，但不对邮箱地址执行脱敏。
//
// 专为终端与后台任务只读日志流设计，避免将 git log 作者邮箱、测试断言或包维护者邮箱误打码；
// 对已脱敏文本严格幂等。
func SanitizeSecretsWithoutEmail(raw string) (string, int) {
	if raw == "" {
		return "", 0
	}
	return sanitizeSecretsOnly(raw)
}

// SanitizeTextWithOptions 清洗文本中的敏感凭据、邮箱地址以及可选的宿主用户目录段，
// 返回清洗后的文本与实际发生改写的脱敏命中次数。对已脱敏文本严格幂等。
func SanitizeTextWithOptions(raw string, opts Options) (string, int) {
	if raw == "" {
		return "", 0
	}
	out, count := sanitizeSecretsOnly(raw)
	out = reEmailAddress.ReplaceAllStringFunc(out, func(match string) string {
		masked := MaskAccount(match)
		if masked != match {
			count++
		}
		return masked
	})
	if opts.MaskHomeDir {
		masked, homeHits := maskHomePaths(out, opts.HomeDirs)
		out = masked
		count += homeHits
	}
	return out, count
}

// ==============================
// 私有正则规则与内部清洗辅助
// ==============================

var (
	// PEM 私钥块整段剥离。
	rePEMPrivateKey = regexp.MustCompile(`-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z0-9 ]*PRIVATE KEY-----`)
	// HTTP 鉴权与 Cookie 请求头整行值剥离。
	reAuthHeader   = regexp.MustCompile(`(?i)\b(?:Authorization|Proxy-Authorization|x-api-key|x-verdor-token)\s*:\s*[^\r\n]+`)
	reCookieHeader = regexp.MustCompile(`(?i)\b(?:Set-)?Cookie\s*:\s*[^\r\n]+`)
	// Bearer / Basic 认证令牌片段。
	reBearerOrBasic = regexp.MustCompile(`(?i)\b(?:Bearer|Basic)\s+[^\s"',;)\]}]+`)
	// URL 内嵌 user:pass@host 或单令牌 token@host 凭据（在单个 URL authority 边界内贪婪匹配至最后一个 @，覆盖密码含 @ 的场景）。
	reURLUserInfo = regexp.MustCompile(`(?i)\b((?:https?|wss?|socks(?:4a?|5h?)?|ssh|ftp|postgres(?:ql)?|mysql|rediss?|mongodb(?:\+srv)?|amqps?)://)([^/\s"'<>?#;,)\]}]+)@`)
	// verdor://hub/pair 魔术链接中的敏感查询参数。
	reVerdorPairParam = regexp.MustCompile(`(?i)(verdor://hub/pair[^\s"'<>]*?[?&](?:code|token|pairing_code)=)([^&\s"'<>]+)`)
	// 通用 URL 查询串敏感参数（仅替换参数值部分，保留键名并显式匹配 [REDACTED] 保障幂等性）。
	reURLQuerySecret = regexp.MustCompile(`(?i)([?&](?:token|access_token|api_key|apikey|key|auth|secret)=)(\[REDACTED\]|[^&\s"'<>#)\]}]+)`)
	// JSON / slog / QueryString / 环境变量中的敏感键值对（显式整体匹配已脱敏的 [REDACTED] 以保障幂等性）。
	reKVSecret = regexp.MustCompile(`(?i)\b(access_token|refresh_token|id_token|api_key|apikey|client_secret|session_token|oauth_token|verdor_mcp_token|mcp_token|password|passwd|secret|webhook_secret|pairing_code|pairingCode|auth_code|authCode|code_verifier|codeVerifier|ticket|private_key|x-verdor-token)("?\s*[:=]\s*"?)(\[REDACTED\]|[^\s"',;&}\]]+)`)
	// 常见云厂商、Hub 与智能体前缀密钥及 JWT。
	reTokenPrefix = regexp.MustCompile(`\bvhub[a-z]?_[A-Za-z0-9._-]{6,}|sk-(?:ant|proj|live|test|svcacct)-[A-Za-z0-9._-]+|\bsk-[A-Za-z0-9._-]{4,}|(?:gh[opusr]_|github_pat_)[A-Za-z0-9_]+|ya29\.[A-Za-z0-9._-]+|AIza[A-Za-z0-9_-]{16,}|\bAKIA[0-9A-Z]{16}\b|\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\b`)
	// 完整邮箱地址（本地部分不含 '*'，跳过已脱敏的 "a***@domain"）。
	reEmailAddress = regexp.MustCompile(`\b[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}\b`)
	// Unix 与 Windows 常见用户目录路径段。
	reUnixHomePath       = regexp.MustCompile(`(?:/Users|/home)/[^/\s"'` + "`" + `\\,;)\]}]+`)
	reWinHomePathEscaped = regexp.MustCompile(`[A-Za-z]:\\\\Users\\\\[^\\\s"'` + "`" + `,;)\]}]+`)
	reWinHomePath        = regexp.MustCompile(`[A-Za-z]:\\Users\\[^\\\s"'` + "`" + `,;)\]}]+`)
)

func replaceWithCount(re *regexp.Regexp, src, repl string) (string, int) {
	hits := 0
	out := re.ReplaceAllStringFunc(src, func(match string) string {
		if match == repl {
			return match
		}
		hits++
		return repl
	})
	return out, hits
}

func sanitizeSecretsOnly(raw string) (string, int) {
	total := 0
	out, n := replaceWithCount(rePEMPrivateKey, raw, Placeholder)
	total += n
	out, n = replaceWithCount(reAuthHeader, out, Placeholder)
	total += n
	out, n = replaceWithCount(reCookieHeader, out, Placeholder)
	total += n
	out, n = replaceWithCount(reBearerOrBasic, out, Placeholder)
	total += n

	out = reURLUserInfo.ReplaceAllStringFunc(out, func(match string) string {
		parts := reURLUserInfo.FindStringSubmatch(match)
		if len(parts) < 3 {
			return match
		}
		userInfo := parts[2]
		if userInfo == "" || userInfo == Placeholder || userInfo == Placeholder+":"+Placeholder {
			return match
		}
		total++
		return parts[1] + Placeholder + "@"
	})

	out = reVerdorPairParam.ReplaceAllStringFunc(out, func(match string) string {
		parts := reVerdorPairParam.FindStringSubmatch(match)
		if len(parts) < 3 || strings.EqualFold(parts[2], Placeholder) {
			return match
		}
		total++
		return parts[1] + Placeholder
	})

	out = reURLQuerySecret.ReplaceAllStringFunc(out, func(match string) string {
		parts := reURLQuerySecret.FindStringSubmatch(match)
		if len(parts) < 3 || strings.EqualFold(parts[2], Placeholder) || parts[2] == "" {
			return match
		}
		total++
		return parts[1] + Placeholder
	})

	out = reKVSecret.ReplaceAllStringFunc(out, func(match string) string {
		parts := reKVSecret.FindStringSubmatch(match)
		if len(parts) < 4 {
			return match
		}
		val := strings.Trim(parts[3], `"`)
		if strings.EqualFold(val, Placeholder) || val == "" {
			return match
		}
		total++
		return parts[1] + parts[2] + Placeholder
	})

	out, n = replaceWithCount(reTokenPrefix, out, Placeholder)
	total += n
	return out, total
}

func maskHomePaths(input string, explicitHomes []string) (string, int) {
	out := input
	total := 0

	// 1. 优先精确替换调用方传入的真实宿主主目录（按长度降序避免前缀截断）。
	candidates := normalizeHomeCandidates(explicitHomes)
	for _, home := range candidates {
		if c := strings.Count(out, home); c > 0 {
			out = strings.ReplaceAll(out, home, "~")
			total += c
		}
		if strings.Contains(home, `\`) {
			escaped := strings.ReplaceAll(home, `\`, `\\`)
			if c := strings.Count(out, escaped); c > 0 {
				out = strings.ReplaceAll(out, escaped, "~")
				total += c
			}
		}
	}

	// 2. 兜底匹配常见平台用户目录段。
	for _, re := range []*regexp.Regexp{reUnixHomePath, reWinHomePathEscaped, reWinHomePath} {
		out = re.ReplaceAllStringFunc(out, func(match string) string {
			total++
			return "~"
		})
	}
	return out, total
}

func normalizeHomeCandidates(rawHomes []string) []string {
	seen := make(map[string]struct{}, len(rawHomes)*2)
	var list []string
	add := func(p string) {
		trimmed := strings.TrimSpace(p)
		trimmed = strings.TrimRight(trimmed, `/\`)
		if len(trimmed) < 3 {
			return
		}
		if _, ok := seen[trimmed]; ok {
			return
		}
		seen[trimmed] = struct{}{}
		list = append(list, trimmed)
	}
	for _, h := range rawHomes {
		add(h)
		if h != "" {
			if resolved, err := filepath.EvalSymlinks(h); err == nil {
				add(resolved)
			}
		}
	}
	sort.Slice(list, func(i, j int) bool {
		return len(list[i]) > len(list[j])
	})
	return list
}
