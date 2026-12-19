package daemon

import (
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 私有常量与脱敏匹配正则
// ==============================

const (
	// turnNotificationSummaryMaxRunes 通知摘要与安全错误文案的最大 Unicode 字符数（对齐 design/0073）。
	turnNotificationSummaryMaxRunes = 120
)

var (
	reNotificationSecretToken = regexp.MustCompile(
		`(?i)(?:bearer\s+[A-Za-z0-9._~+/=-]{8,}|(?:sk|pk|rk|ghp|gho|ghu|ghs|ghr|glpat|xoxb|xoxp|vhub|vhubn)[_-][A-Za-z0-9._-]{8,}|(?:api[_-]?key|token|secret|password)\s*[:=]\s*["']?[A-Za-z0-9._~+/=-]{6,}["']?)`,
	)
	reNotificationURLUserInfo = regexp.MustCompile(`([a-zA-Z][a-zA-Z0-9+.-]*://)([^/\s@]+)@`)
	reNotificationCodeFence   = regexp.MustCompile("(?s)```.*?```")
	reNotificationMarkdown    = regexp.MustCompile("(?m)^#{1,6}\\s+|^>\\s*|^[-*+]\\s+|\\*\\*|__|`")
	reNotificationMultiSpace  = regexp.MustCompile(`\s+`)
)

// ==============================
// 内部通知摘要生成与安全脱敏工具
// ==============================

// buildTurnNotificationPreview 从回合终态助手消息中提取脱敏且长度受控的首句摘要，
// 用于 SessionChangedNotice.preview_summary（design/0073）。
func buildTurnNotificationPreview(msg *contracts.StoredMessage, maxRunes int) string {
	if msg == nil {
		return ""
	}
	raw := strings.TrimSpace(contracts.RecapText(msg))
	if raw == "" {
		return ""
	}
	cleaned := reNotificationCodeFence.ReplaceAllString(raw, " ")
	cleaned = reNotificationURLUserInfo.ReplaceAllString(cleaned, "$1")
	cleaned = reNotificationSecretToken.ReplaceAllString(cleaned, "[已脱敏]")
	cleaned = reNotificationMarkdown.ReplaceAllString(cleaned, "")
	cleaned = strings.TrimSpace(reNotificationMultiSpace.ReplaceAllString(cleaned, " "))
	if cleaned == "" {
		return ""
	}
	return truncateNotificationRunes(cleaned, maxRunes)
}

// sanitizeTurnNotificationError 从回合失败原因中提炼可展示的安全简短摘要，
// 剥离原始堆栈、凭据与过长技术细节，用于 SessionChangedNotice.error_summary（design/0073）。
func sanitizeTurnNotificationError(raw string, maxRunes int) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	firstLine := trimmed
	if idx := strings.IndexAny(trimmed, "\r\n"); idx >= 0 {
		firstLine = strings.TrimSpace(trimmed[:idx])
	}
	cleaned := reNotificationURLUserInfo.ReplaceAllString(firstLine, "$1")
	cleaned = reNotificationSecretToken.ReplaceAllString(cleaned, "[已脱敏]")
	cleaned = strings.TrimSpace(reNotificationMultiSpace.ReplaceAllString(cleaned, " "))
	if cleaned == "" {
		return ""
	}
	return truncateNotificationRunes(cleaned, maxRunes)
}

func truncateNotificationRunes(s string, maxRunes int) string {
	if maxRunes <= 0 {
		maxRunes = turnNotificationSummaryMaxRunes
	}
	if utf8.RuneCountInString(s) <= maxRunes {
		return s
	}
	runes := []rune(s)
	if maxRunes <= 1 {
		return string(runes[:maxRunes])
	}
	return strings.TrimSpace(string(runes[:maxRunes-1])) + "…"
}
