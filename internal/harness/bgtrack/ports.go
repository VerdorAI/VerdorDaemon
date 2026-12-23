package bgtrack

import (
	"fmt"
	"net/url"
	"regexp"
	"strconv"
	"strings"
)

// ==============================
// 导出 ANSI 清理与本地端口识别
// ==============================

// StripANSI 轻量移除文本中的 ANSI CSI、OSC、DCS/APC/PM 与常见双字节转义控制序列，
// 供标题归一化、本地监听 URL 识别与快照文本匹配使用。
// 当输入不含转义引导字节时直接原样返回，零额外内存分配。
func StripANSI(s string) string {
	if !strings.ContainsAny(s, "\x1b\u009b") {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))

	for i := 0; i < len(s); {
		ch := s[i]
		if ch == '\x1b' {
			i = skipEscapeSequence(s, i)
			continue
		}
		// 兼容 UTF-8 编码的 8-bit C1 CSI（U+009B -> 0xC2 0x9B）。
		if ch == 0xc2 && i+1 < len(s) && s[i+1] == 0x9b {
			i = skipCSISequence(s, i+2)
			continue
		}
		b.WriteByte(ch)
		i++
	}
	return b.String()
}

// DetectLocalURL 从命令输出文本中自动剥离 ANSI 转义码后识别首个合法的本地监听服务 URL（design/0081）。
//
// 支持识别以下安全常见的本地开发服务输出形态：
//
//   - 带协议头的本机地址（`http(s)://localhost:<port>`、`127.0.0.1:<port>`、`[::1]:<port>`、
//     `0.0.0.0:<port>`、`[::]:<port>`）；
//   - 裸本机主机端口对（如 `0.0.0.0:8000`、`127.0.0.1:3000`、`[::1]:8080`、`localhost:5173`）；
//   - 常见服务就绪自然语句（如 `listening on port 3000`、`listening on :5173`、`running on port 8080`）。
//
// 通配绑定地址（`0.0.0.0`、`[::]`、`*`）统一归一化为 `localhost`，仅放行合法端口范围 `1..65535`，
// 严格过滤远端域名、局域网/公网 IP 与越界端口；未命中时返回空字符串。
func DetectLocalURL(text string) string {
	clean := StripANSI(text)
	if strings.TrimSpace(clean) == "" {
		return ""
	}

	// 第一优先级：显式带 http:// 或 https:// 协议头的 URL，保留原始协议（如 https）。
	for _, match := range explicitURLPattern.FindAllString(clean, -1) {
		if normalized := normalizeExplicitLocalURL(match); normalized != "" {
			return normalized
		}
	}

	// 第二优先级：裸本机 host:port 形态（需排除前面紧接字母数字或端口后仍有数字的伪匹配）。
	for _, loc := range bareLocalHostPortPattern.FindAllStringSubmatchIndex(clean, -1) {
		matchStart, matchEnd := loc[0], loc[1]
		if !hasCleanHostPortBoundary(clean, matchStart, matchEnd) {
			continue
		}
		host := clean[loc[2]:loc[3]]
		portStr := clean[loc[4]:loc[5]]
		if normalized := formatLocalURL("http", host, portStr, ""); normalized != "" {
			return normalized
		}
	}

	// 第三优先级：自然语义监听语句（如 "listening on port 3000"、"serving on :8080"）。
	for _, sub := range listeningPhrasePattern.FindAllStringSubmatch(clean, -1) {
		if len(sub) < 2 {
			continue
		}
		if normalized := formatLocalURL("http", "localhost", sub[1], ""); normalized != "" {
			return normalized
		}
	}

	return ""
}

// ==============================
// 私有正则规则与归一化辅助实现
// ==============================

var (
	explicitURLPattern       = regexp.MustCompile(`(?i)\bhttps?://(?:\[[0-9a-fA-F:]+\]|[^\s"'<>)\]]+)[^\s"'<>)\]]*`)
	bareLocalHostPortPattern = regexp.MustCompile(`(?i)(localhost|127\.0\.0\.1|0\.0\.0\.0|\[::1\]|\[::\]):(\d{1,5})`)
	listeningPhrasePattern   = regexp.MustCompile(`(?i)\b(?:listening|serving|running|started|ready|available|bound)\s+(?:on|at|to)\s+(?:(?:http|https)\s+)?(?:port\s+|:)(\d{1,5})\b`)
)

func skipEscapeSequence(s string, start int) int {
	if start+1 >= len(s) {
		return len(s)
	}
	next := s[start+1]
	switch next {
	case '[': // CSI: ESC [ params intermediate final(0x40..0x7E)
		return skipCSISequence(s, start+2)
	case ']': // OSC: ESC ] ... (BEL | ST)
		return skipStringTerminatedSequence(s, start+2, true)
	case 'P', 'X', '^', '_': // DCS / SOS / PM / APC: ESC <ch> ... ST
		return skipStringTerminatedSequence(s, start+2, false)
	case '(', ')', '*', '+', '-', '.', '/': // 字符集指定（3 字节）
		if start+3 <= len(s) {
			return start + 3
		}
		return len(s)
	default: // 普通双字节转义序列
		return start + 2
	}
}

func skipCSISequence(s string, i int) int {
	for i < len(s) {
		c := s[i]
		i++
		if c >= 0x40 && c <= 0x7e {
			return i
		}
	}
	return len(s)
}

func skipStringTerminatedSequence(s string, i int, allowBEL bool) int {
	for i < len(s) {
		if allowBEL && s[i] == '\x07' {
			return i + 1
		}
		if s[i] == '\x1b' && i+1 < len(s) && s[i+1] == '\\' {
			return i + 2
		}
		i++
	}
	return len(s)
}

func normalizeExplicitLocalURL(raw string) string {
	trimmed := strings.TrimRight(raw, ".,;:!?\"'<>)}")
	u, err := url.Parse(trimmed)
	if err != nil {
		return ""
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return ""
	}
	host := u.Hostname()
	portStr := u.Port()
	if host == "" || portStr == "" {
		return ""
	}
	path := u.EscapedPath()
	if path == "/" {
		path = ""
	}
	return formatLocalURL(scheme, host, portStr, path)
}

func hasCleanHostPortBoundary(s string, start, end int) bool {
	if start > 0 {
		prev := s[start-1]
		// 拒绝紧跟在域名/字母数字/点号/连字符后的伪匹配（例如 evil-localhost:3000 或 foo.127.0.0.1:3000）。
		if isWordOrHostChar(prev) {
			return false
		}
		// 若前方紧贴协议分隔符 "://"，说明该片段属于显式 URL（例如已因非法端口被规则一拒绝的 http://localhost:99999），
		// 避免裸主机规则截取其前缀端口产生误报。
		if start >= 3 && s[start-3:start] == "://" {
			return false
		}
	}
	if end < len(s) {
		next := s[end]
		// 端口紧跟数字说明原始端口号超长（如 :99999），必须整段拒绝。
		if next >= '0' && next <= '9' {
			return false
		}
	}
	return true
}

func isWordOrHostChar(c byte) bool {
	return (c >= 'a' && c <= 'z') ||
		(c >= 'A' && c <= 'Z') ||
		(c >= '0' && c <= '9') ||
		c == '.' || c == '_' || c == '-'
}

func formatLocalURL(scheme, rawHost, portStr, path string) string {
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 1 || port > 65535 {
		return ""
	}
	host := normalizeLocalHost(rawHost)
	if host == "" {
		return ""
	}
	return fmt.Sprintf("%s://%s:%d%s", scheme, host, port, path)
}

func normalizeLocalHost(raw string) string {
	h := strings.ToLower(strings.TrimSpace(raw))
	switch h {
	case "localhost", "0.0.0.0", "::", "[::]", "*":
		return "localhost"
	case "127.0.0.1":
		return "127.0.0.1"
	case "::1", "[::1]":
		return "[::1]"
	default:
		return ""
	}
}
