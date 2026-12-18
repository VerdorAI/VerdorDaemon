package project

import (
	"encoding/json"
	"io"
	"os"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"
)

// ==============================
// 私有项目 README 与清单安全读取辅助
// ==============================

const (
	// readmeLimit 限制单次读取项目 README 的最大字节数（design/0067 §3.7）。
	readmeLimit = 4096
	// minReadmeRunes 是触发根目录清单 description 兜底读取的最小正文字符数阈值（design/0067 §3.7）。
	minReadmeRunes = 20
	// manifestFileLimit 限制兜底读取根目录清单文件的最大字节数，防止超大文件耗尽内存。
	manifestFileLimit = 64 * 1024
	// manifestDescLimit 限制单个清单 description 字段输出的最大 UTF-8 字节数（design/0067 §3.7）。
	manifestDescLimit = 512
)

// readmeCandidates 定义项目根目录 README 探测顺序（design/0067 §3.7）。
var readmeCandidates = []string{
	"README.md",
	"readme.md",
	"README.MD",
	"README.mdx",
	"README.txt",
	"README",
}

// repoReadme 在登记项目根目录下经 os.OpenRoot 安全读取首个常规 README 文件，
// 拒绝符号链接与打开前后文件替换；当无 README 或清洗后正文不足 20 个字符时，
// 按序回退读取 package.json、Cargo.toml 或 pyproject.toml 的单个 description 字段（design/0067 §3.7）。
func repoReadme(path string) string {
	dir, err := os.Lstat(path)
	if err != nil || !dir.IsDir() {
		return ""
	}
	root, err := os.OpenRoot(path)
	if err != nil {
		return ""
	}
	defer root.Close()
	actual, err := root.Stat(".")
	if err != nil || !os.SameFile(dir, actual) {
		return ""
	}

	var (
		bestShort string
		seen      []os.FileInfo
	)
	for _, name := range readmeCandidates {
		raw, info, found := readRootRegularFile(root, name, readmeLimit, true)
		if !found {
			continue
		}
		if alreadySeenFile(seen, info) {
			continue
		}
		seen = append(seen, info)
		cleaned := cleanReadme(string(raw))
		if utf8.RuneCountInString(cleaned) >= minReadmeRunes {
			return cleaned
		}
		if bestShort == "" && cleaned != "" {
			bestShort = cleaned
		}
	}

	if fallback := repoManifestDescription(root); fallback != "" {
		return fallback
	}
	return bestShort
}

func alreadySeenFile(seen []os.FileInfo, info os.FileInfo) bool {
	if info == nil {
		return false
	}
	for _, prev := range seen {
		if prev != nil && os.SameFile(prev, info) {
			return true
		}
	}
	return false
}

// readRootRegularFile 在已锁定的 os.Root 中打开指定名称的普通文件，拒绝符号链接与打开前后替换。
// 当 requireCompleteLine 为 true 且文件超出 limit 时，仅保留最后一个换行前的完整行。
func readRootRegularFile(root *os.Root, name string, limit int64, requireCompleteLine bool) ([]byte, os.FileInfo, bool) {
	before, err := root.Lstat(name)
	if err != nil || !before.Mode().IsRegular() {
		return nil, nil, false
	}
	f, err := root.Open(name)
	if err != nil {
		return nil, nil, false
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || !os.SameFile(before, info) {
		return nil, nil, false
	}
	data, err := io.ReadAll(io.LimitReader(f, limit))
	if err != nil {
		return nil, info, true
	}
	if requireCompleteLine && info.Size() > limit {
		// 不发送截断的半行（可能是密钥或跨边界 UTF-8 字符）。
		end := strings.LastIndexByte(string(data), '\n')
		if end < 0 {
			return nil, info, true
		}
		data = data[:end]
	}
	return data, info, true
}

var (
	// 明确凭据前缀与 PEM 私钥头：仅命中该行时丢弃，不误杀包含普通文档词的整篇 README（design/0067 §3.7）。
	secretPrefixLine = regexp.MustCompile(
		`sk-[A-Za-z0-9_-]{16,}` +
			`|gh[pousr]_[A-Za-z0-9]{20,}` +
			`|github_pat_[A-Za-z0-9_]{20,}` +
			`|AKIA[0-9A-Z]{16}` +
			`|AIza[0-9A-Za-z_-]{30,}` +
			`|xox[baprs]-[A-Za-z0-9-]{16,}` +
			`|-----BEGIN (?:[^-\n]* )?PRIVATE KEY-----`,
	)
	// 高置信度凭据赋值行与 Bearer 令牌头：仅丢弃命中的单行。
	secretAssignLine = regexp.MustCompile(
		`(?i)(?:(?:api[_-]?key|private[_-]?key|access[_-]?key|secret(?:[_-]?key)?|password|passwd|bearer|token)\s*[:=]\s*['"]?[A-Za-z0-9_/+=-]{16,}` +
			`|authorization\s*[:=]\s*['"]?bearer\s+[A-Za-z0-9._/+=-]{16,})`,
	)
	pemBeginLine = regexp.MustCompile(`-----BEGIN (?:[^-\n]* )?PRIVATE KEY-----`)
	pemEndLine   = regexp.MustCompile(`-----END (?:[^-\n]* )?PRIVATE KEY-----`)

	// Markdown 与 HTML 清洗模式：先剔除徽章图片与标签，再保留链接锚文本与行内代码文字。
	htmlCommentInline    = regexp.MustCompile(`<!--[\s\S]*?-->`)
	htmlTagPattern       = regexp.MustCompile(`</?[A-Za-z][^>\n]*>|<https?://[^>\s\n]+>`)
	readmeLinkedImage    = regexp.MustCompile(`\[!\[[^][\n]*\]\([^()\n]*\)\]\([^()\n]*\)|\[!\[[^][\n]*\]\[[^][\n]*\]\]\[[^][\n]*\]|\[!\[[^][\n]*\]\([^()\n]*\)\]\[[^][\n]*\]`)
	readmeImage          = regexp.MustCompile(`!\[[^][\n]*\]\([^()\n]*\)|!\[[^][\n]*\]\[[^][\n]*\]`)
	readmeInlineLink     = regexp.MustCompile(`\[([^][\n]+)\]\([^()\n]*\)`)
	readmeRefLink        = regexp.MustCompile(`\[([^][\n]+)\]\[[^][\n]*\]`)
	readmeReferenceDef   = regexp.MustCompile(`^\[[^]]+\]:`)
	readmeBareURL        = regexp.MustCompile(`https?://\S+`)
	readmeHorizontalRule = regexp.MustCompile(`^(?:[-*_]\s*){3,}$|^={3,}$`)
)

func isSensitiveReadmeLine(line string) bool {
	return secretPrefixLine.MatchString(line) || secretAssignLine.MatchString(line)
}

// cleanReadme 清洗 README 原始文本：拒绝二进制与非法 UTF-8，按行丢弃高置信度凭据行与围栏代码块，
// 保留标题与行内代码文字，剔除纯徽章/图片行、HTML 标签、纯分隔线与链接 URL 目标（design/0067 §3.7）。
func cleanReadme(raw string) string {
	raw = strings.TrimPrefix(raw, "\uFEFF")
	if !utf8.ValidString(raw) || strings.ContainsFunc(raw, func(r rune) bool {
		return (unicode.IsControl(r) && r != '\n' && r != '\r' && r != '\t') || unicode.In(r, unicode.Cf, unicode.Zl, unicode.Zp)
	}) {
		return ""
	}

	var (
		lines         []string
		fence         string
		inPrivateKey  bool
		inHTMLComment bool
	)
	for _, line := range strings.Split(raw, "\n") {
		text := strings.TrimSpace(line)

		if inPrivateKey {
			if pemEndLine.MatchString(text) {
				inPrivateKey = false
			}
			continue
		}
		if pemBeginLine.MatchString(text) {
			if !pemEndLine.MatchString(text) {
				inPrivateKey = true
			}
			continue
		}

		if fence != "" {
			if strings.HasPrefix(text, fence) && strings.Trim(text, fence[:1]) == "" {
				fence = ""
			}
			continue
		}
		if strings.HasPrefix(text, "```") || strings.HasPrefix(text, "~~~") {
			ch := text[:1]
			fence = text[:len(text)-len(strings.TrimLeft(text, ch))]
			continue
		}

		if isSensitiveReadmeLine(text) {
			continue
		}

		if inHTMLComment {
			end := strings.Index(text, "-->")
			if end < 0 {
				continue
			}
			text = strings.TrimSpace(text[end+3:])
			inHTMLComment = false
		}
		text = htmlCommentInline.ReplaceAllString(text, " ")
		if start := strings.Index(text, "<!--"); start >= 0 {
			text = strings.TrimSpace(text[:start])
			inHTMLComment = true
		}

		text = strings.TrimSpace(text)
		if text == "" || readmeReferenceDef.MatchString(text) || readmeHorizontalRule.MatchString(text) {
			continue
		}

		for strings.HasPrefix(text, ">") {
			text = strings.TrimSpace(strings.TrimPrefix(text, ">"))
		}
		if strings.HasPrefix(text, "#") {
			text = strings.TrimLeft(text, "#")
			text = strings.TrimRight(text, "# \t")
			text = strings.TrimSpace(text)
		}
		if text == "" || readmeHorizontalRule.MatchString(text) {
			continue
		}

		text = readmeLinkedImage.ReplaceAllString(text, " ")
		text = readmeImage.ReplaceAllString(text, " ")
		text = htmlTagPattern.ReplaceAllString(text, " ")
		text = readmeInlineLink.ReplaceAllString(text, "$1")
		text = readmeRefLink.ReplaceAllString(text, "$1")
		text = readmeBareURL.ReplaceAllString(text, " ")
		text = strings.ReplaceAll(text, "`", "")
		text = strings.Join(strings.Fields(text), " ")

		if text == "" || isSensitiveReadmeLine(text) || !strings.ContainsFunc(text, unicode.IsLetter) {
			continue
		}
		lines = append(lines, text)
	}
	return strings.Join(lines, "\n")
}

// repoManifestDescription 按 package.json -> Cargo.toml -> pyproject.toml 顺序提取单字段 description，
// 复用与 README 相同的 os.OpenRoot 常规文件守卫、敏感行清洗与 512 字节上限。
func repoManifestDescription(root *os.Root) string {
	if raw, _, found := readRootRegularFile(root, "package.json", manifestFileLimit, false); found {
		if desc := sanitizeManifestDescription(extractPackageJSONDescription(raw)); desc != "" {
			return desc
		}
	}
	if raw, _, found := readRootRegularFile(root, "Cargo.toml", manifestFileLimit, false); found {
		if desc := sanitizeManifestDescription(extractTOMLSectionDescription(string(raw), "package")); desc != "" {
			return desc
		}
	}
	if raw, _, found := readRootRegularFile(root, "pyproject.toml", manifestFileLimit, false); found {
		if desc := sanitizeManifestDescription(extractTOMLSectionDescription(string(raw), "project")); desc != "" {
			return desc
		}
	}
	return ""
}

func sanitizeManifestDescription(raw string) string {
	cleaned := cleanReadme(raw)
	if cleaned == "" {
		return ""
	}
	cleaned = strings.Join(strings.Fields(cleaned), " ")
	return truncateUTF8Bytes(cleaned, manifestDescLimit)
}

func extractPackageJSONDescription(raw []byte) string {
	var pkg struct {
		Description string `json:"description"`
	}
	if err := json.Unmarshal(raw, &pkg); err != nil {
		return ""
	}
	return pkg.Description
}

// extractTOMLSectionDescription 从 TOML 文档的指定顶层节（package 或 project）中提取单字段 description。
func extractTOMLSectionDescription(raw, targetSection string) string {
	raw = strings.TrimPrefix(raw, "\uFEFF")
	if !utf8.ValidString(raw) {
		return ""
	}
	inTarget := false
	lines := strings.Split(raw, "\n")
	for i := 0; i < len(lines); i++ {
		trimmed := strings.TrimSpace(lines[i])
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		if strings.HasPrefix(trimmed, "[") {
			header := stripTOMLHeaderComment(trimmed)
			if strings.HasPrefix(header, "[[") || !strings.HasSuffix(header, "]") {
				inTarget = false
				continue
			}
			sec := strings.TrimSpace(header[1 : len(header)-1])
			inTarget = sec == targetSection
			continue
		}
		if !inTarget {
			continue
		}
		eq := strings.IndexByte(trimmed, '=')
		if eq <= 0 {
			continue
		}
		if strings.TrimSpace(trimmed[:eq]) != "description" {
			continue
		}
		valPart := strings.TrimSpace(trimmed[eq+1:])
		if val, ok := parseTOMLStringValue(valPart, lines, &i); ok {
			return val
		}
		return ""
	}
	return ""
}

func stripTOMLHeaderComment(line string) string {
	if idx := strings.IndexByte(line, '#'); idx >= 0 {
		line = line[:idx]
	}
	return strings.TrimSpace(line)
}

func parseTOMLStringValue(valPart string, lines []string, idx *int) (string, bool) {
	switch {
	case strings.HasPrefix(valPart, `"""`):
		rest := valPart[3:]
		return parseTOMLMultiline(rest, `"""`, true, lines, idx)
	case strings.HasPrefix(valPart, `'''`):
		rest := valPart[3:]
		return parseTOMLMultiline(rest, `'''`, false, lines, idx)
	case strings.HasPrefix(valPart, `"`):
		return parseTOMLBasicString(valPart[1:])
	case strings.HasPrefix(valPart, `'`):
		end := strings.IndexByte(valPart[1:], '\'')
		if end < 0 {
			return "", false
		}
		return valPart[1 : 1+end], true
	default:
		return "", false
	}
}

func parseTOMLBasicString(rest string) (string, bool) {
	var b strings.Builder
	escaped := false
	for i := 0; i < len(rest); i++ {
		ch := rest[i]
		if escaped {
			switch ch {
			case '"', '\\':
				b.WriteByte(ch)
			case 'n':
				b.WriteByte('\n')
			case 'r':
				b.WriteByte('\r')
			case 't':
				b.WriteByte('\t')
			default:
				b.WriteByte(ch)
			}
			escaped = false
			continue
		}
		if ch == '\\' {
			escaped = true
			continue
		}
		if ch == '"' {
			return b.String(), true
		}
		b.WriteByte(ch)
	}
	return "", false
}

func parseTOMLMultiline(firstRest, delim string, unescape bool, lines []string, idx *int) (string, bool) {
	if end := strings.Index(firstRest, delim); end >= 0 {
		return decodeTOMLFragment(firstRest[:end], unescape), true
	}
	var parts []string
	if strings.TrimSpace(firstRest) != "" {
		parts = append(parts, firstRest)
	}
	const maxMultilineSpan = 16
	for step := 0; step < maxMultilineSpan && *idx+1 < len(lines); step++ {
		*idx++
		cur := lines[*idx]
		if end := strings.Index(cur, delim); end >= 0 {
			parts = append(parts, cur[:end])
			return decodeTOMLFragment(strings.Join(parts, "\n"), unescape), true
		}
		parts = append(parts, cur)
	}
	return "", false
}

func decodeTOMLFragment(s string, unescape bool) string {
	if !unescape {
		return s
	}
	var b strings.Builder
	escaped := false
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if escaped {
			switch ch {
			case '"', '\\':
				b.WriteByte(ch)
			case 'n':
				b.WriteByte('\n')
			case 'r':
				b.WriteByte('\r')
			case 't':
				b.WriteByte('\t')
			default:
				b.WriteByte(ch)
			}
			escaped = false
			continue
		}
		if ch == '\\' {
			escaped = true
			continue
		}
		b.WriteByte(ch)
	}
	return b.String()
}

func truncateUTF8Bytes(s string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}
