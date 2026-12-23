package artifact

import (
	"bytes"
	"fmt"
	"html"
	"path"
	"regexp"
	"strings"
	"unicode/utf8"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
)

// ==============================
// 内置产物类型定义、安全校验与渐进披露指南（design/0071 §2.4）
// ==============================

// 内置产物类型名称与格式版本常量。
const (
	TypeDocument                 = "document"
	TypeWeb                      = "web"
	BuiltinDocumentFormatVersion = uint32(1)
	BuiltinWebFormatVersion      = uint32(1)
)

// ResolvedArtifactFile 表示已校验并读取内容（或按需可读）的版本文件条目。
type ResolvedArtifactFile struct {
	Path       string
	BlobSHA256 string
	SizeBytes  uint64
	MimeType   string
	Content    []byte // 对文本或待校验文件已装载字节；可为空时经 loader 懒加载
}

// IsBuiltinType 判断 typeName 是否为内核内置类型（document 或 web）。
func IsBuiltinType(typeName string) bool {
	switch strings.TrimSpace(typeName) {
	case TypeDocument, TypeWeb:
		return true
	default:
		return false
	}
}

// BuiltinTypeDescriptors 返回内核内置产物类型目录，显示名称与摘要随 locale 本地化（遵循 spec/0007）。
func BuiltinTypeDescriptors(locale string) []*corev1.ArtifactTypeDescriptor {
	isZH := strings.HasPrefix(strings.ToLower(i18n.ResolveLocale(locale)), "zh")
	docDisplay := "Document"
	docDesc := "Structured Markdown document with verified local images"
	docRefStruct := "Document structure & headings"
	docRefMedia := "Local images & safety rules"
	webDisplay := "Web Page"
	webDesc := "Interactive HTML/CSS/JS web page rendered in an isolated sandbox"
	webRefSandbox := "Sandbox origin & static assets"
	webRefOffline := "Offline mode & CDN allowlist"
	if isZH {
		docDisplay = "文档"
		docDesc = "结构化 Markdown 文档，支持本地安全图片与段落级批注"
		docRefStruct = "文档结构与标题层级"
		docRefMedia = "本地图片与安全约束"
		webDisplay = "网页"
		webDesc = "独立沙箱渲染的交互式 HTML 静态网页产物"
		webRefSandbox = "沙箱隔离与静态资源"
		webRefOffline = "纯离线模式与静态依赖"
	}

	return []*corev1.ArtifactTypeDescriptor{
		{
			TypeName:      TypeDocument,
			DisplayName:   docDisplay,
			FormatVersion: BuiltinDocumentFormatVersion,
			EntryFile:     "document.md",
			Builtin:       true,
			ViewerKind:    "builtin_document",
			Available:     true,
			Description:   docDesc,
			References: []*corev1.ArtifactTypeReferenceSummary{
				{Name: "structure", Title: docRefStruct},
				{Name: "media-safety", Title: docRefMedia},
			},
		},
		{
			TypeName:      TypeWeb,
			DisplayName:   webDisplay,
			FormatVersion: BuiltinWebFormatVersion,
			EntryFile:     "index.html",
			Builtin:       true,
			ViewerKind:    "builtin_web",
			Available:     true,
			Description:   webDesc,
			References: []*corev1.ArtifactTypeReferenceSummary{
				{Name: "sandbox-assets", Title: webRefSandbox},
				{Name: "offline-policy", Title: webRefOffline},
			},
		},
	}
}

// GetBuiltinTypeGuidance 返回内置类型的写作规范与可选参考页（渐进披露）。
func GetBuiltinTypeGuidance(typeName, referenceName, locale string) (*corev1.GetArtifactTypeGuidanceResponse, bool) {
	isZH := strings.HasPrefix(strings.ToLower(i18n.ResolveLocale(locale)), "zh")
	ref := strings.TrimSpace(referenceName)

	switch strings.TrimSpace(typeName) {
	case TypeDocument:
		descs := BuiltinTypeDescriptors(locale)
		resp := &corev1.GetArtifactTypeGuidanceResponse{
			TypeName:      TypeDocument,
			FormatVersion: BuiltinDocumentFormatVersion,
			References:    descs[0].References,
			ReferenceName: ref,
		}
		if isZH {
			resp.GuidanceMarkdown = docGuidanceZH
			switch ref {
			case "":
			case "structure":
				resp.ReferenceMarkdown = docRefStructureZH
			case "media-safety":
				resp.ReferenceMarkdown = docRefMediaZH
			}
		} else {
			resp.GuidanceMarkdown = docGuidanceEN
			switch ref {
			case "":
			case "structure":
				resp.ReferenceMarkdown = docRefStructureEN
			case "media-safety":
				resp.ReferenceMarkdown = docRefMediaEN
			}
		}
		return resp, true

	case TypeWeb:
		descs := BuiltinTypeDescriptors(locale)
		resp := &corev1.GetArtifactTypeGuidanceResponse{
			TypeName:      TypeWeb,
			FormatVersion: BuiltinWebFormatVersion,
			References:    descs[1].References,
			ReferenceName: ref,
		}
		if isZH {
			resp.GuidanceMarkdown = webGuidanceZH
			switch ref {
			case "":
			case "sandbox-assets":
				resp.ReferenceMarkdown = webRefSandboxZH
			case "offline-policy":
				resp.ReferenceMarkdown = webRefOfflineZH
			}
		} else {
			resp.GuidanceMarkdown = webGuidanceEN
			switch ref {
			case "":
			case "sandbox-assets":
				resp.ReferenceMarkdown = webRefSandboxEN
			case "offline-policy":
				resp.ReferenceMarkdown = webRefOfflineEN
			}
		}
		return resp, true
	default:
		return nil, false
	}
}

// ValidateDocumentFiles 校验内置 document 类型产物的全部内容安全约束：
//   - 必须包含合法 UTF-8 的 document.md；
//   - 仅允许 document.md 与 images/ 目录下的 PNG/JPEG/GIF 图片；
//   - 所有图片必须满足文件头魔数与扩展名一致；
//   - document.md 禁止外链 http(s):// 图片语法与危险裸 HTML（<script、<iframe、事件属性、javascript: 等）。
func ValidateDocumentFiles(files []ResolvedArtifactFile) error {
	var hasDoc bool
	for _, f := range files {
		if f.Path == "document.md" {
			hasDoc = true
			if !utf8.Valid(f.Content) {
				return contracts.NewCodedError(
					contracts.ErrInvalidArgument,
					contracts.ReasonInvalidArgument,
					"document.md must be valid UTF-8",
					map[string]string{"relative_path": f.Path},
				)
			}
			if err := validateDocumentMarkdownSafety(string(f.Content)); err != nil {
				return err
			}
			continue
		}

		if strings.HasPrefix(f.Path, "images/") {
			if err := validateDocumentImageMagic(f.Path, f.Content); err != nil {
				return err
			}
			continue
		}

		return invalidPathError(f.Path, fmt.Sprintf("document artifact only allows document.md and images/*, got %q", f.Path))
	}

	if !hasDoc {
		return invalidPathError("document.md", "document artifact requires entry file document.md")
	}
	return nil
}

// ValidateWebFiles 校验内置 web 类型产物：必须包含合法 UTF-8 的 index.html。
func ValidateWebFiles(files []ResolvedArtifactFile) error {
	var hasIndex bool
	for _, f := range files {
		if f.Path == "index.html" {
			hasIndex = true
			if !utf8.Valid(f.Content) {
				return contracts.NewCodedError(
					contracts.ErrInvalidArgument,
					contracts.ReasonInvalidArgument,
					"index.html must be valid UTF-8",
					map[string]string{"relative_path": f.Path},
				)
			}
		}
	}
	if !hasIndex {
		return invalidPathError("index.html", "web artifact requires entry file index.html")
	}
	return nil
}

// ==============================
// 私有图片魔数与 Markdown 安全检测逻辑
// ==============================

var (
	pngMagic   = []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1A, '\n'}
	jpegMagic  = []byte{0xFF, 0xD8, 0xFF}
	gif87Magic = []byte("GIF87a")
	gif89Magic = []byte("GIF89a")

	reDangerousHTMLTag = regexp.MustCompile(`(?i)<\s*/?\s*(?:script|iframe|object|embed|applet|base|svg|math|meta|link|style|form)\b`)
	reDangerousURI     = regexp.MustCompile(`(?i)\b(?:javascript|vbscript)\s*:`)

	dangerousHTMLTags = map[string]struct{}{
		"script": {},
		"iframe": {},
		"object": {},
		"embed":  {},
		"applet": {},
		"base":   {},
		"svg":    {},
		"math":   {},
		"meta":   {},
		"link":   {},
		"style":  {},
		"form":   {},
	}
)

func validateDocumentImageMagic(relPath string, data []byte) error {
	ext := strings.ToLower(path.Ext(relPath))
	switch ext {
	case ".png":
		if !bytes.HasPrefix(data, pngMagic) {
			return contracts.NewCodedError(
				contracts.ErrInvalidArgument,
				contracts.ReasonInvalidArgument,
				fmt.Sprintf("image %q header does not match PNG signature", relPath),
				map[string]string{"relative_path": relPath},
			)
		}
	case ".jpg", ".jpeg":
		if !bytes.HasPrefix(data, jpegMagic) {
			return contracts.NewCodedError(
				contracts.ErrInvalidArgument,
				contracts.ReasonInvalidArgument,
				fmt.Sprintf("image %q header does not match JPEG signature", relPath),
				map[string]string{"relative_path": relPath},
			)
		}
	case ".gif":
		if !bytes.HasPrefix(data, gif87Magic) && !bytes.HasPrefix(data, gif89Magic) {
			return contracts.NewCodedError(
				contracts.ErrInvalidArgument,
				contracts.ReasonInvalidArgument,
				fmt.Sprintf("image %q header does not match GIF signature", relPath),
				map[string]string{"relative_path": relPath},
			)
		}
	default:
		return invalidPathError(relPath, fmt.Sprintf("unsupported document image extension %q (allowed: .png, .jpg, .jpeg, .gif)", ext))
	}
	return nil
}

func validateDocumentMarkdownSafety(md string) error {
	scrubbed := stripMarkdownCodeRegions(md)

	if hasExternalMarkdownImage(scrubbed) {
		return contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonInvalidArgument,
			"document.md forbids external http(s):// image URLs; store images locally under images/",
			map[string]string{"relative_path": "document.md"},
		)
	}
	if reDangerousHTMLTag.MatchString(scrubbed) {
		return contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonInvalidArgument,
			"document.md contains forbidden raw HTML tag (script/iframe/object/embed/applet/base/svg/math/meta/link/style/form)",
			map[string]string{"relative_path": "document.md"},
		)
	}
	if err := inspectHTMLTagsSafety(scrubbed); err != nil {
		return err
	}
	if reDangerousURI.MatchString(scrubbed) {
		return contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonInvalidArgument,
			"document.md contains forbidden javascript:/vbscript: URI",
			map[string]string{"relative_path": "document.md"},
		)
	}
	return nil
}

// stripMarkdownCodeRegions 严格遵守 CommonMark §4.5 与 §6.1 移除围栏代码块与行内代码跨度，
// 避免技术文档示例代码误报，同时杜绝利用非法反引号 info string（如 ```a`）或深缩进围栏绕过安全校验。
func stripMarkdownCodeRegions(md string) string {
	normalized := strings.ReplaceAll(md, "\r\n", "\n")
	lines := strings.Split(normalized, "\n")

	var out strings.Builder
	out.Grow(len(normalized))

	inFence := false
	var fenceChar byte
	fenceLen := 0

	for _, line := range lines {
		rest, okIndent := trimUpTo3Spaces(line)
		if !inFence {
			if okIndent {
				if ch, n := detectOpeningFence(rest); n >= 3 {
					inFence = true
					fenceChar = ch
					fenceLen = n
					out.WriteByte('\n')
					continue
				}
			}
			out.WriteString(stripInlineCodeSpans(line))
			out.WriteByte('\n')
		} else {
			if okIndent {
				if ch, n := detectFencePrefix(rest); ch == fenceChar && n >= fenceLen && strings.Trim(rest[n:], " \t") == "" {
					inFence = false
				}
			}
			out.WriteByte('\n')
		}
	}
	return out.String()
}

// trimUpTo3Spaces 遵循 CommonMark §4.5：仅允许 0–3 个前导 ASCII 空格；
// 出现 >=4 个空格或前导制表符（\t）时返回 ok=false（不构成围栏）。
func trimUpTo3Spaces(line string) (string, bool) {
	spaces := 0
	for spaces < len(line) {
		if line[spaces] == ' ' {
			spaces++
			if spaces > 3 {
				return "", false
			}
			continue
		}
		if line[spaces] == '\t' {
			return "", false
		}
		break
	}
	return line[spaces:], true
}

// detectOpeningFence 检测 CommonMark §4.5 合法开启围栏：
// 反引号围栏的 info string 中若包含任何反引号（`），绝不构成围栏。
func detectOpeningFence(rest string) (byte, int) {
	ch, n := detectFencePrefix(rest)
	if n < 3 {
		return 0, 0
	}
	if ch == '`' && strings.ContainsRune(rest[n:], '`') {
		return 0, 0
	}
	return ch, n
}

func detectFencePrefix(trimmed string) (byte, int) {
	if len(trimmed) < 3 {
		return 0, 0
	}
	ch := trimmed[0]
	if ch != '`' && ch != '~' {
		return 0, 0
	}
	n := 0
	for n < len(trimmed) && trimmed[n] == ch {
		n++
	}
	if n >= 3 {
		return ch, n
	}
	return 0, 0
}

// stripInlineCodeSpans 按 CommonMark §6.1 剥离单行内的精确匹配反引号代码跨度（严禁跨空行，
// 且闭合反引号串长度必须严格等于开启长度；未闭合时按字面保留原文防止吞噬后续载荷）。
func stripInlineCodeSpans(line string) string {
	if !strings.ContainsRune(line, '`') {
		return line
	}
	var b strings.Builder
	b.Grow(len(line))
	i := 0
	for i < len(line) {
		if line[i] != '`' {
			b.WriteByte(line[i])
			i++
			continue
		}
		tickStart := i
		for i < len(line) && line[i] == '`' {
			i++
		}
		tickCount := i - tickStart

		// 在同一行内寻找长度严格等于 tickCount 的闭合反引号序列。
		foundCloseEnd := -1
		j := i
		for j < len(line) {
			if line[j] != '`' {
				j++
				continue
			}
			runStart := j
			for j < len(line) && line[j] == '`' {
				j++
			}
			if j-runStart == tickCount {
				foundCloseEnd = j
				break
			}
		}
		if foundCloseEnd < 0 {
			// 未闭合反引号仅按字面保留自身，后续文本照常扫描以防止吞噬恶意载荷。
			b.WriteString(line[tickStart:i])
			continue
		}
		b.WriteByte(' ')
		i = foundCloseEnd
	}
	return b.String()
}

// hasExternalMarkdownImage 检测内联外链图片（支持嵌套方括号 alt 与尖括号 URL）及引用式外链图片
// （完整引用 ![alt][id]、折叠引用 ![id][] 与简写引用 ![id] 搭配 [id]: https://... 定义）。
func hasExternalMarkdownImage(scrubbed string) bool {
	extRefs := collectExternalLinkRefDefs(scrubbed)

	n := len(scrubbed)
	for i := 0; i+1 < n; i++ {
		if scrubbed[i] == '\\' {
			i++
			continue
		}
		if scrubbed[i] != '!' || scrubbed[i+1] != '[' {
			continue
		}
		altStart := i + 2
		altEnd, ok := scanBalancedBrackets(scrubbed, i+1)
		if !ok {
			continue
		}
		altText := scrubbed[altStart:altEnd]
		after := altEnd + 1

		// 1. 内联式图片：![alt](destination ...)
		if after < n && scrubbed[after] == '(' {
			if dest, okDest := parseInlineLinkDestination(scrubbed, after+1); okDest {
				if isExternalURL(dest) {
					return true
				}
			}
			continue
		}

		// 2. 引用式图片：![alt][ref] / ![ref][] / ![ref]
		if len(extRefs) == 0 {
			continue
		}
		if after < n && scrubbed[after] == '[' {
			refEnd, okRef := scanBalancedBrackets(scrubbed, after)
			if okRef {
				refRaw := scrubbed[after+1 : refEnd]
				label := normalizeRefLabel(refRaw)
				if label == "" {
					// 折叠引用 ![id][]
					label = normalizeRefLabel(altText)
				}
				if _, hit := extRefs[label]; label != "" && hit {
					return true
				}
				continue
			}
		}
		// 简写引用 ![id]
		if label := normalizeRefLabel(altText); label != "" {
			if _, hit := extRefs[label]; hit {
				return true
			}
		}
	}
	return false
}

// collectExternalLinkRefDefs 按 CommonMark §4.7 提取指向外链 URL 的引用式链接定义表。
func collectExternalLinkRefDefs(scrubbed string) map[string]struct{} {
	lines := strings.Split(scrubbed, "\n")
	refs := make(map[string]struct{})

	for idx := 0; idx < len(lines); idx++ {
		rest, okIndent := trimUpTo3Spaces(lines[idx])
		if !okIndent || len(rest) < 4 || rest[0] != '[' {
			continue
		}
		closeIdx, ok := scanBalancedBrackets(rest, 0)
		if !ok || closeIdx+1 >= len(rest) || rest[closeIdx+1] != ':' {
			continue
		}
		label := normalizeRefLabel(rest[1:closeIdx])
		if label == "" {
			continue
		}
		afterColon := strings.TrimSpace(rest[closeIdx+2:])
		if afterColon == "" && idx+1 < len(lines) {
			nextLine := strings.TrimSpace(lines[idx+1])
			if nextLine != "" {
				afterColon = nextLine
			}
		}
		if afterColon == "" {
			continue
		}
		dest := extractRefDefDestination(afterColon)
		if isExternalURL(dest) {
			refs[label] = struct{}{}
		}
	}
	return refs
}

func extractRefDefDestination(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	if s[0] == '<' {
		if end := strings.IndexByte(s[1:], '>'); end >= 0 {
			return strings.TrimSpace(s[1 : 1+end])
		}
		return strings.TrimSpace(s[1:])
	}
	end := strings.IndexAny(s, " \t\r\n")
	if end < 0 {
		return s
	}
	return s[:end]
}

// scanBalancedBrackets 从 openIdx（必须是 '['）扫描匹配的 ']'，支持嵌套方括号与反斜杠转义，禁止跨空行。
func scanBalancedBrackets(s string, openIdx int) (int, bool) {
	if openIdx >= len(s) || s[openIdx] != '[' {
		return 0, false
	}
	depth := 0
	for i := openIdx; i < len(s); i++ {
		if s[i] == '\\' && i+1 < len(s) {
			i++
			continue
		}
		if s[i] == '\n' && i+1 < len(s) && s[i+1] == '\n' {
			return 0, false
		}
		switch s[i] {
		case '[':
			depth++
		case ']':
			depth--
			if depth == 0 {
				return i, true
			}
		}
	}
	return 0, false
}

func parseInlineLinkDestination(s string, start int) (string, bool) {
	i := start
	n := len(s)
	for i < n && (s[i] == ' ' || s[i] == '\t' || s[i] == '\n' || s[i] == '\r') {
		if s[i] == '\n' && i+1 < n && s[i+1] == '\n' {
			return "", false
		}
		i++
	}
	if i >= n {
		return "", false
	}
	if s[i] == '<' {
		i++
		destStart := i
		for i < n && s[i] != '>' && s[i] != '\n' {
			if s[i] == '\\' && i+1 < n {
				i += 2
				continue
			}
			i++
		}
		if i < n && s[i] == '>' {
			return strings.TrimSpace(s[destStart:i]), true
		}
		return strings.TrimSpace(s[destStart:i]), true
	}
	destStart := i
	parenDepth := 0
	for i < n {
		ch := s[i]
		if ch == '\\' && i+1 < n {
			i += 2
			continue
		}
		if ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r' {
			break
		}
		if ch == '(' {
			parenDepth++
		} else if ch == ')' {
			if parenDepth == 0 {
				break
			}
			parenDepth--
		}
		i++
	}
	return strings.TrimSpace(s[destStart:i]), i > destStart
}

func normalizeRefLabel(raw string) string {
	fields := strings.Fields(strings.TrimSpace(raw))
	if len(fields) == 0 {
		return ""
	}
	return strings.ToLower(strings.Join(fields, " "))
}

func isExternalURL(raw string) bool {
	cleaned := normalizeAttrURL(raw)
	return strings.HasPrefix(cleaned, "http:") ||
		strings.HasPrefix(cleaned, "https:") ||
		strings.HasPrefix(cleaned, "//")
}

// normalizeAttrURL 解码 HTML 实体并剥离 ASCII 控制字符与首尾空白，防实体编码与制表符混淆绕过。
func normalizeAttrURL(raw string) string {
	decoded := html.UnescapeString(raw)
	var b strings.Builder
	b.Grow(len(decoded))
	for i := 0; i < len(decoded); i++ {
		c := decoded[i]
		if c <= 0x20 || c == 0x7f {
			continue
		}
		b.WriteByte(c)
	}
	return strings.ToLower(b.String())
}

// inspectHTMLTagsSafety 用轻量引号感知状态机解析 HTML 标签，正确跳过单/双引号属性值中的 '>'，
// 可靠捕获危险标签、内联 on*= 事件处理器、javascript:/vbscript:/data:text/html URI 及外链 src/href。
func inspectHTMLTagsSafety(s string) error {
	n := len(s)
	i := 0
	for i < n {
		lt := strings.IndexByte(s[i:], '<')
		if lt < 0 {
			break
		}
		i += lt

		// 完整闭合的 HTML 注释直接跳过；未闭合注释不跳过后续内容以防隐藏恶意标签。
		if strings.HasPrefix(s[i:], "<!--") {
			if end := strings.Index(s[i+4:], "-->"); end >= 0 {
				i += 4 + end + 3
				continue
			}
			i += 4
			continue
		}

		// 仅识别形如 <tagName 或 </tagName 的 HTML 标签（< 后允许可选 /，但开标签必须紧跟 ASCII 字母以防误伤数学不等式 a < b）。
		j := i + 1
		if j >= n {
			break
		}
		isClosing := false
		if s[j] == '/' {
			isClosing = true
			j++
		}
		if j >= n || !isASCIIAlpha(s[j]) {
			i++
			continue
		}
		nameStart := j
		for j < n && isHTMLTagNameChar(s[j]) {
			j++
		}
		tagName := strings.ToLower(s[nameStart:j])
		if _, banned := dangerousHTMLTags[tagName]; banned {
			return contracts.NewCodedError(
				contracts.ErrInvalidArgument,
				contracts.ReasonInvalidArgument,
				fmt.Sprintf("document.md contains forbidden raw HTML tag <%s>", tagName),
				map[string]string{"relative_path": "document.md"},
			)
		}
		if isClosing {
			if gt := strings.IndexByte(s[j:], '>'); gt >= 0 {
				i = j + gt + 1
			} else {
				i = j
			}
			continue
		}

		// 属性解析状态机：在引号外部遇到 '>' 才结束当前标签。
		for j < n {
			for j < n && isHTMLSpace(s[j]) {
				j++
			}
			if j >= n {
				break
			}
			if s[j] == '>' {
				j++
				break
			}
			if s[j] == '/' {
				j++
				continue
			}

			// 读取属性名。
			attrStart := j
			for j < n && !isHTMLSpace(s[j]) && s[j] != '=' && s[j] != '>' && s[j] != '/' && s[j] != '"' && s[j] != '\'' {
				j++
			}
			if j == attrStart {
				// 处理异常孤立引号字符，防止死循环。
				quote := s[j]
				j++
				if quote == '"' || quote == '\'' {
					for j < n && s[j] != quote {
						j++
					}
					if j < n && s[j] == quote {
						j++
					}
				}
				continue
			}
			attrName := strings.ToLower(s[attrStart:j])

			for j < n && isHTMLSpace(s[j]) {
				j++
			}
			hasValue := false
			var attrVal string
			if j < n && s[j] == '=' {
				hasValue = true
				j++
				for j < n && isHTMLSpace(s[j]) {
					j++
				}
				if j < n {
					switch s[j] {
					case '"', '\'':
						quote := s[j]
						j++
						valStart := j
						for j < n && s[j] != quote {
							j++
						}
						attrVal = s[valStart:j]
						if j < n && s[j] == quote {
							j++
						}
					default:
						valStart := j
						for j < n && !isHTMLSpace(s[j]) && s[j] != '>' {
							j++
						}
						attrVal = s[valStart:j]
					}
				}
			}

			// 1. 拦截所有内联事件处理器属性（on*=）。
			if hasValue && isInlineEventHandlerAttr(attrName) {
				return contracts.NewCodedError(
					contracts.ErrInvalidArgument,
					contracts.ReasonInvalidArgument,
					fmt.Sprintf("document.md contains forbidden inline HTML event handler attribute %q", attrName),
					map[string]string{"relative_path": "document.md"},
				)
			}

			// 2. 拦截属性中的危险协议（javascript: / vbscript: / data:text/html）。
			if hasValue {
				normVal := normalizeAttrURL(attrVal)
				if strings.HasPrefix(normVal, "javascript:") ||
					strings.HasPrefix(normVal, "vbscript:") ||
					strings.HasPrefix(normVal, "data:text/html") {
					return contracts.NewCodedError(
						contracts.ErrInvalidArgument,
						contracts.ReasonInvalidArgument,
						fmt.Sprintf("document.md contains forbidden dangerous URI in HTML attribute %q", attrName),
						map[string]string{"relative_path": "document.md"},
					)
				}
			}

			// 3. 拦截裸 HTML 外链 src / href / xlink:href / poster / background / srcset。
			if hasValue && isExternalRefHTMLAttr(attrName) {
				if attrName == "srcset" {
					for _, cand := range strings.Split(attrVal, ",") {
						fields := strings.Fields(strings.TrimSpace(cand))
						if len(fields) > 0 && isExternalURL(fields[0]) {
							return contracts.NewCodedError(
								contracts.ErrInvalidArgument,
								contracts.ReasonInvalidArgument,
								"document.md forbids external http(s):// URL in HTML srcset attribute",
								map[string]string{"relative_path": "document.md"},
							)
						}
					}
				} else if isExternalURL(attrVal) {
					return contracts.NewCodedError(
						contracts.ErrInvalidArgument,
						contracts.ReasonInvalidArgument,
						fmt.Sprintf("document.md forbids external http(s):// URL in raw HTML %s attribute", attrName),
						map[string]string{"relative_path": "document.md"},
					)
				}
			}
		}
		i = j
	}
	return nil
}

func isASCIIAlpha(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z')
}

func isHTMLTagNameChar(b byte) bool {
	return isASCIIAlpha(b) || (b >= '0' && b <= '9') || b == '-' || b == ':'
}

func isHTMLSpace(b byte) bool {
	return b == ' ' || b == '\t' || b == '\n' || b == '\r' || b == '\f'
}

func isInlineEventHandlerAttr(attrName string) bool {
	if len(attrName) < 3 || !strings.HasPrefix(attrName, "on") {
		return false
	}
	for i := 2; i < len(attrName); i++ {
		if !isASCIIAlpha(attrName[i]) {
			return false
		}
	}
	return true
}

func isExternalRefHTMLAttr(attrName string) bool {
	switch attrName {
	case "src", "href", "xlink:href", "srcset", "poster", "background":
		return true
	default:
		return false
	}
}

// ==============================
// 内置渐进披露写作规范文本
// ==============================

const docGuidanceZH = `# 文档（document）产物写作规范

- 入口文件必须为 ` + "`document.md`" + `（合法 UTF-8 编码）。
- 仅允许携带 ` + "`document.md`" + ` 与 ` + "`images/`" + ` 下的本地图片（PNG / JPEG / GIF）。
- 使用清晰的 Markdown 标题层级（` + "`#`" + `、` + "`##`" + `、` + "`###`" + `）与空行分隔段落，以便版本对比与段落批注精准锚定。
- 严禁引用外链 ` + "`http(s)://`" + ` 图片，严禁在正文中嵌入 ` + "`<script>`" + `、` + "`<iframe>`" + `、` + "`javascript:`" + ` 或内联事件属性。
`

const docRefStructureZH = `## 文档结构与标题层级建议

1. 首行使用单个一级标题概括产物主题；
2. 二级标题组织主要章节，保持每个段落聚焦单一论点，便于批注线程稳定重锚；
3. 增量更新优先使用局部文本补丁（edits），避免无故重排全部段落。
`

const docRefMediaZH = `## 本地图片与安全约束

- 图片必须存放于 ` + "`images/`" + ` 目录，并通过相对路径 ` + "`![说明](images/example.png)`" + ` 引用；
- 宿主会核验图片文件头魔数与扩展名（.png/.jpg/.jpeg/.gif）一致；
- 单文件上限 20 MiB，单版本总计上限 64 MiB 且不超过 256 个文件。
`

const docGuidanceEN = `# Document Artifact Guidelines

- Entry file must be ` + "`document.md`" + ` (valid UTF-8).
- Only ` + "`document.md`" + ` and local images under ` + "`images/`" + ` (PNG / JPEG / GIF) are permitted.
- Use clean Markdown heading levels and blank-line separated blocks for accurate version diffs and paragraph comment anchoring.
- External ` + "`http(s)://`" + ` image URLs and dangerous raw HTML (` + "`<script>`" + `, ` + "`<iframe>`" + `, ` + "`javascript:`" + `, inline event handlers) are forbidden.
`

const docRefStructureEN = `## Document Structure & Headings

1. Start with a single H1 heading summarizing the artifact;
2. Organize major sections with H2/H3 headings and concise paragraphs so comment threads re-anchor cleanly across versions;
3. Prefer targeted text edits for incremental revisions.
`

const docRefMediaEN = `## Local Images & Safety Rules

- Store images under ` + "`images/`" + ` and reference them via relative paths like ` + "`![alt](images/diagram.png)`" + `;
- File magic bytes must match the file extension (.png, .jpg, .jpeg, .gif);
- Maximum 20 MiB per file, 64 MiB and 256 files per version.
`

const webGuidanceZH = `# 网页（web）产物写作规范

- 入口文件必须为 ` + "`index.html`" + `（合法 UTF-8 编码），所有静态资源使用相对路径引用。
- 网页在独立沙箱中运行，禁止内嵌子框架或发起非白名单外部写入请求。
- 推荐将核心样式与脚本内联或拆分为同目录静态文件，确保在纯离线模式下同样可用。
`

const webRefSandboxZH = `## 沙箱隔离与静态资源

- 每个网页产物在独立隔离源中加载，与其他产物及主界面彻底隔离；
- 相对路径资源直接从产物版本快照读取，支持 CSS、ES Module、SVG、PNG/JPEG/WebP 与 JSON 数据文件；
- 避免依赖外部可写接口或跨站 Cookie。
`

const webRefOfflineZH = `## 纯离线模式与静态依赖

- 默认放行少量只读公开静态资源库（GET/HEAD），开启纯离线模式后将切断全部外部请求；
- 为保证离线可读与跨机同步流畅，优先将关键脚本、图标与数据随版本一同打包。
`

const webGuidanceEN = `# Web Artifact Guidelines

- Entry file must be ` + "`index.html`" + ` (valid UTF-8) with relative references to local static assets.
- Pages run inside an isolated sandbox with strict navigation and frame restrictions.
- Bundle key styles, scripts, and data locally so the page degrades gracefully in offline-only mode.
`

const webRefSandboxEN = `## Sandbox Origin & Static Assets

- Each web artifact runs under its own isolated origin separated from other artifacts and the host UI;
- Reference local CSS, JS modules, images, and JSON assets with clean relative paths;
- Avoid relying on external write endpoints or cross-origin cookies.
`

const webRefOfflineEN = `## Offline Mode & Static Dependencies

- Read-only GET/HEAD requests to the fixed static CDN allowlist are enabled by default and blocked completely in offline-only mode;
- Bundle essential libraries and assets directly inside the artifact whenever feasible.
`
