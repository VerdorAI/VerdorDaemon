package preview

import (
	"bytes"
	"io"
	"net/url"
	"sort"
	"strings"

	"golang.org/x/net/html"
)

// ==============================
// 导出页面元数据与 HTML 解析入口
// ==============================

// PageMeta 保存从 HTML <head> 提取的 OpenGraph、Twitter Card、标题与图标元数据。
type PageMeta struct {
	Title        string   // 按 og:title -> twitter:title -> <title> 优先级提取的页面标题
	Description  string   // 按 og:description -> twitter:description -> description 提取的摘要
	SiteName     string   // og:site_name 声明的站点名称
	ImageURL     string   // 解析为绝对 URL 后的首选预览主图地址
	TwitterCard  string   // 小写规范化后的 twitter:card 类型
	IconURLs     []string // 按光栅格式与优先级排序去重后的站点图标候选 URL 列表
	CanonicalURL string   // 按 <link rel="canonical"> -> og:url 提取的规范页面 URL
}

// IsJunkPageTitle 报告 title 是否为空或命中已知的反爬虫挑战、人机验证或 HTTP 错误占位标题。
func IsJunkPageTitle(title string) bool {
	normalized := strings.ToLower(collapseWhitespace(title))
	if normalized == "" {
		return true
	}
	for _, pattern := range junkTitlePatterns {
		if strings.Contains(normalized, pattern) {
			return true
		}
	}
	return false
}

// TruncateToHead 在首个不区分大小写的 </head> 闭合标签之后截断原始 HTML 字节切片，
// 避免对庞大的页面正文执行无意义的词法扫描。若未找到 </head> 则原样返回 raw。
func TruncateToHead(raw []byte) []byte {
	const needle = "</head>"
	if idx := indexFoldASCII(raw, needle); idx >= 0 {
		return raw[:idx+len(needle)]
	}
	return raw
}

// ParseHTMLHead 从 HTML <head> 片段提取 OpenGraph、Twitter Card、标题、摘要、规范 URL 与图标候选。
//
// 遇到 </head> 或 <body> 起始标签即提前终止扫描；相对链接基于 pageURL（非 nil 时）解析为绝对 URL。
func ParseHTMLHead(raw []byte, pageURL *url.URL) PageMeta {
	headBytes := TruncateToHead(raw)
	tokenizer := html.NewTokenizer(bytes.NewReader(headBytes))

	var (
		ogTitle   string
		twTitle   string
		htmlTitle strings.Builder
		inTitle   bool

		ogDesc   string
		twDesc   string
		metaDesc string

		ogSiteName string

		ogImageSecure string
		ogImage       string
		twImage       string
		twCard        string

		canonicalLink string
		ogURL         string

		icons   []iconCandidate
		iconSeq int
	)

	for {
		tt := tokenizer.Next()
		if tt == html.ErrorToken {
			if tokenizer.Err() == io.EOF {
				break
			}
			break
		}

		switch tt {
		case html.StartTagToken, html.SelfClosingTagToken:
			nameBytes, hasAttr := tokenizer.TagName()
			tagName := strings.ToLower(string(nameBytes))

			if tagName == "body" {
				// 遇到 <body> 即停止扫描，防止正文恶意伪造元数据标签。
				goto done
			}
			if tagName == "title" && tt == html.StartTagToken {
				inTitle = true
				continue
			}

			if !hasAttr {
				continue
			}

			attrs := readTokenAttrs(tokenizer)
			switch tagName {
			case "meta":
				key := strings.ToLower(strings.TrimSpace(firstNonEmpty(attrs["property"], attrs["name"])))
				val := collapseWhitespace(attrs["content"])
				if key == "" || val == "" {
					continue
				}
				switch key {
				case "og:title":
					if ogTitle == "" {
						ogTitle = val
					}
				case "twitter:title":
					if twTitle == "" {
						twTitle = val
					}
				case "og:description":
					if ogDesc == "" {
						ogDesc = val
					}
				case "twitter:description":
					if twDesc == "" {
						twDesc = val
					}
				case "description":
					if metaDesc == "" {
						metaDesc = val
					}
				case "og:site_name":
					if ogSiteName == "" {
						ogSiteName = val
					}
				case "og:image:secure_url":
					if ogImageSecure == "" {
						ogImageSecure = resolveRelativeURL(pageURL, val)
					}
				case "og:image":
					if ogImage == "" {
						ogImage = resolveRelativeURL(pageURL, val)
					}
				case "twitter:image", "twitter:image:src":
					if twImage == "" {
						twImage = resolveRelativeURL(pageURL, val)
					}
				case "twitter:card":
					if twCard == "" {
						twCard = strings.ToLower(val)
					}
				case "og:url":
					if ogURL == "" {
						ogURL = resolveRelativeURL(pageURL, val)
					}
				}

			case "link":
				rel := strings.ToLower(collapseWhitespace(attrs["rel"]))
				href := strings.TrimSpace(attrs["href"])
				if rel == "" || href == "" {
					continue
				}
				resolved := resolveRelativeURL(pageURL, href)
				if resolved == "" {
					continue
				}
				if hasRelToken(rel, "canonical") && canonicalLink == "" {
					canonicalLink = resolved
					continue
				}
				if prio, ok := iconLinkPriority(rel, attrs["type"], resolved); ok {
					iconSeq++
					icons = append(icons, iconCandidate{url: resolved, priority: prio, order: iconSeq})
				}
			}

		case html.EndTagToken:
			nameBytes, _ := tokenizer.TagName()
			tagName := strings.ToLower(string(nameBytes))
			if tagName == "title" {
				inTitle = false
			} else if tagName == "head" {
				goto done
			}

		case html.TextToken:
			if inTitle {
				htmlTitle.Write(tokenizer.Text())
			}
		}
	}

done:
	sort.Slice(icons, func(i, j int) bool {
		if icons[i].priority != icons[j].priority {
			return icons[i].priority < icons[j].priority
		}
		return icons[i].order < icons[j].order
	})
	iconURLs := make([]string, 0, len(icons))
	seen := make(map[string]struct{}, len(icons))
	for _, ic := range icons {
		if _, dup := seen[ic.url]; dup {
			continue
		}
		seen[ic.url] = struct{}{}
		iconURLs = append(iconURLs, ic.url)
	}

	return PageMeta{
		Title:        firstNonEmpty(ogTitle, twTitle, collapseWhitespace(htmlTitle.String())),
		Description:  firstNonEmpty(ogDesc, twDesc, metaDesc),
		SiteName:     ogSiteName,
		ImageURL:     firstNonEmpty(ogImageSecure, ogImage, twImage),
		TwitterCard:  twCard,
		IconURLs:     iconURLs,
		CanonicalURL: firstNonEmpty(canonicalLink, ogURL),
	}
}

// ==============================
// 私有垃圾标题表与 HTML 解析辅助
// ==============================

var junkTitlePatterns = []string{
	"just a moment",
	"attention required",
	"403 forbidden",
	"404 not found",
	"verify you are human",
	"access denied",
	"cloudflare",
	"enable javascript and cookies",
	"checking your browser",
	"ddos-guard",
	"security check",
	"bot verification",
	"human verification",
	"page not found",
	"401 unauthorized",
	"429 too many requests",
	"500 internal server error",
	"502 bad gateway",
	"503 service unavailable",
	"504 gateway timeout",
}

type iconCandidate struct {
	url      string // 解析后的绝对图标 URL
	priority int    // 排序优先级（数值越小越优先尝试）
	order    int    // 文档内出现顺序，用于同优先级稳定排序
}

func indexFoldASCII(haystack []byte, needle string) int {
	nLen := len(needle)
	if nLen == 0 || len(haystack) < nLen {
		return -1
	}
	limit := len(haystack) - nLen
	for i := 0; i <= limit; i++ {
		matched := true
		for j := 0; j < nLen; j++ {
			b := haystack[i+j]
			if b >= 'A' && b <= 'Z' {
				b += 'a' - 'A'
			}
			if b != needle[j] {
				matched = false
				break
			}
		}
		if matched {
			return i
		}
	}
	return -1
}

func readTokenAttrs(z *html.Tokenizer) map[string]string {
	attrs := make(map[string]string, 4)
	for {
		k, v, more := z.TagAttr()
		key := strings.ToLower(string(k))
		if key != "" {
			attrs[key] = string(v)
		}
		if !more {
			break
		}
	}
	return attrs
}

func hasRelToken(rel, token string) bool {
	for _, part := range strings.Fields(rel) {
		if part == token {
			return true
		}
	}
	return false
}

// iconLinkPriority 对图标链接分级，使 PNG/JPEG/WebP 光栅图标优先于 ICO 等其余格式，并剔除 SVG 与内联 data URI。
func iconLinkPriority(rel, mimeHint, resolvedURL string) (int, bool) {
	isIcon := hasRelToken(rel, "icon") || rel == "shortcut icon" || hasRelToken(rel, "apple-touch-icon")
	if !isIcon {
		return 0, false
	}
	lowerMIME := strings.ToLower(strings.TrimSpace(mimeHint))
	lowerURL := strings.ToLower(resolvedURL)
	if strings.Contains(lowerMIME, "svg") || strings.HasSuffix(lowerURL, ".svg") || strings.HasPrefix(lowerURL, "data:") {
		return 0, false
	}

	isRasterHint := strings.Contains(lowerMIME, "png") ||
		strings.Contains(lowerMIME, "webp") ||
		strings.Contains(lowerMIME, "jpeg") ||
		strings.HasSuffix(lowerURL, ".png") ||
		strings.HasSuffix(lowerURL, ".webp") ||
		strings.HasSuffix(lowerURL, ".jpg") ||
		strings.HasSuffix(lowerURL, ".jpeg")

	isApple := hasRelToken(rel, "apple-touch-icon")
	switch {
	case !isApple && isRasterHint:
		return 1, true
	case isApple && isRasterHint:
		return 2, true
	case !isApple:
		return 3, true
	default:
		return 4, true
	}
}

func resolveRelativeURL(base *url.URL, raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	ref, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	if base != nil {
		return base.ResolveReference(ref).String()
	}
	return ref.String()
}

func collapseWhitespace(s string) string {
	fields := strings.Fields(s)
	if len(fields) == 0 {
		return ""
	}
	return strings.Join(fields, " ")
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}
