package preview

import (
	"bytes"
	"io"
	"net/url"
	"sort"
	"strings"

	"golang.org/x/net/html"
)

// PageMeta holds extracted HTML <head> OpenGraph, Twitter Card, title, and icon metadata.
type PageMeta struct {
	Title        string
	Description  string
	SiteName     string
	ImageURL     string
	TwitterCard  string
	IconURLs     []string
	CanonicalURL string
}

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

// IsJunkPageTitle reports whether title matches known anti-bot, CAPTCHA, or HTTP error placeholder titles.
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

// TruncateToHead slices raw HTML right after the first case-insensitive </head> tag.
func TruncateToHead(raw []byte) []byte {
	const needle = "</head>"
	if idx := indexFoldASCII(raw, needle); idx >= 0 {
		return raw[:idx+len(needle)]
	}
	return raw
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

type iconCandidate struct {
	url      string
	priority int
	order    int
}

// ParseHTMLHead extracts OpenGraph, Twitter Card, title, description, canonical URL, and icon metadata.
func ParseHTMLHead(raw []byte, pageURL *url.URL) PageMeta {
	headBytes := TruncateToHead(raw)
	tokenizer := html.NewTokenizer(bytes.NewReader(headBytes))

	var (
		ogTitle      string
		twTitle      string
		htmlTitle    strings.Builder
		inTitle      bool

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

		icons    []iconCandidate
		iconSeq  int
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
				// Stop scanning once <body> starts.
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

// iconLinkPriority ranks icon links so raster PNG/JPEG/WebP icons are attempted before ICO/other formats.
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
