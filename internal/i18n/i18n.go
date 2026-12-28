package i18n

import (
	"embed"
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"strings"
	"sync"
	"unicode/utf8"

	"golang.org/x/text/language"
)

// ==============================
// 导出支持语言常量、解析与翻译接口
// ==============================

// 首期受支持的 BCP-47 语言标识常量及默认兜底语言。
const (
	LocaleEnUS    = "en-US"    // 美式英文（未知语言与默认兜底）
	LocaleZhCN    = "zh-CN"    // 简体中文
	DefaultLocale = LocaleEnUS // 默认兜底语言标识（en-US）
)

//go:embed locales/*.json
var embeddedLocales embed.FS

// SupportedLocales 返回首期受支持的全部规范化 BCP-47 语言标识切片副本。
func SupportedLocales() []string {
	return []string{LocaleEnUS, LocaleZhCN}
}

// ResolveLocale 将任意客户端、配置或操作系统传入的语言标签归一化为受支持的 BCP-47 标识（zh-CN 或 en-US）。
//
// 规则：
//   - zh / zh-Hans / zh-CN / zh-SG 以及首期的 zh-Hant / zh-TW / zh-HK 均映射为 zh-CN；
//   - en / en-US / en-GB 等英语标签以及一切未收录/非法/空标签均安全回落为 en-US；
//   - 兼容 POSIX 环境变量格式（如 zh_CN.UTF-8、en_US.UTF-8@euro）。
func ResolveLocale(raw string) string {
	cleaned := cleanLocaleTag(raw)
	if cleaned == "" {
		return DefaultLocale
	}
	tag, err := language.Parse(cleaned)
	if err != nil {
		return DefaultLocale
	}
	if base, _ := tag.Base(); base.String() == "zh" {
		return LocaleZhCN
	}
	_, idx, conf := localeMatcher.Match(tag)
	if conf >= language.Low && idx >= 0 && idx < len(matcherLocaleNames) {
		return matcherLocaleNames[idx]
	}
	return DefaultLocale
}

// ParseHeaderLocale 校验并解析来自请求头（x-verdor-locale）的 BCP-47 语言标签。
//
// 若 raw 为空、为 "system" 或不符合受控 BCP-47 格式（^[a-zA-Z]{2,3}(?:-[a-zA-Z0-9]{2,8}){0,2}$），
// 返回 ("", false) 以便调用方静默忽略并沿优先级回落，绝不因非法 header 拒绝 RPC。
func ParseHeaderLocale(raw string) (string, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || len(trimmed) > maxLocaleHeaderBytes {
		return "", false
	}
	if !bcp47HeaderPattern.MatchString(trimmed) {
		return "", false
	}
	return ResolveLocale(trimmed), true
}

// DetectOSLocale 按 LC_ALL -> LC_MESSAGES -> LANG 顺序探测当前宿主进程语言环境并归一化为受支持 locale。
// 可通过 [SetOSEnvLookupForTest] 注入自定义环境变量查询钩子以确保单元测试确定性。
func DetectOSLocale() string {
	lookup := getOSEnvLookup()
	for _, key := range []string{"LC_ALL", "LC_MESSAGES", "LANG"} {
		val, ok := lookup(key)
		if !ok {
			continue
		}
		cleaned := cleanLocaleTag(val)
		if cleaned == "" {
			continue
		}
		return ResolveLocale(cleaned)
	}
	return DefaultLocale
}

// SetOSEnvLookupForTest 替换 [DetectOSLocale] 使用的环境变量查询钩子并返回恢复函数，仅供单测隔离宿主机环境。
func SetOSEnvLookupForTest(fn func(string) (string, bool)) (restore func()) {
	osEnvMu.Lock()
	prev := osEnvLookup
	if fn != nil {
		osEnvLookup = fn
	} else {
		osEnvLookup = os.LookupEnv
	}
	osEnvMu.Unlock()
	return func() {
		osEnvMu.Lock()
		osEnvLookup = prev
		osEnvMu.Unlock()
	}
}

// T 按目标 locale 与点分 key 渲染本地化文本并执行纯字面 {param} 安全插值。
//
// 缺失 key 时自动回落至默认语言（en-US）再回落至 zh-CN；若全部词典均未收录则返回空字符串。
// 缺失参数统一替换为空字符串而非输出 "<no value>"；插值参数值不会被二次求值，彻底免疫 SSTI。
func T(locale, key string, params map[string]string) string {
	tmpl, ok := Lookup(locale, key)
	if !ok {
		return ""
	}
	return interpolateLiteral(tmpl, params)
}

// Lookup 查询目标 locale 下指定 key 的原始模板；若缺失则依次回落至 en-US 与 zh-CN。
func Lookup(locale, key string) (string, bool) {
	if key == "" {
		return "", false
	}
	resolved := ResolveLocale(locale)
	if cat, ok := catalogs[resolved]; ok {
		if tmpl, found := cat[key]; found {
			return tmpl, true
		}
	}
	if resolved != DefaultLocale {
		if cat, ok := catalogs[DefaultLocale]; ok {
			if tmpl, found := cat[key]; found {
				return tmpl, true
			}
		}
	}
	if resolved != LocaleZhCN {
		if cat, ok := catalogs[LocaleZhCN]; ok {
			if tmpl, found := cat[key]; found {
				return tmpl, true
			}
		}
	}
	return "", false
}

// LookupError 按 reason 查找 errors.<REASON> 词条并渲染本地化错误消息。
// 仅当词典中存在对应 errors.<REASON> 词条时返回 (rendered, true)，供 EnrichStatus 判断是否自动补挂 LocalizedMessage。
func LookupError[R ~string](locale string, reason R, params map[string]string) (string, bool) {
	r := strings.TrimSpace(string(reason))
	if r == "" {
		return "", false
	}
	tmpl, ok := Lookup(locale, "errors."+r)
	if !ok {
		return "", false
	}
	return capLocalizedMessage(interpolateLiteral(tmpl, params)), true
}

// RenderError 按目标 locale 与结构化错误原因码 reason 渲染最终安全用户可读语句（单条上限 300 字符）。
//
// 当 reason 未在 errors.<REASON> 词典中登记时，安全回落至 errors.UNKNOWN 通用本地化文案。
func RenderError[R ~string](locale string, reason R, params map[string]string) string {
	r := strings.TrimSpace(string(reason))
	if r == "" {
		return ""
	}
	if rendered, ok := LookupError(locale, r, params); ok {
		return rendered
	}
	return capLocalizedMessage(T(locale, "errors.UNKNOWN", params))
}

// ==============================
// 私有词典加载、匹配与安全插值辅助
// ==============================

const (
	maxLocaleHeaderBytes = 35
	maxLocalizedMsgRunes = 300
	localeFilePrefix     = "locales/"
	localeFileSuffix     = ".json"
)

var (
	// matcherTags 首位为 en-US，使未知语言通过 Matcher 时默认落入 en-US。
	matcherTags        = []language.Tag{language.MustParse(LocaleEnUS), language.MustParse(LocaleZhCN)}
	matcherLocaleNames = []string{LocaleEnUS, LocaleZhCN}
	localeMatcher      = language.NewMatcher(matcherTags)

	bcp47HeaderPattern = regexp.MustCompile(`^[a-zA-Z]{2,3}(?:-[a-zA-Z0-9]{2,8}){0,2}$`)

	osEnvMu     sync.RWMutex
	osEnvLookup = os.LookupEnv

	// catalogs 在 init() 冻结后只读，运行期并发读取零锁竞争。
	catalogs map[string]map[string]string
)

func init() {
	loaded := make(map[string]map[string]string, len(matcherLocaleNames))
	for _, loc := range matcherLocaleNames {
		raw, err := embeddedLocales.ReadFile(localeFilePrefix + loc + localeFileSuffix)
		if err != nil {
			panic(fmt.Sprintf("i18n: read embedded locale %q: %v", loc, err))
		}
		var tree map[string]any
		if err := json.Unmarshal(raw, &tree); err != nil {
			panic(fmt.Sprintf("i18n: parse embedded locale %q: %v", loc, err))
		}
		flat := make(map[string]string)
		if err := flattenCatalog("", tree, flat); err != nil {
			panic(fmt.Sprintf("i18n: flatten embedded locale %q: %v", loc, err))
		}
		loaded[loc] = flat
	}
	catalogs = loaded
}

func flattenCatalog(prefix string, node map[string]any, dst map[string]string) error {
	for k, v := range node {
		fullKey := k
		if prefix != "" {
			fullKey = prefix + "." + k
		}
		switch typed := v.(type) {
		case string:
			dst[fullKey] = typed
		case map[string]any:
			if err := flattenCatalog(fullKey, typed, dst); err != nil {
				return err
			}
		default:
			return fmt.Errorf("unsupported value type %T at key %q", v, fullKey)
		}
	}
	return nil
}

func getOSEnvLookup() func(string) (string, bool) {
	osEnvMu.RLock()
	fn := osEnvLookup
	osEnvMu.RUnlock()
	if fn == nil {
		return os.LookupEnv
	}
	return fn
}

func cleanLocaleTag(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	// 剥离 POSIX 编码与修饰符后缀（如 .UTF-8、@euro）。
	if idx := strings.IndexAny(s, ".@"); idx >= 0 {
		s = s[:idx]
	}
	s = strings.TrimSpace(strings.ReplaceAll(s, "_", "-"))
	switch strings.ToUpper(s) {
	case "", "C", "POSIX", "SYSTEM":
		return ""
	}
	return s
}

// interpolateLiteral 单趟扫描模板并将 {key} 替换为 params[key]；缺失参数替换为空字符串，永不对参数值递归求值。
func interpolateLiteral(tmpl string, params map[string]string) string {
	if !strings.ContainsRune(tmpl, '{') {
		return tmpl
	}
	var b strings.Builder
	b.Grow(len(tmpl))
	for i := 0; i < len(tmpl); {
		if tmpl[i] != '{' {
			b.WriteByte(tmpl[i])
			i++
			continue
		}
		end := strings.IndexByte(tmpl[i+1:], '}')
		if end < 0 {
			b.WriteString(tmpl[i:])
			break
		}
		name := tmpl[i+1 : i+1+end]
		if !isPlaceholderName(name) {
			b.WriteByte(tmpl[i])
			i++
			continue
		}
		if params != nil {
			if val, ok := params[name]; ok {
				b.WriteString(val)
			}
		}
		i += end + 2
	}
	return b.String()
}

func isPlaceholderName(name string) bool {
	if name == "" {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		isAlpha := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
		isDigit := c >= '0' && c <= '9'
		if !isAlpha && !isDigit && c != '_' && c != '-' && c != '.' {
			return false
		}
	}
	return true
}

func capLocalizedMessage(s string) string {
	if utf8.RuneCountInString(s) <= maxLocalizedMsgRunes {
		return s
	}
	runes := []rune(s)
	return string(runes[:maxLocalizedMsgRunes-1]) + "…"
}
