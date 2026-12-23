package github

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// 私有嵌入式双语词典与安全插值辅助（零 internal/* 依赖）
// ==============================

var pluginCatalogs map[string]map[string]string

func init() {
	loaded := make(map[string]map[string]string, 2)
	for _, loc := range []string{pluginsdk.LocaleEnUS, pluginsdk.LocaleZhCN} {
		raw, err := embeddedFS.ReadFile("locales/" + loc + ".json")
		if err != nil {
			panic(fmt.Sprintf("plugins/github: read embedded locale %q: %v", loc, err))
		}
		var tree map[string]any
		if err := json.Unmarshal(raw, &tree); err != nil {
			panic(fmt.Sprintf("plugins/github: parse embedded locale %q: %v", loc, err))
		}
		flat := make(map[string]string)
		if err := flattenPluginCatalog("", tree, flat); err != nil {
			panic(fmt.Sprintf("plugins/github: flatten embedded locale %q: %v", loc, err))
		}
		loaded[loc] = flat
	}
	pluginCatalogs = loaded
}

func flattenPluginCatalog(prefix string, node map[string]any, dst map[string]string) error {
	for k, v := range node {
		fullKey := k
		if prefix != "" {
			fullKey = prefix + "." + k
		}
		switch typed := v.(type) {
		case string:
			dst[fullKey] = typed
		case map[string]any:
			if err := flattenPluginCatalog(fullKey, typed, dst); err != nil {
				return err
			}
		default:
			return fmt.Errorf("unsupported locale value type %T at key %q", v, fullKey)
		}
	}
	return nil
}

// resolveRequestLocale 按 reqLocale -> pluginsdk.LocaleFromContext(ctx) 优先级归一化当前请求语言。
func resolveRequestLocale(ctx context.Context, reqLocale string) string {
	if trimmed := strings.TrimSpace(reqLocale); trimmed != "" {
		return pluginsdk.NormalizeLocale(trimmed)
	}
	return pluginsdk.LocaleFromContext(ctx)
}

// withRequestLocale 解析当前请求语言并注入 ctx，供下层 client / repo_resolver 统一读取。
func withRequestLocale(ctx context.Context, reqLocale string) (context.Context, string) {
	loc := resolveRequestLocale(ctx, reqLocale)
	return pluginsdk.WithLocale(ctx, loc), loc
}

// t 按目标 locale 与点分 key 渲染插件本地化文案并执行纯字面 {param} 安全插值（免疫 SSTI）。
func t(locale, key string, params map[string]string) string {
	resolved := pluginsdk.NormalizeLocale(locale)
	tmpl, ok := lookupPluginTemplate(resolved, key)
	if !ok {
		return ""
	}
	return interpolatePluginLiteral(tmpl, params)
}

func lookupPluginTemplate(locale, key string) (string, bool) {
	if key == "" {
		return "", false
	}
	if cat, ok := pluginCatalogs[locale]; ok {
		if tmpl, found := cat[key]; found {
			return tmpl, true
		}
	}
	if locale != pluginsdk.DefaultLocale {
		if cat, ok := pluginCatalogs[pluginsdk.DefaultLocale]; ok {
			if tmpl, found := cat[key]; found {
				return tmpl, true
			}
		}
	}
	if locale != pluginsdk.LocaleZhCN {
		if cat, ok := pluginCatalogs[pluginsdk.LocaleZhCN]; ok {
			if tmpl, found := cat[key]; found {
				return tmpl, true
			}
		}
	}
	return "", false
}

func interpolatePluginLiteral(tmpl string, params map[string]string) string {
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
		if !isPluginPlaceholderName(name) {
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

func isPluginPlaceholderName(name string) bool {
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
