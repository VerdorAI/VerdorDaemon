package pet

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// 私有嵌入式双语词典与纯字面安全插值（零 internal/* 依赖）
// ==============================

var petCatalogs map[string]map[string]string

func init() {
	loaded := make(map[string]map[string]string, 2)
	for _, loc := range []string{pluginsdk.LocaleEnUS, pluginsdk.LocaleZhCN} {
		raw, err := embeddedFS.ReadFile("locales/" + loc + ".json")
		if err != nil {
			panic(fmt.Sprintf("plugins/pet: read embedded locale %q: %v", loc, err))
		}
		var tree map[string]any
		if err := json.Unmarshal(raw, &tree); err != nil {
			panic(fmt.Sprintf("plugins/pet: parse embedded locale %q: %v", loc, err))
		}
		flat := make(map[string]string)
		if err := flattenCatalog("", tree, flat); err != nil {
			panic(fmt.Sprintf("plugins/pet: flatten embedded locale %q: %v", loc, err))
		}
		loaded[loc] = flat
	}
	petCatalogs = loaded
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
			return fmt.Errorf("unsupported locale value type %T at key %q", v, fullKey)
		}
	}
	return nil
}

func resolveLocale(ctx context.Context, reqLocale string) string {
	if trimmed := strings.TrimSpace(reqLocale); trimmed != "" {
		return pluginsdk.NormalizeLocale(trimmed)
	}
	return pluginsdk.LocaleFromContext(ctx)
}

func t(locale, key string, params map[string]string) string {
	norm := pluginsdk.NormalizeLocale(locale)
	tmpl := lookupTemplate(norm, key)
	if tmpl == "" || len(params) == 0 || !strings.ContainsRune(tmpl, '{') {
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
		if val, ok := params[name]; ok {
			b.WriteString(val)
		}
		i += end + 2
	}
	return b.String()
}

func lookupTemplate(locale, key string) string {
	if key == "" {
		return ""
	}
	if cat, ok := petCatalogs[locale]; ok {
		if v, found := cat[key]; found {
			return v
		}
	}
	if cat, ok := petCatalogs[pluginsdk.LocaleZhCN]; ok {
		if v, found := cat[key]; found {
			return v
		}
	}
	return ""
}
