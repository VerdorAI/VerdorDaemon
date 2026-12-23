package i18n

import (
	"context"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc/metadata"
)

func TestCatalog_SymmetryPlaceholdersAndAllReasonsCovered(t *testing.T) {
	t.Parallel()

	zh := catalogs[LocaleZhCN]
	en := catalogs[LocaleEnUS]
	if len(zh) == 0 || len(en) == 0 {
		t.Fatalf("expected non-empty embedded catalogs: zh=%d en=%d", len(zh), len(en))
	}

	// 1. 双语键集合 100% 对称。
	for k, zhVal := range zh {
		enVal, ok := en[k]
		if !ok {
			t.Errorf("key %q exists in zh-CN but missing in en-US", k)
			continue
		}
		if strings.TrimSpace(zhVal) == "" {
			t.Errorf("key %q has empty zh-CN value", k)
		}
		if strings.TrimSpace(enVal) == "" {
			t.Errorf("key %q has empty en-US value", k)
		}
		// 2. 占位符集合 100% 一致。
		zhParams := extractPlaceholders(zhVal)
		enParams := extractPlaceholders(enVal)
		if !slices.Equal(zhParams, enParams) {
			t.Errorf("placeholder mismatch for key %q: zh=%v en=%v", k, zhParams, enParams)
		}
	}
	for k := range en {
		if _, ok := zh[k]; !ok {
			t.Errorf("key %q exists in en-US but missing in zh-CN", k)
		}
	}

	// 3. contracts.AllErrorReasons() 100% 覆盖。
	for _, reason := range contracts.AllErrorReasons() {
		fullKey := "errors." + string(reason)
		if _, ok := zh[fullKey]; !ok {
			t.Errorf("registered reason %q missing from zh-CN catalog", reason)
		}
		if _, ok := en[fullKey]; !ok {
			t.Errorf("registered reason %q missing from en-US catalog", reason)
		}
	}
}

func TestResolveLocale(t *testing.T) {
	t.Parallel()

	cases := []struct {
		raw  string
		want string
	}{
		{"zh-CN", LocaleZhCN},
		{"zh-cn", LocaleZhCN},
		{"zh", LocaleZhCN},
		{"zh-Hans", LocaleZhCN},
		{"zh-SG", LocaleZhCN},
		{"zh-TW", LocaleZhCN},
		{"zh-HK", LocaleZhCN},
		{"zh-Hant", LocaleZhCN},
		{"zh_CN.UTF-8", LocaleZhCN},
		{"en-US", LocaleEnUS},
		{"en", LocaleEnUS},
		{"en-GB", LocaleEnUS},
		{"en_US.UTF-8", LocaleEnUS},
		{"fr-FR", LocaleEnUS},
		{"ja-JP", LocaleEnUS},
		{"system", LocaleEnUS},
		{"C.UTF-8", LocaleEnUS},
		{"POSIX", LocaleEnUS},
		{"", LocaleEnUS},
		{"invalid$$$", LocaleEnUS},
	}

	for _, tc := range cases {
		if got := ResolveLocale(tc.raw); got != tc.want {
			t.Errorf("ResolveLocale(%q)=%q, want %q", tc.raw, got, tc.want)
		}
	}
}

func TestInterpolateLiteral_NoSSTIAndMissingParams(t *testing.T) {
	t.Parallel()

	// 参数值中含 {runtime_dir_name} 或 Go template 语法时，绝不被二次求值。
	got := RenderError(LocaleZhCN, contracts.ReasonProjectPathContainsVerdorRoot, map[string]string{
		"target_name":      "{runtime_dir_name}{{.Secret}}",
		"runtime_dir_name": ".verdor",
	})
	if !strings.Contains(got, "{runtime_dir_name}{{.Secret}}") {
		t.Fatalf("expected literal param preserved without re-evaluation, got %q", got)
	}
	if !strings.Contains(got, ".verdor") {
		t.Fatalf("expected second param interpolated, got %q", got)
	}

	// 缺失参数替换为空串而非 <no value>。
	missing := RenderError(LocaleEnUS, contracts.ReasonProjectPathNotFound, nil)
	if strings.Contains(missing, "<no value>") || strings.Contains(missing, "{target_name}") {
		t.Fatalf("missing param was not replaced cleanly: %q", missing)
	}
}

func TestExtractRequestLocale_PriorityAndEnvHook(t *testing.T) {
	restore := SetOSEnvLookupForTest(func(key string) (string, bool) {
		if key == "LANG" {
			return "zh_CN.UTF-8", true
		}
		return "", false
	})
	defer restore()

	// 1. ctx 缓存优先级最高。
	ctxCached := WithLocale(
		metadata.NewIncomingContext(context.Background(), metadata.Pairs(contracts.MetadataClientLocale, "en-US")),
		"zh-CN",
	)
	if got := ExtractRequestLocale(ctxCached, "en-US"); got != LocaleZhCN {
		t.Fatalf("ctx cache priority failed: got %q, want zh-CN", got)
	}

	// 2. 未命中 ctx 缓存时兜底直读 incoming metadata。
	ctxMeta := metadata.NewIncomingContext(context.Background(), metadata.Pairs(contracts.MetadataClientLocale, "en-GB"))
	if got := ExtractRequestLocale(ctxMeta, "zh-CN"); got != LocaleEnUS {
		t.Fatalf("incoming metadata fallback failed: got %q, want en-US", got)
	}

	// 3. 非法 header 静默忽略并回落 settingsLocale。
	ctxBadMeta := metadata.NewIncomingContext(context.Background(), metadata.Pairs(contracts.MetadataClientLocale, "../../../etc/passwd"))
	if got := ExtractRequestLocale(ctxBadMeta, "en-US"); got != LocaleEnUS {
		t.Fatalf("invalid header should fall back to settingsLocale: got %q, want en-US", got)
	}

	// 4. settingsLocale="system" 回落 OS 环境变量（LC_ALL -> LC_MESSAGES -> LANG）。
	if got := ExtractRequestLocale(context.Background(), "system"); got != LocaleZhCN {
		t.Fatalf("system settingsLocale should hit OS LANG=zh_CN.UTF-8: got %q, want zh-CN", got)
	}

	// 5. OS 环境为未收录语言（fr_FR.UTF-8）时最终兜底 en-US。
	restore2 := SetOSEnvLookupForTest(func(key string) (string, bool) {
		if key == "LC_ALL" {
			return "fr_FR.UTF-8", true
		}
		return "", false
	})
	defer restore2()
	if got := ExtractRequestLocale(context.Background(), "system"); got != LocaleEnUS {
		t.Fatalf("unknown OS locale should fall back to en-US: got %q, want en-US", got)
	}
}

func TestCatalog_ConcurrentReadRaceFree(t *testing.T) {
	t.Parallel()

	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			loc := LocaleZhCN
			if idx%2 == 0 {
				loc = LocaleEnUS
			}
			for j := 0; j < 200; j++ {
				msg := RenderError(loc, contracts.ReasonProjectPathContainsVerdorRoot, map[string]string{
					"target_name":      "VerdorDesktop",
					"runtime_dir_name": ".verdor-dev",
				})
				if msg == "" {
					t.Errorf("empty rendered message for %s", loc)
					return
				}
				_ = T(loc, "common.retry", nil)
			}
		}(i)
	}
	wg.Wait()
}

var placeholderRegex = regexp.MustCompile(`\{([a-zA-Z0-9_.-]+)\}`)

func extractPlaceholders(s string) []string {
	matches := placeholderRegex.FindAllStringSubmatch(s, -1)
	if len(matches) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(matches))
	out := make([]string, 0, len(matches))
	for _, m := range matches {
		if _, dup := seen[m[1]]; dup {
			continue
		}
		seen[m[1]] = struct{}{}
		out = append(out, m[1])
	}
	slices.Sort(out)
	return out
}
