package pluginsdk

import (
	"context"
	"testing"

	"google.golang.org/grpc/metadata"
)

func TestNormalizeLocale(t *testing.T) {
	t.Parallel()

	cases := []struct {
		raw  string
		want string
	}{
		{"zh-CN", LocaleZhCN},
		{"zh-cn", LocaleZhCN},
		{"zh", LocaleZhCN},
		{"zh-TW", LocaleZhCN},
		{"zh-HK", LocaleZhCN},
		{"zh_CN.UTF-8", LocaleZhCN},
		{"en-US", LocaleEnUS},
		{"en-GB", LocaleEnUS},
		{"fr-FR", LocaleEnUS},
		{"", LocaleEnUS},
	}
	for _, tc := range cases {
		if got := NormalizeLocale(tc.raw); got != tc.want {
			t.Errorf("NormalizeLocale(%q)=%q, want %q", tc.raw, got, tc.want)
		}
	}
}

func TestLocaleFromContext(t *testing.T) {
	t.Parallel()

	if got := LocaleFromContext(context.Background()); got != LocaleEnUS {
		t.Fatalf("empty ctx=%q, want en-US", got)
	}

	inCtx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(MetadataClientLocale, "zh-TW"))
	if got := LocaleFromContext(inCtx); got != LocaleZhCN {
		t.Fatalf("incoming md=%q, want zh-CN", got)
	}

	outCtx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs(MetadataClientLocale, "zh-CN"))
	if got := LocaleFromContext(outCtx); got != LocaleZhCN {
		t.Fatalf("outgoing md=%q, want zh-CN", got)
	}

	explicitCtx := WithLocale(inCtx, "en-US")
	if got := LocaleFromContext(explicitCtx); got != LocaleEnUS {
		t.Fatalf("WithLocale override=%q, want en-US", got)
	}
}
