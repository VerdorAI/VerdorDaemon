package modelid

import "testing"

func TestStripProviderPrefix(t *testing.T) {
	for _, tc := range []struct{ provider, id, want string }{
		{"acme", "ACME / acme/ org/model", "org/model"},
		{"acme", "org/acme/model", "org/acme/model"},
		{"acme", "acme/acme/", "acme/"},
		{"acme", "acme::model", "acme::model"},
		{"", "acme/model", "acme/model"},
	} {
		if got := StripProviderPrefix(tc.provider, tc.id); got != tc.want {
			t.Errorf("(%q, %q): got %q, want %q", tc.provider, tc.id, got, tc.want)
		}
	}
}
