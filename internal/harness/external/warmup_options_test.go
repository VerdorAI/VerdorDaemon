package external

import "testing"

func TestWarmupOptionIsolation(t *testing.T) {
	for _, opts := range []map[string]string{nil, {}, {"session_dir": "\u3000原目录 "}} {
		before := opts["session_dir"]
		got := writableWarmupOptions(opts)
		if got["session_dir"] != before {
			t.Fatalf("copy changed value: %q", got)
		}
		got["session_dir"] = "temporary"
		if opts["session_dir"] != before {
			t.Fatal("warmup mutated launch options")
		}
	}
}

func TestOptionValueWhitespace(t *testing.T) {
	if optionValue(nil, "k") != "" || optionValue(map[string]string{"k": "\u3000值\t"}, "k") != "值" {
		t.Fatal("unexpected trimmed option")
	}
}
