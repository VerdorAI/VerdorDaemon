package utility

import (
	"encoding/hex"
	"strings"
	"testing"
)

func TestWindowsPathForms(t *testing.T) {
	for _, tc := range []struct {
		raw, stripped, long string
		unc                 bool
	}{
		{" \t", "", "", false},
		{` c: `, `c:`, `\\?\C:\`, false},
		{`c:foo`, `c:foo`, `c:foo`, false},
		{`1:/foo`, `1:/foo`, `1:/foo`, false},
		{`\??\d:/甲/../乙`, `d:/甲/../乙`, `\\?\D:\乙`, false},
		{`\\.\pipe\name`, `\\.\pipe\name`, `\\.\pipe\name`, false},
		{`\\host\share\a\..`, `\\host\share\a\..`, `\\?\UNC\host\share`, true},
		{`\\?\unc\host\share`, `\\host\share`, `\\?\UNC\host\share`, true},
		// 链接分流只认既有 UNC 写法，不等同于先剥离前缀再判断。
		{`\\?\UnC\host\share`, `\\host\share`, `\\?\UNC\host\share`, false},
		{`\??\UNC\host\share`, `\\host\share`, `\\?\UNC\host\share`, false},
		{`//host/share`, `//host/share`, `\\?\UNC\host\share`, false},
	} {
		if got := StripWindowsExtendedPrefix(tc.raw); got != tc.stripped {
			t.Errorf("strip(%q) = %q, want %q", tc.raw, got, tc.stripped)
		}
		if got := EnsureWindowsLongPath(tc.raw); got != tc.long {
			t.Errorf("long(%q) = %q, want %q", tc.raw, got, tc.long)
		}
		if got := IsWindowsUNCPath(tc.raw); got != tc.unc {
			t.Errorf("UNC(%q) = %v", tc.raw, got)
		}
	}
}

func TestJunctionBufferBytes(t *testing.T) {
	buf, err := BuildMountPointReparseBuffer(`\\?\c:/😀`)
	if err != nil {
		t.Fatal(err)
	}
	const want = "030000a0280000000000120014000a00" +
		"5c003f003f005c0043003a005c003dd800de0000" +
		"43003a005c003dd800de0000"
	if hex.EncodeToString(buf) != want {
		t.Fatalf("junction = %x, want %s", buf, want)
	}
}

func TestJunctionBufferLimit(t *testing.T) {
	// 固定开销 28 字节，路径的每个 UTF-16 码元在两份名字中各占两字节。
	limit := `C:\` + strings.Repeat("😀", 2043)
	buf, err := BuildMountPointReparseBuffer(limit)
	if err != nil || len(buf) != 16384 {
		t.Fatalf("limit: len=%d err=%v", len(buf), err)
	}
	for _, raw := range []string{"", " \t", limit + "x"} {
		if buf, err := BuildMountPointReparseBuffer(raw); buf != nil || err == nil {
			t.Errorf("accepted invalid path of length %d", len(raw))
		}
	}
}
