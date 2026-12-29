package workspace

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func runTestGitCmd(t *testing.T, dir string, stdin []byte, args ...string) string {
	t.Helper()
	cmd := exec.CommandContext(context.Background(), "git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(),
		"GIT_TERMINAL_PROMPT=0",
		"LC_ALL=C",
		"GIT_AUTHOR_NAME=Test",
		"GIT_AUTHOR_EMAIL=test@example.com",
		"GIT_COMMITTER_NAME=Test",
		"GIT_COMMITTER_EMAIL=test@example.com",
	)
	if stdin != nil {
		cmd.Stdin = bytes.NewReader(stdin)
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
	}
	return string(out)
}

func TestComputeGitBlobSHA1MatchesGitHashObject(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	cases := [][]byte{
		{},
		[]byte("hello world\n"),
		[]byte("no trailing newline"),
		[]byte("line1\r\nline2\r\n"),
		{0x00, 0x01, 0x02, 0xff, 'a', 'b'},
	}
	for _, data := range cases {
		got := ComputeGitBlobSHA1(data)
		want := strings.TrimSpace(runTestGitCmd(t, dir, data, "hash-object", "--stdin"))
		if got != want {
			t.Fatalf("ComputeGitBlobSHA1(%q) = %s, want %s", data, got, want)
		}
	}

	crlf := []byte("alpha\r\nbeta\r\n")
	lf := []byte("alpha\nbeta\n")
	if ComputeNormalizedLFBlobSHA1(crlf) != ComputeGitBlobSHA1(lf) {
		t.Fatalf("ComputeNormalizedLFBlobSHA1 did not normalize CRLF to LF")
	}
}

func TestComputeLineDiffStatsMatchesGitDiffNumstat(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	runTestGitCmd(t, dir, nil, "init", "-q")

	cases := []struct {
		name string
		base []byte
		cur  []byte
	}{
		{
			name: "create_file",
			base: nil,
			cur:  []byte("a\nb\nc\n"),
		},
		{
			name: "delete_file",
			base: []byte("a\nb\n"),
			cur:  nil,
		},
		{
			name: "empty_to_empty",
			base: []byte{},
			cur:  []byte{},
		},
		{
			name: "no_trailing_newline_added_line",
			base: []byte("alpha"),
			cur:  []byte("alpha\nbeta"),
		},
		{
			name: "middle_insert_and_delete",
			base: []byte("1\n2\n3\n4\n5\n"),
			cur:  []byte("1\n2\n3x\n3y\n5\n"),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotAdd, gotDel, gotBin := ComputeLineDiffStats(tc.base, tc.cur)
			if gotBin {
				t.Fatalf("expected non-binary diff for %s", tc.name)
			}
			fA := filepath.Join(dir, tc.name+"_a.txt")
			fB := filepath.Join(dir, tc.name+"_b.txt")
			if err := os.WriteFile(fA, tc.base, 0o600); err != nil {
				t.Fatalf("write base: %v", err)
			}
			if err := os.WriteFile(fB, tc.cur, 0o600); err != nil {
				t.Fatalf("write cur: %v", err)
			}
			cmd := exec.CommandContext(context.Background(), "git", "diff", "--no-index", "--numstat", "-z", fA, fB)
			out, _ := cmd.Output()
			stats := parseGitNumstatZ(string(out), "")
			var wantAdd, wantDel uint32
			for _, st := range stats {
				wantAdd = st.additions
				wantDel = st.deletions
			}
			if gotAdd != wantAdd || gotDel != wantDel {
				t.Fatalf("%s: ComputeLineDiffStats = +%d -%d, want git diff +%d -%d", tc.name, gotAdd, gotDel, wantAdd, wantDel)
			}
		})
	}

	// CRLF 归一化：双侧仅行尾差异计为 +0 -0。
	add, del, isBin := ComputeLineDiffStats([]byte("one\ntwo\n"), []byte("one\r\ntwo\r\n"))
	if isBin || add != 0 || del != 0 {
		t.Fatalf("expected CRLF normalized diff 0/0, got +%d -%d bin=%v", add, del, isBin)
	}

	// 二进制与超大文件守卫。
	if _, _, bin := ComputeLineDiffStats([]byte("ok\n"), []byte("ab\x00cd")); !bin {
		t.Fatalf("expected NUL buffer to be classified as binary")
	}
	oversize := bytes.Repeat([]byte("a"), int(DefaultEditDiffMaxFileBytes)+16)
	if _, _, bin := ComputeLineDiffStats(nil, oversize); !bin {
		t.Fatalf("expected >2MiB buffer to be classified as binary")
	}
}

func TestHashWorktreeFileBlobGuards(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	// 1. 不存在文件返回 exists=false。
	sha, content, isBin, exists, err := HashWorktreeFileBlob(dir, "missing.go", 0)
	if err != nil || exists || isBin || sha != "" || content != nil {
		t.Fatalf("missing file unexpected result: sha=%q bin=%v exists=%v err=%v", sha, isBin, exists, err)
	}

	// 2. 常规文本与二进制文件。
	if err := os.WriteFile(filepath.Join(dir, "hello.txt"), []byte("hi\n"), 0o600); err != nil {
		t.Fatalf("write hello.txt: %v", err)
	}
	sha, content, isBin, exists, err = HashWorktreeFileBlob(dir, "hello.txt", 0)
	if err != nil || !exists || isBin || string(content) != "hi\n" || sha != ComputeGitBlobSHA1([]byte("hi\n")) {
		t.Fatalf("regular text unexpected result: sha=%q content=%q bin=%v exists=%v err=%v", sha, content, isBin, exists, err)
	}

	if err := os.WriteFile(filepath.Join(dir, "bin.dat"), []byte{0x89, 'P', 'N', 'G', 0x00, 0x01}, 0o600); err != nil {
		t.Fatalf("write bin.dat: %v", err)
	}
	sha, content, isBin, exists, err = HashWorktreeFileBlob(dir, "bin.dat", 0)
	if err != nil || !exists || !isBin || sha == "" || content != nil {
		t.Fatalf("binary file unexpected result: sha=%q bin=%v exists=%v err=%v", sha, isBin, exists, err)
	}

	// 3. 子模块/目录守卫：绝不返回 exists=false。
	if err := os.MkdirAll(filepath.Join(dir, "submod"), 0o700); err != nil {
		t.Fatalf("mkdir submod: %v", err)
	}
	sha, _, isBin, exists, err = HashWorktreeFileBlob(dir, "submod", 0)
	if err != nil || !exists || !isBin || sha != "" {
		t.Fatalf("directory/submodule guard failed: sha=%q bin=%v exists=%v err=%v", sha, isBin, exists, err)
	}

	// 4. 软链守卫：绝不返回 exists=false。
	if runtime.GOOS != "windows" {
		if err := os.Symlink("hello.txt", filepath.Join(dir, "link.txt")); err != nil {
			t.Fatalf("symlink: %v", err)
		}
		sha, _, isBin, exists, err = HashWorktreeFileBlob(dir, "link.txt", 0)
		if err != nil || !exists || !isBin || sha != "" {
			t.Fatalf("symlink guard failed: sha=%q bin=%v exists=%v err=%v", sha, isBin, exists, err)
		}
	}

	// 5. 拒绝越界路径与 .git 段。
	for _, bad := range []string{"../escape.txt", "/etc/passwd", ".git/HEAD", "a/.git/config"} {
		if _, _, _, _, err := HashWorktreeFileBlob(dir, bad, 0); err == nil {
			t.Fatalf("expected invalid path %q to be rejected", bad)
		}
	}
}
