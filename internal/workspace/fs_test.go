package workspace

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestWorkspaceFilesystemBoundary(t *testing.T) {
	ctx := context.Background()
	m := NewManager()
	root, outside := t.TempDir(), t.TempDir()
	writeFixture(t, outside, "private.txt", []byte("outside contents"))
	if err := os.Symlink(outside, filepath.Join(root, "outside")); err != nil {
		t.Fatal(err)
	}
	writeFixture(t, root, "inside/note.txt", []byte("工作区正文"))
	if err := os.Symlink("inside", filepath.Join(root, "local-link")); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		dir, file string
		want      error
	}{
		{"../", "../private.txt", contracts.ErrInvalidArgument},
		{"outside", "outside/private.txt", os.ErrPermission},
	} {
		t.Run(tc.dir, func(t *testing.T) {
			if _, err := m.ListDirectory(ctx, root, tc.dir, true); !errors.Is(err, tc.want) {
				t.Fatalf("ListDirectory: got %v, want %v", err, tc.want)
			}
			if _, err := m.ReadWorkspaceFile(ctx, root, tc.file, 0, 0, false); !errors.Is(err, tc.want) {
				t.Fatalf("ReadWorkspaceFile: got %v, want %v", err, tc.want)
			}
		})
	}
	resp, err := m.ReadWorkspaceFile(ctx, root, "local-link/note.txt", 0, 0, false)
	if err != nil || resp.GetTextContent() != "工作区正文" {
		t.Fatalf("in-root link: %v, %v", resp, err)
	}
	// 验证仓内相对路径归一化（./ 与不越界的 ../）正常放行，但越界 ../ 与绝对路径严格拒绝。
	relResp, err := m.ReadWorkspaceFile(ctx, root, "./inside/sub/../note.txt", 0, 0, false)
	if err != nil || relResp.GetTextContent() != "工作区正文" {
		t.Fatalf("normalized in-root relative path: %v, %v", relResp, err)
	}
	if _, err := m.ReadWorkspaceFile(ctx, root, "inside/../../private.txt", 0, 0, false); !errors.Is(err, contracts.ErrInvalidArgument) {
		t.Fatalf("escaping nested relative path should fail with ErrInvalidArgument, got: %v", err)
	}
	if _, err := m.ReadWorkspaceFile(ctx, root, "/Users/xiaolfeng/project-worktree", 0, 0, false); !errors.Is(err, contracts.ErrInvalidArgument) {
		t.Fatalf("absolute path should fail with ErrInvalidArgument, got: %v", err)
	}
	// 验证 ListDirectory 对仓内目录相对软链返回 IsDir=true，对逃逸出根的外部目录软链保持 IsDir=false 且不中断列举。
	rootList, err := m.ListDirectory(ctx, root, "", true)
	if err != nil {
		t.Fatalf("ListDirectory root: %v", err)
	}
	entryByName := make(map[string]bool)
	for _, entry := range rootList.GetEntries() {
		entryByName[entry.GetName()] = entry.GetIsDir()
	}
	if !entryByName["local-link"] {
		t.Fatalf("expected in-root directory symlink local-link to have IsDir=true, got %+v", entryByName)
	}
	if entryByName["outside"] {
		t.Fatalf("expected escaping directory symlink outside to have IsDir=false, got %+v", entryByName)
	}
	linkDirList, err := m.ListDirectory(ctx, root, "local-link", true)
	if err != nil || len(linkDirList.GetEntries()) != 1 || linkDirList.GetEntries()[0].GetPath() != "local-link/note.txt" {
		t.Fatalf("ListDirectory(local-link) unexpected: %+v, %v", linkDirList, err)
	}
	if _, err := m.ReadWorkspaceFile(ctx, root, "inside", 1, 16, false); !errors.Is(err, contracts.ErrInvalidArgument) {
		t.Fatalf("reading a directory: %v", err)
	}
}

func TestReadWorkspaceFilePagination(t *testing.T) {
	ctx := context.Background()
	m := NewManager()
	root := t.TempDir()
	head := strings.Repeat("a", 262143)
	tail := "幽篁预览\n"
	content := head + tail
	writeFixture(t, root, "source.txt", []byte(content))
	first, err := m.ReadWorkspaceFile(ctx, root, "source.txt", 0, 300_000, false)
	if err != nil || !first.GetTruncated() || first.GetIsBinary() || first.GetTextContent() != head {
		t.Fatalf("first page: size=%d truncated=%v binary=%v err=%v",
			len(first.GetTextContent()), first.GetTruncated(), first.GetIsBinary(), err)
	}
	next, err := m.ReadWorkspaceFile(ctx, root, "source.txt", uint32(len(first.GetTextContent())), 24, false)
	wantHash := fmt.Sprintf("%x", sha256.Sum256([]byte(content)))
	if err != nil || next.GetTruncated() || next.GetTextContent() != tail ||
		next.GetTotalBytes() != uint64(len(content)) || next.GetSha256() != wantHash || first.GetSha256() != wantHash {
		t.Fatalf("next page: %v, %v", next, err)
	}
}

func TestReadWorkspaceFilePreviewPolicy(t *testing.T) {
	ctx := context.Background()
	m := NewManager()
	root := t.TempDir()
	png := []byte("\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR")
	gif := []byte("GIF89a\x01\x00\x01\x00\x80\x00\x00\x00\x00\x00\xff\xff\xff;")
	svg := []byte("<?xml version=\"1.0\"?><svg xmlns=\"http://www.w3.org/2000/svg\">幽篁</svg>")
	largePNG := append(bytes.Clone(png), make([]byte, 2_097_152)...)
	lateNUL := append(bytes.Repeat([]byte("a"), 700), 0)
	for _, tc := range []struct {
		name, mime                      string
		data                            []byte
		allow, binary, image, truncated bool
	}{
		{"bitmap.png", "image/png", png, true, true, true, false},
		{"disabled.gif", "image/gif", gif, false, true, false, false},
		{"oversize.png", "image/png", largePNG, true, true, false, true},
		{"vector.svg", "image/svg+xml", svg, true, false, false, false},
		{"fake.png", "application/octet-stream", []byte{1, 0, 0xff}, true, true, false, false},
		{"late-nul.txt", "text/plain; charset=utf-8", lateNUL, true, true, false, false},
		{"invalid.txt", "text/plain; charset=utf-8", []byte{0xff, 'a'}, true, true, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			writeFixture(t, root, tc.name, tc.data)
			resp, err := m.ReadWorkspaceFile(ctx, root, tc.name, 0, 128, tc.allow)
			if err != nil || resp.GetIsBinary() != tc.binary || resp.GetTruncated() != tc.truncated ||
				resp.GetDetectedMime() != tc.mime || resp.GetTotalBytes() != uint64(len(tc.data)) {
				t.Fatalf("preview metadata: %v, %v", resp, err)
			}
			if tc.image && !bytes.Equal(resp.GetBinaryData(), tc.data) || !tc.image && len(resp.GetBinaryData()) != 0 {
				t.Fatalf("unexpected binary payload length %d", len(resp.GetBinaryData()))
			}
			if tc.binary && resp.GetTextContent() != "" || !tc.binary && resp.GetTextContent() != string(tc.data) {
				t.Fatalf("unexpected text payload %q", resp.GetTextContent())
			}
		})
	}
}

func TestListDirectoryIgnoreAndStatus(t *testing.T) {
	ctx := context.Background()
	m := NewManager()
	root := initTempGitRepo(t)
	for name, contents := range map[string]string{
		".gitignore":               "ignored/\n*.log\n",
		"internal/.gitignore":      "!keep.log\ndrop.txt\n",
		"internal/keep.log":        "visible",
		"internal/drop.txt":        "nested ignored",
		"internal/service/auth.go": "package service\n// changed\n",
		"node_modules/lib.js":      "default ignored",
		"ignored/.gitignore":       "!kept.txt\n",
		"ignored/kept.txt":         "ancestor ignored",
		"a.txt":                    "lower",
		"B.txt":                    "upper",
	} {
		writeFixture(t, root, name, []byte(contents))
	}
	// 冷缓存态调用 ListDirectory 严禁同步触发 git fork，仍完整返回目录排序与 .gitignore 忽略标记。
	coldResp, err := m.ListDirectory(ctx, root, "", true)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range coldResp.GetEntries() {
		if entry.GetGitStatus() != "" {
			t.Fatalf("cold ListDirectory should not synchronously compute git status, got %v", entry)
		}
	}

	// 预热 GitStatus 后，ListDirectory 零 fork 复用预构建祖先目录徽标快照。
	if _, err := m.GitStatus(ctx, root); err != nil {
		t.Fatal(err)
	}
	resp, err := m.ListDirectory(ctx, root, "", true)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, entry := range resp.GetEntries() {
		names = append(names, entry.GetName())
		switch entry.GetName() {
		case ".git", "ignored", "node_modules":
			if !entry.GetIsIgnored() {
				t.Errorf("expected ignored entry: %v", entry)
			}
		case "internal":
			if entry.GetGitStatus() != "M" {
				t.Errorf("directory Git status: %v", entry)
			}
		}
	}
	if !slices.Equal(names, []string{".git", "ignored", "internal", "node_modules", ".gitignore", "a.txt", "B.txt", "README.md"}) {
		t.Fatalf("entry order: %v", names)
	}
	nested, err := m.ListDirectory(ctx, root, "internal", false)
	if err != nil || len(nested.GetEntries()) != 3 || nested.GetEntries()[2].GetPath() != "internal/keep.log" ||
		nested.GetEntries()[2].GetGitStatus() != "??" {
		t.Fatalf("nested visible entries: %v, %v", nested, err)
	}
	ignored, err := m.ListDirectory(ctx, root, "ignored", false)
	if err != nil || len(ignored.GetEntries()) != 0 {
		t.Fatalf("ignored ancestors: %v, %v", ignored, err)
	}
}

func TestListDirectoryTruncation(t *testing.T) {
	root := t.TempDir()
	for i := 2000; i >= 0; i-- {
		writeFixture(t, root, fmt.Sprintf("entry-%04d.txt", i), []byte("entry"))
	}
	resp, err := NewManager().ListDirectory(context.Background(), root, ".", false)
	if err != nil || !resp.GetTruncated() || len(resp.GetEntries()) != 2000 || resp.GetEntries()[1999].GetName() != "entry-1999.txt" {
		t.Fatalf("entries=%d truncated=%v err=%v", len(resp.GetEntries()), resp.GetTruncated(), err)
	}
}

func writeFixture(t *testing.T, root, rel string, contents []byte) {
	t.Helper()
	name := filepath.Join(root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(name), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(name, contents, 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestReadExternalFileAndHandler(t *testing.T) {
	ctx := context.Background()
	m := NewManager()
	handler := NewWorkspaceServiceHandler(m, nil)

	fakeHome := t.TempDir()
	t.Setenv("HOME", fakeHome)

	extDir := t.TempDir()
	writeFixture(t, fakeHome, "notes/guide.md", []byte("# 外部文档\n正文内容"))
	writeFixture(t, extDir, "image.png", []byte("\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR"))
	writeFixture(t, extDir, "icon.svg", []byte("<svg xmlns=\"http://www.w3.org/2000/svg\"></svg>"))
	if err := os.Symlink(filepath.Join(fakeHome, "notes", "guide.md"), filepath.Join(extDir, "link-guide.md")); err != nil {
		t.Fatal(err)
	}

	// 1. 支持 ~/ 家目录展开与 ResolvedPath 返回真实规范路径
	tildeResp, err := m.ReadExternalFile(ctx, "~/notes/guide.md", 0, 0, false)
	if err != nil {
		t.Fatalf("ReadExternalFile tilde failed: %v", err)
	}
	wantReal, err := filepath.EvalSymlinks(filepath.Join(fakeHome, "notes", "guide.md"))
	if err != nil {
		t.Fatal(err)
	}
	if tildeResp.GetTextContent() != "# 外部文档\n正文内容" || tildeResp.GetResolvedPath() != filepath.ToSlash(wantReal) {
		t.Fatalf("unexpected tilde response: content=%q resolved=%q want=%q",
			tildeResp.GetTextContent(), tildeResp.GetResolvedPath(), filepath.ToSlash(wantReal))
	}

	// 2. 支持外部软链跟随并归一化 ResolvedPath，支持分段读取
	linkResp, err := m.ReadExternalFile(ctx, filepath.Join(extDir, "link-guide.md"), 0, 6, false)
	if err != nil || !linkResp.GetTruncated() || linkResp.GetResolvedPath() != filepath.ToSlash(wantReal) {
		t.Fatalf("symlink external read failed: %+v, err=%v", linkResp, err)
	}
	nextResp, err := m.ReadExternalFile(ctx, linkResp.GetResolvedPath(), uint32(len(linkResp.GetTextContent())), 64, false)
	if err != nil || nextResp.GetTruncated() || linkResp.GetTextContent()+nextResp.GetTextContent() != "# 外部文档\n正文内容" {
		t.Fatalf("external pagination failed: first=%q next=%q err=%v",
			linkResp.GetTextContent(), nextResp.GetTextContent(), err)
	}

	// 3. 支持安全位图与 SVG
	imgResp, err := m.ReadExternalFile(ctx, filepath.Join(extDir, "image.png"), 0, 0, true)
	if err != nil || !imgResp.GetIsBinary() || imgResp.GetDetectedMime() != "image/png" || len(imgResp.GetBinaryData()) == 0 {
		t.Fatalf("external png failed: %+v, err=%v", imgResp, err)
	}
	svgResp, err := m.ReadExternalFile(ctx, filepath.Join(extDir, "icon.svg"), 0, 0, true)
	if err != nil || svgResp.GetIsBinary() || svgResp.GetDetectedMime() != "image/svg+xml" {
		t.Fatalf("external svg failed: %+v, err=%v", svgResp, err)
	}
	hugePng := append([]byte{0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a}, bytes.Repeat([]byte{0x00}, maxImageBytes)...)
	writeFixture(t, extDir, "huge.png", hugePng)
	hugeResp, err := m.ReadExternalFile(ctx, filepath.Join(extDir, "huge.png"), 0, 0, true)
	if err != nil || !hugeResp.GetTruncated() || len(hugeResp.GetBinaryData()) != 0 {
		t.Fatalf("oversized external png should omit binary payload: %+v, err=%v", hugeResp, err)
	}

	// 4. 非法路径/目录/非目录父段/不存在文件错误码与 gRPC Handler 映射
	for _, bad := range []struct {
		path string
		code codes.Code
	}{
		{"", codes.InvalidArgument},
		{"relative/file.txt", codes.InvalidArgument},
		{"~someone/file.txt", codes.InvalidArgument},
		{extDir, codes.InvalidArgument},
		{filepath.Join(fakeHome, "notes", "guide.md", "sub"), codes.InvalidArgument},
		{filepath.Join(extDir, "missing.txt"), codes.NotFound},
	} {
		_, gErr := handler.ReadExternalFile(ctx, &corev1.ReadExternalFileRequest{Path: bad.path})
		if status.Code(gErr) != bad.code {
			t.Fatalf("handler.ReadExternalFile(%q): got code %v (%v), want %v", bad.path, status.Code(gErr), gErr, bad.code)
		}
	}
}

func TestWriteWorkspaceFileAndCAS(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "src"), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(root, "src", "app.ts"), []byte("export const a = 1;\n"), 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := os.Symlink(filepath.Join(root, "src", "app.ts"), filepath.Join(root, "src", "link.ts")); err != nil {
		t.Fatalf("symlink: %v", err)
	}

	m := NewManager()
	handler := NewWorkspaceServiceHandler(m, nil)

	initial, err := m.ReadWorkspaceFile(ctx, root, "src/app.ts", 0, 0, false)
	if err != nil {
		t.Fatalf("ReadWorkspaceFile: %v", err)
	}

	// 1. 乐观锁匹配时正常写回并更新 SHA-256
	updated, err := handler.WriteWorkspaceFile(ctx, &corev1.WriteWorkspaceFileRequest{
		WorkspaceRoot:  root,
		RelativePath:   "src/app.ts",
		TextContent:    "export const a = 2;\n",
		ExpectedSha256: initial.GetSha256(),
	})
	if err != nil {
		t.Fatalf("WriteWorkspaceFile: %v", err)
	}
	if updated.GetSha256() == "" || updated.GetSha256() == initial.GetSha256() {
		t.Fatalf("expected updated sha256, got %q", updated.GetSha256())
	}
	reRead, err := m.ReadWorkspaceFile(ctx, root, "src/app.ts", 0, 0, false)
	if err != nil || reRead.GetTextContent() != "export const a = 2;\n" || reRead.GetSha256() != updated.GetSha256() {
		t.Fatalf("reRead mismatch: resp=%+v err=%v", reRead, err)
	}

	// 2. 过期 expected_sha256 返回 FailedPrecondition
	if _, err := handler.WriteWorkspaceFile(ctx, &corev1.WriteWorkspaceFileRequest{
		WorkspaceRoot:  root,
		RelativePath:   "src/app.ts",
		TextContent:    "export const a = 3;\n",
		ExpectedSha256: initial.GetSha256(),
	}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition on stale sha256, got %v", err)
	}

	// 3. 拒绝符号链接、目录、路径越界与含 NUL 内容
	for _, tc := range []struct {
		rel  string
		body string
		code codes.Code
	}{
		{"src/link.ts", "hijack", codes.PermissionDenied},
		{"src", "dir", codes.InvalidArgument},
		{"../outside.txt", "escape", codes.InvalidArgument},
		{"src/app.ts", "bad\x00byte", codes.InvalidArgument},
	} {
		if _, err := handler.WriteWorkspaceFile(ctx, &corev1.WriteWorkspaceFileRequest{
			WorkspaceRoot: root,
			RelativePath:  tc.rel,
			TextContent:   tc.body,
		}); status.Code(err) != tc.code {
			t.Fatalf("WriteWorkspaceFile(%q): got %v, want %v", tc.rel, status.Code(err), tc.code)
		}
	}
}
