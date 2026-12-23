package bgtrack_test

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/harness/bgtrack"
)

func TestSafeFileTailer_RegularFileIncrementalTruncateAndDelete(t *testing.T) {
	rootDir := t.TempDir()
	logFile := filepath.Join(rootDir, "sub", "task.log")
	if err := os.MkdirAll(filepath.Dir(logFile), 0o700); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(logFile, []byte("hello world\n"), 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}

	tailer := bgtrack.NewSafeFileTailer([]string{rootDir})

	// 1. 有界分段读取（maxBytes=5），随后自偏移 5 续读剩余部分。
	chunk1, next1, exists, err := tailer.ReadDelta(logFile, 0, 5)
	if err != nil || !exists || string(chunk1) != "hello" || next1 != 5 {
		t.Fatalf("chunk1 = (%q, %d, %v, %v), want (\"hello\", 5, true, nil)", string(chunk1), next1, exists, err)
	}

	chunk2, next2, exists, err := tailer.ReadDelta(logFile, next1, 64)
	if err != nil || !exists || string(chunk2) != " world\n" || next2 != 12 {
		t.Fatalf("chunk2 = (%q, %d, %v, %v), want (\" world\\n\", 12, true, nil)", string(chunk2), next2, exists, err)
	}

	// 2. 无新增字节时返回空切片与相同偏移。
	chunk3, next3, exists, err := tailer.ReadDelta(logFile, next2, 64)
	if err != nil || !exists || len(chunk3) != 0 || next3 != 12 {
		t.Fatalf("idle read = (%q, %d, %v, %v), want (\"\", 12, true, nil)", string(chunk3), next3, exists, err)
	}

	// 3. 文件被截断重建（体积小于原偏移 12）-> 自动从 0 重读。
	if err := os.WriteFile(logFile, []byte("reset!"), 0o600); err != nil {
		t.Fatalf("truncate rewrite: %v", err)
	}
	chunk4, next4, exists, err := tailer.ReadDelta(logFile, next3, 64)
	if err != nil || !exists || string(chunk4) != "reset!" || next4 != 6 {
		t.Fatalf("truncated read = (%q, %d, %v, %v), want (\"reset!\", 6, true, nil)", string(chunk4), next4, exists, err)
	}

	// 4. 文件被外部引擎提前删除 -> 平滑返回 exists=false, err=nil。
	if err := os.Remove(logFile); err != nil {
		t.Fatalf("remove: %v", err)
	}
	chunk5, next5, exists, err := tailer.ReadDelta(logFile, next4, 64)
	if err != nil || exists || len(chunk5) != 0 || next5 != next4 {
		t.Fatalf("deleted read = (%q, %d, %v, %v), want (\"\", %d, false, nil)", string(chunk5), next5, exists, err, next4)
	}
}

func TestSafeFileTailer_TempDirAndMacOSTmpSymlinkCompatibility(t *testing.T) {
	// 场景 A：通过默认自动合并的 os.TempDir() 读取常规文件。
	tailer := bgtrack.NewSafeFileTailer(nil)
	tmpFile, err := os.CreateTemp(os.TempDir(), "bgtrack-safe-tail-*.log")
	if err != nil {
		t.Fatalf("create temp file: %v", err)
	}
	tmpPath := tmpFile.Name()
	t.Cleanup(func() { _ = os.Remove(tmpPath) })
	if _, err := tmpFile.WriteString("from os.TempDir\n"); err != nil {
		t.Fatalf("write temp file: %v", err)
	}
	_ = tmpFile.Close()

	data, next, exists, err := tailer.ReadDelta(tmpPath, 0, 1024)
	if err != nil || !exists || string(data) != "from os.TempDir\n" || next != int64(len("from os.TempDir\n")) {
		t.Fatalf("ReadDelta(os.TempDir) = (%q, %d, %v, %v)", string(data), next, exists, err)
	}

	// 场景 B：在 Unix/macOS 下通过 /tmp/... 路径访问常规文件（macOS 上 /tmp -> /private/tmp）。
	if runtime.GOOS != "windows" {
		if _, statErr := os.Stat("/tmp"); statErr == nil {
			f, err := os.CreateTemp("/tmp", "bgtrack-macos-tmp-*.log")
			if err != nil {
				t.Fatalf("create /tmp file: %v", err)
			}
			slashTmpPath := filepath.Join("/tmp", filepath.Base(f.Name()))
			t.Cleanup(func() { _ = os.Remove(slashTmpPath) })
			if _, err := f.WriteString("via /tmp symlink root\n"); err != nil {
				t.Fatalf("write /tmp file: %v", err)
			}
			_ = f.Close()

			data, next, exists, err := tailer.ReadDelta(slashTmpPath, 0, 1024)
			if err != nil || !exists || string(data) != "via /tmp symlink root\n" || next != int64(len("via /tmp symlink root\n")) {
				t.Fatalf("ReadDelta(/tmp/...) = (%q, %d, %v, %v)", string(data), next, exists, err)
			}

			// 即使调用方仅显式传入已规范化的 /private/tmp/<subDir>，目标仍使用 /tmp/<subDir>/file 也能安全匹配。
			subDir, err := os.MkdirTemp("/tmp", "bgtrack-canon-root-*")
			if err != nil {
				t.Fatalf("mkdir /tmp sub: %v", err)
			}
			t.Cleanup(func() { _ = os.RemoveAll(subDir) })
			canonSubDir, err := filepath.EvalSymlinks(subDir)
			if err != nil {
				t.Fatalf("EvalSymlinks: %v", err)
			}
			targetViaSlashTmp := filepath.Join("/tmp", filepath.Base(subDir), "out.log")
			if err := os.WriteFile(targetViaSlashTmp, []byte("canonical match\n"), 0o600); err != nil {
				t.Fatalf("write target: %v", err)
			}
			strictTailer := bgtrack.NewSafeFileTailer([]string{canonSubDir})
			data, _, exists, err = strictTailer.ReadDelta(targetViaSlashTmp, 0, 1024)
			if err != nil || !exists || string(data) != "canonical match\n" {
				t.Fatalf("ReadDelta via /tmp with canonical root = (%q, %v, %v)", string(data), exists, err)
			}
		}
	}
}

func TestSafeFileTailer_RejectsSymlinkEscapeAndDirectory(t *testing.T) {
	allowedDir := t.TempDir()
	outsideDir := t.TempDir()
	outsideSecret := filepath.Join(outsideDir, "secret.txt")
	if err := os.WriteFile(outsideSecret, []byte("TOP_SECRET_DATA"), 0o600); err != nil {
		t.Fatalf("write outside secret: %v", err)
	}

	tailer := bgtrack.NewSafeFileTailer([]string{allowedDir})

	// 1. 根内文件软链指向根外文件（即便目标也在 TempDir 内，软链本身亦被 Lstat 必拒）。
	linkToOutside := filepath.Join(allowedDir, "evil-outside.log")
	if err := os.Symlink(outsideSecret, linkToOutside); err != nil {
		t.Fatalf("symlink outside: %v", err)
	}
	data, _, _, err := tailer.ReadDelta(linkToOutside, 0, 1024)
	if !errors.Is(err, bgtrack.ErrUnsafeLogPath) || len(data) != 0 {
		t.Fatalf("expected ErrUnsafeLogPath for symlink to outside file, got data=%q err=%v", string(data), err)
	}

	// 2. 根内文件软链指向 /etc/passwd（Unix）。
	if runtime.GOOS != "windows" {
		linkToEtc := filepath.Join(allowedDir, "evil-passwd.log")
		if err := os.Symlink("/etc/passwd", linkToEtc); err != nil {
			t.Fatalf("symlink /etc/passwd: %v", err)
		}
		data, _, _, err = tailer.ReadDelta(linkToEtc, 0, 1024)
		if !errors.Is(err, bgtrack.ErrUnsafeLogPath) || len(data) != 0 {
			t.Fatalf("expected ErrUnsafeLogPath for /etc/passwd symlink, got data=%q err=%v", string(data), err)
		}

		// 3. 根内中间目录软链指向 /etc。
		linkDir := filepath.Join(allowedDir, "etc-link")
		if err := os.Symlink("/etc", linkDir); err != nil {
			t.Fatalf("symlink /etc dir: %v", err)
		}
		data, _, _, err = tailer.ReadDelta(filepath.Join(linkDir, "passwd"), 0, 1024)
		if !errors.Is(err, bgtrack.ErrUnsafeLogPath) || len(data) != 0 {
			t.Fatalf("expected ErrUnsafeLogPath for symlinked parent dir, got data=%q err=%v", string(data), err)
		}
	}

	// 4. 目录本身不是常规文件，必须拒绝。
	subDir := filepath.Join(allowedDir, "subdir")
	if err := os.Mkdir(subDir, 0o700); err != nil {
		t.Fatalf("mkdir subdir: %v", err)
	}
	data, _, _, err = tailer.ReadDelta(subDir, 0, 1024)
	if !errors.Is(err, bgtrack.ErrUnsafeLogPath) || len(data) != 0 {
		t.Fatalf("expected ErrUnsafeLogPath for directory target, got data=%q err=%v", string(data), err)
	}
}

func TestSafeFileTailer_RejectsPathTraversalAndMalformedPaths(t *testing.T) {
	allowedDir := t.TempDir()
	tailer := bgtrack.NewSafeFileTailer([]string{allowedDir})

	badPaths := []struct {
		name string
		path string
	}{
		{name: "empty", path: ""},
		{name: "whitespace", path: "   "},
		{name: "relative", path: "relative/file.log"},
		{name: "nul byte", path: filepath.Join(allowedDir, "a\x00b.log")},
		{name: "raw dotdot traversal", path: allowedDir + string(filepath.Separator) + ".." + string(filepath.Separator) + ".." + string(filepath.Separator) + "etc" + string(filepath.Separator) + "passwd"},
		{name: "cleaned outside root", path: "/etc/passwd"},
		{name: "dotdot inside allowed", path: allowedDir + "/sub/../ok.log"},
	}

	for _, tc := range badPaths {
		t.Run(tc.name, func(t *testing.T) {
			data, _, _, err := tailer.ReadDelta(tc.path, 0, 1024)
			if !errors.Is(err, bgtrack.ErrUnsafeLogPath) {
				t.Fatalf("ReadDelta(%q) expected ErrUnsafeLogPath, got err=%v", tc.path, err)
			}
			if len(data) != 0 || strings.Contains(string(data), "root:") {
				t.Fatalf("ReadDelta(%q) leaked unexpected data: %q", tc.path, string(data))
			}
		})
	}
}
