//go:build unix

package bgtrack_test

import (
	"errors"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/harness/bgtrack"
)

func TestSafeFileTailer_RejectsUnixFIFOWithoutBlocking(t *testing.T) {
	allowedDir := t.TempDir()
	fifoPath := filepath.Join(allowedDir, "blocking.fifo")
	if err := syscall.Mkfifo(fifoPath, 0o600); err != nil {
		t.Fatalf("mkfifo: %v", err)
	}

	tailer := bgtrack.NewSafeFileTailer([]string{allowedDir})

	// 若未在 Open 前经 root.Lstat 校验 Mode().IsRegular()，只读打开无写端的 FIFO 将永久阻塞。
	data, _, _, err := tailer.ReadDelta(fifoPath, 0, 1024)
	if !errors.Is(err, bgtrack.ErrUnsafeLogPath) {
		t.Fatalf("expected ErrUnsafeLogPath for FIFO, got err=%v", err)
	}
	if len(data) != 0 {
		t.Fatalf("expected empty data for FIFO, got %q", string(data))
	}
}
