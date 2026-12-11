package supervisor

import (
	"os"
	"runtime"
	"testing"
)

func TestProcessOpenFDCount_TracksFileOpenAndClose(t *testing.T) {
	if runtime.GOOS != "darwin" && runtime.GOOS != "linux" {
		t.Skip("FD count inspection only supported on darwin and linux")
	}

	baseCount, ok := ProcessOpenFDCount(os.Getpid())
	if !ok || baseCount <= 0 {
		t.Fatalf("expected positive FD count for self pid, got count=%d ok=%v", baseCount, ok)
	}

	const batch = 16
	files := make([]*os.File, 0, batch)
	dir := t.TempDir()
	for i := 0; i < batch; i++ {
		f, err := os.CreateTemp(dir, "fdcount-*")
		if err != nil {
			for _, opened := range files {
				_ = opened.Close()
			}
			t.Fatalf("create temp file %d: %v", i, err)
		}
		files = append(files, f)
	}
	afterOpen, ok := ProcessOpenFDCount(os.Getpid())
	if !ok {
		for _, opened := range files {
			_ = opened.Close()
		}
		t.Fatalf("expected ok after opening temp files")
	}
	if afterOpen <= baseCount {
		for _, opened := range files {
			_ = opened.Close()
		}
		t.Fatalf("expected FD count to increase after opening %d files: before=%d after=%d", batch, baseCount, afterOpen)
	}

	for _, opened := range files {
		_ = opened.Close()
	}
	afterClose, ok := ProcessOpenFDCount(os.Getpid())
	if !ok {
		t.Fatalf("expected ok after closing temp files")
	}
	if afterClose >= afterOpen {
		t.Fatalf("expected FD count to decrease after closing %d files: afterOpen=%d afterClose=%d", batch, afterOpen, afterClose)
	}

	if cnt, invalidOK := ProcessOpenFDCount(0); invalidOK || cnt != 0 {
		t.Fatalf("expected (0, false) for invalid pid 0, got (%d, %v)", cnt, invalidOK)
	}
	if cnt, negOK := ProcessOpenFDCount(-1); negOK || cnt != 0 {
		t.Fatalf("expected (0, false) for negative pid, got (%d, %v)", cnt, negOK)
	}
}

func TestProcessOpenFileSoftLimit(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("RLIMIT_NOFILE only applies to unix")
	}
	limit, ok := ProcessOpenFileSoftLimit()
	if !ok || limit == 0 {
		t.Fatalf("expected positive RLIMIT_NOFILE soft limit on unix, got limit=%d ok=%v", limit, ok)
	}
}
