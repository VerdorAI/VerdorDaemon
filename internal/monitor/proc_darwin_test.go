//go:build darwin

package monitor

import (
	"math"
	"os"
	"testing"
	"unsafe"
)

func TestDarwinProcTaskAllInfoStructLayout(t *testing.T) {
	if got := unsafe.Sizeof(darwinProcBSDInfo{}); got != 136 {
		t.Fatalf("sizeof(darwinProcBSDInfo) = %d, want 136", got)
	}
	if got := unsafe.Sizeof(darwinProcTaskInfo{}); got != 96 {
		t.Fatalf("sizeof(darwinProcTaskInfo) = %d, want 96", got)
	}
	if got := unsafe.Sizeof(darwinProcTaskAllInfo{}); got != 232 {
		t.Fatalf("sizeof(darwinProcTaskAllInfo) = %d, want 232", got)
	}
}

func TestDarwinMachTimebaseFrequencyConversionAccuracy(t *testing.T) {
	// Apple Silicon: hw.tbfrequency = 24_000_000 Hz，1 秒满核对应 24_000_000 ticks。
	const arm64Freq = 24_000_000
	armSec := machTicksToSeconds(24_000_000, arm64Freq)
	armCPU := computeCPUPercent(armSec, 1.0, 12)
	if math.Abs(armCPU-100.0) > 1e-6 {
		t.Fatalf("arm64 24MHz CPU%% = %f, want 100.0", armCPU)
	}

	// 验证若错误把 24MHz ticks 当作 1GHz 纳秒，会出现 41.67x 失真；反过来 1GHz 下 1_000_000_000 ticks 必须等于 100%。
	const amd64Freq = 1_000_000_000
	amdSec := machTicksToSeconds(500_000_000, amd64Freq)
	amdCPU := computeCPUPercent(amdSec, 1.0, 8)
	if math.Abs(amdCPU-50.0) > 1e-6 {
		t.Fatalf("amd64 1GHz CPU%% = %f, want 50.0", amdCPU)
	}
}

func TestDarwinLiveProcessInspectorSelfSample(t *testing.T) {
	insp := newOSProcessInspector()
	host := insp.HostInfo()
	if host.OS != "darwin" {
		t.Fatalf("host.OS = %q, want darwin", host.OS)
	}
	if host.TotalMemoryBytes == 0 {
		t.Fatal("expected non-zero hw.memsize")
	}
	if darwinTBFreqHz == 0 {
		t.Fatal("expected non-zero hw.tbfrequency")
	}

	pid := os.Getpid()
	frame := newOSFrameCache()
	sample, ok := insp.SamplePID(pid, frame)
	if !ok {
		t.Fatalf("SamplePID(%d) failed", pid)
	}
	if sample.PID != pid {
		t.Fatalf("sample.PID = %d, want %d", sample.PID, pid)
	}
	if sample.RSSBytes == 0 {
		t.Fatal("expected non-zero RSS for current test process")
	}
	if sample.ThreadCount <= 0 {
		t.Fatalf("expected positive thread count, got %d", sample.ThreadCount)
	}
	if sample.StartTimeMarker == "" {
		t.Fatal("expected non-empty StartTimeMarker")
	}
	if sample.OpenFDs < 0 {
		t.Fatalf("expected readable OpenFDs for self, got %d", sample.OpenFDs)
	}
}
