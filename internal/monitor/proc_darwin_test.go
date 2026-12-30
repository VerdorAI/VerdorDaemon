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
	if got := unsafe.Offsetof(darwinProcBSDInfo{}.StartTVSec); got != 120 {
		t.Fatalf("offsetof(darwinProcBSDInfo.StartTVSec) = %d, want 120", got)
	}
	if got := unsafe.Sizeof(darwinProcTaskInfo{}); got != 96 {
		t.Fatalf("sizeof(darwinProcTaskInfo) = %d, want 96", got)
	}
	if got := unsafe.Offsetof(darwinProcTaskInfo{}.ResidentSize); got != 8 {
		t.Fatalf("offsetof(darwinProcTaskInfo.ResidentSize) = %d, want 8", got)
	}
	if got := unsafe.Offsetof(darwinProcTaskInfo{}.TotalUser); got != 16 {
		t.Fatalf("offsetof(darwinProcTaskInfo.TotalUser) = %d, want 16", got)
	}
	if got := unsafe.Sizeof(darwinProcTaskAllInfo{}); got != 232 {
		t.Fatalf("sizeof(darwinProcTaskAllInfo) = %d, want 232", got)
	}
	if got := unsafe.Sizeof(darwinRusageInfoV4{}); got != 296 {
		t.Fatalf("sizeof(darwinRusageInfoV4) = %d, want 296", got)
	}
	if got := unsafe.Offsetof(darwinRusageInfoV4{}.PhysFootprint); got != 72 {
		t.Fatalf("offsetof(darwinRusageInfoV4.PhysFootprint) = %d, want 72", got)
	}
}

func TestDarwinMachTimebaseFrequencyConversionAccuracy(t *testing.T) {
	// Apple Silicon: hw.tbfrequency = 24_000_000 Hz，12 核机 1 秒跑满 1 核对应整机 100/12 ≈ 8.333%。
	const arm64Freq = 24_000_000
	armSec := machTicksToSeconds(24_000_000, arm64Freq)
	armCPU := computeCPUPercent(armSec, 1.0, 12)
	if math.Abs(armCPU-(100.0/12.0)) > 1e-6 {
		t.Fatalf("arm64 24MHz normalized CPU%% = %f, want %f", armCPU, 100.0/12.0)
	}
	if fullSingle := computeCPUPercent(armSec, 1.0, 1); math.Abs(fullSingle-100.0) > 1e-6 {
		t.Fatalf("arm64 24MHz 1-core CPU%% = %f, want 100.0", fullSingle)
	}

	// 验证 1GHz 下 8 核机 0.5 秒 CPU / 1.0 秒墙钟等于 50/8 = 6.25%。
	const amd64Freq = 1_000_000_000
	amdSec := machTicksToSeconds(500_000_000, amd64Freq)
	amdCPU := computeCPUPercent(amdSec, 1.0, 8)
	if math.Abs(amdCPU-6.25) > 1e-6 {
		t.Fatalf("amd64 1GHz normalized CPU%% = %f, want 6.25", amdCPU)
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
	sample, ok := insp.SamplePID(pid, frame, true)
	if !ok {
		t.Fatalf("SamplePID(%d) failed", pid)
	}
	if sample.PID != pid {
		t.Fatalf("sample.PID = %d, want %d", sample.PID, pid)
	}
	if !sample.MemoryAvailable || sample.RSSBytes == 0 {
		t.Fatalf("expected non-zero phys_footprint/RSS for current test process, got avail=%v bytes=%d", sample.MemoryAvailable, sample.RSSBytes)
	}
	if sample.MemoryMetricKind != memMetricKindPhysFootprint {
		t.Fatalf("sample.MemoryMetricKind = %q, want %q", sample.MemoryMetricKind, memMetricKindPhysFootprint)
	}
	if !sample.CPUTimeValid {
		t.Fatal("expected CPUTimeValid=true for current test process")
	}
	if fp, fpOK := queryDarwinPhysFootprint(pid); !fpOK || fp == 0 {
		t.Fatalf("queryDarwinPhysFootprint(%d) = (%d, %v), want (>0, true)", pid, fp, fpOK)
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
