//go:build windows

package monitor

import (
	"os"
	"testing"
	"unsafe"
)

func TestWindowsMemoryCounterStructLayouts(t *testing.T) {
	ptrSize := unsafe.Sizeof(uintptr(0))
	if ptrSize == 8 {
		if got := unsafe.Sizeof(winProcessMemoryCounters{}); got != 72 {
			t.Fatalf("sizeof(winProcessMemoryCounters) = %d, want 72", got)
		}
		if got := unsafe.Offsetof(winProcessMemoryCounters{}.WorkingSetSize); got != 16 {
			t.Fatalf("offsetof(winProcessMemoryCounters.WorkingSetSize) = %d, want 16", got)
		}
		if got := unsafe.Sizeof(winProcessMemoryCountersEx2{}); got != 96 {
			t.Fatalf("sizeof(winProcessMemoryCountersEx2) = %d, want 96", got)
		}
		if got := unsafe.Offsetof(winProcessMemoryCountersEx2{}.PrivateWorkingSetSize); got != 80 {
			t.Fatalf("offsetof(winProcessMemoryCountersEx2.PrivateWorkingSetSize) = %d, want 80", got)
		}
		if got := unsafe.Offsetof(winProcessMemoryCountersEx2{}.SharedCommitUsage); got != 88 {
			t.Fatalf("offsetof(winProcessMemoryCountersEx2.SharedCommitUsage) = %d, want 88", got)
		}
		if got := unsafe.Sizeof(winVMCountersEx2{}); got != 112 {
			t.Fatalf("sizeof(winVMCountersEx2) = %d, want 112", got)
		}
		if got := unsafe.Offsetof(winVMCountersEx2{}.PrivateWorkingSetSize); got != 96 {
			t.Fatalf("offsetof(winVMCountersEx2.PrivateWorkingSetSize) = %d, want 96", got)
		}
		if got := unsafe.Offsetof(winVMCountersEx2{}.SharedCommitUsage); got != 104 {
			t.Fatalf("offsetof(winVMCountersEx2.SharedCommitUsage) = %d, want 104", got)
		}
	} else {
		if got := unsafe.Sizeof(winProcessMemoryCounters{}); got != 40 {
			t.Fatalf("sizeof(winProcessMemoryCounters) = %d, want 40", got)
		}
		if got := unsafe.Sizeof(winProcessMemoryCountersEx2{}); got != 56 {
			t.Fatalf("sizeof(winProcessMemoryCountersEx2) = %d, want 56", got)
		}
		if got := unsafe.Offsetof(winProcessMemoryCountersEx2{}.PrivateWorkingSetSize); got != 44 {
			t.Fatalf("offsetof(winProcessMemoryCountersEx2.PrivateWorkingSetSize) = %d, want 44", got)
		}
		if got := unsafe.Sizeof(winVMCountersEx2{}); got != 56 {
			t.Fatalf("sizeof(winVMCountersEx2) = %d, want 56", got)
		}
		if got := unsafe.Offsetof(winVMCountersEx2{}.PrivateWorkingSetSize); got != 48 {
			t.Fatalf("offsetof(winVMCountersEx2.PrivateWorkingSetSize) = %d, want 48", got)
		}
	}
}

func TestWindowsLiveProcessInspectorSelfSample(t *testing.T) {
	insp := newOSProcessInspector()
	host := insp.HostInfo()
	if host.OS != "windows" {
		t.Fatalf("host.OS = %q, want windows", host.OS)
	}
	if host.TotalMemoryBytes == 0 {
		t.Fatal("expected non-zero TotalPhys memory")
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
		t.Fatalf("expected non-zero private working set for current test process, got avail=%v bytes=%d", sample.MemoryAvailable, sample.RSSBytes)
	}
	if !sample.CPUTimeValid {
		t.Fatal("expected CPUTimeValid=true for current test process")
	}
	if sample.StartTimeMarker == "" {
		t.Fatal("expected non-empty StartTimeMarker")
	}
	if sample.OpenFDs < 0 {
		t.Fatalf("expected readable handle count for self, got %d", sample.OpenFDs)
	}
}
