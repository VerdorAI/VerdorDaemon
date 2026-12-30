//go:build !darwin && !linux && !windows

package monitor

import (
	"os"
	"runtime"
)

// ==============================
// 私有其他平台优雅降级桩实现
// ==============================

type fallbackProcessInspector struct{}

func newOSProcessInspector() osProcessInspector {
	return &fallbackProcessInspector{}
}

func (f *fallbackProcessInspector) HostInfo() hostStaticInfo {
	cores := runtime.NumCPU()
	if cores < 0 {
		cores = 0
	}
	return hostStaticInfo{
		OS:              runtime.GOOS,
		Arch:            runtime.GOARCH,
		LogicalCPUCores: uint32(cores),
	}
}

func (f *fallbackProcessInspector) DaemonPGID() int {
	return os.Getpid()
}

func (f *fallbackProcessInspector) SamplePID(_ int, _ *osFrameCache, _ bool) (osProcSample, bool) {
	return osProcSample{}, false
}

func (f *fallbackProcessInspector) GroupPIDs(_ int, _ *osFrameCache) []int {
	return nil
}

func (f *fallbackProcessInspector) DescendantPIDsByPPID(_ int, _ *osFrameCache) []int {
	return nil
}
