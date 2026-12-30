package monitor

import (
	"os"
	"runtime"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/supervisor"
)

// ==============================
// 私有 Go 运行时与六大运行域无冻结协程统计（design/0101）
// ==============================

// goRuntimeRawMetrics 保存单次零 STW 采样的 Go 运行时内存、GC、协程总数与进程打开 FD 指标。
type goRuntimeRawMetrics struct {
	GoroutinesTotal uint32
	GoMaxProcs      uint32
	LogicalCPUCores uint32
	HeapAllocBytes  uint64
	HeapInuseBytes  uint64
	HeapSysBytes    uint64
	StackInuseBytes uint64
	NumGC           uint32
	LastGCPauseNs   uint64
	OpenFDs         int32
}

// goroutineDomainEstimates 汇总前五个业务域的 O(1) 非冻结估算协程数；
// 第六域 TRANSPORT_RUNTIME 恒定由 total 与前五域差值兜底补齐，保证六域之和严格等于 goroutines_total。
type goroutineDomainEstimates struct {
	SessionActors      uint32
	HarnessIO          uint32
	BackgroundTasks    uint32
	PluginAndMCP       uint32
	WatchersSchedulers uint32
}

func sampleGoRuntimeMetrics(daemonPID int) goRuntimeRawMetrics {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)

	var lastPauseNs uint64
	if ms.NumGC > 0 {
		idx := (ms.NumGC + 255) % 256
		lastPauseNs = ms.PauseNs[idx]
	}

	if daemonPID <= 0 {
		daemonPID = os.Getpid()
	}
	openFDs := int32(-1)
	if n, ok := supervisor.ProcessOpenFDCount(daemonPID); ok {
		openFDs = int32(n)
	}

	goroutines := runtime.NumGoroutine()
	if goroutines < 0 {
		goroutines = 0
	}
	maxProcs := runtime.GOMAXPROCS(0)
	if maxProcs < 0 {
		maxProcs = 0
	}
	numCPU := runtime.NumCPU()
	if numCPU < 0 {
		numCPU = 0
	}

	return goRuntimeRawMetrics{
		GoroutinesTotal: uint32(goroutines),
		GoMaxProcs:      uint32(maxProcs),
		LogicalCPUCores: uint32(numCPU),
		HeapAllocBytes:  ms.HeapAlloc,
		HeapInuseBytes:  ms.HeapInuse,
		HeapSysBytes:    ms.HeapSys,
		StackInuseBytes: ms.StackInuse,
		NumGC:           ms.NumGC,
		LastGCPauseNs:   lastPauseNs,
		OpenFDs:         openFDs,
	}
}

// buildGoroutineBreakdown 按固定顺序构造 6 类协程运行域分布，并严格保证 6 类计数之和恒等于 total。
// 当异步采样导致前 5 类估算值之和瞬时高于 total 时，按比例收敛前 5 类并将 TRANSPORT_RUNTIME 置 0，
// 确保持续满足不变量 sum(breakdown) == goroutines_total（design/0101）。
func buildGoroutineBreakdown(total uint32, est goroutineDomainEstimates) []*corev1.GoroutineCategoryCount {
	reconciled := reconcileGoroutineCounts(total, [5]uint32{
		est.SessionActors,
		est.HarnessIO,
		est.BackgroundTasks,
		est.PluginAndMCP,
		est.WatchersSchedulers,
	})
	return []*corev1.GoroutineCategoryCount{
		{Category: corev1.GoroutineCategory_GOROUTINE_CATEGORY_SESSION_ACTORS, Count: reconciled[0]},
		{Category: corev1.GoroutineCategory_GOROUTINE_CATEGORY_HARNESS_IO, Count: reconciled[1]},
		{Category: corev1.GoroutineCategory_GOROUTINE_CATEGORY_BACKGROUND_TASKS, Count: reconciled[2]},
		{Category: corev1.GoroutineCategory_GOROUTINE_CATEGORY_PLUGIN_AND_MCP, Count: reconciled[3]},
		{Category: corev1.GoroutineCategory_GOROUTINE_CATEGORY_WATCHERS_SCHEDULERS, Count: reconciled[4]},
		{Category: corev1.GoroutineCategory_GOROUTINE_CATEGORY_TRANSPORT_RUNTIME, Count: reconciled[5]},
	}
}

func reconcileGoroutineCounts(total uint32, other5 [5]uint32) [6]uint32 {
	var out [6]uint32
	var sum uint64
	for i := 0; i < 5; i++ {
		sum += uint64(other5[i])
	}
	if sum <= uint64(total) {
		for i := 0; i < 5; i++ {
			out[i] = other5[i]
		}
		out[5] = total - uint32(sum)
		return out
	}
	if total == 0 {
		return out
	}

	// 前五域估算之和瞬时高于总协程数时，按整数比例缩容并用最大余数补齐尾差，确保总和恒等。
	var scaledSum uint32
	var remainders [5]uint64
	for i := 0; i < 5; i++ {
		num := uint64(other5[i]) * uint64(total)
		q := uint32(num / sum)
		out[i] = q
		scaledSum += q
		remainders[i] = num % sum
	}
	for scaledSum < total {
		bestIdx := -1
		var bestRem uint64
		for i := 0; i < 5; i++ {
			if other5[i] == 0 {
				continue
			}
			if bestIdx < 0 || remainders[i] > bestRem {
				bestIdx = i
				bestRem = remainders[i]
			}
		}
		if bestIdx < 0 {
			break
		}
		out[bestIdx]++
		scaledSum++
		remainders[bestIdx] = 0
	}
	out[5] = 0
	return out
}
