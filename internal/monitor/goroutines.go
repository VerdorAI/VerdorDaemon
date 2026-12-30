package monitor

import (
	"math"
	"runtime"
	"runtime/metrics"
	"sync"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// ==============================
// 私有 Go 运行时（runtime/metrics 无 STW 采样）与六大运行域无冻结协程统计（design/0101）
// ==============================

// goRuntimeRawMetrics 保存单次无 STW 采样的 Go 运行时内存、GC、协程总数与逻辑核指标。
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

// goRuntimeMetricsTracker 通过 Go 标准库 `runtime/metrics.Read`（零 STW，替代会触发 stopTheWorld 的
// `runtime.ReadMemStats`）读取堆/栈/GC 指标，并按 GC 停顿直方图增量追踪最近一次 GC 停顿估算值（P1-10/P1-17）。
type goRuntimeMetricsTracker struct {
	mu              sync.Mutex
	prevPauseCounts []uint64
	lastPauseNs     uint64
}

func (t *goRuntimeMetricsTracker) sample() goRuntimeRawMetrics {
	samples := []metrics.Sample{
		{Name: "/memory/classes/heap/objects:bytes"},
		{Name: "/memory/classes/heap/unused:bytes"},
		{Name: "/memory/classes/heap/free:bytes"},
		{Name: "/memory/classes/heap/released:bytes"},
		{Name: "/memory/classes/heap/stacks:bytes"},
		{Name: "/gc/cycles/total:gc-cycles"},
		{Name: "/sched/pauses/total/gc:seconds"},
	}
	metrics.Read(samples)

	readUint64 := func(s metrics.Sample) uint64 {
		if s.Value.Kind() == metrics.KindUint64 {
			return s.Value.Uint64()
		}
		return 0
	}

	heapObjects := readUint64(samples[0])
	heapUnused := readUint64(samples[1])
	heapFree := readUint64(samples[2])
	heapReleased := readUint64(samples[3])
	stackInuse := readUint64(samples[4])
	gcCycles := readUint64(samples[5])

	var lastPauseNs uint64
	if samples[6].Value.Kind() == metrics.KindFloat64Histogram {
		if hist := samples[6].Value.Float64Histogram(); hist != nil {
			lastPauseNs = t.updateGCPauseHistogram(hist)
		}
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
	numGC := uint32(gcCycles)
	if gcCycles > math.MaxUint32 {
		numGC = math.MaxUint32
	}

	return goRuntimeRawMetrics{
		GoroutinesTotal: uint32(goroutines),
		GoMaxProcs:      uint32(maxProcs),
		LogicalCPUCores: uint32(numCPU),
		HeapAllocBytes:  heapObjects,
		HeapInuseBytes:  heapObjects + heapUnused,
		HeapSysBytes:    heapObjects + heapUnused + heapFree + heapReleased,
		StackInuseBytes: stackInuse,
		NumGC:           numGC,
		LastGCPauseNs:   lastPauseNs,
	}
}

func (t *goRuntimeMetricsTracker) updateGCPauseHistogram(hist *metrics.Float64Histogram) uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()

	if len(hist.Counts) == 0 || len(hist.Buckets) < len(hist.Counts)+1 {
		return t.lastPauseNs
	}

	// 计算自上次采样以来发生新增计数的最高分桶，作为最近周期 GC 停顿上界估算；
	// 首次采样（尚无历史计数）则回退取当前已有样本的最高非零桶。
	pickedIdx := -1
	if len(t.prevPauseCounts) == len(hist.Counts) {
		for i := len(hist.Counts) - 1; i >= 0; i-- {
			if hist.Counts[i] > t.prevPauseCounts[i] {
				pickedIdx = i
				break
			}
		}
	} else {
		for i := len(hist.Counts) - 1; i >= 0; i-- {
			if hist.Counts[i] > 0 {
				pickedIdx = i
				break
			}
		}
	}

	t.prevPauseCounts = append(t.prevPauseCounts[:0], hist.Counts...)

	if pickedIdx >= 0 {
		lo := hist.Buckets[pickedIdx]
		hi := hist.Buckets[pickedIdx+1]
		var sec float64
		switch {
		case !math.IsInf(lo, 0) && !math.IsInf(hi, 0) && lo >= 0 && hi > lo:
			sec = (lo + hi) * 0.5
		case !math.IsInf(hi, 0) && hi > 0:
			sec = hi
		case !math.IsInf(lo, 0) && lo > 0:
			sec = lo
		}
		if sec > 0 && !math.IsNaN(sec) {
			t.lastPauseNs = uint64(sec * 1e9)
		}
	}
	return t.lastPauseNs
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
