package monitor

import (
	"math"
	"strconv"
	"strings"
	"time"
)

// ==============================
// 私有跨平台进程采样契约与通用换算辅助
// ==============================

const (
	memMetricKindPrivateWorkingSet = "private_working_set"
	memMetricKindPhysFootprint     = "phys_footprint"
	memMetricKindRSS               = "rss"
)

type hostStaticInfo struct {
	OS               string
	Arch             string
	LogicalCPUCores  uint32
	TotalMemoryBytes uint64
	MemoryLimitBytes uint64 // 容器/cgroup 内存硬上限（无限制时为 0）
	MemoryMetricKind string // "private_working_set" | "phys_footprint" | "rss"
}

type osProcSample struct {
	PID              int
	PPID             int
	PGID             int
	StartTimeMarker  string    // 防 PID 复用的平台唯一启动时间标记
	StartedUnixMs    int64     // 进程启动 Unix 毫秒时间戳（未知时为 0）
	CPUTimeSeconds   float64   // 累计用户态 + 内核态 CPU 时间（秒）
	CPUTimeValid     bool      // CPU 累计时间是否有效（false 时不污染 CPU 基线）
	RSSBytes         uint64    // 宿主机口径内存字节数（Windows 专用工作集 / macOS phys_footprint / Linux RSS）
	MemoryAvailable  bool      // 内存数值是否成功采集（false 时 UI 显示占位符而非假 0 B）
	MemoryMetricKind string    // 本进程实际命中的内存统计口径
	ThreadCount      int32     // 操作系统线程数（未知时为 0）
	OpenFDs          int32     // 已打开文件描述符/句柄数（不可读或未采样时为 -1）
	Comm             string    // 短进程名兜底
	SampledAt        time.Time // 靠近系统调用的实际单调采样时刻（零值时由 Sampler 兜底为帧时刻）
}

type psFallbackEntry struct {
	PID             int
	PPID            int
	PGID            int
	RSSBytes        uint64
	CPUTimeSeconds  float64
	CPUTimeValid    bool
	StartTimeMarker string
	SampledAt       time.Time
}

// osFrameCache 在单次采样帧内缓存跨进程表与降级查询结果，避免同一帧内重复扫描全机进程表。
type osFrameCache struct {
	tableLoaded        bool
	tablePartial       bool // 全机快照、树遍历或 Job 查询发生失败/截断时置 true
	ppidChildren       map[int][]int
	pgrpMembers        map[int][]int
	ppidByPID          map[int]int
	threadsByPID       map[int]int32
	commByPID          map[int]string
	creation100nsByPID map[int]uint64
	creationChecked    map[int]bool
	linuxStatCache     map[int]linuxProcStatInfo

	psLoaded   bool
	psFallback map[int]psFallbackEntry
}

func newOSFrameCache() *osFrameCache {
	return &osFrameCache{}
}

type osProcessInspector interface {
	HostInfo() hostStaticInfo
	DaemonPGID() int
	// SamplePID 采集指定 PID 资源；needFD 为 false 时跳过 FD/句柄枚举以降低子孙进程聚合开销。
	SamplePID(pid int, frame *osFrameCache, needFD bool) (osProcSample, bool)
	GroupPIDs(pgid int, frame *osFrameCache) []int
	DescendantPIDsByPPID(rootPID int, frame *osFrameCache) []int
}

// machTicksToSeconds 将 macOS Mach 绝对时间刻度增量按 hw.tbfrequency（Hz）精确换算为秒。
// Apple Silicon 上 hw.tbfrequency 为 24_000_000 Hz，Intel 上为 1_000_000_000 Hz（design/0101）。
func machTicksToSeconds(ticks uint64, tbFreqHz uint64) float64 {
	if ticks == 0 || tbFreqHz == 0 {
		return 0
	}
	return float64(ticks) / float64(tbFreqHz)
}

// computeCPUPercent 根据前后两次累计 CPU 秒数差值、墙钟时间间隔与宿主逻辑核心数，
// 统一计算按整机逻辑核心时间占比归一化的 CPU 占用百分比（0%–100%，与 Windows 任务管理器及
// Electron `app.getAppMetrics()` 保持同一基准，避免跨源硬相加产生 N 倍口径错位）。
func computeCPUPercent(deltaCPUSeconds, deltaWallSeconds float64, logicalCores uint32) float64 {
	if deltaCPUSeconds <= 0 || deltaWallSeconds <= 0 || math.IsNaN(deltaCPUSeconds) || math.IsNaN(deltaWallSeconds) {
		return 0
	}
	cores := float64(logicalCores)
	if cores <= 0 {
		cores = 1
	}
	pct := (deltaCPUSeconds / (deltaWallSeconds * cores)) * 100.0
	if pct < 0 || math.IsNaN(pct) || math.IsInf(pct, 0) {
		return 0
	}
	if pct > 100.0 {
		pct = 100.0
	}
	return pct
}

// collectDescendantsWithCreationGuard 基于 ppid -> []childPID 邻接表执行防环且带启动时间校验的 BFS：
// 当 creationTimeFn 非空时，要求子进程启动时间严格晚于或等于父进程（childCT >= parentCT），
// 防止 Windows 在父进程退出后不重新挂载孤儿且快速复用 PID 时将无关进程错归入当前子树。
// 若遍历过程中遇到不可查询启动时间的节点导致剪枝，partial 返回 true 供上层标注不完整采样。
func collectDescendantsWithCreationGuard(
	rootPID int,
	ppidChildren map[int][]int,
	creationTimeFn func(pid int) (uint64, bool),
) (descendants []int, partial bool) {
	if rootPID <= 0 || len(ppidChildren) == 0 {
		return nil, false
	}
	if creationTimeFn == nil {
		return collectDescendantsFromPPIDMap(rootPID, ppidChildren), false
	}
	rootCT, rootOK := creationTimeFn(rootPID)
	if !rootOK {
		return nil, len(ppidChildren[rootPID]) > 0
	}
	type queueItem struct {
		pid int
		ct  uint64
	}
	visited := map[int]struct{}{rootPID: {}}
	queue := []queueItem{{pid: rootPID, ct: rootCT}}
	var out []int
	for len(queue) > 0 {
		parent := queue[0]
		queue = queue[1:]
		for _, child := range ppidChildren[parent.pid] {
			if child <= 0 {
				continue
			}
			if _, seen := visited[child]; seen {
				continue
			}
			childCT, childOK := creationTimeFn(child)
			if !childOK {
				partial = true
				continue
			}
			if childCT < parent.ct {
				continue
			}
			visited[child] = struct{}{}
			out = append(out, child)
			queue = append(queue, queueItem{pid: child, ct: childCT})
		}
	}
	return out, partial
}

// collectDescendantsFromPPIDMap 基于已构建的 ppid -> []childPID 邻接表执行防环 BFS，
// 返回 rootPID 的全部直接与间接子孙 PID（不含 rootPID 自身）。
func collectDescendantsFromPPIDMap(rootPID int, ppidChildren map[int][]int) []int {
	if rootPID <= 0 || len(ppidChildren) == 0 {
		return nil
	}
	visited := map[int]struct{}{rootPID: {}}
	queue := append([]int(nil), ppidChildren[rootPID]...)
	var out []int
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		if cur <= 0 {
			continue
		}
		if _, seen := visited[cur]; seen {
			continue
		}
		visited[cur] = struct{}{}
		out = append(out, cur)
		if kids := ppidChildren[cur]; len(kids) > 0 {
			queue = append(queue, kids...)
		}
	}
	return out
}

// parsePSCPUTimeSeconds 解析 `ps` 输出的累计 CPU 时间（支持 `MM:SS.cc`、`HH:MM:SS.cc` 与 `D-HH:MM:SS` 格式）。
// 返回 `(seconds, ok)`：拒绝 NaN、Inf、负数及非法格式，防止解析失败写入零基线导致下一帧出现 100% 虚假满载尖峰（P1-05）。
func parsePSCPUTimeSeconds(raw string) (float64, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, false
	}
	var days float64
	if idx := strings.IndexByte(s, '-'); idx >= 0 {
		if idx == 0 {
			return 0, false
		}
		d, err := strconv.ParseFloat(s[:idx], 64)
		if err != nil || math.IsNaN(d) || math.IsInf(d, 0) || d < 0 {
			return 0, false
		}
		days = d
		s = s[idx+1:]
	}
	parts := strings.Split(s, ":")
	validPart := func(v float64) bool {
		return !math.IsNaN(v) && !math.IsInf(v, 0) && v >= 0
	}
	switch len(parts) {
	case 2:
		mins, err1 := strconv.ParseFloat(parts[0], 64)
		secs, err2 := strconv.ParseFloat(parts[1], 64)
		if err1 != nil || err2 != nil || !validPart(mins) || !validPart(secs) || secs >= 60 {
			return 0, false
		}
		total := days*86400 + mins*60 + secs
		if !validPart(total) {
			return 0, false
		}
		return total, true
	case 3:
		hrs, err1 := strconv.ParseFloat(parts[0], 64)
		mins, err2 := strconv.ParseFloat(parts[1], 64)
		secs, err3 := strconv.ParseFloat(parts[2], 64)
		if err1 != nil || err2 != nil || err3 != nil || !validPart(hrs) || !validPart(mins) || !validPart(secs) || mins >= 60 || secs >= 60 {
			return 0, false
		}
		total := days*86400 + hrs*3600 + mins*60 + secs
		if !validPart(total) {
			return 0, false
		}
		return total, true
	default:
		return 0, false
	}
}
