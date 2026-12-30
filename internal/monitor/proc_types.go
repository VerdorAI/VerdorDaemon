package monitor

import (
	"math"
	"strconv"
	"strings"
)

// ==============================
// 私有跨平台进程采样契约与通用换算辅助
// ==============================

type hostStaticInfo struct {
	OS               string
	Arch             string
	LogicalCPUCores  uint32
	TotalMemoryBytes uint64
}

type osProcSample struct {
	PID             int
	PPID            int
	PGID            int
	StartTimeMarker string  // 防 PID 复用的平台唯一启动时间标记
	StartedUnixMs   int64   // 进程启动 Unix 毫秒时间戳（未知时为 0）
	CPUTimeSeconds  float64 // 累计用户态 + 内核态 CPU 时间（秒）
	RSSBytes        uint64  // 常驻物理内存（字节）
	ThreadCount     int32   // 操作系统线程数（未知时为 0）
	OpenFDs         int32   // 已打开文件描述符数（不可读时为 -1）
	Comm            string  // 短进程名兜底
}

type psFallbackEntry struct {
	PID             int
	PPID            int
	PGID            int
	RSSBytes        uint64
	CPUTimeSeconds  float64
	StartTimeMarker string
}

// osFrameCache 在单次采样帧内缓存跨进程表与降级查询结果，避免同一帧内重复扫描全机进程表。
type osFrameCache struct {
	tableLoaded  bool
	ppidChildren map[int][]int
	pgrpMembers  map[int][]int
	ppidByPID    map[int]int
	threadsByPID map[int]int32

	psLoaded   bool
	psFallback map[int]psFallbackEntry
}

func newOSFrameCache() *osFrameCache {
	return &osFrameCache{}
}

type osProcessInspector interface {
	HostInfo() hostStaticInfo
	DaemonPGID() int
	SamplePID(pid int, frame *osFrameCache) (osProcSample, bool)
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

// computeCPUPercent 根据前后两次累计 CPU 秒数差值与墙钟时间间隔计算百分比，
// 并按逻辑核心上限钳位以吸收微秒级时钟抖动。
func computeCPUPercent(deltaCPUSeconds, deltaWallSeconds float64, logicalCores uint32) float64 {
	if deltaCPUSeconds <= 0 || deltaWallSeconds <= 0 || math.IsNaN(deltaCPUSeconds) || math.IsNaN(deltaWallSeconds) {
		return 0
	}
	pct := (deltaCPUSeconds / deltaWallSeconds) * 100.0
	if pct < 0 || math.IsNaN(pct) || math.IsInf(pct, 0) {
		return 0
	}
	if logicalCores > 0 {
		maxPct := float64(logicalCores) * 100.0
		if pct > maxPct {
			pct = maxPct
		}
	}
	return pct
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
func parsePSCPUTimeSeconds(raw string) float64 {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0
	}
	var days float64
	if idx := strings.IndexByte(s, '-'); idx > 0 {
		if d, err := strconv.ParseFloat(s[:idx], 64); err == nil && d >= 0 {
			days = d
		}
		s = s[idx+1:]
	}
	parts := strings.Split(s, ":")
	switch len(parts) {
	case 2:
		mins, err1 := strconv.ParseFloat(parts[0], 64)
		secs, err2 := strconv.ParseFloat(parts[1], 64)
		if err1 != nil || err2 != nil {
			return 0
		}
		return days*86400 + mins*60 + secs
	case 3:
		hrs, err1 := strconv.ParseFloat(parts[0], 64)
		mins, err2 := strconv.ParseFloat(parts[1], 64)
		secs, err3 := strconv.ParseFloat(parts[2], 64)
		if err1 != nil || err2 != nil || err3 != nil {
			return 0
		}
		return days*86400 + hrs*3600 + mins*60 + secs
	default:
		return 0
	}
}
