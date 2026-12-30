package monitor

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// ==============================
// 私有 Linux /proc 纯解析函数（跨平台可单测）
// ==============================

const (
	linuxAuxvATClkTck      = 17  // Linux ELF auxv AT_CLKTCK
	linuxDefaultClkTck uint64 = 100 // 常规 Linux 内核 USER_HZ 兜底值
)

type linuxProcStatInfo struct {
	Comm            string
	PPID            int
	PGID            int
	CPUTimeSeconds  float64
	ThreadCount     int32
	StartTimeMarker string
	RSSBytes        uint64
}

// parseLinuxProcStat 解析 `/proc/<pid>/stat` 单行文本。
// 严格先以 `strings.LastIndexByte(raw, ')')` 定位 comm 尾括号后再切分后续字段，
// 防止包含空格或右括号的进程名（如 `(node (worker))`）导致列偏移错位（design/0101）。
func parseLinuxProcStat(raw string, clkTck uint64, pageSize int) (linuxProcStatInfo, bool) {
	rparen := strings.LastIndexByte(raw, ')')
	if rparen < 0 || rparen+1 >= len(raw) {
		return linuxProcStatInfo{}, false
	}
	comm := ""
	if lparen := strings.IndexByte(raw[:rparen], '('); lparen >= 0 && lparen < rparen {
		comm = raw[lparen+1 : rparen]
	}

	fields := strings.Fields(raw[rparen+1:])
	// fields[0] 对应 proc(5) 第 3 列 state；第 24 列 rss 位于 fields[21]。
	if len(fields) < 22 {
		return linuxProcStatInfo{}, false
	}
	ppid, err1 := strconv.Atoi(fields[1])
	pgrp, err2 := strconv.Atoi(fields[2])
	utime, err3 := strconv.ParseUint(fields[11], 10, 64)
	stime, err4 := strconv.ParseUint(fields[12], 10, 64)
	numThreads, err5 := strconv.ParseInt(fields[17], 10, 32)
	startTime, err6 := strconv.ParseUint(fields[19], 10, 64)
	rssPages, err7 := strconv.ParseInt(fields[21], 10, 64)
	if err1 != nil || err2 != nil || err3 != nil || err4 != nil || err5 != nil || err6 != nil || err7 != nil {
		return linuxProcStatInfo{}, false
	}

	if clkTck == 0 {
		clkTck = linuxDefaultClkTck
	}
	if pageSize <= 0 {
		pageSize = 4096
	}
	var rssBytes uint64
	if rssPages > 0 {
		rssBytes = uint64(rssPages) * uint64(pageSize)
	}

	return linuxProcStatInfo{
		Comm:            comm,
		PPID:            ppid,
		PGID:            pgrp,
		CPUTimeSeconds:  float64(utime+stime) / float64(clkTck),
		ThreadCount:     int32(numThreads),
		StartTimeMarker: strconv.FormatUint(startTime, 10),
		RSSBytes:        rssBytes,
	}, true
}

// parseLinuxProcStatmRSS 解析 `/proc/<pid>/statm` 第 2 列（常驻页数）并乘以页大小返回字节数。
func parseLinuxProcStatmRSS(raw string, pageSize int) (uint64, bool) {
	fields := strings.Fields(raw)
	if len(fields) < 2 {
		return 0, false
	}
	pages, err := strconv.ParseUint(fields[1], 10, 64)
	if err != nil {
		return 0, false
	}
	if pageSize <= 0 {
		pageSize = 4096
	}
	return pages * uint64(pageSize), true
}

// parseLinuxMeminfoTotalBytes 解析 `/proc/meminfo` 中的 `MemTotal:`（KiB）并换算为字节数。
func parseLinuxMeminfoTotalBytes(raw string) uint64 {
	for _, line := range strings.Split(raw, "\n") {
		if !strings.HasPrefix(line, "MemTotal:") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			return 0
		}
		kb, err := strconv.ParseUint(fields[1], 10, 64)
		if err != nil {
			return 0
		}
		return kb * 1024
	}
	return 0
}

// parseLinuxAuxvClkTck 从 `/proc/self/auxv` 原始字节流解析 `AT_CLKTCK (17)`，失败或缺失时回退 100 Hz。
func parseLinuxAuxvClkTck(raw []byte, wordSize int, order binary.ByteOrder) uint64 {
	if wordSize != 4 && wordSize != 8 {
		return linuxDefaultClkTck
	}
	if order == nil {
		order = binary.LittleEndian
	}
	pairSize := wordSize * 2
	for off := 0; off+pairSize <= len(raw); off += pairSize {
		var tag, val uint64
		if wordSize == 8 {
			tag = order.Uint64(raw[off : off+8])
			val = order.Uint64(raw[off+8 : off+16])
		} else {
			tag = uint64(order.Uint32(raw[off : off+4]))
			val = uint64(order.Uint32(raw[off+4 : off+8]))
		}
		if tag == 0 {
			break
		}
		if tag == linuxAuxvATClkTck && val > 0 {
			return val
		}
	}
	return linuxDefaultClkTck
}

// parseLinuxChildrenPIDs 解析 `/proc/<pid>/task/<tid>/children` 的空格分隔子 PID 列表。
func parseLinuxChildrenPIDs(raw string) []int {
	fields := strings.Fields(raw)
	if len(fields) == 0 {
		return nil
	}
	out := make([]int, 0, len(fields))
	for _, f := range fields {
		if pid, err := strconv.Atoi(f); err == nil && pid > 0 {
			out = append(out, pid)
		}
	}
	return out
}

// collectLinuxChildrenTreeFromRoot 从 `<procRoot>/<pid>/task/*/children` 遍历一个进程全部线程
// （主线程与全部 worker 线程）衍生的子孙进程树（P0-2 修复）。
// 当 rootPID 无法读取任何 `<tid>/children`（例如内核未启用 CONFIG_PROC_CHILDREN）时返回 ok=false，
// 交由调用方回退至全表 `/proc/<pid>/stat` PPID 扫描。
func collectLinuxChildrenTreeFromRoot(procRoot string, rootPID int) ([]int, bool) {
	if rootPID <= 0 {
		return nil, false
	}
	readAllTaskChildren := func(pid int) ([]int, bool) {
		taskDir := filepath.Join(procRoot, strconv.Itoa(pid), "task")
		entries, err := os.ReadDir(taskDir)
		if err != nil || len(entries) == 0 {
			return nil, false
		}
		var kids []int
		readAny := false
		for _, entry := range entries {
			if !entry.IsDir() {
				continue
			}
			tid := entry.Name()
			if _, convErr := strconv.Atoi(tid); convErr != nil {
				continue
			}
			raw, rErr := os.ReadFile(filepath.Join(taskDir, tid, "children"))
			if rErr != nil {
				continue
			}
			readAny = true
			if parsed := parseLinuxChildrenPIDs(string(raw)); len(parsed) > 0 {
				kids = append(kids, parsed...)
			}
		}
		return kids, readAny
	}

	firstKids, ok := readAllTaskChildren(rootPID)
	if !ok {
		return nil, false
	}

	visited := map[int]struct{}{rootPID: {}}
	queue := firstKids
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

		if kids, kOK := readAllTaskChildren(cur); kOK && len(kids) > 0 {
			queue = append(queue, kids...)
		}
	}
	return out, true
}
