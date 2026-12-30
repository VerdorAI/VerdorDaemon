package monitor

import (
	"encoding/binary"
	"math"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestParseLinuxProcStatWithSpacesAndClosingParenInComm(t *testing.T) {
	// 模拟进程名包含空格与多层右括号：`(node (worker 1) helper)`，确保 LastIndexByte(')') 不产生列偏移。
	raw := "4321 (node (worker 1) helper) S 1000 2000 2000 0 -1 4194304 10 0 2 0 150 50 0 0 20 0 6 0 987654 1048576 256 18446744073709551615 0 0 0 0 0 0 0 0 0 0 0 0 17 1 0 0 0 0 0"
	got, ok := parseLinuxProcStat(raw, 100, 4096)
	if !ok {
		t.Fatal("parseLinuxProcStat returned ok=false")
	}
	if got.Comm != "node (worker 1) helper" {
		t.Fatalf("comm = %q, want %q", got.Comm, "node (worker 1) helper")
	}
	if got.PPID != 1000 || got.PGID != 2000 {
		t.Fatalf("ppid=%d pgid=%d, want 1000, 2000", got.PPID, got.PGID)
	}
	// utime=150 + stime=50 = 200 ticks / 100 Hz = 2.0s
	if math.Abs(got.CPUTimeSeconds-2.0) > 1e-6 {
		t.Fatalf("cpuSeconds = %f, want 2.0", got.CPUTimeSeconds)
	}
	if got.ThreadCount != 6 {
		t.Fatalf("threadCount = %d, want 6", got.ThreadCount)
	}
	if got.StartTimeMarker != "987654" {
		t.Fatalf("startTimeMarker = %q, want 987654", got.StartTimeMarker)
	}
	if got.RSSBytes != 256*4096 {
		t.Fatalf("rssBytes = %d, want %d", got.RSSBytes, 256*4096)
	}
}

func TestParseLinuxAuxvAndMeminfoHelpers(t *testing.T) {
	// 构造 64 位 ELF auxv：AT_PAGESZ(6)=4096, AT_CLKTCK(17)=250, AT_NULL(0)=0
	buf := make([]byte, 48)
	binary.LittleEndian.PutUint64(buf[0:8], 6)
	binary.LittleEndian.PutUint64(buf[8:16], 4096)
	binary.LittleEndian.PutUint64(buf[16:24], 17)
	binary.LittleEndian.PutUint64(buf[24:32], 250)
	if got := parseLinuxAuxvClkTck(buf, 8, binary.LittleEndian); got != 250 {
		t.Fatalf("64-bit auxv clkTck = %d, want 250", got)
	}
	if got := parseLinuxAuxvClkTck(nil, 8, binary.LittleEndian); got != 100 {
		t.Fatalf("empty auxv fallback = %d, want 100", got)
	}

	// 32 位大端 ELF auxv 测试
	buf32 := make([]byte, 24)
	binary.BigEndian.PutUint32(buf32[0:4], 17)
	binary.BigEndian.PutUint32(buf32[4:8], 1000)
	if got := parseLinuxAuxvClkTck(buf32, 4, binary.BigEndian); got != 1000 {
		t.Fatalf("32-bit big-endian auxv clkTck = %d, want 1000", got)
	}

	meminfo := "MemTotal:       16384000 kB\nMemFree:         1024000 kB\n"
	const wantMemTotal uint64 = 16384000 * 1024
	if got := parseLinuxMeminfoTotalBytes(meminfo); got != wantMemTotal {
		t.Fatalf("MemTotal = %d, want %d", got, wantMemTotal)
	}

	if rss, ok := parseLinuxProcStatmRSS("1000 512 100 1 0 200 0", 4096); !ok || rss != 512*4096 {
		t.Fatalf("statm rss = (%d, %v), want (%d, true)", rss, ok, 512*4096)
	}

	kids := parseLinuxChildrenPIDs("101 102  103\n")
	if len(kids) != 3 || kids[0] != 101 || kids[2] != 103 {
		t.Fatalf("children = %v, want [101 102 103]", kids)
	}

	if sec, ok := parsePSCPUTimeSeconds("1:02.50"); !ok || math.Abs(sec-62.5) > 1e-6 {
		t.Fatalf("parsePSCPUTimeSeconds(1:02.50) = (%f, %v), want (62.5, true)", sec, ok)
	}
	if sec, ok := parsePSCPUTimeSeconds("1-02:03:04"); !ok || math.Abs(sec-(86400+7200+180+4)) > 1e-6 {
		t.Fatalf("parsePSCPUTimeSeconds(1-02:03:04) = (%f, %v)", sec, ok)
	}
	for _, bad := range []string{"", "NaN:00", "-1:00", "01:99", "01:NaN", "bad", "1-00:65:00"} {
		if sec, ok := parsePSCPUTimeSeconds(bad); ok {
			t.Fatalf("parsePSCPUTimeSeconds(%q) = (%f, true), want (_, false)", bad, sec)
		}
	}
}

func TestLinuxBootTimeZombieCPUListAndCgroupHelpers(t *testing.T) {
	btime := parseLinuxBootTimeSec("cpu  10 0 20\nbtime 1700000000\nprocesses 1234\n")
	if btime != 1700000000 {
		t.Fatalf("btime = %d, want 1700000000", btime)
	}
	// 1700000000s + 12345 ticks @ 100Hz (+123.45s) = 1700000123450ms
	if got := computeLinuxStartedUnixMs(btime, 12345, 100); got != 1700000123450 {
		t.Fatalf("startedUnixMs = %d, want 1700000123450", got)
	}

	if !(linuxProcStatInfo{State: 'Z', ThreadCount: 1}).isDeadOrZombie() {
		t.Fatal("single-thread Z process must be detected as dead/zombie")
	}
	if (linuxProcStatInfo{State: 'Z', ThreadCount: 3}).isDeadOrZombie() {
		t.Fatal("multi-thread leader Z with active threads must not be discarded")
	}
	if !(linuxProcStatInfo{State: 'X', ThreadCount: 4}).isDeadOrZombie() {
		t.Fatal("X dead process must be detected as dead/zombie")
	}

	if got := parseLinuxCPUListCount("0-3,8-11,15"); got != 9 {
		t.Fatalf("parseLinuxCPUListCount = %d, want 9", got)
	}
	if got := parseLinuxCPUListCount("bad-range"); got != 0 {
		t.Fatalf("parseLinuxCPUListCount(bad) = %d, want 0", got)
	}

	if p, ok := parseLinuxCgroupV2Path("1:blkio:/\n0::/system.slice/verdor.service\n"); !ok || p != "/system.slice/verdor.service" {
		t.Fatalf("parseLinuxCgroupV2Path = (%q, %v)", p, ok)
	}
	if lim := parseLinuxCgroupMemoryMax("max\n"); lim != 0 {
		t.Fatalf("parseLinuxCgroupMemoryMax(max) = %d, want 0", lim)
	}
	if lim := parseLinuxCgroupMemoryMax("4294967296\n"); lim != 4294967296 {
		t.Fatalf("parseLinuxCgroupMemoryMax(4GiB) = %d, want 4294967296", lim)
	}
}

func TestCollectLinuxChildrenTreeAllThreads(t *testing.T) {
	procRoot := t.TempDir()
	writeFile := func(rel, content string) {
		t.Helper()
		full := filepath.Join(procRoot, rel)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", full, err)
		}
		if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
			t.Fatalf("write %s: %v", full, err)
		}
	}

	// 主线程 100 无子进程，由 worker 线程 105 派生子进程 200 和 201；
	// 子进程 200 的 worker 线程 208 进一步派生孙进程 300（验证多级全线程归集，P0-2）。
	writeFile("100/task/100/children", "")
	writeFile("100/task/105/children", "200 201\n")
	writeFile("200/task/200/children", "")
	writeFile("200/task/208/children", "300\n")
	writeFile("201/task/201/children", "")
	writeFile("300/task/300/children", "")

	got, status := collectLinuxChildrenTreeFromRoot(procRoot, 100)
	if status != linuxChildrenComplete {
		t.Fatalf("collectLinuxChildrenTreeFromRoot status = %v, want linuxChildrenComplete", status)
	}
	slices.Sort(got)
	want := []int{200, 201, 300}
	if !slices.Equal(got, want) {
		t.Fatalf("descendants = %v, want %v", got, want)
	}

	// 当部分线程缺少 children 文件（如瞬态线程退出）时，必须返回 partial 以触发 PPID 并集补全。
	writeFile("400/task/400/children", "401\n")
	writeFile("400/task/402/stat", "402 (worker) S 1 400")
	writeFile("401/task/401/children", "")
	partialKids, partialStatus := collectLinuxChildrenTreeFromRoot(procRoot, 400)
	if partialStatus != linuxChildrenPartial || !slices.Equal(partialKids, []int{401}) {
		t.Fatalf("partial children = (%v, %v), want ([401], linuxChildrenPartial)", partialKids, partialStatus)
	}

	// 当内核未启用 CONFIG_PROC_CHILDREN（无 children 文件）时，必须返回 unavailable 触发 PPID 回退。
	writeFile("500/task/500/stat", "500 (app) S 1 500")
	if _, fallbackStatus := collectLinuxChildrenTreeFromRoot(procRoot, 500); fallbackStatus != linuxChildrenUnavailable {
		t.Fatalf("expected linuxChildrenUnavailable when children file is missing, got %v", fallbackStatus)
	}
}
