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

	meminfo := "MemTotal:       16384000 kB\nMemFree:         1024000 kB\n"
	if got := parseLinuxMeminfoTotalBytes(meminfo); got != 16384000*1024 {
		t.Fatalf("MemTotal = %d, want %d", got, 16384000*1024)
	}

	if rss, ok := parseLinuxProcStatmRSS("1000 512 100 1 0 200 0", 4096); !ok || rss != 512*4096 {
		t.Fatalf("statm rss = (%d, %v), want (%d, true)", rss, ok, 512*4096)
	}

	kids := parseLinuxChildrenPIDs("101 102  103\n")
	if len(kids) != 3 || kids[0] != 101 || kids[2] != 103 {
		t.Fatalf("children = %v, want [101 102 103]", kids)
	}

	if sec := parsePSCPUTimeSeconds("1:02.50"); math.Abs(sec-62.5) > 1e-6 {
		t.Fatalf("parsePSCPUTimeSeconds(1:02.50) = %f, want 62.5", sec)
	}
	if sec := parsePSCPUTimeSeconds("1-02:03:04"); math.Abs(sec-(86400+7200+180+4)) > 1e-6 {
		t.Fatalf("parsePSCPUTimeSeconds(1-02:03:04) = %f", sec)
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

	got, ok := collectLinuxChildrenTreeFromRoot(procRoot, 100)
	if !ok {
		t.Fatal("collectLinuxChildrenTreeFromRoot returned ok=false")
	}
	slices.Sort(got)
	want := []int{200, 201, 300}
	if !slices.Equal(got, want) {
		t.Fatalf("descendants = %v, want %v", got, want)
	}

	// 当内核未启用 CONFIG_PROC_CHILDREN（无 children 文件）时，必须返回 ok=false 触发 PPID 回退。
	writeFile("500/task/500/stat", "500 (app) S 1 500")
	if _, fallbackOK := collectLinuxChildrenTreeFromRoot(procRoot, 500); fallbackOK {
		t.Fatal("expected ok=false when children file is unavailable")
	}
}
