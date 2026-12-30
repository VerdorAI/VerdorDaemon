//go:build linux

package supervisor

import (
	"fmt"
	"os"
	"strconv"
	"strings"
)

// readProcessStartMarker 从 `/proc/<pid>/stat` 直接读取第 22 列原始 `starttime` ticks，
// 零子进程开销、兼容无 `ps` 极简容器，并与 internal/monitor 的 StartTimeMarker 格式严格一致（P0-01）。
func readProcessStartMarker(pid int) string {
	if pid <= 0 {
		return ""
	}
	rawBytes, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return ""
	}
	raw := string(rawBytes)
	rparen := strings.LastIndexByte(raw, ')')
	if rparen < 0 || rparen+1 >= len(raw) {
		return ""
	}
	fields := strings.Fields(raw[rparen+1:])
	// fields[0] = state (第 3 列)，fields[19] = starttime (第 22 列)。
	if len(fields) < 20 {
		return ""
	}
	if _, err := strconv.ParseUint(fields[19], 10, 64); err != nil {
		return ""
	}
	return fields[19]
}
