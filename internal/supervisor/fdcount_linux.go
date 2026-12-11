//go:build linux

package supervisor

import (
	"fmt"
	"os"
)

// ProcessOpenFDCount 返回指定存活 OS 进程当前持有的文件描述符总数。
// 在 Linux 上通过读取 `/proc/<pid>/fd` 目录项数量实现；若进程不存在或无权限则返回 (0, false)。
func ProcessOpenFDCount(pid int) (int, bool) {
	if pid <= 0 {
		return 0, false
	}
	entries, err := os.ReadDir(fmt.Sprintf("/proc/%d/fd", pid))
	if err != nil {
		return 0, false
	}
	return len(entries), true
}
