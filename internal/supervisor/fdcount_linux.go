//go:build linux

package supervisor

import (
	"fmt"
	"os"
	"strconv"
)

// ProcessOpenFDCount 返回指定存活 OS 进程当前持有的文件描述符总数。
// 在 Linux 上读取 `/proc/<pid>/fd` 目录项数量，并在自采样自身进程时剔除本次枚举目录占用的观察者 FD（Q-18）；
// 若进程不存在或无权限则返回 (0, false)。
func ProcessOpenFDCount(pid int) (int, bool) {
	if pid <= 0 {
		return 0, false
	}
	if pid == os.Getpid() {
		f, err := os.Open("/proc/self/fd")
		if err != nil {
			return 0, false
		}
		selfFD := strconv.Itoa(int(f.Fd()))
		names, err := f.Readdirnames(-1)
		_ = f.Close()
		if err != nil {
			return 0, false
		}
		count := len(names)
		for _, n := range names {
			if n == selfFD {
				count--
				break
			}
		}
		if count < 0 {
			count = 0
		}
		return count, true
	}
	entries, err := os.ReadDir(fmt.Sprintf("/proc/%d/fd", pid))
	if err != nil {
		return 0, false
	}
	return len(entries), true
}
