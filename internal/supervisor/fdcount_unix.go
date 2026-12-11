//go:build unix

package supervisor

import "golang.org/x/sys/unix"

// ProcessOpenFileSoftLimit 返回当前进程生效的 RLIMIT_NOFILE 软上限（单进程最大可打开文件描述符数）。
// 若上限为无限或查询失败则返回 (0, false)。
func ProcessOpenFileSoftLimit() (uint64, bool) {
	var rl unix.Rlimit
	if err := unix.Getrlimit(unix.RLIMIT_NOFILE, &rl); err != nil {
		return 0, false
	}
	cur := uint64(rl.Cur)
	// Linux 上 RLIM_INFINITY 为 ^uint64(0)，Darwin/BSD 上为 1<<63-1。
	if cur == 0 || cur == ^uint64(0) || cur == (1<<63-1) {
		return 0, false
	}
	return cur, true
}
