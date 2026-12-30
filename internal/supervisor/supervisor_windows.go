//go:build windows

package supervisor

import (
	"fmt"
	"os/exec"
	"sync"
	"syscall"
	"time"
	"unsafe"

	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"golang.org/x/sys/windows"
)

// ==============================
// Windows 平台进程组与作业对象实现
// ==============================

type windowsJobHandle struct {
	mu     sync.Mutex     // 协调 Close 与 GroupProcessIDs 并发访问句柄，防止句柄释放竞态
	handle windows.Handle // Windows Job Object 内核句柄，关闭时连带终止关联进程树
}

// Close 幂等关闭 Windows Job Object 句柄并触发关联进程树回收。
func (j *windowsJobHandle) Close() error {
	if j == nil {
		return nil
	}
	j.mu.Lock()
	h := j.handle
	j.handle = 0
	j.mu.Unlock()
	if h == 0 {
		return nil
	}
	return windows.CloseHandle(h)
}

// processIDs 查询绑定到当前 Windows Job Object 的全部存活成员进程 PID 列表（design/0101）。
// 若成员持续增长导致达到重试或容量上限仍返回 ERROR_MORE_DATA，truncated 为 true 提示调用方标记部分采样。
func (j *windowsJobHandle) processIDs() (pids []int, ok bool, truncated bool) {
	if j == nil {
		return nil, false, false
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.handle == 0 {
		return nil, false, false
	}

	// Win32 JOBOBJECT_BASIC_PROCESS_ID_LIST 头部为两个 uint32（共 8 字节），其后紧跟 ULONG_PTR 数组。
	ptrSize := int(unsafe.Sizeof(uintptr(0)))
	headerElems := 8 / ptrSize
	if headerElems <= 0 {
		headerElems = 1
	}

	type jobBasicPIDListHeader struct {
		NumberOfAssignedProcesses uint32
		NumberOfProcessIdsInList  uint32
	}

	const maxCapacity = 4096
	capacity := 64
	for attempt := 0; attempt < 3; attempt++ {
		buf := make([]uintptr, headerElems+capacity)
		byteLen := uint32(len(buf) * ptrSize)
		var retLen uint32
		err := windows.QueryInformationJobObject(
			j.handle,
			windows.JobObjectBasicProcessIdList,
			uintptr(unsafe.Pointer(&buf[0])),
			byteLen,
			&retLen,
		)
		hdr := (*jobBasicPIDListHeader)(unsafe.Pointer(&buf[0]))
		if err == windows.ERROR_MORE_DATA && attempt < 2 {
			needed := int(hdr.NumberOfAssignedProcesses) + 32
			if needed > maxCapacity {
				needed = maxCapacity
			}
			if needed > capacity {
				capacity = needed
				continue
			}
		}
		if err != nil && err != windows.ERROR_MORE_DATA {
			return nil, false, false
		}
		isTruncated := err == windows.ERROR_MORE_DATA || hdr.NumberOfAssignedProcesses > hdr.NumberOfProcessIdsInList
		count := int(hdr.NumberOfProcessIdsInList)
		if count < 0 {
			count = 0
		}
		if maxElems := len(buf) - headerElems; count > maxElems {
			count = maxElems
		}
		out := make([]int, 0, count)
		for i := 0; i < count; i++ {
			if memberPID := int(buf[headerElems+i]); memberPID > 0 {
				out = append(out, memberPID)
			}
		}
		return out, true, isTruncated
	}
	return nil, false, false
}

// GroupProcessIDs 查询 Windows 下与受管进程 pid 绑定到同一 Job Object 的全部成员进程 PID 列表（design/0101）。
// 若 s 为 nil、目标 pid 未受监管或未关联有效 Job Object，则返回 (nil, false)。
func (s *ProcessSupervisor) GroupProcessIDs(pid, pgid int) ([]int, bool) {
	pids, ok, _ := s.GroupProcessIDsWithStatus(pid, pgid)
	return pids, ok
}

// GroupProcessIDsWithStatus 查询 Windows Job Object 成员并额外回报是否因容量/并发增长触发截断（P1-08）。
func (s *ProcessSupervisor) GroupProcessIDsWithStatus(pid, _ int) ([]int, bool, bool) {
	if s == nil || pid <= 0 {
		return nil, false, false
	}
	s.mu.Lock()
	mp, ok := s.procs[pid]
	var jh *windowsJobHandle
	if ok && mp != nil {
		jh, _ = mp.job.(*windowsJobHandle)
	}
	s.mu.Unlock()
	if jh == nil {
		return nil, false, false
	}
	return jh.processIDs()
}

func configureCommand(cmd *exec.Cmd, withTTY bool) {
	if cmd == nil {
		return
	}
	if !withTTY {
		// 非 PTY 常驻/工具子进程合并 HideWindow 与 CREATE_NO_WINDOW，防止无控制台父进程弹出终端窗口（BUG 0161）。
		// PTY（ConPTY）任务严禁附加 CREATE_NO_WINDOW，以免破坏伪控制台握手。
		utility.HideWindow(cmd)
	} else if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.CreationFlags |= windows.CREATE_NEW_PROCESS_GROUP
}

func resolvePGID(pid int) int {
	return pid
}

func isProcessGroupAlive(pgid int) bool {
	if pgid <= 0 {
		return false
	}
	// 优先以 SYNCHRONIZE 零超时等待检查准确存活态，避免 STILL_ACTIVE(259) 退出码歧义（P1-12）。
	if h, err := windows.OpenProcess(windows.SYNCHRONIZE, false, uint32(pgid)); err == nil {
		defer windows.CloseHandle(h)
		ev, wErr := windows.WaitForSingleObject(h, 0)
		return wErr == nil && ev == uint32(windows.WAIT_TIMEOUT)
	}
	h, err := windows.OpenProcess(windows.PROCESS_QUERY_LIMITED_INFORMATION, false, uint32(pgid))
	if err != nil {
		return false
	}
	defer windows.CloseHandle(h)
	var code uint32
	if err := windows.GetExitCodeProcess(h, &code); err != nil {
		return false
	}
	return code == 259 // Windows STILL_ACTIVE 退出码
}

func killProcessGroup(pgid int, _ time.Duration) error {
	if pgid <= 0 {
		return nil
	}
	h, err := windows.OpenProcess(windows.PROCESS_TERMINATE, false, uint32(pgid))
	if err != nil {
		return nil
	}
	defer windows.CloseHandle(h)
	return windows.TerminateProcess(h, 1)
}

func readProcessStartMarkerFromHandle(h windows.Handle) string {
	var creation, exit, kernel, user windows.Filetime
	if err := windows.GetProcessTimes(h, &creation, &exit, &kernel, &user); err != nil {
		return ""
	}
	return fmt.Sprintf("%d:%d", creation.HighDateTime, creation.LowDateTime)
}

func verifyProcessIdentity(pid, _ int, expectedMarker string) bool {
	if pid <= 0 || expectedMarker == "" {
		return false
	}
	cur := readProcessStartMarker(pid)
	return cur != "" && cur == expectedMarker
}

// killVerifiedProcessGroup 在单一进程句柄上先核验 GetProcessTimes 创建时间标记再调用 TerminateProcess，
// 彻底消除“先核验、后重新按裸 PID 打开强杀”的 TOCTOU 竞态误杀风险（P0-01）。
func killVerifiedProcessGroup(pid, pgid int, expectedMarker string, _ time.Duration) error {
	targetPID := pid
	if targetPID <= 0 {
		targetPID = pgid
	}
	if targetPID <= 0 {
		return nil
	}
	if expectedMarker == "" {
		return killProcessGroup(targetPID, 0)
	}
	h, err := windows.OpenProcess(windows.PROCESS_QUERY_LIMITED_INFORMATION|windows.PROCESS_TERMINATE, false, uint32(targetPID))
	if err != nil {
		return nil
	}
	defer windows.CloseHandle(h)
	if cur := readProcessStartMarkerFromHandle(h); cur == "" || cur != expectedMarker {
		return nil
	}
	return windows.TerminateProcess(h, 1)
}

func readProcessStartMarker(pid int) string {
	if pid <= 0 {
		return ""
	}
	h, err := windows.OpenProcess(windows.PROCESS_QUERY_LIMITED_INFORMATION, false, uint32(pid))
	if err != nil {
		return ""
	}
	defer windows.CloseHandle(h)
	return readProcessStartMarkerFromHandle(h)
}

// attachProcessToJob 创建配置了 JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE 标志的 Windows Job Object 并将 pid 绑入其中，
// 以便关闭作业句柄或守护进程退出时由操作系统自动清理整棵进程树。
func attachProcessToJob(pid int) (platformJobHandle, error) {
	if pid <= 0 {
		return nil, nil
	}
	job, err := windows.CreateJobObject(nil, nil)
	if err != nil {
		return nil, err
	}
	info := windows.JOBOBJECT_EXTENDED_LIMIT_INFORMATION{}
	info.BasicLimitInformation.LimitFlags = windows.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
	_, err = windows.SetInformationJobObject(
		job,
		windows.JobObjectExtendedLimitInformation,
		uintptr(unsafe.Pointer(&info)),
		uint32(unsafe.Sizeof(info)),
	)
	if err != nil {
		_ = windows.CloseHandle(job)
		return nil, err
	}
	proc, err := windows.OpenProcess(windows.PROCESS_SET_QUOTA|windows.PROCESS_TERMINATE, false, uint32(pid))
	if err != nil {
		_ = windows.CloseHandle(job)
		return nil, err
	}
	defer windows.CloseHandle(proc)
	if err := windows.AssignProcessToJobObject(job, proc); err != nil {
		_ = windows.CloseHandle(job)
		return nil, err
	}
	return &windowsJobHandle{handle: job}, nil
}
