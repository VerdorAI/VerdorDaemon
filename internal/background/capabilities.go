package background

import (
	"regexp"
	"strings"
	"unicode/utf8"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// ==============================
// 权威能力位图计算、状态判定与 UTF-8 边界辅助
// ==============================

// IsTaskStatusActive 判断任务状态是否仍处于活跃态（RUNNING 或 SCHEDULED）。
func IsTaskStatusActive(st corev1.TaskStatus) bool {
	return st == corev1.TaskStatus_TASK_STATUS_RUNNING || st == corev1.TaskStatus_TASK_STATUS_SCHEDULED
}

// SupportsNativeExternalStop 判断指定的外部异步任务是否支持不中断对话的协议原生单任务直停
// （当前为 Claude Code `stream-json` 原生 `control_request{subtype:"stop_task"}`，须具备非空 externalTaskID）。
func SupportsNativeExternalStop(category corev1.TaskCategory, sourceEngine, externalTaskID string) bool {
	if category != corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND {
		return false
	}
	if strings.TrimSpace(externalTaskID) == "" {
		return false
	}
	switch strings.ToLower(strings.TrimSpace(sourceEngine)) {
	case "claude-code", "claude_code", "claude":
		return true
	default:
		return false
	}
}

// ComputeTaskCapabilitiesForTask 依据任务分类、状态、调度元数据、来源引擎与外部任务 ID
// 计算服务端权威能力位图；在保持强只读（禁止写入与调尺）的同时，对支持协议原生单任务直停的
// 外部异步任务（如 Claude Code `stop_task`）开放 `CanStopDirectly=true` 且关闭对话引导停。
func ComputeTaskCapabilitiesForTask(
	category corev1.TaskCategory,
	status corev1.TaskStatus,
	scheduleMeta *corev1.TaskScheduleMeta,
	sourceEngine string,
	externalTaskID string,
) *corev1.TaskCapabilities {
	caps := ComputeTaskCapabilities(category, status, scheduleMeta)
	if status == corev1.TaskStatus_TASK_STATUS_RUNNING && SupportsNativeExternalStop(category, sourceEngine, externalTaskID) {
		caps.CanStopDirectly = true
		caps.CanRequestAgentStop = false
	}
	return caps
}

// ComputeTaskCapabilities 严格依据任务物理归属类别、运行态与调度元数据计算服务端权威能力位图（design/0081 §2）。
//
// 任何非活跃态任务一律返回全 false；外部异步命令、ACP 代管终端与定时/自动化任务
// 恒定禁止键盘写入与视口调整，确保三层纵深只读硬门禁不可被上游伪造或绕过。
func ComputeTaskCapabilities(category corev1.TaskCategory, status corev1.TaskStatus, scheduleMeta *corev1.TaskScheduleMeta) *corev1.TaskCapabilities {
	if !IsTaskStatusActive(status) {
		return &corev1.TaskCapabilities{}
	}
	switch category {
	case corev1.TaskCategory_TASK_CATEGORY_USER_PTY,
		corev1.TaskCategory_TASK_CATEGORY_USER_QUICK_SHELL:
		if status != corev1.TaskStatus_TASK_STATUS_RUNNING {
			return &corev1.TaskCapabilities{}
		}
		return &corev1.TaskCapabilities{
			CanWriteInput:       true,
			CanResizeViewport:   true,
			CanStopDirectly:     true,
			CanRequestAgentStop: false,
		}
	case corev1.TaskCategory_TASK_CATEGORY_AGENT_PTY:
		if status != corev1.TaskStatus_TASK_STATUS_RUNNING {
			return &corev1.TaskCapabilities{}
		}
		return &corev1.TaskCapabilities{
			CanWriteInput:       true,
			CanResizeViewport:   true,
			CanStopDirectly:     true,
			CanRequestAgentStop: false,
		}
	case corev1.TaskCategory_TASK_CATEGORY_ACP_HOSTED_TERMINAL:
		if status != corev1.TaskStatus_TASK_STATUS_RUNNING {
			return &corev1.TaskCapabilities{}
		}
		return &corev1.TaskCapabilities{
			CanWriteInput:       false,
			CanResizeViewport:   false,
			CanStopDirectly:     true,
			CanRequestAgentStop: false,
		}
	case corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND:
		if status != corev1.TaskStatus_TASK_STATUS_RUNNING {
			return &corev1.TaskCapabilities{}
		}
		return &corev1.TaskCapabilities{
			CanWriteInput:       false,
			CanResizeViewport:   false,
			CanStopDirectly:     false,
			CanRequestAgentStop: true,
		}
	case corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER:
		// 幽篁原生自动化（AutomationId 非空）通过自动化专用暂停/试跑入口管控，不走通用 KillTask 或对话停止指令。
		if scheduleMeta != nil && strings.TrimSpace(scheduleMeta.GetAutomationId()) != "" {
			return &corev1.TaskCapabilities{}
		}
		return &corev1.TaskCapabilities{
			CanWriteInput:       false,
			CanResizeViewport:   false,
			CanStopDirectly:     false,
			CanRequestAgentStop: true,
		}
	default:
		return &corev1.TaskCapabilities{}
	}
}

// ==============================
// 私有本地 URL 探测与 UTF-8 字符边界工具
// ==============================

var (
	reANSIStrip = regexp.MustCompile(`\x1b\[[0-9;?]*[ -/]*[@-~]`)
	reLocalURL  = regexp.MustCompile(`https?://(?:localhost|127\.0\.0\.1|0\.0\.0\.0|\[::1\]):\d{2,5}(?:/[^\s"'<>)\]]*)?`)
)

// detectLocalURL 从终端输出片段中提取首个本地开发服务预览地址，并剥离 ANSI 颜色转义序列。
func detectLocalURL(chunk []byte) string {
	if len(chunk) == 0 {
		return ""
	}
	cleaned := reANSIStrip.ReplaceAllString(string(chunk), "")
	match := reLocalURL.FindString(cleaned)
	if match == "" {
		return ""
	}
	match = strings.TrimRight(match, ".,;:!?")
	match = strings.Replace(match, "://0.0.0.0:", "://localhost:", 1)
	return match
}

// isUTF8Continuation 判断字节 b 是否为多字节 UTF-8 序列的后续字节（10xxxxxx）。
func isUTF8Continuation(b byte) bool {
	return (b & 0xC0) == 0x80
}

// advanceUTF8BoundaryStart 返回跳过开头残缺 UTF-8 后续字节后的安全起始索引（最多前进 3 字节）。
func advanceUTF8BoundaryStart(b []byte) int {
	n := len(b)
	limit := min(n, 3)
	i := 0
	for i < limit && isUTF8Continuation(b[i]) {
		i++
	}
	return i
}

// trailingIncompleteUTF8Len 返回切片末尾尚未闭合的多字节 UTF-8 残片长度（0..3 字节）。
func trailingIncompleteUTF8Len(b []byte) int {
	n := len(b)
	if n == 0 {
		return 0
	}
	// 最多向后回溯 3 个字节查找最近的非后续字节（起始字节）。
	start := n - 1
	minStart := max(0, n-3)
	for start > minStart && isUTF8Continuation(b[start]) {
		start--
	}
	lead := b[start]
	if lead < utf8.RuneSelf {
		return 0
	}
	var expected int
	switch {
	case lead&0xE0 == 0xC0:
		expected = 2
	case lead&0xF0 == 0xE0:
		expected = 3
	case lead&0xF8 == 0xF0:
		expected = 4
	default:
		// 非法前导字节（如裸 continuation 或 0xF8+）不作为未闭合有效序列暂存。
		return 0
	}
	have := n - start
	if have >= expected {
		return 0
	}
	for i := start + 1; i < n; i++ {
		if !isUTF8Continuation(b[i]) {
			return 0
		}
	}
	return have
}
