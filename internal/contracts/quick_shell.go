package contracts

import (
	"context"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// ==============================
// 快捷终端执行（Quick Shell）能力常量与反转契约（design/0104）
// ==============================

// CapabilityQuickShellV1 用于 HandshakeResponse.capabilities 声明守护进程支持快捷终端执行与溯源契约。
const CapabilityQuickShellV1 = "quick_shell.v1"

// 快捷终端执行与流式清洗溯源的全局限额常量（对齐 design/0104 §3–§6）。
const (
	QuickShellMaxCommandBytes            = 128 * 1024 // 单次快捷命令最大体积：128 KiB
	QuickShellTempScriptThresholdBytes   = 32 * 1024  // 超过 32 KiB 时落盘 0600 临时脚本执行（避开 Windows CreateProcess 限长）
	QuickShellMaxConcurrentPerSession    = 4          // 同一会话允许并发运行的快捷终端上限
	QuickShellDefaultExcerptMaxBytes     = 16 * 1024  // 回喂 AI 的默认摘录字节上限：16 KiB
	QuickShellDefaultExcerptMaxLines     = 200        // 回喂 AI 的默认摘录行数上限：200 行
	QuickShellMaxExcerptBytes            = 32 * 1024  // 摘录字节硬上限：32 KiB
	QuickShellDefaultReadMaxBytes        = 32 * 1024  // 分页读取默认返回字节上限：32 KiB
	QuickShellMaxReadBytes               = 128 * 1024 // 分页/检索单次返回字节硬上限：128 KiB
	QuickShellStreamLineBufferMaxBytes   = 64 * 1024  // 增量流式清洗器单行活动缓冲区硬上限：64 KiB
	QuickShellBinarySampleBytes          = 8 * 1024   // 清洗前抽样检测二进制输出的样本窗口：8 KiB
	QuickShellPreviewMaxBytes            = 4 * 1024   // 持久化 QuickShellContentBlock.output_preview 字节上限：4 KiB
	QuickShellPreviewMaxLines            = 40         // 持久化 QuickShellContentBlock.output_preview 行数上限：40 行
	QuickShellMaxReferencesPerTurn       = 4          // 单轮用户追问最多展开的 {{ref:shell:...}} 引用个数
	QuickShellMaxReferenceExpandTotalLen = 32 * 1024  // 单轮全部 {{ref:shell:...}} 展开合计字节上限：32 KiB
)

// QuickShellScope 描述经授权与边界校验解析出的快捷终端执行作用域。
type QuickShellScope struct {
	SessionID     string             // 归属会话 ID（无会话场景可为空）
	WorkspaceRoot string             // 规范化后的工作区根目录绝对路径
	WorkingDir    string             // 实际子进程 cmd.Dir 绝对路径
	Scope         corev1.TaskScope   // 会话级或工作区级任务作用域
	AllowWrite    bool               // 目标作用域当前是否允许启动快捷终端写操作
}

// QuickShellSpec 描述一次单命令 PTY 快捷终端的启动规格。
type QuickShellSpec struct {
	SessionID        string                  // 可选归属会话 ID（空串表示纯工作区作用域运行）
	WorkspaceRoot    string                  // 可选工作区根路径（无会话场景下用于校验）
	WorkingDir       string                  // 可选显式工作目录（空串时自动按作用域解析）
	Command          string                  // 待执行的原始 Shell 命令文本（最大 128 KiB）
	ShellHint        string                  // 可选语言/Shell 提示（如 "bash"/"zsh"/"sh"/"powershell"/"cmd"）
	Source           corev1.QuickShellSource // 触发来源（代码块 / ! 输入框 / CLI / Mobile）
	SourceMessageID  string                  // 可选触发来源的消息 ID
	SourceBlockIndex uint32                  // 可选触发来源的围栏代码块序号
	Cols             uint32                  // 初始 PTY 列数（0 时采用默认值）
	Rows             uint32                  // 初始 PTY 行数（0 时采用默认值）
	ClientID         string                  // 发起请求的客户端标识，用于初始化 viewport_owner_client_id
}

// QuickShellExcerpt 描述面向消息卡片预览或 AI 续答回喂的洁净截断摘录快照。
type QuickShellExcerpt struct {
	TaskID                string // 关联后台任务 ID
	Content               string // 已清洗 ANSI 并按 25%/75% 头尾截断后的 UTF-8 文本
	Truncated             bool   // 是否因超过字节或行数上限而发生截断
	TotalLines            uint32 // 清洗后文本总行数
	TotalBytes            uint64 // 清洗后文本总字节数
	RawLogRolled          bool   // 原始 .log 是否曾发生滚存覆盖（增量清洗流本身零丢头）
	BinaryOmitted         bool   // 是否因检测到二进制载荷而省略正文
	TranscriptAvailable   bool   // 完整洁净 .txt 溯源文件当前是否可读
	TranscriptDisplayPath string // 脱敏后的相对溯源显示路径
}

// QuickShellTranscriptQuery 定义分页或关键字/正则检索洁净命令输出的参数。
type QuickShellTranscriptQuery struct {
	SessionID  string // 仅允许读取归属此会话的任务（MCP 侧强校验；空串仅限内部无会话上下文显式调用）
	TaskID     string // 目标快捷终端任务 ID
	StartLine  uint32 // 1-based 起始行号（0 视为 1）
	LineCount  uint32 // 期望返回行数（0 使用默认值，受 max_bytes 约束）
	Grep       string // 可选 RE2 正则或字面子串检索条件
	MaxBytes   uint32 // 返回字节上限（0 默认 32 KiB，最高 128 KiB）
	EnforceSID bool   // 为 true 时强制校验任务必须归属 SessionID，防止跨会话越权读取
}

// QuickShellTranscriptPage 表示一次分页或检索读取洁净命令输出的结果。
type QuickShellTranscriptPage struct {
	TaskID                string // 关联任务 ID
	CommandSummary        string // 脱敏后的单行命令摘要
	Content               string // 返回的文本片段
	StartLine             uint32 // 实际起始行号（1-based）
	EndLine               uint32 // 实际结束行号（1-based，无内容时为 0）
	TotalLines            uint32 // 文件总行数
	TotalBytes            uint64 // 文件总字节数
	Truncated             bool   // 本次结果是否因行数或 max_bytes 限额截断
	RawLogRolled          bool   // 原始 .log 是否曾发生滚存
	BinaryOmitted         bool   // 是否为二进制输出被省略
	TranscriptDisplayPath string // 脱敏相对路径
}

// QuickShellExitEvent 封装快捷终端退出时异步推送给 SessionActor / Pool 的完整终态摘要。
type QuickShellExitEvent struct {
	SessionID     string                        // 所属会话 ID
	TaskID        string                        // 任务 ID
	Summary       *corev1.BackgroundTaskSummary // 已持久化落盘的终态任务摘要
	StoppedByUser bool                          // 是否由用户主动通过停止按钮/Ctrl+C 终止
	DurationMs    uint64                        // 命令实际运行时长（毫秒）
	Excerpt       QuickShellExcerpt             // 洁净预览摘录与元数据
}

// QuickShellExitHook 在快捷终端进程完成元数据落盘与 done 通道关闭后异步触发，
// 供 DaemonCorePool 将终态投递至目标 SessionActor（或对已冷卸载会话直写存储）。
type QuickShellExitHook func(ctx context.Context, ev QuickShellExitEvent)

// QuickShellScopeResolver 由 internal/daemon 实现并经 internal/app 反转注入 internal/background，
// 用于在启动或读取快捷终端前统一校验会话可写性（未归档/未换段锁/非 AI 托管禁写）与目录边界。
type QuickShellScopeResolver interface {
	// ResolveQuickShellScope 校验并解析会话或工作区下的快捷终端目标作用域与合法 cmd.Dir。
	ResolveQuickShellScope(ctx context.Context, sessionID, workspaceRoot, requestedWorkingDir string) (*QuickShellScope, error)

	// VerifyTaskSessionAccess 校验指定 taskID 是否允许在 sessionID 作用域下被读取。
	VerifyTaskSessionAccess(ctx context.Context, sessionID, taskID string) error
}

// QuickShellRunner 抽象单命令 PTY 快捷终端的启动、摘录读取与完整洁净文本溯源能力，
// 由 internal/background 实现并经 internal/app 注入 internal/daemon 与 internal/mcpbridge，
// 严守 ARCHITECTURE.md 禁止反向依赖的分层边界。
type QuickShellRunner interface {
	// RunQuickShell 在校验通过的目录下启动单命令 PTY 快捷终端并立即返回初始摘要。
	RunQuickShell(ctx context.Context, spec QuickShellSpec) (*corev1.BackgroundTaskSummary, error)

	// GetQuickShellExcerpt 构建用于卡片预览或 AI 回喂的 25%/75% 头尾截断洁净摘录。
	GetQuickShellExcerpt(ctx context.Context, sessionID, taskID string, maxBytes, maxLines int) (*QuickShellExcerpt, error)

	// ReadQuickShellTranscript 分页或按 grep 条件读取完整洁净 .txt 溯源文本。
	ReadQuickShellTranscript(ctx context.Context, q QuickShellTranscriptQuery) (*QuickShellTranscriptPage, error)

	// GetQuickShellSummary 读取指定快捷终端任务的最新摘要（实时优先、回退持久化仓储）。
	GetQuickShellSummary(ctx context.Context, taskID string) (*corev1.BackgroundTaskSummary, error)

	// SetQuickShellExitHook 注册单命令 PTY 退出后的异步通知钩子。
	SetQuickShellExitHook(hook QuickShellExitHook)
}
