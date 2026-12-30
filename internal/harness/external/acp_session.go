package external

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"os"
	"strings"
	"sync"
	"time"

	acp "github.com/coder/acp-go-sdk"
	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/bgtrack"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/plan"
	"github.com/VerdorAI/VerdorDaemon/internal/runtimesnapshot"
	"github.com/VerdorAI/VerdorDaemon/internal/supervisor"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 私有契约断言与会话状态结构
// ==============================

var (
	_ contracts.HarnessSession                = (*acpSession)(nil)
	_ contracts.ConfigOptionsSession          = (*acpSession)(nil)
	_ contracts.WorkspaceSyncableSession      = (*acpSession)(nil)
	_ contracts.PoolMetadataSession           = (*acpSession)(nil)
	_ contracts.RemoteDeletableSession        = (*acpSession)(nil)
	_ contracts.SlashCommandsSession          = (*acpSession)(nil)
	_ contracts.SubagentControllableSession   = (*acpSession)(nil)
	_ contracts.DecisionReplyPreflightSession = (*acpSession)(nil)
	_ contracts.PlanSyncableSession           = (*acpSession)(nil)
	_ contracts.PostCompactReminderSession    = (*acpSession)(nil)
	_ contracts.ContextInventorySession       = (*acpSession)(nil)
	_ contracts.RuntimeProcessInspector       = (*acpSession)(nil)
)

type trackedToolCall struct {
	Name              string       // 工具显示名或内部工具标识
	Kind              acp.ToolKind // ACP 工具语义分类（如 execute/read/edit）
	InputJSON         string       // 已上报的工具入参 JSON（含由 Locations 补齐的路径信息）
	TargetPaths       []string     // 工具期间累积观测到的全部目标文件路径（Locations / Content.Diff / WriteTextFile）
	HadFSWrite        bool         // 工具期间是否观测到 ACP 客户端 fs/write_text_file 直写落盘
	LastOutput        string       // 最近一次上报的工具输出文本，用于累计型 ToolCallUpdate 计算增量
	StartedAt         time.Time    // 工具调用开始时间，用于补齐完成耗时
	LinkedSubagentID  string       // L1 SessionReference 指向的子代理会话 ID
	LinkedTerminalIDs []string     // 工具内容中内嵌的 ACP terminal/* 受管终端 ID 列表
	IsMetaSubagent    bool         // 是否为 L2 _meta.claudeCode.subagent 发起的虚拟子代理父工具
}

type subagentMessageRoute struct {
	SenderSubagentID    string // 跨会话消息发送方子代理 ID（空表示顶层父会话）
	RecipientSubagentID string // 跨会话消息接收方子代理 ID（空表示顶层父会话）
}

const (
	maxEarlySubagentSessions       = 32  // 单会话最多暂存未宣告子代理会话数，防止恶意或僵尸 ID 泄漏内存
	maxEarlyUpdatesPerSubagent     = 256 // 单未宣告子代理最多前置缓冲的事件数
	maxTrackedSubagentMessageRoute = 256 // 跨会话消息路由缓存上限
)

type pendingApproval struct {
	approvalID    string                          // 关联的审批记录唯一标识
	toolCallID    string                          // 关联的工具调用 ID
	subagentID    string                          // 所属外部子代理 ID（空为顶层父会话）
	elicitationID acp.ElicitationId               // URL Mode Elicitation 标识（非 Elicitation 为空）
	ch            chan contracts.ApprovalDecision // 接收用户审批裁决的带缓冲通道
	cancelCh      chan struct{}                   // 会话关闭、回合中断或子代理取消时解除等待的通道
	completeCh    chan struct{}                   // 代理通过 elicitation/complete 通知带外完成时解除等待的通道
	cancelOnce    sync.Once                       // 确保 cancelCh 仅关闭一次
	completeOnce  sync.Once                       // 确保 completeCh 仅关闭一次
}

func (p *pendingApproval) signalCancel() {
	if p == nil {
		return
	}
	p.cancelOnce.Do(func() {
		if p.cancelCh != nil {
			close(p.cancelCh)
		}
	})
}

func (p *pendingApproval) signalComplete() {
	if p == nil {
		return
	}
	p.completeOnce.Do(func() {
		if p.completeCh != nil {
			close(p.completeCh)
		}
	})
}

type acpSession struct {
	sessionID              string                          // 守护进程受管会话 ID（用于受管终端归属与后台任务投影）
	kind                   corev1.HarnessKind              // 所属执行引擎类型（ACP 或复用的 Antigravity）
	providerID             string                          // 逻辑助手唯一标识（design/0046）
	projectID              string                          // 所属虚拟项目 ID；非空时沙盒白名单严格以投影与挂载为准，绝不自动放行 workspaceRoot
	workspaceRoot          string                          // 规范化后的工作区沙箱根目录绝对路径
	effectiveCWD           string                          // 会话工作目录绝对路径（虚拟项目下固定为 p/<hash>/）
	staticAddDirs          []string                        // 建会期通过配置或选项显式声明的静态附加目录列表
	allowedPaths           []string                        // 文件读写沙盒放行根路径集合（含 effectiveCWD、活跃挂载目标与 GitCommonDir）
	allowedLogRoots        []string                        // 允许后台任务实时日志轮询器安全读取的外部日志根目录白名单
	externalSessionID      string                          // 代理侧返回的会话 ID（受 mu 保护）
	caps                   *corev1.HarnessCapabilities     // 协议握手后确认的能力位图
	supportsClose          bool                            // 代理是否在能力协商中声明支持 session/close
	supportsDelete         bool                            // 代理是否在能力协商中声明支持 session/delete
	supportsFork           bool                            // 代理是否在能力协商中声明支持 session/fork
	supportsResume         bool                            // 代理是否在能力协商中声明支持 session/resume
	supportsLoad           bool                            // 代理是否在能力协商中声明支持 session/load
	supportsAdditionalDirs bool                            // 代理是否在能力协商中声明支持会话级 AdditionalDirectories
	promptImageKnown       bool                            // 是否已由 initialize 协商显式确认 promptCapabilities.image
	supportsPromptImage    bool                            // 代理在 initialize 中是否声明支持内联图片 Prompt 块
	agyTurnUsage           bool                            // Antigravity ACP 是否声明 agentCapabilities._meta.antigravity.turnUsage
	enableElicitation      bool                            // 本会话是否启用 ACP Elicitation 征询能力（默认 false，关闭时拒绝入站征询）
	enableTerminalHost     bool                            // 本会话是否启用 ACP terminal/* 客户端只读终端代管能力
	managedTerminal        contracts.ManagedTerminalRunner // 反转注入的 ACP 受管终端代管器（严禁直接依赖 internal/background）
	bgTracker              *bgtrack.Tracker                // 本会话外部异步后台命令与定时调度归约状态机
	agyAdapter             *bgtrack.AgyAdapter             // Antigravity 工具调用后台任务适配器（仅 Antigravity 会话启用）
	planTracker            *plan.Tracker                   // 本会话多槽位执行计划归约状态机（design/0075）
	claudeTasks            *plan.ClaudeTaskTracker         // ACP 工具旁路兜底用的增量任务归约器（design/0075）
	purgeProfileJSON       string                          // 脱敏隔离环境描述 JSON，供外部快照异步销毁发件箱使用
	rollbackStratOnce      sync.Once                       // 缓存稳定回退策略实例，避免重复 SetStrategy 误判策略变更（BUG 0197）
	rollbackStrat          *acpRollbackStrategy            // 绑定到本会话的唯一回退策略对象
	prefork                acpPreForkState                 // 空闲期后台异步预分叉、超时防孤儿与体积/耗时熔断状态（BUG 0197）
	mcpServers                    []acp.McpServer                 // 建会期下发的 MCP Server 列表（回退/重做重绑时原样透传）
	addDirs                       []string                        // 建会期下发的附加目录列表（回退/重做重绑时原样透传）
	sysPrompt                     *acp.SystemPrompt               // 建会期下发的 Tier A 标准系统提示词配置（回退/重做重绑时原样透传）
	sysPromptMeta                 acp.Meta                        // 建会期下发的 Tier B Antigravity _meta 系统提示词载荷（回退/重做/分叉/恢复 5 处全透传，design/0095）
	fallbackSystemPrompt          string                          // Tier C 只读系统指令母本（供首轮 /undo 重建空会话时无损恢复，design/0095）
	compactSkillReminder          string                          // Tier C 压缩后下轮前置注入的极简技能重锚提醒（<= 256 字节，design/0095）
	initialAddDirsFP              string                          // 建会期下发的附加目录规范指纹，用于动态挂载重连判定
	autoApprovePermissions bool                            // 启动时是否开启 YOLO 全自动免审批模式
	restartOnModeSwitch    bool                            // 切入/切出 YOLO 或不可热切权限模式时是否要求通过安全边界重启同会话生效

	pooled     bool              // 是否挂载于共享 acpMuxConnection 进程池
	sharedConn *acpMuxConnection // 共享池模式下的底层多路复用连接；1:1 独占模式为 nil
	bucketKey  string            // 共享池模式下所属隔离指纹桶摘要；1:1 独占模式为空

	proc      *supervisor.ManagedProcess // 受监管的子进程组句柄（共享模式下引用 sharedConn.proc）
	stdinW    *os.File                   // 写入子进程标准输入的管道文件句柄（仅 1:1 独占模式直接关闭）
	stdoutR   *os.File                   // 读取子进程标准输出的管道文件句柄（仅 1:1 独占模式直接关闭）
	stderrBuf *tailBuffer                // 采集子进程标准错误输出的尾部环形缓冲（共享模式下引用 sharedConn.stderrBuf）
	conn      *acp.ClientSideConnection  // 基于 stdio 的 ACP 客户端双向连接（共享模式下引用 sharedConn.conn）

	events chan contracts.CanonicalEvent // 向上层输出规范化事件的通道
	emitMu sync.RWMutex                  // 协调 emit 发送与 events 通道关闭，杜绝并发关闭导致的 send on closed channel

	mu                      sync.Mutex                                  // 保护活跃回合、工具追踪、审批表、配置项快照、上下文水位、待注入系统提示与关闭状态标记
	boundary                *acpBoundaryStop                            // 边界停止写入屏障；失败时保留，禁止复用不确定的会话
	promptReturned          bool                                        // 主请求已返回，禁止向正在结算的轮补发取消
	boundaryPassedID        string                                      // 仅记录未请求停止且自然结束的目标轮，保留到下一轮开始。
	promptGroup             *acpPromptGroup                             // 仅已核验的同轮插入代理使用
	activeTurn              *activeTurnState                            // 当前正在执行的活跃回合状态；空闲时为 nil
	bufferedFlush           []contracts.CanonicalEvent                  // 热交接屏障解锁后待按严格 FIFO 顺序排空的主线事件缓冲
	flushingBuffered        bool                                        // 标记是否存在正在顺序排空 bufferedFlush 的协程，确保新事件严禁插队
	lastContextWindow             *contracts.ContextWindowSnapshot            // 最近一次由代理上报的真实上下文窗口占用快照
	pendingSystemPrompt           string                                      // 代理不支持原生 SystemPrompt（Tier C）时，留待首轮前导注入的系统指令
	needsPostCompactSkillReminder bool                                        // Tier C 会话上下文压缩后置位，下一轮 StartTurn 前置注入 compactSkillReminder 并复位（design/0095）
	configOptions           []*corev1.SessionConfigOption               // 会话握手及运行中最新水合的动态配置项列表
	availableModes          []acp.SessionMode                           // 握手阶段 ACP 返回的可用模式集合
	currentMode             string                                      // 当前 ACP 会话模式标识
	toolCalls               map[string]*trackedToolCall                 // 按复合键（subagentID + "\x00" + toolCallID）追踪中的工具元数据
	pendingApprovals        map[string]*pendingApproval                 // 等待用户裁决的阻塞权限/征询请求映射表
	pendingElicitations     map[acp.ElicitationId]*pendingApproval      // 按 ElicitationId 索引的挂起 URL Mode 征询表
	subagents               map[acp.SessionId]*acpSubagentBinding       // 按子会话 ID 索引的已宣告 L1 外部子代理绑定表
	earlySubagentUpdates    map[acp.SessionId][]acp.SessionNotification // 1:1 模式下早于 subagent_update/SessionReference 到达的子会话事件前置缓冲
	earlySubagentOrder      []acp.SessionId                             // 前置缓冲子会话插入顺序，用于超限 FIFO 淘汰
	subagentMessageRoutes   map[string]subagentMessageRoute             // 跨会话消息 messageId -> (sender, recipient) 路由表，供 SessionMessageChunk 补齐归属
	nativeSubagentsActive   bool                                        // 一旦收到真实 L1 subagent_update 即置 true，用于压制同会话 L2 虚拟条目防双卡片
	toolCallToL1Child       map[string]string                           // 父 toolCallId 到已关联 L1 子会话 ID 的映射表（用于 L1/L2 去重）
	metaSubagents           map[string]struct{}                         // 已宣告过的 L2 虚拟子代理 ID（"meta:<tcID>"）集合
	activeMetaSubagents     map[string]string                           // 当前仍处于运行态的 L2 虚拟子代理映射（virtualID -> parentTCID），回合结算时统一收敛
	agySubagents            *agySubagentTracker                         // Antigravity 工具派生子代理的实时生命周期追踪器（受 mu 保护）
	agySubagentBridge       *agySubagentTranscriptBridge                // Antigravity 子代理 transcript 实时采集桥（受自身 drainMu/mu 保护，严禁在 s.mu 内阻塞）
	agySubagentPollInterval time.Duration                               // 可选：测试覆盖子代理 transcript 轮询间隔；<=0 采用默认值 250ms
	compactions             map[string]*acpCompactionState              // 按 compactionId 追踪中的结构化上下文压缩状态与摘要缓冲
	availableCommands       []acp.AvailableCommand                      // 代理经 available_commands_update 上报的动态斜杠命令列表
	managedTerminals        map[string]struct{}                         // 本逻辑会话当前存活的 ACP terminal/* 受管终端 ID 集合
	terminalSessionOwners   map[string]string                           // 本逻辑会话内 terminalID -> 归属 ACP SessionId 映射（支持父会话与子代理间强隔离）
	closing                 bool                                        // 标记 Close 已被调用并进入收尾阶段
	closed                  bool                                        // 标记会话已完全关闭且不再接受发送事件
	exitErr                 error                                       // 子进程 Wait 返回的退出错误
	exited                  bool                                        // 标记子进程已退出

	closedCh        chan struct{} // Close 或父进程退出时立即关闭的停机广播通道
	explicitCloseCh chan struct{} // 仅由外部调用 Close() 主动抛弃会话时关闭，用于解除 emit 阻塞且不丢弃崩溃终态事件（受 mu 懒初始化）
	eventsClosed    chan struct{} // events 通道关闭前先关闭的解除阻塞信号通道
	procWaitDone    chan struct{} // 进程退出且 proc.Wait() 完成后关闭的通道（共享模式下引用 sharedConn.procWaitDone）
	watchDone       chan struct{} // 1:1 独占模式 watchProcess 协程完全退出后关闭的通道
	closeOnce       sync.Once     // 确保 Close 幂等执行一次的同步原语
	closedChOnce    sync.Once     // 确保 closedCh 仅关闭一次的同步原语
	eventsOnce      sync.Once     // 确保 eventsClosed 与 events 仅关闭一次的同步原语
}

// ==============================
// 私有会话生命周期与回合调度方法
// ==============================

func (s *acpSession) explicitCloseChanLocked() chan struct{} {
	if s.explicitCloseCh == nil {
		s.explicitCloseCh = make(chan struct{})
	}
	return s.explicitCloseCh
}

func (s *acpSession) allowsPromptImage() bool {
	return !s.promptImageKnown || s.supportsPromptImage
}

// Kind 实现 [contracts.HarnessSession]，返回该 ACP 会话归属的引擎枚举类型。
func (s *acpSession) Kind() corev1.HarnessKind {
	return s.kind
}

// Capabilities 实现 [contracts.HarnessSession]，返回当前 ACP 会话能力位图的深拷贝。
func (s *acpSession) Capabilities() *corev1.HarnessCapabilities {
	if s.caps == nil {
		return &corev1.HarnessCapabilities{}
	}
	return proto.Clone(s.caps).(*corev1.HarnessCapabilities)
}

// ExternalSessionID 实现 [contracts.HarnessSession]，线程安全地返回对端 ACP 外部会话标识。
func (s *acpSession) ExternalSessionID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.externalSessionID
}

// MarkCompactedReminder 实现 [contracts.PostCompactReminderSession]，在上下文压缩完成后为无原生
// SystemPrompt 能力的 Tier C 会话置位压缩重锚标记，下一轮 StartTurn 前置注入极简技能提醒并自动复位（design/0095）。
func (s *acpSession) MarkCompactedReminder() {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.sysPrompt == nil && len(s.sysPromptMeta) == 0 && strings.TrimSpace(s.compactSkillReminder) != "" {
		s.needsPostCompactSkillReminder = true
	}
}

// ExposesMCPTools 实现 [contracts.ContextInventorySession]，报告当前 ACP 会话是否真实挂载了 MCP 服务。
func (s *acpSession) ExposesMCPTools() bool {
	return s != nil && len(s.mcpServers) > 0
}

// ToolSchemaLoadMode 实现 [contracts.ContextInventorySession]，区分 Antigravity LAZY 与通用 ACP EAGER 模式（design/0095）。
func (s *acpSession) ToolSchemaLoadMode() corev1.ToolSchemaLoadMode {
	if !s.ExposesMCPTools() {
		return corev1.ToolSchemaLoadMode_TOOL_SCHEMA_LOAD_MODE_UNSPECIFIED
	}
	if s.kind == corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY {
		return corev1.ToolSchemaLoadMode_TOOL_SCHEMA_LOAD_MODE_LAZY
	}
	return corev1.ToolSchemaLoadMode_TOOL_SCHEMA_LOAD_MODE_EAGER
}

// ConfigOptions 实现 [contracts.ConfigOptionsSession]，返回当前会话动态配置项列表的深拷贝。
func (s *acpSession) ConfigOptions() []*corev1.SessionConfigOption {
	s.mu.Lock()
	defer s.mu.Unlock()
	return contracts.CloneSessionConfigOptions(s.configOptions)
}

// PoolMetadata 返回当前 ACP 会话的共享连接池归属与底层唯一外部进程元数据，
// 供上层调度器精确统计存活外部进程数并执行安全 LRU 降载。
func (s *acpSession) PoolMetadata() contracts.HarnessPoolMetadata {
	procKey := ""
	pid := 0
	if s.proc != nil && s.proc.Record.PID > 0 {
		pid = s.proc.Record.PID
		procKey = fmt.Sprintf("pid:%d", pid)
	}
	return contracts.HarnessPoolMetadata{
		Pooled:       s.pooled,
		BucketKey:    s.bucketKey,
		ProcessKey:   procKey,
		ExternalProc: true,
		OSPID:        pid,
	}
}

// RuntimeProcessInfo 实现 [contracts.RuntimeProcessInspector]，仅在 1:1 独占模式且子进程存活时返回其 PID 与 PGID（design/0101）。
// 共享连接池模式由 [acpMuxPool.SnapshotPools] 统一导出，避免两源 Join 重复归属。
func (s *acpSession) RuntimeProcessInfo() (int, int, bool) {
	if s == nil || s.pooled || s.proc == nil || s.proc.Record.PID <= 0 {
		return 0, 0, false
	}
	s.mu.Lock()
	dead := s.closed || s.closing || s.exited
	s.mu.Unlock()
	if dead {
		return 0, 0, false
	}
	return s.proc.Record.PID, s.proc.Record.PGID, true
}

func (s *acpSession) hasAnyAvailableModes() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.availableModes) > 0
}

func (s *acpSession) hasAvailableMode(mode string) bool {
	trimmed := strings.TrimSpace(mode)
	if trimmed == "" {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, m := range s.availableModes {
		if strings.EqualFold(string(m.Id), trimmed) {
			return true
		}
	}
	return false
}

func (s *acpSession) setConfigOptions(raw []acp.SessionConfigOption) []*corev1.SessionConfigOption {
	s.mu.Lock()
	converted := convertACPConfigOptions(raw, s.autoApprovePermissions)
	s.configOptions = converted
	cloned := contracts.CloneSessionConfigOptions(s.configOptions)
	s.mu.Unlock()
	return cloned
}

// applyCurrentModeUpdate 在收到 ACP CurrentModeUpdate 推送时静默同步本地模式快照与 configOptions，
// 不向外发射裸英文 system_notice 日志，仅当权限配置项当前值实质变更时返回更新后的配置列表。
func (s *acpSession) applyCurrentModeUpdate(rawModeID string) ([]*corev1.SessionConfigOption, bool) {
	trimmed := strings.TrimSpace(rawModeID)
	if trimmed == "" {
		return nil, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.currentMode = trimmed
	if s.autoApprovePermissions {
		return nil, false
	}
	changed := false
	for _, opt := range s.configOptions {
		if opt == nil || !contracts.IsPermissionModeOption(opt, opt.GetId()) {
			continue
		}
		if opt.GetCurrentValue() != trimmed && (len(opt.GetChoices()) == 0 || hasConfigChoiceValue(opt.GetChoices(), trimmed)) {
			opt.CurrentValue = trimmed
			changed = true
		}
	}
	if !changed {
		return nil, false
	}
	return contracts.CloneSessionConfigOptions(s.configOptions), true
}

// SetConfigOption 实现 [contracts.ConfigOptionsSession]，向对端 ACP 代理应用指定配置项变更并刷新本地快照。
func (s *acpSession) SetConfigOption(ctx context.Context, optionID, value string, boolVal, isBool bool) ([]*corev1.SessionConfigOption, error) {
	trimmedID := strings.TrimSpace(optionID)
	if trimmedID == "" {
		return nil, fmt.Errorf("%w: config option_id is required", contracts.ErrInvalidArgument)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	if s.sharedConn != nil && s.sharedConn.isDead() {
		return nil, fmt.Errorf("%w: ACP session is closed", contracts.ErrPreconditionFailed)
	}

	s.mu.Lock()
	if s.closing || s.closed || s.exited || s.conn == nil {
		s.mu.Unlock()
		return nil, fmt.Errorf("%w: ACP session is closed", contracts.ErrPreconditionFailed)
	}
	extID := s.externalSessionID
	var matched *corev1.SessionConfigOption
	for _, opt := range s.configOptions {
		if opt != nil && opt.GetId() == trimmedID {
			matched = opt
			break
		}
	}

	isModeOpt := contracts.IsPermissionModeOption(matched, trimmedID)
	isModelOpt := !isBool && contracts.IsModelOption(matched, trimmedID)
	isEffortOpt := !isBool && contracts.IsEffortOption(matched, trimmedID)
	if isModeOpt && !isBool {
		trimmedVal := strings.TrimSpace(value)
		if trimmedVal == "" {
			s.mu.Unlock()
			return nil, fmt.Errorf("%w: config option value is required for %q", contracts.ErrInvalidArgument, trimmedID)
		}
		targetYOLO := contracts.IsYOLOPermissionMode(trimmedVal)
		currentlyYOLO := s.autoApprovePermissions
		// 切入或切出 YOLO，或者代理未原生声明该权限项/选项时，交由 SessionActor 走安全边界重启同会话生效。
		if (s.restartOnModeSwitch && (targetYOLO || currentlyYOLO)) || matched == nil ||
			(len(matched.GetChoices()) > 0 && !hasConfigChoiceValue(matched.GetChoices(), trimmedVal)) {
			s.mu.Unlock()
			return nil, fmt.Errorf("%w: mode %q requires session restart", contracts.ErrModeSwitchRequiresRestart, trimmedVal)
		}
	}

	if len(s.configOptions) > 0 && matched == nil {
		s.mu.Unlock()
		if isModelOpt {
			return nil, fmt.Errorf("%w: model option %q not exposed for live switch", contracts.ErrModelSwitchRequiresRestart, trimmedID)
		}
		if isEffortOpt {
			return nil, fmt.Errorf("%w: effort option %q not exposed for live switch", contracts.ErrEffortSwitchRequiresRestart, trimmedID)
		}
		return nil, fmt.Errorf("%w: config option %q not found in session", contracts.ErrNotFound, trimmedID)
	}

	var req acp.SetSessionConfigOptionRequest
	if matched != nil && matched.GetKind() == "boolean" {
		targetBool := boolVal
		if !isBool {
			parsed, err := parseStrictBool(value)
			if err != nil {
				s.mu.Unlock()
				return nil, fmt.Errorf("%w: invalid boolean value %q for option %q", contracts.ErrInvalidArgument, value, trimmedID)
			}
			targetBool = parsed
		}
		req.Boolean = &acp.SetSessionConfigOptionBoolean{
			Type:      "boolean",
			SessionId: acp.SessionId(extID),
			ConfigId:  acp.SessionConfigId(trimmedID),
			Value:     targetBool,
		}
	} else if isBool && matched == nil {
		req.Boolean = &acp.SetSessionConfigOptionBoolean{
			Type:      "boolean",
			SessionId: acp.SessionId(extID),
			ConfigId:  acp.SessionConfigId(trimmedID),
			Value:     boolVal,
		}
	} else {
		trimmedVal := strings.TrimSpace(value)
		allowEmpty := matched != nil && contracts.HasExplicitEmptyChoice(matched.GetChoices())
		if trimmedVal == "" && !allowEmpty {
			s.mu.Unlock()
			return nil, fmt.Errorf("%w: config option value is required for %q", contracts.ErrInvalidArgument, trimmedID)
		}
		if matched != nil && len(matched.GetChoices()) > 0 && !hasConfigChoiceValue(matched.GetChoices(), trimmedVal) {
			s.mu.Unlock()
			return nil, fmt.Errorf("%w: value %q is not valid for config option %q", contracts.ErrInvalidArgument, trimmedVal, trimmedID)
		}
		req.ValueId = &acp.SetSessionConfigOptionValueId{
			SessionId: acp.SessionId(extID),
			ConfigId:  acp.SessionConfigId(trimmedID),
			Value:     acp.SessionConfigValueId(trimmedVal),
		}
	}
	s.mu.Unlock()

	resp, err := s.conn.SetSessionConfigOption(ctx, req)
	if err != nil {
		if ctx != nil && ctx.Err() != nil {
			return nil, fmt.Errorf("acp session/set_config_option(%s): %w", trimmedID, err)
		}
		if isInvalidConfigParamError(err) {
			return nil, fmt.Errorf("%w: acp session/set_config_option(%s): %v", contracts.ErrInvalidArgument, trimmedID, err)
		}
		if isModeOpt {
			return nil, fmt.Errorf("%w: acp session/set_config_option(%s): %v", contracts.ErrModeSwitchRequiresRestart, trimmedID, err)
		}
		if isModelOpt {
			return nil, fmt.Errorf("%w: acp session/set_config_option(%s): %v", contracts.ErrModelSwitchRequiresRestart, trimmedID, err)
		}
		if isEffortOpt {
			return nil, fmt.Errorf("%w: acp session/set_config_option(%s): %v", contracts.ErrEffortSwitchRequiresRestart, trimmedID, err)
		}
		return nil, fmt.Errorf("acp session/set_config_option(%s): %w", trimmedID, err)
	}

	if len(resp.ConfigOptions) > 0 {
		return s.setConfigOptions(resp.ConfigOptions), nil
	}

	// 部分兼容代理（或测试替身）可能返回空的 configOptions，此时原地更新对应选项快照。
	s.mu.Lock()
	for _, opt := range s.configOptions {
		if opt == nil || opt.GetId() != trimmedID {
			continue
		}
		if req.Boolean != nil {
			opt.CurrentBool = req.Boolean.Value
		} else if req.ValueId != nil {
			opt.CurrentValue = string(req.ValueId.Value)
		}
	}
	cloned := contracts.CloneSessionConfigOptions(s.configOptions)
	s.mu.Unlock()
	return cloned, nil
}

// isInvalidConfigParamError 识别外部驱动对非法模型/思考深度/配置值的明确参数拒单（如 JSON-RPC -32602 或 unknown/not found），
// 防止将明确的参数错误误判为“需要重启会话才能切换”。
func isInvalidConfigParamError(err error) bool {
	if err == nil {
		return false
	}
	return isInvalidConfigParamMessage(err.Error())
}

func isInvalidConfigParamMessage(msg string) bool {
	lower := strings.ToLower(strings.TrimSpace(msg))
	if lower == "" {
		return false
	}
	for _, needle := range []string{
		"-32602",
		"invalid params",
		"invalid parameter",
		"invalid argument",
		"invalid value",
		"invalid model",
		"invalid effort",
		"invalid thinking",
		"unknown model",
		"model not found",
		"not found",
		"unsupported value",
	} {
		if strings.Contains(lower, needle) {
			return true
		}
	}
	return false
}

// PGID 返回隔离的操作系统进程组 ID，供测试验证与运行时诊断使用。
func (s *acpSession) PGID() int {
	if s.proc == nil {
		return 0
	}
	return s.proc.Record.PGID
}

// Events 实现 [contracts.HarnessSession]，返回会话只读规范事件流通道。
func (s *acpSession) Events() <-chan contracts.CanonicalEvent {
	return s.events
}

// PreflightsDecisionReply 表明 ACP 驱动在提问等待态（ask_question）携带附件时，
// 会先等待上游预检或两段解封接纳再放行落库，防止零输出前置拒单（如 -32602）造成幽灵消息（BUG 0159）。
func (s *acpSession) PreflightsDecisionReply() bool {
	return true
}

// StartTurn 实现 [contracts.HarnessSession]，前置校验图像能力并向对端 ACP 代理发起新一轮 Prompt 执行。
func (s *acpSession) StartTurn(ctx context.Context, input contracts.TurnInput) (contracts.TurnHandle, error) {
	if ctx != nil && ctx.Err() != nil {
		return contracts.TurnHandle{}, ctx.Err()
	}

	turnID := strings.TrimSpace(input.TurnID)
	if turnID == "" {
		turnID = "turn_" + uuid.NewString()
	}

	if s.sharedConn != nil && s.sharedConn.isDead() {
		return contracts.TurnHandle{}, fmt.Errorf("%w: ACP session is closed", contracts.ErrPreconditionFailed)
	}

	// 严禁在写入 s.activeTurn 后再因构块失败早退，前置校验图像能力并构块，杜绝会话永久锁死（design/0046）。
	blocks, blockErr := buildACPPromptBlocksWithCapabilities(input, s.allowsPromptImage())
	if blockErr != nil {
		return contracts.TurnHandle{}, blockErr
	}
	var imageFallbackBlocks []acp.ContentBlock
	if hasACPImageBlocks(blocks) {
		if fb, fbErr := buildACPPromptBlocksWithCapabilities(input, false); fbErr == nil {
			imageFallbackBlocks = fb
		}
	}

	s.mu.Lock()
	if s.closing || s.closed || s.exited {
		s.mu.Unlock()
		return contracts.TurnHandle{}, fmt.Errorf("%w: ACP session is closed", contracts.ErrPreconditionFailed)
	}
	if s.boundary != nil {
		s.mu.Unlock()
		return contracts.TurnHandle{}, fmt.Errorf("%w: ACP boundary stop has not safely completed", contracts.ErrPreconditionFailed)
	}
	if active := s.activeTurn; active != nil {
		s.mu.Unlock()
		return contracts.TurnHandle{}, fmt.Errorf("%w: turn %s is already active", contracts.ErrPreconditionFailed, active.id)
	}
	extID := s.externalSessionID
	turnCtx, turnCancel := context.WithCancel(context.Background())
	turn := &activeTurnState{
		id:       turnID,
		cancel:   turnCancel,
		cancelCh: make(chan struct{}),
		done:     make(chan struct{}),
	}
	s.activeTurn = turn
	s.promptReturned = false
	s.boundaryPassedID = ""
	if s.caps != nil && s.caps.SupportsSteer {
		s.promptGroup = &acpPromptGroup{}
		if s.ReportsSteerConsumption() {
			s.promptGroup.agy = newAgyPromptChain(turnCtx)
		}
	}
	fallbackSysPrompt := s.pendingSystemPrompt
	s.pendingSystemPrompt = ""
	compactReminder := ""
	if fallbackSysPrompt == "" && s.needsPostCompactSkillReminder && s.sysPrompt == nil && len(s.sysPromptMeta) == 0 {
		compactReminder = s.compactSkillReminder
	}
	s.needsPostCompactSkillReminder = false
	s.mu.Unlock()

	pt, _ := s.ensurePlanTrackers()
	pt.BeginTurn(turnID)

	if fallbackSysPrompt != "" {
		preamble := acp.TextBlock("<system_instructions>\n" + fallbackSysPrompt + "\n</system_instructions>")
		blocks = append([]acp.ContentBlock{preamble}, blocks...)
		if len(imageFallbackBlocks) > 0 {
			imageFallbackBlocks = append([]acp.ContentBlock{preamble}, imageFallbackBlocks...)
		}
	} else if compactReminder != "" {
		preamble := acp.TextBlock(compactReminder)
		blocks = append([]acp.ContentBlock{preamble}, blocks...)
		if len(imageFallbackBlocks) > 0 {
			imageFallbackBlocks = append([]acp.ContentBlock{preamble}, imageFallbackBlocks...)
		}
	}

	awaitPreflight := input.WaitingForDecision && hasNonTextACPBlocks(blocks)
	if awaitPreflight {
		s.mu.Lock()
		turn.preflightCh = make(chan error, 1)
		s.mu.Unlock()
	}

	// 即将向远端 extID 发起新回合 Prompt 变更状态：立即失效并回收任何早于本轮的残留空闲预热快照，
	// 根治跨轮陈旧快照投毒（BUG 0197 P0-2）。
	s.invalidateStagedPreForkForTurnStart()

	go s.runTurn(turnCtx, turn, acp.SessionId(extID), blocks, imageFallbackBlocks)

	if awaitPreflight {
		timer := time.NewTimer(acpDecisionReplyPreflightTimeout)
		defer timer.Stop()
		if ctx == nil {
			ctx = context.Background()
		}
		select {
		case preErr := <-turn.preflightCh:
			if preErr != nil {
				<-turn.done
				return contracts.TurnHandle{}, wrapACPPreflightError(preErr)
			}
		case <-s.closedCh:
			turn.markPreflightAccepted()
			return contracts.TurnHandle{}, fmt.Errorf("%w: ACP session closed during preflight", contracts.ErrPreconditionFailed)
		case <-ctx.Done():
			turn.markPreflightAccepted()
		case <-timer.C:
			turn.markPreflightAccepted()
		}
	}

	return contracts.TurnHandle{
		TurnID:            turnID,
		ExternalSessionID: extID,
	}, nil
}

func (s *acpSession) runTurn(
	turnCtx context.Context,
	turn *activeTurnState,
	sessionID acp.SessionId,
	blocks []acp.ContentBlock,
	imageFallbackBlocks []acp.ContentBlock,
) {
	defer close(turn.done)
	defer turn.cancel()
	// SDK v0.20.0 的 Prompt 返回前已按响应水位等待前序通知处理完成。
	resp, err := s.conn.Prompt(turnCtx, acp.PromptRequest{
		SessionId: sessionID,
		Prompt:    blocks,
	})
	s.finishTurnAfterPrompt(turnCtx, turn, sessionID, blocks, imageFallbackBlocks, resp, err)
}

func (s *acpSession) continueHandedOffTurn(ho *agyTurnHandoff) {
	if ho == nil || ho.nextTurn == nil {
		return
	}
	defer close(ho.nextTurn.done)
	defer ho.nextTurn.cancel()
	res := <-ho.result
	s.finishTurnAfterPrompt(
		ho.nextCtx,
		ho.nextTurn,
		ho.sessionID,
		ho.blocks,
		ho.imageFallbackBlocks,
		res.resp,
		res.err,
	)
}

func (s *acpSession) finishTurnAfterPrompt(
	turnCtx context.Context,
	turn *activeTurnState,
	sessionID acp.SessionId,
	blocks []acp.ContentBlock,
	imageFallbackBlocks []acp.ContentBlock,
	resp acp.PromptResponse,
	err error,
) {
	// 反应式图像降级重试（design/0046）：当连接级 initialize 曾允许图片，但当前切换到的模型不支持视觉输入
	// 且对端在尚未产出任何输出前即以 -32602 拒单时，若存在本地文件路径则自动降级为 ResourceLinkBlock 透明重试一次；
	// 纯内存图无本地路径时转化为清晰的 ErrUnsupported。
	if err != nil && !turn.isInterrupted() && hasACPImageBlocks(blocks) && isACPImageUnsupportedError(err) {
		s.mu.Lock()
		sawOutput := turn.sawVisibleOutput
		s.mu.Unlock()
		if !sawOutput {
			if len(imageFallbackBlocks) > 0 {
				resp, err = s.conn.Prompt(turnCtx, acp.PromptRequest{
					SessionId: sessionID,
					Prompt:    imageFallbackBlocks,
				})
			} else {
				err = fmt.Errorf("%w: %v", contracts.ErrUnsupported, err)
			}
		}
	}

	var (
		preStageUsage *acp.Usage
		preStageSteps int
	)
	// BUG 0159：当上游（如 agy ACP）在 ask_question 等待态以 -32602 拒收含媒体块的 Prompt 时，
	// 自动拆分为「纯文本解封提问 -> 紧随送达原始媒体块」，在单回合内将文字与图片可靠送达上游模型。
	if err != nil && !turn.isInterrupted() && hasNonTextACPBlocks(blocks) && isACPPendingQuestionMediaError(err) {
		resp, err, preStageUsage, preStageSteps = s.deliverPendingQuestionWithMedia(turnCtx, turn, sessionID, blocks)
	}

	// 若处于预检窗口且上游在产出任何事件之前即明确拒收，直接清理活跃槽位并同步返回错误，
	// 不发射 TurnSettled，由 SessionActor 跳过落库并保留用户草稿与 waitingForDecision。
	if err != nil && !turn.isInterrupted() && turn.failPreflight(err) {
		s.mu.Lock()
		if s.activeTurn == turn {
			s.activeTurn = nil
			s.promptGroup = nil
		}
		s.mu.Unlock()
		return
	}
	turn.markPreflightAccepted()

	var (
		usage        *contracts.UsageTotals
		ctxWin       *contracts.ContextWindowSnapshot
		handoffSteps = preStageSteps
	)
	s.mu.Lock()
	if s.activeTurn != turn {
		s.mu.Unlock()
		return
	}
	if group := s.promptGroup; group != nil && group.agy != nil {
		var followSteps int
		resp, err, followSteps = s.followAgyPromptsLocked(turn, group, resp, err)
		handoffSteps += followSteps
		if s.activeTurn != turn {
			s.mu.Unlock()
			return
		}
		// 前景异步等待态热交接（WAITING_ASYNC 直接乐观发送）：
		// 旧 Prompt 正常以 end_turn 返回时，不停止后台子代理/定时任务，原子切入全新逻辑回合并由独立协程接管新 Prompt 生命周期。
		if ho := group.agy.turnHandoff; ho != nil {
			group.agy.turnHandoff = nil
			group.sealed = true
			ho.release(group.agy.gate)
			if preStageUsage != nil {
				resp.Usage = addACPUsage(preStageUsage, resp.Usage)
				preStageUsage = nil
			}
			buffered := ho.bufferedEvents
			ho.bufferedEvents = nil
			if err == nil && resp.StopReason == acp.StopReasonEndTurn && !turn.isInterrupted() && !s.closing && !s.closed && !s.exited {
				sawRealtimeCW := turn.sawContextWindowUpdate
				toolSteps := turn.toolCallCount
				lastCW := s.lastContextWindow.Clone()
				if resp.Usage != nil {
					usage = acpUsageToTotals(resp.Usage)
					ctxWin = deriveACPContextWindow(usage, lastCW, sawRealtimeCW, toolSteps+handoffSteps)
					if ctxWin != nil {
						s.lastContextWindow = ctxWin.Clone()
					}
				} else if lastCW != nil {
					ctxWin = lastCW
				}
				if s.agySubagents != nil {
					s.agySubagents.markActiveInheritedLocked()
				}
				s.activeTurn = ho.nextTurn
				s.promptGroup = ho.nextGroup
				s.promptReturned = false
				s.boundaryPassedID = ""
				shouldDrain := s.enqueueBufferedFlushLocked(ho.nextTurn.id, buffered, ho.nextGroup)
				s.mu.Unlock()

				pt, _ := s.ensurePlanTrackers()
				pt.BeginTurn(ho.nextTurn.id)
				if shouldDrain {
					go s.drainBufferedEvents()
				}
				go s.continueHandedOffTurn(ho)
				ho.sendAck(agyTurnHandoffAck{
					prevUsage:     usage,
					prevCtxWindow: ctxWin,
				})
				return
			}
			// 旧回合未能正常交接（如恰好被中断或连接异常）：按旧 turn.id 保序刷出交接窗口缓存帧，
			// 通知调用方失败、清理候选新回合后按常规路径结算旧回合。
			shouldDrain := s.enqueueBufferedFlushLocked(turn.id, buffered, nil)
			s.mu.Unlock()
			if shouldDrain {
				s.drainBufferedEvents()
			}
			ho.nextTurn.cancel()
			close(ho.nextTurn.done)
			ho.sendAck(agyTurnHandoffAck{err: fmt.Errorf("antigravity: async wait turn handoff not confirmed")})
			s.mu.Lock()
			if s.activeTurn != turn {
				s.mu.Unlock()
				return
			}
		}
	}
	if preStageUsage != nil {
		resp.Usage = addACPUsage(preStageUsage, resp.Usage)
		preStageUsage = nil
	}
	s.promptReturned = true
	boundary := s.boundary
	if boundary == nil && err == nil && resp.StopReason == acp.StopReasonEndTurn && !turn.isInterrupted() {
		s.boundaryPassedID = turn.id
	}
	if boundary != nil {
		s.mu.Unlock()
		<-boundary.written
		s.mu.Lock()
		if s.activeTurn != turn || boundary.err != nil {
			s.mu.Unlock()
			return
		}
	}
	if group := s.promptGroup; group != nil {
		group.sealed = true
		s.mu.Unlock()
		group.pending.Wait()
		s.mu.Lock()
	}
	sawRealtimeCW := turn.sawContextWindowUpdate
	toolSteps := turn.toolCallCount
	lastCW := s.lastContextWindow.Clone()
	s.mu.Unlock()

	if resp.Usage != nil {
		usage = acpUsageToTotals(resp.Usage)
		ctxWin = deriveACPContextWindow(usage, lastCW, sawRealtimeCW, toolSteps+handoffSteps)
		if ctxWin != nil {
			s.mu.Lock()
			s.lastContextWindow = ctxWin.Clone()
			s.mu.Unlock()
		}
		s.emit(contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventUsageUpdated,
			TurnID:          turn.id,
			Usage:           usage,
			ContextWindow:   ctxWin,
			TimestampUnixMs: time.Now().UnixMilli(),
		})
	} else if lastCW != nil {
		ctxWin = lastCW
	}

	s.mu.Lock()
	interrupted := turn.isInterrupted()
	exited := s.exited
	exitErr := s.exitErr
	s.mu.Unlock()

	status := corev1.TurnStatus_TURN_STATUS_COMPLETED
	errMsg := ""

	switch {
	case err != nil:
		if interrupted && boundary == nil {
			status = corev1.TurnStatus_TURN_STATUS_ABORTED
		} else {
			status = corev1.TurnStatus_TURN_STATUS_FAILED
			// 若对端断开连接，短暂等待 mp.Wait() 完成，确保 exec.Cmd 将子进程 stderr 完全刷入 stderrBuf 并记录退出错误。
			if s.conn != nil && s.procWaitDone != nil {
				select {
				case <-s.conn.Done():
					select {
					case <-s.procWaitDone:
					case <-time.After(500 * time.Millisecond):
					}
				default:
				}
			}
			s.mu.Lock()
			exited = s.exited
			exitErr = s.exitErr
			s.mu.Unlock()

			errMsg = err.Error()
			if exitErr != nil {
				errMsg = fmt.Sprintf("%s (exit: %v)", errMsg, exitErr)
			}
			if s.stderrBuf != nil {
				if tail := strings.TrimSpace(s.stderrBuf.String()); tail != "" {
					errMsg = fmt.Sprintf("%s; stderr: %s", errMsg, tail)
				} else if exited && exitErr == nil {
					errMsg = fmt.Sprintf("%s (process exited)", errMsg)
				}
			} else if exited && exitErr == nil {
				errMsg = fmt.Sprintf("%s (process exited)", errMsg)
			}
		}
	case boundary != nil && resp.StopReason != acp.StopReasonCancelled && resp.StopReason != acp.StopReasonEndTurn:
		status = corev1.TurnStatus_TURN_STATUS_FAILED
		errMsg = fmt.Sprintf("unexpected ACP boundary stop reason: %q", resp.StopReason)
	case boundary != nil || resp.StopReason == acp.StopReasonCancelled || interrupted:
		status = corev1.TurnStatus_TURN_STATUS_ABORTED
	}

	preserveWaiting := status == corev1.TurnStatus_TURN_STATUS_FAILED && isACPPendingQuestionRejection(err)
	s.settleTurnWithOptions(turn, status, errMsg, usage, ctxWin, preserveWaiting)
}

func (s *acpSession) settleTurn(turn *activeTurnState, status corev1.TurnStatus, errMsg string, usage *contracts.UsageTotals, ctxWin *contracts.ContextWindowSnapshot) {
	s.settleTurnWithOptions(turn, status, errMsg, usage, ctxWin, false)
}

func (s *acpSession) settleTurnWithOptions(
	turn *activeTurnState,
	status corev1.TurnStatus,
	errMsg string,
	usage *contracts.UsageTotals,
	ctxWin *contracts.ContextWindowSnapshot,
	preserveWaiting bool,
) {
	if turn == nil {
		return
	}
	turn.markPreflightAccepted()
	turn.settledOnce.Do(func() {
		// 先于回合结算与终态 SubagentUpdated 同步排空活跃 Antigravity 子代理 transcript：
		// 正常完成时保留经热交接继承且仍处于活跃态的后台子代理继续受监控，绝不无证据伪造终态（BUG 0195 Q-05）。
		s.drainAgySubagentsForTurnSettle(status)
		// 宿主收到结算即可立即启动下一轮，不能等 runTurn 的 defer 再释放。
		s.mu.Lock()
		var orphanedHandoff *agyTurnHandoff
		var orphanedGate chan struct{}
		if s.activeTurn == turn {
			if s.promptGroup != nil && s.promptGroup.agy != nil && s.promptGroup.agy.turnHandoff != nil {
				orphanedHandoff = s.promptGroup.agy.turnHandoff
				orphanedGate = s.promptGroup.agy.gate
				s.promptGroup.agy.turnHandoff = nil
				orphanedHandoff.bufferedEvents = nil
			}
			if stop := s.boundary; stop != nil {
				stop.timer.Stop()
				select {
				case <-s.conn.Done():
					status = corev1.TurnStatus_TURN_STATUS_FAILED
					if errMsg == "" {
						errMsg = "ACP connection lost during boundary stop"
					}
				default:
				}
				if s.exited || s.closing || !s.promptReturned {
					status = corev1.TurnStatus_TURN_STATUS_FAILED
					if errMsg == "" {
						errMsg = "ACP boundary stop lost its prompt response"
					}
				}
				if status == corev1.TurnStatus_TURN_STATUS_ABORTED {
					s.boundary = nil
				}
			}
			s.activeTurn = nil
			s.promptGroup = nil
		}
		nowMs := time.Now().UnixMilli()
		var agySubSettleEvents []contracts.CanonicalEvent
		if s.agySubagents != nil {
			agySubSettleEvents = s.agySubagents.onTurnSettledLocked(status, nowMs)
		}
		var metaSubSettleEvents []contracts.CanonicalEvent
		if len(s.activeMetaSubagents) > 0 {
			metaState := "idle"
			metaReason := "end_turn"
			switch status {
			case corev1.TurnStatus_TURN_STATUS_ABORTED:
				metaState = "cancelled"
				metaReason = "cancelled"
			case corev1.TurnStatus_TURN_STATUS_FAILED:
				metaState = "failed"
				metaReason = "error"
			}
			for virtID, parentTCID := range s.activeMetaSubagents {
				metaSubSettleEvents = append(metaSubSettleEvents, contracts.CanonicalEvent{
					Kind:               contracts.CanonicalEventSubagentUpdated,
					SubagentID:         virtID,
					ParentToolCallID:   parentTCID,
					RecognitionTier:    "meta_transcript",
					SubagentState:      metaState,
					SubagentIdleReason: metaReason,
					SubagentCanCancel:  false,
					TimestampUnixMs:    nowMs,
				})
			}
			clear(s.activeMetaSubagents)
		}
		s.mu.Unlock()
		if orphanedHandoff != nil {
			orphanedHandoff.release(orphanedGate)
			orphanedHandoff.nextTurn.cancel()
			close(orphanedHandoff.nextTurn.done)
			orphanedHandoff.sendAck(agyTurnHandoffAck{err: fmt.Errorf("antigravity: turn settled before async wait handoff")})
		}
		for _, subEv := range agySubSettleEvents {
			subEv.TurnID = turn.id
			s.emit(subEv)
		}
		for _, subEv := range metaSubSettleEvents {
			subEv.TurnID = turn.id
			s.emit(subEv)
		}
		s.emit(contracts.CanonicalEvent{
			Kind:                       contracts.CanonicalEventTurnSettled,
			TurnID:                     turn.id,
			TurnStatus:                 status,
			ErrorMessage:               errMsg,
			PreserveWaitingForDecision: preserveWaiting,
			Usage:                      usage,
			ContextWindow:              ctxWin,
			ExternalSessionID:          s.ExternalSessionID(),
			TimestampUnixMs:            time.Now().UnixMilli(),
		})
	})
}

// FollowUp 实现 [contracts.HarnessSession]，ACP 追问统一由宿主排队调度，本方法固定返回 [contracts.ErrUnsupported]。
func (s *acpSession) FollowUp(_ context.Context, _ string) error {
	return contracts.ErrUnsupported
}

// IsUnusable 报告当前 ACP 会话是否因连接退出、共享父进程失效或边界停止超时残留而不可继续复用（BUG 0098）。
func (s *acpSession) IsUnusable() bool {
	if s.sharedConn != nil && s.sharedConn.isDead() {
		return true
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed || s.exited || (s.boundary != nil && s.activeTurn == nil)
}

// Interrupt 实现 [contracts.HarnessSession]，取消挂起审批并向对端发送 ACP Cancel 通知及挂起超时兜底。
func (s *acpSession) Interrupt(ctx context.Context, turnID string, _ string) error {
	s.mu.Lock()
	turn := s.activeTurn
	extID := s.externalSessionID
	if turn == nil {
		s.mu.Unlock()
		return nil
	}
	if turnID != "" && turn.id != turnID {
		s.mu.Unlock()
		return nil
	}
	if turn.markInterrupted() {
		close(turn.cancelCh)
	}
	boundaryPending := s.boundary != nil
	s.mu.Unlock()

	// 按 ACP 协议约定，取消回合时立即向所有待裁决的权限请求返回 cancelled。
	s.cancelAllPendingApprovals()

	var cancelErr error
	if !boundaryPending {
		if ctx == nil {
			ctx = context.Background()
		}
		cancelErr = s.conn.Cancel(ctx, acp.CancelNotification{
			SessionId: acp.SessionId(extID),
		})
	}

	// BUG 0098: 即便 StopAtBoundary 已发出过 Cancel，用户显式 Interrupt 时也必须挂起宽限兜底取消，
	// 避免旧 Prompt 迟迟不回包导致前后端彻底死锁失步。
	go func() {
		timer := time.NewTimer(defaultACPInterruptWait)
		defer timer.Stop()
		select {
		case <-turn.done:
		case <-s.closedCh:
		case <-timer.C:
			turn.cancel()
		}
	}()

	return cancelErr
}

// ResolveApproval 实现 [contracts.HarnessSession]，将宿主裁决结果回传至等待中的 ACP 权限或 Elicitation 请求。
func (s *acpSession) ResolveApproval(_ context.Context, approvalID string, decision contracts.ApprovalDecision) error {
	s.mu.Lock()
	pending, ok := s.pendingApprovals[approvalID]
	if ok {
		delete(s.pendingApprovals, approvalID)
		if pending.elicitationID != "" && s.pendingElicitations[pending.elicitationID] == pending {
			delete(s.pendingElicitations, pending.elicitationID)
		}
	}
	s.mu.Unlock()
	if !ok {
		return fmt.Errorf("%w: approval %q not pending", contracts.ErrNotFound, approvalID)
	}
	select {
	case pending.ch <- decision:
	default:
	}
	return nil
}

// ListSlashCommands 返回底层 ACP 代理经 available_commands_update 上报的动态斜杠命令快照。
func (s *acpSession) ListSlashCommands(_ context.Context) ([]*corev1.SlashCommandInfo, error) {
	s.mu.Lock()
	cmds := append([]acp.AvailableCommand(nil), s.availableCommands...)
	s.mu.Unlock()
	return convertACPCommandsToProto(cmds), nil
}

// ExecuteSlashCommand 将命中 ACP 代理已公布斜杠命令列表的指令作为标准 Prompt 回合提交，
// 严格遵循 actor_slash.go 握手契约：空闲时启动新回合并返回 (false, turnID, nil)；活跃回合中返回 ErrPreconditionFailed。
// 匹配时忽略大小写，未命中报错严格保留用户原始大小写（BUG 0182）。
func (s *acpSession) ExecuteSlashCommand(ctx context.Context, rawInput string) (bool, string, error) {
	trimmed := strings.TrimSpace(rawInput)
	if trimmed == "" {
		return false, "", nil
	}
	fields := strings.Fields(trimmed)
	rawCmdName := strings.TrimLeft(fields[0], "/")
	if rawCmdName == "" {
		return false, "", nil
	}

	s.mu.Lock()
	matched := false
	for _, cmd := range s.availableCommands {
		if strings.EqualFold(strings.TrimLeft(strings.TrimSpace(cmd.Name), "/"), rawCmdName) {
			matched = true
			break
		}
	}
	busy := s.activeTurn != nil
	s.mu.Unlock()

	if !matched {
		return false, "", fmt.Errorf("%w: unknown slash command /%s", contracts.ErrNotFound, rawCmdName)
	}
	if busy {
		return false, "", fmt.Errorf("%w: active turn in progress", contracts.ErrPreconditionFailed)
	}
	handle, err := s.StartTurn(ctx, contracts.TurnInput{Prompt: trimmed})
	if err != nil {
		return false, "", err
	}
	return false, handle.TurnID, nil
}

// CancelSubagent 中止指定受限外部子代理的当前前台工作（不销毁该子代理）；
// 仅对经 L1 subagent_update 宣告且显式授权 capabilities.cancel 的子代理生效，
// 同时收敛该子代理名下全部挂起审批防止僵尸审批卡。
func (s *acpSession) CancelSubagent(ctx context.Context, subagentID string) error {
	trimmed := strings.TrimSpace(subagentID)
	if trimmed == "" {
		return fmt.Errorf("%w: subagent_id is required", contracts.ErrInvalidArgument)
	}
	if s.sharedConn != nil && s.sharedConn.isDead() {
		return fmt.Errorf("%w: ACP session is closed", contracts.ErrPreconditionFailed)
	}
	childID := acp.SessionId(trimmed)

	var canceled []*pendingApproval
	s.mu.Lock()
	if s.closing || s.closed || s.exited || s.conn == nil {
		s.mu.Unlock()
		return fmt.Errorf("%w: ACP session is closed", contracts.ErrPreconditionFailed)
	}
	binding, ok := s.subagents[childID]
	if !ok || binding == nil || !binding.CanCancel {
		s.mu.Unlock()
		return fmt.Errorf("%w: subagent %q does not support independent cancellation", contracts.ErrUnsupported, trimmed)
	}
	conn := s.conn
	for id, p := range s.pendingApprovals {
		if p != nil && p.subagentID == trimmed {
			canceled = append(canceled, p)
			delete(s.pendingApprovals, id)
			if p.elicitationID != "" && s.pendingElicitations[p.elicitationID] == p {
				delete(s.pendingElicitations, p.elicitationID)
			}
		}
	}
	s.mu.Unlock()

	nowMs := time.Now().UnixMilli()
	for _, p := range canceled {
		p.signalCancel()
	}
	if len(canceled) > 0 {
		// 异步发送审批取消事件，避免在 SessionActor 主事件循环内同步调用 CancelSubagent 时因 events 通道满而产生自阻塞死锁。
		go func(items []*pendingApproval) {
			for _, p := range items {
				if p.approvalID != "" {
					s.emit(contracts.CanonicalEvent{
						Kind:            contracts.CanonicalEventApprovalCanceled,
						ApprovalID:      p.approvalID,
						ToolCallID:      p.toolCallID,
						SubagentID:      trimmed,
						AutoAllowed:     false,
						ApprovalReason:  "subagent_cancelled",
						TimestampUnixMs: nowMs,
					})
				}
			}
		}(canceled)
	}

	if ctx == nil {
		ctx = context.Background()
	}
	return conn.Cancel(ctx, acp.CancelNotification{
		SessionId: childID,
	})
}

func (s *acpSession) lookupLocalSubagent(sid acp.SessionId) *acpSubagentBinding {
	if s == nil || sid == "" {
		return nil
	}
	s.mu.Lock()
	b := cloneSubagentBinding(s.subagents[sid])
	s.mu.Unlock()
	return b
}

// lookupSubagentOrBufferEarlyUpdate 在 1:1 独占模式下原子查找子代理路由；
// 若目标子会话尚未宣告，在同一互斥锁内暂存进有界前置缓冲，杜绝 TOCTOU 丢帧，且绝不污染父正文。
func (s *acpSession) lookupSubagentOrBufferEarlyUpdate(params acp.SessionNotification) *acpSubagentBinding {
	if s == nil || strings.TrimSpace(string(params.SessionId)) == "" {
		return nil
	}
	sid := params.SessionId
	s.mu.Lock()
	defer s.mu.Unlock()
	if existing := s.subagents[sid]; existing != nil {
		return cloneSubagentBinding(existing)
	}
	if s.closing || s.closed {
		return nil
	}
	if s.earlySubagentUpdates == nil {
		s.earlySubagentUpdates = make(map[acp.SessionId][]acp.SessionNotification)
	}
	if _, exists := s.earlySubagentUpdates[sid]; !exists {
		if len(s.earlySubagentOrder) >= maxEarlySubagentSessions {
			evict := s.earlySubagentOrder[0]
			s.earlySubagentOrder = s.earlySubagentOrder[1:]
			delete(s.earlySubagentUpdates, evict)
		}
		s.earlySubagentOrder = append(s.earlySubagentOrder, sid)
	}
	buf := s.earlySubagentUpdates[sid]
	if len(buf) < maxEarlyUpdatesPerSubagent {
		s.earlySubagentUpdates[sid] = append(buf, params)
	}
	return nil
}

func (s *acpSession) takeLocalEarlySubagentUpdatesLocked(sid acp.SessionId) []acp.SessionNotification {
	if len(s.earlySubagentUpdates) == 0 {
		return nil
	}
	queued := s.earlySubagentUpdates[sid]
	if len(queued) == 0 {
		return nil
	}
	delete(s.earlySubagentUpdates, sid)
	for i, id := range s.earlySubagentOrder {
		if id == sid {
			s.earlySubagentOrder = append(s.earlySubagentOrder[:i], s.earlySubagentOrder[i+1:]...)
			break
		}
	}
	return queued
}

// recordSubagentMessageRoute 记录 SessionMessage 的发送/接收方子代理标识，供后续 SessionMessageChunk 补齐归属。
func (s *acpSession) recordSubagentMessageRoute(messageID, sender, recipient string) {
	msgID := strings.TrimSpace(messageID)
	if s == nil || msgID == "" || (sender == "" && recipient == "") {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.subagentMessageRoutes == nil {
		s.subagentMessageRoutes = make(map[string]subagentMessageRoute)
	}
	if len(s.subagentMessageRoutes) >= maxTrackedSubagentMessageRoute {
		clear(s.subagentMessageRoutes)
	}
	s.subagentMessageRoutes[msgID] = subagentMessageRoute{
		SenderSubagentID:    sender,
		RecipientSubagentID: recipient,
	}
}

func (s *acpSession) lookupSubagentMessageRoute(messageID string) (subagentMessageRoute, bool) {
	msgID := strings.TrimSpace(messageID)
	if s == nil || msgID == "" {
		return subagentMessageRoute{}, false
	}
	s.mu.Lock()
	r, ok := s.subagentMessageRoutes[msgID]
	s.mu.Unlock()
	return r, ok
}

// ensureLinkedSubagentRegistered 当父工具调用携带 L1 SessionReference（linkedSubID）时，
// 立刻预注册或补齐该子代理的 ParentToolCallID 并取出全部前置缓冲帧，防止 subagent_update 晚到导致丢帧。
func (s *acpSession) ensureLinkedSubagentRegistered(
	parentSubID string,
	childID acp.SessionId,
	parentTCID string,
	title string,
) (snapshot *acpSubagentBinding, shouldAnnounce bool, earlyUpdates []acp.SessionNotification) {
	if s == nil || strings.TrimSpace(string(childID)) == "" {
		return nil, false, nil
	}
	cleanTitle := strings.TrimSpace(title)
	s.mu.Lock()
	if s.subagents == nil {
		s.subagents = make(map[acp.SessionId]*acpSubagentBinding)
	}
	s.nativeSubagentsActive = true
	existing := s.subagents[childID]
	if existing == nil {
		next := &acpSubagentBinding{
			ChildSessionID:   childID,
			Parent:           s,
			ParentSubagentID: parentSubID,
			ParentToolCallID: parentTCID,
			Title:            cleanTitle,
			State:            "running",
			UpdatedAt:        time.Now(),
		}
		s.subagents[childID] = next
		snapshot = cloneSubagentBinding(next)
		shouldAnnounce = true
	} else {
		updated := cloneSubagentBinding(existing)
		changed := false
		if parentTCID != "" && updated.ParentToolCallID == "" {
			updated.ParentToolCallID = parentTCID
			changed = true
		}
		if cleanTitle != "" && updated.Title == "" {
			updated.Title = cleanTitle
			changed = true
		}
		if parentSubID != "" && updated.ParentSubagentID == "" {
			updated.ParentSubagentID = parentSubID
			changed = true
		}
		if changed {
			updated.UpdatedAt = time.Now()
			s.subagents[childID] = updated
			shouldAnnounce = true
		}
		snapshot = cloneSubagentBinding(updated)
	}
	localEarly := s.takeLocalEarlySubagentUpdatesLocked(childID)
	shared := s.sharedConn
	parentExtID := acp.SessionId(s.externalSessionID)
	s.mu.Unlock()

	var muxEarly []acp.SessionNotification
	if shared != nil {
		muxEarly = shared.registerChildSession(parentExtID, childID, snapshot)
	}
	if len(localEarly) > 0 || len(muxEarly) > 0 {
		earlyUpdates = make([]acp.SessionNotification, 0, len(localEarly)+len(muxEarly))
		earlyUpdates = append(earlyUpdates, localEarly...)
		earlyUpdates = append(earlyUpdates, muxEarly...)
	}
	return snapshot, shouldAnnounce, earlyUpdates
}

// registerOrUpdateSubagent 在本地与共享连接池路由表中登记或 Patch 外部子代理绑定，
// 同时原子取出该子代理在宣告前缓存的全部前置事件帧，严格遵循 acpMuxConnection.mu → acpSession.mu 锁序。
func (s *acpSession) registerOrUpdateSubagent(parentSubID string, upd *acp.SessionSubagentUpdate) (*acpSubagentBinding, []acp.SessionNotification) {
	if s == nil || upd == nil || upd.SessionId == "" {
		return nil, nil
	}
	s.mu.Lock()
	if s.subagents == nil {
		s.subagents = make(map[acp.SessionId]*acpSubagentBinding)
	}
	s.nativeSubagentsActive = true
	next := applySubagentUpdatePatch(s.subagents[upd.SessionId], s, parentSubID, upd)
	s.subagents[upd.SessionId] = next
	snapshot := cloneSubagentBinding(next)
	localEarly := s.takeLocalEarlySubagentUpdatesLocked(upd.SessionId)
	shared := s.sharedConn
	parentExtID := acp.SessionId(s.externalSessionID)
	s.mu.Unlock()

	var muxEarly []acp.SessionNotification
	if shared != nil {
		muxEarly = shared.registerChildSession(parentExtID, upd.SessionId, snapshot)
	}
	var earlyUpdates []acp.SessionNotification
	if len(localEarly) > 0 || len(muxEarly) > 0 {
		earlyUpdates = make([]acp.SessionNotification, 0, len(localEarly)+len(muxEarly))
		earlyUpdates = append(earlyUpdates, localEarly...)
		earlyUpdates = append(earlyUpdates, muxEarly...)
	}
	return snapshot, earlyUpdates
}

// updateSubagentModel 更新指定 L1 子代理的权威模型元数据；仅当模型发生有效升级或变更时返回 true。
func (s *acpSession) updateSubagentModel(childID acp.SessionId, rawModel string) (*acpSubagentBinding, bool) {
	if s == nil || childID == "" {
		return nil, false
	}
	normalized := runtimesnapshot.NormalizeSubagentModel(rawModel)
	if normalized == "" {
		return nil, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	binding := s.subagents[childID]
	if binding == nil {
		return nil, false
	}
	nextModel := runtimesnapshot.SelectAuthoritativeSubagentModel(binding.Model, normalized)
	if nextModel == "" || nextModel == binding.Model {
		return nil, false
	}
	binding.Model = nextModel
	binding.UpdatedAt = time.Now()
	return cloneSubagentBinding(binding), true
}

func (s *acpSession) hasPendingElicitation(id acp.ElicitationId) bool {
	if s == nil || id == "" {
		return false
	}
	s.mu.Lock()
	_, ok := s.pendingElicitations[id]
	s.mu.Unlock()
	return ok
}

func (s *acpSession) completeElicitation(elicitationID acp.ElicitationId) bool {
	if s == nil || elicitationID == "" {
		return false
	}
	s.mu.Lock()
	p, ok := s.pendingElicitations[elicitationID]
	if ok && p != nil {
		delete(s.pendingElicitations, elicitationID)
		if p.approvalID != "" && s.pendingApprovals[p.approvalID] == p {
			delete(s.pendingApprovals, p.approvalID)
		}
	}
	s.mu.Unlock()
	if !ok || p == nil {
		return false
	}
	p.signalComplete()
	if p.approvalID != "" {
		s.emit(contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventApprovalCanceled,
			ApprovalID:      p.approvalID,
			ToolCallID:      p.toolCallID,
			SubagentID:      p.subagentID,
			AutoAllowed:     true,
			ApprovalReason:  "elicitation_completed_by_agent",
			TimestampUnixMs: time.Now().UnixMilli(),
		})
	}
	return true
}

// Close 实现 [contracts.HarnessSession]，幂等收尾对端会话、释放共享连接槽位或终止独占进程树并收敛事件流。
func (s *acpSession) Close(ctx context.Context) error {
	var closeErr error
	s.closeOnce.Do(func() {
		if ctx == nil {
			ctx = context.Background()
		}

		s.mu.Lock()
		s.closing = true
		explicitCloseCh := s.explicitCloseChanLocked()
		close(explicitCloseCh)
		s.earlySubagentUpdates = nil
		s.earlySubagentOrder = nil
		s.subagentMessageRoutes = nil
		extID := s.externalSessionID
		turn := s.activeTurn
		if turn != nil && turn.markInterrupted() {
			close(turn.cancelCh)
		}
		var closingHandoff *agyTurnHandoff
		var closingGate chan struct{}
		if s.promptGroup != nil && s.promptGroup.agy != nil && s.promptGroup.agy.turnHandoff != nil {
			closingHandoff = s.promptGroup.agy.turnHandoff
			closingGate = s.promptGroup.agy.gate
			s.promptGroup.agy.turnHandoff = nil
			closingHandoff.bufferedEvents = nil
		}
		residualTerminals, verdorSessionID := s.drainManagedTerminalsLocked()
		s.mu.Unlock()
		if closingHandoff != nil {
			closingHandoff.release(closingGate)
			closingHandoff.nextTurn.cancel()
			close(closingHandoff.nextTurn.done)
			closingHandoff.sendAck(agyTurnHandoffAck{err: fmt.Errorf("antigravity: session closed before async wait handoff")})
		}

		s.closeBGTracker()
		s.closeAgySubagentBridge()
		s.discardStagedPreForkOnClose()
		s.releaseManagedTerminals(residualTerminals, verdorSessionID)
		s.signalClosed()
		s.cancelAllPendingApprovals()

		if s.pooled {
			// 共享连接池模式：仅取消在途回合、发 session/close 并摘除路由，绝不杀死共享父进程。
			if turn != nil {
				if extID != "" && s.conn != nil {
					cancelCtx, cancel := context.WithTimeout(context.Background(), defaultACPCloseRPCWait)
					_ = s.conn.Cancel(cancelCtx, acp.CancelNotification{
						SessionId: acp.SessionId(extID),
					})
					cancel()
				}
				turn.cancel()
				select {
				case <-turn.done:
				case <-ctx.Done():
				case <-time.After(1 * time.Second):
				}
			}
			if s.sharedConn != nil {
				s.sharedConn.closeLogicalSession(acp.SessionId(extID), s, s.supportsClose)
			}
			s.closeEvents()
			return
		}

		// 1:1 独占模式：若代理声明支持 session/close，关闭前尽力发送一次短超时优雅关闭通知，随后终止整棵进程树。
		if s.supportsClose && extID != "" && s.conn != nil {
			rpcCtx, cancel := context.WithTimeout(context.Background(), defaultACPCloseRPCWait)
			_, _ = s.conn.CloseSession(rpcCtx, acp.CloseSessionRequest{
				SessionId: acp.SessionId(extID),
			})
			cancel()
		}

		if s.stdinW != nil {
			_ = s.stdinW.Close()
		}

		if s.proc != nil {
			if err := s.proc.Kill(); err != nil {
				closeErr = err
			}
		}

		if s.stdoutR != nil {
			_ = s.stdoutR.Close()
		}

		if s.watchDone != nil {
			select {
			case <-s.watchDone:
			case <-ctx.Done():
				if closeErr == nil {
					closeErr = ctx.Err()
				}
			case <-time.After(5 * time.Second):
			}
		} else {
			s.closeEvents()
		}
	})
	return closeErr
}

// DeleteRemoteSession 在底层连接存活且代理声明支持 `session/delete` 时尽力清理远端持久化会话；
// 明确区分代理不支持与连接暂时不可用，避免错误结清持久化任务。
func (s *acpSession) DeleteRemoteSession(ctx context.Context) error {
	if s == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if s.sharedConn != nil && s.sharedConn.isDead() {
		return fmt.Errorf("ACP purge connection unavailable")
	}

	s.mu.Lock()
	supportsDelete := s.supportsDelete
	extID := strings.TrimSpace(s.externalSessionID)
	conn := s.conn
	inactive := s.closing || s.closed || s.exited
	s.mu.Unlock()

	if !supportsDelete {
		return contracts.ErrUnsupported
	}
	if inactive || extID == "" || conn == nil {
		return fmt.Errorf("ACP purge session unavailable")
	}

	_, err := conn.DeleteSession(ctx, acp.DeleteSessionRequest{
		SessionId: acp.SessionId(extID),
	})
	if err != nil {
		lower := strings.ToLower(err.Error())
		if strings.Contains(lower, "-32601") || strings.Contains(lower, "method not found") {
			return contracts.ErrUnsupported
		}
	}
	return err
}

// markParentExited 在共享进程退出且 procWaitDone 尚未广播前同步记录退出状态，
// 保证并发执行中的 runTurn 在唤醒时读取到一致的 exited 与 exitErr。
func (s *acpSession) markParentExited(waitErr error) {
	s.mu.Lock()
	s.exited = true
	s.exitErr = waitErr
	s.mu.Unlock()
}

// handleSharedProcessExit 在共享 acpMuxConnection 底层进程意外退出或关闭时收敛单个逻辑会话：
// 运行中回合结算为 FAILED/ABORTED，空闲池化会话发出 CanonicalEventSessionDetached 而不刷错误通知。
func (s *acpSession) handleSharedProcessExit(waitErr error, stderrTail string, parentClosing bool) {
	s.mu.Lock()
	s.exited = true
	s.exitErr = waitErr
	sessClosing := s.closing
	turn := s.activeTurn
	turnInterrupted := turn.isInterrupted()
	residualTerminals, verdorSessionID := s.drainManagedTerminalsLocked()
	s.mu.Unlock()

	s.closeBGTracker()
	s.discardStagedPreForkOnClose()
	s.releaseManagedTerminals(residualTerminals, verdorSessionID)
	s.signalClosed()
	s.cancelAllPendingApprovals()

	if !sessClosing && !parentClosing {
		if turn != nil {
			if turnInterrupted {
				s.settleTurn(turn, corev1.TurnStatus_TURN_STATUS_ABORTED, "", nil, nil)
			} else {
				exitDesc := "process exited unexpectedly"
				if waitErr != nil {
					exitDesc = fmt.Sprintf("process exited with error: %v", waitErr)
				}
				if stderrTail != "" {
					exitDesc = fmt.Sprintf("%s; stderr: %s", exitDesc, stderrTail)
				}
				s.settleTurn(turn, corev1.TurnStatus_TURN_STATUS_FAILED, exitDesc, nil, nil)
			}
		} else {
			// 共享池中的空闲会话平稳降级回休眠态，绝不向对话流发送错误 SystemNotice。
			s.emit(contracts.CanonicalEvent{
				Kind:            contracts.CanonicalEventSessionDetached,
				TimestampUnixMs: time.Now().UnixMilli(),
			})
		}
	}

	if turn != nil {
		turn.cancel()
		select {
		case <-turn.done:
		case <-time.After(2 * time.Second):
		}
	}

	s.closeAgySubagentBridge()
	s.closeEvents()
}

func (s *acpSession) watchProcess() {
	defer close(s.watchDone)

	var waitErr error
	if s.proc != nil {
		waitErr = s.proc.Wait()
	}

	s.mu.Lock()
	s.exited = true
	s.exitErr = waitErr
	closing := s.closing
	turn := s.activeTurn
	turnInterrupted := turn.isInterrupted()
	residualTerminals, verdorSessionID := s.drainManagedTerminalsLocked()
	s.mu.Unlock()
	close(s.procWaitDone)

	s.closeBGTracker()
	s.discardStagedPreForkOnClose()
	s.releaseManagedTerminals(residualTerminals, verdorSessionID)
	s.signalClosed()
	s.cancelAllPendingApprovals()

	if !closing {
		tail := ""
		if s.stderrBuf != nil {
			tail = strings.TrimSpace(s.stderrBuf.String())
		}
		exitDesc := "process exited unexpectedly"
		if waitErr != nil {
			exitDesc = fmt.Sprintf("process exited with error: %v", waitErr)
		}
		if tail != "" {
			exitDesc = fmt.Sprintf("%s; stderr: %s", exitDesc, tail)
		}

		if turn != nil {
			if turnInterrupted {
				s.settleTurn(turn, corev1.TurnStatus_TURN_STATUS_ABORTED, "", nil, nil)
			} else {
				s.settleTurn(turn, corev1.TurnStatus_TURN_STATUS_FAILED, exitDesc, nil, nil)
			}
		} else if waitErr != nil {
			s.emit(contracts.CanonicalEvent{
				Kind:            contracts.CanonicalEventSystemNotice,
				NoticeLevel:     "error",
				NoticeCode:      "process_exited",
				NoticeMessage:   exitDesc,
				TimestampUnixMs: time.Now().UnixMilli(),
			})
		}
	}

	if turn != nil {
		turn.cancel()
		select {
		case <-turn.done:
		case <-time.After(2 * time.Second):
		}
	}

	s.closeAgySubagentBridge()
	s.closeEvents()
}

func (s *acpSession) signalClosed() {
	s.closedChOnce.Do(func() {
		if s.closedCh != nil {
			close(s.closedCh)
		}
	})
}

func (s *acpSession) closeEvents() {
	s.eventsOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		s.mu.Unlock()

		if s.eventsClosed != nil {
			close(s.eventsClosed)
		}
		s.emitMu.Lock()
		if s.events != nil {
			close(s.events)
		}
		s.emitMu.Unlock()
	})
}

func (s *acpSession) cancelAllPendingApprovals() {
	s.mu.Lock()
	pending := s.pendingApprovals
	s.pendingApprovals = make(map[string]*pendingApproval)
	s.pendingElicitations = make(map[acp.ElicitationId]*pendingApproval)
	s.mu.Unlock()

	for _, p := range pending {
		p.signalCancel()
	}
}

func (s *acpSession) emit(ev contracts.CanonicalEvent) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	var consumedIDs []string
	if s.activeTurn != nil && ev.Kind != contracts.CanonicalEventTurnSettled {
		s.activeTurn.sawVisibleOutput = true
		s.activeTurn.markPreflightAccepted()
	}
	if ev.ExternalSessionID == "" {
		ev.ExternalSessionID = s.externalSessionID
	}
	if ev.TimestampUnixMs == 0 {
		ev.TimestampUnixMs = time.Now().UnixMilli()
	}
	// Q-03 首帧归属屏障：热交接窗口期间（Prompt 2 已发出、Prompt 1 尚未完成 end_turn 切换），
	// 主线通知暂存于 turnHandoff.bufferedEvents，避免被错标成旧 turn.id 后被 Actor 丢弃。
	if ev.TurnID == "" && ev.SubagentID == "" && ev.Kind != contracts.CanonicalEventTurnSettled &&
		s.promptGroup != nil && s.promptGroup.agy != nil && s.promptGroup.agy.turnHandoff != nil {
		if !s.closing {
			s.promptGroup.agy.turnHandoff.bufferedEvents = append(s.promptGroup.agy.turnHandoff.bufferedEvents, ev)
		}
		s.mu.Unlock()
		return
	}
	if ev.TurnID == "" && s.activeTurn != nil {
		ev.TurnID = s.activeTurn.id
		if s.promptGroup != nil && ev.SubagentID == "" {
			switch ev.Kind {
			case contracts.CanonicalEventTextDelta, contracts.CanonicalEventThinkingDelta,
				contracts.CanonicalEventToolCallStarted, contracts.CanonicalEventApprovalRequested,
				contracts.CanonicalEventUsageUpdated:
				if s.promptGroup.agy != nil {
					if !s.promptGroup.ready {
						close(s.promptGroup.agy.ready)
					}
					// 当 Antigravity ACP 完成同轮交接且新段产出首个有效模型/工具事件时，
					// 立即在其之前发射 CanonicalEventSteerConsumed，使时间线按因果顺序落位且队列即时清空。
					if !s.activeTurn.isInterrupted() && len(s.promptGroup.agy.pendingConsume) > 0 {
						consumedIDs = append(consumedIDs, s.promptGroup.agy.pendingConsume...)
						s.promptGroup.agy.pendingConsume = nil
					}
				}
				s.promptGroup.ready = true
			}
		}
	}
	if s.closing {
		s.mu.Unlock()
		return
	}
	// 严格 FIFO 排空保护：若热交接屏障刚解锁、正在顺序排空 bufferedFlush，后续事件严禁插队。
	if s.flushingBuffered {
		for _, id := range consumedIDs {
			if id == "" {
				continue
			}
			s.bufferedFlush = append(s.bufferedFlush, contracts.CanonicalEvent{
				Kind:              contracts.CanonicalEventSteerConsumed,
				TurnID:            ev.TurnID,
				ItemID:            id,
				ExternalSessionID: ev.ExternalSessionID,
				TimestampUnixMs:   ev.TimestampUnixMs,
			})
		}
		s.bufferedFlush = append(s.bufferedFlush, ev)
		s.mu.Unlock()
		return
	}
	explicitCloseCh := s.explicitCloseChanLocked()
	s.mu.Unlock()

	s.emitMu.RLock()
	defer s.emitMu.RUnlock()
	if s.eventsClosed != nil {
		select {
		case <-s.eventsClosed:
			return
		default:
		}
	}
	if s.events == nil {
		return
	}
	for _, id := range consumedIDs {
		if id == "" {
			continue
		}
		consumeEv := contracts.CanonicalEvent{
			Kind:              contracts.CanonicalEventSteerConsumed,
			TurnID:            ev.TurnID,
			ItemID:            id,
			ExternalSessionID: ev.ExternalSessionID,
			TimestampUnixMs:   ev.TimestampUnixMs,
		}
		select {
		case s.events <- consumeEv:
		case <-s.eventsClosed:
			return
		case <-explicitCloseCh:
			return
		}
	}
	select {
	case s.events <- ev:
	case <-s.eventsClosed:
	case <-explicitCloseCh:
	}
}

// enqueueBufferedFlushLocked 在持有 s.mu 的前提下将热交接窗口期间缓存的主线事件标定目标 turnID 并推入 FIFO 排空队列。
// 返回 true 表示当前调用方获得了排空权，解锁后必须调用 drainBufferedEvents()。
func (s *acpSession) enqueueBufferedFlushLocked(turnID string, events []contracts.CanonicalEvent, markReadyGroup *acpPromptGroup) bool {
	if len(events) == 0 || s.closing || s.closed {
		return false
	}
	for i := range events {
		if events[i].TurnID == "" {
			events[i].TurnID = turnID
		}
		if markReadyGroup != nil && events[i].SubagentID == "" {
			switch events[i].Kind {
			case contracts.CanonicalEventTextDelta, contracts.CanonicalEventThinkingDelta,
				contracts.CanonicalEventToolCallStarted, contracts.CanonicalEventApprovalRequested,
				contracts.CanonicalEventUsageUpdated:
				if markReadyGroup.agy != nil && !markReadyGroup.ready {
					close(markReadyGroup.agy.ready)
				}
				markReadyGroup.ready = true
			}
		}
	}
	s.bufferedFlush = append(s.bufferedFlush, events...)
	if s.flushingBuffered {
		return false
	}
	s.flushingBuffered = true
	return true
}

// drainBufferedEvents 按严格 FIFO 顺序将 bufferedFlush 逐条写入 s.events，直至清空后解除排队屏障。
func (s *acpSession) drainBufferedEvents() {
	for {
		s.mu.Lock()
		if s.closing || s.closed || len(s.bufferedFlush) == 0 {
			s.bufferedFlush = nil
			s.flushingBuffered = false
			s.mu.Unlock()
			return
		}
		ev := s.bufferedFlush[0]
		s.bufferedFlush = s.bufferedFlush[1:]
		explicitCloseCh := s.explicitCloseChanLocked()
		s.mu.Unlock()

		s.emitMu.RLock()
		closed := false
		if s.eventsClosed != nil {
			select {
			case <-s.eventsClosed:
				closed = true
			default:
			}
		}
		if !closed && s.events != nil {
			select {
			case s.events <- ev:
			case <-s.eventsClosed:
				closed = true
			case <-explicitCloseCh:
				closed = true
			}
		}
		s.emitMu.RUnlock()
		if closed {
			s.mu.Lock()
			s.bufferedFlush = nil
			s.flushingBuffered = false
			s.mu.Unlock()
			return
		}
	}
}

func (s *acpSession) currentTurnCancelCh() <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.activeTurn != nil {
		return s.activeTurn.cancelCh
	}
	return nil
}

func (s *acpSession) currentTurnID() string {
	if s == nil {
		return ""
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.activeTurn != nil {
		return s.activeTurn.id
	}
	return ""
}

func (s *acpSession) ensurePlanTrackers() (*plan.Tracker, *plan.ClaudeTaskTracker) {
	s.mu.Lock()
	if s.planTracker == nil {
		s.planTracker = plan.NewTracker()
	}
	if s.claudeTasks == nil {
		s.claudeTasks = plan.NewClaudeTaskTracker()
	}
	pt, ct := s.planTracker, s.claudeTasks
	s.mu.Unlock()
	return pt, ct
}

// SyncPlansState 以当前活跃主线权威计划快照列表重置并重灌 ACP 内部计划与增量任务追踪状态（design/0075）。
func (s *acpSession) SyncPlansState(plans []*corev1.SessionPlanSnapshot) {
	if s == nil {
		return
	}
	pt, ct := s.ensurePlanTrackers()
	pt.SyncFromProto(plans)
	ct.Reset()
	for _, snap := range pt.Snapshots() {
		if snap.Kind == plan.KindChecklist && snap.PlanID == plan.DefaultPlanID && len(snap.Entries) > 0 {
			ct.Seed(snap.SubagentID, snap.Entries)
		}
	}
}

func (s *acpSession) emitPlanSnapshot(snap plan.Snapshot) {
	if s == nil {
		return
	}
	contractSnap := snap.ToContract()
	if contractSnap == nil {
		return
	}
	if contractSnap.TurnID == "" {
		contractSnap.TurnID = s.currentTurnID()
	}
	s.emit(contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventPlanUpdated,
		TurnID:          contractSnap.TurnID,
		SubagentID:      contractSnap.SubagentID,
		Plan:            contractSnap,
		TimestampUnixMs: contractSnap.UpdatedUnixMs,
	})
}

func (s *acpSession) applyACPPlanReplace(snap plan.Snapshot) {
	if s == nil {
		return
	}
	pt, _ := s.ensurePlanTrackers()
	if out, changed := pt.ApplyReplace(snap); changed {
		s.emitPlanSnapshot(out)
	}
}

func (s *acpSession) applyACPPlanRemove(subagentID, planID string, source plan.SourceTier, nowMs int64) {
	if s == nil {
		return
	}
	pt, _ := s.ensurePlanTrackers()
	if out, changed := pt.ApplyRemove(subagentID, planID, source, nowMs); changed {
		s.emitPlanSnapshot(out)
	}
}

// deriveACPContextWindow 结合实时 UsageUpdate 水位与轮末 resp.Usage 构造单步上下文窗口快照。
// 当本轮已收到实时 UsageUpdate 时，保留其权威 UsedTokens/MaxTokens，同时补齐输入/输出/思考/缓存命中四维明细；
// 若多步工具调用导致 resp.Usage 累计值高于实时水位，则按实时水位等比缩放分项以消除重复计数。
func deriveACPContextWindow(
	usage *contracts.UsageTotals,
	lastCW *contracts.ContextWindowSnapshot,
	sawRealtimeCW bool,
	toolSteps int,
) *contracts.ContextWindowSnapshot {
	if usage == nil {
		return lastCW.Clone()
	}
	if sawRealtimeCW && lastCW != nil {
		ctxWin := lastCW.Clone()
		if usage.ThoughtTokens > 0 {
			ctxWin.ThoughtTokens = usage.ThoughtTokens
		}
		rawSum := usage.InputTokens + usage.OutputTokens + usage.CacheReadTokens + usage.CacheWriteTokens
		if rawSum > 0 {
			switch {
			case toolSteps == 0 || (ctxWin.UsedTokens > 0 && rawSum <= ctxWin.UsedTokens):
				ctxWin.InputTokens = usage.InputTokens
				ctxWin.OutputTokens = usage.OutputTokens
				ctxWin.CacheReadTokens = usage.CacheReadTokens
				ctxWin.CacheWriteTokens = usage.CacheWriteTokens
				if toolSteps == 0 && ctxWin.UsedTokens == 0 && !ctxWin.Compacted {
					ctxWin.UsedTokens = clampContextTokens(rawSum, ctxWin.MaxTokens)
				}
			case ctxWin.UsedTokens > 0 && rawSum > ctxWin.UsedTokens:
				scale := float64(ctxWin.UsedTokens) / float64(rawSum)
				ctxWin.InputTokens = uint64(math.Round(float64(usage.InputTokens) * scale))
				ctxWin.OutputTokens = uint64(math.Round(float64(usage.OutputTokens) * scale))
				ctxWin.CacheReadTokens = uint64(math.Round(float64(usage.CacheReadTokens) * scale))
				ctxWin.CacheWriteTokens = uint64(math.Round(float64(usage.CacheWriteTokens) * scale))
			case !ctxWin.Compacted:
				steps := uint64(toolSteps + 1)
				ctxWin.InputTokens = usage.InputTokens / steps
				ctxWin.OutputTokens = usage.OutputTokens / steps
				ctxWin.CacheReadTokens = usage.CacheReadTokens / steps
				ctxWin.CacheWriteTokens = usage.CacheWriteTokens / steps
				estUsed := ctxWin.InputTokens + ctxWin.OutputTokens + ctxWin.CacheReadTokens + ctxWin.CacheWriteTokens
				ctxWin.UsedTokens = clampContextTokens(estUsed, ctxWin.MaxTokens)
			}
		}
		return ctxWin
	}
	if toolSteps == 0 {
		ctxWin := contracts.SingleStepContextWindow(*usage)
		if lastCW != nil && lastCW.MaxTokens > 0 {
			ctxWin.MaxTokens = lastCW.MaxTokens
		}
		return ctxWin
	}
	steps := uint64(toolSteps + 1)
	estCacheRead := usage.CacheReadTokens / steps
	estInput := usage.InputTokens / steps
	estOutput := usage.OutputTokens / steps
	estCacheWrite := usage.CacheWriteTokens / steps
	estUsed := estInput + estOutput + estCacheRead + estCacheWrite
	var maxTokens uint64
	if lastCW != nil && lastCW.MaxTokens > 0 {
		maxTokens = lastCW.MaxTokens
		estUsed = clampContextTokens(estUsed, maxTokens)
	}
	return &contracts.ContextWindowSnapshot{
		UsedTokens:       estUsed,
		MaxTokens:        maxTokens,
		InputTokens:      estInput,
		OutputTokens:     estOutput,
		ThoughtTokens:    usage.ThoughtTokens,
		CacheReadTokens:  estCacheRead,
		CacheWriteTokens: estCacheWrite,
	}
}

func clampContextTokens(used, maxTokens uint64) uint64 {
	if maxTokens > 0 && used > maxTokens {
		return maxTokens
	}
	return used
}

// initBGTracker 初始化本会话的后台异步任务归约状态机（Antigravity 会话同步挂载 AgyAdapter），
// 将晋升、只读日志增量与时间线事件回调接入规范事件流。
func (s *acpSession) initBGTracker(promoteAfter time.Duration, clock bgtrack.Clock) {
	if s == nil {
		return
	}
	sourceEngine := utility.FirstNonBlank(s.providerID, contracts.ProviderIDForHarnessKind(s.kind), "acp")
	tr := bgtrack.NewTracker(bgtrack.TrackerOptions{
		SessionID:       s.sessionID,
		WorkspaceRoot:   s.workspaceRoot,
		SourceEngine:    sourceEngine,
		PromoteAfter:    promoteAfter,
		Clock:           clock,
		AllowedLogRoots: s.allowedLogRoots,
		OnTaskUpdated: func(task *corev1.BackgroundTaskSummary) {
			if task == nil {
				return
			}
			cloned, ok := proto.Clone(task).(*corev1.BackgroundTaskSummary)
			if !ok || cloned == nil {
				return
			}
			s.emit(contracts.CanonicalEvent{
				Kind:           contracts.CanonicalEventBackgroundTaskUpdated,
				BackgroundTask: cloned,
			})
		},
		OnLogChunk: func(taskID string, chunk []byte) {
			trimmedID := strings.TrimSpace(taskID)
			if trimmedID == "" || len(chunk) == 0 {
				return
			}
			s.emit(contracts.CanonicalEvent{
				Kind:                   contracts.CanonicalEventBackgroundTaskLogChunk,
				BackgroundTaskID:       trimmedID,
				BackgroundTaskLogChunk: bytes.Clone(chunk),
			})
		},
		OnTimelineEvent: func(taskID string, ev *corev1.TaskTimelineEvent) {
			trimmedID := strings.TrimSpace(taskID)
			if trimmedID == "" || ev == nil {
				return
			}
			cloned, ok := proto.Clone(ev).(*corev1.TaskTimelineEvent)
			if !ok || cloned == nil {
				return
			}
			s.emit(contracts.CanonicalEvent{
				Kind:                contracts.CanonicalEventBackgroundTaskEvent,
				BackgroundTaskID:    trimmedID,
				BackgroundTaskEvent: cloned,
			})
		},
	})
	s.bgTracker = tr
	if s.kind == corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY || contracts.NormalizeProviderID(s.providerID) == "antigravity" {
		s.agyAdapter = bgtrack.NewAgyAdapter(tr)
	}
}

func (s *acpSession) isAntigravitySession() bool {
	if s == nil {
		return false
	}
	return s.kind == corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY ||
		contracts.NormalizeProviderID(s.providerID) == "antigravity"
}

func (s *acpSession) ensureAgySubagentBridgeLocked() *agySubagentTranscriptBridge {
	if s.agySubagentBridge == nil && !s.closing && !s.closed {
		bridge := newAgySubagentTranscriptBridge(
			effectiveAgyAllowedLogRoots(s.allowedLogRoots, s.workspaceRoot, s.effectiveCWD),
			s.ExternalSessionID,
			s.emit,
			s.agySubagentPollInterval,
		)
		bridge.SetStateChangeCallback(s.handleAgySubagentWatchStateChanged)
		s.agySubagentBridge = bridge
	}
	return s.agySubagentBridge
}

// handleAgySubagentWatchStateChanged 承接 transcript 采集桥的单实例状态切换回调（running ⇄ idle）。
// 严格遵守锁序 `bridge.drainMu ≺ s.mu`，绝不在回调内反调 bridge.Drain*。
func (s *acpSession) handleAgySubagentWatchStateChanged(subID, newState, idleReason string, nowMs int64) {
	if s == nil {
		return
	}
	s.mu.Lock()
	if s.closing || s.closed || s.agySubagents == nil {
		s.mu.Unlock()
		return
	}
	var events []contracts.CanonicalEvent
	switch newState {
	case "idle":
		events = s.agySubagents.markIdleLocked(subID, idleReason, nowMs)
	case "running":
		events = s.agySubagents.markRunningLocked(subID, nowMs)
	}
	s.mu.Unlock()
	for _, ev := range events {
		s.emit(ev)
	}
}

func (s *acpSession) observeAgySubagentToolStart(
	tcID, toolName, toolTitle, inputJSON, effectiveSubID, linkedSubID string,
	isMetaStart, nativeActive bool,
	nowMs int64,
) []contracts.CanonicalEvent {
	if !s.isAntigravitySession() || effectiveSubID != "" || linkedSubID != "" || isMetaStart || nativeActive {
		return nil
	}
	s.mu.Lock()
	if s.nativeSubagentsActive {
		s.mu.Unlock()
		return nil
	}
	if s.agySubagents == nil {
		s.agySubagents = &agySubagentTracker{}
	}
	events := s.agySubagents.onToolStartLocked(tcID, toolName, toolTitle, inputJSON, nowMs)
	registered := s.agySubagents.entriesForToolLocked(tcID)
	var bridge *agySubagentTranscriptBridge
	if len(registered) > 0 {
		bridge = s.ensureAgySubagentBridgeLocked()
	} else {
		bridge = s.agySubagentBridge
	}
	s.mu.Unlock()

	if bridge != nil && len(registered) > 0 {
		bridge.RegisterEntries(registered, nowMs)
	}
	if recipient := extractAgySendMessageRecipient(toolName, toolTitle, inputJSON); recipient != "" && bridge != nil {
		if entry, reactivated := bridge.ReactivateByConversationID(recipient); entry != nil && reactivated {
			s.mu.Lock()
			if s.agySubagents == nil {
				s.agySubagents = &agySubagentTracker{}
			}
			events = append(events, s.agySubagents.reactivateEntryLocked(*entry, nowMs)...)
			s.mu.Unlock()
		}
	}
	return events
}

func (s *acpSession) observeAgySubagentToolEnd(
	tcID, toolName, toolTitle, inputJSON, output string,
	isError bool,
	effectiveSubID string,
	nowMs int64,
) []contracts.CanonicalEvent {
	if !s.isAntigravitySession() || effectiveSubID != "" {
		return nil
	}
	s.mu.Lock()
	bridge := s.agySubagentBridge
	hasTracker := s.agySubagents != nil
	var toolEntries []agySubagentEntry
	if hasTracker {
		toolEntries = s.agySubagents.entriesForToolLocked(tcID)
	}
	s.mu.Unlock()

	if bridge != nil && len(toolEntries) > 0 && !isError && strings.TrimSpace(output) != "" {
		bridge.BindFromToolOutput(tcID, output)
	}

	s.mu.Lock()
	if s.agySubagents == nil {
		s.mu.Unlock()
		return nil
	}
	events := s.agySubagents.onToolEndLocked(tcID, toolName, toolTitle, inputJSON, output, isError, nowMs)
	bridge = s.agySubagentBridge
	s.mu.Unlock()

	if bridge != nil && len(events) > 0 {
		var terminalIDs []string
		for _, ev := range events {
			if ev.Kind == contracts.CanonicalEventSubagentUpdated && ev.SubagentID != "" &&
				(ev.SubagentState == "idle" || ev.SubagentState == "cancelled" || ev.SubagentState == "failed") {
				terminalIDs = appendUniqueString(terminalIDs, ev.SubagentID)
			}
		}
		if len(terminalIDs) > 0 {
			bridge.DrainAndDeactivate(terminalIDs)
		}
	}
	return events
}

func (s *acpSession) observeAgySubagentNotificationText(text string) {
	if !s.isAntigravitySession() || strings.TrimSpace(text) == "" {
		return
	}
	s.mu.Lock()
	bridge := s.agySubagentBridge
	s.mu.Unlock()
	if bridge != nil {
		bridge.ObserveParentNotificationText(text)
	}
}

func (s *acpSession) drainAgySubagentsForTurnSettle(status corev1.TurnStatus) {
	if !s.isAntigravitySession() {
		return
	}
	s.mu.Lock()
	bridge := s.agySubagentBridge
	var deactivateIDs []string
	if s.agySubagents != nil {
		deactivateIDs = s.agySubagents.settleDeactivateIDsLocked(status)
	}
	s.mu.Unlock()
	if bridge == nil {
		return
	}
	// 正常完成时先全量排空一次，使已完成的继承子代理通过真实 transcript 证据自然转 idle；
	// 随后仅对非继承或已静默条目停用轮询，让仍在运行的继承子代理持续受监控（BUG 0195 Q-05）。
	if status == corev1.TurnStatus_TURN_STATUS_COMPLETED {
		bridge.DrainAll()
		s.mu.Lock()
		if s.agySubagents != nil {
			deactivateIDs = s.agySubagents.settleDeactivateIDsLocked(status)
		}
		s.mu.Unlock()
	}
	if len(deactivateIDs) > 0 {
		bridge.DrainAndDeactivate(deactivateIDs)
	}
}

func (s *acpSession) closeAgySubagentBridge() {
	if s == nil {
		return
	}
	s.mu.Lock()
	bridge := s.agySubagentBridge
	s.mu.Unlock()
	if bridge != nil {
		bridge.Close()
	}
}

func (s *acpSession) dismissAgySubagentForParentToolCall(tcID string, nowMs int64) []contracts.CanonicalEvent {
	if !s.isAntigravitySession() {
		return nil
	}
	s.mu.Lock()
	if s.agySubagents == nil {
		s.mu.Unlock()
		return nil
	}
	events := s.agySubagents.dismissForParentToolCallLocked(tcID, nowMs)
	bridge := s.agySubagentBridge
	s.mu.Unlock()
	if bridge != nil && len(events) > 0 {
		dismissed := make([]string, 0, len(events))
		for _, ev := range events {
			if ev.SubagentID != "" {
				dismissed = append(dismissed, ev.SubagentID)
			}
		}
		bridge.Dismiss(dismissed)
	}
	return events
}

func (s *acpSession) closeBGTracker() {
	if s == nil {
		return
	}
	if s.agyAdapter != nil {
		s.agyAdapter.Close()
	}
	if s.bgTracker != nil {
		s.bgTracker.Close()
	}
}

func (s *acpSession) effectiveManagedSessionIDLocked() string {
	return utility.FirstNonBlank(s.sessionID, s.externalSessionID)
}

func (s *acpSession) effectiveManagedSessionID() string {
	if s == nil {
		return ""
	}
	if trimmed := strings.TrimSpace(s.sessionID); trimmed != "" {
		return trimmed
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return strings.TrimSpace(s.externalSessionID)
}

func (s *acpSession) hasManagedTerminal(terminalID string) bool {
	tid := strings.TrimSpace(terminalID)
	if s == nil || tid == "" {
		return false
	}
	s.mu.Lock()
	_, ok := s.managedTerminals[tid]
	s.mu.Unlock()
	return ok
}

// drainManagedTerminalsLocked 在持有 s.mu 的前提下复制并清空本会话残留受管终端列表，
// 随后由调用方在完全释放 s.mu 后逐一注销并清理，避免持锁 I/O 或违背锁序。
func (s *acpSession) drainManagedTerminalsLocked() ([]string, string) {
	if len(s.managedTerminals) == 0 {
		clear(s.terminalSessionOwners)
		return nil, s.effectiveManagedSessionIDLocked()
	}
	ids := make([]string, 0, len(s.managedTerminals))
	for id := range s.managedTerminals {
		ids = append(ids, id)
	}
	clear(s.managedTerminals)
	clear(s.terminalSessionOwners)
	return ids, s.effectiveManagedSessionIDLocked()
}

// releaseManagedTerminals 严格在释放 s.mu 与 conn.mu 后清理残留受管终端，防孤儿进程与锁序死锁。
func (s *acpSession) releaseManagedTerminals(termIDs []string, verdorSessionID string) {
	if s == nil || len(termIDs) == 0 {
		return
	}
	if s.sharedConn != nil {
		s.sharedConn.unregisterTerminals(termIDs)
	}
	if s.managedTerminal == nil {
		return
	}
	for _, termID := range termIDs {
		_ = s.managedTerminal.ReleaseManagedCommand(context.Background(), verdorSessionID, termID)
	}
}
