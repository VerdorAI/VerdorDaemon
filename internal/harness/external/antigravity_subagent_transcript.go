package external

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/bgtrack"
	"github.com/VerdorAI/VerdorDaemon/internal/runtimesnapshot"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 私有 Antigravity 子代理 Transcript 实时采集桥
// ==============================

const (
	defaultAgySubagentPollInterval  = 250 * time.Millisecond
	defaultAgyParentNotifiedQuiesce = 400 * time.Millisecond
	defaultAgyLocalTailQuiesce      = 1200 * time.Millisecond
	maxAgyTranscriptReadChunkBytes  = bgtrack.DefaultSafeTailMaxBytes
	maxAgyTranscriptDrainChunks     = 64
	maxAgyTranscriptLineBytes       = 8 << 20 // 单行上限 8 MiB，防止畸形超长行耗尽内存
	maxAgyTranscriptToolOutputBytes = 64 << 10
	maxAgyKnownSubagentEntries      = 64
	agyParentMatchTimeToleranceMs   = 30_000
	agySubagentTranscriptRelFull    = "transcript_full.jsonl"
	agySubagentTranscriptRelCompact = "transcript.jsonl"
)

type agySubagentWatchState uint8

const (
	agyWatchRunning  agySubagentWatchState = iota // 活跃运行态：持续增量读取并判定静默收敛
	agyWatchIdleWarm                              // 热观察空闲态：已收敛为 idle，保留 O(1) Lstat 监控以自愈复燃
	agyWatchInactive                              // 停用态：父回合已结算或显式终结，仅保留偏移量待后续 send_message 续接
)

var (
	agyLogURIPattern             = regexp.MustCompile(`(?i)(?:logAbsoluteUri|log_absolute_uri)\s*[:=]\s*["']?([^"'\s\r\n},]+)["']?`)
	agyFileURIInlinePattern      = regexp.MustCompile(`file://[^\s"'` + "`" + `<>)\]}]+transcript(?:_full)?\.jsonl`)
	agySystemMessagePattern      = regexp.MustCompile(`(?s)<SYSTEM_MESSAGE>\s*(\[Message\]\s+.*?)\s*</SYSTEM_MESSAGE>`)
	agyMessageHeaderPattern      = regexp.MustCompile(`(?s)^\[Message\]\s+[^\r\n]*?\bsender=([^\s\r\n]+)[^\r\n]*?\bcontent=(.*)$`)
	agyCompactTruncatedSuffixRE  = regexp.MustCompile(`(?:\r?\n)?<truncated \d+ bytes>$`)
	agyChildTaskIDPattern        = regexp.MustCompile(`(?i)\b(?:task[\s_-]*id|background[\s_-]*task(?:\s+id)?|schedule[\s_-]*id|timer[\s_-]*id)\s*[:=]\s*["']?([A-Za-z0-9_./:@-]+)["']?`)
	agyManageTaskHeaderLineRE    = regexp.MustCompile(`(?im)^\s*(?:task|id)\s*[:=]\s*["']?([A-Za-z0-9_./:@-]+)["']?`)
	agyManageTaskActionReceiptRE = regexp.MustCompile(`(?i)\btask\s+["']?([A-Za-z0-9_./:@-]+)["']?\s+(?:has\s+been\s+|was\s+)?(?:killed|cancelled|canceled|stopped|terminated|completed|finished|exited)`)
	agyManageTaskStatusLineRE    = regexp.MustCompile(`(?im)^\s*(?:status|state)\s*[:=]\s*["']?([a-zA-Z_-]+)["']?`)
	agyTranscriptLineTooLong     = errors.New("agy transcript line exceeds max buffer")
)

type agyPendingInternalTask struct {
	kind               string // "schedule" | "command" | "subagent"
	anonymous          bool   // 未提取到精确 ID 时分配的带类型合成键，支持精准类型核销与 FIFO 匿名退化
	seq                uint64 // 单调登记序号，保证匿名核销按先进先出顺序确定
	recurring          bool   // 周期 Cron schedule（非 Daemon）标记
	remainingFires     int    // 周期 schedule 剩余触发次数（<=0 表示无上限，需 kill 或系统全停通知收敛）
	workerName         string // swarm 子代理 worker 名称（辅助 swarm(kill, name=...) 按名核销）
	cancelOnAnyMessage bool
	cancelOnSender     string
}

type agyPendingTranscriptTool struct {
	toolCallID          string
	toolName            string
	startedAtMs         int64
	skipResult          bool
	isInternalAsync     bool
	internalAsyncKind   string // "schedule" | "subagent"
	asyncCount          int    // 批量派发（如 swarm n>1 / tasks）在无精确 ID 时的回退条目数
	recurring           bool
	maxIterations       int
	workerNames         []string
	timerCondition      string
	isCommandTool       bool
	isManageTaskStatus  bool
	isManageTaskList    bool
	targetTaskID        string
	killTargetIDs       []string
	killWorkerName      string
	killKind            string // "task" | "subagent" | ""
	isInternalKillAll   bool
	isInternalKillCount int
}

type agyParentPendingSubagentCall struct {
	kind       agySubagentToolKind
	role       string
	prompt     string
	workerName string
	stepTsMs   int64
}

type agyWatchedSubagent struct {
	subagentID           string
	parentToolCallID     string
	kind                 agySubagentToolKind
	title                string
	prompt               string
	workerName           string
	conversationID       string
	transcriptPath       string
	isCompactFormat      bool
	startedAtMs          int64
	watchState           agySubagentWatchState
	offset               int64
	lineBuf              []byte
	skipOversized        bool
	lastStepIndex        int
	observedModel        string
	pendingTools         []agyPendingTranscriptTool
	lastStepKind         string
	pendingInternalTasks map[string]agyPendingInternalTask
	nextAnonTaskSeq      uint64
	minParentNotifyStep  int
	lastStepObservedAt   time.Time
	lastReactivatedAt    time.Time
	parentNotifiedAt     time.Time
}

func (s *agyWatchedSubagent) isWatched() bool {
	return s != nil && (s.watchState == agyWatchRunning || s.watchState == agyWatchIdleWarm)
}

func (s *agyWatchedSubagent) hasPendingInternalAsync() bool {
	return s != nil && len(s.pendingInternalTasks) > 0
}

type agySubagentRef struct {
	conversationID string
	logURI         string
}

type agyTranscriptLine struct {
	StepIndex int                 `json:"step_index"`
	Source    string              `json:"source"`
	Type      string              `json:"type"`
	Status    string              `json:"status"`
	CreatedAt string              `json:"created_at"`
	Model     string              `json:"model"`
	ExitCode  *int                `json:"exit_code"`
	Thinking  string              `json:"thinking"`
	Content   string              `json:"content"`
	ToolCalls []agyTranscriptCall `json:"tool_calls"`
}

type agyTranscriptCall struct {
	Name string                     `json:"name"`
	Args map[string]json.RawMessage `json:"args"`
}

// agySubagentTranscriptBridge 安全轮询 Antigravity 子代理的 `transcript_full.jsonl` / `transcript.jsonl`，
// 将子代理内部思考、工具调用、工具输出与跨会话消息实时映射为标准 [contracts.CanonicalEvent]，
// 并实现「活跃运行 ⇄ 热观察空闲（IDLE_WARM_WATCH）→ 停用」三态单实例收敛状态机，
// 解决单个子代理在父回合尚未结算前已完成汇报却长期显示运行中的问题（BUG 0195）。
//
// 锁序不变量：严格遵守 `drainMu ≺ mu` 且 `drainMu ≺ session.mu`，`mu` 与 `session.mu` 永不嵌套；
// `mu` 持有期间严禁执行任何磁盘 I/O、调用 `emitFn` 或调用 `onStateChange`；
// 全部磁盘读取与 `StatSize` 探测均通过 [bgtrack.SafeFileTailer] 在 Go 1.26 `os.OpenRoot` 白名单边界内执行，零符号链接穿透。
type agySubagentTranscriptBridge struct {
	tailer                *bgtrack.SafeFileTailer
	parentConvIDFn        func() string
	emitFn                func(contracts.CanonicalEvent)
	pollInterval          time.Duration
	parentNotifiedQuiesce time.Duration
	localTailQuiesce      time.Duration
	nowFn                 func() time.Time

	drainMu sync.Mutex // 串行化后台轮询与终态同步排空，确保事件严格保序且零重复读
	mu      sync.Mutex // 保护下方元数据状态表；绝不在持锁期做 I/O、发事件或调用 onStateChange

	onStateChange func(subagentID, newState, idleReason string, nowMs int64)

	closed     bool
	pollStopCh chan struct{}
	pollDoneCh chan struct{}

	entries      map[string]*agyWatchedSubagent
	order        []string
	byParentTool map[string][]string
	convToSubID  map[string]string

	parentPath          string
	parentIsCompact     bool
	parentOffset        int64
	parentLineBuf       []byte
	parentSkipOversized bool
	parentLastStep      int
	parentPendingCalls  []agyParentPendingSubagentCall
}

func newAgySubagentTranscriptBridge(
	allowedLogRoots []string,
	parentConvIDFn func() string,
	emitFn func(contracts.CanonicalEvent),
	pollInterval time.Duration,
) *agySubagentTranscriptBridge {
	if pollInterval <= 0 {
		pollInterval = defaultAgySubagentPollInterval
	}
	return &agySubagentTranscriptBridge{
		tailer:                bgtrack.NewSafeFileTailer(allowedLogRoots),
		parentConvIDFn:        parentConvIDFn,
		emitFn:                emitFn,
		pollInterval:          pollInterval,
		parentNotifiedQuiesce: defaultAgyParentNotifiedQuiesce,
		localTailQuiesce:      defaultAgyLocalTailQuiesce,
		nowFn:                 time.Now,
		entries:               make(map[string]*agyWatchedSubagent),
		byParentTool:          make(map[string][]string),
		convToSubID:           make(map[string]string),
		parentLastStep:        -1,
	}
}

// SetStateChangeCallback 注册子代理单实例运行态切换回调（`running -> idle` 静默收敛与 `idle -> running` 热观察复燃）。
// 回调严格在持有 `drainMu` 且已释放 `mu` 时同步调用，回调方严禁反调桥接器的 `Drain*` 方法。
func (b *agySubagentTranscriptBridge) SetStateChangeCallback(fn func(subagentID, newState, idleReason string, nowMs int64)) {
	if b == nil {
		return
	}
	b.mu.Lock()
	b.onStateChange = fn
	b.mu.Unlock()
}

// SetQuiesceThresholds 调整父通知快通道与本地尾步静默收敛防抖阈值（主要供确定性单元测试使用）。
func (b *agySubagentTranscriptBridge) SetQuiesceThresholds(parentNotified, localTail time.Duration) {
	if b == nil {
		return
	}
	b.mu.Lock()
	if parentNotified > 0 {
		b.parentNotifiedQuiesce = parentNotified
	}
	if localTail > 0 {
		b.localTailQuiesce = localTail
	}
	b.mu.Unlock()
}

func (b *agySubagentTranscriptBridge) now() time.Time {
	if b != nil && b.nowFn != nil {
		return b.nowFn()
	}
	return time.Now()
}

// RegisterEntries 登记或更新待追踪的 Antigravity 子代理条目，并按需懒启动后台轮询协程。
func (b *agySubagentTranscriptBridge) RegisterEntries(entries []agySubagentEntry, nowMs int64) {
	if b == nil || len(entries) == 0 {
		return
	}
	if nowMs <= 0 {
		nowMs = time.Now().UnixMilli()
	}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	now := b.now()
	for _, spec := range entries {
		subID := strings.TrimSpace(spec.SubagentID)
		if subID == "" {
			continue
		}
		cur := b.entries[subID]
		if cur == nil {
			b.evictOldestInactiveLocked()
			cur = &agyWatchedSubagent{
				subagentID:          subID,
				parentToolCallID:    strings.TrimSpace(spec.ParentToolCallID),
				kind:                spec.Kind,
				title:               strings.TrimSpace(spec.Title),
				prompt:              strings.TrimSpace(spec.Description),
				workerName:          strings.TrimSpace(spec.WorkerName),
				conversationID:      strings.TrimSpace(spec.ConversationID),
				startedAtMs:         nowMs,
				watchState:          agyWatchRunning,
				lastStepIndex:       -1,
				minParentNotifyStep: b.parentLastStep,
				lastReactivatedAt:   now,
			}
			b.entries[subID] = cur
			b.order = append(b.order, subID)
			if cur.parentToolCallID != "" {
				b.byParentTool[cur.parentToolCallID] = append(b.byParentTool[cur.parentToolCallID], subID)
			}
			if cur.conversationID != "" {
				b.convToSubID[cur.conversationID] = subID
			}
		} else {
			if cur.watchState != agyWatchRunning {
				wasInactive := cur.watchState == agyWatchInactive
				cur.watchState = agyWatchRunning
				cur.lastReactivatedAt = now
				cur.parentNotifiedAt = time.Time{}
				cur.minParentNotifyStep = b.parentLastStep
				if wasInactive {
					cur.pendingTools = nil
					cur.pendingInternalTasks = nil
					cur.lastStepKind = ""
				}
			}
			if cur.parentToolCallID == "" && strings.TrimSpace(spec.ParentToolCallID) != "" {
				cur.parentToolCallID = strings.TrimSpace(spec.ParentToolCallID)
				b.byParentTool[cur.parentToolCallID] = appendUniqueString(b.byParentTool[cur.parentToolCallID], subID)
			}
			if strings.TrimSpace(spec.Title) != "" {
				cur.title = strings.TrimSpace(spec.Title)
			}
			if strings.TrimSpace(spec.Description) != "" {
				cur.prompt = strings.TrimSpace(spec.Description)
			}
			if strings.TrimSpace(spec.WorkerName) != "" {
				cur.workerName = strings.TrimSpace(spec.WorkerName)
			}
			if strings.TrimSpace(spec.ConversationID) != "" && cur.conversationID == "" {
				cur.conversationID = strings.TrimSpace(spec.ConversationID)
				b.convToSubID[cur.conversationID] = subID
			}
		}
	}
	b.ensurePollerLocked()
	b.mu.Unlock()
}

// BindFromToolOutput 从父委派工具的直接返回载荷中提取 `conversationId` / `logAbsoluteUri`，
// 绑定至归属同 `parentToolCallID` 的子代理条目并触发一次即刻排空。
func (b *agySubagentTranscriptBridge) BindFromToolOutput(parentToolCallID, output string) {
	if b == nil {
		return
	}
	tcID := strings.TrimSpace(parentToolCallID)
	if tcID == "" || strings.TrimSpace(output) == "" {
		return
	}
	refs := extractAllAgySubagentRefs(output)
	if len(refs) == 0 {
		return
	}

	b.drainMu.Lock()
	defer b.drainMu.Unlock()

	var toDrain []string
	for _, ref := range refs {
		if subID := b.bindRefForParentTool(tcID, ref); subID != "" {
			toDrain = appendUniqueString(toDrain, subID)
		}
	}
	for _, subID := range toDrain {
		b.drainSingleSubagentHeld(subID, false)
	}
}

// ReactivateByConversationID 当父会话通过 `send_message` 唤醒已收敛或已落盘的既有子代理时，
// 重新激活该子代理的实时 transcript 采集，返回用于补发 `running` 状态更新的条目副本。
func (b *agySubagentTranscriptBridge) ReactivateByConversationID(convID string) (*agySubagentEntry, bool) {
	if b == nil {
		return nil, false
	}
	cleanConv := strings.TrimSpace(convID)
	if cleanConv == "" {
		return nil, false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, false
	}
	subID := b.convToSubID[cleanConv]
	if subID == "" {
		return nil, false
	}
	slot := b.entries[subID]
	if slot == nil {
		return nil, false
	}
	wasRunning := slot.watchState == agyWatchRunning
	wasInactive := slot.watchState == agyWatchInactive
	slot.watchState = agyWatchRunning
	slot.lastReactivatedAt = b.now()
	slot.parentNotifiedAt = time.Time{}
	slot.lastStepObservedAt = time.Time{}
	slot.minParentNotifyStep = b.parentLastStep
	if wasInactive {
		// 从已终结/被中止的停用态跨回合复用时，清空旧生命周期可能残留的未闭工具与内部异步挂起项。
		slot.pendingTools = nil
		slot.pendingInternalTasks = nil
		slot.lastStepKind = ""
	}
	b.ensurePollerLocked()
	return &agySubagentEntry{
		SubagentID:       slot.subagentID,
		ParentToolCallID: slot.parentToolCallID,
		Kind:             slot.kind,
		Title:            slot.title,
		Description:      slot.prompt,
		Async:            true,
		WorkerName:       slot.workerName,
		ConversationID:   slot.conversationID,
	}, !wasRunning
}

// ObserveParentNotificationText 解析父会话收到的 `<SYSTEM_MESSAGE>` 跨代理通知：
// 若命中已知子代理 `sender=<convID>`，登记父通知到达时刻并立刻排空其 transcript；若尚有未解析子代理且该 `convID`
// 在白名单内存在合法 transcript 文件，则顺势完成绑定、登记到达时刻并排空。
func (b *agySubagentTranscriptBridge) ObserveParentNotificationText(text string) {
	if b == nil || strings.TrimSpace(text) == "" {
		return
	}
	senders := extractAllAgySystemMessageSenders(text)
	if len(senders) == 0 {
		return
	}
	parentID := ""
	if b.parentConvIDFn != nil {
		parentID = strings.TrimSpace(b.parentConvIDFn())
	}

	b.drainMu.Lock()
	defer b.drainMu.Unlock()

	now := b.now()
	for _, sender := range senders {
		if !isSafeAgyConversationID(sender) || (parentID != "" && sender == parentID) {
			continue
		}
		b.mu.Lock()
		if b.closed {
			b.mu.Unlock()
			return
		}
		knownSubID := b.convToSubID[sender]
		hasUnresolved := b.hasUnresolvedActiveLocked()
		if knownSubID != "" {
			if slot := b.entries[knownSubID]; slot != nil {
				slot.parentNotifiedAt = now
			}
		}
		b.mu.Unlock()

		if knownSubID != "" {
			b.drainSingleSubagentHeld(knownSubID, false)
			continue
		}
		if !hasUnresolved {
			continue
		}
		if subID := b.bindRefForUnresolved(agySubagentRef{conversationID: sender}, agySubagentToolNone, "", "", ""); subID != "" {
			b.mu.Lock()
			if slot := b.entries[subID]; slot != nil {
				slot.parentNotifiedAt = now
			}
			b.mu.Unlock()
			b.drainSingleSubagentHeld(subID, false)
		}
	}
}

// DrainAll 同步执行一轮完整的父 transcript 发现与全部受监控子代理 transcript 增量采集。
func (b *agySubagentTranscriptBridge) DrainAll() {
	if b == nil {
		return
	}
	b.drainMu.Lock()
	defer b.drainMu.Unlock()
	b.pollOnceHeld()
}

// DrainAndDeactivate 在子代理进入终态（父回合结算/显式取消/同步完成）前执行最后一次同步排空，
// 随后将这些条目标记为停用（保留偏移量与 step 游标以便后续 `send_message` 续接）。
func (b *agySubagentTranscriptBridge) DrainAndDeactivate(subagentIDs []string) {
	if b == nil || len(subagentIDs) == 0 {
		return
	}
	b.drainMu.Lock()
	defer b.drainMu.Unlock()

	b.discoverFromParentTranscriptHeld()
	for _, rawID := range subagentIDs {
		subID := strings.TrimSpace(rawID)
		if subID == "" {
			continue
		}
		b.drainSingleSubagentHeld(subID, true)
	}

	b.mu.Lock()
	for _, rawID := range subagentIDs {
		if slot := b.entries[strings.TrimSpace(rawID)]; slot != nil {
			slot.watchState = agyWatchInactive
		}
	}
	b.mu.Unlock()
}

// Dismiss 在原生 ACP L1 子代理接管同一父工具调用时立即移除对应的合成采集条目。
func (b *agySubagentTranscriptBridge) Dismiss(subagentIDs []string) {
	if b == nil || len(subagentIDs) == 0 {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, rawID := range subagentIDs {
		b.removeSlotLocked(strings.TrimSpace(rawID))
	}
}

// Close 幂等停止后台轮询协程并等待其安全退出，保证会话关闭后零 goroutine 泄漏与零迟发事件。
func (b *agySubagentTranscriptBridge) Close() {
	if b == nil {
		return
	}
	b.mu.Lock()
	if b.closed {
		doneCh := b.pollDoneCh
		b.mu.Unlock()
		if doneCh != nil {
			<-doneCh
		}
		return
	}
	b.closed = true
	stopCh := b.pollStopCh
	doneCh := b.pollDoneCh
	b.pollStopCh = nil
	b.mu.Unlock()

	if stopCh != nil {
		close(stopCh)
	}
	if doneCh != nil {
		<-doneCh
	}
}

// ==============================
// 私有轮询循环与状态锁内辅助
// ==============================

func (b *agySubagentTranscriptBridge) ensurePollerLocked() {
	if b.closed || b.pollStopCh != nil {
		return
	}
	if !b.hasActiveSlotsLocked() {
		return
	}
	stopCh := make(chan struct{})
	doneCh := make(chan struct{})
	b.pollStopCh = stopCh
	b.pollDoneCh = doneCh
	go b.runPoller(stopCh, doneCh)
}

func (b *agySubagentTranscriptBridge) hasActiveSlotsLocked() bool {
	for _, slot := range b.entries {
		if slot.isWatched() {
			return true
		}
	}
	return false
}

func (b *agySubagentTranscriptBridge) hasRunningSlotsLocked() bool {
	for _, slot := range b.entries {
		if slot != nil && slot.watchState == agyWatchRunning {
			return true
		}
	}
	return false
}

func (b *agySubagentTranscriptBridge) hasUnresolvedActiveLocked() bool {
	for _, slot := range b.entries {
		if slot.isWatched() && slot.transcriptPath == "" {
			return true
		}
	}
	return false
}

func (b *agySubagentTranscriptBridge) evictOldestInactiveLocked() {
	if len(b.entries) < maxAgyKnownSubagentEntries {
		return
	}
	for _, id := range b.order {
		if slot := b.entries[id]; slot != nil && slot.watchState == agyWatchInactive {
			b.removeSlotLocked(id)
			return
		}
	}
}

func (b *agySubagentTranscriptBridge) removeSlotLocked(subID string) {
	if subID == "" {
		return
	}
	slot := b.entries[subID]
	if slot == nil {
		return
	}
	delete(b.entries, subID)
	if slot.conversationID != "" && b.convToSubID[slot.conversationID] == subID {
		delete(b.convToSubID, slot.conversationID)
	}
	if slot.parentToolCallID != "" {
		ids := b.byParentTool[slot.parentToolCallID]
		filtered := ids[:0]
		for _, id := range ids {
			if id != subID {
				filtered = append(filtered, id)
			}
		}
		if len(filtered) == 0 {
			delete(b.byParentTool, slot.parentToolCallID)
		} else {
			b.byParentTool[slot.parentToolCallID] = filtered
		}
	}
	for i, id := range b.order {
		if id == subID {
			b.order = append(b.order[:i], b.order[i+1:]...)
			break
		}
	}
}

func (b *agySubagentTranscriptBridge) runPoller(stopCh <-chan struct{}, doneCh chan struct{}) {
	defer close(doneCh)
	ticker := time.NewTicker(b.pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-stopCh:
			return
		case <-ticker.C:
			b.drainMu.Lock()
			b.pollOnceHeld()
			b.drainMu.Unlock()

			b.mu.Lock()
			if !b.closed && b.pollStopCh == stopCh && !b.hasActiveSlotsLocked() {
				b.pollStopCh = nil
				b.pollDoneCh = nil
				b.mu.Unlock()
				return
			}
			b.mu.Unlock()
		}
	}
}

func (b *agySubagentTranscriptBridge) pollOnceHeld() {
	b.mu.Lock()
	if b.closed || !b.hasActiveSlotsLocked() {
		b.mu.Unlock()
		return
	}
	needParentPoll := b.hasUnresolvedActiveLocked() || b.hasRunningSlotsLocked()
	b.mu.Unlock()

	if needParentPoll {
		b.discoverFromParentTranscriptHeld()
	}

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	watchedIDs := make([]string, 0, len(b.order))
	for _, id := range b.order {
		slot := b.entries[id]
		if slot.isWatched() {
			watchedIDs = append(watchedIDs, id)
		}
	}
	b.mu.Unlock()

	for _, id := range watchedIDs {
		b.drainSingleSubagentHeld(id, false)
	}
}

// ==============================
// 私有父 Transcript 发现与子 Transcript 增量解析
// ==============================

func (b *agySubagentTranscriptBridge) resolveTranscriptPathForRef(ref agySubagentRef) (path string, isCompact bool) {
	if uri := strings.TrimSpace(ref.logURI); uri != "" {
		if candidate := parseAgyFileURIPath(uri); candidate != "" {
			if strings.EqualFold(filepath.Base(candidate), agySubagentTranscriptRelCompact) {
				fullCand := filepath.Join(filepath.Dir(candidate), agySubagentTranscriptRelFull)
				if b.probeReadableTranscript(fullCand) {
					return fullCand, false
				}
			}
			if b.probeReadableTranscript(candidate) {
				return candidate, strings.EqualFold(filepath.Base(candidate), agySubagentTranscriptRelCompact)
			}
		}
	}
	convID := strings.TrimSpace(ref.conversationID)
	if !isSafeAgyConversationID(convID) {
		return "", false
	}
	for _, root := range b.tailer.AllowedRoots() {
		fullCand := filepath.Join(root, convID, ".system_generated", "logs", agySubagentTranscriptRelFull)
		if b.probeReadableTranscript(fullCand) {
			return fullCand, false
		}
		compactCand := filepath.Join(root, convID, ".system_generated", "logs", agySubagentTranscriptRelCompact)
		if b.probeReadableTranscript(compactCand) {
			return compactCand, true
		}
	}
	return "", false
}

func (b *agySubagentTranscriptBridge) probeReadableTranscript(candidate string) bool {
	if b == nil || b.tailer == nil || strings.TrimSpace(candidate) == "" {
		return false
	}
	_, _, exists, err := b.tailer.ReadDelta(candidate, 0, 1)
	return err == nil && exists
}

func (b *agySubagentTranscriptBridge) bindRefForParentTool(tcID string, ref agySubagentRef) string {
	path, isCompact := b.resolveTranscriptPathForRef(ref)
	convID := strings.TrimSpace(ref.conversationID)
	if convID == "" && path != "" {
		convID = extractConvIDFromTranscriptPath(path)
	}
	if path == "" && convID == "" {
		return ""
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return ""
	}
	if convID != "" {
		if existingID := b.convToSubID[convID]; existingID != "" {
			if slot := b.entries[existingID]; slot != nil {
				if slot.transcriptPath == "" && path != "" {
					slot.transcriptPath = path
					slot.isCompactFormat = isCompact
				}
				return existingID
			}
		}
	}
	ids := b.byParentTool[tcID]
	for _, id := range ids {
		slot := b.entries[id]
		if slot == nil || (slot.transcriptPath != "" && slot.conversationID != "") {
			continue
		}
		if convID != "" && slot.conversationID == "" {
			slot.conversationID = convID
			b.convToSubID[convID] = id
		}
		if path != "" && slot.transcriptPath == "" {
			slot.transcriptPath = path
			slot.isCompactFormat = isCompact
		}
		return id
	}
	return ""
}

func (b *agySubagentTranscriptBridge) bindRefForUnresolved(
	ref agySubagentRef,
	kind agySubagentToolKind,
	role string,
	prompt string,
	workerName string,
) string {
	path, isCompact := b.resolveTranscriptPathForRef(ref)
	convID := strings.TrimSpace(ref.conversationID)
	if convID == "" && path != "" {
		convID = extractConvIDFromTranscriptPath(path)
	}
	if path == "" && convID == "" {
		return ""
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return ""
	}
	if convID != "" {
		if existingID := b.convToSubID[convID]; existingID != "" {
			if slot := b.entries[existingID]; slot != nil {
				if slot.transcriptPath == "" && path != "" {
					slot.transcriptPath = path
					slot.isCompactFormat = isCompact
				}
				return existingID
			}
		}
	}

	var bestID string
	bestScore := -1
	cleanRole := strings.TrimSpace(role)
	cleanPrompt := strings.TrimSpace(prompt)
	cleanWorker := strings.TrimSpace(workerName)
	for _, id := range b.order {
		slot := b.entries[id]
		if !slot.isWatched() || slot.transcriptPath != "" {
			continue
		}
		if kind != agySubagentToolNone && slot.kind != kind {
			continue
		}
		score := 0
		if cleanPrompt != "" && slot.prompt != "" && (slot.prompt == cleanPrompt || strings.Contains(slot.prompt, cleanPrompt) || strings.Contains(cleanPrompt, slot.prompt)) {
			score += 4
		}
		if cleanRole != "" && slot.title != "" && strings.EqualFold(slot.title, cleanRole) {
			score += 2
		}
		if cleanWorker != "" && slot.workerName != "" && strings.EqualFold(slot.workerName, cleanWorker) {
			score += 3
		}
		if score > bestScore {
			bestScore = score
			bestID = id
		}
	}
	if bestID == "" {
		return ""
	}
	slot := b.entries[bestID]
	if convID != "" {
		slot.conversationID = convID
		b.convToSubID[convID] = bestID
	}
	if path != "" {
		slot.transcriptPath = path
		slot.isCompactFormat = isCompact
	}
	return bestID
}

func (b *agySubagentTranscriptBridge) discoverFromParentTranscriptHeld() {
	if b.parentConvIDFn == nil {
		return
	}
	parentConvID := strings.TrimSpace(b.parentConvIDFn())
	if !isSafeAgyConversationID(parentConvID) {
		return
	}

	b.mu.Lock()
	if b.closed || (!b.hasUnresolvedActiveLocked() && !b.hasRunningSlotsLocked()) {
		b.mu.Unlock()
		return
	}
	parentPath := b.parentPath
	parentIsCompact := b.parentIsCompact
	reqOffset := b.parentOffset
	earliestStartMs := int64(0)
	for _, slot := range b.entries {
		if slot.isWatched() && slot.transcriptPath == "" {
			if earliestStartMs == 0 || slot.startedAtMs < earliestStartMs {
				earliestStartMs = slot.startedAtMs
			}
		}
	}
	b.mu.Unlock()

	if parentPath != "" {
		// 父 transcript 未增长时通过 O(1) Lstat 直接跳过读取；若文件已被删除/轮转则清空路径重新探测。
		if size, exists, statErr := b.tailer.StatSize(parentPath); statErr == nil {
			if !exists {
				b.mu.Lock()
				if !b.closed && b.parentPath == parentPath {
					b.parentPath = ""
					b.parentOffset = 0
					b.parentLineBuf = nil
					b.parentSkipOversized = false
					b.parentLastStep = -1
				}
				b.mu.Unlock()
				parentPath = ""
				reqOffset = 0
			} else if size == reqOffset {
				return
			}
		}
	}
	if parentPath == "" {
		resolvedPath, isCompact := b.resolveTranscriptPathForRef(agySubagentRef{conversationID: parentConvID})
		if resolvedPath == "" {
			return
		}
		b.mu.Lock()
		if b.closed {
			b.mu.Unlock()
			return
		}
		b.parentPath = resolvedPath
		b.parentIsCompact = isCompact
		parentPath = resolvedPath
		parentIsCompact = isCompact
		reqOffset = b.parentOffset
		b.mu.Unlock()
	}

	for chunkIdx := 0; chunkIdx < maxAgyTranscriptDrainChunks; chunkIdx++ {
		data, nextOffset, exists, err := b.tailer.ReadDelta(parentPath, reqOffset, maxAgyTranscriptReadChunkBytes)
		if err != nil || !exists || (len(data) == 0 && nextOffset == reqOffset) {
			return
		}

		var lines [][]byte
		b.mu.Lock()
		if b.closed {
			b.mu.Unlock()
			return
		}
		if nextOffset < reqOffset {
			b.parentLineBuf = nil
			b.parentSkipOversized = false
			b.parentLastStep = -1
		}
		b.parentOffset = nextOffset
		lines = splitBufferedJSONLLines(&b.parentLineBuf, &b.parentSkipOversized, data)
		b.mu.Unlock()

		for _, rawLine := range lines {
			b.consumeParentTranscriptLineHeld(rawLine, parentConvID, parentIsCompact, earliestStartMs)
		}

		reqOffset = nextOffset
		if int64(len(data)) < maxAgyTranscriptReadChunkBytes {
			return
		}
	}
}

func (b *agySubagentTranscriptBridge) consumeParentTranscriptLineHeld(rawLine []byte, parentConvID string, isCompact bool, earliestStartMs int64) {
	var line agyTranscriptLine
	if err := json.Unmarshal(rawLine, &line); err != nil {
		return
	}

	b.mu.Lock()
	if b.closed || line.StepIndex <= b.parentLastStep {
		b.mu.Unlock()
		return
	}
	b.parentLastStep = line.StepIndex
	b.mu.Unlock()

	stepTsMs := parseAgyTranscriptTimestampMs(line.CreatedAt)
	switch strings.ToUpper(strings.TrimSpace(line.Type)) {
	case "PLANNER_RESPONSE":
		b.mu.Lock()
		b.parentPendingCalls = nil
		b.mu.Unlock()
		if len(line.ToolCalls) == 0 {
			return
		}
		var queued []agyParentPendingSubagentCall
		var reactivatedRecipients []string
		for _, tc := range line.ToolCalls {
			norm := normalizeHeuristicToolName(tc.Name)
			argsJSON := normalizeAgyTranscriptToolArgs(tc.Args, isCompact)
			obj := decodeJSONObject(argsJSON)
			var call agyParentPendingSubagentCall
			call.stepTsMs = stepTsMs
			switch norm {
			case "invoke_subagent":
				call.kind = agySubagentToolInvoke
				call.role = readJSONStringField(obj, "Role", "role", "title", "Title", "name", "Name", "TypeName", "type_name")
				call.prompt = readJSONStringField(obj, "Prompt", "prompt", "Task", "task", "description", "Description")
			case "browser_subagent":
				call.kind = agySubagentToolBrowser
				call.role = readJSONStringField(obj, "TaskName", "task_name", "taskName", "Role", "role")
				call.prompt = readJSONStringField(obj, "Task", "task", "Prompt", "prompt")
			case "swarm":
				if strings.EqualFold(readJSONStringField(obj, "action", "Action"), "add") {
					call.kind = agySubagentToolSwarm
					call.workerName = readJSONStringField(obj, "name", "Name")
					call.prompt = readJSONStringField(obj, "brief", "Brief", "prompt", "Prompt")
				}
			case "send_message":
				if recipient := readJSONStringField(obj, "Recipient", "recipient", "conversationId", "conversation_id", "subagentId", "subagent_id"); recipient != "" {
					reactivatedRecipients = appendUniqueString(reactivatedRecipients, recipient)
				}
			}
			queued = append(queued, call)
		}
		b.mu.Lock()
		b.parentPendingCalls = append(b.parentPendingCalls, queued...)
		// 按父 transcript 严格因果序：父代理发出 send_message 后，此前（含同秒）收到的子代理汇报不再代表新一轮完成。
		for _, recipient := range reactivatedRecipients {
			if subID := b.convToSubID[recipient]; subID != "" {
				if slot := b.entries[subID]; slot != nil {
					slot.parentNotifiedAt = time.Time{}
					if line.StepIndex > slot.minParentNotifyStep {
						slot.minParentNotifyStep = line.StepIndex
					}
				}
			}
		}
		b.mu.Unlock()

	case "GENERIC":
		var pending agyParentPendingSubagentCall
		b.mu.Lock()
		if len(b.parentPendingCalls) > 0 {
			pending = b.parentPendingCalls[0]
			b.parentPendingCalls = b.parentPendingCalls[1:]
		}
		hasUnresolved := b.hasUnresolvedActiveLocked()
		b.mu.Unlock()
		if !hasUnresolved {
			return
		}

		// 跳过明显早于所有当前待解析子代理启动时刻的历史旧步骤，避免将更早回合的旧子代理误绑到新条目。
		effectiveTs := stepTsMs
		if effectiveTs == 0 {
			effectiveTs = pending.stepTsMs
		}
		if earliestStartMs > 0 && effectiveTs > 0 && effectiveTs < earliestStartMs-agyParentMatchTimeToleranceMs {
			return
		}

		refs := extractAllAgySubagentRefs(line.Content)
		if len(refs) == 0 {
			return
		}
		for _, ref := range refs {
			b.bindRefForUnresolved(ref, pending.kind, pending.role, pending.prompt, pending.workerName)
		}

	case "SYSTEM_MESSAGE":
		// 兜底 ACP 未下发或分片截断 <SYSTEM_MESSAGE> 的场景：直接从父 transcript 的 SYSTEM_MESSAGE
		// 识别子代理汇报 sender=<childConvID>，补齐通道 A（400ms 父通知快通道）收敛信号。
		// 若 created_at 非空但无法解析（格式损坏），直接保守跳过。
		if strings.TrimSpace(line.CreatedAt) != "" && stepTsMs == 0 {
			return
		}
		senders := extractAllAgySystemMessageSenders(line.Content)
		if len(senders) == 0 {
			return
		}
		now := b.now()
		for _, sender := range senders {
			if !isSafeAgyConversationID(sender) || strings.EqualFold(sender, "system") || (parentConvID != "" && sender == parentConvID) {
				continue
			}
			b.mu.Lock()
			if b.closed {
				b.mu.Unlock()
				return
			}
			knownSubID := b.convToSubID[sender]
			hasUnresolved := b.hasUnresolvedActiveLocked()
			if knownSubID != "" {
				if slot := b.entries[knownSubID]; slot != nil && slot.watchState == agyWatchRunning && line.StepIndex > slot.minParentNotifyStep {
					reactivatedMs := slot.lastReactivatedAt.UnixMilli()
					// 真实 agy transcript 恒携带秒级 RFC3339 created_at（放宽 1s 容差防同秒截断误拒）；
					// 缺失 created_at（stepTsMs == 0）时禁止放行，避免冷读历史残缺行误判当前完成。
					if stepTsMs > 0 && (reactivatedMs == 0 || stepTsMs+1000 >= reactivatedMs) {
						slot.parentNotifiedAt = now
					}
				}
			}
			b.mu.Unlock()

			if knownSubID != "" || !hasUnresolved {
				continue
			}
			if earliestStartMs > 0 && stepTsMs > 0 && stepTsMs < earliestStartMs-agyParentMatchTimeToleranceMs {
				continue
			}
			if subID := b.bindRefForUnresolved(agySubagentRef{conversationID: sender}, agySubagentToolNone, "", "", ""); subID != "" {
				b.mu.Lock()
				if slot := b.entries[subID]; slot != nil && slot.watchState == agyWatchRunning && line.StepIndex > slot.minParentNotifyStep {
					reactivatedMs := slot.lastReactivatedAt.UnixMilli()
					if stepTsMs > 0 && (reactivatedMs == 0 || stepTsMs+1000 >= reactivatedMs) {
						slot.parentNotifiedAt = now
					}
				}
				b.mu.Unlock()
			}
		}
	}
}

func (b *agySubagentTranscriptBridge) drainSingleSubagentHeld(subID string, forceDrain bool) {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	slot := b.entries[subID]
	// 已停用（agyWatchInactive）的槽位已经由先前的显式 kill/failed/回合结算完成最终排空与去活，
	// 二次重入 forceDrain 绝不再补发任何事件，避免并发竞态将 cancelled/failed 反向覆写为 idle。
	if slot == nil || slot.watchState == agyWatchInactive || (!forceDrain && !slot.isWatched()) {
		b.mu.Unlock()
		return
	}
	watchState := slot.watchState
	path := slot.transcriptPath
	convID := slot.conversationID
	reqOffset := slot.offset
	b.mu.Unlock()

	if path == "" && convID != "" {
		resolvedPath, isCompact := b.resolveTranscriptPathForRef(agySubagentRef{conversationID: convID})
		if resolvedPath == "" {
			return
		}
		b.mu.Lock()
		if b.closed {
			b.mu.Unlock()
			return
		}
		slot = b.entries[subID]
		if slot == nil || slot.watchState == agyWatchInactive {
			b.mu.Unlock()
			return
		}
		if slot.transcriptPath == "" {
			slot.transcriptPath = resolvedPath
			slot.isCompactFormat = isCompact
		}
		watchState = slot.watchState
		path = slot.transcriptPath
		reqOffset = slot.offset
		b.mu.Unlock()
	}
	if path == "" {
		return
	}

	// 热观察（IDLE_WARM_WATCH）常规拍采用 O(1) Lstat 字节长度探测，文件未增长时直接跳过 Open/ReadAll。
	if !forceDrain && watchState == agyWatchIdleWarm {
		if size, exists, statErr := b.tailer.StatSize(path); statErr == nil && (!exists || size == reqOffset) {
			return
		}
	}

	parentConvID := ""
	if b.parentConvIDFn != nil {
		parentConvID = strings.TrimSpace(b.parentConvIDFn())
	}

	for chunkIdx := 0; chunkIdx < maxAgyTranscriptDrainChunks; chunkIdx++ {
		data, nextOffset, exists, err := b.tailer.ReadDelta(path, reqOffset, maxAgyTranscriptReadChunkBytes)
		if err != nil {
			if errors.Is(err, bgtrack.ErrUnsafeLogPath) {
				b.mu.Lock()
				if cur := b.entries[subID]; cur != nil && cur.transcriptPath == path {
					cur.transcriptPath = ""
				}
				b.mu.Unlock()
			}
			return
		}
		if !exists || (len(data) == 0 && nextOffset == reqOffset) {
			break
		}

		now := b.now()
		var (
			outEvents           []contracts.CanonicalEvent
			preModelEv          *contracts.CanonicalEvent
			postModelEv         *contracts.CanonicalEvent
			reactivatedRunning  bool
			stateChangeCallback func(subagentID, newState, idleReason string, nowMs int64)
		)
		b.mu.Lock()
		if b.closed {
			b.mu.Unlock()
			return
		}
		cur := b.entries[subID]
		if cur == nil || cur.watchState == agyWatchInactive || cur.transcriptPath != path || cur.offset != reqOffset {
			b.mu.Unlock()
			return
		}
		if nextOffset < reqOffset {
			cur.lineBuf = nil
			cur.skipOversized = false
			cur.lastStepIndex = -1
		}
		cur.offset = nextOffset
		lines := splitBufferedJSONLLines(&cur.lineBuf, &cur.skipOversized, data)
		parsedAnyStep := false
		observedModel := ""
		observedModelTsMs := int64(0)
		for _, rawLine := range lines {
			evs, newModel, modelTsMs, parsed := parseChildTranscriptLineWithStepLocked(cur, rawLine, parentConvID)
			if parsed {
				parsedAnyStep = true
			}
			if newModel != "" {
				observedModel = newModel
				observedModelTsMs = modelTsMs
			}
			outEvents = append(outEvents, evs...)
		}
		if parsedAnyStep {
			cur.lastStepObservedAt = now
			// 若热观察（IdleWarm）槽位出现新步骤：常规拍立刻复燃；
			// forceDrain 仅当尾步存在未闭合工具或内部异步任务时复燃，使紧随其后的 onTurnSettledLocked(status)
			// 按真实回合终态（ABORTED/FAILED/COMPLETED）在所有 ToolCallStarted 之后有序收口。
			if cur.watchState == agyWatchIdleWarm && (!forceDrain || len(cur.pendingTools) > 0 || cur.hasPendingInternalAsync()) {
				cur.watchState = agyWatchRunning
				cur.lastReactivatedAt = now
				cur.parentNotifiedAt = time.Time{}
				reactivatedRunning = true
				stateChangeCallback = b.onStateChange
			}
		}
		if observedModel != "" {
			if observedModelTsMs <= 0 {
				observedModelTsMs = now.UnixMilli()
			}
			if cur.watchState == agyWatchRunning {
				ev := contracts.CanonicalEvent{
					Kind:                contracts.CanonicalEventSubagentUpdated,
					SubagentID:          cur.subagentID,
					ParentToolCallID:    cur.parentToolCallID,
					RecognitionTier:     "heuristic",
					SubagentTitle:       cur.title,
					SubagentDescription: cur.prompt,
					SubagentModel:       observedModel,
					SubagentState:       "running",
					TimestampUnixMs:     observedModelTsMs,
				}
				preModelEv = &ev
			} else if cur.watchState == agyWatchIdleWarm {
				// 已处于 IdleWarm 且本次排空仅为纯收尾文本/已闭合步骤，在所有步骤事件之后补齐权威模型并保持 idle。
				ev := contracts.CanonicalEvent{
					Kind:                contracts.CanonicalEventSubagentUpdated,
					SubagentID:          cur.subagentID,
					ParentToolCallID:    cur.parentToolCallID,
					RecognitionTier:     "heuristic",
					SubagentTitle:       cur.title,
					SubagentDescription: cur.prompt,
					SubagentModel:       observedModel,
					SubagentState:       "idle",
					SubagentIdleReason:  "completed",
					TimestampUnixMs:     observedModelTsMs,
				}
				postModelEv = &ev
			}
		}
		b.mu.Unlock()

		// 热观察复燃回 running 时严格先发 SubagentUpdated(running)，再发模型富化与新步骤事件。
		if reactivatedRunning && stateChangeCallback != nil {
			stateChangeCallback(subID, "running", "", now.UnixMilli())
		}
		if b.emitFn != nil {
			if preModelEv != nil {
				b.emitFn(*preModelEv)
			}
			for _, ev := range outEvents {
				b.emitFn(ev)
			}
			if postModelEv != nil {
				b.emitFn(*postModelEv)
			}
		}

		reqOffset = nextOffset
		if int64(len(data)) < maxAgyTranscriptReadChunkBytes {
			break
		}
	}

	if forceDrain {
		return
	}

	// 单实例双通道静默收敛判定（严格在 drainMu 下且释放 mu 后触发回调）：
	//   - 通道 A（父通知快通道，默认 400ms）：父会话已收到该子代理 sender 汇报且无未完工具/内部异步；
	//   - 通道 B（本地尾步通道，默认 1200ms）：子代理末步为无工具纯正文回复且无未完工具/内部异步（阻断形态 D 内部定时误判）。
	now := b.now()
	var (
		transitionedIdle    bool
		stateChangeCallback func(subagentID, newState, idleReason string, nowMs int64)
	)
	b.mu.Lock()
	if !b.closed {
		if cur := b.entries[subID]; cur != nil && cur.watchState == agyWatchRunning &&
			len(cur.pendingTools) == 0 && !cur.hasPendingInternalAsync() && !cur.lastStepObservedAt.IsZero() {
			parentQuiesce := b.parentNotifiedQuiesce
			if parentQuiesce <= 0 {
				parentQuiesce = defaultAgyParentNotifiedQuiesce
			}
			localQuiesce := b.localTailQuiesce
			if localQuiesce <= 0 {
				localQuiesce = defaultAgyLocalTailQuiesce
			}
			shouldConverge := false
			if !cur.parentNotifiedAt.IsZero() && !cur.parentNotifiedAt.Before(cur.lastReactivatedAt) {
				anchor := cur.lastStepObservedAt
				if cur.parentNotifiedAt.After(anchor) {
					anchor = cur.parentNotifiedAt
				}
				if now.Sub(anchor) >= parentQuiesce {
					shouldConverge = true
				}
			}
			if !shouldConverge &&
				(cur.lastStepKind == "planner_text" || (cur.lastStepKind == "planner_empty" && cur.lastStepIndex > 0)) &&
				now.Sub(cur.lastStepObservedAt) >= localQuiesce {
				shouldConverge = true
			}
			if shouldConverge {
				cur.watchState = agyWatchIdleWarm
				transitionedIdle = true
				stateChangeCallback = b.onStateChange
			}
		}
	}
	b.mu.Unlock()

	if transitionedIdle && stateChangeCallback != nil {
		stateChangeCallback(subID, "idle", "completed", now.UnixMilli())
	}
}

func parseChildTranscriptLineLocked(slot *agyWatchedSubagent, rawLine []byte, parentConvID string) []contracts.CanonicalEvent {
	evs, newModel, modelTsMs, _ := parseChildTranscriptLineWithStepLocked(slot, rawLine, parentConvID)
	if newModel != "" {
		modelEv := contracts.CanonicalEvent{
			Kind:                contracts.CanonicalEventSubagentUpdated,
			SubagentID:          slot.subagentID,
			ParentToolCallID:    slot.parentToolCallID,
			RecognitionTier:     "heuristic",
			SubagentTitle:       slot.title,
			SubagentDescription: slot.prompt,
			SubagentModel:       newModel,
			SubagentState:       "running",
			TimestampUnixMs:     modelTsMs,
		}
		return append([]contracts.CanonicalEvent{modelEv}, evs...)
	}
	return evs
}

func parseChildTranscriptLineWithStepLocked(slot *agyWatchedSubagent, rawLine []byte, parentConvID string) (events []contracts.CanonicalEvent, observedModel string, observedModelTsMs int64, parsed bool) {
	var line agyTranscriptLine
	if err := json.Unmarshal(rawLine, &line); err != nil {
		return nil, "", 0, false
	}
	if line.StepIndex <= slot.lastStepIndex {
		return nil, "", 0, false
	}
	slot.lastStepIndex = line.StepIndex

	stepTsMs := parseAgyTranscriptTimestampMs(line.CreatedAt)
	if stepTsMs == 0 {
		stepTsMs = time.Now().UnixMilli()
	}

	switch strings.ToUpper(strings.TrimSpace(line.Type)) {
	case "PLANNER_RESPONSE":
		slot.pendingTools = nil
		if cleanModel := runtimesnapshot.NormalizeSubagentModel(line.Model); cleanModel != "" && cleanModel != slot.observedModel {
			slot.observedModel = cleanModel
			observedModel = cleanModel
			observedModelTsMs = stepTsMs
		}
		if thinking := strings.TrimSpace(line.Thinking); thinking != "" {
			events = append(events, contracts.CanonicalEvent{
				Kind:             contracts.CanonicalEventThinkingDelta,
				ItemID:           fmt.Sprintf("agy-step-%d-think", line.StepIndex),
				ThinkingDelta:    thinking,
				SubagentID:       slot.subagentID,
				ParentToolCallID: slot.parentToolCallID,
				TimestampUnixMs:  stepTsMs,
			})
		}

		dispatchedTools := 0
		for i, tc := range line.ToolCalls {
			toolName := strings.TrimSpace(tc.Name)
			if toolName == "" {
				continue
			}
			dispatchedTools++
			normName := normalizeHeuristicToolName(toolName)
			argsJSON := normalizeAgyTranscriptToolArgs(tc.Args, slot.isCompactFormat)
			if normName == "send_message" {
				obj := decodeJSONObject(argsJSON)
				msgBody := readJSONStringField(obj, "Message", "message", "content", "Content", "text", "Text")
				if msgBody != "" {
					events = append(events, contracts.CanonicalEvent{
						Kind:             contracts.CanonicalEventSubagentMessage,
						ItemID:           fmt.Sprintf("agy-step-%d-msg-%d", line.StepIndex, i),
						SenderSubagentID: slot.subagentID,
						TextDelta:        msgBody,
						IsMessageChunk:   false,
						TimestampUnixMs:  stepTsMs,
					})
				}
				slot.pendingTools = append(slot.pendingTools, agyPendingTranscriptTool{skipResult: true})
				continue
			}

			tcID := fmt.Sprintf("agy-step-%d-tc-%d", line.StepIndex, i)
			pendingTool := classifyAgyChildToolAsyncNature(normName, argsJSON)
			pendingTool.toolCallID = tcID
			pendingTool.toolName = toolName
			pendingTool.startedAtMs = stepTsMs
			slot.pendingTools = append(slot.pendingTools, pendingTool)
			events = append(events, contracts.CanonicalEvent{
				Kind:             contracts.CanonicalEventToolCallStarted,
				ToolCallID:       tcID,
				ToolName:         toolName,
				InputJSON:        argsJSON,
				SubagentID:       slot.subagentID,
				ParentToolCallID: slot.parentToolCallID,
				RecognitionTier:  "heuristic",
				TimestampUnixMs:  stepTsMs,
			})
		}

		content := strings.TrimSpace(line.Content)
		if content != "" {
			events = append(events, contracts.CanonicalEvent{
				Kind:             contracts.CanonicalEventTextDelta,
				ItemID:           fmt.Sprintf("agy-step-%d-text", line.StepIndex),
				TextDelta:        content,
				SubagentID:       slot.subagentID,
				ParentToolCallID: slot.parentToolCallID,
				TimestampUnixMs:  stepTsMs,
			})
		}
		if dispatchedTools > 0 {
			slot.lastStepKind = "planner_tools"
		} else if content != "" || strings.TrimSpace(line.Thinking) != "" {
			slot.lastStepKind = "planner_text"
		} else {
			slot.lastStepKind = "planner_empty"
		}

	case "GENERIC":
		slot.lastStepKind = "generic"
		var pending agyPendingTranscriptTool
		hasPending := false
		if len(slot.pendingTools) > 0 {
			pending = slot.pendingTools[0]
			slot.pendingTools = slot.pendingTools[1:]
			hasPending = true
		}
		if hasPending && pending.skipResult {
			return nil, "", 0, true
		}
		tcID := pending.toolCallID
		toolName := pending.toolName
		if !hasPending || tcID == "" {
			tcID = fmt.Sprintf("agy-step-%d-generic", line.StepIndex)
			toolName = "tool"
		}
		body, durMs, hasCompletedAt := parseAgyGenericStepContent(line.Content)
		if durMs <= 0 && hasPending && pending.startedAtMs > 0 && stepTsMs > pending.startedAtMs {
			durMs = stepTsMs - pending.startedAtMs
		}
		isErr := strings.EqualFold(strings.TrimSpace(line.Status), "ERROR") ||
			(line.ExitCode != nil && *line.ExitCode != 0)
		if hasPending && (!isErr || pending.isManageTaskStatus) {
			updateAgyChildPendingInternalAsyncLocked(slot, pending, &line, hasCompletedAt, body)
		}
		events = append(events, contracts.CanonicalEvent{
			Kind:             contracts.CanonicalEventToolCallCompleted,
			ToolCallID:       tcID,
			ToolName:         toolName,
			Output:           truncateUTF8WithMarker(body, maxAgyTranscriptToolOutputBytes),
			IsError:          isErr,
			DurationMs:       durMs,
			SubagentID:       slot.subagentID,
			ParentToolCallID: slot.parentToolCallID,
			TimestampUnixMs:  stepTsMs,
		})

	case "SYSTEM_MESSAGE":
		slot.lastStepKind = "system_message"
		// step_index == 0 为初始委派任务指令，前端 SubagentConversationView 已由父工具 Prompt 展示，避免重复双气泡。
		if line.StepIndex == 0 {
			return nil, "", 0, true
		}
		// 逐块解析合并在同一 step 内的全部 <SYSTEM_MESSAGE>，避免并发多任务完成通知或混合父跟进消息被首块截断吞掉。
		payloads := extractAllAgySystemMessagePayloads(line.Content)
		if len(payloads) == 0 {
			reconcileAgyChildPendingInternalAsyncOnSystemMessageLocked(slot, "", "", false, parentConvID)
			return nil, "", 0, true
		}
		msgIdx := 0
		for _, p := range payloads {
			reconcileAgyChildPendingInternalAsyncOnSystemMessageLocked(slot, p.sender, p.content, true, parentConvID)
			if strings.TrimSpace(p.content) == "" {
				continue
			}
			// 仅透出具备合法会话 ID 的父会话或同级代理发来的跟进消息，过滤 `/task-*` 内部任务与 `system` 停机通告。
			if p.sender == "" || !isSafeAgyConversationID(p.sender) || strings.EqualFold(p.sender, "system") {
				continue
			}
			itemID := fmt.Sprintf("agy-step-%d-in", line.StepIndex)
			if msgIdx > 0 {
				itemID = fmt.Sprintf("agy-step-%d-in-%d", line.StepIndex, msgIdx)
			}
			msgIdx++
			events = append(events, contracts.CanonicalEvent{
				Kind:                contracts.CanonicalEventSubagentMessage,
				ItemID:              itemID,
				RecipientSubagentID: slot.subagentID,
				TextDelta:           strings.TrimSpace(p.content),
				IsMessageChunk:      false,
				TimestampUnixMs:     stepTsMs,
			})
		}
	}
	return events, observedModel, observedModelTsMs, true
}

func classifyAgyChildToolAsyncNature(normName, argsJSON string) agyPendingTranscriptTool {
	switch normName {
	case "schedule":
		obj := decodeJSONObject(argsJSON)
		if len(obj) > 0 && readJSONBoolField(obj, "IsDaemon", "is_daemon", "isDaemon") {
			return agyPendingTranscriptTool{}
		}
		cronExpr := strings.TrimSpace(readJSONStringField(obj, "CronExpression", "cron_expression", "cronExpression", "cron"))
		maxIter := readJSONIntField(obj, "MaxIterations", "max_iterations", "maxIterations")
		return agyPendingTranscriptTool{
			isInternalAsync:   true,
			internalAsyncKind: "schedule",
			asyncCount:        1,
			recurring:         cronExpr != "",
			maxIterations:     maxIter,
			timerCondition:    strings.TrimSpace(readJSONStringField(obj, "TimerCondition", "timer_condition", "timerCondition")),
		}
	case "invoke_subagent":
		return agyPendingTranscriptTool{
			isInternalAsync:   true,
			internalAsyncKind: "subagent",
			asyncCount:        1,
		}
	case "swarm":
		obj := decodeJSONObject(argsJSON)
		act := strings.ToLower(strings.TrimSpace(readJSONStringField(obj, "action", "Action")))
		if act == "add" {
			baseName := strings.TrimSpace(readJSONStringField(obj, "name", "Name"))
			tasks := readJSONStringSliceField(obj, "tasks", "Tasks")
			n := readJSONIntField(obj, "n", "N")
			count := 1
			if len(tasks) > 0 {
				count = len(tasks)
			} else if n > 1 {
				count = n
			}
			if count > maxAgySwarmSpawnBatchSize {
				count = maxAgySwarmSpawnBatchSize
			}
			var workerNames []string
			if baseName != "" {
				if count <= 1 {
					if len(tasks) == 1 {
						workerNames = []string{baseName + "-1"}
					} else {
						workerNames = []string{baseName}
					}
				} else {
					workerNames = make([]string, 0, count)
					for i := 1; i <= count; i++ {
						workerNames = append(workerNames, fmt.Sprintf("%s-%d", baseName, i))
					}
				}
			}
			return agyPendingTranscriptTool{
				isInternalAsync:   true,
				internalAsyncKind: "subagent",
				asyncCount:        count,
				workerNames:       workerNames,
			}
		}
		if act == "kill" {
			return agyPendingTranscriptTool{
				killWorkerName:      strings.TrimSpace(readJSONStringField(obj, "name", "Name")),
				killKind:            "subagent",
				isInternalKillCount: 1,
			}
		}
		return agyPendingTranscriptTool{}
	case "manage_task":
		obj := decodeJSONObject(argsJSON)
		act := strings.ToLower(strings.TrimSpace(readJSONStringField(obj, "Action", "action")))
		taskID := strings.TrimSpace(readJSONStringField(obj, "TaskId", "TaskID", "task_id", "taskId", "id", "Id", "ID"))
		switch act {
		case "kill":
			var targets []string
			if taskID != "" {
				targets = []string{taskID}
			}
			return agyPendingTranscriptTool{
				targetTaskID:        taskID,
				killTargetIDs:       targets,
				killKind:            "task",
				isInternalKillCount: 1,
			}
		case "status":
			return agyPendingTranscriptTool{
				isManageTaskStatus: true,
				targetTaskID:       taskID,
			}
		case "list":
			return agyPendingTranscriptTool{
				isManageTaskList: true,
			}
		default:
			return agyPendingTranscriptTool{}
		}
	case "manage_subagents":
		obj := decodeJSONObject(argsJSON)
		act := strings.ToLower(strings.TrimSpace(readJSONStringField(obj, "Action", "action")))
		if act == "kill_all" {
			return agyPendingTranscriptTool{
				killKind:          "subagent",
				isInternalKillAll: true,
			}
		}
		if act == "kill" {
			ids := readJSONStringSliceField(obj, "ConversationIds", "conversation_ids", "conversationIds")
			killCount := len(ids)
			if killCount == 0 {
				killCount = 1
			}
			return agyPendingTranscriptTool{
				killTargetIDs:       ids,
				killKind:            "subagent",
				isInternalKillCount: killCount,
			}
		}
		return agyPendingTranscriptTool{}
	case "run_command", "bash", "shell", "execute_command", "exec_command":
		obj := decodeJSONObject(argsJSON)
		if len(obj) > 0 && readJSONBoolField(obj, "IsDaemon", "is_daemon", "isDaemon") {
			return agyPendingTranscriptTool{}
		}
		return agyPendingTranscriptTool{isCommandTool: true}
	default:
		return agyPendingTranscriptTool{}
	}
}

func trackAgyChildInternalTaskLocked(slot *agyWatchedSubagent, taskID string, task agyPendingInternalTask) {
	if slot.pendingInternalTasks == nil {
		slot.pendingInternalTasks = make(map[string]agyPendingInternalTask)
	}
	slot.nextAnonTaskSeq++
	task.seq = slot.nextAnonTaskSeq
	cleanID := strings.TrimSpace(taskID)
	if cleanID == "" {
		task.anonymous = true
		kind := task.kind
		if kind == "" {
			kind = "async"
		}
		cleanID = fmt.Sprintf("__anon:%s:%d", kind, task.seq)
	}
	slot.pendingInternalTasks[cleanID] = task
}

func deleteOldestMatchingInternalTaskLocked(slot *agyWatchedSubagent, predicate func(agyPendingInternalTask) bool) bool {
	if len(slot.pendingInternalTasks) == 0 {
		return false
	}
	bestID := ""
	var bestSeq uint64
	for id, task := range slot.pendingInternalTasks {
		if !predicate(task) {
			continue
		}
		if bestID == "" || task.seq < bestSeq {
			bestID = id
			bestSeq = task.seq
		}
	}
	if bestID == "" {
		return false
	}
	delete(slot.pendingInternalTasks, bestID)
	return true
}

func matchesAgyInternalKillKind(taskKind, killKind string) bool {
	switch killKind {
	case "subagent":
		return taskKind == "subagent"
	case "task":
		return taskKind == "command" || taskKind == "schedule"
	default:
		return true
	}
}

func updateAgyChildPendingInternalAsyncLocked(
	slot *agyWatchedSubagent,
	pending agyPendingTranscriptTool,
	line *agyTranscriptLine,
	hasCompletedAt bool,
	body string,
) {
	switch {
	case pending.isInternalAsync:
		if pending.internalAsyncKind == "schedule" {
			cond := strings.TrimSpace(pending.timerCondition)
			task := agyPendingInternalTask{
				kind:           "schedule",
				recurring:      pending.recurring,
				remainingFires: pending.maxIterations,
			}
			if strings.EqualFold(cond, "any") {
				task.cancelOnAnyMessage = true
			} else if cond != "" && !strings.EqualFold(cond, "never") {
				task.cancelOnSender = cond
			}
			trackAgyChildInternalTaskLocked(slot, extractAgyChildBackgroundTaskID(body), task)
			return
		}
		refs := extractAllAgySubagentRefs(body)
		trackedCount := 0
		for i, ref := range refs {
			if cleanConv := strings.TrimSpace(ref.conversationID); cleanConv != "" {
				wName := ""
				if i < len(pending.workerNames) {
					wName = pending.workerNames[i]
				}
				trackAgyChildInternalTaskLocked(slot, cleanConv, agyPendingInternalTask{
					kind:       "subagent",
					workerName: wName,
				})
				trackedCount++
			}
		}
		if trackedCount == 0 {
			count := pending.asyncCount
			if count <= 0 {
				count = 1
			}
			for i := 0; i < count; i++ {
				wName := ""
				if i < len(pending.workerNames) {
					wName = pending.workerNames[i]
				}
				trackAgyChildInternalTaskLocked(slot, "", agyPendingInternalTask{
					kind:       "subagent",
					workerName: wName,
				})
			}
		}

	case pending.isCommandTool && isAgyChildCommandBackgroundedStep(line, hasCompletedAt, body):
		trackAgyChildInternalTaskLocked(slot, extractAgyChildBackgroundTaskID(body), agyPendingInternalTask{kind: "command"})

	case pending.isManageTaskStatus:
		if !isAgyManageTaskTerminalStatus(body) {
			return
		}
		targetID := strings.TrimSpace(pending.targetTaskID)
		if targetID == "" {
			targetID = extractAgyChildBackgroundTaskID(body)
		}
		if targetID != "" {
			if _, ok := slot.pendingInternalTasks[targetID]; ok {
				delete(slot.pendingInternalTasks, targetID)
				return
			}
		}
		deleteOldestMatchingInternalTaskLocked(slot, func(task agyPendingInternalTask) bool {
			return task.anonymous && matchesAgyInternalKillKind(task.kind, "task")
		})

	case pending.isManageTaskList:
		if isAgyManageTaskListEmpty(body) {
			for tid, task := range slot.pendingInternalTasks {
				if matchesAgyInternalKillKind(task.kind, "task") {
					delete(slot.pendingInternalTasks, tid)
				}
			}
		}

	case pending.isInternalKillAll:
		for tid, task := range slot.pendingInternalTasks {
			if matchesAgyInternalKillKind(task.kind, pending.killKind) {
				delete(slot.pendingInternalTasks, tid)
			}
		}

	case pending.isInternalKillCount > 0:
		// swarm(kill, name=worker) 支持按 workerName 精准或前缀匹配清理全部同组 worker。
		if pending.killWorkerName != "" {
			removedByName := false
			for tid, task := range slot.pendingInternalTasks {
				if task.kind == "subagent" &&
					(task.workerName == pending.killWorkerName || strings.HasPrefix(task.workerName, pending.killWorkerName+"-")) {
					delete(slot.pendingInternalTasks, tid)
					removedByName = true
				}
			}
			if removedByName {
				return
			}
		}

		targets := pending.killTargetIDs
		if len(targets) == 0 {
			if extracted := extractAgyChildBackgroundTaskID(body); extracted != "" {
				targets = []string{extracted}
			}
		}
		remaining := pending.isInternalKillCount
		for _, rawTarget := range targets {
			clean := strings.TrimSpace(rawTarget)
			if clean == "" {
				continue
			}
			if _, ok := slot.pendingInternalTasks[clean]; ok {
				delete(slot.pendingInternalTasks, clean)
				if remaining > 0 {
					remaining--
				}
			}
		}
		for remaining > 0 {
			if !deleteOldestMatchingInternalTaskLocked(slot, func(task agyPendingInternalTask) bool {
				return task.anonymous && matchesAgyInternalKillKind(task.kind, pending.killKind)
			}) {
				break
			}
			remaining--
		}
		// swarm(kill) 无精确 conversationId 且未命中 workerName 时，回退核销最早的同类型子代理条目。
		if remaining > 0 && pending.killKind == "subagent" && len(targets) == 0 {
			for remaining > 0 {
				if !deleteOldestMatchingInternalTaskLocked(slot, func(task agyPendingInternalTask) bool {
					return task.kind == "subagent"
				}) {
					break
				}
				remaining--
			}
		}
	}
}

func reconcileAgyChildPendingInternalAsyncOnSystemMessageLocked(
	slot *agyWatchedSubagent,
	sender string,
	body string,
	hasPayload bool,
	parentConvID string,
) {
	if len(slot.pendingInternalTasks) == 0 {
		return
	}
	if !hasPayload {
		deleteOldestMatchingInternalTaskLocked(slot, func(task agyPendingInternalTask) bool {
			return task.anonymous
		})
		return
	}
	cleanSender := strings.TrimSpace(sender)
	if strings.EqualFold(cleanSender, "system") && isAgySystemStopAllNotice(body) {
		clear(slot.pendingInternalTasks)
		return
	}
	matched := false
	if cleanSender != "" {
		if task, exists := slot.pendingInternalTasks[cleanSender]; exists {
			if task.recurring && task.remainingFires > 1 {
				task.remainingFires--
				slot.pendingInternalTasks[cleanSender] = task
			} else if !task.recurring || task.remainingFires == 1 {
				delete(slot.pendingInternalTasks, cleanSender)
			}
			matched = true
		}
		for tid, task := range slot.pendingInternalTasks {
			if task.cancelOnAnyMessage || (task.cancelOnSender != "" && task.cancelOnSender == cleanSender) {
				delete(slot.pendingInternalTasks, tid)
				matched = true
			}
		}
	}
	// 父会话发来的普通跟进消息（sender == parentConvID）不得误核销无关的匿名内部异步任务。
	isParentFollowup := cleanSender != "" && parentConvID != "" && cleanSender == parentConvID
	if !matched && !isParentFollowup {
		deleteOldestMatchingInternalTaskLocked(slot, func(task agyPendingInternalTask) bool {
			return task.anonymous
		})
	}
}

func isAgySystemStopAllNotice(body string) bool {
	lower := strings.ToLower(strings.TrimSpace(body))
	return strings.Contains(lower, "all your subagents and background tasks have been stopped")
}

func isAgyManageTaskListEmpty(body string) bool {
	lower := strings.ToLower(strings.TrimSpace(body))
	return strings.Contains(lower, "no running tasks") ||
		strings.Contains(lower, "no active tasks") ||
		strings.Contains(lower, "no background tasks") ||
		lower == "none" ||
		lower == "empty" ||
		lower == "[]"
}

func extractAgyChildBackgroundTaskID(body string) string {
	trimmed := strings.TrimSpace(body)
	if trimmed == "" {
		return ""
	}
	if obj := decodeJSONObject(trimmed); len(obj) > 0 {
		if id := readJSONStringField(obj,
			"taskId", "TaskId", "TaskID", "task_id",
			"backgroundTaskId", "background_task_id",
			"scheduleId", "schedule_id",
			"timerId", "timer_id",
			"id", "Id", "ID",
		); id != "" {
			return strings.TrimRight(id, ".,;)")
		}
	}
	header := extractAgyCommandEnvelopeHeader(trimmed)
	if m := agyChildTaskIDPattern.FindStringSubmatch(header); len(m) >= 2 {
		return strings.TrimRight(strings.TrimSpace(m[1]), ".,;)")
	}
	if m := agyManageTaskHeaderLineRE.FindStringSubmatch(header); len(m) >= 2 {
		return strings.TrimRight(strings.TrimSpace(m[1]), ".,;)")
	}
	if m := agyManageTaskActionReceiptRE.FindStringSubmatch(header); len(m) >= 2 {
		return strings.TrimRight(strings.TrimSpace(m[1]), ".,;)")
	}
	return ""
}

func isAgyStepTerminalStatus(status string) bool {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "done", "completed", "exited", "finished", "succeeded", "failed", "error", "cancelled", "canceled", "killed", "stopped":
		return true
	default:
		return false
	}
}

func isAgyManageTaskTerminalStatus(body string) bool {
	trimmed := strings.TrimSpace(body)
	if trimmed == "" {
		return false
	}
	if obj := decodeJSONObject(trimmed); len(obj) > 0 {
		if st := strings.ToLower(strings.TrimSpace(readJSONStringField(obj, "status", "state"))); st != "" {
			if st == "running" || st == "active" || st == "scheduled" || st == "pending" {
				return false
			}
			if isAgyStepTerminalStatus(st) {
				return true
			}
		}
		for _, k := range []string{"exitCode", "exit_code", "returnCode", "return_code"} {
			if _, ok := obj[k]; ok {
				return true
			}
		}
		return false
	}
	header := extractAgyCommandEnvelopeHeader(trimmed)
	if m := agyManageTaskStatusLineRE.FindStringSubmatch(header); len(m) >= 2 {
		word := strings.ToLower(strings.TrimSpace(m[1]))
		if word == "running" || word == "active" || word == "scheduled" || word == "pending" {
			return false
		}
		if isAgyStepTerminalStatus(word) {
			return true
		}
	}
	lowerHeader := strings.ToLower(header)
	return hasAgyCommandExitCue(lowerHeader) ||
		strings.Contains(lowerHeader, "was killed") ||
		strings.Contains(lowerHeader, "has been cancelled") ||
		strings.Contains(lowerHeader, "has been canceled") ||
		strings.Contains(lowerHeader, "task completed") ||
		strings.Contains(lowerHeader, "process finished") ||
		strings.Contains(lowerHeader, "has exited")
}

// extractAgyCommandEnvelopeHeader 逐行扫描并剥离 `Command output:` / `Task Description:` / `Log output:` / `Output:` 之后的载荷，
// 仅保留 Antigravity 工具自身的信封头（避免 `strings.ToLower` 字节偏移错位，且杜绝命令 stdout 或参数污染后台态判定）。
func extractAgyCommandEnvelopeHeader(body string) string {
	text := strings.ReplaceAll(strings.TrimSpace(body), "\r\n", "\n")
	if text == "" {
		return ""
	}
	lines := strings.Split(text, "\n")
	cut := len(lines)
	for i := 1; i < len(lines); i++ {
		trimmedLower := strings.ToLower(strings.TrimSpace(lines[i]))
		if strings.HasPrefix(trimmedLower, "command output:") ||
			strings.HasPrefix(trimmedLower, "task description:") ||
			strings.HasPrefix(trimmedLower, "log output:") ||
			strings.HasPrefix(trimmedLower, "output:") {
			cut = i
			break
		}
	}
	return strings.TrimSpace(strings.Join(lines[:cut], "\n"))
}

func hasCompletedAtHeaderLine(header string) bool {
	for _, line := range strings.Split(header, "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "Completed At:") {
			return true
		}
	}
	return false
}

func hasAgyCommandExitCue(lowerHeader string) bool {
	return strings.Contains(lowerHeader, "command exited") ||
		strings.Contains(lowerHeader, "process exited") ||
		strings.Contains(lowerHeader, "exited with") ||
		strings.Contains(lowerHeader, "exit code")
}

// isAgyChildCommandBackgroundedStep 基于结构化 transcript 字段与剥离 stdout 后的工具信封头判定子代理 `run_command` 是否真转后台：
//   - 存在明确退出码（`line.ExitCode != nil`）、`Completed At` 标记或头部退出声明（如 `Command exited with code 0.`）时一律判为同步完成；
//   - 结构体 `line.Status == "RUNNING"` 直接判为后台运行；
//   - JSON 载荷仅在非终态或同时具备显式 `taskId`/`backgroundTaskId` 时按结构化字段判定，防止 `curl`/`jq` 等同步 JSON 输出误判；
//   - 仅在无明确退出标记时检查工具信封头（绝不扫描 `Command output:` 后的任意命令标准输出）。
func isAgyChildCommandBackgroundedStep(line *agyTranscriptLine, hasCompletedAt bool, body string) bool {
	if line != nil && line.ExitCode != nil {
		return false
	}
	if line != nil && strings.EqualFold(strings.TrimSpace(line.Status), "RUNNING") {
		return true
	}
	if hasCompletedAt {
		return false
	}
	trimmed := strings.TrimSpace(body)
	if trimmed == "" {
		return false
	}
	if obj := decodeJSONObject(trimmed); len(obj) > 0 {
		for _, k := range []string{"exitCode", "exit_code", "returnCode", "return_code"} {
			if _, hasExit := obj[k]; hasExit {
				return false
			}
		}
		hasExplicitTaskID := readJSONStringField(obj, "taskId", "TaskId", "TaskID", "task_id", "backgroundTaskId", "background_task_id") != ""
		if line != nil && isAgyStepTerminalStatus(line.Status) && !hasExplicitTaskID {
			return false
		}
		if readJSONBoolField(obj, "background", "backgrounded", "running", "isRunning", "is_running", "async") {
			return true
		}
		st := strings.ToLower(strings.TrimSpace(readJSONStringField(obj, "status", "state")))
		return st == "running" || st == "background" || st == "started"
	}
	header := extractAgyCommandEnvelopeHeader(trimmed)
	lowerHeader := strings.ToLower(header)
	if hasAgyCommandExitCue(lowerHeader) || hasCompletedAtHeaderLine(header) {
		return false
	}
	return strings.Contains(lowerHeader, "tool is running as a background task") ||
		strings.Contains(lowerHeader, "running in the background") ||
		strings.Contains(lowerHeader, "moved to background") ||
		strings.Contains(lowerHeader, "backgrounded") ||
		(strings.Contains(lowerHeader, "background task") && (strings.Contains(lowerHeader, "task id") || strings.Contains(lowerHeader, "taskid")))
}

func readJSONBoolField(obj map[string]json.RawMessage, keys ...string) bool {
	for _, key := range keys {
		raw, ok := obj[key]
		if !ok {
			continue
		}
		var b bool
		if err := json.Unmarshal(raw, &b); err == nil {
			return b
		}
	}
	return false
}

// ==============================
// 私有 JSONL 缓冲拆行、URI 归一化与字段提取辅助
// ==============================

func splitBufferedJSONLLines(buf *[]byte, skipOversized *bool, chunk []byte) [][]byte {
	if len(chunk) == 0 {
		return nil
	}
	var lines [][]byte
	for len(chunk) > 0 {
		nlIdx := bytes.IndexByte(chunk, '\n')
		if *skipOversized {
			if nlIdx < 0 {
				return lines
			}
			chunk = chunk[nlIdx+1:]
			*skipOversized = false
			continue
		}
		if nlIdx < 0 {
			if len(*buf)+len(chunk) > maxAgyTranscriptLineBytes {
				*buf = nil
				*skipOversized = true
				return lines
			}
			*buf = append(*buf, chunk...)
			return lines
		}
		part := chunk[:nlIdx]
		chunk = chunk[nlIdx+1:]
		if len(*buf)+len(part) > maxAgyTranscriptLineBytes {
			*buf = nil
			continue
		}
		var full []byte
		if len(*buf) > 0 {
			full = append(*buf, part...)
			*buf = nil
		} else {
			full = part
		}
		trimmed := bytes.TrimSpace(full)
		if len(trimmed) > 0 {
			cp := make([]byte, len(trimmed))
			copy(cp, trimmed)
			lines = append(lines, cp)
		}
	}
	return lines
}

func extractAllAgySubagentRefs(raw string) []agySubagentRef {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil
	}
	var out []agySubagentRef
	seen := make(map[string]struct{})
	addRef := func(convID, logURI string) {
		c := strings.TrimSpace(convID)
		u := strings.TrimSpace(logURI)
		if c == "" && u == "" {
			return
		}
		key := c + "\x00" + u
		if _, dup := seen[key]; dup {
			return
		}
		seen[key] = struct{}{}
		out = append(out, agySubagentRef{conversationID: c, logURI: u})
	}

	// 1. 尝试扫描全部嵌入式 JSON 对象（例如 "Created the following subagent:\n{ ... }"），
	// 跳过前置非子代理 JSON 片段或普通文本，支持单输出含多个子代理对象。
	for searchFrom := 0; searchFrom < len(trimmed); {
		relIdx := strings.IndexByte(trimmed[searchFrom:], '{')
		if relIdx < 0 {
			break
		}
		absIdx := searchFrom + relIdx
		dec := json.NewDecoder(strings.NewReader(trimmed[absIdx:]))
		var rawObj map[string]json.RawMessage
		if err := dec.Decode(&rawObj); err != nil {
			searchFrom = absIdx + 1
			continue
		}
		c := readJSONStringField(rawObj,
			"conversationId", "conversation_id",
			"subagentId", "subagent_id",
			"agentId", "agent_id",
			"sessionId", "session_id",
		)
		u := readJSONStringField(rawObj, "logAbsoluteUri", "log_absolute_uri", "transcriptUri", "transcript_uri")
		addRef(c, u)
		consumed := int(dec.InputOffset())
		if consumed <= 0 {
			consumed = 1
		}
		searchFrom = absIdx + consumed
	}
	if len(out) > 0 {
		return out
	}

	// 2. 回退文本正则提取 conversationId 与 logAbsoluteUri / file://...transcript.jsonl。
	convMatches := agySubagentConvIDPattern.FindAllStringSubmatch(trimmed, -1)
	uriMatches := agyLogURIPattern.FindAllStringSubmatch(trimmed, -1)
	if len(uriMatches) == 0 {
		for _, m := range agyFileURIInlinePattern.FindAllString(trimmed, -1) {
			uriMatches = append(uriMatches, []string{m, m})
		}
	}
	maxLen := len(convMatches)
	if len(uriMatches) > maxLen {
		maxLen = len(uriMatches)
	}
	for i := 0; i < maxLen; i++ {
		var c, u string
		if i < len(convMatches) && len(convMatches[i]) >= 2 {
			c = convMatches[i][1]
		}
		if i < len(uriMatches) && len(uriMatches[i]) >= 2 {
			u = uriMatches[i][1]
		}
		addRef(c, u)
	}
	return out
}

func parseAgyFileURIPath(raw string) string {
	s := strings.TrimSpace(raw)
	s = strings.Trim(s, "`\"'()[]<>")
	s = strings.TrimRight(s, ".,;:!?)")
	if s == "" {
		return ""
	}
	lower := strings.ToLower(s)
	if strings.HasPrefix(lower, "file://") {
		rest := s[len("file://"):]
		if strings.HasPrefix(strings.ToLower(rest), "localhost/") {
			rest = rest[len("localhost"):]
		} else if !strings.HasPrefix(rest, "/") {
			// 拒绝指向非本地主机的 UNC file://host/share 路径，遵循 SafeFileTailer 安全基线。
			return ""
		}
		if unescaped, err := url.PathUnescape(rest); err == nil {
			rest = unescaped
		}
		if runtime.GOOS == "windows" && len(rest) >= 3 && rest[0] == '/' && rest[2] == ':' {
			rest = rest[1:]
		}
		s = rest
	}
	if !filepath.IsAbs(s) {
		return ""
	}
	return filepath.Clean(s)
}

func isSafeAgyConversationID(id string) bool {
	trimmed := strings.TrimSpace(id)
	if trimmed == "" || len(trimmed) > 128 || trimmed == "." || trimmed == ".." {
		return false
	}
	for _, r := range trimmed {
		isAlpha := (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z')
		isDigit := r >= '0' && r <= '9'
		if !isAlpha && !isDigit && r != '-' && r != '_' && r != '.' {
			return false
		}
	}
	return true
}

func extractConvIDFromTranscriptPath(p string) string {
	clean := filepath.ToSlash(filepath.Clean(p))
	const marker = "/.system_generated/logs/"
	idx := strings.Index(clean, marker)
	if idx <= 0 {
		return ""
	}
	parent := clean[:idx]
	base := filepath.Base(parent)
	if isSafeAgyConversationID(base) {
		return base
	}
	return ""
}

func normalizeAgyTranscriptToolArgs(args map[string]json.RawMessage, isCompact bool) string {
	if len(args) == 0 {
		return "{}"
	}
	// 探测紧凑版 transcript.jsonl 的双重编码风格（字符串值被额外引号包裹，如 "\"/path\"" 或截断的 "\"Prompt...\n<truncated N bytes>"）。
	compactEncoded := isCompact
	if !compactEncoded {
		for _, raw := range args {
			var s string
			if err := json.Unmarshal(raw, &s); err == nil {
				if (len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' && json.Valid([]byte(s))) || isTruncatedCompactDoubleEncodedString(s) {
					compactEncoded = true
					break
				}
			}
		}
	}

	normalized := make(map[string]json.RawMessage, len(args))
	for k, raw := range args {
		if !compactEncoded {
			normalized[k] = raw
			continue
		}
		var s string
		if err := json.Unmarshal(raw, &s); err == nil {
			trimmed := strings.TrimSpace(s)
			if len(trimmed) > 0 && json.Valid([]byte(trimmed)) {
				switch trimmed[0] {
				case '"', '{', '[', 't', 'f', 'n', '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
					normalized[k] = json.RawMessage(trimmed)
					continue
				}
			}
			if recovered, ok := recoverTruncatedCompactDoubleEncodedString(s); ok {
				normalized[k] = recovered
				continue
			}
		}
		normalized[k] = raw
	}
	encoded, err := json.Marshal(normalized)
	if err != nil {
		return "{}"
	}
	return string(encoded)
}

func isTruncatedCompactDoubleEncodedString(s string) bool {
	trimmed := strings.TrimSpace(s)
	return len(trimmed) > 1 && trimmed[0] == '"' && strings.Contains(trimmed, "<truncated ") && agyCompactTruncatedSuffixRE.MatchString(trimmed)
}

func recoverTruncatedCompactDoubleEncodedString(s string) (json.RawMessage, bool) {
	trimmed := strings.TrimSpace(s)
	if !isTruncatedCompactDoubleEncodedString(trimmed) {
		return nil, false
	}
	loc := agyCompactTruncatedSuffixRE.FindStringIndex(trimmed)
	if len(loc) != 2 || loc[0] < 1 {
		return nil, false
	}
	prefix := trimmed[1:loc[0]]
	decoded := unescapeTruncatedJSONStringBody(prefix)
	marshaled, err := json.Marshal(strings.ToValidUTF8(decoded, ""))
	if err != nil {
		return nil, false
	}
	return json.RawMessage(marshaled), true
}

func unescapeTruncatedJSONStringBody(prefix string) string {
	var unescaped string
	if err := json.Unmarshal([]byte(`"`+prefix+`"`), &unescaped); err == nil {
		return unescaped
	}
	// 处理截断恰好落在转义序列中间（如末尾悬空 `\` 或未满 4 位的 `\u12`）的边界场景。
	for trim := 1; trim <= 6 && trim <= len(prefix); trim++ {
		cand := prefix[:len(prefix)-trim]
		if err := json.Unmarshal([]byte(`"`+cand+`"`), &unescaped); err == nil {
			return unescaped
		}
	}
	return prefix
}

func parseAgyTranscriptTimestampMs(raw string) int64 {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return 0
	}
	if t, err := time.Parse(time.RFC3339Nano, trimmed); err == nil {
		return t.UnixMilli()
	}
	if t, err := time.Parse(time.RFC3339, trimmed); err == nil {
		return t.UnixMilli()
	}
	return 0
}

func parseAgyGenericStepContent(raw string) (body string, durationMs int64, hasCompletedAt bool) {
	text := strings.ReplaceAll(raw, "\r\n", "\n")
	lines := strings.Split(text, "\n")
	var createdAt, completedAt time.Time
	idx := 0
	for idx < len(lines) && idx < 4 {
		line := strings.TrimSpace(lines[idx])
		if line == "" && idx == 0 {
			idx++
			continue
		}
		if rest, ok := strings.CutPrefix(line, "Created At:"); ok {
			if t, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(rest)); err == nil {
				createdAt = t
			}
			idx++
			continue
		}
		if rest, ok := strings.CutPrefix(line, "Completed At:"); ok {
			hasCompletedAt = true
			if t, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(rest)); err == nil {
				completedAt = t
			}
			idx++
			continue
		}
		break
	}
	if !createdAt.IsZero() && !completedAt.IsZero() && !completedAt.Before(createdAt) {
		durationMs = completedAt.Sub(createdAt).Milliseconds()
	}
	body = strings.TrimSpace(strings.Join(lines[idx:], "\n"))
	return body, durationMs, hasCompletedAt
}

type agySystemMessagePayload struct {
	sender  string
	content string
}

func extractAllAgySystemMessagePayloads(raw string) []agySystemMessagePayload {
	matches := agySystemMessagePattern.FindAllStringSubmatch(raw, -1)
	if len(matches) == 0 {
		return nil
	}
	out := make([]agySystemMessagePayload, 0, len(matches))
	for _, m := range matches {
		if len(m) < 2 {
			continue
		}
		inner := strings.TrimSpace(m[1])
		hm := agyMessageHeaderPattern.FindStringSubmatch(inner)
		if len(hm) < 3 {
			continue
		}
		out = append(out, agySystemMessagePayload{
			sender:  strings.TrimSpace(hm[1]),
			content: strings.TrimSpace(hm[2]),
		})
	}
	return out
}

func extractAgySystemMessagePayload(raw string) (sender string, content string, ok bool) {
	payloads := extractAllAgySystemMessagePayloads(raw)
	if len(payloads) == 0 {
		return "", "", false
	}
	return payloads[0].sender, payloads[0].content, true
}

func extractAllAgySystemMessageSenders(raw string) []string {
	matches := agySystemMessagePattern.FindAllStringSubmatch(raw, -1)
	if len(matches) == 0 {
		return nil
	}
	var out []string
	for _, m := range matches {
		if len(m) < 2 {
			continue
		}
		inner := strings.TrimSpace(m[1])
		hm := agyMessageHeaderPattern.FindStringSubmatch(inner)
		if len(hm) < 3 {
			continue
		}
		out = appendUniqueString(out, hm[1])
	}
	return out
}

func truncateUTF8WithMarker(s string, maxBytes int) string {
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return strings.TrimRight(s[:cut], "\n") + "\n… (output truncated)"
}

func appendUniqueString(slice []string, item string) []string {
	clean := strings.TrimSpace(item)
	if clean == "" {
		return slice
	}
	for _, existing := range slice {
		if existing == clean {
			return slice
		}
	}
	return append(slice, clean)
}

func effectiveAgyAllowedLogRoots(explicit []string, workspaceRoot, effectiveCWD string) []string {
	if len(explicit) > 0 {
		return explicit
	}
	var out []string
	if clean := strings.TrimSpace(utility.FirstNonBlank(workspaceRoot, effectiveCWD)); clean != "" {
		out = append(out, clean)
	}
	return out
}
