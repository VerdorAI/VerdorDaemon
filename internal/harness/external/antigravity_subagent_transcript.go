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
	agyLogURIPattern              = regexp.MustCompile(`(?i)(?:logAbsoluteUri|log_absolute_uri)\s*[:=]\s*["']?([^"'\s\r\n},]+)["']?`)
	agyFileURIInlinePattern       = regexp.MustCompile(`file://[^\s"'` + "`" + `<>)\]}]+transcript(?:_full)?\.jsonl`)
	agySystemMessagePattern       = regexp.MustCompile(`(?s)<SYSTEM_MESSAGE>\s*(\[Message\]\s+.*?)\s*</SYSTEM_MESSAGE>`)
	agyMessageHeaderPattern       = regexp.MustCompile(`(?s)^\[Message\]\s+[^\r\n]*?\bsender=([^\s\r\n]+)[^\r\n]*?\bcontent=(.*)$`)
	agyCompactTruncatedSuffixRE   = regexp.MustCompile(`(?:\r?\n)?<truncated \d+ bytes>$`)
	agyTranscriptLineTooLong      = errors.New("agy transcript line exceeds max buffer")
)

type agyPendingTranscriptTool struct {
	toolCallID          string
	toolName            string
	startedAtMs         int64
	skipResult          bool
	isInternalAsync     bool
	isCommandTool       bool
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
	pendingInternalAsync int
	lastStepObservedAt   time.Time
	lastReactivatedAt    time.Time
	parentNotifiedAt     time.Time
}

func (s *agyWatchedSubagent) isWatched() bool {
	return s != nil && (s.watchState == agyWatchRunning || s.watchState == agyWatchIdleWarm)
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
				subagentID:        subID,
				parentToolCallID:  strings.TrimSpace(spec.ParentToolCallID),
				kind:              spec.Kind,
				title:             strings.TrimSpace(spec.Title),
				prompt:            strings.TrimSpace(spec.Description),
				workerName:        strings.TrimSpace(spec.WorkerName),
				conversationID:    strings.TrimSpace(spec.ConversationID),
				startedAtMs:       nowMs,
				watchState:        agyWatchRunning,
				lastStepIndex:     -1,
				lastReactivatedAt: now,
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
				cur.watchState = agyWatchRunning
				cur.lastReactivatedAt = now
				cur.parentNotifiedAt = time.Time{}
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
	slot.watchState = agyWatchRunning
	slot.lastReactivatedAt = b.now()
	slot.parentNotifiedAt = time.Time{}
	slot.lastStepObservedAt = time.Time{}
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
	needDiscovery := b.hasUnresolvedActiveLocked()
	b.mu.Unlock()

	if needDiscovery {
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
	if b.closed || !b.hasUnresolvedActiveLocked() {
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
		}
		b.parentOffset = nextOffset
		lines = splitBufferedJSONLLines(&b.parentLineBuf, &b.parentSkipOversized, data)
		b.mu.Unlock()

		for _, rawLine := range lines {
			b.consumeParentTranscriptLineHeld(rawLine, parentIsCompact, earliestStartMs)
		}

		reqOffset = nextOffset
		if int64(len(data)) < maxAgyTranscriptReadChunkBytes {
			return
		}
	}
}

func (b *agySubagentTranscriptBridge) consumeParentTranscriptLineHeld(rawLine []byte, isCompact bool, earliestStartMs int64) {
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
			}
			queued = append(queued, call)
		}
		b.mu.Lock()
		b.parentPendingCalls = append(b.parentPendingCalls, queued...)
		b.mu.Unlock()

	case "GENERIC":
		var pending agyParentPendingSubagentCall
		b.mu.Lock()
		if len(b.parentPendingCalls) > 0 {
			pending = b.parentPendingCalls[0]
			b.parentPendingCalls = b.parentPendingCalls[1:]
		}
		b.mu.Unlock()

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
	}
}

func (b *agySubagentTranscriptBridge) drainSingleSubagentHeld(subID string, forceDrain bool) {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	slot := b.entries[subID]
	if slot == nil || (!forceDrain && !slot.isWatched()) {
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
		if slot == nil {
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
			reactivatedRunning  bool
			stateChangeCallback func(subagentID, newState, idleReason string, nowMs int64)
		)
		b.mu.Lock()
		if b.closed {
			b.mu.Unlock()
			return
		}
		cur := b.entries[subID]
		if cur == nil || cur.transcriptPath != path || cur.offset != reqOffset {
			b.mu.Unlock()
			return
		}
		if nextOffset < reqOffset {
			cur.lineBuf = nil
			cur.skipOversized = false
		}
		cur.offset = nextOffset
		lines := splitBufferedJSONLLines(&cur.lineBuf, &cur.skipOversized, data)
		parsedAnyStep := false
		for _, rawLine := range lines {
			evs, parsed := parseChildTranscriptLineWithStepLocked(cur, rawLine, parentConvID)
			if parsed {
				parsedAnyStep = true
			}
			outEvents = append(outEvents, evs...)
		}
		if parsedAnyStep {
			cur.lastStepObservedAt = now
			if cur.watchState == agyWatchIdleWarm && !forceDrain {
				cur.watchState = agyWatchRunning
				cur.lastReactivatedAt = now
				cur.parentNotifiedAt = time.Time{}
				reactivatedRunning = true
				stateChangeCallback = b.onStateChange
			}
		}
		b.mu.Unlock()

		// 热观察复燃回 running 时严格先发 SubagentUpdated(running)，再按序发射新步骤事件。
		if reactivatedRunning && stateChangeCallback != nil {
			stateChangeCallback(subID, "running", "", now.UnixMilli())
		}
		if b.emitFn != nil {
			for _, ev := range outEvents {
				b.emitFn(ev)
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
			len(cur.pendingTools) == 0 && cur.pendingInternalAsync == 0 && !cur.lastStepObservedAt.IsZero() {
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
	evs, _ := parseChildTranscriptLineWithStepLocked(slot, rawLine, parentConvID)
	return evs
}

func parseChildTranscriptLineWithStepLocked(slot *agyWatchedSubagent, rawLine []byte, parentConvID string) ([]contracts.CanonicalEvent, bool) {
	var line agyTranscriptLine
	if err := json.Unmarshal(rawLine, &line); err != nil {
		return nil, false
	}
	if line.StepIndex <= slot.lastStepIndex {
		return nil, false
	}
	slot.lastStepIndex = line.StepIndex

	stepTsMs := parseAgyTranscriptTimestampMs(line.CreatedAt)
	if stepTsMs == 0 {
		stepTsMs = time.Now().UnixMilli()
	}

	var events []contracts.CanonicalEvent
	switch strings.ToUpper(strings.TrimSpace(line.Type)) {
	case "PLANNER_RESPONSE":
		slot.pendingTools = nil
		if cleanModel := runtimesnapshot.NormalizeSubagentModel(line.Model); cleanModel != "" && cleanModel != slot.observedModel {
			slot.observedModel = cleanModel
			events = append(events, contracts.CanonicalEvent{
				Kind:                contracts.CanonicalEventSubagentUpdated,
				SubagentID:          slot.subagentID,
				ParentToolCallID:    slot.parentToolCallID,
				RecognitionTier:     "heuristic",
				SubagentTitle:       slot.title,
				SubagentDescription: slot.prompt,
				SubagentModel:       cleanModel,
				SubagentState:       "running",
				TimestampUnixMs:     stepTsMs,
			})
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
			isInternalAsync, isCommandTool, isKillAll, killCount := classifyAgyChildToolAsyncNature(normName, argsJSON)
			slot.pendingTools = append(slot.pendingTools, agyPendingTranscriptTool{
				toolCallID:          tcID,
				toolName:            toolName,
				startedAtMs:         stepTsMs,
				isInternalAsync:     isInternalAsync,
				isCommandTool:       isCommandTool,
				isInternalKillAll:   isKillAll,
				isInternalKillCount: killCount,
			})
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
			return nil, true
		}
		tcID := pending.toolCallID
		toolName := pending.toolName
		if !hasPending || tcID == "" {
			tcID = fmt.Sprintf("agy-step-%d-generic", line.StepIndex)
			toolName = "tool"
		}
		body, durMs := parseAgyGenericStepContent(line.Content)
		if durMs <= 0 && hasPending && pending.startedAtMs > 0 && stepTsMs > pending.startedAtMs {
			durMs = stepTsMs - pending.startedAtMs
		}
		isErr := strings.EqualFold(strings.TrimSpace(line.Status), "ERROR") ||
			(line.ExitCode != nil && *line.ExitCode != 0)
		if !isErr && hasPending {
			if pending.isInternalAsync {
				slot.pendingInternalAsync++
			} else if pending.isCommandTool && isAgyChildCommandBackgroundedOutput(body) {
				slot.pendingInternalAsync++
			} else if pending.isInternalKillAll {
				slot.pendingInternalAsync = 0
			} else if pending.isInternalKillCount > 0 {
				if slot.pendingInternalAsync <= pending.isInternalKillCount {
					slot.pendingInternalAsync = 0
				} else {
					slot.pendingInternalAsync -= pending.isInternalKillCount
				}
			}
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
			return nil, true
		}
		// 任意后续 SYSTEM_MESSAGE（含内部定时器唤醒或后台命令完成通知）均消费一层挂起的内部异步等待计数。
		if slot.pendingInternalAsync > 0 {
			slot.pendingInternalAsync--
		}
		sender, body, ok := extractAgySystemMessagePayload(line.Content)
		if !ok || strings.TrimSpace(body) == "" {
			return nil, true
		}
		// 仅透出具备合法会话 ID 的父会话或同级代理发来的跟进消息，过滤带 `/task-*` 等后缀的内部后台命令/定时通知。
		if sender == "" || !isSafeAgyConversationID(sender) {
			return nil, true
		}
		events = append(events, contracts.CanonicalEvent{
			Kind:                contracts.CanonicalEventSubagentMessage,
			ItemID:              fmt.Sprintf("agy-step-%d-in", line.StepIndex),
			RecipientSubagentID: slot.subagentID,
			TextDelta:           strings.TrimSpace(body),
			IsMessageChunk:      false,
			TimestampUnixMs:     stepTsMs,
		})
	}
	return events, true
}

func classifyAgyChildToolAsyncNature(normName, argsJSON string) (isInternalAsync bool, isCommandTool bool, isKillAll bool, killCount int) {
	switch normName {
	case "schedule":
		obj := decodeJSONObject(argsJSON)
		if len(obj) > 0 && readJSONBoolField(obj, "IsDaemon", "is_daemon", "isDaemon") {
			return false, false, false, 0
		}
		return true, false, false, 0
	case "invoke_subagent":
		return true, false, false, 0
	case "swarm":
		obj := decodeJSONObject(argsJSON)
		act := strings.ToLower(strings.TrimSpace(readJSONStringField(obj, "action", "Action")))
		if act == "add" {
			return true, false, false, 0
		}
		if act == "kill" {
			return false, false, false, 1
		}
		return false, false, false, 0
	case "manage_task":
		obj := decodeJSONObject(argsJSON)
		if strings.EqualFold(strings.TrimSpace(readJSONStringField(obj, "Action", "action")), "kill") {
			return false, false, false, 1
		}
		return false, false, false, 0
	case "manage_subagents":
		obj := decodeJSONObject(argsJSON)
		act := strings.ToLower(strings.TrimSpace(readJSONStringField(obj, "Action", "action")))
		if act == "kill_all" {
			return false, false, true, 0
		}
		if act == "kill" {
			ids := readJSONStringSliceField(obj, "ConversationIds", "conversation_ids", "conversationIds")
			if len(ids) > 0 {
				return false, false, false, len(ids)
			}
			return false, false, false, 1
		}
		return false, false, false, 0
	case "run_command", "bash", "shell", "execute_command", "exec_command":
		return false, true, false, 0
	default:
		return false, false, false, 0
	}
}

func isAgyChildCommandBackgroundedOutput(body string) bool {
	lower := strings.ToLower(strings.TrimSpace(body))
	if lower == "" {
		return false
	}
	return strings.Contains(lower, "running in the background") ||
		strings.Contains(lower, "background task") ||
		strings.Contains(lower, "backgrounded") ||
		(strings.Contains(lower, "taskid") && !strings.Contains(lower, "exit code"))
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

func parseAgyGenericStepContent(raw string) (body string, durationMs int64) {
	text := strings.ReplaceAll(raw, "\r\n", "\n")
	lines := strings.Split(text, "\n")
	var createdAt, completedAt time.Time
	idx := 0
	for idx < len(lines) && idx < 3 {
		line := strings.TrimSpace(lines[idx])
		if rest, ok := strings.CutPrefix(line, "Created At:"); ok {
			if t, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(rest)); err == nil {
				createdAt = t
			}
			idx++
			continue
		}
		if rest, ok := strings.CutPrefix(line, "Completed At:"); ok {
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
	return body, durationMs
}

func extractAgySystemMessagePayload(raw string) (sender string, content string, ok bool) {
	matches := agySystemMessagePattern.FindAllStringSubmatch(raw, -1)
	for _, m := range matches {
		if len(m) < 2 {
			continue
		}
		inner := strings.TrimSpace(m[1])
		hm := agyMessageHeaderPattern.FindStringSubmatch(inner)
		if len(hm) < 3 {
			continue
		}
		return strings.TrimSpace(hm[1]), strings.TrimSpace(hm[2]), true
	}
	return "", "", false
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
