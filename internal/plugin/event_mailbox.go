package plugin

import (
	"strings"
	"sync"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"google.golang.org/protobuf/proto"
)

// ==============================
// 私有单插件有界事件邮箱（独立游标 + 高频合并 + Gap 恢复）
// ==============================

const (
	pluginMailboxMaxPending = 128 // 单个插件待派发有界队列上限
	pluginMailboxMaxHistory = 256 // 单个插件可用于 resume_after_cursor 补发的环形历史上限
)

type pluginEventMailbox struct {
	mu sync.Mutex

	pluginID      string
	workspaceRoot string
	auth          *PluginSessionAuth
	domains       map[string]struct{}
	watchSubIDs   map[string]string // projectID -> 订阅 events:workspace 时宿主生成的 plugin-runtime:* 订阅 ID
	nextCursor    uint64            // 该插件专属单调游标（与全局 notice_id 严格隔离）
	lastDelivered uint64
	droppedCount  uint64
	gapDetected   bool
	gapReason     string
	pending       []*pluginv1.PluginEventEnvelope
	history       []*pluginv1.PluginEventEnvelope
	notifyCh      chan struct{} // 长度 1 的唤醒通道，驱动非重入异步派发协程
	closed        bool
}

func newPluginEventMailbox(pluginID, workspaceRoot string) *pluginEventMailbox {
	return &pluginEventMailbox{
		pluginID:      pluginID,
		workspaceRoot: workspaceRoot,
		domains:       make(map[string]struct{}),
		watchSubIDs:   make(map[string]string),
		notifyCh:      make(chan struct{}, 1),
	}
}

// setSubscription 更新订阅事件域并依据 resumeAfterCursor 计算 Gap 恢复状态与待补发事件。
func (m *pluginEventMailbox) setSubscription(auth *PluginSessionAuth, domains []string, resumeAfterCursor uint64) *pluginv1.PluginStreamRecoveryInfo {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.auth = auth
	m.domains = make(map[string]struct{}, len(domains))
	for _, d := range domains {
		m.domains[d] = struct{}{}
	}

	recovery := m.recoveryLocked()
	if resumeAfterCursor > 0 {
		earliest := m.earliestHistoryCursorLocked()
		if resumeAfterCursor < m.nextCursor {
			if earliest == 0 || resumeAfterCursor+1 < earliest {
				m.gapDetected = true
				m.gapReason = "requested resume_after_cursor predates retained mailbox window"
				recovery = m.recoveryLocked()
			} else {
				// 将历史中 cursor > resumeAfterCursor 的未确认事件重新压回待派发队列。
				var replay []*pluginv1.PluginEventEnvelope
				for _, ev := range m.history {
					if ev.GetCursor() > resumeAfterCursor {
						replay = append(replay, cloneEventEnvelope(ev))
					}
				}
				if len(replay) > 0 {
					m.pending = replay
					m.signalNotifyLocked()
				}
			}
		}
	}
	return recovery
}

// enqueue 向插件邮箱投递一条已通过作用域与脱敏过滤的事件，执行高频合并与有界淘汰。
func (m *pluginEventMailbox) enqueue(ev *pluginv1.PluginEventEnvelope) bool {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.closed || len(m.domains) == 0 {
		return false
	}
	if _, subscribed := m.domains[ev.GetDomain()]; !subscribed {
		return false
	}
	// origin_plugin_id 防自触发回路保护。
	if origin := strings.TrimSpace(ev.GetOriginPluginId()); origin != "" && origin == m.pluginID {
		return false
	}

	m.nextCursor++
	assigned := cloneEventEnvelope(ev)
	assigned.Cursor = m.nextCursor

	// 写入环形历史窗口（供 resume_after_cursor 协商）。
	if len(m.history) >= pluginMailboxMaxHistory {
		copy(m.history, m.history[1:])
		m.history[len(m.history)-1] = cloneEventEnvelope(assigned)
	} else {
		m.history = append(m.history, cloneEventEnvelope(assigned))
	}

	// 高频状态事件合并：队列中已存在同 (domain, event_type, session_id, mount_id) 时就地替换为最新快照。
	if isCoalesceableDomain(assigned.GetDomain()) {
		for i := len(m.pending) - 1; i >= 0; i-- {
			prev := m.pending[i]
			if prev.GetDomain() == assigned.GetDomain() &&
				prev.GetEventType() == assigned.GetEventType() &&
				prev.GetSessionId() == assigned.GetSessionId() &&
				prev.GetMountId() == assigned.GetMountId() {
				m.pending[i] = assigned
				m.signalNotifyLocked()
				return true
			}
		}
	}

	// 有界队列溢出淘汰最旧项并记录 Gap。
	if len(m.pending) >= pluginMailboxMaxPending {
		copy(m.pending, m.pending[1:])
		m.pending[len(m.pending)-1] = assigned
		m.droppedCount++
		m.gapDetected = true
		m.gapReason = "plugin event mailbox overflow; oldest events coalesced or dropped"
	} else {
		m.pending = append(m.pending, assigned)
	}

	m.signalNotifyLocked()
	return true
}

// drainBatch 取出当前待派发的一批事件（最多 maxItems 条）与当前恢复状态快照。
func (m *pluginEventMailbox) drainBatch(maxItems int) (*PluginSessionAuth, []*pluginv1.PluginEventEnvelope, *pluginv1.PluginStreamRecoveryInfo) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.closed || len(m.pending) == 0 {
		return m.auth, nil, nil
	}
	n := len(m.pending)
	if maxItems > 0 && n > maxItems {
		n = maxItems
	}
	batch := make([]*pluginv1.PluginEventEnvelope, n)
	copy(batch, m.pending[:n])
	m.pending = append([]*pluginv1.PluginEventEnvelope(nil), m.pending[n:]...)
	if len(m.pending) > 0 {
		m.signalNotifyLocked()
	}
	rec := m.recoveryLocked()
	// 随批次派发后清零瞬态 gap 标记，等待下一次缺口再触发。
	m.gapDetected = false
	m.gapReason = ""
	return m.auth, batch, rec
}

func (m *pluginEventMailbox) ack(cursor uint64) {
	m.mu.Lock()
	if cursor > m.lastDelivered {
		m.lastDelivered = cursor
	}
	m.mu.Unlock()
}

func (m *pluginEventMailbox) stateSnapshot() (domains []string, lastDelivered uint64, queued uint32, recovery *pluginv1.PluginStreamRecoveryInfo) {
	m.mu.Lock()
	defer m.mu.Unlock()

	domains = make([]string, 0, len(m.domains))
	for d := range m.domains {
		domains = append(domains, d)
	}
	return domains, m.lastDelivered, uint32(len(m.pending)), m.recoveryLocked()
}

func (m *pluginEventMailbox) clearAndRevoke() (prevWatchSubIDs []string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	for _, id := range m.watchSubIDs {
		if id != "" {
			prevWatchSubIDs = append(prevWatchSubIDs, id)
		}
	}
	m.watchSubIDs = make(map[string]string)
	m.domains = make(map[string]struct{})
	m.pending = nil
	m.history = nil
	m.gapDetected = false
	m.gapReason = ""
	return prevWatchSubIDs
}

func (m *pluginEventMailbox) close() (prevWatchSubIDs []string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.closed = true
	for _, id := range m.watchSubIDs {
		if id != "" {
			prevWatchSubIDs = append(prevWatchSubIDs, id)
		}
	}
	m.watchSubIDs = make(map[string]string)
	m.domains = make(map[string]struct{})
	m.pending = nil
	m.history = nil
	return prevWatchSubIDs
}

func (m *pluginEventMailbox) earliestHistoryCursorLocked() uint64 {
	if len(m.history) == 0 {
		return 0
	}
	return m.history[0].GetCursor()
}

func (m *pluginEventMailbox) recoveryLocked() *pluginv1.PluginStreamRecoveryInfo {
	return &pluginv1.PluginStreamRecoveryInfo{
		GapDetected:             m.gapDetected,
		DroppedCount:            m.droppedCount,
		EarliestAvailableCursor: m.earliestHistoryCursorLocked(),
		LatestCursor:            m.nextCursor,
		Reason:                  m.gapReason,
	}
}

func (m *pluginEventMailbox) signalNotifyLocked() {
	select {
	case m.notifyCh <- struct{}{}:
	default:
	}
}

func isCoalesceableDomain(domain string) bool {
	switch domain {
	case "events:runtime", "events:workspace", "events:usage", "events:quota", "events:catalog":
		return true
	default:
		return false
	}
}

func cloneEventEnvelope(ev *pluginv1.PluginEventEnvelope) *pluginv1.PluginEventEnvelope {
	if ev == nil {
		return nil
	}
	return proto.Clone(ev).(*pluginv1.PluginEventEnvelope)
}
