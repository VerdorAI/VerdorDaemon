package artifact

import (
	"sort"
	"strings"
	"sync"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// ==============================
// Turn 级局部占用锁（held）与 5 分钟心跳惰性过期（design/0071 §2.2）
// ==============================

// DefaultHoldTTL 是无写入心跳时 Turn 级局部占用锁的惰性自动过期时长。
const DefaultHoldTTL = 5 * time.Minute

type holdRecord struct {
	artifactID    string
	projectID     string
	sessionID     string
	turnID        string
	pieces        []string
	updatedUnixMs int64
	lastHeartbeat time.Time
}

type holdSnapshot struct {
	state     *corev1.ArtifactHoldState
	projectID string
}

func (h *holdRecord) toProto() *corev1.ArtifactHoldState {
	if h == nil {
		return nil
	}
	piecesCopy := append([]string(nil), h.pieces...)
	return &corev1.ArtifactHoldState{
		ArtifactId:    h.artifactID,
		SessionId:     h.sessionID,
		TurnId:        h.turnID,
		Pieces:        piecesCopy,
		UpdatedUnixMs: h.updatedUnixMs,
	}
}

func (h *holdRecord) toSnapshot() *holdSnapshot {
	if h == nil {
		return nil
	}
	return &holdSnapshot{
		state:     h.toProto(),
		projectID: h.projectID,
	}
}

type turnLockManager struct {
	mu    sync.Mutex
	ttl   time.Duration
	now   func() time.Time
	holds map[string]*holdRecord // key: artifactID
}

func newTurnLockManager(ttl time.Duration, clock func() time.Time) *turnLockManager {
	if ttl <= 0 {
		ttl = DefaultHoldTTL
	}
	if clock == nil {
		clock = time.Now
	}
	return &turnLockManager{
		ttl:   ttl,
		now:   clock,
		holds: make(map[string]*holdRecord),
	}
}

// Acquire 为运行中的回合登记或续期指定产物的局部占用锁；turnID 为空时不挂锁以免产生悬挂锁。
func (m *turnLockManager) Acquire(artifactID, projectID, sessionID, turnID string, pieces []string) (*holdSnapshot, []*holdSnapshot) {
	artID := strings.TrimSpace(artifactID)
	projID := strings.TrimSpace(projectID)
	sid := strings.TrimSpace(sessionID)
	tid := strings.TrimSpace(turnID)
	if artID == "" || sid == "" || tid == "" {
		return nil, nil
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	now := m.now()
	expired := m.sweepExpiredLocked(now)

	normPieces := normalizeHoldPieces(pieces)
	if existing, ok := m.holds[artID]; ok && existing.sessionID == sid && existing.turnID == tid {
		existing.pieces = mergeHoldPieces(existing.pieces, normPieces)
		if existing.projectID == "" && projID != "" {
			existing.projectID = projID
		}
		existing.lastHeartbeat = now
		existing.updatedUnixMs = now.UnixMilli()
		return existing.toSnapshot(), expired
	}

	rec := &holdRecord{
		artifactID:    artID,
		projectID:     projID,
		sessionID:     sid,
		turnID:        tid,
		pieces:        normPieces,
		updatedUnixMs: now.UnixMilli(),
		lastHeartbeat: now,
	}
	m.holds[artID] = rec
	return rec.toSnapshot(), expired
}

// Heartbeat 刷新已存在匹配 Turn 锁的心跳时间，防止长回合持续流式落笔时误过期。
func (m *turnLockManager) Heartbeat(artifactID, sessionID, turnID string) {
	artID := strings.TrimSpace(artifactID)
	sid := strings.TrimSpace(sessionID)
	tid := strings.TrimSpace(turnID)
	if artID == "" || sid == "" || tid == "" {
		return
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if rec, ok := m.holds[artID]; ok && rec.sessionID == sid && rec.turnID == tid {
		now := m.now()
		rec.lastHeartbeat = now
		rec.updatedUnixMs = now.UnixMilli()
	}
}

// CheckBlocked 校验 callerSessionID 对 artifactID 的直接写入是否被活跃 Turn 占用锁阻塞。
//
// 仅拒绝用户直编（callerSessionID == ""）及其他会话覆盖写入；持有锁的同一会话允许继续写入并自动续期心跳。
// 若锁已超过 5 分钟无心跳则惰性过期释放并返回 expired 以便上层广播解锁事件。
func (m *turnLockManager) CheckBlocked(artifactID, callerSessionID string) (blocking *corev1.ArtifactHoldState, blocked bool, expired []*holdSnapshot) {
	artID := strings.TrimSpace(artifactID)
	if artID == "" {
		return nil, false, nil
	}
	caller := strings.TrimSpace(callerSessionID)

	m.mu.Lock()
	defer m.mu.Unlock()

	now := m.now()
	expired = m.sweepExpiredLocked(now)

	rec, ok := m.holds[artID]
	if !ok {
		return nil, false, expired
	}
	if caller != "" && caller == rec.sessionID {
		// 持有锁的同一会话继续更新，顺便续期心跳。
		rec.lastHeartbeat = now
		rec.updatedUnixMs = now.UnixMilli()
		return nil, false, expired
	}
	return rec.toProto(), true, expired
}

// GetActive 返回 artifactID 当前仍有效的占用锁状态（顺带执行惰性过期清理）。
func (m *turnLockManager) GetActive(artifactID string) (*corev1.ArtifactHoldState, []*holdSnapshot) {
	artID := strings.TrimSpace(artifactID)
	if artID == "" {
		return nil, nil
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	expired := m.sweepExpiredLocked(m.now())
	rec, ok := m.holds[artID]
	if !ok {
		return nil, expired
	}
	return rec.toProto(), expired
}

// Release 释放匹配 (sessionID, turnID) 的全部占用锁；当 turnID 为空且 sessionID 非空时释放该会话名下全部锁。
func (m *turnLockManager) Release(sessionID, turnID string) []*holdSnapshot {
	sid := strings.TrimSpace(sessionID)
	tid := strings.TrimSpace(turnID)

	m.mu.Lock()
	defer m.mu.Unlock()

	released := m.sweepExpiredLocked(m.now())
	if sid == "" && tid == "" {
		return released
	}
	for artID, rec := range m.holds {
		matchSession := sid == "" || rec.sessionID == sid
		matchTurn := tid == "" || rec.turnID == tid
		if matchSession && matchTurn {
			released = append(released, rec.toSnapshot())
			delete(m.holds, artID)
		}
	}
	return released
}

// ReleaseArtifact 移除指定产物上的占用锁（如 EraseArtifact 时清理残留内存锁）。
func (m *turnLockManager) ReleaseArtifact(artifactID string) *holdSnapshot {
	artID := strings.TrimSpace(artifactID)
	if artID == "" {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	rec, ok := m.holds[artID]
	if !ok {
		return nil
	}
	delete(m.holds, artID)
	return rec.toSnapshot()
}

// SweepExpired 主动扫描并清理全部超时未续期的占用锁。
func (m *turnLockManager) SweepExpired() []*holdSnapshot {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.sweepExpiredLocked(m.now())
}

func (m *turnLockManager) sweepExpiredLocked(now time.Time) []*holdSnapshot {
	var expired []*holdSnapshot
	for artID, rec := range m.holds {
		if now.Sub(rec.lastHeartbeat) >= m.ttl {
			expired = append(expired, rec.toSnapshot())
			delete(m.holds, artID)
		}
	}
	return expired
}

func normalizeHoldPieces(pieces []string) []string {
	seen := make(map[string]struct{}, len(pieces))
	out := make([]string, 0, max(len(pieces), 1))
	for _, p := range pieces {
		trimmed := strings.TrimSpace(p)
		if trimmed == "" {
			continue
		}
		if _, dup := seen[trimmed]; dup {
			continue
		}
		seen[trimmed] = struct{}{}
		out = append(out, trimmed)
	}
	if len(out) == 0 {
		return []string{"whole"}
	}
	sort.Strings(out)
	return out
}

func mergeHoldPieces(existing, added []string) []string {
	combined := make([]string, 0, len(existing)+len(added))
	combined = append(combined, existing...)
	combined = append(combined, added...)
	return normalizeHoldPieces(combined)
}
