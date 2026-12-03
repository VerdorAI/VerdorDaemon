//go:build unix

package daemon

import (
	"context"
	"sync"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
	"google.golang.org/protobuf/proto"
)

// memStore 为内部单测提供基于互斥锁的内存态 [contracts.Store] 替身，模拟原子序列号与审批仲裁。
type memStore struct {
	mu        sync.Mutex
	sessions  map[string]*contracts.SessionRecord
	events    map[string][]*contracts.StoredEvent
	messages  map[string][]*contracts.StoredMessage
	approvals map[string]*contracts.ApprovalRecord
}

func newMemStore() *memStore {
	return &memStore{
		sessions:  make(map[string]*contracts.SessionRecord),
		events:    make(map[string][]*contracts.StoredEvent),
		messages:  make(map[string][]*contracts.StoredMessage),
		approvals: make(map[string]*contracts.ApprovalRecord),
	}
}

func (s *memStore) CreateSession(_ context.Context, rec *contracts.SessionRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := *rec
	s.sessions[rec.SessionID] = &cp
	return nil
}

func (s *memStore) GetSession(_ context.Context, sessionID string) (*contracts.SessionRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.sessions[sessionID]
	if !ok {
		return nil, contracts.ErrNotFound
	}
	cp := *rec
	return &cp, nil
}

func (s *memStore) ListSessions(_ context.Context, wsRoot string, limit, offset uint32) ([]*contracts.SessionRecord, uint32, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var list []*contracts.SessionRecord
	for _, r := range s.sessions {
		if wsRoot != "" && r.WorkspaceRoot != wsRoot {
			continue
		}
		cp := *r
		list = append(list, &cp)
	}
	total := uint32(len(list))
	if offset >= total {
		return nil, total, nil
	}
	end := total
	if limit > 0 && offset+limit < end {
		end = offset + limit
	}
	return list[offset:end], total, nil
}

func (s *memStore) UpdateSessionMeta(_ context.Context, rec *contracts.SessionRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := *rec
	s.sessions[rec.SessionID] = &cp
	return nil
}

func (s *memStore) DeleteSession(_ context.Context, sessionID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.sessions[sessionID]; !ok {
		return contracts.ErrNotFound
	}
	delete(s.sessions, sessionID)
	delete(s.events, sessionID)
	delete(s.messages, sessionID)
	for id, a := range s.approvals {
		if a.SessionID == sessionID {
			delete(s.approvals, id)
		}
	}
	return nil
}

func (s *memStore) AppendEventTx(_ context.Context, sessionID string, event *contracts.StoredEvent, msg *contracts.StoredMessage, upd *contracts.SessionStatusUpdate) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.sessions[sessionID]
	if !ok {
		return 0, contracts.ErrNotFound
	}
	rec.LatestSeq++
	seq := rec.LatestSeq
	if event != nil {
		cp := *event
		cp.Seq = seq
		if cp.Frame != nil {
			f := proto.Clone(cp.Frame).(*corev1.SessionServerFrame)
			f.Seq = seq
			cp.Frame = f
		}
		s.events[sessionID] = append(s.events[sessionID], &cp)
	}
	if msg != nil {
		mcp := *msg
		mcp.Seq = seq
		s.messages[sessionID] = append(s.messages[sessionID], &mcp)
	}
	if upd != nil {
		if upd.ActiveTurnID != nil {
			rec.ActiveTurnID = *upd.ActiveTurnID
		}
		if upd.TurnStatus != nil {
			rec.TurnStatus = *upd.TurnStatus
		}
		if upd.ExternalSessionID != nil {
			rec.ExternalSessionID = *upd.ExternalSessionID
		}
		if upd.UndoCount != nil {
			rec.UndoCount = *upd.UndoCount
		}
		if upd.UsageDelta != nil {
			rec.Usage.InputTokens += upd.UsageDelta.InputTokens
			rec.Usage.OutputTokens += upd.UsageDelta.OutputTokens
			rec.Usage.CacheReadTokens += upd.UsageDelta.CacheReadTokens
			rec.Usage.CacheWriteTokens += upd.UsageDelta.CacheWriteTokens
			rec.Usage.CostUSD += upd.UsageDelta.CostUSD
		}
		if upd.UpdatedUnixMs > 0 {
			rec.UpdatedUnixMs = upd.UpdatedUnixMs
		}
	}
	return seq, nil
}

func (s *memStore) CommitTurnTx(ctx context.Context, params contracts.CommitTurnParams) (uint64, error) {
	running := corev1.TurnStatus_TURN_STATUS_RUNNING
	turnID := params.TurnID
	return s.AppendEventTx(ctx, params.SessionID, params.Event, params.Message, &contracts.SessionStatusUpdate{
		ActiveTurnID:  &turnID,
		TurnStatus:    &running,
		UpdatedUnixMs: params.TimestampUnixMs,
	})
}

func (s *memStore) ListEventsAfter(_ context.Context, sessionID string, afterSeq uint64, limit int) ([]*contracts.StoredEvent, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*contracts.StoredEvent
	for _, ev := range s.events[sessionID] {
		if ev.Seq > afterSeq {
			cp := *ev
			out = append(out, &cp)
			if limit > 0 && len(out) >= limit {
				break
			}
		}
	}
	return out, nil
}

func (s *memStore) GetSnapshotData(_ context.Context, sessionID string, recentEventLimit uint32) (*contracts.SessionSnapshotData, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.sessions[sessionID]
	if !ok {
		return nil, contracts.ErrNotFound
	}
	cp := *rec
	evs := s.events[sessionID]
	if recentEventLimit > 0 && uint32(len(evs)) > recentEventLimit {
		evs = evs[len(evs)-int(recentEventLimit):]
	}
	var pending []*contracts.ApprovalRecord
	for _, a := range s.approvals {
		if a.SessionID == sessionID && a.Status == "pending" {
			acp := *a
			pending = append(pending, &acp)
		}
	}
	return &contracts.SessionSnapshotData{
		Session:          &cp,
		LatestSeq:        rec.LatestSeq,
		Messages:         append([]*contracts.StoredMessage(nil), s.messages[sessionID]...),
		PendingApprovals: pending,
		RecentEvents:     append([]*contracts.StoredEvent(nil), evs...),
	}, nil
}

func (s *memStore) RecordApproval(_ context.Context, rec *contracts.ApprovalRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := *rec
	s.approvals[rec.ApprovalID] = &cp
	return nil
}

func (s *memStore) ResolveApproval(_ context.Context, approvalID string, decision contracts.ApprovalDecision, clientID string, resolvedUnixMs int64) (*contracts.ApprovalRecord, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.approvals[approvalID]
	if !ok {
		return nil, false, contracts.ErrNotFound
	}
	if rec.Status == "resolved" {
		cp := *rec
		return &cp, true, nil
	}
	rec.Status = "resolved"
	rec.Decision = decision.Kind
	rec.UpdatedInputJSON = decision.UpdatedInputJSON
	rec.DecisionReason = decision.Reason
	rec.ResolvedByClientID = clientID
	rec.ResolvedUnixMs = resolvedUnixMs
	cp := *rec
	return &cp, false, nil
}

func (s *memStore) ListPendingApprovals(_ context.Context, sessionID string) ([]*contracts.ApprovalRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*contracts.ApprovalRecord
	for _, a := range s.approvals {
		if a.SessionID == sessionID && a.Status == "pending" {
			cp := *a
			out = append(out, &cp)
		}
	}
	return out, nil
}

func (s *memStore) UpsertPluginGrant(_ context.Context, _ *contracts.PluginGrantRecord) error {
	return nil
}
func (s *memStore) GetPluginGrant(_ context.Context, _, _ string) (*contracts.PluginGrantRecord, error) {
	return nil, contracts.ErrNotFound
}
func (s *memStore) ListPluginGrants(_ context.Context, _ string) ([]*contracts.PluginGrantRecord, error) {
	return nil, nil
}
func (s *memStore) DeletePluginGrant(_ context.Context, _, _ string) error { return nil }

func (s *memStore) IntegrityCheck(_ context.Context) error { return nil }
func (s *memStore) Close() error                           { return nil }
