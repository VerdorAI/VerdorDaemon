//go:build unix

package daemon

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/runtimesnapshot"
	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
)

type memRecapEntry struct {
	generation uint64
	recap      *corev1.SessionRecap
}

// memStore 为内部单测提供基于互斥锁的内存态 [contracts.Store] 替身，模拟原子序列号与审批仲裁。
type memStore struct {
	mu             sync.Mutex
	sessions       map[string]*contracts.SessionRecord
	recaps         map[string]*memRecapEntry
	pendingPurges  []contracts.PendingExternalPurge
	events         map[string][]*contracts.StoredEvent
	messages       map[string][]*contracts.StoredMessage
	approvals      map[string]*contracts.ApprovalRecord
	repos          map[string]*contracts.RegisteredRepoRecord
	projects       map[string]*contracts.ProjectRecord
	mounts         map[string]*contracts.ProjectMountRecord
	mountRevisions []*contracts.ProjectMountRevisionRecord
	tagDefs         map[string]*contracts.TagDefinitionRecord
	tagBindings     map[string][]*contracts.SessionTagBindingRecord
	repoTagBindings map[string][]string
	contextDeltas   map[string][]*contracts.ContextDeltaRecord
	plans           map[string]map[string]*corev1.SessionPlanSnapshot
}

var _ contracts.PlanStore = (*memStore)(nil)

func newMemStore() *memStore {
	return &memStore{
		sessions:        make(map[string]*contracts.SessionRecord),
		recaps:          make(map[string]*memRecapEntry),
		events:          make(map[string][]*contracts.StoredEvent),
		messages:        make(map[string][]*contracts.StoredMessage),
		approvals:       make(map[string]*contracts.ApprovalRecord),
		repos:           make(map[string]*contracts.RegisteredRepoRecord),
		projects:        make(map[string]*contracts.ProjectRecord),
		mounts:          make(map[string]*contracts.ProjectMountRecord),
		tagDefs:         make(map[string]*contracts.TagDefinitionRecord),
		tagBindings:     make(map[string][]*contracts.SessionTagBindingRecord),
		repoTagBindings: make(map[string][]string),
		contextDeltas:   make(map[string][]*contracts.ContextDeltaRecord),
		plans:           make(map[string]map[string]*corev1.SessionPlanSnapshot),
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
	return s.hydrateSessionLocked(rec), nil
}

func (s *memStore) ListSessions(ctx context.Context, wsRoot string, limit, offset uint32) ([]*contracts.SessionRecord, uint32, error) {
	return s.ListSessionsFiltered(ctx, contracts.ListSessionsFilter{
		WorkspaceRoot: wsRoot,
		Limit:         limit,
		Offset:        offset,
	})
}

func (s *memStore) ListSessionsFiltered(_ context.Context, filter contracts.ListSessionsFilter) ([]*contracts.SessionRecord, uint32, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var list []*contracts.SessionRecord
	for _, r := range s.sessions {
		if filter.WorkspaceRoot != "" && r.WorkspaceRoot != filter.WorkspaceRoot {
			continue
		}
		if filter.ProjectID != "" && r.ProjectID != filter.ProjectID {
			continue
		}
		if filter.ParentSessionID != "" {
			if r.ParentSessionID != filter.ParentSessionID {
				continue
			}
		} else if !filter.IncludeSubsessions {
			if r.SubSessionDepth != 0 || r.ParentSessionID != "" {
				continue
			}
		}
		list = append(list, s.hydrateSessionLocked(r))
	}
	total := uint32(len(list))
	if filter.Offset >= total {
		return nil, total, nil
	}
	end := total
	if filter.Limit > 0 && filter.Offset+filter.Limit < end {
		end = filter.Offset + filter.Limit
	}
	return list[filter.Offset:end], total, nil
}

func (s *memStore) UpdateSessionSubSessionState(_ context.Context, sessionID, state string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.sessions[sessionID]
	if !ok {
		return contracts.ErrNotFound
	}
	rec.SubSessionState = state
	return nil
}

func (s *memStore) ListChildSessions(_ context.Context, parentSessionID string) ([]*contracts.SessionRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var list []*contracts.SessionRecord
	for _, r := range s.sessions {
		if r.ParentSessionID == parentSessionID {
			cp := *r
			list = append(list, &cp)
		}
	}
	return list, nil
}

func (s *memStore) CountActiveChildSessions(_ context.Context, parentSessionID string) (uint32, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var count uint32
	for _, r := range s.sessions {
		if r.ParentSessionID == parentSessionID &&
			(r.SubSessionState == contracts.SubSessionStateRunning || r.SubSessionState == contracts.SubSessionStateWaitingApproval) {
			count++
		}
	}
	return count, nil
}

func (s *memStore) UpdateSessionMeta(_ context.Context, rec *contracts.SessionRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := *rec
	if prev := s.sessions[rec.SessionID]; prev != nil {
		cp.Title = prev.Title
		cp.TitleSource = prev.TitleSource
		cp.UserRenamed = prev.UserRenamed
		cp.TitleIsPreview = prev.TitleIsPreview
		cp.AutoTagState = prev.AutoTagState
		cp.CompactedThroughSeq = prev.CompactedThroughSeq
		cp.CompactionSummary = prev.CompactionSummary
	}
	s.sessions[rec.SessionID] = &cp
	return nil
}

func (s *memStore) DeleteSession(ctx context.Context, sessionID string) error {
	return s.DeleteSessionWithPurges(ctx, sessionID, nil)
}

// DeleteSessionWithPurges 在同一临界区内模拟发件箱入队与会话级联删除。
func (s *memStore) DeleteSessionWithPurges(_ context.Context, sessionID string, purges []contracts.PendingExternalPurge) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.sessions[sessionID]; !ok {
		return contracts.ErrNotFound
	}
	s.pendingPurges = append(s.pendingPurges, purges...)
	delete(s.sessions, sessionID)
	delete(s.recaps, sessionID)
	delete(s.events, sessionID)
	delete(s.messages, sessionID)
	delete(s.plans, sessionID)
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
			rec.Usage.ThoughtTokens += upd.UsageDelta.ThoughtTokens
			rec.Usage.CostUSD += upd.UsageDelta.CostUSD
		}
		if upd.ConfigOptions != nil {
			rec.ConfigOptions = contracts.CloneSessionConfigOptions(*upd.ConfigOptions)
		}
		if upd.ModelProvider != nil {
			rec.ModelProvider = *upd.ModelProvider
		}
		if upd.ModelID != nil {
			rec.ModelID = *upd.ModelID
		}
		if upd.UpdatedUnixMs > 0 {
			rec.UpdatedUnixMs = upd.UpdatedUnixMs
		}
	}
	return seq, nil
}

func (s *memStore) UpdateMessageAndAppendEventTx(
	_ context.Context,
	sessionID, messageID string,
	updatedBlocks []*corev1.ContentBlock,
	bindTurnID *string,
	event *contracts.StoredEvent,
	upd *contracts.SessionStatusUpdate,
) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.sessions[sessionID]
	if !ok {
		return 0, contracts.ErrNotFound
	}
	var target *contracts.StoredMessage
	for _, m := range s.messages[sessionID] {
		if m != nil && m.MessageID == messageID {
			target = m
			break
		}
	}
	if target == nil {
		return 0, contracts.ErrNotFound
	}
	clonedBlocks := make([]*corev1.ContentBlock, len(updatedBlocks))
	for i, b := range updatedBlocks {
		if b != nil {
			clonedBlocks[i] = proto.Clone(b).(*corev1.ContentBlock)
		}
	}
	target.Blocks = clonedBlocks
	if bindTurnID != nil {
		target.TurnID = *bindTurnID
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
		if upd.RedoCount != nil {
			rec.RedoCount = *upd.RedoCount
		}
		if upd.RedoStackJSON != nil {
			rec.RedoStackJSON = *upd.RedoStackJSON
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

func (s *memStore) GetSnapshotData(ctx context.Context, sessionID string, recentEventLimit uint32) (*contracts.SessionSnapshotData, error) {
	return s.GetSnapshotDataWindow(ctx, sessionID, 0, recentEventLimit)
}

func (s *memStore) GetSnapshotDataWindow(_ context.Context, sessionID string, recentMessageLimit, recentEventLimit uint32) (*contracts.SessionSnapshotData, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.sessions[sessionID]
	if !ok {
		return nil, contracts.ErrNotFound
	}
	msgs, hasMore, oldestSeq := sliceMemMessagesWindow(s.messages[sessionID], 0, recentMessageLimit)
	evs := s.events[sessionID]
	var cutoffSeq uint64
	if recentEventLimit > 0 && uint32(len(evs)) > recentEventLimit {
		evs = evs[len(evs)-int(recentEventLimit):]
		if len(evs) > 0 {
			cutoffSeq = evs[0].Seq
		}
	}
	var mergedRecent []*contracts.StoredEvent
	if cutoffSeq > 1 {
		for _, ev := range s.events[sessionID] {
			if ev == nil || ev.Seq >= cutoffSeq || ev.Frame == nil {
				continue
			}
			switch ev.EventType {
			case string(contracts.CanonicalEventSubagentUpdated), string(contracts.CanonicalEventSubagentMessage):
				mergedRecent = append(mergedRecent, ev)
			case string(contracts.CanonicalEventTextDelta):
				if td := ev.Frame.GetTextDelta(); td != nil && td.GetSubagentId() != "" {
					mergedRecent = append(mergedRecent, ev)
				}
			case string(contracts.CanonicalEventThinkingDelta):
				if th := ev.Frame.GetThinkingDelta(); th != nil && th.GetSubagentId() != "" {
					mergedRecent = append(mergedRecent, ev)
				}
			case string(contracts.CanonicalEventToolCallStarted):
				if tc := ev.Frame.GetToolCallStarted(); tc != nil && (tc.GetSubagentId() != "" || tc.GetLinkedSubagentId() != "") {
					mergedRecent = append(mergedRecent, ev)
				}
			case string(contracts.CanonicalEventToolCallDelta):
				if td := ev.Frame.GetToolCallDelta(); td != nil && td.GetSubagentId() != "" {
					mergedRecent = append(mergedRecent, ev)
				}
			case string(contracts.CanonicalEventToolCallCompleted):
				if tc := ev.Frame.GetToolCallCompleted(); tc != nil && (tc.GetSubagentId() != "" || tc.GetLinkedSubagentId() != "") {
					mergedRecent = append(mergedRecent, ev)
				}
			}
		}
	}
	mergedRecent = append(mergedRecent, evs...)
	var pending []*contracts.ApprovalRecord
	for _, a := range s.approvals {
		if a.SessionID == sessionID && a.Status == "pending" {
			acp := *a
			pending = append(pending, &acp)
		}
	}
	hasActiveTurn := rec.TurnStatus == corev1.TurnStatus_TURN_STATUS_RUNNING && rec.ActiveTurnID != ""
	extSubagents, availCmds := s.loadRuntimeSnapshotsLocked(sessionID, hasActiveTurn)
	var recapCopy *corev1.SessionRecap
	if entry := s.recaps[sessionID]; entry != nil && entry.recap != nil {
		recapCopy = proto.Clone(entry.recap).(*corev1.SessionRecap)
	}
	return &contracts.SessionSnapshotData{
		Recap:             recapCopy,
		Session:           s.hydrateSessionLocked(rec),
		LatestSeq:         rec.LatestSeq,
		Messages:          msgs,
		PendingApprovals:  pending,
		RecentEvents:      mergedRecent,
		HasMoreMessages:   hasMore,
		OldestMessageSeq:  oldestSeq,
		ExternalSubagents: extSubagents,
		AvailableCommands: availCmds,
		Plans:             s.listSessionPlansLocked(sessionID),
	}, nil
}

func (s *memStore) AppendPlanEventTx(_ context.Context, sessionID string, event *contracts.StoredEvent, plan *corev1.SessionPlanSnapshot, removed bool) (uint64, error) {
	if strings.TrimSpace(sessionID) == "" || plan == nil {
		return 0, contracts.ErrInvalidArgument
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.sessions[sessionID]
	if !ok {
		return 0, contracts.ErrNotFound
	}
	rec.LatestSeq++
	seq := rec.LatestSeq
	plan.PlanId = normalizeActorPlanID(plan.GetPlanId())
	plan.SubagentId = strings.TrimSpace(plan.GetSubagentId())
	if plan.Kind == corev1.PlanKind_PLAN_KIND_UNSPECIFIED {
		plan.Kind = corev1.PlanKind_PLAN_KIND_CHECKLIST
	}
	if plan.UpdatedUnixMs <= 0 {
		plan.UpdatedUnixMs = time.Now().UnixMilli()
	}
	plan.Revision = seq
	if event != nil {
		cp := *event
		cp.SessionID = sessionID
		cp.Seq = seq
		if cp.EventType == "" {
			cp.EventType = string(contracts.CanonicalEventPlanUpdated)
		}
		if cp.Frame != nil {
			f := proto.Clone(cp.Frame).(*corev1.SessionServerFrame)
			f.Seq = seq
			if pu := f.GetPlanUpdated(); pu != nil && pu.Plan != nil {
				pu.Plan.PlanId = plan.PlanId
				pu.Plan.SubagentId = plan.SubagentId
				pu.Plan.Kind = plan.Kind
				pu.Plan.Revision = seq
				pu.Removed = removed
			}
			cp.Frame = f
		}
		s.events[sessionID] = append(s.events[sessionID], &cp)
	}
	slot := planSlotKey(plan.SubagentId, plan.PlanId)
	if removed {
		if m := s.plans[sessionID]; m != nil {
			delete(m, slot)
		}
	} else {
		if s.plans == nil {
			s.plans = make(map[string]map[string]*corev1.SessionPlanSnapshot)
		}
		if s.plans[sessionID] == nil {
			s.plans[sessionID] = make(map[string]*corev1.SessionPlanSnapshot)
		}
		s.plans[sessionID][slot] = proto.Clone(plan).(*corev1.SessionPlanSnapshot)
	}
	rec.UpdatedUnixMs = plan.UpdatedUnixMs
	return seq, nil
}

func (s *memStore) ListSessionPlans(_ context.Context, sessionID string) ([]*corev1.SessionPlanSnapshot, error) {
	if strings.TrimSpace(sessionID) == "" {
		return nil, contracts.ErrInvalidArgument
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.listSessionPlansLocked(sessionID), nil
}

func (s *memStore) listSessionPlansLocked(sessionID string) []*corev1.SessionPlanSnapshot {
	m := s.plans[sessionID]
	if len(m) == 0 {
		return nil
	}
	out := make([]*corev1.SessionPlanSnapshot, 0, len(m))
	for _, p := range m {
		if p != nil {
			out = append(out, proto.Clone(p).(*corev1.SessionPlanSnapshot))
		}
	}
	sortSessionPlans(out)
	return out
}

func (s *memStore) LoadSessionRuntimeSnapshots(_ context.Context, sessionID string, hasActiveTurn bool) ([]*corev1.ExternalSubagentSnapshot, []*corev1.SlashCommandInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.sessions[sessionID]; !ok {
		return nil, nil, contracts.ErrNotFound
	}
	extSubagents, availCmds := s.loadRuntimeSnapshotsLocked(sessionID, hasActiveTurn)
	return extSubagents, availCmds, nil
}

func (s *memStore) loadRuntimeSnapshotsLocked(sessionID string, hasActiveTurn bool) ([]*corev1.ExternalSubagentSnapshot, []*corev1.SlashCommandInfo) {
	var (
		subagentOrder []string
		subagentMap   = make(map[string]*corev1.ExternalSubagentSnapshot)
		commands      []*corev1.SlashCommandInfo
	)
	for _, ev := range s.events[sessionID] {
		if ev == nil || ev.Frame == nil {
			continue
		}
		switch ev.EventType {
		case string(contracts.CanonicalEventSubagentUpdated):
			su := ev.Frame.GetSubagentUpdated()
			if su == nil || su.GetSubagent() == nil {
				continue
			}
			sub := proto.Clone(su.GetSubagent()).(*corev1.ExternalSubagentSnapshot)
			sid := strings.TrimSpace(sub.GetSubagentId())
			if sid == "" {
				continue
			}
			if prev := subagentMap[sid]; prev != nil {
				runtimesnapshot.FillSubagentMetadata(sub, prev)
			} else {
				runtimesnapshot.FillSubagentMetadata(sub, nil)
			}
			if _, exists := subagentMap[sid]; !exists {
				subagentOrder = append(subagentOrder, sid)
			}
			subagentMap[sid] = sub
		case string(contracts.CanonicalEventAvailableCommandsUpdated):
			acu := ev.Frame.GetAvailableCommandsUpdated()
			if acu == nil {
				continue
			}
			rawCmds := acu.GetCommands()
			commands = make([]*corev1.SlashCommandInfo, 0, len(rawCmds))
			for _, cmd := range rawCmds {
				if cmd == nil {
					continue
				}
				commands = append(commands, proto.Clone(cmd).(*corev1.SlashCommandInfo))
			}
		}
	}
	var subagents []*corev1.ExternalSubagentSnapshot
	if len(subagentOrder) > 0 {
		subagents = make([]*corev1.ExternalSubagentSnapshot, 0, len(subagentOrder))
		for _, sid := range subagentOrder {
			sub := subagentMap[sid]
			if !hasActiveTurn && (sub.GetState() == "running" || sub.GetState() == "requires_action") {
				sub.State = "unknown"
			}
			subagents = append(subagents, sub)
		}
	}
	return subagents, commands
}

func (s *memStore) ListSessionMessages(_ context.Context, sessionID string, beforeSeq uint64, limit uint32) (*contracts.SessionMessagesPage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.sessions[sessionID]; !ok {
		return nil, contracts.ErrNotFound
	}
	msgs, hasMore, oldestSeq := sliceMemMessagesWindow(s.messages[sessionID], beforeSeq, limit)
	return &contracts.SessionMessagesPage{
		Messages:  msgs,
		HasMore:   hasMore,
		OldestSeq: oldestSeq,
	}, nil
}

func sliceMemMessagesWindow(all []*contracts.StoredMessage, beforeSeq uint64, limit uint32) ([]*contracts.StoredMessage, bool, uint64) {
	effectiveLimit := int(limit)
	if effectiveLimit <= 0 {
		effectiveLimit = 20
	}
	var filtered []*contracts.StoredMessage
	for _, m := range all {
		if beforeSeq == 0 || m.Seq < beforeSeq {
			filtered = append(filtered, m)
		}
	}
	hasMore := false
	if len(filtered) > effectiveLimit {
		hasMore = true
		filtered = filtered[len(filtered)-effectiveLimit:]
	}
	var oldestSeq uint64
	if len(filtered) > 0 {
		oldestSeq = filtered[0].Seq
	}
	return append([]*contracts.StoredMessage(nil), filtered...), hasMore, oldestSeq
}

func (s *memStore) RecordApproval(_ context.Context, rec *contracts.ApprovalRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := *rec
	s.approvals[rec.ApprovalID] = &cp
	return nil
}

func (s *memStore) ResolveApproval(_ context.Context, approvalID string, decision contracts.ApprovalDecision, clientID string, resolvedUnixMs int64) (*contracts.ApprovalRecord, bool, error) {
	return s.ResolveApprovalForSession(context.Background(), "", approvalID, decision, clientID, resolvedUnixMs)
}

func (s *memStore) ResolveApprovalForSession(_ context.Context, sessionID, approvalID string, decision contracts.ApprovalDecision, clientID string, resolvedUnixMs int64) (*contracts.ApprovalRecord, bool, error) {
	return s.resolveApprovalMem(sessionID, false, approvalID, decision, clientID, resolvedUnixMs)
}

func (s *memStore) ResolveApprovalForSessionOrParent(_ context.Context, actingSessionID, approvalID string, decision contracts.ApprovalDecision, clientID string, resolvedUnixMs int64) (*contracts.ApprovalRecord, bool, error) {
	return s.resolveApprovalMem(actingSessionID, true, approvalID, decision, clientID, resolvedUnixMs)
}

func (s *memStore) resolveApprovalMem(sessionID string, allowParent bool, approvalID string, decision contracts.ApprovalDecision, clientID string, resolvedUnixMs int64) (*contracts.ApprovalRecord, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.approvals[approvalID]
	if !ok {
		return nil, false, contracts.ErrNotFound
	}
	if sessionID != "" && rec.SessionID != sessionID {
		authorized := false
		if allowParent {
			if child, exists := s.sessions[rec.SessionID]; exists && child.ParentSessionID == sessionID {
				authorized = true
			}
		}
		if !authorized {
			return nil, false, contracts.ErrNotFound
		}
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

func (s *memStore) CreateRegisteredRepo(_ context.Context, rec *contracts.RegisteredRepoRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := *rec
	s.repos[rec.RepoID] = &cp
	return nil
}

func (s *memStore) GetRegisteredRepo(_ context.Context, repoID string) (*contracts.RegisteredRepoRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.repos[repoID]
	if !ok {
		return nil, contracts.ErrNotFound
	}
	cp := *rec
	return &cp, nil
}

func (s *memStore) GetRegisteredRepoByNormalizedKey(_ context.Context, normalizedKey string) (*contracts.RegisteredRepoRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, rec := range s.repos {
		if rec.NormalizedPathKey == normalizedKey {
			cp := *rec
			return &cp, nil
		}
	}
	return nil, contracts.ErrNotFound
}

func (s *memStore) ListRegisteredRepos(_ context.Context, _ string) ([]*contracts.RegisteredRepoRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*contracts.RegisteredRepoRecord, 0, len(s.repos))
	for _, rec := range s.repos {
		cp := *rec
		out = append(out, &cp)
	}
	return out, nil
}

func (s *memStore) UpdateRegisteredRepo(_ context.Context, rec *contracts.RegisteredRepoRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.repos[rec.RepoID]; !ok {
		return contracts.ErrNotFound
	}
	cp := *rec
	s.repos[rec.RepoID] = &cp
	return nil
}

func (s *memStore) DeleteRegisteredRepo(_ context.Context, repoID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.repos[repoID]; !ok {
		return contracts.ErrNotFound
	}
	delete(s.repos, repoID)
	delete(s.repoTagBindings, repoID)
	return nil
}

func (s *memStore) GetRepoTags(_ context.Context, repoID string) ([]*contracts.RepoTagRefRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.repoTagsLocked(repoID), nil
}

func (s *memStore) ReplaceRepoTags(_ context.Context, repoID string, tagIDs []string) ([]*contracts.RepoTagRefRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	repo, ok := s.repos[repoID]
	if !ok {
		return nil, contracts.ErrNotFound
	}
	seen := make(map[string]struct{}, len(tagIDs))
	var unique []string
	for _, raw := range tagIDs {
		tid := strings.TrimSpace(raw)
		if tid == "" {
			continue
		}
		if _, dup := seen[tid]; dup {
			continue
		}
		seen[tid] = struct{}{}
		unique = append(unique, tid)
	}
	if len(unique) > contracts.MaxRepoTags {
		return nil, contracts.ErrInvalidArgument
	}
	for _, tid := range unique {
		if _, exists := s.tagDefs[tid]; !exists {
			return nil, contracts.ErrNotFound
		}
	}
	s.repoTagBindings[repoID] = unique
	refs := s.repoTagsLocked(repoID)
	repo.TagRefs = refs
	repo.Tags = memRepoTagNames(refs)
	return refs, nil
}

func (s *memStore) BatchUpdateRepoTags(_ context.Context, repoIDs, addTagIDs, removeTagIDs []string) (*contracts.BatchUpdateRepoTagsResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(repoIDs) == 0 || len(repoIDs) > contracts.MaxBatchTargets {
		return nil, contracts.ErrInvalidArgument
	}
	addSet := make(map[string]struct{}, len(addTagIDs))
	var uniqueAdd []string
	for _, raw := range addTagIDs {
		tid := strings.TrimSpace(raw)
		if tid == "" {
			continue
		}
		if _, ok := s.tagDefs[tid]; !ok {
			return nil, contracts.ErrNotFound
		}
		if _, dup := addSet[tid]; !dup {
			addSet[tid] = struct{}{}
			uniqueAdd = append(uniqueAdd, tid)
		}
	}
	removeSet := make(map[string]struct{}, len(removeTagIDs))
	for _, raw := range removeTagIDs {
		tid := strings.TrimSpace(raw)
		if tid == "" {
			continue
		}
		if _, alsoAdd := addSet[tid]; !alsoAdd {
			removeSet[tid] = struct{}{}
		}
	}
	res := &contracts.BatchUpdateRepoTagsResult{}
	seenRepo := make(map[string]struct{}, len(repoIDs))
	for _, rawRID := range repoIDs {
		rid := strings.TrimSpace(rawRID)
		if rid == "" {
			continue
		}
		if _, dup := seenRepo[rid]; dup {
			continue
		}
		seenRepo[rid] = struct{}{}
		repo, ok := s.repos[rid]
		if !ok {
			continue
		}
		var kept []string
		keptSet := make(map[string]struct{})
		removed := false
		for _, tid := range s.repoTagBindings[rid] {
			if _, rm := removeSet[tid]; rm {
				removed = true
				continue
			}
			kept = append(kept, tid)
			keptSet[tid] = struct{}{}
		}
		var toAdd []string
		for _, tid := range uniqueAdd {
			if _, exists := keptSet[tid]; !exists {
				toAdd = append(toAdd, tid)
			}
		}
		if len(kept)+len(toAdd) > contracts.MaxRepoTags {
			res.SkippedLimitCount++
			toAdd = nil
		}
		if removed || len(toAdd) > 0 {
			s.repoTagBindings[rid] = append(kept, toAdd...)
			refs := s.repoTagsLocked(rid)
			repo.TagRefs = refs
			repo.Tags = memRepoTagNames(refs)
			res.UpdatedCount++
			res.UpdatedRepoIDs = append(res.UpdatedRepoIDs, rid)
		}
	}
	return res, nil
}

func (s *memStore) repoTagsLocked(repoID string) []*contracts.RepoTagRefRecord {
	var out []*contracts.RepoTagRefRecord
	for _, tid := range s.repoTagBindings[repoID] {
		def, ok := s.tagDefs[tid]
		if !ok {
			continue
		}
		out = append(out, &contracts.RepoTagRefRecord{
			TagID:      def.TagID,
			Name:       def.Name,
			Icon:       def.Icon,
			ColorToken: def.ColorToken,
		})
	}
	return out
}

func memRepoTagNames(refs []*contracts.RepoTagRefRecord) []string {
	if len(refs) == 0 {
		return nil
	}
	out := make([]string, 0, len(refs))
	for _, r := range refs {
		if r != nil {
			out = append(out, r.Name)
		}
	}
	return out
}

func (s *memStore) CreateProject(_ context.Context, rec *contracts.ProjectRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := *rec
	s.projects[rec.ProjectID] = &cp
	return nil
}

func (s *memStore) GetProject(_ context.Context, projectID string) (*contracts.ProjectRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.projects[projectID]
	if !ok {
		return nil, contracts.ErrNotFound
	}
	cp := *rec
	return &cp, nil
}

func (s *memStore) GetProjectByHash(_ context.Context, projectHash string) (*contracts.ProjectRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, rec := range s.projects {
		if rec.ProjectHash == projectHash {
			cp := *rec
			return &cp, nil
		}
	}
	return nil, contracts.ErrNotFound
}

func (s *memStore) ListProjects(_ context.Context, includeArchived bool, limit, offset uint32) ([]*contracts.ProjectRecord, uint32, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var list []*contracts.ProjectRecord
	for _, rec := range s.projects {
		if !includeArchived && rec.ArchivedUnixMs != 0 {
			continue
		}
		cp := *rec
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

func (s *memStore) UpdateProject(_ context.Context, rec *contracts.ProjectRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.projects[rec.ProjectID]; !ok {
		return contracts.ErrNotFound
	}
	cp := *rec
	s.projects[rec.ProjectID] = &cp
	return nil
}

func (s *memStore) DeleteProject(_ context.Context, projectID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.projects[projectID]; !ok {
		return contracts.ErrNotFound
	}
	delete(s.projects, projectID)
	for id, m := range s.mounts {
		if m.ProjectID == projectID {
			delete(s.mounts, id)
		}
	}
	return nil
}

func (s *memStore) CreateProjectMount(_ context.Context, rec *contracts.ProjectMountRecord, rev *contracts.ProjectMountRevisionRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := *rec
	s.mounts[rec.MountID] = &cp
	if rev != nil {
		rcp := *rev
		s.mountRevisions = append(s.mountRevisions, &rcp)
	}
	return nil
}

func (s *memStore) GetProjectMount(_ context.Context, mountID string) (*contracts.ProjectMountRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.mounts[mountID]
	if !ok {
		return nil, contracts.ErrNotFound
	}
	cp := *rec
	return &cp, nil
}

func (s *memStore) ListProjectMounts(_ context.Context, projectID string, includeDetached bool) ([]*contracts.ProjectMountRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*contracts.ProjectMountRecord
	for _, m := range s.mounts {
		if m.ProjectID != projectID {
			continue
		}
		if !includeDetached && m.Status == contracts.MountStatusDetached {
			continue
		}
		cp := *m
		out = append(out, &cp)
	}
	return out, nil
}

func (s *memStore) ListActiveProjectMounts(_ context.Context) ([]*contracts.ProjectMountRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*contracts.ProjectMountRecord
	for _, m := range s.mounts {
		if m.Status == contracts.MountStatusDetached {
			continue
		}
		cp := *m
		out = append(out, &cp)
	}
	return out, nil
}

func (s *memStore) UpdateProjectMountTarget(
	_ context.Context,
	mountID string,
	activeTargetPath string,
	activeWorktreeBranch string,
	gitCommonDir string,
	isWorktree bool,
	status string,
	_ int64,
	closePrevRevisionUnixMs int64,
	nextRev *contracts.ProjectMountRevisionRecord,
) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	m, ok := s.mounts[mountID]
	if !ok {
		return contracts.ErrNotFound
	}
	m.ActiveTargetPath = activeTargetPath
	m.ActiveWorktreeBranch = activeWorktreeBranch
	m.GitCommonDir = gitCommonDir
	m.IsWorktree = isWorktree
	m.Status = status
	for _, rev := range s.mountRevisions {
		if rev.MountID == mountID && rev.EffectiveToUnixMs == 0 {
			rev.EffectiveToUnixMs = closePrevRevisionUnixMs
		}
	}
	if nextRev != nil {
		rcp := *nextRev
		s.mountRevisions = append(s.mountRevisions, &rcp)
	}
	return nil
}

func (s *memStore) UpdateProjectMountStatus(_ context.Context, mountID, status string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	m, ok := s.mounts[mountID]
	if !ok {
		return contracts.ErrNotFound
	}
	m.Status = status
	return nil
}

func (s *memStore) DetachProjectMount(_ context.Context, mountID string, detachedUnixMs int64, detachRev *contracts.ProjectMountRevisionRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	m, ok := s.mounts[mountID]
	if !ok || m.Status == contracts.MountStatusDetached {
		return contracts.ErrNotFound
	}
	m.Status = contracts.MountStatusDetached
	m.DetachedUnixMs = detachedUnixMs
	for _, rev := range s.mountRevisions {
		if rev.MountID == mountID && rev.EffectiveToUnixMs == 0 {
			rev.EffectiveToUnixMs = detachedUnixMs
		}
	}
	if detachRev != nil {
		rcp := *detachRev
		s.mountRevisions = append(s.mountRevisions, &rcp)
	}
	return nil
}

func (s *memStore) ListProjectMountRevisions(_ context.Context, projectID string) ([]*contracts.ProjectMountRevisionRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*contracts.ProjectMountRevisionRecord
	for _, rev := range s.mountRevisions {
		if rev.ProjectID == projectID {
			cp := *rev
			out = append(out, &cp)
		}
	}
	return out, nil
}

func (s *memStore) FindProjectMountRevisionAt(_ context.Context, projectID, mountAlias string, atUnixMs int64) (*contracts.ProjectMountRevisionRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := len(s.mountRevisions) - 1; i >= 0; i-- {
		rev := s.mountRevisions[i]
		if rev.ProjectID != projectID || rev.MountAlias != mountAlias || rev.Action == contracts.MountRevisionActionDetach {
			continue
		}
		if atUnixMs <= 0 || (rev.EffectiveFromUnixMs <= atUnixMs && (rev.EffectiveToUnixMs == 0 || rev.EffectiveToUnixMs > atUnixMs)) {
			cp := *rev
			return &cp, nil
		}
	}
	return nil, contracts.ErrNotFound
}

func (s *memStore) ListSessionsByProject(_ context.Context, projectID string, limit, offset uint32) ([]*contracts.SessionRecord, uint32, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var list []*contracts.SessionRecord
	for _, r := range s.sessions {
		if r.ProjectID != projectID {
			continue
		}
		list = append(list, s.hydrateSessionLocked(r))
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

func (s *memStore) IntegrityCheck(_ context.Context) error { return nil }
func (s *memStore) Close() error                           { return nil }

func (s *memStore) hydrateSessionLocked(rec *contracts.SessionRecord) *contracts.SessionRecord {
	cp := *rec
	var tags []*corev1.SessionTagBinding
	for _, b := range s.tagBindings[rec.SessionID] {
		if def, ok := s.tagDefs[b.TagID]; ok {
			bcp := *b
			bcp.Name = def.Name
			bcp.Icon = def.Icon
			bcp.ColorToken = def.ColorToken
			tags = append(tags, bcp.ToProto())
		}
	}
	cp.Tags = tags
	var pending uint32
	for _, d := range s.contextDeltas[rec.SessionID] {
		if d.ConsumedTurnID == "" {
			pending++
		}
	}
	cp.PendingContextDeltaCount = pending
	return &cp
}

func (s *memStore) UpdateSessionBasicMetadata(_ context.Context, sessionID string, upd contracts.SessionBasicMetadataUpdate) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.sessions[sessionID]
	if !ok {
		return contracts.ErrNotFound
	}
	if upd.Title != nil {
		source := upd.EffectiveTitleSource()
		if source.IsAutomatic() {
			if source == contracts.SessionTitleSourceBamboo {
				if rec.UserRenamed ||
					(rec.TitleSource != contracts.SessionTitleSourceDefault && rec.TitleSource != contracts.SessionTitleSourceHarness) ||
					(rec.Title != upd.ExpectedTitle && !rec.TitleIsPreview) {
					return contracts.ErrPreconditionFailed
				}
			} else {
				if rec.UserRenamed || rec.TitleSource != contracts.SessionTitleSourceDefault || rec.Title != upd.ExpectedTitle {
					return contracts.ErrPreconditionFailed
				}
			}
		}
		rec.Title = strings.TrimSpace(*upd.Title)
		rec.TitleSource = source
		rec.TitleIsPreview = false
	}
	if upd.Pinned != nil {
		rec.Pinned = *upd.Pinned
	}
	if upd.UserRenamed != nil {
		rec.UserRenamed = *upd.UserRenamed
	}
	if upd.LastReadSeq != nil {
		rec.LastReadSeq = *upd.LastReadSeq
	}
	if upd.ProjectID != nil {
		rec.ProjectID = strings.TrimSpace(*upd.ProjectID)
	}
	if upd.WorkspaceRoot != nil {
		rec.WorkspaceRoot = strings.TrimSpace(*upd.WorkspaceRoot)
	}
	if upd.EffectiveCWD != nil {
		rec.EffectiveCWD = strings.TrimSpace(*upd.EffectiveCWD)
	}
	if upd.UpdatedUnixMs > 0 {
		rec.UpdatedUnixMs = upd.UpdatedUnixMs
	}
	return nil
}

func (s *memStore) ListTagDefinitions(_ context.Context) ([]*contracts.TagDefinitionRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*contracts.TagDefinitionRecord, 0, len(s.tagDefs))
	for _, d := range s.tagDefs {
		cp := *d
		out = append(out, &cp)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].CreatedUnixMs != out[j].CreatedUnixMs {
			return out[i].CreatedUnixMs < out[j].CreatedUnixMs
		}
		return out[i].Name < out[j].Name
	})
	return out, nil
}

func (s *memStore) GetTagDefinition(_ context.Context, tagID string) (*contracts.TagDefinitionRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	d, ok := s.tagDefs[strings.TrimSpace(tagID)]
	if !ok {
		return nil, contracts.ErrNotFound
	}
	cp := *d
	return &cp, nil
}

func (s *memStore) GetTagDefinitionByName(_ context.Context, name string) (*contracts.TagDefinitionRecord, error) {
	_, norm, err := contracts.NormalizeTagName(name)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, d := range s.tagDefs {
		if d.NameNorm == norm {
			cp := *d
			return &cp, nil
		}
	}
	return nil, contracts.ErrNotFound
}

func (s *memStore) UpsertTagDefinition(_ context.Context, rec *contracts.TagDefinitionRecord) (*contracts.TagDefinitionRecord, error) {
	if rec == nil {
		return nil, contracts.ErrInvalidArgument
	}
	display, norm, err := contracts.NormalizeTagName(rec.Name)
	if err != nil {
		return nil, err
	}
	icon := contracts.NormalizeTagIcon(rec.Icon)
	color := contracts.NormalizeTagColorToken(rec.ColorToken)
	now := time.Now().UnixMilli()

	s.mu.Lock()
	defer s.mu.Unlock()

	tid := strings.TrimSpace(rec.TagID)
	for _, existing := range s.tagDefs {
		if existing.NameNorm == norm && existing.TagID != tid {
			return nil, fmt.Errorf("%w: tag %q already exists", contracts.ErrAlreadyExists, display)
		}
	}
	if tid == "" {
		tid = "tag_" + uuid.NewString()
		saved := &contracts.TagDefinitionRecord{
			TagID:         tid,
			Name:          display,
			NameNorm:      norm,
			Icon:          icon,
			ColorToken:    color,
			CreatedUnixMs: now,
			UpdatedUnixMs: now,
		}
		s.tagDefs[tid] = saved
		cp := *saved
		return &cp, nil
	}
	existing, ok := s.tagDefs[tid]
	if !ok {
		return nil, contracts.ErrNotFound
	}
	existing.Name = display
	existing.NameNorm = norm
	existing.Icon = icon
	existing.ColorToken = color
	existing.UpdatedUnixMs = now
	cp := *existing
	return &cp, nil
}

func (s *memStore) DeleteTagDefinition(_ context.Context, tagID string) error {
	tid := strings.TrimSpace(tagID)
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.tagDefs[tid]; !ok {
		return contracts.ErrNotFound
	}
	delete(s.tagDefs, tid)
	for sid, list := range s.tagBindings {
		var kept []*contracts.SessionTagBindingRecord
		for _, b := range list {
			if b.TagID != tid {
				kept = append(kept, b)
			}
		}
		s.tagBindings[sid] = kept
	}
	for rid, list := range s.repoTagBindings {
		var kept []string
		for _, id := range list {
			if id != tid {
				kept = append(kept, id)
			}
		}
		s.repoTagBindings[rid] = kept
		if repo, ok := s.repos[rid]; ok {
			refs := s.repoTagsLocked(rid)
			repo.TagRefs = refs
			repo.Tags = memRepoTagNames(refs)
		}
	}
	return nil
}

func (s *memStore) BatchDeleteTagDefinitions(_ context.Context, tagIDs []string) (*contracts.BatchDeleteTagDefinitionsResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	drop := make(map[string]struct{}, len(tagIDs))
	var existing []string
	for _, raw := range tagIDs {
		tid := strings.TrimSpace(raw)
		if tid == "" {
			continue
		}
		if _, dup := drop[tid]; dup {
			continue
		}
		drop[tid] = struct{}{}
		if _, ok := s.tagDefs[tid]; ok {
			existing = append(existing, tid)
		}
	}
	if len(drop) == 0 || len(drop) > contracts.MaxBatchTagDefs {
		return nil, contracts.ErrInvalidArgument
	}
	res := &contracts.BatchDeleteTagDefinitionsResult{
		DeletedTagIDs: existing,
		DeletedCount:  uint32(len(existing)),
	}
	existingSet := make(map[string]struct{}, len(existing))
	for _, tid := range existing {
		existingSet[tid] = struct{}{}
		delete(s.tagDefs, tid)
	}
	for sid, list := range s.tagBindings {
		var kept []*contracts.SessionTagBindingRecord
		touched := false
		for _, b := range list {
			if _, rm := existingSet[b.TagID]; rm {
				res.DetachedSessionBindings++
				touched = true
				continue
			}
			kept = append(kept, b)
		}
		if touched {
			res.AffectedSessionCount++
			s.tagBindings[sid] = kept
		}
	}
	for rid, list := range s.repoTagBindings {
		var kept []string
		touched := false
		for _, id := range list {
			if _, rm := existingSet[id]; rm {
				res.DetachedRepoBindings++
				touched = true
				continue
			}
			kept = append(kept, id)
		}
		if touched {
			res.AffectedRepoCount++
			s.repoTagBindings[rid] = kept
			if repo, ok := s.repos[rid]; ok {
				refs := s.repoTagsLocked(rid)
				repo.TagRefs = refs
				repo.Tags = memRepoTagNames(refs)
			}
		}
	}
	return res, nil
}

func (s *memStore) MergeTagDefinitions(_ context.Context, sourceTagIDs []string, targetTagID string) (*contracts.MergeTagDefinitionsResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	targetID := strings.TrimSpace(targetTagID)
	if targetID == "" {
		return nil, contracts.ErrInvalidArgument
	}
	targetDef, ok := s.tagDefs[targetID]
	if !ok {
		return nil, contracts.ErrNotFound
	}
	srcSet := make(map[string]struct{}, len(sourceTagIDs))
	var sources []string
	for _, raw := range sourceTagIDs {
		tid := strings.TrimSpace(raw)
		if tid == "" || tid == targetID {
			continue
		}
		if _, dup := srcSet[tid]; dup {
			continue
		}
		srcSet[tid] = struct{}{}
		sources = append(sources, tid)
	}
	if len(sources) == 0 || len(sources) > contracts.MaxMergeSourceTags {
		return nil, contracts.ErrInvalidArgument
	}
	for _, src := range sources {
		if _, exists := s.tagDefs[src]; !exists {
			return nil, contracts.ErrNotFound
		}
	}
	var affectedSessions, affectedRepos uint32
	for sid, list := range s.tagBindings {
		hasTarget := false
		matched := false
		var earliestTs int64
		origin := contracts.TagOriginAI
		var model, reason string
		var kept []*contracts.SessionTagBindingRecord
		for _, b := range list {
			if b.TagID == targetID {
				hasTarget = true
			}
			if _, isSrc := srcSet[b.TagID]; isSrc {
				if !matched || b.CreatedUnixMs < earliestTs {
					earliestTs = b.CreatedUnixMs
					if origin != contracts.TagOriginUser {
						model = b.TaggedByModel
						reason = b.Reason
					}
				}
				matched = true
				if b.Origin == contracts.TagOriginUser {
					origin = contracts.TagOriginUser
					model = ""
					reason = ""
				}
				continue
			}
			kept = append(kept, b)
		}
		if matched {
			affectedSessions++
			if !hasTarget {
				kept = append(kept, &contracts.SessionTagBindingRecord{
					SessionID:     sid,
					TagID:         targetID,
					Name:          targetDef.Name,
					Icon:          targetDef.Icon,
					ColorToken:    targetDef.ColorToken,
					Origin:        origin,
					TaggedByModel: model,
					Reason:        reason,
					CreatedUnixMs: earliestTs,
				})
			}
			s.tagBindings[sid] = kept
		}
	}
	for rid, list := range s.repoTagBindings {
		hasTarget := false
		matched := false
		var kept []string
		for _, id := range list {
			if id == targetID {
				hasTarget = true
			}
			if _, isSrc := srcSet[id]; isSrc {
				matched = true
				continue
			}
			kept = append(kept, id)
		}
		if matched {
			affectedRepos++
			if !hasTarget {
				kept = append(kept, targetID)
			}
			s.repoTagBindings[rid] = kept
			if repo, exists := s.repos[rid]; exists {
				refs := s.repoTagsLocked(rid)
				repo.TagRefs = refs
				repo.Tags = memRepoTagNames(refs)
			}
		}
	}
	for _, src := range sources {
		delete(s.tagDefs, src)
	}
	cp := *targetDef
	return &contracts.MergeTagDefinitionsResult{
		TargetTag:            &cp,
		MergedSourceCount:    uint32(len(sources)),
		AffectedSessionCount: affectedSessions,
		AffectedRepoCount:    affectedRepos,
	}, nil
}

func (s *memStore) BatchUpdateSessionTags(_ context.Context, sessionIDs, addTagIDs, removeTagIDs []string) (*contracts.BatchUpdateSessionTagsResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(sessionIDs) == 0 || len(sessionIDs) > contracts.MaxBatchTargets {
		return nil, contracts.ErrInvalidArgument
	}
	addSet := make(map[string]struct{}, len(addTagIDs))
	var uniqueAdd []string
	for _, raw := range addTagIDs {
		tid := strings.TrimSpace(raw)
		if tid == "" {
			continue
		}
		if _, ok := s.tagDefs[tid]; !ok {
			return nil, contracts.ErrNotFound
		}
		if _, dup := addSet[tid]; !dup {
			addSet[tid] = struct{}{}
			uniqueAdd = append(uniqueAdd, tid)
		}
	}
	removeSet := make(map[string]struct{}, len(removeTagIDs))
	for _, raw := range removeTagIDs {
		tid := strings.TrimSpace(raw)
		if tid == "" {
			continue
		}
		if _, alsoAdd := addSet[tid]; !alsoAdd {
			removeSet[tid] = struct{}{}
		}
	}
	res := &contracts.BatchUpdateSessionTagsResult{}
	seenSess := make(map[string]struct{}, len(sessionIDs))
	now := time.Now().UnixMilli()
	for _, rawSID := range sessionIDs {
		sid := strings.TrimSpace(rawSID)
		if sid == "" {
			continue
		}
		if _, dup := seenSess[sid]; dup {
			continue
		}
		seenSess[sid] = struct{}{}
		sess, ok := s.sessions[sid]
		if !ok || sess.ArchivedUnixMs != 0 {
			res.SkippedArchivedCount++
			continue
		}
		existing := s.sessionTagsLocked(sid)
		var kept []*contracts.SessionTagBindingRecord
		var removed []*contracts.SessionTagBindingRecord
		keptSet := make(map[string]struct{}, len(existing))
		for _, b := range existing {
			if _, rm := removeSet[b.TagID]; rm {
				removed = append(removed, b)
				continue
			}
			kept = append(kept, b)
			keptSet[b.TagID] = struct{}{}
		}
		var toAdd []string
		for _, tid := range uniqueAdd {
			if _, exists := keptSet[tid]; !exists {
				toAdd = append(toAdd, tid)
			}
		}
		if len(kept)+len(toAdd) > contracts.MaxSessionTags {
			res.SkippedLimitCount++
			toAdd = nil
		}
		var added []*contracts.SessionTagBindingRecord
		for i, tid := range toAdd {
			def := s.tagDefs[tid]
			b := &contracts.SessionTagBindingRecord{
				SessionID:     sid,
				TagID:         tid,
				Name:          def.Name,
				Icon:          def.Icon,
				ColorToken:    def.ColorToken,
				Origin:        contracts.TagOriginUser,
				CreatedUnixMs: now + int64(i),
			}
			kept = append(kept, b)
			added = append(added, b)
		}
		if len(removed) > 0 || len(added) > 0 {
			s.tagBindings[sid] = kept
			res.UpdatedCount++
			res.Changes = append(res.Changes, &contracts.SessionTagBatchChange{
				SessionID: sid,
				Added:     added,
				Removed:   removed,
			})
		}
	}
	return res, nil
}

func (s *memStore) GetSessionTags(_ context.Context, sessionID string) ([]*contracts.SessionTagBindingRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sessionTagsLocked(sessionID), nil
}

func (s *memStore) sessionTagsLocked(sessionID string) []*contracts.SessionTagBindingRecord {
	var out []*contracts.SessionTagBindingRecord
	for _, b := range s.tagBindings[sessionID] {
		def, ok := s.tagDefs[b.TagID]
		if !ok {
			continue
		}
		cp := *b
		cp.Name = def.Name
		cp.Icon = def.Icon
		cp.ColorToken = def.ColorToken
		out = append(out, &cp)
	}
	return out
}

func (s *memStore) ReplaceUserSessionTags(_ context.Context, sessionID string, tagIDs []string) (added, removed, current []*contracts.SessionTagBindingRecord, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.sessions[sessionID]; !ok {
		return nil, nil, nil, contracts.ErrNotFound
	}
	seen := make(map[string]struct{}, len(tagIDs))
	var unique []string
	for _, raw := range tagIDs {
		tid := strings.TrimSpace(raw)
		if tid == "" {
			continue
		}
		if _, dup := seen[tid]; dup {
			continue
		}
		seen[tid] = struct{}{}
		unique = append(unique, tid)
	}
	if len(unique) > contracts.MaxSessionTags {
		return nil, nil, nil, contracts.ErrInvalidArgument
	}
	for _, tid := range unique {
		if _, ok := s.tagDefs[tid]; !ok {
			return nil, nil, nil, contracts.ErrNotFound
		}
	}

	existing := s.sessionTagsLocked(sessionID)
	existingByID := make(map[string]*contracts.SessionTagBindingRecord, len(existing))
	var next []*contracts.SessionTagBindingRecord
	for _, b := range existing {
		existingByID[b.TagID] = b
		if _, keep := seen[b.TagID]; keep {
			cp := *b
			next = append(next, &cp)
		} else {
			removed = append(removed, b)
		}
	}
	now := time.Now().UnixMilli()
	for i, tid := range unique {
		if _, exists := existingByID[tid]; exists {
			continue
		}
		def := s.tagDefs[tid]
		rec := &contracts.SessionTagBindingRecord{
			SessionID:     sessionID,
			TagID:         tid,
			Name:          def.Name,
			Icon:          def.Icon,
			ColorToken:    def.ColorToken,
			Origin:        contracts.TagOriginUser,
			CreatedUnixMs: now + int64(i),
		}
		next = append(next, rec)
		cp := *rec
		added = append(added, &cp)
	}
	s.tagBindings[sessionID] = next
	return added, removed, s.sessionTagsLocked(sessionID), nil
}

func (s *memStore) AddSessionTags(_ context.Context, sessionID string, bindings []*contracts.SessionTagBindingRecord) ([]*contracts.SessionTagBindingRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.sessions[sessionID]; !ok {
		return nil, contracts.ErrNotFound
	}
	existing := s.tagBindings[sessionID]
	existingSet := make(map[string]struct{}, len(existing))
	for _, b := range existing {
		existingSet[b.TagID] = struct{}{}
	}
	var toAdd []*contracts.SessionTagBindingRecord
	for _, b := range bindings {
		if b == nil || strings.TrimSpace(b.TagID) == "" {
			continue
		}
		if _, ok := s.tagDefs[b.TagID]; !ok {
			return nil, contracts.ErrNotFound
		}
		if _, exists := existingSet[b.TagID]; exists {
			continue
		}
		existingSet[b.TagID] = struct{}{}
		cp := *b
		cp.SessionID = sessionID
		cp.Origin = contracts.NormalizeTagOrigin(b.Origin)
		if cp.CreatedUnixMs == 0 {
			cp.CreatedUnixMs = time.Now().UnixMilli()
		}
		toAdd = append(toAdd, &cp)
	}
	if len(existing)+len(toAdd) > contracts.MaxSessionTags {
		return nil, contracts.ErrInvalidArgument
	}
	s.tagBindings[sessionID] = append(existing, toAdd...)
	return s.sessionTagsLocked(sessionID), nil
}

func (s *memStore) RemoveSessionTags(_ context.Context, sessionID string, tagIDs []string) ([]*contracts.SessionTagBindingRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.sessions[sessionID]; !ok {
		return nil, contracts.ErrNotFound
	}
	drop := make(map[string]struct{}, len(tagIDs))
	for _, id := range tagIDs {
		drop[strings.TrimSpace(id)] = struct{}{}
	}
	var kept []*contracts.SessionTagBindingRecord
	for _, b := range s.tagBindings[sessionID] {
		if _, rm := drop[b.TagID]; !rm {
			kept = append(kept, b)
		}
	}
	s.tagBindings[sessionID] = kept
	return s.sessionTagsLocked(sessionID), nil
}

func (s *memStore) RecordContextDelta(_ context.Context, rec *contracts.ContextDeltaRecord) error {
	if rec == nil || strings.TrimSpace(rec.SessionID) == "" || strings.TrimSpace(rec.TargetKey) == "" {
		return contracts.ErrInvalidArgument
	}
	cat, err := contracts.ValidateContextDeltaCategory(rec.Category)
	if err != nil {
		return err
	}
	op, err := contracts.ValidateContextDeltaOp(rec.Op)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.sessions[rec.SessionID]; !ok {
		return contracts.ErrNotFound
	}
	list := s.contextDeltas[rec.SessionID]
	for i, existing := range list {
		if existing.ConsumedTurnID != "" || existing.Category != cat || existing.TargetKey != rec.TargetKey {
			continue
		}
		if existing.Op != op {
			s.contextDeltas[rec.SessionID] = append(list[:i], list[i+1:]...)
			return nil
		}
		existing.DisplayLabel = rec.DisplayLabel
		return nil
	}
	cp := *rec
	if cp.DeltaID == "" {
		cp.DeltaID = "cd_" + uuid.NewString()
	}
	cp.Category = cat
	cp.Op = op
	if cp.CreatedUnixMs == 0 {
		cp.CreatedUnixMs = time.Now().UnixMilli()
	}
	cp.ConsumedTurnID = ""
	s.contextDeltas[rec.SessionID] = append(list, &cp)
	return nil
}

func (s *memStore) ListPendingContextDeltas(_ context.Context, sessionID string) ([]*contracts.ContextDeltaRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*contracts.ContextDeltaRecord
	for _, d := range s.contextDeltas[sessionID] {
		if d.ConsumedTurnID == "" {
			cp := *d
			out = append(out, &cp)
		}
	}
	return out, nil
}

func (s *memStore) ConsumeContextDeltas(_ context.Context, sessionID, turnID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, d := range s.contextDeltas[sessionID] {
		if d.ConsumedTurnID == "" {
			d.ConsumedTurnID = turnID
		}
	}
	return nil
}

func (s *memStore) CountPendingContextDeltas(_ context.Context, sessionID string) (uint32, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var count uint32
	for _, d := range s.contextDeltas[sessionID] {
		if d.ConsumedTurnID == "" {
			count++
		}
	}
	return count, nil
}

func (s *memStore) SaveTurnCheckpoint(_ context.Context, _ contracts.TurnRollbackAnchor) error {
	return nil
}

func (s *memStore) ListTurnCheckpoints(_ context.Context, _, _ string) ([]contracts.TurnRollbackAnchor, error) {
	return nil, nil
}

func (s *memStore) ListAllActiveMessages(_ context.Context, sessionID string) ([]*contracts.StoredMessage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	msgs := s.messages[sessionID]
	out := make([]*contracts.StoredMessage, len(msgs))
	copy(out, msgs)
	return out, nil
}

func (s *memStore) ListSupersededMessages(_ context.Context, _ string, _ uint64) ([]*contracts.StoredMessage, error) {
	return nil, nil
}

func (s *memStore) CommitRollbackTx(_ context.Context, _ contracts.CommitRollbackParams) (uint64, error) {
	return 0, contracts.ErrUnsupported
}

func (s *memStore) CommitRedoTx(_ context.Context, _ contracts.CommitRedoParams) (uint64, error) {
	return 0, contracts.ErrUnsupported
}

func (s *memStore) MarkTurnCheckpointsPurgedTx(_ context.Context, _ string, _ []string, _ bool, _ []contracts.PendingExternalPurge) error {
	return nil
}

func (s *memStore) EnqueueExternalPurges(_ context.Context, _ []contracts.PendingExternalPurge) error {
	return nil
}

func (s *memStore) ListDueExternalPurges(_ context.Context, _ int64, _ int) ([]contracts.PendingExternalPurge, error) {
	return nil, nil
}

func (s *memStore) CompleteExternalPurge(_ context.Context, _ string) error {
	return nil
}

func (s *memStore) RescheduleExternalPurge(_ context.Context, _ string, _ int, _ int64, _ string) error {
	return nil
}

func (s *memStore) LoadLatestSessionRecapInput(_ context.Context, sessionID string, maxTurns int) (*contracts.SessionRecapManualInput, error) {
	if maxTurns <= 0 || maxTurns > 6 {
		maxTurns = 6
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.sessions[sessionID]
	if !ok {
		return nil, contracts.ErrNotFound
	}
	if rec.ParentSessionID != "" || rec.SubSessionDepth != 0 {
		return nil, contracts.ErrPreconditionFailed
	}
	var gen uint64
	var prev *corev1.SessionRecap
	if entry := s.recaps[sessionID]; entry != nil {
		gen = entry.generation
		if entry.recap != nil {
			prev = proto.Clone(entry.recap).(*corev1.SessionRecap)
		}
	}
	msgs := s.messages[sessionID]
	var assistants []*contracts.StoredMessage
	for i := len(msgs) - 1; i >= 0; i-- {
		m := msgs[i]
		if m != nil && m.Role == corev1.MessageRole_MESSAGE_ROLE_ASSISTANT && contracts.RecapText(m) != "" {
			assistants = append(assistants, m)
			if len(assistants) > maxTurns {
				break
			}
		}
	}
	if len(assistants) == 0 {
		return &contracts.SessionRecapManualInput{Generation: gen, Previous: prev}, nil
	}
	partial := false
	if len(assistants) > maxTurns {
		partial = true
		assistants = assistants[:maxTurns]
	}
	for i, j := 0, len(assistants)-1; i < j; i, j = i+1, j-1 {
		assistants[i], assistants[j] = assistants[j], assistants[i]
	}
	turns := make([]contracts.RecapTurn, 0, len(assistants))
	for _, aMsg := range assistants {
		userText := ""
		for i := len(msgs) - 1; i >= 0; i-- {
			uMsg := msgs[i]
			if uMsg != nil && uMsg.Role == corev1.MessageRole_MESSAGE_ROLE_USER && uMsg.TurnID == aMsg.TurnID && uMsg.Seq < aMsg.Seq {
				userText = contracts.RecapText(uMsg)
				break
			}
		}
		turns = append(turns, contracts.RecapTurn{
			User:      userText,
			Assistant: contracts.RecapText(aMsg),
		})
	}
	last := assistants[len(assistants)-1]
	return &contracts.SessionRecapManualInput{
		Generation:   gen,
		LatestTurnID: last.TurnID,
		LatestSeq:    last.Seq,
		Previous:     prev,
		Turns:        turns,
		Partial:      partial,
	}, nil
}

func (s *memStore) SaveManualSessionRecap(_ context.Context, sessionID string, generation uint64, recap *corev1.SessionRecap) (bool, error) {
	if recap.GetThroughSeq() == 0 || recap.GetThroughTurnId() == "" {
		return false, contracts.ErrInvalidArgument
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.sessions[sessionID]
	if !ok || rec.ParentSessionID != "" || rec.SubSessionDepth != 0 {
		return false, nil
	}
	if s.recaps == nil {
		s.recaps = make(map[string]*memRecapEntry)
	}
	entry := s.recaps[sessionID]
	if entry == nil {
		if generation != 0 {
			return false, nil
		}
		entry = &memRecapEntry{}
		s.recaps[sessionID] = entry
	} else if entry.generation != generation {
		return false, nil
	}
	entry.recap = proto.Clone(recap).(*corev1.SessionRecap)
	return true, nil
}

func (s *memStore) LoadRecentVisibleTurns(_ context.Context, sessionID string, maxTurns int) ([]contracts.RecapTurn, error) {
	if maxTurns <= 0 {
		maxTurns = 3
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	msgs := s.messages[sessionID]
	var turns []contracts.RecapTurn
	turnIdx := make(map[string]int)
	for _, m := range msgs {
		if m == nil || (m.Role != corev1.MessageRole_MESSAGE_ROLE_USER && m.Role != corev1.MessageRole_MESSAGE_ROLE_ASSISTANT) {
			continue
		}
		text := contracts.RecapText(m)
		if text == "" {
			continue
		}
		key := m.TurnID
		if key == "" {
			key = m.MessageID
		}
		idx, ok := turnIdx[key]
		if !ok {
			idx = len(turns)
			turnIdx[key] = idx
			turns = append(turns, contracts.RecapTurn{})
		}
		if m.Role == corev1.MessageRole_MESSAGE_ROLE_USER {
			if turns[idx].User == "" {
				turns[idx].User = text
			}
		} else {
			if turns[idx].Assistant == "" {
				turns[idx].Assistant = text
			} else {
				turns[idx].Assistant += "\n" + text
			}
		}
	}
	if len(turns) > maxTurns {
		turns = turns[len(turns)-maxTurns:]
	}
	return turns, nil
}

func (s *memStore) UpdateSessionCompaction(_ context.Context, sessionID string, compactedThroughSeq uint64, summary string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.sessions[sessionID]
	if !ok {
		return contracts.ErrNotFound
	}
	rec.CompactedThroughSeq = compactedThroughSeq
	rec.CompactionSummary = summary
	return nil
}

func (s *memStore) SetSessionAutoTagState(_ context.Context, sessionID string, state int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.sessions[sessionID]
	if !ok {
		return contracts.ErrNotFound
	}
	rec.AutoTagState = state
	return nil
}
