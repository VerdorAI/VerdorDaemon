//go:build unix

package daemon

import (
	"context"
	"sync"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/protobuf/proto"
)

// memStore 为内部单测提供基于互斥锁的内存态 [contracts.Store] 替身，模拟原子序列号与审批仲裁。
type memStore struct {
	mu             sync.Mutex
	sessions       map[string]*contracts.SessionRecord
	events         map[string][]*contracts.StoredEvent
	messages       map[string][]*contracts.StoredMessage
	approvals      map[string]*contracts.ApprovalRecord
	repos          map[string]*contracts.RegisteredRepoRecord
	projects       map[string]*contracts.ProjectRecord
	mounts         map[string]*contracts.ProjectMountRecord
	mountRevisions []*contracts.ProjectMountRevisionRecord
}

func newMemStore() *memStore {
	return &memStore{
		sessions:  make(map[string]*contracts.SessionRecord),
		events:    make(map[string][]*contracts.StoredEvent),
		messages:  make(map[string][]*contracts.StoredMessage),
		approvals: make(map[string]*contracts.ApprovalRecord),
		repos:     make(map[string]*contracts.RegisteredRepoRecord),
		projects:  make(map[string]*contracts.ProjectRecord),
		mounts:    make(map[string]*contracts.ProjectMountRecord),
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
		cp := *r
		list = append(list, &cp)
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
			rec.Usage.ThoughtTokens += upd.UsageDelta.ThoughtTokens
			rec.Usage.CostUSD += upd.UsageDelta.CostUSD
		}
		if upd.ConfigOptions != nil {
			rec.ConfigOptions = contracts.CloneSessionConfigOptions(*upd.ConfigOptions)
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
	return nil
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

func (s *memStore) IntegrityCheck(_ context.Context) error { return nil }
func (s *memStore) Close() error                           { return nil }
