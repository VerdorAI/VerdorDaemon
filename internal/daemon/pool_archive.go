package daemon

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/google/uuid"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func logArchiveFailure(op, sessionID string, force bool, err error) {
	if err == nil {
		return
	}
	code := status.Code(err)
	var reason string
	if st, ok := status.FromError(err); ok {
		for _, detail := range st.Details() {
			if info, ok := detail.(*errdetails.ErrorInfo); ok && info.GetReason() != "" {
				reason = info.GetReason()
				break
			}
		}
	}
	slog.Warn("archive operation failed",
		"op", op,
		"session_id", sessionID,
		"force", force,
		"grpc_code", code.String(),
		"reason", reason,
		"error", err,
	)
}

// sessionArchiveGate 只保留在途会话。正数是普通命令计数，-1 是生命周期独占操作。
// 不在互斥锁中等待引擎或 Git，也不在 Actor 回调中等待另一个 RPC 释放租约。
type sessionArchiveGate struct {
	mu     sync.Mutex
	active map[string]int
}

func (g *sessionArchiveGate) enter(id string, exclusive bool) (func(), error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.active == nil {
		g.active = make(map[string]int)
	}
	if g.active[id] < 0 || (exclusive && g.active[id] > 0) {
		return nil, status.Error(codes.Aborted, "session lifecycle operation in progress; retry")
	}
	if exclusive {
		g.active[id] = -1
	} else {
		g.active[id]++
	}
	return func() {
		g.mu.Lock()
		defer g.mu.Unlock()
		if g.active[id] <= 1 {
			delete(g.active, id)
		} else {
			g.active[id]--
		}
	}, nil
}

func (p *DaemonCorePool) isArchived(ctx context.Context, id string) bool {
	if _, ok := p.store.(contracts.SessionArchiveStore); !ok {
		return false
	}
	rec, err := p.store.GetSession(ctx, id)
	return err == nil && rec.ArchivedUnixMs != 0
}

func (p *DaemonCorePool) beginSessionWrite(ctx context.Context, id string) (func(), error) {
	leave, err := p.archiveGate.enter(id, false)
	if err != nil {
		return nil, err
	}
	if _, ok := p.store.(contracts.SessionArchiveStore); ok {
		r, err := p.store.GetSession(ctx, id)
		if err != nil {
			leave()
			return nil, mapDomainError(err)
		}
		if r.ArchivedUnixMs != 0 {
			leave()
			return nil, errorWithReason(codes.FailedPrecondition, "SESSION_ARCHIVED_READ_ONLY", "archived session is read-only")
		}
	}
	return leave, nil
}

func (p *DaemonCorePool) archives(id string) (contracts.SessionArchiveStore, error) {
	if strings.TrimSpace(id) == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}
	s, ok := p.store.(contracts.SessionArchiveStore)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "session archives unavailable")
	}
	return s, nil
}

// ArchiveSession 冻结主会话与直属子会话。先预检整个集合，再中止已确认的任务，最终由 SQLite 一次提交。
func (p *DaemonCorePool) ArchiveSession(ctx context.Context, req *corev1.ArchiveSessionRequest) (resp *corev1.ArchiveSessionResponse, err error) {
	id := req.GetSessionId()
	defer func() {
		if err != nil {
			logArchiveFailure("archive", id, req.GetForce(), err)
		}
	}()
	store, err := p.archives(id)
	if err != nil {
		return nil, err
	}
	leave, err := p.archiveGate.enter(id, true)
	if err != nil {
		return nil, err
	}
	defer leave()
	end, err := p.beginParentDelete(ctx, id)
	if err != nil {
		return nil, err
	}
	defer end()
	rec, err := p.store.GetSession(ctx, id)
	if err != nil {
		return nil, mapDomainError(err)
	}
	if rec.ParentSessionID != "" {
		return nil, errorWithReason(codes.FailedPrecondition, "ARCHIVE_PARENT_REQUIRED", "archive the parent session instead")
	}
	if rec.ArchivedUnixMs != 0 {
		snap, err := store.GetSessionArchiveSnapshot(ctx, id)
		if err != nil {
			return nil, mapDomainError(err)
		}
		return &corev1.ArchiveSessionResponse{Session: p.buildSessionSummary(ctx, rec, nil), Snapshot: snap, ArchivedSubsessionCount: snap.ArchivedSubsessionCount}, nil
	}
	children, err := p.store.ListChildSessions(ctx, id)
	if err != nil {
		return nil, mapDomainError(err)
	}
	batch := []*contracts.SessionRecord{rec}
	for _, child := range children {
		if child.ArchivedUnixMs != 0 {
			continue
		}
		done, err := p.archiveGate.enter(child.SessionID, true)
		if err != nil {
			return nil, err
		}
		defer done()
		batch = append(batch, child)
	}
	force := req.Force && !isAutoArchive(ctx)
	var previous []*corev1.SessionArchiveSnapshot
	generation := time.Now().UnixMilli()
	for _, r := range batch {
		if err := p.preflightArchive(ctx, r, force); err != nil {
			return nil, err
		}
		prev, err := store.GetSessionArchiveSnapshot(ctx, r.SessionID)
		if err != nil && !errors.Is(err, contracts.ErrNotFound) {
			return nil, mapDomainError(err)
		}
		if prev != nil {
			previous = append(previous, prev)
			generation = max(generation, prev.ArchivedUnixMs+1)
		}
	}
	for i, r := range batch {
		if force {
			if err := p.stopArchiveTurn(ctx, r); err != nil {
				return nil, err
			}
		}
		if err := p.closeArchiveActor(ctx, r.SessionID); err != nil {
			return nil, err
		}
		if p.background != nil {
			if _, err := p.background.KillBySession(r.SessionID); err != nil {
				return nil, mapDomainError(err)
			}
		}
		p.cleanupSessionRuntime(ctx, r.SessionID, r.ProjectID, r.EffectiveCWD)
		batch[i], err = p.store.GetSession(ctx, r.SessionID)
		if err != nil {
			return nil, mapDomainError(err)
		}
		if err := p.preflightArchive(ctx, batch[i], false); err != nil {
			return nil, err
		}
	}
	var snapshots []*corev1.SessionArchiveSnapshot
	committed := false
	defer func() {
		if committed {
			return
		}
		clean, cancel := context.WithTimeout(context.WithoutCancel(ctx), 20*time.Second)
		defer cancel()
		for _, snap := range snapshots {
			p.discardArchiveAssets(clean, snap)
		}
	}()
	for _, r := range batch {
		snap := &corev1.SessionArchiveSnapshot{SessionId: r.SessionID, ArchivedUnixMs: generation, ArchiveReason: "manual", FrozenTitle: r.Title, FrozenTags: r.Tags, FrozenLatestSeq: r.LatestSeq}
		if isAutoArchive(ctx) {
			snap.ArchiveReason = "auto_idle"
		}
		snapshots = append(snapshots, snap)
	}
	if err := p.captureArchiveBatch(ctx, batch, snapshots); err != nil {
		return nil, err
	}
	snapshots[0].ArchivedSubsessionCount = uint32(len(batch) - 1)
	if err := store.ArchiveSessions(ctx, snapshots); err != nil {
		return nil, mapDomainError(err)
	}
	committed = true
	p.notifyPurgeWorker()
	for _, r := range batch {
		p.archiveOrphanProjection(ctx, r.ProjectID)
		p.archiveNotice(r, "archived")
	}
	for _, old := range previous {
		p.discardArchiveAssets(ctx, old)
	}
	rec, err = p.store.GetSession(ctx, id)
	if err != nil {
		return nil, mapDomainError(err)
	}
	resp = &corev1.ArchiveSessionResponse{Snapshot: snapshots[0], ArchivedSubsessionCount: snapshots[0].ArchivedSubsessionCount, Session: p.buildSessionSummary(ctx, rec, nil)}
	if req.ReclaimWorktree {
		// 快照已成功提交。释放失败不能把已归档误报为归档失败，用户可单独重试释放。
		result, reclaimErr := p.reclaimArchive(ctx, store, rec, snapshots[0], false)
		if reclaimErr == nil {
			resp.WorktreeReclaimed = result.Reclaimed
			resp.Session = result.Session
		} else {
			slog.Warn("archive kept worktree", "session_id", id, "error", reclaimErr)
		}
	}
	return resp, nil
}

func (p *DaemonCorePool) preflightArchive(ctx context.Context, r *contracts.SessionRecord, force bool) error {
	p.mu.RLock()
	a := p.actors[r.SessionID]
	restoring := p.restoring[r.SessionID] != nil
	p.mu.RUnlock()
	if restoring || (a != nil && (a.waking.Load() || a.queuedTurnCount.Load() > 0)) {
		return errorWithReason(codes.FailedPrecondition, "SESSION_HAS_PENDING_DELIVERIES", "session has pending commands or is waking up")
	}
	// 持久化队列在冷会话中也可能有待取回的消息，不能只看 Actor 的内存计数。
	if store, ok := p.store.(contracts.DeliveryStore); ok {
		rows, err := store.ListDeliveries(ctx, r.SessionID)
		if err != nil {
			return mapDomainError(err)
		}
		for _, row := range rows {
			if row.State == "pending" || row.State == "dispatching" {
				return errorWithReason(codes.FailedPrecondition, "SESSION_HAS_PENDING_DELIVERIES", "session has pending deliveries")
			}
		}
	}
	pending, err := p.store.ListPendingApprovals(ctx, r.SessionID)
	if err != nil {
		return mapDomainError(err)
	}
	if !force && (r.ActiveTurnID != "" || r.TurnStatus == corev1.TurnStatus_TURN_STATUS_RUNNING || len(pending) > 0 || (a != nil && a.ActiveTurnID() != "")) {
		return errorWithReason(codes.FailedPrecondition, "SESSION_BUSY_CONFIRM_REQUIRED", "session or child is running or awaiting approval; confirm interruption before archiving")
	}
	if isAutoArchive(ctx) && (r.Pinned || r.LastReadSeq < r.LatestSeq || r.SubSessionState == contracts.SubSessionStateRunning || r.SubSessionState == contracts.SubSessionStateWaitingApproval) {
		return errorWithReason(codes.FailedPrecondition, "SESSION_NEEDS_ATTENTION", "session needs attention")
	}
	return nil
}

func (p *DaemonCorePool) stopArchiveTurn(ctx context.Context, r *contracts.SessionRecord) error {
	p.mu.RLock()
	a := p.actors[r.SessionID]
	p.mu.RUnlock()
	if a != nil && a.ActiveTurnID() != "" {
		_, err := a.SendCommand(ctx, &corev1.SendSessionCommandRequest{SessionId: r.SessionID, ClientCmdId: uuid.NewString(), Command: &corev1.SendSessionCommandRequest_Interrupt{Interrupt: &corev1.InterruptCommand{Reason: "session archived"}}}, ExtractClientIdentity(ctx))
		if err != nil {
			return err
		}
	}
	p.cancelAllSessionPendingApprovals(ctx, r.SessionID, "session archived")
	if a != nil && a.ActiveTurnID() != "" {
		wait, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		tick := time.NewTicker(25 * time.Millisecond)
		defer tick.Stop()
		for a.ActiveTurnID() != "" {
			select {
			case <-wait.Done():
				return errorWithReason(codes.FailedPrecondition, "ARCHIVE_TURN_STOP_TIMEOUT", "turn did not stop; session kept active")
			case <-tick.C:
			}
		}
	}
	return nil
}

func (p *DaemonCorePool) closeArchiveActor(ctx context.Context, id string) error {
	p.mu.Lock()
	a := p.actors[id]
	delete(p.actors, id)
	p.mu.Unlock()
	if a != nil {
		if err := a.Close(ctx); err != nil {
			return mapDomainError(err)
		}
	}
	return p.waitSessionHibernateDone(ctx, id)
}

func (p *DaemonCorePool) archiveNotice(r *contracts.SessionRecord, action string) {
	p.noticeBus.PublishSessionChanged(&corev1.SessionChangedNotice{SessionId: r.SessionID, Action: action, Title: r.Title, TurnStatus: r.TurnStatus, LatestSeq: r.LatestSeq})
}
