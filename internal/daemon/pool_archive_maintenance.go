package daemon

import (
	"context"
	"log/slog"
	"sort"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

type autoArchiveKey struct{}

func withAutoArchive(ctx context.Context) context.Context {
	return context.WithValue(ctx, autoArchiveKey{}, true)
}

func isAutoArchive(ctx context.Context) bool {
	return ctx.Value(autoArchiveKey{}) == true
}

// archiveMaintenanceLoop 与闲置巡检独立运行，串行执行，关闭池时取消并等待退出。
func (p *DaemonCorePool) archiveMaintenanceLoop(ctx context.Context) {
	defer close(p.archiveDoneCh)
	ticker := time.NewTicker(time.Hour)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			p.runArchiveMaintenance(ctx)
		}
	}
}

type archiveOperations interface {
	ListSessions(context.Context, *corev1.ListSessionsRequest) (*corev1.ListSessionsResponse, error)
	ArchiveSession(context.Context, *corev1.ArchiveSessionRequest) (*corev1.ArchiveSessionResponse, error)
	ReclaimArchivedWorktree(context.Context, *corev1.ReclaimArchivedWorktreeRequest) (*corev1.ReclaimArchivedWorktreeResponse, error)
}

func (p *DaemonCorePool) runArchiveMaintenance(ctx context.Context) {
	p.maintainArchives(ctx, p, time.Now().UnixMilli())
}

const archiveDayMs = int64(24 * time.Hour / time.Millisecond)

// 每轮重新读取配置，长扫描中每次写入前再确认策略未被用户关闭或修改。
func (p *DaemonCorePool) maintainArchives(ctx context.Context, ops archiveOperations, now int64) {
	store, ok := p.store.(contracts.SessionArchiveStore)
	if !ok || ctx.Err() != nil {
		return
	}
	ctx = withAutoArchive(ctx)
	if err := store.CompactArchivedSessions(ctx, now-7*archiveDayMs); err != nil {
		slog.Warn("compact archived sessions", "err", err)
	}
	if p.config == nil || ctx.Err() != nil {
		return
	}
	cfg, err := p.config.Settings(ctx)
	if err != nil || cfg == nil {
		slog.Warn("skip automatic archive: settings unavailable", "err", err)
		return
	}
	switch days := cfg.AutoArchiveIdleDays; days {
	case 7, 14, 30:
		cutoff := now - int64(days)*archiveDayMs
		rows := archiveScan(ctx, ops, corev1.SessionArchiveFilter_SESSION_ARCHIVE_FILTER_EXCLUDE)
		for _, s := range rows {
			if ctx.Err() != nil {
				return
			}
			if s.ArchivedUnixMs != 0 || s.UpdatedUnixMs <= 0 || s.UpdatedUnixMs > cutoff || !p.autoArchiveEligible(ctx, s, cutoff) {
				continue
			}
			current, err := p.config.Settings(ctx)
			if err != nil || current == nil || current.AutoArchiveIdleDays != days {
				return
			}
			if _, err := ops.ArchiveSession(ctx, &corev1.ArchiveSessionRequest{SessionId: s.SessionId}); err != nil {
				slog.Warn("auto archive session", "session_id", s.SessionId, "err", err)
			}
		}
	}
	if cfg.ArchivedWorktreeMaxCount != 0 || cfg.ArchivedWorktreeTTLDays != 0 {
		p.reclaimExpiredWorktrees(ctx, ops, store, cfg, now)
	}
}

// 先完成分页再改变归档状态，避免 offset 随归档前移；列表发生漂移时放弃本轮。
func archiveScan(ctx context.Context, ops archiveOperations, filter corev1.SessionArchiveFilter) []*corev1.SessionSummary {
	var rows []*corev1.SessionSummary
	seen := make(map[string]bool)
	var total uint32
	for ctx.Err() == nil {
		resp, err := ops.ListSessions(ctx, &corev1.ListSessionsRequest{ArchiveFilter: filter, Limit: 100, Offset: uint32(len(rows))})
		if err != nil {
			slog.Warn("scan sessions for archive", "err", err)
			return nil
		}
		if len(rows) > 0 && total != resp.GetTotal() {
			return nil
		}
		total = resp.GetTotal()
		for _, s := range resp.GetSessions() {
			if s.GetSessionId() == "" || seen[s.SessionId] || s.ParentSessionId != "" {
				return nil
			}
			seen[s.SessionId] = true
			rows = append(rows, s)
		}
		if uint32(len(rows)) == total {
			return rows
		}
		if len(resp.GetSessions()) == 0 || uint32(len(rows)) > total {
			return nil
		}
	}
	return nil
}

func (p *DaemonCorePool) autoArchiveEligible(ctx context.Context, s *corev1.SessionSummary, cutoff int64) bool {
	if s.Pinned || s.ActiveTurnId != "" || s.TurnStatus == corev1.TurnStatus_TURN_STATUS_RUNNING || s.LatestSeq > s.LastReadSeq {
		return false
	}
	// 重新读取父会话、单层子会话和待决审批；任一读取失败均不归档。
	rec, err := p.store.GetSession(ctx, s.SessionId)
	if err != nil || rec == nil || rec.ArchivedUnixMs != 0 || rec.ParentSessionID != "" || rec.UpdatedUnixMs <= 0 || rec.UpdatedUnixMs > cutoff {
		return false
	}
	children, _, err := p.store.ListSessionsFiltered(ctx, contracts.ListSessionsFilter{ParentSessionID: s.SessionId, IncludeSubsessions: true})
	if err != nil {
		return false
	}
	for _, r := range append(children, rec) {
		if r == nil || r.Pinned || r.LatestSeq > r.LastReadSeq || r.ActiveTurnID != "" ||
			r.TurnStatus == corev1.TurnStatus_TURN_STATUS_RUNNING ||
			r.SubSessionState == contracts.SubSessionStateRunning || r.SubSessionState == contracts.SubSessionStateWaitingApproval {
			return false
		}
		pending, err := p.store.ListPendingApprovals(ctx, r.SessionID)
		if err != nil || len(pending) > 0 {
			return false
		}
	}
	return true
}

func (p *DaemonCorePool) reclaimExpiredWorktrees(ctx context.Context, ops archiveOperations, store contracts.SessionArchiveStore, cfg *contracts.SettingsConfig, now int64) {
	rows := archiveScan(ctx, ops, corev1.SessionArchiveFilter_SESSION_ARCHIVE_FILTER_ONLY)
	const present = corev1.ArchiveWorktreeState_ARCHIVE_WORKTREE_STATE_PRESENT
	candidates := rows[:0]
	var remaining uint64
	for _, s := range rows {
		if ctx.Err() != nil {
			return
		}
		if s.ArchivedUnixMs <= 0 || s.ArchivedUnixMs > now || s.Pinned || !s.HasArchiveSnapshot || s.ArchiveWorktreeState != present {
			continue
		}
		snap, err := store.GetSessionArchiveSnapshot(ctx, s.SessionId)
		if err != nil || snap.GetArchivedUnixMs() != s.ArchivedUnixMs || snap.GetSessionId() != s.SessionId {
			continue
		}
		var count uint64
		for _, m := range snap.GitMounts {
			if m == nil || len(m.SkippedLargeFiles) != 0 || (m.IsWorktree && m.WasDirty) {
				count = 0
				break
			}
			if m.IsWorktree && m.CurrentWorktreeState == present {
				count++
			}
		}
		if count > 0 {
			remaining += count
			candidates = append(candidates, s)
		}
	}
	sort.SliceStable(candidates, func(i, j int) bool { return candidates[i].ArchivedUnixMs < candidates[j].ArchivedUnixMs })
	limit, ttl := cfg.ArchivedWorktreeMaxCount, cfg.ArchivedWorktreeTTLDays
	for _, s := range candidates {
		overQuota := limit > 0 && remaining > uint64(limit)
		expired := ttl > 0 && s.ArchivedUnixMs <= now-int64(ttl)*archiveDayMs
		if ctx.Err() != nil || (!overQuota && !expired) {
			return
		}
		current, err := p.config.Settings(ctx)
		if err != nil || current == nil || current.ArchivedWorktreeMaxCount != limit || current.ArchivedWorktreeTTLDays != ttl {
			return
		}
		// 扫描期间可能发生了恢复、重新归档或置顶。代次变化时配额也可能已过时。
		rec, err := p.store.GetSession(ctx, s.SessionId)
		if err != nil || rec == nil || rec.Pinned || rec.ArchivedUnixMs != s.ArchivedUnixMs {
			return
		}
		// 由回收入口在执行时复核快照、独占、受管和干净状态，绝不强制丢弃。
		resp, err := ops.ReclaimArchivedWorktree(ctx, &corev1.ReclaimArchivedWorktreeRequest{SessionId: s.SessionId})
		if err != nil {
			slog.Warn("auto reclaim worktree", "session_id", s.SessionId, "err", err)
			continue
		}
		if resp.GetReclaimed() && resp.GetFreedWorktreeCount() == 0 {
			return // 无法确认剩余配额，等下一轮重新计数。
		}
		remaining -= min(remaining, resp.GetFreedWorktreeCount())
	}
}
