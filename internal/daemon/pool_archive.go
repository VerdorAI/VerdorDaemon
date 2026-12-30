package daemon

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/google/uuid"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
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

type archiveReasonKey struct{}

func withArchiveReason(ctx context.Context, reason string) context.Context {
	if strings.TrimSpace(reason) == "" {
		return ctx
	}
	return context.WithValue(ctx, archiveReasonKey{}, strings.TrimSpace(reason))
}

func archiveReasonFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	if s, ok := ctx.Value(archiveReasonKey{}).(string); ok {
		return s
	}
	return ""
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

func validateArchiveWorktreeAction(action corev1.ArchiveWorktreeAction) error {
	switch action {
	case corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_UNSPECIFIED,
		corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_SNAPSHOT_AND_REMOVE,
		corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_KEEP_WORKTREE,
		corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_FORCE_REMOVE_WITHOUT_SNAPSHOT:
		return nil
	default:
		return status.Errorf(codes.InvalidArgument, "unknown archive worktree action %d", action)
	}
}

func resolveMountWorktreeAction(req *corev1.ArchiveSessionRequest, mountKey string) corev1.ArchiveWorktreeAction {
	if req != nil {
		if overrides := req.GetMountWorktreeActions(); len(overrides) > 0 {
			if act, ok := overrides[mountKey]; ok && act != corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_UNSPECIFIED {
				return act
			}
		}
		if act := req.GetWorktreeAction(); act != corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_UNSPECIFIED {
			return act
		}
		if req.GetReclaimWorktree() {
			return corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_SNAPSHOT_AND_REMOVE
		}
	}
	return corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_KEEP_WORKTREE
}

func requestHasForceRemoveAction(req *corev1.ArchiveSessionRequest) bool {
	if req == nil {
		return false
	}
	if req.GetWorktreeAction() == corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_FORCE_REMOVE_WITHOUT_SNAPSHOT {
		return true
	}
	for _, act := range req.GetMountWorktreeActions() {
		if act == corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_FORCE_REMOVE_WITHOUT_SNAPSHOT {
			return true
		}
	}
	return false
}

// ==============================
// 导出会话归档入口（design/0042）
// ==============================

// ArchiveSession 冻结主会话与直属子会话。
//
// 遵循 design/0042 正序编排（根治 BUG 0185 G1 & G5）：
//   - 直挂主仓（is_worktree == false）绝不进入 Git 快照采集，仅留痕轻量只读 MainRepoNotices；
//   - 空闲会话先完成受管工作树只读采集与暂存，采集失败时原 SessionActor 与后台进程 100% 完好无损；
//   - 运行中会话（force == true）先中止在途回合与审批，再采集工作树，避免并发写撕裂；
//   - SQLite 事务提交成功后，再按选定动作安全移除或显式强删独占受管工作树。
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
	if err := validateArchiveWorktreeAction(req.GetWorktreeAction()); err != nil {
		return nil, err
	}
	for _, act := range req.GetMountWorktreeActions() {
		if err := validateArchiveWorktreeAction(act); err != nil {
			return nil, err
		}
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
		return nil, errorWithReason(codes.FailedPrecondition, string(contracts.ReasonArchiveParentRequired), "archive the parent session instead")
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

	autoArchive := isAutoArchive(ctx)
	force := req.GetForce() && !autoArchive
	clearDeliveries := req.GetClearPendingDeliveries() && !autoArchive

	// 强删确认位前置校验：自动归档严禁无快照强删；手动强删必须显式勾选二次确认。
	if requestHasForceRemoveAction(req) {
		if autoArchive || !req.GetConfirmDiscardUntrackedOrUnsnapshotable() {
			return nil, errorWithReason(
				codes.FailedPrecondition,
				string(contracts.ReasonArchiveForceConfirmRequired),
				"explicit confirmation is required to force-remove a worktree without snapshot",
			)
		}
	}

	var (
		previous      []*corev1.SessionArchiveSnapshot
		needsStopTurn bool
	)
	generation := time.Now().UnixMilli()
	for _, r := range batch {
		if err := p.preflightArchive(ctx, r, force, clearDeliveries); err != nil {
			return nil, err
		}
		if p.sessionHasActiveTurnOrApprovals(ctx, r) {
			needsStopTurn = true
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

	// 拆分主项目直挂仓（is_worktree == false）与受管工作树（is_worktree == true），并前置复核强删四道红线。
	mainMountsBySession := make([][]*contracts.ProjectMountRecord, len(batch))
	wtMountsBySession := make([][]*contracts.ProjectMountRecord, len(batch))
	for i, r := range batch {
		mounts, err := p.archiveMounts(ctx, r)
		if err != nil {
			return nil, err
		}
		for _, m := range mounts {
			if m == nil {
				continue
			}
			if m.IsWorktree {
				wtMountsBySession[i] = append(wtMountsBySession[i], m)
			} else {
				mainMountsBySession[i] = append(mainMountsBySession[i], m)
			}
		}
	}

	parentActions := make(map[string]corev1.ArchiveWorktreeAction, len(wtMountsBySession[0]))
	if err := p.validateArchiveForceRemoveTargets(ctx, rec, mainMountsBySession[0], wtMountsBySession[0], req, parentActions); err != nil {
		return nil, err
	}

	// 运行中会话须先中止在途回合与审批再采集工作树，避免并发写撕裂；
	// 空闲会话则在销毁 Actor 与后台进程之前先完成只读采集与暂存（根治 BUG 0185 G5）。
	if needsStopTurn && force {
		for _, r := range batch {
			if err := p.stopArchiveTurn(ctx, r); err != nil {
				return nil, err
			}
		}
	}

	// 阶段 3 轻量只读主仓提醒采集（零阻断）+ 阶段 4 受管工作树只读采集与暂存（不含 Ref 钉扎）。
	mainNoticesBySession := make([][]*corev1.ArchiveMainRepoNotice, len(batch))
	for i := range batch {
		mainNoticesBySession[i] = collectArchiveMainRepoNotices(ctx, mainMountsBySession[i])
	}

	prepared, err := p.prepareArchiveBatch(ctx, batch, wtMountsBySession, parentActions)
	if err != nil {
		return nil, err
	}
	committed := false
	var snapshots []*corev1.SessionArchiveSnapshot
	defer func() {
		if committed {
			return
		}
		clean, cancel := context.WithTimeout(context.WithoutCancel(ctx), 20*time.Second)
		defer cancel()
		prepared.cleanup(clean)
		for _, snap := range snapshots {
			p.discardArchiveAssets(clean, snap)
		}
	}()

	// 所有受管工作树采集与暂存均已就绪，此时再安全关停 Actor、停会话后台任务、清理队列与运行时投影。
	for i, r := range batch {
		if err := p.closeArchiveActor(ctx, r.SessionID); err != nil {
			return nil, err
		}
		if p.background != nil {
			if _, err := p.background.KillBySession(r.SessionID); err != nil {
				return nil, mapDomainError(err)
			}
		}
		if clearDeliveries {
			if err := p.clearPendingSessionDeliveries(ctx, r.SessionID); err != nil {
				return nil, err
			}
		}
		p.cleanupSessionRuntime(ctx, r.SessionID, r.ProjectID, r.EffectiveCWD)
		batch[i], err = p.store.GetSession(ctx, r.SessionID)
		if err != nil {
			return nil, mapDomainError(err)
		}
		if err := p.preflightArchive(ctx, batch[i], false, false); err != nil {
			return nil, err
		}
	}

	archiveReason := archiveReasonFromContext(ctx)
	if archiveReason == "" {
		if autoArchive {
			archiveReason = "auto_idle"
		} else {
			archiveReason = "manual"
		}
	}

	for i, r := range batch {
		snap := &corev1.SessionArchiveSnapshot{
			SessionId:       r.SessionID,
			ArchivedUnixMs:  generation,
			ArchiveReason:   archiveReason,
			FrozenTitle:     r.Title,
			FrozenTags:      r.Tags,
			FrozenLatestSeq: r.LatestSeq,
			MainRepoNotices: mainNoticesBySession[i],
		}
		snapshots = append(snapshots, snap)
	}

	retentionDays := p.resolveArchiveSnapshotRetentionDays(ctx)
	var snapshotExpiresMs int64
	if retentionDays > 0 {
		snapshotExpiresMs = generation + int64(retentionDays)*archiveDayMs
	}

	if err := p.pinPreparedArchiveBatch(ctx, prepared, snapshots, snapshotExpiresMs); err != nil {
		return nil, err
	}

	snapshots[0].ArchivedSubsessionCount = uint32(len(batch) - 1)
	if err := store.ArchiveSessions(ctx, snapshots); err != nil {
		return nil, mapDomainError(err)
	}
	committed = true
	p.invalidateUnarchivedTopLevelCount()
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
	resp = &corev1.ArchiveSessionResponse{
		Snapshot:                snapshots[0],
		ArchivedSubsessionCount: snapshots[0].ArchivedSubsessionCount,
		Session:                 p.buildSessionSummary(ctx, rec, nil),
	}

	// SQLite 事务提交成功后执行受管工作树物理移除或显式强删（移除失败不回滚已成功的归档）。
	reclaimed, updatedSummary := p.applyPostArchiveWorktreeActions(ctx, store, rec, snapshots[0], parentActions)
	if reclaimed {
		resp.WorktreeReclaimed = true
		if updatedSummary != nil {
			resp.Session = updatedSummary
		}
	}
	return resp, nil
}

func (p *DaemonCorePool) validateArchiveForceRemoveTargets(
	ctx context.Context,
	rec *contracts.SessionRecord,
	mainMounts []*contracts.ProjectMountRecord,
	wtMounts []*contracts.ProjectMountRecord,
	req *corev1.ArchiveSessionRequest,
	parentActions map[string]corev1.ArchiveWorktreeAction,
) error {
	overrides := req.GetMountWorktreeActions()
	// 若调用方在 mount_worktree_actions 中显式对直挂主仓（is_worktree == false）请求强删，立即按非受管工作树拒绝。
	for _, m := range mainMounts {
		if m == nil {
			continue
		}
		if act, ok := overrides[m.MountID]; ok && act == corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_FORCE_REMOVE_WITHOUT_SNAPSHOT {
			return errorWithReason(codes.FailedPrecondition, string(contracts.ReasonArchiveWorktreeUnmanaged), "cannot force-remove main repository mount")
		}
	}
	// 若全局请求强制删树但会话仅挂主仓无任何受管工作树，严禁静默忽略，立即拒绝。
	if req.GetWorktreeAction() == corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_FORCE_REMOVE_WITHOUT_SNAPSHOT &&
		len(wtMounts) == 0 && len(mainMounts) > 0 {
		return errorWithReason(codes.FailedPrecondition, string(contracts.ReasonArchiveWorktreeUnmanaged), "cannot force-remove main repository; session has no managed worktree")
	}

	var (
		registeredLoaded bool
		registeredRepos  []*contracts.RegisteredRepoRecord
	)
	for _, m := range wtMounts {
		if m == nil {
			continue
		}
		act := resolveMountWorktreeAction(req, m.MountID)
		parentActions[m.MountID] = act
		if act != corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_FORCE_REMOVE_WITHOUT_SNAPSHOT {
			continue
		}
		// 目录若在归档前已物理缺失，不再尝试删除目录（后续自动记为 REMOVED_WITHOUT_SNAPSHOT/MISSING_DIR）。
		if _, statErr := os.Lstat(m.ActiveTargetPath); errors.Is(statErr, os.ErrNotExist) {
			continue
		}
		if !registeredLoaded {
			var err error
			registeredRepos, err = p.store.ListRegisteredRepos(ctx, "")
			if err != nil {
				return mapDomainError(err)
			}
			registeredLoaded = true
		}
		if err := p.verifyWorktreeRedLines(ctx, rec, m.MountID, m.OriginRootPath, m.ActiveTargetPath, m.IsWorktree, registeredRepos); err != nil {
			return err
		}
	}
	return nil
}

func (p *DaemonCorePool) sessionHasActiveTurnOrApprovals(ctx context.Context, r *contracts.SessionRecord) bool {
	if p.isSessionActivelyRunning(r) {
		return true
	}
	if pending, err := p.store.ListPendingApprovals(ctx, r.SessionID); err == nil && len(pending) > 0 {
		return true
	}
	return false
}

func (p *DaemonCorePool) preflightArchive(ctx context.Context, r *contracts.SessionRecord, force, clearPendingDeliveries bool) error {
	p.mu.RLock()
	a := p.actors[r.SessionID]
	restoring := p.restoring[r.SessionID] != nil
	p.mu.RUnlock()
	if restoring || (a != nil && a.waking.Load()) {
		return errorWithReason(codes.FailedPrecondition, "SESSION_HAS_PENDING_DELIVERIES", "session has pending commands or is waking up")
	}
	if !clearPendingDeliveries {
		if a != nil && a.queuedTurnCount.Load() > 0 {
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

func (p *DaemonCorePool) clearPendingSessionDeliveries(ctx context.Context, sessionID string) error {
	ds, ok := p.store.(contracts.DeliveryStore)
	if !ok {
		return nil
	}
	rows, err := ds.ListDeliveries(ctx, sessionID)
	if err != nil {
		return mapDomainError(err)
	}
	ids := make([]string, 0, len(rows))
	for _, row := range rows {
		if row.State == "pending" || row.State == "dispatching" {
			ids = append(ids, row.ClientCmdID)
		}
	}
	if len(ids) == 0 {
		return nil
	}
	nowMs := time.Now().UnixMilli()
	q := &corev1.QueueUpdatedEvent{
		DeliveryState: "cleared",
		Reason:        "session archived",
	}
	frame := &corev1.SessionServerFrame{
		SessionId:       sessionID,
		TimestampUnixMs: nowMs,
		Event:           &corev1.SessionServerFrame_QueueUpdated{QueueUpdated: q},
	}
	payload, err := proto.Marshal(frame)
	if err != nil {
		return status.Errorf(codes.Internal, "marshal queue cleared event: %v", err)
	}
	ev := &contracts.StoredEvent{
		SessionID:       sessionID,
		EventType:       "queue_updated",
		TimestampUnixMs: nowMs,
		Frame:           frame,
		PayloadBytes:    payload,
	}
	if _, err := ds.UpdateDeliveriesTx(ctx, sessionID, ids, "cleared", ev); err != nil {
		return mapDomainError(err)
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
				return errorWithReason(codes.FailedPrecondition, string(contracts.ReasonArchiveTurnStopTimeout), "turn did not stop; session kept active")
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
	if p.noticeBus == nil || r == nil {
		return
	}
	p.noticeBus.PublishSessionChanged(&corev1.SessionChangedNotice{SessionId: r.SessionID, Action: action, Title: r.Title, TurnStatus: r.TurnStatus, LatestSeq: r.LatestSeq})
}
