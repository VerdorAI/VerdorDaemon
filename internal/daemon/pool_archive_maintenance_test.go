package daemon

import (
	"context"
	"slices"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

const maintenanceNow = 100 * archiveDayMs

type maintenanceFixture struct {
	contracts.Store
	contracts.SessionArchiveStore
	contracts.ConfigManager
	t                   *testing.T
	cfg                 contracts.SettingsConfig
	compactBefore       int64
	archived, reclaimed []string
	purged              []string
	expiredSnapshots    []*corev1.SessionArchiveSnapshot
	scans               int
}

func (f *maintenanceFixture) Paths() contracts.Paths {
	return contracts.Paths{}
}
func (f *maintenanceFixture) Settings(context.Context) (*contracts.SettingsConfig, error) {
	cfg := f.cfg
	return &cfg, nil
}
func (f *maintenanceFixture) CompactArchivedSessions(_ context.Context, before int64) error {
	f.compactBefore = before
	return nil
}
func (f *maintenanceFixture) ListExpiredArchiveSnapshots(_ context.Context, nowMs int64, limit int) ([]*corev1.SessionArchiveSnapshot, error) {
	var out []*corev1.SessionArchiveSnapshot
	for _, snap := range f.expiredSnapshots {
		if snap != nil && snap.SnapshotExpiresUnixMs > 0 && snap.SnapshotPurgedUnixMs == 0 && snap.SnapshotExpiresUnixMs <= nowMs {
			out = append(out, snap)
			if limit > 0 && len(out) >= limit {
				break
			}
		}
	}
	return out, nil
}
func (f *maintenanceFixture) MarkArchiveSnapshotPurged(_ context.Context, sessionID string, generationMs, purgedMs int64, updated *corev1.SessionArchiveSnapshot) (bool, error) {
	f.purged = append(f.purged, sessionID)
	for i, snap := range f.expiredSnapshots {
		if snap != nil && snap.SessionId == sessionID && snap.ArchivedUnixMs == generationMs && snap.SnapshotPurgedUnixMs == 0 {
			f.expiredSnapshots[i] = updated
			return true, nil
		}
	}
	return false, nil
}

type maintenanceOps struct{ *maintenanceFixture }

func (f maintenanceOps) ListSessions(_ context.Context, req *corev1.ListSessionsRequest) (*corev1.ListSessionsResponse, error) {
	f.scans++
	var rows []*corev1.SessionSummary
	switch req.ArchiveFilter {
	case corev1.SessionArchiveFilter_SESSION_ARCHIVE_FILTER_EXCLUDE:
		for _, id := range []string{"pin", "running", "approval", "unread", "child", "fresh", "ok", "disabled"} {
			rows = append(rows, &corev1.SessionSummary{SessionId: id, UpdatedUnixMs: maintenanceNow - 7*archiveDayMs})
		}
	case corev1.SessionArchiveFilter_SESSION_ARCHIVE_FILTER_ONLY:
		for i, id := range []string{"new", "middle", "old", "skipped", "pin"} {
			rows = append(rows, &corev1.SessionSummary{SessionId: id, ArchivedUnixMs: maintenanceNow - int64(i+1)*archiveDayMs, HasArchiveSnapshot: true, ArchiveWorktreeState: corev1.ArchiveWorktreeState_ARCHIVE_WORKTREE_STATE_PRESENT, Pinned: id == "pin"})
		}
	default:
		f.t.Fatal("missing archive filter")
	}
	// 强制分页，验证先收集再执行。
	return &corev1.ListSessionsResponse{Total: uint32(len(rows)), Sessions: rows[req.Offset:min(req.Offset+2, uint32(len(rows)))]}, nil
}
func (f *maintenanceFixture) GetSession(_ context.Context, id string) (*contracts.SessionRecord, error) {
	r := &contracts.SessionRecord{SessionID: id, UpdatedUnixMs: maintenanceNow - 7*archiveDayMs}
	switch id {
	case "pin":
		r.Pinned = true
	case "running":
		r.TurnStatus = corev1.TurnStatus_TURN_STATUS_RUNNING
	case "unread":
		r.LatestSeq = 1
	case "old", "middle", "new":
		snap, _ := f.GetSessionArchiveSnapshot(context.Background(), id)
		r.ArchivedUnixMs = snap.ArchivedUnixMs
	case "fresh":
		r.UpdatedUnixMs++
	}
	return r, nil
}
func (f *maintenanceFixture) ListSessionsFiltered(_ context.Context, q contracts.ListSessionsFilter) ([]*contracts.SessionRecord, uint32, error) {
	if q.ParentSessionID == "child" {
		return []*contracts.SessionRecord{{SessionID: "sub", SubSessionState: contracts.SubSessionStateRunning}}, 1, nil
	}
	return nil, 0, nil
}
func (f *maintenanceFixture) ListPendingApprovals(_ context.Context, id string) ([]*contracts.ApprovalRecord, error) {
	if id == "approval" {
		return []*contracts.ApprovalRecord{{}}, nil
	}
	return nil, nil
}
func (f *maintenanceFixture) ArchiveSession(ctx context.Context, req *corev1.ArchiveSessionRequest) (*corev1.ArchiveSessionResponse, error) {
	if !isAutoArchive(ctx) || req.Force || req.ReclaimWorktree {
		f.t.Fatal("unsafe archive request")
	}
	f.archived = append(f.archived, req.SessionId)
	f.cfg.AutoArchiveIdleDays = 0
	return &corev1.ArchiveSessionResponse{}, nil
}
func (f *maintenanceFixture) GetSessionArchiveSnapshot(_ context.Context, id string) (*corev1.SessionArchiveSnapshot, error) {
	days := map[string]int64{"new": 1, "middle": 2, "old": 3, "skipped": 4}[id]
	mount := &corev1.ArchiveGitMountSnapshot{IsWorktree: true, CurrentWorktreeState: corev1.ArchiveWorktreeState_ARCHIVE_WORKTREE_STATE_PRESENT}
	if id == "skipped" {
		mount.SkippedLargeFiles = []string{"large"}
	}
	return &corev1.SessionArchiveSnapshot{SessionId: id, ArchivedUnixMs: maintenanceNow - days*archiveDayMs, GitMounts: []*corev1.ArchiveGitMountSnapshot{mount}}, nil
}
func (f *maintenanceFixture) ReclaimArchivedWorktree(ctx context.Context, req *corev1.ReclaimArchivedWorktreeRequest) (*corev1.ReclaimArchivedWorktreeResponse, error) {
	if !isAutoArchive(ctx) || req.ForceDiscardSkippedLargeFiles {
		f.t.Fatal("unsafe reclaim request")
	}
	f.reclaimed = append(f.reclaimed, req.SessionId)
	return &corev1.ReclaimArchivedWorktreeResponse{Reclaimed: true, FreedWorktreeCount: 1}, nil
}

func TestArchiveMaintenanceReloadAndExemptions(t *testing.T) {
	f := &maintenanceFixture{t: t}
	p := &DaemonCorePool{store: f, config: f}
	p.maintainArchives(t.Context(), maintenanceOps{f}, maintenanceNow)
	if f.scans != 0 || f.compactBefore != maintenanceNow-7*archiveDayMs || isAutoArchive(t.Context()) {
		t.Fatal("default should only compact after seven days")
	}
	f.cfg.AutoArchiveIdleDays = 7
	p.maintainArchives(t.Context(), maintenanceOps{f}, maintenanceNow)
	if !slices.Equal(f.archived, []string{"ok"}) || len(f.reclaimed) != 0 {
		t.Fatalf("archive=%v reclaim=%v", f.archived, f.reclaimed)
	}
}

func TestArchiveMaintenanceReclaim(t *testing.T) {
	for _, tc := range []struct {
		limit, ttl uint32
		want       []string
	}{
		{3, 0, nil}, {2, 0, []string{"old"}}, {0, 2, []string{"old", "middle"}}, {1, 3, []string{"old", "middle"}},
	} {
		f := &maintenanceFixture{t: t, cfg: contracts.SettingsConfig{ArchivedWorktreeMaxCount: tc.limit, ArchivedWorktreeTTLDays: tc.ttl}}
		p := &DaemonCorePool{store: f, config: f}
		p.maintainArchives(t.Context(), maintenanceOps{f}, maintenanceNow)
		if !slices.Equal(f.reclaimed, tc.want) {
			t.Errorf("limit=%d ttl=%d: got %v want %v", tc.limit, tc.ttl, f.reclaimed, tc.want)
		}
	}
}
