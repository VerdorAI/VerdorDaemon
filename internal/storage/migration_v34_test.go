package storage

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/protobuf/proto"
)

func TestV34MigrationIdempotencyAndLegacyGraceBackfill(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "v34_upgrade.sqlite3")
	store, err := Open(dbPath)
	archiveOK(t, err)

	const dayMs int64 = 86_400_000
	nowMs := time.Now().UnixMilli()
	oldArchivedMs := nowMs - 60*dayMs
	recentArchivedMs := nowMs - 5*dayMs
	for _, id := range []string{"old-mount", "recent-mount", "no-mount"} {
		archiveOK(t, store.CreateSession(ctx, &contracts.SessionRecord{SessionID: id, WorkspaceRoot: "/ws", UpdatedUnixMs: oldArchivedMs}))
	}

	// 模拟 v33 老库状态：还原为无过期/释放列的 v17 表结构并移除 v34 迁移记录。
	_, err = store.sqlDB.ExecContext(ctx, `
DROP INDEX IF EXISTS idx_session_archive_snapshots_expiry;
DROP TABLE session_archive_git_mounts;
DROP TABLE session_archive_snapshots;
CREATE TABLE session_archive_snapshots (
	session_id TEXT PRIMARY KEY REFERENCES sessions(session_id) ON DELETE CASCADE,
	archived_unix_ms INTEGER NOT NULL,
	worktree_state INTEGER NOT NULL DEFAULT 0,
	snapshot_proto BLOB NOT NULL
);
CREATE TABLE session_archive_git_mounts (
	session_id TEXT NOT NULL REFERENCES session_archive_snapshots(session_id) ON DELETE CASCADE,
	mount_key TEXT NOT NULL,
	position INTEGER NOT NULL,
	mount_proto BLOB NOT NULL,
	PRIMARY KEY(session_id, mount_key)
);
DELETE FROM schema_migrations WHERE version = 34;`)
	archiveOK(t, err)

	insertLegacy := func(id string, archivedMs int64, withMount bool) {
		t.Helper()
		rawSnap, mErr := proto.Marshal(&corev1.SessionArchiveSnapshot{SessionId: id, ArchivedUnixMs: archivedMs, FrozenTitle: "legacy-" + id})
		archiveOK(t, mErr)
		_, eErr := store.sqlDB.ExecContext(ctx, `UPDATE sessions SET archived_unix_ms=? WHERE session_id=?`, archivedMs, id)
		archiveOK(t, eErr)
		_, eErr = store.sqlDB.ExecContext(ctx,
			`INSERT INTO session_archive_snapshots(session_id, archived_unix_ms, worktree_state, snapshot_proto) VALUES(?,?,?,?)`,
			id, archivedMs, int32(corev1.ArchiveWorktreeState_ARCHIVE_WORKTREE_STATE_RECLAIMED), rawSnap)
		archiveOK(t, eErr)
		if !withMount {
			return
		}
		rawMount, mmErr := proto.Marshal(&corev1.ArchiveGitMountSnapshot{
			MountKey: "primary", IsWorktree: true, CurrentWorktreeState: corev1.ArchiveWorktreeState_ARCHIVE_WORKTREE_STATE_RECLAIMED,
		})
		archiveOK(t, mmErr)
		_, eErr = store.sqlDB.ExecContext(ctx,
			`INSERT INTO session_archive_git_mounts(session_id, mount_key, position, mount_proto) VALUES(?,?,0,?)`, id, "primary", rawMount)
		archiveOK(t, eErr)
	}
	insertLegacy("old-mount", oldArchivedMs, true)
	insertLegacy("recent-mount", recentArchivedMs, true)
	insertLegacy("no-mount", oldArchivedMs, false)
	archiveOK(t, store.Close())

	beforeUpgradeMs := time.Now().UnixMilli()
	store, err = Open(dbPath)
	archiveOK(t, err)
	afterUpgradeMs := time.Now().UnixMilli()
	defer func() { _ = store.Close() }()

	// 1. 验证迁移记录与部分索引。
	var migCount int
	archiveOK(t, store.sqlDB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM schema_migrations WHERE version = 34 AND name = 'session_archive_snapshot_expiry'`).Scan(&migCount))
	if migCount != 1 {
		t.Fatalf("expected v34 migration record, got %d", migCount)
	}
	var idxSQL string
	archiveOK(t, store.sqlDB.QueryRowContext(ctx,
		`SELECT sql FROM sqlite_master WHERE type = 'index' AND name = 'idx_session_archive_snapshots_expiry'`).Scan(&idxSQL))
	if !strings.Contains(idxSQL, "snapshot_expires_unix_ms > 0") || !strings.Contains(idxSQL, "snapshot_purged_unix_ms = 0") {
		t.Fatalf("unexpected partial index DDL: %q", idxSQL)
	}

	// 2. 验证历史超 30 天存量获得 >= 7 天宽限期、近 5 天按 +30d、无挂载保持 0，且读路径同步列值。
	oldSnap, err := store.GetSessionArchiveSnapshot(ctx, "old-mount")
	archiveOK(t, err)
	if oldSnap.GetSnapshotExpiresUnixMs() < beforeUpgradeMs+7*dayMs || oldSnap.GetSnapshotExpiresUnixMs() > afterUpgradeMs+7*dayMs || oldSnap.GetSnapshotPurgedUnixMs() != 0 {
		t.Fatalf("old-mount unexpected expiry/purged: got=(%d,%d) want=[%d,%d]",
			oldSnap.GetSnapshotExpiresUnixMs(), oldSnap.GetSnapshotPurgedUnixMs(), beforeUpgradeMs+7*dayMs, afterUpgradeMs+7*dayMs)
	}
	recentSnap, err := store.GetSessionArchiveSnapshot(ctx, "recent-mount")
	archiveOK(t, err)
	if want := recentArchivedMs + 30*dayMs; recentSnap.GetSnapshotExpiresUnixMs() != want {
		t.Fatalf("recent-mount expiry = %d, want %d", recentSnap.GetSnapshotExpiresUnixMs(), want)
	}
	noMountSnap, err := store.GetSessionArchiveSnapshot(ctx, "no-mount")
	archiveOK(t, err)
	if noMountSnap.GetSnapshotExpiresUnixMs() != 0 {
		t.Fatalf("no-mount expiry = %d, want 0", noMountSnap.GetSnapshotExpiresUnixMs())
	}

	// 3. 验证 v34 重复执行幂等且不篡改已回填的过期时间。
	_, err = store.sqlDB.ExecContext(ctx, `DELETE FROM schema_migrations WHERE version = 34`)
	archiveOK(t, err)
	archiveOK(t, runMigrations(ctx, store.sqlDB))
	archiveOK(t, runMigrations(ctx, store.sqlDB))
	oldSnapAfter, err := store.GetSessionArchiveSnapshot(ctx, "old-mount")
	archiveOK(t, err)
	if oldSnapAfter.GetSnapshotExpiresUnixMs() != oldSnap.GetSnapshotExpiresUnixMs() {
		t.Fatalf("idempotent re-run mutated expiry: before=%d after=%d", oldSnap.GetSnapshotExpiresUnixMs(), oldSnapAfter.GetSnapshotExpiresUnixMs())
	}
}

func TestListExpiredArchiveSnapshotsOrderingPaginationAndIndex(t *testing.T) {
	ctx := context.Background()
	store, _ := openTestStore(t)

	// 倒序插入 22 条已到期快照，叠加未到期、零过期与已释放项验证过滤与升序分页。
	for i := 22; i >= 1; i-- {
		id := fmt.Sprintf("exp-%02d", i)
		archiveOK(t, store.CreateSession(ctx, &contracts.SessionRecord{SessionID: id, WorkspaceRoot: "/ws"}))
		archiveOK(t, store.ArchiveSessions(ctx, []*corev1.SessionArchiveSnapshot{{
			SessionId: id, ArchivedUnixMs: 100, SnapshotExpiresUnixMs: int64(i) * 1000,
			GitMounts: []*corev1.ArchiveGitMountSnapshot{{
				MountKey: "m-" + id, IsWorktree: true, CurrentWorktreeState: corev1.ArchiveWorktreeState_ARCHIVE_WORKTREE_STATE_RECLAIMED,
			}},
		}}))
	}
	for _, item := range []struct {
		id              string
		expires, purged int64
	}{{"future", 99_000, 0}, {"no-expiry", 0, 0}, {"already-purged", 500, 600}} {
		archiveOK(t, store.CreateSession(ctx, &contracts.SessionRecord{SessionID: item.id, WorkspaceRoot: "/ws"}))
		archiveOK(t, store.ArchiveSessions(ctx, []*corev1.SessionArchiveSnapshot{{
			SessionId: item.id, ArchivedUnixMs: 100, SnapshotExpiresUnixMs: item.expires, SnapshotPurgedUnixMs: item.purged,
		}}))
	}

	// 验证查询计划命中部分索引 idx_session_archive_snapshots_expiry。
	rows, err := store.sqlDB.QueryContext(ctx, `
EXPLAIN QUERY PLAN
SELECT session_id, snapshot_proto, snapshot_expires_unix_ms, snapshot_purged_unix_ms
  FROM session_archive_snapshots
 WHERE snapshot_expires_unix_ms > 0 AND snapshot_purged_unix_ms = 0 AND snapshot_expires_unix_ms <= ?
 ORDER BY snapshot_expires_unix_ms ASC LIMIT ?`, 25_000, 20)
	archiveOK(t, err)
	var plan strings.Builder
	for rows.Next() {
		var a, b, c int
		var detail string
		archiveOK(t, rows.Scan(&a, &b, &c, &detail))
		plan.WriteString(detail)
	}
	archiveOK(t, rows.Close())
	if !strings.Contains(plan.String(), "idx_session_archive_snapshots_expiry") {
		t.Fatalf("expected idx_session_archive_snapshots_expiry in query plan, got %q", plan.String())
	}

	// 验证显式 limit=3 按过期时间升序返回且包含完整 GitMounts。
	page, err := store.ListExpiredArchiveSnapshots(ctx, 25_000, 3)
	archiveOK(t, err)
	if len(page) != 3 {
		t.Fatalf("limit=3 got %d items", len(page))
	}
	for i, wantID := range []string{"exp-01", "exp-02", "exp-03"} {
		if page[i].GetSessionId() != wantID || page[i].GetSnapshotExpiresUnixMs() != int64(i+1)*1000 ||
			len(page[i].GetGitMounts()) != 1 || page[i].GetGitMounts()[0].GetMountKey() != "m-"+wantID {
			t.Fatalf("page[%d] unexpected: %+v", i, page[i])
		}
	}

	// 验证 limit <= 0 默认按 20 条分页。
	for _, lim := range []int{0, -5} {
		defPage, err := store.ListExpiredArchiveSnapshots(ctx, 25_000, lim)
		archiveOK(t, err)
		if len(defPage) != 20 || defPage[0].GetSessionId() != "exp-01" || defPage[19].GetSessionId() != "exp-20" {
			t.Fatalf("limit=%d got len=%d", lim, len(defPage))
		}
	}

	// 验证旧 snapshot_proto 缺省为 0 时仍能从 DB 列自动补填 SnapshotExpiresUnixMs。
	rawZeroProto, err := proto.Marshal(&corev1.SessionArchiveSnapshot{SessionId: "exp-01", ArchivedUnixMs: 100})
	archiveOK(t, err)
	_, err = store.sqlDB.ExecContext(ctx, `UPDATE session_archive_snapshots SET snapshot_proto=? WHERE session_id='exp-01'`, rawZeroProto)
	archiveOK(t, err)
	all, err := store.ListExpiredArchiveSnapshots(ctx, 25_000, 50)
	archiveOK(t, err)
	if len(all) != 22 || all[0].GetSessionId() != "exp-01" || all[0].GetSnapshotExpiresUnixMs() != 1000 {
		t.Fatalf("unexpected all expired result: len=%d first=%+v", len(all), all[0])
	}
}

func TestMarkArchiveSnapshotPurgedGenerationGuard(t *testing.T) {
	ctx := context.Background()
	store, _ := openTestStore(t)

	// 1. 非法入参与不存在会话校验。
	valid := &corev1.SessionArchiveSnapshot{SessionId: "s1", ArchivedUnixMs: 100}
	for _, bad := range []struct {
		id          string
		gen, purged int64
		snap        *corev1.SessionArchiveSnapshot
	}{
		{"", 100, 200, valid},
		{"s1", 0, 200, valid},
		{"s1", 100, 0, valid},
		{"s1", 100, 200, nil},
		{"s1", 100, 200, &corev1.SessionArchiveSnapshot{SessionId: "other", ArchivedUnixMs: 100}},
		{"s1", 100, 200, &corev1.SessionArchiveSnapshot{SessionId: "s1", ArchivedUnixMs: 999}},
	} {
		if _, err := store.MarkArchiveSnapshotPurged(ctx, bad.id, bad.gen, bad.purged, bad.snap); !errors.Is(err, contracts.ErrInvalidArgument) {
			t.Fatalf("bad case %+v err = %v, want ErrInvalidArgument", bad, err)
		}
	}
	if ok, err := store.MarkArchiveSnapshotPurged(ctx, "missing", 100, 200, &corev1.SessionArchiveSnapshot{SessionId: "missing", ArchivedUnixMs: 100}); err != nil || ok {
		t.Fatalf("missing session: ok=%v err=%v", ok, err)
	}

	// 2. 同代次正常释放并同步 worktree_state、移出到期索引；重复调用返 false。
	const (
		reclaimed = corev1.ArchiveWorktreeState_ARCHIVE_WORKTREE_STATE_RECLAIMED
		expired   = corev1.ArchiveWorktreeState_ARCHIVE_WORKTREE_STATE_SNAPSHOT_EXPIRED
		present   = corev1.ArchiveWorktreeState_ARCHIVE_WORKTREE_STATE_PRESENT
	)
	archiveOK(t, store.CreateSession(ctx, &contracts.SessionRecord{SessionID: "s1", WorkspaceRoot: "/ws"}))
	archiveOK(t, store.ArchiveSessions(ctx, []*corev1.SessionArchiveSnapshot{{
		SessionId: "s1", ArchivedUnixMs: 1000, SnapshotExpiresUnixMs: 2000,
		GitMounts: []*corev1.ArchiveGitMountSnapshot{{MountKey: "wt-1", IsWorktree: true, CurrentWorktreeState: reclaimed, SnapshotExpiresUnixMs: 2000}},
	}}))
	purgedSnap := &corev1.SessionArchiveSnapshot{
		SessionId: "s1", ArchivedUnixMs: 1000,
		GitMounts: []*corev1.ArchiveGitMountSnapshot{{MountKey: "wt-1", IsWorktree: true, CurrentWorktreeState: expired, SnapshotPurgedUnixMs: 3000}},
	}
	ok, err := store.MarkArchiveSnapshotPurged(ctx, "s1", 1000, 3000, purgedSnap)
	archiveOK(t, err)
	if !ok {
		t.Fatal("expected matching generation purge to succeed")
	}
	got, err := store.GetSessionArchiveSnapshot(ctx, "s1")
	archiveOK(t, err)
	if got.GetSnapshotPurgedUnixMs() != 3000 || got.GetSnapshotExpiresUnixMs() != 2000 {
		t.Fatalf("unexpected timestamps after purge: expires=%d purged=%d", got.GetSnapshotExpiresUnixMs(), got.GetSnapshotPurgedUnixMs())
	}
	rec, err := store.GetSession(ctx, "s1")
	archiveOK(t, err)
	if rec.ArchiveWorktreeState != expired {
		t.Fatalf("GetSession worktree_state = %v, want SNAPSHOT_EXPIRED", rec.ArchiveWorktreeState)
	}
	due, err := store.ListExpiredArchiveSnapshots(ctx, 9999, 20)
	archiveOK(t, err)
	if len(due) != 0 {
		t.Fatalf("purged snapshot still returned as expired: %+v", due)
	}
	if ok, err := store.MarkArchiveSnapshotPurged(ctx, "s1", 1000, 4000, purgedSnap); err != nil || ok {
		t.Fatalf("duplicate purge: ok=%v err=%v", ok, err)
	}

	// 3. 已恢复（sessions.archived_unix_ms=0）但尚未重归档时，允许按原代次释放过期快照。
	archiveOK(t, store.CreateSession(ctx, &contracts.SessionRecord{SessionID: "s-unarchived", WorkspaceRoot: "/ws"}))
	archiveOK(t, store.ArchiveSessions(ctx, []*corev1.SessionArchiveSnapshot{{
		SessionId: "s-unarchived", ArchivedUnixMs: 1000, SnapshotExpiresUnixMs: 2000,
		GitMounts: []*corev1.ArchiveGitMountSnapshot{{MountKey: "wt-u", IsWorktree: true, CurrentWorktreeState: reclaimed}},
	}}))
	archiveOK(t, store.UnarchiveSession(ctx, "s-unarchived"))
	if ok, err := store.MarkArchiveSnapshotPurged(ctx, "s-unarchived", 1000, 3500, &corev1.SessionArchiveSnapshot{
		SessionId: "s-unarchived", ArchivedUnixMs: 1000,
		GitMounts: []*corev1.ArchiveGitMountSnapshot{{MountKey: "wt-u", IsWorktree: true, CurrentWorktreeState: expired, SnapshotPurgedUnixMs: 3500}},
	}); err != nil || !ok {
		t.Fatalf("unarchived matching generation purge: ok=%v err=%v", ok, err)
	}

	// 4. 并发重归档防覆盖：新代次 2000 落盘后，旧代次 1000 的释放请求必须返回 (false, nil) 且零篡改。
	archiveOK(t, store.CreateSession(ctx, &contracts.SessionRecord{SessionID: "s-race", WorkspaceRoot: "/ws"}))
	archiveOK(t, store.ArchiveSessions(ctx, []*corev1.SessionArchiveSnapshot{{
		SessionId: "s-race", ArchivedUnixMs: 1000, SnapshotExpiresUnixMs: 2000,
		GitMounts: []*corev1.ArchiveGitMountSnapshot{{MountKey: "wt-old", IsWorktree: true, CurrentWorktreeState: reclaimed}},
	}}))
	archiveOK(t, store.UnarchiveSession(ctx, "s-race"))
	archiveOK(t, store.ArchiveSessions(ctx, []*corev1.SessionArchiveSnapshot{{
		SessionId: "s-race", ArchivedUnixMs: 2000, SnapshotExpiresUnixMs: 9000,
		GitMounts: []*corev1.ArchiveGitMountSnapshot{{MountKey: "wt-new", IsWorktree: true, CurrentWorktreeState: present}},
	}}))
	if ok, err := store.MarkArchiveSnapshotPurged(ctx, "s-race", 1000, 5000, &corev1.SessionArchiveSnapshot{
		SessionId: "s-race", ArchivedUnixMs: 1000,
		GitMounts: []*corev1.ArchiveGitMountSnapshot{{MountKey: "wt-old", IsWorktree: true, CurrentWorktreeState: expired}},
	}); err != nil || ok {
		t.Fatalf("stale generation purge: ok=%v err=%v", ok, err)
	}
	latest, err := store.GetSessionArchiveSnapshot(ctx, "s-race")
	archiveOK(t, err)
	if latest.GetArchivedUnixMs() != 2000 || latest.GetSnapshotPurgedUnixMs() != 0 ||
		len(latest.GetGitMounts()) != 1 || latest.GetGitMounts()[0].GetMountKey() != "wt-new" {
		t.Fatalf("newer generation snapshot was corrupted by stale purge: %+v", latest)
	}
}

func TestSummarizeArchiveWorktreeStatePriority(t *testing.T) {
	ctx := context.Background()
	store, _ := openTestStore(t)

	const (
		unspecified = corev1.ArchiveWorktreeState_ARCHIVE_WORKTREE_STATE_UNSPECIFIED
		present     = corev1.ArchiveWorktreeState_ARCHIVE_WORKTREE_STATE_PRESENT
		reclaimed   = corev1.ArchiveWorktreeState_ARCHIVE_WORKTREE_STATE_RECLAIMED
		removed     = corev1.ArchiveWorktreeState_ARCHIVE_WORKTREE_STATE_REMOVED_WITHOUT_SNAPSHOT
		expired     = corev1.ArchiveWorktreeState_ARCHIVE_WORKTREE_STATE_SNAPSHOT_EXPIRED
	)
	wt := func(k string, isWT bool, st corev1.ArchiveWorktreeState) *corev1.ArchiveGitMountSnapshot {
		return &corev1.ArchiveGitMountSnapshot{MountKey: k, IsWorktree: isWT, CurrentWorktreeState: st}
	}

	cases := []struct {
		name   string
		mounts []*corev1.ArchiveGitMountSnapshot
		want   corev1.ArchiveWorktreeState
	}{
		{"present_beats_all", []*corev1.ArchiveGitMountSnapshot{wt("m1", true, expired), wt("m2", true, removed), wt("m3", true, reclaimed), wt("m4", true, present)}, present},
		{"reclaimed_beats_expired_and_removed", []*corev1.ArchiveGitMountSnapshot{wt("m1", true, expired), wt("m2", true, removed), wt("m3", true, reclaimed)}, reclaimed},
		{"expired_beats_removed", []*corev1.ArchiveGitMountSnapshot{wt("m1", true, removed), wt("m2", true, expired)}, expired},
		{"removed_beats_unspecified", []*corev1.ArchiveGitMountSnapshot{wt("m1", true, unspecified), wt("m2", true, removed)}, removed},
		{"main_repo_mounts_ignored", []*corev1.ArchiveGitMountSnapshot{wt("main1", false, present), wt("main2", false, expired)}, unspecified},
	}

	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sid := fmt.Sprintf("prio-%d", i)
			archiveOK(t, store.CreateSession(ctx, &contracts.SessionRecord{SessionID: sid, WorkspaceRoot: "/ws"}))
			archiveOK(t, store.ArchiveSessions(ctx, []*corev1.SessionArchiveSnapshot{{
				SessionId: sid, ArchivedUnixMs: int64(100 + i), GitMounts: tc.mounts,
			}}))

			rec, err := store.GetSession(ctx, sid)
			archiveOK(t, err)
			if rec.ArchiveWorktreeState != tc.want {
				t.Fatalf("GetSession(%s) = %v, want %v", sid, rec.ArchiveWorktreeState, tc.want)
			}
			rows, _, err := store.ListSessionsFiltered(ctx, contracts.ListSessionsFilter{ArchiveFilter: corev1.SessionArchiveFilter_SESSION_ARCHIVE_FILTER_ONLY})
			archiveOK(t, err)
			for _, r := range rows {
				if r.SessionID == sid {
					if r.ArchiveWorktreeState != tc.want {
						t.Fatalf("ListSessionsFiltered(%s) = %v, want %v", sid, r.ArchiveWorktreeState, tc.want)
					}
					return
				}
			}
			t.Fatalf("session %s not found in archived list", sid)
		})
	}
}
