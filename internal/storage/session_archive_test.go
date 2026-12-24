package storage

import (
	"context"
	"errors"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/protobuf/proto"
)

func archiveOK(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestSessionArchiveMigrationAndListing(t *testing.T) {
	ctx := context.Background()
	s, path := openTestStore(t)
	for _, id := range []string{"c", "b", "a", "d"} {
		archiveOK(t, s.CreateSession(ctx, &contracts.SessionRecord{SessionID: id, WorkspaceRoot: "/ws", UpdatedUnixMs: 42}))
	}
	// 回退到 v16 表结构，保留既有会话再升级。
	_, err := s.sqlDB.Exec(`DROP TABLE session_archive_git_mounts; DROP TABLE session_archive_snapshots;
 DROP INDEX idx_sessions_archive_pending; DROP INDEX idx_sessions_archive_page; DROP INDEX idx_sessions_archived_updated;
 ALTER TABLE sessions DROP COLUMN events_compacted_unix_ms; ALTER TABLE sessions DROP COLUMN archived_unix_ms;
 DELETE FROM schema_migrations WHERE version IN (17, 34);`)
	archiveOK(t, err)
	archiveOK(t, s.Close())
	s, err = Open(path)
	archiveOK(t, err)
	defer s.Close()
	list, total, err := s.ListSessions(ctx, "", 0, 0)
	archiveOK(t, err)
	if total != 4 || len(list) != 4 || list[0].ArchivedUnixMs != 0 {
		t.Fatal(list, total)
	}
	snaps := []*corev1.SessionArchiveSnapshot{{SessionId: "a", ArchivedUnixMs: 10}, {SessionId: "b", ArchivedUnixMs: 10}, {SessionId: "c", ArchivedUnixMs: 20}}
	archiveOK(t, s.ArchiveSessions(ctx, snaps))
	archiveOK(t, s.Close())
	s, err = Open(path)
	archiveOK(t, err)
	defer s.Close()
	for i, want := range []string{"c", "a", "b"} {
		page, n, err := s.ListSessionsFiltered(ctx, contracts.ListSessionsFilter{WorkspaceRoot: "/ws", ArchiveFilter: corev1.SessionArchiveFilter_SESSION_ARCHIVE_FILTER_ONLY, Limit: 1, Offset: uint32(i)})
		archiveOK(t, err)
		if n != 3 || len(page) != 1 || page[0].SessionID != want {
			t.Fatalf("page %d: %v total %d", i, page, n)
		}
	}
	list, total, err = s.ListSessions(ctx, "", 0, 0)
	archiveOK(t, err)
	if total != 1 || len(list) != 1 || list[0].SessionID != "d" {
		t.Fatal(list, total)
	}
	list, total, err = s.ListSessionsFiltered(ctx, contracts.ListSessionsFilter{ArchiveFilter: corev1.SessionArchiveFilter_SESSION_ARCHIVE_FILTER_INCLUDE})
	archiveOK(t, err)
	if total != 4 || len(list) != 4 {
		t.Fatal(list, total)
	}
}

func TestSessionArchiveAtomicSnapshot(t *testing.T) {
	ctx := context.Background()
	s, path := openTestStore(t)
	archiveOK(t, s.CreateSession(ctx, &contracts.SessionRecord{SessionID: "p", WorkspaceRoot: "/ws", UpdatedUnixMs: 42, LatestSeq: 7}))
	archiveOK(t, s.CreateSession(ctx, &contracts.SessionRecord{SessionID: "child", ParentSessionID: "p", WorkspaceRoot: "/ws"}))
	parent := &corev1.SessionArchiveSnapshot{SessionId: "p", ArchivedUnixMs: 100, FrozenTitle: "初始", FrozenLatestSeq: 7, GitMounts: []*corev1.ArchiveGitMountSnapshot{{MountKey: "z", PinnedHeadRef: "refs/a"}, {MountKey: "a"}}}
	child := &corev1.SessionArchiveSnapshot{SessionId: "child", ArchivedUnixMs: 100, FrozenLatestSeq: 1}
	batch := []*corev1.SessionArchiveSnapshot{parent, child}
	if err := s.ArchiveSessions(ctx, batch); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatal(err)
	}
	if _, err := s.GetSessionArchiveSnapshot(ctx, "p"); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatal(err)
	}
	child.FrozenLatestSeq = 0
	archiveOK(t, s.ArchiveSessions(ctx, batch))
	archiveOK(t, s.Close())
	s, err := Open(path)
	archiveOK(t, err)
	defer s.Close()
	got, err := s.GetSessionArchiveSnapshot(ctx, "p")
	archiveOK(t, err)
	if !proto.Equal(got, parent) {
		t.Fatal(got)
	}
	got.GitMounts[0].WasDirty = true
	archiveOK(t, s.UpdateSessionArchiveSnapshot(ctx, got))
	archiveOK(t, s.ArchiveSessions(ctx, batch))
	for range 2 {
		archiveOK(t, s.UnarchiveSession(ctx, "p"))
	}
	if err := s.UpdateSessionArchiveSnapshot(ctx, parent); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatal(err)
	}
	parent.ArchivedUnixMs = 200
	child.ArchivedUnixMs = 200
	child.GitMounts = []*corev1.ArchiveGitMountSnapshot{{MountKey: "dup"}, {MountKey: "dup"}}
	if err := s.ArchiveSessions(ctx, batch); err == nil {
		t.Fatal("duplicate mount accepted")
	}
	old, err := s.GetSessionArchiveSnapshot(ctx, "p")
	archiveOK(t, err)
	if !proto.Equal(old, got) {
		t.Fatal(old)
	}
	for _, id := range []string{"p", "child"} {
		rec, err := s.GetSession(ctx, id)
		archiveOK(t, err)
		if rec.ArchivedUnixMs != 0 || id == "p" && rec.UpdatedUnixMs != 42 {
			t.Fatal(rec)
		}
	}
	child.GitMounts = nil
	archiveOK(t, s.ArchiveSessions(ctx, batch))
	if err := s.UpdateSessionArchiveSnapshot(ctx, old); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatal(err)
	}
	archiveOK(t, s.compactArchive(ctx, "p", 100))
	var compacted int64
	archiveOK(t, s.sqlDB.QueryRow(`SELECT events_compacted_unix_ms FROM sessions WHERE session_id='p'`).Scan(&compacted))
	if compacted != 0 {
		t.Fatal("stale compaction won")
	}
}

func TestSessionArchiveQueryAndPurge(t *testing.T) {
	ctx := context.Background()
	s, _ := openTestStore(t)
	archiveOK(t, s.CreateSession(ctx, &contracts.SessionRecord{SessionID: "a", Title: "Été_100%", WorkspaceRoot: "/ws", UndoCount: 1}))
	archiveOK(t, s.CreateSession(ctx, &contracts.SessionRecord{SessionID: "b", Title: "Other", WorkspaceRoot: "/ws"}))
	_, err := s.sqlDB.Exec(`INSERT INTO session_tag_definitions(tag_id,name,name_norm,created_unix_ms,updated_unix_ms) VALUES ('t','MyTag','mytag',1,1);
	INSERT INTO session_tag_bindings(session_id,tag_id,origin,created_unix_ms) VALUES ('a','t','user',1);
	INSERT INTO session_turn_checkpoints(session_id,turn_id,turn_seq,pre_turn_external_id,created_unix_ms) VALUES ('a','t',1,'old',1);`)
	archiveOK(t, err)
	present := corev1.ArchiveWorktreeState_ARCHIVE_WORKTREE_STATE_PRESENT
	snap := &corev1.SessionArchiveSnapshot{SessionId: "a", ArchivedUnixMs: 100, GitMounts: []*corev1.ArchiveGitMountSnapshot{{MountKey: "m", IsWorktree: true, CurrentWorktreeState: present}}}
	archiveOK(t, s.ArchiveSessions(ctx, []*corev1.SessionArchiveSnapshot{snap}))
	for _, query := range []string{" été ", "_100%", "ytaG"} {
		rows, n, err := s.ListSessionsFiltered(ctx, contracts.ListSessionsFilter{Query: query, ArchiveFilter: corev1.SessionArchiveFilter_SESSION_ARCHIVE_FILTER_INCLUDE})
		archiveOK(t, err)
		if n != 1 || len(rows) != 1 {
			t.Fatalf("query %q: %d %v", query, n, rows)
		}
		summary := rows[0].ToSummary()
		if summary.ArchivedUnixMs != 100 || !summary.HasArchiveSnapshot || summary.ArchiveWorktreeState != present {
			t.Fatal(summary)
		}
	}
	for range 2 {
		archiveOK(t, s.PurgeArchivedCheckpoints(ctx, "a"))
	}
	var count int
	archiveOK(t, s.sqlDB.QueryRow(`SELECT COUNT(*) FROM session_turn_checkpoints`).Scan(&count))
	if count != 0 {
		t.Fatal(count)
	}
	archiveOK(t, s.sqlDB.QueryRow(`SELECT COUNT(*) FROM pending_external_purges WHERE external_session_id='old'`).Scan(&count))
	if count != 1 {
		t.Fatal(count)
	}
	archiveOK(t, s.UnarchiveSession(ctx, "a"))
	if err := s.PurgeArchivedCheckpoints(ctx, "a"); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatal(err)
	}
}

func TestSessionArchiveColdCompaction(t *testing.T) {
	ctx := context.Background()
	s, _ := openTestStore(t)
	archiveOK(t, s.CreateSession(ctx, &contracts.SessionRecord{SessionID: "p", WorkspaceRoot: "/ws", ExternalSessionID: "main", ProviderID: "provider", LatestSeq: 5, UndoCount: 1, RedoCount: 1, RedoStackJSON: `[{"token":{"working_copy_external_id":"main","previous_external_session_id":"redo"}}]`}))
	_, err := s.sqlDB.Exec(`INSERT INTO session_turn_checkpoints(session_id,turn_id,turn_seq,pre_turn_external_id,status,created_unix_ms) VALUES ('p','t1',1,'backup','active',1),('p','t2',2,'redo','superseded',2);
 INSERT INTO messages(message_id,session_id,role,blocks_proto,seq,created_unix_ms,superseded_by_seq) VALUES ('first','p',1,x'',1,1,0),('old','p',2,x'',2,2,4),('last','p',2,x'',5,5,0);
 INSERT INTO events VALUES ('p',1,'t','turn_started',1,x''),('p',2,'t','text_delta',2,x''),('p',3,'t','thinking_delta',3,x''),('p',4,'t','tool_call_delta',4,x''),('p',5,'t','turn_settled',5,x'');
 INSERT INTO approvals(approval_id,session_id,created_unix_ms) VALUES ('approval','p',1);`)
	archiveOK(t, err)
	msg := &contracts.StoredMessage{Blocks: []*corev1.ContentBlock{{Block: &corev1.ContentBlock_Text{Text: &corev1.TextContentBlock{Text: "保留正文"}}}}}
	raw, err := proto.Marshal(msg.ToProto())
	archiveOK(t, err)
	_, err = s.sqlDB.Exec(`UPDATE messages SET blocks_proto=? WHERE message_id='last'`, raw)
	archiveOK(t, err)
	snaps := []*corev1.SessionArchiveSnapshot{{SessionId: "p", ArchivedUnixMs: 100, FrozenLatestSeq: 5}}
	_, err = s.sqlDB.Exec(`UPDATE messages SET turn_id='t' WHERE superseded_by_seq=0`)
	archiveOK(t, err)
	archiveOK(t, s.ArchiveSessions(ctx, snaps))
	if snaps[0].MessageCount != 2 || snaps[0].TurnCount != 1 || snaps[0].LastAssistantExcerpt != "保留正文" {
		t.Fatal(snaps[0])
	}
	archiveOK(t, s.CompactArchivedSessions(ctx, 99))
	check := func(query string, want int) {
		t.Helper()
		var n int
		archiveOK(t, s.sqlDB.QueryRow(query).Scan(&n))
		if n != want {
			t.Fatalf("%s: got %d want %d", query, n, want)
		}
	}
	check(`SELECT COUNT(*) FROM events`, 5)
	check(`SELECT COUNT(*) FROM pending_external_purges WHERE external_session_id='redo'`, 1)
	check(`SELECT COUNT(*) FROM session_turn_checkpoints WHERE status='active'`, 1)
	rec, err := s.GetSession(ctx, "p")
	archiveOK(t, err)
	if rec.RedoCount != 0 || rec.RedoStackJSON != "[]" || rec.UndoCount != 1 {
		t.Fatal(rec)
	}
	_, err = s.sqlDB.Exec(`CREATE TRIGGER fail_purge BEFORE INSERT ON pending_external_purges BEGIN SELECT RAISE(ABORT,'outbox failure'); END`)
	archiveOK(t, err)
	if err := s.CompactArchivedSessions(ctx, 100); err == nil {
		t.Fatal("expected outbox failure")
	}
	check(`SELECT COUNT(*) FROM sessions WHERE events_compacted_unix_ms=0 AND undo_count=1`, 1)
	check(`SELECT COUNT(*) FROM session_turn_checkpoints WHERE status='active'`, 1)
	_, err = s.sqlDB.Exec(`DROP TRIGGER fail_purge`)
	archiveOK(t, err)
	for range 2 {
		archiveOK(t, s.CompactArchivedSessions(ctx, 100))
	}
	check(`SELECT COUNT(*) FROM pending_external_purges`, 2)
	check(`SELECT COUNT(*) FROM pending_external_purges WHERE external_session_id='backup' AND provider_id='provider'`, 1)
	check(`SELECT COUNT(*) FROM approvals`, 1)
	check(`SELECT COUNT(*) FROM messages`, 2)
	check(`SELECT COUNT(*) FROM events`, 2)
	rec, err = s.GetSession(ctx, "p")
	archiveOK(t, err)
	if rec.LatestSeq != 5 || rec.UndoCount != 0 || rec.ExternalSessionID != "main" {
		t.Fatal(rec)
	}
	got, err := s.GetSessionArchiveSnapshot(ctx, "p")
	archiveOK(t, err)
	if !proto.Equal(got, snaps[0]) {
		t.Fatal(got)
	}
	events, err := s.ListEventsAfter(ctx, "p", 2, 10)
	archiveOK(t, err)
	if len(events) != 1 || events[0].Seq != 5 {
		t.Fatal(events)
	}
	page, err := s.ListSessionMessages(ctx, "p", 0, 1)
	archiveOK(t, err)
	if len(page.Messages) != 1 || !page.HasMore || page.Messages[0].MessageID != "last" {
		t.Fatal(page)
	}
	if len(page.Messages[0].Blocks) != 1 || !proto.Equal(page.Messages[0].Blocks[0], msg.Blocks[0]) {
		t.Fatal("message content changed")
	}
	page, err = s.ListSessionMessages(ctx, "p", page.OldestSeq, 1)
	archiveOK(t, err)
	if len(page.Messages) != 1 || page.Messages[0].MessageID != "first" {
		t.Fatal(page)
	}
}
