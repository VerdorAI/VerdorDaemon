package storage

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestBug0199_ReadOnlyPoolURIAndConcurrentReadDuringWriteTx(t *testing.T) {
	// 1. 校验跨平台只读 URI（含 POSIX、特殊字符、Windows 盘符与 UNC 四斜杠）携带 busy_timeout(5000) + mode=ro + query_only(1)。
	uriCases := []struct {
		name       string
		path       string
		wantPrefix string
	}{
		{
			name:       "posix",
			path:       "/var/lib/verdor/database.sqlite3",
			wantPrefix: "file:///var/lib/verdor/database.sqlite3?",
		},
		{
			name:       "special_chars",
			path:       "/tmp/a b/dir#1/q?x.sqlite3",
			wantPrefix: "file:///tmp/a%20b/dir%231/q%3Fx.sqlite3?",
		},
		{
			name:       "windows_drive",
			path:       `C:\Users\Alice Smith\.verdor\database.sqlite3`,
			wantPrefix: "file:///C:/Users/Alice%20Smith/.verdor/database.sqlite3?",
		},
		{
			name:       "windows_unc_four_slash",
			path:       `\\fileserver\share\verdor\database.sqlite3`,
			wantPrefix: "file:////fileserver/share/verdor/database.sqlite3?",
		},
	}
	for _, tc := range uriCases {
		t.Run(tc.name, func(t *testing.T) {
			uri := buildSQLiteReadOnlyURIWithTimeout(tc.path, 5000)
			if !strings.HasPrefix(uri, tc.wantPrefix) {
				t.Fatalf("uri = %q, want prefix %q", uri, tc.wantPrefix)
			}
			for _, want := range []string{"mode=ro", "busy_timeout(5000)", "query_only(1)"} {
				if !strings.Contains(uri, want) {
					t.Fatalf("uri = %q, missing %q", uri, want)
				}
			}
			probeDB, err := sql.Open("sqlite", uri)
			if err != nil {
				t.Fatalf("sql.Open(%q): %v", uri, err)
			}
			pingErr := probeDB.Ping()
			_ = probeDB.Close()
			if pingErr != nil && strings.Contains(strings.ToLower(pingErr.Error()), "invalid uri authority") {
				t.Fatalf("SQLite rejected URI authority for %q: %v", uri, pingErr)
			}
		})
	}

	// 2. 校验文件库启用独立 readDB 并发连接池、性能索引与覆盖索引查询计划。
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "bug0199.sqlite3")
	store, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	if store.readDB == nil || store.readDB == store.sqlDB {
		t.Fatalf("expected dedicated readDB pool for file-backed SQLite store")
	}

	for _, wantIdx := range []string{
		"idx_events_session_turn_seq",
		"idx_messages_session_active_turn_seq",
	} {
		var gotName string
		if err := store.readPool().QueryRowContext(ctx,
			`SELECT name FROM sqlite_master WHERE type='index' AND name=?`, wantIdx,
		).Scan(&gotName); err != nil || gotName != wantIdx {
			t.Fatalf("expected index %q to exist, got %q err=%v", wantIdx, gotName, err)
		}
	}

	assertCoveringIndexPlan(t, ctx, store.readPool(), `
EXPLAIN QUERY PLAN
SELECT turn_id, MIN(seq) AS first_seq
FROM messages
WHERE session_id = 's1' AND superseded_by_seq = 0 AND TRIM(turn_id) <> ''
GROUP BY turn_id
ORDER BY first_seq ASC, MIN(created_unix_ms) ASC, turn_id ASC`,
		"idx_messages_session_active_turn_seq",
	)
	assertCoveringIndexPlan(t, ctx, store.readPool(), `
EXPLAIN QUERY PLAN
SELECT COUNT(DISTINCT turn_id)
FROM messages
WHERE session_id = 's1' AND superseded_by_seq = 0 AND TRIM(turn_id) <> ''`,
		"idx_messages_session_active_turn_seq",
	)

	// 3. 写入基础数据后，在主写连接持有未提交写事务期间验证多条只读查询并发不阻塞。
	now := time.Now().UnixMilli()
	if err := store.CreateProject(ctx, &contracts.ProjectRecord{
		ProjectID:     "proj-rw",
		ProjectHash:   "0123456789abcdef",
		DisplayName:   "WAL 项目",
		LayoutMode:    contracts.ProjectLayoutSingle,
		ProjectionDir: "/tmp/p/0123456789abcdef",
		CreatedUnixMs: now,
		UpdatedUnixMs: now,
	}); err != nil {
		t.Fatalf("CreateProject: %v", err)
	}
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     "sess-rw",
		ProjectID:     "proj-rw",
		Title:         "WAL 并发验证",
		WorkspaceRoot: "/tmp/ws",
		EffectiveCWD:  "/tmp/ws",
		CreatedUnixMs: now,
		UpdatedUnixMs: now,
	}); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	writeTx, err := store.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx write: %v", err)
	}
	if _, err := writeTx.ExecContext(ctx, `UPDATE sessions SET title='in-flight' WHERE session_id='sess-rw'`); err != nil {
		_ = writeTx.Rollback()
		t.Fatalf("writeTx update: %v", err)
	}

	readCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	snap, err := store.GetSnapshotDataWindow(readCtx, "sess-rw", 20, 50)
	if err != nil {
		_ = writeTx.Rollback()
		t.Fatalf("concurrent GetSnapshotDataWindow during write tx failed: %v", err)
	}
	if snap.Session == nil || snap.Session.Title != "WAL 并发验证" {
		_ = writeTx.Rollback()
		t.Fatalf("expected committed WAL snapshot title, got %+v", snap.Session)
	}
	if _, err := store.ListEventsAfter(readCtx, "sess-rw", 0, 10); err != nil {
		_ = writeTx.Rollback()
		t.Fatalf("concurrent ListEventsAfter during write tx failed: %v", err)
	}
	if projs, total, err := store.ListProjects(readCtx, false, 10, 0); err != nil || total != 1 || len(projs) != 1 {
		_ = writeTx.Rollback()
		t.Fatalf("concurrent ListProjects failed: len=%d total=%d err=%v", len(projs), total, err)
	}
	if sessions, total, err := store.ListSessionsByProject(readCtx, "proj-rw", 10, 0); err != nil || total != 1 || len(sessions) != 1 {
		_ = writeTx.Rollback()
		t.Fatalf("concurrent ListSessionsByProject failed: len=%d total=%d err=%v", len(sessions), total, err)
	}
	if _, err := store.ListStorageReconcileSessions(readCtx); err != nil {
		_ = writeTx.Rollback()
		t.Fatalf("concurrent ListStorageReconcileSessions failed: %v", err)
	}
	if err := writeTx.Commit(); err != nil {
		t.Fatalf("commit writeTx: %v", err)
	}

	// 4. Close 幂等且安全释放 readDB 与 sqlDB。
	if err := store.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("second Close must be idempotent: %v", err)
	}
}

func TestBug0199_SubagentFastProbeAndDeterministicTurnHeaders(t *testing.T) {
	ctx := context.Background()
	store, err := Open(":memory:")
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	now := time.Now().UnixMilli()
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     "sess-nosub",
		Title:         "无子代理长会话",
		WorkspaceRoot: "/tmp/ws",
		EffectiveCWD:  "/tmp/ws",
		CreatedUnixMs: now,
		UpdatedUnixMs: now,
	}); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	for i, turnID := range []string{"turn-1", "turn-2"} {
		if _, err := store.AppendEventTx(ctx, "sess-nosub", &contracts.StoredEvent{
			SessionID:       "sess-nosub",
			TurnID:          turnID,
			EventType:       "user_turn_committed",
			TimestampUnixMs: now + int64(i*100),
			Frame: &corev1.SessionServerFrame{
				SessionId:       "sess-nosub",
				TurnId:          turnID,
				TimestampUnixMs: now + int64(i*100),
			},
		}, &contracts.StoredMessage{
			MessageID:     "msg-" + turnID,
			SessionID:     "sess-nosub",
			TurnID:        turnID,
			Role:          corev1.MessageRole_MESSAGE_ROLE_USER,
			CreatedUnixMs: now + int64(i*100),
			Blocks: []*corev1.ContentBlock{
				{Block: &corev1.ContentBlock_Text{Text: &corev1.TextContentBlock{Text: "hello " + turnID}}},
			},
		}, nil); err != nil {
			t.Fatalf("AppendEventTx %s: %v", turnID, err)
		}
	}

	hasSub, err := sessionHasSubagentEventsTx(ctx, store.readPool(), "sess-nosub")
	if err != nil || hasSub {
		t.Fatalf("expected hasSub=false before subagent events, got hasSub=%v err=%v", hasSub, err)
	}

	headers, err := store.ListActiveUserTurnHeaders(ctx, "sess-nosub")
	if err != nil {
		t.Fatalf("ListActiveUserTurnHeaders: %v", err)
	}
	if len(headers) != 2 || headers[0].TurnID != "turn-1" || headers[1].TurnID != "turn-2" {
		t.Fatalf("unexpected headers: %+v", headers)
	}
	if headers[0].FirstSeq == 0 || headers[1].FirstSeq <= headers[0].FirstSeq {
		t.Fatalf("expected strictly increasing FirstSeq, got %+v", headers)
	}

	// 追加一条子代理事件后，快速索引探针应立即命中 true。
	if _, err := store.AppendEventTx(ctx, "sess-nosub", &contracts.StoredEvent{
		SessionID:       "sess-nosub",
		TurnID:          "turn-2",
		EventType:       string(contracts.CanonicalEventSubagentUpdated),
		TimestampUnixMs: now + 500,
		Frame: &corev1.SessionServerFrame{
			SessionId: "sess-nosub",
			TurnId:    "turn-2",
			Event: &corev1.SessionServerFrame_SubagentUpdated{
				SubagentUpdated: &corev1.SubagentUpdatedEvent{
					Subagent: &corev1.ExternalSubagentSnapshot{SubagentId: "sub-1"},
				},
			},
		},
	}, nil, nil); err != nil {
		t.Fatalf("AppendEventTx subagent_updated: %v", err)
	}
	hasSub, err = sessionHasSubagentEventsTx(ctx, store.readPool(), "sess-nosub")
	if err != nil || !hasSub {
		t.Fatalf("expected hasSub=true after subagent_updated, got hasSub=%v err=%v", hasSub, err)
	}
}

func assertCoveringIndexPlan(t *testing.T, ctx context.Context, db *sql.DB, explainSQL, wantIndex string) {
	t.Helper()
	rows, err := db.QueryContext(ctx, explainSQL)
	if err != nil {
		t.Fatalf("EXPLAIN QUERY PLAN failed: %v", err)
	}
	defer func() { _ = rows.Close() }()

	var details []string
	matchedCovering := false
	for rows.Next() {
		var (
			id, parent, notUsed int
			detail              string
		)
		if err := rows.Scan(&id, &parent, &notUsed, &detail); err != nil {
			t.Fatalf("scan explain row: %v", err)
		}
		details = append(details, detail)
		if strings.Contains(detail, "COVERING INDEX") && strings.Contains(detail, wantIndex) {
			matchedCovering = true
		}
	}
	if !matchedCovering {
		t.Fatalf("expected COVERING INDEX %s in query plan, got %v", wantIndex, details)
	}
}

func TestBug0199_ConcurrentCloseWithReadsAndWritesNoRace(t *testing.T) {
	ctx := context.Background()
	store, err := Open(filepath.Join(t.TempDir(), "bug0199_close_race.sqlite3"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	now := time.Now().UnixMilli()
	if err := store.CreateProject(ctx, &contracts.ProjectRecord{
		ProjectID: "proj-close", ProjectHash: "fedcba9876543210", DisplayName: "并发关闭项目",
		LayoutMode: contracts.ProjectLayoutSingle, ProjectionDir: "/tmp/p/fedcba9876543210",
		CreatedUnixMs: now, UpdatedUnixMs: now,
	}); err != nil {
		t.Fatalf("CreateProject: %v", err)
	}
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID: "sess-close", ProjectID: "proj-close", Title: "并发关闭会话",
		WorkspaceRoot: "/tmp/ws", EffectiveCWD: "/tmp/ws", CreatedUnixMs: now, UpdatedUnixMs: now,
	}); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	start := make(chan struct{})
	var wg sync.WaitGroup
	// 并发只读（readDB）、并发写入（sqlDB+writeMu）与并发多次 Close 同时竞争，零 data race / 零 nil panic。
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for j := 0; j < 20; j++ {
				_, _ = store.GetSnapshotDataWindow(ctx, "sess-close", 10, 20)
				_, _, _ = store.ListProjects(ctx, false, 10, 0)
				_, _ = store.ListEventsAfter(ctx, "sess-close", 0, 10)
			}
		}()
	}
	for i := 0; i < 4; i++ {
		workerID := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for j := 0; j < 10; j++ {
				tid := fmt.Sprintf("turn-%d-%d", workerID, j)
				_, _ = store.AppendEventTx(ctx, "sess-close", &contracts.StoredEvent{
					SessionID: "sess-close", TurnID: tid, EventType: "user_turn_committed", TimestampUnixMs: now + int64(j),
					Frame: &corev1.SessionServerFrame{SessionId: "sess-close", TurnId: tid},
				}, nil, nil)
			}
		}()
	}
	closeErrs := make([]error, 6)
	for i := range closeErrs {
		idx := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			closeErrs[idx] = store.Close()
		}()
	}
	close(start)
	wg.Wait()

	for i, cerr := range closeErrs {
		if cerr != nil {
			t.Fatalf("concurrent Close #%d error: %v", i, cerr)
		}
	}
	if store.sqlDB == nil || store.readDB == nil {
		t.Fatal("expected sqlDB and readDB to remain non-nil after Close")
	}
	if _, _, err := store.ListProjects(ctx, false, 10, 0); err == nil {
		t.Fatal("expected post-close read to return closed DB error")
	}
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID: "sess-after-close", Title: "after", WorkspaceRoot: "/tmp/ws", EffectiveCWD: "/tmp/ws",
		CreatedUnixMs: now, UpdatedUnixMs: now,
	}); err == nil {
		t.Fatal("expected post-close write to return closed DB error")
	}
}
