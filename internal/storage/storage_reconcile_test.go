package storage

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestBuildSQLiteReadOnlyURICrossPlatform(t *testing.T) {
	cases := []struct {
		name       string
		input      string
		wantPrefix string
		wantHas    string
	}{
		{
			name:       "posix_path",
			input:      "/tmp/verdor/conversation_summaries.db",
			wantPrefix: "file:///tmp/verdor/conversation_summaries.db?",
			wantHas:    "mode=ro",
		},
		{
			name:       "special_chars_escaped",
			input:      "/tmp/a b/dir#1/q?x.db",
			wantPrefix: "file:///tmp/a%20b/dir%231/q%3Fx.db?",
			wantHas:    "query_only(1)",
		},
		{
			name:       "windows_drive_path",
			input:      `C:\Users\Alice Smith\agy\conversation_summaries.db`,
			wantPrefix: "file:///C:/Users/Alice%20Smith/agy/conversation_summaries.db?",
			wantHas:    "busy_timeout(2000)",
		},
		{
			name:       "unc_network_path",
			input:      `\\fileserver\share\agy\conversation_summaries.db`,
			wantPrefix: "file:////fileserver/share/agy/conversation_summaries.db?",
			wantHas:    "mode=ro",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := buildSQLiteReadOnlyURI(tc.input)
			if !strings.HasPrefix(got, tc.wantPrefix) {
				t.Fatalf("buildSQLiteReadOnlyURI(%q) = %q, want prefix %q", tc.input, got, tc.wantPrefix)
			}
			if !strings.Contains(got, tc.wantHas) {
				t.Fatalf("buildSQLiteReadOnlyURI(%q) = %q, want substring %q", tc.input, got, tc.wantHas)
			}
			if strings.Contains(got, "immutable=1") {
				t.Fatalf("read-only summaries URI must not set immutable=1 (would skip active WAL frames): %q", got)
			}
			// 将构造出的 URI 真正送入 modernc.org/sqlite 解析器校验，杜绝 invalid uri authority 假绿灯（R2-1）。
			probeDB, openErr := sql.Open("sqlite", got)
			if openErr != nil {
				t.Fatalf("sql.Open rejected URI %q: %v", got, openErr)
			}
			pingErr := probeDB.Ping()
			_ = probeDB.Close()
			if pingErr != nil && strings.Contains(strings.ToLower(pingErr.Error()), "invalid uri authority") {
				t.Fatalf("SQLite rejected URI authority for %q: %v", got, pingErr)
			}
		})
	}
}

func TestReadAntigravityParentLinksReadsActiveWALAndFailsClosed(t *testing.T) {
	ctx := context.Background()
	store, err := Open(filepath.Join(t.TempDir(), "main.sqlite"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	// 1. 文件不存在 -> 合法空态返回 nil, nil。
	missingPath := filepath.Join(t.TempDir(), "missing.db")
	links, err := store.ReadAntigravityParentLinks(ctx, missingPath)
	if err != nil || len(links) != 0 {
		t.Fatalf("missing summaries db: got links=%v err=%v, want nil/nil", links, err)
	}

	// 2. 活跃 WAL 帧未 checkpoint -> 必须可读到最新写入的父子关系（P0-3）。
	walDBPath := filepath.Join(t.TempDir(), "conversation_summaries.db")
	writerDB, err := sql.Open("sqlite", walDBPath)
	if err != nil {
		t.Fatalf("open writer summaries db: %v", err)
	}
	defer func() { _ = writerDB.Close() }()
	for _, stmt := range []string{
		`PRAGMA journal_mode=WAL`,
		`PRAGMA wal_autocheckpoint=0`,
		`CREATE TABLE conversation_summaries (
			conversation_id TEXT PRIMARY KEY,
			parent_conversation_id TEXT NOT NULL DEFAULT '',
			spawner_conversation_id TEXT NOT NULL DEFAULT ''
		)`,
		`INSERT INTO conversation_summaries(conversation_id, parent_conversation_id, spawner_conversation_id)
		 VALUES ('child-wal-1', 'parent-wal-1', 'spawner-wal-1')`,
	} {
		if _, err := writerDB.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("setup wal db (%s): %v", stmt, err)
		}
	}
	if _, err := os.Stat(walDBPath + "-wal"); err != nil {
		t.Fatalf("expected active -wal file present before read, stat err=%v", err)
	}
	links, err = store.ReadAntigravityParentLinks(ctx, walDBPath)
	if err != nil {
		t.Fatalf("ReadAntigravityParentLinks(WAL) failed: %v", err)
	}
	if len(links) != 1 || links[0].ConversationID != "child-wal-1" || links[0].ParentID != "parent-wal-1" || links[0].SpawnerID != "spawner-wal-1" {
		t.Fatalf("expected WAL parent link read accurately, got %+v", links)
	}

	// 3. 旧版 schema 缺父子列 -> 明确区分旧库，允许返回 nil, nil。
	legacyPath := filepath.Join(t.TempDir(), "legacy_summaries.db")
	legacyDB, err := sql.Open("sqlite", legacyPath)
	if err != nil {
		t.Fatalf("open legacy db: %v", err)
	}
	if _, err := legacyDB.ExecContext(ctx, `CREATE TABLE conversation_summaries (conversation_id TEXT PRIMARY KEY, title TEXT)`); err != nil {
		_ = legacyDB.Close()
		t.Fatalf("create legacy table: %v", err)
	}
	_ = legacyDB.Close()
	links, err = store.ReadAntigravityParentLinks(ctx, legacyPath)
	if err != nil || len(links) != 0 {
		t.Fatalf("legacy schema without parent cols: got links=%v err=%v, want nil/nil", links, err)
	}

	// 4. 损坏的数据库文件 -> 必须 Fail-Closed 返回错误，严禁静默吞错！
	corruptPath := filepath.Join(t.TempDir(), "corrupt_summaries.db")
	if err := os.WriteFile(corruptPath, []byte("not-a-valid-sqlite-database-header"), 0o600); err != nil {
		t.Fatalf("write corrupt file: %v", err)
	}
	if _, err := store.ReadAntigravityParentLinks(ctx, corruptPath); err == nil {
		t.Fatalf("corrupt summaries db must fail closed with non-nil error")
	}

	// 5. 符号链接文件 -> 拒绝读取并返回错误。
	if runtime.GOOS != "windows" {
		symPath := filepath.Join(t.TempDir(), "sym_summaries.db")
		if err := os.Symlink(walDBPath, symPath); err != nil {
			t.Fatalf("create symlink: %v", err)
		}
		if _, err := store.ReadAntigravityParentLinks(ctx, symPath); err == nil {
			t.Fatalf("symlink summaries db must be refused with error")
		}
	}
}

func TestArchiveHeavyPreForkSyncsUndoCountAndCoversACP(t *testing.T) {
	ctx := context.Background()
	store, err := Open(filepath.Join(t.TempDir(), "archive_undo.sqlite"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	now := time.Now().UnixMilli()
	mainID := uuid.NewString()
	snapNoGit := uuid.NewString()

	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:         "sess-acp-nogit",
		WorkspaceRoot:     "/ws",
		HarnessKind:       corev1.HarnessKind_HARNESS_KIND_ACP,
		ProviderID:        "antigravity",
		AccountID:         "acct_acp1",
		ExternalSessionID: mainID,
		LatestSeq:         1,
		UndoCount:         1,
		CreatedUnixMs:     now,
		UpdatedUnixMs:     now,
	}); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	if err := store.SaveTurnCheckpoint(ctx, contracts.TurnRollbackAnchor{
		SessionID:         "sess-acp-nogit",
		TurnID:            "turn-nogit",
		TurnSeq:           1,
		PreTurnExternalID: snapNoGit,
		Status:            contracts.TurnCheckpointStatusActive,
		CreatedUnixMs:     now,
	}); err != nil {
		t.Fatalf("SaveTurnCheckpoint: %v", err)
	}

	if err := store.ArchiveSessions(ctx, []*corev1.SessionArchiveSnapshot{{
		SessionId:       "sess-acp-nogit",
		ArchivedUnixMs:  now + 100,
		FrozenLatestSeq: 1,
	}}); err != nil {
		t.Fatalf("ArchiveSessions: %v", err)
	}

	rec, err := store.GetSession(ctx, "sess-acp-nogit")
	if err != nil {
		t.Fatalf("GetSession: %v", err)
	}
	if rec.UndoCount != 0 {
		t.Fatalf("expected sessions.undo_count synced to 0 after retiring git-less heavy pre-fork, got %d", rec.UndoCount)
	}
	purges, err := store.ListDueExternalPurges(ctx, now+10000, 10)
	if err != nil {
		t.Fatalf("ListDueExternalPurges: %v", err)
	}
	if len(purges) != 1 || purges[0].ExternalSessionID != snapNoGit {
		t.Fatalf("expected ACP heavy pre-fork %s enqueued on archive, got %+v", snapNoGit, purges)
	}
}
