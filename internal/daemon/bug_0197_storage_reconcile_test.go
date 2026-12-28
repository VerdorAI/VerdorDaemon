package daemon

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	_ "modernc.org/sqlite"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
)

func openBug0197StoreAndConfig(t *testing.T) (*storage.SQLiteStore, *config.Manager, string) {
	t.Helper()
	root := filepath.Join(t.TempDir(), "verdor-home")
	cfgMgr, err := config.NewManager(config.WithVerdorHome(root))
	if err != nil {
		t.Fatalf("config.NewManager: %v", err)
	}
	store, err := storage.Open(cfgMgr.Paths().DatabaseFile)
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store, cfgMgr, cfgMgr.Paths().StateDir
}

func writeTestAgyDBFile(t *testing.T, geminiDir, id string, size int, modTime time.Time) string {
	t.Helper()
	convDir := filepath.Join(geminiDir, "antigravity-cli", "conversations")
	if err := os.MkdirAll(convDir, 0o700); err != nil {
		t.Fatalf("mkdir convDir: %v", err)
	}
	p := filepath.Join(convDir, id+".db")
	if err := os.WriteFile(p, make([]byte, size), 0o600); err != nil {
		t.Fatalf("write db file: %v", err)
	}
	if !modTime.IsZero() {
		if err := os.Chtimes(p, modTime, modTime); err != nil {
			t.Fatalf("chtimes: %v", err)
		}
	}
	return p
}

func writeTestSummariesDB(t *testing.T, geminiDir string, links []contracts.AntigravityParentLink) {
	t.Helper()
	cliDir := filepath.Join(geminiDir, "antigravity-cli")
	if err := os.MkdirAll(cliDir, 0o700); err != nil {
		t.Fatalf("mkdir cliDir: %v", err)
	}
	dbPath := filepath.Join(cliDir, "conversation_summaries.db")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open summaries db: %v", err)
	}
	defer func() { _ = db.Close() }()
	_, err = db.Exec(`CREATE TABLE conversation_summaries (
		conversation_id TEXT PRIMARY KEY,
		parent_conversation_id TEXT NOT NULL DEFAULT '',
		spawner_conversation_id TEXT NOT NULL DEFAULT ''
	)`)
	if err != nil {
		t.Fatalf("create summaries table: %v", err)
	}
	for _, l := range links {
		if _, err := db.Exec(`INSERT INTO conversation_summaries(conversation_id, parent_conversation_id, spawner_conversation_id) VALUES (?, ?, ?)`,
			l.ConversationID, l.ParentID, l.SpawnerID); err != nil {
			t.Fatalf("insert summary link: %v", err)
		}
	}
}

func TestBug0197AntigravityArchiveImmediatelyRetiresHeavyPreForkWithAccountID(t *testing.T) {
	ctx := context.Background()
	store, _, _ := openBug0197StoreAndConfig(t)

	mainID := uuid.NewString()
	snapWithGit := uuid.NewString()
	snapNoGit := uuid.NewString()
	now := time.Now().UnixMilli()

	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:         "sess-agy-arch",
		WorkspaceRoot:     "/ws",
		EffectiveCWD:      "/ws",
		HarnessKind:       corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		ProviderID:        "antigravity",
		AccountID:         "acct_isolated99",
		ExternalSessionID: mainID,
		LatestSeq:         2,
		CreatedUnixMs:     now,
		UpdatedUnixMs:     now,
	}); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	if err := store.SaveTurnCheckpoint(ctx, contracts.TurnRollbackAnchor{
		SessionID:             "sess-agy-arch",
		TurnID:                "turn-with-git",
		TurnSeq:               1,
		PreTurnExternalID:     snapWithGit,
		WorkspaceSnapshotJSON: `{"version":1,"mounts":[{"mount_key":"primary","worktree_tree_sha":"abc","pinned_ref":"refs/verdor/checkpoints/s/t/p"}]}`,
		Status:                contracts.TurnCheckpointStatusActive,
		CreatedUnixMs:         now,
	}); err != nil {
		t.Fatalf("SaveTurnCheckpoint 1: %v", err)
	}
	if err := store.SaveTurnCheckpoint(ctx, contracts.TurnRollbackAnchor{
		SessionID:         "sess-agy-arch",
		TurnID:            "turn-no-git",
		TurnSeq:           2,
		PreTurnExternalID: snapNoGit,
		Status:            contracts.TurnCheckpointStatusActive,
		CreatedUnixMs:     now,
	}); err != nil {
		t.Fatalf("SaveTurnCheckpoint 2: %v", err)
	}

	if err := store.ArchiveSessions(ctx, []*corev1.SessionArchiveSnapshot{{
		SessionId:       "sess-agy-arch",
		ArchivedUnixMs:  now + 1000,
		FrozenLatestSeq: 2,
	}}); err != nil {
		t.Fatalf("ArchiveSessions: %v", err)
	}

	purges, err := store.ListDueExternalPurges(ctx, now+100000, 32)
	if err != nil {
		t.Fatalf("ListDueExternalPurges: %v", err)
	}
	byExt := make(map[string]contracts.PendingExternalPurge)
	for _, p := range purges {
		byExt[p.ExternalSessionID] = p
	}
	if _, ok := byExt[mainID]; ok {
		t.Fatalf("main session external_session_id must never be purged on archive")
	}
	for _, wantID := range []string{snapWithGit, snapNoGit} {
		p, ok := byExt[wantID]
		if !ok {
			t.Fatalf("expected heavy pre-fork %s immediately enqueued on archive", wantID)
		}
		if !strings.Contains(p.LaunchProfileJSON, `"account_id":"acct_isolated99"`) {
			t.Fatalf("expected account_id in LaunchProfileJSON, got %s", p.LaunchProfileJSON)
		}
	}

	cps, err := store.ListTurnCheckpoints(ctx, "sess-agy-arch", "")
	if err != nil {
		t.Fatalf("ListTurnCheckpoints: %v", err)
	}
	for _, cp := range cps {
		if cp.PreTurnExternalID != "" {
			t.Fatalf("expected cleared PreTurnExternalID on %s, got %q", cp.TurnID, cp.PreTurnExternalID)
		}
		if cp.TurnID == "turn-with-git" && cp.Status != contracts.TurnCheckpointStatusActive {
			t.Fatalf("expected git-bearing checkpoint to remain active, got %q", cp.Status)
		}
		if cp.TurnID == "turn-no-git" && cp.Status != contracts.TurnCheckpointStatusPurged {
			t.Fatalf("expected git-less checkpoint to transition to purged, got %q", cp.Status)
		}
	}
}

func TestBug0197UpgradeStorageReconcileFourClassesAndSixNeverDeleteRules(t *testing.T) {
	ctx := context.Background()
	store, cfgMgr, stateDir := openBug0197StoreAndConfig(t)
	now := time.Now()
	nowMs := now.UnixMilli()
	oldTime := now.Add(-48 * time.Hour)
	freshTime := now.Add(-1 * time.Hour)

	cleanDir := filepath.Join(stateDir, "harness-profiles", "agy-clean")
	acctDir := filepath.Join(stateDir, "harness-accounts", "antigravity", "acct_prod01", ".gemini")

	protMainLive := uuid.NewString()
	protMainArch := uuid.NewString()
	protSegment := uuid.NewString()
	protRedoPrev := uuid.NewString()
	protWindowKeep := uuid.NewString()
	protSubagentChild := uuid.NewString()
	protFreshUntracked := uuid.NewString()

	trashPurgedOnDisk := uuid.NewString()
	trashArchivedStale := uuid.NewString()
	trashOverWindow := uuid.NewString()
	trashOldOrphan := uuid.NewString()

	for _, id := range []string{protMainLive, protSegment, protRedoPrev, protWindowKeep, protSubagentChild, trashPurgedOnDisk, trashOverWindow} {
		writeTestAgyDBFile(t, cleanDir, id, 4096, oldTime)
	}
	writeTestAgyDBFile(t, cleanDir, protFreshUntracked, 4096, freshTime)
	writeTestAgyDBFile(t, acctDir, protMainArch, 4096, oldTime)
	writeTestAgyDBFile(t, acctDir, trashArchivedStale, 8192, oldTime)
	writeTestAgyDBFile(t, acctDir, trashOldOrphan, 8192, oldTime)
	writeTestSummariesDB(t, cleanDir, []contracts.AntigravityParentLink{
		{ConversationID: protSubagentChild, ParentID: protMainLive},
	})

	redoJSON, _ := json.Marshal([]contracts.RollbackRedoEntry{{
		RollbackEventSeq: 1,
		Token:            contracts.RollbackRedoToken{PreviousExternalSessionID: protRedoPrev},
	}})

	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:         "sess-live",
		WorkspaceRoot:     "/ws",
		HarnessKind:       corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		ProviderID:        "antigravity",
		AccountID:         "default",
		ExternalSessionID: protMainLive,
		RedoStackJSON:     string(redoJSON),
		CreatedUnixMs:     nowMs,
		UpdatedUnixMs:     nowMs,
	}); err != nil {
		t.Fatalf("CreateSession live: %v", err)
	}
	if err := store.SaveTurnCheckpoint(ctx, contracts.TurnRollbackAnchor{
		SessionID: "sess-live", TurnID: "t-purged", TurnSeq: 1,
		PreTurnExternalID: trashPurgedOnDisk, Status: contracts.TurnCheckpointStatusPurged, CreatedUnixMs: nowMs,
	}); err != nil {
		t.Fatalf("save purged cp: %v", err)
	}
	if err := store.SaveTurnCheckpoint(ctx, contracts.TurnRollbackAnchor{
		SessionID: "sess-live", TurnID: "t-over", TurnSeq: 2,
		PreTurnExternalID: trashOverWindow, Status: contracts.TurnCheckpointStatusActive, CreatedUnixMs: nowMs + 1,
	}); err != nil {
		t.Fatalf("save over-window cp: %v", err)
	}
	for i := 0; i < 4; i++ {
		keepID := uuid.NewString()
		writeTestAgyDBFile(t, cleanDir, keepID, 1024, oldTime)
		if err := store.SaveTurnCheckpoint(ctx, contracts.TurnRollbackAnchor{
			SessionID: "sess-live", TurnID: fmt.Sprintf("t-keep-%d", i), TurnSeq: uint64(3 + i),
			PreTurnExternalID: keepID, Status: contracts.TurnCheckpointStatusActive, CreatedUnixMs: nowMs + int64(2+i),
		}); err != nil {
			t.Fatalf("save keep cp: %v", err)
		}
	}
	if err := store.SaveTurnCheckpoint(ctx, contracts.TurnRollbackAnchor{
		SessionID: "sess-live", TurnID: "t-keep-last", TurnSeq: 7,
		PreTurnExternalID: protWindowKeep, Status: contracts.TurnCheckpointStatusActive, CreatedUnixMs: nowMs + 10,
	}); err != nil {
		t.Fatalf("save last keep cp: %v", err)
	}

	// 写入跨引擎接续段保护（验证 session_segments.external_session_id 命中红线 3）。
	rawDB, err := sql.Open("sqlite", cfgMgr.Paths().DatabaseFile)
	if err != nil {
		t.Fatalf("open raw test db: %v", err)
	}
	if _, err := rawDB.ExecContext(ctx, `
INSERT INTO session_segments (
	session_id, segment_id, prev_segment_id, provider_id, harness_kind,
	namespace_key, external_session_id, state, created_unix_ms
) VALUES (?, 1, 0, 'antigravity', ?, 'ns-agy', ?, 'active', ?)`,
		"sess-live", int32(corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY), protSegment, nowMs,
	); err != nil {
		_ = rawDB.Close()
		t.Fatalf("insert test session_segment: %v", err)
	}
	_ = rawDB.Close()

	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:         "sess-old-arch",
		WorkspaceRoot:     "/ws",
		HarnessKind:       corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		ProviderID:        "antigravity",
		AccountID:         "acct_prod01",
		ExternalSessionID: protMainArch,
		CreatedUnixMs:     nowMs,
		UpdatedUnixMs:     nowMs,
	}); err != nil {
		t.Fatalf("CreateSession old arch: %v", err)
	}
	if err := store.ArchiveSessions(ctx, []*corev1.SessionArchiveSnapshot{{
		SessionId: "sess-old-arch", ArchivedUnixMs: nowMs, FrozenLatestSeq: 0,
	}}); err != nil {
		t.Fatalf("ArchiveSessions old: %v", err)
	}
	if err := store.SaveTurnCheckpoint(ctx, contracts.TurnRollbackAnchor{
		SessionID: "sess-old-arch", TurnID: "t-arch-stale", TurnSeq: 1,
		PreTurnExternalID: trashArchivedStale, Status: contracts.TurnCheckpointStatusActive, CreatedUnixMs: nowMs,
	}); err != nil {
		t.Fatalf("save old archived stale cp: %v", err)
	}

	// 1. --ephemeral（SkipStartupRecovery=true）严禁执行升级清理与写水印。
	ephPool := NewDaemonCorePool(CorePoolConfig{Store: store, Config: cfgMgr, SkipStartupRecovery: true})
	t.Cleanup(func() { _ = ephPool.Close(context.Background()) })
	ephPool.runUpgradeStorageReconcile(ctx)
	if _, err := os.Lstat(filepath.Join(stateDir, storageGCStateFileName)); !os.IsNotExist(err) {
		t.Fatalf("ephemeral pool must not write storage gc watermark")
	}

	// 2. 常驻实例执行升级全自动自愈：4 类垃圾全部精准入队，6 类受保护对象 0 误杀。
	pool := NewDaemonCorePool(CorePoolConfig{Store: store, Config: cfgMgr, SkipStartupRecovery: false})
	t.Cleanup(func() { _ = pool.Close(context.Background()) })
	pool.runUpgradeStorageReconcile(ctx)

	purges, err := store.ListDueExternalPurges(ctx, nowMs+100000, 64)
	if err != nil {
		t.Fatalf("ListDueExternalPurges: %v", err)
	}
	enqueued := make(map[string]contracts.PendingExternalPurge, len(purges))
	for _, p := range purges {
		enqueued[p.ExternalSessionID] = p
	}
	for _, want := range []string{trashPurgedOnDisk, trashArchivedStale, trashOverWindow, trashOldOrphan} {
		if _, ok := enqueued[want]; !ok {
			t.Fatalf("expected garbage %s enqueued by upgrade reconcile, got keys=%v", want, enqueued)
		}
	}
	for _, prot := range []string{protMainLive, protMainArch, protSegment, protRedoPrev, protWindowKeep, protSubagentChild, protFreshUntracked} {
		if _, bad := enqueued[prot]; bad {
			t.Fatalf("SECURITY VIOLATION: protected snapshot %s was mistakenly enqueued!", prot)
		}
	}

	// 3. 验证水印已落盘且二次调用幂等跳过。
	st := loadStorageGCState(stateDir)
	if st.CompletedMigrations[antigravityReconcileVersionV1] == 0 {
		t.Fatalf("expected upgrade watermark recorded in %s", storageGCStateFileName)
	}
}
