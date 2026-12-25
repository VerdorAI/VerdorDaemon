package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/protobuf/proto"
)

func TestMigrationV20IdempotentBackfillFromPreV20(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "legacy_v19.sqlite3")

	// 1. 构造停留在 v19（未应用 v20）的历史数据库。
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("sql.Open failed: %v", err)
	}
	if _, err := rawDB.ExecContext(ctx, `
CREATE TABLE IF NOT EXISTS schema_migrations (
	version         INTEGER PRIMARY KEY,
	name            TEXT NOT NULL,
	applied_unix_ms INTEGER NOT NULL
);`); err != nil {
		t.Fatalf("create schema_migrations failed: %v", err)
	}
	for _, m := range schemaMigrations {
		if m.version >= 20 {
			continue
		}
		tx, err := rawDB.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("begin tx v%d: %v", m.version, err)
		}
		if strings.TrimSpace(m.sql) != "" {
			if _, err := tx.ExecContext(ctx, m.sql); err != nil {
				_ = tx.Rollback()
				t.Fatalf("exec sql v%d: %v", m.version, err)
			}
		}
		if m.apply != nil {
			if err := m.apply(ctx, tx); err != nil {
				_ = tx.Rollback()
				t.Fatalf("apply hook v%d: %v", m.version, err)
			}
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO schema_migrations(version, name, applied_unix_ms) VALUES (?, ?, ?)`, m.version, m.name, 1000); err != nil {
			_ = tx.Rollback()
			t.Fatalf("record migration v%d: %v", m.version, err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("commit v%d: %v", m.version, err)
		}
	}

	// 插入历史虚拟项目与 3 条存量会话：
	// - sess_legacy_claude：显式 provider_id='claude-code'，含费用，updated_unix_ms > 0；
	// - sess_legacy_codex：空 provider_id 仅靠 harness_kind=6 推导，无费用，updated_unix_ms = 0 回退 created_unix_ms；
	// - sess_legacy_empty：零消耗，不应回填。
	ts1 := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC).UnixMilli()
	ts2 := time.Date(2026, 12, 11, 8, 30, 0, 0, time.UTC).UnixMilli()
	if _, err := rawDB.ExecContext(ctx, `
INSERT INTO projects(project_id, project_hash, display_name, layout_mode, projection_dir, created_unix_ms, updated_unix_ms)
VALUES ('proj_legacy', 'hash_legacy', '存量仓库', 'single', '/tmp/proj_legacy', ?, ?)`, ts1, ts1); err != nil {
		t.Fatalf("insert legacy project failed: %v", err)
	}
	if _, err := rawDB.ExecContext(ctx, `
INSERT INTO sessions(
	session_id, project_id, title, workspace_root, effective_cwd,
	harness_kind, provider_id, model_provider, model_id,
	usage_input_tokens, usage_output_tokens, usage_cache_read_tokens, usage_cache_write_tokens, usage_thought_tokens, usage_cost_usd,
	created_unix_ms, updated_unix_ms
) VALUES
	('sess_legacy_claude', 'proj_legacy', '旧 Claude 会话', '/tmp/ws', '/tmp/ws', 5, 'claude-code', 'anthropic', 'claude-sonnet-4-5', 1000, 400, 3000, 500, 100, 1.25, ?, ?),
	('sess_legacy_codex', '', '旧 Codex 会话', '/tmp/ws', '/tmp/ws', 6, '', 'openai', 'gpt-5.3-codex', 2000, 600, 0, 0, 250, 0, ?, 0),
	('sess_legacy_empty', '', '空会话', '/tmp/ws', '/tmp/ws', 1, 'bamboo', 'openai', 'gpt-5', 0, 0, 0, 0, 0, 0, ?, ?)`,
		ts1-1000, ts1, ts2, ts2, ts2,
	); err != nil {
		t.Fatalf("insert legacy sessions failed: %v", err)
	}
	if err := rawDB.Close(); err != nil {
		t.Fatalf("close rawDB failed: %v", err)
	}

	// 2. 通过 Open 升级至 v20 并校验回填零误差。
	store, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open(upgrade to v20) failed: %v", err)
	}

	var maxVer int
	if err := store.sqlDB.QueryRowContext(ctx, `SELECT MAX(version) FROM schema_migrations`).Scan(&maxVer); err != nil {
		t.Fatalf("query max migration version: %v", err)
	}
	if maxVer < 20 {
		t.Fatalf("expected schema version >= 20, got %d", maxVer)
	}

	assertBackfillExact := func(stage string, st *SQLiteStore) {
		t.Helper()
		var ledgerCount int
		if err := st.sqlDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM usage_turn_ledger`).Scan(&ledgerCount); err != nil {
			t.Fatalf("[%s] count usage_turn_ledger: %v", stage, err)
		}
		if ledgerCount != 2 {
			t.Fatalf("[%s] expected 2 backfilled rows (excluding zero-usage session), got %d", stage, ledgerCount)
		}

		// 验证两条回填记录的 turn_id、provider_id、cost_source 与 recorded_unix_ms。
		var (
			turnID     string
			providerID string
			costSource string
			recordedMs int64
		)
		if err := st.sqlDB.QueryRowContext(ctx, `
SELECT turn_id, provider_id, cost_source, recorded_unix_ms
FROM usage_turn_ledger WHERE session_id = 'sess_legacy_claude'`).Scan(&turnID, &providerID, &costSource, &recordedMs); err != nil {
			t.Fatalf("[%s] query claude backfill row: %v", stage, err)
		}
		if turnID != contracts.LegacyUsageBackfillTurnID || providerID != "claude-code" || costSource != contracts.UsageCostSourceReported || recordedMs != ts1 {
			t.Fatalf("[%s] unexpected claude backfill row: turn=%q provider=%q costSource=%q ts=%d", stage, turnID, providerID, costSource, recordedMs)
		}

		if err := st.sqlDB.QueryRowContext(ctx, `
SELECT turn_id, provider_id, cost_source, recorded_unix_ms
FROM usage_turn_ledger WHERE session_id = 'sess_legacy_codex'`).Scan(&turnID, &providerID, &costSource, &recordedMs); err != nil {
			t.Fatalf("[%s] query codex backfill row: %v", stage, err)
		}
		if turnID != contracts.LegacyUsageBackfillTurnID || providerID != "codex" || costSource != contracts.UsageCostSourceUnknown || recordedMs != ts2 {
			t.Fatalf("[%s] unexpected codex backfill row: turn=%q provider=%q costSource=%q ts=%d", stage, turnID, providerID, costSource, recordedMs)
		}

		// 验证 QueryUsageOverview 与原 sessions 总计 Token 误差为 0。
		ov, err := st.QueryUsageOverview(ctx, 0, 0)
		if err != nil {
			t.Fatalf("[%s] QueryUsageOverview failed: %v", stage, err)
		}
		if ov.Summary.Total.InputTokens != 3000 ||
			ov.Summary.Total.OutputTokens != 1000 ||
			ov.Summary.Total.CacheReadTokens != 3000 ||
			ov.Summary.Total.CacheWriteTokens != 500 ||
			ov.Summary.Total.ThoughtTokens != 350 ||
			math.Abs(ov.Summary.Total.CostUsd-1.25) > 1e-9 {
			t.Fatalf("[%s] backfill total mismatch: %+v", stage, ov.Summary.Total)
		}
		if ov.Summary.TotalTurns != 2 || ov.Summary.ActiveSessions != 2 || ov.Summary.ActiveProviders != 2 {
			t.Fatalf("[%s] unexpected summary counts: %+v", stage, ov.Summary)
		}
	}

	assertBackfillExact("first-upgrade", store)
	if err := store.Close(); err != nil {
		t.Fatalf("close store failed: %v", err)
	}

	// 3. 删除 v20 迁移记录模拟重复应用，验证 DDL 与回填严格幂等。
	rawDB2, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("reopen rawDB2 failed: %v", err)
	}
	if _, err := rawDB2.ExecContext(ctx, `DELETE FROM schema_migrations WHERE version = 20`); err != nil {
		t.Fatalf("delete v20 migration record failed: %v", err)
	}
	_ = rawDB2.Close()

	reopened, err := Open(dbPath)
	if err != nil {
		t.Fatalf("reopen Open(idempotent v20) failed: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	assertBackfillExact("idempotent-reapply", reopened)
}

func TestUsageLedgerAtomicCommitModelSwitchTimezoneAndDeletePreservation(t *testing.T) {
	ctx := context.Background()
	store, _ := openTestStore(t)

	// 空库聚合应安全返回零值且不触发除零 NaN/Inf。
	emptyOv, err := store.QueryUsageOverview(ctx, 0, 480)
	if err != nil {
		t.Fatalf("QueryUsageOverview(empty) failed: %v", err)
	}
	if emptyOv.Summary.CacheHitRate != 0 || emptyOv.Summary.TotalTurns != 0 || len(emptyOv.DailyBuckets) != 0 {
		t.Fatalf("unexpected empty overview: %+v", emptyOv.Summary)
	}

	// 创建虚拟项目用于项目排行测试。
	if err := store.CreateProject(ctx, &contracts.ProjectRecord{
		ProjectID:     "proj_alpha",
		ProjectHash:   "hash_alpha",
		DisplayName:   "核心项目 Alpha",
		LayoutMode:    "single",
		ProjectionDir: "/tmp/proj_alpha",
	}); err != nil {
		t.Fatalf("CreateProject failed: %v", err)
	}

	// 会话 1：绑定 proj_alpha，Claude Code，跨天 + 同会话切换模型 + 单回合多步 UsageDelta 累加。
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     "sess_claude_proj",
		ProjectID:     "proj_alpha",
		Title:         "架构重构主会话",
		WorkspaceRoot: "/tmp/ws",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
		ProviderID:    "claude-code",
		ModelProvider: "anthropic",
		ModelID:       "claude-sonnet-4-5",
	}); err != nil {
		t.Fatalf("CreateSession(sess_claude_proj) failed: %v", err)
	}

	// 会话 2：自由对话（project_id == ""），Codex，无费用上报。
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     "sess_codex_free",
		Title:         "自由问答",
		WorkspaceRoot: "/tmp/ws",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CODEX,
		ProviderID:    "codex",
		ModelProvider: "openai",
		ModelID:       "gpt-5.3-codex",
	}); err != nil {
		t.Fatalf("CreateSession(sess_codex_free) failed: %v", err)
	}

	// 时间点：
	// tDay1UTC = 2026-12-10 18:00:00 UTC -> UTC 下为 2026-12-10，UTC+8 (+480m) 下为 2026-12-11！
	// tDay2UTC = 2026-12-11 10:00:00 UTC -> UTC 与 UTC+8 下均为 2026-12-11。
	// tDay3UTC = 2026-12-12 09:00:00 UTC -> UTC 与 UTC+8 下均为 2026-12-12。
	tDay1UTC := time.Date(2026, 12, 10, 18, 0, 0, 0, time.UTC).UnixMilli()
	tDay2UTC := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC).UnixMilli()
	tDay3UTC := time.Date(2026, 12, 12, 9, 0, 0, 0, time.UTC).UnixMilli()

	// Turn 1（sess_claude_proj，model = claude-sonnet-4-5，多步工具循环两次增量写入同一 turn_id）。
	if _, err := store.CommitTurnTx(ctx, contracts.CommitTurnParams{
		SessionID:       "sess_claude_proj",
		TurnID:          "turn-1",
		TimestampUnixMs: tDay1UTC,
	}); err != nil {
		t.Fatalf("CommitTurnTx(turn-1) failed: %v", err)
	}
	if _, err := store.AppendEventTx(ctx, "sess_claude_proj", &contracts.StoredEvent{
		TurnID:          "turn-1",
		EventType:       "usage_updated",
		TimestampUnixMs: tDay1UTC,
		Frame:           &corev1.SessionServerFrame{TurnId: "turn-1"},
	}, nil, &contracts.SessionStatusUpdate{
		UsageDelta: &contracts.UsageTotals{
			InputTokens:      1000,
			OutputTokens:     200,
			CacheReadTokens:  3000,
			CacheWriteTokens: 500,
			CostUSD:          0.30,
		},
		UpdatedUnixMs: tDay1UTC,
	}); err != nil {
		t.Fatalf("AppendEventTx(turn-1 step1) failed: %v", err)
	}
	if _, err := store.AppendEventTx(ctx, "sess_claude_proj", &contracts.StoredEvent{
		TurnID:          "turn-1",
		EventType:       "usage_updated",
		TimestampUnixMs: tDay1UTC + 5000,
		Frame:           &corev1.SessionServerFrame{TurnId: "turn-1"},
	}, nil, &contracts.SessionStatusUpdate{
		UsageDelta: &contracts.UsageTotals{
			InputTokens:     500,
			OutputTokens:    300,
			CacheReadTokens: 1000,
			CostUSD:         0.20,
		},
		UpdatedUnixMs: tDay1UTC + 5000,
	}); err != nil {
		t.Fatalf("AppendEventTx(turn-1 step2) failed: %v", err)
	}

	// 同会话中途切换模型为 claude-opus-4-1，再执行 Turn 2。
	opusModel := "claude-opus-4-1"
	completed := corev1.TurnStatus_TURN_STATUS_COMPLETED
	emptyTurn := ""
	if _, err := store.CommitTurnTx(ctx, contracts.CommitTurnParams{
		SessionID:       "sess_claude_proj",
		TurnID:          "turn-2",
		TimestampUnixMs: tDay2UTC,
	}); err != nil {
		t.Fatalf("CommitTurnTx(turn-2) failed: %v", err)
	}
	if _, err := store.AppendEventTx(ctx, "sess_claude_proj", &contracts.StoredEvent{
		TurnID:          "turn-2",
		EventType:       "turn_settled",
		TimestampUnixMs: tDay2UTC,
		Frame:           &corev1.SessionServerFrame{TurnId: "turn-2"},
	}, nil, &contracts.SessionStatusUpdate{
		ActiveTurnID: &emptyTurn,
		TurnStatus:   &completed,
		ModelID:      &opusModel,
		UsageDelta: &contracts.UsageTotals{
			InputTokens:      2000,
			OutputTokens:     800,
			CacheReadTokens:  6000,
			CacheWriteTokens: 500,
			ThoughtTokens:    400,
			CostUSD:          1.50,
		},
		UpdatedUnixMs: tDay2UTC,
	}); err != nil {
		t.Fatalf("AppendEventTx(turn-2) failed: %v", err)
	}

	// Turn 3（sess_codex_free，位于第 3 天）。
	if _, err := store.CommitTurnTx(ctx, contracts.CommitTurnParams{
		SessionID:       "sess_codex_free",
		TurnID:          "turn-c1",
		TimestampUnixMs: tDay3UTC,
	}); err != nil {
		t.Fatalf("CommitTurnTx(turn-c1) failed: %v", err)
	}
	if _, err := store.AppendEventTx(ctx, "sess_codex_free", &contracts.StoredEvent{
		TurnID:          "turn-c1",
		EventType:       "turn_settled",
		TimestampUnixMs: tDay3UTC,
		Frame:           &corev1.SessionServerFrame{TurnId: "turn-c1"},
	}, nil, &contracts.SessionStatusUpdate{
		ActiveTurnID: &emptyTurn,
		TurnStatus:   &completed,
		UsageDelta: &contracts.UsageTotals{
			InputTokens:     4000,
			OutputTokens:    1000,
			CacheReadTokens: 2000,
			ThoughtTokens:   500,
		},
		UpdatedUnixMs: tDay3UTC,
	}); err != nil {
		t.Fatalf("AppendEventTx(turn-c1) failed: %v", err)
	}

	// 1. 验证 UTC (0) 下按天拆成 3 天：2026-12-10, 2026-12-11, 2026-12-12。
	ovUTC, err := store.QueryUsageOverview(ctx, 0, 0)
	if err != nil {
		t.Fatalf("QueryUsageOverview(UTC) failed: %v", err)
	}
	if len(ovUTC.DailyBuckets) != 3 {
		t.Fatalf("expected 3 daily buckets in UTC, got %d: %+v", len(ovUTC.DailyBuckets), ovUTC.DailyBuckets)
	}
	if ovUTC.DailyBuckets[0].DayKey != "2026-12-10" ||
		ovUTC.DailyBuckets[1].DayKey != "2026-12-11" ||
		ovUTC.DailyBuckets[2].DayKey != "2026-12-12" {
		t.Fatalf("unexpected UTC day keys: %s, %s, %s",
			ovUTC.DailyBuckets[0].DayKey, ovUTC.DailyBuckets[1].DayKey, ovUTC.DailyBuckets[2].DayKey)
	}
	// 验证 turn-1 多步累加精准：input=1500, output=500, cache_read=4000, cache_write=500, cost=0.50。
	b0 := ovUTC.DailyBuckets[0]
	if b0.TurnCount != 1 || b0.Total.InputTokens != 1500 || b0.Total.OutputTokens != 500 || b0.Total.CacheReadTokens != 4000 || math.Abs(b0.Total.CostUsd-0.50) > 1e-9 {
		t.Fatalf("unexpected day0 bucket: %+v", b0)
	}
	if b0.ByProvider["claude-code"] == nil || b0.ByProvider["claude-code"].InputTokens != 1500 {
		t.Fatalf("unexpected day0 ByProvider: %+v", b0.ByProvider)
	}

	// 2. 验证 UTC+8 (+480) 下 tDay1UTC 与 tDay2UTC 合并进 2026-12-11，总计 2 天：2026-12-11, 2026-12-12。
	ovCST, err := store.QueryUsageOverview(ctx, 0, 480)
	if err != nil {
		t.Fatalf("QueryUsageOverview(UTC+8) failed: %v", err)
	}
	if len(ovCST.DailyBuckets) != 2 {
		t.Fatalf("expected 2 daily buckets in UTC+8, got %d", len(ovCST.DailyBuckets))
	}
	if ovCST.DailyBuckets[0].DayKey != "2026-12-11" || ovCST.DailyBuckets[0].TurnCount != 2 {
		t.Fatalf("expected 2026-12-11 to contain 2 turns in UTC+8, got %+v", ovCST.DailyBuckets[0])
	}
	if ovCST.DailyBuckets[1].DayKey != "2026-12-12" || ovCST.DailyBuckets[1].TurnCount != 1 {
		t.Fatalf("expected 2026-12-12 to contain 1 turn in UTC+8, got %+v", ovCST.DailyBuckets[1])
	}

	// 3. 验证全局 Summary 与缓存命中率。
	// 总计：input = 1500+2000+4000 = 7500, output = 500+800+1000 = 2300,
	// cache_read = 4000+6000+2000 = 12000, cache_write = 500+500+0 = 1000, thought = 400+500 = 900, cost = 2.00.
	// cache_hit_rate = 12000 / (7500 + 12000 + 1000) = 12000 / 20500.
	wantHitRate := 12000.0 / 20500.0
	if ovUTC.Summary.Total.InputTokens != 7500 ||
		ovUTC.Summary.Total.OutputTokens != 2300 ||
		ovUTC.Summary.Total.CacheReadTokens != 12000 ||
		ovUTC.Summary.Total.CacheWriteTokens != 1000 ||
		ovUTC.Summary.Total.ThoughtTokens != 900 ||
		math.Abs(ovUTC.Summary.Total.CostUsd-2.00) > 1e-9 {
		t.Fatalf("unexpected summary totals: %+v", ovUTC.Summary.Total)
	}
	if math.Abs(ovUTC.Summary.CacheHitRate-wantHitRate) > 1e-9 {
		t.Fatalf("cache_hit_rate = %v, want %v", ovUTC.Summary.CacheHitRate, wantHitRate)
	}
	if ovUTC.Summary.TotalTurns != 3 || ovUTC.Summary.ActiveSessions != 2 || ovUTC.Summary.ActiveProviders != 2 {
		t.Fatalf("unexpected summary counts: %+v", ovUTC.Summary)
	}

	// 4. 验证同会话切换模型被准确拆为两条独立 ModelUsageRow，按总 Token 降序排列。
	// opus: 2000+800+6000+500+400 = 9700
	// codex: 4000+1000+2000+500 = 7500
	// sonnet: 1500+500+4000+500 = 6500
	if len(ovUTC.TopModels) != 3 {
		t.Fatalf("expected 3 models, got %d", len(ovUTC.TopModels))
	}
	if ovUTC.TopModels[0].ModelId != "claude-opus-4-1" ||
		ovUTC.TopModels[1].ModelId != "gpt-5.3-codex" ||
		ovUTC.TopModels[2].ModelId != "claude-sonnet-4-5" {
		t.Fatalf("unexpected TopModels order: %+v", ovUTC.TopModels)
	}
	if ovUTC.TopModels[0].ProviderDisplayName != "Claude Code" {
		t.Fatalf("expected fallback display name 'Claude Code', got %q", ovUTC.TopModels[0].ProviderDisplayName)
	}

	// 5. 验证项目分布（proj_alpha 显示名 + 空 project_id 归入「自由对话」）。
	// proj_alpha: 9700 + 6500 = 16200, 1 session, 2 turns
	// free chat: 7500, 1 session, 1 turn
	if len(ovUTC.TopProjects) != 2 {
		t.Fatalf("expected 2 projects, got %d", len(ovUTC.TopProjects))
	}
	if ovUTC.TopProjects[0].ProjectId != "proj_alpha" || ovUTC.TopProjects[0].DisplayName != "核心项目 Alpha" || ovUTC.TopProjects[0].SessionCount != 1 || ovUTC.TopProjects[0].TurnCount != 2 {
		t.Fatalf("unexpected top project[0]: %+v", ovUTC.TopProjects[0])
	}
	if ovUTC.TopProjects[1].ProjectId != "" || ovUTC.TopProjects[1].DisplayName != "自由对话" || ovUTC.TopProjects[1].SessionCount != 1 || ovUTC.TopProjects[1].TurnCount != 1 {
		t.Fatalf("unexpected top project[1]: %+v", ovUTC.TopProjects[1])
	}

	// 6. 验证 sinceUnixMs 时间窗口过滤（只含 tDay2UTC 及之后）。
	ovSince, err := store.QueryUsageOverview(ctx, tDay2UTC, 0)
	if err != nil {
		t.Fatalf("QueryUsageOverview(since) failed: %v", err)
	}
	if ovSince.Summary.TotalTurns != 2 || ovSince.Summary.Total.InputTokens != 6000 {
		t.Fatalf("unexpected filtered overview: %+v", ovSince.Summary)
	}

	// 7. 验证 QueryProviderUsageDetail（支持别名归一化 "claude_code" -> "claude-code"）。
	detail, err := store.QueryProviderUsageDetail(ctx, "claude_code", 0, 0)
	if err != nil {
		t.Fatalf("QueryProviderUsageDetail failed: %v", err)
	}
	if detail.RangeTotals.ProviderID != "claude-code" || detail.RangeTotals.TurnCount != 2 || detail.RangeTotals.SessionCount != 1 {
		t.Fatalf("unexpected provider RangeTotals: %+v", detail.RangeTotals)
	}
	if len(detail.Models) != 2 || detail.Models[0].ModelId != "claude-opus-4-1" || detail.Models[1].ModelId != "claude-sonnet-4-5" {
		t.Fatalf("unexpected provider Models: %+v", detail.Models)
	}
	if len(detail.TopSessions) != 1 ||
		detail.TopSessions[0].SessionId != "sess_claude_proj" ||
		detail.TopSessions[0].Title != "架构重构主会话" ||
		detail.TopSessions[0].ProjectName != "核心项目 Alpha" ||
		detail.TopSessions[0].ModelId != "claude-opus-4-1" {
		t.Fatalf("unexpected provider TopSessions: %+v", detail.TopSessions)
	}
	if len(detail.DailyBuckets) != 2 {
		t.Fatalf("expected 2 daily buckets for claude-code in UTC, got %d", len(detail.DailyBuckets))
	}

	// 8. 删除 sess_claude_proj 后，usage_turn_ledger 与聚合结果必须完整保留不失真。
	if err := store.DeleteSession(ctx, "sess_claude_proj"); err != nil {
		t.Fatalf("DeleteSession failed: %v", err)
	}
	ovAfterDelete, err := store.QueryUsageOverview(ctx, 0, 0)
	if err != nil {
		t.Fatalf("QueryUsageOverview(after delete) failed: %v", err)
	}
	if ovAfterDelete.Summary.Total.InputTokens != ovUTC.Summary.Total.InputTokens ||
		ovAfterDelete.Summary.Total.OutputTokens != ovUTC.Summary.Total.OutputTokens ||
		ovAfterDelete.Summary.Total.CacheReadTokens != ovUTC.Summary.Total.CacheReadTokens ||
		math.Abs(ovAfterDelete.Summary.Total.CostUsd-ovUTC.Summary.Total.CostUsd) > 1e-9 ||
		ovAfterDelete.Summary.TotalTurns != ovUTC.Summary.TotalTurns {
		t.Fatalf("ledger totals changed after deleting session: before=%+v after=%+v", ovUTC.Summary, ovAfterDelete.Summary)
	}
	// 删除会话后 QueryProviderUsageDetail 仍可聚合出该历史会话的消耗并回退展示 model_id 与 recorded_unix_ms。
	detailAfterDelete, err := store.QueryProviderUsageDetail(ctx, "claude-code", 0, 0)
	if err != nil {
		t.Fatalf("QueryProviderUsageDetail(after delete) failed: %v", err)
	}
	if len(detailAfterDelete.TopSessions) != 1 ||
		detailAfterDelete.TopSessions[0].SessionId != "sess_claude_proj" ||
		detailAfterDelete.TopSessions[0].ProjectName != "核心项目 Alpha" ||
		detailAfterDelete.TopSessions[0].ModelId != "claude-opus-4-1" ||
		detailAfterDelete.TopSessions[0].UpdatedUnixMs != tDay2UTC {
		t.Fatalf("unexpected TopSessions after delete: %+v", detailAfterDelete.TopSessions)
	}
}

func TestUsageTopLimitsAndEstimatedCostFlag(t *testing.T) {
	ctx := context.Background()
	store, _ := openTestStore(t)

	nowMs := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC).UnixMilli()
	// 写入 15 个不同模型、15 个不同项目、7 个同 provider 会话，验证 Top12 / Top12 / Top5 截断与排序及 estimated 标记。
	for i := 1; i <= 15; i++ {
		sid := fmt.Sprintf("sess_%02d", i)
		pid := fmt.Sprintf("proj_%02d", i)
		mid := fmt.Sprintf("model-%02d", i)
		costSource := contracts.UsageCostSourceReported
		if i == 15 {
			costSource = contracts.UsageCostSourceEstimated
		}
		if _, err := store.sqlDB.ExecContext(ctx, `
INSERT INTO usage_turn_ledger (
	session_id, turn_id, provider_id, harness_kind, model_provider, model_id, project_id,
	input_tokens, output_tokens, cache_read_tokens, cache_write_tokens, thought_tokens,
	cost_usd, cost_source, recorded_unix_ms
) VALUES (?, 't1', 'bamboo', 1, 'openai', ?, ?, ?, 100, 0, 0, 0, 0.5, ?, ?)`,
			sid, mid, pid, i*1000, costSource, nowMs+int64(i),
		); err != nil {
			t.Fatalf("insert ledger row %d failed: %v", i, err)
		}
	}

	ov, err := store.QueryUsageOverview(ctx, 0, 0)
	if err != nil {
		t.Fatalf("QueryUsageOverview failed: %v", err)
	}
	if !ov.Summary.HasEstimatedCost {
		t.Fatalf("expected HasEstimatedCost=true when an estimated ledger row exists")
	}
	if len(ov.TopModels) != 12 {
		t.Fatalf("expected TopModels capped at 12, got %d", len(ov.TopModels))
	}
	if ov.TopModels[0].ModelId != "model-15" || !ov.TopModels[0].CostEstimated {
		t.Fatalf("expected top model to be model-15 with CostEstimated=true, got %+v", ov.TopModels[0])
	}
	if len(ov.TopProjects) != 12 {
		t.Fatalf("expected TopProjects capped at 12, got %d", len(ov.TopProjects))
	}
	if ov.TopProjects[0].ProjectId != "proj_15" {
		t.Fatalf("expected top project to be proj_15, got %+v", ov.TopProjects[0])
	}

	detail, err := store.QueryProviderUsageDetail(ctx, "bamboo", 0, 0)
	if err != nil {
		t.Fatalf("QueryProviderUsageDetail failed: %v", err)
	}
	if len(detail.TopSessions) != 5 {
		t.Fatalf("expected TopSessions capped at 5, got %d", len(detail.TopSessions))
	}
	if detail.TopSessions[0].SessionId != "sess_15" || detail.TopSessions[4].SessionId != "sess_11" {
		t.Fatalf("unexpected TopSessions ranking: first=%s last=%s", detail.TopSessions[0].SessionId, detail.TopSessions[4].SessionId)
	}

	// 空 provider_id 应返回 ErrInvalidArgument。
	if _, err := store.QueryProviderUsageDetail(ctx, "   ", 0, 0); !errors.Is(err, contracts.ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for empty providerID, got %v", err)
	}
}

func TestQuotaCacheUpsertAndList(t *testing.T) {
	ctx := context.Background()
	store, _ := openTestStore(t)

	// 参数校验。
	if err := store.UpsertQuotaCache(ctx, contracts.UsageQuotaCacheEntry{
		ProviderID:    "",
		SnapshotProto: []byte{1},
	}); !errors.Is(err, contracts.ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for empty provider_id, got %v", err)
	}
	if err := store.UpsertQuotaCache(ctx, contracts.UsageQuotaCacheEntry{
		ProviderID:    "claude-code",
		SnapshotProto: nil,
	}); !errors.Is(err, contracts.ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for empty snapshot_proto, got %v", err)
	}

	claudeSnap1, err := proto.Marshal(&corev1.ProviderQuotaSnapshot{
		ProviderId:    "claude-code",
		DisplayName:   "Claude Code",
		PlanLabel:     "Max 5x",
		MaskedAccount: "x***@verdor.dev",
		FetchStatus:   corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_OK,
	})
	if err != nil {
		t.Fatalf("marshal claudeSnap1: %v", err)
	}
	codexSnap, err := proto.Marshal(&corev1.ProviderQuotaSnapshot{
		ProviderId:    "codex",
		DisplayName:   "Codex",
		PlanLabel:     "Plus",
		MaskedAccount: "u***@verdor.dev",
		FetchStatus:   corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_OK,
	})
	if err != nil {
		t.Fatalf("marshal codexSnap: %v", err)
	}

	// 写入 codex 与别名 "claude_code"（自动归一化为 "claude-code"）。
	if err := store.UpsertQuotaCache(ctx, contracts.UsageQuotaCacheEntry{
		ProviderID:          "codex",
		SnapshotProto:       codexSnap,
		FetchedAtUnixMs:     1000,
		CooldownUntilUnixMs: 2000,
		UpdatedUnixMs:       1500,
	}); err != nil {
		t.Fatalf("UpsertQuotaCache(codex) failed: %v", err)
	}
	if err := store.UpsertQuotaCache(ctx, contracts.UsageQuotaCacheEntry{
		ProviderID:          "claude_code",
		SnapshotProto:       claudeSnap1,
		FetchedAtUnixMs:     3000,
		CooldownUntilUnixMs: 4000,
	}); err != nil {
		t.Fatalf("UpsertQuotaCache(claude_code) failed: %v", err)
	}

	// 覆写更新 claude-code。
	claudeSnap2, err := proto.Marshal(&corev1.ProviderQuotaSnapshot{
		ProviderId:    "claude-code",
		DisplayName:   "Claude Code",
		PlanLabel:     "Max 20x",
		MaskedAccount: "x***@verdor.dev",
		FetchStatus:   corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_RATE_LIMITED,
	})
	if err != nil {
		t.Fatalf("marshal claudeSnap2: %v", err)
	}
	if err := store.UpsertQuotaCache(ctx, contracts.UsageQuotaCacheEntry{
		ProviderID:          "claude-code",
		SnapshotProto:       claudeSnap2,
		FetchedAtUnixMs:     5000,
		CooldownUntilUnixMs: 9000,
		UpdatedUnixMs:       5500,
	}); err != nil {
		t.Fatalf("UpsertQuotaCache(claude-code overwrite) failed: %v", err)
	}

	entries, err := store.ListQuotaCache(ctx)
	if err != nil {
		t.Fatalf("ListQuotaCache failed: %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("expected 2 quota cache entries, got %d", len(entries))
	}
	// 按 provider_id 升序返回："claude-code" 在 "codex" 前。
	if entries[0].ProviderID != "claude-code" || entries[1].ProviderID != "codex" {
		t.Fatalf("unexpected quota cache order: %s, %s", entries[0].ProviderID, entries[1].ProviderID)
	}
	if entries[0].FetchedAtUnixMs != 5000 || entries[0].CooldownUntilUnixMs != 9000 || entries[0].UpdatedUnixMs != 5500 {
		t.Fatalf("unexpected claude-code cache metadata: %+v", entries[0])
	}
	var decoded corev1.ProviderQuotaSnapshot
	if err := proto.Unmarshal(entries[0].SnapshotProto, &decoded); err != nil {
		t.Fatalf("unmarshal claude-code snapshot: %v", err)
	}
	if decoded.PlanLabel != "Max 20x" || decoded.FetchStatus != corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_RATE_LIMITED {
		t.Fatalf("unexpected decoded claude-code snapshot: %+v", &decoded)
	}
}

func TestUsageWindowBounds_YesterdayAndHourlyBuckets(t *testing.T) {
	ctx := context.Background()
	store, _ := openTestStore(t)

	cst := time.FixedZone("CST", 8*3600)
	yest10 := time.Date(2026, 12, 24, 10, 15, 0, 0, cst).UnixMilli()
	yest18 := time.Date(2026, 12, 24, 18, 45, 0, 0, cst).UnixMilli()
	today09 := time.Date(2026, 12, 25, 9, 20, 0, 0, cst).UnixMilli()

	seed := []struct {
		turnID string
		ts     int64
		tokens int
	}{
		{"t_y1", yest10, 1000},
		{"t_y2", yest18, 2500},
		{"t_td", today09, 9000},
	}
	for _, r := range seed {
		if _, err := store.sqlDB.ExecContext(ctx, `
INSERT INTO usage_turn_ledger (
	session_id, turn_id, provider_id, harness_kind, model_provider, model_id,
	project_id, input_tokens, output_tokens, cache_read_tokens, cache_write_tokens, thought_tokens,
	cost_usd, cost_source, recorded_unix_ms
) VALUES ('sess_win', ?, 'claude-code', 4, 'anthropic', 'claude-sonnet-4-5', '', ?, 0, 0, 0, 0, 1.0, 'estimated', ?)`,
			r.turnID, r.tokens, r.ts,
		); err != nil {
			t.Fatalf("insert seed %s failed: %v", r.turnID, err)
		}
	}

	yestStart := time.Date(2026, 12, 24, 0, 0, 0, 0, cst).UnixMilli()
	todayStart := time.Date(2026, 12, 25, 0, 0, 0, 0, cst).UnixMilli()

	// 1. 昨天左闭右开窗口严格排除今日 09:20 的 9000 Token，并产出 2 个小时分桶
	yestOv, err := store.QueryUsageOverviewWindow(ctx, contracts.UsageWindowBounds{
		SinceUnixMs:   yestStart,
		UntilUnixMs:   todayStart,
		HourlyBuckets: true,
	}, 480)
	if err != nil {
		t.Fatalf("QueryUsageOverviewWindow(yesterday) failed: %v", err)
	}
	if yestOv.Summary.Total.InputTokens != 3500 || yestOv.Summary.TotalTurns != 2 {
		t.Fatalf("expected yesterday input=3500 turns=2, got %+v", yestOv.Summary)
	}
	if len(yestOv.DailyBuckets) != 2 ||
		yestOv.DailyBuckets[0].DayKey != "2026-12-24T10:00" ||
		yestOv.DailyBuckets[1].DayKey != "2026-12-24T18:00" {
		t.Fatalf("unexpected yesterday hourly buckets: %+v", yestOv.DailyBuckets)
	}

	// 2. 单助手明细同样遵循左闭右开窗口与小时分桶
	yestDetail, err := store.QueryProviderAccountUsageDetailWindow(ctx, "claude-code", "", contracts.UsageWindowBounds{
		SinceUnixMs:   yestStart,
		UntilUnixMs:   todayStart,
		HourlyBuckets: true,
	}, 480)
	if err != nil {
		t.Fatalf("QueryProviderAccountUsageDetailWindow(yesterday) failed: %v", err)
	}
	if yestDetail.RangeTotals.Usage.InputTokens != 3500 || len(yestDetail.DailyBuckets) != 2 {
		t.Fatalf("unexpected yesterday provider detail: %+v", yestDetail)
	}
}
