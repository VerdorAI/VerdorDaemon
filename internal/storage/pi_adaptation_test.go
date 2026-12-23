package storage

import (
	"context"
	"database/sql"
	"path/filepath"
	"slices"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	_ "modernc.org/sqlite"
)

func TestSQLiteMigrateV6ToV7AndPiFieldRoundtrip(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "v6_migrate.sqlite3")
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	ctx := context.Background()
	if _, err := rawDB.ExecContext(ctx, `
CREATE TABLE IF NOT EXISTS schema_migrations (
	version         INTEGER PRIMARY KEY,
	name            TEXT NOT NULL,
	applied_unix_ms INTEGER NOT NULL
);`); err != nil {
		t.Fatalf("create schema_migrations: %v", err)
	}

	// 仅执行至 v6 的迁移以构造真实的旧库快照。
	for _, m := range schemaMigrations {
		if m.version > 6 {
			continue
		}
		tx, err := rawDB.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("begin tx v%d: %v", m.version, err)
		}
		if m.sql != "" {
			if _, err := tx.ExecContext(ctx, m.sql); err != nil {
				_ = tx.Rollback()
				t.Fatalf("exec sql v%d: %v", m.version, err)
			}
		}
		if m.apply != nil {
			if err := m.apply(ctx, tx); err != nil {
				_ = tx.Rollback()
				t.Fatalf("apply v%d: %v", m.version, err)
			}
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO schema_migrations(version, name, applied_unix_ms) VALUES (?, ?, ?)`, m.version, m.name, time.Now().UnixMilli()); err != nil {
			_ = tx.Rollback()
			t.Fatalf("record v%d: %v", m.version, err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("commit v%d: %v", m.version, err)
		}
	}

	var countV6 int
	if err := rawDB.QueryRowContext(ctx, `SELECT COUNT(1) FROM pragma_table_info('sessions') WHERE name = 'forked_from_session_id'`).Scan(&countV6); err != nil {
		t.Fatalf("check v6 sessions columns: %v", err)
	}
	if countV6 != 0 {
		t.Fatalf("expected v6 sessions table NOT to contain forked_from_session_id yet")
	}
	_ = rawDB.Close()

	// 调用 storage.Open 自动触发 v6 -> v7 迁移。
	store, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open (v6->v7 migrate): %v", err)
	}
	defer func() { _ = store.Close() }()

	var ver int
	if err := store.sqlDB.QueryRowContext(ctx, `SELECT COALESCE(MAX(version), 0) FROM schema_migrations`).Scan(&ver); err != nil {
		t.Fatalf("query max schema version: %v", err)
	}
	if ver < 7 {
		t.Fatalf("expected schema version >= 7, got %d", ver)
	}

	now := time.Now().UnixMilli()
	rec := &contracts.SessionRecord{
		SessionID:           "sess-fork-child",
		ForkedFromSessionID: "sess-fork-origin",
		Title:               "Forked Session",
		WorkspaceRoot:       "/tmp/ws",
		EffectiveCWD:        "/tmp/ws",
		HarnessKind:         corev1.HarnessKind_HARNESS_KIND_PI,
		HarnessCapabilities: &corev1.HarnessCapabilities{
			SupportsSteer:              true,
			SupportsFollowUp:           true,
			SupportsApprovalRewrite:    true,
			SupportsSessionResume:      true,
			SupportsStreaming:          true,
			SupportsToolApproval:       true,
			SupportsSkillIsolation:     true,
			SupportsMcpOverride:        true,
			SupportsSessionFork:        true,
			SupportsQueueControl:       true,
			SupportsStructuredUiPrompt: true,
		},
		CreatedUnixMs: now,
		UpdatedUnixMs: now,
	}
	if err := store.CreateSession(ctx, rec); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	gotSess, err := store.GetSession(ctx, rec.SessionID)
	if err != nil {
		t.Fatalf("GetSession: %v", err)
	}
	if gotSess.ForkedFromSessionID != "sess-fork-origin" {
		t.Fatalf("ForkedFromSessionID = %q, want sess-fork-origin", gotSess.ForkedFromSessionID)
	}
	caps := gotSess.HarnessCapabilities
	if !caps.GetSupportsSessionFork() || !caps.GetSupportsQueueControl() || !caps.GetSupportsStructuredUiPrompt() {
		t.Fatalf("expected capabilities fields 11-13 roundtripped, got %+v", caps)
	}

	// 验证审批记录新增的结构化 UI 交互字段（interaction_kind / options / placeholder / prefill）双向落盘。
	app := &contracts.ApprovalRecord{
		ApprovalID:             "app-ui-select-1",
		SessionID:              rec.SessionID,
		TurnID:                 "turn-1",
		ToolCallID:             "tc-1",
		ToolName:               "pi_extension_ui:select",
		InputJSON:              `{"method":"select"}`,
		Reason:                 "Choose option",
		InteractionKind:        "select",
		InteractionOptions:     []string{"staging", "prod"},
		InteractionPlaceholder: "pick environment",
		InteractionPrefill:     "staging",
		Status:                 "pending",
		CreatedUnixMs:          now,
	}
	if err := store.RecordApproval(ctx, app); err != nil {
		t.Fatalf("RecordApproval: %v", err)
	}
	pending, err := store.ListPendingApprovals(ctx, rec.SessionID)
	if err != nil || len(pending) != 1 {
		t.Fatalf("ListPendingApprovals failed: len=%d err=%v", len(pending), err)
	}
	gotApp := pending[0]
	if gotApp.InteractionKind != "select" ||
		!slices.Equal(gotApp.InteractionOptions, []string{"staging", "prod"}) ||
		gotApp.InteractionPlaceholder != "pick environment" ||
		gotApp.InteractionPrefill != "staging" {
		t.Fatalf("approval structured UI fields mismatch after roundtrip: %+v", gotApp)
	}
}

func TestSessionConfigOptionsPerModelEffortRoundTrip(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "effort_roundtrip.sqlite3")
	store, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	ctx := context.Background()
	now := time.Now().UnixMilli()
	rec := &contracts.SessionRecord{
		SessionID:     "sess-effort-rt",
		Title:         "Effort Roundtrip",
		WorkspaceRoot: "/tmp/ws",
		EffectiveCWD:  "/tmp/ws",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		ConfigOptions: []*corev1.SessionConfigOption{
			{
				Id:           "model",
				Name:         "模型",
				Category:     "model",
				Kind:         "select",
				CurrentValue: "gemini-4-neon",
				Choices: []*corev1.SessionConfigChoice{
					{
						Value:         "gemini-4-neon",
						Label:         "Gemini Neon",
						DefaultEffort: "high",
						EffortProbed:  true,
						EffortChoices: []*corev1.SessionConfigChoice{
							{Value: "low", Label: "Low"},
							{Value: "medium", Label: "Medium"},
							{Value: "high", Label: "High"},
							{Value: "xhigh", Label: "Extra"},
						},
					},
					{
						Value:        "gemini-pro-orchestrator-neon",
						Label:        "Orchestrator (Neon)",
						EffortProbed: true,
					},
				},
			},
		},
		CreatedUnixMs: now,
		UpdatedUnixMs: now,
	}
	if err := store.CreateSession(ctx, rec); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	got, err := store.GetSession(ctx, rec.SessionID)
	if err != nil {
		t.Fatalf("GetSession: %v", err)
	}
	if len(got.ConfigOptions) != 1 || len(got.ConfigOptions[0].GetChoices()) != 2 {
		t.Fatalf("unexpected roundtripped config options: %+v", got.ConfigOptions)
	}
	neon := got.ConfigOptions[0].GetChoices()[0]
	if !neon.GetEffortProbed() || neon.GetDefaultEffort() != "high" || len(neon.GetEffortChoices()) != 4 || neon.GetEffortChoices()[3].GetLabel() != "Extra" {
		t.Fatalf("unexpected neon choice after roundtrip: %+v", neon)
	}
	orch := got.ConfigOptions[0].GetChoices()[1]
	if !orch.GetEffortProbed() || len(orch.GetEffortChoices()) != 0 {
		t.Fatalf("unexpected orchestrator choice after roundtrip: %+v", orch)
	}
}
