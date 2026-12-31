package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/google/uuid"
)

// ==============================
// 内部迁移定义与版本表
// ==============================

// migration 描述一条按递增版本号顺序执行的不可变 SQLite Schema 迁移脚本。
type migration struct {
	version int                                         // 严格单调递增的 Schema 版本号
	name    string                                      // 迁移步骤的可读标识名称，记录于 schema_migrations 表
	sql     string                                      // 在单个事务内执行的 DDL 语句集
	apply   func(ctx context.Context, tx *sql.Tx) error // 可选的程序化幂等迁移钩子（如按 PRAGMA table_info 补列）
}

const workspacePresetsSQL = `
CREATE TABLE IF NOT EXISTS workspace_presets (
	workspace_id TEXT PRIMARY KEY,
	name TEXT NOT NULL,
	name_key TEXT NOT NULL UNIQUE,
	description TEXT NOT NULL DEFAULT '',
	pinned INTEGER NOT NULL DEFAULT 0,
	revision INTEGER NOT NULL,
	created_unix_ms INTEGER NOT NULL,
	updated_unix_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS workspace_preset_members (
	workspace_id TEXT NOT NULL REFERENCES workspace_presets(workspace_id) ON DELETE CASCADE,
	repo_id TEXT NOT NULL,
	sort_order INTEGER NOT NULL,
	PRIMARY KEY (workspace_id, repo_id),
	UNIQUE (workspace_id, sort_order)
);
CREATE INDEX IF NOT EXISTS idx_workspace_preset_members_repo_id ON workspace_preset_members(repo_id);
`

// schemaMigrations 保存全部按版本号顺序注册的持久化表结构迁移脚本。
var schemaMigrations = []migration{
	{
		version: 1,
		name:    "initial_core_tables",
		sql: `
CREATE TABLE IF NOT EXISTS sessions (
	session_id               TEXT PRIMARY KEY,
	title                    TEXT NOT NULL DEFAULT '',
	workspace_root           TEXT NOT NULL,
	effective_cwd            TEXT NOT NULL,
	worktree_path            TEXT NOT NULL DEFAULT '',
	worktree_branch          TEXT NOT NULL DEFAULT '',
	harness_kind             INTEGER NOT NULL DEFAULT 0,
	harness_capabilities_json TEXT NOT NULL DEFAULT '{}',
	external_session_id      TEXT NOT NULL DEFAULT '',
	instruction_source       INTEGER NOT NULL DEFAULT 4,
	instruction_path         TEXT NOT NULL DEFAULT '',
	instruction_content      TEXT NOT NULL DEFAULT '',
	instruction_sha256       TEXT NOT NULL DEFAULT '',
	instruction_byte_size    INTEGER NOT NULL DEFAULT 0,
	model_provider           TEXT NOT NULL DEFAULT '',
	model_id                 TEXT NOT NULL DEFAULT '',
	latest_seq               INTEGER NOT NULL DEFAULT 0,
	active_turn_id           TEXT NOT NULL DEFAULT '',
	turn_status              INTEGER NOT NULL DEFAULT 0,
	undo_count               INTEGER NOT NULL DEFAULT 0,
	usage_input_tokens       INTEGER NOT NULL DEFAULT 0,
	usage_output_tokens      INTEGER NOT NULL DEFAULT 0,
	usage_cache_read_tokens  INTEGER NOT NULL DEFAULT 0,
	usage_cache_write_tokens INTEGER NOT NULL DEFAULT 0,
	usage_cost_usd           REAL NOT NULL DEFAULT 0,
	created_unix_ms          INTEGER NOT NULL,
	updated_unix_ms          INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_sessions_workspace_updated
	ON sessions(workspace_root, updated_unix_ms DESC);

CREATE TABLE IF NOT EXISTS messages (
	message_id      TEXT PRIMARY KEY,
	session_id      TEXT NOT NULL REFERENCES sessions(session_id) ON DELETE CASCADE,
	turn_id         TEXT NOT NULL DEFAULT '',
	role            INTEGER NOT NULL,
	blocks_proto    BLOB NOT NULL,
	seq             INTEGER NOT NULL,
	created_unix_ms INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_messages_session_seq
	ON messages(session_id, seq ASC, created_unix_ms ASC);

CREATE TABLE IF NOT EXISTS events (
	session_id        TEXT NOT NULL REFERENCES sessions(session_id) ON DELETE CASCADE,
	seq               INTEGER NOT NULL,
	turn_id           TEXT NOT NULL DEFAULT '',
	event_type        TEXT NOT NULL DEFAULT '',
	timestamp_unix_ms INTEGER NOT NULL,
	frame_proto       BLOB NOT NULL,
	PRIMARY KEY (session_id, seq)
);

CREATE TABLE IF NOT EXISTS approvals (
	approval_id           TEXT PRIMARY KEY,
	session_id            TEXT NOT NULL REFERENCES sessions(session_id) ON DELETE CASCADE,
	turn_id               TEXT NOT NULL DEFAULT '',
	tool_call_id          TEXT NOT NULL DEFAULT '',
	tool_name             TEXT NOT NULL DEFAULT '',
	input_json            TEXT NOT NULL DEFAULT '',
	reason                TEXT NOT NULL DEFAULT '',
	supports_rewrite      INTEGER NOT NULL DEFAULT 0,
	status                TEXT NOT NULL DEFAULT 'pending',
	decision              INTEGER NOT NULL DEFAULT 0,
	updated_input_json    TEXT NOT NULL DEFAULT '',
	decision_reason       TEXT NOT NULL DEFAULT '',
	resolved_by_client_id TEXT NOT NULL DEFAULT '',
	created_unix_ms       INTEGER NOT NULL,
	resolved_unix_ms      INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_approvals_session_status
	ON approvals(session_id, status, created_unix_ms ASC);
`,
	},
	{
		version: 2,
		name:    "plugin_grants_table",
		sql: `
CREATE TABLE IF NOT EXISTS plugin_grants (
	workspace_root           TEXT NOT NULL DEFAULT '',
	plugin_id                TEXT NOT NULL,
	manifest_hash            TEXT NOT NULL DEFAULT '',
	granted_permissions_json TEXT NOT NULL DEFAULT '[]',
	trusted                  INTEGER NOT NULL DEFAULT 0,
	enabled                  INTEGER NOT NULL DEFAULT 1,
	trusted_unix_ms          INTEGER NOT NULL DEFAULT 0,
	updated_unix_ms          INTEGER NOT NULL,
	PRIMARY KEY (workspace_root, plugin_id)
);

CREATE INDEX IF NOT EXISTS idx_plugin_grants_plugin
	ON plugin_grants(plugin_id, updated_unix_ms DESC);
`,
	},
	{
		version: 3,
		name:    "virtual_project_workspaces",
		sql: `
CREATE TABLE IF NOT EXISTS registered_repos (
	repo_id             TEXT PRIMARY KEY,
	display_name        TEXT NOT NULL,
	origin_root_path    TEXT NOT NULL,
	normalized_path_key TEXT NOT NULL UNIQUE,
	description         TEXT NOT NULL DEFAULT '',
	tags_json           TEXT NOT NULL DEFAULT '[]',
	created_unix_ms     INTEGER NOT NULL,
	updated_unix_ms     INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS projects (
	project_id       TEXT PRIMARY KEY,
	project_hash     TEXT NOT NULL UNIQUE,
	display_name     TEXT NOT NULL DEFAULT '',
	layout_mode      TEXT NOT NULL DEFAULT 'empty',
	projection_dir   TEXT NOT NULL,
	created_unix_ms  INTEGER NOT NULL,
	updated_unix_ms  INTEGER NOT NULL,
	archived_unix_ms INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS project_mounts (
	mount_id               TEXT PRIMARY KEY,
	project_id             TEXT NOT NULL REFERENCES projects(project_id) ON DELETE CASCADE,
	repo_id                TEXT NOT NULL DEFAULT '',
	mount_alias            TEXT NOT NULL,
	origin_root_path       TEXT NOT NULL,
	active_target_path     TEXT NOT NULL,
	active_worktree_branch TEXT NOT NULL DEFAULT '',
	git_common_dir         TEXT NOT NULL DEFAULT '',
	is_worktree            INTEGER NOT NULL DEFAULT 0,
	sort_order             INTEGER NOT NULL DEFAULT 0,
	status                 TEXT NOT NULL DEFAULT 'active',
	attached_unix_ms       INTEGER NOT NULL,
	detached_unix_ms       INTEGER NOT NULL DEFAULT 0
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_project_mounts_active_alias
	ON project_mounts(project_id, mount_alias) WHERE status != 'detached';

CREATE INDEX IF NOT EXISTS idx_project_mounts_repo
	ON project_mounts(repo_id) WHERE repo_id != '';

CREATE TABLE IF NOT EXISTS project_mount_revisions (
	revision_id            TEXT PRIMARY KEY,
	project_id             TEXT NOT NULL REFERENCES projects(project_id) ON DELETE CASCADE,
	mount_id               TEXT NOT NULL REFERENCES project_mounts(mount_id) ON DELETE CASCADE,
	mount_alias            TEXT NOT NULL,
	target_path            TEXT NOT NULL,
	worktree_branch        TEXT NOT NULL DEFAULT '',
	action                 TEXT NOT NULL,
	effective_from_unix_ms INTEGER NOT NULL,
	effective_to_unix_ms   INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_mount_revisions_lookup
	ON project_mount_revisions(project_id, mount_alias, effective_from_unix_ms DESC);

ALTER TABLE sessions ADD COLUMN project_id TEXT NOT NULL DEFAULT '';
CREATE INDEX IF NOT EXISTS idx_sessions_project_updated
	ON sessions(project_id, updated_unix_ms DESC);
`,
	},
	{
		version: 4,
		name:    "subsession_lineage",
		sql: `
ALTER TABLE sessions ADD COLUMN parent_session_id TEXT NOT NULL DEFAULT '';
ALTER TABLE sessions ADD COLUMN subsession_depth  INTEGER NOT NULL DEFAULT 0;
ALTER TABLE sessions ADD COLUMN subsession_state  TEXT NOT NULL DEFAULT '';
ALTER TABLE sessions ADD COLUMN spawn_purpose     TEXT NOT NULL DEFAULT '';

CREATE INDEX IF NOT EXISTS idx_sessions_parent_created
	ON sessions(parent_session_id, created_unix_ms DESC)
	WHERE parent_session_id != '';

ALTER TABLE approvals ADD COLUMN origin_session_id       TEXT NOT NULL DEFAULT '';
ALTER TABLE approvals ADD COLUMN scope_sync_targets_json TEXT NOT NULL DEFAULT '[]';
ALTER TABLE approvals ADD COLUMN expands_parent_scope    INTEGER NOT NULL DEFAULT 0;
`,
	},
	{
		version: 5,
		name:    "config_options_and_thought_tokens",
		sql: `
ALTER TABLE sessions ADD COLUMN usage_thought_tokens INTEGER NOT NULL DEFAULT 0;
ALTER TABLE sessions ADD COLUMN config_options_json  TEXT NOT NULL DEFAULT '[]';
`,
	},
	{
		version: 6,
		name:    "session_tags_and_context_deltas",
		sql: `
CREATE TABLE IF NOT EXISTS session_tag_definitions (
	tag_id          TEXT PRIMARY KEY,
	name            TEXT NOT NULL,
	name_norm       TEXT NOT NULL UNIQUE,
	icon            TEXT NOT NULL DEFAULT 'tag',
	color_token     TEXT NOT NULL DEFAULT 'neutral',
	created_unix_ms INTEGER NOT NULL,
	updated_unix_ms INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS session_tag_bindings (
	session_id      TEXT NOT NULL REFERENCES sessions(session_id) ON DELETE CASCADE,
	tag_id          TEXT NOT NULL REFERENCES session_tag_definitions(tag_id) ON DELETE CASCADE,
	origin          TEXT NOT NULL CHECK (origin IN ('user', 'ai')),
	tagged_by_model TEXT NOT NULL DEFAULT '',
	reason          TEXT NOT NULL DEFAULT '',
	created_unix_ms INTEGER NOT NULL,
	PRIMARY KEY (session_id, tag_id)
);

CREATE INDEX IF NOT EXISTS idx_session_tag_bindings_session
	ON session_tag_bindings(session_id, created_unix_ms);

CREATE TABLE IF NOT EXISTS session_context_deltas (
	delta_id         TEXT PRIMARY KEY,
	session_id       TEXT NOT NULL REFERENCES sessions(session_id) ON DELETE CASCADE,
	category         TEXT NOT NULL CHECK (category IN ('tag', 'project', 'file', 'skill')),
	op               TEXT NOT NULL CHECK (op IN ('add', 'remove')),
	target_key       TEXT NOT NULL,
	display_label    TEXT NOT NULL,
	created_unix_ms  INTEGER NOT NULL,
	consumed_turn_id TEXT
);

CREATE INDEX IF NOT EXISTS idx_session_context_deltas_pending
	ON session_context_deltas(session_id, created_unix_ms)
	WHERE consumed_turn_id IS NULL;
`,
		apply: func(ctx context.Context, tx *sql.Tx) error {
			if err := ensureTableColumn(ctx, tx, "sessions", "last_read_seq", `ALTER TABLE sessions ADD COLUMN last_read_seq INTEGER NOT NULL DEFAULT 0`); err != nil {
				return err
			}
			if err := ensureTableColumn(ctx, tx, "sessions", "pinned", `ALTER TABLE sessions ADD COLUMN pinned INTEGER NOT NULL DEFAULT 0`); err != nil {
				return err
			}
			return nil
		},
	},
	{
		version: 7,
		name:    "pi_fork_and_structured_approvals",
		apply: func(ctx context.Context, tx *sql.Tx) error {
			if err := ensureTableColumn(ctx, tx, "sessions", "forked_from_session_id", `ALTER TABLE sessions ADD COLUMN forked_from_session_id TEXT NOT NULL DEFAULT ''`); err != nil {
				return err
			}
			if err := ensureTableColumn(ctx, tx, "approvals", "interaction_kind", `ALTER TABLE approvals ADD COLUMN interaction_kind TEXT NOT NULL DEFAULT ''`); err != nil {
				return err
			}
			if err := ensureTableColumn(ctx, tx, "approvals", "interaction_options_json", `ALTER TABLE approvals ADD COLUMN interaction_options_json TEXT NOT NULL DEFAULT '[]'`); err != nil {
				return err
			}
			if err := ensureTableColumn(ctx, tx, "approvals", "interaction_placeholder", `ALTER TABLE approvals ADD COLUMN interaction_placeholder TEXT NOT NULL DEFAULT ''`); err != nil {
				return err
			}
			if err := ensureTableColumn(ctx, tx, "approvals", "interaction_prefill", `ALTER TABLE approvals ADD COLUMN interaction_prefill TEXT NOT NULL DEFAULT ''`); err != nil {
				return err
			}
			return nil
		},
	},
	{
		version: 8,
		name:    "acp_subagents_and_user_renamed",
		sql: `
CREATE INDEX IF NOT EXISTS idx_events_session_type_seq
	ON events(session_id, event_type, seq);
`,
		apply: func(ctx context.Context, tx *sql.Tx) error {
			if err := ensureTableColumn(ctx, tx, "approvals", "subagent_id", `ALTER TABLE approvals ADD COLUMN subagent_id TEXT NOT NULL DEFAULT ''`); err != nil {
				return err
			}
			if err := ensureTableColumn(ctx, tx, "approvals", "subagent_title", `ALTER TABLE approvals ADD COLUMN subagent_title TEXT NOT NULL DEFAULT ''`); err != nil {
				return err
			}
			if err := ensureTableColumn(ctx, tx, "approvals", "elicitation_id", `ALTER TABLE approvals ADD COLUMN elicitation_id TEXT NOT NULL DEFAULT ''`); err != nil {
				return err
			}
			if err := ensureTableColumn(ctx, tx, "approvals", "elicitation_url", `ALTER TABLE approvals ADD COLUMN elicitation_url TEXT NOT NULL DEFAULT ''`); err != nil {
				return err
			}
			if err := ensureTableColumn(ctx, tx, "sessions", "user_renamed", `ALTER TABLE sessions ADD COLUMN user_renamed INTEGER NOT NULL DEFAULT 0`); err != nil {
				return err
			}
			return nil
		},
	},
	{
		version: 9,
		name:    "conversation_rollback_and_external_purges",
		sql: `
CREATE TABLE IF NOT EXISTS session_turn_checkpoints (
	session_id              TEXT NOT NULL REFERENCES sessions(session_id) ON DELETE CASCADE,
	turn_id                 TEXT NOT NULL,
	turn_seq                INTEGER NOT NULL,
	external_entry_id       TEXT NOT NULL DEFAULT '',
	pre_turn_external_id    TEXT NOT NULL DEFAULT '',
	pre_turn_external_path  TEXT NOT NULL DEFAULT '',
	workspace_snapshot_json TEXT NOT NULL DEFAULT '{}',
	status                  TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'superseded', 'purged')),
	created_unix_ms         INTEGER NOT NULL,
	PRIMARY KEY (session_id, turn_id)
);

CREATE INDEX IF NOT EXISTS idx_turn_checkpoints_session_seq
	ON session_turn_checkpoints(session_id, status, turn_seq ASC);

CREATE TABLE IF NOT EXISTS pending_external_purges (
	purge_id              TEXT PRIMARY KEY,
	origin_session_id     TEXT NOT NULL,
	harness_kind          INTEGER NOT NULL,
	external_session_id   TEXT NOT NULL DEFAULT '',
	external_session_path TEXT NOT NULL DEFAULT '',
	launch_profile_json   TEXT NOT NULL DEFAULT '{}',
	attempt_count         INTEGER NOT NULL DEFAULT 0,
	next_retry_unix_ms    INTEGER NOT NULL DEFAULT 0,
	last_error            TEXT NOT NULL DEFAULT '',
	created_unix_ms       INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_pending_external_purges_retry
	ON pending_external_purges(next_retry_unix_ms ASC);
`,
		apply: func(ctx context.Context, tx *sql.Tx) error {
			if err := ensureTableColumn(ctx, tx, "sessions", "redo_count", `ALTER TABLE sessions ADD COLUMN redo_count INTEGER NOT NULL DEFAULT 0`); err != nil {
				return err
			}
			if err := ensureTableColumn(ctx, tx, "sessions", "redo_stack_json", `ALTER TABLE sessions ADD COLUMN redo_stack_json TEXT NOT NULL DEFAULT '[]'`); err != nil {
				return err
			}
			if err := ensureTableColumn(ctx, tx, "messages", "superseded_by_seq", `ALTER TABLE messages ADD COLUMN superseded_by_seq INTEGER NOT NULL DEFAULT 0`); err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, `
CREATE INDEX IF NOT EXISTS idx_messages_session_active_seq
	ON messages(session_id, superseded_by_seq, seq ASC);`); err != nil {
				return fmt.Errorf("create idx_messages_session_active_seq: %w", err)
			}
			return nil
		},
	},
	{
		version: 10,
		name:    "workspace_checkpoint_context_delta_category",
		sql: `
CREATE TABLE IF NOT EXISTS session_context_deltas_v10 (
	delta_id         TEXT PRIMARY KEY,
	session_id       TEXT NOT NULL REFERENCES sessions(session_id) ON DELETE CASCADE,
	category         TEXT NOT NULL CHECK (category IN ('tag', 'project', 'file', 'skill', 'workspace')),
	op               TEXT NOT NULL CHECK (op IN ('add', 'remove')),
	target_key       TEXT NOT NULL,
	display_label    TEXT NOT NULL,
	created_unix_ms  INTEGER NOT NULL,
	consumed_turn_id TEXT
);

INSERT INTO session_context_deltas_v10 (
	delta_id, session_id, category, op, target_key, display_label, created_unix_ms, consumed_turn_id
)
SELECT
	delta_id, session_id, category, op, target_key, display_label, created_unix_ms, consumed_turn_id
FROM session_context_deltas;

DROP TABLE session_context_deltas;
ALTER TABLE session_context_deltas_v10 RENAME TO session_context_deltas;

CREATE INDEX IF NOT EXISTS idx_session_context_deltas_pending
	ON session_context_deltas(session_id, created_unix_ms)
	WHERE consumed_turn_id IS NULL;
`,
	},
	{
		version: 12,
		name:    "provider_id_routing_and_purge_lineage",
		apply: func(ctx context.Context, tx *sql.Tx) error {
			if err := ensureTableColumn(ctx, tx, "sessions", "provider_id",
				`ALTER TABLE sessions ADD COLUMN provider_id TEXT NOT NULL DEFAULT '';`); err != nil {
				return err
			}
			if err := ensureTableColumn(ctx, tx, "pending_external_purges", "provider_id",
				`ALTER TABLE pending_external_purges ADD COLUMN provider_id TEXT NOT NULL DEFAULT '';`); err != nil {
				return err
			}
			backfillCase := `CASE harness_kind
				WHEN 1 THEN 'bamboo'
				WHEN 2 THEN 'custom:legacy-acp'
				WHEN 3 THEN 'antigravity'
				WHEN 4 THEN 'pi'
				WHEN 5 THEN 'claude-code'
				WHEN 6 THEN 'codex'
				ELSE ''
			END`
			if _, err := tx.ExecContext(ctx, `UPDATE sessions SET provider_id = `+backfillCase+` WHERE provider_id = '';`); err != nil {
				return fmt.Errorf("backfill sessions.provider_id: %w", err)
			}
			if _, err := tx.ExecContext(ctx, `UPDATE pending_external_purges SET provider_id = `+backfillCase+` WHERE provider_id = '';`); err != nil {
				return fmt.Errorf("backfill pending_external_purges.provider_id: %w", err)
			}
			if _, err := tx.ExecContext(ctx, `CREATE INDEX IF NOT EXISTS idx_sessions_provider_id ON sessions(provider_id);`); err != nil {
				return fmt.Errorf("create idx_sessions_provider_id: %w", err)
			}
			return nil
		},
	},
	{
		version: 13,
		name:    "workspace_presets",
		sql:     workspacePresetsSQL,
	},
	{
		// 14 避免与 0053 测试库的旧编号冲突。
		version: 15,
		name:    "registered_repo_revision",
		apply: func(ctx context.Context, tx *sql.Tx) error {
			return ensureTableColumn(ctx, tx, "registered_repos", "revision",
				`ALTER TABLE registered_repos ADD COLUMN revision INTEGER NOT NULL DEFAULT 1;`)
		},
	},
	{
		version: 16,
		name:    "bamboo_session_recaps",
		sql:     sessionRecapSchemaSQL,
	},
	{
		version: 17,
		name:    "session_archives",
		sql: `
ALTER TABLE sessions ADD COLUMN archived_unix_ms INTEGER NOT NULL DEFAULT 0;
ALTER TABLE sessions ADD COLUMN events_compacted_unix_ms INTEGER NOT NULL DEFAULT 0;
CREATE INDEX idx_sessions_archived_updated ON sessions(archived_unix_ms, updated_unix_ms DESC, created_unix_ms DESC, session_id);
CREATE INDEX idx_sessions_archive_page ON sessions(archived_unix_ms DESC, session_id) WHERE archived_unix_ms > 0;
CREATE INDEX idx_sessions_archive_pending ON sessions(archived_unix_ms, session_id) WHERE archived_unix_ms > 0 AND events_compacted_unix_ms = 0;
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
`,
	},
	{
		version: 18,
		name:    "session_deliveries",
		apply:   migrateLegacyDeliveryFrames,
		sql: `
CREATE TABLE IF NOT EXISTS session_deliveries (
	session_id     TEXT NOT NULL REFERENCES sessions(session_id) ON DELETE CASCADE,
	client_cmd_id  TEXT NOT NULL,
	client_id      TEXT NOT NULL,
	client_kind    TEXT NOT NULL,
	intent         TEXT NOT NULL,
	target_turn_id TEXT NOT NULL,
	text           TEXT NOT NULL,
	state          TEXT NOT NULL CHECK (state IN ('pending','dispatching','unknown','accepted','rejected','cleared','started')),
	turn_id        TEXT NOT NULL DEFAULT '',
	seq            INTEGER NOT NULL,
	payload_json   TEXT NOT NULL DEFAULT '',
	PRIMARY KEY (session_id, client_cmd_id)
);
CREATE INDEX IF NOT EXISTS idx_session_deliveries_open ON session_deliveries(session_id, seq)
	WHERE state IN ('pending','dispatching','unknown');`,
	},
	{
		version: 19,
		name:    "ai_session_control_and_origin_lineage",
		apply: func(ctx context.Context, tx *sql.Tx) error {
			sessionCols := []struct {
				col string
				ddl string
			}{
				{"control_mode", `ALTER TABLE sessions ADD COLUMN control_mode INTEGER NOT NULL DEFAULT 0;`},
				{"control_updated_unix_ms", `ALTER TABLE sessions ADD COLUMN control_updated_unix_ms INTEGER NOT NULL DEFAULT 0;`},
				{"takeover_start_seq", `ALTER TABLE sessions ADD COLUMN takeover_start_seq INTEGER NOT NULL DEFAULT 0;`},
				{"spawned_by_session_id", `ALTER TABLE sessions ADD COLUMN spawned_by_session_id TEXT NOT NULL DEFAULT '';`},
				{"handover_to_user", `ALTER TABLE sessions ADD COLUMN handover_to_user INTEGER NOT NULL DEFAULT 0;`},
			}
			for _, c := range sessionCols {
				if err := ensureTableColumn(ctx, tx, "sessions", c.col, c.ddl); err != nil {
					return err
				}
			}
			if _, err := tx.ExecContext(ctx, `
UPDATE sessions
   SET control_mode = 1
 WHERE control_mode = 0 AND (subsession_depth >= 1 OR parent_session_id != '');`); err != nil {
				return fmt.Errorf("backfill sessions.control_mode: %w", err)
			}
			if _, err := tx.ExecContext(ctx, `
CREATE INDEX IF NOT EXISTS idx_sessions_spawned_by
	ON sessions(spawned_by_session_id)
	WHERE spawned_by_session_id != '';`); err != nil {
				return fmt.Errorf("create idx_sessions_spawned_by: %w", err)
			}

			approvalCols := []struct {
				col string
				ddl string
			}{
				{"origin_harness_kind", `ALTER TABLE approvals ADD COLUMN origin_harness_kind INTEGER NOT NULL DEFAULT 0;`},
				{"origin_model_id", `ALTER TABLE approvals ADD COLUMN origin_model_id TEXT NOT NULL DEFAULT '';`},
				{"origin_title", `ALTER TABLE approvals ADD COLUMN origin_title TEXT NOT NULL DEFAULT '';`},
				{"decision_context", `ALTER TABLE approvals ADD COLUMN decision_context TEXT NOT NULL DEFAULT '';`},
			}
			for _, c := range approvalCols {
				if err := ensureTableColumn(ctx, tx, "approvals", c.col, c.ddl); err != nil {
					return err
				}
			}

			if _, err := tx.ExecContext(ctx, `
CREATE TABLE IF NOT EXISTS session_context_deltas_v19 (
	delta_id         TEXT PRIMARY KEY,
	session_id       TEXT NOT NULL REFERENCES sessions(session_id) ON DELETE CASCADE,
	category         TEXT NOT NULL CHECK (category IN ('tag', 'project', 'file', 'skill', 'workspace', 'subsession')),
	op               TEXT NOT NULL CHECK (op IN ('add', 'remove')),
	target_key       TEXT NOT NULL,
	display_label    TEXT NOT NULL,
	created_unix_ms  INTEGER NOT NULL,
	consumed_turn_id TEXT
);

INSERT INTO session_context_deltas_v19 (
	delta_id, session_id, category, op, target_key, display_label, created_unix_ms, consumed_turn_id
)
SELECT
	delta_id, session_id, category, op, target_key, display_label, created_unix_ms, consumed_turn_id
FROM session_context_deltas;

DROP TABLE session_context_deltas;
ALTER TABLE session_context_deltas_v19 RENAME TO session_context_deltas;

CREATE INDEX IF NOT EXISTS idx_session_context_deltas_pending
	ON session_context_deltas(session_id, created_unix_ms)
	WHERE consumed_turn_id IS NULL;`); err != nil {
				return fmt.Errorf("rebuild session_context_deltas_v19: %w", err)
			}
			return nil
		},
	},
	{
		// design/0056 规划编号为 v19，因 v19 已被 ai_session_control_and_origin_lineage 占用，顺延注册为 v20。
		version: 20,
		name:    "usage_turn_ledger_and_quota_cache",
		sql: `
CREATE TABLE IF NOT EXISTS usage_turn_ledger (
	session_id          TEXT NOT NULL,
	turn_id             TEXT NOT NULL,
	provider_id         TEXT NOT NULL DEFAULT '',
	harness_kind        INTEGER NOT NULL DEFAULT 0,
	model_provider      TEXT NOT NULL DEFAULT '',
	model_id            TEXT NOT NULL DEFAULT '',
	project_id          TEXT NOT NULL DEFAULT '',
	input_tokens        INTEGER NOT NULL DEFAULT 0,
	output_tokens       INTEGER NOT NULL DEFAULT 0,
	cache_read_tokens   INTEGER NOT NULL DEFAULT 0,
	cache_write_tokens  INTEGER NOT NULL DEFAULT 0,
	thought_tokens      INTEGER NOT NULL DEFAULT 0,
	cost_usd            REAL NOT NULL DEFAULT 0,
	cost_source         TEXT NOT NULL DEFAULT 'unknown'
		CHECK (cost_source IN ('reported', 'estimated', 'unknown')),
	recorded_unix_ms    INTEGER NOT NULL,
	PRIMARY KEY (session_id, turn_id)
);

CREATE INDEX IF NOT EXISTS idx_usage_ledger_recorded
	ON usage_turn_ledger(recorded_unix_ms DESC);

CREATE INDEX IF NOT EXISTS idx_usage_ledger_provider_recorded
	ON usage_turn_ledger(provider_id, recorded_unix_ms DESC);

CREATE INDEX IF NOT EXISTS idx_usage_ledger_project_recorded
	ON usage_turn_ledger(project_id, recorded_unix_ms DESC);

CREATE TABLE IF NOT EXISTS usage_quota_cache (
	provider_id             TEXT PRIMARY KEY,
	snapshot_proto          BLOB NOT NULL,
	fetched_at_unix_ms      INTEGER NOT NULL,
	cooldown_until_unix_ms  INTEGER NOT NULL DEFAULT 0,
	updated_unix_ms         INTEGER NOT NULL
);
`,
		apply: backfillLegacySessionUsage,
	},
	{
		version: 21,
		name:    "cross_provider_conversation_continuation",
		sql: `
CREATE TABLE IF NOT EXISTS session_segments (
	session_id            TEXT    NOT NULL REFERENCES sessions(session_id) ON DELETE CASCADE,
	segment_id            INTEGER NOT NULL CHECK (segment_id > 0),
	prev_segment_id       INTEGER NOT NULL DEFAULT 0 CHECK (prev_segment_id >= 0),
	provider_id           TEXT    NOT NULL DEFAULT '',
	harness_kind          INTEGER NOT NULL DEFAULT 0,
	model_provider        TEXT    NOT NULL DEFAULT '',
	model_id              TEXT    NOT NULL DEFAULT '',
	account_ref           TEXT    NOT NULL DEFAULT '',
	recipient_label       TEXT    NOT NULL DEFAULT '',
	namespace_key         TEXT    NOT NULL CHECK (namespace_key <> ''),
	external_session_id   TEXT    NOT NULL DEFAULT '',
	external_session_path TEXT    NOT NULL DEFAULT '',
	launch_profile_json   TEXT    NOT NULL DEFAULT '{}',
	config_options_json   TEXT    NOT NULL DEFAULT '[]',
	start_seq             INTEGER NOT NULL DEFAULT 0,
	end_seq               INTEGER NOT NULL DEFAULT 0,
	state                 TEXT    NOT NULL CHECK (state IN ('preparing', 'active', 'closed', 'isolated')),
	created_unix_ms       INTEGER NOT NULL,
	activated_unix_ms     INTEGER NOT NULL DEFAULT 0,
	closed_unix_ms        INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (session_id, segment_id)
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_segments_active
	ON session_segments(session_id) WHERE state = 'active';
CREATE UNIQUE INDEX IF NOT EXISTS idx_segments_preparing
	ON session_segments(session_id) WHERE state = 'preparing';

CREATE UNIQUE INDEX IF NOT EXISTS idx_segments_handle_id
	ON session_segments(namespace_key, external_session_id)
	WHERE external_session_id <> '';
CREATE UNIQUE INDEX IF NOT EXISTS idx_segments_handle_path
	ON session_segments(namespace_key, external_session_path)
	WHERE external_session_path <> '';

CREATE TABLE IF NOT EXISTS session_turn_segments (
	session_id      TEXT    NOT NULL,
	turn_id         TEXT    NOT NULL CHECK (turn_id <> ''),
	segment_id      INTEGER NOT NULL,
	provider_id     TEXT    NOT NULL DEFAULT '',
	harness_kind    INTEGER NOT NULL DEFAULT 0,
	model_provider  TEXT    NOT NULL DEFAULT '',
	model_id        TEXT    NOT NULL DEFAULT '',
	created_unix_ms INTEGER NOT NULL,
	PRIMARY KEY (session_id, turn_id),
	FOREIGN KEY (session_id, segment_id)
		REFERENCES session_segments(session_id, segment_id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_turn_segments_owner
	ON session_turn_segments(session_id, segment_id);

CREATE TABLE IF NOT EXISTS session_continuations (
	session_id            TEXT    NOT NULL REFERENCES sessions(session_id) ON DELETE CASCADE,
	operation_id          TEXT    NOT NULL CHECK (operation_id <> ''),
	client_id             TEXT    NOT NULL DEFAULT '',
	source_segment_id     INTEGER NOT NULL CHECK (source_segment_id > 0),
	target_segment_id     INTEGER NOT NULL CHECK (target_segment_id > 0),
	mode                  INTEGER NOT NULL DEFAULT 0,
	history_version       TEXT    NOT NULL DEFAULT '',
	cutoff_turn_id        TEXT    NOT NULL DEFAULT '',
	cutoff_seq            INTEGER NOT NULL DEFAULT 0,
	request_digest_sha256 TEXT    NOT NULL CHECK (request_digest_sha256 <> ''),
	recipient_fingerprint TEXT    NOT NULL DEFAULT '',
	phase                 TEXT    NOT NULL CHECK (phase IN (
		'preparing', 'opening_target', 'dispatching', 'committed', 'failed', 'cancelled', 'reconcile_required'
	)),
	target_turn_id        TEXT    NOT NULL DEFAULT '',
	target_ack_ref        TEXT    NOT NULL DEFAULT '',
	error_code            TEXT    NOT NULL DEFAULT '',
	error_message         TEXT    NOT NULL DEFAULT '',
	created_unix_ms       INTEGER NOT NULL,
	updated_unix_ms       INTEGER NOT NULL,
	completed_unix_ms     INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (session_id, operation_id)
);

CREATE INDEX IF NOT EXISTS idx_continuations_session_phase
	ON session_continuations(session_id, phase, updated_unix_ms DESC);

CREATE TABLE IF NOT EXISTS session_continuation_markers (
	session_id              TEXT    NOT NULL REFERENCES sessions(session_id) ON DELETE CASCADE,
	operation_id            TEXT    NOT NULL CHECK (operation_id <> ''),
	first_turn_id           TEXT    NOT NULL CHECK (first_turn_id <> ''),
	marker_seq              INTEGER NOT NULL,
	source_segment_id       INTEGER NOT NULL,
	target_segment_id       INTEGER NOT NULL,
	reason                  INTEGER NOT NULL DEFAULT 1,
	mode                    INTEGER NOT NULL DEFAULT 1,
	source_provider_id      TEXT    NOT NULL DEFAULT '',
	source_harness_kind     INTEGER NOT NULL DEFAULT 0,
	source_model_provider   TEXT    NOT NULL DEFAULT '',
	source_model_id         TEXT    NOT NULL DEFAULT '',
	target_provider_id      TEXT    NOT NULL DEFAULT '',
	target_harness_kind     INTEGER NOT NULL DEFAULT 0,
	target_model_provider   TEXT    NOT NULL DEFAULT '',
	target_model_id         TEXT    NOT NULL DEFAULT '',
	target_recipient_label  TEXT    NOT NULL DEFAULT '',
	included_turn_count     INTEGER NOT NULL DEFAULT 0,
	through_turn_id         TEXT    NOT NULL DEFAULT '',
	first_source_message_id TEXT    NOT NULL DEFAULT '',
	last_source_message_id  TEXT    NOT NULL DEFAULT '',
	attachments_meta_json   TEXT    NOT NULL DEFAULT '[]',
	confirmed_summary_text  TEXT    NOT NULL DEFAULT '',
	superseded_by_seq       INTEGER NOT NULL DEFAULT 0,
	created_unix_ms         INTEGER NOT NULL,
	PRIMARY KEY (session_id, operation_id),
	UNIQUE (session_id, first_turn_id)
);

CREATE INDEX IF NOT EXISTS idx_continuation_markers_session_active_seq
	ON session_continuation_markers(session_id, superseded_by_seq, marker_seq ASC);
`,
		apply: func(ctx context.Context, tx *sql.Tx) error {
			if err := ensureTableColumn(ctx, tx, "pending_external_purges", "namespace_key",
				`ALTER TABLE pending_external_purges ADD COLUMN namespace_key TEXT NOT NULL DEFAULT '';`); err != nil {
				return err
			}
			if err := ensureTableColumn(ctx, tx, "pending_external_purges", "dedup_key",
				`ALTER TABLE pending_external_purges ADD COLUMN dedup_key TEXT NOT NULL DEFAULT '';`); err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, `
CREATE UNIQUE INDEX IF NOT EXISTS idx_pending_purges_dedup
	ON pending_external_purges(dedup_key) WHERE dedup_key <> '';`); err != nil {
				return fmt.Errorf("create idx_pending_purges_dedup: %w", err)
			}
			return nil
		},
	},
	{
		version: 22,
		name:    "composer_drafts_and_delivery_payload",
		sql: `
CREATE TABLE IF NOT EXISTS session_drafts (
	draft_key       TEXT PRIMARY KEY CHECK (draft_key <> ''),
	session_id      TEXT NOT NULL DEFAULT '',
	markup          TEXT NOT NULL DEFAULT '',
	payload_json    TEXT NOT NULL DEFAULT '',
	updated_unix_ms INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_session_drafts_session
	ON session_drafts(session_id)
	WHERE session_id <> '';

CREATE TRIGGER IF NOT EXISTS trg_sessions_delete_composer_drafts
AFTER DELETE ON sessions
BEGIN
	DELETE FROM session_drafts WHERE session_id = OLD.session_id;
END;
`,
		apply: func(ctx context.Context, tx *sql.Tx) error {
			return ensureTableColumn(ctx, tx, "session_deliveries", "payload_json",
				`ALTER TABLE session_deliveries ADD COLUMN payload_json TEXT NOT NULL DEFAULT '';`)
		},
	},
	{
		version: 23,
		name:    "plugin_grant_revision",
		apply: func(ctx context.Context, tx *sql.Tx) error {
			return ensureTableColumn(ctx, tx, "plugin_grants", "grant_revision",
				`ALTER TABLE plugin_grants ADD COLUMN grant_revision INTEGER NOT NULL DEFAULT 1;`)
		},
	},
	{
		version: 24,
		name:    "session_right_sides",
		sql: `
CREATE TABLE IF NOT EXISTS session_right_sides (
	session_id            TEXT PRIMARY KEY REFERENCES sessions(session_id) ON DELETE CASCADE,
	schema_version        INTEGER NOT NULL DEFAULT 1,
	revision              INTEGER NOT NULL DEFAULT 1,
	state_json            TEXT NOT NULL DEFAULT '{}',
	updated_by_client_id  TEXT NOT NULL DEFAULT '',
	updated_unix_ms       INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_session_right_sides_updated
	ON session_right_sides(updated_unix_ms DESC);
`,
	},
	{
		version: 25,
		name:    "session_title_source",
		apply: func(ctx context.Context, tx *sql.Tx) error {
			return ensureTableColumn(ctx, tx, "sessions", "title_source",
				`ALTER TABLE sessions ADD COLUMN title_source INTEGER NOT NULL DEFAULT 0 CHECK (title_source IN (0, 1, 2, 3))`)
		},
	},
	{
		version: 26,
		name:    "platform_ai_capabilities_unification",
		apply: func(ctx context.Context, tx *sql.Tx) error {
			cols := []struct {
				name string
				ddl  string
			}{
				{"title_is_preview", `ALTER TABLE sessions ADD COLUMN title_is_preview INTEGER NOT NULL DEFAULT 0 CHECK (title_is_preview IN (0, 1))`},
				{"compacted_through_seq", `ALTER TABLE sessions ADD COLUMN compacted_through_seq INTEGER NOT NULL DEFAULT 0`},
				{"compaction_summary", `ALTER TABLE sessions ADD COLUMN compaction_summary TEXT NOT NULL DEFAULT ''`},
				{"auto_tag_state", `ALTER TABLE sessions ADD COLUMN auto_tag_state INTEGER NOT NULL DEFAULT 0 CHECK (auto_tag_state IN (0, 1, 2))`},
			}
			for _, col := range cols {
				if err := ensureTableColumn(ctx, tx, "sessions", col.name, col.ddl); err != nil {
					return err
				}
			}
			_, err := tx.ExecContext(ctx, sessionRecapTriggerAllHarnessesSQL)
			return err
		},
	},
	{
		version: 27,
		name:    "harness_multi_account",
		apply: func(ctx context.Context, tx *sql.Tx) error {
			cols := []struct {
				table string
				col   string
				ddl   string
			}{
				{"sessions", "account_id", `ALTER TABLE sessions ADD COLUMN account_id TEXT NOT NULL DEFAULT 'default';`},
				{"session_turn_segments", "account_id", `ALTER TABLE session_turn_segments ADD COLUMN account_id TEXT NOT NULL DEFAULT 'default';`},
				{"session_continuation_markers", "source_account_id", `ALTER TABLE session_continuation_markers ADD COLUMN source_account_id TEXT NOT NULL DEFAULT '';`},
				{"session_continuation_markers", "source_account_label", `ALTER TABLE session_continuation_markers ADD COLUMN source_account_label TEXT NOT NULL DEFAULT '';`},
				{"session_continuation_markers", "target_account_id", `ALTER TABLE session_continuation_markers ADD COLUMN target_account_id TEXT NOT NULL DEFAULT '';`},
				{"session_continuation_markers", "target_account_label", `ALTER TABLE session_continuation_markers ADD COLUMN target_account_label TEXT NOT NULL DEFAULT '';`},
				{"usage_turn_ledger", "account_id", `ALTER TABLE usage_turn_ledger ADD COLUMN account_id TEXT NOT NULL DEFAULT 'default';`},
			}
			for _, c := range cols {
				if err := ensureTableColumn(ctx, tx, c.table, c.col, c.ddl); err != nil {
					return err
				}
			}

			if _, err := tx.ExecContext(ctx, `
CREATE INDEX IF NOT EXISTS idx_sessions_provider_account
	ON sessions(provider_id, account_id);
CREATE INDEX IF NOT EXISTS idx_usage_ledger_provider_account_recorded
	ON usage_turn_ledger(provider_id, account_id, recorded_unix_ms DESC);`); err != nil {
				return fmt.Errorf("create multi-account indexes: %w", err)
			}

			// 将 usage_quota_cache 升级为 (provider_id, account_id) 复合主键，存量行回填 account_id='default'。
			hasAccountCol, err := tableHasColumn(ctx, tx, "usage_quota_cache", "account_id")
			if err != nil {
				return err
			}
			if !hasAccountCol {
				if _, err := tx.ExecContext(ctx, `
CREATE TABLE usage_quota_cache_v27 (
	provider_id             TEXT NOT NULL,
	account_id              TEXT NOT NULL DEFAULT 'default',
	snapshot_proto          BLOB NOT NULL,
	fetched_at_unix_ms      INTEGER NOT NULL,
	cooldown_until_unix_ms  INTEGER NOT NULL DEFAULT 0,
	updated_unix_ms         INTEGER NOT NULL,
	PRIMARY KEY (provider_id, account_id)
);

INSERT INTO usage_quota_cache_v27 (
	provider_id, account_id, snapshot_proto, fetched_at_unix_ms, cooldown_until_unix_ms, updated_unix_ms
)
SELECT
	provider_id, 'default', snapshot_proto, fetched_at_unix_ms, cooldown_until_unix_ms, updated_unix_ms
FROM usage_quota_cache;

DROP TABLE usage_quota_cache;
ALTER TABLE usage_quota_cache_v27 RENAME TO usage_quota_cache;`); err != nil {
					return fmt.Errorf("rebuild usage_quota_cache_v27: %w", err)
				}
			}
			return nil
		},
	},
	{
		version: 28,
		name:    "workspace_canvas_metadata_and_session_link",
		apply: func(ctx context.Context, tx *sql.Tx) error {
			cols := []struct {
				table string
				col   string
				ddl   string
			}{
				{"workspace_presets", "description", `ALTER TABLE workspace_presets ADD COLUMN description TEXT NOT NULL DEFAULT '';`},
				{"workspace_presets", "pinned", `ALTER TABLE workspace_presets ADD COLUMN pinned INTEGER NOT NULL DEFAULT 0;`},
				{"sessions", "workspace_id", `ALTER TABLE sessions ADD COLUMN workspace_id TEXT NOT NULL DEFAULT '';`},
			}
			for _, c := range cols {
				if err := ensureTableColumn(ctx, tx, c.table, c.col, c.ddl); err != nil {
					return err
				}
			}
			// 严禁对外键约束 sessions.workspace_id -> workspace_presets，确保删除工作区绝不级联删除会话。
			if _, err := tx.ExecContext(ctx, `
CREATE INDEX IF NOT EXISTS idx_sessions_workspace_id
	ON sessions(workspace_id, updated_unix_ms DESC);`); err != nil {
				return fmt.Errorf("create idx_sessions_workspace_id: %w", err)
			}
			return nil
		},
	},
	{
		version: 29,
		name:    "automation_schedules_and_runs",
		sql: `
-- 严禁从 sessions 或 schedule_runs 向 schedules 建立 ON DELETE CASCADE 外键，
-- 确保逻辑删除计划仅停止未来触发，绝不级联删除既有用户会话或脱敏运行历史证据。
CREATE TABLE IF NOT EXISTS schedules (
	id                  TEXT PRIMARY KEY,
	revision            INTEGER NOT NULL DEFAULT 1,
	enabled             INTEGER NOT NULL DEFAULT 1,
	title               TEXT NOT NULL DEFAULT '',
	trigger_kind        TEXT NOT NULL,
	trigger_config_json TEXT NOT NULL DEFAULT '{}',
	rule_expr           TEXT NOT NULL DEFAULT '',
	timezone            TEXT NOT NULL DEFAULT 'UTC',
	anchor_unix_ms      INTEGER NOT NULL DEFAULT 0,
	next_unix_ms        INTEGER NOT NULL DEFAULT 0,
	session_mode        TEXT NOT NULL DEFAULT 'new_session',
	target_session_id   TEXT NOT NULL DEFAULT '',
	project_id          TEXT NOT NULL DEFAULT '',
	workspace_root      TEXT NOT NULL DEFAULT '',
	harness_kind        INTEGER NOT NULL DEFAULT 0,
	provider_id         TEXT NOT NULL DEFAULT '',
	account_id          TEXT NOT NULL DEFAULT '',
	model_provider      TEXT NOT NULL DEFAULT '',
	model_id            TEXT NOT NULL DEFAULT '',
	instruction_text    TEXT NOT NULL DEFAULT '',
	max_retries         INTEGER NOT NULL DEFAULT 2,
	busy_policy         TEXT NOT NULL DEFAULT 'skip',
	created_unix_ms     INTEGER NOT NULL,
	updated_unix_ms     INTEGER NOT NULL,
	deleted_unix_ms     INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_schedules_due
	ON schedules(enabled, deleted_unix_ms, next_unix_ms, id)
	WHERE enabled = 1 AND deleted_unix_ms = 0 AND next_unix_ms > 0;

CREATE INDEX IF NOT EXISTS idx_schedules_due_scan
	ON schedules(enabled, next_unix_ms, id);

CREATE TABLE IF NOT EXISTS automation_events (
	event_id         TEXT PRIMARY KEY,
	schedule_id      TEXT NOT NULL,
	revision         INTEGER NOT NULL,
	source           TEXT NOT NULL,
	trigger_key      TEXT NOT NULL,
	payload_summary  TEXT NOT NULL DEFAULT '',
	state            TEXT NOT NULL DEFAULT 'pending',
	received_unix_ms INTEGER NOT NULL,
	consumed_unix_ms INTEGER NOT NULL DEFAULT 0,
	expires_unix_ms  INTEGER NOT NULL DEFAULT 0,
	UNIQUE(schedule_id, source, trigger_key)
);

CREATE INDEX IF NOT EXISTS idx_automation_events_pending
	ON automation_events(state, received_unix_ms, event_id);

CREATE TABLE IF NOT EXISTS schedule_runs (
	run_id            TEXT PRIMARY KEY,
	schedule_id       TEXT NOT NULL,
	schedule_revision INTEGER NOT NULL,
	source            TEXT NOT NULL,
	trigger_key       TEXT NOT NULL,
	payload_summary   TEXT NOT NULL DEFAULT '',
	scheduled_unix_ms INTEGER NOT NULL DEFAULT 0,
	triggered_unix_ms INTEGER NOT NULL,
	state             TEXT NOT NULL,
	reason_code       TEXT NOT NULL DEFAULT '',
	reason_message    TEXT NOT NULL DEFAULT '',
	session_id        TEXT NOT NULL DEFAULT '',
	turn_id           TEXT NOT NULL DEFAULT '',
	attempt_no        INTEGER NOT NULL DEFAULT 1,
	max_retries       INTEGER NOT NULL DEFAULT 2,
	retry_unix_ms     INTEGER NOT NULL DEFAULT 0,
	started_unix_ms   INTEGER NOT NULL,
	finished_unix_ms  INTEGER NOT NULL DEFAULT 0,
	UNIQUE(schedule_id, source, trigger_key)
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_schedule_runs_active
	ON schedule_runs(schedule_id)
	WHERE state IN ('claimed', 'dispatching', 'running', 'retry_wait', 'unknown');

CREATE INDEX IF NOT EXISTS idx_schedule_runs_retry_due
	ON schedule_runs(state, retry_unix_ms, run_id)
	WHERE state = 'retry_wait';

CREATE INDEX IF NOT EXISTS idx_schedule_runs_schedule_started
	ON schedule_runs(schedule_id, started_unix_ms DESC, run_id DESC);

CREATE INDEX IF NOT EXISTS idx_schedule_runs_session_turn
	ON schedule_runs(session_id, turn_id)
	WHERE session_id != '';

CREATE TABLE IF NOT EXISTS automation_attempts (
	run_id           TEXT NOT NULL REFERENCES schedule_runs(run_id) ON DELETE CASCADE,
	attempt_no       INTEGER NOT NULL,
	client_cmd_id    TEXT NOT NULL DEFAULT '',
	turn_id          TEXT NOT NULL DEFAULT '',
	state            TEXT NOT NULL,
	reason_code      TEXT NOT NULL DEFAULT '',
	reason_message   TEXT NOT NULL DEFAULT '',
	started_unix_ms  INTEGER NOT NULL,
	finished_unix_ms INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (run_id, attempt_no)
);

CREATE TABLE IF NOT EXISTS automation_run_sessions (
	run_id          TEXT PRIMARY KEY,
	session_id      TEXT NOT NULL UNIQUE,
	created_unix_ms INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_automation_run_sessions_session
	ON automation_run_sessions(session_id);
`,
	},
	{
		version: 30,
		name:    "registered_repo_git_meta_and_icon",
		apply: func(ctx context.Context, tx *sql.Tx) error {
			cols := []struct {
				table string
				col   string
				ddl   string
			}{
				{"registered_repos", "git_meta_json", `ALTER TABLE registered_repos ADD COLUMN git_meta_json TEXT NOT NULL DEFAULT '';`},
				{"registered_repos", "icon_source", `ALTER TABLE registered_repos ADD COLUMN icon_source TEXT NOT NULL DEFAULT '';`},
			}
			for _, c := range cols {
				if err := ensureTableColumn(ctx, tx, c.table, c.col, c.ddl); err != nil {
					return err
				}
			}
			return nil
		},
	},
	{
		version: 31,
		name:    "background_tasks_and_schedule_origin",
		sql: `
CREATE TABLE IF NOT EXISTS session_background_tasks (
	task_id           TEXT PRIMARY KEY,
	session_id        TEXT NOT NULL DEFAULT '',
	workspace_root    TEXT NOT NULL DEFAULT '',
	scope             INTEGER NOT NULL DEFAULT 1,
	category          INTEGER NOT NULL DEFAULT 0,
	log_format        INTEGER NOT NULL DEFAULT 1,
	source_engine     TEXT NOT NULL DEFAULT '',
	external_task_id  TEXT NOT NULL DEFAULT '',
	tool_call_id      TEXT NOT NULL DEFAULT '',
	subagent_id       TEXT NOT NULL DEFAULT '',
	status            INTEGER NOT NULL DEFAULT 0,
	status_reason     TEXT NOT NULL DEFAULT '',
	title             TEXT NOT NULL DEFAULT '',
	command           TEXT NOT NULL DEFAULT '',
	exit_code         INTEGER NOT NULL DEFAULT 0,
	has_exit_code     INTEGER NOT NULL DEFAULT 0,
	capabilities_json TEXT NOT NULL DEFAULT '{}',
	schedule_json     TEXT NOT NULL DEFAULT '{}',
	detected_url      TEXT NOT NULL DEFAULT '',
	log_rel_path      TEXT NOT NULL DEFAULT '',
	log_size_bytes    INTEGER NOT NULL DEFAULT 0,
	is_log_truncated  INTEGER NOT NULL DEFAULT 0,
	daemon_epoch      TEXT NOT NULL DEFAULT '',
	created_unix_ms   INTEGER NOT NULL,
	updated_unix_ms   INTEGER NOT NULL,
	finished_unix_ms  INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_session_bg_tasks_session_updated
	ON session_background_tasks(session_id, updated_unix_ms DESC);

CREATE INDEX IF NOT EXISTS idx_session_bg_tasks_workspace_updated
	ON session_background_tasks(workspace_root, updated_unix_ms DESC);

CREATE INDEX IF NOT EXISTS idx_session_bg_tasks_external_lookup
	ON session_background_tasks(session_id, source_engine, external_task_id);

CREATE TABLE IF NOT EXISTS session_task_timeline_events (
	event_id          TEXT PRIMARY KEY,
	task_id           TEXT NOT NULL REFERENCES session_background_tasks(task_id) ON DELETE CASCADE,
	kind              TEXT NOT NULL,
	summary           TEXT NOT NULL DEFAULT '',
	detail            TEXT NOT NULL DEFAULT '',
	linked_session_id TEXT NOT NULL DEFAULT '',
	timestamp_unix_ms INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_session_task_events_task_ts
	ON session_task_timeline_events(task_id, timestamp_unix_ms ASC);
`,
		apply: func(ctx context.Context, tx *sql.Tx) error {
			if err := ensureTableColumn(
				ctx, tx, "schedules", "created_by_session_id",
				`ALTER TABLE schedules ADD COLUMN created_by_session_id TEXT NOT NULL DEFAULT '';`,
			); err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, `
CREATE INDEX IF NOT EXISTS idx_schedules_created_by_session
	ON schedules(created_by_session_id) WHERE created_by_session_id != '';`); err != nil {
				return fmt.Errorf("create idx_schedules_created_by_session: %w", err)
			}
			return nil
		},
	},
	{
		// design/0075 · spec/0006：按 (session_id, subagent_id, plan_id) 持久化每会话活跃执行计划权威最新快照。
		version: 32,
		name:    "session_plans",
		sql: `
CREATE TABLE IF NOT EXISTS session_plans (
	session_id      TEXT NOT NULL REFERENCES sessions(session_id) ON DELETE CASCADE,
	subagent_id     TEXT NOT NULL DEFAULT '',
	plan_id         TEXT NOT NULL DEFAULT 'default',
	kind            INTEGER NOT NULL DEFAULT 1,
	turn_id         TEXT NOT NULL DEFAULT '',
	revision        INTEGER NOT NULL DEFAULT 0,
	snapshot_proto  BLOB NOT NULL,
	updated_unix_ms INTEGER NOT NULL,
	PRIMARY KEY (session_id, subagent_id, plan_id)
);

CREATE INDEX IF NOT EXISTS idx_session_plans_session_updated
	ON session_plans(session_id, updated_unix_ms DESC);
`,
	},
	{
		// v32 已由 design/0075 使用，产物子系统与统一评论线程顺排占用 v33（spec/0006 §4 · design/0071 §3.1）。
		version: 33,
		name:    "artifacts_and_unified_comments",
		sql: `
-- artifacts 主表不建立指向 sessions 的 ON DELETE CASCADE 外键，确保删除会话绝不级联删除跨会话产物本体。
CREATE TABLE IF NOT EXISTS artifacts (
	artifact_id          TEXT PRIMARY KEY,
	project_id           TEXT NOT NULL DEFAULT '',
	creator_session_id   TEXT NOT NULL DEFAULT '',
	latest_session_id    TEXT NOT NULL DEFAULT '',
	title                TEXT NOT NULL,
	type_name            TEXT NOT NULL,
	provider_plugin_id   TEXT NOT NULL DEFAULT '',
	head_version         INTEGER NOT NULL DEFAULT 0,
	seen_version         INTEGER NOT NULL DEFAULT 0,
	linked_mount_id      TEXT NOT NULL DEFAULT '',
	linked_relative_path TEXT NOT NULL DEFAULT '',
	created_unix_ms      INTEGER NOT NULL,
	updated_unix_ms      INTEGER NOT NULL,
	deleted_unix_ms      INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_artifacts_project_updated
	ON artifacts(project_id, deleted_unix_ms, updated_unix_ms DESC);

CREATE INDEX IF NOT EXISTS idx_artifacts_session_updated
	ON artifacts(latest_session_id, deleted_unix_ms, updated_unix_ms DESC);

CREATE TABLE IF NOT EXISTS artifact_session_links (
	session_id      TEXT NOT NULL REFERENCES sessions(session_id) ON DELETE CASCADE,
	artifact_id     TEXT NOT NULL REFERENCES artifacts(artifact_id) ON DELETE CASCADE,
	touched_unix_ms INTEGER NOT NULL,
	PRIMARY KEY (session_id, artifact_id)
);

CREATE INDEX IF NOT EXISTS idx_artifact_session_links_session
	ON artifact_session_links(session_id, touched_unix_ms DESC);

CREATE TABLE IF NOT EXISTS artifact_versions (
	artifact_id       TEXT NOT NULL REFERENCES artifacts(artifact_id) ON DELETE CASCADE,
	version           INTEGER NOT NULL,
	type_name         TEXT NOT NULL,
	format_version    INTEGER NOT NULL,
	author_session_id TEXT NOT NULL DEFAULT '',
	note              TEXT NOT NULL DEFAULT '',
	file_count        INTEGER NOT NULL,
	total_bytes       INTEGER NOT NULL,
	created_unix_ms   INTEGER NOT NULL,
	PRIMARY KEY (artifact_id, version)
);

CREATE TABLE IF NOT EXISTS artifact_version_files (
	artifact_id TEXT NOT NULL,
	version     INTEGER NOT NULL,
	path        TEXT NOT NULL,
	blob_sha256 TEXT NOT NULL,
	size_bytes  INTEGER NOT NULL,
	mime_type   TEXT NOT NULL,
	PRIMARY KEY (artifact_id, version, path),
	FOREIGN KEY (artifact_id, version) REFERENCES artifact_versions(artifact_id, version) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_artifact_version_files_blob
	ON artifact_version_files(blob_sha256);

CREATE TABLE IF NOT EXISTS artifact_blobs (
	sha256                TEXT PRIMARY KEY,
	size_bytes            INTEGER NOT NULL,
	created_unix_ms       INTEGER NOT NULL,
	last_verified_unix_ms INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS comment_threads (
	thread_id          TEXT PRIMARY KEY,
	target_kind        INTEGER NOT NULL,
	target_id          TEXT NOT NULL,
	creator_session_id TEXT NOT NULL DEFAULT '',
	anchor_json        TEXT NOT NULL DEFAULT '{}',
	status             INTEGER NOT NULL DEFAULT 1,
	sent_session_id    TEXT NOT NULL DEFAULT '',
	sent_unix_ms       INTEGER NOT NULL DEFAULT 0,
	created_unix_ms    INTEGER NOT NULL,
	updated_unix_ms    INTEGER NOT NULL,
	resolved_unix_ms   INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_comment_threads_target
	ON comment_threads(target_kind, target_id, status, created_unix_ms ASC);

CREATE INDEX IF NOT EXISTS idx_comment_threads_unsent
	ON comment_threads(creator_session_id, sent_unix_ms, status);

CREATE TABLE IF NOT EXISTS comment_entries (
	comment_id        TEXT PRIMARY KEY,
	thread_id         TEXT NOT NULL REFERENCES comment_threads(thread_id) ON DELETE CASCADE,
	seq               INTEGER NOT NULL,
	author_kind       INTEGER NOT NULL,
	author_session_id TEXT NOT NULL DEFAULT '',
	body              TEXT NOT NULL,
	sent_unix_ms      INTEGER NOT NULL DEFAULT 0,
	created_unix_ms   INTEGER NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_comment_entries_thread_seq
	ON comment_entries(thread_id, seq ASC);

CREATE TRIGGER IF NOT EXISTS trg_artifacts_delete_comments
AFTER DELETE ON artifacts
BEGIN
	DELETE FROM comment_threads WHERE target_kind = 1 AND target_id = OLD.artifact_id;
END;
`,
	},
	{
		// design/0042 · spec/0006：为已归档工作树 Git 快照补充 30 天自动释放元数据列与部分索引，
		// 并对历史存量带 Git 挂载的归档快照回填至少 7 天过渡宽限期。
		version: 34,
		name:    "session_archive_snapshot_expiry",
		apply: func(ctx context.Context, tx *sql.Tx) error {
			if err := ensureTableColumn(ctx, tx, "session_archive_snapshots", "snapshot_expires_unix_ms",
				`ALTER TABLE session_archive_snapshots ADD COLUMN snapshot_expires_unix_ms INTEGER NOT NULL DEFAULT 0;`); err != nil {
				return err
			}
			if err := ensureTableColumn(ctx, tx, "session_archive_snapshots", "snapshot_purged_unix_ms",
				`ALTER TABLE session_archive_snapshots ADD COLUMN snapshot_purged_unix_ms INTEGER NOT NULL DEFAULT 0;`); err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, `
CREATE INDEX IF NOT EXISTS idx_session_archive_snapshots_expiry
	ON session_archive_snapshots(snapshot_expires_unix_ms)
	WHERE snapshot_expires_unix_ms > 0 AND snapshot_purged_unix_ms = 0;`); err != nil {
				return fmt.Errorf("create idx_session_archive_snapshots_expiry: %w", err)
			}

			const (
				dayMs              int64 = 86_400_000
				legacyGraceMs      int64 = 7 * dayMs
				defaultRetentionMs int64 = 30 * dayMs
			)
			graceFloorMs := time.Now().UnixMilli() + legacyGraceMs
			if _, err := tx.ExecContext(ctx, `
UPDATE session_archive_snapshots
   SET snapshot_expires_unix_ms = MAX(?, archived_unix_ms + ?)
 WHERE snapshot_expires_unix_ms = 0
   AND snapshot_purged_unix_ms = 0
   AND EXISTS (
       SELECT 1 FROM session_archive_git_mounts m
        WHERE m.session_id = session_archive_snapshots.session_id
   );`, graceFloorMs, defaultRetentionMs); err != nil {
				return fmt.Errorf("backfill legacy session_archive_snapshots expiry: %w", err)
			}
			return nil
		},
	},
	{
		// design/0082 · spec/0006：全软件统一全局标签库与项目多对多绑定表（repo_tag_bindings），
		// 同事务幂等回填存量 registered_repos.tags_json 并维持双向镜像同步。
		version: 35,
		name:    "unified_global_tags_and_repo_bindings",
		sql: `
CREATE TABLE IF NOT EXISTS repo_tag_bindings (
	repo_id         TEXT NOT NULL REFERENCES registered_repos(repo_id) ON DELETE CASCADE,
	tag_id          TEXT NOT NULL REFERENCES session_tag_definitions(tag_id) ON DELETE CASCADE,
	created_unix_ms INTEGER NOT NULL,
	PRIMARY KEY (repo_id, tag_id)
);

CREATE INDEX IF NOT EXISTS idx_repo_tag_bindings_tag
	ON repo_tag_bindings(tag_id, created_unix_ms ASC);

CREATE INDEX IF NOT EXISTS idx_session_tag_bindings_tag
	ON session_tag_bindings(tag_id, created_unix_ms ASC);
`,
		apply: backfillLegacyRegisteredRepoTags,
	},
	{
		// design/0087：只读外部标准目录发现能力与本机自动发现市场源的幽篁侧独立决策覆写表，
		// 按 (workspace_root, origin_key) 持久化审批指纹锁与停用标记，绝不修改原宿主目录或污染 settings.json。
		version: 36,
		name:    "external_discovery_overrides",
		sql: `
CREATE TABLE IF NOT EXISTS external_discovery_overrides (
	workspace_root   TEXT NOT NULL DEFAULT '',
	origin_key       TEXT NOT NULL,
	capability_kind  TEXT NOT NULL,
	origin_ecosystem TEXT NOT NULL,
	source_sha256    TEXT NOT NULL DEFAULT '',
	approved         INTEGER NOT NULL DEFAULT 0,
	enabled          INTEGER NOT NULL DEFAULT 1,
	decision_rev     INTEGER NOT NULL DEFAULT 1,
	updated_unix_ms  INTEGER NOT NULL,
	PRIMARY KEY (workspace_root, origin_key)
);

CREATE INDEX IF NOT EXISTS idx_external_discovery_overrides_kind
	ON external_discovery_overrides(capability_kind, origin_ecosystem);
`,
	},
	{
		// design/0088：为 plugin_grants 增补 enabled_mode（default 跟随版本自动切换 / explicit 用户手动锁定）
		// 与 denied_permissions_json（用户显式取消勾选的权限集，用于跨版本升级无损补齐非敏感权限并去重敏感权限复核）。
		version: 37,
		name:    "plugin_grants_enabled_mode_and_denied",
		apply: func(ctx context.Context, tx *sql.Tx) error {
			cols := []struct {
				name string
				ddl  string
			}{
				{
					name: "enabled_mode",
					ddl:  `ALTER TABLE plugin_grants ADD COLUMN enabled_mode TEXT NOT NULL DEFAULT 'explicit' CHECK (enabled_mode IN ('default', 'explicit'))`,
				},
				{
					name: "denied_permissions_json",
					ddl:  `ALTER TABLE plugin_grants ADD COLUMN denied_permissions_json TEXT NOT NULL DEFAULT '[]'`,
				},
			}
			for _, c := range cols {
				if err := ensureTableColumn(ctx, tx, "plugin_grants", c.name, c.ddl); err != nil {
					return err
				}
			}
			return nil
		},
	},
	{
		// design/0098 & spec/0006：新增 session_edited_files 会话级已编辑内容差异追踪明细表，
		// 并在 sessions 主表幂等追加 4 个聚合缓存列以保持 ListSessions 零 JOIN 读路径。
		version: 38,
		name:    "session_edited_files_and_diff_summary",
		sql: `
CREATE TABLE IF NOT EXISTS session_edited_files (
	session_id             TEXT NOT NULL REFERENCES sessions(session_id) ON DELETE CASCADE,
	repo_root              TEXT NOT NULL,
	rel_path               TEXT NOT NULL,
	mount_key              TEXT NOT NULL DEFAULT '',
	status                 TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'settled')),
	base_source            TEXT NOT NULL DEFAULT 'pre_turn' CHECK (base_source IN ('pre_turn', 'pre_tool', 'head_fallback')),
	base_head_sha          TEXT NOT NULL DEFAULT '',
	base_head_blob_sha     TEXT NOT NULL DEFAULT '',
	base_blob_sha          TEXT NOT NULL DEFAULT '',
	base_pinned_ref        TEXT NOT NULL DEFAULT '',
	last_edited_blob_sha   TEXT NOT NULL DEFAULT '',
	last_verified_blob_sha TEXT NOT NULL DEFAULT '',
	last_additions         INTEGER NOT NULL DEFAULT 0,
	last_deletions         INTEGER NOT NULL DEFAULT 0,
	is_binary              INTEGER NOT NULL DEFAULT 0,
	first_edited_unix_ms   INTEGER NOT NULL,
	last_edited_unix_ms    INTEGER NOT NULL,
	last_turn_id           TEXT NOT NULL DEFAULT '',
	settled_unix_ms        INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (session_id, repo_root, rel_path)
);

CREATE INDEX IF NOT EXISTS idx_session_edited_files_repo_status
	ON session_edited_files(repo_root, status);

CREATE INDEX IF NOT EXISTS idx_session_edited_files_session_status
	ON session_edited_files(session_id, status);
`,
		apply: func(ctx context.Context, tx *sql.Tx) error {
			cols := []struct {
				name string
				ddl  string
			}{
				{
					name: "edit_diff_additions",
					ddl:  `ALTER TABLE sessions ADD COLUMN edit_diff_additions INTEGER NOT NULL DEFAULT 0`,
				},
				{
					name: "edit_diff_deletions",
					ddl:  `ALTER TABLE sessions ADD COLUMN edit_diff_deletions INTEGER NOT NULL DEFAULT 0`,
				},
				{
					name: "edit_diff_files",
					ddl:  `ALTER TABLE sessions ADD COLUMN edit_diff_files INTEGER NOT NULL DEFAULT 0`,
				},
				{
					name: "edit_diff_updated_unix_ms",
					ddl:  `ALTER TABLE sessions ADD COLUMN edit_diff_updated_unix_ms INTEGER NOT NULL DEFAULT 0`,
				},
			}
			for _, c := range cols {
				if err := ensureTableColumn(ctx, tx, "sessions", c.name, c.ddl); err != nil {
					return err
				}
			}
			return nil
		},
	},
	{
		// design/0105 & spec/0006：为 project_mounts 幂等补齐远端临时克隆（temp_clone）与主项目派生 Worktree 血缘/自动挂入 6 列及 2 个辅助索引。
		version: 39,
		name:    "temp_clone_and_direct_worktree_mounts",
		apply: func(ctx context.Context, tx *sql.Tx) error {
			cols := []struct {
				name string
				ddl  string
			}{
				{
					name: "mount_kind",
					ddl:  `ALTER TABLE project_mounts ADD COLUMN mount_kind TEXT NOT NULL DEFAULT 'repo_link'`,
				},
				{
					name: "remote_url",
					ddl:  `ALTER TABLE project_mounts ADD COLUMN remote_url TEXT NOT NULL DEFAULT ''`,
				},
				{
					name: "clone_ref",
					ddl:  `ALTER TABLE project_mounts ADD COLUMN clone_ref TEXT NOT NULL DEFAULT ''`,
				},
				{
					name: "clone_depth",
					ddl:  `ALTER TABLE project_mounts ADD COLUMN clone_depth INTEGER NOT NULL DEFAULT 0`,
				},
				{
					name: "parent_mount_id",
					ddl:  `ALTER TABLE project_mounts ADD COLUMN parent_mount_id TEXT NOT NULL DEFAULT ''`,
				},
				{
					name: "auto_attach_new_worktrees",
					ddl:  `ALTER TABLE project_mounts ADD COLUMN auto_attach_new_worktrees INTEGER NOT NULL DEFAULT 0`,
				},
			}
			for _, c := range cols {
				if err := ensureTableColumn(ctx, tx, "project_mounts", c.name, c.ddl); err != nil {
					return err
				}
			}
			if _, err := tx.ExecContext(ctx, `
CREATE INDEX IF NOT EXISTS idx_project_mounts_kind_status
	ON project_mounts(project_id, mount_kind, status);

CREATE INDEX IF NOT EXISTS idx_project_mounts_parent
	ON project_mounts(project_id, parent_mount_id) WHERE parent_mount_id != '';
`); err != nil {
				return fmt.Errorf("create project_mounts v39 indexes: %w", err)
			}
			return nil
		},
	},
}

// ==============================
// 内部迁移执行器
// ==============================

// backfillLegacyRegisteredRepoTags 在 SQLite v35 迁移事务内将存量 registered_repos.tags_json
// 纯字符串标签无损归一化并入 session_tag_definitions 与 repo_tag_bindings，并写回规范化镜像。
func backfillLegacyRegisteredRepoTags(ctx context.Context, tx *sql.Tx) error {
	rows, err := tx.QueryContext(ctx, `
SELECT repo_id, tags_json, created_unix_ms, updated_unix_ms
FROM registered_repos
WHERE tags_json IS NOT NULL
  AND TRIM(tags_json) != ''
  AND TRIM(tags_json) != '[]'
ORDER BY created_unix_ms ASC, repo_id ASC`)
	if err != nil {
		return fmt.Errorf("query legacy registered_repos tags for backfill: %w", err)
	}
	type legacyRepoRow struct {
		repoID    string
		tagsJSON  string
		createdMs int64
		updatedMs int64
	}
	var repos []legacyRepoRow
	for rows.Next() {
		var r legacyRepoRow
		if scanErr := rows.Scan(&r.repoID, &r.tagsJSON, &r.createdMs, &r.updatedMs); scanErr != nil {
			_ = rows.Close()
			return fmt.Errorf("scan legacy registered_repos tags: %w", scanErr)
		}
		repos = append(repos, r)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return fmt.Errorf("iterate legacy registered_repos tags: %w", err)
	}
	_ = rows.Close()

	if len(repos) == 0 {
		return nil
	}

	defRows, err := tx.QueryContext(ctx, `SELECT tag_id, name, name_norm FROM session_tag_definitions`)
	if err != nil {
		return fmt.Errorf("query existing tag definitions for backfill: %w", err)
	}
	type existingTagDef struct {
		tagID string
		name  string
	}
	defByNorm := make(map[string]existingTagDef)
	for defRows.Next() {
		var tagID, name, norm string
		if scanErr := defRows.Scan(&tagID, &name, &norm); scanErr != nil {
			_ = defRows.Close()
			return fmt.Errorf("scan existing tag definition for backfill: %w", scanErr)
		}
		defByNorm[norm] = existingTagDef{tagID: tagID, name: name}
	}
	if err := defRows.Err(); err != nil {
		_ = defRows.Close()
		return fmt.Errorf("iterate existing tag definitions for backfill: %w", err)
	}
	_ = defRows.Close()

	nowMs := time.Now().UnixMilli()
	affectedRepoIDs := make([]string, 0, len(repos))
	for _, r := range repos {
		trimmedJSON := strings.TrimSpace(r.tagsJSON)
		if trimmedJSON == "" || trimmedJSON == "null" {
			continue
		}
		var rawTags []string
		if err := json.Unmarshal([]byte(trimmedJSON), &rawTags); err != nil {
			// 存量字段若损坏则跳过该条回填，避免阻断守护进程启动。
			continue
		}
		baseTs := r.createdMs
		if baseTs <= 0 {
			baseTs = r.updatedMs
		}
		if baseTs <= 0 {
			baseTs = nowMs
		}
		seenNorm := make(map[string]struct{}, len(rawTags))
		for idx, raw := range rawTags {
			display, norm, ok := contracts.TruncateTagNameRunes(raw)
			if !ok {
				continue
			}
			if _, dup := seenNorm[norm]; dup {
				continue
			}
			seenNorm[norm] = struct{}{}

			ts := baseTs + int64(idx)
			def, exists := defByNorm[norm]
			if !exists {
				tid := "tag_" + uuid.NewString()
				if _, err := tx.ExecContext(ctx, `
INSERT INTO session_tag_definitions (
	tag_id, name, name_norm, icon, color_token, created_unix_ms, updated_unix_ms
) VALUES (?, ?, ?, ?, ?, ?, ?)`,
					tid, display, norm, contracts.DefaultTagIcon, contracts.DefaultTagColorToken, ts, ts,
				); err != nil {
					return fmt.Errorf("insert backfilled tag definition %q: %w", display, err)
				}
				def = existingTagDef{tagID: tid, name: display}
				defByNorm[norm] = def
			}

			if _, err := tx.ExecContext(ctx, `
INSERT OR IGNORE INTO repo_tag_bindings (repo_id, tag_id, created_unix_ms)
VALUES (?, ?, ?)`,
				r.repoID, def.tagID, ts,
			); err != nil {
				return fmt.Errorf("insert backfilled repo_tag_bindings (%s, %s): %w", r.repoID, def.tagID, err)
			}
		}
		affectedRepoIDs = append(affectedRepoIDs, r.repoID)
	}

	if err := syncReposTagsJSONTx(ctx, tx, affectedRepoIDs); err != nil {
		return fmt.Errorf("sync backfilled registered_repos tags_json: %w", err)
	}
	return nil
}

// backfillLegacySessionUsage 将存量 sessions 表中已有消耗的非零会话幂等回填至 usage_turn_ledger，
// 确保升级后历史 Token 与费用总览零误差衔接且重复执行不产生重复计数。
func backfillLegacySessionUsage(ctx context.Context, tx *sql.Tx) error {
	rows, err := tx.QueryContext(ctx, `
SELECT
	session_id,
	provider_id,
	harness_kind,
	model_provider,
	model_id,
	project_id,
	usage_input_tokens,
	usage_output_tokens,
	usage_cache_read_tokens,
	usage_cache_write_tokens,
	usage_thought_tokens,
	usage_cost_usd,
	created_unix_ms,
	updated_unix_ms
FROM sessions
WHERE (usage_input_tokens + usage_output_tokens + usage_cache_read_tokens + usage_cache_write_tokens + usage_thought_tokens) > 0
   OR usage_cost_usd > 0`)
	if err != nil {
		return fmt.Errorf("query legacy session usage for backfill: %w", err)
	}
	type legacyRow struct {
		sessionID     string
		providerID    string
		harnessKind   int32
		modelProvider string
		modelID       string
		projectID     string
		input         int64
		output        int64
		cacheRead     int64
		cacheWrite    int64
		thought       int64
		costUSD       float64
		createdMs     int64
		updatedMs     int64
	}
	var batch []legacyRow
	for rows.Next() {
		var r legacyRow
		if scanErr := rows.Scan(
			&r.sessionID,
			&r.providerID,
			&r.harnessKind,
			&r.modelProvider,
			&r.modelID,
			&r.projectID,
			&r.input,
			&r.output,
			&r.cacheRead,
			&r.cacheWrite,
			&r.thought,
			&r.costUSD,
			&r.createdMs,
			&r.updatedMs,
		); scanErr != nil {
			_ = rows.Close()
			return fmt.Errorf("scan legacy session usage: %w", scanErr)
		}
		batch = append(batch, r)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return fmt.Errorf("iterate legacy session usage: %w", err)
	}
	_ = rows.Close()

	for _, r := range batch {
		effectiveProvider := contracts.ResolveEffectiveProviderID(r.providerID, corev1.HarnessKind(r.harnessKind))
		costUSD := r.costUSD
		if costUSD < 0 {
			costUSD = 0
		}
		costSource := contracts.UsageCostSourceUnknown
		if costUSD > 0 {
			costSource = contracts.UsageCostSourceReported
		}
		recordedMs := r.updatedMs
		if recordedMs <= 0 {
			recordedMs = r.createdMs
		}
		if _, err := tx.ExecContext(ctx, `
INSERT OR IGNORE INTO usage_turn_ledger (
	session_id, turn_id, provider_id, harness_kind, model_provider, model_id, project_id,
	input_tokens, output_tokens, cache_read_tokens, cache_write_tokens, thought_tokens,
	cost_usd, cost_source, recorded_unix_ms
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			r.sessionID,
			contracts.LegacyUsageBackfillTurnID,
			effectiveProvider,
			r.harnessKind,
			r.modelProvider,
			r.modelID,
			r.projectID,
			r.input,
			r.output,
			r.cacheRead,
			r.cacheWrite,
			r.thought,
			costUSD,
			costSource,
			recordedMs,
		); err != nil {
			return fmt.Errorf("backfill usage_turn_ledger for session %q: %w", r.sessionID, err)
		}
	}
	return nil
}

// tableHasColumn 校验指定表是否已存在目标列。
func tableHasColumn(ctx context.Context, tx *sql.Tx, table, column string) (bool, error) {
	rows, err := tx.QueryContext(ctx, fmt.Sprintf(`PRAGMA table_info(%s);`, table))
	if err != nil {
		return false, fmt.Errorf("inspect table_info(%s): %w", table, err)
	}
	found := false
	for rows.Next() {
		var (
			cid       int
			name      string
			colType   string
			notNull   int
			dfltValue sql.NullString
			pk        int
		)
		if scanErr := rows.Scan(&cid, &name, &colType, &notNull, &dfltValue, &pk); scanErr != nil {
			_ = rows.Close()
			return false, fmt.Errorf("scan table_info(%s): %w", table, scanErr)
		}
		if strings.EqualFold(strings.TrimSpace(name), column) {
			found = true
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return false, fmt.Errorf("iterate table_info(%s): %w", table, err)
	}
	_ = rows.Close()
	return found, nil
}

// ensureTableColumn 校验指定表是否已存在目标列，仅在缺失时执行 alterSQL 以保证迁移幂等。
func ensureTableColumn(ctx context.Context, tx *sql.Tx, table, column, alterSQL string) error {
	found, err := tableHasColumn(ctx, tx, table, column)
	if err != nil {
		return err
	}
	if found {
		return nil
	}
	if _, err := tx.ExecContext(ctx, alterSQL); err != nil {
		return fmt.Errorf("add column %s.%s: %w", table, column, err)
	}
	return nil
}

// runMigrations 校验数据库当前 Schema 版本并按序在事务中应用尚未执行的迁移。
// 若现有数据库版本高于本二进制支持的最大版本，则直接返回错误而拒绝降级运行。
func runMigrations(ctx context.Context, db *sql.DB) error {
	if _, err := db.ExecContext(ctx, `
CREATE TABLE IF NOT EXISTS schema_migrations (
	version         INTEGER PRIMARY KEY,
	name            TEXT NOT NULL,
	applied_unix_ms INTEGER NOT NULL
);`); err != nil {
		return fmt.Errorf("create schema_migrations table: %w", err)
	}

	applied := make(map[int]bool)
	maxApplied := 0
	rows, err := db.QueryContext(ctx, `SELECT version FROM schema_migrations`)
	if err != nil {
		return fmt.Errorf("query applied schema migrations: %w", err)
	}
	for rows.Next() {
		var ver int
		if scanErr := rows.Scan(&ver); scanErr != nil {
			_ = rows.Close()
			return fmt.Errorf("scan schema migration version: %w", scanErr)
		}
		applied[ver] = true
		if ver > maxApplied {
			maxApplied = ver
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return fmt.Errorf("iterate schema migrations: %w", err)
	}
	_ = rows.Close()

	latestKnown := 0
	for _, m := range schemaMigrations {
		if m.version > latestKnown {
			latestKnown = m.version
		}
	}
	if maxApplied > latestKnown {
		return fmt.Errorf("database schema version %d is newer than supported version %d", maxApplied, latestKnown)
	}

	for _, m := range schemaMigrations {
		if applied[m.version] {
			continue
		}
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return fmt.Errorf("begin migration %d (%s): %w", m.version, m.name, err)
		}
		if strings.TrimSpace(m.sql) != "" {
			if _, err := tx.ExecContext(ctx, m.sql); err != nil {
				_ = tx.Rollback()
				return fmt.Errorf("apply migration %d (%s): %w", m.version, m.name, err)
			}
		}
		if m.apply != nil {
			if err := m.apply(ctx, tx); err != nil {
				_ = tx.Rollback()
				return fmt.Errorf("apply migration hook %d (%s): %w", m.version, m.name, err)
			}
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO schema_migrations(version, name, applied_unix_ms) VALUES (?, ?, ?)`,
			m.version, m.name, time.Now().UnixMilli(),
		); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("record migration %d (%s): %w", m.version, m.name, err)
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("commit migration %d (%s): %w", m.version, m.name, err)
		}
	}
	return nil
}
