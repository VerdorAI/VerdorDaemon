package storage

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"modernc.org/sqlite"
)

// SQLite 内建 lower 仅支持 ASCII；在分页前执行 Unicode 子串匹配，不解释通配符。
func init() {
	sqlite.MustRegisterDeterministicScalarFunction("verdor_contains_fold", 2, func(_ *sqlite.FunctionContext, args []driver.Value) (driver.Value, error) {
		text, _ := args[0].(string)
		query, _ := args[1].(string)
		return strings.Contains(strings.ToLower(text), query), nil
	})
}

// ==============================
// 导出会话元数据仓储方法
// ==============================

// CreateSession 持久化一条新建会话记录。
// rec 必须非 nil 且包含非空的 SessionID，同时 WorkspaceRoot 与 ProjectID 至少其一非空，否则返回 [contracts.ErrInvalidArgument]；
// 若 EffectiveCWD 为空则默认回填 WorkspaceRoot，零值 CreatedUnixMs/UpdatedUnixMs 自动补填当前毫秒时间戳；
// 主键冲突时返回包装了 [contracts.ErrAlreadyExists] 的错误。
func (s *SQLiteStore) CreateSession(ctx context.Context, rec *contracts.SessionRecord) error {
	if rec == nil || strings.TrimSpace(rec.SessionID) == "" || (strings.TrimSpace(rec.WorkspaceRoot) == "" && strings.TrimSpace(rec.ProjectID) == "") {
		return fmt.Errorf("%w: session_id and workspace_root or project_id are required", contracts.ErrInvalidArgument)
	}

	s.bindingMu.Lock()
	defer s.bindingMu.Unlock()
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	now := time.Now().UnixMilli()
	created := rec.CreatedUnixMs
	if created == 0 {
		created = now
	}
	updated := rec.UpdatedUnixMs
	if updated == 0 {
		updated = created
	}
	effectiveCWD := rec.EffectiveCWD
	if effectiveCWD == "" {
		effectiveCWD = rec.WorkspaceRoot
	}

	capsJSON, err := marshalCapabilities(rec.HarnessCapabilities)
	if err != nil {
		return err
	}
	configOptsJSON, err := marshalConfigOptions(rec.ConfigOptions)
	if err != nil {
		return err
	}

	pinnedInt := 0
	if rec.Pinned {
		pinnedInt = 1
	}
	userRenamedInt := 0
	if rec.UserRenamed {
		userRenamedInt = 1
	}
	titleIsPreviewInt := 0
	if rec.TitleIsPreview {
		titleIsPreviewInt = 1
	}

	redoStackJSON := strings.TrimSpace(rec.RedoStackJSON)
	if redoStackJSON == "" {
		redoStackJSON = "[]"
	}
	controlMode := contracts.NormalizeSessionControlMode(rec.ControlMode, rec.SubSessionDepth, rec.ParentSessionID)
	controlModeDB := contracts.SessionControlModeToDB(controlMode)
	handoverInt := 0
	if rec.HandoverToUser {
		handoverInt = 1
	}

	providerID := contracts.ResolveEffectiveProviderID(rec.ProviderID, rec.HarnessKind)
	accountID := contracts.NormalizeAccountID(rec.AccountID)
	_, err = s.sqlDB.ExecContext(ctx, `
INSERT INTO sessions (
	session_id, project_id, workspace_id, parent_session_id, forked_from_session_id, subsession_depth, subsession_state, spawn_purpose,
	control_mode, control_updated_unix_ms, takeover_start_seq, spawned_by_session_id, handover_to_user,
	title, workspace_root, effective_cwd, worktree_path, worktree_branch,
	harness_kind, provider_id, account_id, harness_capabilities_json, config_options_json, external_session_id,
	instruction_source, instruction_path, instruction_content, instruction_sha256, instruction_byte_size,
	model_provider, model_id, latest_seq, active_turn_id, turn_status, undo_count, redo_count, redo_stack_json,
	usage_input_tokens, usage_output_tokens, usage_cache_read_tokens, usage_cache_write_tokens, usage_thought_tokens, usage_cost_usd,
	last_read_seq, pinned, user_renamed, title_source, title_is_preview, compacted_through_seq, compaction_summary, auto_tag_state,
	created_unix_ms, updated_unix_ms
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		rec.SessionID, strings.TrimSpace(rec.ProjectID), strings.TrimSpace(rec.WorkspaceID), strings.TrimSpace(rec.ParentSessionID), strings.TrimSpace(rec.ForkedFromSessionID), int64(rec.SubSessionDepth), strings.TrimSpace(rec.SubSessionState), rec.SpawnPurpose,
		controlModeDB, rec.ControlUpdatedUnixMs, int64(rec.TakeoverStartSeq), strings.TrimSpace(rec.SpawnedBySessionID), handoverInt,
		rec.Title, rec.WorkspaceRoot, effectiveCWD, rec.WorktreePath, rec.WorktreeBranch,
		int32(rec.HarnessKind), providerID, accountID, capsJSON, configOptsJSON, rec.ExternalSessionID,
		int32(rec.Instruction.Source), rec.Instruction.Path, rec.Instruction.Content, rec.Instruction.SHA256, int64(rec.Instruction.ByteSize),
		rec.ModelProvider, rec.ModelID, int64(rec.LatestSeq), rec.ActiveTurnID, int32(rec.TurnStatus), int64(rec.UndoCount), int64(rec.RedoCount), redoStackJSON,
		int64(rec.Usage.InputTokens), int64(rec.Usage.OutputTokens), int64(rec.Usage.CacheReadTokens), int64(rec.Usage.CacheWriteTokens), int64(rec.Usage.ThoughtTokens), rec.Usage.CostUSD,
		int64(rec.LastReadSeq), pinnedInt, userRenamedInt, rec.TitleSource, titleIsPreviewInt, int64(rec.CompactedThroughSeq), rec.CompactionSummary, rec.AutoTagState,
		created, updated,
	)
	if err != nil {
		if isUniqueConstraintError(err) {
			return fmt.Errorf("%w: session %q already exists", contracts.ErrAlreadyExists, rec.SessionID)
		}
		return fmt.Errorf("insert session %q: %w", rec.SessionID, err)
	}
	return nil
}

// GetSession 按 sessionID 查询单条会话记录（含标签绑定与未消费上下文变更计数）。
// 当 sessionID 为空时返回 [contracts.ErrInvalidArgument]，记录不存在时返回 [contracts.ErrNotFound]。
func (s *SQLiteStore) GetSession(ctx context.Context, sessionID string) (*contracts.SessionRecord, error) {
	if strings.TrimSpace(sessionID) == "" {
		return nil, fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}
	tx, err := s.readPool().BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, fmt.Errorf("begin get session read tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	rec, err := querySessionRow(ctx, tx, sessionID)
	if err != nil {
		return nil, err
	}
	if err := hydrateSessionsExtras(ctx, tx, []*contracts.SessionRecord{rec}); err != nil {
		return nil, err
	}
	return rec, nil
}

var _ contracts.UnarchivedTopLevelSessionCounter = (*SQLiteStore)(nil)

// CountUnarchivedTopLevelSessions 只读统计未归档且非派生子会话的顶层会话总数（design/0101）。
// 仅执行轻量索引覆盖 COUNT(*)，避免任务管理器频繁全表扫描或因活跃 SubSession 导致无符号下溢。
func (s *SQLiteStore) CountUnarchivedTopLevelSessions(ctx context.Context) (uint32, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	var total int64
	err := s.readPool().QueryRowContext(
		ctx,
		`SELECT COUNT(*) FROM sessions WHERE archived_unix_ms = 0 AND subsession_depth = 0 AND parent_session_id = ''`,
	).Scan(&total)
	if err != nil {
		return 0, fmt.Errorf("count unarchived top-level sessions: %w", err)
	}
	if total <= 0 {
		return 0, nil
	}
	return uint32(total), nil
}

// ListSessions 按 updated_unix_ms 降序、created_unix_ms 降序分页列举顶层受管会话。
// 当 workspaceRoot 非空时仅筛选对应工作区下的会话；默认不包含 SubSession（等价于 ListSessionsFiltered）。
func (s *SQLiteStore) ListSessions(ctx context.Context, workspaceRoot string, limit, offset uint32) ([]*contracts.SessionRecord, uint32, error) {
	return s.ListSessionsFiltered(ctx, contracts.ListSessionsFilter{
		WorkspaceRoot: workspaceRoot,
		Limit:         limit,
		Offset:        offset,
	})
}

// ListSessionsFiltered 按多维度过滤条件分页列举受管会话并返回匹配总行数。
// 当 ParentSessionID 非空时返回该父会话派生的子会话；否则若 IncludeSubsessions 为 false，仅返回顶层会话。
func (s *SQLiteStore) ListSessionsFiltered(ctx context.Context, filter contracts.ListSessionsFilter) ([]*contracts.SessionRecord, uint32, error) {
	var (
		clauses []string
		args    []any
	)

	if query := strings.ToLower(strings.TrimSpace(filter.Query)); query != "" {
		clauses = append(clauses, `(verdor_contains_fold(title, ?) OR EXISTS (
			SELECT 1 FROM session_tag_bindings b JOIN session_tag_definitions d ON d.tag_id=b.tag_id
			WHERE b.session_id=sessions.session_id AND verdor_contains_fold(d.name, ?)))`)
		args = append(args, query, query)
	}
	if ws := strings.TrimSpace(filter.WorkspaceRoot); ws != "" {
		clauses = append(clauses, `workspace_root = ?`)
		args = append(args, ws)
	}
	if pid := strings.TrimSpace(filter.ProjectID); pid != "" {
		clauses = append(clauses, `project_id = ?`)
		args = append(args, pid)
	}
	if parentID := strings.TrimSpace(filter.ParentSessionID); parentID != "" {
		clauses = append(clauses, `parent_session_id = ?`)
		args = append(args, parentID)
	} else if !filter.IncludeSubsessions {
		clauses = append(clauses, `subsession_depth = 0 AND parent_session_id = ''`)
	}

	order := ` ORDER BY updated_unix_ms DESC, created_unix_ms DESC, session_id ASC`
	switch filter.ArchiveFilter {
	case corev1.SessionArchiveFilter_SESSION_ARCHIVE_FILTER_ONLY:
		clauses = append(clauses, `archived_unix_ms > 0`)
		order = ` ORDER BY archived_unix_ms DESC, session_id ASC`
	case corev1.SessionArchiveFilter_SESSION_ARCHIVE_FILTER_INCLUDE:
		// 合并检索仍按最近活动时间排序。
	default:
		clauses = append(clauses, `archived_unix_ms = 0`)
		// 未归档常规分页时将已置顶、运行中及存在待审批的会话稳定排在首页前段，
		// 避免前端按页懒加载（如每页 50 条）时遗漏早期置顶或后台活跃对话。
		order = ` ORDER BY CASE` +
			` WHEN pinned != 0 THEN 0` +
			` WHEN active_turn_id != '' OR turn_status = 1 OR EXISTS (` +
			`SELECT 1 FROM approvals a WHERE a.session_id = sessions.session_id AND a.status = 'pending'` +
			`) THEN 1` +
			` ELSE 2 END ASC, updated_unix_ms DESC, created_unix_ms DESC, session_id ASC`
	}
	whereSQL := ""
	if len(clauses) > 0 {
		whereSQL = " WHERE " + strings.Join(clauses, " AND ")
	}

	countSQL := `SELECT COUNT(*) FROM sessions` + whereSQL
	listSQL := selectSessionColumns + ` FROM sessions` + whereSQL + order

	// 计数、分页和标签补全共享同一视图，避免并发归档导致总数与列表错位。
	tx, err := s.readPool().BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, 0, err
	}
	defer tx.Rollback()
	var total int64
	if err := tx.QueryRowContext(ctx, countSQL, args...).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count sessions: %w", err)
	}

	queryArgs := append([]any(nil), args...)
	if filter.Limit > 0 {
		listSQL += ` LIMIT ? OFFSET ?`
		queryArgs = append(queryArgs, filter.Limit, filter.Offset)
	} else if filter.Offset > 0 {
		listSQL += ` LIMIT -1 OFFSET ?`
		queryArgs = append(queryArgs, filter.Offset)
	}

	rows, err := tx.QueryContext(ctx, listSQL, queryArgs...)
	if err != nil {
		return nil, 0, fmt.Errorf("list sessions: %w", err)
	}

	var out []*contracts.SessionRecord
	for rows.Next() {
		rec, err := scanSessionRecord(rows)
		if err != nil {
			_ = rows.Close()
			return nil, 0, err
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, 0, fmt.Errorf("iterate sessions: %w", err)
	}
	_ = rows.Close()
	if err := hydrateSessionsExtras(ctx, tx, out); err != nil {
		return nil, 0, err
	}
	return out, uint32(total), nil
}

// ListSessionsWithActiveTurn 精准检索库内未归档且仍残留非空 active_turn_id 的会话记录（含子会话），
// 供持有排他锁的常驻守护进程启动阶段立即收敛上次退出遗留的陈旧运行态（BUG 0181）；
// 严格排除 archived_unix_ms > 0 的已归档会话，避免推高 latest_seq 破坏归档快照 FrozenLatestSeq 校验。
func (s *SQLiteStore) ListSessionsWithActiveTurn(ctx context.Context) ([]*contracts.SessionRecord, error) {
	rows, err := s.readPool().QueryContext(
		ctx,
		selectSessionColumns+` FROM sessions WHERE active_turn_id != '' AND archived_unix_ms = 0 ORDER BY updated_unix_ms DESC, session_id ASC`,
	)
	if err != nil {
		return nil, fmt.Errorf("list sessions with active turn: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []*contracts.SessionRecord
	for rows.Next() {
		rec, err := scanSessionRecord(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate sessions with active turn: %w", err)
	}
	return out, nil
}

// UpdateSessionBasicMetadata 按局部补丁更新会话的 title、pinned、last_read_seq 或项目绑定字段；
// 会话 ID 为空返回 [contracts.ErrInvalidArgument]，目标不存在返回 [contracts.ErrNotFound]。
func (s *SQLiteStore) UpdateSessionBasicMetadata(ctx context.Context, sessionID string, upd contracts.SessionBasicMetadataUpdate) error {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}

	var (
		sets            []string
		args            []any
		contentModified bool
	)
	titleSource := upd.EffectiveTitleSource()
	if upd.Title != nil {
		sets = append(sets, `title = ?`, `title_source = ?`, `title_is_preview = 0`)
		args = append(args, strings.TrimSpace(*upd.Title), titleSource)
		contentModified = true
	}
	if upd.Pinned != nil {
		pinnedInt := 0
		if *upd.Pinned {
			pinnedInt = 1
		}
		sets = append(sets, `pinned = ?`)
		args = append(args, pinnedInt)
	}
	if upd.UserRenamed != nil {
		renamedInt := 0
		if *upd.UserRenamed {
			renamedInt = 1
		}
		sets = append(sets, `user_renamed = ?`)
		args = append(args, renamedInt)
	}
	if upd.LastReadSeq != nil {
		sets = append(sets, `last_read_seq = ?`)
		args = append(args, int64(*upd.LastReadSeq))
	}
	if upd.ProjectID != nil {
		s.bindingMu.Lock()
		defer s.bindingMu.Unlock()
		sets = append(sets, `project_id = ?`)
		args = append(args, strings.TrimSpace(*upd.ProjectID))
		contentModified = true
	}
	if upd.WorkspaceRoot != nil {
		sets = append(sets, `workspace_root = ?`)
		args = append(args, strings.TrimSpace(*upd.WorkspaceRoot))
		contentModified = true
	}
	if upd.EffectiveCWD != nil {
		sets = append(sets, `effective_cwd = ?`)
		args = append(args, strings.TrimSpace(*upd.EffectiveCWD))
		contentModified = true
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	if len(sets) == 0 {
		var exists int
		if err := s.sqlDB.QueryRowContext(ctx, `SELECT 1 FROM sessions WHERE session_id = ?`, sid).Scan(&exists); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return fmt.Errorf("%w: session %q", contracts.ErrNotFound, sid)
			}
			return fmt.Errorf("check session %q: %w", sid, err)
		}
		return nil
	}

	updated := upd.UpdatedUnixMs
	if updated == 0 && contentModified {
		updated = time.Now().UnixMilli()
	}
	if updated > 0 {
		sets = append(sets, `updated_unix_ms = ?`)
		args = append(args, updated)
	}
	args = append(args, sid)

	where := ` WHERE session_id = ?`
	autoTitle := upd.Title != nil && titleSource.IsAutomatic()
	if autoTitle {
		if titleSource == contracts.SessionTitleSourceBamboo {
			// 平台自动标题优先：允许在用户未手工改名时替换默认预览或外部引擎先到的标题。
			where += ` AND user_renamed = 0 AND title_source IN (0, 1) AND (title = ? OR title_is_preview = 1)`
		} else {
			where += ` AND user_renamed = 0 AND title_source = 0 AND title = ?`
		}
		args = append(args, upd.ExpectedTitle)
	}
	res, err := s.sqlDB.ExecContext(ctx, `UPDATE sessions SET `+strings.Join(sets, ", ")+where, args...)
	if err != nil {
		return fmt.Errorf("update session basic metadata %q: %w", sid, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		if autoTitle {
			return fmt.Errorf("%w: session %q no longer eligible for automatic title", contracts.ErrPreconditionFailed, sid)
		}
		return fmt.Errorf("%w: session %q", contracts.ErrNotFound, sid)
	}
	return nil
}

// UpdateSessionMeta 更新运行时元数据；标题、来源和手工改名锁由 UpdateSessionBasicMetadata 独占，避免旧快照回写。
// 当 rec 为 nil 或 SessionID 为空时返回 [contracts.ErrInvalidArgument]；目标不存在时返回 [contracts.ErrNotFound]。
func (s *SQLiteStore) UpdateSessionMeta(ctx context.Context, rec *contracts.SessionRecord) error {
	if rec == nil || strings.TrimSpace(rec.SessionID) == "" {
		return fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}

	if strings.TrimSpace(rec.ProjectID) != "" {
		s.bindingMu.Lock()
		defer s.bindingMu.Unlock()
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	capsJSON, err := marshalCapabilities(rec.HarnessCapabilities)
	if err != nil {
		return err
	}
	configOptsJSON, err := marshalConfigOptions(rec.ConfigOptions)
	if err != nil {
		return err
	}
	updated := rec.UpdatedUnixMs
	if updated == 0 {
		updated = time.Now().UnixMilli()
	}
	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin update session meta tx %q: %w", rec.SessionID, err)
	}
	defer func() { _ = tx.Rollback() }()

	res, err := tx.ExecContext(ctx, `
UPDATE sessions SET
	project_id = CASE WHEN ? != '' THEN ? ELSE project_id END,
	subsession_state = CASE WHEN ? != '' THEN ? ELSE subsession_state END,
	effective_cwd = ?,
	worktree_path = ?,
	worktree_branch = ?,
	harness_capabilities_json = ?,
	config_options_json = ?,
	external_session_id = ?,
	model_provider = ?,
	model_id = ?,
	active_turn_id = ?,
	turn_status = ?,
	undo_count = ?,
	usage_input_tokens = ?,
	usage_output_tokens = ?,
	usage_cache_read_tokens = ?,
	usage_cache_write_tokens = ?,
	usage_thought_tokens = ?,
	usage_cost_usd = ?,
	updated_unix_ms = ?
WHERE session_id = ?`,
		strings.TrimSpace(rec.ProjectID),
		strings.TrimSpace(rec.ProjectID),
		strings.TrimSpace(rec.SubSessionState),
		strings.TrimSpace(rec.SubSessionState),
		rec.EffectiveCWD,
		rec.WorktreePath,
		rec.WorktreeBranch,
		capsJSON,
		configOptsJSON,
		rec.ExternalSessionID,
		rec.ModelProvider,
		rec.ModelID,
		rec.ActiveTurnID,
		int32(rec.TurnStatus),
		int64(rec.UndoCount),
		int64(rec.Usage.InputTokens),
		int64(rec.Usage.OutputTokens),
		int64(rec.Usage.CacheReadTokens),
		int64(rec.Usage.CacheWriteTokens),
		int64(rec.Usage.ThoughtTokens),
		rec.Usage.CostUSD,
		updated,
		rec.SessionID,
	)
	if err != nil {
		return fmt.Errorf("update session %q: %w", rec.SessionID, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return fmt.Errorf("%w: session %q", contracts.ErrNotFound, rec.SessionID)
	}

	var expectedSeg *uint64
	if rec.ActiveSegmentID > 0 {
		segID := rec.ActiveSegmentID
		expectedSeg = &segID
	}
	extID := rec.ExternalSessionID
	modelProv := rec.ModelProvider
	modelID := rec.ModelID
	if err := syncActiveSegmentFieldsTx(ctx, tx, rec.SessionID, expectedSeg, &extID, nil, &modelProv, &modelID, &configOptsJSON); err != nil {
		return err
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit update session meta tx %q: %w", rec.SessionID, err)
	}
	return nil
}

// UpdateSessionSubSessionState 更新指定子会话的运行态字段（如 running / waiting_approval / completed / failed / cancelled）。
// 当 sessionID 为空时返回 [contracts.ErrInvalidArgument]；目标不存在时返回 [contracts.ErrNotFound]。
func (s *SQLiteStore) UpdateSessionSubSessionState(ctx context.Context, sessionID, state string) error {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	res, err := s.sqlDB.ExecContext(
		ctx,
		`UPDATE sessions SET subsession_state = ?, updated_unix_ms = ? WHERE session_id = ?`,
		strings.TrimSpace(state),
		time.Now().UnixMilli(),
		sid,
	)
	if err != nil {
		return fmt.Errorf("update subsession state %q: %w", sid, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return fmt.Errorf("%w: session %q", contracts.ErrNotFound, sid)
	}
	return nil
}

// ListChildSessions 按 created_unix_ms 降序列举指定父会话派生的全部子会话。
// 当 parentSessionID 为空时返回 [contracts.ErrInvalidArgument]。
func (s *SQLiteStore) ListChildSessions(ctx context.Context, parentSessionID string) ([]*contracts.SessionRecord, error) {
	pid := strings.TrimSpace(parentSessionID)
	if pid == "" {
		return nil, fmt.Errorf("%w: parent_session_id is required", contracts.ErrInvalidArgument)
	}

	tx, err := s.readPool().BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, fmt.Errorf("begin list child sessions read tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	rows, err := tx.QueryContext(
		ctx,
		selectSessionColumns+` FROM sessions WHERE parent_session_id = ? ORDER BY created_unix_ms DESC`,
		pid,
	)
	if err != nil {
		return nil, fmt.Errorf("list child sessions: %w", err)
	}

	var out []*contracts.SessionRecord
	for rows.Next() {
		rec, scanErr := scanSessionRecord(rows)
		if scanErr != nil {
			_ = rows.Close()
			return nil, scanErr
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, fmt.Errorf("iterate child sessions: %w", err)
	}
	_ = rows.Close()

	if err := hydrateSessionsExtras(ctx, tx, out); err != nil {
		return nil, err
	}
	return out, nil
}

// ListAttentionManagedSessions 按 created_unix_ms 降序列举由 hostSessionID 承载注意力的全部托管会话：
// 包括其直属 SubSession（parent_session_id = hostSessionID）及尚处于首轮 AI_MANAGED 期的派生 NewSession。
func (s *SQLiteStore) ListAttentionManagedSessions(ctx context.Context, hostSessionID string) ([]*contracts.SessionRecord, error) {
	hid := strings.TrimSpace(hostSessionID)
	if hid == "" {
		return nil, fmt.Errorf("%w: host_session_id is required", contracts.ErrInvalidArgument)
	}

	tx, err := s.readPool().BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, fmt.Errorf("begin list attention managed sessions read tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	rows, err := tx.QueryContext(
		ctx,
		selectSessionColumns+` FROM sessions WHERE parent_session_id = ? OR (spawned_by_session_id = ? AND control_mode = 1) ORDER BY created_unix_ms DESC`,
		hid,
		hid,
	)
	if err != nil {
		return nil, fmt.Errorf("list attention managed sessions: %w", err)
	}

	var out []*contracts.SessionRecord
	for rows.Next() {
		rec, scanErr := scanSessionRecord(rows)
		if scanErr != nil {
			_ = rows.Close()
			return nil, scanErr
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, fmt.Errorf("iterate attention managed sessions: %w", err)
	}
	_ = rows.Close()

	if err := hydrateSessionsExtras(ctx, tx, out); err != nil {
		return nil, err
	}
	return out, nil
}

// CountActiveChildSessions 统计指定父会话下处于活跃运行态（running 或 waiting_approval）的子会话数量。
// 当 parentSessionID 为空时返回 [contracts.ErrInvalidArgument]。
func (s *SQLiteStore) CountActiveChildSessions(ctx context.Context, parentSessionID string) (uint32, error) {
	pid := strings.TrimSpace(parentSessionID)
	if pid == "" {
		return 0, fmt.Errorf("%w: parent_session_id is required", contracts.ErrInvalidArgument)
	}

	var count int64
	if err := s.readPool().QueryRowContext(
		ctx,
		`SELECT COUNT(*) FROM sessions WHERE parent_session_id = ? AND subsession_state IN (?, ?)`,
		pid,
		contracts.SubSessionStateRunning,
		contracts.SubSessionStateWaitingApproval,
	).Scan(&count); err != nil {
		return 0, fmt.Errorf("count active child sessions: %w", err)
	}
	return uint32(count), nil
}

// WithStableSessionBindings 冻结会话归属，不占用写事务，允许回调读写挂载记录。
func (s *SQLiteStore) WithStableSessionBindings(fn func() error) error {
	s.bindingMu.RLock()
	defer s.bindingMu.RUnlock()
	return fn()
}

// ListSessionsByProject 按 updated_unix_ms 降序、created_unix_ms 降序分页列举绑定指定虚拟项目的受管会话。
// 当 projectID 为空时返回 [contracts.ErrInvalidArgument]。
func (s *SQLiteStore) ListSessionsByProject(ctx context.Context, projectID string, limit, offset uint32) ([]*contracts.SessionRecord, uint32, error) {
	pid := strings.TrimSpace(projectID)
	if pid == "" {
		return nil, 0, fmt.Errorf("%w: project_id is required", contracts.ErrInvalidArgument)
	}

	tx, err := s.readPool().BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, 0, fmt.Errorf("begin list sessions by project read tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var total int64
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM sessions WHERE project_id = ?`, pid).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count sessions by project: %w", err)
	}

	listSQL := selectSessionColumns + ` FROM sessions WHERE project_id = ? ORDER BY updated_unix_ms DESC, created_unix_ms DESC`
	queryArgs := []any{pid}
	if limit > 0 {
		listSQL += ` LIMIT ? OFFSET ?`
		queryArgs = append(queryArgs, limit, offset)
	} else if offset > 0 {
		listSQL += ` LIMIT -1 OFFSET ?`
		queryArgs = append(queryArgs, offset)
	}

	rows, err := tx.QueryContext(ctx, listSQL, queryArgs...)
	if err != nil {
		return nil, 0, fmt.Errorf("list sessions by project: %w", err)
	}

	var out []*contracts.SessionRecord
	for rows.Next() {
		rec, scanErr := scanSessionRecord(rows)
		if scanErr != nil {
			_ = rows.Close()
			return nil, 0, scanErr
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, 0, fmt.Errorf("iterate sessions by project: %w", err)
	}
	_ = rows.Close()

	if err := hydrateSessionsExtras(ctx, tx, out); err != nil {
		return nil, 0, err
	}
	return out, uint32(total), nil
}

// DeleteSession 删除指定会话，并借助 SQLite 外键级联清理关联的消息、事件与审批记录。
// 当 sessionID 为空时返回 [contracts.ErrInvalidArgument]，目标不存在时返回 [contracts.ErrNotFound]。
func (s *SQLiteStore) DeleteSession(ctx context.Context, sessionID string) error {
	if strings.TrimSpace(sessionID) == "" {
		return fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}

	s.bindingMu.Lock()
	defer s.bindingMu.Unlock()
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	res, err := s.sqlDB.ExecContext(ctx, `DELETE FROM sessions WHERE session_id = ?`, sessionID)
	if err != nil {
		return fmt.Errorf("delete session %q: %w", sessionID, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return fmt.Errorf("%w: session %q", contracts.ErrNotFound, sessionID)
	}
	return nil
}

// ==============================
// 私有会话查询、行扫描与能力序列化
// ==============================

const selectSessionColumns = `SELECT
	session_id, project_id, workspace_id, parent_session_id, forked_from_session_id, subsession_depth, subsession_state, spawn_purpose,
	control_mode, control_updated_unix_ms, takeover_start_seq, spawned_by_session_id, handover_to_user,
	title, workspace_root, effective_cwd, worktree_path, worktree_branch,
	harness_kind, provider_id, account_id, harness_capabilities_json, config_options_json, external_session_id,
	instruction_source, instruction_path, instruction_content, instruction_sha256, instruction_byte_size,
	model_provider, model_id, latest_seq, active_turn_id, turn_status, undo_count, redo_count, redo_stack_json,
	usage_input_tokens, usage_output_tokens, usage_cache_read_tokens, usage_cache_write_tokens, usage_thought_tokens, usage_cost_usd,
	last_read_seq, pinned, user_renamed, title_source, title_is_preview, compacted_through_seq, compaction_summary, auto_tag_state,
	created_unix_ms, updated_unix_ms, archived_unix_ms,
	(SELECT worktree_state FROM session_archive_snapshots a WHERE a.session_id=sessions.session_id),
	edit_diff_additions, edit_diff_deletions, edit_diff_files, edit_diff_updated_unix_ms`

// capabilitiesJSON 定义持久化在 sessions.harness_capabilities_json 列中的扁平 JSON 架构。
type capabilitiesJSON struct {
	SupportsSteer                bool `json:"supports_steer"`                 // 支持运行中引导指令
	SupportsFollowUp             bool `json:"supports_follow_up"`             // 支持回合追问排队
	SupportsApprovalRewrite      bool `json:"supports_approval_rewrite"`      // 支持审批时改写工具输入参数
	SupportsCheckpointUndo       bool `json:"supports_checkpoint_undo"`       // 支持检查点回退撤销
	UsesCoreModelCatalog         bool `json:"uses_core_model_catalog"`        // 使用核心模型目录配置
	SupportsSessionResume        bool `json:"supports_session_resume"`        // 支持按外部会话 ID 恢复续接
	SupportsStreaming            bool `json:"supports_streaming"`             // 支持增量流式输出
	SupportsToolApproval         bool `json:"supports_tool_approval"`         // 支持人工介入工具调用审批
	SupportsSkillIsolation       bool `json:"supports_skill_isolation"`       // 支持隔离外部引擎自带全局 Skill
	SupportsMcpOverride          bool `json:"supports_mcp_override"`          // 支持通过 ACP McpServers 接管 MCP
	SupportsSessionFork          bool `json:"supports_session_fork"`          // 支持从历史消息节点分叉新会话
	SupportsQueueControl         bool `json:"supports_queue_control"`         // 支持运行时待发队列清空与同步
	SupportsStructuredUIPrompt        bool `json:"supports_structured_ui_prompt"`                 // 支持非二元结构化交互提示
	SupportsConversationRollback      bool `json:"supports_conversation_rollback"`                // 支持零上下文丢失原位对话回退（design/0040）
	DaemonFollowUp                    bool `json:"daemon_follow_up,omitempty"`                    // 由 SessionActor 托管排队追问（design/0054）
	SupportsCrossProviderContinuation bool  `json:"supports_cross_provider_continuation,omitempty"` // 允许作为跨渠道接续目标（design/0050）
	SupportsNativeModelSwitch         bool  `json:"supports_native_model_switch,omitempty"`         // 支持同渠道同接收方保留上下文热切模型（design/0050）
	SteerCapability                   int32 `json:"steer_capability,omitempty"`                     // 4 级运行中同轮插入能力分级（BUG 0096 / design/0054）
	PromptImageCapability             int32 `json:"prompt_image_capability,omitempty"`              // 3 态内联图片 Prompt 块能力（BUG 0206）
}

func querySessionRow(ctx context.Context, q queryRower, sessionID string) (*contracts.SessionRecord, error) {
	row := q.QueryRowContext(ctx, selectSessionColumns+` FROM sessions WHERE session_id = ?`, sessionID)
	rec, err := scanSessionRecord(row)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("%w: session %q", contracts.ErrNotFound, sessionID)
		}
		return nil, err
	}
	return rec, nil
}

func scanSessionRecord(s rowScanner) (*contracts.SessionRecord, error) {
	var archiveState sql.NullInt32
	var (
		rec              contracts.SessionRecord
		subDepth         int64
		controlModeDB    int32
		takeoverStartSeq int64
		handoverInt      int64
		harnessKind      int32
		capsJSON         string
		configOptsJSON   string
		instSource       int32
		instByteSize     int64
		latestSeq        int64
		turnStatus       int32
		undoCount        int64
		redoCount        int64
		redoStackJSON    string
		usageIn          int64
		usageOut         int64
		usageCacheRead   int64
		usageCacheWrite  int64
		usageThought     int64
		lastReadSeq         int64
		pinnedInt           int64
		userRenamedInt      int64
		titleIsPreviewInt   int64
		compactedThroughSeq int64
		editDiffAdditions   int64
		editDiffDeletions   int64
		editDiffFiles       int64
		editDiffUpdatedMs   int64
	)
	err := s.Scan(
		&rec.SessionID, &rec.ProjectID, &rec.WorkspaceID, &rec.ParentSessionID, &rec.ForkedFromSessionID, &subDepth, &rec.SubSessionState, &rec.SpawnPurpose,
		&controlModeDB, &rec.ControlUpdatedUnixMs, &takeoverStartSeq, &rec.SpawnedBySessionID, &handoverInt,
		&rec.Title, &rec.WorkspaceRoot, &rec.EffectiveCWD, &rec.WorktreePath, &rec.WorktreeBranch,
		&harnessKind, &rec.ProviderID, &rec.AccountID, &capsJSON, &configOptsJSON, &rec.ExternalSessionID,
		&instSource, &rec.Instruction.Path, &rec.Instruction.Content, &rec.Instruction.SHA256, &instByteSize,
		&rec.ModelProvider, &rec.ModelID, &latestSeq, &rec.ActiveTurnID, &turnStatus, &undoCount, &redoCount, &redoStackJSON,
		&usageIn, &usageOut, &usageCacheRead, &usageCacheWrite, &usageThought, &rec.Usage.CostUSD,
		&lastReadSeq, &pinnedInt, &userRenamedInt, &rec.TitleSource, &titleIsPreviewInt, &compactedThroughSeq, &rec.CompactionSummary, &rec.AutoTagState,
		&rec.CreatedUnixMs, &rec.UpdatedUnixMs, &rec.ArchivedUnixMs, &archiveState,
		&editDiffAdditions, &editDiffDeletions, &editDiffFiles, &editDiffUpdatedMs,
	)
	if err != nil {
		return nil, err
	}
	rec.SubSessionDepth = uint32(subDepth)
	rec.ControlMode = contracts.SessionControlModeFromDB(controlModeDB)
	if takeoverStartSeq > 0 {
		rec.TakeoverStartSeq = uint64(takeoverStartSeq)
	}
	rec.HandoverToUser = handoverInt != 0
	rec.HarnessKind = corev1.HarnessKind(harnessKind)
	rec.ProviderID = contracts.ResolveEffectiveProviderID(rec.ProviderID, rec.HarnessKind)
	rec.AccountID = contracts.NormalizeAccountID(rec.AccountID)
	rec.Instruction.Source = corev1.InstructionSource(instSource)
	rec.Instruction.ByteSize = uint64(instByteSize)
	rec.LatestSeq = uint64(latestSeq)
	rec.TurnStatus = corev1.TurnStatus(turnStatus)
	rec.UndoCount = uint32(undoCount)
	if redoCount > 0 {
		rec.RedoCount = uint32(redoCount)
	}
	rec.HasArchiveSnapshot = archiveState.Valid
	rec.ArchiveWorktreeState = corev1.ArchiveWorktreeState(archiveState.Int32)
	rec.RedoStackJSON = redoStackJSON
	rec.Usage.InputTokens = uint64(usageIn)
	rec.Usage.OutputTokens = uint64(usageOut)
	rec.Usage.CacheReadTokens = uint64(usageCacheRead)
	rec.Usage.CacheWriteTokens = uint64(usageCacheWrite)
	rec.Usage.ThoughtTokens = uint64(usageThought)
	if lastReadSeq > 0 {
		rec.LastReadSeq = uint64(lastReadSeq)
	}
	rec.Pinned = pinnedInt != 0
	rec.UserRenamed = userRenamedInt != 0
	rec.TitleIsPreview = titleIsPreviewInt != 0
	if compactedThroughSeq > 0 {
		rec.CompactedThroughSeq = uint64(compactedThroughSeq)
	}
	if editDiffAdditions > 0 {
		rec.EditDiffAdditions = uint32(editDiffAdditions)
	}
	if editDiffDeletions > 0 {
		rec.EditDiffDeletions = uint32(editDiffDeletions)
	}
	if editDiffFiles > 0 {
		rec.EditDiffFiles = uint32(editDiffFiles)
	}
	if editDiffUpdatedMs > 0 {
		rec.EditDiffUpdatedUnixMs = editDiffUpdatedMs
	}

	caps, err := unmarshalCapabilities(capsJSON)
	if err != nil {
		return nil, err
	}
	rec.HarnessCapabilities = caps

	configOpts, err := unmarshalConfigOptions(configOptsJSON)
	if err != nil {
		return nil, err
	}
	rec.ConfigOptions = configOpts
	return &rec, nil
}

func marshalCapabilities(caps *corev1.HarnessCapabilities) (string, error) {
	if caps == nil {
		return "{}", nil
	}
	raw, err := json.Marshal(capabilitiesJSON{
		SupportsSteer:                caps.GetSupportsSteer(),
		SupportsFollowUp:             caps.GetSupportsFollowUp(),
		SupportsApprovalRewrite:      caps.GetSupportsApprovalRewrite(),
		SupportsCheckpointUndo:       caps.GetSupportsCheckpointUndo(),
		UsesCoreModelCatalog:         caps.GetUsesCoreModelCatalog(),
		SupportsSessionResume:        caps.GetSupportsSessionResume(),
		SupportsStreaming:            caps.GetSupportsStreaming(),
		SupportsToolApproval:         caps.GetSupportsToolApproval(),
		SupportsSkillIsolation:       caps.GetSupportsSkillIsolation(),
		SupportsMcpOverride:          caps.GetSupportsMcpOverride(),
		SupportsSessionFork:          caps.GetSupportsSessionFork(),
		SupportsQueueControl:         caps.GetSupportsQueueControl(),
		SupportsStructuredUIPrompt:        caps.GetSupportsStructuredUiPrompt(),
		SupportsConversationRollback:      caps.GetSupportsConversationRollback(),
		DaemonFollowUp:                    caps.GetDaemonFollowUp(),
		SupportsCrossProviderContinuation: caps.GetSupportsCrossProviderContinuation(),
		SupportsNativeModelSwitch:         caps.GetSupportsNativeModelSwitch(),
		SteerCapability:                   int32(caps.GetSteerCapability()),
		PromptImageCapability:             int32(caps.GetPromptImageCapability()),
	})
	if err != nil {
		return "", fmt.Errorf("marshal harness capabilities: %w", err)
	}
	return string(raw), nil
}

func unmarshalCapabilities(raw string) (*corev1.HarnessCapabilities, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == "{}" || trimmed == "null" {
		return &corev1.HarnessCapabilities{}, nil
	}
	var c capabilitiesJSON
	if err := json.Unmarshal([]byte(trimmed), &c); err != nil {
		return nil, fmt.Errorf("unmarshal harness capabilities: %w", err)
	}
	steerCap := corev1.SteerCapability(c.SteerCapability)
	if steerCap == corev1.SteerCapability_STEER_CAPABILITY_UNSPECIFIED && c.SupportsSteer {
		steerCap = corev1.SteerCapability_STEER_CAPABILITY_NATIVE_STEER
	}
	return &corev1.HarnessCapabilities{
		SupportsSteer:                     c.SupportsSteer,
		SupportsFollowUp:                  c.SupportsFollowUp,
		SupportsApprovalRewrite:           c.SupportsApprovalRewrite,
		SupportsCheckpointUndo:            c.SupportsCheckpointUndo,
		UsesCoreModelCatalog:              c.UsesCoreModelCatalog,
		SupportsSessionResume:             c.SupportsSessionResume,
		SupportsStreaming:                 c.SupportsStreaming,
		SupportsToolApproval:              c.SupportsToolApproval,
		SupportsSkillIsolation:            c.SupportsSkillIsolation,
		SupportsMcpOverride:               c.SupportsMcpOverride,
		SupportsSessionFork:               c.SupportsSessionFork,
		SupportsQueueControl:              c.SupportsQueueControl,
		SupportsStructuredUiPrompt:        c.SupportsStructuredUIPrompt,
		SupportsConversationRollback:      c.SupportsConversationRollback,
		DaemonFollowUp:                    c.DaemonFollowUp,
		SupportsCrossProviderContinuation: c.SupportsCrossProviderContinuation,
		SupportsNativeModelSwitch:         c.SupportsNativeModelSwitch,
		SteerCapability:                   steerCap,
		PromptImageCapability:             corev1.PromptImageCapability(c.PromptImageCapability),
	}, nil
}

type configChoiceJSON struct {
	Value         string             `json:"value"`
	Label         string             `json:"label"`
	Description   string             `json:"description,omitempty"`
	Group         string             `json:"group,omitempty"`
	EffortChoices []configChoiceJSON `json:"effort_choices,omitempty"`
	DefaultEffort string             `json:"default_effort,omitempty"`
	EffortProbed  bool               `json:"effort_probed,omitempty"`
}

func configChoiceToJSON(ch *corev1.SessionConfigChoice, depth int) configChoiceJSON {
	dto := configChoiceJSON{
		Value:         ch.GetValue(),
		Label:         ch.GetLabel(),
		Description:   ch.GetDescription(),
		Group:         ch.GetGroup(),
		DefaultEffort: ch.GetDefaultEffort(),
		EffortProbed:  ch.GetEffortProbed(),
	}
	if depth < 1 && len(ch.GetEffortChoices()) > 0 {
		dto.EffortChoices = make([]configChoiceJSON, 0, len(ch.GetEffortChoices()))
		for _, ec := range ch.GetEffortChoices() {
			if ec == nil {
				continue
			}
			dto.EffortChoices = append(dto.EffortChoices, configChoiceToJSON(ec, depth+1))
		}
	}
	return dto
}

func configChoiceFromJSON(ch configChoiceJSON, depth int) *corev1.SessionConfigChoice {
	out := &corev1.SessionConfigChoice{
		Value:         ch.Value,
		Label:         ch.Label,
		Description:   ch.Description,
		Group:         ch.Group,
		DefaultEffort: ch.DefaultEffort,
		EffortProbed:  ch.EffortProbed,
	}
	if depth < 1 && len(ch.EffortChoices) > 0 {
		out.EffortChoices = make([]*corev1.SessionConfigChoice, 0, len(ch.EffortChoices))
		for _, ec := range ch.EffortChoices {
			out.EffortChoices = append(out.EffortChoices, configChoiceFromJSON(ec, depth+1))
		}
	}
	return out
}

type configOptionJSON struct {
	ID           string             `json:"id"`
	Name         string             `json:"name"`
	Description  string             `json:"description,omitempty"`
	Category     string             `json:"category,omitempty"`
	Kind         string             `json:"kind"`
	CurrentValue string             `json:"current_value,omitempty"`
	Choices      []configChoiceJSON `json:"choices,omitempty"`
	CurrentBool  bool               `json:"current_bool,omitempty"`
}

func marshalConfigOptions(opts []*corev1.SessionConfigOption) (string, error) {
	if len(opts) == 0 {
		return "[]", nil
	}
	items := make([]configOptionJSON, 0, len(opts))
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		dto := configOptionJSON{
			ID:           opt.GetId(),
			Name:         opt.GetName(),
			Description:  opt.GetDescription(),
			Category:     opt.GetCategory(),
			Kind:         opt.GetKind(),
			CurrentValue: opt.GetCurrentValue(),
			CurrentBool:  opt.GetCurrentBool(),
		}
		if len(opt.GetChoices()) > 0 {
			dto.Choices = make([]configChoiceJSON, 0, len(opt.GetChoices()))
			for _, ch := range opt.GetChoices() {
				if ch == nil {
					continue
				}
				dto.Choices = append(dto.Choices, configChoiceToJSON(ch, 0))
			}
		}
		items = append(items, dto)
	}
	raw, err := json.Marshal(items)
	if err != nil {
		return "", fmt.Errorf("marshal session config options: %w", err)
	}
	return string(raw), nil
}

func unmarshalConfigOptions(raw string) ([]*corev1.SessionConfigOption, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == "[]" || trimmed == "null" {
		return nil, nil
	}
	var items []configOptionJSON
	if err := json.Unmarshal([]byte(trimmed), &items); err != nil {
		return nil, fmt.Errorf("unmarshal session config options: %w", err)
	}
	out := make([]*corev1.SessionConfigOption, 0, len(items))
	for _, item := range items {
		opt := &corev1.SessionConfigOption{
			Id:           item.ID,
			Name:         item.Name,
			Description:  item.Description,
			Category:     item.Category,
			Kind:         item.Kind,
			CurrentValue: item.CurrentValue,
			CurrentBool:  item.CurrentBool,
		}
		if len(item.Choices) > 0 {
			opt.Choices = make([]*corev1.SessionConfigChoice, 0, len(item.Choices))
			for _, ch := range item.Choices {
				opt.Choices = append(opt.Choices, configChoiceFromJSON(ch, 0))
			}
		}
		out = append(out, opt)
	}
	return out, nil
}
