package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	bamboosqlite "github.com/bamboo-services/bamboo-base-go/plugins/database/adapter/sqlite/v2"
	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
	"google.golang.org/protobuf/proto"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

var _ contracts.Store = (*SQLiteStore)(nil)

const (
	defaultRecentEventLimit = 200
	dbFilePerm              = 0o600
	dbDirPerm               = 0o700
)

// SQLiteStore implements contracts.Store on top of bamboo-base's SQLite adapter.
// All write transactions are serialized through writeMu to eliminate SQLITE_BUSY
// contention and preserve strict per-session monotonic seq ordering.
type SQLiteStore struct {
	path    string
	gormDB  *gorm.DB
	sqlDB   *sql.DB
	writeMu sync.Mutex
}

// Open opens or initializes the SQLite database at dbPath (typically ~/.zephyr/daemon/database.sqlite3).
// It never deletes or recreates a corrupted or read-only database.
func Open(dbPath string) (*SQLiteStore, error) {
	trimmed := strings.TrimSpace(dbPath)
	if trimmed == "" {
		return nil, fmt.Errorf("%w: database path cannot be empty", contracts.ErrInvalidArgument)
	}

	isMemory := trimmed == ":memory:" || strings.HasPrefix(trimmed, "file::memory:")
	if !isMemory {
		if err := prepareDatabaseFile(trimmed); err != nil {
			return nil, err
		}
	}

	adapter := bamboosqlite.New(trimmed)
	dialector, adpErr := adapter.Open()
	if adpErr != nil {
		return nil, fmt.Errorf("open bamboo sqlite adapter: %w", adpErr)
	}

	gormDB, err := gorm.Open(dialector, &gorm.Config{
		Logger: logger.Default.LogMode(logger.Silent),
	})
	if err != nil {
		return nil, fmt.Errorf("gorm open sqlite %s: %w", trimmed, err)
	}

	sqlDB, err := gormDB.DB()
	if err != nil {
		return nil, fmt.Errorf("acquire underlying sql.DB: %w", err)
	}

	// Single connection guarantees per-connection PRAGMAs (foreign_keys, busy_timeout)
	// remain active on every query and eliminates cross-connection write lock races.
	sqlDB.SetMaxOpenConns(1)
	sqlDB.SetMaxIdleConns(1)
	sqlDB.SetConnMaxLifetime(0)

	store := &SQLiteStore{
		path:   trimmed,
		gormDB: gormDB,
		sqlDB:  sqlDB,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := store.configurePragmas(ctx, isMemory); err != nil {
		_ = sqlDB.Close()
		return nil, err
	}
	if err := store.quickCheck(ctx); err != nil {
		_ = sqlDB.Close()
		return nil, err
	}
	if err := runMigrations(ctx, sqlDB); err != nil {
		_ = sqlDB.Close()
		return nil, err
	}

	if !isMemory {
		protectCompanionFiles(trimmed)
	}

	return store, nil
}

func prepareDatabaseFile(dbPath string) error {
	dir := filepath.Dir(dbPath)
	if info, err := os.Lstat(dir); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			if mkErr := os.MkdirAll(dir, dbDirPerm); mkErr != nil {
				return fmt.Errorf("create database parent dir %s: %w", dir, mkErr)
			}
			_ = os.Chmod(dir, dbDirPerm)
		} else {
			return fmt.Errorf("stat database parent dir %s: %w", dir, err)
		}
	} else {
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: database parent dir %s must not be a symlink", contracts.ErrConfigInvalid, dir)
		}
		if !info.IsDir() {
			return fmt.Errorf("%w: database parent path %s is not a directory", contracts.ErrConfigInvalid, dir)
		}
	}

	info, err := os.Lstat(dbPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			// Pre-create with strict 0600 permissions so the SQLite file is never world-readable.
			f, cErr := os.OpenFile(dbPath, os.O_CREATE|os.O_EXCL|os.O_RDWR, dbFilePerm)
			if cErr != nil {
				return fmt.Errorf("create database file %s: %w", dbPath, cErr)
			}
			_ = f.Close()
			return nil
		}
		return fmt.Errorf("stat database file %s: %w", dbPath, err)
	}

	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%w: database file %s must not be a symlink", contracts.ErrConfigInvalid, dbPath)
	}
	if info.IsDir() {
		return fmt.Errorf("%w: database path %s is a directory", contracts.ErrConfigInvalid, dbPath)
	}
	return nil
}

func protectCompanionFiles(dbPath string) {
	for _, p := range []string{dbPath, dbPath + "-wal", dbPath + "-shm"} {
		if info, err := os.Lstat(p); err == nil && info.Mode().IsRegular() {
			if info.Mode().Perm()&0o077 != 0 {
				_ = os.Chmod(p, dbFilePerm)
			}
		}
	}
}

func (s *SQLiteStore) configurePragmas(ctx context.Context, isMemory bool) error {
	if _, err := s.sqlDB.ExecContext(ctx, `PRAGMA foreign_keys = ON;`); err != nil {
		return fmt.Errorf("enable sqlite foreign_keys: %w", err)
	}
	if _, err := s.sqlDB.ExecContext(ctx, `PRAGMA busy_timeout = 5000;`); err != nil {
		return fmt.Errorf("set sqlite busy_timeout: %w", err)
	}
	if !isMemory {
		var mode string
		if err := s.sqlDB.QueryRowContext(ctx, `PRAGMA journal_mode = WAL;`).Scan(&mode); err != nil {
			return fmt.Errorf("enable sqlite WAL mode: %w", err)
		}
		if strings.ToLower(strings.TrimSpace(mode)) != "wal" {
			return fmt.Errorf("sqlite journal_mode returned %q, expected wal", mode)
		}
	}
	if _, err := s.sqlDB.ExecContext(ctx, `PRAGMA synchronous = NORMAL;`); err != nil {
		return fmt.Errorf("set sqlite synchronous mode: %w", err)
	}
	return nil
}

func (s *SQLiteStore) quickCheck(ctx context.Context) error {
	rows, err := s.sqlDB.QueryContext(ctx, `PRAGMA quick_check;`)
	if err != nil {
		return fmt.Errorf("sqlite quick_check failed: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var issues []string
	for rows.Next() {
		var res string
		if err := rows.Scan(&res); err != nil {
			return fmt.Errorf("scan quick_check result: %w", err)
		}
		if strings.ToLower(strings.TrimSpace(res)) != "ok" {
			issues = append(issues, res)
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate quick_check rows: %w", err)
	}
	if len(issues) > 0 {
		return fmt.Errorf("sqlite quick_check reported corruption: %s", strings.Join(issues, "; "))
	}
	return nil
}

// IntegrityCheck executes PRAGMA quick_check and PRAGMA integrity_check.
func (s *SQLiteStore) IntegrityCheck(ctx context.Context) error {
	if err := s.quickCheck(ctx); err != nil {
		return err
	}
	rows, err := s.sqlDB.QueryContext(ctx, `PRAGMA integrity_check;`)
	if err != nil {
		return fmt.Errorf("sqlite integrity_check failed: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var issues []string
	for rows.Next() {
		var res string
		if err := rows.Scan(&res); err != nil {
			return fmt.Errorf("scan integrity_check result: %w", err)
		}
		if strings.ToLower(strings.TrimSpace(res)) != "ok" {
			issues = append(issues, res)
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate integrity_check rows: %w", err)
	}
	if len(issues) > 0 {
		return fmt.Errorf("sqlite integrity_check reported corruption: %s", strings.Join(issues, "; "))
	}
	return nil
}

// Close closes the underlying SQLite connection.
func (s *SQLiteStore) Close() error {
	if s.sqlDB == nil {
		return nil
	}
	return s.sqlDB.Close()
}

// CreateSession persists a newly created session record.
func (s *SQLiteStore) CreateSession(ctx context.Context, rec *contracts.SessionRecord) error {
	if rec == nil || strings.TrimSpace(rec.SessionID) == "" || strings.TrimSpace(rec.WorkspaceRoot) == "" {
		return fmt.Errorf("%w: session_id and workspace_root are required", contracts.ErrInvalidArgument)
	}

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

	_, err = s.sqlDB.ExecContext(ctx, `
INSERT INTO sessions (
	session_id, title, workspace_root, effective_cwd, worktree_path, worktree_branch,
	harness_kind, harness_capabilities_json, external_session_id,
	instruction_source, instruction_path, instruction_content, instruction_sha256, instruction_byte_size,
	model_provider, model_id, latest_seq, active_turn_id, turn_status, undo_count,
	usage_input_tokens, usage_output_tokens, usage_cache_read_tokens, usage_cache_write_tokens, usage_cost_usd,
	created_unix_ms, updated_unix_ms
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		rec.SessionID, rec.Title, rec.WorkspaceRoot, effectiveCWD, rec.WorktreePath, rec.WorktreeBranch,
		int32(rec.HarnessKind), capsJSON, rec.ExternalSessionID,
		int32(rec.Instruction.Source), rec.Instruction.Path, rec.Instruction.Content, rec.Instruction.SHA256, int64(rec.Instruction.ByteSize),
		rec.ModelProvider, rec.ModelID, int64(rec.LatestSeq), rec.ActiveTurnID, int32(rec.TurnStatus), int64(rec.UndoCount),
		int64(rec.Usage.InputTokens), int64(rec.Usage.OutputTokens), int64(rec.Usage.CacheReadTokens), int64(rec.Usage.CacheWriteTokens), rec.Usage.CostUSD,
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

// GetSession retrieves a single session record by session_id.
func (s *SQLiteStore) GetSession(ctx context.Context, sessionID string) (*contracts.SessionRecord, error) {
	if strings.TrimSpace(sessionID) == "" {
		return nil, fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}
	return querySessionRow(ctx, s.sqlDB, sessionID)
}

// ListSessions lists sessions optionally filtered by workspaceRoot, ordered by updated_unix_ms DESC.
func (s *SQLiteStore) ListSessions(ctx context.Context, workspaceRoot string, limit, offset uint32) ([]*contracts.SessionRecord, uint32, error) {
	var (
		countSQL string
		listSQL  string
		args     []any
	)

	ws := strings.TrimSpace(workspaceRoot)
	if ws != "" {
		countSQL = `SELECT COUNT(*) FROM sessions WHERE workspace_root = ?`
		listSQL = selectSessionColumns + ` FROM sessions WHERE workspace_root = ? ORDER BY updated_unix_ms DESC, created_unix_ms DESC`
		args = append(args, ws)
	} else {
		countSQL = `SELECT COUNT(*) FROM sessions`
		listSQL = selectSessionColumns + ` FROM sessions ORDER BY updated_unix_ms DESC, created_unix_ms DESC`
	}

	var total int64
	if err := s.sqlDB.QueryRowContext(ctx, countSQL, args...).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count sessions: %w", err)
	}

	queryArgs := append([]any(nil), args...)
	if limit > 0 {
		listSQL += ` LIMIT ? OFFSET ?`
		queryArgs = append(queryArgs, limit, offset)
	} else if offset > 0 {
		listSQL += ` LIMIT -1 OFFSET ?`
		queryArgs = append(queryArgs, offset)
	}

	rows, err := s.sqlDB.QueryContext(ctx, listSQL, queryArgs...)
	if err != nil {
		return nil, 0, fmt.Errorf("list sessions: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []*contracts.SessionRecord
	for rows.Next() {
		rec, err := scanSessionRecord(rows)
		if err != nil {
			return nil, 0, err
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("iterate sessions: %w", err)
	}
	return out, uint32(total), nil
}

// UpdateSessionMeta updates mutable metadata columns of an existing session.
func (s *SQLiteStore) UpdateSessionMeta(ctx context.Context, rec *contracts.SessionRecord) error {
	if rec == nil || strings.TrimSpace(rec.SessionID) == "" {
		return fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	capsJSON, err := marshalCapabilities(rec.HarnessCapabilities)
	if err != nil {
		return err
	}
	updated := rec.UpdatedUnixMs
	if updated == 0 {
		updated = time.Now().UnixMilli()
	}

	res, err := s.sqlDB.ExecContext(ctx, `
UPDATE sessions SET
	title = ?,
	effective_cwd = ?,
	worktree_path = ?,
	worktree_branch = ?,
	harness_capabilities_json = ?,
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
	usage_cost_usd = ?,
	updated_unix_ms = ?
WHERE session_id = ?`,
		rec.Title,
		rec.EffectiveCWD,
		rec.WorktreePath,
		rec.WorktreeBranch,
		capsJSON,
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
	return nil
}

// DeleteSession deletes a session and cascades to messages, events, and approvals.
func (s *SQLiteStore) DeleteSession(ctx context.Context, sessionID string) error {
	if strings.TrimSpace(sessionID) == "" {
		return fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}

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

// AppendEventTx atomically assigns the next monotonic seq for sessionID,
// persists the event (writing nextSeq back to event.Frame.Seq), optionally
// inserts a structured message, and updates session state in a single SQLite transaction.
func (s *SQLiteStore) AppendEventTx(
	ctx context.Context,
	sessionID string,
	event *contracts.StoredEvent,
	msg *contracts.StoredMessage,
	statusUpdate *contracts.SessionStatusUpdate,
) (uint64, error) {
	if strings.TrimSpace(sessionID) == "" {
		return 0, fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	return s.appendEventTxLocked(ctx, sessionID, event, msg, statusUpdate)
}

// CommitTurnTx atomically persists a newly accepted user turn: increments
// sessions.latest_seq, stores the user message, inserts the UserTurnCommittedEvent,
// and transitions the session to TURN_STATUS_RUNNING in one transaction.
func (s *SQLiteStore) CommitTurnTx(ctx context.Context, params contracts.CommitTurnParams) (uint64, error) {
	if strings.TrimSpace(params.SessionID) == "" || strings.TrimSpace(params.TurnID) == "" {
		return 0, fmt.Errorf("%w: session_id and turn_id are required", contracts.ErrInvalidArgument)
	}

	ts := params.TimestampUnixMs
	if ts == 0 {
		ts = time.Now().UnixMilli()
	}

	ev := params.Event
	if ev == nil {
		var prompt string
		var msgID string
		if params.Message != nil {
			msgID = params.Message.MessageID
			for _, b := range params.Message.Blocks {
				if tb := b.GetText(); tb != nil {
					prompt = tb.GetText()
					break
				}
			}
		}
		ev = &contracts.StoredEvent{
			SessionID:       params.SessionID,
			TurnID:          params.TurnID,
			EventType:       "user_turn_committed",
			TimestampUnixMs: ts,
			Frame: &corev1.SessionServerFrame{
				SessionId:       params.SessionID,
				TimestampUnixMs: ts,
				TurnId:          params.TurnID,
				Event: &corev1.SessionServerFrame_UserTurnCommitted{
					UserTurnCommitted: &corev1.UserTurnCommittedEvent{
						MessageId:   msgID,
						ClientCmdId: params.ClientCmdID,
						ClientId:    params.ClientID,
						Prompt:      prompt,
					},
				},
			},
		}
	}

	turnID := params.TurnID
	running := corev1.TurnStatus_TURN_STATUS_RUNNING
	statusUpdate := &contracts.SessionStatusUpdate{
		ActiveTurnID:  &turnID,
		TurnStatus:    &running,
		UpdatedUnixMs: ts,
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	return s.appendEventTxLocked(ctx, params.SessionID, ev, params.Message, statusUpdate)
}

func (s *SQLiteStore) appendEventTxLocked(
	ctx context.Context,
	sessionID string,
	event *contracts.StoredEvent,
	msg *contracts.StoredMessage,
	statusUpdate *contracts.SessionStatusUpdate,
) (uint64, error) {
	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("begin append event tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var latestSeq int64
	err = tx.QueryRowContext(ctx, `SELECT latest_seq FROM sessions WHERE session_id = ?`, sessionID).Scan(&latestSeq)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return 0, fmt.Errorf("%w: session %q", contracts.ErrNotFound, sessionID)
		}
		return 0, fmt.Errorf("query session latest_seq: %w", err)
	}

	nextSeq := uint64(latestSeq) + 1
	now := time.Now().UnixMilli()

	if event != nil {
		ts := event.TimestampUnixMs
		if ts == 0 {
			ts = now
			event.TimestampUnixMs = ts
		}
		event.SessionID = sessionID
		event.Seq = nextSeq

		var frameBytes []byte
		if event.Frame != nil {
			event.Frame.SessionId = sessionID
			event.Frame.Seq = nextSeq
			if event.Frame.TimestampUnixMs == 0 {
				event.Frame.TimestampUnixMs = ts
			}
			if event.Frame.TurnId == "" && event.TurnID != "" {
				event.Frame.TurnId = event.TurnID
			}
			if event.TurnID == "" && event.Frame.TurnId != "" {
				event.TurnID = event.Frame.TurnId
			}
			frameBytes, err = proto.Marshal(event.Frame)
			if err != nil {
				return 0, fmt.Errorf("marshal session server frame: %w", err)
			}
			event.PayloadBytes = frameBytes
		} else {
			frameBytes = event.PayloadBytes
		}

		if _, err := tx.ExecContext(ctx, `
INSERT INTO events (session_id, seq, turn_id, event_type, timestamp_unix_ms, frame_proto)
VALUES (?, ?, ?, ?, ?, ?)`,
			sessionID, int64(nextSeq), event.TurnID, event.EventType, ts, frameBytes,
		); err != nil {
			return 0, fmt.Errorf("insert event seq=%d: %w", nextSeq, err)
		}
	}

	if msg != nil {
		msg.SessionID = sessionID
		msg.Seq = nextSeq
		if msg.CreatedUnixMs == 0 {
			msg.CreatedUnixMs = now
		}
		blocksProto, err := proto.Marshal(msg.ToProto())
		if err != nil {
			return 0, fmt.Errorf("marshal stored message: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `
INSERT INTO messages (message_id, session_id, turn_id, role, blocks_proto, seq, created_unix_ms)
VALUES (?, ?, ?, ?, ?, ?, ?)`,
			msg.MessageID, sessionID, msg.TurnID, int32(msg.Role), blocksProto, int64(nextSeq), msg.CreatedUnixMs,
		); err != nil {
			return 0, fmt.Errorf("insert message %q: %w", msg.MessageID, err)
		}
	}

	// Build dynamic UPDATE for sessions row inside the same transaction.
	setClauses := []string{"latest_seq = ?"}
	args := []any{int64(nextSeq)}

	updatedAt := now
	if statusUpdate != nil {
		if statusUpdate.UpdatedUnixMs != 0 {
			updatedAt = statusUpdate.UpdatedUnixMs
		}
		if statusUpdate.ActiveTurnID != nil {
			setClauses = append(setClauses, "active_turn_id = ?")
			args = append(args, *statusUpdate.ActiveTurnID)
		}
		if statusUpdate.TurnStatus != nil {
			setClauses = append(setClauses, "turn_status = ?")
			args = append(args, int32(*statusUpdate.TurnStatus))
		}
		if statusUpdate.ExternalSessionID != nil {
			setClauses = append(setClauses, "external_session_id = ?")
			args = append(args, *statusUpdate.ExternalSessionID)
		}
		if statusUpdate.UndoCount != nil {
			setClauses = append(setClauses, "undo_count = ?")
			args = append(args, int64(*statusUpdate.UndoCount))
		}
		if statusUpdate.UsageDelta != nil {
			setClauses = append(setClauses,
				"usage_input_tokens = usage_input_tokens + ?",
				"usage_output_tokens = usage_output_tokens + ?",
				"usage_cache_read_tokens = usage_cache_read_tokens + ?",
				"usage_cache_write_tokens = usage_cache_write_tokens + ?",
				"usage_cost_usd = usage_cost_usd + ?",
			)
			args = append(args,
				int64(statusUpdate.UsageDelta.InputTokens),
				int64(statusUpdate.UsageDelta.OutputTokens),
				int64(statusUpdate.UsageDelta.CacheReadTokens),
				int64(statusUpdate.UsageDelta.CacheWriteTokens),
				statusUpdate.UsageDelta.CostUSD,
			)
		}
	}
	setClauses = append(setClauses, "updated_unix_ms = ?")
	args = append(args, updatedAt, sessionID)

	updateSQL := fmt.Sprintf("UPDATE sessions SET %s WHERE session_id = ?", strings.Join(setClauses, ", "))
	if _, err := tx.ExecContext(ctx, updateSQL, args...); err != nil {
		return 0, fmt.Errorf("update session latest_seq: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("commit append event tx: %w", err)
	}
	return nextSeq, nil
}

// ListEventsAfter returns ordered session events strictly after afterSeq.
func (s *SQLiteStore) ListEventsAfter(ctx context.Context, sessionID string, afterSeq uint64, limit int) ([]*contracts.StoredEvent, error) {
	if strings.TrimSpace(sessionID) == "" {
		return nil, fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}

	// Verify session exists.
	var exists int
	if err := s.sqlDB.QueryRowContext(ctx, `SELECT 1 FROM sessions WHERE session_id = ?`, sessionID).Scan(&exists); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("%w: session %q", contracts.ErrNotFound, sessionID)
		}
		return nil, err
	}

	query := `SELECT session_id, seq, turn_id, event_type, timestamp_unix_ms, frame_proto
FROM events WHERE session_id = ? AND seq > ? ORDER BY seq ASC`
	args := []any{sessionID, int64(afterSeq)}
	if limit > 0 {
		query += ` LIMIT ?`
		args = append(args, limit)
	}

	rows, err := s.sqlDB.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list events after seq %d: %w", afterSeq, err)
	}
	defer func() { _ = rows.Close() }()

	var out []*contracts.StoredEvent
	for rows.Next() {
		ev, err := scanStoredEvent(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, ev)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// GetSnapshotData reads a consistent session snapshot (metadata, structured messages,
// pending approvals, and recent ordered events) within a single SQLite read transaction.
func (s *SQLiteStore) GetSnapshotData(ctx context.Context, sessionID string, recentEventLimit uint32) (*contracts.SessionSnapshotData, error) {
	if strings.TrimSpace(sessionID) == "" {
		return nil, fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}

	tx, err := s.sqlDB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, fmt.Errorf("begin snapshot read tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	session, err := querySessionRow(ctx, tx, sessionID)
	if err != nil {
		return nil, err
	}

	// Load structured messages in sequence order.
	msgRows, err := tx.QueryContext(ctx, `
SELECT message_id, session_id, turn_id, role, blocks_proto, seq, created_unix_ms
FROM messages WHERE session_id = ? ORDER BY seq ASC, created_unix_ms ASC`, sessionID)
	if err != nil {
		return nil, fmt.Errorf("query snapshot messages: %w", err)
	}
	var messages []*contracts.StoredMessage
	for msgRows.Next() {
		m, err := scanStoredMessage(msgRows)
		if err != nil {
			_ = msgRows.Close()
			return nil, err
		}
		messages = append(messages, m)
	}
	if err := msgRows.Err(); err != nil {
		_ = msgRows.Close()
		return nil, err
	}
	_ = msgRows.Close()

	// Load pending approvals.
	approvals, err := queryPendingApprovals(ctx, tx, sessionID)
	if err != nil {
		return nil, err
	}

	// Load recent events in ascending seq order.
	evLimit := recentEventLimit
	if evLimit == 0 {
		evLimit = defaultRecentEventLimit
	}
	evRows, err := tx.QueryContext(ctx, `
SELECT session_id, seq, turn_id, event_type, timestamp_unix_ms, frame_proto
FROM (
	SELECT session_id, seq, turn_id, event_type, timestamp_unix_ms, frame_proto
	FROM events WHERE session_id = ? ORDER BY seq DESC LIMIT ?
) sub ORDER BY seq ASC`, sessionID, int64(evLimit))
	if err != nil {
		return nil, fmt.Errorf("query snapshot recent events: %w", err)
	}
	var recentEvents []*contracts.StoredEvent
	for evRows.Next() {
		ev, err := scanStoredEvent(evRows)
		if err != nil {
			_ = evRows.Close()
			return nil, err
		}
		recentEvents = append(recentEvents, ev)
	}
	if err := evRows.Err(); err != nil {
		_ = evRows.Close()
		return nil, err
	}
	_ = evRows.Close()

	return &contracts.SessionSnapshotData{
		Session:          session,
		LatestSeq:        session.LatestSeq,
		Messages:         messages,
		PendingApprovals: approvals,
		RecentEvents:     recentEvents,
	}, nil
}

// RecordApproval inserts a new pending HITL approval record.
func (s *SQLiteStore) RecordApproval(ctx context.Context, rec *contracts.ApprovalRecord) error {
	if rec == nil || strings.TrimSpace(rec.ApprovalID) == "" || strings.TrimSpace(rec.SessionID) == "" {
		return fmt.Errorf("%w: approval_id and session_id are required", contracts.ErrInvalidArgument)
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	status := rec.Status
	if status == "" {
		status = "pending"
	}
	created := rec.CreatedUnixMs
	if created == 0 {
		created = time.Now().UnixMilli()
	}
	supportsRewrite := 0
	if rec.SupportsRewrite {
		supportsRewrite = 1
	}

	_, err := s.sqlDB.ExecContext(ctx, `
INSERT INTO approvals (
	approval_id, session_id, turn_id, tool_call_id, tool_name, input_json, reason,
	supports_rewrite, status, decision, updated_input_json, decision_reason,
	resolved_by_client_id, created_unix_ms, resolved_unix_ms
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		rec.ApprovalID, rec.SessionID, rec.TurnID, rec.ToolCallID, rec.ToolName, rec.InputJSON, rec.Reason,
		supportsRewrite, status, int32(rec.Decision), rec.UpdatedInputJSON, rec.DecisionReason,
		rec.ResolvedByClientID, created, rec.ResolvedUnixMs,
	)
	if err != nil {
		if isUniqueConstraintError(err) {
			return fmt.Errorf("%w: approval %q already exists", contracts.ErrAlreadyExists, rec.ApprovalID)
		}
		return fmt.Errorf("insert approval %q: %w", rec.ApprovalID, err)
	}
	return nil
}

// ResolveApproval atomically transitions a pending approval to resolved under
// strict First-Decision-Wins semantics using a conditional UPDATE inside a transaction.
// Returns (record, false, nil) for the winner and (winningRecord, true, nil) for late callers.
func (s *SQLiteStore) ResolveApproval(
	ctx context.Context,
	approvalID string,
	decision contracts.ApprovalDecision,
	resolvedByClientID string,
	resolvedUnixMs int64,
) (*contracts.ApprovalRecord, bool, error) {
	if strings.TrimSpace(approvalID) == "" {
		return nil, false, fmt.Errorf("%w: approval_id is required", contracts.ErrInvalidArgument)
	}
	if resolvedUnixMs == 0 {
		resolvedUnixMs = time.Now().UnixMilli()
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return nil, false, fmt.Errorf("begin resolve approval tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	res, err := tx.ExecContext(ctx, `
UPDATE approvals SET
	status = 'resolved',
	decision = ?,
	updated_input_json = ?,
	decision_reason = ?,
	resolved_by_client_id = ?,
	resolved_unix_ms = ?
WHERE approval_id = ? AND status = 'pending'`,
		int32(decision.Kind),
		decision.UpdatedInputJSON,
		decision.Reason,
		resolvedByClientID,
		resolvedUnixMs,
		approvalID,
	)
	if err != nil {
		return nil, false, fmt.Errorf("update approval %q: %w", approvalID, err)
	}

	affected, err := res.RowsAffected()
	if err != nil {
		return nil, false, err
	}

	rec, err := queryApprovalRow(ctx, tx, approvalID)
	if err != nil {
		return nil, false, err
	}

	if err := tx.Commit(); err != nil {
		return nil, false, fmt.Errorf("commit resolve approval tx: %w", err)
	}

	alreadyResolved := affected == 0
	return rec, alreadyResolved, nil
}

// ListPendingApprovals returns all pending approvals for sessionID ordered by creation time.
func (s *SQLiteStore) ListPendingApprovals(ctx context.Context, sessionID string) ([]*contracts.ApprovalRecord, error) {
	if strings.TrimSpace(sessionID) == "" {
		return nil, fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}
	return queryPendingApprovals(ctx, s.sqlDB, sessionID)
}

// --- Row Scanning & Query Helpers ---

type queryRower interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

type rowScanner interface {
	Scan(dest ...any) error
}

const selectSessionColumns = `SELECT
	session_id, title, workspace_root, effective_cwd, worktree_path, worktree_branch,
	harness_kind, harness_capabilities_json, external_session_id,
	instruction_source, instruction_path, instruction_content, instruction_sha256, instruction_byte_size,
	model_provider, model_id, latest_seq, active_turn_id, turn_status, undo_count,
	usage_input_tokens, usage_output_tokens, usage_cache_read_tokens, usage_cache_write_tokens, usage_cost_usd,
	created_unix_ms, updated_unix_ms`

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
	var (
		rec             contracts.SessionRecord
		harnessKind     int32
		capsJSON        string
		instSource      int32
		instByteSize    int64
		latestSeq       int64
		turnStatus      int32
		undoCount       int64
		usageIn         int64
		usageOut        int64
		usageCacheRead  int64
		usageCacheWrite int64
	)
	err := s.Scan(
		&rec.SessionID, &rec.Title, &rec.WorkspaceRoot, &rec.EffectiveCWD, &rec.WorktreePath, &rec.WorktreeBranch,
		&harnessKind, &capsJSON, &rec.ExternalSessionID,
		&instSource, &rec.Instruction.Path, &rec.Instruction.Content, &rec.Instruction.SHA256, &instByteSize,
		&rec.ModelProvider, &rec.ModelID, &latestSeq, &rec.ActiveTurnID, &turnStatus, &undoCount,
		&usageIn, &usageOut, &usageCacheRead, &usageCacheWrite, &rec.Usage.CostUSD,
		&rec.CreatedUnixMs, &rec.UpdatedUnixMs,
	)
	if err != nil {
		return nil, err
	}
	rec.HarnessKind = corev1.HarnessKind(harnessKind)
	rec.Instruction.Source = corev1.InstructionSource(instSource)
	rec.Instruction.ByteSize = uint64(instByteSize)
	rec.LatestSeq = uint64(latestSeq)
	rec.TurnStatus = corev1.TurnStatus(turnStatus)
	rec.UndoCount = uint32(undoCount)
	rec.Usage.InputTokens = uint64(usageIn)
	rec.Usage.OutputTokens = uint64(usageOut)
	rec.Usage.CacheReadTokens = uint64(usageCacheRead)
	rec.Usage.CacheWriteTokens = uint64(usageCacheWrite)

	caps, err := unmarshalCapabilities(capsJSON)
	if err != nil {
		return nil, err
	}
	rec.HarnessCapabilities = caps
	return &rec, nil
}

func scanStoredMessage(s rowScanner) (*contracts.StoredMessage, error) {
	var (
		msg         contracts.StoredMessage
		role        int32
		blocksProto []byte
		seq         int64
	)
	if err := s.Scan(&msg.MessageID, &msg.SessionID, &msg.TurnID, &role, &blocksProto, &seq, &msg.CreatedUnixMs); err != nil {
		return nil, err
	}
	msg.Role = corev1.MessageRole(role)
	msg.Seq = uint64(seq)

	if len(blocksProto) > 0 {
		var pbMsg corev1.StoredMessage
		if err := proto.Unmarshal(blocksProto, &pbMsg); err != nil {
			return nil, fmt.Errorf("unmarshal message %q blocks_proto: %w", msg.MessageID, err)
		}
		msg.Blocks = pbMsg.GetBlocks()
	}
	return &msg, nil
}

func scanStoredEvent(s rowScanner) (*contracts.StoredEvent, error) {
	var (
		ev         contracts.StoredEvent
		seq        int64
		frameProto []byte
	)
	if err := s.Scan(&ev.SessionID, &seq, &ev.TurnID, &ev.EventType, &ev.TimestampUnixMs, &frameProto); err != nil {
		return nil, err
	}
	ev.Seq = uint64(seq)
	ev.PayloadBytes = append([]byte(nil), frameProto...)

	if len(frameProto) > 0 {
		frame := &corev1.SessionServerFrame{}
		if err := proto.Unmarshal(frameProto, frame); err != nil {
			return nil, fmt.Errorf("unmarshal event seq=%d frame_proto: %w", ev.Seq, err)
		}
		ev.Frame = frame
	}
	return &ev, nil
}

const selectApprovalColumns = `SELECT
	approval_id, session_id, turn_id, tool_call_id, tool_name, input_json, reason,
	supports_rewrite, status, decision, updated_input_json, decision_reason,
	resolved_by_client_id, created_unix_ms, resolved_unix_ms`

func queryApprovalRow(ctx context.Context, q queryRower, approvalID string) (*contracts.ApprovalRecord, error) {
	row := q.QueryRowContext(ctx, selectApprovalColumns+` FROM approvals WHERE approval_id = ?`, approvalID)
	rec, err := scanApprovalRecord(row)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("%w: approval %q", contracts.ErrNotFound, approvalID)
		}
		return nil, err
	}
	return rec, nil
}

func queryPendingApprovals(ctx context.Context, q queryRower, sessionID string) ([]*contracts.ApprovalRecord, error) {
	rows, err := q.QueryContext(ctx, selectApprovalColumns+` FROM approvals WHERE session_id = ? AND status = 'pending' ORDER BY created_unix_ms ASC`, sessionID)
	if err != nil {
		return nil, fmt.Errorf("query pending approvals: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []*contracts.ApprovalRecord
	for rows.Next() {
		rec, err := scanApprovalRecord(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func scanApprovalRecord(s rowScanner) (*contracts.ApprovalRecord, error) {
	var (
		rec             contracts.ApprovalRecord
		supportsRewrite int
		decision        int32
	)
	if err := s.Scan(
		&rec.ApprovalID, &rec.SessionID, &rec.TurnID, &rec.ToolCallID, &rec.ToolName, &rec.InputJSON, &rec.Reason,
		&supportsRewrite, &rec.Status, &decision, &rec.UpdatedInputJSON, &rec.DecisionReason,
		&rec.ResolvedByClientID, &rec.CreatedUnixMs, &rec.ResolvedUnixMs,
	); err != nil {
		return nil, err
	}
	rec.SupportsRewrite = supportsRewrite != 0
	rec.Decision = corev1.ApprovalDecisionKind(decision)
	return &rec, nil
}

type capabilitiesJSON struct {
	SupportsSteer           bool `json:"supports_steer"`
	SupportsFollowUp        bool `json:"supports_follow_up"`
	SupportsApprovalRewrite bool `json:"supports_approval_rewrite"`
	SupportsCheckpointUndo  bool `json:"supports_checkpoint_undo"`
	UsesCoreModelCatalog    bool `json:"uses_core_model_catalog"`
	SupportsSessionResume   bool `json:"supports_session_resume"`
	SupportsStreaming       bool `json:"supports_streaming"`
	SupportsToolApproval    bool `json:"supports_tool_approval"`
}

func marshalCapabilities(caps *corev1.HarnessCapabilities) (string, error) {
	if caps == nil {
		return "{}", nil
	}
	raw, err := json.Marshal(capabilitiesJSON{
		SupportsSteer:           caps.GetSupportsSteer(),
		SupportsFollowUp:        caps.GetSupportsFollowUp(),
		SupportsApprovalRewrite: caps.GetSupportsApprovalRewrite(),
		SupportsCheckpointUndo:  caps.GetSupportsCheckpointUndo(),
		UsesCoreModelCatalog:    caps.GetUsesCoreModelCatalog(),
		SupportsSessionResume:   caps.GetSupportsSessionResume(),
		SupportsStreaming:       caps.GetSupportsStreaming(),
		SupportsToolApproval:    caps.GetSupportsToolApproval(),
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
	return &corev1.HarnessCapabilities{
		SupportsSteer:           c.SupportsSteer,
		SupportsFollowUp:        c.SupportsFollowUp,
		SupportsApprovalRewrite: c.SupportsApprovalRewrite,
		SupportsCheckpointUndo:  c.SupportsCheckpointUndo,
		UsesCoreModelCatalog:    c.UsesCoreModelCatalog,
		SupportsSessionResume:   c.SupportsSessionResume,
		SupportsStreaming:       c.SupportsStreaming,
		SupportsToolApproval:    c.SupportsToolApproval,
	}, nil
}

func isUniqueConstraintError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "unique constraint failed") || strings.Contains(msg, "primary key")
}

// UpsertPluginGrant inserts or updates a hash-pinned plugin trust grant record.
func (s *SQLiteStore) UpsertPluginGrant(ctx context.Context, rec *contracts.PluginGrantRecord) error {
	if rec == nil || strings.TrimSpace(rec.PluginID) == "" {
		return fmt.Errorf("%w: plugin_id is required", contracts.ErrInvalidArgument)
	}
	now := time.Now().UnixMilli()
	updated := rec.UpdatedUnixMs
	if updated <= 0 {
		updated = now
	}
	trustedAt := rec.TrustedUnixMs
	if rec.Trusted && trustedAt <= 0 {
		trustedAt = updated
	}
	permsJSON, err := json.Marshal(rec.GrantedPermissions)
	if err != nil {
		return fmt.Errorf("marshal granted_permissions: %w", err)
	}
	if len(rec.GrantedPermissions) == 0 {
		permsJSON = []byte("[]")
	}

	trustedInt := 0
	if rec.Trusted {
		trustedInt = 1
	}
	enabledInt := 0
	if rec.Enabled {
		enabledInt = 1
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	_, err = s.sqlDB.ExecContext(ctx, `
INSERT INTO plugin_grants (
	workspace_root, plugin_id, manifest_hash, granted_permissions_json,
	trusted, enabled, trusted_unix_ms, updated_unix_ms
) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(workspace_root, plugin_id) DO UPDATE SET
	manifest_hash = excluded.manifest_hash,
	granted_permissions_json = excluded.granted_permissions_json,
	trusted = excluded.trusted,
	enabled = excluded.enabled,
	trusted_unix_ms = excluded.trusted_unix_ms,
	updated_unix_ms = excluded.updated_unix_ms`,
		strings.TrimSpace(rec.WorkspaceRoot),
		strings.TrimSpace(rec.PluginID),
		strings.TrimSpace(rec.ManifestHash),
		string(permsJSON),
		trustedInt,
		enabledInt,
		trustedAt,
		updated,
	)
	if err != nil {
		return fmt.Errorf("upsert plugin_grant: %w", err)
	}
	return nil
}

// GetPluginGrant fetches a single plugin trust grant by (workspace_root, plugin_id).
func (s *SQLiteStore) GetPluginGrant(ctx context.Context, workspaceRoot, pluginID string) (*contracts.PluginGrantRecord, error) {
	row := s.sqlDB.QueryRowContext(ctx, `
SELECT workspace_root, plugin_id, manifest_hash, granted_permissions_json,
       trusted, enabled, trusted_unix_ms, updated_unix_ms
FROM plugin_grants
WHERE workspace_root = ? AND plugin_id = ?`,
		strings.TrimSpace(workspaceRoot),
		strings.TrimSpace(pluginID),
	)
	rec, err := scanPluginGrantRecord(row)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, contracts.ErrNotFound
		}
		return nil, fmt.Errorf("get plugin_grant: %w", err)
	}
	return rec, nil
}

// ListPluginGrants returns plugin grant records matching workspaceRoot (or all grants if workspaceRoot is empty).
func (s *SQLiteStore) ListPluginGrants(ctx context.Context, workspaceRoot string) ([]*contracts.PluginGrantRecord, error) {
	ws := strings.TrimSpace(workspaceRoot)
	var (
		rows *sql.Rows
		err  error
	)
	if ws == "" {
		rows, err = s.sqlDB.QueryContext(ctx, `
SELECT workspace_root, plugin_id, manifest_hash, granted_permissions_json,
       trusted, enabled, trusted_unix_ms, updated_unix_ms
FROM plugin_grants
ORDER BY workspace_root ASC, plugin_id ASC`)
	} else {
		rows, err = s.sqlDB.QueryContext(ctx, `
SELECT workspace_root, plugin_id, manifest_hash, granted_permissions_json,
       trusted, enabled, trusted_unix_ms, updated_unix_ms
FROM plugin_grants
WHERE workspace_root = '' OR workspace_root = ?
ORDER BY workspace_root ASC, plugin_id ASC`, ws)
	}
	if err != nil {
		return nil, fmt.Errorf("list plugin_grants: %w", err)
	}
	defer rows.Close()

	var out []*contracts.PluginGrantRecord
	for rows.Next() {
		rec, scanErr := scanPluginGrantRecord(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// DeletePluginGrant deletes a plugin trust grant record.
func (s *SQLiteStore) DeletePluginGrant(ctx context.Context, workspaceRoot, pluginID string) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	_, err := s.sqlDB.ExecContext(ctx, `
DELETE FROM plugin_grants WHERE workspace_root = ? AND plugin_id = ?`,
		strings.TrimSpace(workspaceRoot),
		strings.TrimSpace(pluginID),
	)
	if err != nil {
		return fmt.Errorf("delete plugin_grant: %w", err)
	}
	return nil
}

func scanPluginGrantRecord(s rowScanner) (*contracts.PluginGrantRecord, error) {
	var (
		rec       contracts.PluginGrantRecord
		permsJSON string
		trusted   int
		enabled   int
	)
	if err := s.Scan(
		&rec.WorkspaceRoot,
		&rec.PluginID,
		&rec.ManifestHash,
		&permsJSON,
		&trusted,
		&enabled,
		&rec.TrustedUnixMs,
		&rec.UpdatedUnixMs,
	); err != nil {
		return nil, err
	}
	rec.Trusted = trusted != 0
	rec.Enabled = enabled != 0
	if trimmed := strings.TrimSpace(permsJSON); trimmed != "" && trimmed != "null" {
		if err := json.Unmarshal([]byte(trimmed), &rec.GrantedPermissions); err != nil {
			return nil, fmt.Errorf("unmarshal granted_permissions_json: %w", err)
		}
	}
	return &rec, nil
}
