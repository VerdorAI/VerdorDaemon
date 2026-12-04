package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/protobuf/proto"
)

// ==============================
// 导出事件、回合事务与快照方法
// ==============================

// AppendEventTx 在单一写事务内为 sessionID 原子分配下一个单调递增 seq，
// 持久化事件（同时将 nextSeq 写回 event.Seq 与 event.Frame.Seq）、按需插入结构化消息，
// 并更新会话运行态与累计用量。
//
// 当 sessionID 为空时返回 [contracts.ErrInvalidArgument]；目标会话不存在时返回 [contracts.ErrNotFound]。
// event、msg 与 statusUpdate 均可为 nil（仍会推进 sessions.latest_seq 与更新时间）。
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

// CommitTurnTx 在单个写事务内原子持久化新受理的用户回合：
// 递增 sessions.latest_seq，写入用户结构化消息（若非 nil），插入 UserTurnCommittedEvent，
// 并将对应会话更新为指定活跃回合及 TURN_STATUS_RUNNING 状态。
//
// 当 params.SessionID 或 params.TurnID 为空时返回 [contracts.ErrInvalidArgument]；
// 若 params.Event 为 nil，则自动从 params.Message 的首个文本块组装标准 UserTurnCommittedEvent。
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

// ListEventsAfter 按 seq 升序返回指定会话在 afterSeq 之后的持久化事件切片。
// 当 limit 大于 0 时限制最大返回条数；当 sessionID 为空时返回 [contracts.ErrInvalidArgument]，
// 会话不存在时返回 [contracts.ErrNotFound]。
func (s *SQLiteStore) ListEventsAfter(ctx context.Context, sessionID string, afterSeq uint64, limit int) ([]*contracts.StoredEvent, error) {
	if strings.TrimSpace(sessionID) == "" {
		return nil, fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}

	// 先核验会话是否存在，确保空会话与不存在会话返回语义区分。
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

// GetSnapshotData 在单次只读事务内读取包含会话元数据、全量有序结构化消息、
// 处于 pending 状态的审批列表与最近有序事件窗口的一致状态快照。
//
// 当 recentEventLimit 为 0 时默认选取最近 200 条事件（结果按 seq 升序返回）；
// sessionID 为空返回 [contracts.ErrInvalidArgument]，会话不存在返回 [contracts.ErrNotFound]。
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
	if err := hydrateSessionsExtras(ctx, tx, []*contracts.SessionRecord{session}); err != nil {
		return nil, err
	}

	// 按序号升序加载完整结构化消息列表。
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

	// 加载仍在等待裁决的审批记录。
	approvals, err := queryPendingApprovals(ctx, tx, sessionID)
	if err != nil {
		return nil, err
	}

	// 选取最近 N 条事件并按 seq 升序输出。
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

// ==============================
// 私有写事务与消息/事件行扫描
// ==============================

// appendEventTxLocked 须在调用方已持有 s.writeMu 的前提下执行。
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

	// 在同一事务内动态构造 sessions 元数据更新语句。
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
				"usage_thought_tokens = usage_thought_tokens + ?",
				"usage_cost_usd = usage_cost_usd + ?",
			)
			args = append(args,
				int64(statusUpdate.UsageDelta.InputTokens),
				int64(statusUpdate.UsageDelta.OutputTokens),
				int64(statusUpdate.UsageDelta.CacheReadTokens),
				int64(statusUpdate.UsageDelta.CacheWriteTokens),
				int64(statusUpdate.UsageDelta.ThoughtTokens),
				statusUpdate.UsageDelta.CostUSD,
			)
		}
		if statusUpdate.ConfigOptions != nil {
			configOptsJSON, err := marshalConfigOptions(*statusUpdate.ConfigOptions)
			if err != nil {
				return 0, err
			}
			setClauses = append(setClauses, "config_options_json = ?")
			args = append(args, configOptsJSON)
		}
		if statusUpdate.ModelID != nil {
			setClauses = append(setClauses, "model_id = ?")
			args = append(args, *statusUpdate.ModelID)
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
