package storage

import (
	"context"
	"database/sql"
	"errors"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/protobuf/encoding/protojson"
)

// 结算锚点与消息同事务推进，不依赖异步任务到达顺序。历史变更留下水位，
// 使清除前尚未读取输入的任务也无法借下一轮重新取回旧问答。
const sessionRecapSchemaSQL = `
CREATE TABLE IF NOT EXISTS session_recaps (
 session_id TEXT PRIMARY KEY REFERENCES sessions(session_id) ON DELETE CASCADE,
 generation INTEGER NOT NULL DEFAULT 0,
 valid_after INTEGER NOT NULL DEFAULT 0,
 latest_turn_id TEXT NOT NULL DEFAULT '',
 latest_seq INTEGER NOT NULL DEFAULT 0,
 recap_json TEXT NOT NULL DEFAULT ''
);
CREATE TRIGGER IF NOT EXISTS recap_settled AFTER UPDATE OF turn_status ON sessions
WHEN NEW.harness_kind=1 AND NEW.parent_session_id='' AND NEW.subsession_depth=0
 AND NEW.turn_status=2 AND NEW.latest_seq>OLD.latest_seq
BEGIN
 INSERT INTO session_recaps(session_id,latest_turn_id,latest_seq)
 SELECT NEW.session_id,m.turn_id,m.seq FROM messages m JOIN events e
 ON e.session_id=m.session_id AND e.seq=m.seq AND e.turn_id=m.turn_id
 WHERE m.session_id=NEW.session_id AND m.seq=NEW.latest_seq AND m.role=2
 AND m.superseded_by_seq=0 AND e.event_type='turn_settled'
 ON CONFLICT(session_id) DO UPDATE SET latest_turn_id=excluded.latest_turn_id, latest_seq=excluded.latest_seq;
END;
CREATE TRIGGER IF NOT EXISTS recap_history_changed AFTER UPDATE OF superseded_by_seq ON messages
WHEN OLD.superseded_by_seq<>NEW.superseded_by_seq
BEGIN ` + invalidateRecapSQL + ` END;
CREATE TRIGGER IF NOT EXISTS recap_message_deleted AFTER DELETE ON messages
WHEN OLD.superseded_by_seq=0
BEGIN ` + invalidateRecapSQL + ` END;
`

const invalidateRecapSQL = `
 UPDATE session_recaps SET generation=generation+1, valid_after=latest_seq,
 latest_turn_id='', recap_json='' WHERE session_id=OLD.session_id AND latest_turn_id<>'';
`

func decodeSessionRecap(raw string) (*corev1.SessionRecap, error) {
	if raw == "" {
		return nil, nil
	}
	var result corev1.SessionRecap
	if err := protojson.Unmarshal([]byte(raw), &result); err != nil {
		return nil, err
	}
	return &result, nil
}

func snapshotRecap(ctx context.Context, tx *sql.Tx, id string) *corev1.SessionRecap {
	var raw string
	if err := tx.QueryRowContext(ctx, `SELECT recap_json FROM session_recaps WHERE session_id=?`, id).Scan(&raw); err != nil {
		return nil
	}
	// 可选增强数据损坏不得阻断对话恢复。
	recap, _ := decodeSessionRecap(raw)
	return recap
}

// LoadSessionRecapInput 仅读取调度器明确授权的结算序号；不按范围扫描旧对话。
func (s *SQLiteStore) LoadSessionRecapInput(ctx context.Context, id string, seqs []uint64) (*contracts.SessionRecapInput, error) {
	if len(seqs) == 0 || len(seqs) > 6 {
		return nil, contracts.ErrInvalidArgument
	}
	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var input contracts.SessionRecapInput
	var after uint64
	var raw string
	err = tx.QueryRowContext(ctx, `SELECT generation,valid_after,recap_json FROM session_recaps JOIN sessions USING(session_id)
 WHERE session_id=? AND session_recaps.latest_seq=? AND latest_turn_id<>'' AND active_turn_id=''
 AND harness_kind=1 AND parent_session_id='' AND subsession_depth=0`, id, seqs[len(seqs)-1]).Scan(&input.Generation, &after, &raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	input.Previous, err = decodeSessionRecap(raw)
	if err != nil {
		return nil, err
	}
	after = max(after, input.Previous.GetThroughSeq())
	for _, seq := range seqs {
		if seq <= after {
			continue
		}
		assistant, _, err := scanStoredMessageWithSize(tx.QueryRowContext(ctx, `SELECT message_id,session_id,turn_id,role,blocks_proto,seq,created_unix_ms FROM messages WHERE session_id=? AND seq=? AND role=2 AND superseded_by_seq=0`, id, seq))
		if err != nil {
			return nil, err
		}
		user, _, err := scanStoredMessageWithSize(tx.QueryRowContext(ctx, `SELECT message_id,session_id,turn_id,role,blocks_proto,seq,created_unix_ms FROM messages WHERE session_id=? AND turn_id=? AND seq<? AND role=1 AND superseded_by_seq=0 ORDER BY seq DESC LIMIT 1`, id, assistant.TurnID, seq))
		if err != nil {
			return nil, err
		}
		turn := contracts.RecapTurn{User: contracts.RecapText(user), Assistant: contracts.RecapText(assistant)}
		if turn.Assistant == "" {
			return nil, nil
		}
		input.Turns = append(input.Turns, turn)
	}
	return &input, nil
}

// SaveSessionRecap 仅当历史代次、最新成功回合和会话权限范围仍匹配时写入。
func (s *SQLiteStore) SaveSessionRecap(ctx context.Context, id string, generation uint64, recap *corev1.SessionRecap) (bool, error) {
	if recap.GetThroughSeq() == 0 || recap.GetThroughTurnId() == "" {
		return false, contracts.ErrInvalidArgument
	}
	raw, err := protojson.Marshal(recap)
	if err != nil {
		return false, err
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	result, err := s.sqlDB.ExecContext(ctx, `UPDATE session_recaps SET recap_json=? WHERE session_id=? AND generation=? AND latest_turn_id=? AND latest_seq=? AND EXISTS(SELECT 1 FROM sessions WHERE session_id=? AND harness_kind=1 AND parent_session_id='' AND subsession_depth=0)`, string(raw), id, generation, recap.ThroughTurnId, recap.ThroughSeq, id)
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	return n == 1, err
}

// ClearSessionRecap 幂等清除独立回顾；不修改会话排序、事件、消息或读取水位。
func (s *SQLiteStore) ClearSessionRecap(ctx context.Context, id string) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	result, err := s.sqlDB.ExecContext(ctx, `INSERT INTO session_recaps(session_id,valid_after)
 SELECT session_id,latest_seq FROM sessions WHERE session_id=?
 ON CONFLICT(session_id) DO UPDATE SET generation=generation+1,valid_after=excluded.valid_after,latest_turn_id='',recap_json=''`, id)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if n == 0 && err == nil {
		return contracts.ErrNotFound
	}
	return err
}
