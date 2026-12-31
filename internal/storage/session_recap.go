package storage

import (
	"context"
	"database/sql"
	"errors"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/protobuf/encoding/protojson"
)

// ==============================
// 私有自动回顾表结构、触发器与解码辅助
// ==============================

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

// sessionRecapTriggerAllHarnessesSQL 由迁移 v26 重建 recap_settled 触发器，
// 移除 harness_kind=1 限制，使全部顶层主会话均能原子推进回顾锚点（design/0067）。
const sessionRecapTriggerAllHarnessesSQL = `
DROP TRIGGER IF EXISTS recap_settled;
CREATE TRIGGER recap_settled AFTER UPDATE OF turn_status ON sessions
WHEN NEW.parent_session_id='' AND NEW.subsession_depth=0
 AND NEW.turn_status=2 AND NEW.latest_seq>OLD.latest_seq
BEGIN
 INSERT INTO session_recaps(session_id,latest_turn_id,latest_seq)
 SELECT NEW.session_id,m.turn_id,m.seq FROM messages m JOIN events e
 ON e.session_id=m.session_id AND e.seq=m.seq AND e.turn_id=m.turn_id
 WHERE m.session_id=NEW.session_id AND m.seq=NEW.latest_seq AND m.role=2
 AND m.superseded_by_seq=0 AND e.event_type='turn_settled'
 ON CONFLICT(session_id) DO UPDATE SET latest_turn_id=excluded.latest_turn_id, latest_seq=excluded.latest_seq;
END;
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

// ==============================
// 导出会话自动回顾与平台增强状态读写方法（design/0053 · design/0067）
// ==============================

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
 AND parent_session_id='' AND subsession_depth=0`, id, seqs[len(seqs)-1]).Scan(&input.Generation, &after, &raw)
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
	validAfter := after
	after = max(after, input.Previous.GetThroughSeq())
	for _, seq := range seqs {
		if seq <= after {
			continue
		}
		assistant, _, err := scanStoredMessageWithSize(tx.QueryRowContext(ctx, `SELECT message_id,session_id,turn_id,role,blocks_proto,seq,created_unix_ms FROM messages WHERE session_id=? AND seq=? AND role=2 AND superseded_by_seq=0`, id, seq))
		if err != nil {
			return nil, err
		}
		userText, err := loadTurnUserTextInTx(ctx, tx, id, assistant.TurnID, seq, true)
		if err != nil {
			return nil, err
		}
		turn := contracts.RecapTurn{User: userText, Assistant: contracts.RecapText(assistant)}
		if turn.Assistant == "" {
			return nil, nil
		}
		input.Turns = append(input.Turns, turn)
	}
	if len(input.Turns) > 0 {
		recentTurns, rErr := loadRecentRecapTurnsInTx(ctx, tx, id, validAfter, seqs[len(seqs)-1], 3)
		if rErr != nil {
			return nil, rErr
		}
		input.RecentTurns = recentTurns
	}
	return &input, nil
}

// loadRecentRecapTurnsInTx 在同一只读事务内按时间升序读取 (validAfter, maxSeq] 范围内最近最多 maxTurns 轮非空可见问答，
// 既严格尊重 ClearSessionRecap/回退留下的 valid_after 水位，又确保下一步推荐始终能看到最近 2–3 轮完整对话上下文。
func loadRecentRecapTurnsInTx(ctx context.Context, tx *sql.Tx, id string, validAfter, maxSeq uint64, maxTurns int) ([]contracts.RecapTurn, error) {
	if maxTurns <= 0 {
		maxTurns = 3
	}
	rows, err := tx.QueryContext(ctx, `SELECT message_id,session_id,turn_id,role,blocks_proto,seq,created_unix_ms
 FROM messages WHERE session_id=? AND role=2 AND superseded_by_seq=0 AND seq>? AND seq<=?
 ORDER BY seq DESC LIMIT ?`, id, validAfter, maxSeq, maxTurns*4)
	if err != nil {
		return nil, err
	}
	var assistants []*contracts.StoredMessage
	for rows.Next() {
		msg, _, sErr := scanStoredMessageWithSize(rows)
		if sErr != nil {
			rows.Close()
			return nil, sErr
		}
		if contracts.RecapText(msg) != "" {
			assistants = append(assistants, msg)
			if len(assistants) >= maxTurns {
				break
			}
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()
	if len(assistants) == 0 {
		return nil, nil
	}
	for i, j := 0, len(assistants)-1; i < j; i, j = i+1, j-1 {
		assistants[i], assistants[j] = assistants[j], assistants[i]
	}
	turns := make([]contracts.RecapTurn, 0, len(assistants))
	for _, assistant := range assistants {
		userText, uErr := loadTurnUserTextInTx(ctx, tx, id, assistant.TurnID, assistant.Seq, false)
		if uErr != nil {
			return nil, uErr
		}
		turns = append(turns, contracts.RecapTurn{
			User:      userText,
			Assistant: contracts.RecapText(assistant),
		})
	}
	return turns, nil
}

// loadTurnUserTextInTx 按时间升序聚合同一回合在助手消息之前的用户可见文本（兼顾常规单条提问与回合中 Steer 补充指令）。
func loadTurnUserTextInTx(ctx context.Context, tx *sql.Tx, id, turnID string, beforeSeq uint64, requireUser bool) (string, error) {
	rows, err := tx.QueryContext(ctx, `SELECT message_id,session_id,turn_id,role,blocks_proto,seq,created_unix_ms
 FROM messages WHERE session_id=? AND turn_id=? AND seq<? AND role=1 AND superseded_by_seq=0
 ORDER BY seq ASC`, id, turnID, beforeSeq)
	if err != nil {
		return "", err
	}
	defer rows.Close()
	var (
		parts   []string
		matched int
	)
	for rows.Next() {
		msg, _, sErr := scanStoredMessageWithSize(rows)
		if sErr != nil {
			return "", sErr
		}
		matched++
		if text := contracts.RecapText(msg); text != "" {
			parts = append(parts, text)
		}
	}
	if err := rows.Err(); err != nil {
		return "", err
	}
	if requireUser && matched == 0 {
		return "", sql.ErrNoRows
	}
	return strings.Join(parts, "\n"), nil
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
	result, err := s.sqlDB.ExecContext(ctx, `UPDATE session_recaps SET recap_json=? WHERE session_id=? AND generation=? AND latest_turn_id=? AND latest_seq=? AND EXISTS(SELECT 1 FROM sessions WHERE session_id=? AND parent_session_id='' AND subsession_depth=0)`, string(raw), id, generation, recap.ThroughTurnId, recap.ThroughSeq, id)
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

// LoadLatestSessionRecapInput 为按需手动生成/刷新回顾读取最近最多 maxTurns 轮可见问答（支持存量全引擎主会话）。
func (s *SQLiteStore) LoadLatestSessionRecapInput(ctx context.Context, id string, maxTurns int) (*contracts.SessionRecapManualInput, error) {
	if maxTurns <= 0 || maxTurns > 6 {
		maxTurns = 6
	}
	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	var parentID, activeTurnID string
	var subDepth int
	err = tx.QueryRowContext(ctx, `SELECT parent_session_id, subsession_depth, active_turn_id FROM sessions WHERE session_id = ?`, id).Scan(&parentID, &subDepth, &activeTurnID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, contracts.ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if parentID != "" || subDepth != 0 {
		return nil, contracts.ErrPreconditionFailed
	}

	var gen uint64
	var raw string
	err = tx.QueryRowContext(ctx, `SELECT generation, recap_json FROM session_recaps WHERE session_id = ?`, id).Scan(&gen, &raw)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	prev, err := decodeSessionRecap(raw)
	if err != nil {
		prev = nil
	}

	// 多取 1 条用于判断是否截断（partial）。
	rows, err := tx.QueryContext(ctx, `SELECT message_id,session_id,turn_id,role,blocks_proto,seq,created_unix_ms
 FROM messages WHERE session_id=? AND role=2 AND superseded_by_seq=0
 ORDER BY seq DESC LIMIT ?`, id, maxTurns+1)
	if err != nil {
		return nil, err
	}
	var assistants []*contracts.StoredMessage
	for rows.Next() {
		msg, _, sErr := scanStoredMessageWithSize(rows)
		if sErr != nil {
			rows.Close()
			return nil, sErr
		}
		if contracts.RecapText(msg) != "" {
			assistants = append(assistants, msg)
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()

	if len(assistants) == 0 {
		return &contracts.SessionRecapManualInput{Generation: gen, Previous: prev}, nil
	}
	partial := false
	if len(assistants) > maxTurns {
		partial = true
		assistants = assistants[:maxTurns]
	}
	// 反转为时间升序。
	for i, j := 0, len(assistants)-1; i < j; i, j = i+1, j-1 {
		assistants[i], assistants[j] = assistants[j], assistants[i]
	}

	turns := make([]contracts.RecapTurn, 0, len(assistants))
	for _, assistant := range assistants {
		userText, _ := loadTurnUserTextInTx(ctx, tx, id, assistant.TurnID, assistant.Seq, false)
		turns = append(turns, contracts.RecapTurn{
			User:      userText,
			Assistant: contracts.RecapText(assistant),
		})
	}
	last := assistants[len(assistants)-1]
	return &contracts.SessionRecapManualInput{
		Generation:   gen,
		LatestTurnID: last.TurnID,
		LatestSeq:    last.Seq,
		Previous:     prev,
		Turns:        turns,
		Partial:      partial,
	}, nil
}

// SaveManualSessionRecap 在按需手动刷新场景下原子插入或更新独立回顾，仍受历史代次守卫保护。
func (s *SQLiteStore) SaveManualSessionRecap(ctx context.Context, id string, generation uint64, recap *corev1.SessionRecap) (bool, error) {
	if recap.GetThroughSeq() == 0 || recap.GetThroughTurnId() == "" {
		return false, contracts.ErrInvalidArgument
	}
	raw, err := protojson.Marshal(recap)
	if err != nil {
		return false, err
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	result, err := s.sqlDB.ExecContext(ctx, `
INSERT INTO session_recaps(session_id, generation, valid_after, latest_turn_id, latest_seq, recap_json)
SELECT session_id, 0, 0, ?, ?, ? FROM sessions WHERE session_id=? AND parent_session_id='' AND subsession_depth=0
ON CONFLICT(session_id) DO UPDATE SET
 latest_turn_id=excluded.latest_turn_id,
 latest_seq=excluded.latest_seq,
 recap_json=excluded.recap_json
WHERE session_recaps.generation=?`, recap.ThroughTurnId, recap.ThroughSeq, string(raw), id, generation)
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	return n == 1, err
}

// LoadRecentVisibleTurns 按时间升序返回指定会话最近最多 maxTurns 轮可见问答（供标题重生成与智能标签建议复用）。
func (s *SQLiteStore) LoadRecentVisibleTurns(ctx context.Context, id string, maxTurns int) ([]contracts.RecapTurn, error) {
	if maxTurns <= 0 {
		maxTurns = 3
	}
	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	rows, err := tx.QueryContext(ctx, `SELECT message_id,session_id,turn_id,role,blocks_proto,seq,created_unix_ms
 FROM messages WHERE session_id=? AND role IN (1, 2) AND superseded_by_seq=0
 ORDER BY seq DESC LIMIT ?`, id, maxTurns*4)
	if err != nil {
		return nil, err
	}
	var msgs []*contracts.StoredMessage
	for rows.Next() {
		msg, _, sErr := scanStoredMessageWithSize(rows)
		if sErr != nil {
			rows.Close()
			return nil, sErr
		}
		msgs = append(msgs, msg)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()

	// 反转为时间升序并按 turn_id 配对。
	for i, j := 0, len(msgs)-1; i < j; i, j = i+1, j-1 {
		msgs[i], msgs[j] = msgs[j], msgs[i]
	}
	var turns []contracts.RecapTurn
	turnIdx := make(map[string]int)
	for _, msg := range msgs {
		text := contracts.RecapText(msg)
		if text == "" {
			continue
		}
		key := msg.TurnID
		if key == "" {
			key = msg.MessageID
		}
		idx, ok := turnIdx[key]
		if !ok {
			idx = len(turns)
			turnIdx[key] = idx
			turns = append(turns, contracts.RecapTurn{})
		}
		if msg.Role == corev1.MessageRole_MESSAGE_ROLE_USER {
			if turns[idx].User == "" {
				turns[idx].User = text
			}
		} else if msg.Role == corev1.MessageRole_MESSAGE_ROLE_ASSISTANT {
			if turns[idx].Assistant == "" {
				turns[idx].Assistant = text
			} else {
				turns[idx].Assistant += "\n" + text
			}
		}
	}
	if len(turns) > maxTurns {
		turns = turns[len(turns)-maxTurns:]
	}
	return turns, nil
}

// UpdateSessionCompaction 持久化最近一次 Bamboo 上下文压缩摘要锚点，供休眠冷恢复续聊继承。
func (s *SQLiteStore) UpdateSessionCompaction(ctx context.Context, sessionID string, compactedThroughSeq uint64, summary string) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	res, err := s.sqlDB.ExecContext(ctx, `UPDATE sessions SET compacted_through_seq = ?, compaction_summary = ? WHERE session_id = ?`, int64(compactedThroughSeq), summary, sessionID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return contracts.ErrNotFound
	}
	return nil
}

// SetSessionAutoTagState 更新会话自动打标状态（0=未执行、1=已自动推荐、2=用户移除后不再自动复打）。
func (s *SQLiteStore) SetSessionAutoTagState(ctx context.Context, sessionID string, state int) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	res, err := s.sqlDB.ExecContext(ctx, `UPDATE sessions SET auto_tag_state = ? WHERE session_id = ?`, state, sessionID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return contracts.ErrNotFound
	}
	return nil
}
