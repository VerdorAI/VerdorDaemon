package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 私有投递记录列定义与扫描辅助
// ==============================

var _ contracts.DeliveryStore = (*SQLiteStore)(nil)

const deliveryColumns = `session_id, client_cmd_id, client_id, client_kind, intent, target_turn_id, text, state, turn_id, seq, payload_json`

func scanDelivery(row interface{ Scan(...any) error }) (contracts.DeliveryRecord, error) {
	var (
		r           contracts.DeliveryRecord
		payloadJSON string
	)
	if err := row.Scan(&r.SessionID, &r.ClientCmdID, &r.ClientID, &r.ClientKind, &r.Intent, &r.TargetTurnID, &r.Text, &r.State, &r.TurnID, &r.Seq, &payloadJSON); err != nil {
		return r, err
	}
	if err := applyDeliveryPayloadJSON(&r, payloadJSON); err != nil {
		return r, err
	}
	return r, nil
}

// ==============================
// 导出运行中消息投递队列读写方法（design/0054）
// ==============================

// GetDelivery 查询原始受理记录及其当前状态；命令不存在时返回 nil, nil。
func (s *SQLiteStore) GetDelivery(ctx context.Context, sessionID, cmdID string) (*contracts.DeliveryRecord, error) {
	r, err := scanDelivery(s.sqlDB.QueryRowContext(ctx, `SELECT `+deliveryColumns+`
FROM session_deliveries WHERE session_id = ? AND client_cmd_id = ?`, sessionID, cmdID))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get delivery: %w", err)
	}
	return &r, nil
}

// RecoverInterruptedDeliveries 在常驻 Daemon 获得主机排他锁后、启动 Actor 前调用。
// 只有原进程能知道发包是否成功；不重放、不伪造已送达，也不触碰真正的待发项。
func (s *SQLiteStore) RecoverInterruptedDeliveries(ctx context.Context) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	_, err := s.sqlDB.ExecContext(ctx, `UPDATE session_deliveries SET state='unknown' WHERE state='dispatching'`)
	if err != nil {
		return fmt.Errorf("recover interrupted deliveries: %w", err)
	}
	return nil
}

// ListDeliveries 按受理顺序返回未执行、在途及尚未被用户核对的记录。
func (s *SQLiteStore) ListDeliveries(ctx context.Context, sessionID string) ([]contracts.DeliveryRecord, error) {
	return queryDeliveries(ctx, s.sqlDB, sessionID)
}

func queryDeliveries(ctx context.Context, q queryRower, sessionID string) ([]contracts.DeliveryRecord, error) {
	rows, err := q.QueryContext(ctx, `SELECT `+deliveryColumns+`
FROM session_deliveries WHERE session_id = ? AND state IN ('pending','dispatching','unknown','rejected') ORDER BY seq`, sessionID)
	if err != nil {
		return nil, fmt.Errorf("list deliveries: %w", err)
	}
	defer rows.Close()
	var records []contracts.DeliveryRecord
	for rows.Next() {
		r, err := scanDelivery(rows)
		if err != nil {
			return nil, fmt.Errorf("scan delivery: %w", err)
		}
		records = append(records, r)
	}
	return records, rows.Err()
}

// AppendDeliveryTx 原子写入受理事件和投递记录。同键重试只核对不可变的身份与请求内容。
func (s *SQLiteStore) AppendDeliveryTx(ctx context.Context, record contracts.DeliveryRecord, event *contracts.StoredEvent) (uint64, error) {
	if strings.TrimSpace(record.SessionID) == "" || strings.TrimSpace(record.ClientCmdID) == "" || event == nil {
		return 0, fmt.Errorf("%w: session_id, client_cmd_id and delivery event are required", contracts.ErrInvalidArgument)
	}
	if (record.State != "pending" && record.State != "dispatching") || record.TurnID != "" {
		return 0, fmt.Errorf("%w: invalid initial delivery state or turn_id", contracts.ErrInvalidArgument)
	}

	payloadJSON, err := encodeDeliveryPayloadJSON(record)
	if err != nil {
		return 0, err
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	old, err := s.GetDelivery(ctx, record.SessionID, record.ClientCmdID)
	if err != nil {
		return 0, err
	}
	if old != nil {
		oldPayloadJSON, encErr := encodeDeliveryPayloadJSON(*old)
		if encErr != nil {
			return 0, encErr
		}
		if old.ClientID != record.ClientID || old.ClientKind != record.ClientKind || old.Intent != record.Intent ||
			old.TargetTurnID != record.TargetTurnID || old.Text != record.Text || oldPayloadJSON != payloadJSON {
			return 0, fmt.Errorf("%w: delivery command %q has different identity or payload", contracts.ErrAlreadyExists, record.ClientCmdID)
		}
		return old.Seq, nil
	}

	return s.appendEventTxLocked(ctx, record.SessionID, event, nil, nil, func(tx *sql.Tx, seq uint64) error {
		_, err := tx.ExecContext(ctx, `INSERT INTO session_deliveries (`+deliveryColumns+`) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			record.SessionID, record.ClientCmdID, record.ClientID, record.ClientKind, record.Intent, record.TargetTurnID,
			record.Text, record.State, record.TurnID, seq, payloadJSON)
		if err != nil {
			return fmt.Errorf("insert delivery: %w", err)
		}
		return nil
	})
}

// UpdateDeliveriesTx 批量清除待发项或记录驱动结果；任一命令不匹配时整批及事件回滚。
func (s *SQLiteStore) UpdateDeliveriesTx(ctx context.Context, sessionID string, ids []string, state string, event *contracts.StoredEvent) (uint64, error) {
	if strings.TrimSpace(sessionID) == "" || len(ids) == 0 || event == nil {
		return 0, fmt.Errorf("%w: session_id, delivery ids and event are required", contracts.ErrInvalidArgument)
	}
	var fromStates []string
	switch state {
	case "acknowledged":
		// 复用 v18 终态 cleared。用户核对只消除提醒，不能修改在途/待发项。
		if len(ids) != 1 {
			return 0, fmt.Errorf("%w: expected one delivery issue", contracts.ErrInvalidArgument)
		}
		s.writeMu.Lock()
		defer s.writeMu.Unlock()
		return s.appendEventTxLocked(ctx, sessionID, event, nil, nil, func(tx *sql.Tx, _ uint64) error {
			res, err := tx.ExecContext(ctx, `UPDATE session_deliveries SET state='cleared' WHERE session_id=? AND client_cmd_id=? AND state IN ('unknown','rejected')`, sessionID, ids[0])
			if err != nil {
				return err
			}
			n, err := res.RowsAffected()
			if err != nil {
				return err
			}
			if n != 1 {
				return fmt.Errorf("%w: delivery is not awaiting review", contracts.ErrPreconditionFailed)
			}
			return nil
		})
	case "withdrawn":
		fromStates, state = []string{"pending"}, "cleared"
	case "dispatching":
		fromStates = []string{"pending"}
	case "cleared":
		fromStates = []string{"pending", "dispatching"}
	case "rejected":
		fromStates = []string{"pending", "dispatching"}
	case "accepted", "unknown":
		fromStates = []string{"dispatching"}
	default:
		return 0, fmt.Errorf("%w: invalid delivery transition to %q", contracts.ErrInvalidArgument, state)
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	return s.appendEventTxLocked(ctx, sessionID, event, nil, nil, transitionDeliveriesFromAny(ctx, sessionID, ids, fromStates, state, ""))
}

// 条件更新同时防止重复 ID、并发清除和后继回合重复消费。
func transitionDeliveries(ctx context.Context, sessionID string, ids []string, from, to, turnID string) eventMutation {
	return transitionDeliveriesFromAny(ctx, sessionID, ids, []string{from}, to, turnID)
}

func transitionDeliveriesFromAny(ctx context.Context, sessionID string, ids []string, fromStates []string, to, turnID string) eventMutation {
	return func(tx *sql.Tx, _ uint64) error {
		placeholders := strings.Repeat("?,", len(fromStates))
		placeholders = strings.TrimSuffix(placeholders, ",")
		query := `UPDATE session_deliveries SET state = ?, turn_id = ?
WHERE session_id = ? AND client_cmd_id = ? AND state IN (` + placeholders + `)`
		for _, id := range ids {
			args := make([]any, 0, 4+len(fromStates))
			args = append(args, to, turnID, sessionID, id)
			for _, st := range fromStates {
				args = append(args, st)
			}
			result, err := tx.ExecContext(ctx, query, args...)
			if err != nil {
				return fmt.Errorf("update delivery %q: %w", id, err)
			}
			n, err := result.RowsAffected()
			if err != nil {
				return fmt.Errorf("count updated deliveries: %w", err)
			}
			if n != 1 {
				return fmt.Errorf("%w: delivery %q missing or not in %v", contracts.ErrInvalidArgument, id, fromStates)
			}
		}
		return nil
	}
}
