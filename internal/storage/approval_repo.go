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
)

// ==============================
// 导出审批仓储方法
// ==============================

// RecordApproval 插入一条新的人机协同工具审批请求记录。
// rec 必须非 nil 且包含非空的 ApprovalID 与 SessionID，否则返回 [contracts.ErrInvalidArgument]；
// 若 Status 为空默认设为 "pending"，若 CreatedUnixMs 为 0 自动填充当前时间；
// 主键冲突时返回包装了 [contracts.ErrAlreadyExists] 的错误。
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

// ResolveApproval 在事务内以严格先决胜出（First-Decision-Wins）语义通过条件 UPDATE
// 将 pending 审批原子迁移至 resolved 状态。
//
// 首个成功抢占的调用方返回 (最终记录, false, nil)；随后到达的并发调用方返回
// (已生效的获胜记录, true, nil)；approvalID 为空时返回 [contracts.ErrInvalidArgument]，
// 记录不存在时返回 [contracts.ErrNotFound]。
func (s *SQLiteStore) ResolveApproval(
	ctx context.Context,
	approvalID string,
	decision contracts.ApprovalDecision,
	resolvedByClientID string,
	resolvedUnixMs int64,
) (*contracts.ApprovalRecord, bool, error) {
	return s.resolveApprovalTx(ctx, "", approvalID, decision, resolvedByClientID, resolvedUnixMs)
}

// ResolveApprovalForSession 在事务内按 (approval_id, session_id) 原子条件更新 pending 审批，
// 严防错误会话提前消费归属于其他会话的待审批记录。
// 当 sessionID 非空且记录不属于该会话时返回 [contracts.ErrNotFound] 且绝不修改数据库行。
func (s *SQLiteStore) ResolveApprovalForSession(
	ctx context.Context,
	sessionID string,
	approvalID string,
	decision contracts.ApprovalDecision,
	resolvedByClientID string,
	resolvedUnixMs int64,
) (*contracts.ApprovalRecord, bool, error) {
	return s.resolveApprovalTx(ctx, strings.TrimSpace(sessionID), approvalID, decision, resolvedByClientID, resolvedUnixMs)
}

func (s *SQLiteStore) resolveApprovalTx(
	ctx context.Context,
	sessionID string,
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

	var res sql.Result
	if sessionID != "" {
		res, err = tx.ExecContext(ctx, `
UPDATE approvals SET
	status = 'resolved',
	decision = ?,
	updated_input_json = ?,
	decision_reason = ?,
	resolved_by_client_id = ?,
	resolved_unix_ms = ?
WHERE approval_id = ? AND session_id = ? AND status = 'pending'`,
			int32(decision.Kind),
			decision.UpdatedInputJSON,
			decision.Reason,
			resolvedByClientID,
			resolvedUnixMs,
			approvalID,
			sessionID,
		)
	} else {
		res, err = tx.ExecContext(ctx, `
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
	}
	if err != nil {
		return nil, false, fmt.Errorf("update approval %q: %w", approvalID, err)
	}

	affected, err := res.RowsAffected()
	if err != nil {
		return nil, false, err
	}

	var rec *contracts.ApprovalRecord
	if sessionID != "" {
		rec, err = queryApprovalRowForSession(ctx, tx, approvalID, sessionID)
	} else {
		rec, err = queryApprovalRow(ctx, tx, approvalID)
	}
	if err != nil {
		return nil, false, err
	}

	if err := tx.Commit(); err != nil {
		return nil, false, fmt.Errorf("commit resolve approval tx: %w", err)
	}

	alreadyResolved := affected == 0
	return rec, alreadyResolved, nil
}

// ListPendingApprovals 按创建时间升序返回 sessionID 当前所有仍处于 pending 状态的审批记录。
// 当 sessionID 为空时返回 [contracts.ErrInvalidArgument]。
func (s *SQLiteStore) ListPendingApprovals(ctx context.Context, sessionID string) ([]*contracts.ApprovalRecord, error) {
	if strings.TrimSpace(sessionID) == "" {
		return nil, fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}
	return queryPendingApprovals(ctx, s.sqlDB, sessionID)
}

// ==============================
// 私有审批查询与行扫描辅助
// ==============================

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

func queryApprovalRowForSession(ctx context.Context, q queryRower, approvalID, sessionID string) (*contracts.ApprovalRecord, error) {
	row := q.QueryRowContext(ctx, selectApprovalColumns+` FROM approvals WHERE approval_id = ? AND session_id = ?`, approvalID, sessionID)
	rec, err := scanApprovalRecord(row)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("%w: approval %q does not belong to session %q", contracts.ErrNotFound, approvalID, sessionID)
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
