package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/protobuf/proto"
)

// ==============================
// 导出跨渠道对话接续与运行段仓储方法（design/0050）
// ==============================

var _ contracts.ContinuationStore = (*SQLiteStore)(nil)

const (
	defaultContinuationStreamLimit = 200
	maxContinuationStreamLimit     = 1000
)

// StreamActiveMessagesForContinuation 在一致性只读事务内按 (seq ASC, created_unix_ms ASC, message_id ASC)
// 复合游标分页读取 superseded_by_seq = 0 AND seq <= cutoffSeq 的主线消息，并按 session_turn_segments 附带各轮运行段署名。
func (s *SQLiteStore) StreamActiveMessagesForContinuation(
	ctx context.Context,
	sessionID string,
	cutoffSeq uint64,
	after *contracts.ActiveMessageCursor,
	limit int,
) ([]*contracts.StoredMessage, *contracts.ActiveMessageCursor, bool, error) {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return nil, nil, false, fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}
	effectiveLimit := limit
	if effectiveLimit <= 0 {
		effectiveLimit = defaultContinuationStreamLimit
	}
	if effectiveLimit > maxContinuationStreamLimit {
		effectiveLimit = maxContinuationStreamLimit
	}

	tx, err := s.sqlDB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, nil, false, fmt.Errorf("begin stream active messages tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if err := ensureSessionExistsQuery(ctx, tx, sid); err != nil {
		return nil, nil, false, err
	}

	query := `
SELECT message_id, session_id, turn_id, role, blocks_proto, seq, created_unix_ms
FROM messages
WHERE session_id = ? AND superseded_by_seq = 0 AND seq <= ?`
	args := []any{sid, int64(cutoffSeq)}

	if after != nil {
		query += `
  AND (
      seq > ?
      OR (seq = ? AND created_unix_ms > ?)
      OR (seq = ? AND created_unix_ms = ? AND message_id > ?)
  )`
		args = append(args,
			int64(after.Seq),
			int64(after.Seq), after.CreatedUnixMs,
			int64(after.Seq), after.CreatedUnixMs, after.MessageID,
		)
	}
	query += ` ORDER BY seq ASC, created_unix_ms ASC, message_id ASC LIMIT ?`
	args = append(args, effectiveLimit+1)

	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, nil, false, fmt.Errorf("stream active messages for continuation: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []*contracts.StoredMessage
	hasMore := false
	for rows.Next() {
		m, _, scanErr := scanStoredMessageWithSize(rows)
		if scanErr != nil {
			return nil, nil, false, scanErr
		}
		if len(out) >= effectiveLimit {
			hasMore = true
			break
		}
		out = append(out, m)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, false, fmt.Errorf("iterate stream active messages: %w", err)
	}

	if err := hydrateMessagesTurnSegments(ctx, tx, sid, out); err != nil {
		return nil, nil, false, err
	}

	var nextCursor *contracts.ActiveMessageCursor
	if len(out) > 0 {
		last := out[len(out)-1]
		nextCursor = &contracts.ActiveMessageCursor{
			Seq:           last.Seq,
			CreatedUnixMs: last.CreatedUnixMs,
			MessageID:     last.MessageID,
		}
	}
	return out, nextCursor, hasMore, nil
}

// ListSessionSegments 按 segment_id 升序返回指定会话的全部运行段记录。
func (s *SQLiteStore) ListSessionSegments(ctx context.Context, sessionID string) ([]*contracts.SessionSegmentRecord, error) {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return nil, fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}

	rows, err := s.sqlDB.QueryContext(ctx, selectSegmentColumns+`
FROM session_segments
WHERE session_id = ?
ORDER BY segment_id ASC`, sid)
	if err != nil {
		return nil, fmt.Errorf("list session segments %q: %w", sid, err)
	}
	defer func() { _ = rows.Close() }()

	var out []*contracts.SessionSegmentRecord
	for rows.Next() {
		rec, scanErr := scanSessionSegment(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate session segments %q: %w", sid, err)
	}
	return out, nil
}

// GetActiveSessionSegment 返回指定会话当前唯一 active 运行段；未建段或无活跃段时返回 nil, nil。
func (s *SQLiteStore) GetActiveSessionSegment(ctx context.Context, sessionID string) (*contracts.SessionSegmentRecord, error) {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return nil, fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}

	row := s.sqlDB.QueryRowContext(ctx, selectSegmentColumns+`
FROM session_segments
WHERE session_id = ? AND state = ?`, sid, contracts.SessionSegmentStateActive)
	rec, err := scanSessionSegment(row)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("get active session segment %q: %w", sid, err)
	}
	return rec, nil
}

// GetTurnSegment 返回指定轮次的归属段记录；不存在时返回 nil, nil。
func (s *SQLiteStore) GetTurnSegment(ctx context.Context, sessionID, turnID string) (*contracts.TurnSegmentRecord, error) {
	sid := strings.TrimSpace(sessionID)
	tid := strings.TrimSpace(turnID)
	if sid == "" || tid == "" {
		return nil, fmt.Errorf("%w: session_id and turn_id are required", contracts.ErrInvalidArgument)
	}

	var (
		rec         contracts.TurnSegmentRecord
		segID       int64
		harnessKind int32
	)
	err := s.sqlDB.QueryRowContext(ctx, `
SELECT session_id, turn_id, segment_id, provider_id, account_id, harness_kind, model_provider, model_id, created_unix_ms
FROM session_turn_segments
WHERE session_id = ? AND turn_id = ?`, sid, tid).Scan(
		&rec.SessionID,
		&rec.TurnID,
		&segID,
		&rec.ProviderID,
		&rec.AccountID,
		&harnessKind,
		&rec.ModelProvider,
		&rec.ModelID,
		&rec.CreatedUnixMs,
	)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("get turn segment (%s/%s): %w", sid, tid, err)
	}
	rec.SegmentID = uint64(segID)
	rec.HarnessKind = corev1.HarnessKind(harnessKind)
	rec.ProviderID = contracts.ResolveEffectiveProviderID(rec.ProviderID, rec.HarnessKind)
	rec.AccountID = contracts.NormalizeAccountID(rec.AccountID)
	return &rec, nil
}

// RecordTurnSegment 在用户回合启动时幂等写入轮次归属段与当轮模型快照。
// 使用 ON CONFLICT(session_id, turn_id) DO NOTHING 仅忽略重复写入，同时完整保留外键与 CHECK 约束拦截。
func (s *SQLiteStore) RecordTurnSegment(ctx context.Context, rec contracts.TurnSegmentRecord) error {
	sid := strings.TrimSpace(rec.SessionID)
	tid := strings.TrimSpace(rec.TurnID)
	if sid == "" || tid == "" || rec.SegmentID == 0 {
		return fmt.Errorf("%w: session_id, turn_id and segment_id are required", contracts.ErrInvalidArgument)
	}
	created := rec.CreatedUnixMs
	if created == 0 {
		created = time.Now().UnixMilli()
	}
	providerID := contracts.ResolveEffectiveProviderID(rec.ProviderID, rec.HarnessKind)
	accountID := contracts.NormalizeAccountID(rec.AccountID)

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	if _, err := s.sqlDB.ExecContext(ctx, `
INSERT INTO session_turn_segments (
	session_id, turn_id, segment_id, provider_id, account_id, harness_kind, model_provider, model_id, created_unix_ms
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(session_id, turn_id) DO NOTHING`,
		sid,
		tid,
		int64(rec.SegmentID),
		providerID,
		accountID,
		int32(rec.HarnessKind),
		strings.TrimSpace(rec.ModelProvider),
		strings.TrimSpace(rec.ModelID),
		created,
	); err != nil {
		return fmt.Errorf("record turn segment (%s/%s -> seg %d): %w", sid, tid, rec.SegmentID, err)
	}
	return nil
}

// PrepareContinuationSegmentTx 在单一写事务内原子执行幂等检查、存量会话懒回填初始段及活跃轮次、
// 核验当前活跃段匹配 ExpectedSourceID，并登记 preparing 候选段与 opening_target 接续操作。
func (s *SQLiteStore) PrepareContinuationSegmentTx(
	ctx context.Context,
	params contracts.PrepareContinuationSegmentParams,
) (*contracts.PrepareContinuationSegmentResult, error) {
	sid := strings.TrimSpace(params.SessionID)
	opID := strings.TrimSpace(params.Operation.OperationID)
	digest := strings.TrimSpace(params.Operation.RequestDigestSHA256)
	targetNS := strings.TrimSpace(params.TargetSegment.NamespaceKey)
	if sid == "" || opID == "" || digest == "" || targetNS == "" {
		return nil, fmt.Errorf("%w: session_id, operation_id, request_digest_sha256 and target namespace_key are required", contracts.ErrInvalidArgument)
	}

	now := params.TimestampUnixMs
	if now == 0 {
		now = time.Now().UnixMilli()
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin prepare continuation tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	sess, err := querySessionRow(ctx, tx, sid)
	if err != nil {
		return nil, err
	}

	// 1. 按 (session_id, operation_id) 执行幂等检查。
	existingOp, err := queryContinuationOperationTx(ctx, tx, sid, opID)
	if err == nil {
		if existingOp.RequestDigestSHA256 == digest {
			return &contracts.PrepareContinuationSegmentResult{
				SourceSegmentID: existingOp.SourceSegmentID,
				TargetSegmentID: existingOp.TargetSegmentID,
				Operation:       existingOp,
				Duplicate:       true,
			}, nil
		}
		return nil, fmt.Errorf("%w: continuation operation %q request digest mismatch", contracts.ErrAlreadyExists, opID)
	}
	if !errors.Is(err, contracts.ErrNotFound) {
		return nil, err
	}

	// 2. 若会话尚未建段，从 sessions 主表懒建 segment_id = 1 并批量回填活跃轮次归属。
	var (
		segCount     int64
		maxSegmentID int64
	)
	if err := tx.QueryRowContext(ctx, `
SELECT COUNT(*), COALESCE(MAX(segment_id), 0)
FROM session_segments WHERE session_id = ?`, sid).Scan(&segCount, &maxSegmentID); err != nil {
		return nil, fmt.Errorf("query session segments summary %q: %w", sid, err)
	}

	var sourceSegmentID uint64
	if segCount == 0 {
		if params.ExpectedSourceID != 0 && params.ExpectedSourceID != 1 {
			return nil, fmt.Errorf("%w: expected source segment %d for unsegmented session %q", contracts.ErrPreconditionFailed, params.ExpectedSourceID, sid)
		}
		if err := lazyBackfillInitialSegmentTx(ctx, tx, sess, params, now); err != nil {
			return nil, err
		}
		sourceSegmentID = 1
		maxSegmentID = 1
	} else {
		var activeSegID int64
		err := tx.QueryRowContext(ctx, `
SELECT segment_id FROM session_segments
WHERE session_id = ? AND state = ?`, sid, contracts.SessionSegmentStateActive).Scan(&activeSegID)
		if err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return nil, fmt.Errorf("%w: session %q has no active segment", contracts.ErrPreconditionFailed, sid)
			}
			return nil, fmt.Errorf("query active segment %q: %w", sid, err)
		}
		sourceSegmentID = uint64(activeSegID)
		if params.ExpectedSourceID > 0 && sourceSegmentID != params.ExpectedSourceID {
			return nil, fmt.Errorf("%w: active segment %d does not match expected %d", contracts.ErrPreconditionFailed, sourceSegmentID, params.ExpectedSourceID)
		}
	}

	// 3. 分配新目标段号并插入 preparing 候选段。
	targetSegmentID := uint64(maxSegmentID) + 1
	targetProvider := contracts.ResolveEffectiveProviderID(params.TargetSegment.ProviderID, params.TargetSegment.HarnessKind)
	targetLaunch := strings.TrimSpace(params.TargetSegment.LaunchProfileJSON)
	if targetLaunch == "" {
		targetLaunch = "{}"
	}
	targetConfigJSON, err := marshalConfigOptions(params.TargetSegment.ConfigOptions)
	if err != nil {
		return nil, err
	}

	if _, err := tx.ExecContext(ctx, `
INSERT INTO session_segments (
	session_id, segment_id, prev_segment_id, provider_id, harness_kind,
	model_provider, model_id, account_ref, recipient_label, namespace_key,
	external_session_id, external_session_path, launch_profile_json, config_options_json,
	start_seq, end_seq, state, created_unix_ms, activated_unix_ms, closed_unix_ms
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 0, ?, ?, 0, 0)`,
		sid,
		int64(targetSegmentID),
		int64(sourceSegmentID),
		targetProvider,
		int32(params.TargetSegment.HarnessKind),
		strings.TrimSpace(params.TargetSegment.ModelProvider),
		strings.TrimSpace(params.TargetSegment.ModelID),
		strings.TrimSpace(params.TargetSegment.AccountRef),
		strings.TrimSpace(params.TargetSegment.RecipientLabel),
		targetNS,
		strings.TrimSpace(params.TargetSegment.ExternalSessionID),
		strings.TrimSpace(params.TargetSegment.ExternalSessionPath),
		targetLaunch,
		targetConfigJSON,
		contracts.SessionSegmentStatePreparing,
		now,
	); err != nil {
		if isUniqueConstraintError(err) {
			if strings.Contains(strings.ToLower(err.Error()), "session_segments.session_id") {
				return nil, fmt.Errorf("%w: session %q already has a preparing segment", contracts.ErrPreconditionFailed, sid)
			}
			return nil, fmt.Errorf("%w: insert target segment %d: %v", contracts.ErrAlreadyExists, targetSegmentID, err)
		}
		return nil, fmt.Errorf("insert target segment %d: %w", targetSegmentID, err)
	}

	// 4. 插入接续操作账本（默认进入 opening_target 阶段）。
	opPhase := params.Operation.Phase
	if opPhase == corev1.ContinuationPhase_CONTINUATION_PHASE_UNSPECIFIED {
		opPhase = corev1.ContinuationPhase_CONTINUATION_PHASE_OPENING_TARGET
	}
	opRec := params.Operation
	opRec.SessionID = sid
	opRec.OperationID = opID
	opRec.SourceSegmentID = sourceSegmentID
	opRec.TargetSegmentID = targetSegmentID
	opRec.RequestDigestSHA256 = digest
	opRec.Phase = opPhase
	opRec.CreatedUnixMs = now
	opRec.UpdatedUnixMs = now
	opRec.CompletedUnixMs = 0

	if _, err := tx.ExecContext(ctx, `
INSERT INTO session_continuations (
	session_id, operation_id, client_id, source_segment_id, target_segment_id,
	mode, history_version, cutoff_turn_id, cutoff_seq, request_digest_sha256,
	recipient_fingerprint, phase, target_turn_id, target_ack_ref,
	error_code, error_message, created_unix_ms, updated_unix_ms, completed_unix_ms
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0)`,
		opRec.SessionID,
		opRec.OperationID,
		strings.TrimSpace(opRec.ClientID),
		int64(opRec.SourceSegmentID),
		int64(opRec.TargetSegmentID),
		int32(opRec.Mode),
		strings.TrimSpace(opRec.HistoryVersion),
		strings.TrimSpace(opRec.CutoffTurnID),
		int64(opRec.CutoffSeq),
		opRec.RequestDigestSHA256,
		strings.TrimSpace(opRec.RecipientFingerprint),
		contracts.ContinuationPhaseToDB(opRec.Phase),
		strings.TrimSpace(opRec.TargetTurnID),
		strings.TrimSpace(opRec.TargetAckRef),
		continuationErrorCodeToDB(opRec.ErrorCode),
		opRec.ErrorMessage,
		opRec.CreatedUnixMs,
		opRec.UpdatedUnixMs,
	); err != nil {
		if isUniqueConstraintError(err) {
			return nil, fmt.Errorf("%w: insert continuation operation %q: %v", contracts.ErrAlreadyExists, opID, err)
		}
		return nil, fmt.Errorf("insert continuation operation %q: %w", opID, err)
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit prepare continuation tx: %w", err)
	}
	return &contracts.PrepareContinuationSegmentResult{
		SourceSegmentID: sourceSegmentID,
		TargetSegmentID: targetSegmentID,
		Operation:       &opRec,
		Duplicate:       false,
	}, nil
}

// UpdateContinuationDispatchingTx 在向目标发送首轮前条件更新候选段外部定位句柄并将操作推进至 dispatching 阶段。
func (s *SQLiteStore) UpdateContinuationDispatchingTx(
	ctx context.Context,
	sessionID, operationID string,
	targetSegmentID uint64,
	externalID, externalPath, launchProfileJSON, targetTurnID string,
	nowMs int64,
) error {
	sid := strings.TrimSpace(sessionID)
	opID := strings.TrimSpace(operationID)
	if sid == "" || opID == "" || targetSegmentID == 0 {
		return fmt.Errorf("%w: session_id, operation_id and target_segment_id are required", contracts.ErrInvalidArgument)
	}
	if nowMs == 0 {
		nowMs = time.Now().UnixMilli()
	}

	extID := strings.TrimSpace(externalID)
	extPath := strings.TrimSpace(externalPath)
	launchJSON := strings.TrimSpace(launchProfileJSON)
	turnID := strings.TrimSpace(targetTurnID)

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin update continuation dispatching tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	res, err := tx.ExecContext(ctx, `
UPDATE session_segments
SET external_session_id   = CASE WHEN ? <> '' THEN ? ELSE external_session_id END,
    external_session_path = CASE WHEN ? <> '' THEN ? ELSE external_session_path END,
    launch_profile_json   = CASE WHEN ? <> '' THEN ? ELSE launch_profile_json END
WHERE session_id = ? AND segment_id = ? AND state = ?`,
		extID, extID,
		extPath, extPath,
		launchJSON, launchJSON,
		sid, int64(targetSegmentID), contracts.SessionSegmentStatePreparing,
	)
	if err != nil {
		if isUniqueConstraintError(err) {
			return fmt.Errorf("%w: target segment handle conflict: %v", contracts.ErrAlreadyExists, err)
		}
		return fmt.Errorf("update preparing segment handle (%s/%d): %w", sid, targetSegmentID, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return fmt.Errorf("%w: target segment (%s/%d) is not preparing", contracts.ErrPreconditionFailed, sid, targetSegmentID)
	}

	opRes, err := tx.ExecContext(ctx, `
UPDATE session_continuations
SET phase = ?,
    target_turn_id = CASE WHEN ? <> '' THEN ? ELSE target_turn_id END,
    updated_unix_ms = ?
WHERE session_id = ? AND operation_id = ? AND target_segment_id = ?
  AND phase IN (?, ?, ?)`,
		contracts.ContinuationPhaseDBDispatching,
		turnID, turnID,
		nowMs,
		sid, opID, int64(targetSegmentID),
		contracts.ContinuationPhaseDBPreparing,
		contracts.ContinuationPhaseDBOpeningTarget,
		contracts.ContinuationPhaseDBDispatching,
	)
	if err != nil {
		return fmt.Errorf("update continuation dispatching (%s/%s): %w", sid, opID, err)
	}
	opRows, err := opRes.RowsAffected()
	if err != nil {
		return err
	}
	if opRows != 1 {
		return fmt.Errorf("%w: continuation operation (%s/%s) cannot transition to dispatching", contracts.ErrPreconditionFailed, sid, opID)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit update continuation dispatching tx: %w", err)
	}
	return nil
}

// CommitContinuationSegmentTx 收到目标首轮接纳回执后，在单一写事务内原子执行：
// 关闭源段、激活目标段、断言唯一 active 段、写入切换标记与首轮归属、分配单调 seq 写入事件与用户消息、
// 收敛操作账本并同步刷新 sessions 主表投影。
func (s *SQLiteStore) CommitContinuationSegmentTx(
	ctx context.Context,
	params contracts.CommitContinuationSegmentParams,
) (*contracts.CommitContinuationSegmentResult, error) {
	sid := strings.TrimSpace(params.SessionID)
	opID := strings.TrimSpace(params.OperationID)
	if sid == "" || opID == "" || params.SourceSegmentID == 0 || params.TargetSegmentID == 0 || params.SourceSegmentID == params.TargetSegmentID {
		return nil, fmt.Errorf("%w: session_id, operation_id, and distinct source/target segment_id are required", contracts.ErrInvalidArgument)
	}
	now := params.TimestampUnixMs
	if now == 0 {
		now = time.Now().UnixMilli()
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin commit continuation tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	sess, err := querySessionRow(ctx, tx, sid)
	if err != nil {
		return nil, err
	}

	sourceSeg, err := querySessionSegmentTx(ctx, tx, sid, params.SourceSegmentID)
	if err != nil {
		if errors.Is(err, contracts.ErrNotFound) {
			return nil, fmt.Errorf("%w: source segment %d not found", contracts.ErrPreconditionFailed, params.SourceSegmentID)
		}
		return nil, err
	}
	targetSeg, err := querySessionSegmentTx(ctx, tx, sid, params.TargetSegmentID)
	if err != nil {
		if errors.Is(err, contracts.ErrNotFound) {
			return nil, fmt.Errorf("%w: target segment %d not found", contracts.ErrPreconditionFailed, params.TargetSegmentID)
		}
		return nil, err
	}
	if targetSeg.State != contracts.SessionSegmentStatePreparing {
		return nil, fmt.Errorf("%w: target segment %d state is %q, expected preparing", contracts.ErrPreconditionFailed, params.TargetSegmentID, targetSeg.State)
	}

	opRec, err := queryContinuationOperationTx(ctx, tx, sid, opID)
	if err != nil {
		if errors.Is(err, contracts.ErrNotFound) {
			return nil, fmt.Errorf("%w: continuation operation %q not found", contracts.ErrPreconditionFailed, opID)
		}
		return nil, err
	}

	// 计算本次原子提交分配的单调递增事件序号。
	sourceEndSeq := sess.LatestSeq
	markerSeq := sess.LatestSeq + 1
	finalSeq := markerSeq
	userTurnSeq := markerSeq
	if params.UserTurnCommittedEvent != nil || params.UserMessage != nil {
		userTurnSeq = markerSeq + 1
		finalSeq = userTurnSeq
	}

	// 1. 条件关闭源活跃段（必须恰好命中 1 行）。
	closeRes, err := tx.ExecContext(ctx, `
UPDATE session_segments
SET state = ?, end_seq = ?, closed_unix_ms = ?
WHERE session_id = ? AND segment_id = ? AND state = ?`,
		contracts.SessionSegmentStateClosed,
		int64(sourceEndSeq),
		now,
		sid,
		int64(params.SourceSegmentID),
		contracts.SessionSegmentStateActive,
	)
	if err != nil {
		return nil, fmt.Errorf("close source segment (%s/%d): %w", sid, params.SourceSegmentID, err)
	}
	closeRows, err := closeRes.RowsAffected()
	if err != nil {
		return nil, err
	}
	if closeRows != 1 {
		return nil, fmt.Errorf("%w: source segment (%s/%d) is not active", contracts.ErrPreconditionFailed, sid, params.SourceSegmentID)
	}

	// 2. 条件激活目标候选段（必须恰好命中 1 行）。
	finalExtID := strings.TrimSpace(params.TargetExternalID)
	if finalExtID == "" {
		finalExtID = targetSeg.ExternalSessionID
	}
	finalExtPath := strings.TrimSpace(params.TargetExternalPath)
	if finalExtPath == "" {
		finalExtPath = targetSeg.ExternalSessionPath
	}
	var finalConfigJSON string
	if params.TargetConfigOptions != nil {
		finalConfigJSON, err = marshalConfigOptions(params.TargetConfigOptions)
		if err != nil {
			return nil, err
		}
	} else {
		finalConfigJSON, err = marshalConfigOptions(targetSeg.ConfigOptions)
		if err != nil {
			return nil, err
		}
	}

	actRes, err := tx.ExecContext(ctx, `
UPDATE session_segments
SET state = ?,
    start_seq = ?,
    activated_unix_ms = ?,
    external_session_id = ?,
    external_session_path = ?,
    config_options_json = ?
WHERE session_id = ? AND segment_id = ? AND state = ?`,
		contracts.SessionSegmentStateActive,
		int64(markerSeq),
		now,
		finalExtID,
		finalExtPath,
		finalConfigJSON,
		sid,
		int64(params.TargetSegmentID),
		contracts.SessionSegmentStatePreparing,
	)
	if err != nil {
		if isUniqueConstraintError(err) {
			return nil, fmt.Errorf("%w: activate target segment (%s/%d) constraint conflict: %v", contracts.ErrAlreadyExists, sid, params.TargetSegmentID, err)
		}
		return nil, fmt.Errorf("activate target segment (%s/%d): %w", sid, params.TargetSegmentID, err)
	}
	actRows, err := actRes.RowsAffected()
	if err != nil {
		return nil, err
	}
	if actRows != 1 {
		return nil, fmt.Errorf("%w: target segment (%s/%d) is not preparing", contracts.ErrPreconditionFailed, sid, params.TargetSegmentID)
	}

	// 3. 事务内强断言：当前会话 active 段数量必须严格等于 1。
	var activeCount int64
	if err := tx.QueryRowContext(ctx, `
SELECT COUNT(*) FROM session_segments WHERE session_id = ? AND state = ?`,
		sid, contracts.SessionSegmentStateActive,
	).Scan(&activeCount); err != nil {
		return nil, fmt.Errorf("verify active segment count %q: %w", sid, err)
	}
	if activeCount != 1 {
		return nil, fmt.Errorf("%w: session %q active segment invariant violated (count=%d)", contracts.ErrPreconditionFailed, sid, activeCount)
	}

	// 4. 解析首轮 TurnID、写入 session_turn_segments 与 session_continuation_markers。
	firstTurnID := strings.TrimSpace(params.TargetTurnID)
	if firstTurnID == "" && params.Marker != nil {
		firstTurnID = strings.TrimSpace(params.Marker.FirstTurnID)
	}
	if firstTurnID == "" && params.UserMessage != nil {
		firstTurnID = strings.TrimSpace(params.UserMessage.TurnID)
	}
	if firstTurnID == "" && params.UserTurnCommittedEvent != nil {
		firstTurnID = strings.TrimSpace(params.UserTurnCommittedEvent.TurnID)
	}
	if firstTurnID == "" {
		firstTurnID = strings.TrimSpace(opRec.TargetTurnID)
	}

	targetProvider := contracts.ResolveEffectiveProviderID(targetSeg.ProviderID, targetSeg.HarnessKind)
	sourceProvider := contracts.ResolveEffectiveProviderID(sourceSeg.ProviderID, sourceSeg.HarnessKind)
	targetAccountID := contracts.NormalizeAccountID(targetSeg.AccountRef)
	if params.Marker != nil && strings.TrimSpace(params.Marker.TargetAccountID) != "" {
		targetAccountID = contracts.NormalizeAccountID(params.Marker.TargetAccountID)
	}
	sourceAccountID := contracts.NormalizeAccountID(sourceSeg.AccountRef)
	if params.Marker != nil && strings.TrimSpace(params.Marker.SourceAccountID) != "" {
		sourceAccountID = contracts.NormalizeAccountID(params.Marker.SourceAccountID)
	}

	if firstTurnID != "" {
		turnModelProv := targetSeg.ModelProvider
		turnModelID := targetSeg.ModelID
		if params.UserMessage != nil && params.UserMessage.RequestedModel != nil {
			if p := strings.TrimSpace(params.UserMessage.RequestedModel.GetModelProvider()); p != "" {
				turnModelProv = p
			}
			if m := strings.TrimSpace(params.UserMessage.RequestedModel.GetModelId()); m != "" {
				turnModelID = m
			}
		}
		if _, err := tx.ExecContext(ctx, `
INSERT INTO session_turn_segments (
	session_id, turn_id, segment_id, provider_id, account_id, harness_kind, model_provider, model_id, created_unix_ms
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(session_id, turn_id) DO NOTHING`,
			sid,
			firstTurnID,
			int64(params.TargetSegmentID),
			targetProvider,
			targetAccountID,
			int32(targetSeg.HarnessKind),
			turnModelProv,
			turnModelID,
			now,
		); err != nil {
			return nil, fmt.Errorf("insert first turn segment (%s/%s): %w", sid, firstTurnID, err)
		}
	}

	var persistedMarker *contracts.ContinuationMarkerRecord
	if params.Marker != nil || firstTurnID != "" {
		var m contracts.ContinuationMarkerRecord
		if params.Marker != nil {
			m = *params.Marker
			m.IncludedAttachmentNames = append([]string(nil), params.Marker.IncludedAttachmentNames...)
			m.OmittedAttachmentNames = append([]string(nil), params.Marker.OmittedAttachmentNames...)
		}
		m.SessionID = sid
		m.OperationID = opID
		if strings.TrimSpace(m.FirstTurnID) == "" {
			m.FirstTurnID = firstTurnID
		}
		m.MarkerSeq = markerSeq
		m.SourceSegmentID = params.SourceSegmentID
		m.TargetSegmentID = params.TargetSegmentID
		if m.Reason == corev1.ContinuationReason_CONTINUATION_REASON_UNSPECIFIED {
			m.Reason = corev1.ContinuationReason_CONTINUATION_REASON_CROSS_PROVIDER
		}
		if m.Mode == corev1.ContinuationMode_CONTINUATION_MODE_UNSPECIFIED {
			if opRec.Mode != corev1.ContinuationMode_CONTINUATION_MODE_UNSPECIFIED {
				m.Mode = opRec.Mode
			} else {
				m.Mode = corev1.ContinuationMode_CONTINUATION_MODE_FULL_TRANSCRIPT
			}
		}
		if strings.TrimSpace(m.SourceProviderID) == "" {
			m.SourceProviderID = sourceProvider
		}
		if m.SourceHarnessKind == corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
			m.SourceHarnessKind = sourceSeg.HarnessKind
		}
		if strings.TrimSpace(m.SourceModelProvider) == "" {
			m.SourceModelProvider = sourceSeg.ModelProvider
		}
		if strings.TrimSpace(m.SourceModelID) == "" {
			m.SourceModelID = sourceSeg.ModelID
		}
		if strings.TrimSpace(m.TargetProviderID) == "" {
			m.TargetProviderID = targetProvider
		}
		if m.TargetHarnessKind == corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
			m.TargetHarnessKind = targetSeg.HarnessKind
		}
		if strings.TrimSpace(m.TargetModelProvider) == "" {
			m.TargetModelProvider = targetSeg.ModelProvider
		}
		if strings.TrimSpace(m.TargetModelID) == "" {
			m.TargetModelID = targetSeg.ModelID
		}
		if strings.TrimSpace(m.TargetRecipientLabel) == "" {
			m.TargetRecipientLabel = targetSeg.RecipientLabel
		}
		if strings.TrimSpace(m.SourceAccountID) == "" {
			m.SourceAccountID = sourceAccountID
		}
		if strings.TrimSpace(m.TargetAccountID) == "" {
			m.TargetAccountID = targetAccountID
		}
		if m.CreatedUnixMs == 0 {
			m.CreatedUnixMs = now
		}
		m.SupersededBySeq = 0

		attachJSON, err := marshalContinuationMarkerAttachments(m.IncludedAttachmentNames, m.OmittedAttachmentNames)
		if err != nil {
			return nil, err
		}
		if _, err := tx.ExecContext(ctx, `
INSERT INTO session_continuation_markers (
	session_id, operation_id, first_turn_id, marker_seq,
	source_segment_id, target_segment_id, reason, mode,
	source_provider_id, source_harness_kind, source_model_provider, source_model_id,
	target_provider_id, target_harness_kind, target_model_provider, target_model_id,
	target_recipient_label, included_turn_count, through_turn_id,
	first_source_message_id, last_source_message_id,
	attachments_meta_json, confirmed_summary_text, superseded_by_seq, created_unix_ms,
	source_account_id, source_account_label, target_account_id, target_account_label
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?, ?, ?)`,
			m.SessionID,
			m.OperationID,
			m.FirstTurnID,
			int64(m.MarkerSeq),
			int64(m.SourceSegmentID),
			int64(m.TargetSegmentID),
			int32(m.Reason),
			int32(m.Mode),
			m.SourceProviderID,
			int32(m.SourceHarnessKind),
			m.SourceModelProvider,
			m.SourceModelID,
			m.TargetProviderID,
			int32(m.TargetHarnessKind),
			m.TargetModelProvider,
			m.TargetModelID,
			m.TargetRecipientLabel,
			int64(m.IncludedTurnCount),
			m.ThroughTurnID,
			m.FirstSourceMessageID,
			m.LastSourceMessageID,
			attachJSON,
			m.ConfirmedSummaryText,
			m.CreatedUnixMs,
			m.SourceAccountID,
			m.SourceAccountLabel,
			m.TargetAccountID,
			m.TargetAccountLabel,
		); err != nil {
			return nil, fmt.Errorf("insert continuation marker (%s/%s): %w", sid, opID, err)
		}
		persistedMarker = &m
	}

	// 5. 更新接续操作账本为 committed。
	opRes, err := tx.ExecContext(ctx, `
UPDATE session_continuations
SET phase = ?,
    target_turn_id = CASE WHEN ? <> '' THEN ? ELSE target_turn_id END,
    target_ack_ref = CASE WHEN ? <> '' THEN ? ELSE target_ack_ref END,
    error_code = '',
    error_message = '',
    updated_unix_ms = ?,
    completed_unix_ms = ?
WHERE session_id = ? AND operation_id = ? AND target_segment_id = ?
  AND phase IN (?, ?, ?, ?)`,
		contracts.ContinuationPhaseDBCommitted,
		firstTurnID, firstTurnID,
		strings.TrimSpace(params.TargetAckRef), strings.TrimSpace(params.TargetAckRef),
		now,
		now,
		sid, opID, int64(params.TargetSegmentID),
		contracts.ContinuationPhaseDBPreparing,
		contracts.ContinuationPhaseDBOpeningTarget,
		contracts.ContinuationPhaseDBDispatching,
		contracts.ContinuationPhaseDBReconcileRequired,
	)
	if err != nil {
		return nil, fmt.Errorf("mark continuation committed (%s/%s): %w", sid, opID, err)
	}
	opRows, err := opRes.RowsAffected()
	if err != nil {
		return nil, err
	}
	if opRows != 1 {
		return nil, fmt.Errorf("%w: continuation operation (%s/%s) cannot transition to committed", contracts.ErrPreconditionFailed, sid, opID)
	}

	// 6. 原子刷新 sessions 主表兼容投影。
	var capsJSON string
	hasNewCaps := params.TargetCapabilities != nil
	if hasNewCaps {
		capsJSON, err = marshalCapabilities(params.TargetCapabilities)
		if err != nil {
			return nil, err
		}
	}
	newActiveTurnID := firstTurnID
	newTurnStatus := sess.TurnStatus
	if newActiveTurnID != "" {
		newTurnStatus = corev1.TurnStatus_TURN_STATUS_RUNNING
	}

	setClauses := []string{
		"provider_id = ?",
		"account_id = ?",
		"harness_kind = ?",
		"model_provider = ?",
		"model_id = ?",
		"external_session_id = ?",
		"config_options_json = ?",
		"active_turn_id = ?",
		"turn_status = ?",
		"redo_count = ?",
		"redo_stack_json = ?",
		"latest_seq = ?",
		"updated_unix_ms = ?",
	}
	updArgs := []any{
		targetProvider,
		targetAccountID,
		int32(targetSeg.HarnessKind),
		targetSeg.ModelProvider,
		targetSeg.ModelID,
		finalExtID,
		finalConfigJSON,
		newActiveTurnID,
		int32(newTurnStatus),
		int64(0),
		"[]",
		int64(finalSeq),
		now,
	}
	if hasNewCaps {
		setClauses = append(setClauses, "harness_capabilities_json = ?")
		updArgs = append(updArgs, capsJSON)
	}
	updArgs = append(updArgs, sid)
	if _, err := tx.ExecContext(ctx, `UPDATE sessions SET `+strings.Join(setClauses, ", ")+` WHERE session_id = ?`, updArgs...); err != nil {
		return nil, fmt.Errorf("update session projection on continuation commit %q: %w", sid, err)
	}

	// 7. 读取刷新后的会话投影与操作记录，以便填充 CommittedEvent 帧与返回值。
	updatedSession, err := querySessionRow(ctx, tx, sid)
	if err != nil {
		return nil, err
	}
	if err := hydrateSessionsExtras(ctx, tx, []*contracts.SessionRecord{updatedSession}); err != nil {
		return nil, err
	}
	persistedOp, err := queryContinuationOperationTx(ctx, tx, sid, opID)
	if err != nil {
		return nil, err
	}

	// 8. 按单调 seq 写入 ContinuationCommittedEvent、UserTurnCommittedEvent 与新用户消息。
	if params.CommittedEvent != nil {
		if params.CommittedEvent.Frame != nil {
			if cc := params.CommittedEvent.Frame.GetContinuationCommitted(); cc != nil {
				if cc.Marker == nil && persistedMarker != nil {
					cc.Marker = persistedMarker.ToProto()
				} else if cc.Marker != nil && cc.Marker.MarkerSeq == 0 {
					cc.Marker.MarkerSeq = markerSeq
				}
				if cc.UpdatedSession == nil {
					cc.UpdatedSession = updatedSession.ToSummary()
				}
			}
		}
		if err := insertEventInTx(ctx, tx, sid, markerSeq, now, params.CommittedEvent); err != nil {
			return nil, err
		}
	}

	if params.UserTurnCommittedEvent != nil {
		if err := insertEventInTx(ctx, tx, sid, userTurnSeq, now, params.UserTurnCommittedEvent); err != nil {
			return nil, err
		}
	}

	if params.UserMessage != nil {
		msg := params.UserMessage
		msg.SessionID = sid
		msg.Seq = userTurnSeq
		if strings.TrimSpace(msg.TurnID) == "" {
			msg.TurnID = firstTurnID
		}
		if msg.CreatedUnixMs == 0 {
			msg.CreatedUnixMs = now
		}
		msg.SegmentID = params.TargetSegmentID
		msg.SegmentProviderID = targetProvider
		msg.SegmentHarnessKind = targetSeg.HarnessKind

		blocksProto, err := proto.Marshal(msg.ToProto())
		if err != nil {
			return nil, fmt.Errorf("marshal continuation user message: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `
INSERT INTO messages (message_id, session_id, turn_id, role, blocks_proto, seq, created_unix_ms)
VALUES (?, ?, ?, ?, ?, ?, ?)`,
			msg.MessageID, sid, msg.TurnID, int32(msg.Role), blocksProto, int64(userTurnSeq), msg.CreatedUnixMs,
		); err != nil {
			return nil, fmt.Errorf("insert continuation user message %q: %w", msg.MessageID, err)
		}
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit continuation segment tx: %w", err)
	}

	return &contracts.CommitContinuationSegmentResult{
		MarkerSeq:         markerSeq,
		UserTurnSeq:       userTurnSeq,
		UpdatedSession:    updatedSession,
		PersistedMarker:   persistedMarker,
		PersistedOpRecord: persistedOp,
	}, nil
}

// FailOrIsolateContinuationTx 将未提交的接续操作更新为 failed / cancelled / reconcile_required，
// 将仍处于 preparing 态的候选段标为 isolated，并在 purge 非空时同事务入队 pending_external_purges。
func (s *SQLiteStore) FailOrIsolateContinuationTx(
	ctx context.Context,
	sessionID, operationID string,
	targetSegmentID uint64,
	phase corev1.ContinuationPhase,
	errCode corev1.ContinuationErrorCode,
	errMsg string,
	purge *contracts.PendingExternalPurge,
	nowMs int64,
) error {
	sid := strings.TrimSpace(sessionID)
	opID := strings.TrimSpace(operationID)
	if sid == "" || opID == "" {
		return fmt.Errorf("%w: session_id and operation_id are required", contracts.ErrInvalidArgument)
	}
	switch phase {
	case corev1.ContinuationPhase_CONTINUATION_PHASE_FAILED,
		corev1.ContinuationPhase_CONTINUATION_PHASE_CANCELLED,
		corev1.ContinuationPhase_CONTINUATION_PHASE_RECONCILE_REQUIRED:
	default:
		return fmt.Errorf("%w: invalid failure/isolation phase %v", contracts.ErrInvalidArgument, phase)
	}
	if nowMs == 0 {
		nowMs = time.Now().UnixMilli()
	}

	completedMs := int64(0)
	if phase == corev1.ContinuationPhase_CONTINUATION_PHASE_FAILED ||
		phase == corev1.ContinuationPhase_CONTINUATION_PHASE_CANCELLED {
		completedMs = nowMs
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin fail or isolate continuation tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	opRec, err := queryContinuationOperationTx(ctx, tx, sid, opID)
	if err != nil {
		return err
	}
	if opRec.Phase == corev1.ContinuationPhase_CONTINUATION_PHASE_COMMITTED {
		return fmt.Errorf("%w: continuation operation (%s/%s) is already committed", contracts.ErrPreconditionFailed, sid, opID)
	}

	segID := targetSegmentID
	if segID == 0 {
		segID = opRec.TargetSegmentID
	}

	if _, err := tx.ExecContext(ctx, `
UPDATE session_continuations
SET phase = ?,
    error_code = ?,
    error_message = ?,
    updated_unix_ms = ?,
    completed_unix_ms = CASE WHEN ? > 0 THEN ? ELSE completed_unix_ms END
WHERE session_id = ? AND operation_id = ?`,
		contracts.ContinuationPhaseToDB(phase),
		continuationErrorCodeToDB(errCode),
		errMsg,
		nowMs,
		completedMs, completedMs,
		sid, opID,
	); err != nil {
		return fmt.Errorf("update continuation operation phase (%s/%s): %w", sid, opID, err)
	}

	if segID > 0 {
		if _, err := tx.ExecContext(ctx, `
UPDATE session_segments
SET state = ?,
    closed_unix_ms = CASE WHEN closed_unix_ms = 0 THEN ? ELSE closed_unix_ms END
WHERE session_id = ? AND segment_id = ? AND state = ?`,
			contracts.SessionSegmentStateIsolated,
			nowMs,
			sid,
			int64(segID),
			contracts.SessionSegmentStatePreparing,
		); err != nil {
			return fmt.Errorf("isolate preparing segment (%s/%d): %w", sid, segID, err)
		}
	}

	if purge != nil {
		if err := insertExternalPurgesInTx(ctx, tx, []contracts.PendingExternalPurge{*purge}, nowMs); err != nil {
			return err
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit fail or isolate continuation tx: %w", err)
	}
	return nil
}

// GetContinuationOperation 查询单条接续操作账本记录；不存在时返回 [contracts.ErrNotFound]。
func (s *SQLiteStore) GetContinuationOperation(ctx context.Context, sessionID, operationID string) (*contracts.ContinuationOperationRecord, error) {
	sid := strings.TrimSpace(sessionID)
	opID := strings.TrimSpace(operationID)
	if sid == "" || opID == "" {
		return nil, fmt.Errorf("%w: session_id and operation_id are required", contracts.ErrInvalidArgument)
	}
	return queryContinuationOperationTx(ctx, s.sqlDB, sid, opID)
}

// GetLatestOpenContinuation 返回指定会话最近一条未终结接续操作；不存在时返回 nil, nil。
func (s *SQLiteStore) GetLatestOpenContinuation(ctx context.Context, sessionID string) (*contracts.ContinuationOperationRecord, error) {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return nil, fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}
	return queryLatestOpenContinuationTx(ctx, s.sqlDB, sid)
}

// ListOpenContinuations 列举全库所有未终结接续操作（供 Daemon 启动崩溃恢复扫描）。
func (s *SQLiteStore) ListOpenContinuations(ctx context.Context) ([]*contracts.ContinuationOperationRecord, error) {
	rows, err := s.sqlDB.QueryContext(ctx, selectContinuationOpColumns+`
FROM session_continuations
WHERE phase IN (?, ?, ?, ?)
ORDER BY updated_unix_ms ASC, created_unix_ms ASC`,
		contracts.ContinuationPhaseDBPreparing,
		contracts.ContinuationPhaseDBOpeningTarget,
		contracts.ContinuationPhaseDBDispatching,
		contracts.ContinuationPhaseDBReconcileRequired,
	)
	if err != nil {
		return nil, fmt.Errorf("list open continuations: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []*contracts.ContinuationOperationRecord
	for rows.Next() {
		rec, scanErr := scanContinuationOperation(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate open continuations: %w", err)
	}
	return out, nil
}

// ListContinuationMarkers 按 marker_seq 升序返回指定会话未软归档的全部永久切换标记。
func (s *SQLiteStore) ListContinuationMarkers(ctx context.Context, sessionID string) ([]*contracts.ContinuationMarkerRecord, error) {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return nil, fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}
	return queryContinuationMarkersTx(ctx, s.sqlDB, sid)
}

// IsExternalHandleOwnedByActiveSegment 检查目标外部句柄是否仍归属任一 active 或 preparing 运行段。
func (s *SQLiteStore) IsExternalHandleOwnedByActiveSegment(ctx context.Context, namespaceKey, externalID, externalPath string) (bool, error) {
	ns := strings.TrimSpace(namespaceKey)
	extID := strings.TrimSpace(externalID)
	extPath := strings.TrimSpace(externalPath)
	if extID == "" && extPath == "" {
		return false, nil
	}

	var owned bool
	var err error
	if ns != "" {
		err = s.sqlDB.QueryRowContext(ctx, `
SELECT EXISTS(
	SELECT 1 FROM session_segments
	WHERE namespace_key = ?
	  AND state IN (?, ?)
	  AND ((? <> '' AND external_session_id = ?) OR (? <> '' AND external_session_path = ?))
)`, ns, contracts.SessionSegmentStateActive, contracts.SessionSegmentStatePreparing, extID, extID, extPath, extPath).Scan(&owned)
	} else {
		err = s.sqlDB.QueryRowContext(ctx, `
SELECT EXISTS(
	SELECT 1 FROM session_segments
	WHERE state IN (?, ?)
	  AND ((? <> '' AND external_session_id = ?) OR (? <> '' AND external_session_path = ?))
)`, contracts.SessionSegmentStateActive, contracts.SessionSegmentStatePreparing, extID, extID, extPath, extPath).Scan(&owned)
	}
	if err != nil {
		return false, fmt.Errorf("check external handle ownership: %w", err)
	}
	return owned, nil
}

// RecordContinuationSummaryUsage 将平台摘要生成消耗以独立 turn_id（continuation_summary:<req_id>）记入 usage_turn_ledger。
func (s *SQLiteStore) RecordContinuationSummaryUsage(ctx context.Context, rec contracts.UsageLedgerRecord) error {
	sid := strings.TrimSpace(rec.SessionID)
	tid := strings.TrimSpace(rec.TurnID)
	if sid == "" || tid == "" {
		return fmt.Errorf("%w: session_id and turn_id are required", contracts.ErrInvalidArgument)
	}
	rec.SessionID = sid
	if !strings.HasPrefix(tid, contracts.ContinuationSummaryTurnPrefix) {
		tid = contracts.ContinuationSummaryTurnPrefix + tid
	}
	rec.TurnID = tid
	if rec.CostUSD < 0 {
		rec.CostUSD = 0
	}
	if rec.RecordedUnixMs <= 0 {
		rec.RecordedUnixMs = time.Now().UnixMilli()
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin record continuation summary usage tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if err := upsertUsageTurnLedgerTx(ctx, tx, rec); err != nil {
		return fmt.Errorf("upsert continuation summary usage: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit continuation summary usage tx: %w", err)
	}
	return nil
}

// ==============================
// 私有运行段辅助查询、懒回填与统一句柄写入口
// ==============================

const selectSegmentColumns = `SELECT
	session_id, segment_id, prev_segment_id, provider_id, harness_kind,
	model_provider, model_id, account_ref, recipient_label, namespace_key,
	external_session_id, external_session_path, launch_profile_json, config_options_json,
	start_seq, end_seq, state, created_unix_ms, activated_unix_ms, closed_unix_ms`

const selectContinuationOpColumns = `SELECT
	session_id, operation_id, client_id, source_segment_id, target_segment_id,
	mode, history_version, cutoff_turn_id, cutoff_seq, request_digest_sha256,
	recipient_fingerprint, phase, target_turn_id, target_ack_ref,
	error_code, error_message, created_unix_ms, updated_unix_ms, completed_unix_ms`

const selectContinuationMarkerColumns = `SELECT
	session_id, operation_id, first_turn_id, marker_seq,
	source_segment_id, target_segment_id, reason, mode,
	source_provider_id, source_harness_kind, source_model_provider, source_model_id,
	target_provider_id, target_harness_kind, target_model_provider, target_model_id,
	target_recipient_label, included_turn_count, through_turn_id,
	first_source_message_id, last_source_message_id,
	attachments_meta_json, confirmed_summary_text, superseded_by_seq, created_unix_ms,
	source_account_id, source_account_label, target_account_id, target_account_label`

type continuationMarkerAttachmentMeta struct {
	Name     string `json:"name"`
	Included bool   `json:"included"`
}

func marshalContinuationMarkerAttachments(included, omitted []string) (string, error) {
	if len(included) == 0 && len(omitted) == 0 {
		return "[]", nil
	}
	items := make([]continuationMarkerAttachmentMeta, 0, len(included)+len(omitted))
	for _, n := range included {
		if trimmed := strings.TrimSpace(n); trimmed != "" {
			items = append(items, continuationMarkerAttachmentMeta{Name: trimmed, Included: true})
		}
	}
	for _, n := range omitted {
		if trimmed := strings.TrimSpace(n); trimmed != "" {
			items = append(items, continuationMarkerAttachmentMeta{Name: trimmed, Included: false})
		}
	}
	if len(items) == 0 {
		return "[]", nil
	}
	raw, err := json.Marshal(items)
	if err != nil {
		return "", fmt.Errorf("marshal continuation marker attachments: %w", err)
	}
	return string(raw), nil
}

func unmarshalContinuationMarkerAttachments(raw string) (included, omitted []string, err error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == "[]" || trimmed == "null" {
		return nil, nil, nil
	}
	var items []continuationMarkerAttachmentMeta
	if err := json.Unmarshal([]byte(trimmed), &items); err != nil {
		return nil, nil, fmt.Errorf("unmarshal continuation marker attachments: %w", err)
	}
	for _, item := range items {
		if item.Included {
			included = append(included, item.Name)
		} else {
			omitted = append(omitted, item.Name)
		}
	}
	return included, omitted, nil
}

func continuationErrorCodeToDB(code corev1.ContinuationErrorCode) string {
	if code == corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_UNSPECIFIED {
		return ""
	}
	if name, ok := corev1.ContinuationErrorCode_name[int32(code)]; ok {
		return name
	}
	return fmt.Sprintf("%d", int32(code))
}

func continuationErrorCodeFromDB(raw string) corev1.ContinuationErrorCode {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_UNSPECIFIED
	}
	if val, ok := corev1.ContinuationErrorCode_value[trimmed]; ok {
		return corev1.ContinuationErrorCode(val)
	}
	return corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_UNSPECIFIED
}

func computePurgeDedupKey(namespaceKey, explicitDedupKey, externalID, externalPath string) string {
	if dk := strings.TrimSpace(explicitDedupKey); dk != "" {
		return dk
	}
	ns := strings.TrimSpace(namespaceKey)
	if ns == "" {
		return ""
	}
	handle := strings.TrimSpace(externalID)
	if handle == "" {
		handle = strings.TrimSpace(externalPath)
	}
	if handle == "" {
		return ""
	}
	return ns + "\x00" + handle
}

func ensureSessionExistsQuery(ctx context.Context, q queryRower, sessionID string) error {
	var exists int
	if err := q.QueryRowContext(ctx, `SELECT 1 FROM sessions WHERE session_id = ?`, sessionID).Scan(&exists); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("%w: session %q", contracts.ErrNotFound, sessionID)
		}
		return fmt.Errorf("check session %q: %w", sessionID, err)
	}
	return nil
}

func scanSessionSegment(s rowScanner) (*contracts.SessionSegmentRecord, error) {
	var (
		rec            contracts.SessionSegmentRecord
		segID          int64
		prevSegID      int64
		harnessKind    int32
		configOptsJSON string
		startSeq       int64
		endSeq         int64
	)
	if err := s.Scan(
		&rec.SessionID,
		&segID,
		&prevSegID,
		&rec.ProviderID,
		&harnessKind,
		&rec.ModelProvider,
		&rec.ModelID,
		&rec.AccountRef,
		&rec.RecipientLabel,
		&rec.NamespaceKey,
		&rec.ExternalSessionID,
		&rec.ExternalSessionPath,
		&rec.LaunchProfileJSON,
		&configOptsJSON,
		&startSeq,
		&endSeq,
		&rec.State,
		&rec.CreatedUnixMs,
		&rec.ActivatedUnixMs,
		&rec.ClosedUnixMs,
	); err != nil {
		return nil, err
	}
	rec.SegmentID = uint64(segID)
	if prevSegID > 0 {
		rec.PrevSegmentID = uint64(prevSegID)
	}
	rec.HarnessKind = corev1.HarnessKind(harnessKind)
	rec.ProviderID = contracts.ResolveEffectiveProviderID(rec.ProviderID, rec.HarnessKind)
	if startSeq > 0 {
		rec.StartSeq = uint64(startSeq)
	}
	if endSeq > 0 {
		rec.EndSeq = uint64(endSeq)
	}
	opts, err := unmarshalConfigOptions(configOptsJSON)
	if err != nil {
		return nil, err
	}
	rec.ConfigOptions = opts
	return &rec, nil
}

func querySessionSegmentTx(ctx context.Context, q queryRower, sessionID string, segmentID uint64) (*contracts.SessionSegmentRecord, error) {
	row := q.QueryRowContext(ctx, selectSegmentColumns+`
FROM session_segments WHERE session_id = ? AND segment_id = ?`, sessionID, int64(segmentID))
	rec, err := scanSessionSegment(row)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("%w: session segment (%s/%d)", contracts.ErrNotFound, sessionID, segmentID)
		}
		return nil, err
	}
	return rec, nil
}

func scanContinuationOperation(s rowScanner) (*contracts.ContinuationOperationRecord, error) {
	var (
		rec         contracts.ContinuationOperationRecord
		srcSegID    int64
		dstSegID    int64
		mode        int32
		cutoffSeq   int64
		phaseDB     string
		errCodeDB   string
	)
	if err := s.Scan(
		&rec.SessionID,
		&rec.OperationID,
		&rec.ClientID,
		&srcSegID,
		&dstSegID,
		&mode,
		&rec.HistoryVersion,
		&rec.CutoffTurnID,
		&cutoffSeq,
		&rec.RequestDigestSHA256,
		&rec.RecipientFingerprint,
		&phaseDB,
		&rec.TargetTurnID,
		&rec.TargetAckRef,
		&errCodeDB,
		&rec.ErrorMessage,
		&rec.CreatedUnixMs,
		&rec.UpdatedUnixMs,
		&rec.CompletedUnixMs,
	); err != nil {
		return nil, err
	}
	rec.SourceSegmentID = uint64(srcSegID)
	rec.TargetSegmentID = uint64(dstSegID)
	rec.Mode = corev1.ContinuationMode(mode)
	if cutoffSeq > 0 {
		rec.CutoffSeq = uint64(cutoffSeq)
	}
	rec.Phase = contracts.ContinuationPhaseFromDB(phaseDB)
	rec.ErrorCode = continuationErrorCodeFromDB(errCodeDB)
	return &rec, nil
}

func queryContinuationOperationTx(ctx context.Context, q queryRower, sessionID, operationID string) (*contracts.ContinuationOperationRecord, error) {
	row := q.QueryRowContext(ctx, selectContinuationOpColumns+`
FROM session_continuations
WHERE session_id = ? AND operation_id = ?`, sessionID, operationID)
	rec, err := scanContinuationOperation(row)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("%w: continuation operation (%s/%s)", contracts.ErrNotFound, sessionID, operationID)
		}
		return nil, err
	}
	return rec, nil
}

func queryLatestOpenContinuationTx(ctx context.Context, q queryRower, sessionID string) (*contracts.ContinuationOperationRecord, error) {
	row := q.QueryRowContext(ctx, selectContinuationOpColumns+`
FROM session_continuations
WHERE session_id = ?
  AND phase IN (?, ?, ?, ?)
ORDER BY updated_unix_ms DESC, created_unix_ms DESC
LIMIT 1`,
		sessionID,
		contracts.ContinuationPhaseDBPreparing,
		contracts.ContinuationPhaseDBOpeningTarget,
		contracts.ContinuationPhaseDBDispatching,
		contracts.ContinuationPhaseDBReconcileRequired,
	)
	rec, err := scanContinuationOperation(row)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("query latest open continuation %q: %w", sessionID, err)
	}
	return rec, nil
}

func scanContinuationMarker(s rowScanner) (*contracts.ContinuationMarkerRecord, error) {
	var (
		rec             contracts.ContinuationMarkerRecord
		markerSeq       int64
		srcSegID        int64
		dstSegID        int64
		reason          int32
		mode            int32
		srcHarnessKind  int32
		dstHarnessKind  int32
		includedTurns   int64
		attachJSON      string
		supersededBySeq int64
	)
	if err := s.Scan(
		&rec.SessionID,
		&rec.OperationID,
		&rec.FirstTurnID,
		&markerSeq,
		&srcSegID,
		&dstSegID,
		&reason,
		&mode,
		&rec.SourceProviderID,
		&srcHarnessKind,
		&rec.SourceModelProvider,
		&rec.SourceModelID,
		&rec.TargetProviderID,
		&dstHarnessKind,
		&rec.TargetModelProvider,
		&rec.TargetModelID,
		&rec.TargetRecipientLabel,
		&includedTurns,
		&rec.ThroughTurnID,
		&rec.FirstSourceMessageID,
		&rec.LastSourceMessageID,
		&attachJSON,
		&rec.ConfirmedSummaryText,
		&supersededBySeq,
		&rec.CreatedUnixMs,
		&rec.SourceAccountID,
		&rec.SourceAccountLabel,
		&rec.TargetAccountID,
		&rec.TargetAccountLabel,
	); err != nil {
		return nil, err
	}
	if markerSeq > 0 {
		rec.MarkerSeq = uint64(markerSeq)
	}
	if srcSegID > 0 {
		rec.SourceSegmentID = uint64(srcSegID)
	}
	if dstSegID > 0 {
		rec.TargetSegmentID = uint64(dstSegID)
	}
	rec.Reason = corev1.ContinuationReason(reason)
	rec.Mode = corev1.ContinuationMode(mode)
	rec.SourceHarnessKind = corev1.HarnessKind(srcHarnessKind)
	rec.TargetHarnessKind = corev1.HarnessKind(dstHarnessKind)
	if includedTurns > 0 {
		rec.IncludedTurnCount = uint32(includedTurns)
	}
	if supersededBySeq > 0 {
		rec.SupersededBySeq = uint64(supersededBySeq)
	}
	included, omitted, err := unmarshalContinuationMarkerAttachments(attachJSON)
	if err != nil {
		return nil, err
	}
	rec.IncludedAttachmentNames = included
	rec.OmittedAttachmentNames = omitted
	return &rec, nil
}

func queryContinuationMarkersTx(ctx context.Context, q queryRower, sessionID string) ([]*contracts.ContinuationMarkerRecord, error) {
	rows, err := q.QueryContext(ctx, selectContinuationMarkerColumns+`
FROM session_continuation_markers
WHERE session_id = ? AND superseded_by_seq = 0
ORDER BY marker_seq ASC`, sessionID)
	if err != nil {
		return nil, fmt.Errorf("list continuation markers %q: %w", sessionID, err)
	}
	defer func() { _ = rows.Close() }()

	var out []*contracts.ContinuationMarkerRecord
	for rows.Next() {
		rec, scanErr := scanContinuationMarker(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate continuation markers %q: %w", sessionID, err)
	}
	return out, nil
}

// queryContinuationMarkersForMessages 查询当前消息窗口/分页覆盖的未软归档永久切换标记。
func queryContinuationMarkersForMessages(
	ctx context.Context,
	q queryRower,
	sessionID string,
	msgs []*contracts.StoredMessage,
) ([]*corev1.ContinuationMarker, error) {
	if len(msgs) == 0 {
		return nil, nil
	}
	seenTurns := make(map[string]struct{}, len(msgs))
	turnIDs := make([]string, 0, len(msgs))
	minSeq := msgs[0].Seq
	maxSeq := msgs[0].Seq
	for _, m := range msgs {
		if m == nil {
			continue
		}
		if m.Seq < minSeq {
			minSeq = m.Seq
		}
		if m.Seq > maxSeq {
			maxSeq = m.Seq
		}
		if tid := strings.TrimSpace(m.TurnID); tid != "" {
			if _, ok := seenTurns[tid]; !ok {
				seenTurns[tid] = struct{}{}
				turnIDs = append(turnIDs, tid)
			}
		}
	}

	var (
		query string
		args  []any
	)
	if len(turnIDs) > 0 {
		placeholders := make([]string, len(turnIDs))
		args = make([]any, 0, len(turnIDs)+3)
		args = append(args, sessionID)
		for i, tid := range turnIDs {
			placeholders[i] = "?"
			args = append(args, tid)
		}
		args = append(args, int64(minSeq), int64(maxSeq))
		query = selectContinuationMarkerColumns + `
FROM session_continuation_markers
WHERE session_id = ? AND superseded_by_seq = 0
  AND (first_turn_id IN (` + strings.Join(placeholders, ",") + `) OR (marker_seq >= ? AND marker_seq <= ?))
ORDER BY marker_seq ASC`
	} else {
		args = []any{sessionID, int64(minSeq), int64(maxSeq)}
		query = selectContinuationMarkerColumns + `
FROM session_continuation_markers
WHERE session_id = ? AND superseded_by_seq = 0
  AND marker_seq >= ? AND marker_seq <= ?
ORDER BY marker_seq ASC`
	}

	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("query continuation markers for window %q: %w", sessionID, err)
	}
	defer func() { _ = rows.Close() }()

	var out []*corev1.ContinuationMarker
	for rows.Next() {
		rec, scanErr := scanContinuationMarker(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		out = append(out, rec.ToProto())
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate continuation markers for window %q: %w", sessionID, err)
	}
	return out, nil
}

// hydrateMessagesTurnSegments 按消息切片的 turn_id 批量水合 SegmentID / SegmentProviderID / SegmentHarnessKind。
func hydrateMessagesTurnSegments(
	ctx context.Context,
	q queryRower,
	sessionID string,
	msgs []*contracts.StoredMessage,
) error {
	if len(msgs) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(msgs))
	turnIDs := make([]string, 0, len(msgs))
	for _, m := range msgs {
		if m == nil {
			continue
		}
		tid := strings.TrimSpace(m.TurnID)
		if tid == "" {
			continue
		}
		if _, ok := seen[tid]; ok {
			continue
		}
		seen[tid] = struct{}{}
		turnIDs = append(turnIDs, tid)
	}
	if len(turnIDs) == 0 {
		return nil
	}

	placeholders := make([]string, len(turnIDs))
	args := make([]any, 0, len(turnIDs)+1)
	args = append(args, sessionID)
	for i, tid := range turnIDs {
		placeholders[i] = "?"
		args = append(args, tid)
	}

	rows, err := q.QueryContext(ctx, `
SELECT turn_id, segment_id, provider_id, account_id, harness_kind
FROM session_turn_segments
WHERE session_id = ? AND turn_id IN (`+strings.Join(placeholders, ",")+`)`, args...)
	if err != nil {
		return fmt.Errorf("hydrate message turn segments %q: %w", sessionID, err)
	}
	defer func() { _ = rows.Close() }()

	type turnOwner struct {
		segmentID   uint64
		providerID  string
		accountID   string
		harnessKind corev1.HarnessKind
	}
	owners := make(map[string]turnOwner, len(turnIDs))
	for rows.Next() {
		var (
			tid         string
			segID       int64
			providerID  string
			accountID   string
			harnessKind int32
		)
		if scanErr := rows.Scan(&tid, &segID, &providerID, &accountID, &harnessKind); scanErr != nil {
			return fmt.Errorf("scan turn segment owner: %w", scanErr)
		}
		hk := corev1.HarnessKind(harnessKind)
		owners[tid] = turnOwner{
			segmentID:   uint64(segID),
			providerID:  contracts.ResolveEffectiveProviderID(providerID, hk),
			accountID:   contracts.NormalizeAccountID(accountID),
			harnessKind: hk,
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate turn segment owners: %w", err)
	}
	if len(owners) == 0 {
		return nil
	}

	for _, m := range msgs {
		if m == nil {
			continue
		}
		if owner, ok := owners[strings.TrimSpace(m.TurnID)]; ok {
			m.SegmentID = owner.segmentID
			m.SegmentProviderID = owner.providerID
			m.SegmentAccountID = owner.accountID
			m.SegmentHarnessKind = owner.harnessKind
		}
	}
	return nil
}

// hydrateSessionsContinuationExtras 批量补全会话切片的运行段汇总与未收敛接续状态。
// 对未建段存量库零额外写入且空表扫描开销可忽略。
func hydrateSessionsContinuationExtras(
	ctx context.Context,
	q queryRower,
	inClause string,
	args []any,
	byID map[string]*contracts.SessionRecord,
) error {
	segRows, err := q.QueryContext(ctx, `
SELECT session_id,
       COUNT(*),
       COALESCE(MAX(CASE WHEN state = ? THEN segment_id ELSE 0 END), 0)
FROM session_segments
WHERE session_id IN (`+inClause+`)
GROUP BY session_id`, append([]any{contracts.SessionSegmentStateActive}, args...)...)
	if err != nil {
		return fmt.Errorf("batch query session segments summary: %w", err)
	}
	for segRows.Next() {
		var (
			sid         string
			segCount    int64
			activeSegID int64
		)
		if scanErr := segRows.Scan(&sid, &segCount, &activeSegID); scanErr != nil {
			_ = segRows.Close()
			return fmt.Errorf("scan session segments summary: %w", scanErr)
		}
		if target, ok := byID[sid]; ok {
			if segCount > 0 {
				target.SegmentCount = uint32(segCount)
			}
			if activeSegID > 0 {
				target.ActiveSegmentID = uint64(activeSegID)
			}
		}
	}
	if err := segRows.Err(); err != nil {
		_ = segRows.Close()
		return fmt.Errorf("iterate session segments summary: %w", err)
	}
	_ = segRows.Close()

	opArgs := make([]any, 0, len(args)+4)
	opArgs = append(opArgs, args...)
	opArgs = append(opArgs,
		contracts.ContinuationPhaseDBPreparing,
		contracts.ContinuationPhaseDBOpeningTarget,
		contracts.ContinuationPhaseDBDispatching,
		contracts.ContinuationPhaseDBReconcileRequired,
	)
	opRows, err := q.QueryContext(ctx, `
SELECT session_id, operation_id, phase
FROM session_continuations
WHERE session_id IN (`+inClause+`)
  AND phase IN (?, ?, ?, ?)
ORDER BY updated_unix_ms DESC, created_unix_ms DESC`, opArgs...)
	if err != nil {
		return fmt.Errorf("batch query open continuations: %w", err)
	}
	seenOpen := make(map[string]struct{}, len(byID))
	for opRows.Next() {
		var (
			sid     string
			opID    string
			phaseDB string
		)
		if scanErr := opRows.Scan(&sid, &opID, &phaseDB); scanErr != nil {
			_ = opRows.Close()
			return fmt.Errorf("scan open continuation: %w", scanErr)
		}
		if _, dup := seenOpen[sid]; dup {
			continue
		}
		seenOpen[sid] = struct{}{}
		if target, ok := byID[sid]; ok {
			target.PendingContinuationID = opID
			target.ContinuationState = contracts.ContinuationPhaseFromDB(phaseDB)
		}
	}
	if err := opRows.Err(); err != nil {
		_ = opRows.Close()
		return fmt.Errorf("iterate open continuations: %w", err)
	}
	_ = opRows.Close()
	return nil
}

// lazyBackfillInitialSegmentTx 为从未切段的存量会话在事务内懒建 segment_id = 1（active），
// 并将已有活跃轮次（superseded_by_seq = 0 AND turn_id <> ''）批量回填至 session_turn_segments。
// 历史轮次模型优先取对应消息的 RequestedModel（及 user_turn_committed 事件），缺失时留空，严禁倒填当前模型。
func lazyBackfillInitialSegmentTx(
	ctx context.Context,
	tx *sql.Tx,
	sess *contracts.SessionRecord,
	params contracts.PrepareContinuationSegmentParams,
	now int64,
) error {
	seg1Provider := contracts.ResolveEffectiveProviderID(sess.ProviderID, sess.HarnessKind)
	initialNS := strings.TrimSpace(params.InitialNamespace)
	if initialNS == "" {
		initialNS = fmt.Sprintf("legacy:%s:%s", seg1Provider, sess.SessionID)
	}
	initialLaunch := strings.TrimSpace(params.InitialLaunchJSON)
	if initialLaunch == "" {
		initialLaunch = "{}"
	}
	seg1ConfigJSON, err := marshalConfigOptions(sess.ConfigOptions)
	if err != nil {
		return err
	}
	seg1Created := sess.CreatedUnixMs
	if seg1Created == 0 {
		seg1Created = now
	}

	if _, err := tx.ExecContext(ctx, `
INSERT INTO session_segments (
	session_id, segment_id, prev_segment_id, provider_id, harness_kind,
	model_provider, model_id, account_ref, recipient_label, namespace_key,
	external_session_id, external_session_path, launch_profile_json, config_options_json,
	start_seq, end_seq, state, created_unix_ms, activated_unix_ms, closed_unix_ms
) VALUES (?, 1, 0, ?, ?, ?, ?, ?, ?, ?, ?, '', ?, ?, 0, 0, ?, ?, ?, 0)`,
		sess.SessionID,
		seg1Provider,
		int32(sess.HarnessKind),
		sess.ModelProvider,
		sess.ModelID,
		strings.TrimSpace(params.InitialAccountRef),
		strings.TrimSpace(params.InitialRecipient),
		initialNS,
		strings.TrimSpace(sess.ExternalSessionID),
		initialLaunch,
		seg1ConfigJSON,
		contracts.SessionSegmentStateActive,
		seg1Created,
		seg1Created,
	); err != nil {
		return fmt.Errorf("lazy backfill initial segment %q: %w", sess.SessionID, err)
	}

	// 读取全部有效主线轮次及其对应消息的 RequestedModel（不复制消息正文，不倒填当前模型）。
	msgRows, err := tx.QueryContext(ctx, `
SELECT turn_id, blocks_proto, created_unix_ms
FROM messages
WHERE session_id = ? AND superseded_by_seq = 0 AND turn_id <> ''
ORDER BY seq ASC, created_unix_ms ASC, message_id ASC`, sess.SessionID)
	if err != nil {
		return fmt.Errorf("query active turns for lazy backfill %q: %w", sess.SessionID, err)
	}

	type turnBackfill struct {
		turnID        string
		modelProvider string
		modelID       string
		createdUnixMs int64
	}
	var (
		order   []string
		byTurn  = make(map[string]*turnBackfill)
	)
	for msgRows.Next() {
		var (
			turnID      string
			blocksProto []byte
			createdMs   int64
		)
		if scanErr := msgRows.Scan(&turnID, &blocksProto, &createdMs); scanErr != nil {
			_ = msgRows.Close()
			return fmt.Errorf("scan message for lazy turn backfill: %w", scanErr)
		}
		entry, ok := byTurn[turnID]
		if !ok {
			entry = &turnBackfill{
				turnID:        turnID,
				createdUnixMs: createdMs,
			}
			byTurn[turnID] = entry
			order = append(order, turnID)
		} else if createdMs > 0 && (entry.createdUnixMs == 0 || createdMs < entry.createdUnixMs) {
			entry.createdUnixMs = createdMs
		}
		if entry.modelID == "" && entry.modelProvider == "" && len(blocksProto) > 0 {
			var pbMsg corev1.StoredMessage
			if proto.Unmarshal(blocksProto, &pbMsg) == nil {
				if rm := pbMsg.GetRequestedModel(); rm != nil {
					if mp := strings.TrimSpace(rm.GetModelProvider()); mp != "" {
						entry.modelProvider = mp
					}
					if mid := strings.TrimSpace(rm.GetModelId()); mid != "" {
						entry.modelID = mid
					}
				}
			}
		}
	}
	if err := msgRows.Err(); err != nil {
		_ = msgRows.Close()
		return fmt.Errorf("iterate messages for lazy turn backfill: %w", err)
	}
	_ = msgRows.Close()

	if len(order) == 0 {
		return nil
	}

	// 对消息中缺失 RequestedModel 的轮次，尝试从 user_turn_committed 事件补充（仍缺失则保持空串）。
	var missingModelTurns []string
	for _, tid := range order {
		if byTurn[tid].modelID == "" && byTurn[tid].modelProvider == "" {
			missingModelTurns = append(missingModelTurns, tid)
		}
	}
	if len(missingModelTurns) > 0 {
		placeholders := make([]string, len(missingModelTurns))
		evArgs := make([]any, 0, len(missingModelTurns)+1)
		evArgs = append(evArgs, sess.SessionID)
		for i, tid := range missingModelTurns {
			placeholders[i] = "?"
			evArgs = append(evArgs, tid)
		}
		evRows, evErr := tx.QueryContext(ctx, `
SELECT turn_id, frame_proto
FROM events
WHERE session_id = ? AND event_type = 'user_turn_committed' AND turn_id IN (`+strings.Join(placeholders, ",")+`)`, evArgs...)
		if evErr == nil {
			for evRows.Next() {
				var (
					tid        string
					frameProto []byte
				)
				if evRows.Scan(&tid, &frameProto) != nil || len(frameProto) == 0 {
					continue
				}
				var frame corev1.SessionServerFrame
				if proto.Unmarshal(frameProto, &frame) != nil {
					continue
				}
				if utc := frame.GetUserTurnCommitted(); utc != nil {
					if rm := utc.GetRequestedModel(); rm != nil {
						entry := byTurn[tid]
						if entry != nil && entry.modelID == "" && entry.modelProvider == "" {
							entry.modelProvider = strings.TrimSpace(rm.GetModelProvider())
							entry.modelID = strings.TrimSpace(rm.GetModelId())
						}
					}
				}
			}
			_ = evRows.Close()
		}
	}

	seg1AccountID := contracts.NormalizeAccountID(sess.AccountID)
	for _, tid := range order {
		entry := byTurn[tid]
		ts := entry.createdUnixMs
		if ts == 0 {
			ts = now
		}
		if _, err := tx.ExecContext(ctx, `
INSERT INTO session_turn_segments (
	session_id, turn_id, segment_id, provider_id, account_id, harness_kind, model_provider, model_id, created_unix_ms
) VALUES (?, ?, 1, ?, ?, ?, ?, ?, ?)
ON CONFLICT(session_id, turn_id) DO NOTHING`,
			sess.SessionID,
			entry.turnID,
			seg1Provider,
			seg1AccountID,
			int32(sess.HarnessKind),
			entry.modelProvider,
			entry.modelID,
			ts,
		); err != nil {
			return fmt.Errorf("backfill turn segment (%s/%s): %w", sess.SessionID, entry.turnID, err)
		}
	}
	return nil
}

// updateActiveSegmentHandleTx 为已建段会话统一更新活跃段外部句柄（并校验 expectedSegmentID）。
// 会话未建段时直接返回 nil（零开销兼容旧路径）；已建段且未命中唯一 active 段时返回 [contracts.ErrPreconditionFailed]。
func updateActiveSegmentHandleTx(
	ctx context.Context,
	tx *sql.Tx,
	sessionID string,
	expectedSegmentID uint64,
	extID string,
	extPath string,
) error {
	var expPtr *uint64
	if expectedSegmentID > 0 {
		expPtr = &expectedSegmentID
	}
	var pathPtr *string
	if strings.TrimSpace(extPath) != "" {
		trimmed := strings.TrimSpace(extPath)
		pathPtr = &trimmed
	}
	trimmedID := strings.TrimSpace(extID)
	return syncActiveSegmentFieldsTx(ctx, tx, sessionID, expPtr, &trimmedID, pathPtr, nil, nil, nil)
}

// syncActiveSegmentFieldsTx 在单一写事务内核验已建段会话的当前活跃段归属并同步指定字段。
// 若 session_segments 中尚无该会话记录，直接返回 nil；
// 若已建段：当 expectedSegmentID 非 nil 时严格核对当前 active 段号，不匹配或缺失 active 段返回 [contracts.ErrPreconditionFailed]。
func syncActiveSegmentFieldsTx(
	ctx context.Context,
	tx *sql.Tx,
	sessionID string,
	expectedSegmentID *uint64,
	extID *string,
	extPath *string,
	modelProvider *string,
	modelID *string,
	configOptsJSON *string,
) error {
	var segCount int64
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM session_segments WHERE session_id = ?`, sessionID).Scan(&segCount); err != nil {
		return fmt.Errorf("count session segments %q: %w", sessionID, err)
	}
	if segCount == 0 {
		return nil
	}

	var activeSegID int64
	err := tx.QueryRowContext(ctx, `
SELECT segment_id FROM session_segments
WHERE session_id = ? AND state = ?`, sessionID, contracts.SessionSegmentStateActive).Scan(&activeSegID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("%w: segmented session %q has no active segment", contracts.ErrPreconditionFailed, sessionID)
		}
		return fmt.Errorf("query active segment %q: %w", sessionID, err)
	}
	if expectedSegmentID != nil && uint64(activeSegID) != *expectedSegmentID {
		return fmt.Errorf("%w: active segment %d does not match expected %d", contracts.ErrPreconditionFailed, activeSegID, *expectedSegmentID)
	}

	var (
		sets []string
		args []any
	)
	if extID != nil {
		sets = append(sets, "external_session_id = ?")
		args = append(args, strings.TrimSpace(*extID))
	}
	if extPath != nil {
		sets = append(sets, "external_session_path = ?")
		args = append(args, strings.TrimSpace(*extPath))
	}
	if modelProvider != nil {
		sets = append(sets, "model_provider = ?")
		args = append(args, *modelProvider)
	}
	if modelID != nil {
		sets = append(sets, "model_id = ?")
		args = append(args, *modelID)
	}
	if configOptsJSON != nil {
		sets = append(sets, "config_options_json = ?")
		args = append(args, *configOptsJSON)
	}
	if len(sets) == 0 {
		return nil
	}

	args = append(args, sessionID, activeSegID, contracts.SessionSegmentStateActive)
	res, err := tx.ExecContext(ctx,
		`UPDATE session_segments SET `+strings.Join(sets, ", ")+` WHERE session_id = ? AND segment_id = ? AND state = ?`,
		args...,
	)
	if err != nil {
		if isUniqueConstraintError(err) {
			return fmt.Errorf("%w: update active segment handle conflict: %v", contracts.ErrAlreadyExists, err)
		}
		return fmt.Errorf("sync active segment (%s/%d): %w", sessionID, activeSegID, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return fmt.Errorf("%w: active segment (%s/%d) update affected %d rows", contracts.ErrPreconditionFailed, sessionID, activeSegID, n)
	}
	return nil
}
