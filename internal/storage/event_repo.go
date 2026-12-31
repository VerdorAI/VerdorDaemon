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
	"github.com/VerdorAI/VerdorDaemon/internal/runtimesnapshot"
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

	return s.appendEventTxLocked(ctx, sessionID, event, msg, statusUpdate, nil)
}

// UpdateMessageAndAppendEventTx 在单一写事务内按 (sessionID, messageID) 原位更新已落盘消息的
// blocks_proto 与可选 turn_id（严禁修改 messages.seq），并同步递增 sessions.latest_seq 追加事件与会话状态更新（design/0104 P0-03）。
func (s *SQLiteStore) UpdateMessageAndAppendEventTx(
	ctx context.Context,
	sessionID, messageID string,
	updatedBlocks []*corev1.ContentBlock,
	bindTurnID *string,
	event *contracts.StoredEvent,
	statusUpdate *contracts.SessionStatusUpdate,
) (uint64, error) {
	return s.updateMessageAndAppendEventWithMutation(ctx, sessionID, messageID, updatedBlocks, bindTurnID, event, statusUpdate, nil)
}

// UpdateMessageAndStartDeliveriesTx 在单一写事务内原子完成快捷终端续答消息原位绑定 turn_id、
// 推进排队投递状态（pending -> started）与追加事件，供运行中排队出队路径使用（design/0104 P0-04）。
func (s *SQLiteStore) UpdateMessageAndStartDeliveriesTx(
	ctx context.Context,
	sessionID, messageID string,
	updatedBlocks []*corev1.ContentBlock,
	turnID string,
	deliveryIDs []string,
	event *contracts.StoredEvent,
	statusUpdate *contracts.SessionStatusUpdate,
) (uint64, error) {
	var extra eventMutation
	if len(deliveryIDs) > 0 {
		extra = transitionDeliveries(ctx, sessionID, deliveryIDs, "pending", "started", turnID)
	}
	return s.updateMessageAndAppendEventWithMutation(ctx, sessionID, messageID, updatedBlocks, &turnID, event, statusUpdate, extra)
}

func (s *SQLiteStore) updateMessageAndAppendEventWithMutation(
	ctx context.Context,
	sessionID, messageID string,
	updatedBlocks []*corev1.ContentBlock,
	bindTurnID *string,
	event *contracts.StoredEvent,
	statusUpdate *contracts.SessionStatusUpdate,
	extra eventMutation,
) (uint64, error) {
	sid := strings.TrimSpace(sessionID)
	mid := strings.TrimSpace(messageID)
	if sid == "" || mid == "" {
		return 0, fmt.Errorf("%w: session_id and message_id are required", contracts.ErrInvalidArgument)
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	mutate := func(tx *sql.Tx, nextSeq uint64) error {
		var (
			role          int32
			existingProto []byte
			msgSeq        int64
			createdUnixMs int64
			existingTurn  string
		)
		err := tx.QueryRowContext(ctx, `
SELECT role, blocks_proto, seq, created_unix_ms, turn_id
FROM messages
WHERE session_id = ? AND message_id = ?`, sid, mid).Scan(&role, &existingProto, &msgSeq, &createdUnixMs, &existingTurn)
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("%w: message %q in session %q", contracts.ErrNotFound, mid, sid)
		}
		if err != nil {
			return fmt.Errorf("load message %q for in-place update: %w", mid, err)
		}

		var pbMsg corev1.StoredMessage
		if len(existingProto) > 0 {
			if unmErr := proto.Unmarshal(existingProto, &pbMsg); unmErr != nil {
				return fmt.Errorf("unmarshal existing message %q: %w", mid, unmErr)
			}
		}
		pbMsg.MessageId = mid
		pbMsg.SessionId = sid
		pbMsg.Role = corev1.MessageRole(role)
		if msgSeq > 0 {
			pbMsg.Seq = uint64(msgSeq)
		}
		pbMsg.CreatedUnixMs = createdUnixMs
		pbMsg.Blocks = updatedBlocks

		var bindNull sql.NullString
		if bindTurnID != nil {
			bindNull = sql.NullString{String: *bindTurnID, Valid: true}
			pbMsg.TurnId = *bindTurnID
		} else {
			pbMsg.TurnId = existingTurn
		}

		newBlocksProto, err := proto.Marshal(&pbMsg)
		if err != nil {
			return fmt.Errorf("marshal updated message %q: %w", mid, err)
		}

		// 严格原地更新 blocks_proto 与可选 turn_id，绝不改写 messages.seq。
		if _, err := tx.ExecContext(ctx, `
UPDATE messages
SET blocks_proto = ?, turn_id = COALESCE(?, turn_id)
WHERE session_id = ? AND message_id = ?`,
			newBlocksProto, bindNull, sid, mid,
		); err != nil {
			return fmt.Errorf("update message %q in place: %w", mid, err)
		}

		if extra != nil {
			return extra(tx, nextSeq)
		}
		return nil
	}

	return s.appendEventTxLocked(ctx, sid, event, nil, statusUpdate, mutate)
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
		var requested *corev1.RequestedModel
		var msgID string
		if params.Message != nil {
			requested = params.Message.RequestedModel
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
						RequestedModel: requested,
						MessageId:      msgID,
						ClientCmdId:    params.ClientCmdID,
						ClientId:       params.ClientID,
						Prompt:         prompt,
					},
				},
			},
		}
	}

	turnID := params.TurnID
	running := corev1.TurnStatus_TURN_STATUS_RUNNING
	zeroRedo := uint32(0)
	emptyRedoStack := "[]"
	statusUpdate := &contracts.SessionStatusUpdate{
		ActiveTurnID:  &turnID,
		TurnStatus:    &running,
		RedoCount:     &zeroRedo,
		RedoStackJSON: &emptyRedoStack,
		UpdatedUnixMs: ts,
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	var bind eventMutation
	if len(params.DeliveryIDs) != 0 {
		bind = transitionDeliveries(ctx, params.SessionID, params.DeliveryIDs, "pending", "started", turnID)
	}
	return s.appendEventTxLocked(ctx, params.SessionID, ev, params.Message, statusUpdate, bind)
}

var _ contracts.HandoffTurnStore = (*SQLiteStore)(nil)

// CommitHandoffTurnTx 在单个写事务内原子完成前景异步等待态热交接的全部持久化写入：
//  1. 分配 settleSeq，落盘旧回合 turn_settled 事件、收尾助手消息与用量/会话状态更新；
//  2. 分配 commitSeq = settleSeq + 1，落盘新回合 user_turn_committed 事件、用户消息与运行态切换（清零 redo_stack）；
//  3. 若指定了 TurnSegment，在同一事务内幂等写入 session_turn_segments；
//  4. 若指定了 ConsumedContextDeltaIDs，在同一事务内精准消费对应上下文增量。
//
// 任意步骤失败均完整回滚，绝不产生旧轮已结算但新轮未落盘或缺少运行段归属的分裂状态。
func (s *SQLiteStore) CommitHandoffTurnTx(ctx context.Context, params contracts.CommitHandoffTurnParams) (contracts.CommitHandoffTurnResult, error) {
	sid := strings.TrimSpace(params.SessionID)
	if sid == "" {
		sid = strings.TrimSpace(params.CommitTurn.SessionID)
	}
	newTurnID := strings.TrimSpace(params.CommitTurn.TurnID)
	if sid == "" || newTurnID == "" {
		return contracts.CommitHandoffTurnResult{}, fmt.Errorf("%w: session_id and new turn_id are required", contracts.ErrInvalidArgument)
	}

	ts := params.CommitTurn.TimestampUnixMs
	if ts == 0 {
		ts = time.Now().UnixMilli()
	}

	commitEv := params.CommitTurn.Event
	if commitEv == nil {
		var prompt string
		var requested *corev1.RequestedModel
		var msgID string
		if params.CommitTurn.Message != nil {
			requested = params.CommitTurn.Message.RequestedModel
			msgID = params.CommitTurn.Message.MessageID
			for _, b := range params.CommitTurn.Message.Blocks {
				if tb := b.GetText(); tb != nil {
					prompt = tb.GetText()
					break
				}
			}
		}
		commitEv = &contracts.StoredEvent{
			SessionID:       sid,
			TurnID:          newTurnID,
			EventType:       "user_turn_committed",
			TimestampUnixMs: ts,
			Frame: &corev1.SessionServerFrame{
				SessionId:       sid,
				TimestampUnixMs: ts,
				TurnId:          newTurnID,
				Event: &corev1.SessionServerFrame_UserTurnCommitted{
					UserTurnCommitted: &corev1.UserTurnCommittedEvent{
						RequestedModel: requested,
						MessageId:      msgID,
						ClientCmdId:    params.CommitTurn.ClientCmdID,
						ClientId:       params.CommitTurn.ClientID,
						Prompt:         prompt,
					},
				},
			},
		}
	}

	running := corev1.TurnStatus_TURN_STATUS_RUNNING
	zeroRedo := uint32(0)
	emptyRedoStack := "[]"
	commitStatusUpdate := &contracts.SessionStatusUpdate{
		ActiveTurnID:  &newTurnID,
		TurnStatus:    &running,
		RedoCount:     &zeroRedo,
		RedoStackJSON: &emptyRedoStack,
		UpdatedUnixMs: ts,
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return contracts.CommitHandoffTurnResult{}, fmt.Errorf("begin commit handoff turn tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	meta, err := loadSessionTxMeta(ctx, tx, sid)
	if err != nil {
		return contracts.CommitHandoffTurnResult{}, err
	}

	settleSeq := meta.latestSeq + 1
	if err := applyEventInTx(ctx, tx, sid, settleSeq, &meta, params.SettleEvent, params.SettleMessage, params.SettleStatusUpdate, nil); err != nil {
		return contracts.CommitHandoffTurnResult{}, err
	}

	commitSeq := settleSeq + 1
	var bind eventMutation
	if len(params.CommitTurn.DeliveryIDs) != 0 {
		bind = transitionDeliveries(ctx, sid, params.CommitTurn.DeliveryIDs, "pending", "started", newTurnID)
	}
	if err := applyEventInTx(ctx, tx, sid, commitSeq, &meta, commitEv, params.CommitTurn.Message, commitStatusUpdate, bind); err != nil {
		return contracts.CommitHandoffTurnResult{}, err
	}

	if seg := params.TurnSegment; seg != nil && seg.SegmentID > 0 {
		segCreated := seg.CreatedUnixMs
		if segCreated == 0 {
			segCreated = ts
		}
		providerID := contracts.ResolveEffectiveProviderID(seg.ProviderID, seg.HarnessKind)
		accountID := contracts.NormalizeAccountID(seg.AccountID)
		if _, err := tx.ExecContext(ctx, `
INSERT INTO session_turn_segments (
	session_id, turn_id, segment_id, provider_id, account_id, harness_kind, model_provider, model_id, created_unix_ms
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(session_id, turn_id) DO NOTHING`,
			sid,
			newTurnID,
			int64(seg.SegmentID),
			providerID,
			accountID,
			int32(seg.HarnessKind),
			strings.TrimSpace(seg.ModelProvider),
			strings.TrimSpace(seg.ModelID),
			segCreated,
		); err != nil {
			return contracts.CommitHandoffTurnResult{}, fmt.Errorf("record handoff turn segment (%s/%s -> seg %d): %w", sid, newTurnID, seg.SegmentID, err)
		}
	}

	if len(params.ConsumedContextDeltaIDs) > 0 {
		if err := consumeContextDeltasByIDsTx(ctx, tx, sid, newTurnID, params.ConsumedContextDeltaIDs); err != nil {
			return contracts.CommitHandoffTurnResult{}, err
		}
	}

	if err := tx.Commit(); err != nil {
		return contracts.CommitHandoffTurnResult{}, fmt.Errorf("commit handoff turn tx: %w", err)
	}
	return contracts.CommitHandoffTurnResult{
		SettleSeq: settleSeq,
		CommitSeq: commitSeq,
	}, nil
}

// ListEventsAfter 按 seq 升序返回指定会话在 afterSeq 之后的持久化事件切片。
// 当 limit 大于 0 时限制最大返回条数；当 sessionID 为空时返回 [contracts.ErrInvalidArgument]，
// 会话不存在时返回 [contracts.ErrNotFound]。
func (s *SQLiteStore) ListEventsAfter(ctx context.Context, sessionID string, afterSeq uint64, limit int) ([]*contracts.StoredEvent, error) {
	if strings.TrimSpace(sessionID) == "" {
		return nil, fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}

	tx, err := s.readPool().BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, fmt.Errorf("begin list events read tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	// 先核验会话是否存在，确保空会话与不存在会话返回语义区分。
	var exists int
	if err := tx.QueryRowContext(ctx, `SELECT 1 FROM sessions WHERE session_id = ?`, sessionID).Scan(&exists); err != nil {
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

	rows, err := tx.QueryContext(ctx, query, args...)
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

// GetSnapshotData 在单次只读事务内读取包含会话元数据、近期消息窗口、
// 处于 pending 状态的审批列表与最近有序事件窗口的一致状态快照。
//
// 当 recentEventLimit 为 0 时默认选取最近 200 条事件（结果按 seq 升序返回）；
// 消息默认返回最近 20 条（受 2 MiB 软预算约束且至少保留最新一条）；
// sessionID 为空返回 [contracts.ErrInvalidArgument]，会话不存在返回 [contracts.ErrNotFound]。
func (s *SQLiteStore) GetSnapshotData(ctx context.Context, sessionID string, recentEventLimit uint32) (*contracts.SessionSnapshotData, error) {
	return s.GetSnapshotDataWindow(ctx, sessionID, 0, recentEventLimit)
}

// GetSnapshotDataWindow 在单次只读事务内按消息条数上限与近期事件上限读取一致状态快照。
func (s *SQLiteStore) GetSnapshotDataWindow(ctx context.Context, sessionID string, recentMessageLimit, recentEventLimit uint32) (*contracts.SessionSnapshotData, error) {
	if strings.TrimSpace(sessionID) == "" {
		return nil, fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}

	tx, err := s.readPool().BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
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

	// 仅加载最近一窗历史消息（默认 20 条且受 2 MiB 软字节预算约束），避免长会话全量拉取击穿传输与前端渲染。
	messages, hasMoreMessages, oldestMsgSeq, err := queryRecentMessagesWindow(
		ctx,
		tx,
		sessionID,
		0,
		recentMessageLimit,
		defaultSnapshotMessageSoftMaxBytes,
	)
	if err != nil {
		return nil, err
	}

	// 加载仍在等待裁决的审批记录。
	deliveries, err := queryDeliveries(ctx, tx, sessionID)
	if err != nil {
		return nil, err
	}

	approvals, err := queryPendingApprovals(ctx, tx, sessionID)
	if err != nil {
		return nil, err
	}

	// 只限制普通事件窗口；活跃回合和子代理的补齐逻辑仍独立执行。
	evLimit := min(recentEventLimit, maxSnapshotRecentEvents)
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

	// 若会话正处于运行中且存在活跃轮次，确保该轮次自首条事件起的全部事件均纳入 recentEvents，
	// 防止长循环回合的流式增量超过 recentEventLimit 时截断早期工具调用记录。
	if session.TurnStatus == corev1.TurnStatus_TURN_STATUS_RUNNING && session.ActiveTurnID != "" {
		var activeTurnMinSeq sql.NullInt64
		if err := tx.QueryRowContext(ctx, `
SELECT MIN(seq) FROM events WHERE session_id = ? AND turn_id = ?`,
			sessionID, session.ActiveTurnID,
		).Scan(&activeTurnMinSeq); err != nil {
			return nil, fmt.Errorf("query active turn min seq: %w", err)
		}
		if activeTurnMinSeq.Valid {
			hasPrefixGap := len(recentEvents) == 0 || recentEvents[0].Seq > uint64(activeTurnMinSeq.Int64)
			if hasPrefixGap {
				prefixQuery := `
SELECT session_id, seq, turn_id, event_type, timestamp_unix_ms, frame_proto
FROM events
WHERE session_id = ? AND seq >= ?`
				args := []any{sessionID, activeTurnMinSeq.Int64}
				if len(recentEvents) > 0 {
					prefixQuery += ` AND seq < ?`
					args = append(args, int64(recentEvents[0].Seq))
				}
				prefixQuery += ` ORDER BY seq ASC LIMIT 5000`
				prefixRows, err := tx.QueryContext(ctx, prefixQuery, args...)
				if err != nil {
					return nil, fmt.Errorf("query active turn prefix events: %w", err)
				}
				var prefixEvents []*contracts.StoredEvent
				for prefixRows.Next() {
					ev, err := scanStoredEvent(prefixRows)
					if err != nil {
						_ = prefixRows.Close()
						return nil, err
					}
					prefixEvents = append(prefixEvents, ev)
				}
				if err := prefixRows.Err(); err != nil {
					_ = prefixRows.Close()
					return nil, err
				}
				_ = prefixRows.Close()
				if len(prefixEvents) > 0 {
					recentEvents = append(prefixEvents, recentEvents...)
				}
			}
		}
	}

	hasActiveTurn := session.TurnStatus == corev1.TurnStatus_TURN_STATUS_RUNNING && session.ActiveTurnID != ""
	extSubagents, availCmds, err := loadRuntimeSnapshotsTx(ctx, tx, sessionID, hasActiveTurn)
	if err != nil {
		return nil, err
	}

	// 补齐落出 recentEvents 窗口之外的历史 SubAgent 时间线事件（思考/文本/工具/消息/父链接），
	// 并对连续流式增量做保序归并，避免切出切回或刷新后子代理只剩一条初始委派 Prompt。
	// BUG 0199: 当 extSubagents 为空时先通过 idx_events_session_type_seq 覆盖索引快筛，
	// 避免无子代理会话每次切换都白扫 10,000 行主会话 BLOB 并执行近万次 proto.Unmarshal。
	if len(recentEvents) == 0 || recentEvents[0].Seq > 1 {
		hasSubagentHistory := len(extSubagents) > 0
		if !hasSubagentHistory {
			var subErr error
			hasSubagentHistory, subErr = sessionHasSubagentEventsTx(ctx, tx, sessionID)
			if subErr != nil {
				return nil, subErr
			}
		}
		if hasSubagentHistory {
			var beforeSeq uint64
			if len(recentEvents) > 0 {
				beforeSeq = recentEvents[0].Seq
			}
			histSubEvents, histErr := loadHistoricalSubagentEventsTx(ctx, tx, sessionID, beforeSeq)
			if histErr != nil {
				return nil, histErr
			}
			if len(histSubEvents) > 0 {
				recentEvents = append(histSubEvents, recentEvents...)
			}
		}
	}

	markers, err := queryContinuationMarkersForMessages(ctx, tx, sessionID, messages)
	if err != nil {
		return nil, err
	}
	var activeContinuation *corev1.ContinuationOperation
	if openOp, openErr := queryLatestOpenContinuationTx(ctx, tx, sessionID); openErr != nil {
		return nil, openErr
	} else if openOp != nil {
		activeContinuation = openOp.ToProto(nil)
	}

	plans, err := querySessionPlansTx(ctx, tx, sessionID)
	if err != nil {
		return nil, err
	}

	return &contracts.SessionSnapshotData{
		Recap:               snapshotRecap(ctx, tx, sessionID),
		Session:             session,
		LatestSeq:           session.LatestSeq,
		Messages:            messages,
		Deliveries:          deliveries,
		PendingApprovals:    approvals,
		RecentEvents:        recentEvents,
		HasMoreMessages:     hasMoreMessages,
		OldestMessageSeq:    oldestMsgSeq,
		ExternalSubagents:   extSubagents,
		AvailableCommands:   availCmds,
		ContinuationMarkers: markers,
		ActiveContinuation:  activeContinuation,
		ComposerDraft:       snapshotComposerDraft(ctx, tx, sessionID),
		RightSideState:      snapshotSessionRightSide(ctx, tx, sessionID),
		Plans:               plans,
	}, nil
}

// LoadSessionRuntimeSnapshots 从指定会话的事件流水中只读水合外部子代理快照与最新可用斜杠命令列表；
// 当 hasActiveTurn 为 false 时，将残留的 running 或 requires_action 状态自动收敛为 unknown。
// sessionID 为空时返回 [contracts.ErrInvalidArgument]，会话不存在时返回 [contracts.ErrNotFound]。
func (s *SQLiteStore) LoadSessionRuntimeSnapshots(ctx context.Context, sessionID string, hasActiveTurn bool) ([]*corev1.ExternalSubagentSnapshot, []*corev1.SlashCommandInfo, error) {
	if strings.TrimSpace(sessionID) == "" {
		return nil, nil, fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}

	tx, err := s.readPool().BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, nil, fmt.Errorf("begin load runtime snapshots tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var exists int
	if err := tx.QueryRowContext(ctx, `SELECT 1 FROM sessions WHERE session_id = ?`, sessionID).Scan(&exists); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil, fmt.Errorf("%w: session %q", contracts.ErrNotFound, sessionID)
		}
		return nil, nil, fmt.Errorf("check session %q: %w", sessionID, err)
	}

	return loadRuntimeSnapshotsTx(ctx, tx, sessionID, hasActiveTurn)
}

// ListSessionMessages 在只读事务内按游标向前分页读取指定会话的历史结构化消息。
//
// 当 beforeSeq 为 0 时从最新一条消息起倒序取一页；当 beforeSeq > 0 时仅返回 seq < beforeSeq 的记录，
// 返回切片始终按 seq 升序排列，并同时受条数上限与 2 MiB 软字节预算控制（至少返回 1 条以防翻页卡死）。
func (s *SQLiteStore) ListSessionMessages(ctx context.Context, sessionID string, beforeSeq uint64, limit uint32) (*contracts.SessionMessagesPage, error) {
	if strings.TrimSpace(sessionID) == "" {
		return nil, fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}

	tx, err := s.readPool().BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, fmt.Errorf("begin list session messages tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := querySessionRow(ctx, tx, sessionID); err != nil {
		return nil, err
	}

	messages, hasMore, oldestSeq, err := queryRecentMessagesWindow(
		ctx,
		tx,
		sessionID,
		beforeSeq,
		limit,
		defaultSnapshotMessageSoftMaxBytes,
	)
	if err != nil {
		return nil, err
	}
	markers, err := queryContinuationMarkersForMessages(ctx, tx, sessionID, messages)
	if err != nil {
		return nil, err
	}
	return &contracts.SessionMessagesPage{
		Messages:            messages,
		HasMore:             hasMore,
		OldestSeq:           oldestSeq,
		ContinuationMarkers: markers,
	}, nil
}

func queryRecentMessagesWindow(
	ctx context.Context,
	q queryRower,
	sessionID string,
	beforeSeq uint64,
	limit uint32,
	softMaxBytes int,
) ([]*contracts.StoredMessage, bool, uint64, error) {
	effectiveLimit := int(limit)
	if effectiveLimit <= 0 {
		effectiveLimit = defaultRecentMessageLimit
	}
	if effectiveLimit > maxSessionMessagePageLimit {
		effectiveLimit = maxSessionMessagePageLimit
	}

	query := `
SELECT message_id, session_id, turn_id, role, blocks_proto, seq, created_unix_ms
FROM messages WHERE session_id = ? AND superseded_by_seq = 0`
	args := []any{sessionID}
	if beforeSeq > 0 {
		query += ` AND seq < ?`
		args = append(args, int64(beforeSeq))
	}
	query += ` ORDER BY seq DESC, created_unix_ms DESC LIMIT ?`
	args = append(args, effectiveLimit+1)

	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, false, 0, fmt.Errorf("query session messages window: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var collected []*contracts.StoredMessage
	totalBytes := 0
	hasMore := false

	for rows.Next() {
		m, rawBytes, err := scanStoredMessageWithSize(rows)
		if err != nil {
			return nil, false, 0, err
		}
		if len(collected) >= effectiveLimit {
			hasMore = true
			break
		}
		// 始终保留至少最新 1 条消息（若第 2 条恰好是同轮用户提示词且 <= 128 KiB 也一并保留），
		// 防止单条超大工具输出阻断游标分页，同时避免首屏把最新轮用户提问与助手回复拆半。
		if softMaxBytes > 0 && len(collected) > 0 && totalBytes+rawBytes > softMaxBytes {
			sameTurnSmallUserPrompt := len(collected) == 1 &&
				collected[0].TurnID != "" &&
				collected[0].TurnID == m.TurnID &&
				m.Role == corev1.MessageRole_MESSAGE_ROLE_USER &&
				rawBytes <= 128*1024
			if !sameTurnSmallUserPrompt {
				hasMore = true
				break
			}
		}
		collected = append(collected, m)
		totalBytes += rawBytes
	}
	if err := rows.Err(); err != nil {
		return nil, false, 0, err
	}

	// 反转为按 seq 升序返回。
	for i, j := 0, len(collected)-1; i < j; i, j = i+1, j-1 {
		collected[i], collected[j] = collected[j], collected[i]
	}

	if err := hydrateMessagesTurnSegments(ctx, q, sessionID, collected); err != nil {
		return nil, false, 0, err
	}

	var oldestSeq uint64
	if len(collected) > 0 {
		oldestSeq = collected[0].Seq
	}
	return collected, hasMore, oldestSeq, nil
}

// ==============================
// 私有写事务与消息/事件行扫描
// ==============================

// eventMutation 在事件写入前执行与其共享序号和事务的附加写入。
type eventMutation func(tx *sql.Tx, seq uint64) error

type sessionTxMeta struct {
	latestSeq           uint64
	sessionProviderID   string
	sessionAccountID    string
	sessionHarnessKind  int32
	sessionModelProv    string
	sessionModelID      string
	sessionProjectID    string
	sessionActiveTurnID string
}

func loadSessionTxMeta(ctx context.Context, tx *sql.Tx, sessionID string) (sessionTxMeta, error) {
	var (
		latestSeq int64
		meta      sessionTxMeta
	)
	err := tx.QueryRowContext(ctx, `
SELECT latest_seq, provider_id, account_id, harness_kind, model_provider, model_id, project_id, active_turn_id
FROM sessions WHERE session_id = ?`, sessionID).Scan(
		&latestSeq,
		&meta.sessionProviderID,
		&meta.sessionAccountID,
		&meta.sessionHarnessKind,
		&meta.sessionModelProv,
		&meta.sessionModelID,
		&meta.sessionProjectID,
		&meta.sessionActiveTurnID,
	)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return sessionTxMeta{}, fmt.Errorf("%w: session %q", contracts.ErrNotFound, sessionID)
		}
		return sessionTxMeta{}, fmt.Errorf("query session latest_seq: %w", err)
	}
	if latestSeq > 0 {
		meta.latestSeq = uint64(latestSeq)
	}
	return meta, nil
}

// appendEventTxLocked 须在调用方已持有 s.writeMu 的前提下执行。
func (s *SQLiteStore) appendEventTxLocked(
	ctx context.Context,
	sessionID string,
	event *contracts.StoredEvent,
	msg *contracts.StoredMessage,
	statusUpdate *contracts.SessionStatusUpdate,
	mutate eventMutation,
) (uint64, error) {
	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("begin append event tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	meta, err := loadSessionTxMeta(ctx, tx, sessionID)
	if err != nil {
		return 0, err
	}
	nextSeq := meta.latestSeq + 1
	if err := applyEventInTx(ctx, tx, sessionID, nextSeq, &meta, event, msg, statusUpdate, mutate); err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("commit append event tx: %w", err)
	}
	return nextSeq, nil
}

func applyEventInTx(
	ctx context.Context,
	tx *sql.Tx,
	sessionID string,
	nextSeq uint64,
	meta *sessionTxMeta,
	event *contracts.StoredEvent,
	msg *contracts.StoredMessage,
	statusUpdate *contracts.SessionStatusUpdate,
	mutate eventMutation,
) error {
	if mutate != nil {
		if err := mutate(tx, nextSeq); err != nil {
			return err
		}
	}
	now := time.Now().UnixMilli()

	if event != nil {
		ts := event.TimestampUnixMs
		if ts == 0 {
			ts = now
			event.TimestampUnixMs = ts
		}
		event.SessionID = sessionID
		event.Seq = nextSeq

		var (
			frameBytes []byte
			err        error
		)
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
				return fmt.Errorf("marshal session server frame: %w", err)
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
			return fmt.Errorf("insert event seq=%d: %w", nextSeq, err)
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
			return fmt.Errorf("marshal stored message: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `
INSERT INTO messages (message_id, session_id, turn_id, role, blocks_proto, seq, created_unix_ms)
VALUES (?, ?, ?, ?, ?, ?, ?)`,
			msg.MessageID, sessionID, msg.TurnID, int32(msg.Role), blocksProto, int64(nextSeq), msg.CreatedUnixMs,
		); err != nil {
			return fmt.Errorf("insert message %q: %w", msg.MessageID, err)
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
		if statusUpdate.RedoCount != nil {
			setClauses = append(setClauses, "redo_count = ?")
			args = append(args, int64(*statusUpdate.RedoCount))
		}
		if statusUpdate.RedoStackJSON != nil {
			redoJSON := strings.TrimSpace(*statusUpdate.RedoStackJSON)
			if redoJSON == "" {
				redoJSON = "[]"
			}
			setClauses = append(setClauses, "redo_stack_json = ?")
			args = append(args, redoJSON)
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
		var configOptsJSONPtr *string
		if statusUpdate.ConfigOptions != nil {
			configOptsJSON, err := marshalConfigOptions(*statusUpdate.ConfigOptions)
			if err != nil {
				return err
			}
			configOptsJSONPtr = &configOptsJSON
			setClauses = append(setClauses, "config_options_json = ?")
			args = append(args, configOptsJSON)
		}
		if statusUpdate.ModelProvider != nil {
			setClauses = append(setClauses, "model_provider = ?")
			args = append(args, *statusUpdate.ModelProvider)
		}
		if statusUpdate.ModelID != nil {
			setClauses = append(setClauses, "model_id = ?")
			args = append(args, *statusUpdate.ModelID)
		}
		if statusUpdate.ControlMode != nil {
			setClauses = append(setClauses, "control_mode = ?")
			args = append(args, contracts.SessionControlModeToDB(*statusUpdate.ControlMode))
		}
		if statusUpdate.ControlUpdatedUnixMs != nil {
			setClauses = append(setClauses, "control_updated_unix_ms = ?")
			args = append(args, *statusUpdate.ControlUpdatedUnixMs)
		}
		if statusUpdate.TakeoverStartSeq != nil {
			setClauses = append(setClauses, "takeover_start_seq = ?")
			args = append(args, int64(*statusUpdate.TakeoverStartSeq))
		}
		if statusUpdate.HandoverToUser != nil {
			handoverInt := 0
			if *statusUpdate.HandoverToUser {
				handoverInt = 1
			}
			setClauses = append(setClauses, "handover_to_user = ?")
			args = append(args, handoverInt)
		}
		if statusUpdate.ExpectedSegmentID != nil ||
			statusUpdate.ExternalSessionID != nil ||
			statusUpdate.ModelProvider != nil ||
			statusUpdate.ModelID != nil ||
			configOptsJSONPtr != nil {
			if err := syncActiveSegmentFieldsTx(
				ctx,
				tx,
				sessionID,
				statusUpdate.ExpectedSegmentID,
				statusUpdate.ExternalSessionID,
				nil,
				statusUpdate.ModelProvider,
				statusUpdate.ModelID,
				configOptsJSONPtr,
			); err != nil {
				return err
			}
		}
	}
	setClauses = append(setClauses, "updated_unix_ms = ?")
	args = append(args, updatedAt, sessionID)

	updateSQL := fmt.Sprintf("UPDATE sessions SET %s WHERE session_id = ?", strings.Join(setClauses, ", "))
	if _, err := tx.ExecContext(ctx, updateSQL, args...); err != nil {
		return fmt.Errorf("update session latest_seq: %w", err)
	}

	// 同事务原子追加/累加本回合本地消耗台账，保证与 sessions.usage_* 严格一致且删会话后不失真。
	if statusUpdate != nil && statusUpdate.UsageDelta != nil && hasNonZeroUsage(statusUpdate.UsageDelta) {
		modelProv := meta.sessionModelProv
		if statusUpdate.ModelProvider != nil {
			modelProv = *statusUpdate.ModelProvider
		}
		modelID := meta.sessionModelID
		if statusUpdate.ModelID != nil {
			modelID = *statusUpdate.ModelID
		}
		turnID := resolveUsageLedgerTurnID(event, msg, statusUpdate, meta.sessionActiveTurnID, nextSeq)
		recordedMs := resolveUsageLedgerRecordedMs(event, statusUpdate, now)
		usageHarnessKind := corev1.HarnessKind(meta.sessionHarnessKind)
		if statusUpdate.SegmentHarnessKind != nil && *statusUpdate.SegmentHarnessKind != corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
			usageHarnessKind = *statusUpdate.SegmentHarnessKind
		}
		rawUsageProvider := meta.sessionProviderID
		if statusUpdate.SegmentProviderID != nil && strings.TrimSpace(*statusUpdate.SegmentProviderID) != "" {
			rawUsageProvider = strings.TrimSpace(*statusUpdate.SegmentProviderID)
		}
		effectiveProvider := contracts.ResolveEffectiveProviderID(rawUsageProvider, usageHarnessKind)
		rawUsageAccount := meta.sessionAccountID
		if statusUpdate.SegmentAccountID != nil && strings.TrimSpace(*statusUpdate.SegmentAccountID) != "" {
			rawUsageAccount = strings.TrimSpace(*statusUpdate.SegmentAccountID)
		}
		effectiveAccount := contracts.NormalizeAccountID(rawUsageAccount)
		costUSD := statusUpdate.UsageDelta.CostUSD
		if costUSD < 0 {
			costUSD = 0
		}
		costSource := contracts.UsageCostSourceUnknown
		if costUSD > 0 {
			costSource = contracts.UsageCostSourceReported
		}
		if err := upsertUsageTurnLedgerTx(ctx, tx, contracts.UsageLedgerRecord{
			SessionID:        sessionID,
			TurnID:           turnID,
			ProviderID:       effectiveProvider,
			AccountID:        effectiveAccount,
			HarnessKind:      usageHarnessKind,
			ModelProvider:    modelProv,
			ModelID:          modelID,
			ProjectID:        meta.sessionProjectID,
			InputTokens:      statusUpdate.UsageDelta.InputTokens,
			OutputTokens:     statusUpdate.UsageDelta.OutputTokens,
			CacheReadTokens:  statusUpdate.UsageDelta.CacheReadTokens,
			CacheWriteTokens: statusUpdate.UsageDelta.CacheWriteTokens,
			ThoughtTokens:    statusUpdate.UsageDelta.ThoughtTokens,
			CostUSD:          costUSD,
			CostSource:       costSource,
			RecordedUnixMs:   recordedMs,
		}); err != nil {
			return fmt.Errorf("upsert usage_turn_ledger: %w", err)
		}
	}

	meta.latestSeq = nextSeq
	if statusUpdate != nil {
		if statusUpdate.ActiveTurnID != nil {
			meta.sessionActiveTurnID = *statusUpdate.ActiveTurnID
		}
		if statusUpdate.ModelProvider != nil {
			meta.sessionModelProv = *statusUpdate.ModelProvider
		}
		if statusUpdate.ModelID != nil {
			meta.sessionModelID = *statusUpdate.ModelID
		}
	}
	return nil
}

func scanStoredMessageWithSize(s rowScanner) (*contracts.StoredMessage, int, error) {
	var (
		msg         contracts.StoredMessage
		role        int32
		blocksProto []byte
		seq         int64
	)
	if err := s.Scan(&msg.MessageID, &msg.SessionID, &msg.TurnID, &role, &blocksProto, &seq, &msg.CreatedUnixMs); err != nil {
		return nil, 0, err
	}
	msg.Role = corev1.MessageRole(role)
	msg.Seq = uint64(seq)

	if len(blocksProto) > 0 {
		var pbMsg corev1.StoredMessage
		if err := proto.Unmarshal(blocksProto, &pbMsg); err != nil {
			return nil, 0, fmt.Errorf("unmarshal message %q blocks_proto: %w", msg.MessageID, err)
		}
		msg.Blocks = pbMsg.GetBlocks()
		msg.RequestedModel = pbMsg.GetRequestedModel()
	}
	return &msg, len(blocksProto), nil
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
	// database/sql.Scan 至 *[]byte 时已将数据复制给调用方，无需再复制一份。
	ev.PayloadBytes = frameProto

	if len(frameProto) > 0 {
		frame := &corev1.SessionServerFrame{}
		if err := proto.Unmarshal(frameProto, frame); err != nil {
			return nil, fmt.Errorf("unmarshal event seq=%d frame_proto: %w", ev.Seq, err)
		}
		ev.Frame = frame
	}
	return &ev, nil
}

const (
	maxSnapshotRecentEvents       = 1000  // 普通近期事件窗口上限，不影响 WatchSession 的有序重放。
	maxHistoricalSubagentScanRows = 10000 // 单次快照最多回溯扫描的事件行数
	maxHistoricalSubagentFrames   = 600   // 归并后最多随快照返回的历史 SubAgent 时间线帧数
)

// sessionHasSubagentEventsTx 利用 idx_events_session_type_seq 覆盖索引在 <0.1ms 内判断会话是否包含子代理事件（BUG 0199）。
func sessionHasSubagentEventsTx(ctx context.Context, q queryRower, sessionID string) (bool, error) {
	var marker int
	err := q.QueryRowContext(ctx, `
SELECT 1 FROM events
WHERE session_id = ? AND event_type IN ('subagent_updated', 'subagent_message')
LIMIT 1`, sessionID).Scan(&marker)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("probe subagent events: %w", err)
	}
	return true, nil
}

// loadHistoricalSubagentEventsTx 回溯读取 seq < beforeSeq（beforeSeq == 0 表示不设上界）期间的
// 外部子代理时间线帧与父级 LinkedSubagentId 工具关联帧，并对连续流式增量做保序归并。
func loadHistoricalSubagentEventsTx(
	ctx context.Context,
	q queryRower,
	sessionID string,
	beforeSeq uint64,
) ([]*contracts.StoredEvent, error) {
	// 仅对序号取最近一窗，再按升序逐行读取正文。避免在 Go 中暂存上万条主会话帧后再反转。
	query := `
SELECT session_id, seq, turn_id, event_type, timestamp_unix_ms, frame_proto
FROM events WHERE session_id = ? AND seq IN (
  SELECT seq FROM events WHERE session_id = ?
  AND event_type IN (
    'subagent_updated',
    'subagent_message',
    'text_delta',
    'thinking_delta',
    'tool_call_started',
    'tool_call_delta',
    'tool_call_completed'
  )`
	args := []any{sessionID, sessionID}
	if beforeSeq > 0 {
		query += ` AND seq < ?`
		args = append(args, int64(beforeSeq))
	}
	query += ` ORDER BY seq DESC LIMIT ?) ORDER BY seq ASC`
	args = append(args, maxHistoricalSubagentScanRows)

	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("query historical subagent events: %w", err)
	}
	defer func() { _ = rows.Close() }()

	type streamSlot struct {
		eventType string
		itemID    string
		turnID    string
		ev        *contracts.StoredEvent
	}
	var (
		out            []*contracts.StoredEvent
		lastStream     = make(map[string]*streamSlot)
		toolDeltaSlots = make(map[string]*contracts.StoredEvent)
		msgSlots       = make(map[string]*contracts.StoredEvent)
	)

	// 这些帧专供本次快照使用；直接合并，不保留失效的序列化副本。
	// 相同输出字段重复追加时复用缓冲，避免逐段复制整段前缀。
	buffers := make(map[*string]*strings.Builder)
	appendChunk := func(dst *string, chunk string) {
		buf := buffers[dst]
		if buf == nil {
			buf = new(strings.Builder)
			buf.WriteString(*dst)
			buffers[dst] = buf
		}
		buf.WriteString(chunk)
		*dst = buf.String()
	}
	for rows.Next() {
		ev, err := scanStoredEvent(rows)
		if err != nil {
			return nil, err
		}
		ev.PayloadBytes = nil
		if ev.Frame == nil {
			continue
		}
		switch ev.EventType {
		case string(contracts.CanonicalEventSubagentUpdated):
			if su := ev.Frame.GetSubagentUpdated(); su != nil && su.GetSubagent() != nil {
				out = append(out, ev)
			}

		case string(contracts.CanonicalEventSubagentMessage):
			sm := ev.Frame.GetSubagentMessage()
			if sm == nil {
				continue
			}
			msgID := strings.TrimSpace(sm.GetMessageId())
			if sm.GetIsChunk() && msgID != "" {
				if prev := msgSlots[msgID]; prev != nil && prev.Frame != nil {
					if prevSM := prev.Frame.GetSubagentMessage(); prevSM != nil {
						appendChunk(&prevSM.Content, sm.GetContent())
						if prevSM.SenderSubagentId == "" {
							prevSM.SenderSubagentId = sm.GetSenderSubagentId()
						}
						if prevSM.RecipientSubagentId == "" {
							prevSM.RecipientSubagentId = sm.GetRecipientSubagentId()
						}
						continue
					}
				}
			}
			out = append(out, ev)
			if msgID != "" {
				msgSlots[msgID] = ev
			}

		case string(contracts.CanonicalEventTextDelta):
			td := ev.Frame.GetTextDelta()
			if td == nil || strings.TrimSpace(td.GetSubagentId()) == "" {
				continue
			}
			sid := strings.TrimSpace(td.GetSubagentId())
			if slot := lastStream[sid]; slot != nil &&
				slot.eventType == ev.EventType &&
				slot.itemID == td.GetItemId() &&
				slot.turnID == ev.TurnID {
				appendChunk(&slot.ev.Frame.GetTextDelta().Delta, td.GetDelta())
				continue
			}
			out = append(out, ev)
			lastStream[sid] = &streamSlot{
				eventType: ev.EventType,
				itemID:    td.GetItemId(),
				turnID:    ev.TurnID,
				ev:        ev,
			}

		case string(contracts.CanonicalEventThinkingDelta):
			th := ev.Frame.GetThinkingDelta()
			if th == nil || strings.TrimSpace(th.GetSubagentId()) == "" {
				continue
			}
			sid := strings.TrimSpace(th.GetSubagentId())
			if slot := lastStream[sid]; slot != nil &&
				slot.eventType == ev.EventType &&
				slot.itemID == th.GetItemId() &&
				slot.turnID == ev.TurnID {
				appendChunk(&slot.ev.Frame.GetThinkingDelta().Delta, th.GetDelta())
				continue
			}
			out = append(out, ev)
			lastStream[sid] = &streamSlot{
				eventType: ev.EventType,
				itemID:    th.GetItemId(),
				turnID:    ev.TurnID,
				ev:        ev,
			}

		case string(contracts.CanonicalEventToolCallStarted):
			tc := ev.Frame.GetToolCallStarted()
			if tc == nil {
				continue
			}
			sid := strings.TrimSpace(tc.GetSubagentId())
			linked := strings.TrimSpace(tc.GetLinkedSubagentId())
			if sid == "" && linked == "" {
				continue
			}
			if sid != "" {
				delete(lastStream, sid)
			}
			out = append(out, ev)

		case string(contracts.CanonicalEventToolCallDelta):
			td := ev.Frame.GetToolCallDelta()
			if td == nil || strings.TrimSpace(td.GetSubagentId()) == "" {
				continue
			}
			sid := strings.TrimSpace(td.GetSubagentId())
			key := sid + "\x00" + td.GetToolCallId()
			if prev := toolDeltaSlots[key]; prev != nil && prev.Frame != nil {
				if prevTD := prev.Frame.GetToolCallDelta(); prevTD != nil {
					appendChunk(&prevTD.OutputDelta, td.GetOutputDelta())
					continue
				}
			}
			out = append(out, ev)
			toolDeltaSlots[key] = ev

		case string(contracts.CanonicalEventToolCallCompleted):
			tc := ev.Frame.GetToolCallCompleted()
			if tc == nil {
				continue
			}
			sid := strings.TrimSpace(tc.GetSubagentId())
			linked := strings.TrimSpace(tc.GetLinkedSubagentId())
			if sid == "" && linked == "" {
				continue
			}
			if sid != "" {
				delete(lastStream, sid)
				delete(toolDeltaSlots, sid+"\x00"+tc.GetToolCallId())
			}
			out = append(out, ev)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	if len(out) > maxHistoricalSubagentFrames {
		out = out[len(out)-maxHistoricalSubagentFrames:]
	}
	return out, nil
}

func loadRuntimeSnapshotsTx(
	ctx context.Context,
	q queryRower,
	sessionID string,
	hasActiveTurn bool,
) ([]*corev1.ExternalSubagentSnapshot, []*corev1.SlashCommandInfo, error) {
	rows, err := q.QueryContext(ctx, `
SELECT event_type, frame_proto
FROM events
WHERE session_id = ? AND event_type IN ('subagent_updated', 'available_commands_updated')
ORDER BY seq ASC`, sessionID)
	if err != nil {
		return nil, nil, fmt.Errorf("query session runtime snapshots: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var (
		subagentOrder []string
		subagentMap   = make(map[string]*corev1.ExternalSubagentSnapshot)
		commands      []*corev1.SlashCommandInfo
	)
	for rows.Next() {
		var (
			evType     string
			frameProto []byte
		)
		if err := rows.Scan(&evType, &frameProto); err != nil {
			return nil, nil, fmt.Errorf("scan runtime snapshot row: %w", err)
		}
		if len(frameProto) == 0 {
			continue
		}
		var frame corev1.SessionServerFrame
		if err := proto.Unmarshal(frameProto, &frame); err != nil {
			return nil, nil, fmt.Errorf("unmarshal runtime snapshot event %q: %w", evType, err)
		}
		switch evType {
		case string(contracts.CanonicalEventSubagentUpdated):
			su := frame.GetSubagentUpdated()
			if su == nil || su.GetSubagent() == nil {
				continue
			}
			sub := proto.Clone(su.GetSubagent()).(*corev1.ExternalSubagentSnapshot)
			sid := strings.TrimSpace(sub.GetSubagentId())
			if sid == "" {
				continue
			}
			if _, exists := subagentMap[sid]; !exists {
				subagentOrder = append(subagentOrder, sid)
			}
			next := proto.Clone(sub).(*corev1.ExternalSubagentSnapshot)
			runtimesnapshot.FillSubagentMetadata(next, subagentMap[sid])
			subagentMap[sid] = next
		case string(contracts.CanonicalEventAvailableCommandsUpdated):
			acu := frame.GetAvailableCommandsUpdated()
			if acu == nil {
				continue
			}
			commands = runtimesnapshot.CloneSlashCommands(acu.GetCommands())
			if commands == nil {
				// 显式清空命令列表与从未收到更新不同。
				commands = []*corev1.SlashCommandInfo{}
			}
		}
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("iterate runtime snapshot rows: %w", err)
	}

	var subagents []*corev1.ExternalSubagentSnapshot
	if len(subagentOrder) > 0 {
		subagents = make([]*corev1.ExternalSubagentSnapshot, 0, len(subagentOrder))
		for _, sid := range subagentOrder {
			sub := subagentMap[sid]
			if !hasActiveTurn && (sub.GetState() == "running" || sub.GetState() == "requires_action") {
				sub.State = "unknown"
			}
			subagents = append(subagents, sub)
		}
	}
	return subagents, commands, nil
}

// FindCommittedTurnByClientCmdID 按会话与 client_cmd_id 倒序回溯已落盘的 user_turn_committed 事件，
// 保障守护进程重启或 Actor 驱逐后仍可对直发消息进行权威幂等去重与对账（BUG 0135）。
func (s *SQLiteStore) FindCommittedTurnByClientCmdID(ctx context.Context, sessionID, clientCmdID string) (*contracts.CommittedTurnReceipt, error) {
	sid := strings.TrimSpace(sessionID)
	cid := strings.TrimSpace(clientCmdID)
	if sid == "" || cid == "" {
		return nil, nil
	}
	rows, err := s.sqlDB.QueryContext(ctx, `
SELECT seq, turn_id, frame_proto
FROM events
WHERE session_id = ? AND event_type = 'user_turn_committed'
ORDER BY seq DESC`, sid)
	if err != nil {
		return nil, fmt.Errorf("query committed turn by client_cmd_id: %w", err)
	}
	defer func() { _ = rows.Close() }()

	for rows.Next() {
		var (
			seq        uint64
			turnID     string
			frameProto []byte
		)
		if err := rows.Scan(&seq, &turnID, &frameProto); err != nil {
			return nil, fmt.Errorf("scan committed turn event: %w", err)
		}
		var frame corev1.SessionServerFrame
		if err := proto.Unmarshal(frameProto, &frame); err != nil {
			continue
		}
		utc := frame.GetUserTurnCommitted()
		if utc == nil {
			continue
		}
		if strings.TrimSpace(utc.GetClientCmdId()) == cid {
			resolvedTurnID := strings.TrimSpace(turnID)
			if resolvedTurnID == "" {
				resolvedTurnID = strings.TrimSpace(frame.GetTurnId())
			}
			return &contracts.CommittedTurnReceipt{
				SessionID:   sid,
				TurnID:      resolvedTurnID,
				Seq:         seq,
				ClientCmdID: cid,
				ClientID:    strings.TrimSpace(utc.GetClientId()),
				MessageID:   strings.TrimSpace(utc.GetMessageId()),
				Prompt:      utc.GetPrompt(),
			}, nil
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate committed turn events: %w", err)
	}
	return nil, nil
}

// UpdateMessageBlocks 按 (sessionID, msg.MessageID) 原位更新已落盘消息的 blocks_proto，
// 供回合结算后收到迟到工具入参/工具名富化帧时持久化补齐 AskQuestion 载荷（BUG 0204 #5a）。
func (s *SQLiteStore) UpdateMessageBlocks(ctx context.Context, sessionID string, msg *contracts.StoredMessage) error {
	sid := strings.TrimSpace(sessionID)
	if sid == "" || msg == nil || strings.TrimSpace(msg.MessageID) == "" {
		return nil
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	blocksProto, err := proto.Marshal(msg.ToProto())
	if err != nil {
		return fmt.Errorf("marshal updated message blocks: %w", err)
	}
	if _, err := s.sqlDB.ExecContext(ctx, `
UPDATE messages
SET blocks_proto = ?
WHERE session_id = ? AND message_id = ?`,
		blocksProto, sid, strings.TrimSpace(msg.MessageID),
	); err != nil {
		return fmt.Errorf("update message blocks (%s/%s): %w", sid, msg.MessageID, err)
	}
	return nil
}

var _ contracts.SessionContextWindowRecoveryStore = (*SQLiteStore)(nil)

// FindLatestActiveContextWindow 经既有 idx_events_session_type_seq 索引按 seq 降序回查
// 归属于当前存活主线回合的最新权威上下文窗口快照（零 SQLite Schema 变更，design/0095）。
//
// 当 minSeqExclusive > 0 时，凡 seq <= minSeqExclusive 立即停止扫描，绝不穿透压缩边界读取压缩前的旧虚高水位；
// 遇跨渠道切换事件 continuation_committed 同样立即终止，隔离旧段水位；
// 若压缩后最新事件本身为 Compacted=true && UsedTokens>0（即使 TurnId 为空，如空闲态 /compact），直接优先返回；
// 若遇 Compacted=true && UsedTokens==0 的压缩重置帧，停止向更早事件穿透。
func (s *SQLiteStore) FindLatestActiveContextWindow(
	ctx context.Context,
	sessionID string,
	allowedTurnIDs map[string]struct{},
	preferredTurnID string,
	minSeqExclusive uint64,
) (*contracts.ContextWindowSnapshot, error) {
	sid := strings.TrimSpace(sessionID)
	if sid == "" || len(allowedTurnIDs) == 0 {
		return nil, nil
	}
	preferredTurnID = strings.TrimSpace(preferredTurnID)
	rows, err := s.readPool().QueryContext(ctx, `
SELECT seq, turn_id, event_type, frame_proto
FROM events
WHERE session_id = ? AND event_type IN ('turn_settled', 'usage_updated', 'continuation_committed')
ORDER BY seq DESC
LIMIT 512`, sid)
	if err != nil {
		return nil, fmt.Errorf("query latest active context window: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var fallback *contracts.ContextWindowSnapshot
	for rows.Next() {
		var (
			seq        int64
			turnID     string
			eventType  string
			frameProto []byte
		)
		if scanErr := rows.Scan(&seq, &turnID, &eventType, &frameProto); scanErr != nil {
			return nil, fmt.Errorf("scan context window event: %w", scanErr)
		}
		if eventType == "continuation_committed" {
			break
		}
		if minSeqExclusive > 0 && seq <= int64(minSeqExclusive) {
			break
		}
		var frame corev1.SessionServerFrame
		if unmarshalErr := proto.Unmarshal(frameProto, &frame); unmarshalErr != nil {
			continue
		}
		effTurnID := strings.TrimSpace(turnID)
		if effTurnID == "" {
			effTurnID = strings.TrimSpace(frame.GetTurnId())
		}
		var pbCW *corev1.ContextWindowMetrics
		switch eventType {
		case "turn_settled":
			pbCW = frame.GetTurnSettled().GetContextWindow()
		case "usage_updated":
			pbCW = frame.GetUsageUpdated().GetContextWindow()
		}
		if pbCW == nil {
			continue
		}
		if pbCW.GetCompacted() {
			if pbCW.GetUsedTokens() > 0 {
				if fallback != nil {
					return fallback, nil
				}
				return contracts.ContextWindowSnapshotFromProto(pbCW), nil
			}
			// 压缩后落盘的零水位重置帧：严禁继续向下穿透读取压缩前的旧虚高水位。
			break
		}
		if pbCW.GetUsedTokens() == 0 {
			continue
		}
		if effTurnID == "" {
			continue
		}
		if _, ok := allowedTurnIDs[effTurnID]; !ok {
			continue
		}
		if preferredTurnID == "" || effTurnID == preferredTurnID {
			return contracts.ContextWindowSnapshotFromProto(pbCW), nil
		}
		if fallback == nil {
			fallback = contracts.ContextWindowSnapshotFromProto(pbCW)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate context window events: %w", err)
	}
	return fallback, nil
}

// FindLatestCompletedCompactionEvent 经既有 idx_events_session_type_seq 索引查找当前活跃段内
// 未被后续非 FILES_ONLY 回退越过的最新一条 status=="completed" 的 compaction_updated 事件序号与摘要（design/0095）。
func (s *SQLiteStore) FindLatestCompletedCompactionEvent(
	ctx context.Context,
	sessionID string,
	maxActiveMsgSeq uint64,
	sessionCompactedThroughSeq uint64,
) (uint64, string, error) {
	sid := strings.TrimSpace(sessionID)
	if sid == "" || maxActiveMsgSeq == 0 {
		return 0, "", nil
	}
	rows, err := s.readPool().QueryContext(ctx, `
SELECT seq, event_type, frame_proto
FROM events
WHERE session_id = ? AND event_type IN ('compaction_updated', 'continuation_committed', 'session_rolled_back')
ORDER BY seq DESC
LIMIT 128`, sid)
	if err != nil {
		return 0, "", fmt.Errorf("query latest completed compaction event: %w", err)
	}
	defer func() { _ = rows.Close() }()

	sawConvRollback := false
	for rows.Next() {
		var (
			seq        int64
			eventType  string
			frameProto []byte
		)
		if scanErr := rows.Scan(&seq, &eventType, &frameProto); scanErr != nil {
			return 0, "", fmt.Errorf("scan compaction_updated event: %w", scanErr)
		}
		if eventType == "continuation_committed" {
			// 严格隔离历史渠道运行段，绝不把第 1 段的压缩事件带入第 2 段。
			break
		}
		var frame corev1.SessionServerFrame
		if unmarshalErr := proto.Unmarshal(frameProto, &frame); unmarshalErr != nil {
			continue
		}
		if eventType == "session_rolled_back" {
			rb := frame.GetSessionRolledBack()
			if rb == nil || rb.GetMode() != corev1.RollbackMode_ROLLBACK_MODE_FILES_ONLY {
				sawConvRollback = true
			}
			continue
		}
		cu := frame.GetCompactionUpdated()
		if cu == nil {
			continue
		}
		if strings.EqualFold(strings.TrimSpace(cu.GetStatus()), "completed") && seq > 0 {
			// 若该压缩事件之后发生过非 FILES_ONLY 对话回退，且当前会话已清零压缩锚点或存活消息已越过压缩边界，
			// 则该次历史压缩已失效，停止回溯防止旧摘要复活。
			if sawConvRollback && (sessionCompactedThroughSeq == 0 || maxActiveMsgSeq < sessionCompactedThroughSeq) {
				break
			}
			return uint64(seq), strings.TrimSpace(cu.GetSummary()), nil
		}
	}
	if err := rows.Err(); err != nil {
		return 0, "", fmt.Errorf("iterate compaction_updated events: %w", err)
	}
	return 0, "", nil
}
