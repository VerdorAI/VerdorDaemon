package storage

import (
	"context"
	"database/sql"
	"fmt"
	"sort"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/protobuf/proto"
)

// ==============================
// 导出会话执行计划仓储与主线重建方法（design/0075）
// ==============================

// AppendPlanEventTx 在单一 SQLite 写锁与单事务内为 sessionID 分配全局严格单调递增的 nextSeq，
// 以 nextSeq 覆写 plan.Revision、event.Seq、event.Frame.Seq 及 PlanUpdated.Plan.Revision，
// 同步序列化写入 events（event_type = "plan_updated"），并在 session_plans 表原子执行
// UPSERT（removed == false）或 DELETE（removed == true）。
//
// 当 sessionID 为空或 plan 为 nil 时返回 [contracts.ErrInvalidArgument]；
// 当目标会话不存在时返回 [contracts.ErrNotFound]。
func (s *SQLiteStore) AppendPlanEventTx(
	ctx context.Context,
	sessionID string,
	event *contracts.StoredEvent,
	plan *corev1.SessionPlanSnapshot,
	removed bool,
) (uint64, error) {
	sid := strings.TrimSpace(sessionID)
	if sid == "" || plan == nil {
		return 0, fmt.Errorf("%w: session_id and plan are required", contracts.ErrInvalidArgument)
	}

	plan.PlanId = normalizeStoredPlanID(plan.GetPlanId())
	plan.SubagentId = strings.TrimSpace(plan.GetSubagentId())
	plan.Kind = normalizeStoredPlanKind(plan.GetKind())

	ts := plan.GetUpdatedUnixMs()
	if ts <= 0 && event != nil && event.TimestampUnixMs > 0 {
		ts = event.TimestampUnixMs
	}
	if ts <= 0 {
		ts = time.Now().UnixMilli()
	}
	plan.UpdatedUnixMs = ts

	ev := event
	if ev == nil {
		ev = &contracts.StoredEvent{
			SessionID:       sid,
			TurnID:          strings.TrimSpace(plan.GetTurnId()),
			EventType:       string(contracts.CanonicalEventPlanUpdated),
			TimestampUnixMs: ts,
			Frame: &corev1.SessionServerFrame{
				SessionId:       sid,
				TimestampUnixMs: ts,
				TurnId:          strings.TrimSpace(plan.GetTurnId()),
				Event: &corev1.SessionServerFrame_PlanUpdated{
					PlanUpdated: &corev1.PlanUpdatedEvent{
						Plan:    plan,
						Removed: removed,
					},
				},
			},
		}
	} else {
		if strings.TrimSpace(ev.EventType) == "" {
			ev.EventType = string(contracts.CanonicalEventPlanUpdated)
		}
		if ev.TimestampUnixMs <= 0 {
			ev.TimestampUnixMs = ts
		}
		if strings.TrimSpace(ev.TurnID) == "" && strings.TrimSpace(plan.GetTurnId()) != "" {
			ev.TurnID = strings.TrimSpace(plan.GetTurnId())
		} else if strings.TrimSpace(plan.GetTurnId()) == "" && strings.TrimSpace(ev.TurnID) != "" {
			plan.TurnId = strings.TrimSpace(ev.TurnID)
		}
		if ev.Frame == nil {
			ev.Frame = &corev1.SessionServerFrame{
				SessionId:       sid,
				TimestampUnixMs: ev.TimestampUnixMs,
				TurnId:          ev.TurnID,
				Event: &corev1.SessionServerFrame_PlanUpdated{
					PlanUpdated: &corev1.PlanUpdatedEvent{
						Plan:    plan,
						Removed: removed,
					},
				},
			}
		} else if pu := ev.Frame.GetPlanUpdated(); pu == nil {
			ev.Frame.Event = &corev1.SessionServerFrame_PlanUpdated{
				PlanUpdated: &corev1.PlanUpdatedEvent{
					Plan:    plan,
					Removed: removed,
				},
			}
		} else {
			if pu.Plan == nil {
				pu.Plan = plan
			}
			pu.Removed = removed
		}
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	mutate := func(tx *sql.Tx, nextSeq uint64) error {
		plan.Revision = nextSeq
		if ev.Frame != nil {
			if pu := ev.Frame.GetPlanUpdated(); pu != nil && pu.Plan != nil {
				pu.Plan.PlanId = plan.PlanId
				pu.Plan.SubagentId = plan.SubagentId
				pu.Plan.Kind = plan.Kind
				pu.Plan.TurnId = plan.TurnId
				pu.Plan.UpdatedUnixMs = plan.UpdatedUnixMs
				pu.Plan.Revision = nextSeq
				pu.Removed = removed
			}
		}
		if removed {
			return deleteSessionPlanTx(ctx, tx, sid, plan.SubagentId, plan.PlanId)
		}
		return upsertSessionPlanTx(ctx, tx, sid, plan)
	}

	return s.appendEventTxLocked(ctx, sid, ev, nil, nil, mutate)
}

// ListSessionPlans 按 updated_unix_ms DESC、revision DESC 查询并反序列化指定会话的全部活跃执行计划快照。
// 当 sessionID 为空时返回 [contracts.ErrInvalidArgument]；无活跃计划时返回 nil, nil。
func (s *SQLiteStore) ListSessionPlans(ctx context.Context, sessionID string) ([]*corev1.SessionPlanSnapshot, error) {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return nil, fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}
	return querySessionPlansTx(ctx, s.sqlDB, sid)
}

// RebuildActiveSessionPlansTx 在回退（Rollback）或重做（Redo）同一写事务内清空并按活跃主线重放重建 session_plans。
//
// 重放规则严格对齐 design/0040 与 design/0075 的追加式软归档模型：仅按 seq ASC 重放 events 表中
// event_type = 'plan_updated' 且所属 turn_id 未被软归档（turn_id = '' 或在 messages 表中不存在
// superseded_by_seq <> 0 的记录）的事件，杜绝交错回退下错误复活废止分支的旧计划；
// 重建落盘时将活跃槽位的 revision 提升至 nextSeq（保证全局单调不倒退）。
func RebuildActiveSessionPlansTx(ctx context.Context, tx *sql.Tx, sessionID string, nextSeq uint64) error {
	sid := strings.TrimSpace(sessionID)
	if tx == nil || sid == "" {
		return fmt.Errorf("%w: tx and session_id are required", contracts.ErrInvalidArgument)
	}

	if _, err := tx.ExecContext(ctx, `DELETE FROM session_plans WHERE session_id = ?`, sid); err != nil {
		return fmt.Errorf("clear session_plans for rebuild %q: %w", sid, err)
	}

	rows, err := tx.QueryContext(ctx, `
SELECT seq, turn_id, timestamp_unix_ms, frame_proto
FROM events
WHERE session_id = ?
  AND event_type = ?
  AND (
      turn_id = ''
      OR NOT EXISTS (
          SELECT 1 FROM messages m
          WHERE m.session_id = events.session_id
            AND m.turn_id = events.turn_id
            AND m.superseded_by_seq <> 0
      )
  )
ORDER BY seq ASC`, sid, string(contracts.CanonicalEventPlanUpdated))
	if err != nil {
		return fmt.Errorf("query active plan_updated events for rebuild %q: %w", sid, err)
	}

	rebuilt := make(map[string]*corev1.SessionPlanSnapshot)
	for rows.Next() {
		var (
			seq        int64
			evTurnID   string
			evTsMs     int64
			frameBytes []byte
		)
		if scanErr := rows.Scan(&seq, &evTurnID, &evTsMs, &frameBytes); scanErr != nil {
			_ = rows.Close()
			return fmt.Errorf("scan plan_updated event for rebuild %q: %w", sid, scanErr)
		}
		if len(frameBytes) == 0 {
			continue
		}
		var frame corev1.SessionServerFrame
		if err := proto.Unmarshal(frameBytes, &frame); err != nil {
			continue
		}
		pu := frame.GetPlanUpdated()
		if pu == nil || pu.GetPlan() == nil {
			continue
		}
		plan := proto.Clone(pu.GetPlan()).(*corev1.SessionPlanSnapshot)
		plan.PlanId = normalizeStoredPlanID(plan.GetPlanId())
		plan.SubagentId = strings.TrimSpace(plan.GetSubagentId())
		plan.Kind = normalizeStoredPlanKind(plan.GetKind())
		slot := storedPlanSlotKey(plan.SubagentId, plan.PlanId)
		if pu.GetRemoved() {
			delete(rebuilt, slot)
			continue
		}
		if strings.TrimSpace(plan.GetTurnId()) == "" {
			plan.TurnId = strings.TrimSpace(evTurnID)
		}
		if plan.GetUpdatedUnixMs() <= 0 {
			plan.UpdatedUnixMs = evTsMs
		}
		if plan.GetRevision() == 0 && seq > 0 {
			plan.Revision = uint64(seq)
		}
		rebuilt[slot] = plan
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return fmt.Errorf("iterate active plan_updated events for rebuild %q: %w", sid, err)
	}
	// 单连接 SQLite 事务中须先关闭读游标再执行后续 INSERT，避免连接占用冲突。
	_ = rows.Close()

	if len(rebuilt) == 0 {
		return nil
	}

	slots := make([]string, 0, len(rebuilt))
	for slot := range rebuilt {
		slots = append(slots, slot)
	}
	sort.Strings(slots)

	for _, slot := range slots {
		plan := rebuilt[slot]
		if nextSeq > 0 && plan.Revision < nextSeq {
			plan.Revision = nextSeq
		}
		if err := upsertSessionPlanTx(ctx, tx, sid, plan); err != nil {
			return err
		}
	}
	return nil
}

// ==============================
// 私有表写入、查询与规范化助手
// ==============================

var _ contracts.PlanStore = (*SQLiteStore)(nil)

func normalizeStoredPlanID(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "default"
	}
	return trimmed
}

func normalizeStoredPlanKind(k corev1.PlanKind) corev1.PlanKind {
	if k == corev1.PlanKind_PLAN_KIND_UNSPECIFIED {
		return corev1.PlanKind_PLAN_KIND_CHECKLIST
	}
	return k
}

func storedPlanSlotKey(subagentID, planID string) string {
	return strings.TrimSpace(subagentID) + "\x00" + normalizeStoredPlanID(planID)
}

func upsertSessionPlanTx(ctx context.Context, tx *sql.Tx, sessionID string, plan *corev1.SessionPlanSnapshot) error {
	blob, err := proto.Marshal(plan)
	if err != nil {
		return fmt.Errorf("marshal session_plan snapshot (%s/%s/%s): %w", sessionID, plan.SubagentId, plan.PlanId, err)
	}
	if _, err := tx.ExecContext(ctx, `
INSERT INTO session_plans (
	session_id, subagent_id, plan_id, kind, turn_id, revision, snapshot_proto, updated_unix_ms
) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(session_id, subagent_id, plan_id) DO UPDATE SET
	kind = excluded.kind,
	turn_id = excluded.turn_id,
	revision = excluded.revision,
	snapshot_proto = excluded.snapshot_proto,
	updated_unix_ms = excluded.updated_unix_ms`,
		sessionID,
		plan.SubagentId,
		plan.PlanId,
		int32(plan.Kind),
		strings.TrimSpace(plan.GetTurnId()),
		int64(plan.Revision),
		blob,
		plan.UpdatedUnixMs,
	); err != nil {
		return fmt.Errorf("upsert session_plan (%s/%s/%s): %w", sessionID, plan.SubagentId, plan.PlanId, err)
	}
	return nil
}

func deleteSessionPlanTx(ctx context.Context, tx *sql.Tx, sessionID, subagentID, planID string) error {
	if _, err := tx.ExecContext(ctx, `
DELETE FROM session_plans
WHERE session_id = ? AND subagent_id = ? AND plan_id = ?`,
		sessionID, strings.TrimSpace(subagentID), normalizeStoredPlanID(planID),
	); err != nil {
		return fmt.Errorf("delete session_plan (%s/%s/%s): %w", sessionID, subagentID, planID, err)
	}
	return nil
}

func querySessionPlansTx(ctx context.Context, q queryRower, sessionID string) ([]*corev1.SessionPlanSnapshot, error) {
	rows, err := q.QueryContext(ctx, `
SELECT subagent_id, plan_id, kind, turn_id, revision, snapshot_proto, updated_unix_ms
FROM session_plans
WHERE session_id = ?
ORDER BY updated_unix_ms DESC, revision DESC, subagent_id ASC, plan_id ASC`, sessionID)
	if err != nil {
		return nil, fmt.Errorf("query session_plans for %q: %w", sessionID, err)
	}
	defer func() { _ = rows.Close() }()

	var out []*corev1.SessionPlanSnapshot
	for rows.Next() {
		var (
			subagentID string
			planID     string
			kind       int32
			turnID     string
			revision   int64
			blob       []byte
			updatedMs  int64
		)
		if scanErr := rows.Scan(&subagentID, &planID, &kind, &turnID, &revision, &blob, &updatedMs); scanErr != nil {
			return nil, fmt.Errorf("scan session_plan for %q: %w", sessionID, scanErr)
		}
		var snap corev1.SessionPlanSnapshot
		if len(blob) > 0 {
			if unmarshalErr := proto.Unmarshal(blob, &snap); unmarshalErr != nil {
				return nil, fmt.Errorf("unmarshal session_plan (%s/%s/%s): %w", sessionID, subagentID, planID, unmarshalErr)
			}
		}
		snap.SubagentId = subagentID
		snap.PlanId = normalizeStoredPlanID(planID)
		snap.Kind = normalizeStoredPlanKind(corev1.PlanKind(kind))
		if snap.TurnId == "" {
			snap.TurnId = turnID
		}
		if revision > 0 {
			snap.Revision = uint64(revision)
		}
		if updatedMs > 0 {
			snap.UpdatedUnixMs = updatedMs
		}
		out = append(out, &snap)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate session_plans for %q: %w", sessionID, err)
	}
	return out, nil
}
