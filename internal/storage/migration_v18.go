package storage

import (
	"context"
	"database/sql"
	"fmt"

	"google.golang.org/protobuf/encoding/protowire"
)

// migrateLegacyDeliveryFrames 只修复运行过投递预览版的设备。该版把工作区的 v13
// 用于投递表，并将来源 ID 写在现已用于 requested_model 的字段 7。
// 与 v18 的登记共用事务，中断后保留旧标记，避免重试误读主线数据。
func migrateLegacyDeliveryFrames(ctx context.Context, tx *sql.Tx) error {
	var name string
	if err := tx.QueryRowContext(ctx, `SELECT name FROM schema_migrations WHERE version=13`).Scan(&name); err != nil {
		return err
	}
	if name != "session_deliveries" {
		return nil
	}
	if _, err := tx.ExecContext(ctx, workspacePresetsSQL); err != nil {
		return err
	}
	rows, err := tx.QueryContext(ctx, `SELECT rowid, frame_proto FROM events WHERE event_type='user_turn_committed'`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id int64
		var frame []byte
		if err := rows.Scan(&id, &frame); err != nil {
			return err
		}
		changed, err := moveDeliveryTags(frame)
		if err != nil {
			return fmt.Errorf("upgrade user turn event %d: %w", id, err)
		}
		if changed {
			if _, err := tx.ExecContext(ctx, `UPDATE events SET frame_proto=? WHERE rowid=?`, frame, id); err != nil {
				return err
			}
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE schema_migrations SET name='workspace_presets' WHERE version=13`)
	return err
}

// moveDeliveryTags 只改写 SessionServerFrame.user_turn_committed 内旧的来源 ID 标签。
// 两个标签均为单字节，长度、附件、未知字段及原始文本保持不变。
func moveDeliveryTags(frame []byte) (bool, error) {
	changed := false
	for len(frame) > 0 {
		num, typ, n := protowire.ConsumeField(frame)
		if n < 0 {
			return false, protowire.ParseError(n)
		}
		if num == 13 && typ == protowire.BytesType {
			_, _, tagLen := protowire.ConsumeTag(frame)
			event, _ := protowire.ConsumeBytes(frame[tagLen:n])
			for len(event) > 0 {
				field, kind, size := protowire.ConsumeField(event)
				if size < 0 {
					return false, protowire.ParseError(size)
				}
				if field == 7 && kind == protowire.BytesType {
					event[0] = byte(protowire.EncodeTag(8, kind))
					changed = true
				}
				event = event[size:]
			}
		}
		frame = frame[n:]
	}
	return changed, nil
}
