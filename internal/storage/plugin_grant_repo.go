package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出插件授权仓储方法
// ==============================

// UpsertPluginGrant 按 (workspace_root, plugin_id) 插入或更新经过哈希锁定的插件信任授权记录。
// rec 必须非 nil 且包含非空 PluginID，否则返回 [contracts.ErrInvalidArgument]；
// 零值或非正数时间戳会自动补填为当前毫秒时间。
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
	deniedJSON, err := json.Marshal(rec.DeniedPermissions)
	if err != nil {
		return fmt.Errorf("marshal denied_permissions: %w", err)
	}
	if len(rec.DeniedPermissions) == 0 {
		deniedJSON = []byte("[]")
	}

	trustedInt := 0
	if rec.Trusted {
		trustedInt = 1
	}
	enabledInt := 0
	if rec.Enabled {
		enabledInt = 1
	}
	enabledMode := contracts.NormalizePluginEnabledMode(rec.EnabledMode)

	rev := rec.GrantRevision
	if rev == 0 {
		rev = 1
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	_, err = s.sqlDB.ExecContext(ctx, `
INSERT INTO plugin_grants (
	workspace_root, plugin_id, manifest_hash, granted_permissions_json, denied_permissions_json,
	trusted, enabled, enabled_mode, grant_revision, trusted_unix_ms, updated_unix_ms
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(workspace_root, plugin_id) DO UPDATE SET
	manifest_hash = excluded.manifest_hash,
	granted_permissions_json = excluded.granted_permissions_json,
	denied_permissions_json = excluded.denied_permissions_json,
	trusted = excluded.trusted,
	enabled = excluded.enabled,
	enabled_mode = excluded.enabled_mode,
	grant_revision = CASE
		WHEN excluded.grant_revision > plugin_grants.grant_revision THEN excluded.grant_revision
		ELSE plugin_grants.grant_revision + 1
	END,
	trusted_unix_ms = excluded.trusted_unix_ms,
	updated_unix_ms = excluded.updated_unix_ms`,
		strings.TrimSpace(rec.WorkspaceRoot),
		strings.TrimSpace(rec.PluginID),
		strings.TrimSpace(rec.ManifestHash),
		string(permsJSON),
		string(deniedJSON),
		trustedInt,
		enabledInt,
		enabledMode,
		rev,
		trustedAt,
		updated,
	)
	if err != nil {
		return fmt.Errorf("upsert plugin_grant: %w", err)
	}
	return nil
}

// GetPluginGrant 按 (workspace_root, plugin_id) 精确查询单条插件授权记录；
// 未找到匹配行时直接返回 [contracts.ErrNotFound]。
func (s *SQLiteStore) GetPluginGrant(ctx context.Context, workspaceRoot, pluginID string) (*contracts.PluginGrantRecord, error) {
	row := s.sqlDB.QueryRowContext(ctx, `
SELECT workspace_root, plugin_id, manifest_hash, granted_permissions_json, denied_permissions_json,
       trusted, enabled, enabled_mode, grant_revision, trusted_unix_ms, updated_unix_ms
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

// ListPluginGrants 按工作区范围与插件 ID 升序返回插件授权记录列表。
// 当 workspaceRoot 非空时，同时包含全局记录（workspace_root = ”）与该工作区的局部记录；
// 当 workspaceRoot 为空时返回全部插件授权记录。
func (s *SQLiteStore) ListPluginGrants(ctx context.Context, workspaceRoot string) ([]*contracts.PluginGrantRecord, error) {
	ws := strings.TrimSpace(workspaceRoot)
	var (
		rows *sql.Rows
		err  error
	)
	if ws == "" {
		rows, err = s.sqlDB.QueryContext(ctx, `
SELECT workspace_root, plugin_id, manifest_hash, granted_permissions_json, denied_permissions_json,
       trusted, enabled, enabled_mode, grant_revision, trusted_unix_ms, updated_unix_ms
FROM plugin_grants
ORDER BY workspace_root ASC, plugin_id ASC`)
	} else {
		rows, err = s.sqlDB.QueryContext(ctx, `
SELECT workspace_root, plugin_id, manifest_hash, granted_permissions_json, denied_permissions_json,
       trusted, enabled, enabled_mode, grant_revision, trusted_unix_ms, updated_unix_ms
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

// DeletePluginGrant 按 (workspace_root, plugin_id) 删除对应的插件授权记录。
// 目标不存在时不报错，保持幂等语义。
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

// ==============================
// 私有插件授权行扫描辅助
// ==============================

func scanPluginGrantRecord(s rowScanner) (*contracts.PluginGrantRecord, error) {
	var (
		rec         contracts.PluginGrantRecord
		permsJSON   string
		deniedJSON  string
		trusted     int
		enabled     int
		enabledMode string
	)
	if err := s.Scan(
		&rec.WorkspaceRoot,
		&rec.PluginID,
		&rec.ManifestHash,
		&permsJSON,
		&deniedJSON,
		&trusted,
		&enabled,
		&enabledMode,
		&rec.GrantRevision,
		&rec.TrustedUnixMs,
		&rec.UpdatedUnixMs,
	); err != nil {
		return nil, err
	}
	rec.Trusted = trusted != 0
	rec.Enabled = enabled != 0
	rec.EnabledMode = contracts.NormalizePluginEnabledMode(enabledMode)
	if trimmed := strings.TrimSpace(permsJSON); trimmed != "" && trimmed != "null" {
		if err := json.Unmarshal([]byte(trimmed), &rec.GrantedPermissions); err != nil {
			return nil, fmt.Errorf("unmarshal granted_permissions_json: %w", err)
		}
	}
	if trimmed := strings.TrimSpace(deniedJSON); trimmed != "" && trimmed != "null" {
		if err := json.Unmarshal([]byte(trimmed), &rec.DeniedPermissions); err != nil {
			return nil, fmt.Errorf("unmarshal denied_permissions_json: %w", err)
		}
	}
	return &rec, nil
}
