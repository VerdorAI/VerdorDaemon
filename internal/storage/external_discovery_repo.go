package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 只读外部发现决策覆写仓储方法（SQLite v36 · design/0087）
// ==============================

// UpsertExternalDiscoveryOverride 按 (workspace_root, origin_key) 插入或更新外部只读能力的审批与启停决策。
// 每次写入单调递增 decision_rev，绝不触碰外部目录原文件。
func (s *SQLiteStore) UpsertExternalDiscoveryOverride(
	ctx context.Context,
	rec *contracts.ExternalDiscoveryOverride,
) (*contracts.ExternalDiscoveryOverride, error) {
	if rec == nil || strings.TrimSpace(rec.OriginKey) == "" {
		return nil, fmt.Errorf("%w: origin_key is required", contracts.ErrInvalidArgument)
	}
	kind := strings.TrimSpace(rec.CapabilityKind)
	if kind == "" {
		return nil, fmt.Errorf("%w: capability_kind is required", contracts.ErrInvalidArgument)
	}
	eco := strings.TrimSpace(rec.OriginEcosystem)
	if eco == "" {
		return nil, fmt.Errorf("%w: origin_ecosystem is required", contracts.ErrInvalidArgument)
	}

	ws := strings.TrimSpace(rec.WorkspaceRoot)
	originKey := strings.TrimSpace(rec.OriginKey)
	sha := strings.TrimSpace(rec.SourceSHA256)
	now := rec.UpdatedUnixMs
	if now <= 0 {
		now = time.Now().UnixMilli()
	}
	approvedInt := 0
	if rec.Approved {
		approvedInt = 1
	}
	enabledInt := 0
	if rec.Enabled {
		enabledInt = 1
	}
	rev := rec.DecisionRev
	if rev == 0 {
		rev = 1
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	_, err := s.sqlDB.ExecContext(ctx, `
INSERT INTO external_discovery_overrides (
	workspace_root, origin_key, capability_kind, origin_ecosystem,
	source_sha256, approved, enabled, decision_rev, updated_unix_ms
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(workspace_root, origin_key) DO UPDATE SET
	capability_kind = excluded.capability_kind,
	origin_ecosystem = excluded.origin_ecosystem,
	source_sha256 = excluded.source_sha256,
	approved = excluded.approved,
	enabled = excluded.enabled,
	decision_rev = CASE
		WHEN excluded.decision_rev > external_discovery_overrides.decision_rev THEN excluded.decision_rev
		ELSE external_discovery_overrides.decision_rev + 1
	END,
	updated_unix_ms = excluded.updated_unix_ms`,
		ws, originKey, kind, eco, sha, approvedInt, enabledInt, rev, now,
	)
	if err != nil {
		return nil, fmt.Errorf("upsert external_discovery_override: %w", err)
	}

	row := s.sqlDB.QueryRowContext(ctx, `
SELECT workspace_root, origin_key, capability_kind, origin_ecosystem,
       source_sha256, approved, enabled, decision_rev, updated_unix_ms
FROM external_discovery_overrides
WHERE workspace_root = ? AND origin_key = ?`, ws, originKey)
	out, scanErr := scanExternalDiscoveryOverride(row)
	if scanErr != nil {
		return nil, fmt.Errorf("read back external_discovery_override: %w", scanErr)
	}
	return out, nil
}

// GetExternalDiscoveryOverride 按 (workspace_root, origin_key) 查询单条外部发现决策覆写记录；
// 未找到时返回 [contracts.ErrNotFound]。
func (s *SQLiteStore) GetExternalDiscoveryOverride(
	ctx context.Context,
	workspaceRoot, originKey string,
) (*contracts.ExternalDiscoveryOverride, error) {
	row := s.sqlDB.QueryRowContext(ctx, `
SELECT workspace_root, origin_key, capability_kind, origin_ecosystem,
       source_sha256, approved, enabled, decision_rev, updated_unix_ms
FROM external_discovery_overrides
WHERE workspace_root = ? AND origin_key = ?`,
		strings.TrimSpace(workspaceRoot),
		strings.TrimSpace(originKey),
	)
	rec, err := scanExternalDiscoveryOverride(row)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, contracts.ErrNotFound
		}
		return nil, fmt.Errorf("get external_discovery_override: %w", err)
	}
	return rec, nil
}

// ListExternalDiscoveryOverrides 列举匹配 workspaceRoot 的外部发现决策记录。
// 当 workspaceRoot 非空时同时返回全局（workspace_root = ”）与该工作区的覆写记录；为空时返回全量记录。
func (s *SQLiteStore) ListExternalDiscoveryOverrides(
	ctx context.Context,
	workspaceRoot string,
) ([]*contracts.ExternalDiscoveryOverride, error) {
	ws := strings.TrimSpace(workspaceRoot)
	var (
		rows *sql.Rows
		err  error
	)
	if ws == "" {
		rows, err = s.sqlDB.QueryContext(ctx, `
SELECT workspace_root, origin_key, capability_kind, origin_ecosystem,
       source_sha256, approved, enabled, decision_rev, updated_unix_ms
FROM external_discovery_overrides
ORDER BY workspace_root ASC, origin_key ASC`)
	} else {
		rows, err = s.sqlDB.QueryContext(ctx, `
SELECT workspace_root, origin_key, capability_kind, origin_ecosystem,
       source_sha256, approved, enabled, decision_rev, updated_unix_ms
FROM external_discovery_overrides
WHERE workspace_root = '' OR workspace_root = ?
ORDER BY workspace_root ASC, origin_key ASC`, ws)
	}
	if err != nil {
		return nil, fmt.Errorf("list external_discovery_overrides: %w", err)
	}
	defer rows.Close()

	out := make([]*contracts.ExternalDiscoveryOverride, 0)
	for rows.Next() {
		rec, scanErr := scanExternalDiscoveryOverride(rows)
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

// DeleteExternalDiscoveryOverride 按 (workspace_root, origin_key) 幂等删除对应的外部发现决策记录。
func (s *SQLiteStore) DeleteExternalDiscoveryOverride(
	ctx context.Context,
	workspaceRoot, originKey string,
) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	_, err := s.sqlDB.ExecContext(ctx, `
DELETE FROM external_discovery_overrides WHERE workspace_root = ? AND origin_key = ?`,
		strings.TrimSpace(workspaceRoot),
		strings.TrimSpace(originKey),
	)
	if err != nil {
		return fmt.Errorf("delete external_discovery_override: %w", err)
	}
	return nil
}

// ==============================
// 私有行扫描辅助
// ==============================

func scanExternalDiscoveryOverride(s rowScanner) (*contracts.ExternalDiscoveryOverride, error) {
	var (
		rec      contracts.ExternalDiscoveryOverride
		approved int
		enabled  int
	)
	if err := s.Scan(
		&rec.WorkspaceRoot,
		&rec.OriginKey,
		&rec.CapabilityKind,
		&rec.OriginEcosystem,
		&rec.SourceSHA256,
		&approved,
		&enabled,
		&rec.DecisionRev,
		&rec.UpdatedUnixMs,
	); err != nil {
		return nil, err
	}
	rec.Approved = approved != 0
	rec.Enabled = enabled != 0
	return &rec, nil
}

var _ contracts.ExternalDiscoveryOverrideStore = (*SQLiteStore)(nil)
