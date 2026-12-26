package storage

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestMigrationV36ExternalDiscoveryOverrides(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "state.db")

	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = st.Close() }()

	var ver int
	if err := st.sqlDB.QueryRowContext(ctx, `SELECT MAX(version) FROM schema_migrations`).Scan(&ver); err != nil {
		t.Fatalf("query schema_migrations: %v", err)
	} else if ver < 36 {
		t.Fatalf("expected schema version >= 36, got %d", ver)
	}

	// 1. 插入全局级与工作区级覆写记录并验证单调修订号递增。
	rec1, err := st.UpsertExternalDiscoveryOverride(ctx, &contracts.ExternalDiscoveryOverride{
		WorkspaceRoot:   "",
		OriginKey:       "plugin:claude_code:playwright-runner",
		CapabilityKind:  contracts.ExternalCapabilityKindPlugin,
		OriginEcosystem: contracts.OriginEcosystemClaudeCode,
		SourceSHA256:    "sha256-aaa",
		Approved:        true,
		Enabled:         true,
	})
	if err != nil {
		t.Fatalf("Upsert global override: %v", err)
	}
	if rec1.DecisionRev != 1 || !rec1.Approved || !rec1.Enabled {
		t.Fatalf("unexpected initial override: %+v", rec1)
	}

	rec1Updated, err := st.UpsertExternalDiscoveryOverride(ctx, &contracts.ExternalDiscoveryOverride{
		WorkspaceRoot:   "",
		OriginKey:       "plugin:claude_code:playwright-runner",
		CapabilityKind:  contracts.ExternalCapabilityKindPlugin,
		OriginEcosystem: contracts.OriginEcosystemClaudeCode,
		SourceSHA256:    "sha256-bbb",
		Approved:        true,
		Enabled:         false,
	})
	if err != nil {
		t.Fatalf("Update global override: %v", err)
	}
	if rec1Updated.DecisionRev != 2 || rec1Updated.Enabled || rec1Updated.SourceSHA256 != "sha256-bbb" {
		t.Fatalf("unexpected updated override: %+v", rec1Updated)
	}

	if _, err := st.UpsertExternalDiscoveryOverride(ctx, &contracts.ExternalDiscoveryOverride{
		WorkspaceRoot:   "/tmp/repo-a",
		OriginKey:       "mcp:workspace:repo-docs-mcp",
		CapabilityKind:  contracts.ExternalCapabilityKindMCP,
		OriginEcosystem: contracts.OriginEcosystemWorkspace,
		SourceSHA256:    "sha256-ws-1",
		Approved:        true,
		Enabled:         true,
	}); err != nil {
		t.Fatalf("Upsert workspace override: %v", err)
	}

	if _, err := st.UpsertExternalDiscoveryOverride(ctx, &contracts.ExternalDiscoveryOverride{
		WorkspaceRoot:   "/tmp/repo-b",
		OriginKey:       "mcp:workspace:other-mcp",
		CapabilityKind:  contracts.ExternalCapabilityKindMCP,
		OriginEcosystem: contracts.OriginEcosystemWorkspace,
		SourceSHA256:    "sha256-ws-2",
		Approved:        false,
		Enabled:         false,
	}); err != nil {
		t.Fatalf("Upsert other workspace override: %v", err)
	}

	// 2. 按工作区过滤仅返回全局 + 该工作区记录，不泄露其他工作区。
	listA, err := st.ListExternalDiscoveryOverrides(ctx, "/tmp/repo-a")
	if err != nil {
		t.Fatalf("List for repo-a: %v", err)
	}
	if len(listA) != 2 {
		t.Fatalf("expected 2 records for repo-a (global + repo-a), got %d", len(listA))
	}

	// 3. 精确查询与幂等删除。
	got, err := st.GetExternalDiscoveryOverride(ctx, "/tmp/repo-a", "mcp:workspace:repo-docs-mcp")
	if err != nil || got.SourceSHA256 != "sha256-ws-1" {
		t.Fatalf("Get workspace override failed: %+v, err=%v", got, err)
	}
	if err := st.DeleteExternalDiscoveryOverride(ctx, "/tmp/repo-a", "mcp:workspace:repo-docs-mcp"); err != nil {
		t.Fatalf("Delete override: %v", err)
	}
	if _, err := st.GetExternalDiscoveryOverride(ctx, "/tmp/repo-a", "mcp:workspace:repo-docs-mcp"); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("expected ErrNotFound after delete, got %v", err)
	}
	// 重复删除幂等无错。
	if err := st.DeleteExternalDiscoveryOverride(ctx, "/tmp/repo-a", "mcp:workspace:repo-docs-mcp"); err != nil {
		t.Fatalf("idempotent delete failed: %v", err)
	}
}
