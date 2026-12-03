package config

import (
	"context"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestUpdateHarnessConfigFirstPartialPatchDefaultsEnabledTrue(t *testing.T) {
	ctx := context.Background()
	mgr, err := NewManager(WithHomeDir(t.TempDir()))
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	mode := contracts.HarnessIsolationModePassthrough
	entry, err := mgr.UpdateHarnessConfig(ctx, corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, contracts.HarnessConfigPatch{
		IsolationMode: &mode,
	})
	if err != nil {
		t.Fatalf("UpdateHarnessConfig: %v", err)
	}
	if !entry.Enabled {
		t.Fatalf("expected first partial patch without Enabled to default Enabled=true, got %+v", entry)
	}
	if entry.IsolationMode != contracts.HarnessIsolationModePassthrough {
		t.Fatalf("expected IsolationMode=passthrough, got %q", entry.IsolationMode)
	}

	// 再次显式关闭后，只更新 IsolationMode 不应把 Enabled 重新打开。
	disabled := false
	if _, err := mgr.UpdateHarnessConfig(ctx, corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, contracts.HarnessConfigPatch{
		Enabled: &disabled,
	}); err != nil {
		t.Fatalf("UpdateHarnessConfig(disable): %v", err)
	}
	managed := contracts.HarnessIsolationModeVerdorManaged
	entry2, err := mgr.UpdateHarnessConfig(ctx, corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, contracts.HarnessConfigPatch{
		IsolationMode: &managed,
	})
	if err != nil {
		t.Fatalf("UpdateHarnessConfig(second patch): %v", err)
	}
	if entry2.Enabled {
		t.Fatalf("expected explicitly disabled harness to remain disabled on subsequent partial patch, got %+v", entry2)
	}
}
