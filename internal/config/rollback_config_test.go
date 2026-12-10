package config

import (
	"context"
	"errors"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestRollbackConfigBoundsAndPartialUpdatePreservation(t *testing.T) {
	home := t.TempDir()
	mgr, err := NewManager(WithHomeDir(home))
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	handler := NewConfigServiceHandler(mgr, nil)
	ctx := context.Background()

	// 1. 默认应为 20。
	summary, err := handler.GetConfigSummary(ctx, &corev1.GetConfigSummaryRequest{})
	if err != nil {
		t.Fatalf("GetConfigSummary: %v", err)
	}
	if summary.GetMaxRollbackCheckpoints() != contracts.DefaultMaxRollbackCheckpoints {
		t.Fatalf("default max_rollback_checkpoints = %d, want %d", summary.GetMaxRollbackCheckpoints(), contracts.DefaultMaxRollbackCheckpoints)
	}

	// 2. 传入 51 必须被 gRPC 与配置校验双重拒绝。
	tooLarge := uint32(51)
	if _, err := handler.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{
		MaxRollbackCheckpoints: &tooLarge,
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("UpdateSettings(51) code = %v (err=%v), want InvalidArgument", status.Code(err), err)
	}
	if _, err := mgr.UpdateSettings(ctx, contracts.SettingsPatch{
		MaxRollbackCheckpoints: &tooLarge,
	}); !errors.Is(err, contracts.ErrConfigInvalid) {
		t.Fatalf("mgr.UpdateSettings(51) err = %v, want ErrConfigInvalid", err)
	}

	// 3. 传入边界值 0（关闭预分叉）与 50（硬上限）均须成功。
	zero := uint32(0)
	resp, err := handler.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{MaxRollbackCheckpoints: &zero})
	if err != nil {
		t.Fatalf("UpdateSettings(0): %v", err)
	}
	if resp.GetSummary().GetMaxRollbackCheckpoints() != 0 {
		t.Fatalf("got %d, want 0", resp.GetSummary().GetMaxRollbackCheckpoints())
	}

	// 4. 修改其他设置字段且未传 max_rollback_checkpoints 时，必须保留原值 0（防 incidents/0008）。
	thinking := "high"
	resp, err = handler.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{
		DefaultThinkingLevel: &thinking,
	})
	if err != nil {
		t.Fatalf("partial UpdateSettings: %v", err)
	}
	if resp.GetSummary().GetMaxRollbackCheckpoints() != 0 {
		t.Fatalf("partial update overwrote max_rollback_checkpoints: got %d, want 0", resp.GetSummary().GetMaxRollbackCheckpoints())
	}

	// 5. 更新为硬上限 50，校验引擎级 options 解析硬钳制。
	maxVal := uint32(50)
	resp, err = handler.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{MaxRollbackCheckpoints: &maxVal})
	if err != nil {
		t.Fatalf("UpdateSettings(50): %v", err)
	}
	if resp.GetSummary().GetMaxRollbackCheckpoints() != 50 {
		t.Fatalf("got %d, want 50", resp.GetSummary().GetMaxRollbackCheckpoints())
	}

	settingsCfg, err := mgr.Settings(ctx)
	if err != nil {
		t.Fatalf("Settings: %v", err)
	}
	if got := contracts.ResolveMaxRollbackCheckpoints(settingsCfg.Rollback, map[string]string{"max_rollback_checkpoints": "99"}); got != 50 {
		t.Fatalf("ResolveMaxRollbackCheckpoints(99) = %d, want 50", got)
	}
	if got := contracts.ResolveMaxRollbackCheckpoints(settingsCfg.Rollback, map[string]string{"max_rollback_checkpoints": "0"}); got != 0 {
		t.Fatalf("ResolveMaxRollbackCheckpoints(0) = %d, want 0", got)
	}
}
