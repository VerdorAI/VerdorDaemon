package config

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestArchiveSettingsPatchAndReload(t *testing.T) {
	home := t.TempDir()
	open := func() *Manager {
		m, err := NewManager(WithHomeDir(home))
		if err != nil {
			t.Fatal(err)
		}
		return m
	}
	ctx := t.Context()
	m := open()
	h := NewConfigServiceHandler(m, nil)
	check := func(idle, count, ttl uint32) {
		t.Helper()
		s, err := open().ConfigSummary(ctx)
		if err != nil || !s.GetArchiveSupported() || !s.GetArchivePreviewSupported() ||
			s.GetArchiveSnapshotRetentionDays() != contracts.DefaultArchiveSnapshotRetentionDays ||
			s.GetAutoArchiveIdleDays() != idle || s.GetArchivedWorktreeMaxCount() != count || s.GetArchivedWorktreeTtlDays() != ttl {
			t.Fatalf("summary = %v, err = %v", s, err)
		}
	}
	check(0, 0, 0)
	for _, d := range []uint32{7, 14, 30} {
		if _, err := h.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{AutoArchiveIdleDays: &d}); err != nil {
			t.Fatal(err)
		}
		check(d, 0, 0)
	}
	if _, err := h.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{ArchivedWorktreeMaxCount: proto.Uint32(15), ArchivedWorktreeTtlDays: proto.Uint32(14)}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{AutoArchiveIdleDays: proto.Uint32(1), ArchivedWorktreeMaxCount: proto.Uint32(1)}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("invalid idle: %v", err)
	}
	check(30, 15, 14)
	if _, err := h.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{AutoArchiveIdleDays: proto.Uint32(0), ArchivedWorktreeMaxCount: proto.Uint32(0)}); err != nil {
		t.Fatal(err)
	}
	check(0, 0, 14)
	for _, raw := range []string{`{"auto_archive_idle_days":6}`, `{"archived_worktree_max_count":-1}`, `{"archived_worktree_ttl_days":4294967296}`, `{"archivedWorktreeTtlDays":1}`} {
		if err := os.WriteFile(m.Paths().SettingsFile, []byte(raw), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := m.Settings(ctx); !errors.Is(err, contracts.ErrConfigInvalid) {
			t.Errorf("%s: %v", raw, err)
		}
	}
}

func TestArchiveSnapshotRetentionDaysConfig(t *testing.T) {
	home := t.TempDir()
	openMgr := func() *Manager {
		t.Helper()
		m, err := NewManager(WithHomeDir(home))
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		return m
	}

	ctx := t.Context()
	mgr := openMgr()
	handler := NewConfigServiceHandler(mgr, nil)

	// 1. 未显式落盘时默认返回 30 天且声明 archive_preview_supported = true。
	summary, err := handler.GetConfigSummary(ctx, &corev1.GetConfigSummaryRequest{})
	if err != nil {
		t.Fatalf("GetConfigSummary default: %v", err)
	}
	if summary.GetArchiveSnapshotRetentionDays() != 30 {
		t.Fatalf("default archive_snapshot_retention_days = %d, want 30", summary.GetArchiveSnapshotRetentionDays())
	}
	if !summary.GetArchivePreviewSupported() {
		t.Fatal("expected archive_preview_supported = true")
	}
	rawCfg, err := mgr.Settings(ctx)
	if err != nil {
		t.Fatalf("Settings default: %v", err)
	}
	if rawCfg.ArchiveSnapshotRetentionDays != nil {
		t.Fatalf("expected unset ArchiveSnapshotRetentionDays to be nil, got %d", *rawCfg.ArchiveSnapshotRetentionDays)
	}

	// 2. 显式设为 0（暂不自动释放）必须原样持久化，重载后不得被默认 30 覆写。
	resp, err := handler.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{
		ArchiveSnapshotRetentionDays: proto.Uint32(0),
	})
	if err != nil {
		t.Fatalf("UpdateSettings(0): %v", err)
	}
	if resp.GetSummary().GetArchiveSnapshotRetentionDays() != 0 || !resp.GetSummary().GetArchivePreviewSupported() {
		t.Fatalf("after set 0 summary = %+v", resp.GetSummary())
	}
	reloadedSummary, err := openMgr().ConfigSummary(ctx)
	if err != nil {
		t.Fatalf("reload ConfigSummary after 0: %v", err)
	}
	if reloadedSummary.GetArchiveSnapshotRetentionDays() != 0 {
		t.Fatalf("reloaded archive_snapshot_retention_days = %d, want 0", reloadedSummary.GetArchiveSnapshotRetentionDays())
	}

	// 3. 局部更新其他字段时绝不冲掉显式 0（incidents/0008）。
	thinking := "high"
	resp, err = handler.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{
		DefaultThinkingLevel: &thinking,
		AutoArchiveIdleDays:  proto.Uint32(14),
	})
	if err != nil {
		t.Fatalf("partial UpdateSettings with 0: %v", err)
	}
	if resp.GetSummary().GetArchiveSnapshotRetentionDays() != 0 || resp.GetSummary().GetDefaultThinkingLevel() != "high" {
		t.Fatalf("partial update clobbered explicit 0: %+v", resp.GetSummary())
	}

	// 4. 合法范围边界（1..365）逐项持久化并重载核验。
	for _, days := range []uint32{1, 7, 30, 90, 365} {
		d := days
		r, uErr := handler.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{
			ArchiveSnapshotRetentionDays: &d,
		})
		if uErr != nil {
			t.Fatalf("UpdateSettings(%d): %v", days, uErr)
		}
		if r.GetSummary().GetArchiveSnapshotRetentionDays() != days {
			t.Fatalf("UpdateSettings(%d) summary = %d", days, r.GetSummary().GetArchiveSnapshotRetentionDays())
		}
		checkSummary, sErr := openMgr().ConfigSummary(ctx)
		if sErr != nil || checkSummary.GetArchiveSnapshotRetentionDays() != days {
			t.Fatalf("reload(%d): summary=%d err=%v", days, checkSummary.GetArchiveSnapshotRetentionDays(), sErr)
		}
	}

	// 5. 设为 90 后局部更新其他设置仍保留 90。
	if _, err := handler.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{
		ArchiveSnapshotRetentionDays: proto.Uint32(90),
	}); err != nil {
		t.Fatalf("UpdateSettings(90): %v", err)
	}
	if resp, err := handler.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{
		MergeSteering: proto.Bool(true),
	}); err != nil || resp.GetSummary().GetArchiveSnapshotRetentionDays() != 90 {
		t.Fatalf("partial update clobbered 90: resp=%+v err=%v", resp, err)
	}

	// 6. 越界值（366）在双语上下文均返回结构化 CONFIG_ARCHIVE_RETENTION_OUT_OF_RANGE + FieldViolation，且不破坏已保存值 90。
	for _, loc := range []string{"zh-CN", "en-US"} {
		t.Run("out_of_range_"+loc, func(t *testing.T) {
			locCtx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(contracts.MetadataClientLocale, loc))
			_, uErr := handler.UpdateSettings(locCtx, &corev1.UpdateSettingsRequest{
				ArchiveSnapshotRetentionDays: proto.Uint32(366),
			})
			code, _, info, lm, br := extractConfigStatusDetails(t, uErr)
			if code != codes.InvalidArgument || info.GetReason() != string(contracts.ReasonConfigArchiveRetentionOutOfRange) {
				t.Fatalf("code=%v info=%+v", code, info)
			}
			if info.GetMetadata()["limit"] != "365" {
				t.Fatalf("expected metadata limit=365, got %+v", info.GetMetadata())
			}
			if lm == nil || lm.GetLocale() != loc || !strings.Contains(lm.GetMessage(), "365") {
				t.Fatalf("unexpected localized message: %+v", lm)
			}
			if br == nil || len(br.GetFieldViolations()) != 1 ||
				br.GetFieldViolations()[0].GetField() != "archive_snapshot_retention_days" ||
				!strings.Contains(br.GetFieldViolations()[0].GetDescription(), "365") {
				t.Fatalf("unexpected bad request field violations: %+v", br)
			}
		})
	}
	if afterErrSummary, err := openMgr().ConfigSummary(ctx); err != nil || afterErrSummary.GetArchiveSnapshotRetentionDays() != 90 {
		t.Fatalf("failed out-of-range update mutated saved value: summary=%+v err=%v", afterErrSummary, err)
	}

	// 7. 直接调用 Manager.UpdateSettings 与手改非法 settings.json 均被严格拒绝，并保留结构化 CodedError。
	tooLarge := uint32(366)
	_, err = mgr.UpdateSettings(ctx, contracts.SettingsPatch{ArchiveSnapshotRetentionDays: &tooLarge})
	var ce *contracts.CodedError
	if !errors.Is(err, contracts.ErrConfigInvalid) || !errors.As(err, &ce) ||
		ce.Reason != contracts.ReasonConfigArchiveRetentionOutOfRange ||
		len(ce.Violations) != 1 ||
		ce.Violations[0].Field != "archive_snapshot_retention_days" ||
		ce.Violations[0].Reason != contracts.ReasonConfigArchiveRetentionOutOfRange {
		t.Fatalf("mgr.UpdateSettings(366) err = %v (coded=%+v), want CONFIG_ARCHIVE_RETENTION_OUT_OF_RANGE", err, ce)
	}
	for _, raw := range []string{
		`{"archive_snapshot_retention_days":366}`,
		`{"archive_snapshot_retention_days":-1}`,
		`{"archive_snapshot_retention_days":4294967296}`,
		`{"archiveSnapshotRetentionDays":30}`,
	} {
		if err := os.WriteFile(mgr.Paths().SettingsFile, []byte(raw), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := mgr.Settings(ctx); !errors.Is(err, contracts.ErrConfigInvalid) {
			t.Errorf("%s: got err=%v, want ErrConfigInvalid", raw, err)
		}
	}
}
