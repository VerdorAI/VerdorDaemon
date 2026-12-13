package config

import (
	"errors"
	"os"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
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
		if err != nil || !s.GetArchiveSupported() || s.GetAutoArchiveIdleDays() != idle || s.GetArchivedWorktreeMaxCount() != count || s.GetArchivedWorktreeTtlDays() != ttl {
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
