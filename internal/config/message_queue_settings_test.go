package config

import (
	"context"
	"os"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

func TestMessageQueueSettingsPatchAndReload(t *testing.T) {
	ctx := context.Background()
	home := t.TempDir()
	mgr := newTestManager(t, WithHomeDir(home))
	if err := os.WriteFile(mgr.Paths().SettingsFile, []byte(`{"default_thinking_level":"high"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	handler := NewConfigServiceHandler(mgr, nil)
	initial, err := handler.GetConfigSummary(ctx, &corev1.GetConfigSummaryRequest{})
	if err != nil || initial.MergeSteering || initial.MergeFollowUp {
		t.Fatalf("legacy settings: summary=%v err=%v", initial, err)
	}

	on, off := true, false
	for i, tc := range []struct {
		patch              *corev1.UpdateSettingsRequest
		steering, followUp bool
	}{
		{&corev1.UpdateSettingsRequest{MergeSteering: &on}, true, false},
		{&corev1.UpdateSettingsRequest{MergeFollowUp: &on}, true, true},
		{&corev1.UpdateSettingsRequest{DirectEnabled: &off}, true, true},
		{&corev1.UpdateSettingsRequest{MergeSteering: &off}, false, true},
		{&corev1.UpdateSettingsRequest{MergeFollowUp: &off}, false, false},
	} {
		resp, err := handler.UpdateSettings(ctx, tc.patch)
		if err != nil {
			t.Fatal(err)
		}
		if s := resp.GetSummary(); s == nil || s.MergeSteering != tc.steering || s.MergeFollowUp != tc.followUp {
			t.Fatalf("step %d: unexpected summary %v", i, s)
		}
		reloaded, err := newTestManager(t, WithHomeDir(home)).Settings(ctx)
		if err != nil || reloaded.MergeSteering != tc.steering || reloaded.MergeFollowUp != tc.followUp {
			t.Fatalf("step %d: reloaded=%+v err=%v", i, reloaded, err)
		}
	}
}
