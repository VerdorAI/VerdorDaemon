package contracts

import (
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

func TestHarnessIsolationModeHelpers(t *testing.T) {
	cases := []struct {
		raw  string
		want string
		enum corev1.HarnessIsolationMode
	}{
		{"", HarnessIsolationModeVerdorManaged, corev1.HarnessIsolationMode_HARNESS_ISOLATION_MODE_VERDOR_MANAGED},
		{"  verdor_managed ", HarnessIsolationModeVerdorManaged, corev1.HarnessIsolationMode_HARNESS_ISOLATION_MODE_VERDOR_MANAGED},
		{"unknown", HarnessIsolationModeVerdorManaged, corev1.HarnessIsolationMode_HARNESS_ISOLATION_MODE_VERDOR_MANAGED},
		{"PASSTHROUGH", HarnessIsolationModePassthrough, corev1.HarnessIsolationMode_HARNESS_ISOLATION_MODE_PASSTHROUGH},
	}
	for _, tc := range cases {
		if got := NormalizeHarnessIsolationMode(tc.raw); got != tc.want {
			t.Fatalf("NormalizeHarnessIsolationMode(%q) = %q, want %q", tc.raw, got, tc.want)
		}
		if got := HarnessIsolationModeToProto(tc.raw); got != tc.enum {
			t.Fatalf("HarnessIsolationModeToProto(%q) = %v, want %v", tc.raw, got, tc.enum)
		}
	}

	if mode, ok := HarnessIsolationModeFromProto(corev1.HarnessIsolationMode_HARNESS_ISOLATION_MODE_PASSTHROUGH); !ok || mode != HarnessIsolationModePassthrough {
		t.Fatalf("HarnessIsolationModeFromProto(PASSTHROUGH) = (%q, %v)", mode, ok)
	}
	if mode, ok := HarnessIsolationModeFromProto(corev1.HarnessIsolationMode_HARNESS_ISOLATION_MODE_UNSPECIFIED); ok || mode != "" {
		t.Fatalf("HarnessIsolationModeFromProto(UNSPECIFIED) = (%q, %v)", mode, ok)
	}
}

func TestSkillRecordToProtoAndDelta(t *testing.T) {
	rec := SkillRecord{
		Name:          "go-doc",
		Description:   "GoDoc 规范",
		Scope:         SkillScopeProject,
		OriginPath:    "/repo/.agents/skills/go-doc/SKILL.md",
		SkillDir:      "/repo/.agents/skills/go-doc",
		Enabled:       true,
		HasReferences: true,
		SourceRepoID:  "repo-1",
	}
	pb := rec.ToProto()
	if pb.GetName() != "go-doc" || pb.GetScope() != SkillScopeProject || !pb.GetEnabled() || !pb.GetHasReferences() {
		t.Fatalf("unexpected SkillInfo proto: %+v", pb)
	}

	var emptyDelta *SessionSkillDelta
	if emptyDelta.HasChanges() {
		t.Fatal("nil delta should report no changes")
	}
	delta := &SessionSkillDelta{Added: []SkillRecord{rec}, TotalEnabled: 1}
	if !delta.HasChanges() {
		t.Fatal("non-empty delta should report changes")
	}
}
