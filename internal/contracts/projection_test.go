package contracts

import (
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"google.golang.org/protobuf/proto"
)

func TestHarnessKindSettingsKeyMapping(t *testing.T) {
	for kind, want := range map[corev1.HarnessKind]string{
		corev1.HarnessKind_HARNESS_KIND_BAMBOO:      "bamboo",
		corev1.HarnessKind_HARNESS_KIND_ACP:         "acp",
		corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY: "antigravity",
		corev1.HarnessKind_HARNESS_KIND_PI:          "pi",
		corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE: "claude_code",
		corev1.HarnessKind_HARNESS_KIND_CODEX:       "codex",
		corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED: "",
		-1: "",
	} {
		if got, ok := HarnessKindSettingsKey(kind); got != want || ok != (want != "") {
			t.Errorf("kind %v: got (%q, %t), want %q", kind, got, ok, want)
		}
	}
}

func TestToolCallSlotIsolation(t *testing.T) {
	if ToolCallSlotKey("", "id") != "id" || ToolCallSlotKey("a", "id") != "a\x00id" {
		t.Fatal("slot encoding changed")
	}
	if ToolCallSlotKey("ab", "c") == ToolCallSlotKey("a", "bc") {
		t.Fatal("ambiguous slot boundary")
	}
}

func TestSkillRecordsToProtoOrderAndEmpty(t *testing.T) {
	if got := SkillRecordsToProto(nil); got == nil || len(got) != 0 {
		t.Fatal("expected non-nil empty list")
	}
	records := []SkillRecord{{Name: "z", Enabled: true}, {Name: "a", HasReferences: true}}
	got := SkillRecordsToProto(records)
	if len(got) != len(records) {
		t.Fatal(got)
	}
	for i, r := range records {
		if !proto.Equal(got[i], r.ToProto()) {
			t.Errorf("record %d: %v", i, got[i])
		}
	}
}
