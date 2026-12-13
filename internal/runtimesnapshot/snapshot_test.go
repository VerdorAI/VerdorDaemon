package runtimesnapshot

import (
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"google.golang.org/protobuf/proto"
)

func TestFillSubagentMetadata(t *testing.T) {
	prev := &corev1.ExternalSubagentSnapshot{
		ParentSubagentId: "parent", ParentToolCallId: "tool", RecognitionTier: "native",
		Title: "old", Description: "desc", Cwd: "/work",
		State: "running", CanCancel: true, UpdatedUnixMs: 42,
	}
	next := &corev1.ExternalSubagentSnapshot{SubagentId: "child"}
	FillSubagentMetadata(next, prev)
	want := &corev1.ExternalSubagentSnapshot{
		SubagentId: "child", ParentSubagentId: "parent", ParentToolCallId: "tool",
		RecognitionTier: "native", Title: "old", Description: "desc", Cwd: "/work",
	}
	if !proto.Equal(next, want) {
		t.Fatalf("metadata or explicit zero values changed: %v", next)
	}
	next.Title = "new"
	FillSubagentMetadata(next, prev)
	if next.Title != "new" || prev.Title != "old" {
		t.Fatal("explicit update or previous snapshot overwritten")
	}
}

func TestCloneSlashCommands(t *testing.T) {
	if CloneSlashCommands(nil) != nil {
		t.Fatal("empty actor snapshot should be nil")
	}
	cmd := &corev1.SlashCommandInfo{Name: "test"}
	cmd.ProtoReflect().SetUnknown([]byte{0xf8, 0x07, 1})
	got := CloneSlashCommands([]*corev1.SlashCommandInfo{nil, cmd})
	if len(got) != 1 || got[0] == cmd || !proto.Equal(got[0], cmd) {
		t.Fatalf("expected independent copy including unknown fields: %v", got)
	}
}
