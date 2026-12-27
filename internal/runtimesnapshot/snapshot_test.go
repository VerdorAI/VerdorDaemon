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

func TestFillSubagentMetadataModelAuthority(t *testing.T) {
	if got := NormalizeSubagentModel(" inherit "); got != "" {
		t.Fatalf("expected inherit placeholder filtered, got %q", got)
	}
	if got := NormalizeSubagentModel("<synthetic>"); got != "" {
		t.Fatalf("expected synthetic placeholder filtered, got %q", got)
	}

	// 1. 入参短别名被真实运行时模型升级
	prevAlias := &corev1.ExternalSubagentSnapshot{
		SubagentId:    "agy-subagent:tc-1",
		ModelId:       "pro",
		ModelProvider: "google",
	}
	runtimeUpdate := &corev1.ExternalSubagentSnapshot{
		SubagentId: "agy-subagent:tc-1",
		ModelId:    "gemini-4-carbon-high",
	}
	FillSubagentMetadata(runtimeUpdate, prevAlias)
	if runtimeUpdate.ModelId != "gemini-4-carbon-high" || runtimeUpdate.ModelProvider != "google" {
		t.Fatalf("expected alias upgraded to runtime model preserving provider, got %+v", runtimeUpdate)
	}

	// 2. 终态携带空模型或短别名/展示名均不得反向降级已捕获的规范运行时模型
	terminalEmpty := &corev1.ExternalSubagentSnapshot{SubagentId: "agy-subagent:tc-1", State: "idle"}
	FillSubagentMetadata(terminalEmpty, runtimeUpdate)
	if terminalEmpty.ModelId != "gemini-4-carbon-high" {
		t.Fatalf("expected empty terminal model to preserve runtime model, got %q", terminalEmpty.ModelId)
	}

	terminalAlias := &corev1.ExternalSubagentSnapshot{
		SubagentId: "agy-subagent:tc-1",
		ModelId:    "Gemini Carbon (High)",
		State:      "idle",
	}
	FillSubagentMetadata(terminalAlias, runtimeUpdate)
	if terminalAlias.ModelId != "gemini-4-carbon-high" {
		t.Fatalf("expected display label not to downgrade canonical runtime model, got %q", terminalAlias.ModelId)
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
