package storage

import (
	"errors"
	"path/filepath"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/protobuf/proto"
)

func TestPlatformAICapabilitiesV26MigrationAndAllHarnessRecap(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "v26.sqlite3")
	db := buildV20Database(t, path)
	if _, err := db.Exec(`INSERT INTO sessions(session_id,title,workspace_root,effective_cwd,harness_kind,user_renamed,created_unix_ms,updated_unix_ms)
		VALUES ('legacy-codex','旧对话','/tmp','/tmp',4,0,1,1)`); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// 1. 验证迁移幂等性与新列默认值。
	if _, err := s.sqlDB.Exec(`DELETE FROM schema_migrations WHERE version = 26`); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// 2. 验证外部引擎主会话触发 recap_settled 触发器并完整支持自动/手动回顾。
	extRec := &contracts.SessionRecord{
		SessionID:      "codex-main",
		Title:          "请帮我排查高阶能力为何没有生效…",
		TitleIsPreview: true,
		WorkspaceRoot:  t.TempDir(),
		HarnessKind:    corev1.HarnessKind_HARNESS_KIND_CODEX,
	}
	if err := s.CreateSession(ctx, extRec); err != nil {
		t.Fatal(err)
	}
	got, err := s.GetSession(ctx, "codex-main")
	if err != nil || !got.TitleIsPreview || got.AutoTagState != 0 || got.CompactedThroughSeq != 0 {
		t.Fatalf("unexpected v26 fields after create: %+v err=%v", got, err)
	}

	settle := func(turn, userText, assistantText string) uint64 {
		t.Helper()
		mkMsg := func(id, text string, role corev1.MessageRole) *contracts.StoredMessage {
			return &contracts.StoredMessage{
				TurnID: turn, MessageID: id, Role: role,
				Blocks: []*corev1.ContentBlock{{Block: &corev1.ContentBlock_Text{Text: &corev1.TextContentBlock{Text: text}}}},
			}
		}
		if _, err := s.CommitTurnTx(ctx, contracts.CommitTurnParams{
			SessionID: "codex-main", TurnID: turn, Message: mkMsg("u-"+turn, userText, corev1.MessageRole_MESSAGE_ROLE_USER),
		}); err != nil {
			t.Fatal(err)
		}
		empty := ""
		completed := corev1.TurnStatus_TURN_STATUS_COMPLETED
		seq, err := s.AppendEventTx(ctx, "codex-main", &contracts.StoredEvent{
			EventType: "turn_settled", TurnID: turn,
			Frame: &corev1.SessionServerFrame{Event: &corev1.SessionServerFrame_TurnSettled{TurnSettled: &corev1.TurnSettledEvent{Status: completed}}},
		}, mkMsg("a-"+turn, assistantText, corev1.MessageRole_MESSAGE_ROLE_ASSISTANT), &contracts.SessionStatusUpdate{
			ActiveTurnID: &empty, TurnStatus: &completed,
		})
		if err != nil {
			t.Fatal(err)
		}
		return seq
	}

	seq1 := settle("t1", "排查自动重命名", "已定位 pool.go 拦截预览标题")
	input, err := s.LoadSessionRecapInput(ctx, "codex-main", []uint64{seq1})
	if err != nil || input == nil || len(input.Turns) != 1 || input.Turns[0].Assistant != "已定位 pool.go 拦截预览标题" {
		t.Fatalf("external harness recap input failed: %+v err=%v", input, err)
	}
	recap1 := &corev1.SessionRecap{ThroughTurnId: "t1", ThroughSeq: seq1, GeneratedUnixMs: 100, Done: []string{"定位自动标题断点"}}
	if ok, err := s.SaveSessionRecap(ctx, "codex-main", input.Generation, recap1); err != nil || !ok {
		t.Fatalf("save external harness recap failed: ok=%v err=%v", ok, err)
	}
	snap, err := s.GetSnapshotData(ctx, "codex-main", 0)
	if err != nil || !proto.Equal(snap.Recap, recap1) {
		t.Fatalf("snapshot recap mismatch: %+v err=%v", snap.Recap, err)
	}

	// 3. 验证手动刷新支持在清除后重新基于最近可见问答生成，并拒绝陈旧 generation。
	if err := s.ClearSessionRecap(ctx, "codex-main"); err != nil {
		t.Fatal(err)
	}
	manualIn, err := s.LoadLatestSessionRecapInput(ctx, "codex-main", 6)
	if err != nil || manualIn == nil || len(manualIn.Turns) != 1 || manualIn.LatestSeq != seq1 {
		t.Fatalf("manual recap input failed: %+v err=%v", manualIn, err)
	}
	recap2 := &corev1.SessionRecap{ThroughTurnId: "t1", ThroughSeq: seq1, GeneratedUnixMs: 200, Done: []string{"手动重新生成"}}
	if ok, err := s.SaveManualSessionRecap(ctx, "codex-main", manualIn.Generation, recap2); err != nil || !ok {
		t.Fatalf("save manual recap failed: ok=%v err=%v", ok, err)
	}
	if ok, err := s.SaveManualSessionRecap(ctx, "codex-main", manualIn.Generation+99, recap2); err != nil || ok {
		t.Fatalf("stale generation must be rejected: ok=%v err=%v", ok, err)
	}

	// 4. 验证平台自动标题优先：先被外部引擎写入（source=1），平台能力（source=2）仍可升级覆盖；用户改名后（source=3）永久锁定。
	harnessTitle := "Codex Title"
	if err := s.UpdateSessionBasicMetadata(ctx, "codex-main", contracts.SessionBasicMetadataUpdate{
		Title: &harnessTitle, TitleSource: contracts.SessionTitleSourceHarness, ExpectedTitle: extRec.Title,
	}); err != nil {
		t.Fatal(err)
	}
	platformTitle := "排查高阶能力断联"
	if err := s.UpdateSessionBasicMetadata(ctx, "codex-main", contracts.SessionBasicMetadataUpdate{
		Title: &platformTitle, TitleSource: contracts.SessionTitleSourceBamboo, ExpectedTitle: harnessTitle,
	}); err != nil {
		t.Fatalf("platform title should upgrade harness title: %v", err)
	}
	got, err = s.GetSession(ctx, "codex-main")
	if err != nil || got.Title != platformTitle || got.TitleSource != contracts.SessionTitleSourceBamboo || got.TitleIsPreview {
		t.Fatalf("unexpected upgraded title state: %+v err=%v", got, err)
	}
	locked := true
	manualTitle := "我手动改的名"
	if err := s.UpdateSessionBasicMetadata(ctx, "codex-main", contracts.SessionBasicMetadataUpdate{
		Title: &manualTitle, UserRenamed: &locked,
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.UpdateSessionBasicMetadata(ctx, "codex-main", contracts.SessionBasicMetadataUpdate{
		Title: &platformTitle, TitleSource: contracts.SessionTitleSourceBamboo, ExpectedTitle: manualTitle,
	}); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("user renamed session must not be overwritten: %v", err)
	}

	// 5. 验证压缩锚点、自动打标状态与最近可见问答加载。
	if err := s.UpdateSessionCompaction(ctx, "codex-main", seq1, "已压缩摘要"); err != nil {
		t.Fatal(err)
	}
	if err := s.SetSessionAutoTagState(ctx, "codex-main", 2); err != nil {
		t.Fatal(err)
	}
	got, err = s.GetSession(ctx, "codex-main")
	if err != nil || got.CompactedThroughSeq != seq1 || got.CompactionSummary != "已压缩摘要" || got.AutoTagState != 2 {
		t.Fatalf("unexpected compaction/autotag state: %+v err=%v", got, err)
	}
	turns, err := s.LoadRecentVisibleTurns(ctx, "codex-main", 3)
	if err != nil || len(turns) != 1 || turns[0].User != "排查自动重命名" {
		t.Fatalf("LoadRecentVisibleTurns failed: %+v err=%v", turns, err)
	}
}
