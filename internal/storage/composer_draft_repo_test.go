package storage

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/protobuf/proto"
)

func TestDeliveryRichPayloadPersistsAcrossReopen(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "verdor.db")

	store, err := Open(dbPath)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     "sess_rich",
		Title:         "Rich Queue",
		WorkspaceRoot: "/tmp/ws",
		CreatedUnixMs: 1000,
		UpdatedUnixMs: 1000,
	}); err != nil {
		t.Fatalf("create session: %v", err)
	}

	evFrame := &corev1.SessionServerFrame{
		SessionId:       "sess_rich",
		TurnId:          "turn_1",
		TimestampUnixMs: 1001,
		Event:           &corev1.SessionServerFrame_QueueUpdated{QueueUpdated: &corev1.QueueUpdatedEvent{}},
	}
	rawFrame, err := proto.Marshal(evFrame)
	if err != nil {
		t.Fatalf("marshal frame: %v", err)
	}
	ev := &contracts.StoredEvent{
		SessionID:       "sess_rich",
		TurnID:          "turn_1",
		EventType:       "queue_updated",
		TimestampUnixMs: 1001,
		Frame:           evFrame,
		PayloadBytes:    rawFrame,
	}

	rec := contracts.DeliveryRecord{
		SessionID:       "sess_rich",
		ClientCmdID:     "cmd_rich_1",
		ClientID:        "desktop-1",
		ClientKind:      "desktop",
		Intent:          "follow_up",
		TargetTurnID:    "turn_1",
		Text:            "请看这张截图",
		State:           "pending",
		Mentions:        []string{"src/app.ts", "README.md"},
		ModelProvider:   "anthropic",
		ModelID:         "claude-sonnet-4",
		IsDecisionReply: true,
		Attachments: []*corev1.TurnAttachment{
			{
				Name:          "shot.png",
				MimeType:      "image/png",
				Kind:          corev1.AttachmentKind_ATTACHMENT_KIND_IMAGE,
				Data:          []byte{0x89, 0x50, 0x4e, 0x47, 0x01, 0x02},
				LocalPath:     "/tmp/shot.png",
				SizeBytes:     6,
				ThumbnailData: []byte{0x01, 0x03, 0x05},
			},
		},
	}

	if _, err := store.AppendDeliveryTx(ctx, rec, ev); err != nil {
		t.Fatalf("append delivery: %v", err)
	}

	// 同键但附件/模型不同应触发幂等冲突
	mutated := rec
	mutated.ModelID = "claude-opus-4"
	if _, err := store.AppendDeliveryTx(ctx, mutated, ev); !errors.Is(err, contracts.ErrAlreadyExists) {
		t.Fatalf("expected ErrAlreadyExists on payload mismatch, got %v", err)
	}
	// 同键同载荷幂等重试成功
	if _, err := store.AppendDeliveryTx(ctx, rec, ev); err != nil {
		t.Fatalf("expected idempotent retry success, got %v", err)
	}

	if err := store.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}

	// 模拟 Daemon 重启重新打开 SQLite
	reopened, err := Open(dbPath)
	if err != nil {
		t.Fatalf("reopen sqlite: %v", err)
	}
	defer func() { _ = reopened.Close() }()

	gotList, err := reopened.ListDeliveries(ctx, "sess_rich")
	if err != nil {
		t.Fatalf("list deliveries after reopen: %v", err)
	}
	if len(gotList) != 1 {
		t.Fatalf("expected 1 delivery, got %d", len(gotList))
	}
	got := gotList[0]
	if got.ModelProvider != "anthropic" || got.ModelID != "claude-sonnet-4" || !got.IsDecisionReply {
		t.Fatalf("unexpected delivery metadata after reopen: %+v", got)
	}
	if len(got.Mentions) != 2 || got.Mentions[0] != "src/app.ts" || got.Mentions[1] != "README.md" {
		t.Fatalf("unexpected mentions after reopen: %+v", got.Mentions)
	}
	if len(got.Attachments) != 1 {
		t.Fatalf("expected 1 attachment after reopen, got %d", len(got.Attachments))
	}
	att := got.Attachments[0]
	if att.GetName() != "shot.png" || att.GetMimeType() != "image/png" || att.GetLocalPath() != "/tmp/shot.png" ||
		att.GetSizeBytes() != 6 || !bytes.Equal(att.GetData(), []byte{0x89, 0x50, 0x4e, 0x47, 0x01, 0x02}) ||
		!bytes.Equal(att.GetThumbnailData(), []byte{0x01, 0x03, 0x05}) {
		t.Fatalf("attachment corrupted after reopen: %+v", att)
	}
}

func TestComposerDraftCRUDAndSessionDeleteCascade(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "verdor.db")

	store, err := Open(dbPath)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer func() { _ = store.Close() }()

	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     "sess_draft_1",
		Title:         "Draft Session",
		WorkspaceRoot: "/tmp/ws",
		CreatedUnixMs: 1000,
		UpdatedUnixMs: 1000,
	}); err != nil {
		t.Fatalf("create session: %v", err)
	}

	// 1. 写入欢迎页草稿（无 session_id）与会话草稿（含附件与扩展载荷）
	welcomeSaved, err := store.UpsertComposerDraft(ctx, contracts.ComposerDraftRecord{
		DraftKey: contracts.WelcomeDraftKey,
		Markup:   "新建一个重构任务",
	})
	if err != nil || welcomeSaved == nil {
		t.Fatalf("upsert welcome draft: saved=%v err=%v", welcomeSaved, err)
	}
	if welcomeSaved.SessionID != "" || welcomeSaved.DraftKey != contracts.WelcomeDraftKey {
		t.Fatalf("unexpected welcome draft key/session: %+v", welcomeSaved)
	}

	sessionSaved, err := store.UpsertComposerDraft(ctx, contracts.ComposerDraftRecord{
		DraftKey:    contracts.SessionDraftKey("sess_draft_1"),
		Markup:      "继续处理 @[file:src/main.ts]",
		PayloadJSON: `{"quotes":["q1"]}`,
		Attachments: []*corev1.TurnAttachment{
			{
				Name:      "note.png",
				MimeType:  "image/png",
				Kind:      corev1.AttachmentKind_ATTACHMENT_KIND_IMAGE,
				Data:      []byte{1, 2, 3, 4},
				SizeBytes: 4,
			},
		},
	})
	if err != nil || sessionSaved == nil {
		t.Fatalf("upsert session draft: saved=%v err=%v", sessionSaved, err)
	}
	if sessionSaved.SessionID != "sess_draft_1" {
		t.Fatalf("expected derived session_id sess_draft_1, got %q", sessionSaved.SessionID)
	}

	// 2. GetSnapshotDataWindow 应直接带回会话草稿
	snap, err := store.GetSnapshotDataWindow(ctx, "sess_draft_1", 10, 10)
	if err != nil {
		t.Fatalf("get session snapshot: %v", err)
	}
	if snap.ComposerDraft == nil || snap.ComposerDraft.GetMarkup() != "继续处理 @[file:src/main.ts]" ||
		snap.ComposerDraft.GetPayloadJson() != `{"quotes":["q1"]}` || len(snap.ComposerDraft.GetAttachments()) != 1 {
		t.Fatalf("snapshot missing expected composer draft: %+v", snap.ComposerDraft)
	}

	// 3. 删除会话时 Trigger 自动清理该会话草稿，但不影响欢迎页草稿
	if err := store.DeleteSession(ctx, "sess_draft_1"); err != nil {
		t.Fatalf("delete session: %v", err)
	}
	afterDelete, err := store.GetComposerDraft(ctx, contracts.SessionDraftKey("sess_draft_1"))
	if err != nil || afterDelete != nil {
		t.Fatalf("expected session draft deleted via trigger, got rec=%+v err=%v", afterDelete, err)
	}
	welcomeStillThere, err := store.GetComposerDraft(ctx, contracts.WelcomeDraftKey)
	if err != nil || welcomeStillThere == nil || welcomeStillThere.Markup != "新建一个重构任务" {
		t.Fatalf("expected welcome draft preserved, got rec=%+v err=%v", welcomeStillThere, err)
	}

	// 4. 空内容 Upsert 自动删除记录
	cleared, err := store.UpsertComposerDraft(ctx, contracts.ComposerDraftRecord{
		DraftKey: contracts.WelcomeDraftKey,
		Markup:   "   ",
	})
	if err != nil || cleared != nil {
		t.Fatalf("expected empty upsert to delete draft, got rec=%+v err=%v", cleared, err)
	}
	welcomeAfterClear, err := store.GetComposerDraft(ctx, contracts.WelcomeDraftKey)
	if err != nil || welcomeAfterClear != nil {
		t.Fatalf("expected welcome draft gone after empty upsert, got rec=%+v err=%v", welcomeAfterClear, err)
	}
}
