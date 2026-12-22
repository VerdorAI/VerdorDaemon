package daemon

import (
	"bytes"
	"context"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

func TestDeliveryWithdrawAndClearQueue_ReturnsRestoredAttachmentsAcrossRestart(t *testing.T) {
	a, h, store := deliveryFixture(t, false)
	turn := submitDelivery(t, a, "start", "t1", "第一轮进行中", "").GetTurnId()
	<-h.started

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	imgA := []byte{0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x01, 0x02}
	imgB := []byte{0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x03, 0x04, 0x05}
	client := ClientIdentity{Kind: "desktop", ID: "alice"}

	// 入队两项：一项图文混排，一项纯图片无文字。
	if _, err := a.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   "s",
		ClientCmdId: "q-img-text",
		Command: &corev1.SendSessionCommandRequest_DeliverTurn{
			DeliverTurn: &corev1.DeliverTurnCommand{
				Intent: corev1.DeliveryIntent_DELIVERY_INTENT_ENQUEUE,
				Content: &corev1.SubmitTurnCommand{
					Prompt: "请看图一",
					Attachments: []*corev1.TurnAttachment{
						{
							Name:          "shot-a.png",
							MimeType:      "image/png",
							Kind:          corev1.AttachmentKind_ATTACHMENT_KIND_IMAGE,
							Data:          imgA,
							SizeBytes:     uint64(len(imgA)),
							ThumbnailData: imgA,
						},
					},
				},
			},
		},
	}, client); err != nil {
		t.Fatalf("enqueue q-img-text: %v", err)
	}
	if _, err := a.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   "s",
		ClientCmdId: "q-img-only",
		Command: &corev1.SendSessionCommandRequest_DeliverTurn{
			DeliverTurn: &corev1.DeliverTurnCommand{
				Intent: corev1.DeliveryIntent_DELIVERY_INTENT_ENQUEUE,
				Content: &corev1.SubmitTurnCommand{
					Prompt: "",
					Attachments: []*corev1.TurnAttachment{
						{
							Name:      "shot-b.png",
							MimeType:  "image/png",
							Kind:      corev1.AttachmentKind_ATTACHMENT_KIND_IMAGE,
							Data:      imgB,
							SizeBytes: uint64(len(imgB)),
						},
					},
				},
			},
		},
	}, client); err != nil {
		t.Fatalf("enqueue q-img-only: %v", err)
	}

	// 1. 模拟停机冷重启恢复，再单条撤回纯图片排队项：必须原样返还图片字节（且幂等重放一致）。
	if err := a.Close(ctx); err != nil {
		t.Fatalf("close actor: %v", err)
	}
	rec, err := store.GetSession(ctx, "s")
	if err != nil {
		t.Fatalf("GetSession: %v", err)
	}
	restored := NewSessionActor(SessionActorConfig{Session: rec, Store: store, Harness: h})
	defer func() { _ = restored.Close(context.Background()) }()

	withdrawReq := &corev1.SendSessionCommandRequest{
		SessionId:   "s",
		ClientCmdId: "withdraw-img-only",
		Command: &corev1.SendSessionCommandRequest_ManageDelivery{
			ManageDelivery: &corev1.ManageDeliveryCommand{
				WithdrawDeliveryId: "q-img-only",
			},
		},
	}
	wResp, err := restored.SendCommand(ctx, withdrawReq, client)
	if err != nil {
		t.Fatalf("withdraw q-img-only failed: %v", err)
	}
	if len(wResp.GetRestoredAttachments()) != 1 {
		t.Fatalf("expected 1 restored attachment on withdraw, got %d", len(wResp.GetRestoredAttachments()))
	}
	if wResp.GetRestoredAttachments()[0].GetName() != "shot-b.png" ||
		!bytes.Equal(wResp.GetRestoredAttachments()[0].GetData(), imgB) {
		t.Fatalf("unexpected restored attachment on withdraw: %+v", wResp.GetRestoredAttachments()[0])
	}

	// 幂等重放同一撤回 client_cmd_id 也必须完整返还附件。
	dupResp, err := restored.SendCommand(ctx, withdrawReq, client)
	if err != nil {
		t.Fatalf("duplicate withdraw failed: %v", err)
	}
	if dupResp.GetStatus() != corev1.CommandAckStatus_COMMAND_ACK_STATUS_DUPLICATE ||
		len(dupResp.GetRestoredAttachments()) != 1 ||
		!bytes.Equal(dupResp.GetRestoredAttachments()[0].GetData(), imgB) {
		t.Fatalf("duplicate withdraw lost restored attachments: %+v", dupResp)
	}

	// 2. 清空剩余队列（ClearQueue）必须同步返还剩余项的图片附件。
	clearReq := &corev1.SendSessionCommandRequest{
		SessionId:   "s",
		ClientCmdId: "clear-remaining",
		Command: &corev1.SendSessionCommandRequest_ClearQueue{
			ClearQueue: &corev1.ClearQueueCommand{},
		},
	}
	cResp, err := restored.SendCommand(ctx, clearReq, client)
	if err != nil {
		t.Fatalf("ClearQueue failed: %v", err)
	}
	if len(cResp.GetClearedFollowUp()) != 1 || cResp.GetClearedFollowUp()[0] != "请看图一" {
		t.Fatalf("unexpected cleared follow-up: %+v", cResp.GetClearedFollowUp())
	}
	if len(cResp.GetRestoredAttachments()) != 1 ||
		cResp.GetRestoredAttachments()[0].GetName() != "shot-a.png" ||
		!bytes.Equal(cResp.GetRestoredAttachments()[0].GetData(), imgA) {
		t.Fatalf("ClearQueue did not restore attachment: %+v", cResp.GetRestoredAttachments())
	}

	_ = turn
}
