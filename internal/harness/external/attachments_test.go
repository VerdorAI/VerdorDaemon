package external

import (
	"encoding/base64"
	"strings"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestBuildACPPromptBlocksWithAttachments(t *testing.T) {
	imgBytes := []byte("fake-png-bytes")
	blocks := buildACPPromptBlocks(contracts.TurnInput{
		Prompt: "",
		Attachments: []contracts.TurnAttachment{
			{
				Name:     "paste.png",
				MimeType: "image/png",
				Kind:     corev1.AttachmentKind_ATTACHMENT_KIND_IMAGE,
				Data:     imgBytes,
			},
			{
				Name:      "archive.zip",
				MimeType:  "application/zip",
				Kind:      corev1.AttachmentKind_ATTACHMENT_KIND_FILE_LINK,
				LocalPath: "/tmp/archive.zip",
			},
		},
	})
	if len(blocks) != 3 {
		t.Fatalf("expected 3 blocks (fallback text + image + resource_link), got %d", len(blocks))
	}
	if blocks[0].Text == nil || strings.TrimSpace(blocks[0].Text.Text) == "" {
		t.Fatalf("expected non-empty fallback text block, got %+v", blocks[0])
	}
	if blocks[1].Image == nil || blocks[1].Image.MimeType != "image/png" || blocks[1].Image.Data != base64.StdEncoding.EncodeToString(imgBytes) {
		t.Fatalf("unexpected image block: %+v", blocks[1].Image)
	}
	if blocks[2].ResourceLink == nil || blocks[2].ResourceLink.Name != "archive.zip" || blocks[2].ResourceLink.Uri != "file:///tmp/archive.zip" {
		t.Fatalf("unexpected resource link block: %+v", blocks[2].ResourceLink)
	}
}

func TestPiTurnAttachmentFormatting(t *testing.T) {
	imgBytes := []byte("img-bytes")
	in := contracts.TurnInput{
		Prompt: "",
		Attachments: []contracts.TurnAttachment{
			{
				Name:     "shot.png",
				MimeType: "image/png",
				Kind:     corev1.AttachmentKind_ATTACHMENT_KIND_IMAGE,
				Data:     imgBytes,
			},
			{
				Name:      "bundle.zip",
				Kind:      corev1.AttachmentKind_ATTACHMENT_KIND_FILE_LINK,
				LocalPath: "/tmp/bundle.zip",
			},
		},
	}
	msg := formatPiTurnMessage(in)
	if !strings.Contains(msg, "Attached files:\n- /tmp/bundle.zip") {
		t.Fatalf("expected attached file link in pi message, got:\n%s", msg)
	}
	images := extractPiTurnImages(in)
	if len(images) != 1 || images[0].MimeType != "image/png" || images[0].Data != base64.StdEncoding.EncodeToString(imgBytes) {
		t.Fatalf("unexpected pi images: %+v", images)
	}
}
