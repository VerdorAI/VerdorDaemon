package daemon

import (
	"context"
	"os"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestAttachmentBudgets(t *testing.T) {
	ctx := context.Background()
	doc := &corev1.TurnAttachment{Kind: corev1.AttachmentKind_ATTACHMENT_KIND_INLINE_FILE, Name: "a.pdf", Data: make([]byte, 4*1024*1024+1)}
	if _, _, err := prepareTurnAttachments(ctx, "s", "", nil, []*corev1.TurnAttachment{doc}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("oversized inline document: %v", err)
	}
	image := &corev1.TurnAttachment{
		Kind:          corev1.AttachmentKind_ATTACHMENT_KIND_IMAGE,
		Name:          "image.png",
		LocalPath:     "/tmp/image.png",
		Data:          make([]byte, 192*1024+1),
		ThumbnailData: make([]byte, 192*1024+1),
	}
	harness, stored, err := prepareTurnAttachments(ctx, "s", "", nil, []*corev1.TurnAttachment{image})
	if err != nil || len(harness[0].Data) != len(image.Data) || len(stored[0].ThumbnailData) != 0 {
		t.Fatalf("oversized preview should not change model input: %v", err)
	}
	image.Data = make([]byte, 10*1024*1024)
	if _, _, err := prepareTurnAttachments(ctx, "s", "", nil, []*corev1.TurnAttachment{image, image, image}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("oversized batch: %v", err)
	}
}

func TestPrepareTurnAttachmentsValidationAndRouting(t *testing.T) {
	ctx := context.Background()
	pngBytes := []byte{0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A, 0x01, 0x02}

	t.Run("image_and_file_link_success", func(t *testing.T) {
		harnessAtts, blocks, err := prepareTurnAttachments(ctx, "sess_att_test", "", nil, []*corev1.TurnAttachment{
			{
				Name:      "shot.png",
				MimeType:  "image/png",
				Kind:      corev1.AttachmentKind_ATTACHMENT_KIND_IMAGE,
				Data:      pngBytes,
				SizeBytes: uint64(len(pngBytes)),
			},
			{
				Name:      "bundle.zip",
				MimeType:  "application/zip",
				Kind:      corev1.AttachmentKind_ATTACHMENT_KIND_FILE_LINK,
				LocalPath: "/tmp/bundle.zip",
				SizeBytes: 5 * 1024 * 1024,
			},
		})
		if err != nil {
			t.Fatalf("prepareTurnAttachments failed: %v", err)
		}
		if len(harnessAtts) != 2 || len(blocks) != 2 {
			t.Fatalf("expected 2 attachments, got harness=%d blocks=%d", len(harnessAtts), len(blocks))
		}
		if harnessAtts[0].LocalPath == "" {
			t.Fatal("expected staged local path for memory image attachment")
		}
		info, statErr := os.Stat(harnessAtts[0].LocalPath)
		if statErr != nil {
			t.Fatalf("staged image missing on disk: %v", statErr)
		}
		t.Cleanup(func() { _ = os.Remove(harnessAtts[0].LocalPath) })
		if info.Mode().Perm() != 0o600 {
			t.Fatalf("expected staged file mode 0600, got %o", info.Mode().Perm())
		}
		if len(blocks[0].GetThumbnailData()) != len(pngBytes) {
			t.Fatalf("expected small image thumbnail persisted, got %d bytes", len(blocks[0].GetThumbnailData()))
		}
		if harnessAtts[1].LocalPath != "/tmp/bundle.zip" || len(harnessAtts[1].Data) != 0 {
			t.Fatalf("unexpected file link attachment: %+v", harnessAtts[1])
		}
	})

	t.Run("reject_inline_archive_and_file_link_with_bytes", func(t *testing.T) {
		_, _, err := prepareTurnAttachments(ctx, "sess_att_test", "", nil, []*corev1.TurnAttachment{
			{
				Name:     "release.zip",
				MimeType: "application/zip",
				Kind:     corev1.AttachmentKind_ATTACHMENT_KIND_INLINE_FILE,
				Data:     []byte("PK\x03\x04"),
			},
		})
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("expected InvalidArgument for inline archive, got: %v", err)
		}

		_, _, err = prepareTurnAttachments(ctx, "sess_att_test", "", nil, []*corev1.TurnAttachment{
			{
				Name:      "big.tar.gz",
				Kind:      corev1.AttachmentKind_ATTACHMENT_KIND_FILE_LINK,
				LocalPath: "/tmp/big.tar.gz",
				Data:      []byte("should-not-be-here"),
			},
		})
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("expected InvalidArgument for file_link carrying bytes, got: %v", err)
		}
	})
}
