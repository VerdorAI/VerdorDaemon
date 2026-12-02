package daemon

import (
	"context"
	"net"
	"testing"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/preview"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func TestPluginServerPreviewLinkEndToEnd(t *testing.T) {
	// Nil service returns codes.Unavailable.
	nilSrv := NewPluginServer(nil)
	if _, err := nilSrv.PreviewLink(context.Background(), &corev1.PreviewLinkRequest{Url: "verdor://session/s1"}); status.Code(err) != codes.Unavailable {
		t.Fatalf("expected Unavailable for nil preview service, got %v", err)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	defer ln.Close()

	grpcServer := grpc.NewServer()
	previewSvc := preview.NewService(preview.WithBuiltinWebEnrichment(false))
	corev1.RegisterPluginServiceServer(grpcServer, NewPluginServer(previewSvc))

	go func() {
		_ = grpcServer.Serve(ln)
	}()
	defer grpcServer.GracefulStop()

	conn, err := grpc.NewClient(
		ln.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	defer conn.Close()

	client := corev1.NewPluginServiceClient(conn)

	// 1. Built-in internal session reference.
	sessResp, err := client.PreviewLink(context.Background(), &corev1.PreviewLinkRequest{
		Url:         "verdor://session/sess-abc123",
		WorkspaceId: "ws-1",
		Locale:      "zh-CN",
	})
	if err != nil {
		t.Fatalf("PreviewLink(session): %v", err)
	}
	if !sessResp.GetOk() || sessResp.GetSource() != corev1.PreviewLinkSource_PREVIEW_LINK_SOURCE_BUILTIN {
		t.Fatalf("unexpected session preview response: %+v", sessResp)
	}

	// 2. Built-in GitHub PR reference.
	ghResp, err := client.PreviewLink(context.Background(), &corev1.PreviewLinkRequest{
		Url: "https://github.com/verdor-dev/verdor/pull/101",
	})
	if err != nil {
		t.Fatalf("PreviewLink(github): %v", err)
	}
	if !ghResp.GetOk() || ghResp.GetCard().GetTemplate() != corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_REFERENCE || ghResp.GetCard().GetEnd() != "#101" {
		t.Fatalf("unexpected github preview response: %+v", ghResp)
	}

	// 3. SSRF-blocked local URL returns ok=false cleanly without gRPC transport error.
	ssrfResp, err := client.PreviewLink(context.Background(), &corev1.PreviewLinkRequest{
		Url: "http://127.0.0.1:8080/admin",
	})
	if err != nil {
		t.Fatalf("PreviewLink(ssrf): unexpected rpc err: %v", err)
	}
	if ssrfResp.GetOk() || ssrfResp.GetFailureReason() == "" {
		t.Fatalf("expected ok=false with failure reason for SSRF URL, got %+v", ssrfResp)
	}
}
