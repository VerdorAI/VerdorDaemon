package daemon

import (
	"context"
	"net"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/preview"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func TestPluginServerPreviewLinkEndToEnd(t *testing.T) {
	// 预览服务为 nil 时必须返回 codes.Unavailable。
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

	// 1. 内置内部会话引用链接解析。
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

	// 2. 内置 Artifact 协议引用解析（外部 GitHub URL 已迁由 verdor-github 插件承接，不再硬编码于 BuiltinProvider）。
	artResp, err := client.PreviewLink(context.Background(), &corev1.PreviewLinkRequest{
		Url: "verdor://artifact/art-101",
	})
	if err != nil {
		t.Fatalf("PreviewLink(artifact): %v", err)
	}
	if !artResp.GetOk() || artResp.GetSource() != corev1.PreviewLinkSource_PREVIEW_LINK_SOURCE_BUILTIN || artResp.GetCard().GetEnd() != "art-101" {
		t.Fatalf("unexpected artifact preview response: %+v", artResp)
	}

	// 3. SSRF 拦截本机回环地址时应返回 ok=false 与失败原因，而不产生 gRPC 传输错误。
	ssrfResp, err := client.PreviewLink(context.Background(), &corev1.PreviewLinkRequest{
		Url: "http://127.0.0.1:8080/admin",
	})
	if err != nil {
		t.Fatalf("PreviewLink(ssrf): unexpected rpc err: %v", err)
	}
	if ssrfResp.GetOk() || ssrfResp.GetFailureReason() == "" {
		t.Fatalf("expected ok=false with failure reason for SSRF URL, got %+v", ssrfResp)
	}

	// 4. 未绑定插件市场运行时时，8 个市场 RPC 必须返回 codes.Unimplemented。
	checkUnimplemented := func(name string, err error) {
		t.Helper()
		if status.Code(err) != codes.Unimplemented {
			t.Fatalf("%s: expected Unimplemented when runtime is nil, got %v", name, err)
		}
	}
	_, err = client.ListMarketSources(context.Background(), &corev1.ListMarketSourcesRequest{})
	checkUnimplemented("ListMarketSources", err)
	_, err = client.UpsertMarketSource(context.Background(), &corev1.UpsertMarketSourceRequest{})
	checkUnimplemented("UpsertMarketSource", err)
	_, err = client.RemoveMarketSource(context.Background(), &corev1.RemoveMarketSourceRequest{})
	checkUnimplemented("RemoveMarketSource", err)
	_, err = client.GetPluginSecretStatus(context.Background(), &corev1.GetPluginSecretStatusRequest{PluginId: "verdor-github"})
	checkUnimplemented("GetPluginSecretStatus", err)
	_, err = client.SetPluginSecrets(context.Background(), &corev1.SetPluginSecretsRequest{PluginId: "verdor-github"})
	checkUnimplemented("SetPluginSecrets", err)
	_, err = client.SearchMarket(context.Background(), &corev1.SearchMarketRequest{})
	checkUnimplemented("SearchMarket", err)
	_, err = client.GetMarketItem(context.Background(), &corev1.GetMarketItemRequest{})
	checkUnimplemented("GetMarketItem", err)
	_, err = client.InspectMarketItem(context.Background(), &corev1.InspectMarketItemRequest{})
	checkUnimplemented("InspectMarketItem", err)
	_, err = client.InstallMarketItem(context.Background(), &corev1.InstallMarketItemRequest{})
	checkUnimplemented("InstallMarketItem", err)
	_, err = client.CheckMarketUpdates(context.Background(), &corev1.CheckMarketUpdatesRequest{})
	checkUnimplemented("CheckMarketUpdates", err)
}
