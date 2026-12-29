package pluginsdk

import (
	"bytes"
	"context"
	"sync"
	"testing"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"google.golang.org/grpc/metadata"
)

// ==============================
// 测试桩实现
// ==============================

type stubViewProvider struct {
	rev uint64 // 当前视图数据版本号，用于模拟服务端数据更新
}

func (p *stubViewProvider) GetView(_ context.Context, _ *HostClient, req *pluginv1.GetViewRequest) (*pluginv1.GetViewResponse, error) {
	return &pluginv1.GetViewResponse{
		Document: &pluginv1.ViewDocument{
			ViewId:    req.GetViewId(),
			DataRev:   p.rev,
			Title:     "Demo",
			StateJson: `{"count":1}`,
			Root: &pluginv1.ViewNode{
				Id:   "root",
				Kind: "stack",
				Children: []*pluginv1.ViewNode{
					{Id: "title", Kind: "text", Text: "hello", Tone: "primary"},
				},
			},
		},
	}, nil
}

func (p *stubViewProvider) InvokeAction(_ context.Context, _ *HostClient, _ *pluginv1.InvokeActionRequest) (*pluginv1.InvokeActionResponse, error) {
	return &pluginv1.InvokeActionResponse{Ok: true}, nil
}

// ==============================
// 单元测试用例
// ==============================

func TestHandshakeLineRoundTrip(t *testing.T) {
	line := FormatHandshakeLine("unix", "/tmp/p-demo-123.sock")
	ver, tr, ep, err := ParseHandshakeLine(line)
	if err != nil {
		t.Fatalf("ParseHandshakeLine failed: %v", err)
	}
	if ver != ProtocolVersion || tr != "unix" || ep != "/tmp/p-demo-123.sock" {
		t.Fatalf("unexpected parsed handshake: ver=%d tr=%q ep=%q", ver, tr, ep)
	}
}

func TestServeRejectsManualInvocationWithoutCookie(t *testing.T) {
	t.Setenv(EnvMagicCookie, "")
	var stderr bytes.Buffer
	err := Serve(ServeConfig{
		PluginID: "demo-test",
		Stderr:   &stderr,
	})
	if err == nil {
		t.Fatal("expected Serve to reject missing magic cookie")
	}
	if stderr.Len() == 0 {
		t.Fatal("expected friendly message on stderr")
	}
}

func TestServerViewCachingNegotiation(t *testing.T) {
	vp := &stubViewProvider{rev: 1}
	srv := NewServer(ServeConfig{
		PluginID: "demo-view",
		Views:    vp,
	})

	ctx := context.Background()
	first, err := srv.GetView(ctx, &pluginv1.GetViewRequest{ViewId: "main"})
	if err != nil {
		t.Fatalf("first GetView failed: %v", err)
	}
	if first.NotModified || first.LayoutUnchanged || first.GetDocument().GetLayoutHash() == "" || first.GetDocument().GetRoot() == nil {
		t.Fatalf("unexpected first response: %+v", first)
	}

	hash := first.GetDocument().GetLayoutHash()

	// 布局哈希与数据版本号均一致时，应直接返回 NOT_MODIFIED。
	second, err := srv.GetView(ctx, &pluginv1.GetViewRequest{
		ViewId:          "main",
		KnownLayoutHash: hash,
		KnownDataRev:    1,
	})
	if err != nil {
		t.Fatalf("second GetView failed: %v", err)
	}
	if !second.NotModified {
		t.Fatalf("expected NOT_MODIFIED when hash and rev match, got %+v", second)
	}

	// 布局哈希一致但数据版本号更新时，应标记 layout_unchanged=true 并剥离 root 节点。
	vp.rev = 2
	third, err := srv.GetView(ctx, &pluginv1.GetViewRequest{
		ViewId:          "main",
		KnownLayoutHash: hash,
		KnownDataRev:    1,
	})
	if err != nil {
		t.Fatalf("third GetView failed: %v", err)
	}
	if third.NotModified || !third.LayoutUnchanged || third.GetDocument().GetRoot() != nil {
		t.Fatalf("expected layout_unchanged with stripped root, got %+v", third)
	}
}

type stubTokenCaptureTool struct{}

func (s *stubTokenCaptureTool) Tools() []*pluginv1.ToolDefinition { return nil }

func (s *stubTokenCaptureTool) CallTool(_ context.Context, host *HostClient, _ *pluginv1.CallToolRequest) (*pluginv1.CallToolResponse, error) {
	if host == nil {
		return &pluginv1.CallToolResponse{Ok: false, ErrorMessage: "nil host"}, nil
	}
	return &pluginv1.CallToolResponse{Ok: true, OutputText: host.token}, nil
}

func TestWithCallHostClientConcurrentIsolation(t *testing.T) {
	srv := NewServer(ServeConfig{
		PluginID: "demo-concurrent",
		Tools:    &stubTokenCaptureTool{},
	})

	const workers = 16
	var wg sync.WaitGroup
	errCh := make(chan string, workers)
	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			tok := "tok-" + string(rune('a'+idx))
			hc := NewHostClient(nil, tok)
			resp, err := srv.CallTool(WithCallHostClient(context.Background(), hc), &pluginv1.CallToolRequest{ToolName: "echo"})
			if err != nil || resp == nil || !resp.GetOk() || resp.GetOutputText() != tok {
				errCh <- tok
			}
		}(i)
	}
	wg.Wait()
	close(errCh)
	for failed := range errCh {
		t.Fatalf("concurrent CallTool lost per-call HostClient for %s", failed)
	}
}

func TestHostClientWithTokenNilContextSafe(t *testing.T) {
	hc := NewHostClient(nil, "tok-nil-safe")
	var nilCtx context.Context
	outCtx := hc.withToken(nilCtx)
	if outCtx == nil {
		t.Fatal("expected non-nil context from withToken(nil)")
	}
	md, ok := metadata.FromOutgoingContext(outCtx)
	if !ok || len(md.Get(MetadataPluginToken)) != 1 || md.Get(MetadataPluginToken)[0] != "tok-nil-safe" {
		t.Fatalf("expected outgoing plugin token metadata, got ok=%v md=%v", ok, md)
	}
}
