package pluginsdk

import (
	"bytes"
	"context"
	"testing"

	pluginv1 "github.com/zephyr-agentic/ZephyrDaemon/gen/verdor/plugin/v1"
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
