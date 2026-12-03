package pluginsdk_test

import (
	"context"
	"fmt"

	pluginv1 "github.com/zephyr-agentic/ZephyrDaemon/gen/verdor/plugin/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/pkg/pluginsdk"
)

// ==============================
// 示例插件实现桩
// ==============================

type exampleToolProvider struct {
	prefix string // 输出前缀，用于验证可区分的非空工具响应
}

func (p exampleToolProvider) Tools() []*pluginv1.ToolDefinition {
	return []*pluginv1.ToolDefinition{
		{
			Name:             "echo_note",
			Description:      "回显输入文本",
			RequiresApproval: false,
			InputSchemaJson:  `{"type":"object","properties":{"text":{"type":"string"}}}`,
		},
	}
}

func (p exampleToolProvider) CallTool(_ context.Context, _ *pluginsdk.HostClient, req *pluginv1.CallToolRequest) (*pluginv1.CallToolResponse, error) {
	return &pluginv1.CallToolResponse{
		Ok:         true,
		OutputText: p.prefix + ":" + req.GetToolName(),
	}, nil
}

// ==============================
// 公开 API 可执行示例
// ==============================

func ExampleFormatHandshakeLine() {
	line := pluginsdk.FormatHandshakeLine("unix", "/tmp/p-demo-1.sock")
	fmt.Println(line)
	// Output:
	// VERDOR_PLUGIN|1|grpc|unix|/tmp/p-demo-1.sock
}

func ExampleParseHandshakeLine() {
	ver, transport, endpoint, err := pluginsdk.ParseHandshakeLine("VERDOR_PLUGIN|1|grpc|unix|/tmp/p-demo-1.sock")
	fmt.Println(err, ver, transport, endpoint)
	// Output:
	// <nil> 1 unix /tmp/p-demo-1.sock
}

func ExampleComputeLayoutHash() {
	docA := &pluginv1.ViewDocument{
		ViewId:    "main",
		DataRev:   1,
		StateJson: `{"count":1}`,
		Root: &pluginv1.ViewNode{
			Id:   "root",
			Kind: "stack",
			Children: []*pluginv1.ViewNode{
				{Id: "title", Kind: "text", Text: "初次内容", Tone: "primary"},
			},
		},
	}
	docB := &pluginv1.ViewDocument{
		ViewId:    "main",
		DataRev:   2,
		StateJson: `{"count":2}`,
		Root: &pluginv1.ViewNode{
			Id:   "root",
			Kind: "stack",
			Children: []*pluginv1.ViewNode{
				{Id: "title", Kind: "text", Text: "更新后内容", Tone: "primary"},
			},
		},
	}

	hashA := pluginsdk.ComputeLayoutHash(docA)
	hashB := pluginsdk.ComputeLayoutHash(docB)
	fmt.Println(len(hashA), hashA == hashB, hashA)
	// Output:
	// 64 true ef3bd8e663a19394dc725cf8a7a532c6a850adcd870678d89db7ef9abc0cb732
}

func ExampleNewServer() {
	srv := pluginsdk.NewServer(pluginsdk.ServeConfig{
		PluginID: "example-plugin",
		Tools:    exampleToolProvider{prefix: "ok"},
	})
	defer func() {
		_ = srv.Close()
	}()

	ctx := context.Background()
	health, err := srv.HealthCheck(ctx, &pluginv1.HealthCheckRequest{})
	fmt.Println("health:", err, health.GetOk(), health.GetMessage())

	hs, err := srv.Handshake(ctx, &pluginv1.HandshakeRequest{
		HostProtocolVersion: pluginsdk.ProtocolVersion,
		HostVersion:         "1.0.0",
		PluginId:            "example-plugin",
	})
	fmt.Println("handshake:", err, hs.GetCompatible(), hs.GetPluginVersion(), hs.GetProvidedAbilities(), len(hs.GetTools()))

	res, err := srv.CallTool(ctx, &pluginv1.CallToolRequest{ToolName: "echo_note"})
	fmt.Println("tool:", err, res.GetOk(), res.GetOutputText())
	// Output:
	// health: <nil> true ok
	// handshake: <nil> true 0.1.0 [ai.tools@v1] 1
	// tool: <nil> true ok:echo_note
}
