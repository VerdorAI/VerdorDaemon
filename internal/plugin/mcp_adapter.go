package plugin

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	pluginv1 "github.com/zephyr-agentic/ZephyrDaemon/gen/verdor/plugin/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
)

// McpToolInvoker allows injecting an external MCP JSON-RPC invoker when available.
type McpToolInvoker interface {
	InvokeMcpTool(ctx context.Context, server contracts.McpServerConfig, toolName, inputJSON string) (string, error)
}

// McpAdapter maps manifest.runtime.kind == "mcp" plugins to existing MCP servers
// declared in ~/.zephyr/daemon/settings.json (`mcp_servers`).
type McpAdapter struct {
	cfg     contracts.ConfigManager
	invoker McpToolInvoker
}

// NewMcpAdapter constructs an McpAdapter backed by cfg and an optional tool invoker.
func NewMcpAdapter(cfg contracts.ConfigManager, invoker McpToolInvoker) *McpAdapter {
	return &McpAdapter{cfg: cfg, invoker: invoker}
}

// ResolveServer finds the enabled McpServerConfig referenced by manifest.Runtime.McpServer.
func (a *McpAdapter) ResolveServer(ctx context.Context, serverName string) (contracts.McpServerConfig, bool, error) {
	if a.cfg == nil {
		return contracts.McpServerConfig{}, false, nil
	}
	servers, err := a.cfg.ListMcpServers(ctx)
	if err != nil {
		return contracts.McpServerConfig{}, false, err
	}
	target := strings.TrimSpace(serverName)
	for _, srv := range servers {
		if srv.Name == target {
			if !srv.Enabled {
				return srv, false, fmt.Errorf("mcp server %q is disabled in settings.json", target)
			}
			return srv, true, nil
		}
	}
	return contracts.McpServerConfig{}, false, fmt.Errorf("mcp server %q is not configured in settings.json", target)
}

// CallTool executes an MCP-mapped plugin tool against its bound MCP server.
func (a *McpAdapter) CallTool(ctx context.Context, manifest *Manifest, req *pluginv1.CallToolRequest) (*pluginv1.CallToolResponse, error) {
	srv, ok, err := a.ResolveServer(ctx, manifest.Runtime.McpServer)
	if err != nil {
		return &pluginv1.CallToolResponse{Ok: false, ErrorMessage: err.Error()}, nil
	}
	if !ok {
		return &pluginv1.CallToolResponse{Ok: false, ErrorMessage: "mcp server not available"}, nil
	}
	if a.invoker != nil {
		out, callErr := a.invoker.InvokeMcpTool(ctx, srv, req.GetToolName(), req.GetInputJson())
		if callErr != nil {
			return &pluginv1.CallToolResponse{Ok: false, ErrorMessage: callErr.Error()}, nil
		}
		return &pluginv1.CallToolResponse{Ok: true, OutputJson: out, OutputText: out}, nil
	}
	// Structured descriptor fallback when running without live MCP bridge.
	payload, _ := json.Marshal(map[string]any{
		"mcp_server": srv.Name,
		"transport":  srv.Transport,
		"tool":       req.GetToolName(),
		"status":     "mcp_server_bound",
	})
	return &pluginv1.CallToolResponse{
		Ok:         true,
		OutputJson: string(payload),
		OutputText: fmt.Sprintf("MCP server %s bound for tool %s", srv.Name, req.GetToolName()),
	}, nil
}
