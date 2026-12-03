package plugin

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	pluginv1 "github.com/zephyr-agentic/ZephyrDaemon/gen/verdor/plugin/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
)

// ==============================
// 导出 MCP 插件适配接口与调度器
// ==============================

// McpToolInvoker 抽象外部 MCP JSON-RPC 工具调用器，允许测试或上层桥接注入真实执行逻辑。
type McpToolInvoker interface {
	// InvokeMcpTool 针对指定 MCP 服务器配置调用 toolName 并返回 JSON/文本结果。
	InvokeMcpTool(ctx context.Context, server contracts.McpServerConfig, toolName, inputJSON string) (string, error)
}

// McpAdapter 将 `manifest.runtime.kind == "mcp"` 的插件映射至 `~/.zephyr/daemon/settings.json`
// （`mcp_servers` 字段）中声明的受管 MCP 服务器。
type McpAdapter struct {
	cfg     contracts.ConfigManager // 用于读取全局 MCP 服务器列表的配置管理器
	invoker McpToolInvoker          // 可选的外部 MCP 工具调用器；为 nil 时返回绑定描述符回退
}

// NewMcpAdapter 构造依赖 cfg 与可选工具调用器 invoker 的 [McpAdapter]。
func NewMcpAdapter(cfg contracts.ConfigManager, invoker McpToolInvoker) *McpAdapter {
	return &McpAdapter{cfg: cfg, invoker: invoker}
}

// ResolveServer 在全局配置中查找与 serverName 匹配且处于启用状态的 [contracts.McpServerConfig]。
//
// 当 cfg 为 nil 时返回 (zero, false, nil)；若目标服务器被禁用或未配置，则附加描述性错误返回。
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

// CallTool 通过已绑定的 MCP 服务器执行插件工具调用。
//
// 若注入了 [McpToolInvoker] 则转发执行结果；未注入时返回表明 MCP 服务器已完成绑定的结构化 JSON 描述。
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
	// 无实时 MCP 桥接时返回结构化绑定描述符作为稳态回退。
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
