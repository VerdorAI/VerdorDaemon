package plugin

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// 导出 AI 工具注册与运行时执行入口
// ==============================

// PluginSkillDir 描述单个已启用插件暴露的只读 `skills/` 目录路径。
type PluginSkillDir struct {
	PluginID  string // 插件唯一标识
	SkillsDir string // 插件根目录下存在的 `skills/` 绝对路径
}

// ListEnabledSkillDirs 列举全部全局可信且启用的插件中真实存在的 `skills/` 只读目录，供四级 Skill 注册表消费。
func (b *Broker) ListEnabledSkillDirs(ctx context.Context) []PluginSkillDir {
	pluginsEnabled, all := b.discover(ctx, "")
	if !pluginsEnabled {
		return nil
	}
	var out []PluginSkillDir
	for _, dp := range all {
		if dp == nil || dp.manifest == nil || dp.dir == "" || dp.loadErr != "" {
			continue
		}
		if !dp.trust.Trusted || !dp.trust.Enabled {
			continue
		}
		if tripped, _ := b.grpcSup.IsTripped(dp.workspaceRoot, dp.manifest.ID); tripped {
			continue
		}
		skillsDir := filepath.Join(dp.dir, "skills")
		info, err := os.Stat(skillsDir)
		if err != nil || !info.IsDir() {
			continue
		}
		out = append(out, PluginSkillDir{
			PluginID:  dp.manifest.ID,
			SkillsDir: skillsDir,
		})
	}
	return out
}

// ListAITools 实现 [contracts.PluginToolRuntime]，列举指定工作区下全部可信、启用且声明
// `ai.tools@v1` 的插件工具定义（限定名格式为 `plugin__<id>__<tool>`）。
func (b *Broker) ListAITools(ctx context.Context, workspaceRoot string) ([]contracts.PluginToolSpec, error) {
	pluginsEnabled, all := b.discover(ctx, workspaceRoot)
	if !pluginsEnabled {
		return nil, nil
	}
	var out []contracts.PluginToolSpec
	for _, dp := range all {
		if b.requireExecutable(dp) != nil || !dp.manifest.HasProvidedAbility(pluginsdk.AbilityAITools) {
			continue
		}
		for _, t := range dp.manifest.Tools {
			out = append(out, contracts.PluginToolSpec{
				PluginID:         dp.manifest.ID,
				ToolName:         t.Name,
				QualifiedName:    QualifiedToolName(dp.manifest.ID, t.Name),
				Description:      t.Description,
				RequiresApproval: t.RequiresApproval,
				InputSchemaJSON:  string(t.InputSchema),
			})
		}
	}
	return out, nil
}

// ExecuteAITool 实现 [contracts.PluginToolRuntime]，解析 `plugin__<id>__<tool>` 限定名称，
// 在校验插件信任状态与 `ai.tools@v1` 能力后，以 30 秒超时路由至对应运行时执行并返回输出 JSON 或文本。
func (b *Broker) ExecuteAITool(ctx context.Context, workspaceRoot, sessionID, qualifiedName, inputJSON string) (string, error) {
	pluginID, toolName, ok := ParseQualifiedToolName(qualifiedName)
	if !ok {
		return "", fmt.Errorf("invalid qualified plugin tool name %q", qualifiedName)
	}
	dp, err := b.findPlugin(ctx, workspaceRoot, pluginID)
	if err != nil {
		return "", err
	}
	if err := b.requireExecutable(dp); err != nil {
		return "", err
	}
	if !dp.manifest.HasProvidedAbility(pluginsdk.AbilityAITools) {
		return "", fmt.Errorf("plugin %q does not provide ai.tools@v1", pluginID)
	}

	callCtx, cancel := context.WithTimeout(ctx, toolCallTimeout)
	defer cancel()

	pResp, err := b.dispatchCallTool(callCtx, dp, &pluginv1.CallToolRequest{
		ToolName:      toolName,
		InputJson:     inputJSON,
		SessionId:     sessionID,
		WorkspaceRoot: workspaceRoot,
	})
	if err != nil {
		return "", err
	}
	if !pResp.GetOk() {
		msg := pResp.GetErrorMessage()
		if msg == "" {
			msg = "plugin tool execution failed"
		}
		return "", errors.New(msg)
	}
	if pResp.GetOutputJson() != "" {
		return pResp.GetOutputJson(), nil
	}
	return pResp.GetOutputText(), nil
}

// ==============================
// 私有跨运行时分发辅助（builtin / grpc / wasm / mcp）
// ==============================

const toolCallTimeout = 30 * time.Second

func (b *Broker) dispatchCallTool(ctx context.Context, dp *discoveredPlugin, req *pluginv1.CallToolRequest) (*pluginv1.CallToolResponse, error) {
	if dp.builtinServer != nil {
		return dp.builtinServer.CallTool(ctx, req)
	}
	switch dp.manifest.Runtime.Kind {
	case "grpc":
		client, _, err := b.grpcSup.EnsureClient(ctx, dp.sessionAuth(), dp.entrypoint)
		if err != nil {
			return nil, err
		}
		return client.CallTool(ctx, req)
	case "wasm":
		var resp pluginv1.CallToolResponse
		if err := b.wasmRT.Invoke(ctx, dp.sessionAuth(), dp.entrypoint, wasmFnCallTool, req, &resp); err != nil {
			return nil, err
		}
		return &resp, nil
	case "mcp":
		return b.mcpAdapt.CallTool(ctx, dp.manifest, req)
	default:
		return nil, fmt.Errorf("unsupported runtime kind %q", dp.manifest.Runtime.Kind)
	}
}

func (b *Broker) dispatchGetView(ctx context.Context, dp *discoveredPlugin, req *pluginv1.GetViewRequest) (*pluginv1.GetViewResponse, error) {
	if dp.builtinServer != nil {
		return dp.builtinServer.GetView(ctx, req)
	}
	switch dp.manifest.Runtime.Kind {
	case "grpc":
		client, _, err := b.grpcSup.EnsureClient(ctx, dp.sessionAuth(), dp.entrypoint)
		if err != nil {
			return nil, err
		}
		return client.GetView(ctx, req)
	case "wasm":
		var resp pluginv1.GetViewResponse
		if err := b.wasmRT.Invoke(ctx, dp.sessionAuth(), dp.entrypoint, wasmFnGetView, req, &resp); err != nil {
			return nil, err
		}
		return &resp, nil
	default:
		return nil, fmt.Errorf("runtime %q does not support GetView", dp.manifest.Runtime.Kind)
	}
}

func (b *Broker) dispatchInvokeAction(ctx context.Context, dp *discoveredPlugin, req *pluginv1.InvokeActionRequest) (*pluginv1.InvokeActionResponse, error) {
	if dp.builtinServer != nil {
		return dp.builtinServer.InvokeAction(ctx, req)
	}
	switch dp.manifest.Runtime.Kind {
	case "grpc":
		client, _, err := b.grpcSup.EnsureClient(ctx, dp.sessionAuth(), dp.entrypoint)
		if err != nil {
			return nil, err
		}
		return client.InvokeAction(ctx, req)
	case "wasm":
		var resp pluginv1.InvokeActionResponse
		if err := b.wasmRT.Invoke(ctx, dp.sessionAuth(), dp.entrypoint, wasmFnInvokeAction, req, &resp); err != nil {
			return nil, err
		}
		return &resp, nil
	default:
		return nil, fmt.Errorf("runtime %q does not support InvokeAction", dp.manifest.Runtime.Kind)
	}
}

func (b *Broker) dispatchRenderTui(ctx context.Context, dp *discoveredPlugin, req *pluginv1.RenderTuiRequest) (*pluginv1.RenderTuiResponse, error) {
	if dp.builtinServer != nil {
		return dp.builtinServer.RenderTui(ctx, req)
	}
	switch dp.manifest.Runtime.Kind {
	case "grpc":
		client, _, err := b.grpcSup.EnsureClient(ctx, dp.sessionAuth(), dp.entrypoint)
		if err != nil {
			return nil, err
		}
		return client.RenderTui(ctx, req)
	case "wasm":
		var resp pluginv1.RenderTuiResponse
		if err := b.wasmRT.Invoke(ctx, dp.sessionAuth(), dp.entrypoint, wasmFnRenderTui, req, &resp); err != nil {
			return nil, err
		}
		return &resp, nil
	default:
		return nil, fmt.Errorf("runtime %q does not support RenderTui", dp.manifest.Runtime.Kind)
	}
}

func (b *Broker) dispatchResolveLinkCard(ctx context.Context, dp *discoveredPlugin, req *pluginv1.ResolveLinkCardRequest) (*pluginv1.ResolveLinkCardResponse, error) {
	if dp.builtinServer != nil {
		return dp.builtinServer.ResolveLinkCard(ctx, req)
	}
	switch dp.manifest.Runtime.Kind {
	case "grpc":
		client, _, err := b.grpcSup.EnsureClient(ctx, dp.sessionAuth(), dp.entrypoint)
		if err != nil {
			return nil, err
		}
		return client.ResolveLinkCard(ctx, req)
	case "wasm":
		var resp pluginv1.ResolveLinkCardResponse
		if err := b.wasmRT.Invoke(ctx, dp.sessionAuth(), dp.entrypoint, wasmFnResolveLinkCard, req, &resp); err != nil {
			return nil, err
		}
		return &resp, nil
	default:
		return &pluginv1.ResolveLinkCardResponse{Matched: false}, nil
	}
}

func (b *Broker) dispatchBoardStatus(ctx context.Context, dp *discoveredPlugin, req *pluginv1.GetBoardStatusRequest) (*pluginv1.GetBoardStatusResponse, error) {
	if dp.builtinServer != nil {
		return dp.builtinServer.GetBoardStatus(ctx, req)
	}
	switch dp.manifest.Runtime.Kind {
	case "grpc":
		client, _, err := b.grpcSup.EnsureClient(ctx, dp.sessionAuth(), dp.entrypoint)
		if err != nil {
			return nil, err
		}
		return client.GetBoardStatus(ctx, req)
	case "wasm":
		var resp pluginv1.GetBoardStatusResponse
		if err := b.wasmRT.Invoke(ctx, dp.sessionAuth(), dp.entrypoint, wasmFnGetBoardStatus, req, &resp); err != nil {
			return nil, err
		}
		return &resp, nil
	default:
		return &pluginv1.GetBoardStatusResponse{}, nil
	}
}
