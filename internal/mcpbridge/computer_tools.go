package mcpbridge

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"strings"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 内置 Computer Use 逐轮受限 MCP 工具提供者（design/0062 & C2/C5）
// ==============================

const (
	// ComputerToolPrefix 为所有内置 Computer Use 工具的统一命名空间前缀。
	ComputerToolPrefix = "verdor_computer_"

	maxComputerRawImageBytes = 1 << 20 // 1 MiB 原始截图硬上限
)

// ComputerToolProviderOptions 配置 [ComputerToolProvider]。
type ComputerToolProviderOptions struct {
	Backend       contracts.ComputerBackend
	ConfigManager contracts.ConfigManager
}

// ComputerToolProvider 将 [contracts.ComputerBackend] 封装为仅向合法逐轮顶层凭据开放的严格 Schema 工具集。
// 所有工具均设置 RequiresApproval=false，避免经过可被 YOLO 自动放行的 Router.approvalHook；
// 所有执行授权与敏感确认均 fail-closed 收口于本机桌面客户端。
type ComputerToolProvider struct {
	backend contracts.ComputerBackend
	cfgMgr  contracts.ConfigManager
}

var _ contracts.MCPToolProvider = (*ComputerToolProvider)(nil)
var _ contracts.MCPToolExecutor = (*ComputerToolProvider)(nil)

// NewComputerToolProvider 构造 [ComputerToolProvider] 实例。
func NewComputerToolProvider(opts ComputerToolProviderOptions) (*ComputerToolProvider, error) {
	if opts.Backend == nil {
		return nil, fmt.Errorf("%w: computer backend is required", contracts.ErrInvalidArgument)
	}
	return &ComputerToolProvider{
		backend: opts.Backend,
		cfgMgr:  opts.ConfigManager,
	}, nil
}

// ListTools 仅当宿主机总开关开启、调用携带有效逐轮凭据且通过后端归属核验时返回 4 个受控工具。
// 常规会话 Token 与子会话一律返回空切片。
func (p *ComputerToolProvider) ListTools(ctx context.Context, sessionID string) ([]contracts.MCPToolDefinition, error) {
	if !p.canAccessTools(ctx, sessionID) {
		return nil, nil
	}
	return append([]contracts.MCPToolDefinition(nil), computerToolDefs...), nil
}

// ResolveTool 按精确工具名解析，确保未持有效逐轮凭据或已撤销时工具立即可见性失效。
func (p *ComputerToolProvider) ResolveTool(ctx context.Context, sessionID, toolName string) (contracts.MCPToolDefinition, bool, error) {
	if !strings.HasPrefix(toolName, ComputerToolPrefix) {
		return contracts.MCPToolDefinition{}, false, nil
	}
	if !p.canAccessTools(ctx, sessionID) {
		return contracts.MCPToolDefinition{}, false, nil
	}
	for _, d := range computerToolDefs {
		if d.Name == toolName {
			return d, true, nil
		}
	}
	return contracts.MCPToolDefinition{}, false, nil
}

// CallTool 在严格校验逐轮凭据归属、JSON Schema 白名单与单窗截图门控后转发至后端执行。
func (p *ComputerToolProvider) CallTool(ctx context.Context, req contracts.MCPToolCallRequest) (contracts.MCPToolCallResult, error) {
	if p == nil || p.backend == nil {
		return computerErrResult("computer backend unavailable"), contracts.ErrComputerUnavailable
	}
	if !p.isComputerUseEnabled(ctx) {
		return computerErrResult(contracts.ErrComputerUseDisabled.Error()), contracts.ErrComputerUseDisabled
	}

	auth, ok := resolveCallAuth(ctx, req)
	if !ok || auth.Scope != contracts.MCPTokenScopeComputerTurn || strings.TrimSpace(req.SessionID) != auth.SessionID {
		return computerErrResult(contracts.ErrComputerCallerUnauthorized.Error()), contracts.ErrComputerCallerUnauthorized
	}
	if err := p.backend.VerifyTurnCaller(ctx, auth); err != nil {
		return computerErrResult(err.Error()), err
	}

	switch strings.TrimSpace(req.ToolName) {
	case "verdor_computer_status":
		if err := decodeStrictEmptyObject(req.ArgumentsJSON); err != nil {
			return computerErrResult(err.Error()), fmt.Errorf("%w: %v", contracts.ErrInvalidArgument, err)
		}
		out, err := p.backend.ExecuteOperation(ctx, contracts.ComputerToolCallParams{
			Auth:          auth,
			Operation:     "status",
			ArgumentsJSON: "{}",
		})
		if err != nil {
			return computerErrResult(err.Error()), err
		}
		return contracts.MCPToolCallResult{Content: out.ResultJSON}, nil

	case "verdor_computer_release":
		if err := decodeStrictEmptyObject(req.ArgumentsJSON); err != nil {
			return computerErrResult(err.Error()), fmt.Errorf("%w: %v", contracts.ErrInvalidArgument, err)
		}
		out, err := p.backend.ExecuteOperation(ctx, contracts.ComputerToolCallParams{
			Auth:          auth,
			Operation:     "release",
			ArgumentsJSON: "{}",
		})
		if err != nil {
			return computerErrResult(err.Error()), err
		}
		return contracts.MCPToolCallResult{Content: out.ResultJSON}, nil

	case "verdor_computer_observe":
		includeImage, err := decodeObserveArgs(req.ArgumentsJSON)
		if err != nil {
			return computerErrResult(err.Error()), fmt.Errorf("%w: %v", contracts.ErrInvalidArgument, err)
		}
		imagesAllowed := p.areImagesEnabled(ctx)
		requestImage := includeImage && imagesAllowed
		canonicalArgs := `{"image":false}`
		if requestImage {
			canonicalArgs = `{"image":true}`
		}
		out, err := p.backend.ExecuteOperation(ctx, contracts.ComputerToolCallParams{
			Auth:          auth,
			Operation:     "observe",
			ArgumentsJSON: canonicalArgs,
			IncludeImage:  requestImage,
		})
		if err != nil {
			return computerErrResult(err.Error()), err
		}

		text := strings.TrimSpace(out.ResultJSON)
		if text == "" {
			text = "{}"
		}
		blocks := []contracts.MCPContentBlock{{Type: "text", Text: text}}
		if includeImage && !imagesAllowed {
			blocks = append(blocks, contracts.MCPContentBlock{
				Type: "text",
				Text: "image omitted: computer_use_images_enabled is disabled",
			})
			return contracts.MCPToolCallResult{Content: blocks[0].Text + "\n" + blocks[1].Text, Contents: blocks}, nil
		}
		if requestImage && len(out.ImagePNG) > 0 {
			if !p.areImagesEnabled(ctx) {
				blocks = append(blocks, contracts.MCPContentBlock{
					Type: "text",
					Text: "image omitted: computer_use_images_enabled is disabled",
				})
				return contracts.MCPToolCallResult{Content: blocks[0].Text + "\n" + blocks[1].Text, Contents: blocks}, nil
			}
			if len(out.ImagePNG) > maxComputerRawImageBytes {
				blocks = append(blocks, contracts.MCPContentBlock{
					Type: "text",
					Text: fmt.Sprintf("image omitted: image size %d bytes exceeds %d bytes limit", len(out.ImagePNG), maxComputerRawImageBytes),
				})
				return contracts.MCPToolCallResult{Content: blocks[0].Text + "\n" + blocks[1].Text, Contents: blocks}, nil
			}
			mimeType := strings.ToLower(strings.TrimSpace(out.ImageMimeType))
			if mimeType == "" {
				mimeType = "image/png"
			}
			if mimeType != "image/png" && mimeType != "image/jpeg" && mimeType != "image/webp" {
				blocks = append(blocks, contracts.MCPContentBlock{
					Type: "text",
					Text: fmt.Sprintf("image omitted: unsupported image mime_type %q", out.ImageMimeType),
				})
				return contracts.MCPToolCallResult{Content: blocks[0].Text + "\n" + blocks[1].Text, Contents: blocks}, nil
			}
			blocks = append(blocks, contracts.MCPContentBlock{
				Type:     "image",
				MimeType: mimeType,
				Data:     base64.StdEncoding.EncodeToString(out.ImagePNG),
			})
		} else if includeImage && imagesAllowed && len(out.ImagePNG) == 0 {
			blocks = append(blocks, contracts.MCPContentBlock{
				Type: "text",
				Text: "image omitted: desktop did not attach an approved window screenshot",
			})
			return contracts.MCPToolCallResult{Content: blocks[0].Text + "\n" + blocks[1].Text, Contents: blocks}, nil
		}
		return contracts.MCPToolCallResult{Content: text, Contents: blocks}, nil

	case "verdor_computer_act":
		canonicalArgs, err := decodeActArgs(req.ArgumentsJSON)
		if err != nil {
			return computerErrResult(err.Error()), fmt.Errorf("%w: %v", contracts.ErrInvalidArgument, err)
		}
		out, err := p.backend.ExecuteOperation(ctx, contracts.ComputerToolCallParams{
			Auth:          auth,
			Operation:     "act",
			ArgumentsJSON: canonicalArgs,
		})
		if err != nil {
			return computerErrResult(err.Error()), err
		}
		return contracts.MCPToolCallResult{Content: out.ResultJSON}, nil

	default:
		return computerErrResult("unknown computer tool"), contracts.ErrNotFound
	}
}

func (p *ComputerToolProvider) canAccessTools(ctx context.Context, sessionID string) bool {
	if p == nil || p.backend == nil || !p.isComputerUseEnabled(ctx) {
		return false
	}
	auth, ok := contracts.MCPCallAuthFromContext(ctx)
	if !ok || auth.Scope != contracts.MCPTokenScopeComputerTurn {
		return false
	}
	if strings.TrimSpace(sessionID) != auth.SessionID {
		return false
	}
	return p.backend.VerifyTurnCaller(ctx, auth) == nil
}

func (p *ComputerToolProvider) isComputerUseEnabled(ctx context.Context) bool {
	if p == nil || p.cfgMgr == nil {
		return false
	}
	if cfg, err := p.cfgMgr.Settings(ctx); err == nil && cfg != nil && cfg.ComputerUse != nil {
		return contracts.ResolveComputerUseEnabled(cfg.ComputerUse)
	}
	summary, err := p.cfgMgr.ConfigSummary(ctx)
	if err != nil || summary == nil || summary.ComputerUseEnabled == nil {
		return false
	}
	return *summary.ComputerUseEnabled
}

func (p *ComputerToolProvider) areImagesEnabled(ctx context.Context) bool {
	if !p.isComputerUseEnabled(ctx) || p.cfgMgr == nil {
		return false
	}
	if cfg, err := p.cfgMgr.Settings(ctx); err == nil && cfg != nil && cfg.ComputerUse != nil {
		return contracts.ResolveComputerUseImagesEnabled(cfg.ComputerUse)
	}
	summary, err := p.cfgMgr.ConfigSummary(ctx)
	if err != nil || summary == nil || summary.ComputerUseImagesEnabled == nil {
		return false
	}
	return *summary.ComputerUseImagesEnabled
}

func resolveCallAuth(ctx context.Context, req contracts.MCPToolCallRequest) (contracts.MCPCallAuthContext, bool) {
	if req.Auth != nil {
		return *req.Auth, true
	}
	return contracts.MCPCallAuthFromContext(ctx)
}

func computerErrResult(msg string) contracts.MCPToolCallResult {
	return contracts.MCPToolCallResult{Content: msg, IsError: true}
}

// ==============================
// 严格反序列化与 JSON Schema 白名单校验（禁未知字段、禁坐标/多动作）
// ==============================

func decodeStrictObject(raw string, dst any) error {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		trimmed = "{}"
	}
	if trimmed[0] != '{' {
		return fmt.Errorf("arguments must be a JSON object")
	}
	dec := json.NewDecoder(strings.NewReader(trimmed))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return fmt.Errorf("invalid tool arguments: %w", err)
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return fmt.Errorf("unexpected trailing tokens in JSON arguments")
	}
	return nil
}

func decodeStrictEmptyObject(raw string) error {
	var args struct{}
	return decodeStrictObject(raw, &args)
}

func decodeObserveArgs(raw string) (bool, error) {
	var args struct {
		Image *bool `json:"image"`
	}
	if err := decodeStrictObject(raw, &args); err != nil {
		return false, err
	}
	if args.Image != nil {
		return *args.Image, nil
	}
	return false, nil
}

func decodeActArgs(raw string) (string, error) {
	var args struct {
		Snapshot string  `json:"snapshot"`
		Ref      string  `json:"ref"`
		Action   string  `json:"action"`
		Value    *string `json:"value"`
	}
	if err := decodeStrictObject(raw, &args); err != nil {
		return "", err
	}
	snapshot := strings.TrimSpace(args.Snapshot)
	ref := strings.TrimSpace(args.Ref)
	action := strings.TrimSpace(args.Action)
	if snapshot == "" {
		return "", fmt.Errorf("snapshot is required")
	}
	if ref == "" {
		return "", fmt.Errorf("ref is required")
	}
	switch action {
	case "press":
		if args.Value != nil {
			return "", fmt.Errorf("value is forbidden when action is press")
		}
		b, err := json.Marshal(struct {
			Snapshot string `json:"snapshot"`
			Ref      string `json:"ref"`
			Action   string `json:"action"`
		}{Snapshot: snapshot, Ref: ref, Action: action})
		return string(b), err
	case "set_value":
		if args.Value == nil {
			return "", fmt.Errorf("value is required when action is set_value")
		}
		b, err := json.Marshal(struct {
			Snapshot string `json:"snapshot"`
			Ref      string `json:"ref"`
			Action   string `json:"action"`
			Value    string `json:"value"`
		}{Snapshot: snapshot, Ref: ref, Action: action, Value: *args.Value})
		return string(b), err
	default:
		return "", fmt.Errorf("action must be \"press\" or \"set_value\"")
	}
}

var computerToolDefs = []contracts.MCPToolDefinition{
	{
		Name:             "verdor_computer_status",
		Description:      "Query the current authorized desktop window lease status for this turn.",
		InputSchemaJSON:  `{"type":"object","properties":{},"additionalProperties":false}`,
		Source:           "builtin",
		RequiresApproval: false,
	},
	{
		Name:             "verdor_computer_observe",
		Description:      "Observe the semantic accessibility tree (and optional single-window image if enabled and approved) of the authorized desktop window.",
		InputSchemaJSON:  `{"type":"object","properties":{"image":{"type":"boolean","default":false}},"additionalProperties":false}`,
		Source:           "builtin",
		RequiresApproval: false,
	},
	{
		Name:             "verdor_computer_act",
		Description:      "Execute a single semantic action (press or set_value) targeting a ref from the latest observe snapshot.",
		InputSchemaJSON:  `{"type":"object","properties":{"snapshot":{"type":"string"},"ref":{"type":"string"},"action":{"type":"string","enum":["press","set_value"]},"value":{"type":"string"}},"required":["snapshot","ref","action"],"additionalProperties":false}`,
		Source:           "builtin",
		RequiresApproval: false,
	},
	{
		Name:             "verdor_computer_release",
		Description:      "Release the active single-window Computer Use lease immediately.",
		InputSchemaJSON:  `{"type":"object","properties":{},"additionalProperties":false}`,
		Source:           "builtin",
		RequiresApproval: false,
	},
}
