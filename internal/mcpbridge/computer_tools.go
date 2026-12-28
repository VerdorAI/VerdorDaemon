package mcpbridge

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/nativetool"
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
	Backend                 contracts.ComputerBackend
	ConfigManager           contracts.ConfigManager
	AllowSessionScopeAccess func(ctx context.Context, sessionID string) bool // 可选：判断常规会话 Token 是否属于允许通过会话级 MCP 访问 Computer Use 的顶层外部引擎
}

// ComputerToolProvider 将 [contracts.ComputerBackend] 封装为面向顶层受控回合的严格 Schema 工具集。
// 所有工具均设置 RequiresApproval=false，避免经过可被 YOLO 自动放行的 Router.approvalHook；
// 所有执行授权与敏感确认均 fail-closed 收口于本机桌面客户端。
type ComputerToolProvider struct {
	backend                 contracts.ComputerBackend
	cfgMgr                  contracts.ConfigManager
	allowSessionScopeAccess func(ctx context.Context, sessionID string) bool
}

var (
	_ contracts.MCPToolProvider       = (*ComputerToolProvider)(nil)
	_ contracts.MCPToolExecutor       = (*ComputerToolProvider)(nil)
	_ contracts.BuiltinToolEnumerator = (*ComputerToolProvider)(nil)
)

// NewComputerToolProvider 构造 [ComputerToolProvider] 实例。
func NewComputerToolProvider(opts ComputerToolProviderOptions) (*ComputerToolProvider, error) {
	if opts.Backend == nil {
		return nil, fmt.Errorf("%w: computer backend is required", contracts.ErrInvalidArgument)
	}
	return &ComputerToolProvider{
		backend:                 opts.Backend,
		cfgMgr:                  opts.ConfigManager,
		allowSessionScopeAccess: opts.AllowSessionScopeAccess,
	}, nil
}

// AllBuiltinToolDefinitions 返回全部 7 项第一方 Computer Use 内置工具静态全集（无视总开关与逐轮令牌）。
func (p *ComputerToolProvider) AllBuiltinToolDefinitions() []contracts.MCPToolDefinition {
	return append([]contracts.MCPToolDefinition(nil), computerToolDefs...)
}

// ListTools 在宿主机总开关开启时，对持有效逐轮凭据的通道以及已放行的顶层外部引擎会话暴露 4 个受控工具。
// Bamboo 常规会话 Token 与任何子会话一律返回空切片。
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
	if !ok || strings.TrimSpace(req.SessionID) != auth.SessionID {
		return computerErrResult(contracts.ErrComputerCallerUnauthorized.Error()), contracts.ErrComputerCallerUnauthorized
	}
	switch auth.Scope {
	case contracts.MCPTokenScopeComputerTurn:
		// 逐轮专用凭据由后端精确校验租约与轮次绑定。
	case contracts.MCPTokenScopeSession:
		if p.allowSessionScopeAccess == nil || !p.allowSessionScopeAccess(ctx, auth.SessionID) {
			return computerErrResult(contracts.ErrComputerCallerUnauthorized.Error()), contracts.ErrComputerCallerUnauthorized
		}
	default:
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
		return contracts.MCPToolCallResult{
			Content:          out.ResultJSON,
			NativeProjection: buildComputerProjection("verdor_computer_status", "", out),
		}, nil

	case "verdor_computer_list_windows":
		if err := decodeStrictEmptyObject(req.ArgumentsJSON); err != nil {
			return computerErrResult(err.Error()), fmt.Errorf("%w: %v", contracts.ErrInvalidArgument, err)
		}
		out, err := p.backend.ExecuteOperation(ctx, contracts.ComputerToolCallParams{
			Auth:          auth,
			Operation:     "list_windows",
			ArgumentsJSON: "{}",
		})
		if err != nil {
			return computerErrResult(err.Error()), err
		}
		return contracts.MCPToolCallResult{
			Content:          out.ResultJSON,
			NativeProjection: buildComputerProjection("verdor_computer_list_windows", "", out),
		}, nil

	case "verdor_computer_select_window":
		canonicalArgs, err := decodeSelectWindowArgs(req.ArgumentsJSON)
		if err != nil {
			return computerErrResult(err.Error()), fmt.Errorf("%w: %v", contracts.ErrInvalidArgument, err)
		}
		out, err := p.backend.ExecuteOperation(ctx, contracts.ComputerToolCallParams{
			Auth:          auth,
			Operation:     "select_window",
			ArgumentsJSON: canonicalArgs,
		})
		if err != nil {
			return computerErrResult(err.Error()), err
		}
		return contracts.MCPToolCallResult{
			Content:          out.ResultJSON,
			NativeProjection: buildComputerProjection("verdor_computer_select_window", "", out),
		}, nil

	case "verdor_computer_open_app":
		canonicalArgs, err := decodeOpenAppArgs(req.ArgumentsJSON)
		if err != nil {
			return computerErrResult(err.Error()), fmt.Errorf("%w: %v", contracts.ErrInvalidArgument, err)
		}
		out, err := p.backend.ExecuteOperation(ctx, contracts.ComputerToolCallParams{
			Auth:          auth,
			Operation:     "open_app",
			ArgumentsJSON: canonicalArgs,
		})
		if err != nil {
			return computerErrResult(err.Error()), err
		}
		return contracts.MCPToolCallResult{
			Content:          out.ResultJSON,
			NativeProjection: buildComputerProjection("verdor_computer_open_app", "", out),
		}, nil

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
		return contracts.MCPToolCallResult{
			Content:          out.ResultJSON,
			NativeProjection: buildComputerProjection("verdor_computer_release", "", out),
		}, nil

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
		proj := buildComputerProjection("verdor_computer_observe", "", out)
		blocks := []contracts.MCPContentBlock{{Type: "text", Text: text}}
		if includeImage && !imagesAllowed {
			blocks = append(blocks, contracts.MCPContentBlock{
				Type: "text",
				Text: "image omitted: computer_use_images_enabled is disabled",
			})
			return contracts.MCPToolCallResult{Content: blocks[0].Text + "\n" + blocks[1].Text, Contents: blocks, NativeProjection: proj}, nil
		}
		if requestImage && len(out.ImagePNG) > 0 {
			if !p.areImagesEnabled(ctx) {
				blocks = append(blocks, contracts.MCPContentBlock{
					Type: "text",
					Text: "image omitted: computer_use_images_enabled is disabled",
				})
				return contracts.MCPToolCallResult{Content: blocks[0].Text + "\n" + blocks[1].Text, Contents: blocks, NativeProjection: proj}, nil
			}
			if len(out.ImagePNG) > maxComputerRawImageBytes {
				blocks = append(blocks, contracts.MCPContentBlock{
					Type: "text",
					Text: fmt.Sprintf("image omitted: image size %d bytes exceeds %d bytes limit", len(out.ImagePNG), maxComputerRawImageBytes),
				})
				return contracts.MCPToolCallResult{Content: blocks[0].Text + "\n" + blocks[1].Text, Contents: blocks, NativeProjection: proj}, nil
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
				return contracts.MCPToolCallResult{Content: blocks[0].Text + "\n" + blocks[1].Text, Contents: blocks, NativeProjection: proj}, nil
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
			return contracts.MCPToolCallResult{Content: blocks[0].Text + "\n" + blocks[1].Text, Contents: blocks, NativeProjection: proj}, nil
		}
		return contracts.MCPToolCallResult{Content: text, Contents: blocks, NativeProjection: proj}, nil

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
		return contracts.MCPToolCallResult{
			Content:          out.ResultJSON,
			NativeProjection: buildComputerProjection("verdor_computer_act", extractAllowlistedActCategory(canonicalArgs), out),
		}, nil

	default:
		return computerErrResult("unknown computer tool"), contracts.ErrNotFound
	}
}

func (p *ComputerToolProvider) canAccessTools(ctx context.Context, sessionID string) bool {
	if p == nil || p.backend == nil || !p.isComputerUseEnabled(ctx) {
		return false
	}
	auth, ok := contracts.MCPCallAuthFromContext(ctx)
	if !ok || strings.TrimSpace(sessionID) != auth.SessionID {
		return false
	}
	switch auth.Scope {
	case contracts.MCPTokenScopeComputerTurn:
		return p.backend.VerifyTurnCaller(ctx, auth) == nil
	case contracts.MCPTokenScopeSession:
		// 外部顶层引擎（如 Antigravity/ACP、Claude Code、Codex、Pi）仅在会话建立时缓存一次 tools/list，
		// 因此在总开关开启时向其暴露工具定义；真正的执行仍由 CallTool + VerifyTurnCaller 按当前活跃租约 fail-closed 拦截。
		return p.allowSessionScopeAccess != nil && p.allowSessionScopeAccess(ctx, auth.SessionID)
	default:
		return false
	}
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

// buildComputerProjection 严守 design/0062 C5 隐私红线构造强类型投影：
// 绝不记录 window_title、屏幕文本、按键、坐标或图片；app_display_name 仅取自 OS/桌面确认的 app_name（<= 64 字符）。
func buildComputerProjection(toolName, actCategory string, out contracts.ComputerToolCallOutcome) *corev1.ToolInvocationMeta {
	spec, _ := nativetool.Lookup(toolName)
	delivery := ""
	switch out.Delivery {
	case contracts.ComputerDeliveryNotDispatched,
		contracts.ComputerDeliveryDispatched,
		contracts.ComputerDeliveryUnknown:
		delivery = string(out.Delivery)
	}
	return &corev1.ToolInvocationMeta{
		Origin:        corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_NATIVE,
		CanonicalName: spec.CanonicalName,
		ServerId:      "verdor",
		NativeDomain:  corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_COMPUTER,
		NativeAction:  spec.Action,
		Phase:         corev1.NativeToolPhase_NATIVE_TOOL_PHASE_SUCCEEDED,
		Detail: &corev1.ToolInvocationMeta_Computer{
			Computer: &corev1.ComputerToolDetail{
				Action:         spec.ComputerAction,
				ActCategory:    actCategory,
				AppDisplayName: extractOSConfirmedAppName(out.ResultJSON),
				Delivery:       delivery,
				Redacted:       true,
			},
		},
	}
}

func extractAllowlistedActCategory(canonicalArgs string) string {
	var parsed struct {
		Action string `json:"action"`
	}
	if json.Unmarshal([]byte(canonicalArgs), &parsed) != nil {
		return ""
	}
	switch strings.ToLower(strings.TrimSpace(parsed.Action)) {
	case "press", "set_value", "click", "type", "key", "scroll":
		return strings.ToLower(strings.TrimSpace(parsed.Action))
	default:
		return ""
	}
}

// extractOSConfirmedAppName 严格仅从桌面/OS 回执 JSON 的 app_name 字段提取应用显示名，
// 严禁回退 window_title 或用户输入参数，并按 C5 截断至 <= 64 字符。
func extractOSConfirmedAppName(resultJSON string) string {
	trimmed := strings.TrimSpace(resultJSON)
	if trimmed == "" || !strings.HasPrefix(trimmed, "{") {
		return ""
	}
	var m map[string]any
	if json.Unmarshal([]byte(trimmed), &m) != nil || m == nil {
		return ""
	}
	pick := func(obj map[string]any) string {
		if obj == nil {
			return ""
		}
		if s, ok := obj["app_name"].(string); ok && strings.TrimSpace(s) != "" {
			return strings.TrimSpace(s)
		}
		return ""
	}
	name := pick(m)
	if name == "" {
		for _, nestedKey := range []string{"target", "selected", "window", "active_window", "bound_window"} {
			if nested, ok := m[nestedKey].(map[string]any); ok {
				if name = pick(nested); name != "" {
					break
				}
			}
		}
	}
	runes := []rune(name)
	if len(runes) > 64 {
		return string(runes[:64])
	}
	return name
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

func decodeSelectWindowArgs(raw string) (string, error) {
	var args struct {
		TargetID    string `json:"target_id"`
		Fingerprint string `json:"fingerprint"`
		AppID       string `json:"app_id"`
		AppName     string `json:"app_name"`
		WindowTitle string `json:"window_title"`
	}
	if err := decodeStrictObject(raw, &args); err != nil {
		return "", err
	}
	targetID := strings.TrimSpace(args.TargetID)
	fingerprint := strings.TrimSpace(args.Fingerprint)
	appID := strings.TrimSpace(args.AppID)
	appName := strings.TrimSpace(args.AppName)
	windowTitle := strings.TrimSpace(args.WindowTitle)
	if targetID == "" && fingerprint == "" && appID == "" && appName == "" {
		return "", fmt.Errorf("at least one of target_id, fingerprint, app_id, or app_name is required")
	}
	b, err := json.Marshal(struct {
		TargetID    string `json:"target_id,omitempty"`
		Fingerprint string `json:"fingerprint,omitempty"`
		AppID       string `json:"app_id,omitempty"`
		AppName     string `json:"app_name,omitempty"`
		WindowTitle string `json:"window_title,omitempty"`
	}{
		TargetID:    targetID,
		Fingerprint: fingerprint,
		AppID:       appID,
		AppName:     appName,
		WindowTitle: windowTitle,
	})
	return string(b), err
}

func decodeOpenAppArgs(raw string) (string, error) {
	var args struct {
		AppName         string `json:"app_name"`
		AppID           string `json:"app_id"`
		ElevationNotice bool   `json:"elevation_notice_ack"`
	}
	if err := decodeStrictObject(raw, &args); err != nil {
		return "", err
	}
	appName := strings.TrimSpace(args.AppName)
	appID := strings.TrimSpace(args.AppID)
	if appName == "" && appID == "" {
		return "", fmt.Errorf("app_name or app_id is required")
	}
	if len([]rune(appName)) > 200 || len([]rune(appID)) > 200 {
		return "", fmt.Errorf("app_name/app_id exceeds 200 characters limit")
	}
	b, err := json.Marshal(struct {
		AppName         string `json:"app_name,omitempty"`
		AppID           string `json:"app_id,omitempty"`
		ElevationNotice bool   `json:"elevation_notice_ack,omitempty"`
	}{
		AppName:         appName,
		AppID:           appID,
		ElevationNotice: args.ElevationNotice,
	})
	return string(b), err
}

var allowedComputerKeys = map[string]struct{}{
	"enter": {}, "return": {}, "escape": {}, "tab": {}, "backspace": {}, "delete": {}, "space": {},
	"up": {}, "down": {}, "left": {}, "right": {}, "home": {}, "end": {}, "page_up": {}, "page_down": {},
	"cmd+f": {}, "cmd+a": {}, "cmd+c": {}, "cmd+v": {}, "cmd+x": {}, "cmd+z": {}, "cmd+shift+z": {},
	"cmd+l": {}, "cmd+k": {}, "cmd+r": {}, "cmd+enter": {},
	"ctrl+f": {}, "ctrl+a": {}, "ctrl+c": {}, "ctrl+v": {}, "ctrl+x": {}, "ctrl+z": {}, "ctrl+y": {},
	"ctrl+l": {}, "ctrl+k": {}, "ctrl+r": {}, "ctrl+enter": {},
}

func validateUnitRatio(name string, v *float64) (float64, error) {
	if v == nil {
		return 0, fmt.Errorf("%s is required", name)
	}
	val := *v
	if math.IsNaN(val) || math.IsInf(val, 0) || val < 0 || val > 1 {
		return 0, fmt.Errorf("%s must be a finite number in [0, 1]", name)
	}
	return val, nil
}

func decodeActArgs(raw string) (string, error) {
	var args struct {
		Snapshot string   `json:"snapshot"`
		Ref      string   `json:"ref"`
		Action   string   `json:"action"`
		Value    *string  `json:"value"`
		RatioX   *float64 `json:"ratio_x"`
		RatioY   *float64 `json:"ratio_y"`
		Button   *string  `json:"button"`
		Clicks   *int     `json:"clicks"`
		Key      *string  `json:"key"`
		DeltaX   *int     `json:"delta_x"`
		DeltaY   *int     `json:"delta_y"`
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

	switch action {
	case "press":
		if ref == "" {
			return "", fmt.Errorf("ref is required when action is press")
		}
		if args.Value != nil || args.RatioX != nil || args.RatioY != nil || args.Button != nil || args.Clicks != nil || args.Key != nil || args.DeltaX != nil || args.DeltaY != nil {
			return "", fmt.Errorf("only snapshot, ref, and action are allowed when action is press")
		}
		b, err := json.Marshal(struct {
			Snapshot string `json:"snapshot"`
			Ref      string `json:"ref"`
			Action   string `json:"action"`
		}{Snapshot: snapshot, Ref: ref, Action: action})
		return string(b), err

	case "set_value":
		if ref == "" {
			return "", fmt.Errorf("ref is required when action is set_value")
		}
		if args.Value == nil {
			return "", fmt.Errorf("value is required when action is set_value")
		}
		if args.RatioX != nil || args.RatioY != nil || args.Button != nil || args.Clicks != nil || args.Key != nil || args.DeltaX != nil || args.DeltaY != nil {
			return "", fmt.Errorf("only snapshot, ref, action, and value are allowed when action is set_value")
		}
		b, err := json.Marshal(struct {
			Snapshot string `json:"snapshot"`
			Ref      string `json:"ref"`
			Action   string `json:"action"`
			Value    string `json:"value"`
		}{Snapshot: snapshot, Ref: ref, Action: action, Value: *args.Value})
		return string(b), err

	case "click":
		if ref != "" || args.Value != nil || args.Key != nil || args.DeltaX != nil || args.DeltaY != nil {
			return "", fmt.Errorf("ref, value, key, and delta fields are forbidden when action is click")
		}
		rx, err := validateUnitRatio("ratio_x", args.RatioX)
		if err != nil {
			return "", err
		}
		ry, err := validateUnitRatio("ratio_y", args.RatioY)
		if err != nil {
			return "", err
		}
		button := "left"
		if args.Button != nil {
			button = strings.ToLower(strings.TrimSpace(*args.Button))
			if button != "left" && button != "right" {
				return "", fmt.Errorf("button must be \"left\" or \"right\"")
			}
		}
		clicks := 1
		if args.Clicks != nil {
			clicks = *args.Clicks
			if clicks < 1 || clicks > 2 {
				return "", fmt.Errorf("clicks must be 1 or 2")
			}
		}
		b, err := json.Marshal(struct {
			Snapshot string  `json:"snapshot"`
			Action   string  `json:"action"`
			RatioX   float64 `json:"ratio_x"`
			RatioY   float64 `json:"ratio_y"`
			Button   string  `json:"button"`
			Clicks   int     `json:"clicks"`
		}{Snapshot: snapshot, Action: action, RatioX: rx, RatioY: ry, Button: button, Clicks: clicks})
		return string(b), err

	case "scroll":
		if ref != "" || args.Value != nil || args.Key != nil || args.Button != nil || args.Clicks != nil {
			return "", fmt.Errorf("ref, value, key, button, and clicks are forbidden when action is scroll")
		}
		rx, err := validateUnitRatio("ratio_x", args.RatioX)
		if err != nil {
			return "", err
		}
		ry, err := validateUnitRatio("ratio_y", args.RatioY)
		if err != nil {
			return "", err
		}
		dx, dy := 0, 0
		if args.DeltaX != nil {
			dx = *args.DeltaX
		}
		if args.DeltaY != nil {
			dy = *args.DeltaY
		}
		if dx == 0 && dy == 0 {
			return "", fmt.Errorf("delta_x or delta_y must be non-zero when action is scroll")
		}
		if dx < -2000 || dx > 2000 || dy < -2000 || dy > 2000 {
			return "", fmt.Errorf("scroll delta must be within [-2000, 2000]")
		}
		b, err := json.Marshal(struct {
			Snapshot string  `json:"snapshot"`
			Action   string  `json:"action"`
			RatioX   float64 `json:"ratio_x"`
			RatioY   float64 `json:"ratio_y"`
			DeltaX   int     `json:"delta_x"`
			DeltaY   int     `json:"delta_y"`
		}{Snapshot: snapshot, Action: action, RatioX: rx, RatioY: ry, DeltaX: dx, DeltaY: dy})
		return string(b), err

	case "type":
		if ref != "" || args.Key != nil || args.Button != nil || args.Clicks != nil || args.DeltaX != nil || args.DeltaY != nil {
			return "", fmt.Errorf("ref, key, button, clicks, and delta fields are forbidden when action is type")
		}
		if args.Value == nil || *args.Value == "" {
			return "", fmt.Errorf("non-empty value is required when action is type")
		}
		if len([]rune(*args.Value)) > 2000 {
			return "", fmt.Errorf("type value exceeds 2000 characters limit")
		}
		if (args.RatioX == nil) != (args.RatioY == nil) {
			return "", fmt.Errorf("ratio_x and ratio_y must both be provided or both omitted when action is type")
		}
		out := struct {
			Snapshot string   `json:"snapshot"`
			Action   string   `json:"action"`
			Value    string   `json:"value"`
			RatioX   *float64 `json:"ratio_x,omitempty"`
			RatioY   *float64 `json:"ratio_y,omitempty"`
		}{Snapshot: snapshot, Action: action, Value: *args.Value}
		if args.RatioX != nil && args.RatioY != nil {
			rx, err := validateUnitRatio("ratio_x", args.RatioX)
			if err != nil {
				return "", err
			}
			ry, err := validateUnitRatio("ratio_y", args.RatioY)
			if err != nil {
				return "", err
			}
			out.RatioX = &rx
			out.RatioY = &ry
		}
		b, err := json.Marshal(out)
		return string(b), err

	case "key":
		if ref != "" || args.Value != nil || args.RatioX != nil || args.RatioY != nil || args.Button != nil || args.Clicks != nil || args.DeltaX != nil || args.DeltaY != nil {
			return "", fmt.Errorf("only snapshot, action, and key are allowed when action is key")
		}
		if args.Key == nil {
			return "", fmt.Errorf("key is required when action is key")
		}
		keyNorm := strings.ToLower(strings.TrimSpace(*args.Key))
		if _, ok := allowedComputerKeys[keyNorm]; !ok {
			return "", fmt.Errorf("unsupported or forbidden key %q", *args.Key)
		}
		b, err := json.Marshal(struct {
			Snapshot string `json:"snapshot"`
			Action   string `json:"action"`
			Key      string `json:"key"`
		}{Snapshot: snapshot, Action: action, Key: keyNorm})
		return string(b), err

	default:
		return "", fmt.Errorf("action must be one of \"press\", \"set_value\", \"click\", \"type\", \"key\", or \"scroll\"")
	}
}

var computerToolDefs = []contracts.MCPToolDefinition{
	{
		Name:             "verdor_computer_status",
		Description:      "Query Computer Use availability, authorized apps, and current bound desktop window status for this session.",
		InputSchemaJSON:  `{"type":"object","properties":{},"additionalProperties":false}`,
		Source:           "builtin",
		RequiresApproval: false,
	},
	{
		Name:             "verdor_computer_list_windows",
		Description:      "List currently open, eligible desktop application windows on the local machine (including target_id, app_id, app_name, window_title, and whether the app is already authorized). Call this first to find a window before selecting it.",
		InputSchemaJSON:  `{"type":"object","properties":{},"additionalProperties":false}`,
		Source:           "builtin",
		RequiresApproval: false,
	},
	{
		Name:             "verdor_computer_select_window",
		Description:      "Select and bind a desktop application window to observe and control. Pass target_id (from verdor_computer_list_windows) or app_id/app_name (with optional window_title). The first time an app is accessed, the user is prompted once to approve that app; subsequent uses of the same app proceed automatically without re-prompting.",
		InputSchemaJSON:  `{"type":"object","properties":{"target_id":{"type":"string"},"fingerprint":{"type":"string"},"app_id":{"type":"string"},"app_name":{"type":"string"},"window_title":{"type":"string"}},"additionalProperties":false}`,
		Source:           "builtin",
		RequiresApproval: false,
	},
	{
		Name:             "verdor_computer_open_app",
		Description:      "Launch an installed desktop application (or focus/bind it if already running) by app_name or app_id, then bind its window for Computer Use. The first time an app is launched/controlled, the user is prompted once to approve that app and the grant is remembered. Windows shortcuts may require administrator approval. On awaiting_elevation, wait for local confirmation or cancellation, then check status/list_windows. Never retry the launch automatically or interact with the prompt. elevated_target windows cannot be controlled.",
		InputSchemaJSON:  `{"type":"object","properties":{"app_name":{"type":"string"},"app_id":{"type":"string"},"elevation_notice_ack":{"type":"boolean","description":"Only after a requires_elevation preview and informing the user. Does not grant permission or answer Windows prompts."}},"additionalProperties":false}`,
		Source:           "builtin",
		RequiresApproval: false,
	},
	{
		Name:             "verdor_computer_observe",
		Description:      "Observe the currently selected desktop window's semantic accessibility tree and window dimensions, plus an optional single-window image (image: true) for visual inspection of any app including custom-rendered UIs.",
		InputSchemaJSON:  `{"type":"object","properties":{"image":{"type":"boolean","default":false}},"additionalProperties":false}`,
		Source:           "builtin",
		RequiresApproval: false,
	},
	{
		Name:             "verdor_computer_act",
		Description:      "Execute a single window-scoped action on the currently selected window using the latest observe snapshot. ALWAYS prefer non-intrusive semantic AX actions (press/set_value with ref) so the target window can be driven silently in the background without touching the user's mouse or focus. Only fall back to universal visual/keyboard actions (click/scroll with normalized window ratio_x/ratio_y in [0,1], type text with optional ratio_x/ratio_y, or key shortcut) for custom-rendered controls that expose no semantic ref.",
		InputSchemaJSON:  `{"type":"object","properties":{"snapshot":{"type":"string"},"action":{"type":"string","enum":["press","set_value","click","type","key","scroll"]},"ref":{"type":"string"},"value":{"type":"string"},"ratio_x":{"type":"number","minimum":0,"maximum":1},"ratio_y":{"type":"number","minimum":0,"maximum":1},"button":{"type":"string","enum":["left","right"]},"clicks":{"type":"integer","minimum":1,"maximum":2},"key":{"type":"string"},"delta_x":{"type":"integer","minimum":-2000,"maximum":2000},"delta_y":{"type":"integer","minimum":-2000,"maximum":2000}},"required":["snapshot","action"],"additionalProperties":false}`,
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
