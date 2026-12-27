package bamboo

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/plan"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	bambootool "github.com/bamboo-services/bamboo-agent/tool"
)

// ==============================
// 私有工作区只读工具与插件工具桥接
// ==============================

const (
	maxWorkspaceReadBytes = 128 << 10 // 128 KiB 单次文件读取保护上限
	maxWorkspaceListItems = 200
	updateStepsToolName   = "update_steps" // Bamboo 内置多态执行步骤进度工具名（design/0075）
)

func buildSessionTools(opts contracts.OpenSessionOptions) []bambootool.Tool {
	return buildSessionToolsWithPlan(opts, nil)
}

func buildSessionToolsWithPlan(opts contracts.OpenSessionOptions, onUpdateSteps func(plan.Snapshot)) []bambootool.Tool {
	tools := []bambootool.Tool{
		&updateStepsTool{onUpdate: onUpdateSteps},
	}

	rootDir := strings.TrimSpace(opts.EffectiveCWD)
	if rootDir == "" {
		rootDir = strings.TrimSpace(opts.WorkspaceRoot)
	}
	if rootDir != "" {
		if st, err := os.Stat(rootDir); err == nil && st.IsDir() {
			tools = append(tools,
				&workspaceListDirTool{rootDir: rootDir},
				&workspaceReadFileTool{rootDir: rootDir},
			)
		}
	}

	if opts.ProposeRepoRename != nil {
		tools = append(tools, &proposeRepoRenameTool{propose: opts.ProposeRepoRename})
	}

	if opts.ArtifactTools != nil {
		if defs, err := opts.ArtifactTools.ListTools(context.Background(), opts.SessionID); err == nil {
			for _, def := range defs {
				tools = append(tools, &artifactBridgeTool{
					def:       def,
					router:    opts.ArtifactTools,
					sessionID: opts.SessionID,
					readOnly:  isReadOnlyArtifactTool(def.Name),
				})
			}
		}
	}

	if opts.BrowserTools != nil {
		if defs, err := opts.BrowserTools.ListTools(context.Background(), opts.SessionID); err == nil {
			for _, def := range defs {
				tools = append(tools, &artifactBridgeTool{
					def:       def,
					router:    opts.BrowserTools,
					sessionID: opts.SessionID,
					readOnly:  isReadOnlyBrowserTool(def.Name),
				})
			}
		}
	}

	if opts.PluginRuntime != nil && len(opts.PluginTools) > 0 {
		for _, spec := range opts.PluginTools {
			tools = append(tools, &pluginBridgeTool{
				spec:          spec,
				runtime:       opts.PluginRuntime,
				sessionID:     opts.SessionID,
				workspaceRoot: rootDir,
			})
		}
	}

	return tools
}

// ==============================
// 逐轮受限 Computer Use Loopback 工具桥接（C2/C5）
// ==============================

const computerToolPrefix = "verdor_computer_"

type computerBridgeTool struct {
	name        string
	description string
	schema      bambootool.InputSchema
	concurrency bool
	endpointURL string
	token       string
	httpClient  *http.Client
}

func buildComputerTurnTools(auth *contracts.ComputerTurnCredential) []bambootool.Tool {
	if auth == nil || strings.TrimSpace(auth.Token) == "" || strings.TrimSpace(auth.EndpointURL) == "" {
		return nil
	}
	// 显式锁定 Proxy: nil 确保本机回环 Computer Use 工具通信永久免疫宿主机代理环境变量（design/0089 §4.1）。
	client := &http.Client{
		Transport: &http.Transport{Proxy: nil},
	}
	endpoint := strings.TrimSpace(auth.EndpointURL)
	token := auth.Token

	return []bambootool.Tool{
		&computerBridgeTool{
			name:        "verdor_computer_status",
			description: "查询本机桌面控制可用性、已授权软件及当前绑定窗口状态",
			schema: bambootool.InputSchema{
				Type: "object",
			},
			concurrency: true,
			endpointURL: endpoint,
			token:       token,
			httpClient:  client,
		},
		&computerBridgeTool{
			name:        "verdor_computer_list_windows",
			description: "列举当前本机可操作的已打开应用窗口列表（含 target_id、app_id、app_name、window_title 及是否已首次授权）",
			schema: bambootool.InputSchema{
				Type: "object",
			},
			concurrency: true,
			endpointURL: endpoint,
			token:       token,
			httpClient:  client,
		},
		&computerBridgeTool{
			name:        "verdor_computer_select_window",
			description: "按 target_id 或 app_id/app_name 选择并绑定一个已打开的桌面窗口；某软件首次被选中时会自动向用户请求一次授权，后续免询问",
			schema: bambootool.InputSchema{
				Type: "object",
				Properties: map[string]bambootool.PropertyDef{
					"target_id":    {Type: "string", Description: "verdor_computer_list_windows 返回的窗口 target_id"},
					"fingerprint":  {Type: "string", Description: "可选窗口指纹标识"},
					"app_id":       {Type: "string", Description: "可选规范化应用标识"},
					"app_name":     {Type: "string", Description: "可选应用显示名称"},
					"window_title": {Type: "string", Description: "可选窗口标题关键字"},
				},
			},
			concurrency: false,
			endpointURL: endpoint,
			token:       token,
			httpClient:  client,
		},
		&computerBridgeTool{
			name:        "verdor_computer_open_app",
			description: "按应用名或 app_id 启动本机已安装的桌面软件（若已打开则直接绑定）；首次启动/操作该软件时会向用户请求一次授权，后续免询问",
			schema: bambootool.InputSchema{
				Type: "object",
				Properties: map[string]bambootool.PropertyDef{
					"app_name": {Type: "string", Description: "应用显示名称（如 Obsidian、Notes、Calculator）"},
					"app_id":   {Type: "string", Description: "可选应用标识（如 md.obsidian）"},
				},
			},
			concurrency: false,
			endpointURL: endpoint,
			token:       token,
			httpClient:  client,
		},
		&computerBridgeTool{
			name:        "verdor_computer_observe",
			description: "读取当前已绑定桌面窗口的语义无障碍树快照（Bamboo 文本模式固定禁用截图传输）",
			schema: bambootool.InputSchema{
				Type: "object",
				Properties: map[string]bambootool.PropertyDef{
					"image": {
						Type:        "boolean",
						Description: "Bamboo 纯文本上下文固定强制禁用图像回传（保留兼容性参数）",
					},
				},
			},
			concurrency: false,
			endpointURL: endpoint,
			token:       token,
			httpClient:  client,
		},
		&computerBridgeTool{
			name:        "verdor_computer_act",
			description: "基于最新一次 observe 快照对授权单窗执行单个动作（语义 press/set_value，或通用单窗 click/type/key/scroll）",
			schema: bambootool.InputSchema{
				Type: "object",
				Properties: map[string]bambootool.PropertyDef{
					"snapshot": {Type: "string", Description: "最近一次 observe 返回的快照标识"},
					"action":   {Type: "string", Description: "动作类型：press、set_value、click、type、key 或 scroll"},
					"ref":      {Type: "string", Description: "语义动作（press/set_value）目标控件引用标识"},
					"value":    {Type: "string", Description: "set_value 或 type 时必填的目标文本值"},
					"ratio_x":  {Type: "number", Description: "单窗归一化横坐标 [0, 1]（click/scroll 必填，type 可选先聚焦点击）"},
					"ratio_y":  {Type: "number", Description: "单窗归一化纵坐标 [0, 1]（click/scroll 必填，type 可选先聚焦点击）"},
					"button":   {Type: "string", Description: "click 按钮类型：left（默认）或 right"},
					"clicks":   {Type: "integer", Description: "click 点击次数：1（默认）或 2（双击）"},
					"key":      {Type: "string", Description: "key 动作的受控按键或快捷键名（如 enter、escape、cmd+f）"},
					"delta_x":  {Type: "integer", Description: "scroll 水平像素增量 [-2000, 2000]"},
					"delta_y":  {Type: "integer", Description: "scroll 垂直像素增量 [-2000, 2000]"},
				},
				Required: []string{"snapshot", "action"},
			},
			concurrency: false,
			endpointURL: endpoint,
			token:       token,
			httpClient:  client,
		},
		&computerBridgeTool{
			name:        "verdor_computer_release",
			description: "主动释放本轮单窗口桌面控制租约",
			schema: bambootool.InputSchema{
				Type: "object",
			},
			concurrency: false,
			endpointURL: endpoint,
			token:       token,
			httpClient:  client,
		},
	}
}

func (t *computerBridgeTool) IsConcurrencySafe() bool { return t.concurrency }

func (t *computerBridgeTool) Info() bambootool.ToolInfo {
	return bambootool.ToolInfo{
		Name:               t.name,
		Description:        t.description,
		Parameters:         t.schema,
		MaxResultSizeChars: 32000,
	}
}

func (t *computerBridgeTool) Execute(ctx context.Context, input json.RawMessage) (*bambootool.ToolResult, error) {
	if strings.TrimSpace(t.endpointURL) == "" || t.token == "" || t.httpClient == nil {
		return &bambootool.ToolResult{Content: "computer turn credentials unavailable", IsError: true}, nil
	}

	rawArgs := strings.TrimSpace(string(input))
	if rawArgs == "" || rawArgs == "null" {
		rawArgs = "{}"
	}
	// C5 硬门禁：bamboo-agent v0.0.2 ToolResult 仅为纯文本，无法隔离原始图片字节，
	// 因此调用 verdor_computer_observe 时必须强制降级 image=false，绝不将图片拉入 Bamboo 文本历史。
	if t.name == "verdor_computer_observe" {
		var obj map[string]any
		if json.Unmarshal([]byte(rawArgs), &obj) == nil && obj != nil {
			if _, hasImage := obj["image"]; hasImage {
				obj["image"] = false
				if b, err := json.Marshal(obj); err == nil {
					rawArgs = string(b)
				}
			}
		}
	}

	var argsRaw json.RawMessage = json.RawMessage("{}")
	if json.Valid([]byte(rawArgs)) {
		argsRaw = json.RawMessage(rawArgs)
	}

	reqBody, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      t.name,
			"arguments": argsRaw,
		},
	})
	if err != nil {
		return &bambootool.ToolResult{Content: sanitizeComputerToolError(err.Error(), t.token), IsError: true}, nil
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, t.endpointURL, bytes.NewReader(reqBody))
	if err != nil {
		return &bambootool.ToolResult{Content: sanitizeComputerToolError(err.Error(), t.token), IsError: true}, nil
	}
	req.Header.Set("Authorization", "Bearer "+t.token)
	req.Header.Set("Content-Type", "application/json")

	resp, err := t.httpClient.Do(req)
	if err != nil {
		return &bambootool.ToolResult{Content: sanitizeComputerToolError(err.Error(), t.token), IsError: true}, nil
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return &bambootool.ToolResult{
			Content: fmt.Sprintf("computer tool %s unauthorized or rejected (http %d)", t.name, resp.StatusCode),
			IsError: true,
		}, nil
	}

	bodyBytes, err := io.ReadAll(io.LimitReader(resp.Body, 2*1024*1024))
	if err != nil {
		return &bambootool.ToolResult{Content: sanitizeComputerToolError(err.Error(), t.token), IsError: true}, nil
	}

	var rpcResp struct {
		Result *struct {
			Content []struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"content"`
			IsError bool `json:"isError"`
		} `json:"result"`
		Error *struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(bodyBytes, &rpcResp); err != nil {
		return &bambootool.ToolResult{Content: "invalid computer mcp bridge response", IsError: true}, nil
	}
	if rpcResp.Error != nil {
		return &bambootool.ToolResult{
			Content: sanitizeComputerToolError(rpcResp.Error.Message, t.token),
			IsError: true,
		}, nil
	}
	if rpcResp.Result == nil {
		return &bambootool.ToolResult{Content: "empty computer mcp bridge result", IsError: true}, nil
	}

	var texts []string
	for _, blk := range rpcResp.Result.Content {
		if blk.Type == "text" && blk.Text != "" {
			texts = append(texts, blk.Text)
		}
	}
	outText := strings.Join(texts, "\n")
	if outText == "" {
		outText = "{}"
	}
	return &bambootool.ToolResult{
		Content: sanitizeComputerToolError(outText, t.token),
		IsError: rpcResp.Result.IsError,
	}, nil
}

func sanitizeComputerToolError(msg, secretToken string) string {
	if secretToken == "" || msg == "" {
		return msg
	}
	return strings.ReplaceAll(msg, secretToken, "[REDACTED]")
}

// workspaceListDirTool 使用 Go 1.24+ os.OpenRoot 安全列举工作区目录，严防路径与软链逃逸。
type workspaceListDirTool struct {
	rootDir string
}

func (t *workspaceListDirTool) IsConcurrencySafe() bool { return true }

func (t *workspaceListDirTool) Info() bambootool.ToolInfo {
	return bambootool.ToolInfo{
		Name:        "list_workspace_dir",
		Description: "列举当前工作区或挂载项目中的目录条目（只读，受工作区根目录安全边界保护）",
		Parameters: bambootool.InputSchema{
			Type: "object",
			Properties: map[string]bambootool.PropertyDef{
				"path": {
					Type:        "string",
					Description: "相对工作区根目录的子路径，留空表示根目录",
				},
			},
		},
		MaxResultSizeChars: 16000,
	}
}

func (t *workspaceListDirTool) Execute(_ context.Context, input json.RawMessage) (*bambootool.ToolResult, error) {
	var args struct {
		Path string `json:"path"`
	}
	if len(input) > 0 {
		_ = json.Unmarshal(input, &args)
	}

	rel := sanitizeRelativePath(args.Path)
	root, err := os.OpenRoot(t.rootDir)
	if err != nil {
		return &bambootool.ToolResult{Content: fmt.Sprintf("open workspace root failed: %v", err), IsError: true}, nil
	}
	defer func() { _ = root.Close() }()

	f, err := root.Open(rel)
	if err != nil {
		return &bambootool.ToolResult{Content: fmt.Sprintf("open dir %q failed: %v", rel, err), IsError: true}, nil
	}
	defer func() { _ = f.Close() }()

	entries, err := f.ReadDir(maxWorkspaceListItems + 1)
	if err != nil {
		return &bambootool.ToolResult{Content: fmt.Sprintf("read dir %q failed: %v", rel, err), IsError: true}, nil
	}

	sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })
	var b strings.Builder
	truncated := false
	for idx, entry := range entries {
		if idx >= maxWorkspaceListItems {
			truncated = true
			break
		}
		if entry.IsDir() {
			b.WriteString(entry.Name() + "/\n")
		} else {
			b.WriteString(entry.Name() + "\n")
		}
	}
	if truncated {
		b.WriteString("...[truncated]\n")
	}
	return &bambootool.ToolResult{Content: b.String()}, nil
}

// workspaceReadFileTool 使用 os.OpenRoot 安全读取工作区文本文件（最大 128 KiB）。
type workspaceReadFileTool struct {
	rootDir string
}

func (t *workspaceReadFileTool) IsConcurrencySafe() bool { return true }

func (t *workspaceReadFileTool) Info() bambootool.ToolInfo {
	return bambootool.ToolInfo{
		Name:        "read_workspace_file",
		Description: "只读读取当前工作区中的文件内容（受工作区根目录防逃逸保护，单次上限 128 KiB）",
		Parameters: bambootool.InputSchema{
			Type: "object",
			Properties: map[string]bambootool.PropertyDef{
				"path": {
					Type:        "string",
					Description: "相对工作区根目录的文件路径",
				},
			},
			Required: []string{"path"},
		},
		MaxResultSizeChars: 32000,
	}
}

func (t *workspaceReadFileTool) Execute(_ context.Context, input json.RawMessage) (*bambootool.ToolResult, error) {
	var args struct {
		Path string `json:"path"`
	}
	if err := json.Unmarshal(input, &args); err != nil {
		return &bambootool.ToolResult{Content: fmt.Sprintf("invalid input: %v", err), IsError: true}, nil
	}
	rel := sanitizeRelativePath(args.Path)
	if rel == "." {
		return &bambootool.ToolResult{Content: "path is required", IsError: true}, nil
	}

	root, err := os.OpenRoot(t.rootDir)
	if err != nil {
		return &bambootool.ToolResult{Content: fmt.Sprintf("open workspace root failed: %v", err), IsError: true}, nil
	}
	defer func() { _ = root.Close() }()

	f, err := root.Open(rel)
	if err != nil {
		return &bambootool.ToolResult{Content: fmt.Sprintf("open file %q failed: %v", rel, err), IsError: true}, nil
	}
	defer func() { _ = f.Close() }()

	data, truncated, err := utility.ReadLimited(f, maxWorkspaceReadBytes)
	if err != nil {
		return &bambootool.ToolResult{Content: fmt.Sprintf("read file %q failed: %v", rel, err), IsError: true}, nil
	}
	out := string(data)
	if truncated {
		out += "\n...[truncated]"
	}
	return &bambootool.ToolResult{Content: out}, nil
}

// pluginBridgeTool 将 Verdor 已授权插件工具适配为 bamboo-agent Tool 接口。
type pluginBridgeTool struct {
	spec          contracts.PluginToolSpec
	runtime       contracts.PluginToolRuntime
	sessionID     string
	workspaceRoot string
}

func (t *pluginBridgeTool) Info() bambootool.ToolInfo {
	schema := bambootool.InputSchema{Type: "object"}
	if strings.TrimSpace(t.spec.InputSchemaJSON) != "" {
		_ = json.Unmarshal([]byte(t.spec.InputSchemaJSON), &schema)
		if schema.Type == "" {
			schema.Type = "object"
		}
	}
	name := strings.TrimSpace(t.spec.QualifiedName)
	if name == "" {
		name = t.spec.ToolName
	}
	return bambootool.ToolInfo{
		Name:        name,
		Description: t.spec.Description,
		Parameters:  schema,
	}
}

func (t *pluginBridgeTool) Execute(ctx context.Context, input json.RawMessage) (*bambootool.ToolResult, error) {
	if t.runtime == nil {
		return &bambootool.ToolResult{Content: "plugin runtime unavailable", IsError: true}, nil
	}
	qualified := strings.TrimSpace(t.spec.QualifiedName)
	if qualified == "" {
		qualified = t.spec.ToolName
	}
	output, err := t.runtime.ExecuteAITool(ctx, t.workspaceRoot, t.sessionID, qualified, string(input))
	if err != nil {
		return &bambootool.ToolResult{Content: err.Error(), IsError: true}, nil
	}
	return &bambootool.ToolResult{
		Content: output,
		IsError: false,
	}, nil
}

// ==============================
// 产物与统一评论 13 工具进程内桥接（design/0071 §3.3）
// ==============================

const (
	artifactToolPrefix = "verdor_artifact_"
	commentToolPrefix  = "verdor_comment_"
	browserToolPrefix  = "verdor_browser_"
)

// artifactBridgeTool 将 [contracts.MCPToolRouter] 暴露的 13 项产物与评论工具直接桥接为
// 内生 Bamboo [bambootool.Tool]，只读工具声明并发安全，写工具按序串行执行。
type artifactBridgeTool struct {
	def       contracts.MCPToolDefinition
	router    contracts.MCPToolRouter
	sessionID string
	readOnly  bool
}

var (
	_ bambootool.Tool                = (*artifactBridgeTool)(nil)
	_ bambootool.ConcurrencySafeTool = (*artifactBridgeTool)(nil)
)

func isReadOnlyArtifactTool(name string) bool {
	switch strings.TrimSpace(name) {
	case "verdor_artifact_list",
		"verdor_artifact_read",
		"verdor_artifact_versions",
		"verdor_artifact_list_types",
		"verdor_artifact_read_type",
		"verdor_comment_read":
		return true
	default:
		return false
	}
}

func isReadOnlyBrowserTool(name string) bool {
	switch strings.TrimSpace(name) {
	case "verdor_browser_list_tabs",
		"verdor_browser_console",
		"verdor_browser_network":
		return true
	default:
		return false
	}
}

func (t *artifactBridgeTool) IsConcurrencySafe(_ json.RawMessage) bool {
	return t.readOnly
}

func (t *artifactBridgeTool) Info() bambootool.ToolInfo {
	schema := bambootool.InputSchema{Type: "object"}
	if strings.TrimSpace(t.def.InputSchemaJSON) != "" {
		_ = json.Unmarshal([]byte(t.def.InputSchemaJSON), &schema)
		if schema.Type == "" {
			schema.Type = "object"
		}
	}
	return bambootool.ToolInfo{
		Name:               t.def.Name,
		Description:        t.def.Description,
		Parameters:         schema,
		MaxResultSizeChars: 120000,
	}
}

func (t *artifactBridgeTool) Execute(ctx context.Context, input json.RawMessage) (*bambootool.ToolResult, error) {
	if t.router == nil {
		return &bambootool.ToolResult{Content: "artifact tool router unavailable", IsError: true}, nil
	}
	argsJSON := strings.TrimSpace(string(input))
	if argsJSON == "" || argsJSON == "null" {
		argsJSON = "{}"
	}
	res, err := t.router.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     t.sessionID,
		ToolName:      t.def.Name,
		ArgumentsJSON: argsJSON,
	})
	if err != nil {
		msg := strings.TrimSpace(res.Content)
		if msg == "" {
			msg = err.Error()
		}
		return &bambootool.ToolResult{Content: msg, IsError: true}, nil
	}
	return &bambootool.ToolResult{
		Content: res.Content,
		IsError: res.IsError,
	}, nil
}

// ==============================
// 内置五态步骤进度工具（design/0075）
// ==============================

// updateStepsTool 为内生 Bamboo 提供并发安全、免人工审批的五态执行步骤进度工具（design/0075）。
// 工具实现 [bambootool.ConcurrencySafeTool] 以确保在 PermissionModePlan 下自动放行，
// 并在 default / accept-edits / yolo 模式下由会话 PermissionHandler 显式免审批放行。
type updateStepsTool struct {
	onUpdate func(plan.Snapshot)
}

var (
	_ bambootool.Tool                = (*updateStepsTool)(nil)
	_ bambootool.ConcurrencySafeTool = (*updateStepsTool)(nil)
)

func (t *updateStepsTool) IsConcurrencySafe(_ json.RawMessage) bool { return true }

func (t *updateStepsTool) Info() bambootool.ToolInfo {
	return bambootool.ToolInfo{
		Name:        updateStepsToolName,
		Description: "更新当前任务的执行步骤进度清单（全量替换；传入空数组 steps: [] 可清空当前计划）",
		Parameters: bambootool.InputSchema{
			Type: "object",
			Properties: map[string]bambootool.PropertyDef{
				"explanation": {
					Type:        "string",
					Description: "可选：简短说明本次步骤变更原因",
				},
				"steps": {
					Type:        "array",
					Description: `完整有序步骤数组，每项为对象格式 {"title": "步骤标题", "status": "pending|in_progress|done|skipped|failed"}，支持可选字段 active_label、description、blocked_by`,
					Items: &bambootool.PropertyDef{
						Type:        "object",
						Description: `单个步骤对象，格式：{"title": "步骤标题", "status": "pending|in_progress|done|skipped|failed"}；可选字段：active_label（进行中动名词文案）、description（步骤详细说明）、blocked_by（前置依赖步骤 ID 字符串数组）`,
					},
				},
			},
			Required: []string{"steps"},
		},
		MaxResultSizeChars: 4000,
	}
}

func (t *updateStepsTool) Execute(_ context.Context, input json.RawMessage) (*bambootool.ToolResult, error) {
	nowMs := time.Now().UnixMilli()
	snap, ok := plan.ParseToolPlan("", "", updateStepsToolName, input, nil, nowMs)
	if !ok {
		return &bambootool.ToolResult{
			Content: `invalid update_steps input: expected JSON object {"steps": [{"title": "...", "status": "pending|in_progress|done|skipped|failed"}]}`,
			IsError: true,
		}, nil
	}
	snap.Source = plan.SourceProtocolNative
	if t.onUpdate != nil {
		t.onUpdate(snap)
	}
	return &bambootool.ToolResult{Content: "OK"}, nil
}

func sanitizeRelativePath(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == "." || trimmed == "/" {
		return "."
	}
	cleaned := filepath.Clean(trimmed)
	cleaned = strings.TrimPrefix(cleaned, string(filepath.Separator))
	if cleaned == "" || cleaned == "." {
		return "."
	}
	return cleaned
}
