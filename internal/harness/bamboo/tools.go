package bamboo

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/plan"
	"github.com/VerdorAI/VerdorDaemon/internal/nativetool"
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
	return buildSessionToolsWithTracker(opts, nil, nil)
}

func buildSessionToolsWithPlan(opts contracts.OpenSessionOptions, onUpdateSteps func(plan.Snapshot)) []bambootool.Tool {
	return buildSessionToolsWithTracker(opts, nil, onUpdateSteps)
}

func buildSessionToolsWithTracker(opts contracts.OpenSessionOptions, tracker *toolTrackingBambooClient, onUpdateSteps func(plan.Snapshot)) []bambootool.Tool {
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
		tools = append(tools, &proposeRepoRenameTool{
			propose: opts.ProposeRepoRename,
			tracker: tracker,
		})
	}

	if opts.SkillTools != nil {
		if defs, err := opts.SkillTools.ListTools(context.Background(), opts.SessionID); err == nil {
			for _, def := range defs {
				maxChars := 120000
				if def.Name == "verdor_read_skill" {
					// 覆盖 contracts.MaxSkillReadBytes (256 KiB) + JSON 封装开销（design/0095）。
					maxChars = 270000
				}
				tools = append(tools, &nativeBridgeTool{
					def:                def,
					router:             opts.SkillTools,
					sessionID:          opts.SessionID,
					readOnly:           nativetool.IsReadOnlyBuiltin(def.Name),
					maxResultSizeChars: maxChars,
					tracker:            tracker,
				})
			}
		}
	}

	if opts.ArtifactTools != nil {
		if defs, err := opts.ArtifactTools.ListTools(context.Background(), opts.SessionID); err == nil {
			for _, def := range defs {
				tools = append(tools, &nativeBridgeTool{
					def:       def,
					router:    opts.ArtifactTools,
					sessionID: opts.SessionID,
					readOnly:  nativetool.IsReadOnlyBuiltin(def.Name),
					tracker:   tracker,
				})
			}
		}
	}

	if opts.BrowserTools != nil {
		if defs, err := opts.BrowserTools.ListTools(context.Background(), opts.SessionID); err == nil {
			for _, def := range defs {
				tools = append(tools, &nativeBridgeTool{
					def:       def,
					router:    opts.BrowserTools,
					sessionID: opts.SessionID,
					readOnly:  nativetool.IsReadOnlyBuiltin(def.Name),
					tracker:   tracker,
				})
			}
		}
	}

	if opts.QuickShellTools != nil {
		if defs, err := opts.QuickShellTools.ListTools(context.Background(), opts.SessionID); err == nil {
			for _, def := range defs {
				tools = append(tools, &nativeBridgeTool{
					def:                def,
					router:             opts.QuickShellTools,
					sessionID:          opts.SessionID,
					readOnly:           nativetool.IsReadOnlyBuiltin(def.Name),
					maxResultSizeChars: 150000, // 覆盖 128 KiB 洁净日志 + JSON 封装开销（design/0104 P0-08）
					tracker:            tracker,
				})
			}
		}
	}

	var routedPluginTools map[string]struct{}
	if opts.PluginToolRouter != nil {
		if defs, err := opts.PluginToolRouter.ListTools(context.Background(), opts.SessionID); err == nil {
			routedPluginTools = make(map[string]struct{}, len(defs))
			for _, def := range defs {
				if !strings.HasPrefix(def.Name, "plugin__") {
					continue
				}
				routedPluginTools[def.Name] = struct{}{}
				tools = append(tools, &nativeBridgeTool{
					def:       def,
					router:    opts.PluginToolRouter,
					sessionID: opts.SessionID,
					readOnly:  false,
					tracker:   tracker,
				})
			}
		}
	}

	if opts.PluginRuntime != nil && len(opts.PluginTools) > 0 {
		for _, spec := range opts.PluginTools {
			qName := strings.TrimSpace(spec.QualifiedName)
			if qName == "" {
				qName = spec.ToolName
			}
			if _, routed := routedPluginTools[qName]; routed {
				continue
			}
			if routedPluginTools != nil && strings.HasPrefix(qName, "plugin__") {
				// 经 ScopedNativeRouter 成功加载插件工具后，plugin__* 统一经 nativeBridgeTool 复用真 L0 与富卡片观测（design/0097）。
				continue
			}
			tools = append(tools, &pluginBridgeTool{
				spec:          spec,
				runtime:       opts.PluginRuntime,
				sessionID:     opts.SessionID,
				workspaceRoot: rootDir,
				tracker:       tracker,
			})
		}
	}

	return tools
}

// ==============================
// 逐轮受限 Computer Use 进程内直通桥接（C2 内存实时验票 / C5 禁图，design/0093 §工作方式.7）
// ==============================

const computerToolPrefix = "verdor_computer_"

type computerBridgeTool struct {
	name        string
	description string
	schema      bambootool.InputSchema
	concurrency bool
	sessionID   string
	token       string
	tokenAuth   contracts.MCPTokenAuthenticator
	router      contracts.MCPToolRouter
	tracker     *toolTrackingBambooClient
}

var (
	_ bambootool.Tool                = (*computerBridgeTool)(nil)
	_ bambootool.ConcurrencySafeTool = (*computerBridgeTool)(nil)
)

func buildComputerTurnTools(opts contracts.OpenSessionOptions, auth *contracts.ComputerTurnCredential, tracker *toolTrackingBambooClient) []bambootool.Tool {
	if auth == nil || strings.TrimSpace(auth.Token) == "" {
		return nil
	}
	token := auth.Token
	sessionID := strings.TrimSpace(opts.SessionID)
	if sessionID == "" {
		sessionID = strings.TrimSpace(auth.Binding.SessionID)
	}
	makeTool := func(name, desc string, schema bambootool.InputSchema, concurrency bool) *computerBridgeTool {
		return &computerBridgeTool{
			name:        name,
			description: desc,
			schema:      schema,
			concurrency: concurrency,
			sessionID:   sessionID,
			token:       token,
			tokenAuth:   opts.ComputerTokenAuth,
			router:      opts.ComputerTools,
			tracker:     tracker,
		}
	}

	return []bambootool.Tool{
		makeTool(
			"verdor_computer_status",
			"查询本机桌面控制可用性、已授权软件及当前绑定窗口状态",
			bambootool.InputSchema{Type: "object"},
			true,
		),
		makeTool(
			"verdor_computer_list_windows",
			"列举当前本机可操作的已打开应用窗口列表（含 target_id、app_id、app_name、window_title 及是否已首次授权）",
			bambootool.InputSchema{Type: "object"},
			true,
		),
		makeTool(
			"verdor_computer_select_window",
			"按 target_id 或 app_id/app_name 选择并绑定一个已打开的桌面窗口；某软件首次被选中时会自动向用户请求一次授权，后续免询问",
			bambootool.InputSchema{
				Type: "object",
				Properties: map[string]bambootool.PropertyDef{
					"target_id":    {Type: "string", Description: "verdor_computer_list_windows 返回的窗口 target_id"},
					"fingerprint":  {Type: "string", Description: "可选窗口指纹标识"},
					"app_id":       {Type: "string", Description: "可选规范化应用标识"},
					"app_name":     {Type: "string", Description: "可选应用显示名称"},
					"window_title": {Type: "string", Description: "可选窗口标题关键字"},
				},
			},
			false,
		),
		makeTool(
			"verdor_computer_open_app",
			"按应用名或 app_id 启动本机已安装的桌面软件（若已打开则直接绑定）；首次启动/操作该软件时会向用户请求一次授权，后续免询问",
			bambootool.InputSchema{
				Type: "object",
				Properties: map[string]bambootool.PropertyDef{
					"app_name": {Type: "string", Description: "应用显示名称（如 Obsidian、Notes、Calculator）"},
					"app_id":   {Type: "string", Description: "可选应用标识（如 md.obsidian）"},
				},
			},
			false,
		),
		makeTool(
			"verdor_computer_observe",
			"读取当前已绑定桌面窗口的语义无障碍树快照（Bamboo 文本模式固定禁用截图传输）",
			bambootool.InputSchema{
				Type: "object",
				Properties: map[string]bambootool.PropertyDef{
					"image": {
						Type:        "boolean",
						Description: "Bamboo 纯文本上下文固定强制禁用图像回传（保留兼容性参数）",
					},
				},
			},
			false,
		),
		makeTool(
			"verdor_computer_act",
			"基于最新一次 observe 快照对授权单窗执行单个动作（语义 press/set_value，或通用单窗 click/type/key/scroll）",
			bambootool.InputSchema{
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
			false,
		),
		makeTool(
			"verdor_computer_release",
			"主动释放本轮单窗口桌面控制租约",
			bambootool.InputSchema{Type: "object"},
			false,
		),
	}
}

// IsConcurrencySafe 实现 [bambootool.ConcurrencySafeTool]，返回该 Computer Use 工具是否允许并发调度。
func (t *computerBridgeTool) IsConcurrencySafe(_ json.RawMessage) bool { return t.concurrency }

// Info 实现 [bambootool.Tool]，返回对应 Computer Use 桥接工具的元信息与参数 Schema。
func (t *computerBridgeTool) Info() bambootool.ToolInfo {
	return bambootool.ToolInfo{
		Name:               t.name,
		Description:        t.description,
		Parameters:         t.schema,
		MaxResultSizeChars: 32000,
	}
}

// Execute 实现 [bambootool.Tool]，校验逐轮 Computer 令牌并经统一路由器执行受控单窗动作。
func (t *computerBridgeTool) Execute(ctx context.Context, input json.RawMessage) (*bambootool.ToolResult, error) {
	// C2 硬门禁（fail-closed）：未注入逐轮令牌校验器或路由器时直接拒绝，绝不绕过吊销屏障。
	if strings.TrimSpace(t.token) == "" || t.tokenAuth == nil || t.router == nil {
		return &bambootool.ToolResult{Content: "computer turn credentials or authenticator unavailable", IsError: true}, nil
	}
	authCtx, ok := t.tokenAuth.AuthenticateContext(t.token)
	if !ok || authCtx.Scope != contracts.MCPTokenScopeComputerTurn || strings.TrimSpace(authCtx.SessionID) == "" {
		return &bambootool.ToolResult{
			Content: fmt.Sprintf("computer tool %s unauthorized or revoked", t.name),
			IsError: true,
		}, nil
	}
	if t.sessionID != "" && authCtx.SessionID != t.sessionID {
		return &bambootool.ToolResult{
			Content: fmt.Sprintf("computer tool %s session mismatch", t.name),
			IsError: true,
		}, nil
	}

	rawArgs := strings.TrimSpace(string(input))
	if rawArgs == "" || rawArgs == "null" {
		rawArgs = "{}"
	}
	toolCallID := t.tracker.PopToolCallID(t.name, rawArgs)

	// C5 硬门禁：bamboo-agent v0.0.2 ToolResult 仅为纯文本，无法隔离原始图片字节，
	// 因此调用 verdor_computer_observe 时必须强制覆写 image=false，绝不将图片拉入 Bamboo 文本历史。
	if t.name == "verdor_computer_observe" {
		var obj map[string]any
		if json.Unmarshal([]byte(rawArgs), &obj) == nil && obj != nil {
			obj["image"] = false
			if b, err := json.Marshal(obj); err == nil {
				rawArgs = string(b)
			}
		} else {
			rawArgs = `{"image":false}`
		}
	}

	callCtx := contracts.WithMCPCallAuth(ctx, authCtx)
	res, err := t.router.CallTool(callCtx, contracts.MCPToolCallRequest{
		SessionID:     authCtx.SessionID,
		ToolName:      t.name,
		ArgumentsJSON: rawArgs,
		Auth:          &authCtx,
		ToolCallID:    toolCallID,
	})
	if err != nil {
		msg := strings.TrimSpace(res.Content)
		if msg == "" {
			msg = err.Error()
		}
		return &bambootool.ToolResult{
			Content: sanitizeComputerToolError(msg, t.token),
			IsError: true,
		}, nil
	}

	outText := strings.TrimSpace(res.Content)
	if len(res.Contents) > 0 {
		var texts []string
		for _, blk := range res.Contents {
			if blk.Type == "text" && blk.Text != "" {
				texts = append(texts, blk.Text)
			}
		}
		if len(texts) > 0 {
			outText = strings.Join(texts, "\n")
		}
	}
	if outText == "" {
		outText = "{}"
	}
	return &bambootool.ToolResult{
		Content: sanitizeComputerToolError(outText, t.token),
		IsError: res.IsError,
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

// IsConcurrencySafe 实现 [bambootool.ConcurrencySafeTool]，只读目录列举可安全并发执行。
func (t *workspaceListDirTool) IsConcurrencySafe() bool { return true }

// Info 实现 [bambootool.Tool]，返回 `list_workspace_dir` 工具元信息与 Schema。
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

// Execute 实现 [bambootool.Tool]，在 os.OpenRoot 工作区边界内安全列举目标子目录。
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

// IsConcurrencySafe 实现 [bambootool.ConcurrencySafeTool]，只读文件读取可安全并发执行。
func (t *workspaceReadFileTool) IsConcurrencySafe() bool { return true }

// Info 实现 [bambootool.Tool]，返回 `read_workspace_file` 工具元信息与 Schema。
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

// Execute 实现 [bambootool.Tool]，在 os.OpenRoot 边界内只读读取上限 128 KiB 的工作区文件。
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
	tracker       *toolTrackingBambooClient
}

// Info 实现 [bambootool.Tool]，将已授权插件工具规格转换为 bamboo-agent 工具声明。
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

// Execute 实现 [bambootool.Tool]，委托插件运行时执行已授权的插件 AI 工具并返回文本结果。
func (t *pluginBridgeTool) Execute(ctx context.Context, input json.RawMessage) (*bambootool.ToolResult, error) {
	if t.runtime == nil {
		return &bambootool.ToolResult{Content: "plugin runtime unavailable", IsError: true}, nil
	}
	qualified := strings.TrimSpace(t.spec.QualifiedName)
	if qualified == "" {
		qualified = t.spec.ToolName
	}
	_ = t.tracker.PopToolCallID(qualified, string(input))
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
// 第一方内建工具（Artifact / Comment / Browser）统一受观测进程内桥接（design/0093 §工作方式.7）
// ==============================

// nativeBridgeTool 将经 ScopedNativeRouter 包装的统一 [contracts.MCPToolRouter] 暴露工具桥接为
// 内生 Bamboo [bambootool.Tool]，并在调用前原子弹出真 L0 ToolCallID 透传至 Router 观测旁路。
type nativeBridgeTool struct {
	def                contracts.MCPToolDefinition
	router             contracts.MCPToolRouter
	sessionID          string
	readOnly           bool
	maxResultSizeChars int
	tracker            *toolTrackingBambooClient
}

var (
	_ bambootool.Tool                = (*nativeBridgeTool)(nil)
	_ bambootool.ConcurrencySafeTool = (*nativeBridgeTool)(nil)
)

// IsConcurrencySafe 实现 [bambootool.ConcurrencySafeTool]，按工具目录只读标记决定并发安全性。
func (t *nativeBridgeTool) IsConcurrencySafe(_ json.RawMessage) bool {
	return t.readOnly
}

// Info 实现 [bambootool.Tool]，将第一方内建工具定义转换为 bamboo-agent 工具声明。
func (t *nativeBridgeTool) Info() bambootool.ToolInfo {
	schema := bambootool.InputSchema{Type: "object"}
	if strings.TrimSpace(t.def.InputSchemaJSON) != "" {
		_ = json.Unmarshal([]byte(t.def.InputSchemaJSON), &schema)
		if schema.Type == "" {
			schema.Type = "object"
		}
	}
	maxChars := t.maxResultSizeChars
	if maxChars <= 0 {
		maxChars = 120000
	}
	return bambootool.ToolInfo{
		Name:               t.def.Name,
		Description:        t.def.Description,
		Parameters:         schema,
		MaxResultSizeChars: maxChars,
	}
}

// Execute 实现 [bambootool.Tool]，弹出真实 L0 ToolCallID 并经 ScopedNativeRouter 执行第一方内建工具。
func (t *nativeBridgeTool) Execute(ctx context.Context, input json.RawMessage) (*bambootool.ToolResult, error) {
	if t.router == nil {
		return &bambootool.ToolResult{Content: "native tool router unavailable", IsError: true}, nil
	}
	argsJSON := strings.TrimSpace(string(input))
	if argsJSON == "" || argsJSON == "null" {
		argsJSON = "{}"
	}
	toolCallID := t.tracker.PopToolCallID(t.def.Name, argsJSON)
	res, err := t.router.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     t.sessionID,
		ToolName:      t.def.Name,
		ArgumentsJSON: argsJSON,
		ToolCallID:    toolCallID,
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

// IsConcurrencySafe 实现 [bambootool.ConcurrencySafeTool]，五态步骤进度更新并发安全且免审批。
func (t *updateStepsTool) IsConcurrencySafe(_ json.RawMessage) bool { return true }

// Info 实现 [bambootool.Tool]，返回 `update_steps` 内置步骤进度工具声明与参数 Schema。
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

// Execute 实现 [bambootool.Tool]，解析步骤清单为规范五态快照并以最高权威优先级提交回调。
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

func bambooToolsToInventory(tools []bambootool.Tool) []contracts.SessionToolInventoryItem {
	if len(tools) == 0 {
		return nil
	}
	out := make([]contracts.SessionToolInventoryItem, 0, len(tools))
	for _, t := range tools {
		if t == nil {
			continue
		}
		info := t.Info()
		schemaBytes, _ := json.Marshal(info.Parameters)
		schemaJSON := string(schemaBytes)
		if strings.TrimSpace(schemaJSON) == "" || schemaJSON == "null" {
			schemaJSON = `{"type":"object"}`
		}
		item := contracts.SessionToolInventoryItem{
			Name:            info.Name,
			SourceKind:      "builtin",
			SourceID:        "bamboo",
			Description:     info.Description,
			InputSchemaJSON: schemaJSON,
			AlwaysLoaded:    true,
		}
		if pb, ok := t.(*pluginBridgeTool); ok {
			item.SourceKind = "plugin"
			item.SourceID = strings.TrimSpace(pb.spec.PluginID)
			item.DisplayName = utility.FirstNonBlank(pb.spec.PluginDisplayName, pb.spec.PluginID)
		} else if nb, ok := t.(*nativeBridgeTool); ok && nb.def.Source == "plugin" {
			item.SourceKind = "plugin"
			item.SourceID = strings.TrimSpace(nb.def.SourceID)
			item.DisplayName = utility.FirstNonBlank(nb.def.DisplayName, nb.def.SourceID)
		}
		out = append(out, item)
	}
	return out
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
