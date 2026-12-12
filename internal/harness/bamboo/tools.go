package bamboo

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	bambootool "github.com/bamboo-services/bamboo-agent/tool"
)

// ==============================
// 私有工作区只读工具与插件工具桥接
// ==============================

const (
	maxWorkspaceReadBytes = 128 << 10 // 128 KiB 单次文件读取保护上限
	maxWorkspaceListItems = 200
)

func buildSessionTools(opts contracts.OpenSessionOptions) []bambootool.Tool {
	var tools []bambootool.Tool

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

	data, err := io.ReadAll(io.LimitReader(f, maxWorkspaceReadBytes+1))
	if err != nil {
		return &bambootool.ToolResult{Content: fmt.Sprintf("read file %q failed: %v", rel, err), IsError: true}, nil
	}
	truncated := len(data) > maxWorkspaceReadBytes
	if truncated {
		data = data[:maxWorkspaceReadBytes]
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
