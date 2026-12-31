package mcpbridge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// 编译期接口一致性断言。
var (
	_ contracts.MCPToolProvider       = (*QuickShellToolProvider)(nil)
	_ contracts.MCPToolExecutor       = (*QuickShellToolProvider)(nil)
	_ contracts.BuiltinToolEnumerator = (*QuickShellToolProvider)(nil)
)

// ==============================
// 导出快捷终端溯源 MCP 工具常量与提供者（design/0104）
// ==============================

// ToolNameReadShellOutput 是供全引擎穿透沙箱分段/grep 查阅本会话快捷终端洁净输出的只读内置工具名。
const ToolNameReadShellOutput = "verdor_read_shell_output"

const readShellOutputInputSchema = `{"type":"object","properties":{"task_id":{"type":"string","description":"Task ID of the quick shell command executed in the current session (for example bg_xxx)."},"start_line":{"type":"integer","minimum":1,"description":"Optional 1-based start line number (default 1)."},"line_count":{"type":"integer","minimum":1,"maximum":1000,"description":"Optional number of lines to return (default 200)."},"grep":{"type":"string","maxLength":256,"description":"Optional RE2 regex or literal substring filter (invalid regex falls back to literal substring match)."},"max_bytes":{"type":"integer","minimum":1024,"maximum":131072,"description":"Optional maximum bytes to return (default 32768, hard cap 131072)."}},"required":["task_id"],"additionalProperties":false}`

// QuickShellToolProvider 将 [contracts.QuickShellRunner] 暴露为只读内置 MCP 工具 `verdor_read_shell_output`。
//
// 安全边界：
//   - 构造支持 nil runner 以满足静态 64 项内置工具门禁枚举（P0-08）；
//   - 运行期严格以经 32B 会话 Bearer Token 鉴权解析的 req.SessionID 执行 EnforceSID=true 同会话强校验，
//     跨会话或未鉴权请求一律硬拒绝，绝不信任模型入参自报 session_id。
type QuickShellToolProvider struct {
	runner contracts.QuickShellRunner
}

// NewQuickShellToolProvider 构造快捷终端洁净输出只读溯源工具提供者（runner 可为 nil 以支持静态全量枚举）。
func NewQuickShellToolProvider(runner contracts.QuickShellRunner) *QuickShellToolProvider {
	return &QuickShellToolProvider{runner: runner}
}

// AllBuiltinToolDefinitions 返回快捷终端域全部 1 项第一方内置工具静态定义。
func (p *QuickShellToolProvider) AllBuiltinToolDefinitions() []contracts.MCPToolDefinition {
	defs, _ := p.ListTools(context.Background(), "")
	return defs
}

// ListTools 返回 `verdor_read_shell_output` 只读内置工具定义（顶层与子会话均可见，运行时按会话 Token 严格隔离）。
func (p *QuickShellToolProvider) ListTools(_ context.Context, _ string) ([]contracts.MCPToolDefinition, error) {
	return []contracts.MCPToolDefinition{
		{
			Name:             ToolNameReadShellOutput,
			Description:      "Read or grep clean UTF-8 output lines of a quick shell command executed in the current Verdor session (read-only, session-isolated, max 128 KiB per call).",
			InputSchemaJSON:  readShellOutputInputSchema,
			RequiresApproval: false,
			Source:           "builtin",
		},
	}, nil
}

// CallTool 执行 `verdor_read_shell_output` 只读分段或关键字检索。
func (p *QuickShellToolProvider) CallTool(ctx context.Context, req contracts.MCPToolCallRequest) (contracts.MCPToolCallResult, error) {
	if req.ToolName != ToolNameReadShellOutput {
		return contracts.MCPToolCallResult{}, fmt.Errorf("%w: unsupported quick shell tool %q", contracts.ErrNotFound, req.ToolName)
	}
	return p.handleReadShellOutput(ctx, req.SessionID, req.ArgumentsJSON)
}

// ==============================
// 私有入参解析与强类型投影构造
// ==============================

type readShellOutputArgs struct {
	TaskID    string `json:"task_id"`
	StartLine uint32 `json:"start_line,omitempty"`
	LineCount uint32 `json:"line_count,omitempty"`
	Grep      string `json:"grep,omitempty"`
	MaxBytes  uint32 `json:"max_bytes,omitempty"`
}

type readShellOutputPayload struct {
	TaskID                string `json:"task_id"`
	CommandSummary        string `json:"command_summary,omitempty"`
	StartLine             uint32 `json:"start_line"`
	EndLine               uint32 `json:"end_line"`
	TotalLines            uint32 `json:"total_lines"`
	TotalBytes            uint64 `json:"total_bytes"`
	Truncated             bool   `json:"truncated"`
	RawLogRolled          bool   `json:"raw_log_rolled,omitempty"`
	BinaryOmitted         bool   `json:"binary_omitted,omitempty"`
	TranscriptDisplayPath string `json:"transcript_display_path,omitempty"`
	Content               string `json:"content"`
}

func (p *QuickShellToolProvider) handleReadShellOutput(ctx context.Context, sessionID, argumentsJSON string) (contracts.MCPToolCallResult, error) {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return contracts.MCPToolCallResult{
			Content: "authenticated session_id is required",
			IsError: true,
		}, nil
	}
	if p == nil || p.runner == nil {
		return contracts.MCPToolCallResult{
			Content: "quick shell transcript reader is unavailable",
			IsError: true,
		}, nil
	}

	var args readShellOutputArgs
	if trimmed := strings.TrimSpace(argumentsJSON); trimmed != "" {
		if err := json.Unmarshal([]byte(trimmed), &args); err != nil {
			return contracts.MCPToolCallResult{
				Content: fmt.Sprintf("invalid arguments JSON: %v", err),
				IsError: true,
			}, nil
		}
	}
	args.TaskID = strings.TrimSpace(args.TaskID)
	if args.TaskID == "" {
		return contracts.MCPToolCallResult{
			Content: "invalid arguments: task_id is required",
			IsError: true,
		}, nil
	}

	page, err := p.runner.ReadQuickShellTranscript(ctx, contracts.QuickShellTranscriptQuery{
		SessionID:  sid,
		TaskID:     args.TaskID,
		StartLine:  args.StartLine,
		LineCount:  args.LineCount,
		Grep:       args.Grep,
		MaxBytes:   args.MaxBytes,
		EnforceSID: true,
	})
	if err != nil {
		phase := corev1.NativeToolPhase_NATIVE_TOOL_PHASE_FAILED
		if errors.Is(err, contracts.ErrPermissionDenied) {
			phase = corev1.NativeToolPhase_NATIVE_TOOL_PHASE_DENIED
		}
		return contracts.MCPToolCallResult{
			Content: err.Error(),
			IsError: true,
			NativeProjection: &corev1.ToolInvocationMeta{
				Origin:        corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_NATIVE,
				CanonicalName: ToolNameReadShellOutput,
				ServerId:      "verdor",
				NativeDomain:  corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_QUICK_SHELL,
				NativeAction:  "read_output",
				Phase:         phase,
				Detail: &corev1.ToolInvocationMeta_QuickShellRead{
					QuickShellRead: &corev1.QuickShellReadToolDetail{
						TaskId:    args.TaskID,
						StartLine: args.StartLine,
						GrepQuery: args.Grep,
					},
				},
			},
		}, nil
	}

	payload := readShellOutputPayload{
		TaskID:                page.TaskID,
		CommandSummary:        page.CommandSummary,
		StartLine:             page.StartLine,
		EndLine:               page.EndLine,
		TotalLines:            page.TotalLines,
		TotalBytes:            page.TotalBytes,
		Truncated:             page.Truncated,
		RawLogRolled:          page.RawLogRolled,
		BinaryOmitted:         page.BinaryOmitted,
		TranscriptDisplayPath: page.TranscriptDisplayPath,
		Content:               page.Content,
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return contracts.MCPToolCallResult{}, fmt.Errorf("marshal quick shell transcript payload: %w", err)
	}

	return contracts.MCPToolCallResult{
		Content: string(raw),
		IsError: false,
		NativeProjection: &corev1.ToolInvocationMeta{
			Origin:        corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_NATIVE,
			CanonicalName: ToolNameReadShellOutput,
			ServerId:      "verdor",
			NativeDomain:  corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_QUICK_SHELL,
			NativeAction:  "read_output",
			Phase:         corev1.NativeToolPhase_NATIVE_TOOL_PHASE_SUCCEEDED,
			Detail: &corev1.ToolInvocationMeta_QuickShellRead{
				QuickShellRead: &corev1.QuickShellReadToolDetail{
					TaskId:         page.TaskID,
					CommandSummary: page.CommandSummary,
					StartLine:      page.StartLine,
					EndLine:        page.EndLine,
					TotalLines:     page.TotalLines,
					GrepQuery:      args.Grep,
					ReturnedBytes:  uint32(len(page.Content)),
					Truncated:      page.Truncated,
				},
			},
		},
	}, nil
}
