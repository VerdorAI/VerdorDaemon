package mcpbridge

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// 编译期接口一致性断言。
var (
	_ contracts.MCPToolProvider       = (*SkillToolProvider)(nil)
	_ contracts.MCPToolExecutor       = (*SkillToolProvider)(nil)
	_ contracts.BuiltinToolEnumerator = (*SkillToolProvider)(nil)
)

// ==============================
// 内置 Skill MCP 工具常量与上下文解析器
// ==============================

// 内置 Skill 渐进披露 MCP 工具名称。
const (
	ToolNameListSkills = "verdor_list_skills"
	ToolNameReadSkill  = "verdor_read_skill"
)

const (
	listSkillsInputSchema = `{"type":"object","properties":{},"additionalProperties":false}`
	readSkillInputSchema  = `{"type":"object","properties":{"name":{"type":"string","description":"Name of an enabled skill for the current session."},"resourcePath":{"type":"string","description":"Optional relative file path within the skill directory (for example references/guide.md). Defaults to SKILL.md."}},"required":["name"],"additionalProperties":false}`
)

// SessionSkillContext 承载用于解析当前会话可用 Skill 集合的虚拟项目或工作区上下文。
type SessionSkillContext struct {
	ProjectID     string
	WorkspaceRoot string
}

// SessionContextResolver 按已鉴权的 sessionID 查询该会话绑定的虚拟项目 ID 与工作区根路径。
type SessionContextResolver func(ctx context.Context, sessionID string) (SessionSkillContext, error)

// ==============================
// SkillToolProvider 实现
// ==============================

// SkillToolProvider 将 [contracts.SkillRegistry] 适配为 `verdor-core` 内置 MCP 工具
// `verdor_list_skills` 与 `verdor_read_skill`。
// 所有调用严格以网关鉴权传入的 req.SessionID 作为唯一身份依据，绝不信任模型入参自报的 session_id。
type SkillToolProvider struct {
	registry            contracts.SkillRegistry
	resolver            SessionContextResolver
	suppressedEcoLookup func(ctx context.Context, sessionID string) string
}

// NewSkillToolProvider 构造内置 Skill 工具提供者与执行器。
// resolver 可为 nil，此时将回退使用 SkillRegistry 内部已缓存的会话上下文。
func NewSkillToolProvider(registry contracts.SkillRegistry, resolver SessionContextResolver) (*SkillToolProvider, error) {
	if registry == nil {
		return nil, fmt.Errorf("%w: skill registry cannot be nil", contracts.ErrInvalidArgument)
	}
	return &SkillToolProvider{
		registry: registry,
		resolver: resolver,
	}, nil
}

// SetSuppressedEcosystemLookup 注入可选的会话 passthrough 同生态抑制查询回调（当 registry 未实现
// [contracts.VisibleSessionSkillsLister] 时作为兜底过滤器，确保与 SkillsSummary 100% 一致，design/0095）。
func (p *SkillToolProvider) SetSuppressedEcosystemLookup(fn func(ctx context.Context, sessionID string) string) {
	if p == nil {
		return
	}
	p.suppressedEcoLookup = fn
}

// AllBuiltinToolDefinitions 返回全部 2 项第一方 Skill 内置工具静态全集。
func (p *SkillToolProvider) AllBuiltinToolDefinitions() []contracts.MCPToolDefinition {
	defs, _ := p.ListTools(context.Background(), "")
	return defs
}

// ListTools 返回 `verdor_list_skills` 与 `verdor_read_skill` 两个内置工具定义。
func (p *SkillToolProvider) ListTools(_ context.Context, _ string) ([]contracts.MCPToolDefinition, error) {
	return []contracts.MCPToolDefinition{
		{
			Name:             ToolNameListSkills,
			Description:      "List all enabled skills available in the current Verdor session (name, single-line description, scope, and whether references exist).",
			InputSchemaJSON:  listSkillsInputSchema,
			RequiresApproval: false,
			Source:           "builtin",
		},
		{
			Name:             ToolNameReadSkill,
			Description:      "Read SKILL.md or a relative file under references/ for an enabled skill in the current Verdor session (sandboxed with os.OpenRoot, max 256 KiB).",
			InputSchemaJSON:  readSkillInputSchema,
			RequiresApproval: false,
			Source:           "builtin",
		},
	}, nil
}

// CallTool 执行 `verdor_list_skills` 或 `verdor_read_skill`。
func (p *SkillToolProvider) CallTool(ctx context.Context, req contracts.MCPToolCallRequest) (contracts.MCPToolCallResult, error) {
	switch req.ToolName {
	case ToolNameListSkills:
		return p.handleListSkills(ctx, req.SessionID)
	case ToolNameReadSkill:
		return p.handleReadSkill(ctx, req.SessionID, req.ArgumentsJSON)
	default:
		return contracts.MCPToolCallResult{}, fmt.Errorf("%w: unsupported skill tool %q", contracts.ErrNotFound, req.ToolName)
	}
}

// ==============================
// 私有工具执行与载荷序列化
// ==============================

type listSkillsResponsePayload struct {
	Skills []listSkillItemPayload `json:"skills"`
}

type listSkillItemPayload struct {
	Name          string `json:"name"`
	Description   string `json:"description"`
	Scope         string `json:"scope"`
	HasReferences bool   `json:"hasReferences"`
}

type readSkillArgsPayload struct {
	Name         string `json:"name"`
	ResourcePath string `json:"resourcePath,omitempty"`
}

type readSkillResponsePayload struct {
	Name         string   `json:"name"`
	ResourcePath string   `json:"resourcePath"`
	Content      string   `json:"content"`
	Truncated    bool     `json:"truncated"`
	References   []string `json:"references,omitempty"`
}

func (p *SkillToolProvider) handleListSkills(ctx context.Context, sessionID string) (contracts.MCPToolCallResult, error) {
	var sctx SessionSkillContext
	if p.resolver != nil {
		resolvedCtx, err := p.resolver(ctx, sessionID)
		if err != nil {
			return contracts.MCPToolCallResult{
				Content: fmt.Sprintf("resolve session context failed: %v", err),
				IsError: true,
			}, nil
		}
		sctx = resolvedCtx
	}

	var (
		records []contracts.SkillRecord
		err     error
	)
	if lister, ok := p.registry.(contracts.VisibleSessionSkillsLister); ok && lister != nil {
		records, err = lister.ListVisibleSessionSkills(ctx, sessionID, sctx.ProjectID, sctx.WorkspaceRoot)
	} else {
		records, err = p.registry.ResolveSessionSkills(ctx, sessionID, sctx.ProjectID, sctx.WorkspaceRoot)
	}
	if err != nil {
		return contracts.MCPToolCallResult{
			Content: fmt.Sprintf("list skills failed: %v", err),
			IsError: true,
		}, nil
	}

	suppressedEco := ""
	if p.suppressedEcoLookup != nil {
		suppressedEco = strings.ToLower(strings.TrimSpace(p.suppressedEcoLookup(ctx, sessionID)))
	}

	items := make([]listSkillItemPayload, 0, len(records))
	for _, rec := range records {
		if !rec.Enabled {
			continue
		}
		if suppressedEco != "" && rec.ReadonlyExternal && strings.EqualFold(strings.TrimSpace(rec.OriginEcosystem), suppressedEco) {
			continue
		}
		items = append(items, listSkillItemPayload{
			Name:          rec.Name,
			Description:   rec.Description,
			Scope:         rec.Scope,
			HasReferences: rec.HasReferences,
		})
	}

	raw, err := json.Marshal(listSkillsResponsePayload{Skills: items})
	if err != nil {
		return contracts.MCPToolCallResult{}, fmt.Errorf("marshal list skills result: %w", err)
	}
	return contracts.MCPToolCallResult{
		Content: string(raw),
		IsError: false,
		NativeProjection: &corev1.ToolInvocationMeta{
			Origin:        corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_NATIVE,
			CanonicalName: ToolNameListSkills,
			ServerId:      "verdor",
			NativeDomain:  corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_SKILL,
			NativeAction:  "list",
			Phase:         corev1.NativeToolPhase_NATIVE_TOOL_PHASE_SUCCEEDED,
			Detail: &corev1.ToolInvocationMeta_Skill{
				Skill: &corev1.SkillToolDetail{
					Action:       "list",
					SkillCount:   uint32(len(items)),
					ContentBytes: uint64(len(raw)),
				},
			},
		},
	}, nil
}

func (p *SkillToolProvider) handleReadSkill(ctx context.Context, sessionID, argumentsJSON string) (contracts.MCPToolCallResult, error) {
	var args readSkillArgsPayload
	trimmed := strings.TrimSpace(argumentsJSON)
	if trimmed != "" {
		if err := json.Unmarshal([]byte(trimmed), &args); err != nil {
			return contracts.MCPToolCallResult{
				Content: fmt.Sprintf("invalid arguments JSON: %v", err),
				IsError: true,
			}, nil
		}
	}
	args.Name = strings.TrimSpace(args.Name)
	if args.Name == "" {
		return contracts.MCPToolCallResult{
			Content: "invalid arguments: name is required",
			IsError: true,
		}, nil
	}

	res, err := p.registry.ReadSkill(ctx, sessionID, args.Name, args.ResourcePath)
	if err != nil {
		return contracts.MCPToolCallResult{
			Content: err.Error(),
			IsError: true,
		}, nil
	}

	raw, err := json.Marshal(readSkillResponsePayload{
		Name:         res.Name,
		ResourcePath: res.ResourcePath,
		Content:      res.Content,
		Truncated:    res.Truncated,
		References:   res.References,
	})
	if err != nil {
		return contracts.MCPToolCallResult{}, fmt.Errorf("marshal read skill result: %w", err)
	}
	return contracts.MCPToolCallResult{
		Content: string(raw),
		IsError: false,
		NativeProjection: &corev1.ToolInvocationMeta{
			Origin:        corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_NATIVE,
			CanonicalName: ToolNameReadSkill,
			ServerId:      "verdor",
			NativeDomain:  corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_SKILL,
			NativeAction:  "read",
			Phase:         corev1.NativeToolPhase_NATIVE_TOOL_PHASE_SUCCEEDED,
			Detail: &corev1.ToolInvocationMeta_Skill{
				Skill: &corev1.SkillToolDetail{
					Action:       "read",
					SkillName:    res.Name,
					ContentBytes: uint64(len(raw)),
				},
			},
		},
	}, nil
}
