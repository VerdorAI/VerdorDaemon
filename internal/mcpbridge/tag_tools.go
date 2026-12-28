package mcpbridge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// 编译期接口一致性断言。
var (
	_ contracts.MCPToolProvider       = (*TagToolProvider)(nil)
	_ contracts.MCPToolExecutor       = (*TagToolProvider)(nil)
	_ contracts.BuiltinToolEnumerator = (*TagToolProvider)(nil)
)

// ==============================
// 内置会话标签 MCP 工具常量与回调类型
// ==============================

// ToolNameManageSessionTags 是 `verdor-core` 内建会话标签协同管理工具名称。
const ToolNameManageSessionTags = "verdor_manage_session_tags"

const manageSessionTagsInputSchema = `{"type":"object","properties":{"action":{"type":"string","enum":["list","add","remove"],"description":"Session-binding-only operation: list available/bound tags, add (bind existing tags to this session), or remove (unbind tags from this session). Creating, modifying, renaming, or deleting global tag definitions is strictly forbidden."},"tags":{"type":"array","items":{"type":"string","minLength":1,"maxLength":64},"maxItems":5,"description":"Existing tag names or tagIds returned by action=\"list\" to add (max 3 per call) or remove. Unknown tags are rejected and will NOT be created."},"reason":{"type":"string","maxLength":80,"description":"Optional brief reason why AI added these tags."}},"required":["action"],"additionalProperties":false}`

// SessionTagModelResolver 按已鉴权的 sessionID 解析当前会话使用的模型标识（用于填充 tagged_by_model）。
type SessionTagModelResolver func(ctx context.Context, sessionID string) (string, error)

// SessionTagsChangedHook 在 AI 成功增删当前会话标签后触发广播通知，使在线客户端实时刷新。
type SessionTagsChangedHook func(ctx context.Context, sessionID string)

// ==============================
// TagToolProvider 实现
// ==============================

// TagToolProvider 将会话标签持久化仓储适配为 `verdor-core` 内建 MCP 工具 `verdor_manage_session_tags`。
//
// 安全与防环约束：
//   - 严格以网关鉴权传入的 req.SessionID 作为目标会话，绝不信任模型入参自报；
//   - 所有 AI 触发的标签增删固定记录 origin="ai"，且严禁写入 session_context_deltas，防止下轮反播造成死循环；
//   - 单次 add 上限 3 个标签，单会话上限 8 个标签；add 严格仅允许绑定全局标签库中已存在的标签，
//     严禁自动创建、修改或删除全局标签定义（BUG 0157）；remove 仅解除会话绑定，绝不删除全局标签定义。
type TagToolProvider struct {
	store         contracts.Store
	modelResolver SessionTagModelResolver
	onChanged     SessionTagsChangedHook
}

// NewTagToolProvider 构造内建会话标签 MCP 工具提供者与执行器。
func NewTagToolProvider(
	store contracts.Store,
	modelResolver SessionTagModelResolver,
	onChanged SessionTagsChangedHook,
) (*TagToolProvider, error) {
	if store == nil {
		return nil, fmt.Errorf("%w: store cannot be nil", contracts.ErrInvalidArgument)
	}
	return &TagToolProvider{
		store:         store,
		modelResolver: modelResolver,
		onChanged:     onChanged,
	}, nil
}

// ManageSessionTagsToolDef 返回 `verdor_manage_session_tags` 的统一 MCP 工具定义。
func ManageSessionTagsToolDef() contracts.MCPToolDefinition {
	return contracts.MCPToolDefinition{
		Name:             ToolNameManageSessionTags,
		Description:      "查询已有全局会话标签，或仅使用已存在的标签为当前对话执行添加/移除绑定（来源自动标记为 AI；严禁创建、修改或删除全局标签定义）。",
		InputSchemaJSON:  manageSessionTagsInputSchema,
		RequiresApproval: false,
		Source:           "builtin",
	}
}

// AllBuiltinToolDefinitions 返回第一方会话标签内置工具静态全集。
func (p *TagToolProvider) AllBuiltinToolDefinitions() []contracts.MCPToolDefinition {
	return []contracts.MCPToolDefinition{ManageSessionTagsToolDef()}
}

// ListTools 返回 `verdor_manage_session_tags` 内置工具定义。
func (p *TagToolProvider) ListTools(_ context.Context, _ string) ([]contracts.MCPToolDefinition, error) {
	return []contracts.MCPToolDefinition{ManageSessionTagsToolDef()}, nil
}

// ResolveTool 支持 [Router] 按工具名 O(1) 精确命中 `verdor_manage_session_tags`。
func (p *TagToolProvider) ResolveTool(_ context.Context, _, toolName string) (contracts.MCPToolDefinition, bool, error) {
	if toolName == ToolNameManageSessionTags {
		return ManageSessionTagsToolDef(), true, nil
	}
	return contracts.MCPToolDefinition{}, false, nil
}

// CallTool 在网关已鉴权的 req.SessionID 作用域内执行 `verdor_manage_session_tags`。
func (p *TagToolProvider) CallTool(ctx context.Context, req contracts.MCPToolCallRequest) (contracts.MCPToolCallResult, error) {
	if req.ToolName != ToolNameManageSessionTags {
		return contracts.MCPToolCallResult{}, fmt.Errorf("%w: unsupported tag tool %q", contracts.ErrNotFound, req.ToolName)
	}
	sessionID := strings.TrimSpace(req.SessionID)
	if sessionID == "" {
		return contracts.MCPToolCallResult{
			Content: "authenticated session_id is required",
			IsError: true,
		}, nil
	}

	var args manageSessionTagsArgs
	trimmed := strings.TrimSpace(req.ArgumentsJSON)
	if trimmed != "" {
		if err := json.Unmarshal([]byte(trimmed), &args); err != nil {
			return contracts.MCPToolCallResult{
				Content: fmt.Sprintf("invalid arguments JSON: %v", err),
				IsError: true,
			}, nil
		}
	}

	action := strings.ToLower(strings.TrimSpace(args.Action))
	switch action {
	case "list":
		return p.handleList(ctx, sessionID)
	case "add":
		return p.handleAdd(ctx, sessionID, args.Tags, args.Reason)
	case "remove":
		return p.handleRemove(ctx, sessionID, args.Tags)
	default:
		return contracts.MCPToolCallResult{
			Content: fmt.Sprintf("invalid action %q: must be one of list, add, remove (session binding level only; creating, modifying, or deleting global tag definitions is forbidden)", args.Action),
			IsError: true,
		}, nil
	}
}

// ==============================
// 私有载荷结构与操作实现
// ==============================

type manageSessionTagsArgs struct {
	Action string   `json:"action"`
	Tags   []string `json:"tags,omitempty"`
	Reason string   `json:"reason,omitempty"`
}

type tagDefinitionPayload struct {
	TagID      string `json:"tagId"`
	Name       string `json:"name"`
	Icon       string `json:"icon"`
	ColorToken string `json:"colorToken"`
}

type sessionTagBindingPayload struct {
	TagID         string `json:"tagId"`
	Name          string `json:"name"`
	Icon          string `json:"icon"`
	ColorToken    string `json:"colorToken"`
	Origin        string `json:"origin"`
	TaggedByModel string `json:"taggedByModel,omitempty"`
	Reason        string `json:"reason,omitempty"`
}

type manageSessionTagsResponsePayload struct {
	Action        string                     `json:"action"`
	SessionTags   []sessionTagBindingPayload `json:"sessionTags"`
	AvailableTags []tagDefinitionPayload     `json:"availableTags,omitempty"`
	Added         []string                   `json:"added,omitempty"`
	Removed       []string                   `json:"removed,omitempty"`
}

func (p *TagToolProvider) handleList(ctx context.Context, sessionID string) (contracts.MCPToolCallResult, error) {
	sessionTags, err := p.store.GetSessionTags(ctx, sessionID)
	if err != nil {
		return contracts.MCPToolCallResult{
			Content: fmt.Sprintf("list session tags failed: %v", err),
			IsError: true,
		}, nil
	}
	defs, err := p.store.ListTagDefinitions(ctx)
	if err != nil {
		return contracts.MCPToolCallResult{
			Content: fmt.Sprintf("list available tag definitions failed: %v", err),
			IsError: true,
		}, nil
	}

	raw, err := json.Marshal(manageSessionTagsResponsePayload{
		Action:        "list",
		SessionTags:   toSessionTagPayloads(sessionTags),
		AvailableTags: toTagDefinitionPayloads(defs),
	})
	if err != nil {
		return contracts.MCPToolCallResult{}, fmt.Errorf("marshal list tags result: %w", err)
	}
	boundNames := make([]string, 0, len(sessionTags))
	for _, b := range sessionTags {
		if b != nil && strings.TrimSpace(b.Name) != "" {
			boundNames = append(boundNames, b.Name)
		}
	}
	return contracts.MCPToolCallResult{
		Content:          string(raw),
		NativeProjection: buildTagMetaProjection("list", boundNames),
	}, nil
}

func (p *TagToolProvider) handleAdd(ctx context.Context, sessionID string, rawTags []string, reason string) (contracts.MCPToolCallResult, error) {
	cleaned := make([]string, 0, len(rawTags))
	seenRaw := make(map[string]struct{}, len(rawTags))
	for _, raw := range rawTags {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			return contracts.MCPToolCallResult{
				Content: "invalid arguments: tag name or id cannot be empty",
				IsError: true,
			}, nil
		}
		key := strings.ToLower(trimmed)
		if _, dup := seenRaw[key]; dup {
			continue
		}
		seenRaw[key] = struct{}{}
		cleaned = append(cleaned, trimmed)
	}
	if len(cleaned) == 0 {
		return contracts.MCPToolCallResult{
			Content: "invalid arguments: tags must contain at least 1 existing tag name or tagId",
			IsError: true,
		}, nil
	}
	if len(cleaned) > contracts.MaxAITagsPerCall {
		return contracts.MCPToolCallResult{
			Content: fmt.Sprintf("too many tags in one call: got %d, maximum is %d per call", len(cleaned), contracts.MaxAITagsPerCall),
			IsError: true,
		}, nil
	}

	existing, err := p.store.GetSessionTags(ctx, sessionID)
	if err != nil {
		return contracts.MCPToolCallResult{
			Content: fmt.Sprintf("query session tags failed: %v", err),
			IsError: true,
		}, nil
	}
	existingByID := make(map[string]struct{}, len(existing))
	for _, b := range existing {
		existingByID[b.TagID] = struct{}{}
	}

	trimmedReason := utility.RunePrefix(strings.TrimSpace(reason), contracts.MaxTagReasonRunes)
	modelID := p.resolveModelID(ctx, sessionID)

	var (
		resolvedDefs []*contracts.TagDefinitionRecord
		unknownTags  []string
		seenResolved = make(map[string]struct{}, len(cleaned))
	)
	for _, candidate := range cleaned {
		def, lookupErr := p.resolveExistingTag(ctx, candidate)
		if lookupErr != nil {
			if errors.Is(lookupErr, contracts.ErrNotFound) {
				unknownTags = append(unknownTags, candidate)
				continue
			}
			return contracts.MCPToolCallResult{
				Content: fmt.Sprintf("lookup tag %q failed: %v", candidate, lookupErr),
				IsError: true,
			}, nil
		}
		if _, dup := seenResolved[def.TagID]; dup {
			continue
		}
		seenResolved[def.TagID] = struct{}{}
		resolvedDefs = append(resolvedDefs, def)
	}
	// 硬红线（BUG 0157）：严禁 AI 隐式创建不存在的全局标签定义；存在任意未知标签时整批拒绝并明确提示先调用 list。
	if len(unknownTags) > 0 {
		return contracts.MCPToolCallResult{
			Content: fmt.Sprintf("unknown tag(s) %q: AI is not allowed to create global tag definitions; call action=\"list\" first and choose only from existing availableTags", strings.Join(unknownTags, ", ")),
			IsError: true,
		}, nil
	}

	var (
		toBind     []*contracts.SessionTagBindingRecord
		addedNames []string
	)
	for _, def := range resolvedDefs {
		if _, alreadyBound := existingByID[def.TagID]; alreadyBound {
			continue
		}
		toBind = append(toBind, &contracts.SessionTagBindingRecord{
			SessionID:     sessionID,
			TagID:         def.TagID,
			Origin:        contracts.TagOriginAI,
			TaggedByModel: modelID,
			Reason:        trimmedReason,
		})
		addedNames = append(addedNames, def.Name)
	}

	// 注意：严格不写入 session_context_deltas（AI 自主打标绝不反播给 AI）。
	updated, err := p.store.AddSessionTags(ctx, sessionID, toBind)
	if err != nil {
		return contracts.MCPToolCallResult{
			Content: fmt.Sprintf("add session tags failed: %v", err),
			IsError: true,
		}, nil
	}
	if len(addedNames) > 0 && p.onChanged != nil {
		p.onChanged(ctx, sessionID)
	}

	raw, err := json.Marshal(manageSessionTagsResponsePayload{
		Action:      "add",
		SessionTags: toSessionTagPayloads(updated),
		Added:       addedNames,
	})
	if err != nil {
		return contracts.MCPToolCallResult{}, fmt.Errorf("marshal add tags result: %w", err)
	}
	return contracts.MCPToolCallResult{
		Content:          string(raw),
		NativeProjection: buildTagMetaProjection("add", addedNames),
	}, nil
}

// resolveExistingTag 严格只读查询全局标签定义（优先按 tagId，再按名称大小写不敏感匹配），绝不创建任何新标签。
func (p *TagToolProvider) resolveExistingTag(ctx context.Context, raw string) (*contracts.TagDefinitionRecord, error) {
	if def, err := p.store.GetTagDefinition(ctx, raw); err == nil && def != nil {
		return def, nil
	} else if err != nil && !errors.Is(err, contracts.ErrNotFound) {
		return nil, err
	}
	display, _, normErr := contracts.NormalizeTagName(raw)
	if normErr != nil {
		return nil, contracts.ErrNotFound
	}
	def, err := p.store.GetTagDefinitionByName(ctx, display)
	if err != nil {
		return nil, err
	}
	if def == nil {
		return nil, contracts.ErrNotFound
	}
	return def, nil
}

func (p *TagToolProvider) handleRemove(ctx context.Context, sessionID string, rawTags []string) (contracts.MCPToolCallResult, error) {
	if len(rawTags) == 0 {
		return contracts.MCPToolCallResult{
			Content: "invalid arguments: tags must contain at least 1 tag name or id to remove",
			IsError: true,
		}, nil
	}

	existing, err := p.store.GetSessionTags(ctx, sessionID)
	if err != nil {
		return contracts.MCPToolCallResult{
			Content: fmt.Sprintf("query session tags failed: %v", err),
			IsError: true,
		}, nil
	}

	wantSet := make(map[string]struct{}, len(rawTags))
	for _, raw := range rawTags {
		key := strings.ToLower(strings.TrimSpace(raw))
		if key != "" {
			wantSet[key] = struct{}{}
		}
	}
	if len(wantSet) == 0 {
		return contracts.MCPToolCallResult{
			Content: "invalid arguments: tags cannot be empty",
			IsError: true,
		}, nil
	}

	var (
		removeIDs    []string
		removedNames []string
	)
	for _, b := range existing {
		if _, matchName := wantSet[strings.ToLower(strings.TrimSpace(b.Name))]; matchName {
			removeIDs = append(removeIDs, b.TagID)
			removedNames = append(removedNames, b.Name)
			continue
		}
		if _, matchID := wantSet[strings.ToLower(strings.TrimSpace(b.TagID))]; matchID {
			removeIDs = append(removeIDs, b.TagID)
			removedNames = append(removedNames, b.Name)
		}
	}

	// 注意：仅解除当前会话绑定（不删全局定义），且严格不写入 session_context_deltas。
	updated, err := p.store.RemoveSessionTags(ctx, sessionID, removeIDs)
	if err != nil {
		return contracts.MCPToolCallResult{
			Content: fmt.Sprintf("remove session tags failed: %v", err),
			IsError: true,
		}, nil
	}
	if len(removedNames) > 0 && p.onChanged != nil {
		p.onChanged(ctx, sessionID)
	}

	raw, err := json.Marshal(manageSessionTagsResponsePayload{
		Action:      "remove",
		SessionTags: toSessionTagPayloads(updated),
		Removed:     removedNames,
	})
	if err != nil {
		return contracts.MCPToolCallResult{}, fmt.Errorf("marshal remove tags result: %w", err)
	}
	return contracts.MCPToolCallResult{
		Content:          string(raw),
		NativeProjection: buildTagMetaProjection("remove", removedNames),
	}, nil
}

func (p *TagToolProvider) resolveModelID(ctx context.Context, sessionID string) string {
	if p.modelResolver != nil {
		if modelID, err := p.modelResolver(ctx, sessionID); err == nil && strings.TrimSpace(modelID) != "" {
			return strings.TrimSpace(modelID)
		}
	}
	if rec, err := p.store.GetSession(ctx, sessionID); err == nil && rec != nil {
		return strings.TrimSpace(rec.ModelID)
	}
	return ""
}

func toTagDefinitionPayloads(defs []*contracts.TagDefinitionRecord) []tagDefinitionPayload {
	out := make([]tagDefinitionPayload, 0, len(defs))
	for _, d := range defs {
		if d == nil {
			continue
		}
		out = append(out, tagDefinitionPayload{
			TagID:      d.TagID,
			Name:       d.Name,
			Icon:       d.Icon,
			ColorToken: d.ColorToken,
		})
	}
	return out
}

func toSessionTagPayloads(bindings []*contracts.SessionTagBindingRecord) []sessionTagBindingPayload {
	out := make([]sessionTagBindingPayload, 0, len(bindings))
	for _, b := range bindings {
		if b == nil {
			continue
		}
		out = append(out, sessionTagBindingPayload{
			TagID:         b.TagID,
			Name:          b.Name,
			Icon:          b.Icon,
			ColorToken:    b.ColorToken,
			Origin:        b.Origin,
			TaggedByModel: b.TaggedByModel,
			Reason:        b.Reason,
		})
	}
	return out
}

func buildTagMetaProjection(subAction string, tagNames []string) *corev1.ToolInvocationMeta {
	return &corev1.ToolInvocationMeta{
		Origin:        corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_NATIVE,
		CanonicalName: ToolNameManageSessionTags,
		ServerId:      "verdor",
		NativeDomain:  corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_SESSION_META,
		NativeAction:  "manage_tags",
		Phase:         corev1.NativeToolPhase_NATIVE_TOOL_PHASE_SUCCEEDED,
		Detail: &corev1.ToolInvocationMeta_SessionMeta{
			SessionMeta: &corev1.SessionMetaToolDetail{
				Action:    "manage_tags",
				SubAction: subAction,
				TagNames:  append([]string(nil), tagNames...),
			},
		},
	}
}
