package mcpbridge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// 编译期接口一致性断言。
var (
	_ contracts.MCPToolProvider = (*TagToolProvider)(nil)
	_ contracts.MCPToolExecutor = (*TagToolProvider)(nil)
)

// ==============================
// 内置会话标签 MCP 工具常量与回调类型
// ==============================

// ToolNameManageSessionTags 是 `verdor-core` 内建会话标签协同管理工具名称。
const ToolNameManageSessionTags = "verdor_manage_session_tags"

const manageSessionTagsInputSchema = `{"type":"object","properties":{"action":{"type":"string","enum":["list","add","remove"],"description":"Operation to perform on the current session's semantic tags."},"tags":{"type":"array","items":{"type":"string","minLength":1,"maxLength":16},"maxItems":5,"description":"Tag names to add (max 3 per call) or remove (tag name or tag_id)."},"reason":{"type":"string","maxLength":80,"description":"Optional brief reason why AI added these tags."}},"required":["action"],"additionalProperties":false}`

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
//   - 单次 add 上限 3 个标签，单会话上限 8 个标签；remove 仅解除会话绑定，绝不删除全局标签定义。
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
		Description:      "查询可用会话标签，或为当前对话添加/移除语义标签（来源自动标记为 AI）。",
		InputSchemaJSON:  manageSessionTagsInputSchema,
		RequiresApproval: false,
		Source:           "builtin",
	}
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
			Content: fmt.Sprintf("invalid action %q: must be one of list, add, remove", args.Action),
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
	return contracts.MCPToolCallResult{Content: string(raw)}, nil
}

func (p *TagToolProvider) handleAdd(ctx context.Context, sessionID string, rawTags []string, reason string) (contracts.MCPToolCallResult, error) {
	cleaned, err := normalizeUniqueTagNames(rawTags)
	if err != nil {
		return contracts.MCPToolCallResult{Content: err.Error(), IsError: true}, nil
	}
	if len(cleaned) == 0 {
		return contracts.MCPToolCallResult{
			Content: "invalid arguments: tags must contain at least 1 tag name",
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
	existingByNorm := make(map[string]struct{}, len(existing))
	for _, b := range existing {
		existingByNorm[strings.ToLower(strings.TrimSpace(b.Name))] = struct{}{}
	}

	trimmedReason := truncateRunes(strings.TrimSpace(reason), contracts.MaxTagReasonRunes)
	modelID := p.resolveModelID(ctx, sessionID)

	var (
		toBind     []*contracts.SessionTagBindingRecord
		addedNames []string
	)
	for _, item := range cleaned {
		if _, alreadyBound := existingByNorm[item.norm]; alreadyBound {
			continue
		}
		def, lookupErr := p.store.GetTagDefinitionByName(ctx, item.display)
		if lookupErr != nil {
			if !errors.Is(lookupErr, contracts.ErrNotFound) {
				return contracts.MCPToolCallResult{
					Content: fmt.Sprintf("lookup tag %q failed: %v", item.display, lookupErr),
					IsError: true,
				}, nil
			}
			// 尚不存在同名标签时自动以默认 icon="tag"、color_token="neutral" 创建全局定义。
			createdDef, createErr := p.store.UpsertTagDefinition(ctx, &contracts.TagDefinitionRecord{
				Name:       item.display,
				Icon:       contracts.DefaultTagIcon,
				ColorToken: contracts.DefaultTagColorToken,
			})
			if createErr != nil {
				if errors.Is(createErr, contracts.ErrAlreadyExists) {
					def, lookupErr = p.store.GetTagDefinitionByName(ctx, item.display)
					if lookupErr != nil {
						return contracts.MCPToolCallResult{
							Content: fmt.Sprintf("resolve tag %q failed: %v", item.display, lookupErr),
							IsError: true,
						}, nil
					}
				} else {
					return contracts.MCPToolCallResult{
						Content: fmt.Sprintf("create tag %q failed: %v", item.display, createErr),
						IsError: true,
					}, nil
				}
			} else {
				def = createdDef
			}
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
	return contracts.MCPToolCallResult{Content: string(raw)}, nil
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
	return contracts.MCPToolCallResult{Content: string(raw)}, nil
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

type normalizedTagName struct {
	display string
	norm    string
}

func normalizeUniqueTagNames(rawTags []string) ([]normalizedTagName, error) {
	seen := make(map[string]struct{}, len(rawTags))
	out := make([]normalizedTagName, 0, len(rawTags))
	for _, raw := range rawTags {
		display, norm, err := contracts.NormalizeTagName(raw)
		if err != nil {
			return nil, err
		}
		if _, dup := seen[norm]; dup {
			continue
		}
		seen[norm] = struct{}{}
		out = append(out, normalizedTagName{display: display, norm: norm})
	}
	return out, nil
}

func truncateRunes(s string, maxRunes int) string {
	if maxRunes <= 0 || utf8.RuneCountInString(s) <= maxRunes {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	count := 0
	for _, r := range s {
		if count >= maxRunes {
			break
		}
		b.WriteRune(r)
		count++
	}
	return b.String()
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
