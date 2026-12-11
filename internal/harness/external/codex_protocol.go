package external

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
)

// ==============================
// 私有 Codex app-server JSON-RPC 2.0 v2 协议结构体（design/0049）
// ==============================

type codexRPCMessage struct {
	JSONRPC string          `json:"jsonrpc,omitempty"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *codexRPCError  `json:"error,omitempty"`
}

type codexRPCError struct {
	Code    int64           `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

type codexInitializeParams struct {
	ClientInfo   codexClientInfo        `json:"clientInfo"`
	Capabilities *codexInitCapabilities `json:"capabilities,omitempty"`
}

type codexClientInfo struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}

type codexInitCapabilities struct {
	ExperimentalAPI bool `json:"experimentalApi"`
}

type codexInitializeResponse struct {
	UserAgent      string `json:"userAgent"`
	CodexHome      string `json:"codexHome"`
	PlatformFamily string `json:"platformFamily"`
	PlatformOS     string `json:"platformOs"`
}

type codexModelListParams struct {
	IncludeHidden bool `json:"includeHidden"`
}

type codexModelListResponse struct {
	Data       []codexModelItem `json:"data"`
	NextCursor *string          `json:"nextCursor,omitempty"`
}

type codexModelItem struct {
	ID                       string                       `json:"id"`
	Model                    string                       `json:"model"`
	DisplayName              string                       `json:"displayName"`
	Description              string                       `json:"description"`
	Hidden                   bool                         `json:"hidden"`
	IsDefault                bool                         `json:"isDefault"`
	DefaultReasoningEffort   string                       `json:"defaultReasoningEffort"`
	SupportedReasoningEffort []codexReasoningEffortOption `json:"supportedReasoningEfforts"`
	InputModalities          []string                     `json:"inputModalities"`
}

type codexReasoningEffortOption struct {
	ReasoningEffort string `json:"reasoningEffort"`
	Description     string `json:"description"`
}

type codexGetAccountParams struct {
	RefreshToken bool `json:"refreshToken"`
}

type codexGetAccountResponse struct {
	Account            json.RawMessage `json:"account"`
	RequiresOpenaiAuth bool            `json:"requiresOpenaiAuth"`
	UserID             string          `json:"userId,omitempty"`
}

// codexThreadStartParams 严格对齐 `v2/ThreadStartParams.json`：sandbox 必须为 SandboxMode 字符串枚举。
type codexThreadStartParams struct {
	CWD                   string `json:"cwd,omitempty"`
	Model                 string `json:"model,omitempty"`
	ModelProvider         string `json:"modelProvider,omitempty"`
	ApprovalPolicy        string `json:"approvalPolicy,omitempty"`
	Sandbox               string `json:"sandbox,omitempty"`
	DeveloperInstructions string `json:"developerInstructions,omitempty"`
	Ephemeral             bool   `json:"ephemeral,omitempty"`
}

type codexThreadResumeParams struct {
	ThreadID              string `json:"threadId"`
	CWD                   string `json:"cwd,omitempty"`
	Model                 string `json:"model,omitempty"`
	ModelProvider         string `json:"modelProvider,omitempty"`
	ApprovalPolicy        string `json:"approvalPolicy,omitempty"`
	Sandbox               string `json:"sandbox,omitempty"`
	DeveloperInstructions string `json:"developerInstructions,omitempty"`
	ExcludeTurns          bool   `json:"excludeTurns,omitempty"`
}

type codexThreadForkParams struct {
	ThreadID              string  `json:"threadId"`
	LastTurnID            *string `json:"lastTurnId,omitempty"`
	CWD                   string  `json:"cwd,omitempty"`
	Model                 string  `json:"model,omitempty"`
	ModelProvider         string  `json:"modelProvider,omitempty"`
	ApprovalPolicy        string  `json:"approvalPolicy,omitempty"`
	Sandbox               string  `json:"sandbox,omitempty"`
	DeveloperInstructions string  `json:"developerInstructions,omitempty"`
	ExcludeTurns          bool    `json:"excludeTurns,omitempty"`
}

type codexThreadRevertParams struct {
	ThreadID     string `json:"threadId"`
	BeforeTurnID string `json:"beforeTurnId"`
}

type codexThreadIDParams struct {
	ThreadID string `json:"threadId"`
}

type codexThreadEnvelope struct {
	Thread          codexThreadObject `json:"thread"`
	Model           string            `json:"model,omitempty"`
	ModelProvider   string            `json:"modelProvider,omitempty"`
	ReasoningEffort string            `json:"reasoningEffort,omitempty"`
	ApprovalPolicy  json.RawMessage   `json:"approvalPolicy,omitempty"`
}

type codexThreadObject struct {
	ID              string            `json:"id"`
	CWD             string            `json:"cwd,omitempty"`
	Model           string            `json:"model,omitempty"`
	ModelProvider   string            `json:"modelProvider,omitempty"`
	ReasoningEffort string            `json:"reasoningEffort,omitempty"`
	Turns           []codexTurnObject `json:"turns,omitempty"`
}

type codexSandboxPolicy struct {
	Type          string   `json:"type"`
	WritableRoots []string `json:"writableRoots,omitempty"`
	NetworkAccess bool     `json:"networkAccess,omitempty"`
}

type codexTurnStartParams struct {
	ThreadID       string              `json:"threadId"`
	Input          []any               `json:"input"`
	Model          string              `json:"model,omitempty"`
	Effort         string              `json:"effort,omitempty"`
	CWD            string              `json:"cwd,omitempty"`
	ApprovalPolicy string              `json:"approvalPolicy,omitempty"`
	SandboxPolicy  *codexSandboxPolicy `json:"sandboxPolicy,omitempty"`
}

type codexTurnSteerParams struct {
	ThreadID       string `json:"threadId"`
	ExpectedTurnID string `json:"expectedTurnId"`
	Input          []any  `json:"input"`
}

type codexTurnInterruptParams struct {
	ThreadID string `json:"threadId"`
	TurnID   string `json:"turnId"`
}

type codexTurnStartResponse struct {
	Turn codexTurnObject `json:"turn"`
}

type codexTurnObject struct {
	ID         string           `json:"id"`
	Status     string           `json:"status,omitempty"`
	DurationMs int64            `json:"durationMs,omitempty"`
	Error      *codexTurnError  `json:"error,omitempty"`
	Items      []codexItemEntry `json:"items,omitempty"`
}

type codexTurnError struct {
	Message           string `json:"message"`
	AdditionalDetails string `json:"additionalDetails,omitempty"`
}

type codexItemEntry struct {
	ID              string                   `json:"id"`
	Type            string                   `json:"type"`
	Text            string                   `json:"text,omitempty"`
	Command         string                   `json:"command,omitempty"`
	CWD             string                   `json:"cwd,omitempty"`
	ExitCode        *int                     `json:"exitCode,omitempty"`
	DurationMs      *int64                   `json:"durationMs,omitempty"`
	AggregatedOut   string                   `json:"aggregatedOutput,omitempty"`
	Status          string                   `json:"status,omitempty"`
	Changes         []codexFileChangeEntry   `json:"changes,omitempty"`
	Server          string                   `json:"server,omitempty"`
	Tool            string                   `json:"tool,omitempty"`
	Arguments       json.RawMessage          `json:"arguments,omitempty"`
	Result          json.RawMessage          `json:"result,omitempty"`
	Error           json.RawMessage          `json:"error,omitempty"`
	Success         *bool                    `json:"success,omitempty"`
	ContentItems    json.RawMessage          `json:"contentItems,omitempty"`
	Query           string                   `json:"query,omitempty"`
	ReceiverThreads []string                 `json:"receiverThreadIds,omitempty"`
	SenderThreadID  string                   `json:"senderThreadId,omitempty"`
	Prompt          string                   `json:"prompt,omitempty"`
	Model           string                   `json:"model,omitempty"`
	AgentPath       string                   `json:"agentPath,omitempty"`
	AgentThreadID   string                   `json:"agentThreadId,omitempty"`
	Kind            string                   `json:"kind,omitempty"`
	AgentsStates    map[string]codexCollabSt `json:"agentsStates,omitempty"`
}

type codexFileChangeEntry struct {
	Path string `json:"path"`
	Kind any    `json:"kind,omitempty"`
	Diff string `json:"diff,omitempty"`
}

type codexCollabSt struct {
	Message string `json:"message,omitempty"`
	Status  string `json:"status,omitempty"`
}

type codexItemNotification struct {
	ThreadID string         `json:"threadId"`
	TurnID   string         `json:"turnId"`
	Item     codexItemEntry `json:"item"`
}

type codexDeltaNotification struct {
	ThreadID string `json:"threadId"`
	TurnID   string `json:"turnId"`
	ItemID   string `json:"itemId"`
	Delta    string `json:"delta"`
}

type codexTurnNotification struct {
	ThreadID string          `json:"threadId"`
	Turn     codexTurnObject `json:"turn"`
}

type codexThreadTokenUsageNotif struct {
	ThreadID   string                `json:"threadId"`
	TurnID     string                `json:"turnId"`
	TokenUsage codexThreadTokenUsage `json:"tokenUsage"`
}

type codexThreadTokenUsage struct {
	Last               codexTokenBreakdown `json:"last"`
	Total              codexTokenBreakdown `json:"total"`
	ModelContextWindow *uint64             `json:"modelContextWindow,omitempty"`
}

type codexTokenBreakdown struct {
	CachedInputTokens     uint64 `json:"cachedInputTokens"`
	CacheWriteInputTokens uint64 `json:"cacheWriteInputTokens"`
	InputTokens           uint64 `json:"inputTokens"`
	OutputTokens          uint64 `json:"outputTokens"`
	ReasoningOutputTokens uint64 `json:"reasoningOutputTokens"`
	TotalTokens           uint64 `json:"totalTokens"`
}

type codexCommandApprovalParams struct {
	ThreadID   string   `json:"threadId"`
	TurnID     string   `json:"turnId"`
	ItemID     string   `json:"itemId"`
	ApprovalID string   `json:"approvalId,omitempty"`
	Command    string   `json:"command,omitempty"`
	CWD        string   `json:"cwd,omitempty"`
	Reason     string   `json:"reason,omitempty"`
	Amendment  []string `json:"proposedExecpolicyAmendment,omitempty"`
}

type codexFileChangeApprovalParams struct {
	ThreadID  string `json:"threadId"`
	TurnID    string `json:"turnId"`
	ItemID    string `json:"itemId"`
	Reason    string `json:"reason,omitempty"`
	GrantRoot string `json:"grantRoot,omitempty"`
}

type codexPermissionsApprovalParams struct {
	ThreadID    string          `json:"threadId"`
	TurnID      string          `json:"turnId"`
	ItemID      string          `json:"itemId"`
	Permissions json.RawMessage `json:"permissions"`
	Reason      string          `json:"reason,omitempty"`
}

type codexPermissionsApprovalResp struct {
	Permissions json.RawMessage `json:"permissions"`
	Scope       string          `json:"scope,omitempty"`
}

type codexRequestUserInputParams struct {
	ThreadID  string                   `json:"threadId"`
	TurnID    string                   `json:"turnId"`
	ItemID    string                   `json:"itemId"`
	Questions []codexUserInputQuestion `json:"questions"`
}

type codexUserInputQuestion struct {
	ID       string                 `json:"id"`
	Header   string                 `json:"header"`
	Question string                 `json:"question"`
	IsOther  bool                   `json:"isOther"`
	IsSecret bool                   `json:"isSecret"`
	Options  []codexUserInputOption `json:"options"`
}

type codexUserInputOption struct {
	Label       string `json:"label"`
	Description string `json:"description"`
}

type codexRequestUserInputResp struct {
	Answers map[string]codexUserInputAnswer `json:"answers"`
}

type codexUserInputAnswer struct {
	Answers []string `json:"answers"`
}

// ==============================
// 私有输入编码、沙箱映射与配置水合辅助
// ==============================

func encodeCodexTurnInputs(input contracts.TurnInput) ([]any, error) {
	textOnly := contracts.TurnInput{
		TurnID:   input.TurnID,
		Prompt:   input.Prompt,
		Mentions: input.Mentions,
	}
	var imageItems []any
	for _, att := range input.Attachments {
		if att.Kind == corev1.AttachmentKind_ATTACHMENT_KIND_IMAGE {
			if len(att.Data) > 0 {
				mimeType := strings.TrimSpace(att.MimeType)
				if mimeType == "" {
					mimeType = inferImageMimeType(att.LocalPath, att.Name)
				}
				dataURL := "data:" + mimeType + ";base64," + base64.StdEncoding.EncodeToString(att.Data)
				imageItems = append(imageItems, map[string]any{
					"type": "image",
					"url":  dataURL,
				})
				continue
			}
			if lp := strings.TrimSpace(att.LocalPath); lp != "" {
				imageItems = append(imageItems, map[string]any{
					"type": "localImage",
					"path": lp,
				})
				continue
			}
			return nil, fmt.Errorf("%w: image attachment %q has empty data and path", contracts.ErrInvalidArgument, att.Name)
		}
		textOnly.Attachments = append(textOnly.Attachments, att)
	}

	promptText, err := harness.FormatPromptWithContext(textOnly, harness.PromptFormatOptions{
		AllowBinaryAttachmentPathFallback: true,
	})
	if err != nil {
		return nil, err
	}

	items := make([]any, 0, 1+len(imageItems))
	if strings.TrimSpace(promptText) != "" || len(imageItems) == 0 {
		items = append(items, map[string]any{
			"type": "text",
			"text": promptText,
		})
	}
	items = append(items, imageItems...)
	return items, nil
}

// mapVerdorModeToCodex 将幽篁统一权限模式映射为 Codex `approvalPolicy`、
// `ThreadStartParams.sandbox` 字符串及 `TurnStartParams.sandboxPolicy` 对象（design/0049 §三.3）。
//
// `accept-edits` 严禁误映射为比 `on-request` 更严苛的 `"untrusted"`。
func mapVerdorModeToCodex(
	mode string,
	writableRoots []string,
) (verdorMode string, approvalPolicy string, sandboxMode string, sandboxPolicy *codexSandboxPolicy) {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "plan", "read-only", "readonly":
		return "plan", "on-request", "read-only", &codexSandboxPolicy{
			Type:          "readOnly",
			NetworkAccess: false,
		}
	case "accept-edits", "acceptedits", "auto-edit", "autoedits":
		return "accept-edits", "on-request", "workspace-write", &codexSandboxPolicy{
			Type:          "workspaceWrite",
			WritableRoots: writableRoots,
			NetworkAccess: true,
		}
	case "yolo", "bypass", "bypass-permissions", "bypasspermissions":
		return "yolo", "never", "danger-full-access", &codexSandboxPolicy{
			Type: "dangerFullAccess",
		}
	default:
		return "default", "on-request", "workspace-write", &codexSandboxPolicy{
			Type:          "workspaceWrite",
			WritableRoots: writableRoots,
			NetworkAccess: true,
		}
	}
}

func isValidCodexMode(raw string) bool {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "default", "ask", "plan", "read-only", "readonly", "accept-edits", "acceptedits", "auto-edit", "autoedits", "yolo", "bypass", "bypass-permissions", "bypasspermissions":
		return true
	default:
		return false
	}
}

func normalizeCodexThoughtLevel(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "low":
		return "low"
	case "medium", "standard", "balanced":
		return "medium"
	case "high", "deep":
		return "high"
	case "xhigh", "extra_high", "extra-high", "maximum":
		return "xhigh"
	case "max", "ultra":
		return "max"
	default:
		return ""
	}
}

func buildCodexConfigOptions(
	models []codexModelItem,
	currentModel string,
	currentEffort string,
	currentMode string,
) []*corev1.SessionConfigOption {
	var opts []*corev1.SessionConfigOption

	var modelChoices []*corev1.SessionConfigChoice
	var activeModel *codexModelItem
	for idx := range models {
		m := &models[idx]
		if m.Hidden {
			continue
		}
		val := strings.TrimSpace(m.Model)
		if val == "" {
			val = strings.TrimSpace(m.ID)
		}
		if val == "" {
			continue
		}
		label := strings.TrimSpace(m.DisplayName)
		if label == "" {
			label = val
		}
		modelChoices = append(modelChoices, &corev1.SessionConfigChoice{
			Value:       val,
			Label:       label,
			Description: strings.TrimSpace(m.Description),
		})
		if currentModel != "" && (strings.EqualFold(val, currentModel) || strings.EqualFold(m.ID, currentModel)) {
			activeModel = m
		} else if activeModel == nil && m.IsDefault {
			activeModel = m
		}
	}
	if activeModel == nil && len(models) > 0 {
		for idx := range models {
			if !models[idx].Hidden {
				activeModel = &models[idx]
				break
			}
		}
	}
	if currentModel == "" && activeModel != nil {
		currentModel = strings.TrimSpace(activeModel.Model)
		if currentModel == "" {
			currentModel = strings.TrimSpace(activeModel.ID)
		}
	}
	if len(modelChoices) > 0 || currentModel != "" {
		opts = append(opts, &corev1.SessionConfigOption{
			Id:           "model",
			Name:         "模型",
			Category:     "model",
			Kind:         "select",
			CurrentValue: currentModel,
			Choices:      modelChoices,
		})
	}

	var effortChoices []*corev1.SessionConfigChoice
	if activeModel != nil && len(activeModel.SupportedReasoningEffort) > 0 {
		for _, ef := range activeModel.SupportedReasoningEffort {
			val := strings.TrimSpace(ef.ReasoningEffort)
			if val == "" {
				continue
			}
			effortChoices = append(effortChoices, &corev1.SessionConfigChoice{
				Value:       val,
				Label:       claudeEffortDisplayLabel(strings.ToLower(val)),
				Description: strings.TrimSpace(ef.Description),
			})
		}
	}
	if len(effortChoices) == 0 {
		for _, val := range []string{"low", "medium", "high", "xhigh"} {
			effortChoices = append(effortChoices, &corev1.SessionConfigChoice{
				Value: val,
				Label: claudeEffortDisplayLabel(val),
			})
		}
	}
	effVal := strings.TrimSpace(currentEffort)
	if effVal == "" && activeModel != nil {
		effVal = strings.TrimSpace(activeModel.DefaultReasoningEffort)
	}
	if effVal == "" && len(effortChoices) > 0 {
		effVal = effortChoices[0].Value
	}
	opts = append(opts, &corev1.SessionConfigOption{
		Id:           "thought_level",
		Name:         "思考深度",
		Category:     "thought_level",
		Kind:         "select",
		CurrentValue: effVal,
		Choices:      effortChoices,
	})

	normMode, _, _, _ := mapVerdorModeToCodex(currentMode, nil)
	opts = append(opts, &corev1.SessionConfigOption{
		Id:           "mode",
		Name:         "权限模式",
		Category:     "mode",
		Kind:         "select",
		CurrentValue: normMode,
		Choices: []*corev1.SessionConfigChoice{
			{Value: "default", Label: "默认询问", Description: "工作区可写，敏感命令与越界操作需确认"},
			{Value: "accept-edits", Label: "自动放行编辑", Description: "会话级自动批准编辑，高危命令仍需确认"},
			{Value: "plan", Label: "只读规划", Description: "只读沙箱分析与规划，禁止修改本地文件"},
			{Value: "yolo", Label: "完全自动放行", Description: "完全自动化模式，跳过审批与沙箱拦截"},
		},
	})

	return opts
}

func codexTokenUsageChangedAccountNeedsAuth(accResp *codexGetAccountResponse) bool {
	if accResp == nil {
		return false
	}
	trimmed := strings.TrimSpace(string(accResp.Account))
	hasAccount := trimmed != "" && trimmed != "null"
	return !hasAccount && accResp.RequiresOpenaiAuth
}
