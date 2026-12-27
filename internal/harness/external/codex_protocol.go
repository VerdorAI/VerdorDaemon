package external

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"google.golang.org/protobuf/proto"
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
	ThreadID            string `json:"threadId"`
	ExpectedTurnID      string `json:"expectedTurnId"`
	ClientUserMessageID string `json:"clientUserMessageId,omitempty"`
	Input               []any  `json:"input"`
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
	ClientID        string                   `json:"clientId,omitempty"`
	Title           string                   `json:"title,omitempty"`
	Text            string                   `json:"text,omitempty"`
	Content         json.RawMessage          `json:"content,omitempty"`
	Command         string                   `json:"command,omitempty"`
	CWD             string                   `json:"cwd,omitempty"`
	ProcessID       string                   `json:"processId,omitempty"`
	Source          string                   `json:"source,omitempty"`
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
	ThreadID  string `json:"threadId"`
	TurnID    string `json:"turnId"`
	ItemID    string `json:"itemId"`
	ProcessID string `json:"processId,omitempty"`
	Delta     string `json:"delta"`
}

// codexTurnPlanStep 对应 Codex `turn/plan/updated` 通知中的单条步骤载荷（design/0075）。
type codexTurnPlanStep struct {
	Step   string `json:"step"`
	Status string `json:"status"`
}

// codexTurnPlanUpdatedNotif 对应 Codex `turn/plan/updated` 一等步骤进度通知（design/0075）。
type codexTurnPlanUpdatedNotif struct {
	ThreadID    string              `json:"threadId"`
	TurnID      string              `json:"turnId"`
	Explanation string              `json:"explanation,omitempty"`
	Plan        []codexTurnPlanStep `json:"plan"`
}

// codexPlanDeltaNotif 对应 Codex 实验性 `item/plan/delta` 方案正文流式增量通知（design/0075）。
type codexPlanDeltaNotif struct {
	ThreadID string `json:"threadId"`
	TurnID   string `json:"turnId"`
	ItemID   string `json:"itemId"`
	Delta    string `json:"delta"`
}

// codexThreadPredictionResult 对应 Codex `thread/prediction/updated` 通知中的预测结果负载。
type codexThreadPredictionResult struct {
	Type string  `json:"type"`
	Text *string `json:"text,omitempty"`
}

// codexThreadPredictionNotification 对应 Codex `thread/prediction/updated` 实验性预测下一句输入通知。
type codexThreadPredictionNotification struct {
	ThreadID     string                      `json:"threadId"`
	SourceTurnID string                      `json:"sourceTurnId"`
	Result       codexThreadPredictionResult `json:"result"`
}

// codexTerminalInteractionParams 对应 Codex `item/commandExecution/terminalInteraction` 通知载荷（design/0081）。
type codexTerminalInteractionParams struct {
	ThreadID  string `json:"threadId"`
	TurnID    string `json:"turnId"`
	ItemID    string `json:"itemId"`
	ProcessID string `json:"processId"`
	Stdin     string `json:"stdin"`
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
	if contracts.IsYOLOPermissionMode(mode) {
		return "yolo", "never", "danger-full-access", &codexSandboxPolicy{
			Type: "dangerFullAccess",
		}
	}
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
	default:
		return "default", "on-request", "workspace-write", &codexSandboxPolicy{
			Type:          "workspaceWrite",
			WritableRoots: writableRoots,
			NetworkAccess: true,
		}
	}
}

func isValidCodexMode(raw string) bool {
	if contracts.IsYOLOPermissionMode(raw) {
		return true
	}
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "default", "ask", "plan", "read-only", "readonly", "accept-edits", "acceptedits", "auto-edit", "autoedits":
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
	return buildCodexConfigOptionsWithNative(models, nil, currentModel, currentEffort, currentMode)
}

func buildCodexConfigOptionsWithNative(
	models []codexModelItem,
	nativeCfg *config.CodexNativeModelConfig,
	currentModel string,
	currentEffort string,
	currentMode string,
) []*corev1.SessionConfigOption {
	return buildCodexConfigOptionsWithNativeLocalized(models, nativeCfg, currentModel, currentEffort, currentMode, i18n.LocaleZhCN)
}

func buildCodexConfigOptionsWithNativeLocalized(
	models []codexModelItem,
	nativeCfg *config.CodexNativeModelConfig,
	currentModel string,
	currentEffort string,
	currentMode string,
	locale string,
) []*corev1.SessionConfigOption {
	loc := i18n.ResolveLocale(locale)
	var opts []*corev1.SessionConfigOption

	currentModel = strings.TrimSpace(currentModel)
	configured := nativeCfg.ConfiguredModels()

	// 先建立内置 model/list 索引，方便识别哪些第三方配置模型需要显式注入选择器。
	builtinByID := make(map[string]*codexModelItem, len(models))
	for idx := range models {
		m := &models[idx]
		if m.Hidden {
			continue
		}
		if v := strings.TrimSpace(m.Model); v != "" {
			builtinByID[strings.ToLower(v)] = m
		}
		if id := strings.TrimSpace(m.ID); id != "" {
			if _, ok := builtinByID[strings.ToLower(id)]; !ok {
				builtinByID[strings.ToLower(id)] = m
			}
		}
	}

	var customChoices []*corev1.SessionConfigChoice
	var syntheticActive *codexModelItem
	seenCustom := make(map[string]struct{}, len(configured))
	configuredDefaultModel := ""

	for _, cm := range configured {
		mid := strings.TrimSpace(cm.ModelID)
		if mid == "" {
			continue
		}
		low := strings.ToLower(mid)
		if cm.IsDefault && configuredDefaultModel == "" {
			configuredDefaultModel = mid
		}
		if _, dup := seenCustom[low]; dup {
			continue
		}
		seenCustom[low] = struct{}{}

		// 即使同名存在于 builtinByID，只要绑定了第三方非 openai 提供商也归入自定义配置置顶展示。
		isThirdParty := cm.ProviderID != "" && !strings.EqualFold(cm.ProviderID, "openai")
		if _, inBuiltin := builtinByID[low]; inBuiltin && !isThirdParty {
			continue
		}

		label := strings.TrimSpace(cm.DisplayName)
		if label == "" {
			label = mid
		}
		group := i18n.T(loc, "config_options.custom_config", nil)
		desc := i18n.T(loc, "config_options.custom_config_model", nil)
		if pn := strings.TrimSpace(cm.ProviderName); pn != "" {
			group = i18n.T(loc, "config_options.custom_provider_group", map[string]string{"provider": pn})
			desc = i18n.T(loc, "config_options.third_party_provider_desc", map[string]string{"provider": pn})
		} else if pid := strings.TrimSpace(cm.ProviderID); pid != "" {
			group = i18n.T(loc, "config_options.custom_provider_group", map[string]string{"provider": pid})
			desc = i18n.T(loc, "config_options.third_party_provider_desc", map[string]string{"provider": pid})
		}
		customChoices = append(customChoices, &corev1.SessionConfigChoice{
			Value:         mid,
			Label:         label,
			Description:   desc,
			Group:         group,
			DefaultEffort: strings.TrimSpace(cm.ReasoningEffort),
		})
		if syntheticActive == nil && (strings.EqualFold(mid, currentModel) || (currentModel == "" && cm.IsDefault)) {
			syntheticActive = &codexModelItem{
				ID:                     mid,
				Model:                  mid,
				DisplayName:            label,
				Description:            desc,
				DefaultReasoningEffort: cm.ReasoningEffort,
				IsDefault:              cm.IsDefault,
			}
		}
	}

	if currentModel == "" && configuredDefaultModel != "" {
		currentModel = configuredDefaultModel
	}

	var modelChoices []*corev1.SessionConfigChoice
	var activeModel *codexModelItem
	hasCustomChoices := len(customChoices) > 0
	addedValues := make(map[string]struct{}, len(customChoices)+len(models))
	for _, ch := range customChoices {
		modelChoices = append(modelChoices, ch)
		addedValues[strings.ToLower(ch.Value)] = struct{}{}
	}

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
		low := strings.ToLower(val)
		if _, alreadyAdded := addedValues[low]; !alreadyAdded {
			label := strings.TrimSpace(m.DisplayName)
			if label == "" {
				label = val
			}
			group := ""
			if hasCustomChoices {
				group = i18n.T(loc, "config_options.openai_builtin", nil)
			}
			choice := &corev1.SessionConfigChoice{
				Value:         val,
				Label:         label,
				Description:   strings.TrimSpace(m.Description),
				Group:         group,
				DefaultEffort: strings.TrimSpace(m.DefaultReasoningEffort),
			}
			if perModelEfforts := buildCodexEffortChoicesForModel(m, loc); len(perModelEfforts) > 0 {
				choice.EffortChoices = perModelEfforts
				choice.EffortProbed = true
			}
			modelChoices = append(modelChoices, choice)
			addedValues[low] = struct{}{}
		}
		if currentModel != "" && (strings.EqualFold(val, currentModel) || strings.EqualFold(m.ID, currentModel)) {
			activeModel = m
		} else if activeModel == nil && syntheticActive == nil && m.IsDefault {
			activeModel = m
		}
	}
	if activeModel == nil && syntheticActive != nil {
		activeModel = syntheticActive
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
			Name:         i18n.T(loc, "config_options.model", nil),
			Category:     "model",
			Kind:         "select",
			CurrentValue: currentModel,
			Choices:      modelChoices,
		})
	}

	effortChoices := buildCodexEffortChoicesForModel(activeModel, loc)
	if len(effortChoices) == 0 {
		for _, val := range []string{"low", "medium", "high", "xhigh"} {
			effortChoices = append(effortChoices, &corev1.SessionConfigChoice{
				Value: val,
				Label: claudeEffortDisplayLabelLocalized(val, loc),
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
		Name:         i18n.T(loc, "config_options.thought_level", nil),
		Category:     "thought_level",
		Kind:         "select",
		CurrentValue: effVal,
		Choices:      effortChoices,
	})

	normMode, _, _, _ := mapVerdorModeToCodex(currentMode, nil)
	opts = append(opts, &corev1.SessionConfigOption{
		Id:           "mode",
		Name:         i18n.T(loc, "config_options.permission_mode", nil),
		Category:     "mode",
		Kind:         "select",
		CurrentValue: normMode,
		Choices: []*corev1.SessionConfigChoice{
			{Value: "default", Label: i18n.T(loc, "config_options.claude_mode_default", nil), Description: i18n.T(loc, "config_options.codex_mode_default_desc", nil)},
			{Value: "accept-edits", Label: i18n.T(loc, "config_options.claude_mode_accept_edits", nil), Description: i18n.T(loc, "config_options.codex_mode_accept_edits_desc", nil)},
			{Value: "plan", Label: i18n.T(loc, "config_options.claude_mode_plan", nil), Description: i18n.T(loc, "config_options.codex_mode_plan_desc", nil)},
			{Value: "yolo", Label: i18n.T(loc, "config_options.claude_mode_yolo", nil), Description: i18n.T(loc, "config_options.codex_mode_yolo_desc", nil)},
		},
	})

	return opts
}

func buildCodexEffortChoicesForModel(m *codexModelItem, locale string) []*corev1.SessionConfigChoice {
	if m == nil || len(m.SupportedReasoningEffort) == 0 {
		return nil
	}
	out := make([]*corev1.SessionConfigChoice, 0, len(m.SupportedReasoningEffort))
	for _, ef := range m.SupportedReasoningEffort {
		val := strings.TrimSpace(ef.ReasoningEffort)
		if val == "" {
			continue
		}
		out = append(out, &corev1.SessionConfigChoice{
			Value:       val,
			Label:       claudeEffortDisplayLabelLocalized(strings.ToLower(val), locale),
			Description: strings.TrimSpace(ef.Description),
		})
	}
	return out
}

func codexTokenUsageChangedAccountNeedsAuth(accResp *codexGetAccountResponse) bool {
	if accResp == nil {
		return false
	}
	trimmed := strings.TrimSpace(string(accResp.Account))
	hasAccount := trimmed != "" && trimmed != "null"
	return !hasAccount && accResp.RequiresOpenaiAuth
}

// ==============================
// 私有 Codex 订阅配额协议解码（design/0056 §三.2）
// ==============================

type codexRateLimitWindow struct {
	UsedPercent         *float64        `json:"usedPercent"`
	UsedPercentSnake    *float64        `json:"used_percent"`
	WindowDurationMins  *uint32         `json:"windowDurationMins"`
	WindowDurationSnake *uint32         `json:"window_duration_mins"`
	ResetsAt            json.RawMessage `json:"resetsAt"`
	ResetsAtSnake       json.RawMessage `json:"resets_at"`
}

func (w *codexRateLimitWindow) effectiveUsedPercent() (float64, bool) {
	if w == nil {
		return 0, false
	}
	var raw float64
	switch {
	case w.UsedPercent != nil:
		raw = *w.UsedPercent
	case w.UsedPercentSnake != nil:
		raw = *w.UsedPercentSnake
	default:
		return 0, false
	}
	if math.IsNaN(raw) || math.IsInf(raw, 0) || raw < 0 || raw > 100 {
		return 0, false
	}
	return raw, true
}

func (w *codexRateLimitWindow) effectiveDurationMins() uint32 {
	if w == nil {
		return 0
	}
	if w.WindowDurationMins != nil && *w.WindowDurationMins > 0 {
		return *w.WindowDurationMins
	}
	if w.WindowDurationSnake != nil && *w.WindowDurationSnake > 0 {
		return *w.WindowDurationSnake
	}
	return 0
}

func codexWindowIDAndLabel(durationMins uint32, fallbackSlot string) (string, string) {
	switch durationMins {
	case 300:
		return "five_hour", "5 小时"
	case 10080:
		return "seven_day", "7 天"
	case 0:
		if fallbackSlot == "" {
			return "quota_window", "额度窗口"
		}
		return "window_" + fallbackSlot, "额度窗口"
	default:
		wid := fmt.Sprintf("window_%dm", durationMins)
		if durationMins >= 1440 && durationMins%1440 == 0 {
			return wid, fmt.Sprintf("%d 天", durationMins/1440)
		}
		if durationMins >= 60 && durationMins%60 == 0 {
			return wid, fmt.Sprintf("%d 小时", durationMins/60)
		}
		return wid, fmt.Sprintf("%d 分钟", durationMins)
	}
}

func (w *codexRateLimitWindow) effectiveResetsAtUnixMs() int64 {
	if w == nil {
		return 0
	}
	if ms := parseFlexibleUnixMs(w.ResetsAt); ms > 0 {
		return ms
	}
	return parseFlexibleUnixMs(w.ResetsAtSnake)
}

type codexCreditsSnapshot struct {
	HasCredits      bool            `json:"hasCredits"`
	HasCreditsSnake bool            `json:"has_credits"`
	Unlimited       bool            `json:"unlimited"`
	Balance         json.RawMessage `json:"balance"`
}

type codexRateLimitBucket struct {
	LimitID                   string                `json:"limitId"`
	LimitIDSnake              string                `json:"limit_id"`
	LimitName                 string                `json:"limitName"`
	LimitNameSnake            string                `json:"limit_name"`
	Primary                   *codexRateLimitWindow `json:"primary"`
	Secondary                 *codexRateLimitWindow `json:"secondary"`
	Credits                   *codexCreditsSnapshot `json:"credits"`
	PlanType                  string                `json:"planType"`
	PlanTypeSnake             string                `json:"plan_type"`
	OrdinaryUsageAllowed      *bool                 `json:"ordinaryUsageAllowed"`
	OrdinaryUsageAllowedSnake *bool                 `json:"ordinary_usage_allowed"`
}

func (b *codexRateLimitBucket) effectiveLimitID() string {
	if b == nil {
		return ""
	}
	if id := strings.TrimSpace(b.LimitID); id != "" {
		return id
	}
	return strings.TrimSpace(b.LimitIDSnake)
}

func (b *codexRateLimitBucket) effectiveLimitName() string {
	if b == nil {
		return ""
	}
	if n := strings.TrimSpace(b.LimitName); n != "" {
		return n
	}
	return strings.TrimSpace(b.LimitNameSnake)
}

func (b *codexRateLimitBucket) effectivePlanType() string {
	if b == nil {
		return ""
	}
	if p := strings.TrimSpace(b.PlanType); p != "" {
		return p
	}
	return strings.TrimSpace(b.PlanTypeSnake)
}

type codexRateLimitsEnvelope struct {
	RateLimits          *codexRateLimitBucket            `json:"rateLimits"`
	RateLimitsSnake     *codexRateLimitBucket            `json:"rate_limits"`
	RateLimitsByID      map[string]*codexRateLimitBucket `json:"rateLimitsByLimitId"`
	RateLimitsByIDSnake map[string]*codexRateLimitBucket `json:"rate_limits_by_limit_id"`
	// 顶层扁平形态兼容（部分版本或通知直接平铺 primary/secondary）。
	LimitID        string                `json:"limitId"`
	LimitIDSnake   string                `json:"limit_id"`
	LimitName      string                `json:"limitName"`
	LimitNameSnake string                `json:"limit_name"`
	Primary                   *codexRateLimitWindow `json:"primary"`
	Secondary                 *codexRateLimitWindow `json:"secondary"`
	Credits                   *codexCreditsSnapshot `json:"credits"`
	PlanType                  string                `json:"planType"`
	PlanTypeSnake             string                `json:"plan_type"`
	OrdinaryUsageAllowed      *bool                 `json:"ordinaryUsageAllowed"`
	OrdinaryUsageAllowedSnake *bool                 `json:"ordinary_usage_allowed"`
}

func (b *codexRateLimitBucket) effectiveOrdinaryUsageAllowed() *bool {
	if b == nil {
		return nil
	}
	if b.OrdinaryUsageAllowed != nil {
		return b.OrdinaryUsageAllowed
	}
	return b.OrdinaryUsageAllowedSnake
}

// parseCodexRateLimitsSnapshot 宽容解码 Codex `account/rateLimits/read` 响应与
// `account/rateLimits/updated` 推送载荷为脱敏只读 [corev1.ProviderQuotaSnapshot]。
//
// 按 design/0066 契约：
//   - `primary` / `secondary` 仅为位置槽位，窗口标识与展示名严格按真实 `windowDurationMins` 推导，
//     避免仅有 7 天主窗口（10080 分钟）的账号被错标为 5 小时；
//   - `rateLimitsByLimitId` 与 `rateLimits` 按 `limitId` 去重不重复计窗；
//   - `live_stream`（`account/rateLimits/updated`）显式标记 `windows_complete=false` 按补丁合并。
func parseCodexRateLimitsSnapshot(raw json.RawMessage, accountEmail string, dataSource string) *corev1.ProviderQuotaSnapshot {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return nil
	}
	var env codexRateLimitsEnvelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return nil
	}

	mainBucket := env.RateLimits
	if mainBucket == nil {
		mainBucket = env.RateLimitsSnake
	}
	if mainBucket == nil && (env.Primary != nil || env.Secondary != nil || env.Credits != nil || env.PlanType != "" || env.PlanTypeSnake != "") {
		mainBucket = &codexRateLimitBucket{
			LimitID:                   env.LimitID,
			LimitIDSnake:              env.LimitIDSnake,
			LimitName:                 env.LimitName,
			LimitNameSnake:            env.LimitNameSnake,
			Primary:                   env.Primary,
			Secondary:                 env.Secondary,
			Credits:                   env.Credits,
			PlanType:                  env.PlanType,
			PlanTypeSnake:             env.PlanTypeSnake,
			OrdinaryUsageAllowed:      env.OrdinaryUsageAllowed,
			OrdinaryUsageAllowedSnake: env.OrdinaryUsageAllowedSnake,
		}
	}

	byID := make(map[string]*codexRateLimitBucket)
	for k, v := range env.RateLimitsByID {
		if v != nil {
			byID[k] = v
		}
	}
	for k, v := range env.RateLimitsByIDSnake {
		if v != nil {
			if _, exists := byID[k]; !exists {
				byID[k] = v
			}
		}
	}

	// 若主桶缺失而 rateLimitsByLimitId 非空，优先选取 "codex"（或字典序首桶）作为主桶。
	mainKey := ""
	if mainBucket == nil && len(byID) > 0 {
		if b, ok := byID["codex"]; ok {
			mainBucket = b
			mainKey = "codex"
		} else {
			keys := make([]string, 0, len(byID))
			for k := range byID {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			mainKey = keys[0]
			mainBucket = byID[mainKey]
		}
	}

	nowMs := time.Now().UnixMilli()
	var windows []*corev1.QuotaWindow
	var planType string
	var credits *codexCreditsSnapshot
	var ordinaryUsageDisallowed bool
	hadInvalidWindow := false
	mainLimitID := ""

	appendBucketWindows := func(b *codexRateLimitBucket, isMain bool, bucketKey string) {
		if b == nil {
			return
		}
		if allowed := b.effectiveOrdinaryUsageAllowed(); allowed != nil && !*allowed {
			ordinaryUsageDisallowed = true
		}
		scope := ""
		groupID := ""
		var applicableModels []string
		slug := ""
		if !isMain {
			scope = b.effectiveLimitName()
			if scope == "" {
				scope = strings.TrimSpace(bucketKey)
			}
			slug = sanitizeQuotaWindowSlug(bucketKey)
			groupID = slug
			if lid := b.effectiveLimitID(); lid != "" && !strings.EqualFold(lid, "codex") {
				applicableModels = []string{lid}
			} else if strings.TrimSpace(bucketKey) != "" && !strings.EqualFold(bucketKey, "codex") {
				applicableModels = []string{strings.TrimSpace(bucketKey)}
			}
		}

		addWin := func(slot string, win *codexRateLimitWindow) {
			if win == nil {
				return
			}
			used, ok := win.effectiveUsedPercent()
			if !ok {
				hadInvalidWindow = true
				return
			}
			dur := win.effectiveDurationMins()
			wid, label := codexWindowIDAndLabel(dur, slot)
			if !isMain {
				wid = wid + "_" + slug
				label = scope + " · " + label
			}
			windows = append(windows, &corev1.QuotaWindow{
				WindowId:           wid,
				Label:              label,
				ScopeModel:         scope,
				UsedPercent:        used,
				WindowDurationMins: dur,
				ResetsAtUnixMs:     win.effectiveResetsAtUnixMs(),
				IsPrimary:          isMain,
				Unit:               "percent",
				GroupId:            groupID,
				ApplicableModelIds: applicableModels,
				ObservedAtUnixMs:   nowMs,
			})
		}

		addWin("primary", b.Primary)
		addWin("secondary", b.Secondary)
	}

	if mainBucket != nil {
		mainLimitID = mainBucket.effectiveLimitID()
		planType = mainBucket.effectivePlanType()
		credits = mainBucket.Credits
		appendBucketWindows(mainBucket, true, mainKey)
	}

	if len(byID) > 0 {
		keys := make([]string, 0, len(byID))
		for k := range byID {
			keys = append(keys, k)
		}
		sort.Strings(keys)

		for _, key := range keys {
			b := byID[key]
			if b == nil {
				continue
			}
			if planType == "" {
				planType = b.effectivePlanType()
			}
			if credits == nil && b.Credits != nil {
				credits = b.Credits
			}
			if key == mainKey {
				continue
			}
			bLimitID := b.effectiveLimitID()
			if mainLimitID != "" && (strings.EqualFold(key, mainLimitID) || strings.EqualFold(bLimitID, mainLimitID)) {
				continue
			}
			if mainLimitID == "" && mainBucket != nil && strings.EqualFold(key, "codex") && len(windows) > 0 {
				continue
			}
			appendBucketWindows(b, false, key)
		}
	}

	var extraUsage *corev1.ExtraUsageInfo
	if credits != nil {
		hasCreds := credits.HasCredits || credits.HasCreditsSnake
		bal, hasBal := parseFlexibleFloat(credits.Balance)
		if hasCreds || credits.Unlimited || hasBal {
			extraUsage = &corev1.ExtraUsageInfo{
				Enabled:          hasCreds || credits.Unlimited,
				RemainingCredits: bal,
				Currency:         "USD",
			}
		}
	}

	if len(windows) == 0 && planType == "" && extraUsage == nil && !ordinaryUsageDisallowed {
		return nil
	}

	src := strings.TrimSpace(dataSource)
	if src == "" {
		src = "rpc"
	}
	isPartial := strings.EqualFold(src, "live_stream")
	complete := !isPartial && !hadInvalidWindow && len(windows) > 0

	snap := &corev1.ProviderQuotaSnapshot{
		ProviderId:      "codex",
		HarnessKind:     corev1.HarnessKind_HARNESS_KIND_CODEX,
		DisplayName:     "Codex",
		IconKey:         "codex",
		AuthState:       corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED,
		SupportKind:     corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN,
		FetchStatus:     corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_OK,
		PlanLabel:           formatCodexPlanLabel(planType),
		AccountIdentityHash: contracts.ComputeQuotaAccountIdentityHash("codex", accountEmail),
		MaskedAccount:       maskQuotaAccountIdentity(accountEmail),
		Windows:         windows,
		ExtraUsage:      extraUsage,
		DataSource:      src,
		FetchedAtUnixMs: nowMs,
		WindowsComplete: proto.Bool(complete),
	}
	if ordinaryUsageDisallowed {
		snap.DiagnosticCode = "ORDINARY_USAGE_DISALLOWED"
		snap.StatusMessage = "当前账号常规额度已受限，请核对订阅状态"
	}
	return snap
}

func formatCodexPlanLabel(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "":
		return ""
	case "plus":
		return "Plus"
	case "pro":
		return "Pro"
	case "prolite", "pro_lite", "pro-lite":
		return "Pro Lite"
	case "team":
		return "Team"
	case "business":
		return "Business"
	case "enterprise":
		return "Enterprise"
	case "edu":
		return "Edu"
	case "free":
		return "Free"
	case "go":
		return "Go"
	default:
		return strings.TrimSpace(raw)
	}
}

func sanitizeQuotaWindowSlug(raw string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(strings.TrimSpace(raw)) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '_' || r == '-' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	s := strings.Trim(b.String(), "_")
	if s == "" {
		return "extra"
	}
	return s
}

func extractCodexAccountMeta(accRaw json.RawMessage) (email string, planType string, authMode string) {
	trimmed := strings.TrimSpace(string(accRaw))
	if trimmed == "" || trimmed == "null" {
		return "", "", ""
	}
	var obj struct {
		Type     string `json:"type"`
		Email    string `json:"email"`
		PlanType string `json:"planType"`
		PlanSnk  string `json:"plan_type"`
	}
	if json.Unmarshal(accRaw, &obj) != nil {
		return "", "", ""
	}
	plan := strings.TrimSpace(obj.PlanType)
	if plan == "" {
		plan = strings.TrimSpace(obj.PlanSnk)
	}
	return strings.TrimSpace(obj.Email), plan, strings.TrimSpace(obj.Type)
}
