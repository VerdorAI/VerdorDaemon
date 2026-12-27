package external

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
)

// ==============================
// 私有 Claude stream-json 双向 NDJSON 协议帧定义（design/0048 & research/0032）
// ==============================

// claudeOutboundUserFrame 封装通过 stdin 发送给 `claude -p --input-format stream-json` 的单轮用户消息帧。
type claudeOutboundUserFrame struct {
	Type    string                   `json:"type"` // 固定为 "user"
	Message claudeOutboundUserObject `json:"message"`
}

type claudeOutboundUserObject struct {
	Role    string `json:"role"` // 固定为 "user"
	Content []any  `json:"content"`
}

type claudeTextContentBlock struct {
	Type string `json:"type"` // "text"
	Text string `json:"text"`
}

type claudeImageContentBlock struct {
	Type   string                 `json:"type"` // "image"
	Source claudeImageSourceBlock `json:"source"`
}

type claudeImageSourceBlock struct {
	Type      string `json:"type"`       // "base64"
	MediaType string `json:"media_type"` // 如 "image/png"
	Data      string `json:"data"`
}

// claudeOutboundControlRequest 封装宿主主动发往子进程的控制请求（如 initialize、set_model、interrupt）。
type claudeOutboundControlRequest struct {
	Type      string `json:"type"` // 固定为 "control_request"
	RequestID string `json:"request_id"`
	Request   any    `json:"request"`
}

// claudeOutboundControlResponse 封装宿主回应子进程反向控制请求（如 can_use_tool、hook_callback）的控制响应。
type claudeOutboundControlResponse struct {
	Type     string                         `json:"type"` // 固定为 "control_response"
	Response claudeOutboundControlRespInner `json:"response"`
}

type claudeOutboundControlRespInner struct {
	Subtype   string `json:"subtype"` // "success" 或 "error"
	RequestID string `json:"request_id"`
	Response  any    `json:"response,omitempty"`
	Error     string `json:"error,omitempty"`
}

// claudeInboundFrame 表示 `claude --output-format stream-json` 输出的单行 NDJSON 帧信封。
type claudeInboundFrame struct {
	Type            string                     `json:"type"`
	Subtype         string                     `json:"subtype,omitempty"`
	SessionID       string                     `json:"session_id,omitempty"`
	Title           string                     `json:"title,omitempty"` // system/session_title_changed
	UUID            string                     `json:"uuid,omitempty"`
	ParentToolUseID string                     `json:"parent_tool_use_id,omitempty"`
	IsReplay        bool                       `json:"isReplay,omitempty"`
	Model           string                     `json:"model,omitempty"`
	PermissionMode  string                     `json:"permissionMode,omitempty"`
	// system/task_started | task_progress | task_notification 原生后台任务字段（design/0081）
	TaskID        string          `json:"task_id,omitempty"`
	ToolUseID     string          `json:"tool_use_id,omitempty"`
	Description   string          `json:"description,omitempty"`
	TaskType      string          `json:"task_type,omitempty"`
	Status        string          `json:"status,omitempty"`
	OutputFile    string          `json:"output_file,omitempty"`
	Summary       string          `json:"summary,omitempty"`
	ExitCode      *int32          `json:"exit_code,omitempty"`
	// user 帧顶层结构化工具回执（含 CronCreate 8 位 id、CronList 列表与 Bash 后台任务信息，design/0081）
	ToolUseResult json.RawMessage `json:"tool_use_result,omitempty"`
	Event           *claudeStreamEventPayload  `json:"event,omitempty"`
	Message         *claudeMessagePayload      `json:"message,omitempty"`
	CompactMetadata *claudeCompactMetadata     `json:"compact_metadata,omitempty"`
	Usage           *claudeUsagePayload        `json:"usage,omitempty"`
	TotalCostUSD    float64                    `json:"total_cost_usd,omitempty"`
	ModelUsage      map[string]claudeModelUse  `json:"modelUsage,omitempty"`
	IsError         bool                       `json:"is_error,omitempty"`
	Result          string                     `json:"result,omitempty"`
	Suggestion      string                     `json:"suggestion,omitempty"` // prompt_suggestion 原生预测下一句输入
	Errors          []string                   `json:"errors,omitempty"`
	RequestID       string                     `json:"request_id,omitempty"`
	Request         *claudeControlReqPayload   `json:"request,omitempty"`
	Response        *claudeControlRespEnvelope `json:"response,omitempty"`
}

type claudeCompactMetadata struct {
	Trigger   string `json:"trigger,omitempty"`
	PreTokens uint64 `json:"pre_tokens,omitempty"`
}

type claudeStreamEventPayload struct {
	Type         string                   `json:"type"`
	Index        int                      `json:"index,omitempty"`
	Message      *claudeMessagePayload    `json:"message,omitempty"`
	ContentBlock *claudeStreamContentInfo `json:"content_block,omitempty"`
	Delta        *claudeStreamDeltaInfo   `json:"delta,omitempty"`
}

type claudeStreamContentInfo struct {
	Type     string `json:"type"`
	ID       string `json:"id,omitempty"`
	Name     string `json:"name,omitempty"`
	Text     string `json:"text,omitempty"`
	Thinking string `json:"thinking,omitempty"`
}

type claudeStreamDeltaInfo struct {
	Type        string `json:"type"`
	Text        string `json:"text,omitempty"`
	Thinking    string `json:"thinking,omitempty"`
	PartialJSON string `json:"partial_json,omitempty"`
}

type claudeMessagePayload struct {
	ID      string               `json:"id,omitempty"`
	Role    string               `json:"role,omitempty"`
	Model   string               `json:"model,omitempty"`
	Content []claudeContentBlock `json:"content,omitempty"`
	Usage   *claudeUsagePayload  `json:"usage,omitempty"`
}

type claudeContentBlock struct {
	Type      string          `json:"type"`
	ID        string          `json:"id,omitempty"`
	Name      string          `json:"name,omitempty"`
	Input     json.RawMessage `json:"input,omitempty"`
	Text      string          `json:"text,omitempty"`
	Thinking  string          `json:"thinking,omitempty"`
	ToolUseID string          `json:"tool_use_id,omitempty"`
	Content   json.RawMessage `json:"content,omitempty"`
	IsError   bool            `json:"is_error,omitempty"`
}

type claudeUsagePayload struct {
	InputTokens              uint64 `json:"input_tokens"`
	OutputTokens             uint64 `json:"output_tokens"`
	CacheReadInputTokens     uint64 `json:"cache_read_input_tokens"`
	CacheCreationInputTokens uint64 `json:"cache_creation_input_tokens"`
}

type claudeModelUse struct {
	InputTokens              uint64  `json:"inputTokens"`
	OutputTokens             uint64  `json:"outputTokens"`
	CacheReadInputTokens     uint64  `json:"cacheReadInputTokens"`
	CacheCreationInputTokens uint64  `json:"cacheCreationInputTokens"`
	ContextWindow            uint64  `json:"contextWindow"`
	MaxOutputTokens          uint64  `json:"maxOutputTokens"`
	CostUSD                  float64 `json:"costUSD"`
}

type claudeControlReqPayload struct {
	Subtype               string            `json:"subtype"`
	ToolName              string            `json:"tool_name,omitempty"`
	Input                 json.RawMessage   `json:"input,omitempty"`
	ToolUseID             string            `json:"tool_use_id,omitempty"`
	DecisionReason        string            `json:"decision_reason,omitempty"`
	BlockedPath           string            `json:"blocked_path,omitempty"`
	PermissionSuggestions []json.RawMessage `json:"permission_suggestions,omitempty"`
	CallbackID            string            `json:"callback_id,omitempty"`
}

type claudeControlRespEnvelope struct {
	Subtype   string          `json:"subtype"`
	RequestID string          `json:"request_id"`
	Response  json.RawMessage `json:"response,omitempty"`
	Error     string          `json:"error,omitempty"`
}

// claudeInitializeResult 对应 `control_request{subtype:"initialize"}` 返回的实时能力与模型目录快照（research/0032）。
type claudeInitializeResult struct {
	Models                []claudeModelCatalogEntry   `json:"models"`
	Commands              []claudeSlashCommandEntry   `json:"commands"`
	Agents                []claudeAgentEntry          `json:"agents"`
	Account               *claudeAccountInfo          `json:"account"`
	ClaudeCodeVersion     string                      `json:"claude_code_version"`
	CurrentPermissionMode string                      `json:"current_permission_mode"`
	OutputStyle           string                      `json:"output_style"`
	AvailableOutputStyles []string                    `json:"available_output_styles"`
	FastModeState         string                    `json:"fast_mode_state"`
	Capabilities          json.RawMessage           `json:"capabilities"`
}

type claudeModelCatalogEntry struct {
	Value                    string   `json:"value"`
	ResolvedModel            string   `json:"resolvedModel"`
	DisplayName              string   `json:"displayName"`
	Description              string   `json:"description"`
	SupportsEffort           *bool    `json:"supportsEffort,omitempty"`
	SupportedEffortLevels    []string `json:"supportedEffortLevels"`
	SupportsAdaptiveThinking bool     `json:"supportsAdaptiveThinking"`
	SupportsFastMode         bool     `json:"supportsFastMode"`
	SupportsAutoMode         bool     `json:"supportsAutoMode"`
}

type claudeSlashCommandEntry struct {
	Name         string `json:"name"`
	Description  string `json:"description"`
	ArgumentHint string `json:"argumentHint"`
	Builtin      bool   `json:"builtin"`
}

type claudeAgentEntry struct {
	Name        string `json:"name"`
	Description string `json:"description"`
}

type claudeAccountInfo struct {
	TokenSource string `json:"tokenSource"`
	APIProvider string `json:"apiProvider"`
	Email       string `json:"email"`
}

// ==============================
// 私有输入编码、模式映射与磁盘定位辅助
// ==============================

// encodeClaudeUserFrame 将 [contracts.TurnInput] 编码为 Claude stream-json 用户消息帧。
// Mentions 与非图片附件通过 [harness.FormatPromptWithContext] 拼入文本块；图片附件直编为 Anthropic base64 内容块。
func encodeClaudeUserFrame(input contracts.TurnInput) (*claudeOutboundUserFrame, error) {
	textOnlyInput := contracts.TurnInput{
		TurnID:   input.TurnID,
		Prompt:   input.Prompt,
		Mentions: input.Mentions,
	}
	var imageBlocks []any
	for _, att := range input.Attachments {
		if att.Kind == corev1.AttachmentKind_ATTACHMENT_KIND_IMAGE {
			dataBytes := att.Data
			if len(dataBytes) == 0 && strings.TrimSpace(att.LocalPath) != "" {
				readBytes, err := os.ReadFile(strings.TrimSpace(att.LocalPath))
				if err != nil {
					return nil, fmt.Errorf("read image attachment %q: %w", att.LocalPath, err)
				}
				dataBytes = readBytes
			}
			if len(dataBytes) == 0 {
				return nil, fmt.Errorf("%w: image attachment %q has empty data", contracts.ErrInvalidArgument, att.Name)
			}
			mimeType := strings.TrimSpace(att.MimeType)
			if mimeType == "" {
				mimeType = inferImageMimeType(att.LocalPath, att.Name)
			}
			imageBlocks = append(imageBlocks, claudeImageContentBlock{
				Type: "image",
				Source: claudeImageSourceBlock{
					Type:      "base64",
					MediaType: mimeType,
					Data:      base64.StdEncoding.EncodeToString(dataBytes),
				},
			})
			continue
		}
		textOnlyInput.Attachments = append(textOnlyInput.Attachments, att)
	}

	promptText, err := harness.FormatPromptWithContext(textOnlyInput, harness.PromptFormatOptions{
		AllowBinaryAttachmentPathFallback: true,
	})
	if err != nil {
		return nil, err
	}

	blocks := make([]any, 0, 1+len(imageBlocks))
	if strings.TrimSpace(promptText) != "" || len(imageBlocks) == 0 {
		blocks = append(blocks, claudeTextContentBlock{
			Type: "text",
			Text: promptText,
		})
	}
	blocks = append(blocks, imageBlocks...)

	return &claudeOutboundUserFrame{
		Type: "user",
		Message: claudeOutboundUserObject{
			Role:    "user",
			Content: blocks,
		},
	}, nil
}

func inferImageMimeType(paths ...string) string {
	for _, p := range paths {
		switch strings.ToLower(filepath.Ext(strings.TrimSpace(p))) {
		case ".jpg", ".jpeg":
			return "image/jpeg"
		case ".webp":
			return "image/webp"
		case ".gif":
			return "image/gif"
		case ".png":
			return "image/png"
		}
	}
	return "image/png"
}

func mapVerdorModeToClaude(raw string) string {
	if contracts.IsYOLOPermissionMode(raw) {
		return "bypassPermissions"
	}
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "default", "ask", "manual":
		return "default"
	case "accept-edits", "acceptedits", "auto-edit", "autoedits":
		return "acceptEdits"
	case "plan", "read-only", "readonly":
		return "plan"
	case "dont-ask", "dontask":
		return "dontAsk"
	case "auto":
		return "auto"
	default:
		return ""
	}
}

func mapClaudeModeToVerdor(raw string) string {
	switch strings.TrimSpace(raw) {
	case "acceptEdits":
		return "accept-edits"
	case "plan":
		return "plan"
	case "dontAsk":
		return "dont-ask"
	case "bypassPermissions":
		return "yolo"
	case "auto":
		return "accept-edits"
	default:
		return "default"
	}
}

func mapThoughtLevelToClaudeBudget(raw string) (level string, tokens int, ok bool) {
	norm := strings.ToLower(strings.TrimSpace(raw))
	switch norm {
	case "off", "none":
		return "off", 0, true
	case "minimal":
		return "minimal", 2000, true
	case "low":
		return "low", 4000, true
	case "medium", "standard", "balanced":
		return "medium", 8000, true
	case "high", "deep":
		return "high", 16000, true
	case "xhigh", "extra_high", "extra-high", "maximum":
		return "xhigh", 32000, true
	case "max", "ultra":
		return "max", 64000, true
	default:
		return "", 0, false
	}
}

func buildClaudeConfigOptions(
	initRes *claudeInitializeResult,
	currentModel string,
	currentThought string,
	currentMode string,
) []*corev1.SessionConfigOption {
	return buildClaudeConfigOptionsWithConfigured(initRes, nil, "", currentModel, currentThought, currentMode)
}

func buildClaudeConfigOptionsWithConfigured(
	initRes *claudeInitializeResult,
	configuredModels []config.ClaudeConfiguredModel,
	configuredDefaultModel string,
	currentModel string,
	currentThought string,
	currentMode string,
) []*corev1.SessionConfigOption {
	return buildClaudeConfigOptionsWithConfiguredLocalized(initRes, configuredModels, configuredDefaultModel, currentModel, currentThought, currentMode, i18n.LocaleZhCN)
}

func buildClaudeConfigOptionsWithConfiguredLocalized(
	initRes *claudeInitializeResult,
	configuredModels []config.ClaudeConfiguredModel,
	configuredDefaultModel string,
	currentModel string,
	currentThought string,
	currentMode string,
	locale string,
) []*corev1.SessionConfigOption {
	loc := i18n.ResolveLocale(locale)
	var opts []*corev1.SessionConfigOption

	currentModel = strings.TrimSpace(currentModel)
	configuredDefaultModel = strings.TrimSpace(configuredDefaultModel)

	builtinValues := make(map[string]struct{})
	if initRes != nil {
		for idx := range initRes.Models {
			m := &initRes.Models[idx]
			if v := strings.TrimSpace(m.Value); v != "" {
				builtinValues[strings.ToLower(v)] = struct{}{}
			}
			if r := strings.TrimSpace(m.ResolvedModel); r != "" {
				builtinValues[strings.ToLower(r)] = struct{}{}
			}
		}
	}

	var customChoices []*corev1.SessionConfigChoice
	seenCustom := make(map[string]struct{}, len(configuredModels))
	for _, cm := range configuredModels {
		mid := strings.TrimSpace(cm.ModelID)
		if mid == "" {
			continue
		}
		low := strings.ToLower(mid)
		if _, dup := seenCustom[low]; dup {
			continue
		}
		seenCustom[low] = struct{}{}
		if _, inBuiltin := builtinValues[low]; inBuiltin {
			continue
		}
		label := strings.TrimSpace(cm.DisplayName)
		if label == "" {
			label = mid
		}
		desc := strings.TrimSpace(cm.Description)
		if desc == "" {
			desc = i18n.T(loc, "config_options.custom_config_model", nil)
		}
		customChoices = append(customChoices, &corev1.SessionConfigChoice{
			Value:       mid,
			Label:       label,
			Description: desc,
			Group:       i18n.T(loc, "config_options.custom_config", nil),
		})
	}

	if currentModel == "" && configuredDefaultModel != "" {
		currentModel = configuredDefaultModel
	}

	var modelChoices []*corev1.SessionConfigChoice
	var activeModelEntry *claudeModelCatalogEntry
	hasCustom := len(customChoices) > 0
	addedValues := make(map[string]struct{}, len(customChoices)+8)
	for _, ch := range customChoices {
		modelChoices = append(modelChoices, ch)
		addedValues[strings.ToLower(ch.Value)] = struct{}{}
	}

	if initRes != nil {
		for idx := range initRes.Models {
			m := &initRes.Models[idx]
			val := strings.TrimSpace(m.Value)
			if val == "" {
				continue
			}
			label := strings.TrimSpace(m.DisplayName)
			if label == "" {
				label = val
			}
			low := strings.ToLower(val)
			if _, exists := addedValues[low]; !exists {
				group := ""
				if hasCustom {
					group = i18n.T(loc, "config_options.anthropic_builtin", nil)
				}
				choice := &corev1.SessionConfigChoice{
					Value:       val,
					Label:       label,
					Description: strings.TrimSpace(m.Description),
					Group:       group,
				}
				if len(m.SupportedEffortLevels) > 0 {
					choice.EffortChoices = buildClaudeEffortChoices(m.SupportedEffortLevels, loc)
					choice.EffortProbed = true
				} else if m.SupportsEffort != nil && !*m.SupportsEffort {
					choice.EffortProbed = true
				}
				modelChoices = append(modelChoices, choice)
				addedValues[low] = struct{}{}
			}
			if activeModelEntry == nil && currentModel != "" &&
				(strings.EqualFold(val, currentModel) || strings.EqualFold(m.ResolvedModel, currentModel)) {
				activeModelEntry = m
			}
		}
		if activeModelEntry == nil && currentModel == "" && len(initRes.Models) > 0 {
			activeModelEntry = &initRes.Models[0]
		}
	}
	if currentModel == "" && activeModelEntry != nil {
		currentModel = strings.TrimSpace(activeModelEntry.Value)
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

	// 思考深度档位：优先消费当前模型上报的 supportedEffortLevels；若显式声明不支持则诚实省略。
	activeExplicitNoEffort := activeModelEntry != nil &&
		activeModelEntry.SupportsEffort != nil &&
		!*activeModelEntry.SupportsEffort &&
		len(activeModelEntry.SupportedEffortLevels) == 0
	if !activeExplicitNoEffort {
		effortLevels := []string{"low", "medium", "high", "max"}
		if activeModelEntry != nil && len(activeModelEntry.SupportedEffortLevels) > 0 {
			effortLevels = activeModelEntry.SupportedEffortLevels
		}
		effortChoices := buildClaudeEffortChoices(effortLevels, loc)
		if currentThought == "" {
			currentThought = "medium"
		}
		opts = append(opts, &corev1.SessionConfigOption{
			Id:           "thought_level",
			Name:         i18n.T(loc, "config_options.thought_level", nil),
			Category:     "thought_level",
			Kind:         "select",
			CurrentValue: currentThought,
			Choices:      effortChoices,
		})
	}

	modeVal := mapClaudeModeToVerdor(mapVerdorModeToClaude(currentMode))
	if currentMode == "" && initRes != nil && strings.TrimSpace(initRes.CurrentPermissionMode) != "" {
		modeVal = mapClaudeModeToVerdor(initRes.CurrentPermissionMode)
	}
	opts = append(opts, &corev1.SessionConfigOption{
		Id:           "mode",
		Name:         i18n.T(loc, "config_options.permission_mode", nil),
		Category:     "mode",
		Kind:         "select",
		CurrentValue: modeVal,
		Choices: []*corev1.SessionConfigChoice{
			{Value: "default", Label: i18n.T(loc, "config_options.claude_mode_default", nil), Description: i18n.T(loc, "config_options.claude_mode_default_desc", nil)},
			{Value: "accept-edits", Label: i18n.T(loc, "config_options.claude_mode_accept_edits", nil), Description: i18n.T(loc, "config_options.claude_mode_accept_edits_desc", nil)},
			{Value: "plan", Label: i18n.T(loc, "config_options.claude_mode_plan", nil), Description: i18n.T(loc, "config_options.claude_mode_plan_desc", nil)},
			{Value: "dont-ask", Label: i18n.T(loc, "config_options.claude_mode_dont_ask", nil), Description: i18n.T(loc, "config_options.claude_mode_dont_ask_desc", nil)},
			{Value: "yolo", Label: i18n.T(loc, "config_options.claude_mode_yolo", nil), Description: i18n.T(loc, "config_options.claude_mode_yolo_desc", nil)},
		},
	})

	return opts
}

func buildClaudeEffortChoices(levels []string, locale string) []*corev1.SessionConfigChoice {
	withOff := make([]string, 0, len(levels)+1)
	withOff = append(withOff, "off")
	withOff = append(withOff, levels...)
	effortChoices := make([]*corev1.SessionConfigChoice, 0, len(withOff))
	seenEff := make(map[string]struct{}, len(withOff))
	for _, lv := range withOff {
		norm := strings.ToLower(strings.TrimSpace(lv))
		if norm == "" {
			continue
		}
		if _, dup := seenEff[norm]; dup {
			continue
		}
		seenEff[norm] = struct{}{}
		effortChoices = append(effortChoices, &corev1.SessionConfigChoice{
			Value: norm,
			Label: claudeEffortDisplayLabelLocalized(norm, locale),
		})
	}
	return effortChoices
}

func claudeEffortDisplayLabel(level string) string {
	return claudeEffortDisplayLabelLocalized(level, i18n.LocaleZhCN)
}

func claudeEffortDisplayLabelLocalized(level, locale string) string {
	loc := i18n.ResolveLocale(locale)
	switch level {
	case "off":
		return i18n.T(loc, "config_options.effort_off", nil)
	case "minimal":
		return i18n.T(loc, "config_options.effort_minimal", nil)
	case "low":
		return i18n.T(loc, "config_options.effort_low", nil)
	case "medium":
		return i18n.T(loc, "config_options.effort_medium", nil)
	case "high":
		return i18n.T(loc, "config_options.effort_high", nil)
	case "xhigh":
		return i18n.T(loc, "config_options.effort_xhigh", nil)
	case "max":
		return i18n.T(loc, "config_options.effort_max", nil)
	default:
		return level
	}
}

func buildClaudeSlashCommands(initRes *claudeInitializeResult) []*corev1.SlashCommandInfo {
	if initRes == nil || len(initRes.Commands) == 0 {
		return nil
	}
	out := make([]*corev1.SlashCommandInfo, 0, len(initRes.Commands))
	for _, cmd := range initRes.Commands {
		name := strings.TrimPrefix(strings.TrimSpace(cmd.Name), "/")
		if name == "" {
			continue
		}
		out = append(out, &corev1.SlashCommandInfo{
			Name:        name,
			Description: strings.TrimSpace(cmd.Description),
			Usage:       strings.TrimSpace(cmd.ArgumentHint),
			Available:   true,
			Source:      "claude-code",
		})
	}
	return out
}

// escapeClaudeProjectDirName 按 Claude Code 官方规则将工作区路径转为项目目录名：
// 所有非 `[A-Za-z0-9]` 字符统一替换为 `-`（design/0048 §二.5）。
func escapeClaudeProjectDirName(cwd string) string {
	cleaned := strings.TrimSpace(cwd)
	if cleaned == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(cleaned))
	for i := 0; i < len(cleaned); i++ {
		ch := cleaned[i]
		isAlphaNum := (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9')
		if isAlphaNum {
			b.WriteByte(ch)
		} else {
			b.WriteByte('-')
		}
	}
	return b.String()
}

// claudeProjectCandidateDirs 枚举 `<homeDir>/.claude/projects/<escaped-cwd>` 候选目录，
// 同时覆盖原始路径与 `filepath.EvalSymlinks` 真实路径以兼容 macOS `/var` -> `/private/var`（design/0048 §二.5）。
func claudeProjectCandidateDirs(homeDir string, cwds ...string) []string {
	trimmedHome := strings.TrimSpace(homeDir)
	if trimmedHome == "" {
		if h, err := os.UserHomeDir(); err == nil {
			trimmedHome = h
		}
	}
	if trimmedHome == "" {
		return nil
	}
	projectsRoot := filepath.Join(trimmedHome, ".claude", "projects")
	seen := make(map[string]struct{})
	var dirs []string
	addCWD := func(raw string) {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			return
		}
		cleaned := filepath.Clean(trimmed)
		if abs, err := filepath.Abs(cleaned); err == nil {
			cleaned = abs
		}
		for _, candPath := range []string{cleaned} {
			escaped := escapeClaudeProjectDirName(candPath)
			if escaped == "" {
				continue
			}
			dir := filepath.Join(projectsRoot, escaped)
			if _, dup := seen[dir]; !dup {
				seen[dir] = struct{}{}
				dirs = append(dirs, dir)
			}
		}
		if resolved, err := filepath.EvalSymlinks(cleaned); err == nil && resolved != "" && resolved != cleaned {
			escaped := escapeClaudeProjectDirName(filepath.Clean(resolved))
			if escaped != "" {
				dir := filepath.Join(projectsRoot, escaped)
				if _, dup := seen[dir]; !dup {
					seen[dir] = struct{}{}
					dirs = append(dirs, dir)
				}
			}
		}
	}
	for _, c := range cwds {
		addCWD(c)
	}
	return dirs
}

func validateSafeClaudeSessionID(extSessionID string) (string, error) {
	trimmed := strings.TrimSpace(extSessionID)
	if trimmed == "" {
		return "", fmt.Errorf("%w: empty claude external session id", contracts.ErrInvalidArgument)
	}
	if strings.ContainsAny(trimmed, `/\`) || strings.Contains(trimmed, "..") || trimmed == "." {
		return "", fmt.Errorf("%w: unsafe claude external session id %q", contracts.ErrInvalidArgument, extSessionID)
	}
	return trimmed, nil
}

// resolveClaudeSessionJSONLPath 安全定位 Claude 本地持久化会话 JSONL 文件，
// 逐层使用 `os.Lstat` 验证父目录与目标文件均非符号链接（incidents/0007）。
func resolveClaudeSessionJSONLPath(homeDir, extSessionID string, cwds ...string) (string, error) {
	safeID, err := validateSafeClaudeSessionID(extSessionID)
	if err != nil {
		return "", err
	}
	targetName := safeID + ".jsonl"
	for _, dir := range claudeProjectCandidateDirs(homeDir, cwds...) {
		dirInfo, dErr := os.Lstat(dir)
		if dErr != nil || !dirInfo.IsDir() || dirInfo.Mode()&os.ModeSymlink != 0 {
			continue
		}
		cand := filepath.Join(dir, targetName)
		fInfo, fErr := os.Lstat(cand)
		if fErr != nil || fInfo.Mode()&os.ModeSymlink != 0 || !fInfo.Mode().IsRegular() {
			continue
		}
		return cand, nil
	}
	return "", os.ErrNotExist
}

// ==============================
// 私有 Claude Code 订阅配额事件与 OAuth Usage 解码（design/0056 §三.2）
// ==============================

type claudeQuotaWindowPayload struct {
	Utilization *float64        `json:"utilization"`
	ResetsAt    json.RawMessage `json:"resets_at"`
	ResetsAtCC  json.RawMessage `json:"resetsAt"`
}

func (w *claudeQuotaWindowPayload) effectiveResetsAtUnixMs() int64 {
	if w == nil {
		return 0
	}
	if ms := parseFlexibleUnixMs(w.ResetsAt); ms > 0 {
		return ms
	}
	return parseFlexibleUnixMs(w.ResetsAtCC)
}

type claudeExtraUsagePayload struct {
	Enabled          *bool    `json:"enabled"`
	IsEnabled        *bool    `json:"is_enabled"`
	UsedAmount       *float64 `json:"used_amount"`
	LimitAmount      *float64 `json:"limit_amount"`
	UsedCredits      *float64 `json:"used_credits"`
	MonthlyLimit     *float64 `json:"monthly_limit"`
	RemainingCredits *float64 `json:"remaining_credits"`
	Currency         string   `json:"currency"`
}

type claudeQuotaBody struct {
	FiveHour          *claudeQuotaWindowPayload `json:"five_hour"`
	SevenDay          *claudeQuotaWindowPayload `json:"seven_day"`
	SevenDaySonnet    *claudeQuotaWindowPayload `json:"seven_day_sonnet"`
	SevenDayOpus      *claudeQuotaWindowPayload `json:"seven_day_opus"`
	SevenDayOAuthApps *claudeQuotaWindowPayload `json:"seven_day_oauth_apps"`
	ExtraUsage        *claudeExtraUsagePayload  `json:"extra_usage"`
	// 单窗口流事件形态（部分 Claude Code stream-json 版本在 rate_limit_info 中上报）。
	RateLimitType   string          `json:"rateLimitType"`
	RateLimitTypeSn string          `json:"rate_limit_type"`
	Utilization     *float64        `json:"utilization"`
	ResetsAt        json.RawMessage `json:"resets_at"`
	ResetsAtCC      json.RawMessage `json:"resetsAt"`
	Status          string          `json:"status"`
}

type claudeRateLimitEnvelope struct {
	Type          string           `json:"type"`
	RateLimitInfo *claudeQuotaBody `json:"rate_limit_info"`
	claudeQuotaBody
}

func normalizeClaudeUtilization(v float64) float64 {
	if v <= 0 {
		return 0
	}
	if v <= 1.0 {
		return clampQuotaPercent(math.Round(v*10000) / 100)
	}
	return clampQuotaPercent(v)
}

func appendClaudeQuotaWindow(
	windows *[]*corev1.QuotaWindow,
	w *claudeQuotaWindowPayload,
	windowID string,
	label string,
	scopeModel string,
	durationMins uint32,
	isPrimary bool,
) {
	if w == nil || w.Utilization == nil {
		return
	}
	*windows = append(*windows, &corev1.QuotaWindow{
		WindowId:           windowID,
		Label:              label,
		ScopeModel:         scopeModel,
		UsedPercent:        normalizeClaudeUtilization(*w.Utilization),
		WindowDurationMins: durationMins,
		ResetsAtUnixMs:     w.effectiveResetsAtUnixMs(),
		IsPrimary:          isPrimary,
		Unit:               "percent",
	})
}

func parseClaudeExtraUsage(p *claudeExtraUsagePayload) *corev1.ExtraUsageInfo {
	if p == nil {
		return nil
	}
	enabled := false
	if p.IsEnabled != nil {
		enabled = *p.IsEnabled
	} else if p.Enabled != nil {
		enabled = *p.Enabled
	}
	var used, limit, remaining float64
	if p.UsedAmount != nil {
		used = *p.UsedAmount
	} else if p.UsedCredits != nil {
		used = *p.UsedCredits
	}
	if p.LimitAmount != nil {
		limit = *p.LimitAmount
	} else if p.MonthlyLimit != nil {
		limit = *p.MonthlyLimit
	}
	if p.RemainingCredits != nil {
		remaining = *p.RemainingCredits
	}
	currency := strings.TrimSpace(p.Currency)
	if currency == "" && (enabled || used > 0 || limit > 0 || remaining > 0) {
		currency = "USD"
	}
	return &corev1.ExtraUsageInfo{
		Enabled:          enabled,
		UsedAmount:       used,
		LimitAmount:      limit,
		Currency:         currency,
		RemainingCredits: remaining,
	}
}

// parseClaudeRateLimitEvent 宽容解析 Claude Code `stream-json` 的 `type == "rate_limit_event"` 帧
// （兼容顶层与嵌套 `rate_limit_info` 两种形态）为脱敏 [corev1.ProviderQuotaSnapshot]。
func parseClaudeRateLimitEvent(raw json.RawMessage) *corev1.ProviderQuotaSnapshot {
	return parseClaudeQuotaPayload(raw, "live_stream", "")
}

func parseClaudeQuotaPayload(raw json.RawMessage, dataSource string, planLabel string) *corev1.ProviderQuotaSnapshot {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return nil
	}
	var env claudeRateLimitEnvelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return nil
	}
	if env.Type != "" && env.Type != "rate_limit_event" {
		return nil
	}

	pickWindow := func(nested, top *claudeQuotaWindowPayload) *claudeQuotaWindowPayload {
		if nested != nil {
			return nested
		}
		return top
	}
	var nested claudeQuotaBody
	if env.RateLimitInfo != nil {
		nested = *env.RateLimitInfo
	}

	var windows []*corev1.QuotaWindow
	appendClaudeQuotaWindow(&windows, pickWindow(nested.FiveHour, env.FiveHour), "five_hour", "5 小时窗口", "", 300, true)
	appendClaudeQuotaWindow(&windows, pickWindow(nested.SevenDay, env.SevenDay), "seven_day", "本周额度", "", 10080, true)
	appendClaudeQuotaWindow(&windows, pickWindow(nested.SevenDaySonnet, env.SevenDaySonnet), "seven_day_sonnet", "Sonnet 本周", "Sonnet", 10080, false)
	appendClaudeQuotaWindow(&windows, pickWindow(nested.SevenDayOpus, env.SevenDayOpus), "seven_day_opus", "Opus 本周", "Opus", 10080, false)
	appendClaudeQuotaWindow(&windows, pickWindow(nested.SevenDayOAuthApps, env.SevenDayOAuthApps), "seven_day_oauth_apps", "OAuth 应用本周", "", 10080, false)

	// 兼容单窗口扁平 rate_limit_info 形态（rateLimitType + utilization + resetsAt）。
	if len(windows) == 0 {
		src := &env.claudeQuotaBody
		if env.RateLimitInfo != nil && (env.RateLimitInfo.Utilization != nil || env.RateLimitInfo.RateLimitType != "" || env.RateLimitInfo.RateLimitTypeSn != "") {
			src = env.RateLimitInfo
		}
		if src.Utilization != nil {
			rlType := strings.ToLower(strings.TrimSpace(src.RateLimitType))
			if rlType == "" {
				rlType = strings.ToLower(strings.TrimSpace(src.RateLimitTypeSn))
			}
			w := &claudeQuotaWindowPayload{
				Utilization: src.Utilization,
				ResetsAt:    src.ResetsAt,
				ResetsAtCC:  src.ResetsAtCC,
			}
			switch rlType {
			case "seven_day", "7d", "weekly":
				appendClaudeQuotaWindow(&windows, w, "seven_day", "本周额度", "", 10080, true)
			case "seven_day_sonnet":
				appendClaudeQuotaWindow(&windows, w, "seven_day_sonnet", "Sonnet 本周", "Sonnet", 10080, false)
			case "seven_day_opus":
				appendClaudeQuotaWindow(&windows, w, "seven_day_opus", "Opus 本周", "Opus", 10080, false)
			default:
				appendClaudeQuotaWindow(&windows, w, "five_hour", "5 小时窗口", "", 300, true)
			}
		}
	}

	extraPayload := nested.ExtraUsage
	if extraPayload == nil {
		extraPayload = env.ExtraUsage
	}
	extraUsage := parseClaudeExtraUsage(extraPayload)

	if len(windows) == 0 && extraUsage == nil {
		return nil
	}

	srcName := strings.TrimSpace(dataSource)
	if srcName == "" {
		srcName = "live_stream"
	}

	return &corev1.ProviderQuotaSnapshot{
		ProviderId:      "claude-code",
		HarnessKind:     corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
		DisplayName:     "Claude Code",
		IconKey:         "claude-code",
		AuthState:       corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED,
		SupportKind:     corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN,
		FetchStatus:     corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_OK,
		PlanLabel:       strings.TrimSpace(planLabel),
		Windows:         windows,
		ExtraUsage:      extraUsage,
		DataSource:      srcName,
		FetchedAtUnixMs: time.Now().UnixMilli(),
	}
}
