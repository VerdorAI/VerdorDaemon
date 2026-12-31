package platformai

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
	"github.com/bamboo-services/bamboo-messages/bamboo"
	"github.com/bamboo-services/bamboo-messages/provider"
)

// ==============================
// 导出平台内置高阶能力枚举、契约与默认实现
// ==============================

// FeatureKey 标识平台内置高阶能力的子能力键名（对应 settings.json 的 bamboo_capabilities.features）。
type FeatureKey string

const (
	FeatureAutoTitle             FeatureKey = "auto_title"              // 自动生成会话标题
	FeatureAutoTag               FeatureKey = "auto_tag"                // AI 协同打标建议
	FeatureNextActionSuggestions FeatureKey = "next_action_suggestions" // 对话结束后下一步推荐直发按钮
	FeaturePostTurnBundle        FeatureKey = "post_turn_bundle"        // 回合后单次合并对话整理（内部调用标识）
	FeatureContextSummary        FeatureKey = "context_summary"         // 长对话摘要与压缩辅助
	FeatureCommitAssist          FeatureKey = "commit_assist"           // Git 提交信息建议
	FeatureDiagnosticAssist      FeatureKey = "diagnostic_assist"       // 故障日志人话归因
)

const (
	defaultInvokeTimeout   = 15 * time.Second
	defaultInvokeMaxTokens = 1024
	hardMaxInvokeTokens    = 4096
)

// InvokeRequest 描述一次无会话污染、零破坏性写工具的轻量平台 AI 调用参数。
type InvokeRequest struct {
	job              *Assistance
	bundleJob        *PostTurnGrant
	Feature          FeatureKey    // 目标子能力标识
	IncludedFeatures []FeatureKey  // 可选：合并整理调用中实际生效的子能力键名列表
	Trigger          string        // 触发来源（"auto" | "manual" | "test"）
	SystemPrompt     string        // 系统指令
	UserPrompt       string        // 用户/上下文输入文本
	ResponseFormat   string        // 可选响应格式（如 "json_object" 或 "text"）
	MaxTokens        int64         // 可选最大输出 Token（默认 1024，上限 4096）
	Timeout          time.Duration // 可选超时（默认 15s）
	Temperature      *float64      // 可选采样温度
}

// InvokeResult 表示单次内置高阶能力调用的结构化结果与用量统计。
type InvokeResult struct {
	Text         string
	ProviderID   string
	ModelID      string
	InputTokens  uint64
	OutputTokens uint64
	LatencyMs    int64
}

// Service 定义 VerdorDaemon 内部子系统调用平台内置高阶能力的统一契约。
type Service interface {
	// IsFeatureEnabled 快速校验总开关、目标子能力开关及底层模型凭据是否就绪。
	IsFeatureEnabled(ctx context.Context, feature FeatureKey) bool

	// Invoke 执行一次无会话污染的轻量推理调用；未启用或无可用凭据时返回 [contracts.ErrCapabilityDisabled]。
	Invoke(ctx context.Context, req InvokeRequest) (*InvokeResult, error)

	// SuggestSessionTitle 基于首轮用户消息生成简洁中文/双语会话标题（受 FeatureAutoTitle 控制）。
	SuggestSessionTitle(ctx context.Context, firstUserPrompt string) (string, error)
}

// ClientBuilder 允许测试注入自定义 [bamboo.BambooClient] 构造器以实现离线确定性测试。
type ClientBuilder func(target ResolvedModelTarget) (bamboo.BambooClient, error)

// Runner 是基于 [contracts.ConfigManager] 与 [bamboo.BambooClient] 的默认 [Service] 实现。
type Runner struct {
	cfgMgr        contracts.ConfigManager
	clientBuilder ClientBuilder
	activity      *activityLog

	proxyMu     sync.RWMutex
	proxyMgr    *netproxy.Manager
	proxyClient *http.Client
}

// NewRunner 创建平台内置高阶能力执行器；当 cfgMgr 为 nil 时所有调用均返回 [contracts.ErrCapabilityDisabled]。
func NewRunner(cfgMgr contracts.ConfigManager) *Runner {
	return &Runner{
		cfgMgr:        cfgMgr,
		clientBuilder: BuildBambooClient,
		activity:      newActivityLog(),
	}
}

// WithClientBuilder 替换底层客户端工厂函数（供单元测试离线 Mock 使用）。
func (r *Runner) WithClientBuilder(fn ClientBuilder) *Runner {
	if fn != nil {
		r.clientBuilder = fn
	}
	return r
}

// SetNetworkProxy 注入或更新全链路网络代理中枢（ProfileHarness），使全部平台高阶能力推理请求自动热切换代理路由（design/0089 §4.1）。
func (r *Runner) SetNetworkProxy(mgr *netproxy.Manager) {
	if r == nil {
		return
	}
	var cli *http.Client
	if mgr != nil {
		cli = mgr.HTTPClient(netproxy.ProfileHarness, 0)
	}
	r.proxyMu.Lock()
	r.proxyMgr = mgr
	r.proxyClient = cli
	r.proxyMu.Unlock()
}

// WithNetworkProxy 以链式调用注入全链路网络代理中枢。
func (r *Runner) WithNetworkProxy(mgr *netproxy.Manager) *Runner {
	r.SetNetworkProxy(mgr)
	return r
}

func (r *Runner) buildClient(target ResolvedModelTarget) (bamboo.BambooClient, error) {
	if target.HTTPClient == nil && r != nil {
		r.proxyMu.RLock()
		target.HTTPClient = r.proxyClient
		r.proxyMu.RUnlock()
	}
	return r.clientBuilder(target)
}

// IsFeatureEnabled 判断目标内置高阶子能力当前是否已开启且具备可解析的模型与凭据。
func (r *Runner) IsFeatureEnabled(ctx context.Context, feature FeatureKey) bool {
	_, err := r.resolveEnabledTarget(ctx, feature)
	return err == nil
}

// ResolveOutputLocale 基于当前请求上下文与节点配置解析平台内置高阶能力的目标输出语言（"zh-CN" 或 "en-US"）。
func (r *Runner) ResolveOutputLocale(ctx context.Context) string {
	var settingsCfg *contracts.SettingsConfig
	if r != nil && r.cfgMgr != nil {
		if cfg, err := r.cfgMgr.Settings(ctx); err == nil {
			settingsCfg = cfg
		}
	}
	return ResolveOutputLocale(ctx, settingsCfg)
}

// Invoke 执行单次无工具、有界超时与有界输出的平台高阶能力推理调用。
func (r *Runner) Invoke(ctx context.Context, req InvokeRequest) (*InvokeResult, error) {
	if strings.TrimSpace(req.UserPrompt) == "" {
		return nil, fmt.Errorf("%w: user_prompt is required", contracts.ErrInvalidArgument)
	}

	job := req.job
	bundleJob := req.bundleJob
	var (
		target        *ResolvedModelTarget
		thinkingLevel string
		outputLocale  string
		uiLocale      string
		err           error
	)
	if bundleJob != nil {
		if bundleJob.runner != r || ctx.Err() != nil {
			return nil, contracts.ErrCapabilityDisabled
		}
		target, thinkingLevel, outputLocale, uiLocale, err = r.resolveEnabledBundleTargetState(ctx, bundleJob.mask)
		if err != nil || !bundleJob.matches(target, thinkingLevel, outputLocale) {
			return nil, contracts.ErrCapabilityDisabled
		}
	} else {
		if req.Feature.requiresGrant() {
			if job == nil || job.runner != r || job.feature != req.Feature || ctx.Err() != nil {
				return nil, contracts.ErrCapabilityDisabled
			}
		}
		target, thinkingLevel, outputLocale, uiLocale, err = r.resolveEnabledTargetState(ctx, req.Feature)
		if job != nil && (err != nil || !job.matches(target, thinkingLevel, outputLocale)) {
			return nil, contracts.ErrCapabilityDisabled
		}
		if err != nil {
			return nil, err
		}
	}
	if uiLocale == "" {
		uiLocale = i18n.LocaleFromContext(ctx)
	}

	hasManagedGrant := job != nil || bundleJob != nil
	grantStillValid := func(c context.Context) bool {
		if bundleJob != nil {
			return bundleJob.Valid(c)
		}
		if job != nil {
			return job.Valid(c)
		}
		return true
	}

	client, err := r.buildClient(*target)
	if hasManagedGrant && err != nil {
		return nil, contracts.ErrCapabilityDisabled
	}
	if err != nil {
		return nil, fmt.Errorf("%w: %v", contracts.ErrCapabilityDisabled, err)
	}

	timeout := req.Timeout
	if timeout <= 0 {
		timeout = defaultInvokeTimeout
	}
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	maxTokens := req.MaxTokens
	if maxTokens <= 0 {
		maxTokens = defaultInvokeMaxTokens
	}
	// 推理模型在部分网关会将思考与正文计入同一 max_output_tokens 预算，保留足够下限防止思考耗尽导致正文截断或为空。
	thinkingCfg := buildThinkingConfig(thinkingLevel, target.Model)
	if target.Model != nil && target.Model.Reasoning {
		minReasoningTokens := int64(defaultInvokeMaxTokens)
		if thinkingCfg != nil {
			minReasoningTokens = 2048
		}
		if maxTokens < minReasoningTokens {
			maxTokens = minReasoningTokens
		}
	}
	if maxTokens > hardMaxInvokeTokens {
		maxTokens = hardMaxInvokeTokens
	}

	rc := &bamboo.RequestConfig{
		Model:          target.ModelID,
		MaxTokens:      maxTokens,
		Temperature:    req.Temperature,
		ResponseFormat: strings.TrimSpace(req.ResponseFormat),
		// 零工具调用时绝不设置 ToolChoice="none"，避免 OpenAI 兼容网关报 400（design/0067）。
	}
	if thinkingCfg != nil {
		rc.ThinkingConfig = thinkingCfg
	}

	if hasManagedGrant && !grantStillValid(runCtx) {
		return nil, contracts.ErrCapabilityDisabled
	}
	start := time.Now()
	messages := []bamboo.BambooMessage{bamboo.NewUserMessage(req.UserPrompt)}
	resp, err := invokeStream(runCtx, client, messages, req.SystemPrompt, rc)
	// 当上游因可选扩展参数（response_format / reasoning_effort / temperature）报 400 时，剥离可选参数做至多一次兼容重试。
	if err != nil && isRetryableParamBadRequest(err) && (rc.ResponseFormat != "" || rc.ThinkingConfig != nil || rc.Temperature != nil) {
		if grantStillValid(runCtx) {
			fallbackRC := &bamboo.RequestConfig{
				Model:     target.ModelID,
				MaxTokens: maxTokens,
			}
			resp, err = invokeStream(runCtx, client, messages, req.SystemPrompt, fallbackRC)
		}
	}
	latency := time.Since(start).Milliseconds()
	trigger := strings.TrimSpace(req.Trigger)
	if trigger == "" {
		trigger = "auto"
	}
	includedFeatureNames := make([]string, 0, len(req.IncludedFeatures))
	for _, fk := range req.IncludedFeatures {
		if s := strings.TrimSpace(string(fk)); s != "" {
			includedFeatureNames = append(includedFeatureNames, s)
		}
	}
	if hasManagedGrant {
		if !grantStillValid(runCtx) {
			return nil, contracts.ErrCapabilityDisabled
		}
		if err != nil || resp == nil {
			code, msg := classifyInvokeErrorForLocale(uiLocale, err)
			if err == nil {
				code, msg = "invalid_output", activityEmptyOutputMessage(uiLocale)
			}
			r.RecordActivity(ActivityRecord{
				Feature:          req.Feature,
				IncludedFeatures: includedFeatureNames,
				Status:           "failed",
				Trigger:          trigger,
				ProviderID:       target.ProviderID,
				ModelID:          target.ModelID,
				LatencyMs:        latency,
				ErrorCode:        code,
				Message:          msg,
			})
			return nil, errGeneration
		}
	}
	if err != nil {
		code, msg := classifyInvokeErrorForLocale(uiLocale, err)
		r.RecordActivity(ActivityRecord{
			Feature:          req.Feature,
			IncludedFeatures: includedFeatureNames,
			Status:           "failed",
			Trigger:          trigger,
			ProviderID:       target.ProviderID,
			ModelID:          target.ModelID,
			LatencyMs:        latency,
			ErrorCode:        code,
			Message:          msg,
		})
		return nil, fmt.Errorf("platformai invoke %s: %w", req.Feature, err)
	}

	text := resp.text
	if !hasManagedGrant {
		text = strings.TrimSpace(text)
	}
	inTok := resp.inputTokens
	outTok := resp.outputTokens
	r.RecordActivity(ActivityRecord{
		Feature:          req.Feature,
		IncludedFeatures: includedFeatureNames,
		Status:           "ok",
		Trigger:          trigger,
		ProviderID:       target.ProviderID,
		ModelID:          target.ModelID,
		LatencyMs:        latency,
		InputTokens:      inTok,
		OutputTokens:     outTok,
		Message:          activityOKMessage(uiLocale),
	})
	return &InvokeResult{
		Text:         text,
		ProviderID:   target.ProviderID,
		ModelID:      target.ModelID,
		InputTokens:  inTok,
		OutputTokens: outTok,
		LatencyMs:    latency,
	}, nil
}

// SuggestSessionTitle 根据用户的首轮提问内容生成一个简洁、直观的会话标题。
func (r *Runner) SuggestSessionTitle(ctx context.Context, firstUserPrompt string) (string, error) {
	trimmed := strings.TrimSpace(firstUserPrompt)
	if trimmed == "" {
		return "", fmt.Errorf("%w: prompt is empty", contracts.ErrInvalidArgument)
	}
	runes := []rune(trimmed)
	if len(runes) > 600 {
		trimmed = string(runes[:600])
	}

	outputLocale := r.ResolveOutputLocale(ctx)
	maxTok := int64(64)
	if !isZhLocale(outputLocale) {
		maxTok = 96
	}
	temp := 0.2
	res, err := r.Invoke(ctx, InvokeRequest{
		Feature:      FeatureAutoTitle,
		Trigger:      "auto",
		SystemPrompt: sessionTitleSystemPrompt(outputLocale),
		UserPrompt:   trimmed,
		MaxTokens:    maxTok,
		Timeout:      15 * time.Second,
		Temperature:  &temp,
	})
	if err != nil {
		return "", err
	}
	clean := cleanGeneratedTitleForLocale(res.Text, outputLocale)
	if clean == "" {
		return "", fmt.Errorf("platformai: empty generated title")
	}
	return clean, nil
}

// ==============================
// 私有配置判定与输出清洗辅助
// ==============================

var _ Service = (*Runner)(nil)

type streamedCompletion struct {
	text         string
	inputTokens  uint64
	outputTokens uint64
}

// invokeStream 统一经由 [bamboo.BambooClient.Chat] 发起流式推理（stream=true），
// 实时聚合文本增量与 Token 用量，避免非流式请求在网关代理或长推理模型下超时或丢内容。
func invokeStream(
	ctx context.Context,
	client bamboo.BambooClient,
	messages []bamboo.BambooMessage,
	systemPrompt string,
	rc *bamboo.RequestConfig,
) (*streamedCompletion, error) {
	ch, err := client.Chat(ctx, messages, systemPrompt, rc)
	if err != nil {
		return nil, err
	}
	if ch == nil {
		return nil, fmt.Errorf("platformai: stream channel is nil")
	}

	var textBuf strings.Builder
	var inTok, outTok int64

	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case ev, ok := <-ch:
			if !ok {
				return &streamedCompletion{
					text:         textBuf.String(),
					inputTokens:  uint64(max(inTok, 0)),
					outputTokens: uint64(max(outTok, 0)),
				}, nil
			}
			if ev.Usage != nil {
				if ev.Usage.InputTokens > inTok {
					inTok = ev.Usage.InputTokens
				}
				if ev.Usage.OutputTokens > outTok {
					outTok = ev.Usage.OutputTokens
				}
			}
			switch ev.Type {
			case bamboo.EventError:
				if ev.Error != nil {
					return nil, ev.Error
				}
				return nil, fmt.Errorf("platformai: upstream stream error")
			case bamboo.EventContentBlockStart:
				if tb, ok := ev.ContentBlock.(*bamboo.TextBlock); ok && tb != nil && tb.Text != "" {
					textBuf.WriteString(tb.Text)
				} else if tbv, ok := ev.ContentBlock.(bamboo.TextBlock); ok && tbv.Text != "" {
					textBuf.WriteString(tbv.Text)
				}
			case bamboo.EventContentBlockDelta:
				switch d := ev.Delta.(type) {
				case *bamboo.StreamDelta:
					if d != nil && d.Type == bamboo.DeltaTextDelta && d.Text != "" {
						textBuf.WriteString(d.Text)
					}
				case bamboo.StreamDelta:
					if d.Type == bamboo.DeltaTextDelta && d.Text != "" {
						textBuf.WriteString(d.Text)
					}
				}
			}
		}
	}
}

func (r *Runner) resolveEnabledTarget(ctx context.Context, feature FeatureKey) (*ResolvedModelTarget, error) {
	t, _, _, _, err := r.resolveEnabledTargetState(ctx, feature)
	return t, err
}

func (r *Runner) resolveEnabledTargetWithThinking(ctx context.Context, feature FeatureKey) (*ResolvedModelTarget, string, error) {
	t, thinking, _, _, err := r.resolveEnabledTargetState(ctx, feature)
	return t, thinking, err
}

func (r *Runner) resolveEnabledTargetState(ctx context.Context, feature FeatureKey) (*ResolvedModelTarget, string, string, string, error) {
	if r == nil || r.cfgMgr == nil {
		return nil, "", "", "", fmt.Errorf("%w: config manager unavailable", contracts.ErrCapabilityDisabled)
	}
	settingsCfg, err := r.cfgMgr.Settings(ctx)
	if err != nil || settingsCfg == nil || settingsCfg.BambooCapabilities == nil || !settingsCfg.BambooCapabilities.Enabled {
		return nil, "", "", "", fmt.Errorf("%w: bamboo_capabilities disabled", contracts.ErrCapabilityDisabled)
	}

	bc := settingsCfg.BambooCapabilities
	// 全部标准高阶子能力统一要求显式启用开关 + 显式配置高阶能力模型，消除前后端语义分裂（design/0067）。
	if feature.requiresExplicitEnable() {
		if !bc.Features[string(feature)] || strings.TrimSpace(bc.ProviderID) == "" || strings.TrimSpace(bc.ModelID) == "" {
			return nil, "", "", "", contracts.ErrCapabilityDisabled
		}
	} else if feature != "" && len(bc.Features) > 0 {
		if enabled, explicitlySet := bc.Features[string(feature)]; explicitlySet && !enabled {
			return nil, "", "", "", fmt.Errorf("%w: feature %q disabled", contracts.ErrCapabilityDisabled, feature)
		}
	}

	target, err := ResolveModelTarget(ctx, r.cfgMgr, bc.ProviderID, bc.ModelID)
	if feature.requiresExplicitEnable() && (err != nil || target.Model == nil || (!target.Provider.AuthOptional && extractAuthSecret(target.Auth) == "")) {
		return nil, "", "", "", contracts.ErrCapabilityDisabled
	}
	if err != nil {
		return nil, "", "", "", fmt.Errorf("%w: %v", contracts.ErrCapabilityDisabled, err)
	}
	return target, bc.ThinkingLevel, ResolveOutputLocale(ctx, settingsCfg), resolveUILocale(ctx, settingsCfg), nil
}

// buildThinkingConfig 按模型推理元数据安全构造思考参数；非推理模型与默认关闭态绝不下发 reasoning_effort="none"。
func buildThinkingConfig(level string, model *contracts.ModelEntryConfig) *bamboo.ThinkingConfig {
	switch strings.ToLower(strings.TrimSpace(level)) {
	case "low", "medium", "high":
		if model != nil && !model.Reasoning {
			return nil
		}
		return &provider.ThinkingConfig{
			Effort:  strings.ToLower(strings.TrimSpace(level)),
			Display: "summarized",
		}
	default:
		// "off" / "none" / "" 一律省略思考参数，彻底避免 OpenAI 兼容网关拒绝 reasoning_effort="none"。
		return nil
	}
}

func cleanGeneratedTitle(raw string) string {
	return cleanGeneratedTitleForLocale(raw, i18n.LocaleZhCN)
}

func cleanGeneratedTitleForLocale(raw, locale string) string {
	line := strings.TrimSpace(raw)
	if idx := strings.IndexAny(line, "\r\n"); idx >= 0 {
		line = strings.TrimSpace(line[:idx])
	}
	line = strings.Trim(line, `"'「」『』《》*#`+"`")
	line = strings.TrimSpace(line)
	limit := SessionTitleRuneLimit(locale)
	runes := []rune(line)
	if len(runes) > limit {
		line = strings.TrimSpace(string(runes[:limit]))
	}
	return line
}
