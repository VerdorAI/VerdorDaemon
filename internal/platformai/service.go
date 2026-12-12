package platformai

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/bamboo-services/bamboo-messages/bamboo"
	"github.com/bamboo-services/bamboo-messages/provider"
)

// ==============================
// 导出平台内置高阶能力枚举、契约与默认实现
// ==============================

// FeatureKey 标识平台内置高阶能力的子能力键名（对应 settings.json 的 bamboo_capabilities.features）。
type FeatureKey string

const (
	FeatureAutoTitle        FeatureKey = "auto_title"        // 自动生成会话标题
	FeatureAutoTag          FeatureKey = "auto_tag"          // AI 协同打标建议
	FeatureContextSummary   FeatureKey = "context_summary"   // 长对话摘要与压缩辅助
	FeatureCommitAssist     FeatureKey = "commit_assist"     // Git 提交信息建议
	FeatureDiagnosticAssist FeatureKey = "diagnostic_assist" // 故障日志人话归因
)

const (
	defaultInvokeTimeout   = 15 * time.Second
	defaultInvokeMaxTokens = 1024
	hardMaxInvokeTokens    = 4096
)

// InvokeRequest 描述一次无会话污染、零破坏性写工具的轻量平台 AI 调用参数。
type InvokeRequest struct {
	job            *Assistance
	Feature        FeatureKey    // 目标子能力标识
	SystemPrompt   string        // 系统指令
	UserPrompt     string        // 用户/上下文输入文本
	ResponseFormat string        // 可选响应格式（如 "json_object" 或 "text"）
	MaxTokens      int64         // 可选最大输出 Token（默认 1024，上限 4096）
	Timeout        time.Duration // 可选超时（默认 15s）
	Temperature    *float64      // 可选采样温度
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
}

// NewRunner 创建平台内置高阶能力执行器；当 cfgMgr 为 nil 时所有调用均返回 [contracts.ErrCapabilityDisabled]。
func NewRunner(cfgMgr contracts.ConfigManager) *Runner {
	return &Runner{
		cfgMgr:        cfgMgr,
		clientBuilder: BuildBambooClient,
	}
}

// WithClientBuilder 替换底层客户端工厂函数（供单元测试离线 Mock 使用）。
func (r *Runner) WithClientBuilder(fn ClientBuilder) *Runner {
	if fn != nil {
		r.clientBuilder = fn
	}
	return r
}

// IsFeatureEnabled 判断目标内置高阶子能力当前是否已开启且具备可解析的模型与凭据。
func (r *Runner) IsFeatureEnabled(ctx context.Context, feature FeatureKey) bool {
	_, err := r.resolveEnabledTarget(ctx, feature)
	return err == nil
}

// Invoke 执行单次无工具、有界超时与有界输出的平台高阶能力推理调用。
func (r *Runner) Invoke(ctx context.Context, req InvokeRequest) (*InvokeResult, error) {
	if strings.TrimSpace(req.UserPrompt) == "" {
		return nil, fmt.Errorf("%w: user_prompt is required", contracts.ErrInvalidArgument)
	}

	job := req.job
	if req.Feature.requiresGrant() {
		if job == nil || job.runner != r || job.feature != req.Feature || ctx.Err() != nil {
			return nil, contracts.ErrCapabilityDisabled
		}
	}
	target, thinkingLevel, err := r.resolveEnabledTargetWithThinking(ctx, req.Feature)
	if job != nil && (err != nil || !job.matches(target, thinkingLevel)) {
		return nil, contracts.ErrCapabilityDisabled
	}
	if err != nil {
		return nil, err
	}

	client, err := r.clientBuilder(*target)
	if job != nil && err != nil {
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
	if maxTokens > hardMaxInvokeTokens {
		maxTokens = hardMaxInvokeTokens
	}

	rc := &bamboo.RequestConfig{
		Model:          target.ModelID,
		MaxTokens:      maxTokens,
		Temperature:    req.Temperature,
		ResponseFormat: strings.TrimSpace(req.ResponseFormat),
		ToolChoice:     "none", // 平台高阶轻调用硬约束：默认零工具调用
	}
	if tc := buildThinkingConfig(thinkingLevel); tc != nil {
		rc.ThinkingConfig = tc
	}

	if job != nil && !job.Valid(runCtx) {
		return nil, contracts.ErrCapabilityDisabled
	}
	start := time.Now()
	resp, err := client.Complete(runCtx, []bamboo.BambooMessage{
		bamboo.NewUserMessage(req.UserPrompt),
	}, req.SystemPrompt, rc)
	latency := time.Since(start).Milliseconds()
	if job != nil {
		if !job.Valid(runCtx) {
			return nil, contracts.ErrCapabilityDisabled
		}
		if err != nil || resp == nil {
			return nil, errGeneration
		}
	}
	if err != nil {
		return nil, fmt.Errorf("platformai invoke %s: %w", req.Feature, err)
	}

	var textBuf strings.Builder
	for _, blk := range resp.Content {
		if tb, ok := blk.(*bamboo.TextBlock); ok {
			textBuf.WriteString(tb.Text)
		} else if tbv, ok := blk.(bamboo.TextBlock); ok {
			textBuf.WriteString(tbv.Text)
		}
	}

	text := textBuf.String()
	if job == nil {
		text = strings.TrimSpace(text)
	}
	return &InvokeResult{
		Text:         text,
		ProviderID:   target.ProviderID,
		ModelID:      target.ModelID,
		InputTokens:  nonNegativeUint64(resp.Usage.InputTokens),
		OutputTokens: nonNegativeUint64(resp.Usage.OutputTokens),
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

	temp := 0.2
	res, err := r.Invoke(ctx, InvokeRequest{
		Feature: FeatureAutoTitle,
		SystemPrompt: "你是对话标题生成助手。请根据用户首条提问，输出一个简短直观的会话标题（中文不超过18字，英文不超过6词），" +
			"直接输出标题文本本身，禁止包含引号、标点装饰、前缀标签或多余解释。",
		UserPrompt:  trimmed,
		MaxTokens:   64,
		Timeout:     10 * time.Second,
		Temperature: &temp,
	})
	if err != nil {
		return "", err
	}
	clean := cleanGeneratedTitle(res.Text)
	if clean == "" {
		return "", fmt.Errorf("platformai: empty generated title")
	}
	return clean, nil
}

// ==============================
// 私有配置判定与输出清洗辅助
// ==============================

var _ Service = (*Runner)(nil)

func (r *Runner) resolveEnabledTarget(ctx context.Context, feature FeatureKey) (*ResolvedModelTarget, error) {
	t, _, err := r.resolveEnabledTargetWithThinking(ctx, feature)
	return t, err
}

func (r *Runner) resolveEnabledTargetWithThinking(ctx context.Context, feature FeatureKey) (*ResolvedModelTarget, string, error) {
	if r == nil || r.cfgMgr == nil {
		return nil, "", fmt.Errorf("%w: config manager unavailable", contracts.ErrCapabilityDisabled)
	}
	settingsCfg, err := r.cfgMgr.Settings(ctx)
	if err != nil || settingsCfg == nil || settingsCfg.BambooCapabilities == nil || !settingsCfg.BambooCapabilities.Enabled {
		return nil, "", fmt.Errorf("%w: bamboo_capabilities disabled", contracts.ErrCapabilityDisabled)
	}

	bc := settingsCfg.BambooCapabilities
	if feature.requiresGrant() && (!bc.Features[string(feature)] || strings.TrimSpace(bc.ProviderID) == "" || strings.TrimSpace(bc.ModelID) == "") {
		return nil, "", contracts.ErrCapabilityDisabled
	}
	if feature != "" && len(bc.Features) > 0 {
		if enabled, explicitlySet := bc.Features[string(feature)]; explicitlySet && !enabled {
			return nil, "", fmt.Errorf("%w: feature %q disabled", contracts.ErrCapabilityDisabled, feature)
		}
	}

	target, err := ResolveModelTarget(ctx, r.cfgMgr, bc.ProviderID, bc.ModelID)
	if feature.requiresGrant() && (err != nil || target.Model == nil || (!target.Provider.AuthOptional && extractAuthSecret(target.Auth) == "")) {
		return nil, "", contracts.ErrCapabilityDisabled
	}
	if err != nil {
		return nil, "", fmt.Errorf("%w: %v", contracts.ErrCapabilityDisabled, err)
	}
	return target, bc.ThinkingLevel, nil
}

func buildThinkingConfig(level string) *bamboo.ThinkingConfig {
	switch strings.ToLower(strings.TrimSpace(level)) {
	case "low", "medium", "high":
		return &provider.ThinkingConfig{
			Effort:  strings.ToLower(strings.TrimSpace(level)),
			Display: "summarized",
		}
	case "off", "none":
		return &provider.ThinkingConfig{
			Effort:  "none",
			Display: "omitted",
		}
	default:
		return nil
	}
}

func cleanGeneratedTitle(raw string) string {
	line := strings.TrimSpace(raw)
	if idx := strings.IndexAny(line, "\r\n"); idx >= 0 {
		line = strings.TrimSpace(line[:idx])
	}
	line = strings.Trim(line, `"'「」『』《》*#`+"`")
	line = strings.TrimSpace(line)
	runes := []rune(line)
	if len(runes) > 36 {
		line = strings.TrimSpace(string(runes[:36]))
	}
	return line
}

func nonNegativeUint64(v int64) uint64 {
	if v <= 0 {
		return 0
	}
	return uint64(v)
}
