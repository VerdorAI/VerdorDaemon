package platformai

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/modelcatalog"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 跨渠道接续摘要授权与指纹校验（design/0050 §2.4.3）
// ==============================

const (
	defaultContinuationSummaryMaxTokens int64 = 1536
	defaultContinuationSummaryTimeout         = 60 * time.Second
)

// ContextSummaryRecipient 描述脱敏后的平台摘要服务接收方、窗口预算与配置指纹。
//
// 本结构体严禁包含任何明文 API Key、OAuth 访问令牌或原始凭据内容。
type ContextSummaryRecipient struct {
	ProviderID           string
	ModelID              string
	DisplayLabel         string
	ProviderLabel        string
	AccountAlias         string
	RecipientFingerprint string
	ContextWindowTokens  uint64
	MaxOutputTokens      uint64
}

// InspectContextSummary 只读检查平台摘要能力开关、显式模型配置与凭据就绪状态，
// 返回脱敏的摘要服务接收方信息、上下文窗口上限与确定性指纹。
//
// 若总开关未开启、FeatureContextSummary 未显式授权、模型未配置或凭据缺失，
// 统一返回 [contracts.ErrCapabilityDisabled]。
func (r *Runner) InspectContextSummary(ctx context.Context) (*ContextSummaryRecipient, error) {
	return r.InspectContextSummaryWithCatalog(ctx, nil)
}

// InspectContextSummaryWithCatalog 在 [Runner.InspectContextSummary] 基础上结合可选模型目录 cat，
// 通过 [modelcatalog.ResolveEffectiveSpec] 统一对齐摘要模型的上下文窗口上限与最大输出预算（design/0069）。
func (r *Runner) InspectContextSummaryWithCatalog(ctx context.Context, cat *modelcatalog.Catalog) (*ContextSummaryRecipient, error) {
	_, recipient, err := r.prepareContextSummary(ctx, cat)
	if err != nil {
		return nil, err
	}
	return recipient, nil
}

// PrepareContextSummary 捕获当前摘要服务配置快照并签发绑定指纹锁的 [Assistance] 授权，
// 同时返回供前端知情披露与后续防漂移核验使用的 [ContextSummaryRecipient]。
func (r *Runner) PrepareContextSummary(ctx context.Context) (*Assistance, *ContextSummaryRecipient, error) {
	return r.PrepareContextSummaryWithCatalog(ctx, nil)
}

// PrepareContextSummaryWithCatalog 在 [Runner.PrepareContextSummary] 基础上结合可选模型目录 cat，
// 经 [modelcatalog.ResolveEffectiveSpec] 解析摘要模型的有效上下文窗口上限与最大输出预算（design/0069）。
func (r *Runner) PrepareContextSummaryWithCatalog(ctx context.Context, cat *modelcatalog.Catalog) (*Assistance, *ContextSummaryRecipient, error) {
	return r.prepareContextSummary(ctx, cat)
}

// SummarizeContinuationChunk 使用已绑定的摘要服务授权执行单次零工具（ToolChoice="none"）分片或合并摘要调用。
//
// 调用前后均会执行 [Assistance.Valid] 配置防漂移校验；若配置在调用前或调用期间发生变更或被撤销，
// 立即拒绝并返回 [contracts.ErrCapabilityDisabled]，不向调用方泄漏上游明文凭据或敏感错误细节。
func (a *Assistance) SummarizeContinuationChunk(
	ctx context.Context,
	systemPrompt, userPrompt string,
	maxTokens int64,
) (*InvokeResult, error) {
	if a == nil || a.runner == nil || a.feature != FeatureContextSummary {
		return nil, contracts.ErrCapabilityDisabled
	}
	if strings.TrimSpace(userPrompt) == "" {
		return nil, fmt.Errorf("%w: user_prompt is required", contracts.ErrInvalidArgument)
	}
	if !a.Valid(ctx) {
		return nil, contracts.ErrCapabilityDisabled
	}

	limit := maxTokens
	if limit <= 0 {
		limit = defaultContinuationSummaryMaxTokens
	}
	if limit > hardMaxInvokeTokens {
		limit = hardMaxInvokeTokens
	}

	res, err := a.runner.Invoke(ctx, InvokeRequest{
		job:          a,
		Feature:      FeatureContextSummary,
		SystemPrompt: systemPrompt,
		UserPrompt:   userPrompt,
		MaxTokens:    limit,
		Timeout:      defaultContinuationSummaryTimeout,
	})
	if !a.Valid(ctx) {
		return nil, contracts.ErrCapabilityDisabled
	}
	if err != nil {
		return nil, err
	}
	res.Text = strings.TrimSpace(res.Text)
	if res.Text == "" {
		return nil, errGeneration
	}
	return res, nil
}

// ==============================
// 私有摘要目标指纹与脱敏接收方构造
// ==============================

func (r *Runner) prepareContextSummary(ctx context.Context, cat *modelcatalog.Catalog) (*Assistance, *ContextSummaryRecipient, error) {
	if r == nil || r.cfgMgr == nil || ctx.Err() != nil {
		return nil, nil, contracts.ErrCapabilityDisabled
	}
	rev := r.revision()
	target, level, err := r.resolveEnabledTargetWithThinking(ctx, FeatureContextSummary)
	if err != nil {
		return nil, nil, contracts.ErrCapabilityDisabled
	}
	fp, err := r.targetFingerprint(target, level)
	if err != nil || rev != r.revision() || ctx.Err() != nil {
		return nil, nil, contracts.ErrCapabilityDisabled
	}
	modelsCfg, _ := r.cfgMgr.Models(ctx)
	a := &Assistance{
		runner:      r,
		feature:     FeatureContextSummary,
		revision:    rev,
		fingerprint: fp,
	}
	return a, buildContextSummaryRecipient(modelsCfg, cat, target, fp, rev), nil
}

func buildContextSummaryRecipient(
	modelsCfg *contracts.ModelsConfig,
	cat *modelcatalog.Catalog,
	target *ResolvedModelTarget,
	fp [sha256.Size]byte,
	rev uint64,
) *ContextSummaryRecipient {
	providerLabel := utility.FirstNonBlank(target.Provider.DisplayName, target.ProviderID, "Bamboo")
	accountAlias := summarizeAuthAccountAlias(target.Provider, target.Auth)
	displayLabel := fmt.Sprintf("%s · %s", providerLabel, accountAlias)

	var ctxWindow, maxOut uint64
	if target.Model != nil {
		ctxWindow = target.Model.ContextWindow
		maxOut = target.Model.MaxTokens
	}
	specRes := modelcatalog.ResolveEffectiveSpec(modelsCfg, cat, modelcatalog.EffectiveSpecInput{
		ScopeProviderID: strings.TrimSpace(target.ProviderID),
		ModelID:         strings.TrimSpace(target.ModelID),
	})
	if specRes.Matched && specRes.ContextWindow > 0 {
		ctxWindow = specRes.ContextWindow
	}
	if maxOut == 0 && specRes.Matched && specRes.MaxTokens > 0 {
		maxOut = specRes.MaxTokens
	}

	h := sha256.New()
	_, _ = h.Write(fp[:])
	_, _ = fmt.Fprintf(h, ":rev:%d", rev)
	recipientFP := hex.EncodeToString(h.Sum(nil)[:16])

	return &ContextSummaryRecipient{
		ProviderID:           strings.TrimSpace(target.ProviderID),
		ModelID:              strings.TrimSpace(target.ModelID),
		DisplayLabel:         displayLabel,
		ProviderLabel:        providerLabel,
		AccountAlias:         accountAlias,
		RecipientFingerprint: recipientFP,
		ContextWindowTokens:  ctxWindow,
		MaxOutputTokens:      maxOut,
	}
}

func summarizeAuthAccountAlias(prov contracts.ModelProviderConfig, auth *contracts.ModelProviderAuthConfig) string {
	if auth != nil {
		switch strings.ToLower(strings.TrimSpace(auth.Type)) {
		case "oauth":
			return "已登录账号"
		default:
			if strings.TrimSpace(auth.Key) != "" {
				return "API 密钥"
			}
		}
	}
	if prov.AuthOptional {
		return "免鉴权本地服务"
	}
	return "默认配置"
}
