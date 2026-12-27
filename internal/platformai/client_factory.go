package platformai

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"

	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"github.com/bamboo-services/bamboo-messages/bamboo"
	"github.com/bamboo-services/bamboo-messages/provider"
	anthropicprov "github.com/bamboo-services/bamboo-messages/provider/anthropic"
	geminiprov "github.com/bamboo-services/bamboo-messages/provider/gemini"
	openaicomp "github.com/bamboo-services/bamboo-messages/provider/openai/completions"
	openairesp "github.com/bamboo-services/bamboo-messages/provider/openai/responses"
)

// ==============================
// 导出共享多协议 BambooClient 构造器
// ==============================

// ResolvedModelTarget 描述解析完成、可直接发起推理请求的模型与提供商配置。
type ResolvedModelTarget struct {
	ProviderID string
	ModelID    string
	Provider   contracts.ModelProviderConfig
	Model      *contracts.ModelEntryConfig
	Auth       *contracts.ModelProviderAuthConfig
	HTTPClient *http.Client // 可选自定义 HTTP 客户端（如动态代理客户端；nil 时沿用底层适配器默认配置）
}

// BuildBambooClientWithHTTPClient 在 [BuildBambooClient] 基础上显式绑定自定义 [http.Client]（如动态代理客户端）。
func BuildBambooClientWithHTTPClient(target ResolvedModelTarget, httpClient *http.Client) (bamboo.BambooClient, error) {
	if httpClient != nil {
		target.HTTPClient = httpClient
	}
	return BuildBambooClient(target)
}

// BuildBambooClient 根据提供商协议方言、基础地址、自定义请求头与已解析凭据构造 [bamboo.BambooClient]。
//
// 本函数由 [Service] 与 `internal/harness/bamboo` 共享复用，避免重复实现多协议客户端装配。
func BuildBambooClient(target ResolvedModelTarget) (bamboo.BambooClient, error) {
	api := config.NormalizeProviderAPI(utility.FirstNonBlank(modelAPI(target.Model), target.Provider.API))
	baseURL := strings.TrimSpace(utility.FirstNonBlank(modelBaseURL(target.Model), target.Provider.BaseURL))
	secret := extractAuthSecret(target.Auth)
	if !target.Provider.AuthOptional && secret == "" {
		return nil, fmt.Errorf("%w: provider %q missing model credentials", contracts.ErrPreconditionFailed, target.ProviderID)
	}

	headers := utility.MergeStringMaps(target.Provider.Headers, modelHeaders(target.Model))

	var p provider.Provider
	switch api {
	case config.APIAnthropicMessages:
		opts := []anthropicprov.Option{anthropicprov.WithAPIKey(secret)}
		if baseURL != "" {
			opts = append(opts, anthropicprov.WithBaseURL(baseURL))
		}
		if target.HTTPClient != nil {
			opts = append(opts, anthropicprov.WithHTTPClient(target.HTTPClient))
		}
		for k, v := range headers {
			opts = append(opts, anthropicprov.WithHeader(k, v))
		}
		p = anthropicprov.NewProviderWithOptions(opts...)

	case config.APIGoogleGenerativeAI:
		opts := []geminiprov.Option{geminiprov.WithAPIKey(secret)}
		if baseURL != "" {
			opts = append(opts, geminiprov.WithBaseURL(baseURL))
		}
		if target.HTTPClient != nil {
			opts = append(opts, geminiprov.WithHTTPClient(target.HTTPClient))
		}
		for k, v := range headers {
			opts = append(opts, geminiprov.WithHeader(k, v))
		}
		p = geminiprov.NewProviderWithOptions(opts...)

	case config.APIOpenAIResponses:
		opts := []openairesp.Option{openairesp.WithAPIKey(secret)}
		if baseURL != "" {
			opts = append(opts, openairesp.WithBaseURL(baseURL))
		}
		if target.HTTPClient != nil {
			opts = append(opts, openairesp.WithHTTPClient(target.HTTPClient))
		}
		for k, v := range headers {
			opts = append(opts, openairesp.WithHeader(k, v))
		}
		p = openairesp.NewResponsesProviderWithOptions(opts...)

	case config.APIOpenAICompletions:
		opts := []openaicomp.Option{
			openaicomp.WithAPIKey(secret),
			openaicomp.WithIncludeUsage(true),
		}
		if baseURL != "" {
			opts = append(opts, openaicomp.WithBaseURL(baseURL))
		}
		if target.HTTPClient != nil {
			opts = append(opts, openaicomp.WithHTTPClient(target.HTTPClient))
		}
		for k, v := range headers {
			opts = append(opts, openaicomp.WithHeader(k, v))
		}
		p = openaicomp.NewCompletionsProviderWithOptions(opts...)

	default:
		return nil, fmt.Errorf("%w: unsupported provider api %q", contracts.ErrConfigInvalid, api)
	}

	return bamboo.NewClientWithOptions(
		bamboo.WithProvider(p),
		bamboo.WithDefaultModel(target.ModelID),
	), nil
}

// ResolveModelTarget 按指定 (providerID, modelID) 解析对应的提供商、模型定义与运行时凭据。
// 当 providerID 或 modelID 为空时按 settings.json 默认值回退，仍缺失时择取首个已就绪服务商与模型。
func ResolveModelTarget(ctx context.Context, cfgMgr contracts.ConfigManager, providerID, modelID string) (*ResolvedModelTarget, error) {
	if cfgMgr == nil {
		return nil, fmt.Errorf("%w: config manager is nil", contracts.ErrPreconditionFailed)
	}
	modelsCfg, err := cfgMgr.Models(ctx)
	if err != nil {
		return nil, err
	}
	if modelsCfg == nil || len(modelsCfg.Providers) == 0 {
		return nil, fmt.Errorf("%w: no model providers configured", contracts.ErrPreconditionFailed)
	}

	pid := strings.TrimSpace(providerID)
	mid := strings.TrimSpace(modelID)
	if pid == "" && mid != "" {
		if left, right, ok := strings.Cut(mid, "::"); ok && strings.TrimSpace(left) != "" && strings.TrimSpace(right) != "" {
			pid = strings.TrimSpace(left)
			mid = strings.TrimSpace(right)
		}
	}
	explicitProvider := pid != ""

	if pid == "" || mid == "" {
		settingsCfg, sErr := cfgMgr.Settings(ctx)
		if sErr == nil && settingsCfg != nil {
			if pid == "" {
				pid = strings.TrimSpace(settingsCfg.DefaultProvider)
			}
			if mid == "" && pid != "" && pid == strings.TrimSpace(settingsCfg.DefaultProvider) {
				mid = strings.TrimSpace(settingsCfg.DefaultModel)
			}
		}
	}

	resolveFirstReady := func() (*ResolvedModelTarget, error) {
		providerIDs := slices.Sorted(maps.Keys(modelsCfg.Providers))
		for _, candidateID := range providerIDs {
			candidateProv := modelsCfg.Providers[candidateID]
			if len(candidateProv.Models) == 0 {
				continue
			}
			authRec, authErr := cfgMgr.ResolveModelAuth(ctx, candidateID)
			if authErr != nil && !candidateProv.AuthOptional {
				continue
			}
			firstModel := candidateProv.Models[0]
			return &ResolvedModelTarget{
				ProviderID: candidateID,
				ModelID:    firstModel.ID,
				Provider:   candidateProv,
				Model:      &firstModel,
				Auth:       authRec,
			}, nil
		}
		return nil, fmt.Errorf("%w: no ready model provider with valid credentials", contracts.ErrPreconditionFailed)
	}

	// 若未指定提供商，则按确定性字典序自动选择第一个具备模型与可用凭据（或免鉴权）的服务商。
	if pid == "" {
		return resolveFirstReady()
	}

	prov, ok := modelsCfg.Providers[pid]
	if !ok {
		if !explicitProvider {
			return resolveFirstReady()
		}
		return nil, fmt.Errorf("%w: provider %q not configured", contracts.ErrPreconditionFailed, pid)
	}

	var matchedModel *contracts.ModelEntryConfig
	if mid == "" {
		if len(prov.Models) == 0 {
			if !explicitProvider {
				return resolveFirstReady()
			}
			return nil, fmt.Errorf("%w: provider %q has no configured models", contracts.ErrPreconditionFailed, pid)
		}
		m := prov.Models[0]
		matchedModel = &m
		mid = m.ID
	} else {
		for i := range prov.Models {
			if prov.Models[i].ID == mid {
				m := prov.Models[i]
				matchedModel = &m
				break
			}
		}
	}

	authRec, authErr := cfgMgr.ResolveModelAuth(ctx, pid)
	if authErr != nil && !prov.AuthOptional {
		if !explicitProvider {
			return resolveFirstReady()
		}
		return nil, authErr
	}

	return &ResolvedModelTarget{
		ProviderID: pid,
		ModelID:    mid,
		Provider:   prov,
		Model:      matchedModel,
		Auth:       authRec,
	}, nil
}

// ==============================
// 私有辅助函数
// ==============================

func modelAPI(m *contracts.ModelEntryConfig) string {
	if m == nil {
		return ""
	}
	return m.API
}

func modelBaseURL(m *contracts.ModelEntryConfig) string {
	if m == nil {
		return ""
	}
	return m.BaseURL
}

func modelHeaders(m *contracts.ModelEntryConfig) map[string]string {
	if m == nil {
		return nil
	}
	return m.Headers
}

func extractAuthSecret(auth *contracts.ModelProviderAuthConfig) string {
	if auth == nil {
		return ""
	}
	switch auth.Type {
	case "oauth":
		return strings.TrimSpace(auth.Access)
	default:
		return strings.TrimSpace(auth.Key)
	}
}
