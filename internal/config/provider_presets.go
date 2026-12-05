package config

import (
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// ==============================
// 导出协议方言常量与权威预置模板目录
// ==============================

// 受支持的模型上游协议方言标识。
const (
	APIOpenAICompletions  = "openai-completions"
	APIOpenAIResponses    = "openai-responses"
	APIAnthropicMessages  = "anthropic-messages"
	APIGoogleGenerativeAI = "google-generative-ai"
)

// NormalizeProviderAPI 归一化协议方言名称；为空时默认回退为 openai-completions。
func NormalizeProviderAPI(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "openai", "openai-chat", APIOpenAICompletions:
		return APIOpenAICompletions
	case "responses", APIOpenAIResponses:
		return APIOpenAIResponses
	case "anthropic", "claude", APIAnthropicMessages:
		return APIAnthropicMessages
	case "google", "gemini", APIGoogleGenerativeAI:
		return APIGoogleGenerativeAI
	default:
		return strings.TrimSpace(raw)
	}
}

// DefaultProviderPresets 返回 VerdorDaemon 权威维护的预置模型服务商模板深拷贝列表，
// 供 Desktop、Web、CLI 与 Mobile 多端共享一致的默认端点、协议与推荐环境变量名。
func DefaultProviderPresets() []*corev1.ProviderPreset {
	return []*corev1.ProviderPreset{
		{
			PresetId:             "openai",
			DisplayName:          "OpenAI",
			DefaultApi:           APIOpenAIResponses,
			SupportedApis:        []string{APIOpenAIResponses, APIOpenAICompletions},
			DefaultBaseUrl:       "https://api.openai.com/v1",
			SuggestedEnvVar:      "OPENAI_API_KEY",
			AuthOptional:         false,
			SupportsModelListing: true,
		},
		{
			PresetId:             "anthropic",
			DisplayName:          "Anthropic",
			DefaultApi:           APIAnthropicMessages,
			SupportedApis:        []string{APIAnthropicMessages},
			DefaultBaseUrl:       "https://api.anthropic.com",
			SuggestedEnvVar:      "ANTHROPIC_API_KEY",
			AuthOptional:         false,
			SupportsModelListing: true,
		},
		{
			PresetId:             "google",
			DisplayName:          "Google Gemini",
			DefaultApi:           APIGoogleGenerativeAI,
			SupportedApis:        []string{APIGoogleGenerativeAI},
			DefaultBaseUrl:       "https://generativelanguage.googleapis.com/v1beta",
			SuggestedEnvVar:      "GEMINI_API_KEY",
			AuthOptional:         false,
			SupportsModelListing: true,
		},
		{
			PresetId:             "deepseek",
			DisplayName:          "DeepSeek",
			DefaultApi:           APIOpenAICompletions,
			SupportedApis:        []string{APIOpenAICompletions},
			DefaultBaseUrl:       "https://api.deepseek.com/v1",
			SuggestedEnvVar:      "DEEPSEEK_API_KEY",
			AuthOptional:         false,
			SupportsModelListing: true,
		},
		{
			PresetId:             "openrouter",
			DisplayName:          "OpenRouter",
			DefaultApi:           APIOpenAICompletions,
			SupportedApis:        []string{APIOpenAICompletions},
			DefaultBaseUrl:       "https://openrouter.ai/api/v1",
			SuggestedEnvVar:      "OPENROUTER_API_KEY",
			AuthOptional:         false,
			SupportsModelListing: true,
		},
		{
			PresetId:             "siliconflow",
			DisplayName:          "SiliconFlow",
			DefaultApi:           APIOpenAICompletions,
			SupportedApis:        []string{APIOpenAICompletions},
			DefaultBaseUrl:       "https://api.siliconflow.cn/v1",
			SuggestedEnvVar:      "SILICONFLOW_API_KEY",
			AuthOptional:         false,
			SupportsModelListing: true,
		},
		{
			PresetId:             "ollama",
			DisplayName:          "Ollama",
			DefaultApi:           APIOpenAICompletions,
			SupportedApis:        []string{APIOpenAICompletions},
			DefaultBaseUrl:       "http://127.0.0.1:11434/v1",
			SuggestedEnvVar:      "",
			AuthOptional:         true,
			SupportsModelListing: true,
		},
		{
			PresetId:             "custom_openai",
			DisplayName:          "自定义接口（OpenAI 兼容）",
			DefaultApi:           APIOpenAICompletions,
			SupportedApis:        []string{APIOpenAICompletions, APIOpenAIResponses},
			DefaultBaseUrl:       "",
			SuggestedEnvVar:      "",
			AuthOptional:         false,
			SupportsModelListing: true,
		},
		{
			PresetId:             "custom_anthropic",
			DisplayName:          "自定义接口（Anthropic 协议）",
			DefaultApi:           APIAnthropicMessages,
			SupportedApis:        []string{APIAnthropicMessages},
			DefaultBaseUrl:       "",
			SuggestedEnvVar:      "",
			AuthOptional:         false,
			SupportsModelListing: true,
		},
		{
			PresetId:             "custom_google",
			DisplayName:          "自定义接口（Gemini 协议）",
			DefaultApi:           APIGoogleGenerativeAI,
			SupportedApis:        []string{APIGoogleGenerativeAI},
			DefaultBaseUrl:       "",
			SuggestedEnvVar:      "",
			AuthOptional:         false,
			SupportsModelListing: true,
		},
	}
}
