package config

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 导出 Codex 原生 config.toml 模型解析、白名单投影与双向同步
// ==============================

const maxNativeHarnessConfigBytes = 1 << 20 // 1 MiB 上限，防止读取异常大文件

// CodexNativeProvider 描述 Codex `config.toml` 中一个 `[model_providers.<id>]` 段落的安全字段。
type CodexNativeProvider struct {
	ID                      string            // model_providers 表段键名标识
	Name                    string            // 服务商展示名称（name 字段）
	BaseURL                 string            // 上游接口基础 URL（base_url 字段）
	EnvKey                  string            // 读取 API 密钥的环境变量名称（env_key 字段）
	WireAPI                 string            // 协议方言标识（"responses" 或 "chat"）
	RequiresOpenAIAuth      *bool             // 是否要求 OpenAI 原生账号鉴权（nil 表示未显式设置）
	ExperimentalBearerToken string            // 仅在内存中用于隔离投影或原位保留，严禁经 RPC 明文回传
	HTTPHeaders             map[string]string // 静态附加 HTTP 请求头映射
	EnvHTTPHeaders          map[string]string // 按环境变量名动态提取的 HTTP 请求头映射
	QueryParams             map[string]string // 附加到上游请求 URL 的查询参数映射
	ExtraScalarLines        []codexKVLine     // 保留未在 UI 暴露的白名单标量键（如 request_max_retries）
}

// CodexNativeProfile 描述 Codex `config.toml` 中一个 `[profiles.<name>]` 的模型路由子集。
type CodexNativeProfile struct {
	Name                     string // profile 表段名称
	Model                    string // 该 profile 绑定的默认模型 ID
	ModelProvider            string // 该 profile 绑定的 model_provider ID
	ModelReasoningEffort     string // 推理深度设置（如 low、medium、high）
	ModelVerbosity           string // 输出详略度设置
	ModelContextWindow       int64  // 显式声明的模型上下文窗口 Token 数
	ModelAutoCompactTokenLim int64  // 自动上下文压缩触发阈值 Token 数
}

// CodexConfiguredModel 描述从 Codex `config.toml` 提取出的一条可选模型条目（供模型选择器合并与路由）。
type CodexConfiguredModel struct {
	ModelID            string // 模型 ID
	DisplayName        string // 面向界面展示的模型名称
	ProviderID         string // 关联的 Codex model_provider ID
	ProviderName       string // 关联提供商的可读展示名称
	ProfileName        string // 来源 profile 名称（顶层默认模型为空）
	ReasoningEffort    string // 该模型关联的默认推理深度
	ModelContextWindow int64  // 原生声明的上下文窗口 Token 数
	IsDefault          bool   // 是否为当前激活默认模型
}

// CodexNativeModelConfig 汇总 Codex `config.toml` 的白名单模型与提供商配置。
type CodexNativeModelConfig struct {
	DefaultModel             string                          // 顶层默认 model 字段
	ActiveProviderID         string                          // 顶层默认 model_provider 字段
	ModelReasoningEffort     string                          // 顶层默认推理深度
	ModelVerbosity           string                          // 顶层默认输出详略度
	ModelContextWindow       int64                           // 顶层默认模型上下文窗口 Token 数
	ModelAutoCompactTokenLim int64                           // 顶层默认自动压缩阈值 Token 数
	Personality              string                          // 顶层人格/风格设定
	Providers                map[string]*CodexNativeProvider // 按 provider ID 索引的第三方提供商定义
	ProviderOrder            []string                        // 按原始声明顺序排列的提供商 ID 列表
	Profiles                 map[string]*CodexNativeProfile  // 按 profile 名称索引的模型路由配置
	ProfileOrder             []string                        // 按原始声明顺序排列的 profile 名称列表
}

// ConfiguredModels 返回去重并排序后的配置自定义模型列表（默认模型优先，其次按 profile 声明顺序）。
func (c *CodexNativeModelConfig) ConfiguredModels() []CodexConfiguredModel {
	if c == nil {
		return nil
	}
	var out []CodexConfiguredModel
	seen := make(map[string]int) // lowercase(modelID) -> index in out

	providerDisplay := func(pid string) string {
		pid = strings.TrimSpace(pid)
		if pid == "" {
			return ""
		}
		if p, ok := c.Providers[pid]; ok && p != nil && strings.TrimSpace(p.Name) != "" {
			return strings.TrimSpace(p.Name)
		}
		return pid
	}

	addEntry := func(entry CodexConfiguredModel) {
		entry.ModelID = strings.TrimSpace(entry.ModelID)
		if entry.ModelID == "" {
			return
		}
		key := strings.ToLower(entry.ModelID)
		if idx, exists := seen[key]; exists {
			// 已有条目补齐提供商或默认标记
			if out[idx].ProviderID == "" && entry.ProviderID != "" {
				out[idx].ProviderID = entry.ProviderID
				out[idx].ProviderName = entry.ProviderName
			}
			if out[idx].ReasoningEffort == "" && entry.ReasoningEffort != "" {
				out[idx].ReasoningEffort = entry.ReasoningEffort
			}
			if out[idx].ModelContextWindow == 0 && entry.ModelContextWindow > 0 {
				out[idx].ModelContextWindow = entry.ModelContextWindow
			}
			if entry.IsDefault {
				out[idx].IsDefault = true
			}
			return
		}
		seen[key] = len(out)
		out = append(out, entry)
	}

	if m := strings.TrimSpace(c.DefaultModel); m != "" {
		pid := strings.TrimSpace(c.ActiveProviderID)
		addEntry(CodexConfiguredModel{
			ModelID:            m,
			DisplayName:        m,
			ProviderID:         pid,
			ProviderName:       providerDisplay(pid),
			ReasoningEffort:    strings.TrimSpace(c.ModelReasoningEffort),
			ModelContextWindow: c.ModelContextWindow,
			IsDefault:          true,
		})
	}

	for _, pname := range c.ProfileOrder {
		prof := c.Profiles[pname]
		if prof == nil || strings.TrimSpace(prof.Model) == "" {
			continue
		}
		pid := strings.TrimSpace(prof.ModelProvider)
		if pid == "" {
			pid = strings.TrimSpace(c.ActiveProviderID)
		}
		addEntry(CodexConfiguredModel{
			ModelID:            strings.TrimSpace(prof.Model),
			DisplayName:        strings.TrimSpace(prof.Model),
			ProviderID:         pid,
			ProviderName:       providerDisplay(pid),
			ProfileName:        pname,
			ReasoningEffort:    strings.TrimSpace(prof.ModelReasoningEffort),
			ModelContextWindow: prof.ModelContextWindow,
			IsDefault:          strings.EqualFold(strings.TrimSpace(prof.Model), strings.TrimSpace(c.DefaultModel)) && strings.EqualFold(pid, strings.TrimSpace(c.ActiveProviderID)),
		})
	}

	return out
}

// ResolveModelProvider 根据目标模型 ID 反查该模型关联的 Codex `model_provider` 标识。
func (c *CodexNativeModelConfig) ResolveModelProvider(modelID string) string {
	if c == nil {
		return ""
	}
	target := strings.TrimSpace(modelID)
	if target != "" {
		if strings.EqualFold(strings.TrimSpace(c.DefaultModel), target) && strings.TrimSpace(c.ActiveProviderID) != "" {
			return strings.TrimSpace(c.ActiveProviderID)
		}
		for _, pname := range c.ProfileOrder {
			prof := c.Profiles[pname]
			if prof != nil && strings.EqualFold(strings.TrimSpace(prof.Model), target) {
				if p := strings.TrimSpace(prof.ModelProvider); p != "" {
					return p
				}
				if p := strings.TrimSpace(c.ActiveProviderID); p != "" {
					return p
				}
			}
		}
	}
	return strings.TrimSpace(c.ActiveProviderID)
}

// HasThirdPartyAuth 判断当前 Codex 配置是否指向第三方非 OpenAI 提供商且已具备可用鉴权信息
// （例如 `requires_openai_auth = false`、内联令牌、有效 `env_key` 环境变量或自定义认证头）。
func (c *CodexNativeModelConfig) HasThirdPartyAuth(envLookup func(string) string) bool {
	if c == nil || len(c.Providers) == 0 {
		return false
	}
	lookup := envLookup
	if lookup == nil {
		lookup = os.Getenv
	}
	checkProvider := func(p *CodexNativeProvider) bool {
		if p == nil {
			return false
		}
		if p.RequiresOpenAIAuth != nil && !*p.RequiresOpenAIAuth {
			return true
		}
		if strings.TrimSpace(p.ExperimentalBearerToken) != "" {
			return true
		}
		if ek := strings.TrimSpace(p.EnvKey); ek != "" && strings.TrimSpace(lookup(ek)) != "" {
			return true
		}
		for k, v := range p.HTTPHeaders {
			lk := strings.ToLower(strings.TrimSpace(k))
			if (lk == "authorization" || lk == "x-api-key" || lk == "api-key") && strings.TrimSpace(v) != "" {
				return true
			}
		}
		for _, envName := range p.EnvHTTPHeaders {
			if ek := strings.TrimSpace(envName); ek != "" && strings.TrimSpace(lookup(ek)) != "" {
				return true
			}
		}
		return false
	}

	if active := strings.TrimSpace(c.ActiveProviderID); active != "" && !strings.EqualFold(active, "openai") {
		if p, ok := c.Providers[active]; ok && checkProvider(p) {
			return true
		}
	}
	// 若未设顶层 active provider 但存在配置了完整凭据的自定义 provider 且在 profile 中被引用
	for _, pname := range c.ProfileOrder {
		prof := c.Profiles[pname]
		if prof == nil {
			continue
		}
		pid := strings.TrimSpace(prof.ModelProvider)
		if pid != "" && !strings.EqualFold(pid, "openai") {
			if p, ok := c.Providers[pid]; ok && checkProvider(p) {
				return true
			}
		}
	}
	return false
}

// SanitizeCodexConfigTOML 读取源 Codex `config.toml`（严格拒绝符号链接），
// 仅按安全白名单投影模型、提供商与模型级 profile 字段，生成用于隔离 `CODEX_HOME` 的无扩展 `config.toml` 文本。
func SanitizeCodexConfigTOML(sourcePath string) (string, *CodexNativeModelConfig, error) {
	cfg, _, _, err := ReadCodexNativeModelConfig(sourcePath)
	if err != nil {
		// 符号链接拒绝或无法读取时降级为极简静态基线，记录上层日志由调用方决定
		return RenderSanitizedCodexConfigTOML(nil), nil, err
	}
	return RenderSanitizedCodexConfigTOML(cfg), cfg, nil
}

// RenderSanitizedCodexConfigTOML 将已解析的白名单 [CodexNativeModelConfig] 渲染为受管隔离 `config.toml`。
func RenderSanitizedCodexConfigTOML(cfg *CodexNativeModelConfig) string {
	var b strings.Builder
	b.WriteString("# Managed by VerdorDaemon (design/0049 / BUG 0160): isolated CODEX_HOME baseline.\n")
	b.WriteString("check_for_update_on_startup = false\n")
	if cfg == nil {
		return b.String()
	}

	if v := strings.TrimSpace(cfg.ActiveProviderID); v != "" {
		b.WriteString("model_provider = " + formatTOMLString(v) + "\n")
	}
	if v := strings.TrimSpace(cfg.DefaultModel); v != "" {
		b.WriteString("model = " + formatTOMLString(v) + "\n")
	}
	if v := strings.TrimSpace(cfg.ModelReasoningEffort); v != "" {
		b.WriteString("model_reasoning_effort = " + formatTOMLString(v) + "\n")
	}
	if v := strings.TrimSpace(cfg.ModelVerbosity); v != "" {
		b.WriteString("model_verbosity = " + formatTOMLString(v) + "\n")
	}
	if cfg.ModelContextWindow > 0 {
		b.WriteString("model_context_window = " + strconv.FormatInt(cfg.ModelContextWindow, 10) + "\n")
	}
	if cfg.ModelAutoCompactTokenLim > 0 {
		b.WriteString("model_auto_compact_token_limit = " + strconv.FormatInt(cfg.ModelAutoCompactTokenLim, 10) + "\n")
	}
	if v := strings.TrimSpace(cfg.Personality); v != "" {
		b.WriteString("personality = " + formatTOMLString(v) + "\n")
	}

	for _, pid := range cfg.ProviderOrder {
		p := cfg.Providers[pid]
		if p == nil {
			continue
		}
		b.WriteString("\n")
		writeCodexProviderSection(&b, p)
	}

	for _, pname := range cfg.ProfileOrder {
		prof := cfg.Profiles[pname]
		if prof == nil {
			continue
		}
		if strings.TrimSpace(prof.Model) == "" && strings.TrimSpace(prof.ModelProvider) == "" && strings.TrimSpace(prof.ModelReasoningEffort) == "" {
			continue
		}
		b.WriteString("\n")
		writeCodexProfileSection(&b, prof)
	}

	return b.String()
}

// ReadCodexNativeModelConfig 只读解析目标路径的 Codex `config.toml`（严格拒绝符号链接）。
// 若文件不存在，返回空的非 nil 配置对象、`exists=false` 与 `err=nil`。
func ReadCodexNativeModelConfig(path string) (cfg *CodexNativeModelConfig, exists bool, warning string, err error) {
	cfg = newCodexNativeModelConfig()
	trimmed := strings.TrimSpace(path)
	if trimmed == "" {
		return cfg, false, "", nil
	}
	raw, fileExists, warn, rerr := readRegularNativeFileNoSymlink(trimmed)
	if rerr != nil {
		return cfg, fileExists, warn, rerr
	}
	if !fileExists || len(bytes.TrimSpace(raw)) == 0 {
		return cfg, fileExists, warn, nil
	}
	parsed, parseWarn := parseCodexConfigTOML(string(raw))
	if parseWarn != "" {
		warn = parseWarn
	}
	return parsed, true, warn, nil
}

// CodexNativeConfigToProto 将已解析的 [CodexNativeModelConfig] 转为严格脱敏的 Proto 响应（零明文密钥）。
func CodexNativeConfigToProto(
	accountID string,
	configPath string,
	exists bool,
	warning string,
	cfg *CodexNativeModelConfig,
) *corev1.HarnessThirdPartyModelsConfig {
	out := &corev1.HarnessThirdPartyModelsConfig{
		ProviderId:   "codex",
		AccountId:    contracts.NormalizeAccountID(accountID),
		Supported:    true,
		ConfigPath:   configPath,
		ConfigExists: exists,
		Warning:      strings.TrimSpace(warning),
	}
	if cfg == nil {
		return out
	}
	out.ActiveProviderId = strings.TrimSpace(cfg.ActiveProviderID)
	out.DefaultModel = strings.TrimSpace(cfg.DefaultModel)

	for _, pid := range cfg.ProviderOrder {
		p := cfg.Providers[pid]
		if p == nil {
			continue
		}
		reqOpenAI := false
		if p.RequiresOpenAIAuth != nil {
			reqOpenAI = *p.RequiresOpenAIAuth
		}
		hasInline := strings.TrimSpace(p.ExperimentalBearerToken) != ""
		hint := ""
		if hasInline {
			hint = FormatAPIKeyHint(p.ExperimentalBearerToken)
		}
		out.Providers = append(out.Providers, &corev1.HarnessThirdPartyProviderEntry{
			Id:                 p.ID,
			DisplayName:        strings.TrimSpace(p.Name),
			BaseUrl:            strings.TrimSpace(p.BaseURL),
			EnvKey:             strings.TrimSpace(p.EnvKey),
			WireApi:            strings.TrimSpace(p.WireAPI),
			RequiresOpenaiAuth: reqOpenAI,
			HasInlineToken:     hasInline,
			InlineTokenHint:    hint,
		})
	}

	for _, m := range cfg.ConfiguredModels() {
		desc := ""
		if m.ProviderName != "" {
			desc = m.ProviderName
		}
		var ctxWin uint64
		if m.ModelContextWindow > 0 {
			ctxWin = uint64(m.ModelContextWindow)
		}
		out.Models = append(out.Models, &corev1.HarnessThirdPartyModelEntry{
			ModelId:         m.ModelID,
			DisplayName:     m.DisplayName,
			ProviderId:      m.ProviderID,
			ProfileName:     m.ProfileName,
			IsDefault:       m.IsDefault,
			ReasoningEffort: m.ReasoningEffort,
			Description:     desc,
			ContextWindow:   ctxWin,
		})
	}
	return out
}

// PatchCodexNativeModelConfig 将用户在设置页编辑后的第三方提供商与模型配置双向原位写回目标 `config.toml`，
// 完整保留原文件中所有无关注释与非模型表段（如 `[mcp_servers.*]`、`[projects.*]`、`[features]` 等），
// 并对 `experimental_bearer_token` 严守 Write-Only 保护策略。
func PatchCodexNativeModelConfig(targetPath string, req *corev1.SaveHarnessThirdPartyModelsRequest) (*CodexNativeModelConfig, error) {
	trimmed := strings.TrimSpace(targetPath)
	if trimmed == "" {
		return nil, fmt.Errorf("%w: codex config path is empty", contracts.ErrConfigInvalid)
	}
	if req == nil {
		return nil, fmt.Errorf("%w: save request is nil", contracts.ErrInvalidArgument)
	}

	if err := ensureParentDirNoSymlink(trimmed); err != nil {
		return nil, err
	}
	existingRaw, _, _, err := readRegularNativeFileNoSymlink(trimmed)
	if err != nil {
		return nil, err
	}

	doc := splitTOMLDocument(string(existingRaw))
	existingCfg, _ := parseCodexConfigTOML(string(existingRaw))

	// 1. 规范化请求中的第三方提供商，保留已有高级字段与 Write-Only 令牌
	desiredProviders := make(map[string]*CodexNativeProvider, len(req.GetProviders()))
	desiredProviderOrder := make([]string, 0, len(req.GetProviders()))
	for _, rp := range req.GetProviders() {
		if rp == nil {
			continue
		}
		pid := strings.TrimSpace(rp.GetId())
		if err := validateCodexProviderKey(pid); err != nil {
			return nil, err
		}
		if _, dup := desiredProviders[pid]; dup {
			return nil, fmt.Errorf("%w: duplicate codex model provider id %q", contracts.ErrInvalidArgument, pid)
		}
		baseURL := strings.TrimSpace(rp.GetBaseUrl())
		if baseURL != "" && !strings.HasPrefix(baseURL, "http://") && !strings.HasPrefix(baseURL, "https://") {
			return nil, fmt.Errorf("%w: codex provider %q base_url must start with http:// or https://", contracts.ErrInvalidArgument, pid)
		}
		wireAPI := strings.TrimSpace(rp.GetWireApi())
		if wireAPI != "" && wireAPI != "responses" && wireAPI != "chat" {
			return nil, fmt.Errorf("%w: invalid codex wire_api %q (expected responses or chat)", contracts.ErrInvalidArgument, wireAPI)
		}

		reqOpenAI := rp.GetRequiresOpenaiAuth()
		np := &CodexNativeProvider{
			ID:                 pid,
			Name:               strings.TrimSpace(rp.GetDisplayName()),
			BaseURL:            baseURL,
			EnvKey:             strings.TrimSpace(rp.GetEnvKey()),
			WireAPI:            wireAPI,
			RequiresOpenAIAuth: &reqOpenAI,
		}
		if prev := existingCfg.Providers[pid]; prev != nil {
			np.HTTPHeaders = cloneStringMap(prev.HTTPHeaders)
			np.EnvHTTPHeaders = cloneStringMap(prev.EnvHTTPHeaders)
			np.QueryParams = cloneStringMap(prev.QueryParams)
			np.ExtraScalarLines = append([]codexKVLine(nil), prev.ExtraScalarLines...)
			// Write-Only 保护：未填新值且未要求清除时，完整保留原文件中的内联令牌。
			if !rp.GetClearInlineToken() {
				np.ExperimentalBearerToken = prev.ExperimentalBearerToken
			}
		}
		if newTok := strings.TrimSpace(rp.GetInlineToken()); newTok != "" {
			np.ExperimentalBearerToken = newTok
		}
		desiredProviders[pid] = np
		desiredProviderOrder = append(desiredProviderOrder, pid)
	}

	// 2. 规范化顶层默认模型 / 默认提供商与额外自定义模型 profiles（含原生 model_context_window 区间校验）
	activeProvider := strings.TrimSpace(req.GetActiveProviderId())
	defaultModel := strings.TrimSpace(req.GetDefaultModel())
	defaultEffort := ""
	var defaultContextWindow int64
	hasDefaultModelEntry := false

	type desiredProfileSpec struct {
		name          string
		modelID       string
		provider      string
		effort        string
		contextWindow int64
		preserved     bool
	}
	var desiredProfiles []desiredProfileSpec
	usedProfileNames := make(map[string]struct{})
	seenModelIDs := make(map[string]struct{})

	// 第一遍：校验各模型原生上下文窗口区间；如果模型列表中有显式 is_default 且顶层 default_model 为空，以它作为默认模型
	for _, rm := range req.GetModels() {
		if rm == nil {
			continue
		}
		mid := strings.TrimSpace(rm.GetModelId())
		if mid == "" {
			continue
		}
		if cw := rm.GetContextWindow(); cw > 0 && !isValidContextWindowRange(cw) {
			return nil, fmt.Errorf("%w: codex model %q context_window %d must be between %d and %d",
				contracts.ErrInvalidArgument, mid, cw, MinModelContextWindow, MaxModelContextWindow)
		}
		if defaultModel == "" && rm.GetIsDefault() {
			defaultModel = mid
			if activeProvider == "" && strings.TrimSpace(rm.GetProviderId()) != "" {
				activeProvider = strings.TrimSpace(rm.GetProviderId())
			}
		}
	}

	// 第二遍：把所有模型分为「顶层默认模型」与「[profiles.<name>] 额外自定义模型」
	for _, rm := range req.GetModels() {
		if rm == nil {
			continue
		}
		mid := strings.TrimSpace(rm.GetModelId())
		if mid == "" {
			continue
		}
		low := strings.ToLower(mid)
		if _, dup := seenModelIDs[low]; dup {
			continue
		}
		seenModelIDs[low] = struct{}{}

		mpid := strings.TrimSpace(rm.GetProviderId())
		if mpid == "" {
			mpid = activeProvider
		}
		effort := strings.TrimSpace(rm.GetReasoningEffort())
		ctxWin := int64(rm.GetContextWindow())
		isTopDefault := defaultModel != "" && strings.EqualFold(mid, defaultModel) && (mpid == "" || activeProvider == "" || strings.EqualFold(mpid, activeProvider))
		if isTopDefault {
			hasDefaultModelEntry = true
			defaultContextWindow = ctxWin
			if mpid != "" && activeProvider == "" {
				activeProvider = mpid
			}
			if effort != "" {
				defaultEffort = effort
			}
			continue
		}
		pname := sanitizeCodexProfileName(strings.TrimSpace(rm.GetProfileName()), mid, usedProfileNames)
		usedProfileNames[pname] = struct{}{}
		desiredProfiles = append(desiredProfiles, desiredProfileSpec{
			name:          pname,
			modelID:       mid,
			provider:      mpid,
			effort:        effort,
			contextWindow: ctxWin,
		})
	}

	// 3. 更新顶层区（仅修改 model / model_provider / model_context_window / 可选 model_reasoning_effort，其余顶层行原样保留）
	doc.topLines = patchTOMLSectionScalar(doc.topLines, "model_provider", activeProvider)
	doc.topLines = patchTOMLSectionScalar(doc.topLines, "model", defaultModel)
	if defaultEffort != "" {
		doc.topLines = patchTOMLSectionScalar(doc.topLines, "model_reasoning_effort", defaultEffort)
	}
	if hasDefaultModelEntry || defaultModel == "" {
		doc.topLines = patchTOMLSectionInt(doc.topLines, "model_context_window", defaultContextWindow)
	}

	// 4. 组装新的 Sections：
	//    - 所有非 model_providers.* 且非已管理的 profiles.* 段落逐字保留；
	//    - model_providers.* 按 desiredProviderOrder 写入；
	//    - profiles.* 若原段落包含非模型键且未在 desiredProfiles 中则仅清掉 model 字段保其余键；
	//      若原段落仅含模型键且已被移除则整体删除；
	//      desiredProfiles 中匹配原段落的原位更新、新增的追加到末尾。
	desiredProfileByName := make(map[string]desiredProfileSpec, len(desiredProfiles))
	for _, dp := range desiredProfiles {
		desiredProfileByName[dp.name] = dp
	}
	emittedProfiles := make(map[string]bool, len(desiredProfiles))
	var keptSections []tomlSectionBlock

	for _, sec := range doc.sections {
		if len(sec.path) >= 2 && sec.path[0] == "model_providers" {
			// 旧的 [model_providers.*] 与其子表统一由下方重建输出，确保顺序与结构整洁且零残留
			continue
		}
		if len(sec.path) == 2 && sec.path[0] == "profiles" {
			pname := sec.path[1]
			if dp, ok := desiredProfileByName[pname]; ok {
				updated := append([]string(nil), sec.lines...)
				updated = patchTOMLSectionScalar(updated, "model_provider", dp.provider)
				updated = patchTOMLSectionScalar(updated, "model", dp.modelID)
				if dp.effort != "" {
					updated = patchTOMLSectionScalar(updated, "model_reasoning_effort", dp.effort)
				}
				updated = patchTOMLSectionInt(updated, "model_context_window", dp.contextWindow)
				keptSections = append(keptSections, tomlSectionBlock{
					header: sec.header,
					path:   sec.path,
					lines:  updated,
				})
				emittedProfiles[pname] = true
				continue
			}
			// 原 profile 不在新列表中：若仅含模型相关键则删除，若含其他非模型配置则仅移除 model 键保留其余。
			if isModelOnlyProfileSection(sec.lines) {
				continue
			}
			cleaned := patchTOMLSectionScalar(append([]string(nil), sec.lines...), "model", "")
			cleaned = patchTOMLSectionScalar(cleaned, "model_provider", "")
			cleaned = patchTOMLSectionInt(cleaned, "model_context_window", 0)
			keptSections = append(keptSections, tomlSectionBlock{
				header: sec.header,
				path:   sec.path,
				lines:  cleaned,
			})
			continue
		}
		keptSections = append(keptSections, sec)
	}

	var out strings.Builder
	topText := strings.TrimRight(strings.Join(doc.topLines, "\n"), "\n")
	if strings.TrimSpace(topText) != "" {
		out.WriteString(topText)
		out.WriteString("\n")
	}

	for _, sec := range keptSections {
		if out.Len() > 0 {
			out.WriteString("\n")
		}
		out.WriteString(sec.header)
		out.WriteString("\n")
		body := strings.TrimRight(strings.Join(sec.lines, "\n"), "\n")
		if body != "" {
			out.WriteString(body)
			out.WriteString("\n")
		}
	}

	for _, pid := range desiredProviderOrder {
		p := desiredProviders[pid]
		if p == nil {
			continue
		}
		if out.Len() > 0 {
			out.WriteString("\n")
		}
		writeCodexProviderSection(&out, p)
	}

	for _, dp := range desiredProfiles {
		if emittedProfiles[dp.name] {
			continue
		}
		if out.Len() > 0 {
			out.WriteString("\n")
		}
		writeCodexProfileSection(&out, &CodexNativeProfile{
			Name:                 dp.name,
			Model:                dp.modelID,
			ModelProvider:        dp.provider,
			ModelReasoningEffort: dp.effort,
			ModelContextWindow:   dp.contextWindow,
		})
	}

	rendered := out.String()
	if rendered != "" && !strings.HasSuffix(rendered, "\n") {
		rendered += "\n"
	}

	dir := filepath.Dir(trimmed)
	if err := utility.ReplaceWithPrivateTemp(dir, ".config-*.toml.tmp", trimmed, []byte(rendered)); err != nil {
		return nil, fmt.Errorf("write codex config.toml: %w", err)
	}
	if err := os.Chmod(trimmed, 0o600); err != nil {
		return nil, fmt.Errorf("chmod codex config.toml: %w", err)
	}

	updated, _, _, err := ReadCodexNativeModelConfig(trimmed)
	if err != nil {
		return nil, err
	}
	return updated, nil
}

// ==============================
// 私有纯 Go TOML 解析、校验与原位更新助手
// ==============================

type codexKVLine struct {
	Key      string
	RawValue string
}

type tomlSectionBlock struct {
	header string
	path   []string
	lines  []string
}

type tomlSplitDoc struct {
	topLines []string
	sections []tomlSectionBlock
}

func newCodexNativeModelConfig() *CodexNativeModelConfig {
	return &CodexNativeModelConfig{
		Providers: make(map[string]*CodexNativeProvider),
		Profiles:  make(map[string]*CodexNativeProfile),
	}
}

func validateCodexProviderKey(pid string) error {
	if pid == "" {
		return fmt.Errorf("%w: codex model provider id is required", contracts.ErrInvalidArgument)
	}
	if len(pid) > 64 {
		return fmt.Errorf("%w: codex model provider id %q is too long", contracts.ErrInvalidArgument, pid)
	}
	for i := 0; i < len(pid); i++ {
		ch := pid[i]
		if !((ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '-' || ch == '_') {
			return fmt.Errorf("%w: codex model provider id %q contains invalid character %q (only letters, digits, '-' and '_' allowed)", contracts.ErrInvalidArgument, pid, ch)
		}
	}
	return nil
}

func sanitizeCodexProfileName(preferred, modelID string, used map[string]struct{}) string {
	buildSlug := func(raw string) string {
		var b strings.Builder
		for i := 0; i < len(raw); i++ {
			ch := raw[i]
			switch {
			case (ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9') || ch == '_' || ch == '-':
				b.WriteByte(ch)
			case ch >= 'A' && ch <= 'Z':
				b.WriteByte(ch + ('a' - 'A'))
			default:
				b.WriteByte('_')
			}
		}
		s := strings.Trim(b.String(), "_-")
		if s == "" {
			s = "model"
		}
		if len(s) > 48 {
			s = s[:48]
		}
		return s
	}

	base := ""
	if strings.TrimSpace(preferred) != "" {
		base = buildSlug(preferred)
	} else {
		base = buildSlug(modelID)
	}
	candidate := base
	for i := 2; ; i++ {
		if _, exists := used[candidate]; !exists {
			return candidate
		}
		candidate = fmt.Sprintf("%s_%d", base, i)
	}
}

func isModelOnlyProfileSection(lines []string) bool {
	hasAnyKV := false
	for _, line := range lines {
		key, _, ok := splitTOMLKeyValue(line)
		if !ok {
			continue
		}
		hasAnyKV = true
		switch key {
		case "model", "model_provider", "model_reasoning_effort", "model_verbosity", "model_context_window", "model_auto_compact_token_limit":
			// 模型相关键
		default:
			return false
		}
	}
	return hasAnyKV
}

func splitTOMLDocument(raw string) tomlSplitDoc {
	normalized := strings.ReplaceAll(raw, "\r\n", "\n")
	if normalized == "" {
		return tomlSplitDoc{}
	}
	lines := strings.Split(normalized, "\n")
	if len(lines) > 0 && lines[len(lines)-1] == "" {
		lines = lines[:len(lines)-1]
	}

	var doc tomlSplitDoc
	inMultiline := "" // `"""` or `'''`
	var cur *tomlSectionBlock

	for _, line := range lines {
		if inMultiline != "" {
			if cur == nil {
				doc.topLines = append(doc.topLines, line)
			} else {
				cur.lines = append(cur.lines, line)
			}
			if strings.Contains(line, inMultiline) {
				inMultiline = ""
			}
			continue
		}

		if path, isHeader := parseTOMLTableHeader(line); isHeader {
			if cur != nil {
				doc.sections = append(doc.sections, *cur)
			}
			cur = &tomlSectionBlock{
				header: strings.TrimSpace(line),
				path:   path,
			}
			continue
		}

		if cur == nil {
			doc.topLines = append(doc.topLines, line)
		} else {
			cur.lines = append(cur.lines, line)
		}

		if ml := detectUnclosedMultilineQuote(line); ml != "" {
			inMultiline = ml
		}
	}
	if cur != nil {
		doc.sections = append(doc.sections, *cur)
	}
	return doc
}

func parseCodexConfigTOML(raw string) (*CodexNativeModelConfig, string) {
	cfg := newCodexNativeModelConfig()
	doc := splitTOMLDocument(raw)

	ensureProvider := func(id string) *CodexNativeProvider {
		p, ok := cfg.Providers[id]
		if !ok {
			p = &CodexNativeProvider{ID: id}
			cfg.Providers[id] = p
			cfg.ProviderOrder = append(cfg.ProviderOrder, id)
		}
		return p
	}
	ensureProfile := func(name string) *CodexNativeProfile {
		p, ok := cfg.Profiles[name]
		if !ok {
			p = &CodexNativeProfile{Name: name}
			cfg.Profiles[name] = p
			cfg.ProfileOrder = append(cfg.ProfileOrder, name)
		}
		return p
	}

	// 解析顶层白名单键
	for _, line := range doc.topLines {
		key, valRaw, ok := splitTOMLKeyValue(line)
		if !ok {
			continue
		}
		switch key {
		case "model":
			if s, ok := parseTOMLString(valRaw); ok {
				cfg.DefaultModel = strings.TrimSpace(s)
			}
		case "model_provider":
			if s, ok := parseTOMLString(valRaw); ok {
				cfg.ActiveProviderID = strings.TrimSpace(s)
			}
		case "model_reasoning_effort":
			if s, ok := parseTOMLString(valRaw); ok {
				cfg.ModelReasoningEffort = strings.TrimSpace(s)
			}
		case "model_verbosity":
			if s, ok := parseTOMLString(valRaw); ok {
				cfg.ModelVerbosity = strings.TrimSpace(s)
			}
		case "model_context_window":
			if n, ok := parseTOMLInt(valRaw); ok && n > 0 {
				cfg.ModelContextWindow = n
			}
		case "model_auto_compact_token_limit":
			if n, ok := parseTOMLInt(valRaw); ok && n > 0 {
				cfg.ModelAutoCompactTokenLim = n
			}
		case "personality":
			if s, ok := parseTOMLString(valRaw); ok {
				cfg.Personality = strings.TrimSpace(s)
			}
		}
	}

	// 解析白名单节：[model_providers.<id>], [model_providers.<id>.(http_headers|env_http_headers|query_params)], [profiles.<name>]
	for _, sec := range doc.sections {
		if len(sec.path) == 0 {
			continue
		}
		if sec.path[0] == "model_providers" && len(sec.path) >= 2 {
			pid := strings.TrimSpace(sec.path[1])
			if pid == "" {
				continue
			}
			p := ensureProvider(pid)
			if len(sec.path) == 2 {
				for _, line := range sec.lines {
					key, valRaw, ok := splitTOMLKeyValue(line)
					if !ok {
						continue
					}
					switch key {
					case "name":
						if s, ok := parseTOMLString(valRaw); ok {
							p.Name = s
						}
					case "base_url":
						if s, ok := parseTOMLString(valRaw); ok {
							p.BaseURL = strings.TrimSpace(s)
						}
					case "env_key":
						if s, ok := parseTOMLString(valRaw); ok {
							p.EnvKey = strings.TrimSpace(s)
						}
					case "wire_api":
						if s, ok := parseTOMLString(valRaw); ok {
							p.WireAPI = strings.TrimSpace(s)
						}
					case "requires_openai_auth":
						if b, ok := parseTOMLBool(valRaw); ok {
							v := b
							p.RequiresOpenAIAuth = &v
						}
					case "experimental_bearer_token":
						if s, ok := parseTOMLString(valRaw); ok {
							p.ExperimentalBearerToken = strings.TrimSpace(s)
						}
					case "http_headers":
						if m := parseTOMLInlineStringMap(valRaw); len(m) > 0 {
							p.HTTPHeaders = mergeStringMap(p.HTTPHeaders, m)
						}
					case "env_http_headers":
						if m := parseTOMLInlineStringMap(valRaw); len(m) > 0 {
							p.EnvHTTPHeaders = mergeStringMap(p.EnvHTTPHeaders, m)
						}
					case "query_params":
						if m := parseTOMLInlineStringMap(valRaw); len(m) > 0 {
							p.QueryParams = mergeStringMap(p.QueryParams, m)
						}
					case "request_max_retries", "stream_max_retries", "stream_idle_timeout_ms", "supports_websockets":
						if clean := stripTOMLInlineComment(valRaw); clean != "" {
							p.ExtraScalarLines = append(p.ExtraScalarLines, codexKVLine{Key: key, RawValue: clean})
						}
					}
				}
			} else if len(sec.path) == 3 {
				sub := sec.path[2]
				for _, line := range sec.lines {
					key, valRaw, ok := splitTOMLKeyValue(line)
					if !ok {
						continue
					}
					valStr, ok := parseTOMLString(valRaw)
					if !ok {
						continue
					}
					switch sub {
					case "http_headers":
						if p.HTTPHeaders == nil {
							p.HTTPHeaders = make(map[string]string)
						}
						p.HTTPHeaders[key] = valStr
					case "env_http_headers":
						if p.EnvHTTPHeaders == nil {
							p.EnvHTTPHeaders = make(map[string]string)
						}
						p.EnvHTTPHeaders[key] = valStr
					case "query_params":
						if p.QueryParams == nil {
							p.QueryParams = make(map[string]string)
						}
						p.QueryParams[key] = valStr
					}
				}
			}
			continue
		}

		if sec.path[0] == "profiles" && len(sec.path) == 2 {
			pname := strings.TrimSpace(sec.path[1])
			if pname == "" {
				continue
			}
			prof := ensureProfile(pname)
			for _, line := range sec.lines {
				key, valRaw, ok := splitTOMLKeyValue(line)
				if !ok {
					continue
				}
				switch key {
				case "model":
					if s, ok := parseTOMLString(valRaw); ok {
						prof.Model = strings.TrimSpace(s)
					}
				case "model_provider":
					if s, ok := parseTOMLString(valRaw); ok {
						prof.ModelProvider = strings.TrimSpace(s)
					}
				case "model_reasoning_effort":
					if s, ok := parseTOMLString(valRaw); ok {
						prof.ModelReasoningEffort = strings.TrimSpace(s)
					}
				case "model_verbosity":
					if s, ok := parseTOMLString(valRaw); ok {
						prof.ModelVerbosity = strings.TrimSpace(s)
					}
				case "model_context_window":
					if n, ok := parseTOMLInt(valRaw); ok && n > 0 {
						prof.ModelContextWindow = n
					}
				case "model_auto_compact_token_limit":
					if n, ok := parseTOMLInt(valRaw); ok && n > 0 {
						prof.ModelAutoCompactTokenLim = n
					}
				}
			}
		}
	}

	return cfg, ""
}

func writeCodexProviderSection(b *strings.Builder, p *CodexNativeProvider) {
	b.WriteString("[model_providers." + formatTOMLKeySegment(p.ID) + "]\n")
	if v := strings.TrimSpace(p.Name); v != "" {
		b.WriteString("name = " + formatTOMLString(v) + "\n")
	}
	if v := strings.TrimSpace(p.BaseURL); v != "" {
		b.WriteString("base_url = " + formatTOMLString(v) + "\n")
	}
	if v := strings.TrimSpace(p.EnvKey); v != "" {
		b.WriteString("env_key = " + formatTOMLString(v) + "\n")
	}
	if v := strings.TrimSpace(p.WireAPI); v != "" {
		b.WriteString("wire_api = " + formatTOMLString(v) + "\n")
	}
	if p.RequiresOpenAIAuth != nil {
		b.WriteString("requires_openai_auth = " + strconv.FormatBool(*p.RequiresOpenAIAuth) + "\n")
	}
	if v := strings.TrimSpace(p.ExperimentalBearerToken); v != "" {
		b.WriteString("experimental_bearer_token = " + formatTOMLString(v) + "\n")
	}
	for _, extra := range p.ExtraScalarLines {
		if strings.TrimSpace(extra.Key) != "" && strings.TrimSpace(extra.RawValue) != "" {
			b.WriteString(formatTOMLKeySegment(extra.Key) + " = " + extra.RawValue + "\n")
		}
	}
	writeCodexSubTable(b, p.ID, "http_headers", p.HTTPHeaders)
	writeCodexSubTable(b, p.ID, "env_http_headers", p.EnvHTTPHeaders)
	writeCodexSubTable(b, p.ID, "query_params", p.QueryParams)
}

func writeCodexSubTable(b *strings.Builder, providerID, subName string, m map[string]string) {
	if len(m) == 0 {
		return
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	b.WriteString("\n[model_providers." + formatTOMLKeySegment(providerID) + "." + subName + "]\n")
	for _, k := range keys {
		b.WriteString(formatTOMLKeySegment(k) + " = " + formatTOMLString(m[k]) + "\n")
	}
}

func writeCodexProfileSection(b *strings.Builder, prof *CodexNativeProfile) {
	b.WriteString("[profiles." + formatTOMLKeySegment(prof.Name) + "]\n")
	if v := strings.TrimSpace(prof.ModelProvider); v != "" {
		b.WriteString("model_provider = " + formatTOMLString(v) + "\n")
	}
	if v := strings.TrimSpace(prof.Model); v != "" {
		b.WriteString("model = " + formatTOMLString(v) + "\n")
	}
	if v := strings.TrimSpace(prof.ModelReasoningEffort); v != "" {
		b.WriteString("model_reasoning_effort = " + formatTOMLString(v) + "\n")
	}
	if v := strings.TrimSpace(prof.ModelVerbosity); v != "" {
		b.WriteString("model_verbosity = " + formatTOMLString(v) + "\n")
	}
	if prof.ModelContextWindow > 0 {
		b.WriteString("model_context_window = " + strconv.FormatInt(prof.ModelContextWindow, 10) + "\n")
	}
	if prof.ModelAutoCompactTokenLim > 0 {
		b.WriteString("model_auto_compact_token_limit = " + strconv.FormatInt(prof.ModelAutoCompactTokenLim, 10) + "\n")
	}
}

func patchTOMLSectionScalar(lines []string, key, value string) []string {
	trimmedVal := strings.TrimSpace(value)
	var out []string
	replaced := false
	for _, line := range lines {
		k, _, ok := splitTOMLKeyValue(line)
		if ok && k == key {
			if trimmedVal == "" {
				continue
			}
			if !replaced {
				out = append(out, key+" = "+formatTOMLString(trimmedVal))
				replaced = true
			}
			continue
		}
		out = append(out, line)
	}
	if trimmedVal != "" && !replaced {
		out = append(out, key+" = "+formatTOMLString(trimmedVal))
	}
	return out
}

func patchTOMLSectionInt(lines []string, key string, value int64) []string {
	var out []string
	replaced := false
	for _, line := range lines {
		k, _, ok := splitTOMLKeyValue(line)
		if ok && k == key {
			if value <= 0 {
				continue
			}
			if !replaced {
				out = append(out, key+" = "+strconv.FormatInt(value, 10))
				replaced = true
			}
			continue
		}
		out = append(out, line)
	}
	if value > 0 && !replaced {
		insertAt := len(out)
		for insertAt > 0 && strings.TrimSpace(out[insertAt-1]) == "" {
			insertAt--
		}
		entryLine := key + " = " + strconv.FormatInt(value, 10)
		out = append(out[:insertAt], append([]string{entryLine}, out[insertAt:]...)...)
	}
	return out
}

func parseTOMLTableHeader(line string) ([]string, bool) {
	trimmed := strings.TrimSpace(stripTOMLInlineComment(line))
	if len(trimmed) < 3 || trimmed[0] != '[' || trimmed[len(trimmed)-1] != ']' {
		return nil, false
	}
	// [[array_of_tables]] 同样视为表头切换，以免把后续键误解析为顶层键
	inner := trimmed[1 : len(trimmed)-1]
	if strings.HasPrefix(inner, "[") && strings.HasSuffix(inner, "]") {
		inner = strings.TrimSpace(inner[1 : len(inner)-1])
		segs, ok := parseTOMLDottedKey(inner)
		if !ok || len(segs) == 0 {
			return []string{"__array__"}, true
		}
		return append([]string{"__array__"}, segs...), true
	}
	segs, ok := parseTOMLDottedKey(strings.TrimSpace(inner))
	if !ok || len(segs) == 0 {
		return nil, false
	}
	return segs, true
}

func parseTOMLDottedKey(s string) ([]string, bool) {
	var segs []string
	i := 0
	for i < len(s) {
		for i < len(s) && (s[i] == ' ' || s[i] == '\t') {
			i++
		}
		if i >= len(s) {
			break
		}
		var seg string
		if s[i] == '"' || s[i] == '\'' {
			quote := s[i]
			i++
			start := i
			var buf strings.Builder
			closed := false
			for i < len(s) {
				if quote == '"' && s[i] == '\\' && i+1 < len(s) {
					buf.WriteByte(s[i+1])
					i += 2
					continue
				}
				if s[i] == quote {
					closed = true
					i++
					break
				}
				buf.WriteByte(s[i])
				i++
			}
			if !closed {
				return nil, false
			}
			_ = start
			seg = buf.String()
		} else {
			start := i
			for i < len(s) && s[i] != '.' && s[i] != ' ' && s[i] != '\t' {
				i++
			}
			seg = s[start:i]
		}
		if seg == "" {
			return nil, false
		}
		segs = append(segs, seg)
		for i < len(s) && (s[i] == ' ' || s[i] == '\t') {
			i++
		}
		if i < len(s) {
			if s[i] != '.' {
				return nil, false
			}
			i++
		}
	}
	return segs, len(segs) > 0
}

func splitTOMLKeyValue(line string) (string, string, bool) {
	trimmed := strings.TrimSpace(line)
	if trimmed == "" || strings.HasPrefix(trimmed, "#") || strings.HasPrefix(trimmed, "[") {
		return "", "", false
	}
	inSingle := false
	inDouble := false
	escaped := false
	eqIdx := -1
	for i := 0; i < len(trimmed); i++ {
		ch := trimmed[i]
		if escaped {
			escaped = false
			continue
		}
		if inDouble {
			if ch == '\\' {
				escaped = true
			} else if ch == '"' {
				inDouble = false
			}
			continue
		}
		if inSingle {
			if ch == '\'' {
				inSingle = false
			}
			continue
		}
		switch ch {
		case '"':
			inDouble = true
		case '\'':
			inSingle = true
		case '#':
			return "", "", false
		case '=':
			eqIdx = i
		}
		if eqIdx >= 0 {
			break
		}
	}
	if eqIdx <= 0 {
		return "", "", false
	}
	keyPart := strings.TrimSpace(trimmed[:eqIdx])
	valPart := strings.TrimSpace(trimmed[eqIdx+1:])
	segs, ok := parseTOMLDottedKey(keyPart)
	if !ok || len(segs) != 1 {
		return "", "", false
	}
	return segs[0], valPart, true
}

func stripTOMLInlineComment(raw string) string {
	inSingle := false
	inDouble := false
	escaped := false
	for i := 0; i < len(raw); i++ {
		ch := raw[i]
		if escaped {
			escaped = false
			continue
		}
		if inDouble {
			if ch == '\\' {
				escaped = true
			} else if ch == '"' {
				inDouble = false
			}
			continue
		}
		if inSingle {
			if ch == '\'' {
				inSingle = false
			}
			continue
		}
		switch ch {
		case '"':
			inDouble = true
		case '\'':
			inSingle = true
		case '#':
			return strings.TrimSpace(raw[:i])
		}
	}
	return strings.TrimSpace(raw)
}

func detectUnclosedMultilineQuote(line string) string {
	_, val, ok := splitTOMLKeyValue(line)
	if !ok {
		return ""
	}
	if strings.HasPrefix(val, `"""`) && strings.Count(val, `"""`) == 1 {
		return `"""`
	}
	if strings.HasPrefix(val, `'''`) && strings.Count(val, `'''`) == 1 {
		return `'''`
	}
	return ""
}

func parseTOMLString(raw string) (string, bool) {
	clean := stripTOMLInlineComment(raw)
	if len(clean) >= 2 && clean[0] == '"' && clean[len(clean)-1] == '"' {
		if u, err := strconv.Unquote(clean); err == nil {
			return u, true
		}
		return clean[1 : len(clean)-1], true
	}
	if len(clean) >= 2 && clean[0] == '\'' && clean[len(clean)-1] == '\'' {
		return clean[1 : len(clean)-1], true
	}
	return "", false
}

func parseTOMLBool(raw string) (bool, bool) {
	clean := strings.ToLower(stripTOMLInlineComment(raw))
	switch clean {
	case "true":
		return true, true
	case "false":
		return false, true
	default:
		return false, false
	}
}

func parseTOMLInt(raw string) (int64, bool) {
	clean := strings.ReplaceAll(stripTOMLInlineComment(raw), "_", "")
	n, err := strconv.ParseInt(clean, 10, 64)
	if err != nil {
		return 0, false
	}
	return n, true
}

func parseTOMLInlineStringMap(raw string) map[string]string {
	clean := stripTOMLInlineComment(raw)
	if len(clean) < 2 || clean[0] != '{' || clean[len(clean)-1] != '}' {
		return nil
	}
	inner := strings.TrimSpace(clean[1 : len(clean)-1])
	if inner == "" {
		return nil
	}
	out := make(map[string]string)
	// 按逗号切分顶层键值对（忽略引号内逗号）
	var parts []string
	start := 0
	inSingle, inDouble, escaped := false, false, false
	for i := 0; i < len(inner); i++ {
		ch := inner[i]
		if escaped {
			escaped = false
			continue
		}
		if inDouble {
			if ch == '\\' {
				escaped = true
			} else if ch == '"' {
				inDouble = false
			}
			continue
		}
		if inSingle {
			if ch == '\'' {
				inSingle = false
			}
			continue
		}
		switch ch {
		case '"':
			inDouble = true
		case '\'':
			inSingle = true
		case ',':
			parts = append(parts, strings.TrimSpace(inner[start:i]))
			start = i + 1
		}
	}
	if start < len(inner) {
		parts = append(parts, strings.TrimSpace(inner[start:]))
	}
	for _, part := range parts {
		k, vRaw, ok := splitTOMLKeyValue(part)
		if !ok {
			continue
		}
		if v, ok := parseTOMLString(vRaw); ok {
			out[k] = v
		}
	}
	return out
}

func formatTOMLString(s string) string {
	return strconv.Quote(s)
}

func formatTOMLKeySegment(k string) string {
	if k == "" {
		return `""`
	}
	bare := true
	for i := 0; i < len(k); i++ {
		ch := k[i]
		if !((ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '-' || ch == '_') {
			bare = false
			break
		}
	}
	if bare {
		return k
	}
	return strconv.Quote(k)
}

func cloneStringMap(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func mergeStringMap(dst, src map[string]string) map[string]string {
	if len(src) == 0 {
		return dst
	}
	if dst == nil {
		dst = make(map[string]string, len(src))
	}
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

// readRegularNativeFileNoSymlink 遵守 incidents/0007：拒绝符号链接、目录与超大文件，安全读取原生配置字节。
func readRegularNativeFileNoSymlink(path string) (data []byte, exists bool, warning string, err error) {
	info, lerr := os.Lstat(path)
	if lerr != nil {
		if errors.Is(lerr, os.ErrNotExist) {
			return nil, false, "", nil
		}
		return nil, false, "", fmt.Errorf("stat native config %q: %w", path, lerr)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return nil, true, "目标配置文件为符号链接，已出于安全原因拒绝读取或覆盖", fmt.Errorf("%w: refusing to follow symlink %q", contracts.ErrConfigInvalid, path)
	}
	if !info.Mode().IsRegular() {
		return nil, true, "目标配置路径不是常规文件", fmt.Errorf("%w: native config path %q is not a regular file", contracts.ErrConfigInvalid, path)
	}
	if info.Size() > maxNativeHarnessConfigBytes {
		return nil, true, "目标配置文件超过 1MB 上限", fmt.Errorf("%w: native config %q exceeds max size", contracts.ErrConfigInvalid, path)
	}
	raw, rerr := os.ReadFile(path)
	if rerr != nil {
		return nil, true, "", fmt.Errorf("read native config %q: %w", path, rerr)
	}
	return raw, true, "", nil
}

// ensureParentDirNoSymlink 确保原生配置文件的直接父目录存在且自身不是符号链接（0700 权限创建）。
func ensureParentDirNoSymlink(filePath string) error {
	parent := filepath.Dir(filePath)
	if info, err := os.Lstat(parent); err == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: refusing to write under symlink parent %q", contracts.ErrConfigInvalid, parent)
		}
		if !info.IsDir() {
			return fmt.Errorf("%w: parent path %q is not a directory", contracts.ErrConfigInvalid, parent)
		}
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("lstat parent %q: %w", parent, err)
	}
	return os.MkdirAll(parent, 0o700)
}
