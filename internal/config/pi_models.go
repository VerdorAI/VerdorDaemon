package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 导出 Pi 原生 models.json 只读解析与上下文查询方法（design/0069）
// ==============================

// PiConfiguredModel 描述从宿主机 ~/.pi/agent/models.json 中只读解析出的单个自定义模型条目。
type PiConfiguredModel struct {
	ProviderID       string             // Pi models.json 中的子服务商键名
	ModelID          string             // 原始模型 ID（原样透传给上游接口，绝不篡改）
	DisplayName      string             // 展示名称（缺省回退 ModelID）
	ContextWindow    uint64             // 原生声明的有效上下文窗口 Token 数（超出合法区间或未填为 0）
	MaxTokens        uint64             // 原生声明的有效最大输出 Token 数
	Reasoning        bool               // 原生声明是否启用思考/推理能力
	ThinkingLevelMap map[string]*string // 原生声明的思考深度映射表（值为 nil 表示该档位显式禁用）
}

// PiNativeProvider 描述宿主机 ~/.pi/agent/models.json 中单个脱敏后的服务商配置摘要。
type PiNativeProvider struct {
	ID         string              // 服务商键名
	BaseURL    string              // API 基础地址
	API        string              // 协议方言标识
	HasAPIKey  bool                // 是否配置了非空 API 密钥（绝不回传明文）
	APIKeyHint string              // 脱敏后的密钥掩码提示
	Models     []PiConfiguredModel // 该服务商下声明的模型列表
}

// PiNativeModelConfig 汇总宿主机 ~/.pi/agent/models.json 的只读解析结果。
// 本结构仅用于只读展示与上下文上限查询，绝不写回宿主 Pi 配置文件。
type PiNativeModelConfig struct {
	ConfigPath string              // 宿主 ~/.pi/agent/models.json 绝对路径
	Exists     bool                // 目标配置文件是否存在
	Warning    string              // 符号链接拦截或 JSON 格式异常时的可读告警
	Providers  []PiNativeProvider  // 按 provider ID 确定性排序的脱敏服务商列表
	Models     []PiConfiguredModel // 聚合后的全部模型列表
}

// LookupContextWindow 按原始 modelID（兼容 `<subProvider>/<model>` 与裸 `<model>` 两种形态）
// 查询 Pi 原生配置中显式声明的有效上下文窗口 Token 数；未命中或未声明时返回 0。
func (c *PiNativeModelConfig) LookupContextWindow(modelID string) uint64 {
	if c == nil || len(c.Models) == 0 {
		return 0
	}
	target := strings.TrimSpace(modelID)
	if target == "" {
		return 0
	}

	subProv, bare, hasSlash := strings.Cut(target, "/")
	if hasSlash {
		subProv = strings.TrimSpace(subProv)
		bare = strings.TrimSpace(bare)
		// 1. 优先精确匹配 (subProvider, bareModel)；若显式声明且未填 contextWindow，直接返回 0 避免串读其他服务商同名模型。
		if subProv != "" && bare != "" {
			for _, m := range c.Models {
				if strings.EqualFold(m.ProviderID, subProv) && strings.EqualFold(m.ModelID, bare) {
					return m.ContextWindow
				}
			}
		}
	}

	// 2. 精确匹配完整 modelID（兼容模型自身含 `/` 的写法）
	for _, m := range c.Models {
		if m.ContextWindow > 0 && strings.EqualFold(m.ModelID, target) {
			return m.ContextWindow
		}
	}

	// 3. 剥离首段 `<subProvider>/` 后按裸模型 ID 回退匹配
	if hasSlash && bare != "" {
		for _, m := range c.Models {
			if m.ContextWindow > 0 && strings.EqualFold(m.ModelID, bare) {
				return m.ContextWindow
			}
		}
	}
	return 0
}

// HasProviderModel 判断 Pi 原生配置中是否声明了指定的 (subProvider, bareModel) 组合。
func (c *PiNativeModelConfig) HasProviderModel(subProvider, bareModel string) bool {
	if c == nil || len(c.Models) == 0 {
		return false
	}
	sp := strings.TrimSpace(subProvider)
	bm := strings.TrimSpace(bareModel)
	if sp == "" || bm == "" {
		return false
	}
	for _, m := range c.Models {
		if strings.EqualFold(m.ProviderID, sp) && strings.EqualFold(m.ModelID, bm) {
			return true
		}
	}
	return false
}

// ReadPiNativeModelConfig 遵循 incidents/0007 安全边界（从 homeDir 根句柄逐层检验 .pi、.pi/agent 与 models.json 均非符号链接且为常规文件），
// 只读解析宿主机 ~/.pi/agent/models.json。
//
// 本函数兼容 Pi 标准的 camelCase 字段（contextWindow、maxTokens、baseUrl、apiKey）与 snake_case 写法，
// 绝不向宿主机 ~/.pi/agent/ 写入或创建任何文件。
func ReadPiNativeModelConfig(homeDir string) (*PiNativeModelConfig, error) {
	return ReadPiNativeModelConfigLocalized(homeDir, i18n.LocaleZhCN)
}

// ReadPiNativeModelConfigLocalized 按目标 locale 读取宿主机 ~/.pi/agent/models.json 并渲染告警文案。
func ReadPiNativeModelConfigLocalized(homeDir, locale string) (*PiNativeModelConfig, error) {
	loc := i18n.ResolveLocale(locale)
	cleanHome := strings.TrimSpace(homeDir)
	out := &PiNativeModelConfig{}
	if cleanHome == "" {
		return out, nil
	}
	out.ConfigPath = filepath.Join(cleanHome, ".pi", "agent", "models.json")

	raw, exists, warn, err := readPiModelsFileNoSymlink(cleanHome, loc)
	out.Exists = exists
	out.Warning = warn
	if err != nil {
		return out, err
	}
	if !exists || len(bytes.TrimSpace(raw)) == 0 {
		return out, nil
	}

	var doc struct {
		Providers map[string]rawPiProvider `json:"providers"`
	}
	if uerr := json.Unmarshal(raw, &doc); uerr != nil {
		out.Warning = i18n.T(loc, "config.pi_models_invalid_json", nil)
		return out, nil
	}
	if len(doc.Providers) == 0 {
		return out, nil
	}

	pids := make([]string, 0, len(doc.Providers))
	for pid := range doc.Providers {
		if trimmed := strings.TrimSpace(pid); trimmed != "" {
			pids = append(pids, trimmed)
		}
	}
	sort.Strings(pids)

	for _, pid := range pids {
		rp := doc.Providers[pid]
		baseURL := utility.FirstNonBlank(rp.BaseURL, rp.BaseURLSnake)
		apiKey := utility.FirstNonBlank(rp.APIKey, rp.APIKeySnake)
		prov := PiNativeProvider{
			ID:         pid,
			BaseURL:    baseURL,
			API:        strings.TrimSpace(rp.API),
			HasAPIKey:  apiKey != "",
			APIKeyHint: FormatAPIKeyHint(apiKey),
		}

		seenInProv := make(map[string]struct{}, len(rp.Models))
		for _, rm := range rp.Models {
			mid := strings.TrimSpace(rm.ID)
			if mid == "" {
				continue
			}
			low := strings.ToLower(mid)
			if _, dup := seenInProv[low]; dup {
				continue
			}
			seenInProv[low] = struct{}{}

			ctxWin := parseFirstValidContextWindow(rm.ContextWindow, rm.ContextWindowSnake)
			maxTok := parseFirstBoundedUint64(1, MaxModelContextWindow, rm.MaxTokens, rm.MaxTokensSnake)
			displayName := utility.FirstNonBlank(rm.Name, mid)
			thinkingMap := cloneThinkingLevelMap(rm.ThinkingLevelMap, rm.ThinkingLevelMapSnake)

			entry := PiConfiguredModel{
				ProviderID:       pid,
				ModelID:          mid,
				DisplayName:      displayName,
				ContextWindow:    ctxWin,
				MaxTokens:        maxTok,
				Reasoning:        rm.Reasoning,
				ThinkingLevelMap: thinkingMap,
			}
			prov.Models = append(prov.Models, entry)
			out.Models = append(out.Models, entry)
		}
		out.Providers = append(out.Providers, prov)
	}

	return out, nil
}

// PiNativeConfigToProto 将只读解析后的 [PiNativeModelConfig] 转换为严格脱敏的 Protobuf 视图
// （ReadOnly 恒为 true、Supported 恒为 true、绝不回传明文 API 密钥）。
func PiNativeConfigToProto(accountID string, cfg *PiNativeModelConfig) *corev1.HarnessThirdPartyModelsConfig {
	out := &corev1.HarnessThirdPartyModelsConfig{
		ProviderId: "pi",
		AccountId:  contracts.NormalizeAccountID(accountID),
		Supported:  true,
		ReadOnly:   true,
	}
	if cfg == nil {
		return out
	}
	out.ConfigPath = cfg.ConfigPath
	out.ConfigExists = cfg.Exists
	out.Warning = strings.TrimSpace(cfg.Warning)

	for _, p := range cfg.Providers {
		out.Providers = append(out.Providers, &corev1.HarnessThirdPartyProviderEntry{
			Id:              p.ID,
			DisplayName:     p.ID,
			BaseUrl:         p.BaseURL,
			WireApi:         p.API,
			HasInlineToken:  p.HasAPIKey,
			InlineTokenHint: p.APIKeyHint,
		})
	}
	for _, m := range cfg.Models {
		out.Models = append(out.Models, &corev1.HarnessThirdPartyModelEntry{
			ModelId:       m.ModelID,
			DisplayName:   m.DisplayName,
			ProviderId:    m.ProviderID,
			Description:   m.ProviderID,
			ContextWindow: m.ContextWindow,
		})
	}
	return out
}

// LookupPiNativeContextWindow 只读查询宿主机 ~/.pi/agent/models.json 中指定模型显式声明的原生上下文窗口。
func LookupPiNativeContextWindow(homeDir, modelID string) uint64 {
	if strings.TrimSpace(homeDir) == "" || strings.TrimSpace(modelID) == "" {
		return 0
	}
	cfg, err := ReadPiNativeModelConfig(homeDir)
	if err != nil || cfg == nil || !cfg.Exists {
		return 0
	}
	return cfg.LookupContextWindow(modelID)
}

// ==============================
// 私有 Pi 配置结构体、逐层无软链读取与数值范围解析助手
// ==============================

type rawPiProvider struct {
	BaseURL      string       `json:"baseUrl"`
	BaseURLSnake string       `json:"base_url"`
	API          string       `json:"api"`
	APIKey       string       `json:"apiKey"`
	APIKeySnake  string       `json:"api_key"`
	Models       []rawPiModel `json:"models"`
}

type rawPiModel struct {
	ID                    string             `json:"id"`
	Name                  string             `json:"name"`
	ContextWindow         json.RawMessage    `json:"contextWindow"`
	ContextWindowSnake    json.RawMessage    `json:"context_window"`
	MaxTokens             json.RawMessage    `json:"maxTokens"`
	MaxTokensSnake        json.RawMessage    `json:"max_tokens"`
	Reasoning             bool               `json:"reasoning"`
	ThinkingLevelMap      map[string]*string `json:"thinkingLevelMap"`
	ThinkingLevelMapSnake map[string]*string `json:"thinking_level_map"`
}

func cloneThinkingLevelMap(primary, fallback map[string]*string) map[string]*string {
	src := primary
	if len(src) == 0 {
		src = fallback
	}
	if len(src) == 0 {
		return nil
	}
	out := make(map[string]*string, len(src))
	for k, v := range src {
		key := strings.TrimSpace(k)
		if key == "" {
			continue
		}
		if v == nil {
			out[key] = nil
			continue
		}
		cp := strings.TrimSpace(*v)
		out[key] = &cp
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// readPiModelsFileNoSymlink 遵循 incidents/0007，经 os.OpenRoot(homeDir) 对 .pi、.pi/agent
// 与 .pi/agent/models.json 逐层执行 Lstat 校验并安全读取文件内容。
func readPiModelsFileNoSymlink(homeDir, loc string) (data []byte, exists bool, warning string, err error) {
	root, openErr := os.OpenRoot(homeDir)
	if openErr != nil {
		if errors.Is(openErr, os.ErrNotExist) {
			return nil, false, "", nil
		}
		return nil, false, "", fmt.Errorf("open home root %q: %w", homeDir, openErr)
	}
	defer func() { _ = root.Close() }()

	for _, dirRel := range []string{".pi", filepath.Join(".pi", "agent")} {
		info, lerr := root.Lstat(dirRel)
		if lerr != nil {
			if errors.Is(lerr, os.ErrNotExist) {
				return nil, false, "", nil
			}
			return nil, false, i18n.T(loc, "config.pi_dir_stat_failed", nil), fmt.Errorf("%w: lstat %q: %v", contracts.ErrConfigInvalid, dirRel, lerr)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return nil, true, i18n.T(loc, "config.pi_dir_symlink_rejected", nil), fmt.Errorf("%w: refusing to follow symlink directory %q", contracts.ErrConfigInvalid, dirRel)
		}
		if !info.IsDir() {
			return nil, true, i18n.T(loc, "config.pi_dir_not_dir", nil), fmt.Errorf("%w: %q is not a directory", contracts.ErrConfigInvalid, dirRel)
		}
	}

	relFile := filepath.Join(".pi", "agent", "models.json")
	info, lerr := root.Lstat(relFile)
	if lerr != nil {
		if errors.Is(lerr, os.ErrNotExist) {
			return nil, false, "", nil
		}
		return nil, false, i18n.T(loc, "config.pi_file_stat_failed", nil), fmt.Errorf("%w: lstat %q: %v", contracts.ErrConfigInvalid, relFile, lerr)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return nil, true, i18n.T(loc, "config.pi_file_symlink_rejected", nil), fmt.Errorf("%w: refusing to follow symlink %q", contracts.ErrConfigInvalid, relFile)
	}
	if !info.Mode().IsRegular() {
		return nil, true, i18n.T(loc, "config.pi_file_not_regular", nil), fmt.Errorf("%w: %q is not a regular file", contracts.ErrConfigInvalid, relFile)
	}
	if info.Size() > maxNativeHarnessConfigBytes {
		return nil, true, i18n.T(loc, "config.pi_file_too_large", nil), fmt.Errorf("%w: %q exceeds max size", contracts.ErrConfigInvalid, relFile)
	}

	f, ferr := root.Open(relFile)
	if ferr != nil {
		return nil, true, i18n.T(loc, "config.pi_file_open_failed", nil), fmt.Errorf("%w: open %q: %v", contracts.ErrConfigInvalid, relFile, ferr)
	}
	defer func() { _ = f.Close() }()

	raw, rerr := io.ReadAll(io.LimitReader(f, maxNativeHarnessConfigBytes+1))
	if rerr != nil {
		return nil, true, i18n.T(loc, "config.pi_file_read_failed", nil), fmt.Errorf("read %q: %w", relFile, rerr)
	}
	if int64(len(raw)) > maxNativeHarnessConfigBytes {
		return nil, true, i18n.T(loc, "config.pi_file_too_large", nil), fmt.Errorf("%w: %q exceeds max size", contracts.ErrConfigInvalid, relFile)
	}
	return raw, true, "", nil
}

func parseFirstValidContextWindow(fields ...json.RawMessage) uint64 {
	return parseFirstBoundedUint64(MinModelContextWindow, MaxModelContextWindow, fields...)
}

func parseFirstBoundedUint64(minVal, maxVal uint64, fields ...json.RawMessage) uint64 {
	for _, raw := range fields {
		if v := parseBoundedJSONUint64(raw, minVal, maxVal); v > 0 {
			return v
		}
	}
	return 0
}

func parseBoundedJSONUint64(raw json.RawMessage, minVal, maxVal uint64) uint64 {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return 0
	}
	if strings.HasPrefix(trimmed, "-") || strings.HasPrefix(trimmed, "\"") {
		return 0
	}
	if v, err := strconv.ParseUint(trimmed, 10, 64); err == nil {
		if v >= minVal && v <= maxVal {
			return v
		}
		return 0
	}
	if f, err := strconv.ParseFloat(trimmed, 64); err == nil {
		if !math.IsNaN(f) && !math.IsInf(f, 0) && math.Trunc(f) == f && f >= float64(minVal) && f <= float64(maxVal) {
			return uint64(f)
		}
	}
	return 0
}
