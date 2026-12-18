package platformai

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/bamboo-services/bamboo-messages/bamboo"
)

// ==============================
// 导出全 7 项高阶能力扩展方法（标签、提交、重生成标题与实时试测）
// ==============================

// SupportedFeatures 返回当前服务端已全链路接线的全部 7 项平台内置高阶能力键名。
func SupportedFeatures() []string {
	return []string{
		string(FeatureAutoTitle),
		string(FeatureSessionRecap),
		string(FeatureAutoTag),
		string(FeatureContextSummary),
		string(FeatureCommitAssist),
		string(FeatureProjectRename),
		string(FeatureProjectDescription),
	}
}

// ExistingTagHint 为智能标签建议提供全局已有标签定义的只读线索，强优先复用以防标签爆炸。
type ExistingTagHint struct {
	TagID      string `json:"tag_id,omitempty"`
	Name       string `json:"name"`
	Icon       string `json:"icon,omitempty"`
	ColorToken string `json:"color_token,omitempty"`
}

// TagSuggestion 表示单条经过严格白名单校验的标签建议候选。
type TagSuggestion struct {
	ExistingTagID string
	Name          string
	Icon          string
	ColorToken    string
	Reason        string
}

// CommitDraft 表示经过格式清洗的 Git 提交说明草稿（只读建议，绝不执行 Git 写入）。
type CommitDraft struct {
	Subject    string
	Body       string
	ProviderID string
	ModelID    string
}

var (
	allowedTagIcons = []string{
		"tag", "bug", "wrench", "layers", "sparkles", "file-text",
		"rocket", "compass", "shield", "flame", "bookmark", "cpu",
	}
	allowedTagColors = []string{
		"neutral", "bamboo", "lapis", "amber", "vermilion", "plum",
	}
)

// PrepareAutoTitle 在发起自动标题调用前签发防漂移授权。
func (r *Runner) PrepareAutoTitle(ctx context.Context) (*Assistance, error) {
	return r.prepare(ctx, FeatureAutoTitle)
}

// PrepareAutoTag 在发起智能标签建议前签发防漂移授权。
func (r *Runner) PrepareAutoTag(ctx context.Context) (*Assistance, error) {
	return r.prepare(ctx, FeatureAutoTag)
}

// PrepareCommitAssist 在发起提交说明草稿生成前签发防漂移授权。
func (r *Runner) PrepareCommitAssist(ctx context.Context) (*Assistance, error) {
	return r.prepare(ctx, FeatureCommitAssist)
}

// SuggestSessionTitleWithContext 基于首轮及最近可见问答生成简短清晰的会话标题（支持手动重生成）。
func (r *Runner) SuggestSessionTitleWithContext(ctx context.Context, turns []VisibleTurn, trigger string) (string, error) {
	var parts []string
	totalRunes := 0
	for _, t := range turns {
		u := strings.TrimSpace(t.User)
		a := strings.TrimSpace(t.Assistant)
		if u == "" && a == "" {
			continue
		}
		block := ""
		if u != "" {
			block += "用户：" + u
		}
		if a != "" {
			if block != "" {
				block += "\n"
			}
			block += "助手：" + a
		}
		runes := []rune(block)
		if totalRunes+len(runes) > 2400 {
			remain := 2400 - totalRunes
			if remain <= 0 {
				break
			}
			block = string(runes[:remain])
			totalRunes = 2400
		} else {
			totalRunes += len(runes)
		}
		parts = append(parts, block)
	}
	joined := strings.TrimSpace(strings.Join(parts, "\n\n"))
	if joined == "" {
		return "", fmt.Errorf("%w: conversation turns are empty", contracts.ErrInvalidArgument)
	}
	temp := 0.2
	res, err := r.Invoke(ctx, InvokeRequest{
		Feature: FeatureAutoTitle,
		Trigger: trigger,
		SystemPrompt: "你是对话标题生成助手。请根据对话内容输出一个简短直观的会话标题（中文不超过18字，英文不超过6词），" +
			"直接输出标题文本本身，禁止包含引号、标点装饰、前缀标签或多余解释。",
		UserPrompt:  joined,
		MaxTokens:   64,
		Timeout:     15 * time.Second,
		Temperature: &temp,
	})
	if err != nil {
		return "", err
	}
	clean := cleanGeneratedTitle(res.Text)
	if clean == "" {
		return "", errGeneration
	}
	return clean, nil
}

// SuggestSessionTags 根据会话标题、最近可见问答与现有全局标签库生成最多 3 条标签建议。
func (a *Assistance) SuggestSessionTags(ctx context.Context, title string, turns []VisibleTurn, existing []ExistingTagHint, trigger string) ([]TagSuggestion, error) {
	if a == nil || a.runner == nil || a.feature != FeatureAutoTag {
		return nil, contracts.ErrCapabilityDisabled
	}
	if len(turns) == 0 {
		return nil, contracts.ErrInvalidArgument
	}
	if len(existing) > 50 {
		existing = existing[:50]
	}
	existingNames := make([]string, 0, len(existing))
	byLowerName := make(map[string]ExistingTagHint, len(existing))
	for _, h := range existing {
		name := strings.TrimSpace(h.Name)
		if name == "" {
			continue
		}
		existingNames = append(existingNames, name)
		byLowerName[strings.ToLower(name)] = h
	}

	// 截断至总计 3000 字符以内，严禁发送工具输出、思考块或附件。
	trimmedTurns := make([]VisibleTurn, 0, min(len(turns), 3))
	budget := 3000
	for i := max(0, len(turns)-3); i < len(turns); i++ {
		u := truncateRunes(strings.TrimSpace(turns[i].User), min(budget/2, 800))
		budget -= utf8.RuneCountInString(u)
		aText := truncateRunes(strings.TrimSpace(turns[i].Assistant), min(budget, 800))
		budget -= utf8.RuneCountInString(aText)
		if u == "" && aText == "" {
			continue
		}
		trimmedTurns = append(trimmedTurns, VisibleTurn{User: u, Assistant: aText})
		if budget <= 100 {
			break
		}
	}
	if len(trimmedTurns) == 0 {
		return nil, contracts.ErrInvalidArgument
	}

	payload := struct {
		Title        string        `json:"title"`
		Turns        []VisibleTurn `json:"turns"`
		ExistingTags []string      `json:"existing_tags,omitempty"`
	}{
		Title:        truncateRunes(strings.TrimSpace(title), 80),
		Turns:        trimmedTurns,
		ExistingTags: existingNames,
	}

	raw, err := a.generateWithOptions(ctx, FeatureAutoTag, payload,
		`根据对话主题推荐 1 至 3 个简短会话标签。强烈优先复用 existing_tags 中的原名，仅在明显无匹配时最多新建 1 个简短标签（2至12字）。只返回 JSON {"suggestions":[{"name":"...","icon":"tag","color":"neutral","reason":"不超过24字的理由"}]}，icon 仅限 tag/bug/wrench/layers/sparkles/file-text/rocket/compass/shield/flame/bookmark/cpu，color 仅限 neutral/bamboo/lapis/amber/vermilion/plum。`,
		320, 15*time.Second, true, trigger)
	if err != nil {
		return nil, err
	}
	return parseTagSuggestions(raw, byLowerName)
}

// SuggestCommitMessage 基于脱敏后的已暂存 Git 变更生成规范的提交说明草稿（只读建议，绝不写 Git）。
func (a *Assistance) SuggestCommitMessage(ctx context.Context, branch, mountAlias, locale string, changedPaths []string, diffExcerpt string) (*CommitDraft, error) {
	if a == nil || a.runner == nil || a.feature != FeatureCommitAssist {
		return nil, contracts.ErrCapabilityDisabled
	}
	if len(changedPaths) == 0 && strings.TrimSpace(diffExcerpt) == "" {
		return nil, contracts.ErrInvalidArgument
	}
	if strings.TrimSpace(locale) == "" {
		locale = "zh-CN"
	}
	if len(changedPaths) > 60 {
		changedPaths = changedPaths[:60]
	}
	if len(diffExcerpt) > 12*1024 {
		diffExcerpt = diffExcerpt[:12*1024]
	}
	payload := struct {
		Branch       string   `json:"branch,omitempty"`
		Repo         string   `json:"repo,omitempty"`
		Locale       string   `json:"locale"`
		ChangedPaths []string `json:"changed_paths"`
		DiffExcerpt  string   `json:"diff_excerpt"`
	}{
		Branch:       strings.TrimSpace(branch),
		Repo:         strings.TrimSpace(mountAlias),
		Locale:       strings.TrimSpace(locale),
		ChangedPaths: changedPaths,
		DiffExcerpt:  diffExcerpt,
	}

	raw, targetProvider, targetModel, err := a.generateDetailed(ctx, FeatureCommitAssist, payload,
		`根据已暂存代码变更草拟简洁规范的 Git 提交说明（Conventional Commits 风格，如 feat/fix/refactor/docs/chore，语言遵循 locale）。只返回 JSON {"subject":"单行主题不超过72字符","body":"可选简洁要点，不需要则为空字符串"}。`,
		256, 15*time.Second, true, "manual")
	if err != nil {
		return nil, err
	}
	subject, body, err := parseCommitDraft(raw)
	if err != nil {
		return nil, err
	}
	return &CommitDraft{
		Subject:    subject,
		Body:       body,
		ProviderID: targetProvider,
		ModelID:    targetModel,
	}, nil
}

// TestCapabilityModel 向目标高阶能力模型发起一次最小真实流式调用（stream=true），检验端到端连通性与请求参数兼容性。
func (r *Runner) TestCapabilityModel(ctx context.Context, overrideProviderID, overrideModelID string) *corev1.TestCapabilityModelResponse {
	if r == nil || r.cfgMgr == nil {
		return &corev1.TestCapabilityModelResponse{
			Ok:        false,
			ErrorCode: "disabled",
			Message:   "配置管理器不可用",
		}
	}
	pid := strings.TrimSpace(overrideProviderID)
	mid := strings.TrimSpace(overrideModelID)
	var thinkingLevel string
	if settingsCfg, err := r.cfgMgr.Settings(ctx); err == nil && settingsCfg != nil && settingsCfg.BambooCapabilities != nil {
		bc := settingsCfg.BambooCapabilities
		if pid == "" {
			pid = strings.TrimSpace(bc.ProviderID)
		}
		if mid == "" {
			mid = strings.TrimSpace(bc.ModelID)
		}
		thinkingLevel = bc.ThinkingLevel
	}
	if pid == "" || mid == "" {
		return &corev1.TestCapabilityModelResponse{
			Ok:        false,
			ErrorCode: "disabled",
			Message:   "请先选择高阶能力模型",
		}
	}

	target, err := ResolveModelTarget(ctx, r.cfgMgr, pid, mid)
	if err != nil || target == nil || target.Model == nil || (!target.Provider.AuthOptional && extractAuthSecret(target.Auth) == "") {
		return &corev1.TestCapabilityModelResponse{
			Ok:         false,
			ProviderId: pid,
			ModelId:    mid,
			ErrorCode:  "disabled",
			Message:    "所选高阶能力模型未配置密钥或已不存在，请重新选择",
		}
	}

	client, err := r.clientBuilder(*target)
	if err != nil {
		code, msg := classifyInvokeError(err)
		return &corev1.TestCapabilityModelResponse{
			Ok:         false,
			ProviderId: target.ProviderID,
			ModelId:    target.ModelID,
			ErrorCode:  code,
			Message:    msg,
		}
	}

	runCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()

	testMaxTokens := int64(16)
	if target.Model != nil && target.Model.Reasoning {
		testMaxTokens = 256
	}
	rc := &bamboo.RequestConfig{
		Model:          target.ModelID,
		MaxTokens:      testMaxTokens,
		ThinkingConfig: buildThinkingConfig(thinkingLevel, target.Model),
	}
	start := time.Now()
	testMsgs := []bamboo.BambooMessage{bamboo.NewUserMessage("ping")}
	resp, err := invokeStream(runCtx, client, testMsgs, "Reply OK.", rc)
	if err != nil && isRetryableParamBadRequest(err) {
		retryRC := &bamboo.RequestConfig{
			Model:     target.ModelID,
			MaxTokens: testMaxTokens,
		}
		resp, err = invokeStream(runCtx, client, testMsgs, "Reply OK.", retryRC)
	}
	latency := time.Since(start).Milliseconds()

	if err != nil {
		code, msg := classifyInvokeError(err)
		r.RecordActivity(ActivityRecord{
			Feature:    FeatureKey("capability_test"),
			Status:     "failed",
			Trigger:    "test",
			ProviderID: target.ProviderID,
			ModelID:    target.ModelID,
			LatencyMs:  latency,
			ErrorCode:  code,
			Message:    msg,
		})
		return &corev1.TestCapabilityModelResponse{
			Ok:         false,
			LatencyMs:  latency,
			ProviderId: target.ProviderID,
			ModelId:    target.ModelID,
			ErrorCode:  code,
			Message:    msg,
			Detail:     redactDiagnosticDetail(err, extractAuthSecret(target.Auth)),
		}
	}

	var inTok, outTok uint64
	if resp != nil {
		inTok = resp.inputTokens
		outTok = resp.outputTokens
	}
	r.RecordActivity(ActivityRecord{
		Feature:      FeatureKey("capability_test"),
		Status:       "ok",
		Trigger:      "test",
		ProviderID:   target.ProviderID,
		ModelID:      target.ModelID,
		LatencyMs:    latency,
		InputTokens:  inTok,
		OutputTokens: outTok,
		Message:      "测试调用通过",
	})
	return &corev1.TestCapabilityModelResponse{
		Ok:         true,
		LatencyMs:  latency,
		ProviderId: target.ProviderID,
		ModelId:    target.ModelID,
		Message:    "调用正常",
	}
}

// ==============================
// 私有响应解析与白名单校验辅助
// ==============================

func parseTagSuggestions(raw string, byLowerName map[string]ExistingTagHint) ([]TagSuggestion, error) {
	extracted, ok := extractJSONObject(raw)
	if !ok {
		return nil, errGeneration
	}
	var parsed struct {
		Suggestions []struct {
			Name   string `json:"name"`
			Icon   string `json:"icon"`
			Color  string `json:"color"`
			Reason string `json:"reason"`
		} `json:"suggestions"`
	}
	dec := json.NewDecoder(strings.NewReader(extracted))
	if err := dec.Decode(&parsed); err != nil {
		return nil, errGeneration
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, errGeneration
	}

	seen := make(map[string]struct{}, 3)
	out := make([]TagSuggestion, 0, 3)
	newCount := 0
	for _, item := range parsed.Suggestions {
		name := strings.TrimSpace(item.Name)
		if !validLine(name, 16) || strings.ContainsAny(name, "/\\`<>|") {
			continue
		}
		lower := strings.ToLower(name)
		if _, dup := seen[lower]; dup {
			continue
		}
		seen[lower] = struct{}{}

		reason := truncateRunes(strings.TrimSpace(item.Reason), 48)
		if !validLine(reason, 48) {
			reason = ""
		}

		if existing, hit := byLowerName[lower]; hit {
			out = append(out, TagSuggestion{
				ExistingTagID: existing.TagID,
				Name:          existing.Name,
				Icon:          normalizeAllowedTagIcon(existing.Icon),
				ColorToken:    normalizeAllowedTagColor(existing.ColorToken),
				Reason:        reason,
			})
		} else {
			// 最多新建 1 个标签，防止后台打标造成标签泛滥。
			if newCount >= 1 {
				continue
			}
			newCount++
			out = append(out, TagSuggestion{
				Name:       name,
				Icon:       normalizeAllowedTagIcon(item.Icon),
				ColorToken: normalizeAllowedTagColor(item.Color),
				Reason:     reason,
			})
		}
		if len(out) >= 3 {
			break
		}
	}
	if len(out) == 0 {
		return nil, errGeneration
	}
	return out, nil
}

func parseCommitDraft(raw string) (string, string, error) {
	extracted, ok := extractJSONObject(raw)
	if !ok {
		return "", "", errGeneration
	}
	var parsed struct {
		Subject string `json:"subject"`
		Body    string `json:"body"`
	}
	dec := json.NewDecoder(strings.NewReader(extracted))
	if err := dec.Decode(&parsed); err != nil {
		return "", "", errGeneration
	}
	if _, err := dec.Token(); err != io.EOF {
		return "", "", errGeneration
	}
	subject := strings.TrimSpace(parsed.Subject)
	if idx := strings.IndexAny(subject, "\r\n"); idx >= 0 {
		subject = strings.TrimSpace(subject[:idx])
	}
	subject = strings.Trim(subject, `"'`+"`")
	if !validLine(subject, 100) {
		return "", "", errGeneration
	}
	body := strings.TrimSpace(parsed.Body)
	if utf8.RuneCountInString(body) > 600 {
		body = truncateRunes(body, 600)
	}
	return subject, body, nil
}

func normalizeAllowedTagIcon(raw string) string {
	v := strings.ToLower(strings.TrimSpace(raw))
	if slices.Contains(allowedTagIcons, v) {
		return v
	}
	return "tag"
}

func normalizeAllowedTagColor(raw string) string {
	v := strings.ToLower(strings.TrimSpace(raw))
	if slices.Contains(allowedTagColors, v) {
		return v
	}
	return "neutral"
}

func truncateRunes(s string, limit int) string {
	if limit <= 0 {
		return ""
	}
	runes := []rune(s)
	if len(runes) <= limit {
		return s
	}
	return strings.TrimSpace(string(runes[:limit]))
}
