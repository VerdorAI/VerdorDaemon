package platformai

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"log/slog"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
)

// ==============================
// 导出回合后单次合并整理类型与授权入口
// ==============================

const (
	maxNextActionSuggestions = 3
	maxBundleTagAdd          = 2
	maxBundleTagRemove       = 2
)

// PostTurnMask 描述回合结束后单次合并请求实际启用的子能力集合。
type PostTurnMask struct {
	Recap       bool // 自动回顾（仅整理当前进展 done）
	NextActions bool // 下一步推荐（生成可点击直接发送的后续短指令）
	AutoTag     bool // 智能标签建议（仅从已有标签白名单中授权 add / remove）
}

// Any 返回掩码中是否至少有一项子能力处于启用态。
func (m PostTurnMask) Any() bool {
	return m.Recap || m.NextActions || m.AutoTag
}

// Intersect 返回当前掩码与另一掩码的逐项逻辑与结果。
func (m PostTurnMask) Intersect(other PostTurnMask) PostTurnMask {
	return PostTurnMask{
		Recap:       m.Recap && other.Recap,
		NextActions: m.NextActions && other.NextActions,
		AutoTag:     m.AutoTag && other.AutoTag,
	}
}

// FeatureKeys 按固定展示顺序返回已启用的子能力键名切片。
func (m PostTurnMask) FeatureKeys() []FeatureKey {
	keys := make([]FeatureKey, 0, 3)
	if m.Recap {
		keys = append(keys, FeatureSessionRecap)
	}
	if m.NextActions {
		keys = append(keys, FeatureNextActionSuggestions)
	}
	if m.AutoTag {
		keys = append(keys, FeatureAutoTag)
	}
	return keys
}

// FeatureStrings 按固定展示顺序返回已启用的子能力字符串键名切片。
func (m PostTurnMask) FeatureStrings() []string {
	keys := m.FeatureKeys()
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		out = append(out, string(k))
	}
	return out
}

// PostTurnBundleInput 描述单次回合后合并整理的脱敏上下文材料。
type PostTurnBundleInput struct {
	Title        string
	PreviousDone []string
	Turns        []VisibleTurn
	ExistingTags []ExistingTagHint
}

// PostTurnBundleResult 表示经过严格开关门控与白名单校验后的回合后整理输出。
type PostTurnBundleResult struct {
	Done           []string
	NextActions    []string
	TagSuggestions []TagSuggestion
	ProviderID     string
	ModelID        string
}

// PostTurnGrant 绑定投递时的节点、已授权子项掩码、目标输出语言、配置代次与目标模型指纹，
// 确保回合后多项高阶能力合并为唯一一次推理请求并严格受实时开关门控保护。
type PostTurnGrant struct {
	runner       *Runner
	mask         PostTurnMask
	outputLocale string
	revision     uint64
	fingerprint  [sha256.Size]byte
}

// OutputLocale 返回签发该授权时固化的目标 AI 输出语言（"zh-CN" 或 "en-US"）。
func (g *PostTurnGrant) OutputLocale() string {
	if g == nil {
		return ""
	}
	return g.outputLocale
}

// PreparePostTurnBundle 在回合结算或手动刷新时一次性签发回合后合并整理授权。
//
// 当 allowAutoTag 为 false（如手动点击刷新回顾）时，不申请智能标签授权；
// 当所有候选子项均未开启或高阶能力模型未就绪时返回 [contracts.ErrCapabilityDisabled]。
func (r *Runner) PreparePostTurnBundle(ctx context.Context, allowAutoTag bool) (*PostTurnGrant, error) {
	if r == nil || r.cfgMgr == nil || ctx.Err() != nil {
		return nil, contracts.ErrCapabilityDisabled
	}
	rev := r.revision()
	settingsCfg, err := r.cfgMgr.Settings(ctx)
	if err != nil || settingsCfg == nil || settingsCfg.BambooCapabilities == nil || !settingsCfg.BambooCapabilities.Enabled {
		return nil, contracts.ErrCapabilityDisabled
	}
	bc := settingsCfg.BambooCapabilities
	mask := maskFromFeatures(bc.Features)
	if !allowAutoTag {
		mask.AutoTag = false
	}
	if !mask.Any() {
		return nil, contracts.ErrCapabilityDisabled
	}
	target, level, outputLocale, _, err := r.resolveEnabledBundleTargetState(ctx, mask)
	if err != nil {
		return nil, contracts.ErrCapabilityDisabled
	}
	fp, err := r.targetFingerprint(target, level, outputLocale)
	if err != nil || rev != r.revision() || ctx.Err() != nil {
		return nil, contracts.ErrCapabilityDisabled
	}
	return &PostTurnGrant{
		runner:       r,
		mask:         mask,
		outputLocale: outputLocale,
		revision:     rev,
		fingerprint:  fp,
	}, nil
}

// Mask 返回签发该授权时的子项掩码。
func (g *PostTurnGrant) Mask() PostTurnMask {
	if g == nil {
		return PostTurnMask{}
	}
	return g.mask
}

// Valid 在推理与落库前复查目标模型指纹、配置代次及至少一项子能力仍处于启用态。
func (g *PostTurnGrant) Valid(ctx context.Context) bool {
	return g.CurrentMask(ctx).Any()
}

// CurrentMask 实时复查配置代次与目标指纹，并返回仍保持授权的有效子项掩码。
func (g *PostTurnGrant) CurrentMask(ctx context.Context) PostTurnMask {
	if g == nil || g.runner == nil || g.runner.cfgMgr == nil || ctx.Err() != nil {
		return PostTurnMask{}
	}
	settingsCfg, err := g.runner.cfgMgr.Settings(ctx)
	if err != nil || settingsCfg == nil || settingsCfg.BambooCapabilities == nil || !settingsCfg.BambooCapabilities.Enabled {
		return PostTurnMask{}
	}
	bc := settingsCfg.BambooCapabilities
	activeMask := g.mask.Intersect(maskFromFeatures(bc.Features))
	if !activeMask.Any() {
		return PostTurnMask{}
	}
	target, level, outputLocale, _, err := g.runner.resolveEnabledBundleTargetState(ctx, activeMask)
	if err != nil || !g.matches(target, level, outputLocale) || ctx.Err() != nil {
		return PostTurnMask{}
	}
	return activeMask
}

// Generate 按有效子项掩码动态拼装最小提示词与材料，发起唯一一次模型推理并执行严格开关门控过滤。
func (g *PostTurnGrant) Generate(
	ctx context.Context,
	requestedMask PostTurnMask,
	input PostTurnBundleInput,
	trigger string,
) (PostTurnBundleResult, error) {
	if g == nil || g.runner == nil {
		return PostTurnBundleResult{}, contracts.ErrCapabilityDisabled
	}
	effectiveMask := requestedMask.Intersect(g.CurrentMask(ctx))
	if !effectiveMask.Any() {
		return PostTurnBundleResult{}, contracts.ErrCapabilityDisabled
	}

	if len(input.Turns) == 0 || len(input.Turns) > 6 {
		return PostTurnBundleResult{}, contracts.ErrInvalidArgument
	}
	outLoc := g.effectiveOutputLocale(ctx)
	recapLimit := RecapItemRuneLimit(outLoc)
	nextActionLimit := NextActionRuneLimit(outLoc)
	tagNameLimit := TagNameRuneLimit(outLoc)
	tagReasonLimit := TagReasonRuneLimit(outLoc)
	prevRecapLimit := max(recapLimit, RecapItemRuneLimit(i18n.LocaleEnUS))

	charCount := 0
	var cleanPreviousDone []string
	if effectiveMask.Recap && len(input.PreviousDone) > 0 {
		for _, item := range input.PreviousDone {
			if len(cleanPreviousDone) >= 3 {
				break
			}
			trimmed := strings.TrimSpace(item)
			if !validLine(trimmed, prevRecapLimit) {
				continue
			}
			cleanPreviousDone = append(cleanPreviousDone, trimmed)
			charCount += utf8.RuneCountInString(trimmed)
		}
	}
	for _, turn := range input.Turns {
		charCount += utf8.RuneCountInString(turn.User) + utf8.RuneCountInString(turn.Assistant)
		if charCount > 8000 || strings.TrimSpace(turn.Assistant) == "" {
			return PostTurnBundleResult{}, contracts.ErrInvalidArgument
		}
	}

	// 智能标签仅在已有标签白名单非空时才注入请求，绝不诱导模型自造标签（BUG 0157）。
	var (
		existingTagNames []string
		currentTagNames  []string
		byLowerTagName   map[string]ExistingTagHint
	)
	if effectiveMask.AutoTag {
		existing := input.ExistingTags
		if len(existing) > 50 {
			existing = existing[:50]
		}
		existingTagNames = make([]string, 0, len(existing))
		currentTagNames = make([]string, 0, len(existing))
		byLowerTagName = make(map[string]ExistingTagHint, len(existing))
		for _, h := range existing {
			name := strings.TrimSpace(h.Name)
			tagID := strings.TrimSpace(h.TagID)
			if name == "" || tagID == "" {
				continue
			}
			h.TagID = tagID
			h.Name = name
			existingTagNames = append(existingTagNames, name)
			if h.AlreadyBound {
				currentTagNames = append(currentTagNames, name)
			}
			byLowerTagName[strings.ToLower(name)] = h
		}
		if len(byLowerTagName) == 0 {
			effectiveMask.AutoTag = false
		}
	}
	if !effectiveMask.Any() {
		return PostTurnBundleResult{}, nil
	}

	// 按需构造最小 User Payload：未开启功能的材料绝不发往模型，节省 Token 开销。
	payload := struct {
		Title        string        `json:"title,omitempty"`
		PreviousDone []string      `json:"previous_done,omitempty"`
		Turns        []VisibleTurn `json:"turns"`
		ExistingTags []string      `json:"existing_tags,omitempty"`
		CurrentTags  []string      `json:"current_tags,omitempty"`
	}{
		Turns: input.Turns,
	}
	if effectiveMask.Recap && len(cleanPreviousDone) > 0 {
		payload.PreviousDone = cleanPreviousDone
	}
	if effectiveMask.AutoTag {
		payload.Title = truncateRunes(strings.TrimSpace(input.Title), 80)
		payload.ExistingTags = existingTagNames
		payload.CurrentTags = currentTagNames
	}
	userData, err := json.Marshal(payload)
	if err != nil {
		return PostTurnBundleResult{}, contracts.ErrInvalidArgument
	}

	if strings.TrimSpace(trigger) == "" {
		trigger = "auto"
	}
	timeout := 20 * time.Second
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	res, err := g.runner.Invoke(runCtx, InvokeRequest{
		bundleJob:        g,
		Feature:          FeaturePostTurnBundle,
		IncludedFeatures: effectiveMask.FeatureKeys(),
		Trigger:          trigger,
		SystemPrompt:     buildPostTurnSystemPromptForLocale(outLoc, effectiveMask),
		UserPrompt:       string(userData),
		ResponseFormat:   "json_object",
		MaxTokens:        1024,
		Timeout:          timeout,
	})
	if err != nil {
		return PostTurnBundleResult{}, err
	}

	// 解析前与解析后均按最新生效开关二次门控，即使模型意外输出未开启字段也一律静默忽略。
	finalMask := effectiveMask.Intersect(g.CurrentMask(ctx))
	if !finalMask.Any() {
		return PostTurnBundleResult{}, contracts.ErrCapabilityDisabled
	}

	parsed, parseErr := parsePostTurnBundleWithLimits(res.Text, finalMask, byLowerTagName, recapLimit, nextActionLimit, tagNameLimit, tagReasonLimit)
	if parseErr != nil {
		slog.Warn("platformai post-turn bundle parse failed",
			"trigger", trigger,
			"features", finalMask.FeatureStrings(),
			"raw_runes", utf8.RuneCountInString(res.Text),
		)
		return PostTurnBundleResult{}, parseErr
	}
	parsed.ProviderID = res.ProviderID
	parsed.ModelID = res.ModelID
	return parsed, nil
}

// ==============================
// 私有按需提示词拼装与严格开关门控解析
// ==============================

func maskFromFeatures(features map[string]bool) PostTurnMask {
	if len(features) == 0 {
		return PostTurnMask{}
	}
	return PostTurnMask{
		Recap:       features[string(FeatureSessionRecap)],
		NextActions: features[string(FeatureNextActionSuggestions)],
		AutoTag:     features[string(FeatureAutoTag)],
	}
}

func (r *Runner) resolveEnabledBundleTargetWithThinking(ctx context.Context, requested PostTurnMask) (*ResolvedModelTarget, string, error) {
	t, thinking, _, _, err := r.resolveEnabledBundleTargetState(ctx, requested)
	return t, thinking, err
}

func (r *Runner) resolveEnabledBundleTargetState(ctx context.Context, requested PostTurnMask) (*ResolvedModelTarget, string, string, string, error) {
	if r == nil || r.cfgMgr == nil || !requested.Any() {
		return nil, "", "", "", contracts.ErrCapabilityDisabled
	}
	settingsCfg, err := r.cfgMgr.Settings(ctx)
	if err != nil || settingsCfg == nil || settingsCfg.BambooCapabilities == nil || !settingsCfg.BambooCapabilities.Enabled {
		return nil, "", "", "", contracts.ErrCapabilityDisabled
	}
	bc := settingsCfg.BambooCapabilities
	if !requested.Intersect(maskFromFeatures(bc.Features)).Any() {
		return nil, "", "", "", contracts.ErrCapabilityDisabled
	}
	if strings.TrimSpace(bc.ProviderID) == "" || strings.TrimSpace(bc.ModelID) == "" {
		return nil, "", "", "", contracts.ErrCapabilityDisabled
	}
	target, err := ResolveModelTarget(ctx, r.cfgMgr, bc.ProviderID, bc.ModelID)
	if err != nil || target == nil || target.Model == nil || (!target.Provider.AuthOptional && extractAuthSecret(target.Auth) == "") {
		return nil, "", "", "", contracts.ErrCapabilityDisabled
	}
	return target, bc.ThinkingLevel, ResolveOutputLocale(ctx, settingsCfg), resolveUILocale(ctx, settingsCfg), nil
}

func (g *PostTurnGrant) effectiveOutputLocale(ctx context.Context) string {
	if g != nil && g.outputLocale != "" {
		return g.outputLocale
	}
	if g != nil && g.runner != nil {
		return g.runner.ResolveOutputLocale(ctx)
	}
	return i18n.LocaleFromContext(ctx)
}

func (g *PostTurnGrant) matches(target *ResolvedModelTarget, level, outputLocale string) bool {
	if g == nil || g.runner == nil || target == nil {
		return false
	}
	digest, err := g.runner.targetFingerprint(target, level, outputLocale)
	return err == nil && g.fingerprint == digest && g.revision == g.runner.revision()
}

// buildPostTurnSystemPrompt 仅按当前已开启的子能力动态拼装中文提示词指令与 JSON Schema。
func buildPostTurnSystemPrompt(mask PostTurnMask) string {
	return buildPostTurnSystemPromptForLocale(i18n.LocaleZhCN, mask)
}

// parsePostTurnBundle 对模型返回执行宽容提取与严格开关门控：
// 任何未在 mask 中开启的键（以及历史废弃键 next/blockers 或幻觉键）均静默忽略，绝不污染结果。
func parsePostTurnBundle(raw string, mask PostTurnMask, byLowerTagName map[string]ExistingTagHint) (PostTurnBundleResult, error) {
	return parsePostTurnBundleWithLimits(
		raw,
		mask,
		byLowerTagName,
		RecapItemRuneLimit(i18n.LocaleZhCN),
		NextActionRuneLimit(i18n.LocaleZhCN),
		TagNameRuneLimit(i18n.LocaleZhCN),
		TagReasonRuneLimit(i18n.LocaleZhCN),
	)
}

func parsePostTurnBundleWithLimits(
	raw string,
	mask PostTurnMask,
	byLowerTagName map[string]ExistingTagHint,
	recapLimit, nextActionLimit, tagNameLimit, tagReasonLimit int,
) (PostTurnBundleResult, error) {
	extracted, ok := extractJSONObject(raw)
	if !ok {
		return PostTurnBundleResult{}, errGeneration
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal([]byte(extracted), &obj); err != nil || obj == nil {
		return PostTurnBundleResult{}, errGeneration
	}

	out := PostTurnBundleResult{}

	// 1. 对话回顾（done）：仅当 mask.Recap 为 true 时提取，关闭时即便模型意外输出也完全忽略。
	if mask.Recap {
		if rawDone, exists := obj["done"]; exists {
			done, err := parseStringListField(rawDone, 3, recapLimit, false)
			if err != nil {
				return PostTurnBundleResult{}, errGeneration
			}
			out.Done = done
		}
	}

	// 2. 下一步推荐（next_actions）：仅当 mask.NextActions 为 true 时提取，关闭时完全忽略。
	if mask.NextActions {
		if rawNext, exists := obj["next_actions"]; exists {
			actions, err := parseStringListField(rawNext, maxNextActionSuggestions, nextActionLimit, true)
			if err != nil {
				return PostTurnBundleResult{}, errGeneration
			}
			out.NextActions = actions
		}
	}

	// 3. 智能标签（tags）：仅当 mask.AutoTag 为 true 且标签白名单非空时提取，关闭时完全忽略。
	if mask.AutoTag && len(byLowerTagName) > 0 {
		if rawTags, exists := obj["tags"]; exists {
			out.TagSuggestions = parseBundleTagFieldWithLimits(rawTags, byLowerTagName, tagNameLimit, tagReasonLimit)
		}
	}

	return out, nil
}

func parseStringListField(raw json.RawMessage, maxItems, maxRunes int, stripListPrefix bool) ([]string, error) {
	trimmedRaw := strings.TrimSpace(string(raw))
	if trimmedRaw == "" || trimmedRaw == "null" {
		return nil, nil
	}
	var items []string
	if err := json.Unmarshal(raw, &items); err != nil {
		return nil, err
	}
	seen := make(map[string]struct{}, min(len(items), maxItems))
	out := make([]string, 0, min(len(items), maxItems))
	for _, item := range items {
		text := strings.TrimSpace(item)
		if stripListPrefix {
			text = cleanSuggestedActionText(text)
		}
		if text == "" {
			continue
		}
		if stripListPrefix && looksTruncatedNextAction(text) {
			// 拦截模型偶发输出的截断半句（如以省略号或悬空逗号/冒号/左括号收尾），避免把半截话展示给用户。
			continue
		}
		if !validLine(text, maxRunes) {
			if stripListPrefix {
				// 下一步推荐若略微超长则温和丢弃该条而不拖垮整批回顾结果。
				continue
			}
			// 回顾要点若仅因单条超出字数上限（但本身不含控制符/代码围栏），温和跳过该条，
			// 避免连坐作废同一合并批次里完全合法的 next_actions 与 tags。
			if utf8.RuneCountInString(text) > maxRunes && validLine(truncateRunes(text, maxRunes), maxRunes) {
				continue
			}
			return nil, errGeneration
		}
		key := strings.ToLower(text)
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, text)
		if len(out) >= maxItems {
			break
		}
	}
	return out, nil
}

func cleanSuggestedActionText(raw string) string {
	s := strings.TrimSpace(raw)
	// 去除模型偶发附带的有序/无序列表前缀（如 "1. "、"- "、"• "）。
	for _, prefix := range []string{"- ", "• ", "* ", "1. ", "2. ", "3. ", "1、", "2、", "3、"} {
		if strings.HasPrefix(s, prefix) {
			s = strings.TrimSpace(strings.TrimPrefix(s, prefix))
			break
		}
	}
	s = unwrapOuterQuotes(s)
	// 去除模型偶发附带的「推荐：」「用户：」/「Recommended:」「User:」等标签或角色前缀，确保点击即发送自然指令。
	lower := strings.ToLower(s)
	for _, labelPrefix := range []string{
		"推荐：", "推荐:", "首选：", "首选:", "【推荐】", "[推荐]", "可选：", "可选:",
		"建议：", "建议:", "下一步：", "下一步:", "用户：", "用户:", "我可以问：", "我可以问:",
		"recommended:", "recommended：", "[recommended]", "optional:", "optional：",
		"next:", "next：", "suggestion:", "suggestion：", "user:", "user：",
	} {
		if strings.HasPrefix(lower, labelPrefix) {
			s = strings.TrimSpace(s[len(labelPrefix):])
			break
		}
	}
	s = unwrapOuterQuotes(s)
	return strings.TrimSpace(s)
}

// unwrapOuterQuotes 仅在整条文本被成对外层引号包裹时剥离外层引号，
// 避免像 `检查「下一步推荐」` 或 `「A」和「B」` 这类内嵌/尾随配对引号被错误截断。
func unwrapOuterQuotes(s string) string {
	pairs := [][2]rune{
		{'"', '"'},
		{'\'', '\''},
		{'“', '”'},
		{'‘', '’'},
		{'「', '」'},
		{'『', '』'},
	}
	for {
		trimmed := strings.TrimSpace(s)
		runes := []rune(trimmed)
		if len(runes) < 2 {
			return trimmed
		}
		unwrapped := false
		for _, pair := range pairs {
			openQ, closeQ := pair[0], pair[1]
			if runes[0] != openQ || runes[len(runes)-1] != closeQ {
				continue
			}
			// 若中间提前闭合（如 `「A」和「B」`），说明不是包裹整句的外层引号，禁止误剥。
			closedEarly := false
			depth := 0
			for i, r := range runes {
				if openQ == closeQ {
					if i > 0 && i < len(runes)-1 && r == closeQ {
						closedEarly = true
						break
					}
					continue
				}
				if r == openQ {
					depth++
				} else if r == closeQ {
					depth--
					if depth == 0 && i < len(runes)-1 {
						closedEarly = true
						break
					}
				}
			}
			if !closedEarly {
				s = strings.TrimSpace(string(runes[1 : len(runes)-1]))
				unwrapped = true
				break
			}
		}
		if !unwrapped {
			return trimmed
		}
	}
}

// looksTruncatedNextAction 判断推荐文本是否以明显未收尾的截断标记或悬空标点结束。
func looksTruncatedNextAction(text string) bool {
	s := strings.TrimSpace(text)
	if s == "" {
		return true
	}
	for _, suffix := range []string{"...", "……", "…", "——", "--"} {
		if strings.HasSuffix(s, suffix) {
			return true
		}
	}
	last, _ := utf8.DecodeLastRuneInString(s)
	switch last {
	case '，', ',', '、', '：', ':', '；', ';', '（', '(', '「', '『', '【', '[', '—':
		return true
	}
	return false
}

func parseBundleTagField(raw json.RawMessage, byLowerName map[string]ExistingTagHint) []TagSuggestion {
	return parseBundleTagFieldWithLimits(raw, byLowerName, TagNameRuneLimit(i18n.LocaleZhCN), TagReasonRuneLimit(i18n.LocaleZhCN))
}

func parseBundleTagFieldWithLimits(raw json.RawMessage, byLowerName map[string]ExistingTagHint, nameLimit, reasonLimit int) []TagSuggestion {
	trimmedRaw := strings.TrimSpace(string(raw))
	if trimmedRaw == "" || trimmedRaw == "null" {
		return nil
	}

	type rawTagOp struct {
		Action string
		Name   string
		Reason string
	}
	var candidates []rawTagOp

	// 主形态：{"add": ["标签A"], "remove": ["标签B"]}
	var objForm struct {
		Add    []json.RawMessage `json:"add"`
		Remove []json.RawMessage `json:"remove"`
	}
	if err := json.Unmarshal(raw, &objForm); err == nil && (objForm.Add != nil || objForm.Remove != nil) {
		extractTagEntry := func(action string, item json.RawMessage) {
			var nameStr string
			if uErr := json.Unmarshal(item, &nameStr); uErr == nil {
				candidates = append(candidates, rawTagOp{Action: action, Name: nameStr})
				return
			}
			var objItem struct {
				Name   string `json:"name"`
				Reason string `json:"reason"`
			}
			if uErr := json.Unmarshal(item, &objItem); uErr == nil {
				candidates = append(candidates, rawTagOp{Action: action, Name: objItem.Name, Reason: objItem.Reason})
			}
		}
		for _, item := range objForm.Add {
			extractTagEntry("add", item)
		}
		for _, item := range objForm.Remove {
			extractTagEntry("remove", item)
		}
	} else {
		// 兼容兜底形态：[{"action":"add"|"remove","name":"...","reason":"..."}]
		var arrForm []struct {
			Action string `json:"action"`
			Name   string `json:"name"`
			Reason string `json:"reason"`
		}
		if err := json.Unmarshal(raw, &arrForm); err != nil {
			return nil
		}
		for _, item := range arrForm {
			candidates = append(candidates, rawTagOp{
				Action: item.Action,
				Name:   item.Name,
				Reason: item.Reason,
			})
		}
	}

	seen := make(map[string]struct{}, maxBundleTagAdd+maxBundleTagRemove)
	out := make([]TagSuggestion, 0, maxBundleTagAdd+maxBundleTagRemove)
	addCount := 0
	removeCount := 0

	for _, c := range candidates {
		name := strings.TrimSpace(c.Name)
		if !validLine(name, nameLimit) || strings.ContainsAny(name, "/\\`<>|") {
			continue
		}
		lower := strings.ToLower(name)
		// 硬红线（BUG 0157）：严禁放行未命中已有全局标签白名单的候选。
		existing, hit := byLowerName[lower]
		if !hit || strings.TrimSpace(existing.TagID) == "" {
			continue
		}
		action := strings.ToLower(strings.TrimSpace(c.Action))
		if action != "add" && action != "remove" {
			continue
		}
		if action == "add" && (existing.AlreadyBound || addCount >= maxBundleTagAdd) {
			continue
		}
		if action == "remove" && (!existing.AlreadyBound || removeCount >= maxBundleTagRemove) {
			continue
		}
		if _, dup := seen[lower]; dup {
			continue
		}
		seen[lower] = struct{}{}

		reason := truncateRunes(strings.TrimSpace(c.Reason), reasonLimit)
		if !validLine(reason, reasonLimit) {
			reason = ""
		}
		if action == "add" {
			addCount++
		} else {
			removeCount++
		}
		out = append(out, TagSuggestion{
			Action:        action,
			ExistingTagID: strings.TrimSpace(existing.TagID),
			Name:          existing.Name,
			Icon:          normalizeAllowedTagIcon(existing.Icon),
			ColorToken:    normalizeAllowedTagColor(existing.ColorToken),
			Reason:        reason,
		})
	}
	if len(out) == 0 {
		return nil
	}
	return out
}
