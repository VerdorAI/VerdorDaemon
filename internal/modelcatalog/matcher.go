package modelcatalog

import (
	"regexp"
	"sort"
	"strings"
	"unicode"

	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 匹配规则常量与互斥主家族词表
// ==============================

var (
	dateSuffixRegex    = regexp.MustCompile(`-(?:20\d{6}|20\d{2}-\d{2}-\d{2}|\d{2}-\d{4})$`)
	providerAliasTable = map[string]string{
		"claude":       "anthropic",
		"claude-code":  "anthropic",
		"claude_code":  "anthropic",
		"antigravity":  "google",
		"gemini":       "google",
		"google-ai":    "google",
		"google_ai":    "google",
		"vertex":       "google-vertex",
		"codex":        "openai",
		"openai-codex": "openai",
		"oai":          "openai",
		"aliyun":       "alibaba",
		"dashscope":    "alibaba",
		"qwen":         "alibaba",
		"zhipu":        "zai",
		"zhipuai":      "zai",
		"glm":          "zai",
		"moonshot":     "moonshotai",
		"kimi":         "moonshotai",
		"x-ai":         "xai",
		"grok":         "xai",
		"bedrock":      "amazon-bedrock",
		"aws-bedrock":  "amazon-bedrock",
		"together":     "togetherai",
		"fireworks":    "fireworks-ai",
		"vercel-ai":    "vercel",
		"ai-gateway":   "vercel",
		"open-router":  "openrouter",
		"silicon-flow": "siliconflow",
	}
	priorityProviders = []string{
		"anthropic",
		"openai",
		"google",
		"deepseek",
		"vercel",
		"xai",
		"mistral",
		"moonshotai",
		"alibaba",
		"minimax",
		"zai",
		"meta",
		"openrouter",
	}
	modifierSuffixes = []string{
		"-fast",
		"-batch",
		"-preview",
		"-latest",
		"-exp",
		"-experimental",
	}
	// exclusiveFamilyTokens 仅收录互斥厂商/主家族的完整词元（严禁纳入 flash/mini/pro/turbo/coder/chat 等通用档位词）。
	exclusiveFamilyTokens = map[string]string{
		"gpt":       "openai",
		"chatgpt":   "openai",
		"o1":        "openai",
		"o3":        "openai",
		"o4":        "openai",
		"claude":    "anthropic",
		"sonnet":    "anthropic",
		"opus":      "anthropic",
		"haiku":     "anthropic",
		"gemini":    "google",
		"gemma":     "google",
		"grok":      "xai",
		"deepseek":  "deepseek",
		"qwen":      "qwen",
		"qwq":       "qwen",
		"llama":     "meta",
		"glm":       "zhipu",
		"chatglm":   "zhipu",
		"kimi":      "moonshot",
		"moonshot":  "moonshot",
		"minimax":   "minimax",
		"abab":      "minimax",
		"mistral":   "mistral",
		"mixtral":   "mistral",
		"codestral": "mistral",
		"pixtral":   "mistral",
		"doubao":    "bytedance",
		"ernie":     "baidu",
		"hunyuan":   "tencent",
		"command":   "cohere",
	}
	// knownBrandPrefixTokens 用于受控拆分无分隔符粘连别名（如 DeepSeekflash -> deepseek + flash）。
	knownBrandPrefixTokens = []string{
		"deepseek",
		"anthropic",
		"claude",
		"sonnet",
		"haiku",
		"gemini",
		"minimax",
		"mistral",
		"mixtral",
		"codestral",
		"moonshot",
		"chatgpt",
		"doubao",
		"hunyuan",
		"grok",
		"qwen",
		"llama",
		"opus",
		"kimi",
		"gemma",
		"ernie",
		"glm",
		"gpt",
	}
)

// ==============================
// 内存目录索引构建与匹配实现
// ==============================

type catalogEntry struct {
	provider string
	spec     CompactModelSpec
}

type catalogIndex struct {
	byProviderExact  map[string]map[string]*catalogEntry
	byProviderNorm   map[string]map[string][]*catalogEntry
	byCanonicalExact map[string][]*catalogEntry
	byGlobalExact    map[string][]*catalogEntry
	byGlobalNorm     map[string][]*catalogEntry
	byGlobalBaseNorm map[string][]*catalogEntry
	searchEntries    []searchCatalogEntry
	providerOrder    []string
	modelCount       int
}

func buildCatalogIndex(providers map[string][]CompactModelSpec) *catalogIndex {
	idx := &catalogIndex{
		byProviderExact:  make(map[string]map[string]*catalogEntry, len(providers)),
		byProviderNorm:   make(map[string]map[string][]*catalogEntry, len(providers)),
		byCanonicalExact: make(map[string][]*catalogEntry),
		byGlobalExact:    make(map[string][]*catalogEntry),
		byGlobalNorm:     make(map[string][]*catalogEntry),
		byGlobalBaseNorm: make(map[string][]*catalogEntry),
	}

	keys := make([]string, 0, len(providers))
	for pid := range providers {
		keys = append(keys, pid)
	}
	sortProvidersByPriority(keys)
	idx.providerOrder = keys

	seenSearchRefs := make(map[string]struct{})
	for _, pid := range keys {
		models := providers[pid]
		pLower := strings.ToLower(strings.TrimSpace(pid))
		if pLower == "" {
			continue
		}
		exactMap := idx.byProviderExact[pLower]
		if exactMap == nil {
			exactMap = make(map[string]*catalogEntry, len(models))
			idx.byProviderExact[pLower] = exactMap
		}
		normMap := idx.byProviderNorm[pLower]
		if normMap == nil {
			normMap = make(map[string][]*catalogEntry, len(models))
			idx.byProviderNorm[pLower] = normMap
		}

		for _, mdl := range models {
			idLower := strings.ToLower(strings.TrimSpace(mdl.ID))
			if idLower == "" {
				continue
			}
			idx.modelCount++
			// BUG 0202: 6 张索引 Map 与 searchEntries 共享同一只读 *catalogEntry 指针，消除每个模型 7 倍值复制。
			ce := &catalogEntry{provider: pid, spec: mdl}
			exactMap[idLower] = ce

			ref := buildCatalogRef(pid, mdl.ID)
			if ref != "" {
				if _, exists := seenSearchRefs[ref]; !exists {
					seenSearchRefs[ref] = struct{}{}
					idx.searchEntries = append(idx.searchEntries, buildSearchCatalogEntry(ref, ce))
				}
			}

			indexNormalizedEntry(idx, normMap, idLower, ce)

			// 若模型 ID 本身带多层 owner/model 前缀（如 vercel/openrouter 子表），索引末段短名。
			if tail := lastSlashSegment(idLower); tail != "" && tail != idLower {
				indexNormalizedEntry(idx, normMap, tail, ce)
			}

			idx.byGlobalExact[idLower] = append(idx.byGlobalExact[idLower], ce)
			if canon := strings.ToLower(strings.TrimSpace(mdl.CanonicalID)); canon != "" {
				idx.byCanonicalExact[canon] = append(idx.byCanonicalExact[canon], ce)
				if normCanon := normalizeModelKey(canon); normCanon != "" {
					idx.byGlobalNorm[normCanon] = append(idx.byGlobalNorm[normCanon], ce)
				}
			}
		}
	}

	return idx
}

func indexNormalizedEntry(idx *catalogIndex, normMap map[string][]*catalogEntry, rawID string, ce *catalogEntry) {
	for _, norm := range utility.UniqueTrimmed(normalizeModelKey(rawID), normalizeModelKeyWithCamel(rawID)) {
		normMap[norm] = append(normMap[norm], ce)
		idx.byGlobalNorm[norm] = append(idx.byGlobalNorm[norm], ce)
		if stripped := stripModelModifiers(norm); stripped != "" && stripped != norm {
			idx.byGlobalBaseNorm[stripped] = append(idx.byGlobalBaseNorm[stripped], ce)
		}
	}
}

// lookup 按「精确命中先于跨家族冲突拦截」的四级规则解析模型目录规格（design/0069 §3.2）。
func (idx *catalogIndex) lookup(providerID, modelID string) (*MatchResult, bool) {
	if idx == nil || idx.modelCount == 0 {
		return nil, false
	}

	rawProvider, rawModel := splitProviderAndModel(providerID, modelID)
	rawTrimmed := strings.TrimSpace(rawModel)
	cleanModel := strings.ToLower(rawTrimmed)
	if cleanModel == "" {
		return nil, false
	}

	// 剥离 `:thinking` / `:free` 等后缀修饰符作为候选版本。
	tagStrippedRaw := stripColonSuffix(rawTrimmed)
	tagStripped := strings.ToLower(tagStrippedRaw)
	tailRaw := lastSlashSegment(tagStrippedRaw)
	tailLower := strings.ToLower(tailRaw)
	mappedProvider := canonicalProviderID(rawProvider)
	if mappedProvider == "" {
		mappedProvider = inferProviderFromSlashPath(tagStripped)
	}

	// Step 1：同 Provider 精确匹配（包含多层 `/` 末段精确命中，先于跨家族冲突拦截）。
	if mappedProvider != "" {
		if pExact := idx.byProviderExact[mappedProvider]; pExact != nil {
			for _, candidateID := range utility.UniqueTrimmed(cleanModel, tagStripped, tailLower) {
				if ce, ok := pExact[candidateID]; ok {
					return toMatchResult(ce), true
				}
			}
		}
	}

	// Step 2：Canonical ID 与全局精确匹配（确保 deepseek-r1-distill-llama-70b 等官方跨家族蒸馏模型 100% 精确命中）。
	for _, candidateID := range utility.UniqueTrimmed(cleanModel, tagStripped, tailLower) {
		if mappedProvider != "" && !strings.Contains(candidateID, "/") {
			if ce, ok := pickBestEntry(idx.byCanonicalExact[mappedProvider+"/"+candidateID], mappedProvider); ok {
				return toMatchResult(ce), true
			}
		}
		if ce, ok := pickBestEntry(idx.byCanonicalExact[candidateID], mappedProvider); ok {
			return toMatchResult(ce), true
		}
		if ce, ok := pickBestEntry(idx.byGlobalExact[candidateID], mappedProvider); ok {
			return toMatchResult(ce), true
		}
	}

	// 跨家族冲突拒绝红线：仅在进入 Step 3/4 归一化与模糊匹配前执行。
	// 若模型名末段同时命中 >= 2 个互斥主家族完整词元（如 grok-DeepSeekflash 同时含 grok 与 deepseek），拒绝盲猜自动匹配。
	if hasCrossFamilyConflict(tailRaw) {
		return nil, false
	}

	// Step 3：同 Provider 与全局归一化匹配（兼容 `-`/`.` 分隔差异、多层 `/` 末段及受控驼峰/字母数字拆分）。
	normCandidates := buildNormalizedCandidates(tagStrippedRaw, tailRaw)
	if mappedProvider != "" {
		if pNorm := idx.byProviderNorm[mappedProvider]; pNorm != nil {
			for _, key := range normCandidates {
				if ce, ok := pickBestEntry(pNorm[key], mappedProvider); ok {
					return toMatchResult(ce), true
				}
			}
		}
	}
	for _, key := range normCandidates {
		if ce, ok := pickBestEntry(idx.byGlobalNorm[key], mappedProvider); ok {
			return toMatchResult(ce), true
		}
	}

	// Step 4：剥离日期 / `-fast` / `-batch` / `-preview` 等修饰后缀后的基线模型匹配。
	for _, key := range normCandidates {
		baseKey := stripModelModifiers(key)
		if baseKey == "" {
			continue
		}
		if mappedProvider != "" {
			if pNorm := idx.byProviderNorm[mappedProvider]; pNorm != nil {
				if ce, ok := pickBestEntry(pNorm[baseKey], mappedProvider); ok {
					return toMatchResult(ce), true
				}
			}
		}
		if ce, ok := pickBestEntry(idx.byGlobalNorm[baseKey], mappedProvider); ok {
			return toMatchResult(ce), true
		}
		if ce, ok := pickBestEntry(idx.byGlobalBaseNorm[baseKey], mappedProvider); ok {
			return toMatchResult(ce), true
		}
	}

	return nil, false
}

// lookupByRef 按稳定目录引用（格式 `<provider>/<model_id>`）精确查找，失败后回退 canonical_id 与归一化匹配。
func (idx *catalogIndex) lookupByRef(catalogRef string) (*MatchResult, bool) {
	if idx == nil || idx.modelCount == 0 {
		return nil, false
	}
	cleanRef := strings.TrimSpace(catalogRef)
	if cleanRef == "" {
		return nil, false
	}
	lowerRef := strings.ToLower(cleanRef)

	if slash := strings.IndexByte(lowerRef, '/'); slash > 0 && slash < len(lowerRef)-1 {
		prov := strings.TrimSpace(lowerRef[:slash])
		mdl := strings.TrimSpace(lowerRef[slash+1:])
		if pExact := idx.byProviderExact[prov]; pExact != nil {
			if ce, ok := pExact[mdl]; ok {
				return toMatchResult(ce), true
			}
		}
		if ce, ok := pickBestEntry(idx.byCanonicalExact[lowerRef], prov); ok {
			return toMatchResult(ce), true
		}
		return idx.lookup(prov, mdl)
	}

	if ce, ok := pickBestEntry(idx.byCanonicalExact[lowerRef], ""); ok {
		return toMatchResult(ce), true
	}
	if ce, ok := pickBestEntry(idx.byGlobalExact[lowerRef], ""); ok {
		return toMatchResult(ce), true
	}
	return idx.lookup("", cleanRef)
}

func buildNormalizedCandidates(fullRaw, tailRaw string) []string {
	return utility.UniqueTrimmed(
		normalizeModelKey(tailRaw),
		normalizeModelKeyWithCamel(tailRaw),
		normalizeModelKey(fullRaw),
		normalizeModelKeyWithCamel(fullRaw),
	)
}

// hasCrossFamilyConflict 基于分词后的完整主家族词元检测跨家族冲突。
func hasCrossFamilyConflict(raw string) bool {
	tokens := tokenizeModelIdentifier(raw)
	if len(tokens) < 2 {
		return false
	}
	families := make(map[string]struct{}, 2)
	for _, tok := range tokens {
		if fam, ok := exclusiveFamilyTokens[tok]; ok {
			families[fam] = struct{}{}
			if len(families) >= 2 {
				return true
			}
		}
	}
	return false
}

// tokenizeModelIdentifier 按分隔符、驼峰边界、字母数字边界及受控品牌前缀切分模型词元。
func tokenizeModelIdentifier(raw string) []string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil
	}
	var rawParts []string
	var cur strings.Builder
	flush := func() {
		if cur.Len() > 0 {
			rawParts = append(rawParts, strings.ToLower(cur.String()))
			cur.Reset()
		}
	}

	runes := []rune(trimmed)
	for i, r := range runes {
		if !unicode.IsLetter(r) && !unicode.IsDigit(r) {
			flush()
			continue
		}
		if cur.Len() > 0 {
			prev := runes[i-1]
			// 驼峰边界：小写转大写（如 deepSeek -> deep + Seek）或连续大写后接小写（如 DeepSeek -> Deep + Seek）。
			if unicode.IsLower(prev) && unicode.IsUpper(r) {
				flush()
			} else if unicode.IsUpper(prev) && unicode.IsUpper(r) && i+1 < len(runes) && unicode.IsLower(runes[i+1]) {
				flush()
			}
		}
		cur.WriteRune(r)
	}
	flush()

	// 将被驼峰拆分开的 "deep" + "seek" 重新合并为 "deepseek"，同时对粘连词如 "deepseekflash" 做受控品牌前缀拆分。
	merged := mergeKnownCompoundTokens(rawParts)
	out := make([]string, 0, len(merged))
	for _, part := range merged {
		out = append(out, splitBrandGluedToken(part)...)
	}
	return out
}

func mergeKnownCompoundTokens(parts []string) []string {
	if len(parts) < 2 {
		return parts
	}
	out := make([]string, 0, len(parts))
	for i := 0; i < len(parts); i++ {
		if i+1 < len(parts) {
			joined := parts[i] + parts[i+1]
			if joined == "deepseek" || joined == "chatgpt" || joined == "chatglm" || joined == "minimax" {
				out = append(out, joined)
				i++
				continue
			}
			// 处理如 "deep" + "seekflash" -> "deepseekflash" 供后续品牌前缀拆成 ["deepseek", "flash"]。
			if parts[i] == "deep" && strings.HasPrefix(parts[i+1], "seek") {
				out = append(out, joined)
				i++
				continue
			}
		}
		out = append(out, parts[i])
	}
	return out
}

func splitBrandGluedToken(tok string) []string {
	if tok == "" {
		return nil
	}
	if _, exact := exclusiveFamilyTokens[tok]; exact {
		return []string{tok}
	}
	// 受控字母数字拆分（如 gpt4o -> gpt + 4o，deepseekv3 -> deepseek + v3）。
	for _, brand := range knownBrandPrefixTokens {
		if len(tok) > len(brand) && strings.HasPrefix(tok, brand) {
			rest := tok[len(brand):]
			return append([]string{brand}, splitBrandGluedToken(rest)...)
		}
	}
	return []string{tok}
}

func normalizeModelKeyWithCamel(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	tokens := tokenizeModelIdentifier(trimmed)
	if len(tokens) == 0 {
		return normalizeModelKey(trimmed)
	}
	return normalizeModelKey(strings.Join(tokens, "-"))
}

func lastSlashSegment(s string) string {
	if idx := strings.LastIndexByte(s, '/'); idx >= 0 && idx < len(s)-1 {
		return strings.TrimSpace(s[idx+1:])
	}
	return strings.TrimSpace(s)
}

func inferProviderFromSlashPath(s string) string {
	parts := strings.Split(s, "/")
	if len(parts) < 2 {
		return ""
	}
	// 从靠近模型名的前驱段向前回溯（支持 relay/deepseek/DeepSeekV3 推断出 deepseek）。
	for i := len(parts) - 2; i >= 0; i-- {
		seg := strings.TrimSpace(parts[i])
		if seg == "" {
			continue
		}
		mapped := canonicalProviderID(seg)
		if mapped == "openai" || mapped == "anthropic" || mapped == "google" ||
			mapped == "deepseek" || mapped == "xai" || mapped == "alibaba" ||
			mapped == "zai" || mapped == "moonshotai" || mapped == "mistral" ||
			mapped == "minimax" || mapped == "meta" {
			return mapped
		}
	}
	return canonicalProviderID(parts[0])
}

func buildCatalogRef(providerID, modelID string) string {
	p := strings.ToLower(strings.TrimSpace(providerID))
	m := strings.TrimSpace(modelID)
	if p == "" || m == "" {
		return ""
	}
	return p + "/" + m
}

func toMatchResult(ce *catalogEntry) *MatchResult {
	if ce == nil {
		return nil
	}
	specCopy := ce.spec
	specCopy.InputModalities = append([]string(nil), ce.spec.InputModalities...)
	specCopy.OutputModalities = append([]string(nil), ce.spec.OutputModalities...)
	specCopy.ReasoningEfforts = append([]string(nil), ce.spec.ReasoningEfforts...)
	return &MatchResult{
		MatchedProvider: ce.provider,
		CatalogRef:      buildCatalogRef(ce.provider, ce.spec.ID),
		Model:           specCopy,
	}
}

func pickBestEntry(entries []*catalogEntry, preferredProvider string) (*catalogEntry, bool) {
	if len(entries) == 0 {
		return nil, false
	}
	best := entries[0]
	bestScore := scoreEntry(best, preferredProvider)
	for _, cand := range entries[1:] {
		if sc := scoreEntry(cand, preferredProvider); sc > bestScore {
			best = cand
			bestScore = sc
		}
	}
	return best, true
}

func scoreEntry(ce *catalogEntry, preferredProvider string) int {
	if ce == nil {
		return 0
	}
	score := 0
	pLower := strings.ToLower(ce.provider)
	if preferredProvider != "" && pLower == preferredProvider {
		score += 1000
	}
	for i, prio := range priorityProviders {
		if pLower == prio {
			score += 400 - i*10
			break
		}
	}
	if !strings.EqualFold(strings.TrimSpace(ce.spec.Status), "deprecated") {
		score += 100
	}
	if ce.spec.ContextWindow > 0 {
		score += 20
	}
	if ce.spec.MaxTokens > 0 {
		score += 10
	}
	if len(ce.spec.ReasoningEfforts) > 0 {
		score += 5
	}
	return score
}

func splitProviderAndModel(providerID, modelID string) (string, string) {
	p := strings.TrimSpace(providerID)
	m := strings.TrimSpace(modelID)
	if sep := strings.Index(m, "::"); sep > 0 && sep < len(m)-2 {
		if p == "" {
			p = strings.TrimSpace(m[:sep])
		}
		m = strings.TrimSpace(m[sep+2:])
	}
	if p == "" {
		if slash := strings.IndexByte(m, '/'); slash > 0 && slash < len(m)-1 {
			p = strings.TrimSpace(m[:slash])
		}
	}
	return p, m
}

func canonicalProviderID(raw string) string {
	clean := strings.ToLower(strings.TrimSpace(raw))
	if clean == "" {
		return ""
	}
	if mapped, ok := providerAliasTable[clean]; ok {
		return mapped
	}
	return clean
}

func stripColonSuffix(id string) string {
	if idx := strings.IndexByte(id, ':'); idx > 0 {
		return strings.TrimSpace(id[:idx])
	}
	return id
}

func normalizeModelKey(raw string) string {
	clean := strings.ToLower(strings.TrimSpace(raw))
	if clean == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(clean))
	prevHyphen := false
	for i := 0; i < len(clean); i++ {
		ch := clean[i]
		if ch == '.' || ch == '_' || ch == '-' || ch == ' ' {
			if !prevHyphen {
				b.WriteByte('-')
				prevHyphen = true
			}
			continue
		}
		prevHyphen = false
		b.WriteByte(ch)
	}
	return strings.Trim(b.String(), "-")
}

func stripModelModifiers(norm string) string {
	cur := strings.TrimSpace(norm)
	for cur != "" {
		changed := false
		if stripped := dateSuffixRegex.ReplaceAllString(cur, ""); stripped != cur {
			cur = strings.TrimRight(stripped, "-")
			changed = true
		}
		for _, suffix := range modifierSuffixes {
			if strings.HasSuffix(cur, suffix) {
				cur = strings.TrimRight(strings.TrimSuffix(cur, suffix), "-")
				changed = true
			}
		}
		if !changed {
			break
		}
	}
	return cur
}

func sortProvidersByPriority(keys []string) {
	rank := make(map[string]int, len(priorityProviders))
	for i, pid := range priorityProviders {
		rank[pid] = i
	}
	sort.Slice(keys, func(i, j int) bool {
		li := strings.ToLower(keys[i])
		lj := strings.ToLower(keys[j])
		ri, oki := rank[li]
		rj, okj := rank[lj]
		if oki && okj {
			return ri < rj
		}
		if oki != okj {
			return oki
		}
		return li < lj
	})
}
