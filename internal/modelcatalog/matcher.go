package modelcatalog

import (
	"regexp"
	"sort"
	"strings"
)

var (
	dateSuffixRegex    = regexp.MustCompile(`-(?:20\d{6}|20\d{2}-\d{2}-\d{2}|\d{2}-\d{4})$`)
	providerAliasTable = map[string]string{
		"claude":           "anthropic",
		"claude-code":      "anthropic",
		"claude_code":      "anthropic",
		"antigravity":      "google",
		"gemini":           "google",
		"google-ai":        "google",
		"google_ai":        "google",
		"vertex":           "google-vertex",
		"codex":            "openai",
		"openai-codex":     "openai",
		"oai":              "openai",
		"aliyun":           "alibaba",
		"dashscope":        "alibaba",
		"qwen":             "alibaba",
		"zhipu":            "zai",
		"zhipuai":          "zai",
		"glm":              "zai",
		"moonshot":         "moonshotai",
		"kimi":             "moonshotai",
		"x-ai":             "xai",
		"grok":             "xai",
		"bedrock":          "amazon-bedrock",
		"aws-bedrock":      "amazon-bedrock",
		"together":         "togetherai",
		"fireworks":        "fireworks-ai",
		"vercel-ai":        "vercel",
		"ai-gateway":       "vercel",
		"open-router":      "openrouter",
		"silicon-flow":     "siliconflow",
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
)

type catalogEntry struct {
	provider string
	spec     CompactModelSpec
}

type catalogIndex struct {
	byProviderExact  map[string]map[string]catalogEntry
	byProviderNorm   map[string]map[string][]catalogEntry
	byCanonicalExact map[string][]catalogEntry
	byGlobalExact    map[string][]catalogEntry
	byGlobalNorm     map[string][]catalogEntry
	byGlobalBaseNorm map[string][]catalogEntry
	providerOrder    []string
	modelCount       int
}

func buildCatalogIndex(providers map[string][]CompactModelSpec) *catalogIndex {
	idx := &catalogIndex{
		byProviderExact:  make(map[string]map[string]catalogEntry, len(providers)),
		byProviderNorm:   make(map[string]map[string][]catalogEntry, len(providers)),
		byCanonicalExact: make(map[string][]catalogEntry),
		byGlobalExact:    make(map[string][]catalogEntry),
		byGlobalNorm:     make(map[string][]catalogEntry),
		byGlobalBaseNorm: make(map[string][]catalogEntry),
	}

	keys := make([]string, 0, len(providers))
	for pid := range providers {
		keys = append(keys, pid)
	}
	sortProvidersByPriority(keys)
	idx.providerOrder = keys

	for _, pid := range keys {
		models := providers[pid]
		pLower := strings.ToLower(strings.TrimSpace(pid))
		if pLower == "" {
			continue
		}
		exactMap := idx.byProviderExact[pLower]
		if exactMap == nil {
			exactMap = make(map[string]catalogEntry, len(models))
			idx.byProviderExact[pLower] = exactMap
		}
		normMap := idx.byProviderNorm[pLower]
		if normMap == nil {
			normMap = make(map[string][]catalogEntry, len(models))
			idx.byProviderNorm[pLower] = normMap
		}

		for _, mdl := range models {
			idLower := strings.ToLower(strings.TrimSpace(mdl.ID))
			if idLower == "" {
				continue
			}
			idx.modelCount++
			ce := catalogEntry{provider: pid, spec: mdl}
			exactMap[idLower] = ce

			if norm := normalizeModelKey(idLower); norm != "" {
				normMap[norm] = append(normMap[norm], ce)
				idx.byGlobalNorm[norm] = append(idx.byGlobalNorm[norm], ce)
				if stripped := stripModelModifiers(norm); stripped != "" && stripped != norm {
					idx.byGlobalBaseNorm[stripped] = append(idx.byGlobalBaseNorm[stripped], ce)
				}
			}

			// 若模型 ID 本身带 owner/model 前缀（如 vercel 子表），同时索引去前缀后的短名。
			if slash := strings.IndexByte(idLower, '/'); slash > 0 && slash < len(idLower)-1 {
				shortID := idLower[slash+1:]
				if normShort := normalizeModelKey(shortID); normShort != "" {
					normMap[normShort] = append(normMap[normShort], ce)
					idx.byGlobalNorm[normShort] = append(idx.byGlobalNorm[normShort], ce)
					if stripped := stripModelModifiers(normShort); stripped != "" && stripped != normShort {
						idx.byGlobalBaseNorm[stripped] = append(idx.byGlobalBaseNorm[stripped], ce)
					}
				}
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

func (idx *catalogIndex) lookup(providerID, modelID string) (*MatchResult, bool) {
	if idx == nil || idx.modelCount == 0 {
		return nil, false
	}

	rawProvider, rawModel := splitProviderAndModel(providerID, modelID)
	cleanModel := strings.ToLower(strings.TrimSpace(rawModel))
	if cleanModel == "" {
		return nil, false
	}

	// 剥离 `:thinking` / `:free` 等后缀修饰符作为候选版本。
	tagStripped := stripColonSuffix(cleanModel)
	mappedProvider := canonicalProviderID(rawProvider)

	// 1. 同 Provider 精确匹配。
	if mappedProvider != "" {
		if pExact := idx.byProviderExact[mappedProvider]; pExact != nil {
			for _, candidateID := range uniqueNonEmpty(cleanModel, tagStripped) {
				if ce, ok := pExact[candidateID]; ok {
					return toMatchResult(ce), true
				}
			}
		}
		if pNorm := idx.byProviderNorm[mappedProvider]; pNorm != nil {
			if normKey := normalizeModelKey(tagStripped); normKey != "" {
				if ce, ok := pickBestEntry(pNorm[normKey], mappedProvider); ok {
					return toMatchResult(ce), true
				}
			}
		}
	}

	// 2. Canonical ID（如 `anthropic/claude-sonnet-4.5`）或带 `/` 模型 ID 精确匹配。
	for _, candidateID := range uniqueNonEmpty(cleanModel, tagStripped) {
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

	// 3. 全局归一化匹配（兼容 `-` 与 `.` 分隔符差异及去前缀匹配）。
	shortModel := tagStripped
	if slash := strings.IndexByte(tagStripped, '/'); slash >= 0 && slash < len(tagStripped)-1 {
		if mappedProvider == "" {
			mappedProvider = canonicalProviderID(tagStripped[:slash])
		}
		shortModel = tagStripped[slash+1:]
	}
	for _, key := range uniqueNonEmpty(normalizeModelKey(tagStripped), normalizeModelKey(shortModel)) {
		if ce, ok := pickBestEntry(idx.byGlobalNorm[key], mappedProvider); ok {
			return toMatchResult(ce), true
		}
	}

	// 4. 剥离日期 / `-fast` / `-batch` / `-preview` 等修饰后缀后的基线模型匹配。
	for _, key := range uniqueNonEmpty(normalizeModelKey(shortModel), normalizeModelKey(tagStripped)) {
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

func toMatchResult(ce catalogEntry) *MatchResult {
	specCopy := ce.spec
	specCopy.InputModalities = append([]string(nil), ce.spec.InputModalities...)
	specCopy.OutputModalities = append([]string(nil), ce.spec.OutputModalities...)
	specCopy.ReasoningEfforts = append([]string(nil), ce.spec.ReasoningEfforts...)
	return &MatchResult{
		MatchedProvider: ce.provider,
		Model:           specCopy,
	}
}

func pickBestEntry(entries []catalogEntry, preferredProvider string) (catalogEntry, bool) {
	if len(entries) == 0 {
		return catalogEntry{}, false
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

func scoreEntry(ce catalogEntry, preferredProvider string) int {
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

func uniqueNonEmpty(values ...string) []string {
	out := make([]string, 0, len(values))
	seen := make(map[string]struct{}, len(values))
	for _, val := range values {
		v := strings.TrimSpace(val)
		if v == "" {
			continue
		}
		if _, exists := seen[v]; exists {
			continue
		}
		seen[v] = struct{}{}
		out = append(out, v)
	}
	return out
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
