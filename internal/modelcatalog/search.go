package modelcatalog

import (
	"sort"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// ==============================
// 内存分词推荐与目录检索索引（design/0069 §3.3）
// ==============================

const (
	defaultSearchLimit    = 50
	maxSearchLimit        = 200
	defaultRecommendLimit = 8
)

type searchCatalogEntry struct {
	catalogRef string
	entry      *catalogEntry
	tokens     []string
	tokenSet   map[string]struct{}
	haystack   string
	baseScore  int
}

func buildSearchCatalogEntry(ref string, ce *catalogEntry) searchCatalogEntry {
	idLower := strings.ToLower(strings.TrimSpace(ce.spec.ID))
	nameLower := strings.ToLower(strings.TrimSpace(ce.spec.Name))
	provLower := strings.ToLower(strings.TrimSpace(ce.provider))
	canonLower := strings.ToLower(strings.TrimSpace(ce.spec.CanonicalID))

	rawTokens := make([]string, 0, 12)
	rawTokens = append(rawTokens, tokenizeModelIdentifier(provLower)...)
	rawTokens = append(rawTokens, tokenizeModelIdentifier(ce.spec.ID)...)
	rawTokens = append(rawTokens, tokenizeModelIdentifier(ce.spec.Name)...)
	if canonLower != "" {
		rawTokens = append(rawTokens, tokenizeModelIdentifier(canonLower)...)
	}

	tokenSet := make(map[string]struct{}, len(rawTokens))
	uniqTokens := make([]string, 0, len(rawTokens))
	for _, t := range rawTokens {
		if len(t) == 0 {
			continue
		}
		if _, ok := tokenSet[t]; ok {
			continue
		}
		tokenSet[t] = struct{}{}
		uniqTokens = append(uniqTokens, t)
	}

	hay := strings.Join([]string{provLower, idLower, nameLower, canonLower}, " ")
	return searchCatalogEntry{
		catalogRef: ref,
		entry:      ce,
		tokens:     uniqTokens,
		tokenSet:   tokenSet,
		haystack:   hay,
		baseScore:  scoreEntry(ce, ""),
	}
}

// Search 在本地 models.dev 内存索引中执行推荐候选计算与关键词检索（纯 Go 零外部依赖）。
func (c *Catalog) Search(query, hintProvider, hintModel string, limit int) *corev1.SearchModelCatalogResponse {
	if limit <= 0 {
		limit = defaultSearchLimit
	}
	if limit > maxSearchLimit {
		limit = maxSearchLimit
	}

	resp := &corev1.SearchModelCatalogResponse{
		Recommended: []*corev1.ModelCatalogCandidate{},
		Items:       []*corev1.ModelCatalogCandidate{},
	}
	if c == nil {
		return resp
	}

	c.mu.RLock()
	idx := c.index
	updatedMs := c.fetchedAtUnixMs
	c.mu.RUnlock()

	resp.CatalogUpdatedUnixMs = updatedMs
	if idx == nil || idx.modelCount == 0 {
		return resp
	}
	resp.CatalogReady = true
	resp.TotalCatalogModels = uint32(idx.modelCount)

	cleanQuery := strings.TrimSpace(query)
	cleanHintModel := strings.TrimSpace(hintModel)
	if cleanHintModel != "" {
		resp.Recommended = idx.recommend(hintProvider, cleanHintModel, defaultRecommendLimit)
	}

	resp.Items = idx.searchItems(cleanQuery, hintProvider, limit)
	return resp
}

// RecommendCandidates 针对指定未知模型 ID 产出排序后的 Top-N 标准目录推荐候选。
func (c *Catalog) RecommendCandidates(hintProvider, hintModel string, limit int) []*corev1.ModelCatalogCandidate {
	if c == nil || strings.TrimSpace(hintModel) == "" {
		return nil
	}
	if limit <= 0 {
		limit = 5
	}
	c.mu.RLock()
	idx := c.index
	c.mu.RUnlock()
	if idx == nil || idx.modelCount == 0 {
		return nil
	}
	return idx.recommend(hintProvider, hintModel, limit)
}

func (idx *catalogIndex) recommend(hintProvider, hintModel string, limit int) []*corev1.ModelCatalogCandidate {
	if idx == nil || len(idx.searchEntries) == 0 || limit <= 0 {
		return nil
	}
	_, strippedModel := splitProviderAndModel(hintProvider, hintModel)
	tail := lastSlashSegment(stripColonSuffix(strippedModel))
	hintTokens := tokenizeModelIdentifier(tail)
	if len(hintTokens) == 0 {
		return nil
	}
	preferredProv := canonicalProviderID(hintProvider)

	type scored struct {
		se          searchCatalogEntry
		score       int
		matchedFam  string
		hitCount    int
	}
	ranked := make([]scored, 0, 32)
	for _, se := range idx.searchEntries {
		if se.entry == nil || se.entry.spec.ContextWindow == 0 {
			continue
		}
		sc := 0
		hits := 0
		matchedFam := ""
		for _, ht := range hintTokens {
			if len(ht) < 2 {
				continue
			}
			if _, ok := se.tokenSet[ht]; ok {
				hits++
				if fam, isFam := exclusiveFamilyTokens[ht]; isFam {
					sc += 180
					matchedFam = fam
				} else {
					sc += 90
				}
			} else if len(ht) >= 3 && strings.Contains(se.haystack, ht) {
				hits++
				sc += 45
			}
		}
		if hits == 0 {
			continue
		}
		if preferredProv != "" && strings.EqualFold(se.entry.provider, preferredProv) {
			sc += 60
		}
		sc += se.baseScore / 8
		ranked = append(ranked, scored{
			se:         se,
			score:      sc,
			matchedFam: matchedFam,
			hitCount:   hits,
		})
	}
	if len(ranked) == 0 {
		return nil
	}

	sort.Slice(ranked, func(i, j int) bool {
		if ranked[i].score != ranked[j].score {
			return ranked[i].score > ranked[j].score
		}
		if ranked[i].hitCount != ranked[j].hitCount {
			return ranked[i].hitCount > ranked[j].hitCount
		}
		return ranked[i].se.catalogRef < ranked[j].se.catalogRef
	})

	// 跨家族别名推荐时确保不同命中的家族均有代表排入前列（例如 grok-DeepSeekflash 同时呈现 Grok、DeepSeek 与 Flash 候选）。
	out := make([]*corev1.ModelCatalogCandidate, 0, limit)
	picked := make(map[string]struct{}, limit)
	seenFamilies := make(map[string]struct{})
	for _, cand := range ranked {
		if len(out) >= limit {
			break
		}
		if cand.matchedFam != "" {
			if _, ok := seenFamilies[cand.matchedFam]; !ok {
				seenFamilies[cand.matchedFam] = struct{}{}
				picked[cand.se.catalogRef] = struct{}{}
				out = append(out, toProtoCandidate(cand.se, "recommended"))
			}
		}
	}
	for _, cand := range ranked {
		if len(out) >= limit {
			break
		}
		if _, ok := picked[cand.se.catalogRef]; ok {
			continue
		}
		picked[cand.se.catalogRef] = struct{}{}
		out = append(out, toProtoCandidate(cand.se, "recommended"))
	}
	return out
}

func (idx *catalogIndex) searchItems(query, hintProvider string, limit int) []*corev1.ModelCatalogCandidate {
	if idx == nil || len(idx.searchEntries) == 0 || limit <= 0 {
		return []*corev1.ModelCatalogCandidate{}
	}
	preferredProv := canonicalProviderID(hintProvider)
	qLower := strings.ToLower(strings.TrimSpace(query))
	qTerms := strings.Fields(qLower)

	type scored struct {
		se    searchCatalogEntry
		score int
	}
	matches := make([]scored, 0, limit)
	for _, se := range idx.searchEntries {
		if se.entry == nil || se.entry.spec.ContextWindow == 0 {
			continue
		}
		sc := se.baseScore
		if len(qTerms) > 0 {
			allHit := true
			for _, term := range qTerms {
				if !strings.Contains(se.haystack, term) {
					allHit = false
					break
				}
				if _, exact := se.tokenSet[term]; exact {
					sc += 160
				} else {
					sc += 80
				}
			}
			if !allHit {
				continue
			}
			if strings.EqualFold(se.entry.spec.ID, qLower) || strings.EqualFold(se.catalogRef, qLower) {
				sc += 400
			}
		}
		if preferredProv != "" && strings.EqualFold(se.entry.provider, preferredProv) {
			sc += 120
		}
		matches = append(matches, scored{se: se, score: sc})
	}

	sort.Slice(matches, func(i, j int) bool {
		if matches[i].score != matches[j].score {
			return matches[i].score > matches[j].score
		}
		return matches[i].se.catalogRef < matches[j].se.catalogRef
	})

	if len(matches) > limit {
		matches = matches[:limit]
	}
	out := make([]*corev1.ModelCatalogCandidate, 0, len(matches))
	reason := ""
	if len(qTerms) > 0 {
		reason = "keyword"
	}
	for _, m := range matches {
		out = append(out, toProtoCandidate(m.se, reason))
	}
	return out
}

func toProtoCandidate(se searchCatalogEntry, reason string) *corev1.ModelCatalogCandidate {
	spec := se.entry.spec
	displayName := strings.TrimSpace(spec.Name)
	if displayName == "" {
		displayName = spec.ID
	}
	return &corev1.ModelCatalogCandidate{
		CatalogRef:    se.catalogRef,
		ProviderId:    se.entry.provider,
		ModelId:       spec.ID,
		DisplayName:   displayName,
		ContextWindow: spec.ContextWindow,
		MaxTokens:     spec.MaxTokens,
		Reasoning:     spec.Reasoning,
		Attachment:    spec.Attachment,
		Input:         append([]string(nil), spec.InputModalities...),
		CanonicalId:   spec.CanonicalID,
		MatchReason:   reason,
	}
}
