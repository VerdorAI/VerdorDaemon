package market

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/VerdorAI/VerdorDaemon/internal/plugin/importer"
	"github.com/VerdorAI/VerdorDaemon/internal/rpcerr"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 导出多源聚合检索与条目详情入口
// ==============================

type installedMarketIndex struct {
	bySourceListing map[string]installedMarketEntry // key: sourceID + "\x00" + listingID
	byExternalKey   map[string]installedMarketEntry // key: external_key（如 "engineering-design@ai-marketplace"）
	byPluginID      map[string]*MarketOriginFile    // key: pluginID
	existingDirs    map[string]bool                 // key: pluginID（包含手工/外部导入插件）
}

type installedMarketEntry struct {
	PluginID string
	Version  string
	Origin   *MarketOriginFile
}

// Search 聚合检索全部启用市场源（或指定单一 source_id），支持分区、类型、风险等级、背书徽章、分类、关键词、排序与游标分页。
//
// 遵循离线友好原则：若部分源超时或不可达（如官方源暂不可达），将失败源记入 `warnings[]` 并正常返回其余可用源结果。
func (s *Service) Search(ctx context.Context, req *corev1.SearchMarketRequest) (*corev1.SearchMarketResponse, error) {
	if req == nil {
		req = &corev1.SearchMarketRequest{}
	}
	sources, err := s.loadConfiguredSources(ctx)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "load market sources: %v", err)
	}

	filterSourceID := strings.ToLower(strings.TrimSpace(req.GetSourceId()))
	var active []contracts.MarketSourceConfig
	for _, src := range sources {
		if filterSourceID != "" {
			if src.ID == filterSourceID {
				active = append(active, src)
				break
			}
			continue
		}
		if src.Enabled {
			active = append(active, src)
		}
	}
	if filterSourceID != "" && len(active) == 0 {
		return nil, status.Errorf(codes.NotFound, "market source %q not found", filterSourceID)
	}

	installed := s.scanInstalledPlugins()
	filter := buildSearchFilter(req)
	limit := int(req.GetLimit())
	if limit <= 0 {
		limit = 24
	}
	if limit > 200 {
		limit = 200
	}
	offset := parseCursorOffset(req.GetCursor())

	var allEntries []rankedListing
	var warnings []string

	for _, src := range active {
		// 按双市场分区短路无关协议源，避免逛 Verdor 市场时拉取外部 Git，或逛 Agent 市场时拉取不相关源。
		if filterSourceID == "" {
			if (filter.section == "plugins" || filter.section == "verdor_plugins" || filter.section == "mcp_skills") && IsAgentMarketplaceKind(src.Kind) {
				continue
			}
			if filter.section == agentMarketplaceSection && !IsAgentMarketplaceKind(src.Kind) {
				continue
			}
		}
		items, advisories, srcErr := s.fetchListingsForSearch(ctx, src, req)
		if srcErr != nil {
			s.recordSourceError(src.ID, srcErr)
			warnings = append(warnings, fmt.Sprintf("market source %q unavailable: %v", src.ID, srcErr))
			continue
		}
		s.recordSourceSuccess(src.ID, uint32(len(items)))
		loc := marketLocaleOrLegacyZh(ctx)
		for _, item := range items {
			summary := s.buildListingSummary(loc, src, &item, advisories, installed)
			if !matchesSearchFilter(summary, &item, filter) {
				continue
			}
			allEntries = append(allEntries, rankedListing{
				summary:      summary,
				popularScore: item.PopularScore,
				updatedAt:    summary.GetUpdatedAt(),
			})
		}
	}

	sortRankedListings(allEntries, filter.sortBy)
	total := uint32(len(allEntries))

	if offset >= len(allEntries) {
		return &corev1.SearchMarketResponse{
			TotalEstimate: total,
			Warnings:      warnings,
		}, nil
	}
	end := offset + limit
	nextCursor := ""
	if end < len(allEntries) {
		nextCursor = strconv.Itoa(end)
	} else {
		end = len(allEntries)
	}

	page := make([]*corev1.MarketListingSummary, 0, end-offset)
	for _, entry := range allEntries[offset:end] {
		page = append(page, entry.summary)
	}
	return &corev1.SearchMarketResponse{
		Items:         page,
		NextCursor:    nextCursor,
		TotalEstimate: total,
		Warnings:      warnings,
	}, nil
}

// GetItem 拉取指定市场源与条目的完整详情（含 OVERVIEW.md、能力权限、版本及平台资产表）。
func (s *Service) GetItem(ctx context.Context, req *corev1.GetMarketItemRequest) (*corev1.GetMarketItemResponse, error) {
	if req == nil || strings.TrimSpace(req.GetListingId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "listing_id is required")
	}
	src, err := s.findSource(ctx, req.GetSourceId())
	if err != nil {
		return nil, err
	}

	listing, advisories, err := s.fetchListingDetail(ctx, *src, strings.TrimSpace(req.GetListingId()))
	if err != nil {
		if errors.Is(err, errListingNotFound) {
			return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
				contracts.ErrNotFound,
				contracts.ReasonMarketArtifactNotFound,
				fmt.Sprintf("market item %q not found in source %q", req.GetListingId(), src.ID),
				nil,
			))
		}
		s.recordSourceError(src.ID, err)
		return nil, classifyMarketUpstreamError(ctx, err, fmt.Sprintf("fetch market item %q from %q", req.GetListingId(), src.ID))
	}
	s.recordSourceSuccess(src.ID, 0)

	installed := s.scanInstalledPlugins()
	detail := s.buildListingDetail(marketLocaleOrLegacyZh(ctx), *src, listing, advisories, installed)
	return &corev1.GetMarketItemResponse{Item: detail}, nil
}

// ==============================
// 私有 verdor-market.v1 HTTP / 静态索引拉取与缓存
// ==============================

var (
	errEndpointUnsupported = errors.New("market api endpoint unsupported")
	errListingNotFound     = errors.New("market listing not found")
)

func (s *Service) probeSourceStatus(ctx context.Context, src contracts.MarketSourceConfig) {
	if IsAgentMarketplaceKind(src.Kind) {
		snap, err := s.fetchAgentMarketplaceSnapshot(ctx, src, true)
		if err != nil {
			s.recordSourceError(src.ID, err)
			return
		}
		s.recordSourceSuccess(src.ID, uint32(len(snap.Items)))
		return
	}
	switch src.Kind {
	case SourceKindStaticIndex:
		snap, err := s.fetchStaticSnapshot(ctx, src, src.URL, true)
		if err != nil {
			s.recordSourceError(src.ID, err)
			return
		}
		s.recordSourceSuccess(src.ID, uint32(len(snap.Items)))
	default:
		metaURL := strings.TrimRight(src.URL, "/") + "/api/v1/meta"
		var meta MetaResponseWire
		if err := s.doJSONGet(ctx, src, metaURL, &meta); err == nil {
			s.recordSourceSuccess(src.ID, meta.ItemCount)
			return
		} else if !errors.Is(err, errEndpointUnsupported) {
			s.recordSourceError(src.ID, err)
			return
		}
		snapURL := strings.TrimRight(src.URL, "/") + "/api/v1/snapshot"
		snap, err := s.fetchStaticSnapshot(ctx, src, snapURL, true)
		if err != nil {
			s.recordSourceError(src.ID, err)
			return
		}
		s.recordSourceSuccess(src.ID, uint32(len(snap.Items)))
	}
}

func (s *Service) fetchListingsForSearch(
	ctx context.Context,
	src contracts.MarketSourceConfig,
	req *corev1.SearchMarketRequest,
) ([]ListingWire, []AdvisoryWire, error) {
	if IsAgentMarketplaceKind(src.Kind) {
		snap, err := s.fetchAgentMarketplaceSnapshot(ctx, src, false)
		if err != nil {
			return nil, nil, err
		}
		return snap.Items, snap.Advisories, nil
	}
	if src.Kind == SourceKindStaticIndex {
		snap, err := s.fetchStaticSnapshot(ctx, src, src.URL, false)
		if err != nil {
			return nil, nil, err
		}
		return snap.Items, snap.Advisories, nil
	}

	// http_api：优先请求 GET /api/v1/catalog，若返回 404/405/501 则优雅回退 GET /api/v1/snapshot。
	catalogURL, err := buildCatalogURL(src.URL, req)
	if err != nil {
		return nil, nil, err
	}
	var resp CatalogResponseWire
	if err := s.doJSONGet(ctx, src, catalogURL, &resp); err == nil {
		return resp.Items, nil, nil
	} else if !errors.Is(err, errEndpointUnsupported) {
		return nil, nil, err
	}

	snapURL := strings.TrimRight(src.URL, "/") + "/api/v1/snapshot"
	snap, err := s.fetchStaticSnapshot(ctx, src, snapURL, false)
	if err != nil {
		return nil, nil, err
	}
	return snap.Items, snap.Advisories, nil
}

func (s *Service) fetchListingDetail(
	ctx context.Context,
	src contracts.MarketSourceConfig,
	listingID string,
) (*ListingWire, []AdvisoryWire, error) {
	if IsAgentMarketplaceKind(src.Kind) {
		snap, err := s.fetchAgentMarketplaceSnapshot(ctx, src, false)
		if err != nil {
			return nil, nil, err
		}
		for i := range snap.Items {
			if snap.Items[i].ID == listingID || snap.Items[i].AgentSelector == listingID {
				cp := snap.Items[i]
				return &cp, snap.Advisories, nil
			}
		}
		return nil, nil, errListingNotFound
	}
	if src.Kind == SourceKindStaticIndex {
		snap, err := s.fetchStaticSnapshot(ctx, src, src.URL, false)
		if err != nil {
			return nil, nil, err
		}
		for i := range snap.Items {
			if snap.Items[i].ID == listingID {
				cp := snap.Items[i]
				return &cp, snap.Advisories, nil
			}
		}
		return nil, nil, errListingNotFound
	}

	itemURL := strings.TrimRight(src.URL, "/") + "/api/v1/items/" + escapeListingPath(listingID)
	var item ListingWire
	if err := s.doJSONGet(ctx, src, itemURL, &item); err == nil && strings.TrimSpace(item.ID) != "" {
		return &item, nil, nil
	} else if err != nil && !errors.Is(err, errEndpointUnsupported) {
		return nil, nil, err
	}

	// 优雅回退至 /api/v1/snapshot。
	snapURL := strings.TrimRight(src.URL, "/") + "/api/v1/snapshot"
	snap, err := s.fetchStaticSnapshot(ctx, src, snapURL, false)
	if err != nil {
		return nil, nil, err
	}
	for i := range snap.Items {
		if snap.Items[i].ID == listingID {
			cp := snap.Items[i]
			return &cp, snap.Advisories, nil
		}
	}
	return nil, nil, errListingNotFound
}

func (s *Service) fetchStaticSnapshot(
	ctx context.Context,
	src contracts.MarketSourceConfig,
	targetURL string,
	forceRefresh bool,
) (*SnapshotWire, error) {
	s.mu.RLock()
	cached := s.indexCache[src.ID]
	s.mu.RUnlock()

	if !forceRefresh && cached != nil && cached.Snapshot != nil && time.Since(cached.FetchedAt) < s.indexCacheTTL {
		return cached.Snapshot, nil
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	if err != nil {
		return nil, fmt.Errorf("build snapshot request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "VerdorDaemon-Market/1")
	if tok := s.bearerTokenForSource(src); tok != "" && sameOriginHost(src.URL, targetURL) {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	if cached != nil && cached.ETag != "" {
		req.Header.Set("If-None-Match", cached.ETag)
	}

	resp, err := s.currentHTTPClient().Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode == http.StatusNotModified && cached != nil && cached.Snapshot != nil {
		s.mu.Lock()
		cached.FetchedAt = time.Now()
		s.mu.Unlock()
		return cached.Snapshot, nil
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, &marketHTTPStatusError{StatusCode: resp.StatusCode, URL: targetURL}
	}

	body, err := readBoundedBody(resp.Body, MaxCatalogResponseBytes)
	if err != nil {
		return nil, err
	}
	var snap SnapshotWire
	if err := json.Unmarshal(body, &snap); err != nil {
		return nil, fmt.Errorf("decode market snapshot json: %w", err)
	}

	etag := strings.TrimSpace(resp.Header.Get("ETag"))
	s.mu.Lock()
	s.indexCache[src.ID] = &cachedStaticSnapshot{
		ETag:      etag,
		FetchedAt: time.Now(),
		Snapshot:  &snap,
	}
	s.mu.Unlock()
	return &snap, nil
}

func (s *Service) doJSONGet(ctx context.Context, src contracts.MarketSourceConfig, targetURL string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	if err != nil {
		return fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "VerdorDaemon-Market/1")
	if tok := s.bearerTokenForSource(src); tok != "" && sameOriginHost(src.URL, targetURL) {
		req.Header.Set("Authorization", "Bearer "+tok)
	}

	resp, err := s.currentHTTPClient().Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusMethodNotAllowed || resp.StatusCode == http.StatusNotImplemented {
		return errEndpointUnsupported
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return &marketHTTPStatusError{StatusCode: resp.StatusCode, URL: targetURL}
	}
	body, err := readBoundedBody(resp.Body, MaxCatalogResponseBytes)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(body, out); err != nil {
		return fmt.Errorf("decode json from %s: %w", targetURL, err)
	}
	return nil
}

func readBoundedBody(r io.Reader, limit int64) ([]byte, error) {
	lr := io.LimitReader(r, limit+1)
	data, err := io.ReadAll(lr)
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, &marketSizeLimitError{Actual: int64(len(data)), Limit: limit}
	}
	return data, nil
}

func buildCatalogURL(baseURL string, req *corev1.SearchMarketRequest) (string, error) {
	u, err := url.Parse(strings.TrimRight(baseURL, "/") + "/api/v1/catalog")
	if err != nil {
		return "", err
	}
	q := u.Query()
	if v := strings.TrimSpace(req.GetSection()); v != "" {
		q.Set("section", v)
	}
	if v := strings.TrimSpace(req.GetKind()); v != "" {
		q.Set("kind", v)
	}
	if v := strings.TrimSpace(req.GetTrustTier()); v != "" {
		q.Set("tier", v)
	}
	if v := strings.TrimSpace(req.GetVerificationBadge()); v != "" {
		q.Set("badge", v)
	}
	if v := strings.TrimSpace(req.GetCategory()); v != "" {
		q.Set("category", v)
	}
	if v := strings.TrimSpace(req.GetQuery()); v != "" {
		q.Set("q", v)
	}
	if v := strings.TrimSpace(req.GetSort()); v != "" {
		q.Set("sort", v)
	}
	if req.GetLimit() > 0 {
		// 聚合多源时本地统一分页，但透传较大页长给远端以支持多源合流。
		q.Set("limit", strconv.Itoa(max(int(req.GetLimit()), 100)))
	}
	u.RawQuery = q.Encode()
	return u.String(), nil
}

func escapeListingPath(listingID string) string {
	parts := strings.Split(strings.Trim(listingID, "/"), "/")
	for i, p := range parts {
		parts[i] = url.PathEscape(p)
	}
	return strings.Join(parts, "/")
}

// ==============================
// 私有过滤、排序、本地安装态标注与 Proto 转换
// ==============================

type searchFilter struct {
	section  string
	kind     string
	tiers    map[string]bool
	badge    string
	category string
	query    string
	sortBy   string
}

type rankedListing struct {
	summary      *corev1.MarketListingSummary
	popularScore int
	updatedAt    string
}

func buildSearchFilter(req *corev1.SearchMarketRequest) searchFilter {
	f := searchFilter{
		section:  strings.ToLower(strings.TrimSpace(req.GetSection())),
		kind:     strings.ToLower(strings.TrimSpace(req.GetKind())),
		badge:    strings.ToLower(strings.TrimSpace(req.GetVerificationBadge())),
		category: strings.ToLower(strings.TrimSpace(req.GetCategory())),
		query:    strings.ToLower(strings.TrimSpace(req.GetQuery())),
		sortBy:   strings.ToLower(strings.TrimSpace(req.GetSort())),
	}
	if rawTiers := strings.TrimSpace(req.GetTrustTier()); rawTiers != "" {
		f.tiers = make(map[string]bool)
		for _, part := range strings.Split(rawTiers, ",") {
			if t := strings.ToUpper(strings.TrimSpace(part)); t != "" {
				f.tiers[t] = true
			}
		}
	}
	return f
}

func matchesSearchFilter(summary *corev1.MarketListingSummary, item *ListingWire, f searchFilter) bool {
	if strings.EqualFold(item.Status, "unlisted") {
		return false
	}
	if f.section != "" && f.section != "all" {
		wantSection := f.section
		if wantSection == "verdor_plugins" {
			wantSection = "plugins"
		}
		if !strings.EqualFold(summary.GetSection(), wantSection) {
			return false
		}
	}
	if f.kind != "" && !strings.EqualFold(summary.GetKind(), f.kind) {
		return false
	}
	if len(f.tiers) > 0 && !f.tiers[strings.ToUpper(summary.GetTrustTier())] {
		return false
	}
	if f.badge != "" && !strings.EqualFold(summary.GetVerificationBadge(), f.badge) {
		return false
	}
	if f.category != "" {
		matched := false
		for _, cat := range summary.GetCategories() {
			if strings.EqualFold(cat, f.category) {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	if f.query != "" {
		haystack := strings.ToLower(strings.Join([]string{
			summary.GetListingId(),
			summary.GetDisplayName(),
			summary.GetSummary(),
			summary.GetAuthor(),
			strings.Join(summary.GetCategories(), " "),
			strings.Join(summary.GetTags(), " "),
		}, " "))
		if !strings.Contains(haystack, f.query) {
			return false
		}
	}
	return true
}

func sortRankedListings(items []rankedListing, sortBy string) {
	sort.SliceStable(items, func(i, j int) bool {
		a, b := items[i], items[j]
		switch sortBy {
		case "updated":
			if a.updatedAt != b.updatedAt {
				return a.updatedAt > b.updatedAt
			}
		case "popular":
			if a.popularScore != b.popularScore {
				return a.popularScore > b.popularScore
			}
		default: // "featured"：优先官方/精选徽章，其次热度，再次更新时间
			ra := badgeRank(a.summary.GetVerificationBadge())
			rb := badgeRank(b.summary.GetVerificationBadge())
			if ra != rb {
				return ra < rb
			}
			if a.popularScore != b.popularScore {
				return a.popularScore > b.popularScore
			}
			if a.updatedAt != b.updatedAt {
				return a.updatedAt > b.updatedAt
			}
		}
		if a.summary.GetSourceId() != b.summary.GetSourceId() {
			return a.summary.GetSourceId() < b.summary.GetSourceId()
		}
		return a.summary.GetListingId() < b.summary.GetListingId()
	})
}

func badgeRank(badge string) int {
	switch strings.ToLower(strings.TrimSpace(badge)) {
	case "official":
		return 0
	case "verified":
		return 1
	case "upstream":
		return 2
	default:
		return 3
	}
}

func parseCursorOffset(cursor string) int {
	c := strings.TrimSpace(cursor)
	if c == "" {
		return 0
	}
	n, err := strconv.Atoi(c)
	if err != nil || n < 0 {
		return 0
	}
	return n
}

func (s *Service) scanInstalledPlugins() installedMarketIndex {
	idx := installedMarketIndex{
		bySourceListing: make(map[string]installedMarketEntry),
		byExternalKey:   make(map[string]installedMarketEntry),
		byPluginID:      make(map[string]*MarketOriginFile),
		existingDirs:    make(map[string]bool),
	}
	pluginsDir := strings.TrimSpace(s.cfg.PluginsDir)
	if pluginsDir == "" {
		return idx
	}
	entries, err := os.ReadDir(pluginsDir)
	if err != nil {
		return idx
	}
	for _, ent := range entries {
		if !ent.IsDir() || strings.HasPrefix(ent.Name(), ".") {
			continue
		}
		id := ent.Name()
		dir := filepath.Join(pluginsDir, id)
		idx.existingDirs[id] = true
		if origin, oErr := LoadMarketOrigin(dir); oErr == nil && origin != nil {
			idx.byPluginID[id] = origin
			idx.bySourceListing[origin.SourceID+"\x00"+origin.ListingID] = installedMarketEntry{
				PluginID: id,
				Version:  origin.InstalledVersion,
				Origin:   origin,
			}
		}
		if impOrigin, iErr := importer.LoadImportOrigin(dir); iErr == nil && impOrigin != nil && strings.TrimSpace(impOrigin.ExternalKey) != "" {
			idx.byExternalKey[impOrigin.ExternalKey] = installedMarketEntry{
				PluginID: id,
				Version:  impOrigin.Source.Version,
			}
		}
	}
	return idx
}

func (s *Service) buildListingSummary(
	locale string,
	src contracts.MarketSourceConfig,
	item *ListingWire,
	advisories []AdvisoryWire,
	installed installedMarketIndex,
) *corev1.MarketListingSummary {
	ver := resolveLatestVersion(item)
	var selected *ArtifactWire
	compatOK := true
	compatNote := ""

	if ver != nil && len(ver.Artifacts) > 0 {
		var warns []string
		selected, warns = SelectArtifact(ver.Artifacts, s.targetOS, s.targetArch)
		if selected == nil {
			compatOK = false
			compatNote = strings.Join(warns, "; ")
		}
	}

	latestVersion := strings.TrimSpace(item.LatestVersion)
	updatedAt := strings.TrimSpace(item.UpdatedAt)
	if ver != nil {
		if latestVersion == "" {
			latestVersion = ver.Version
		}
		if updatedAt == "" {
			updatedAt = ver.PublishedAt
		}
	}

	trustTier := DeriveTrustTier(item, ver, selected)
	badge := normalizeVerificationBadge(src, item.VerificationBadge)

	yanked := strings.EqualFold(item.Status, "yanked")
	if ver != nil && strings.EqualFold(ver.Status, "yanked") {
		yanked = true
	}
	if adv := findMatchingAdvisory(item, latestVersion, advisories); adv != nil && adv.Yanked {
		yanked = true
	}

	eco := strings.TrimSpace(item.Ecosystem)
	if eco == "" {
		eco = inferSourceEcosystem(src)
	}
	mktName := strings.TrimSpace(item.MarketplaceName)
	if mktName == "" {
		mktName = utility.FirstNonBlank(src.Name, src.ID)
	}

	out := &corev1.MarketListingSummary{
		SourceId:          src.ID,
		ListingId:         item.ID,
		Section:           normalizeSection(item.Section, item.Kind),
		Kind:              item.Kind,
		DisplayName:       utility.FirstNonBlank(item.DisplayName, item.ID),
		Summary:           item.Summary,
		Author:            item.Author,
		Categories:        append([]string(nil), item.Categories...),
		Tags:              append([]string(nil), item.Tags...),
		TrustTier:         trustTier,
		VerificationBadge: badge,
		LatestVersion:     latestVersion,
		IconUrl:           item.IconURL,
		Yanked:            yanked,
		CompatOk:          compatOK,
		CompatNote:        compatNote,
		UpdatedAt:         updatedAt,
		Ecosystem:         eco,
		MarketplaceName:   mktName,
		SkillCount:        item.SkillCount,
		McpCount:          item.McpCount,
		CommandCount:      item.CommandCount,
		AgentCount:        item.AgentCount,
		HookCount:         item.HookCount,
	}

	if inst, ok := installed.bySourceListing[src.ID+"\x00"+item.ID]; ok && inst.Origin != nil {
		out.Installed = true
		out.InstalledPluginId = inst.PluginID
		out.InstalledVersion = inst.Origin.InstalledVersion
		if latestVersion != "" && compareVersions(latestVersion, inst.Origin.InstalledVersion) > 0 {
			out.UpdateAvailable = true
		}
		if adv := findMatchingAdvisory(item, inst.Origin.InstalledVersion, advisories); adv != nil && adv.Yanked {
			out.Yanked = true
		}
	} else if inst, ok := installed.byExternalKey[item.ID]; ok {
		out.Installed = true
		out.InstalledPluginId = inst.PluginID
		out.InstalledVersion = inst.Version
		if latestVersion != "" && inst.Version != "" && compareVersions(latestVersion, inst.Version) > 0 {
			out.UpdateAvailable = true
		}
	}

	out.QuickInstallable = computeQuickInstallable(out.Yanked, compatOK, trustTier, item, ver)
	out.ProvidesSummary = buildProvidesSummary(locale, item, ver, trustTier)
	return out
}

func computeQuickInstallable(yanked, compatOK bool, trustTier string, item *ListingWire, ver *VersionWire) bool {
	if yanked || !compatOK {
		return false
	}
	if trustTier != TrustTierT0 && trustTier != TrustTierT1 {
		return false
	}
	if hasRequiredEnvVars(item, ver) {
		return false
	}
	return true
}

func hasRequiredEnvVars(item *ListingWire, ver *VersionWire) bool {
	if item != nil {
		for _, er := range item.EnvRequirements {
			if er.Required {
				return true
			}
		}
	}
	if ver != nil {
		for _, er := range ver.EnvRequirements {
			if er.Required {
				return true
			}
		}
	}
	for _, er := range extractEnvRequirementsWithVersion(item, ver, nil) {
		if er.GetRequired() {
			return true
		}
	}
	return false
}

func marketLocaleOrLegacyZh(ctx context.Context) string {
	if loc, ok := i18n.CachedLocaleFromContext(ctx); ok {
		return loc
	}
	if loc, ok := i18n.HeaderLocaleFromContext(ctx); ok {
		return loc
	}
	return i18n.LocaleZhCN
}

// buildProvidesSummary 按目标 locale 生成面向用户的能力摘要（严禁暴露 T0–T3 或 stdio 等工程术语，见 spec/0007）。
func buildProvidesSummary(locale string, item *ListingWire, ver *VersionWire, trustTier string) string {
	if item != nil {
		if strings.EqualFold(strings.TrimSpace(item.Kind), agentPluginKind) &&
			(item.ProvidesSummary == "" || item.ProvidesSummary == i18n.T(i18n.LocaleZhCN, "plugin.market_bundle_full", nil) ||
				item.SkillCount > 0 || item.CommandCount > 0 || item.McpCount > 0 || item.AgentCount > 0 || item.HookCount > 0) {
			return buildBundleCountSummaryLocalized(locale, item.SkillCount, item.CommandCount, item.McpCount, item.AgentCount, item.HookCount)
		}
		if custom := strings.TrimSpace(item.ProvidesSummary); custom != "" {
			return custom
		}
	}
	kind := ""
	section := ""
	hasScripts := false
	if item != nil {
		kind = strings.ToLower(strings.TrimSpace(item.Kind))
		section = normalizeSection(item.Section, item.Kind)
		hasScripts = item.HasScripts
	}
	if ver != nil && ver.HasScripts {
		hasScripts = true
	}

	switch kind {
	case "skill":
		if hasScripts || trustTier == TrustTierT3 {
			return i18n.T(locale, "plugin.market_provides_skill_scripts", nil)
		}
		return i18n.T(locale, "plugin.market_provides_skill_docs", nil)
	case "mcp_server":
		if trustTier == TrustTierT1 {
			return i18n.T(locale, "plugin.market_provides_mcp_remote", nil)
		}
		return i18n.T(locale, "plugin.market_provides_mcp_local", nil)
	case "wasm_plugin":
		return i18n.T(locale, "plugin.market_provides_wasm", nil)
	case "grpc_plugin":
		return i18n.T(locale, "plugin.market_provides_grpc", nil)
	case "bundle_plugin":
		return i18n.T(locale, "plugin.market_provides_bundle", nil)
	default:
		if section == "mcp_skills" {
			return i18n.T(locale, "plugin.market_provides_ext_tool", nil)
		}
		return i18n.T(locale, "plugin.market_provides_workbench", nil)
	}
}

func (s *Service) buildListingDetail(
	locale string,
	src contracts.MarketSourceConfig,
	item *ListingWire,
	advisories []AdvisoryWire,
	installed installedMarketIndex,
) *corev1.MarketListingDetail {
	summary := s.buildListingSummary(locale, src, item, advisories, installed)
	detail := &corev1.MarketListingDetail{
		Summary:          summary,
		OverviewMarkdown: item.OverviewMarkdown,
		License:          item.License,
		Homepage:         item.Homepage,
		Repository:       item.Repository,
		Permissions:      append([]string(nil), item.Permissions...),
		Ecosystem:        summary.GetEcosystem(),
		MarketplaceName:  summary.GetMarketplaceName(),
	}
	for _, c := range item.BundleComponents {
		detail.BundleComponents = append(detail.BundleComponents, &corev1.PluginBundleComponent{
			Kind:        c.Kind,
			Name:        c.Name,
			Description: c.Description,
			RelPath:     c.RelPath,
			SupportMode: c.SupportMode,
		})
	}
	if item.Abilities != nil {
		detail.AbilitiesProvides = append([]string(nil), item.Abilities.Provides...)
		detail.AbilitiesUses = append([]string(nil), item.Abilities.Uses...)
	}

	for _, v := range item.Versions {
		minDaemon := v.MinDaemonVersion
		minProto := v.MinPluginProtocol
		if item.Compat != nil {
			if minDaemon == "" {
				minDaemon = item.Compat.MinDaemonVersion
			}
			if minProto == 0 {
				minProto = item.Compat.MinPluginProtocol
			}
		}
		vs := &corev1.MarketVersionSpec{
			Version:           v.Version,
			PublishedAt:       v.PublishedAt,
			ReleaseNotes:      v.ReleaseNotes,
			Status:            utility.FirstNonBlank(v.Status, "live"),
			MinDaemonVersion:  minDaemon,
			MinPluginProtocol: minProto,
		}
		for _, a := range v.Artifacts {
			vs.Artifacts = append(vs.Artifacts, artifactToProto(&a))
		}
		detail.Versions = append(detail.Versions, vs)
	}

	for _, m := range item.McpServers {
		detail.McpServers = append(detail.McpServers, mcpWireToProto(m))
	}

	var existingSecrets map[string]string
	if summary.GetInstalledPluginId() != "" && s.cfg.LoadSecrets != nil {
		existingSecrets, _ = s.cfg.LoadSecrets(summary.GetInstalledPluginId())
	}
	latestVer := resolveLatestVersion(item)
	for _, e := range extractEnvRequirementsWithVersion(item, latestVer, existingSecrets) {
		detail.EnvRequirements = append(detail.EnvRequirements, e)
	}

	if adv := findMatchingAdvisory(item, summary.GetLatestVersion(), advisories); adv != nil {
		detail.AdvisorySeverity = adv.Severity
		detail.AdvisoryReason = adv.Reason
	}
	return detail
}

func artifactToProto(a *ArtifactWire) *corev1.MarketArtifactSpec {
	if a == nil {
		return nil
	}
	return &corev1.MarketArtifactSpec{
		Target:    utility.FirstNonBlank(a.Target, "any"),
		Format:    a.Format,
		Url:       a.URL,
		Sha256:    a.SHA256,
		SizeBytes: a.SizeBytes,
		MirrorUrl: a.MirrorURL,
	}
}

func mcpWireToProto(m McpServerWire) *corev1.ExternalMcpServerPreview {
	transport := strings.ToLower(strings.TrimSpace(m.Transport))
	if transport == "" {
		if strings.TrimSpace(m.Command) != "" {
			transport = "stdio"
		} else {
			transport = "http"
		}
	}
	return &corev1.ExternalMcpServerPreview{
		Id:              utility.FirstNonBlank(m.ID, sanitizeIdentifier(m.Name)),
		Name:            utility.FirstNonBlank(m.Name, m.ID),
		Transport:       transport,
		Command:         m.Command,
		Args:            append([]string(nil), m.Args...),
		Url:             m.URL,
		HasStdioCommand: transport == "stdio" || strings.TrimSpace(m.Command) != "",
	}
}

func normalizeSection(section, kind string) string {
	switch strings.ToLower(strings.TrimSpace(section)) {
	case "plugins", "verdor_plugins":
		return "plugins"
	case agentMarketplaceSection:
		return agentMarketplaceSection
	case "mcp_skills":
		return "mcp_skills"
	}
	switch strings.ToLower(strings.TrimSpace(kind)) {
	case agentPluginKind:
		return agentMarketplaceSection
	case "mcp_server", "skill":
		return "mcp_skills"
	default:
		return "plugins"
	}
}

func normalizeVerificationBadge(src contracts.MarketSourceConfig, raw string) string {
	b := strings.ToLower(strings.TrimSpace(raw))
	if b != "" {
		return b
	}
	if src.Builtin {
		return "verified"
	}
	return "custom"
}
