package market

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 导出批量更新与安全撤回（yanked）通告检测入口
// ==============================

// CheckUpdates 扫描全局插件目录中带 `.verdor-market.json` 锁文件的受管市场插件，
// 按所属市场源分组批量比对最新版本与 `yanked` 高危通告。
//
// 遵循离线友好原则：若部分市场源不可达或已禁用，记入 `warnings[]` 并继续返回其余可用源的检测结果。
func (s *Service) CheckUpdates(ctx context.Context, req *corev1.CheckMarketUpdatesRequest) (*corev1.CheckMarketUpdatesResponse, error) {
	installed := s.scanInstalledPlugins()
	if len(installed.byPluginID) == 0 {
		return &corev1.CheckMarketUpdatesResponse{}, nil
	}

	var filterIDs map[string]bool
	if req != nil && len(req.GetPluginIds()) > 0 {
		filterIDs = make(map[string]bool, len(req.GetPluginIds()))
		for _, id := range req.GetPluginIds() {
			if trimmed := strings.TrimSpace(id); trimmed != "" {
				filterIDs[trimmed] = true
			}
		}
	}

	type pendingItem struct {
		pluginID string
		origin   *MarketOriginFile
	}
	bySource := make(map[string][]pendingItem)
	for pluginID, origin := range installed.byPluginID {
		if len(filterIDs) > 0 && !filterIDs[pluginID] {
			continue
		}
		bySource[origin.SourceID] = append(bySource[origin.SourceID], pendingItem{
			pluginID: pluginID,
			origin:   origin,
		})
	}
	if len(bySource) == 0 {
		return &corev1.CheckMarketUpdatesResponse{}, nil
	}

	sources, err := s.loadConfiguredSources(ctx)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "load market sources: %v", err)
	}
	sourceByID := make(map[string]contracts.MarketSourceConfig, len(sources))
	for _, src := range sources {
		sourceByID[src.ID] = src
	}

	var updates []*corev1.MarketUpdateEntry
	var warnings []string

	sourceIDs := make([]string, 0, len(bySource))
	for sid := range bySource {
		sourceIDs = append(sourceIDs, sid)
	}
	sort.Strings(sourceIDs)

	for _, sid := range sourceIDs {
		items := bySource[sid]
		src, ok := sourceByID[sid]
		if !ok {
			warnings = append(warnings, fmt.Sprintf("market source %q is no longer configured", sid))
			continue
		}
		if !src.Enabled {
			warnings = append(warnings, fmt.Sprintf("market source %q is disabled; skipped update check", sid))
			continue
		}

		reqItems := make([]UpdatesCheckItemWire, 0, len(items))
		for _, it := range items {
			reqItems = append(reqItems, UpdatesCheckItemWire{
				ID:      it.origin.ListingID,
				Version: it.origin.InstalledVersion,
				SHA256:  it.origin.ArtifactSHA256,
			})
		}

		resultsByListing, srcErr := s.checkUpdatesForSource(ctx, src, reqItems)
		if srcErr != nil {
			s.recordSourceError(src.ID, srcErr)
			warnings = append(warnings, fmt.Sprintf("market source %q update check failed: %v", src.ID, srcErr))
			continue
		}
		s.recordSourceSuccess(src.ID, 0)

		for _, it := range items {
			res, found := resultsByListing[it.origin.ListingID]
			entry := &corev1.MarketUpdateEntry{
				PluginId:         it.pluginID,
				SourceId:         it.origin.SourceID,
				ListingId:        it.origin.ListingID,
				InstalledVersion: it.origin.InstalledVersion,
			}
			if found {
				entry.LatestVersion = utility.FirstNonBlank(res.LatestVersion, it.origin.InstalledVersion)
				entry.UpdateAvailable = res.UpdateAvailable
				if !entry.UpdateAvailable && entry.LatestVersion != "" && compareVersions(entry.LatestVersion, it.origin.InstalledVersion) > 0 {
					entry.UpdateAvailable = true
				}
				entry.Yanked = res.Yanked
				entry.AdvisorySeverity = res.AdvisorySeverity
				entry.AdvisoryReason = res.AdvisoryReason
			}
			updates = append(updates, entry)
		}
	}

	sort.Slice(updates, func(i, j int) bool {
		return updates[i].GetPluginId() < updates[j].GetPluginId()
	})
	return &corev1.CheckMarketUpdatesResponse{
		Updates:  updates,
		Warnings: warnings,
	}, nil
}

// ==============================
// 私有单源更新接口调用与静态快照比对回退
// ==============================

func (s *Service) checkUpdatesForSource(
	ctx context.Context,
	src contracts.MarketSourceConfig,
	items []UpdatesCheckItemWire,
) (map[string]UpdatesCheckResultWire, error) {
	if IsAgentMarketplaceKind(src.Kind) {
		snap, err := s.fetchAgentMarketplaceSnapshot(ctx, src, true)
		if err != nil {
			return nil, err
		}
		return compareAgainstSnapshot(snap, items), nil
	}
	if src.Kind == SourceKindHTTPAPI {
		results, err := s.postUpdatesCheckAPI(ctx, src, items)
		if err == nil {
			return results, nil
		}
		if !errors.Is(err, errEndpointUnsupported) {
			return nil, err
		}
		// 若远端未实现 POST /api/v1/updates/check，优雅回退至 GET /api/v1/snapshot 本地比对。
		snapURL := strings.TrimRight(src.URL, "/") + "/api/v1/snapshot"
		snap, sErr := s.fetchStaticSnapshot(ctx, src, snapURL, true)
		if sErr != nil {
			return nil, sErr
		}
		return compareAgainstSnapshot(snap, items), nil
	}

	snap, err := s.fetchStaticSnapshot(ctx, src, src.URL, true)
	if err != nil {
		return nil, err
	}
	return compareAgainstSnapshot(snap, items), nil
}

func (s *Service) postUpdatesCheckAPI(
	ctx context.Context,
	src contracts.MarketSourceConfig,
	items []UpdatesCheckItemWire,
) (map[string]UpdatesCheckResultWire, error) {
	payload, err := json.Marshal(UpdatesCheckRequestWire{
		OS:            s.targetOS,
		Arch:          s.targetArch,
		DaemonVersion: s.cfg.DaemonVersion,
		Items:         items,
	})
	if err != nil {
		return nil, err
	}

	targetURL := strings.TrimRight(src.URL, "/") + "/api/v1/updates/check"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(payload))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "VerdorDaemon-Market/1")
	if tok := s.bearerTokenForSource(src); tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}

	resp, err := s.currentHTTPClient().Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusMethodNotAllowed || resp.StatusCode == http.StatusNotImplemented {
		return nil, errEndpointUnsupported
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("http %d from %s", resp.StatusCode, targetURL)
	}
	body, err := readBoundedBody(resp.Body, MaxCatalogResponseBytes)
	if err != nil {
		return nil, err
	}
	var parsed UpdatesCheckResponseWire
	if err := json.Unmarshal(body, &parsed); err != nil {
		return nil, fmt.Errorf("decode updates check response: %w", err)
	}

	out := make(map[string]UpdatesCheckResultWire, len(parsed.Updates))
	for _, u := range parsed.Updates {
		out[u.ID] = u
	}
	return out, nil
}

func compareAgainstSnapshot(snap *SnapshotWire, items []UpdatesCheckItemWire) map[string]UpdatesCheckResultWire {
	out := make(map[string]UpdatesCheckResultWire, len(items))
	if snap == nil {
		return out
	}
	byID := make(map[string]*ListingWire, len(snap.Items))
	for i := range snap.Items {
		byID[snap.Items[i].ID] = &snap.Items[i]
	}

	for _, reqItem := range items {
		listing, ok := byID[reqItem.ID]
		if !ok {
			continue
		}
		latestVer := ""
		if v := resolveLatestVersion(listing); v != nil {
			latestVer = v.Version
		}
		if latestVer == "" {
			latestVer = listing.LatestVersion
		}

		res := UpdatesCheckResultWire{
			ID:              reqItem.ID,
			LatestVersion:   latestVer,
			UpdateAvailable: latestVer != "" && compareVersions(latestVer, reqItem.Version) > 0,
		}

		if strings.EqualFold(listing.Status, "yanked") {
			res.Yanked = true
		}
		for i := range listing.Versions {
			if listing.Versions[i].Version == reqItem.Version && strings.EqualFold(listing.Versions[i].Status, "yanked") {
				res.Yanked = true
				break
			}
		}
		if adv := findMatchingAdvisory(listing, reqItem.Version, snap.Advisories); adv != nil {
			if adv.Yanked {
				res.Yanked = true
			}
			res.AdvisorySeverity = adv.Severity
			res.AdvisoryReason = adv.Reason
		}
		out[reqItem.ID] = res
	}
	return out
}
