package market

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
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
// Claude Code / Codex 插件市场源自动发现与同步引擎
// ==============================

const (
	agentGitSyncTimeout     = 45 * time.Second
	agentMirrorCacheTTL     = 5 * time.Minute
	agentMarketplaceSection = "agent_plugins"
	agentPluginKind         = "agent_plugin"
)

var (
	agentMirrorLocksMu sync.Mutex
	agentMirrorLocks   = make(map[string]*sync.Mutex)
)

func lockAgentMirror(sourceID string) *sync.Mutex {
	agentMirrorLocksMu.Lock()
	defer agentMirrorLocksMu.Unlock()
	mu, ok := agentMirrorLocks[sourceID]
	if !ok {
		mu = &sync.Mutex{}
		agentMirrorLocks[sourceID] = mu
	}
	return mu
}

// discoverLocalAgentMarketSources 只读扫描宿主机 `~/.claude/plugins/` 与 `~/.codex/plugins/cache/`
// 中已订阅或已缓存的 Claude Code / Codex 插件市场，绝不修改宿主机配置目录。
func discoverLocalAgentMarketSources(homeDir string) []contracts.MarketSourceConfig {
	return discoverLocalAgentMarketSourcesFiltered(homeDir, true, true)
}

// discoverLocalAgentMarketSourcesFiltered 按分生态开关（includeClaude / includeCodex）只读扫描宿主机本机插件市场源。
func discoverLocalAgentMarketSourcesFiltered(homeDir string, includeClaude, includeCodex bool) []contracts.MarketSourceConfig {
	home := strings.TrimSpace(homeDir)
	if home == "" || (!includeClaude && !includeCodex) {
		return nil
	}

	var out []contracts.MarketSourceConfig
	seenIDs := make(map[string]bool)
	seenPaths := make(map[string]bool)

	addSource := func(src contracts.MarketSourceConfig) {
		id := strings.ToLower(strings.TrimSpace(src.ID))
		if id == "" || seenIDs[id] {
			return
		}
		normLoc := strings.TrimSpace(src.URL)
		if normLoc != "" && seenPaths[normLoc] {
			return
		}
		seenIDs[id] = true
		if normLoc != "" {
			seenPaths[normLoc] = true
		}
		src.ID = id
		src.AutoDiscovered = true
		src.Enabled = true
		src.Scope = contracts.MarketSourceScopeAgentPlugin
		out = append(out, src)
	}

	// 1. 解析 ~/.claude/plugins/known_marketplaces.json 与 marketplaces/*（仅在开启 Claude Code 本地市场源时）
	if includeClaude {
		claudePluginsDir := filepath.Join(home, ".claude", "plugins")
		knownFile := filepath.Join(claudePluginsDir, "known_marketplaces.json")
		if regular, _ := utility.IsRegularFileNoSymlink(knownFile); regular {
			if raw, err := os.ReadFile(knownFile); err == nil {
				var known map[string]struct {
					Source struct {
						Source string `json:"source"`
						Repo   string `json:"repo"`
						URL    string `json:"url"`
						Path   string `json:"path"`
					} `json:"source"`
					InstallLocation string `json:"installLocation"`
				}
				if json.Unmarshal(raw, &known) == nil {
					names := make([]string, 0, len(known))
					for k := range known {
						names = append(names, k)
					}
					sort.Strings(names)
					for _, mktName := range names {
						entry := known[mktName]
						slug := sanitizeIdentifier(mktName)
						id := "local-claude-" + slug
						if len(id) > 48 {
							id = strings.TrimRight(id[:48], "-")
						}
						loc := strings.TrimSpace(entry.InstallLocation)
						if loc != "" {
							if st, statErr := os.Lstat(loc); statErr == nil && !isSymlinkOrReparsePoint(loc, st) {
								if st.IsDir() && hasMarketplaceManifest(loc) {
									addSource(contracts.MarketSourceConfig{
										ID:        id,
										Name:      mktName,
										Kind:      SourceKindAgentMarketplaceLocal,
										URL:       filepath.Clean(loc),
										Ecosystem: "claude_code",
									})
									continue
								}
								if st.Mode().IsRegular() {
									// 兼容 Claude 将远程 URL marketplace 缓存成单个 JSON 文件（如 ~/.claude/plugins/marketplaces/lumina）。
									addSource(contracts.MarketSourceConfig{
										ID:        id,
										Name:      mktName,
										Kind:      SourceKindAgentMarketplaceLocal,
										URL:       filepath.Clean(loc),
										Ecosystem: "claude_code",
									})
									continue
								}
							}
						}
						switch strings.ToLower(strings.TrimSpace(entry.Source.Source)) {
						case "url":
							if u := strings.TrimSpace(entry.Source.URL); u != "" {
								addSource(contracts.MarketSourceConfig{
									ID:        id,
									Name:      mktName,
									Kind:      SourceKindAgentMarketplaceURL,
									URL:       u,
									Ecosystem: "claude_code",
								})
							}
						case "github":
							if repo := strings.TrimSpace(entry.Source.Repo); repo != "" && strings.Contains(repo, "/") {
								addSource(contracts.MarketSourceConfig{
									ID:        id,
									Name:      mktName,
									Kind:      SourceKindAgentMarketplaceGit,
									URL:       "https://github.com/" + strings.TrimPrefix(repo, "/") + ".git",
									Ecosystem: "claude_code",
								})
							}
						}
					}
				}
			}
		}

		// 2. 补充扫描 ~/.claude/plugins/marketplaces/* 中尚未登记的本地市场目录
		claudeMktsDir := filepath.Join(claudePluginsDir, "marketplaces")
		if entries, err := os.ReadDir(claudeMktsDir); err == nil {
			for _, ent := range entries {
				if strings.HasPrefix(ent.Name(), ".") {
					continue
				}
				fullPath := filepath.Join(claudeMktsDir, ent.Name())
				st, lErr := os.Lstat(fullPath)
				if lErr != nil || isSymlinkOrReparsePoint(fullPath, st) || !st.IsDir() {
					continue
				}
				if !hasMarketplaceManifest(fullPath) {
					continue
				}
				slug := sanitizeIdentifier(ent.Name())
				id := "local-claude-" + slug
				if len(id) > 48 {
					id = strings.TrimRight(id[:48], "-")
				}
				addSource(contracts.MarketSourceConfig{
					ID:        id,
					Name:      ent.Name(),
					Kind:      SourceKindAgentMarketplaceLocal,
					URL:       filepath.Clean(fullPath),
					Ecosystem: "claude_code",
				})
			}
		}
	}

	// 3. 扫描 ~/.codex/plugins/cache/<marketplace>/ 下的 Codex 本地缓存市场（仅在开启 Codex 本地市场源时）
	if includeCodex {
		codexCacheDir := filepath.Join(home, ".codex", "plugins", "cache")
		if entries, err := os.ReadDir(codexCacheDir); err == nil {
			for _, ent := range entries {
				if !ent.IsDir() || strings.HasPrefix(ent.Name(), ".") {
					continue
				}
				mktPath := filepath.Join(codexCacheDir, ent.Name())
				st, lErr := os.Lstat(mktPath)
				if lErr != nil || isSymlinkOrReparsePoint(mktPath, st) || !st.IsDir() {
					continue
				}
				if !hasCodexCachePlugins(mktPath) {
					continue
				}
				slug := sanitizeIdentifier(ent.Name())
				id := "local-codex-" + slug
				if len(id) > 48 {
					id = strings.TrimRight(id[:48], "-")
				}
				addSource(contracts.MarketSourceConfig{
					ID:        id,
					Name:      ent.Name(),
					Kind:      SourceKindAgentMarketplaceLocal,
					URL:       filepath.Clean(mktPath),
					Ecosystem: "codex",
				})
			}
		}
	}

	return out
}

func hasMarketplaceManifest(dir string) bool {
	if regular, _ := utility.IsRegularFileNoSymlink(filepath.Join(dir, ".claude-plugin", "marketplace.json")); regular {
		return true
	}
	if regular, _ := utility.IsRegularFileNoSymlink(filepath.Join(dir, ".agents", "plugins", "marketplace.json")); regular {
		return true
	}
	return false
}

func hasCodexCachePlugins(mktPath string) bool {
	entries, err := os.ReadDir(mktPath)
	if err != nil {
		return false
	}
	for _, ent := range entries {
		if !ent.IsDir() || strings.HasPrefix(ent.Name(), ".") {
			continue
		}
		verDir, _ := pickLatestSubdir(filepath.Join(mktPath, ent.Name()))
		if verDir == "" {
			continue
		}
		if pkg, dErr := importer.DetectPackage(verDir, nil); dErr == nil && pkg != nil {
			return true
		}
	}
	return false
}

// fetchAgentMarketplaceSnapshot 解析 Claude Code / Codex 市场源（本地目录、单 JSON 文件、Git 仓库或远程 URL），
// 将其中全部完整插件转为统一 [SnapshotWire] 供检索、详情与更新检查复用。
func (s *Service) fetchAgentMarketplaceSnapshot(
	ctx context.Context,
	src contracts.MarketSourceConfig,
	forceRefresh bool,
) (*SnapshotWire, error) {
	s.mu.RLock()
	cached := s.indexCache[src.ID]
	s.mu.RUnlock()

	ttl := s.indexCacheTTL
	if src.Kind == SourceKindAgentMarketplaceGit && ttl < agentMirrorCacheTTL {
		ttl = agentMirrorCacheTTL
	}
	if !forceRefresh && cached != nil && cached.Snapshot != nil && time.Since(cached.FetchedAt) < ttl {
		return cached.Snapshot, nil
	}

	var snap *SnapshotWire
	var err error
	switch src.Kind {
	case SourceKindAgentMarketplaceLocal:
		snap, err = s.loadLocalAgentMarketplace(src)
	case SourceKindAgentMarketplaceGit:
		snap, err = s.loadGitAgentMarketplace(ctx, src, forceRefresh)
	case SourceKindAgentMarketplaceURL:
		snap, err = s.loadURLAgentMarketplace(ctx, src)
	default:
		return nil, fmt.Errorf("unsupported agent marketplace kind %q", src.Kind)
	}
	if err != nil {
		return nil, err
	}

	s.mu.Lock()
	s.indexCache[src.ID] = &cachedStaticSnapshot{
		FetchedAt: time.Now(),
		Snapshot:  snap,
	}
	s.mu.Unlock()
	return snap, nil
}

func (s *Service) loadLocalAgentMarketplace(src contracts.MarketSourceConfig) (*SnapshotWire, error) {
	loc := strings.TrimSpace(src.URL)
	st, err := os.Lstat(loc)
	if err != nil {
		return nil, fmt.Errorf("stat local marketplace %q: %w", loc, err)
	}
	if isSymlinkOrReparsePoint(loc, st) {
		return nil, fmt.Errorf("local marketplace %q cannot be a symlink", loc)
	}

	// 情况 1：单个 marketplace.json 文件（例如 Claude 缓存的远程 URL 清单文件）
	if st.Mode().IsRegular() {
		raw, rErr := os.ReadFile(loc)
		if rErr != nil {
			return nil, fmt.Errorf("read local marketplace json %q: %w", loc, rErr)
		}
		defaultEco := ecosystemProtoFromHint(src.Ecosystem)
		cat, pErr := importer.ParseMarketplaceBytes(raw, "", defaultEco)
		if pErr != nil {
			return nil, pErr
		}
		return s.catalogToSnapshot(src, cat, ""), nil
	}

	if !st.IsDir() {
		return nil, fmt.Errorf("local marketplace %q is neither a directory nor a regular json file", loc)
	}

	// 情况 2：标准 Claude/Codex 市场目录（含 .claude-plugin/marketplace.json 或 .agents/plugins/marketplace.json）
	if cat, dErr := importer.DetectMarketplace(loc); dErr == nil && cat != nil {
		rev := readLocalGitHead(loc)
		return s.catalogToSnapshot(src, cat, rev), nil
	}

	// 情况 3：Codex 插件缓存市场目录（<mkt>/<plugin>/<version>/.codex-plugin/plugin.json）
	return s.loadCodexCacheDirSnapshot(src, loc)
}

func (s *Service) loadGitAgentMarketplace(ctx context.Context, src contracts.MarketSourceConfig, forceRefresh bool) (*SnapshotWire, error) {
	mu := lockAgentMirror(src.ID)
	mu.Lock()
	defer mu.Unlock()

	mirrorBase := filepath.Join(s.resolveAgentMirrorRoot(), sanitizeIdentifier(src.ID))
	if err := ensurePrivateRealDir(filepath.Dir(mirrorBase)); err != nil {
		return nil, fmt.Errorf("prepare agent marketplace cache dir: %w", err)
	}

	gitDir := filepath.Join(mirrorBase, ".git")
	if _, err := os.Stat(gitDir); err != nil {
		_ = os.RemoveAll(mirrorBase)
		if err := s.runHiddenGit(ctx, "", "clone", "--depth", "1", "--", src.URL, mirrorBase); err != nil {
			_ = os.RemoveAll(mirrorBase)
			return nil, fmt.Errorf("clone agent marketplace %q: %w", src.URL, err)
		}
	} else if forceRefresh {
		if err := s.runHiddenGit(ctx, mirrorBase, "fetch", "--depth", "1", "origin"); err == nil {
			_ = s.runHiddenGit(ctx, mirrorBase, "reset", "--hard", "FETCH_HEAD")
		}
	}

	cat, err := importer.DetectMarketplace(mirrorBase)
	if err != nil {
		return nil, err
	}
	if cat == nil {
		return nil, fmt.Errorf("repository %q does not contain .claude-plugin/marketplace.json or .agents/plugins/marketplace.json", src.URL)
	}
	rev := readLocalGitHead(mirrorBase)
	return s.catalogToSnapshot(src, cat, rev), nil
}

func (s *Service) loadURLAgentMarketplace(ctx context.Context, src contracts.MarketSourceConfig) (*SnapshotWire, error) {
	req, err := httpNewGet(ctx, src.URL, s.bearerTokenForSource(src))
	if err != nil {
		return nil, err
	}
	resp, err := s.currentHTTPClient().Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, &marketHTTPStatusError{StatusCode: resp.StatusCode, URL: src.URL}
	}
	raw, err := readBoundedBody(resp.Body, 4*1024*1024)
	if err != nil {
		return nil, err
	}
	cat, err := importer.ParseMarketplaceBytes(raw, "", ecosystemProtoFromHint(src.Ecosystem))
	if err != nil {
		return nil, err
	}
	return s.catalogToSnapshot(src, cat, ""), nil
}

func (s *Service) loadCodexCacheDirSnapshot(src contracts.MarketSourceConfig, mktDir string) (*SnapshotWire, error) {
	entries, err := os.ReadDir(mktDir)
	if err != nil {
		return nil, err
	}
	mktName := utility.FirstNonBlank(src.Name, filepath.Base(mktDir))
	items := make([]ListingWire, 0, len(entries))
	for _, ent := range entries {
		if !ent.IsDir() || strings.HasPrefix(ent.Name(), ".") {
			continue
		}
		plugPath := filepath.Join(mktDir, ent.Name())
		verDir, verName := pickLatestSubdir(plugPath)
		if verDir == "" {
			continue
		}
		ins, iErr := importer.InspectResolvedSource(&importer.ResolvedSource{
			Ecosystem:       corev1.ExternalPluginEcosystem_EXTERNAL_PLUGIN_ECOSYSTEM_CODEX,
			SourceKind:      corev1.ExternalPluginSourceKind_EXTERNAL_PLUGIN_SOURCE_KIND_CODEX_CACHE,
			Location:        verDir,
			MarketplaceName: mktName,
			SourceRevision:  verName,
			PluginDir:       verDir,
		}, s.cfg.PluginsDir, s.cfg.LoadSecrets)
		if iErr != nil || ins == nil {
			continue
		}
		items = append(items, inspectionToListingWire(src, mktName, ent.Name(), verDir, verName, ins))
	}
	return &SnapshotWire{
		SchemaVersion: 1,
		SourceName:    mktName,
		Items:         items,
	}, nil
}

func (s *Service) catalogToSnapshot(src contracts.MarketSourceConfig, cat *importer.MarketplaceCatalog, rev string) *SnapshotWire {
	mktName := utility.FirstNonBlank(cat.Name, src.Name, src.ID)
	ecoStr := importer.EcosystemString(cat.Ecosystem)
	if ecoStr == "unspecified" {
		ecoStr = utility.FirstNonBlank(src.Ecosystem, "claude_code")
	}
	items := make([]ListingWire, 0, len(cat.Entries))

	for _, entry := range cat.Entries {
		if strings.TrimSpace(entry.Name) == "" {
			continue
		}
		listingID := entry.Name
		if mktName != "" {
			listingID = entry.Name + "@" + mktName
		}

		// 若市场根目录在本地且条目指向相对子目录，立即进行毫秒级本地只读探测以填充完整的组件数与 README。
		if localDir := resolveLocalCatalogEntryDir(cat.RootDir, entry.SourceRaw); localDir != "" {
			entryCopy := entry
			ins, iErr := importer.InspectResolvedSource(&importer.ResolvedSource{
				Ecosystem:       cat.Ecosystem,
				SourceKind:      corev1.ExternalPluginSourceKind_EXTERNAL_PLUGIN_SOURCE_KIND_LOCAL_PATH,
				Location:        cat.RootDir,
				PluginSelector:  entry.Name,
				MarketplaceName: mktName,
				SourceRevision:  rev,
				PluginDir:       localDir,
				FallbackEntry:   &entryCopy,
			}, s.cfg.PluginsDir, s.cfg.LoadSecrets)
			if iErr == nil && ins != nil {
				lw := inspectionToListingWire(src, mktName, entry.Name, localDir, rev, ins)
				if entry.Category != "" && len(lw.Categories) == 0 {
					lw.Categories = []string{entry.Category}
				}
				lw.ID = listingID
				lw.AgentSelector = entry.Name
				items = append(items, lw)
				continue
			}
		}

		// 远端条目（尚未浅克隆子仓库）：先展示市场清单元数据，详情/安装预审时再拉取完整内容。
		ver := utility.FirstNonBlank(entry.Version, "0.1.0")
		badge := "custom"
		if strings.Contains(strings.ToLower(mktName), "official") || strings.HasPrefix(strings.ToLower(mktName), "openai-") {
			badge = "official"
		}
		var cats []string
		if entry.Category != "" {
			cats = []string{entry.Category}
		}
		items = append(items, ListingWire{
			SchemaVersion:     1,
			ID:                listingID,
			Section:           agentMarketplaceSection,
			Kind:              agentPluginKind,
			DisplayName:       utility.FirstNonBlank(entry.DisplayName, entry.Name),
			Summary:           entry.Description,
			ProvidesSummary:   "完整插件包",
			Author:            mktName,
			Categories:        cats,
			TrustTier:         TrustTierT2, // 远端未预审前不自动免配直装，先点进详情核验
			VerificationBadge: badge,
			LatestVersion:     ver,
			Status:            "live",
			Ecosystem:         ecoStr,
			MarketplaceName:   mktName,
			AgentSelector:     entry.Name,
			AgentRevision:     rev,
			Versions: []VersionWire{{
				Version: ver,
				Status:  "live",
				Artifacts: []ArtifactWire{{
					Target: "any",
					Format: "agent_plugin_bundle",
				}},
			}},
		})
	}

	return &SnapshotWire{
		SchemaVersion: 1,
		SourceName:    mktName,
		Items:         items,
	}
}

func inspectionToListingWire(
	src contracts.MarketSourceConfig,
	mktName string,
	selector string,
	localPluginDir string,
	revision string,
	ins *importer.Inspection,
) ListingWire {
	ecoStr := importer.EcosystemString(ins.Ecosystem)
	if ecoStr == "unspecified" {
		ecoStr = utility.FirstNonBlank(src.Ecosystem, "claude_code")
	}
	var skillCnt, mcpCnt, cmdCnt, agentCnt, hookCnt uint32
	comps := make([]BundleComponentWire, 0, len(ins.BundleComponents))
	for _, c := range ins.BundleComponents {
		comps = append(comps, BundleComponentWire{
			Kind:        c.Kind,
			Name:        c.Name,
			Description: c.Description,
			RelPath:     c.RelPath,
			SupportMode: c.SupportMode,
		})
		switch c.Kind {
		case "skill":
			skillCnt++
		case "mcp":
			mcpCnt++
		case "command":
			cmdCnt++
		case "agent":
			agentCnt++
		case "hook":
			hookCnt++
		}
	}

	mcpWires := make([]McpServerWire, 0, len(ins.McpServers))
	for _, m := range ins.McpServers {
		mcpWires = append(mcpWires, McpServerWire{
			ID:                m.ID,
			Name:              m.Name,
			Transport:         m.Transport,
			Command:           m.Command,
			Args:              append([]string(nil), m.Args...),
			Cwd:               m.Cwd,
			URL:               m.URL,
			Headers:           m.Headers,
			Env:               m.Env,
			StartupTimeoutSec: m.StartupTimeoutSec,
			ToolTimeoutSec:    m.ToolTimeoutSec,
		})
	}
	envWires := make([]EnvRequirementWire, 0, len(ins.EnvRequirements))
	for _, e := range ins.EnvRequirements {
		envWires = append(envWires, EnvRequirementWire{
			Name:         e.Name,
			Required:     e.Required,
			DefaultValue: e.DefaultValue,
			ReferencedBy: append([]string(nil), e.ReferencedBy...),
		})
	}

	tier := TrustTierT0
	if ins.RequiresExecutionApproval {
		tier = TrustTierT3
	} else if mcpCnt > 0 {
		tier = TrustTierT1
	}

	badge := "custom"
	lowerMkt := strings.ToLower(mktName)
	if strings.Contains(lowerMkt, "official") || strings.HasPrefix(lowerMkt, "openai-") {
		badge = "official"
	}

	ver := utility.FirstNonBlank(ins.Version, "0.1.0")
	listingID := selector
	if mktName != "" && !strings.Contains(selector, "@") {
		listingID = selector + "@" + mktName
	}

	return ListingWire{
		SchemaVersion:     1,
		ID:                listingID,
		Section:           agentMarketplaceSection,
		Kind:              agentPluginKind,
		DisplayName:       utility.FirstNonBlank(ins.DisplayName, selector),
		Summary:           ins.Description,
		ProvidesSummary:   buildBundleCountSummary(skillCnt, cmdCnt, mcpCnt, agentCnt, hookCnt),
		Author:            mktName,
		OverviewMarkdown:  ins.ReadmeMarkdown,
		TrustTier:         tier,
		VerificationBadge: badge,
		LatestVersion:     ver,
		Status:            "live",
		HasScripts:        ins.RequiresExecutionApproval && hookCnt == 0 && mcpCnt == 0,
		McpServers:        mcpWires,
		EnvRequirements:   envWires,
		Ecosystem:         ecoStr,
		MarketplaceName:   mktName,
		SkillCount:        skillCnt,
		McpCount:          mcpCnt,
		CommandCount:      cmdCnt,
		AgentCount:        agentCnt,
		HookCount:         hookCnt,
		BundleComponents:  comps,
		AgentPluginSource: localPluginDir,
		AgentSelector:     selector,
		AgentRevision:     revision,
		Versions: []VersionWire{{
			Version: ver,
			Status:  "live",
			Artifacts: []ArtifactWire{{
				Target: "any",
				Format: "agent_plugin_bundle",
			}},
		}},
	}
}

func buildBundleCountSummary(skills, cmds, mcps, agents, hooks uint32) string {
	return buildBundleCountSummaryLocalized(i18n.LocaleZhCN, skills, cmds, mcps, agents, hooks)
}

func buildBundleCountSummaryLocalized(locale string, skills, cmds, mcps, agents, hooks uint32) string {
	var parts []string
	if skills > 0 {
		parts = append(parts, i18n.T(locale, "plugin.market_bundle_skills", map[string]string{"count": strconv.FormatUint(uint64(skills), 10)}))
	}
	if cmds > 0 {
		parts = append(parts, i18n.T(locale, "plugin.market_bundle_commands", map[string]string{"count": strconv.FormatUint(uint64(cmds), 10)}))
	}
	if mcps > 0 {
		parts = append(parts, i18n.T(locale, "plugin.market_bundle_mcps", map[string]string{"count": strconv.FormatUint(uint64(mcps), 10)}))
	}
	if agents > 0 {
		parts = append(parts, i18n.T(locale, "plugin.market_bundle_agents", map[string]string{"count": strconv.FormatUint(uint64(agents), 10)}))
	}
	if hooks > 0 {
		parts = append(parts, i18n.T(locale, "plugin.market_bundle_hooks", map[string]string{"count": strconv.FormatUint(uint64(hooks), 10)}))
	}
	if len(parts) == 0 {
		return i18n.T(locale, "plugin.market_bundle_full", nil)
	}
	return strings.Join(parts, " · ")
}

type agentMarketplaceIndexError struct {
	cause error
}

// Error 实现 [error]，返回底层 Agent 市场索引拉取或解析错误文本。
func (e *agentMarketplaceIndexError) Error() string {
	if e == nil || e.cause == nil {
		return ""
	}
	return e.cause.Error()
}

// Unwrap 返回被包装的底层原始错误以支持 errors.Is / errors.As 判定。
func (e *agentMarketplaceIndexError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}

// resolveAgentItemForInstall 将 Agent 市场源中的某个条目解析为可预审/安装的 [importer.ResolvedSource]。
func (s *Service) resolveAgentItemForInstall(
	ctx context.Context,
	src contracts.MarketSourceConfig,
	listingID string,
) (*ListingWire, *importer.ResolvedSource, error) {
	snap, err := s.fetchAgentMarketplaceSnapshot(ctx, src, false)
	if err != nil {
		return nil, nil, &agentMarketplaceIndexError{cause: err}
	}
	var matched *ListingWire
	for i := range snap.Items {
		if snap.Items[i].ID == listingID || snap.Items[i].AgentSelector == listingID {
			cp := snap.Items[i]
			matched = &cp
			break
		}
	}
	if matched == nil {
		return nil, nil, errListingNotFound
	}

	selector := utility.FirstNonBlank(matched.AgentSelector, listingID)
	stagingRoot := s.resolveStagingRoot()
	fetchOpts := s.importerFetchOptions()

	// 1. 已有明确物化的本地目录（Codex 缓存或本地/Git 市场内的相对路径）
	if matched.AgentPluginSource != "" {
		res, rErr := importer.ResolveSourceWithOptions(
			ctx,
			corev1.ExternalPluginSourceKind_EXTERNAL_PLUGIN_SOURCE_KIND_LOCAL_PATH,
			matched.AgentPluginSource,
			"",
			stagingRoot,
			fetchOpts,
		)
		if rErr != nil {
			return nil, nil, rErr
		}
		res.MarketplaceName = utility.FirstNonBlank(matched.MarketplaceName, src.Name)
		if matched.AgentRevision != "" && res.SourceRevision == "" {
			res.SourceRevision = matched.AgentRevision
		}
		return matched, res, nil
	}

	// 2. 经市场根重新解析（处理 Git/URL 市场中的远端 github / url / git-subdir 条目）
	var impSrcKind corev1.ExternalPluginSourceKind
	var impLocation string
	switch src.Kind {
	case SourceKindAgentMarketplaceLocal:
		if st, sErr := os.Lstat(src.URL); sErr == nil && st.Mode().IsRegular() {
			// 单文件本地 JSON 缓存：先解析该文件直接展开其条目 source
			res, rErr := resolveFromLocalMarketplaceJSONFile(ctx, src.URL, selector, stagingRoot, fetchOpts)
			if rErr != nil {
				return nil, nil, rErr
			}
			return matched, res, nil
		}
		impSrcKind = corev1.ExternalPluginSourceKind_EXTERNAL_PLUGIN_SOURCE_KIND_LOCAL_PATH
		impLocation = src.URL
	case SourceKindAgentMarketplaceGit:
		impSrcKind = corev1.ExternalPluginSourceKind_EXTERNAL_PLUGIN_SOURCE_KIND_LOCAL_PATH
		impLocation = filepath.Join(s.resolveAgentMirrorRoot(), sanitizeIdentifier(src.ID))
	case SourceKindAgentMarketplaceURL:
		impSrcKind = corev1.ExternalPluginSourceKind_EXTERNAL_PLUGIN_SOURCE_KIND_MARKETPLACE_URL
		impLocation = src.URL
	}

	res, rErr := importer.ResolveSourceWithOptions(ctx, impSrcKind, impLocation, selector, stagingRoot, fetchOpts)
	if rErr != nil {
		return nil, nil, rErr
	}
	if res.MarketplaceName == "" {
		res.MarketplaceName = utility.FirstNonBlank(matched.MarketplaceName, src.Name)
	}
	return matched, res, nil
}

// inspectAgentMarketItem 执行 Agent 插件市场条目的完整预审（含组件明细、MCP、环境变量与执行审批判定）。
func (s *Service) inspectAgentMarketItem(
	ctx context.Context,
	src contracts.MarketSourceConfig,
	listingID string,
) (*resolvedInspection, error) {
	listing, resolved, err := s.resolveAgentItemForInstall(ctx, src, listingID)
	if err != nil {
		if errors.Is(err, errListingNotFound) {
			return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
				contracts.ErrNotFound,
				contracts.ReasonMarketArtifactNotFound,
				fmt.Sprintf("market item %q not found in source %q", listingID, src.ID),
				nil,
			))
		}
		// 仅当市场源索引自身拉取失败时才记录源级错误，避免单个第三方子仓库失效连坐整个市场源健康状态。
		var idxErr *agentMarketplaceIndexError
		if errors.As(err, &idxErr) {
			s.recordSourceError(src.ID, idxErr.cause)
		}
		return nil, classifyMarketUpstreamError(ctx, err, fmt.Sprintf("resolve agent plugin %q from %q", listingID, src.ID))
	}
	if resolved.Cleanup != nil {
		defer resolved.Cleanup()
	}

	ins, err := importer.InspectResolvedSource(resolved, s.cfg.PluginsDir, s.cfg.LoadSecrets)
	if err != nil {
		return nil, status.Errorf(codes.FailedPrecondition, "inspect agent plugin %q: %v", listingID, err)
	}
	s.recordSourceSuccess(src.ID, 0)

	installed := s.scanInstalledPlugins()
	suggestedID := ins.SuggestedPluginID
	existingID := ""
	idConflict := false
	if inst, ok := installed.bySourceListing[src.ID+"\x00"+listing.ID]; ok {
		suggestedID = inst.PluginID
		existingID = inst.PluginID
	} else if inst, ok := installed.byExternalKey[ins.ExternalKey]; ok && ins.ExternalKey != "" {
		suggestedID = inst.PluginID
		existingID = inst.PluginID
	} else if installed.existingDirs[suggestedID] {
		idConflict = true
		existingID = suggestedID
	}

	tier := TrustTierT0
	if ins.RequiresExecutionApproval {
		tier = TrustTierT3
	} else if len(ins.McpServers) > 0 {
		tier = TrustTierT1
	}
	verStr := utility.FirstNonBlank(ins.Version, listing.LatestVersion, "0.1.0")
	ecoStr := importer.EcosystemString(ins.Ecosystem)
	if ecoStr == "unspecified" {
		ecoStr = utility.FirstNonBlank(listing.Ecosystem, src.Ecosystem, "claude_code")
	}

	protoIns := &corev1.MarketInspection{
		SourceId:                  src.ID,
		ListingId:                 listing.ID,
		SuggestedPluginId:         suggestedID,
		DisplayName:               utility.FirstNonBlank(ins.DisplayName, listing.DisplayName),
		Section:                   agentMarketplaceSection,
		Kind:                      agentPluginKind,
		Version:                   verStr,
		TrustTier:                 tier,
		VerificationBadge:         normalizeVerificationBadge(src, listing.VerificationBadge),
		SelectedArtifact:          &corev1.MarketArtifactSpec{Target: "any", Format: "agent_plugin_bundle"},
		RequiresExecutionApproval: ins.RequiresExecutionApproval,
		IdConflict:                idConflict,
		ExistingPluginId:          existingID,
		Ecosystem:                 ecoStr,
	}
	for _, c := range ins.BundleComponents {
		protoIns.BundleComponents = append(protoIns.BundleComponents, c.ToProto())
	}
	for _, m := range ins.McpServers {
		protoIns.McpServers = append(protoIns.McpServers, &corev1.ExternalMcpServerPreview{
			Id:              m.ID,
			Name:            m.Name,
			Transport:       m.Transport,
			Command:         m.Command,
			Args:            append([]string(nil), m.Args...),
			Url:             m.URL,
			HasStdioCommand: m.HasStdioCommand,
		})
	}
	for _, e := range ins.EnvRequirements {
		protoIns.EnvRequirements = append(protoIns.EnvRequirements, &corev1.ImportEnvRequirement{
			Name:         e.Name,
			Required:     e.Required,
			DefaultValue: e.DefaultValue,
			IsSet:        e.IsSet,
			ReferencedBy: append([]string(nil), e.ReferencedBy...),
		})
	}
	verWire := &VersionWire{
		Version: verStr,
		Status:  "live",
		Artifacts: []ArtifactWire{{
			Target: "any",
			Format: "agent_plugin_bundle",
		}},
	}
	return &resolvedInspection{
		source:   src,
		listing:  listing,
		version:  verWire,
		artifact: &verWire.Artifacts[0],
		proto:    protoIns,
	}, nil
}

// installAgentMarketItem 将 Claude Code / Codex 插件市场中的完整插件包原子安装至 `~/.verdor/daemon/plugins/<id>/`，
// 完整保留原包目录结构并写入 `.verdor-market.json` 与 `.verdor-import.json` 双锁元数据。
func (s *Service) installAgentMarketItem(
	ctx context.Context,
	src contracts.MarketSourceConfig,
	req *corev1.InstallMarketItemRequest,
) (*InstallResult, error) {
	pluginsDir := strings.TrimSpace(s.cfg.PluginsDir)
	if pluginsDir == "" {
		return nil, status.Error(codes.FailedPrecondition, "global plugins directory is not configured")
	}
	if err := ensurePrivateRealDir(pluginsDir); err != nil {
		return nil, status.Errorf(codes.Internal, "prepare plugins directory: %v", err)
	}

	listing, resolved, err := s.resolveAgentItemForInstall(ctx, src, strings.TrimSpace(req.GetListingId()))
	if err != nil {
		if errors.Is(err, errListingNotFound) {
			return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
				contracts.ErrNotFound,
				contracts.ReasonMarketArtifactNotFound,
				fmt.Sprintf("market item %q not found in source %q", req.GetListingId(), src.ID),
				nil,
			))
		}
		return nil, classifyMarketUpstreamError(ctx, err, fmt.Sprintf("resolve agent plugin %q", req.GetListingId()))
	}
	if resolved.Cleanup != nil {
		defer resolved.Cleanup()
	}

	ins, err := importer.InspectResolvedSource(resolved, pluginsDir, s.cfg.LoadSecrets)
	if err != nil {
		return nil, status.Errorf(codes.FailedPrecondition, "inspect agent plugin %q: %v", req.GetListingId(), err)
	}

	pluginID := strings.TrimSpace(req.GetPluginId())
	if pluginID == "" {
		pluginID = ins.SuggestedPluginID
	}
	if !pluginIDRegex.MatchString(pluginID) || isReservedPluginID(pluginID) {
		return nil, status.Errorf(codes.InvalidArgument, "invalid or reserved plugin_id %q", pluginID)
	}

	// 若同源升级自动允许覆盖；不同源冲突仍强制校验 overwrite_existing。
	overwrite := req.GetOverwriteExisting()
	targetDir := filepath.Join(pluginsDir, pluginID)
	if st, statErr := os.Lstat(targetDir); statErr == nil {
		if isSymlinkOrReparsePoint(targetDir, st) || !st.IsDir() {
			return nil, status.Errorf(codes.FailedPrecondition, "existing plugin path %q is not a regular directory", targetDir)
		}
		sameOrigin := false
		if existingMkt, _ := LoadMarketOrigin(targetDir); existingMkt != nil && existingMkt.SourceID == src.ID && existingMkt.ListingID == listing.ID {
			sameOrigin = true
		}
		if existingImp, _ := importer.LoadImportOrigin(targetDir); existingImp != nil && ins.ExternalKey != "" && existingImp.ExternalKey == ins.ExternalKey {
			sameOrigin = true
		}
		if sameOrigin {
			overwrite = true
		} else if !overwrite {
			return nil, status.Errorf(codes.AlreadyExists, "plugin %q already exists from a different source", pluginID)
		}
	}

	mergedEnv := make(map[string]string)
	if s.cfg.LoadSecrets != nil {
		if existing, lErr := s.cfg.LoadSecrets(pluginID); lErr == nil {
			for k, v := range existing {
				mergedEnv[k] = v
			}
		}
	}
	for k, v := range req.GetEnvValues() {
		key := strings.TrimSpace(k)
		if key != "" && strings.TrimSpace(v) != "" {
			mergedEnv[key] = v
		}
	}

	var validation StagedValidationResult
	finalDir, err := importer.MaterializeAndInstall(importer.InstallOptions{
		Inspection:        ins,
		PluginID:          pluginID,
		PluginsDir:        pluginsDir,
		PluginDataDir:     s.cfg.PluginDataDir,
		EnvValues:         mergedEnv,
		OverwriteExisting: overwrite,
		SaveSecrets:       s.cfg.SaveSecrets,
		ValidateStaged: func(stagedDir string) error {
			if s.cfg.ValidateStaged == nil {
				return nil
			}
			v, vErr := s.cfg.ValidateStaged(stagedDir)
			if vErr != nil {
				return vErr
			}
			validation = v
			return nil
		},
	})
	if err != nil {
		return nil, status.Errorf(codes.FailedPrecondition, "install agent plugin %q: %v", pluginID, err)
	}

	tier := TrustTierT0
	if ins.RequiresExecutionApproval {
		tier = TrustTierT3
	} else if len(ins.McpServers) > 0 {
		tier = TrustTierT1
	}
	verStr := utility.FirstNonBlank(ins.Version, listing.LatestVersion, "0.1.0")
	origin := MarketOriginFile{
		SchemaVersion:    1,
		SourceID:         src.ID,
		ListingID:        listing.ID,
		Section:          agentMarketplaceSection,
		Kind:             agentPluginKind,
		InstalledVersion: verStr,
		ArtifactTarget:   "any",
		TrustTier:        tier,
		InstalledAt:      time.Now().UTC().Format(time.RFC3339),
	}
	if err := WriteMarketOrigin(finalDir, origin); err != nil {
		return nil, status.Errorf(codes.Internal, "write %s: %v", MarketOriginFileName, err)
	}

	ecoStr := importer.EcosystemString(ins.Ecosystem)
	protoIns := &corev1.MarketInspection{
		SourceId:                  src.ID,
		ListingId:                 listing.ID,
		SuggestedPluginId:         pluginID,
		DisplayName:               utility.FirstNonBlank(ins.DisplayName, listing.DisplayName),
		Section:                   agentMarketplaceSection,
		Kind:                      agentPluginKind,
		Version:                   verStr,
		TrustTier:                 tier,
		VerificationBadge:         normalizeVerificationBadge(src, listing.VerificationBadge),
		SelectedArtifact:          &corev1.MarketArtifactSpec{Target: "any", Format: "agent_plugin_bundle"},
		RequiresExecutionApproval: ins.RequiresExecutionApproval,
		Ecosystem:                 ecoStr,
	}
	for _, c := range ins.BundleComponents {
		protoIns.BundleComponents = append(protoIns.BundleComponents, c.ToProto())
	}

	return &InstallResult{
		PluginID:                  pluginID,
		PluginDir:                 finalDir,
		Origin:                    origin,
		Inspection:                protoIns,
		EffectiveTrustTier:        tier,
		RequiresExecutionApproval: ins.RequiresExecutionApproval,
		ManifestHash:              validation.ManifestHash,
		DeclaredPermissions:       validation.DeclaredPermissions,
	}, nil
}

// ==============================
// 私有 Agent 市场辅助工具函数
// ==============================

func (s *Service) resolveAgentMirrorRoot() string {
	if st := strings.TrimSpace(s.cfg.StateDir); st != "" {
		return filepath.Join(st, "agent-marketplaces")
	}
	return filepath.Join(os.TempDir(), "verdor-agent-marketplaces")
}

func resolveLocalCatalogEntryDir(marketplaceRoot string, sourceRaw json.RawMessage) string {
	if strings.TrimSpace(marketplaceRoot) == "" || len(sourceRaw) == 0 {
		return ""
	}
	var relPath string
	if json.Unmarshal(sourceRaw, &relPath) == nil && strings.TrimSpace(relPath) != "" {
		return safeJoinSubdir(marketplaceRoot, relPath)
	}
	var obj struct {
		Source string `json:"source"`
		Path   string `json:"path"`
	}
	if json.Unmarshal(sourceRaw, &obj) == nil && strings.EqualFold(strings.TrimSpace(obj.Source), "local") && strings.TrimSpace(obj.Path) != "" {
		return safeJoinSubdir(marketplaceRoot, obj.Path)
	}
	return ""
}

func safeJoinSubdir(rootDir, rel string) string {
	cleaned := filepath.Clean(strings.TrimSpace(rel))
	if cleaned == "" || filepath.IsAbs(cleaned) || strings.HasPrefix(cleaned, "..") {
		return ""
	}
	abs := filepath.Join(rootDir, cleaned)
	relCheck, err := filepath.Rel(rootDir, abs)
	if err != nil || strings.HasPrefix(relCheck, "..") {
		return ""
	}
	st, err := os.Lstat(abs)
	if err != nil || isSymlinkOrReparsePoint(abs, st) || !st.IsDir() {
		return ""
	}
	return abs
}

func resolveFromLocalMarketplaceJSONFile(
	ctx context.Context,
	jsonPath string,
	selector string,
	stagingRoot string,
	fetchOpts importer.FetchOptions,
) (*importer.ResolvedSource, error) {
	raw, err := os.ReadFile(jsonPath)
	if err != nil {
		return nil, err
	}
	cat, err := importer.ParseMarketplaceBytes(raw, "", corev1.ExternalPluginEcosystem_EXTERNAL_PLUGIN_ECOSYSTEM_UNSPECIFIED)
	if err != nil {
		return nil, err
	}
	// 查找条目并依据其 source（github / url / git-subdir）浅克隆
	var found *importer.MarketplaceEntry
	for i := range cat.Entries {
		if strings.EqualFold(cat.Entries[i].Name, selector) {
			cp := cat.Entries[i]
			found = &cp
			break
		}
	}
	if found == nil {
		return nil, fmt.Errorf("plugin %q not found in local marketplace json %q", selector, jsonPath)
	}
	var srcObj struct {
		Source string `json:"source"`
		Repo   string `json:"repo"`
		URL    string `json:"url"`
		Path   string `json:"path"`
	}
	if uErr := json.Unmarshal(found.SourceRaw, &srcObj); uErr != nil {
		return nil, fmt.Errorf("unsupported source format in local marketplace json for %q: %w", selector, uErr)
	}
	switch strings.ToLower(strings.TrimSpace(srcObj.Source)) {
	case "github":
		repoURL := "https://github.com/" + strings.TrimPrefix(strings.TrimSpace(srcObj.Repo), "/") + ".git"
		res, rErr := importer.ResolveSourceWithOptions(ctx, corev1.ExternalPluginSourceKind_EXTERNAL_PLUGIN_SOURCE_KIND_GIT_REPO, repoURL, "", stagingRoot, fetchOpts)
		if rErr != nil {
			return nil, rErr
		}
		res.MarketplaceName = cat.Name
		res.FallbackEntry = found
		return res, nil
	case "url":
		res, rErr := importer.ResolveSourceWithOptions(ctx, corev1.ExternalPluginSourceKind_EXTERNAL_PLUGIN_SOURCE_KIND_GIT_REPO, strings.TrimSpace(srcObj.URL), "", stagingRoot, fetchOpts)
		if rErr != nil {
			return nil, rErr
		}
		res.MarketplaceName = cat.Name
		res.FallbackEntry = found
		return res, nil
	default:
		return nil, fmt.Errorf("unsupported source kind %q for plugin %q in local marketplace json", srcObj.Source, selector)
	}
}

func (s *Service) runHiddenGit(ctx context.Context, workDir string, args ...string) error {
	runCtx, cancel := context.WithTimeout(ctx, agentGitSyncTimeout)
	defer cancel()
	cmd := utility.NewHiddenCommandContext(runCtx, "git", args...)
	if workDir != "" {
		cmd.Dir = workDir
	}
	cmd.Env = s.gitProcessEnv()
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("git %s: %w (%s)", strings.Join(args, " "), err, strings.TrimSpace(string(out)))
	}
	return nil
}

func readLocalGitHead(dir string) string {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	cmd := utility.NewHiddenCommandContext(ctx, "git", "-C", dir, "rev-parse", "HEAD")
	out, err := cmd.Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}

func pickLatestSubdir(parentDir string) (string, string) {
	entries, err := os.ReadDir(parentDir)
	if err != nil {
		return "", ""
	}
	var dirs []os.DirEntry
	for _, ent := range entries {
		if !ent.IsDir() || strings.HasPrefix(ent.Name(), ".") {
			continue
		}
		dirs = append(dirs, ent)
	}
	if len(dirs) == 0 {
		return "", ""
	}
	sort.Slice(dirs, func(i, j int) bool {
		return dirs[i].Name() > dirs[j].Name()
	})
	for _, d := range dirs {
		if d.Name() != "latest" {
			return filepath.Join(parentDir, d.Name()), d.Name()
		}
	}
	return filepath.Join(parentDir, dirs[0].Name()), dirs[0].Name()
}

func ecosystemProtoFromHint(hint string) corev1.ExternalPluginEcosystem {
	switch strings.ToLower(strings.TrimSpace(hint)) {
	case "codex":
		return corev1.ExternalPluginEcosystem_EXTERNAL_PLUGIN_ECOSYSTEM_CODEX
	case "claude_code":
		return corev1.ExternalPluginEcosystem_EXTERNAL_PLUGIN_ECOSYSTEM_CLAUDE_CODE
	default:
		return corev1.ExternalPluginEcosystem_EXTERNAL_PLUGIN_ECOSYSTEM_UNSPECIFIED
	}
}

func inferSourceEcosystem(src contracts.MarketSourceConfig) string {
	if eco := strings.TrimSpace(src.Ecosystem); eco != "" {
		return eco
	}
	if IsAgentMarketplaceKind(src.Kind) {
		if strings.Contains(strings.ToLower(src.ID), "codex") || strings.Contains(strings.ToLower(src.Name), "codex") {
			return "codex"
		}
		return "claude_code"
	}
	return "verdor"
}

func httpNewGet(ctx context.Context, rawURL, bearerToken string) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "VerdorDaemon-Market/1")
	if strings.TrimSpace(bearerToken) != "" {
		req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(bearerToken))
	}
	return req, nil
}
