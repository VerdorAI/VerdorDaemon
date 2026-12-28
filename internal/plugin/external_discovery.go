package plugin

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/netip"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/plugin/importer"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// 只读外部标准目录插件发现与安全分级常量（design/0087）
// ==============================

const (
	externalRiskSafe = "safe"
	externalRiskExec = "exec"

	externalDiscoveryMaxDepth          = 2
	externalDiscoveryMaxDirs           = 128
	externalDiscoveryTimeout           = 1500 * time.Millisecond
	externalDiscoveryMaxFileBytes      = 256 * 1024
	externalDiscoveryMaxIndexBytes     = 4 * 1024 * 1024
	externalDiscoveryMaxFilesPerPlugin = 256
	externalDiscoveryHashMaxDepth      = 4
)

var (
	externalEnvExprRegex = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}`)
	cgnatPrefix          = netip.MustParsePrefix("100.64.0.0/10")
)

// ==============================
// 内存态 ExternalDiscoveryOverrideStore 兜底实现
// ==============================

// memoryExternalOverrideStore 在未注入 SQLite v36 存储时提供并发安全的内存覆写表（主要用于隔离单元测试）。
type memoryExternalOverrideStore struct {
	mu      sync.RWMutex
	records map[string]*contracts.ExternalDiscoveryOverride
}

func newMemoryExternalOverrideStore() *memoryExternalOverrideStore {
	return &memoryExternalOverrideStore{
		records: make(map[string]*contracts.ExternalDiscoveryOverride),
	}
}

func externalOverrideMapKey(workspaceRoot, originKey string) string {
	return strings.TrimSpace(workspaceRoot) + "\x00" + strings.TrimSpace(originKey)
}

// UpsertExternalDiscoveryOverride 实现 [contracts.ExternalDiscoveryOverrideStore]，在内存中写入或递进修订外部发现覆写记录。
func (m *memoryExternalOverrideStore) UpsertExternalDiscoveryOverride(
	_ context.Context,
	rec *contracts.ExternalDiscoveryOverride,
) (*contracts.ExternalDiscoveryOverride, error) {
	if rec == nil || strings.TrimSpace(rec.OriginKey) == "" {
		return nil, contracts.ErrInvalidArgument
	}
	cp := *rec
	cp.WorkspaceRoot = strings.TrimSpace(cp.WorkspaceRoot)
	cp.OriginKey = strings.TrimSpace(cp.OriginKey)
	cp.CapabilityKind = strings.TrimSpace(cp.CapabilityKind)
	cp.OriginEcosystem = strings.TrimSpace(cp.OriginEcosystem)
	cp.SourceSHA256 = strings.TrimSpace(cp.SourceSHA256)
	if cp.UpdatedUnixMs <= 0 {
		cp.UpdatedUnixMs = time.Now().UnixMilli()
	}

	key := externalOverrideMapKey(cp.WorkspaceRoot, cp.OriginKey)
	m.mu.Lock()
	defer m.mu.Unlock()
	if prev, ok := m.records[key]; ok && prev != nil {
		if cp.DecisionRev <= prev.DecisionRev {
			cp.DecisionRev = prev.DecisionRev + 1
		}
	} else if cp.DecisionRev == 0 {
		cp.DecisionRev = 1
	}
	stored := cp
	m.records[key] = &stored
	out := stored
	return &out, nil
}

// GetExternalDiscoveryOverride 实现 [contracts.ExternalDiscoveryOverrideStore]，按工作区与源键查询内存覆写记录副本。
func (m *memoryExternalOverrideStore) GetExternalDiscoveryOverride(
	_ context.Context,
	workspaceRoot, originKey string,
) (*contracts.ExternalDiscoveryOverride, error) {
	key := externalOverrideMapKey(workspaceRoot, originKey)
	m.mu.RLock()
	defer m.mu.RUnlock()
	rec, ok := m.records[key]
	if !ok || rec == nil {
		return nil, contracts.ErrNotFound
	}
	cp := *rec
	return &cp, nil
}

// ListExternalDiscoveryOverrides 实现 [contracts.ExternalDiscoveryOverrideStore]，返回指定工作区生效的全部有序内存覆写记录。
func (m *memoryExternalOverrideStore) ListExternalDiscoveryOverrides(
	_ context.Context,
	workspaceRoot string,
) ([]*contracts.ExternalDiscoveryOverride, error) {
	ws := strings.TrimSpace(workspaceRoot)
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]*contracts.ExternalDiscoveryOverride, 0, len(m.records))
	for _, rec := range m.records {
		if rec == nil {
			continue
		}
		if ws != "" && rec.WorkspaceRoot != "" && rec.WorkspaceRoot != ws {
			continue
		}
		cp := *rec
		out = append(out, &cp)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].WorkspaceRoot != out[j].WorkspaceRoot {
			return out[i].WorkspaceRoot < out[j].WorkspaceRoot
		}
		return out[i].OriginKey < out[j].OriginKey
	})
	return out, nil
}

// DeleteExternalDiscoveryOverride 实现 [contracts.ExternalDiscoveryOverrideStore]，从内存中删除目标外部发现覆写记录。
func (m *memoryExternalOverrideStore) DeleteExternalDiscoveryOverride(
	_ context.Context,
	workspaceRoot, originKey string,
) error {
	key := externalOverrideMapKey(workspaceRoot, originKey)
	m.mu.Lock()
	delete(m.records, key)
	m.mu.Unlock()
	return nil
}

var _ contracts.ExternalDiscoveryOverrideStore = (*memoryExternalOverrideStore)(nil)

// ==============================
// Broker 导出只读外部发现统计辅助
// ==============================

// ListExternalPluginSummaryStats 统计当前作用域下生效插件数、待审批确认插件数与按优先级去重抑制的重复插件数，
// 供 Stage 1D 应用层汇总 [corev1.MarketplaceLiveMetrics] 消费。
func (b *Broker) ListExternalPluginSummaryStats(
	ctx context.Context,
	workspaceRoot string,
) (activePlugins, pendingApprovals, suppressedDuplicates uint32) {
	pluginsEnabled, all, suppressed := b.discoverWithStats(ctx, workspaceRoot)
	if !pluginsEnabled {
		return 0, 0, 0
	}
	suppressedDuplicates = suppressed
	for _, dp := range all {
		if dp == nil || dp.manifest == nil || dp.loadErr != "" {
			continue
		}
		if dp.readonlyExternal {
			switch dp.discoveryApprovalState {
			case contracts.DiscoveryApprovalActive:
				if dp.trust.Trusted && dp.trust.Enabled {
					activePlugins++
				}
			case contracts.DiscoveryApprovalNeedsApproval:
				pendingApprovals++
			}
			continue
		}
		tripped, _ := b.grpcSup.IsTripped(dp.workspaceRoot, dp.manifest.ID)
		if dp.trust.Trusted && dp.trust.Enabled && !tripped {
			activePlugins++
		} else if !dp.trust.Trusted && dp.source == "workspace" {
			pendingApprovals++
		}
	}
	return activePlugins, pendingApprovals, suppressedDuplicates
}

// ==============================
// 私有外部标准目录只读扫描管线
// ==============================

type externalScanBudget struct {
	deadline time.Time
	dirsUsed int
}

func newExternalScanBudget() *externalScanBudget {
	return &externalScanBudget{
		deadline: time.Now().Add(externalDiscoveryTimeout),
	}
}

func (b *externalScanBudget) allowDir(ctx context.Context) bool {
	if ctx != nil && ctx.Err() != nil {
		return false
	}
	if time.Now().After(b.deadline) {
		return false
	}
	if b.dirsUsed >= externalDiscoveryMaxDirs {
		return false
	}
	b.dirsUsed++
	return true
}

func (b *Broker) loadExternalOverridesMap(ctx context.Context, workspaceRoot string) map[string]*contracts.ExternalDiscoveryOverride {
	store := b.effectiveOverrideStore()
	if store == nil {
		return nil
	}
	list, err := store.ListExternalDiscoveryOverrides(ctx, workspaceRoot)
	if err != nil || len(list) == 0 {
		return nil
	}
	out := make(map[string]*contracts.ExternalDiscoveryOverride, len(list))
	for _, rec := range list {
		if rec == nil || rec.CapabilityKind != contracts.ExternalCapabilityKindPlugin {
			continue
		}
		// 工作区级记录优先覆盖全局级记录。
		if existing, ok := out[rec.OriginKey]; !ok || existing.WorkspaceRoot == "" {
			out[rec.OriginKey] = rec
		}
	}
	return out
}

// scanRawExternalPlugins 按确定性生态顺序（.agents > .claude > .codex > customDirs）扫描所有只读外部标准目录插件。
func (b *Broker) scanRawExternalPlugins(
	ctx context.Context,
	resolved contracts.ResolvedMarketplaceSettings,
) []*discoveredPlugin {
	home := b.resolveExternalDiscoveryHomeDir()
	var out []*discoveredPlugin

	if home != "" && resolved.Agents.Enabled && resolved.Agents.Plugins {
		out = append(out, scanAgentsExternalPlugins(ctx, home)...)
	}
	if home != "" && resolved.ClaudeCode.Enabled && resolved.ClaudeCode.Plugins {
		out = append(out, scanClaudeExternalPlugins(ctx, home)...)
	}
	if resolved.Codex.Enabled && resolved.Codex.Plugins {
		if home != "" {
			out = append(out, scanCodexExternalPlugins(ctx, home)...)
		}
		if codexPetsRoot := b.resolveCodexPetsRootDir(home); codexPetsRoot != "" {
			out = append(out, scanCodexPetExternalPlugins(ctx, codexPetsRoot)...)
		}
	}
	if len(resolved.CustomDiscoveryDirs) > 0 {
		out = append(out, scanCustomExternalPlugins(ctx, resolved.CustomDiscoveryDirs)...)
	}
	return out
}

// resolveCodexPetsRootDir 遵循 design/0058 隔离护栏解析 Codex 图集包的只读发现根目录：
//   - 非生产隔离运行时（VERDOR_HOME != <HomeDir>/.verdor）：严禁越界扫描宿主机真实 ~/.codex/pets/ 或外部 CODEX_HOME，
//     仅允许扫描隔离根 <RootDir>/.codex（或显式位于 <RootDir> 内的 CODEX_HOME）；
//   - 生产默认根或测试显式 SetHomeDir：优先使用合法范围内的 CODEX_HOME，否则回退 <home>/.codex。
func (b *Broker) resolveCodexPetsRootDir(home string) string {
	b.extMu.RLock()
	homeOverride := b.homeDirOverride
	b.extMu.RUnlock()

	envCodex := strings.TrimSpace(os.Getenv("CODEX_HOME"))
	if homeOverride == "" && strings.TrimSpace(b.cfg.HomeDir) == "" && b.cfg.ConfigManager != nil {
		paths := b.cfg.ConfigManager.Paths()
		rootDir := strings.TrimSpace(paths.RootDir)
		hostHome := strings.TrimSpace(paths.HomeDir)
		if rootDir != "" && hostHome != "" &&
			filepath.Clean(rootDir) != filepath.Clean(filepath.Join(hostHome, ".verdor")) {
			if envCodex != "" && filepath.IsAbs(envCodex) && isPathWithinBase(rootDir, envCodex) {
				return filepath.Clean(envCodex)
			}
			return filepath.Join(filepath.Clean(rootDir), ".codex")
		}
	}

	if strings.TrimSpace(home) == "" {
		return ""
	}
	cleanHome := filepath.Clean(home)
	if envCodex != "" && filepath.IsAbs(envCodex) {
		cleanEnv := filepath.Clean(envCodex)
		if (homeOverride == "" && strings.TrimSpace(b.cfg.HomeDir) == "") || isPathWithinBase(cleanHome, cleanEnv) {
			return cleanEnv
		}
	}
	return filepath.Join(cleanHome, ".codex")
}

func isPathWithinBase(baseDir, target string) bool {
	rel, err := filepath.Rel(filepath.Clean(baseDir), filepath.Clean(target))
	return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

func scanCodexPetExternalPlugins(ctx context.Context, codexRoot string) []*discoveredPlugin {
	root, err := openRealDirRoot(codexRoot)
	if err != nil {
		return nil
	}
	defer func() { _ = root.Close() }()

	budget := newExternalScanBudget()
	var out []*discoveredPlugin
	seenSlugs := make(map[string]struct{})

	for _, subName := range []string{"pets", "avatars"} {
		if !budget.allowDir(ctx) {
			break
		}
		subRoot, subErr := openSubdirRootNoSymlink(root, subName)
		if subErr != nil {
			continue
		}
		subAbs := filepath.Join(codexRoot, subName)
		for _, entryName := range readSortedRootSubdirs(subRoot) {
			if !budget.allowDir(ctx) {
				break
			}
			petRoot, pErr := openSubdirRootNoSymlink(subRoot, entryName)
			if pErr != nil {
				continue
			}
			petAbs := filepath.Join(subAbs, entryName)
			dp := inspectCodexPetExternalRoot(ctx, petRoot, petAbs, contracts.OriginEcosystemCodex, "codex-"+subName)
			_ = petRoot.Close()
			if dp == nil {
				continue
			}
			if _, dup := seenSlugs[dp.dedupSlug]; dup {
				continue
			}
			seenSlugs[dp.dedupSlug] = struct{}{}
			out = append(out, dp)
		}
		_ = subRoot.Close()
	}
	return out
}

func inspectCodexPetExternalRoot(
	ctx context.Context,
	root *os.Root,
	absDir string,
	eco string,
	sourceGroup string,
) *discoveredPlugin {
	if ctx != nil && ctx.Err() != nil {
		return nil
	}
	pet, err := importer.InspectCodexPetRoot(root, absDir)
	if err != nil || pet == nil {
		return nil
	}

	slug := sanitizeExternalPluginSlug(pet.ID)
	sourceSHA := importer.ComputeCodexPetSourceSHA256(root, pet)
	if sourceSHA == "" {
		sourceSHA = computeRootSourceSHA256(root)
	}
	viewDoc := importer.SynthesizeCodexPetViewDocument(pet)

	virtualManifest := &Manifest{
		SchemaVersion: 1,
		ID:            slug,
		DisplayName:   pet.DisplayName,
		Version:       pet.Version,
		Description:   pet.Description,
		Runtime:       RuntimeConfig{Kind: "assets"},
		Abilities: AbilitiesConfig{
			Provides: []string{pluginsdk.AbilityUIWindow, pluginsdk.AbilityUISDUI},
		},
		Windows: []PluginWindowBlueprint{{
			WindowKey:        "mascot",
			Preset:           pluginsdk.WindowPresetOverlay,
			Title:            pet.DisplayName,
			AutoOpenOnEnable: false,
			UIMode:           "declarative",
			ViewID:           "mascot",
			ChromeMode:       pluginsdk.WindowChromeFrameless,
			DefaultWidth:     112,
			DefaultHeight:    121,
			MinWidth:         MinOverlayWindowSize,
			MinHeight:        MinOverlayWindowSize,
			MaxWidth:         MaxOverlayWindowSize,
			MaxHeight:        MaxOverlayWindowSize,
			Resizable:        boolPtrCopy(false),
			AlwaysOnTop:      boolPtrCopy(true),
			Transparent:      boolPtrCopy(true),
			ClickThrough:     pluginsdk.WindowClickThroughDynamic,
			SnapToEdge:       true,
			Mobile:           &WindowPlatformFallbackConfig{Mode: "declarative", ViewID: "mascot", LiveCapsuleSync: true},
			Web:              &WindowPlatformFallbackConfig{Mode: "declarative", ViewID: "mascot"},
			Tui:              &WindowPlatformFallbackConfig{Mode: "declarative", ViewID: "mascot"},
		}},
	}
	if ValidateManifest(virtualManifest, false) != nil {
		return nil
	}

	originKey := "plugin:" + eco + ":" + slug
	extKey := slug
	if sourceGroup != "" {
		extKey = slug + "@" + sourceGroup
	}
	return &discoveredPlugin{
		manifest:          virtualManifest,
		manifestHash:      sourceSHA,
		dir:               absDir,
		source:            "global",
		originEcosystem:   eco,
		readonlyExternal:  true,
		originKey:         originKey,
		sourceSHA256:      sourceSHA,
		externalRiskClass: externalRiskSafe,
		externalKey:       extKey,
		dedupSlug:         slug,
		bundleComponents: []importer.BundleComponent{{
			Kind:        "window",
			Name:        "mascot",
			Description: pet.Description,
			RelPath:     pet.SpritesheetFile,
			SupportMode: "native",
		}},
		readmeRelPath:     detectRootReadmeRel(root),
		assetRootRel:      ".",
		allowedAssetFiles: map[string]struct{}{pet.SpritesheetFile: {}},
		synthesizedViews: map[string]*pluginv1.ViewDocument{
			"mascot": viewDoc,
			"main":   viewDoc,
		},
	}
}

// evaluateExternalDiscoveryState 结合全局设置、风险分级、目录指纹与 SQLite 覆写表计算只读外部插件的生效审批与信任状态。
func evaluateExternalDiscoveryState(
	resolved contracts.ResolvedMarketplaceSettings,
	riskClass string,
	currentSHA string,
	override *contracts.ExternalDiscoveryOverride,
) (string, TrustEvaluation) {
	var rev uint64
	if override != nil {
		rev = override.DecisionRev
	}

	// 1. 用户显式在幽篁中停用（fail-closed，不修改原目录）。
	if override != nil && !override.Enabled {
		return contracts.DiscoveryApprovalDisabledByUser, TrustEvaluation{
			Trusted:       true,
			Enabled:       false,
			GrantRevision: rev,
			Reason:        "disabled by user in Verdor",
		}
	}

	approvedMatch := override != nil &&
		override.Approved &&
		strings.TrimSpace(currentSHA) != "" &&
		strings.TrimSpace(override.SourceSHA256) == strings.TrimSpace(currentSHA)

	// 2. exec 风险或全局手动确认策略：必须存在且哈希匹配的显式批准记录。
	if riskClass == externalRiskExec || resolved.DiscoveryTrustMode == contracts.DiscoveryTrustModeManualAll {
		if approvedMatch {
			return contracts.DiscoveryApprovalActive, TrustEvaluation{
				Trusted:       true,
				Enabled:       true,
				GrantRevision: maxUint64(rev, 1),
			}
		}
		hashMismatch := override != nil && override.Approved && strings.TrimSpace(override.SourceSHA256) != strings.TrimSpace(currentSHA)
		reason := "external capability requires explicit approval"
		if hashMismatch {
			reason = "external capability fingerprint changed; re-approval required"
		}
		return contracts.DiscoveryApprovalNeedsApproval, TrustEvaluation{
			Trusted:       false,
			Enabled:       false,
			HashMismatch:  hashMismatch,
			GrantRevision: rev,
			Reason:        reason,
		}
	}

	// 3. 关闭全局自动启用时：未显式批准仅保留发现态。
	if !resolved.AutoUseGlobal {
		if approvedMatch {
			return contracts.DiscoveryApprovalActive, TrustEvaluation{
				Trusted:       true,
				Enabled:       true,
				GrantRevision: maxUint64(rev, 1),
			}
		}
		return contracts.DiscoveryApprovalDiscovered, TrustEvaluation{
			Trusted:       true,
			Enabled:       false,
			GrantRevision: rev,
			Reason:        "auto_use_global is disabled",
		}
	}

	// 4. safe + auto_use_global + safe_auto -> 自动激活。
	return contracts.DiscoveryApprovalActive, TrustEvaluation{
		Trusted:       true,
		Enabled:       true,
		GrantRevision: maxUint64(rev, 1),
	}
}

func scanAgentsExternalPlugins(ctx context.Context, homeDir string) []*discoveredPlugin {
	baseDir := filepath.Join(homeDir, ".agents", "plugins")
	root, err := openRealDirRoot(baseDir)
	if err != nil {
		return nil
	}
	defer func() { _ = root.Close() }()

	budget := newExternalScanBudget()
	return walkShallowPluginContainer(ctx, budget, root, baseDir, contracts.OriginEcosystemAgents, 1, nil)
}

func scanClaudeExternalPlugins(ctx context.Context, homeDir string) []*discoveredPlugin {
	baseDir := filepath.Join(homeDir, ".claude", "plugins")
	root, err := openRealDirRoot(baseDir)
	if err != nil {
		return nil
	}
	defer func() { _ = root.Close() }()

	budget := newExternalScanBudget()
	var out []*discoveredPlugin
	seenDirs := make(map[string]struct{})
	seenSlugs := make(map[string]struct{})

	// 1. 解析 ~/.claude/plugins/installed_plugins.json 中记录的已缓存插件（严格 os.OpenRoot 禁软链）。
	if raw, rErr := readRootRegularFile(root, "installed_plugins.json", externalDiscoveryMaxIndexBytes); rErr == nil && len(raw) > 0 {
		var doc struct {
			Plugins map[string][]struct {
				InstallPath string `json:"installPath"`
				Version     string `json:"version"`
			} `json:"plugins"`
		}
		if json.Unmarshal(raw, &doc) == nil && len(doc.Plugins) > 0 {
			keys := make([]string, 0, len(doc.Plugins))
			for k := range doc.Plugins {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			for _, extKey := range keys {
				if !budget.allowDir(ctx) {
					break
				}
				installs := doc.Plugins[extKey]
				if len(installs) == 0 {
					continue
				}
				entry := installs[0]
				installPath := strings.TrimSpace(entry.InstallPath)
				if installPath == "" || !filepath.IsAbs(installPath) {
					continue
				}
				cleanPath := filepath.Clean(installPath)
				if _, dup := seenDirs[cleanPath]; dup {
					continue
				}
				plugRoot, oErr := openRealDirRoot(cleanPath)
				if oErr != nil {
					continue
				}
				dp := inspectExternalPluginRoot(ctx, plugRoot, cleanPath, contracts.OriginEcosystemClaudeCode, extKey, strings.TrimSpace(entry.Version))
				_ = plugRoot.Close()
				if dp == nil {
					continue
				}
				seenDirs[cleanPath] = struct{}{}
				if _, dupSlug := seenSlugs[dp.dedupSlug]; !dupSlug {
					seenSlugs[dp.dedupSlug] = struct{}{}
					out = append(out, dp)
				}
			}
		}
	}

	// 2. 补充扫描 ~/.claude/plugins/ 下直接存放的插件子目录（跳过 marketplaces 与 cache 容器）。
	skipDirect := map[string]struct{}{
		"marketplaces": {},
		"cache":        {},
	}
	directPlugins := walkShallowPluginContainer(ctx, budget, root, baseDir, contracts.OriginEcosystemClaudeCode, 1, skipDirect)
	for _, dp := range directPlugins {
		cleanDir := filepath.Clean(dp.dir)
		if _, dup := seenDirs[cleanDir]; dup {
			continue
		}
		if _, dupSlug := seenSlugs[dp.dedupSlug]; dupSlug {
			continue
		}
		seenDirs[cleanDir] = struct{}{}
		seenSlugs[dp.dedupSlug] = struct{}{}
		out = append(out, dp)
	}
	return out
}

func scanCodexExternalPlugins(ctx context.Context, homeDir string) []*discoveredPlugin {
	baseDir := filepath.Join(homeDir, ".codex", "plugins", "cache")
	root, err := openRealDirRoot(baseDir)
	if err != nil {
		return nil
	}
	defer func() { _ = root.Close() }()

	budget := newExternalScanBudget()
	entries := readSortedRootSubdirs(root)
	var out []*discoveredPlugin
	seenSlugs := make(map[string]struct{})

	emit := func(dp *discoveredPlugin) {
		if dp == nil {
			return
		}
		if _, dup := seenSlugs[dp.dedupSlug]; dup {
			return
		}
		seenSlugs[dp.dedupSlug] = struct{}{}
		out = append(out, dp)
	}

	for _, name1 := range entries {
		if !budget.allowDir(ctx) {
			break
		}
		sub1Root, err := openSubdirRootNoSymlink(root, name1)
		if err != nil {
			continue
		}
		sub1Abs := filepath.Join(baseDir, name1)
		if isExternalPluginRoot(sub1Root) {
			emit(inspectExternalPluginRoot(ctx, sub1Root, sub1Abs, contracts.OriginEcosystemCodex, name1, ""))
			_ = sub1Root.Close()
			continue
		}

		// 标准 Codex 缓存布局：<marketplace>/<plugin>/<version>/（或两层 <marketplace>/<plugin>/）。
		entries2 := readSortedRootSubdirs(sub1Root)
		for _, name2 := range entries2 {
			if !budget.allowDir(ctx) {
				break
			}
			sub2Root, err2 := openSubdirRootNoSymlink(sub1Root, name2)
			if err2 != nil {
				continue
			}
			sub2Abs := filepath.Join(sub1Abs, name2)
			extKey := name2 + "@" + name1
			if isExternalPluginRoot(sub2Root) {
				emit(inspectExternalPluginRoot(ctx, sub2Root, sub2Abs, contracts.OriginEcosystemCodex, extKey, ""))
				_ = sub2Root.Close()
				continue
			}

			verName := pickLatestRootSubdir(sub2Root)
			if verName != "" && budget.allowDir(ctx) {
				if verRoot, vErr := openSubdirRootNoSymlink(sub2Root, verName); vErr == nil {
					if isExternalPluginRoot(verRoot) {
						verAbs := filepath.Join(sub2Abs, verName)
						emit(inspectExternalPluginRoot(ctx, verRoot, verAbs, contracts.OriginEcosystemCodex, extKey, verName))
					}
					_ = verRoot.Close()
				}
			}
			_ = sub2Root.Close()
		}
		_ = sub1Root.Close()
	}
	return out
}

func scanCustomExternalPlugins(ctx context.Context, customDirs []string) []*discoveredPlugin {
	var out []*discoveredPlugin
	for _, rawDir := range customDirs {
		dir := strings.TrimSpace(rawDir)
		if dir == "" {
			continue
		}
		cleanDir := filepath.Clean(dir)
		root, err := openRealDirRoot(cleanDir)
		if err != nil {
			continue
		}
		budget := newExternalScanBudget()

		// 深度 0：自定义目录本身包含显式插件清单或 Codex 精灵图集包（pet.json + spritesheet.{webp,png}）。
		if hasExplicitExternalPluginManifest(root) {
			if dp := inspectExternalPluginRoot(ctx, root, cleanDir, contracts.OriginEcosystemCustom, "", ""); dp != nil {
				out = append(out, dp)
			}
			_ = root.Close()
			continue
		}
		if rootHasRegularFile(root, "pet.json") {
			if dp := inspectCodexPetExternalRoot(ctx, root, cleanDir, contracts.OriginEcosystemCustom, "custom-pets"); dp != nil {
				out = append(out, dp)
				_ = root.Close()
				continue
			}
		}

		// 深度 1..2：扫描子目录（跳过纯 skills/ 容器避免把自定义技能根目录误判为插件）。
		out = append(out, walkCustomPluginContainer(ctx, budget, root, cleanDir)...)
		_ = root.Close()
	}
	return out
}

func walkCustomPluginContainer(
	ctx context.Context,
	budget *externalScanBudget,
	root *os.Root,
	rootAbs string,
) []*discoveredPlugin {
	var out []*discoveredPlugin
	entries1 := readSortedRootSubdirs(root)
	for _, name1 := range entries1 {
		if !budget.allowDir(ctx) {
			break
		}
		sub1Root, err := openSubdirRootNoSymlink(root, name1)
		if err != nil {
			continue
		}
		sub1Abs := filepath.Join(rootAbs, name1)
		lower1 := strings.ToLower(name1)
		if lower1 == "skills" && !hasExplicitExternalPluginManifest(sub1Root) {
			_ = sub1Root.Close()
			continue
		}
		if lower1 != "plugins" && isExternalPluginRoot(sub1Root) {
			if dp := inspectExternalPluginRoot(ctx, sub1Root, sub1Abs, contracts.OriginEcosystemCustom, "", ""); dp != nil {
				out = append(out, dp)
			}
			_ = sub1Root.Close()
			continue
		}
		// 深度 2：深入 <customDir>/plugins/<slug> 或 <customDir>/<group>/<slug>。
		entries2 := readSortedRootSubdirs(sub1Root)
		for _, name2 := range entries2 {
			if !budget.allowDir(ctx) {
				break
			}
			sub2Root, err2 := openSubdirRootNoSymlink(sub1Root, name2)
			if err2 != nil {
				continue
			}
			sub2Abs := filepath.Join(sub1Abs, name2)
			if strings.EqualFold(name2, "skills") && !hasExplicitExternalPluginManifest(sub2Root) {
				_ = sub2Root.Close()
				continue
			}
			if isExternalPluginRoot(sub2Root) {
				if dp := inspectExternalPluginRoot(ctx, sub2Root, sub2Abs, contracts.OriginEcosystemCustom, "", ""); dp != nil {
					out = append(out, dp)
				}
			}
			_ = sub2Root.Close()
		}
		_ = sub1Root.Close()
	}
	return out
}

func walkShallowPluginContainer(
	ctx context.Context,
	budget *externalScanBudget,
	root *os.Root,
	rootAbs string,
	eco string,
	depth int,
	skipNames map[string]struct{},
) []*discoveredPlugin {
	if depth > externalDiscoveryMaxDepth {
		return nil
	}
	var out []*discoveredPlugin
	entries := readSortedRootSubdirs(root)
	for _, name := range entries {
		if _, skip := skipNames[strings.ToLower(name)]; skip {
			continue
		}
		if !budget.allowDir(ctx) {
			break
		}
		subRoot, err := openSubdirRootNoSymlink(root, name)
		if err != nil {
			continue
		}
		subAbs := filepath.Join(rootAbs, name)
		if isExternalPluginRoot(subRoot) {
			if dp := inspectExternalPluginRoot(ctx, subRoot, subAbs, eco, "", ""); dp != nil {
				out = append(out, dp)
			}
			_ = subRoot.Close()
			continue
		}
		if depth < externalDiscoveryMaxDepth {
			out = append(out, walkShallowPluginContainer(ctx, budget, subRoot, subAbs, eco, depth+1, nil)...)
		}
		_ = subRoot.Close()
	}
	return out
}

// ==============================
// 单个外部插件根目录只读解析、指纹计算与风险分级
// ==============================

type rawExternalPluginManifest struct {
	ID          string          `json:"id"`
	Name        string          `json:"name"`
	DisplayName string          `json:"displayName"`
	Version     string          `json:"version"`
	Description string          `json:"description"`
	Skills      json.RawMessage `json:"skills"`
	SkillDirs   []string        `json:"skillDirs"`
	Commands    json.RawMessage `json:"commands"`
	Agents      json.RawMessage `json:"agents"`
	McpServers  json.RawMessage `json:"mcpServers"`
	Hooks       json.RawMessage `json:"hooks"`
	Permissions []string        `json:"permissions"`
	Interface   *struct {
		DisplayName      string `json:"displayName"`
		ShortDescription string `json:"shortDescription"`
	} `json:"interface"`
}

func inspectExternalPluginRoot(
	ctx context.Context,
	root *os.Root,
	absDir string,
	eco string,
	extKeyHint string,
	verHint string,
) *discoveredPlugin {
	if ctx != nil && ctx.Err() != nil {
		return nil
	}

	var parsed rawExternalPluginManifest
	hasManifest := false
	for _, rel := range []string{
		".codex-plugin/plugin.json",
		".claude-plugin/plugin.json",
		"plugin.json",
		"manifest.json",
	} {
		raw, err := readRootRegularFile(root, rel, externalDiscoveryMaxFileBytes)
		if err != nil {
			continue
		}
		if json.Unmarshal(raw, &parsed) == nil {
			hasManifest = true
			break
		}
	}

	rawName := utility.FirstNonBlank(parsed.Name, parsed.ID)
	if rawName == "" && extKeyHint != "" {
		if idx := strings.IndexByte(extKeyHint, '@'); idx > 0 {
			rawName = strings.TrimSpace(extKeyHint[:idx])
		} else {
			rawName = strings.TrimSpace(extKeyHint)
		}
	}
	if rawName == "" {
		rawName = filepath.Base(absDir)
	}
	slug := sanitizeExternalPluginSlug(rawName)
	displayName := utility.FirstNonBlank(parsed.DisplayName)
	if displayName == "" && parsed.Interface != nil {
		displayName = strings.TrimSpace(parsed.Interface.DisplayName)
	}
	displayName = utility.FirstNonBlank(displayName, rawName, slug)

	version := strings.TrimSpace(parsed.Version)
	if version == "" || strings.EqualFold(version, "unknown") {
		version = strings.TrimSpace(verHint)
	}
	if version == "" || strings.EqualFold(version, "unknown") || version == "latest" {
		version = "0.1.0"
	}

	desc := strings.TrimSpace(parsed.Description)
	if desc == "" && parsed.Interface != nil {
		desc = strings.TrimSpace(parsed.Interface.ShortDescription)
	}

	// 1. 探测 skills/ 相对目录并构建组件列表
	skillRelCandidates := parseExternalStringOrSlice(parsed.Skills)
	if len(parsed.SkillDirs) > 0 {
		skillRelCandidates = append(skillRelCandidates, parsed.SkillDirs...)
	}
	if len(skillRelCandidates) == 0 {
		skillRelCandidates = []string{"skills"}
	}
	validSkillDirs, skillComponents, skillHasScripts := scanRootSkills(root, skillRelCandidates)

	// 2. 探测 commands/ 与 agents/
	cmdRelCandidates := parseExternalStringOrSlice(parsed.Commands)
	if len(cmdRelCandidates) == 0 {
		cmdRelCandidates = []string{"commands"}
	}
	cmdComponents := scanRootMarkdownComponents(root, cmdRelCandidates, "command", "native_only")

	agentRelCandidates := parseExternalStringOrSlice(parsed.Agents)
	if len(agentRelCandidates) == 0 {
		agentRelCandidates = []string{"agents"}
	}
	agentComponents := scanRootMarkdownComponents(root, agentRelCandidates, "agent", "native_only")

	// 3. 探测 native hooks（只读模式下绝不执行，仅记录风险并标注 has_native_hooks）
	hasNativeHooks := isExternalNonEmptyJSON(parsed.Hooks) || rootHasRegularFile(root, "hooks/hooks.json") || rootDirHasFiles(root, "hooks")

	// 4. 探测 scripts/
	hasScripts := skillHasScripts || rootHasSubdir(root, "scripts")

	// 5. 解析只读 MCP 配置（.mcp.json + manifest.mcpServers）并评估 MCP 风险
	mcpConfigs, mcpComponents, mcpHasStdio, mcpHasUnsafeRemote, mcpHasEnvRefs := parseRootExternalMCPServers(root, absDir, slug, parsed.McpServers)

	// 6. 检查敏感权限声明
	hasSensitivePerm := false
	for _, perm := range parsed.Permissions {
		if IsSensitivePermission(perm) {
			hasSensitivePerm = true
			break
		}
	}

	if !hasManifest && len(skillComponents) == 0 && len(cmdComponents) == 0 && len(agentComponents) == 0 && len(mcpConfigs) == 0 && !hasNativeHooks {
		if rootHasRegularFile(root, "pet.json") {
			return inspectCodexPetExternalRoot(ctx, root, absDir, eco, "")
		}
		return nil
	}

	var components []importer.BundleComponent
	components = append(components, skillComponents...)
	components = append(components, cmdComponents...)
	components = append(components, agentComponents...)
	components = append(components, mcpComponents...)
	if hasNativeHooks {
		components = append(components, importer.BundleComponent{
			Kind:        "hook",
			Name:        "hooks",
			RelPath:     "hooks/hooks.json",
			SupportMode: "unsupported",
		})
	}

	riskClass := externalRiskSafe
	if mcpHasStdio || hasScripts || hasNativeHooks || mcpHasUnsafeRemote || hasSensitivePerm || mcpHasEnvRefs {
		riskClass = externalRiskExec
	}

	sourceSHA := computeRootSourceSHA256(root)
	readmeRel := detectRootReadmeRel(root)
	originKey := "plugin:" + eco + ":" + slug
	extKey := strings.TrimSpace(extKeyHint)
	if extKey == "" {
		extKey = rawName
	}

	virtualManifest := &Manifest{
		SchemaVersion: 1,
		ID:            slug,
		DisplayName:   displayName,
		Version:       version,
		Description:   desc,
		Runtime:       RuntimeConfig{Kind: "assets"},
		SkillDirs:     validSkillDirs,
		McpServers:    mcpConfigs,
		Permissions:   append([]string(nil), parsed.Permissions...),
	}

	return &discoveredPlugin{
		manifest:          virtualManifest,
		manifestHash:      sourceSHA,
		dir:               absDir,
		source:            "global",
		originEcosystem:   eco,
		readonlyExternal:  true,
		originKey:         originKey,
		sourceSHA256:      sourceSHA,
		hasNativeHooks:    hasNativeHooks,
		externalRiskClass: riskClass,
		externalKey:       extKey,
		dedupSlug:         slug,
		bundleComponents:  components,
		readmeRelPath:     readmeRel,
	}
}

func scanRootSkills(root *os.Root, relDirs []string) (validDirs []string, comps []importer.BundleComponent, hasScripts bool) {
	seenDirs := make(map[string]struct{})
	seenSkills := make(map[string]struct{})
	for _, rawRel := range relDirs {
		cleanRel, ok := cleanSafeRelPath(rawRel)
		if !ok {
			continue
		}
		if _, dup := seenDirs[cleanRel]; dup {
			continue
		}
		subRoot, err := openSubdirRootNoSymlink(root, cleanRel)
		if err != nil {
			continue
		}
		dirHasSkill := false
		for _, skillName := range readSortedRootSubdirs(subRoot) {
			if _, dup := seenSkills[skillName]; dup {
				continue
			}
			skillSub, sErr := openSubdirRootNoSymlink(subRoot, skillName)
			if sErr != nil {
				continue
			}
			if rawDoc, rErr := readRootRegularFile(skillSub, "SKILL.md", externalDiscoveryMaxFileBytes); rErr == nil {
				seenSkills[skillName] = struct{}{}
				dirHasSkill = true
				if rootHasSubdir(skillSub, "scripts") {
					hasScripts = true
				}
				comps = append(comps, importer.BundleComponent{
					Kind:        "skill",
					Name:        skillName,
					Description: extractSimpleMarkdownDesc(string(rawDoc)),
					RelPath:     path.Join(cleanRel, skillName, "SKILL.md"),
					SupportMode: "native",
				})
			}
			_ = skillSub.Close()
		}
		_ = subRoot.Close()
		if dirHasSkill {
			seenDirs[cleanRel] = struct{}{}
			validDirs = append(validDirs, cleanRel)
		}
	}
	return validDirs, comps, hasScripts
}

func scanRootMarkdownComponents(root *os.Root, relDirs []string, kind, supportMode string) []importer.BundleComponent {
	var comps []importer.BundleComponent
	seen := make(map[string]struct{})
	for _, rawRel := range relDirs {
		cleanRel, ok := cleanSafeRelPath(rawRel)
		if !ok {
			continue
		}
		subRoot, err := openSubdirRootNoSymlink(root, cleanRel)
		if err != nil {
			continue
		}
		f, oErr := subRoot.Open(".")
		if oErr != nil {
			_ = subRoot.Close()
			continue
		}
		entries, _ := f.ReadDir(-1)
		_ = f.Close()
		sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })
		for _, ent := range entries {
			name := ent.Name()
			if ent.IsDir() || strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_") ||
				strings.HasSuffix(name, ".tmpl") || !strings.HasSuffix(strings.ToLower(name), ".md") {
				continue
			}
			raw, rErr := readRootRegularFile(subRoot, name, externalDiscoveryMaxFileBytes)
			if rErr != nil {
				continue
			}
			base := strings.TrimSuffix(name, path.Ext(name))
			if _, dup := seen[base]; dup {
				continue
			}
			seen[base] = struct{}{}
			comps = append(comps, importer.BundleComponent{
				Kind:        kind,
				Name:        base,
				Description: extractSimpleMarkdownDesc(string(raw)),
				RelPath:     path.Join(cleanRel, name),
				SupportMode: supportMode,
			})
		}
		_ = subRoot.Close()
	}
	return comps
}

func parseRootExternalMCPServers(
	root *os.Root,
	absDir string,
	pluginSlug string,
	inlineRaw json.RawMessage,
) (configs []PluginMcpServerConfig, comps []importer.BundleComponent, hasStdio, hasUnsafeRemote, hasEnvRefs bool) {
	var rawPayloads []json.RawMessage
	if raw, err := readRootRegularFile(root, ".mcp.json", externalDiscoveryMaxFileBytes); err == nil && len(raw) > 0 {
		rawPayloads = append(rawPayloads, raw)
	}
	trimmed := bytes.TrimSpace(inlineRaw)
	if len(trimmed) > 0 && string(trimmed) != "null" {
		switch trimmed[0] {
		case '"':
			var relPath string
			if json.Unmarshal(trimmed, &relPath) == nil {
				if cleanRel, ok := cleanSafeRelPath(relPath); ok && cleanRel != ".mcp.json" {
					if raw, err := readRootRegularFile(root, cleanRel, externalDiscoveryMaxFileBytes); err == nil && len(raw) > 0 {
						rawPayloads = append(rawPayloads, raw)
					}
				}
			}
		case '{':
			rawPayloads = append(rawPayloads, trimmed)
		case '[':
			// 兼容 Verdor manifest.json 的 []PluginMcpServerConfig 数组格式。
			var arr []PluginMcpServerConfig
			if json.Unmarshal(trimmed, &arr) == nil {
				for _, srv := range arr {
					norm, ok, isStdio, isUnsafe, envRef := normalizeExternalMcpEntry(absDir, pluginSlug, srv.Name, srv)
					if !ok {
						continue
					}
					if isStdio {
						hasStdio = true
					}
					if isUnsafe {
						hasUnsafeRemote = true
					}
					if envRef {
						hasEnvRefs = true
					}
					configs = append(configs, norm)
					comps = append(comps, externalMcpBundleComponent(norm))
				}
			}
		}
	}

	seen := make(map[string]struct{})
	for _, payload := range rawPayloads {
		var top map[string]json.RawMessage
		if json.Unmarshal(payload, &top) != nil {
			continue
		}
		srvMap := top
		if wrapped, ok := top["mcpServers"]; ok {
			var inner map[string]json.RawMessage
			if json.Unmarshal(wrapped, &inner) == nil {
				srvMap = inner
			}
		}
		names := make([]string, 0, len(srvMap))
		for k := range srvMap {
			if strings.HasPrefix(k, "$") {
				continue
			}
			names = append(names, k)
		}
		sort.Strings(names)
		for _, name := range names {
			if _, dup := seen[name]; dup {
				continue
			}
			var entry struct {
				Type              string            `json:"type"`
				Transport         string            `json:"transport"`
				Command           string            `json:"command"`
				Args              []string          `json:"args"`
				Cwd               string            `json:"cwd"`
				URL               string            `json:"url"`
				Headers           map[string]string `json:"headers"`
				Env               map[string]string `json:"env"`
				EnvVars           []string          `json:"env_vars"`
				StartupTimeoutSec int               `json:"startup_timeout_sec"`
				ToolTimeoutSec    int               `json:"tool_timeout_sec"`
			}
			if json.Unmarshal(srvMap[name], &entry) != nil {
				continue
			}
			transport := strings.ToLower(strings.TrimSpace(utility.FirstNonBlank(entry.Type, entry.Transport)))
			if transport == "" {
				if strings.TrimSpace(entry.URL) != "" {
					transport = "http"
				} else if strings.TrimSpace(entry.Command) != "" {
					transport = "stdio"
				}
			}
			if transport == "streamable_http" || transport == "streamable-http" {
				transport = "http"
			}
			srv := PluginMcpServerConfig{
				Name:              name,
				Transport:         transport,
				Command:           strings.TrimSpace(entry.Command),
				Args:              entry.Args,
				Cwd:               strings.TrimSpace(entry.Cwd),
				URL:               strings.TrimSpace(entry.URL),
				Headers:           entry.Headers,
				Env:               entry.Env,
				StartupTimeoutSec: entry.StartupTimeoutSec,
				ToolTimeoutSec:    entry.ToolTimeoutSec,
			}
			norm, ok, isStdio, isUnsafe, envRef := normalizeExternalMcpEntry(absDir, pluginSlug, name, srv)
			if !ok {
				continue
			}
			if len(entry.EnvVars) > 0 {
				envRef = true
			}
			seen[name] = struct{}{}
			if isStdio {
				hasStdio = true
			}
			if isUnsafe {
				hasUnsafeRemote = true
			}
			if envRef {
				hasEnvRefs = true
			}
			configs = append(configs, norm)
			comps = append(comps, externalMcpBundleComponent(norm))
		}
	}
	return configs, comps, hasStdio, hasUnsafeRemote, hasEnvRefs
}

func normalizeExternalMcpEntry(
	absDir string,
	pluginSlug string,
	origName string,
	srv PluginMcpServerConfig,
) (out PluginMcpServerConfig, ok, isStdio, isUnsafeRemote, hasEnvRefs bool) {
	transport := strings.ToLower(strings.TrimSpace(srv.Transport))
	if transport != "stdio" && transport != "http" && transport != "sse" {
		return PluginMcpServerConfig{}, false, false, false, false
	}
	name := utility.FirstNonBlank(origName, srv.Name, srv.ID)
	if name == "" {
		return PluginMcpServerConfig{}, false, false, false, false
	}

	checkEnv := func(s string) {
		for _, m := range externalEnvExprRegex.FindAllStringSubmatch(s, -1) {
			if len(m) < 2 {
				continue
			}
			v := m[1]
			if v == "CLAUDE_PLUGIN_ROOT" || v == "CODEX_PLUGIN_ROOT" {
				continue
			}
			hasEnvRefs = true
		}
	}
	subRoot := func(s string) string {
		s = strings.ReplaceAll(s, "${CLAUDE_PLUGIN_ROOT}", absDir)
		s = strings.ReplaceAll(s, "${CODEX_PLUGIN_ROOT}", absDir)
		return s
	}

	checkEnv(srv.Command)
	checkEnv(srv.URL)
	checkEnv(srv.Cwd)
	for _, a := range srv.Args {
		checkEnv(a)
	}
	for _, v := range srv.Headers {
		checkEnv(v)
	}
	for _, v := range srv.Env {
		checkEnv(v)
	}

	out = PluginMcpServerConfig{
		ID:                buildExternalMcpServerID(pluginSlug, name),
		Name:              name,
		Transport:         transport,
		Command:           subRoot(strings.TrimSpace(srv.Command)),
		Cwd:               subRoot(strings.TrimSpace(srv.Cwd)),
		URL:               strings.TrimSpace(srv.URL),
		StartupTimeoutSec: srv.StartupTimeoutSec,
		ToolTimeoutSec:    srv.ToolTimeoutSec,
	}
	for _, a := range srv.Args {
		out.Args = append(out.Args, subRoot(a))
	}
	if len(srv.Headers) > 0 {
		out.Headers = make(map[string]string, len(srv.Headers))
		for k, v := range srv.Headers {
			out.Headers[k] = v
		}
	}
	if len(srv.Env) > 0 {
		out.Env = make(map[string]string, len(srv.Env))
		for k, v := range srv.Env {
			out.Env[k] = subRoot(v)
		}
	}

	if transport == "stdio" {
		isStdio = true
	} else if isUnsafeOrPrivateRemoteURL(out.URL) {
		isUnsafeRemote = true
	}
	return out, true, isStdio, isUnsafeRemote, hasEnvRefs
}

func externalMcpBundleComponent(srv PluginMcpServerConfig) importer.BundleComponent {
	desc := srv.URL
	if srv.Transport == "stdio" {
		desc = strings.TrimSpace(srv.Command + " " + strings.Join(srv.Args, " "))
	}
	return importer.BundleComponent{
		Kind:        "mcp",
		Name:        srv.Name,
		Description: desc,
		RelPath:     ".mcp.json",
		SupportMode: "bridged",
	}
}

func isUnsafeOrPrivateRemoteURL(raw string) bool {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u == nil {
		return true
	}
	if !strings.EqualFold(u.Scheme, "https") {
		return true
	}
	host := strings.ToLower(strings.TrimSpace(u.Hostname()))
	if host == "" || host == "localhost" ||
		strings.HasSuffix(host, ".localhost") ||
		strings.HasSuffix(host, ".local") ||
		strings.HasSuffix(host, ".internal") {
		return true
	}
	if addr, err := netip.ParseAddr(host); err == nil {
		addr = addr.Unmap()
		if addr.IsLoopback() || addr.IsPrivate() || addr.IsLinkLocalUnicast() ||
			addr.IsLinkLocalMulticast() || addr.IsUnspecified() || addr.IsMulticast() ||
			cgnatPrefix.Contains(addr) {
			return true
		}
	}
	return false
}

// computeRootSourceSHA256 对插件根目录下所有常规非软链文件的排序相对路径、文件大小与受限内容计算确定性 SHA-256 指纹。
func computeRootSourceSHA256(root *os.Root) string {
	var files []string
	collectRootFiles(root, "", 0, &files)
	sort.Strings(files)

	h := sha256.New()
	for _, rel := range files {
		info, err := root.Lstat(rel)
		if err != nil || info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
			continue
		}
		h.Write([]byte(rel))
		h.Write([]byte{0})
		h.Write([]byte(strconv.FormatInt(info.Size(), 10)))
		h.Write([]byte{0})
		if raw, rErr := readRootRegularFile(root, rel, externalDiscoveryMaxFileBytes); rErr == nil {
			h.Write(raw)
		}
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))
}

func collectRootFiles(root *os.Root, relPrefix string, depth int, acc *[]string) {
	if depth > externalDiscoveryHashMaxDepth || len(*acc) >= externalDiscoveryMaxFilesPerPlugin {
		return
	}
	openPath := "."
	if relPrefix != "" {
		openPath = relPrefix
	}
	f, err := root.Open(openPath)
	if err != nil {
		return
	}
	entries, err := f.ReadDir(-1)
	_ = f.Close()
	if err != nil {
		return
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })
	for _, ent := range entries {
		if len(*acc) >= externalDiscoveryMaxFilesPerPlugin {
			return
		}
		name := ent.Name()
		if shouldSkipDiscoveryDirName(name) {
			continue
		}
		rel := name
		if relPrefix != "" {
			rel = path.Join(relPrefix, name)
		}
		info, lErr := root.Lstat(rel)
		if lErr != nil || info.Mode()&os.ModeSymlink != 0 {
			continue
		}
		if info.IsDir() {
			collectRootFiles(root, rel, depth+1, acc)
			continue
		}
		if info.Mode().IsRegular() {
			*acc = append(*acc, rel)
		}
	}
}

// ==============================
// 私有 os.Root 安全文件辅助与标识符归一化
// ==============================

func openRealDirRoot(absDir string) (*os.Root, error) {
	clean := strings.TrimSpace(absDir)
	if clean == "" {
		return nil, os.ErrNotExist
	}
	info, err := os.Lstat(clean)
	if err != nil {
		return nil, err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return nil, errors.New("not a regular non-symlink directory")
	}
	return os.OpenRoot(clean)
}

func openSubdirRootNoSymlink(parent *os.Root, rel string) (*os.Root, error) {
	info, err := parent.Lstat(rel)
	if err != nil {
		return nil, err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return nil, errors.New("subdir is symlink or not directory")
	}
	return parent.OpenRoot(rel)
}

func readSortedRootSubdirs(root *os.Root) []string {
	f, err := root.Open(".")
	if err != nil {
		return nil
	}
	entries, err := f.ReadDir(-1)
	_ = f.Close()
	if err != nil {
		return nil
	}
	out := make([]string, 0, len(entries))
	for _, ent := range entries {
		name := ent.Name()
		if strings.HasPrefix(name, ".") || shouldSkipDiscoveryDirName(name) {
			continue
		}
		info, lErr := root.Lstat(name)
		if lErr != nil || info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
			continue
		}
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

func pickLatestRootSubdir(root *os.Root) string {
	dirs := readSortedRootSubdirs(root)
	if len(dirs) == 0 {
		return ""
	}
	sort.Slice(dirs, func(i, j int) bool { return dirs[i] > dirs[j] })
	for _, d := range dirs {
		if d != "latest" {
			return d
		}
	}
	return dirs[0]
}

func readRootRegularFile(root *os.Root, rel string, limit int64) ([]byte, error) {
	info, err := root.Lstat(rel)
	if err != nil {
		return nil, err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return nil, errors.New("not a regular non-symlink file")
	}
	f, err := root.Open(rel)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	fi, err := f.Stat()
	if err != nil || !fi.Mode().IsRegular() || !os.SameFile(info, fi) {
		return nil, errors.New("file replaced during open")
	}
	raw, _, err := utility.ReadLimited(f, limit)
	return raw, err
}

func rootHasRegularFile(root *os.Root, rel string) bool {
	info, err := root.Lstat(rel)
	return err == nil && info.Mode()&os.ModeSymlink == 0 && info.Mode().IsRegular()
}

func rootHasSubdir(root *os.Root, rel string) bool {
	info, err := root.Lstat(rel)
	return err == nil && info.Mode()&os.ModeSymlink == 0 && info.IsDir()
}

func rootDirHasFiles(root *os.Root, rel string) bool {
	sub, err := openSubdirRootNoSymlink(root, rel)
	if err != nil {
		return false
	}
	defer func() { _ = sub.Close() }()
	f, err := sub.Open(".")
	if err != nil {
		return false
	}
	entries, err := f.ReadDir(-1)
	_ = f.Close()
	if err != nil {
		return false
	}
	for _, ent := range entries {
		if strings.HasPrefix(ent.Name(), ".") {
			continue
		}
		if rootHasRegularFile(sub, ent.Name()) {
			return true
		}
	}
	return false
}

func hasExplicitExternalPluginManifest(root *os.Root) bool {
	return rootHasRegularFile(root, ".codex-plugin/plugin.json") ||
		rootHasRegularFile(root, ".claude-plugin/plugin.json") ||
		rootHasRegularFile(root, "plugin.json") ||
		rootHasRegularFile(root, "manifest.json")
}

func isExternalPluginRoot(root *os.Root) bool {
	if hasExplicitExternalPluginManifest(root) {
		return true
	}
	if rootHasRegularFile(root, "pet.json") {
		return true
	}
	if rootHasRegularFile(root, ".mcp.json") || rootHasRegularFile(root, "hooks/hooks.json") {
		return true
	}
	if rootHasSubdir(root, "skills") {
		if sub, err := openSubdirRootNoSymlink(root, "skills"); err == nil {
			defer func() { _ = sub.Close() }()
			for _, name := range readSortedRootSubdirs(sub) {
				if rootHasRegularFile(sub, path.Join(name, "SKILL.md")) {
					return true
				}
			}
		}
	}
	if rootDirHasMarkdownFiles(root, "commands") || rootDirHasMarkdownFiles(root, "agents") {
		return true
	}
	return false
}

func rootDirHasMarkdownFiles(root *os.Root, rel string) bool {
	sub, err := openSubdirRootNoSymlink(root, rel)
	if err != nil {
		return false
	}
	defer func() { _ = sub.Close() }()
	f, err := sub.Open(".")
	if err != nil {
		return false
	}
	entries, err := f.ReadDir(-1)
	_ = f.Close()
	if err != nil {
		return false
	}
	for _, ent := range entries {
		name := ent.Name()
		if !ent.IsDir() && !strings.HasPrefix(name, ".") && strings.HasSuffix(strings.ToLower(name), ".md") {
			if rootHasRegularFile(sub, name) {
				return true
			}
		}
	}
	return false
}

func detectRootReadmeRel(root *os.Root) string {
	for _, name := range []string{"README.md", "readme.md", "OVERVIEW.md", "overview.md"} {
		if rootHasRegularFile(root, name) {
			return name
		}
	}
	return ""
}

func shouldSkipDiscoveryDirName(name string) bool {
	switch name {
	case ".git", "node_modules", ".hg", ".svn", "__pycache__":
		return true
	default:
		return false
	}
}

func cleanSafeRelPath(raw string) (string, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.ContainsRune(trimmed, '\x00') || strings.Contains(trimmed, "\\") {
		return "", false
	}
	for _, seg := range strings.Split(trimmed, "/") {
		if seg == ".." {
			return "", false
		}
	}
	cleaned := strings.TrimPrefix(path.Clean("/"+trimmed), "/")
	if cleaned == "" || cleaned == "." || strings.HasPrefix(cleaned, "..") {
		return "", false
	}
	return cleaned, true
}

func parseExternalStringOrSlice(raw json.RawMessage) []string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || string(trimmed) == "null" {
		return nil
	}
	var single string
	if json.Unmarshal(trimmed, &single) == nil {
		if s := strings.TrimSpace(single); s != "" {
			return []string{s}
		}
		return nil
	}
	var arr []string
	if json.Unmarshal(trimmed, &arr) == nil {
		return utility.TrimNonBlank(arr)
	}
	return nil
}

func isExternalNonEmptyJSON(raw json.RawMessage) bool {
	t := string(bytes.TrimSpace(raw))
	return t != "" && t != "null" && t != "{}" && t != "[]"
}

func sanitizeExternalPluginSlug(raw string) string {
	lower := strings.ToLower(strings.TrimSpace(raw))
	var b strings.Builder
	lastDash := false
	for _, r := range lower {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
			lastDash = false
		} else if !lastDash {
			b.WriteByte('-')
			lastDash = true
		}
	}
	slug := strings.Trim(b.String(), "-")
	if len(slug) == 0 || slug[0] < 'a' || slug[0] > 'z' {
		slug = "ext-" + slug
	}
	if len(slug) < 2 {
		slug += "-p"
	}
	if IsReservedPluginID(slug) {
		slug = "ext-" + slug
	}
	if len(slug) > 48 {
		slug = strings.TrimRight(slug[:48], "-")
		if len(slug) < 2 {
			slug = "ext-plugin"
		}
	}
	return slug
}

func buildExternalMcpServerID(pluginSlug, origName string) string {
	lower := strings.ToLower(strings.TrimSpace(origName))
	var b strings.Builder
	lastDash := false
	for _, r := range lower {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
			lastDash = false
		} else if !lastDash {
			b.WriteByte('-')
			lastDash = true
		}
	}
	cleanSlug := strings.Trim(b.String(), "-")
	if cleanSlug == "" {
		cleanSlug = "server"
	}
	id := "p-" + pluginSlug + "-" + cleanSlug
	if len(id) > 64 {
		id = strings.TrimRight(id[:64], "-")
	}
	return id
}

func extractSimpleMarkdownDesc(raw string) string {
	norm := strings.ReplaceAll(strings.TrimPrefix(raw, "\uFEFF"), "\r\n", "\n")
	lines := strings.Split(norm, "\n")
	start := 0
	if len(lines) > 0 && strings.TrimSpace(lines[0]) == "---" {
		for i := 1; i < len(lines); i++ {
			t := strings.TrimSpace(lines[i])
			if t == "---" || t == "..." {
				for _, fl := range lines[1:i] {
					if idx := strings.IndexByte(fl, ':'); idx > 0 {
						if strings.EqualFold(strings.TrimSpace(fl[:idx]), "description") {
							if d := strings.Trim(strings.TrimSpace(fl[idx+1:]), `"'`); d != "" {
								return truncateExternalDesc(d, 200)
							}
						}
					}
				}
				start = i + 1
				break
			}
		}
	}
	for _, line := range lines[start:] {
		t := strings.TrimSpace(line)
		if t == "" || strings.HasPrefix(t, "#") {
			continue
		}
		return truncateExternalDesc(t, 200)
	}
	return ""
}

func truncateExternalDesc(s string, maxRunes int) string {
	cleaned := strings.TrimSpace(strings.ReplaceAll(s, "\n", " "))
	runes := []rune(cleaned)
	if len(runes) <= maxRunes {
		return cleaned
	}
	return string(runes[:maxRunes-1]) + "…"
}

func appendUniqueEcosystem(list []string, eco string) []string {
	trimmed := strings.TrimSpace(eco)
	if trimmed == "" || slices.Contains(list, trimmed) {
		return list
	}
	return append(list, trimmed)
}
