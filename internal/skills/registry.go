package skills

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// 编译期接口一致性断言。
var (
	_ contracts.SkillRegistry              = (*Registry)(nil)
	_ contracts.SkillContentReader         = (*Registry)(nil)
	_ contracts.SessionSkillSummaryBuilder = (*Registry)(nil)
	_ contracts.VisibleSessionSkillsLister = (*Registry)(nil)
)

// ==============================
// Registry 构造与并发状态定义
// ==============================

// Registry 实现 [contracts.SkillRegistry]，负责四级优先级汇聚发现、
// 会话级启停开关、通道 A 跨平台软链投射、通道 B 差集追踪与基于 os.OpenRoot 的安全读取。
type Registry struct {
	daemonDir      string
	homeDir        string
	mountProvider  MountProvider
	pluginProvider PluginSkillDirProvider

	settingsProvider             func(context.Context) contracts.ResolvedMarketplaceSettings
	overrideStore                contracts.ExternalDiscoveryOverrideStore
	workspacePluginSkillProvider WorkspacePluginSkillDirProvider
	sessionSuppressedEcoProvider func(ctx context.Context, sessionID string) string

	mu           sync.RWMutex
	projectCache map[string]cachedProjectDiscovery // 按 projectID 缓存活跃挂载仓原始四生态扫描结果
	projectEpoch map[string]uint64                 // 按 projectID 维护缓存失效代次，防止卸载后旧扫描并发回填
	globalEpoch  uint64                            // 全量失效代次
	sessions     map[string]*sessionSkillEntry

	projMu sync.Mutex // 串行化磁盘投影目录软链增删，防止并发修改冲突
}

type cachedProjectDiscovery struct {
	skills     []cachedProjectSkill
	mountRoots []string
}

type sessionSkillEntry struct {
	projectID            string
	workspaceRoot        string
	enabledOverride      map[string]struct{}
	disabledOverride     map[string]struct{}
	resolved             map[string]contracts.SkillRecord
	resolvedGlobalEpoch  uint64
	resolvedProjectEpoch uint64
	resolvedEpochSet     bool
	baselineInitialized  bool
	baselineEnabled      map[string]contracts.SkillRecord
}

// NewRegistry 创建并发安全的动态技能注册表实例。
func NewRegistry(opts Options) *Registry {
	return &Registry{
		daemonDir:      strings.TrimSpace(opts.DaemonDir),
		homeDir:        strings.TrimSpace(opts.HomeDir),
		mountProvider:  opts.MountProvider,
		pluginProvider: opts.PluginProvider,
		projectCache:   make(map[string]cachedProjectDiscovery),
		projectEpoch:   make(map[string]uint64),
		sessions:       make(map[string]*sessionSkillEntry),
	}
}

// SetMarketplaceSettingsProvider 注入可选的应用市场设置快照提供者（nil 时回退 ResolveMarketplaceSettings(nil)）。
func (r *Registry) SetMarketplaceSettingsProvider(fn func(context.Context) contracts.ResolvedMarketplaceSettings) {
	r.mu.Lock()
	r.settingsProvider = fn
	r.globalEpoch++
	r.projectCache = make(map[string]cachedProjectDiscovery)
	r.mu.Unlock()
}

// SetExternalOverrideStore 注入可选的 SQLite v36 外部发现审批与停用覆写仓储。
func (r *Registry) SetExternalOverrideStore(store contracts.ExternalDiscoveryOverrideStore) {
	r.mu.Lock()
	r.overrideStore = store
	r.mu.Unlock()
}

// SetHomeDir 设置或覆盖用于扫描全局标准目录（~/.agents、~/.claude、~/.codex）的用户主目录路径。
func (r *Registry) SetHomeDir(homeDir string) {
	r.mu.Lock()
	r.homeDir = strings.TrimSpace(homeDir)
	r.globalEpoch++
	r.projectCache = make(map[string]cachedProjectDiscovery)
	r.mu.Unlock()
}

// SetWorkspacePluginSkillProvider 注入工作区感知的已启用插件技能目录提供者，替代仅全局的 PluginProvider（修复 M2）。
func (r *Registry) SetWorkspacePluginSkillProvider(fn WorkspacePluginSkillDirProvider) {
	r.mu.Lock()
	r.workspacePluginSkillProvider = fn
	r.mu.Unlock()
}

// SetSessionSuppressedEcosystemProvider 注入会话级外部引擎同生态抑制查询回调：
// 当会话运行于 passthrough 模式时返回 "claude_code" 或 "codex"，其余模式返回 ""，供 ProjectSessionSkills 防止双重加载。
func (r *Registry) SetSessionSuppressedEcosystemProvider(fn func(ctx context.Context, sessionID string) string) {
	r.mu.Lock()
	r.sessionSuppressedEcoProvider = fn
	r.mu.Unlock()
}

func (r *Registry) resolveSettings(ctx context.Context) contracts.ResolvedMarketplaceSettings {
	r.mu.RLock()
	fn := r.settingsProvider
	r.mu.RUnlock()
	if fn == nil {
		return contracts.ResolveMarketplaceSettings(nil)
	}
	return fn(ctx)
}

func (r *Registry) sessionSuppressedEcosystem(ctx context.Context, sessionID string) string {
	if strings.TrimSpace(sessionID) == "" {
		return ""
	}
	r.mu.RLock()
	fn := r.sessionSuppressedEcoProvider
	r.mu.RUnlock()
	if fn == nil {
		return ""
	}
	return strings.ToLower(strings.TrimSpace(fn(ctx, sessionID)))
}

// ==============================
// 导出 contracts.SkillRegistry 方法实现
// ==============================

// Discover 按「工作区四生态 > 全局五源 > 已启用插件（含工作区插件）」确定性优先级汇聚去重，
// 结合应用市场设置与 SQLite v36 外部发现覆写表评估审批状态并记录被覆盖生态列表（design/0087）。
func (r *Registry) Discover(ctx context.Context, workspaceRoot, projectID string) ([]contracts.SkillRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	resolved := r.resolveSettings(ctx)
	if !resolved.PluginsEnabled {
		return []contracts.SkillRecord{}, nil
	}

	r.mu.RLock()
	homeDir := r.homeDir
	overrideStore := r.overrideStore
	wsPluginProvider := r.workspacePluginSkillProvider
	r.mu.RUnlock()

	trimmedWS := strings.TrimSpace(workspaceRoot)
	trimmedProj := strings.TrimSpace(projectID)

	mergedIdx := make(map[string]int, 16)
	merged := make([]contracts.SkillRecord, 0, 16)
	addCandidate := func(rec contracts.SkillRecord, wsOverrideKey string) {
		if idx, exists := mergedIdx[rec.Name]; exists {
			appendShadowedEcosystem(&merged[idx], rec.OriginEcosystem)
			return
		}
		evaluateSkillDiscoveryApproval(ctx, &rec, wsOverrideKey, trimmedWS, resolved, overrideStore)
		mergedIdx[rec.Name] = len(merged)
		merged = append(merged, rec)
	}

	// 优先级 ①：虚拟项目活跃挂载仓或单仓工作区（仅在 AutoDiscoverWorkspace == true 时扫描）。
	var activeMountRoots []string
	if resolved.AutoDiscoverWorkspace {
		projectSkills, mountRoots, err := r.discoverProjectLevelRaw(ctx, trimmedWS, trimmedProj)
		if err != nil {
			return nil, err
		}
		activeMountRoots = mountRoots
		for _, item := range projectSkills {
			if !isEcosystemSkillEnabled(item.record.OriginEcosystem, resolved) {
				continue
			}
			addCandidate(item.record, item.workspaceRoot)
		}
	}

	// 优先级 ②：用户全局目录（<daemonDir>/skills > ~/.agents > ~/.claude > ~/.codex > customDirs）。
	if r.daemonDir != "" {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		userSkills, userErr := scanSkillDirEntriesWithOrigin(
			filepath.Join(r.daemonDir, "skills"),
			contracts.SkillScopeUser,
			"",
			contracts.OriginEcosystemVerdor,
			contracts.OriginScopeGlobal,
			false,
		)
		if userErr != nil {
			return nil, userErr
		}
		for _, rec := range userSkills {
			addCandidate(rec, "")
		}
	}

	if homeDir != "" {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		for _, rec := range scanHomeEcosystemSkills(ctx, homeDir, resolved) {
			addCandidate(rec, "")
		}
	}

	for _, customDir := range resolved.CustomDiscoveryDirs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		for _, rec := range scanCustomDiscoveryDirSkills(ctx, customDir) {
			addCandidate(rec, "")
		}
	}

	// 优先级 ③：已启用插件自带 Skill（支持工作区插件与全局插件汇聚，修复 M2）。
	pluginSources, plugErr := r.collectPluginSkillSources(ctx, wsPluginProvider, resolved.AutoDiscoverWorkspace, trimmedWS, trimmedProj, activeMountRoots)
	if plugErr != nil {
		return nil, plugErr
	}
	for _, src := range pluginSources {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		dir := strings.TrimSpace(src.SkillsDir)
		if dir == "" {
			continue
		}
		eco := strings.TrimSpace(src.OriginEcosystem)
		if eco == "" {
			eco = contracts.OriginEcosystemVerdor
		}
		orgScope := strings.TrimSpace(src.OriginScope)
		if orgScope == "" {
			orgScope = contracts.OriginScopeGlobal
		}
		plugSkills, scanErr := scanSkillDirEntriesWithOrigin(dir, contracts.SkillScopePlugin, "", eco, orgScope, src.ReadonlyExternal)
		if scanErr != nil {
			return nil, scanErr
		}
		pluginID := strings.TrimSpace(src.PluginID)
		marketID := strings.TrimSpace(src.MarketID)
		for _, rec := range plugSkills {
			rec.SourcePluginID = pluginID
			rec.SourcePluginBuiltin = src.IsBuiltin
			rec.SourcePluginHasAITools = src.HasAITools
			rec.SourceMarketID = marketID
			// 插件侧的审批与启停已由 PluginBroker 统一门禁控制，此处仅保留来源元数据并标记为生效。
			rec.DiscoveryApprovalState = contracts.DiscoveryApprovalActive
			rec.Enabled = true
			if idx, exists := mergedIdx[rec.Name]; exists {
				appendShadowedEcosystem(&merged[idx], rec.OriginEcosystem)
				continue
			}
			mergedIdx[rec.Name] = len(merged)
			merged = append(merged, rec)
		}
	}

	sort.Slice(merged, func(i, j int) bool {
		return merged[i].Name < merged[j].Name
	})
	return merged, nil
}

func (r *Registry) collectPluginSkillSources(
	ctx context.Context,
	wsProvider WorkspacePluginSkillDirProvider,
	autoDiscoverWorkspace bool,
	workspaceRoot, projectID string,
	activeMountRoots []string,
) ([]PluginSkillSource, error) {
	if wsProvider != nil {
		var queryRoots []string
		if autoDiscoverWorkspace {
			seenRoots := make(map[string]struct{})
			appendRoot := func(p string) {
				p = strings.TrimSpace(p)
				if p == "" {
					return
				}
				clean := filepath.Clean(p)
				if _, dup := seenRoots[clean]; dup {
					return
				}
				seenRoots[clean] = struct{}{}
				queryRoots = append(queryRoots, clean)
			}
			for _, mr := range activeMountRoots {
				appendRoot(mr)
			}
			if projectID == "" {
				appendRoot(workspaceRoot)
			}
		}
		if len(queryRoots) == 0 {
			queryRoots = []string{""}
		}

		var out []PluginSkillSource
		seenSrc := make(map[string]struct{})
		for _, root := range queryRoots {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			sources, err := wsProvider(ctx, root)
			if err != nil {
				return nil, fmt.Errorf("list workspace plugin skill dirs: %w", err)
			}
			for _, src := range sources {
				key := strings.TrimSpace(src.PluginID) + "|" + filepath.Clean(strings.TrimSpace(src.SkillsDir))
				if _, dup := seenSrc[key]; dup {
					continue
				}
				seenSrc[key] = struct{}{}
				out = append(out, src)
			}
		}
		return out, nil
	}

	if r.pluginProvider == nil {
		return nil, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	sources, err := r.pluginProvider(ctx)
	if err != nil {
		return nil, fmt.Errorf("list plugin skill dirs: %w", err)
	}
	return sources, nil
}

// ResolveSessionSkills 结合指定会话的显式开关状态解析完整技能视图（含已启用与已禁用项），
// 并刷新该会话的解析快照；首次解析时同步建立差集基线。
//
// 安全边界：若该会话已绑定 projectID 或 workspaceRoot，则纯查询沿用既有权威绑定上下文，
// 不允许外部调用传入任意路径覆写会话绑定作用域。
func (r *Registry) ResolveSessionSkills(ctx context.Context, sessionID, projectID, workspaceRoot string) ([]contracts.SkillRecord, error) {
	sessionID = strings.TrimSpace(sessionID)
	projectID = strings.TrimSpace(projectID)
	workspaceRoot = strings.TrimSpace(workspaceRoot)

	if sessionID == "" {
		return r.Discover(ctx, workspaceRoot, projectID)
	}

	effProjectID, effWorkspaceRoot := r.resolveSessionContextHint(sessionID, projectID, workspaceRoot)
	startGlobal, startProj := r.snapshotEpochs(effProjectID)
	discovered, err := r.Discover(ctx, effWorkspaceRoot, effProjectID)
	if err != nil {
		return nil, err
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	entry := r.getOrCreateSessionLocked(sessionID)
	// 仅在首次尚未绑定时落定会话作用域，绝不允许后续查询以任意外部路径覆写已绑定上下文。
	if entry.projectID == "" && entry.workspaceRoot == "" {
		if projectID != "" {
			entry.projectID = projectID
		}
		if workspaceRoot != "" {
			entry.workspaceRoot = workspaceRoot
		}
	} else if entry.projectID != "" && projectID == entry.projectID && workspaceRoot != "" {
		// 同一虚拟项目热切主挂载时允许同步刷新 workspaceRoot 镜像。
		entry.workspaceRoot = workspaceRoot
	}

	resolvedList, resolvedMap, enabledMap := applySessionOverrides(discovered, entry.enabledOverride, entry.disabledOverride)
	entry.resolved = resolvedMap
	entry.resolvedGlobalEpoch = startGlobal
	entry.resolvedProjectEpoch = startProj
	entry.resolvedEpochSet = true
	if !entry.baselineInitialized {
		entry.baselineEnabled = copySkillMap(enabledMap)
		entry.baselineInitialized = true
	}
	return resolvedList, nil
}

// UpdateSessionSkills 应用会话级显式启用与禁用名单，返回变更后当前会话实际生效（Enabled == true）
// 的技能列表并保留与上次基线的增量差集供 [Registry.ConsumeSessionDelta] 消费。
func (r *Registry) UpdateSessionSkills(
	ctx context.Context,
	sessionID, projectID, workspaceRoot string,
	enabledNames, disabledNames []string,
) ([]contracts.SkillRecord, error) {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return nil, fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}

	cleanEnabled, err := validateSkillNameList(enabledNames)
	if err != nil {
		return nil, err
	}
	cleanDisabled, err := validateSkillNameList(disabledNames)
	if err != nil {
		return nil, err
	}

	projectID = strings.TrimSpace(projectID)
	workspaceRoot = strings.TrimSpace(workspaceRoot)
	effProjectID, effWorkspaceRoot := r.resolveSessionContextHint(sessionID, projectID, workspaceRoot)

	startGlobal, startProj := r.snapshotEpochs(effProjectID)
	discovered, err := r.Discover(ctx, effWorkspaceRoot, effProjectID)
	if err != nil {
		return nil, err
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	entry := r.getOrCreateSessionLocked(sessionID)
	if projectID != "" {
		entry.projectID = projectID
	}
	if workspaceRoot != "" {
		entry.workspaceRoot = workspaceRoot
	}

	// 若此前尚未建立基线，先以变更前的生效快照作为基线，保证随后 ConsumeSessionDelta 能捕捉本次变更。
	if !entry.baselineInitialized {
		_, _, beforeEnabled := applySessionOverrides(discovered, entry.enabledOverride, entry.disabledOverride)
		entry.baselineEnabled = copySkillMap(beforeEnabled)
		entry.baselineInitialized = true
	}

	// 增量应用启用与禁用名单；同一请求内同时出现时禁用优先以防越权。
	for _, name := range cleanEnabled {
		delete(entry.disabledOverride, name)
		entry.enabledOverride[name] = struct{}{}
	}
	for _, name := range cleanDisabled {
		delete(entry.enabledOverride, name)
		entry.disabledOverride[name] = struct{}{}
	}

	resolvedList, resolvedMap, _ := applySessionOverrides(discovered, entry.enabledOverride, entry.disabledOverride)
	entry.resolved = resolvedMap
	entry.resolvedGlobalEpoch = startGlobal
	entry.resolvedProjectEpoch = startProj
	entry.resolvedEpochSet = true
	return filterEnabledSkills(resolvedList), nil
}

// SnapshotSessionSkillState 捕获指定会话的内存技能开关与快照状态副本，供磁盘投射失败时原子回滚。
func (r *Registry) SnapshotSessionSkillState(sessionID string) (any, bool) {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return nil, false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	entry, ok := r.sessions[sessionID]
	if !ok {
		return nil, false
	}
	return cloneSessionSkillEntry(entry), true
}

// RestoreSessionSkillState 将指定会话的内存技能开关与快照恢复至变更前的快照状态。
func (r *Registry) RestoreSessionSkillState(sessionID string, snap any, existed bool) {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !existed {
		delete(r.sessions, sessionID)
		return
	}
	if prev, ok := snap.(*sessionSkillEntry); ok && prev != nil {
		r.sessions[sessionID] = cloneSessionSkillEntry(prev)
	}
}

// ProjectSessionSkills 执行通道 A 投射：将当前会话启用的技能以单层软链/NTFS Junction
// 投射至 <projectionDir>/.agents/skills/<name>。
// 当同 projectID 存在其他活跃兄弟会话时采用并集保护，保留兄弟会话仍启用的软链，避免误删；
// 当 projectID 为空或 projectionDir 为空时无害跳过磁盘写入，绝不污染用户真实仓库。
func (r *Registry) ProjectSessionSkills(ctx context.Context, sessionID, projectID, projectionDir string) ([]contracts.SkillRecord, error) {
	sessionID = strings.TrimSpace(sessionID)
	projectID = strings.TrimSpace(projectID)
	projectionDir = strings.TrimSpace(projectionDir)

	if sessionID == "" {
		return nil, fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}

	// 仅在有虚拟项目 ID 时传 projectID；旧版单仓会话保留其既有 workspaceRoot 上下文。
	resolved, err := r.ResolveSessionSkills(ctx, sessionID, projectID, "")
	if err != nil {
		return nil, err
	}
	// 过滤掉未启用项（needs_approval / discovered / disabled_by_user / 会话禁用）以及 passthrough 同生态外部发现项。
	active := filterEnabledSkills(resolved)
	suppressedEco := r.sessionSuppressedEcosystem(ctx, sessionID)
	active = filterSuppressedEcosystemSkills(active, suppressedEco)

	// 无虚拟项目或投影目录为空时严格跳过磁盘投射。
	if projectID == "" || projectionDir == "" {
		return active, nil
	}

	projected := r.collectProjectUnionActiveSkills(ctx, projectID, sessionID, active)
	if err := r.syncProjectionLinks(projectionDir, projected); err != nil {
		return nil, err
	}
	return active, nil
}

// RefreshProjectProjection 依据指定 projectID 下当前全部剩余活跃会话的启用技能并集刷新磁盘投影软链。
func (r *Registry) RefreshProjectProjection(ctx context.Context, projectID, projectionDir string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	projectID = strings.TrimSpace(projectID)
	projectionDir = strings.TrimSpace(projectionDir)
	if projectID == "" || projectionDir == "" {
		return nil
	}
	projected := r.collectProjectUnionActiveSkills(ctx, projectID, "", nil)
	return r.syncProjectionLinks(projectionDir, projected)
}

// CleanupSessionSkills 安全摘除 <projectionDir>/.agents/skills/ 下的单层软链/Junction
// 并释放会话级内存状态，绝不追随删除源 Skill 目录中的任何文件。
func (r *Registry) CleanupSessionSkills(ctx context.Context, sessionID, projectionDir string) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	sessionID = strings.TrimSpace(sessionID)
	if sessionID != "" {
		r.mu.Lock()
		delete(r.sessions, sessionID)
		r.mu.Unlock()
	}

	projectionDir = strings.TrimSpace(projectionDir)
	if projectionDir == "" {
		return nil
	}

	r.projMu.Lock()
	defer r.projMu.Unlock()

	skillsProjDir, err := ensureSafeProjectionSkillsDir(projectionDir, false)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return err
	}

	entries, err := os.ReadDir(skillsProjDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("read projected skills dir %q: %w", skillsProjDir, err)
	}

	var firstErr error
	for _, entry := range entries {
		entryPath := filepath.Join(skillsProjDir, entry.Name())
		_, isLink, inspectErr := inspectSkillLink(entryPath)
		if inspectErr != nil {
			if firstErr == nil {
				firstErr = inspectErr
			}
			continue
		}
		if !isLink {
			// 严禁删除非软链的真实文件或目录。
			continue
		}
		if rmErr := removeSkillLinkSafe(entryPath); rmErr != nil && firstErr == nil {
			firstErr = rmErr
		}
	}
	return firstErr
}

// ReadSkill 使用 Go 1.25 os.OpenRoot 从可信来源根逐级向下安全读取当前会话已启用技能的 SKILL.md
// 或 references/ 内指定子文件；拦截未启用技能、越界路径与符号链接逃逸，单次硬限 256 KiB。
func (r *Registry) ReadSkill(ctx context.Context, sessionID, name, resourcePath string) (*contracts.SkillReadResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return nil, fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}
	if err := ValidateSkillName(name); err != nil {
		return nil, err
	}

	cleanRel, err := sanitizeSkillResourcePath(resourcePath)
	if err != nil {
		return nil, err
	}

	if err := r.refreshSessionEntryIfStale(ctx, sessionID); err != nil {
		return nil, err
	}

	r.mu.RLock()
	entry, ok := r.sessions[sessionID]
	var rec contracts.SkillRecord
	var found bool
	if ok && entry.resolved != nil {
		rec, found = entry.resolved[name]
	}
	r.mu.RUnlock()

	if !ok || !found {
		return nil, fmt.Errorf("%w: skill %q is not available in session %q", contracts.ErrNotFound, name, sessionID)
	}
	if !rec.Enabled {
		return nil, fmt.Errorf("%w: skill %q is disabled in session %q", contracts.ErrPreconditionFailed, name, sessionID)
	}

	return readSkillRecordResource(rec, cleanRel, strings.TrimSpace(resourcePath) == "")
}

// ReadDiscoveredSkill 实现 [contracts.SkillContentReader]，按受信任可信根逐层防软链校验，
// 只读预览已发现技能的 SKILL.md 正文或 references/ 子文件（单次硬限 256 KiB 并校验 UTF-8 文本）。
//
// 当提供 sessionID 时通过 [Registry.ResolveSessionSkills] 解析技能集合，否则通过 [Registry.Discover] 定位；
// 当 scope 非空时须与目标技能的 Scope 一致。严禁接受裸绝对路径直接读取宿主机任意文件。
func (r *Registry) ReadDiscoveredSkill(
	ctx context.Context,
	workspaceRoot, projectID, sessionID, name, scope, resourcePath string,
) (*contracts.SkillReadResult, contracts.SkillRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, contracts.SkillRecord{}, err
	}

	if err := ValidateSkillName(name); err != nil {
		return nil, contracts.SkillRecord{}, err
	}
	cleanRel, err := sanitizeSkillResourcePath(resourcePath)
	if err != nil {
		return nil, contracts.SkillRecord{}, err
	}

	sessionID = strings.TrimSpace(sessionID)
	projectID = strings.TrimSpace(projectID)
	workspaceRoot = strings.TrimSpace(workspaceRoot)
	scope = strings.TrimSpace(scope)

	var records []contracts.SkillRecord
	if sessionID != "" {
		records, err = r.ResolveSessionSkills(ctx, sessionID, projectID, workspaceRoot)
	} else {
		records, err = r.Discover(ctx, workspaceRoot, projectID)
	}
	if err != nil {
		return nil, contracts.SkillRecord{}, err
	}

	var (
		rec   contracts.SkillRecord
		found bool
	)
	for _, item := range records {
		if item.Name != name {
			continue
		}
		if scope != "" && !strings.EqualFold(item.Scope, scope) {
			continue
		}
		rec = item
		found = true
		break
	}
	if !found {
		return nil, contracts.SkillRecord{}, fmt.Errorf("%w: skill %q not found", contracts.ErrNotFound, name)
	}

	res, err := readSkillRecordResource(rec, cleanRel, true)
	if err != nil {
		return nil, contracts.SkillRecord{}, err
	}
	return res, rec, nil
}

// PeekSessionDelta 只读计算指定会话自上次消费以来的 Skill 增删差集，不推进基线。
// 若期间发生全局或项目级缓存失效（如聊中启用内置插件），自动刷新 entry.resolved 而保留原基线（design/0095）。
func (r *Registry) PeekSessionDelta(ctx context.Context, sessionID string) (*contracts.SessionSkillDelta, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return nil, fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}
	if err := r.refreshSessionEntryIfStale(ctx, sessionID); err != nil {
		return nil, err
	}
	suppressedEco := r.sessionSuppressedEcosystem(ctx, sessionID)

	r.mu.RLock()
	defer r.mu.RUnlock()

	entry, ok := r.sessions[sessionID]
	if !ok || !entry.baselineInitialized {
		return &contracts.SessionSkillDelta{}, nil
	}
	delta, _ := computeSessionSkillDelta(entry, suppressedEco)
	return delta, nil
}

// ConsumeSessionDelta 原子计算并返回指定会话自上次消费以来的 Skill 增删差集，
// 随后将基线推进到当前最新启用快照。
// 若期间发生全局或项目级缓存失效，自动刷新 entry.resolved 后再计算差集并推进基线（design/0095）。
func (r *Registry) ConsumeSessionDelta(ctx context.Context, sessionID string) (*contracts.SessionSkillDelta, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return nil, fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}
	if err := r.refreshSessionEntryIfStale(ctx, sessionID); err != nil {
		return nil, err
	}
	suppressedEco := r.sessionSuppressedEcosystem(ctx, sessionID)

	r.mu.Lock()
	defer r.mu.Unlock()

	entry, ok := r.sessions[sessionID]
	if !ok || !entry.baselineInitialized {
		return &contracts.SessionSkillDelta{}, nil
	}

	delta, currentEnabled := computeSessionSkillDelta(entry, suppressedEco)
	entry.baselineEnabled = copySkillMap(currentEnabled)
	return delta, nil
}

// AlignSessionBaseline 将指定会话的通道 B 差集基线对齐到当前最新生效技能快照（design/0095）。
// 专供延迟激活或首次建会成功将 SkillsSummary 写入 SystemPrompt 后调用，避免首轮与通道 B 重复推送。
func (r *Registry) AlignSessionBaseline(ctx context.Context, sessionID string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}
	if err := r.refreshSessionEntryIfStale(ctx, sessionID); err != nil {
		return err
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	entry, ok := r.sessions[sessionID]
	if !ok {
		return nil
	}
	currentEnabled := make(map[string]contracts.SkillRecord, len(entry.resolved))
	for name, rec := range entry.resolved {
		if rec.Enabled {
			currentEnabled[name] = rec
		}
	}
	entry.baselineEnabled = copySkillMap(currentEnabled)
	entry.baselineInitialized = true
	return nil
}

// CloneSessionOverrides 将父会话的显式技能启用/禁用开关覆写克隆至子会话（design/0095）。
// 仅克隆显式开关（enabledOverride / disabledOverride），不拷贝父挂载仓上下文，确保子会话挂载仓技能仍由自身 projectID 严格隔离。
func (r *Registry) CloneSessionOverrides(parentSessionID, childSessionID string) {
	parentID := strings.TrimSpace(parentSessionID)
	childID := strings.TrimSpace(childSessionID)
	if parentID == "" || childID == "" || parentID == childID {
		return
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	parent, ok := r.sessions[parentID]
	if !ok || parent == nil {
		return
	}
	child := r.getOrCreateSessionLocked(childID)
	for name := range parent.enabledOverride {
		delete(child.disabledOverride, name)
		child.enabledOverride[name] = struct{}{}
	}
	for name := range parent.disabledOverride {
		delete(child.enabledOverride, name)
		child.disabledOverride[name] = struct{}{}
	}
	// 若子会话之前已经解析过，标记代次过期以便下次读取/解析即时应用新开关。
	if len(child.resolved) > 0 {
		child.resolvedEpochSet = false
	}
}

// ListVisibleSessionSkills 实现 [contracts.VisibleSessionSkillsLister]，返回指定会话当前启用且扣除
// passthrough 同生态抑制后的可见技能列表（保证 verdor_list_skills 与 SkillsSummary 口径 100% 一致，design/0095）。
func (r *Registry) ListVisibleSessionSkills(ctx context.Context, sessionID, projectID, workspaceRoot string) ([]contracts.SkillRecord, error) {
	resolved, err := r.ResolveSessionSkills(ctx, sessionID, projectID, workspaceRoot)
	if err != nil {
		return nil, err
	}
	active := filterEnabledSkills(resolved)
	suppressedEco := r.sessionSuppressedEcosystem(ctx, sessionID)
	return filterSuppressedEcosystemSkills(active, suppressedEco), nil
}

// InvalidateProject 使指定虚拟项目的挂载技能发现缓存失效并递增代次；传空串时清空全部项目缓存。
func (r *Registry) InvalidateProject(projectID string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	projectID = strings.TrimSpace(projectID)
	if projectID == "" {
		r.globalEpoch++
		r.projectCache = make(map[string]cachedProjectDiscovery)
		return
	}
	r.projectEpoch[projectID]++
	delete(r.projectCache, projectID)
}

// ==============================
// 通道 B 增量差集格式化助手
// ==============================

// FormatSkillDeltaNotice 将 [contracts.SessionSkillDelta] 格式化为供下轮 Turn 前置注入的极简增量声明。
// 严格遵守 Progressive Disclosure 红线：绝不包含 SKILL.md 正文，且单轮变更条目超过
// [contracts.MaxSkillDeltaEntries]（32）时自动收口为汇总摘要并引导调用 verdor_list_skills()。
func FormatSkillDeltaNotice(delta *contracts.SessionSkillDelta) string {
	if !delta.HasChanges() {
		return ""
	}

	totalChanges := len(delta.Added) + len(delta.Removed)
	if totalChanges > contracts.MaxSkillDeltaEntries {
		return fmt.Sprintf(
			"[Verdor Skills Updated] Added %d skill(s), removed %d skill(s) (total enabled: %d). Call verdor_list_skills() to inspect active skills, then verdor_read_skill(name) when needed.",
			len(delta.Added),
			len(delta.Removed),
			delta.TotalEnabled,
		)
	}

	parts := make([]string, 0, 2)
	if len(delta.Added) > 0 {
		addedItems := make([]string, 0, len(delta.Added))
		for _, rec := range delta.Added {
			desc := normalizeSingleLineDescription(rec.Description)
			if desc != "" {
				addedItems = append(addedItems, fmt.Sprintf("%s — %s", rec.Name, desc))
			} else {
				addedItems = append(addedItems, rec.Name)
			}
		}
		parts = append(parts, "Added: "+strings.Join(addedItems, "; "))
	}
	if len(delta.Removed) > 0 {
		parts = append(parts, "Removed: "+strings.Join(delta.Removed, ", "))
	}

	return fmt.Sprintf("[Verdor Skills Updated] %s. Call verdor_read_skill(name) when needed.", strings.Join(parts, ". "))
}

// ==============================
// 私有发现、状态叠加与磁盘投射同步辅助
// ==============================

func (r *Registry) discoverProjectLevelRaw(ctx context.Context, workspaceRoot, projectID string) ([]cachedProjectSkill, []string, error) {
	if projectID != "" {
		r.mu.RLock()
		cached, hit := r.projectCache[projectID]
		startGlobal := r.globalEpoch
		startProj := r.projectEpoch[projectID]
		r.mu.RUnlock()
		if hit {
			outSkills := make([]cachedProjectSkill, len(cached.skills))
			copy(outSkills, cached.skills)
			outRoots := append([]string(nil), cached.mountRoots...)
			return outSkills, outRoots, nil
		}

		if r.mountProvider == nil {
			return nil, nil, nil
		}
		mounts, err := r.mountProvider(ctx, projectID)
		if err != nil {
			return nil, nil, fmt.Errorf("list project mounts for %q: %w", projectID, err)
		}

		collected := make([]cachedProjectSkill, 0, 8)
		mountRoots := make([]string, 0, len(mounts))
		for _, m := range mounts {
			if err := ctx.Err(); err != nil {
				return nil, nil, err
			}
			if !strings.EqualFold(strings.TrimSpace(m.Status), contracts.MountStatusActive) {
				continue
			}
			rootPath := strings.TrimSpace(m.RootPath)
			if rootPath == "" {
				continue
			}
			mountRoots = append(mountRoots, rootPath)
			repoSkills, scanErr := scanWorkspaceRootSkillsAllEcosystems(rootPath, strings.TrimSpace(m.RepoID))
			if scanErr != nil {
				return nil, nil, scanErr
			}
			collected = append(collected, repoSkills...)
		}

		// 仅当扫描期间未发生 InvalidateProject 才写回缓存，防止挂载撤销后旧扫描并发回填脏数据。
		r.mu.Lock()
		if r.globalEpoch == startGlobal && r.projectEpoch[projectID] == startProj {
			r.projectCache[projectID] = cachedProjectDiscovery{
				skills:     append([]cachedProjectSkill(nil), collected...),
				mountRoots: append([]string(nil), mountRoots...),
			}
		}
		r.mu.Unlock()
		return collected, mountRoots, nil
	}

	if workspaceRoot == "" {
		return nil, nil, nil
	}
	items, err := scanWorkspaceRootSkillsAllEcosystems(workspaceRoot, "")
	if err != nil {
		return nil, nil, err
	}
	return items, []string{workspaceRoot}, nil
}

func (r *Registry) syncProjectionLinks(projectionDir string, active []contracts.SkillRecord) error {
	r.projMu.Lock()
	defer r.projMu.Unlock()

	skillsProjDir, err := ensureSafeProjectionSkillsDir(projectionDir, true)
	if err != nil {
		return err
	}

	desired := make(map[string]string, len(active))
	for _, rec := range active {
		if err := ValidateSkillName(rec.Name); err != nil {
			continue
		}
		desired[rec.Name] = filepath.Clean(rec.SkillDir)
	}

	entries, err := os.ReadDir(skillsProjDir)
	if err != nil {
		return fmt.Errorf("read projected skills dir %q: %w", skillsProjDir, err)
	}

	existingOK := make(map[string]struct{}, len(desired))
	for _, entry := range entries {
		name := entry.Name()
		entryPath := filepath.Join(skillsProjDir, name)
		currentTarget, isLink, inspectErr := inspectSkillLink(entryPath)
		if inspectErr != nil {
			return inspectErr
		}

		desiredTarget, want := desired[name]
		if !want {
			if isLink {
				if rmErr := removeSkillLinkSafe(entryPath); rmErr != nil {
					return rmErr
				}
			}
			continue
		}

		if !isLink {
			// 单仓直挂去重：若投影槽位已是同一实体技能目录，跳过重复投射且不误报错。
			if pathsPointToSameRealTarget(entryPath, desiredTarget) {
				existingOK[name] = struct{}{}
				continue
			}
			return fmt.Errorf("%w: projected skill path %q is a non-symlink entry", contracts.ErrPreconditionFailed, entryPath)
		}

		resolvedCurrent := currentTarget
		if resolvedCurrent != "" && !filepath.IsAbs(resolvedCurrent) {
			resolvedCurrent = filepath.Join(skillsProjDir, resolvedCurrent)
		}
		if filepath.Clean(resolvedCurrent) == desiredTarget || pathsPointToSameRealTarget(entryPath, desiredTarget) {
			existingOK[name] = struct{}{}
			continue
		}
		if repErr := replaceSkillLink(entryPath, desiredTarget); repErr != nil {
			return repErr
		}
		existingOK[name] = struct{}{}
	}

	// 补建尚不存在的软链/Junction（按名称排序以保持行为确定性）。
	names := make([]string, 0, len(desired))
	for name := range desired {
		if _, ok := existingOK[name]; !ok {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	for _, name := range names {
		linkPath := filepath.Join(skillsProjDir, name)
		if pathsPointToSameRealTarget(linkPath, desired[name]) {
			continue
		}
		if err := createSkillLink(linkPath, desired[name]); err != nil {
			return err
		}
	}
	return nil
}

func (r *Registry) resolveSessionContextHint(sessionID, projectID, workspaceRoot string) (string, string) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	entry, ok := r.sessions[sessionID]
	if !ok {
		return projectID, workspaceRoot
	}
	// 会话一旦绑定上下文，优先以服务端已绑定的 projectID/workspaceRoot 为权威，防止纯查询借来参越权改写作用域。
	if entry.projectID != "" {
		ws := entry.workspaceRoot
		if projectID == entry.projectID && workspaceRoot != "" {
			ws = workspaceRoot
		}
		return entry.projectID, ws
	}
	if entry.workspaceRoot != "" {
		return "", entry.workspaceRoot
	}
	return projectID, workspaceRoot
}

func (r *Registry) collectProjectUnionActiveSkills(
	ctx context.Context,
	projectID, currentSessionID string,
	currentActive []contracts.SkillRecord,
) []contracts.SkillRecord {
	union := make(map[string]contracts.SkillRecord, len(currentActive))
	for _, rec := range currentActive {
		if rec.Enabled {
			union[rec.Name] = rec
		}
	}

	type siblingSnapshot struct {
		sessionID string
		records   []contracts.SkillRecord
	}

	r.mu.RLock()
	var siblings []siblingSnapshot
	for sid, entry := range r.sessions {
		if entry == nil || entry.projectID != projectID || (currentSessionID != "" && sid == currentSessionID) {
			continue
		}
		recs := make([]contracts.SkillRecord, 0, len(entry.resolved))
		for _, rec := range entry.resolved {
			if rec.Enabled {
				recs = append(recs, rec)
			}
		}
		if len(recs) > 0 {
			siblings = append(siblings, siblingSnapshot{sessionID: sid, records: recs})
		}
	}
	r.mu.RUnlock()

	// 在锁外逐一查询兄弟会话的 passthrough 同生态抑制策略（incidents/0006）。
	for _, sib := range siblings {
		suppressed := r.sessionSuppressedEcosystem(ctx, sib.sessionID)
		for _, rec := range filterSuppressedEcosystemSkills(sib.records, suppressed) {
			if _, exists := union[rec.Name]; !exists {
				union[rec.Name] = rec
			}
		}
	}

	out := make([]contracts.SkillRecord, 0, len(union))
	for _, rec := range union {
		out = append(out, rec)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Name < out[j].Name
	})
	return out
}

// ensureSafeProjectionSkillsDir 逐层校验 <projectionDir>、/.agents、/.agents/skills 均为真实目录且非软链/重解析点。
func ensureSafeProjectionSkillsDir(projectionDir string, createIfMissing bool) (string, error) {
	root := filepath.Clean(projectionDir)
	exists, isDir, isLink, err := inspectDirNoLink(root)
	if err != nil {
		return "", fmt.Errorf("inspect projection root %q: %w", root, err)
	}
	if !exists {
		if !createIfMissing {
			return "", os.ErrNotExist
		}
		if mkErr := os.MkdirAll(root, 0o755); mkErr != nil {
			return "", fmt.Errorf("mkdir projection root %q: %w", root, mkErr)
		}
		exists, isDir, isLink, err = inspectDirNoLink(root)
		if err != nil {
			return "", fmt.Errorf("re-inspect projection root %q: %w", root, err)
		}
	}
	if isLink || !exists || !isDir {
		return "", fmt.Errorf("%w: projection root %q must be a real directory (not a symlink/reparse point)", contracts.ErrPreconditionFailed, root)
	}

	cur := root
	for _, seg := range []string{".agents", "skills"} {
		cur = filepath.Join(cur, seg)
		exists, isDir, isLink, err = inspectDirNoLink(cur)
		if err != nil {
			return "", fmt.Errorf("inspect projected dir %q: %w", cur, err)
		}
		if exists {
			if isLink || !isDir {
				return "", fmt.Errorf("%w: projected dir %q must be a real directory (not a symlink/reparse point)", contracts.ErrPreconditionFailed, cur)
			}
			continue
		}
		if !createIfMissing {
			return "", os.ErrNotExist
		}
		if mkErr := os.Mkdir(cur, 0o755); mkErr != nil && !errors.Is(mkErr, os.ErrExist) {
			return "", fmt.Errorf("mkdir projected dir %q: %w", cur, mkErr)
		}
		exists, isDir, isLink, err = inspectDirNoLink(cur)
		if err != nil {
			return "", fmt.Errorf("re-inspect projected dir %q: %w", cur, err)
		}
		if isLink || !exists || !isDir {
			return "", fmt.Errorf("%w: projected dir %q must be a real directory (not a symlink/reparse point)", contracts.ErrPreconditionFailed, cur)
		}
	}
	return cur, nil
}

// readSkillRecordResource 经由受信任来源根逐层 os.OpenRoot 安全读取目标技能的 SKILL.md 或 references/ 子文件，
// 强制限制单次上限为 contracts.MaxSkillReadBytes 并校验内容为合法 UTF-8 文本。
func readSkillRecordResource(rec contracts.SkillRecord, cleanRel string, includeRefs bool) (*contracts.SkillReadResult, error) {
	skillRoot, closeRoots, err := openTrustedSkillRoot(rec)
	if err != nil {
		return nil, fmt.Errorf("open skill root %q: %w", rec.Name, err)
	}
	defer closeRoots()

	var (
		content   string
		truncated bool
	)
	if cleanRel == skillDocFilename {
		content, truncated, err = readSkillFileBounded(skillRoot, skillDocFilename, contracts.MaxSkillReadBytes)
	} else {
		refsRoot, refsErr := skillRoot.OpenRoot(skillReferencesDir)
		if refsErr != nil {
			if errors.Is(refsErr, os.ErrNotExist) || errors.Is(refsErr, fs.ErrNotExist) {
				return nil, fmt.Errorf("%w: resource %q not found in skill %q", contracts.ErrNotFound, cleanRel, rec.Name)
			}
			return nil, fmt.Errorf("open references root in skill %q: %w", rec.Name, refsErr)
		}
		defer func() { _ = refsRoot.Close() }()
		subRel := strings.TrimPrefix(cleanRel, skillReferencesDir+"/")
		content, truncated, err = readSkillFileBounded(refsRoot, subRel, contracts.MaxSkillReadBytes)
	}
	if err != nil {
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, fs.ErrNotExist) {
			return nil, fmt.Errorf("%w: resource %q not found in skill %q", contracts.ErrNotFound, cleanRel, rec.Name)
		}
		return nil, fmt.Errorf("read skill %q resource %q: %w", rec.Name, cleanRel, err)
	}
	if !utf8.ValidString(content) {
		return nil, fmt.Errorf("%w: skill %q resource %q is not valid UTF-8 text", contracts.ErrInvalidArgument, rec.Name, cleanRel)
	}

	var refs []string
	if includeRefs {
		refs = listReferencesInRoot(skillRoot)
	}

	return &contracts.SkillReadResult{
		Name:         rec.Name,
		ResourcePath: cleanRel,
		Content:      content,
		Truncated:    truncated,
		References:   refs,
	}, nil
}

// openTrustedSkillRoot 从可信来源 skills 根目录向下逐级 os.OpenRoot 打开目标技能目录，
// 防止扫描完成后来源根目录或目标技能目录被替换为指向来源根外部的符号链接。
func openTrustedSkillRoot(rec contracts.SkillRecord) (*os.Root, func(), error) {
	skillDir := filepath.Clean(rec.SkillDir)
	sourceRoot := strings.TrimSpace(rec.SourceSkillsRoot)
	if sourceRoot == "" {
		sourceRoot = filepath.Dir(skillDir)
	} else {
		sourceRoot = filepath.Clean(sourceRoot)
	}

	if exists, isDir, isLink, err := inspectDirNoLink(sourceRoot); err != nil {
		return nil, nil, err
	} else if !exists {
		return nil, nil, fmt.Errorf("%w: trusted skills root %q does not exist", contracts.ErrNotFound, sourceRoot)
	} else if isLink || !isDir {
		return nil, nil, fmt.Errorf("%w: trusted skills root %q must be a real directory (not a symlink/reparse point)", contracts.ErrPreconditionFailed, sourceRoot)
	}

	relDir, err := filepath.Rel(sourceRoot, skillDir)
	if err != nil || relDir == "." || relDir == ".." || strings.Contains(relDir, string(filepath.Separator)) || strings.Contains(relDir, "/") || strings.Contains(relDir, `\`) {
		return nil, nil, fmt.Errorf("%w: skill dir %q escapes trusted root %q", contracts.ErrPreconditionFailed, skillDir, sourceRoot)
	}

	parentRoot, err := os.OpenRoot(sourceRoot)
	if err != nil {
		return nil, nil, err
	}
	skillRoot, err := parentRoot.OpenRoot(relDir)
	if err != nil {
		_ = parentRoot.Close()
		return nil, nil, err
	}
	return skillRoot, func() {
		_ = skillRoot.Close()
		_ = parentRoot.Close()
	}, nil
}

func (r *Registry) snapshotEpochs(projectID string) (uint64, uint64) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if projectID == "" {
		return r.globalEpoch, 0
	}
	return r.globalEpoch, r.projectEpoch[projectID]
}

// refreshSessionEntryIfStale 检查目标会话的解析快照是否因全局或项目级缓存失效（如聊中启停插件）而过期；
// 若已过期则在锁外重新执行 Discover，并在锁内刷新 entry.resolved 与代次，同时严禁覆盖既有 baselineEnabled（design/0095）。
func (r *Registry) refreshSessionEntryIfStale(ctx context.Context, sessionID string) error {
	r.mu.RLock()
	entry, ok := r.sessions[sessionID]
	if !ok || entry == nil {
		r.mu.RUnlock()
		return nil
	}
	curGlobal := r.globalEpoch
	curProj := uint64(0)
	if entry.projectID != "" {
		curProj = r.projectEpoch[entry.projectID]
	}
	stale := !entry.resolvedEpochSet ||
		entry.resolvedGlobalEpoch != curGlobal ||
		(entry.projectID != "" && entry.resolvedProjectEpoch != curProj)
	projID := entry.projectID
	wsRoot := entry.workspaceRoot
	r.mu.RUnlock()

	if !stale {
		return nil
	}
	discovered, err := r.Discover(ctx, wsRoot, projID)
	if err != nil {
		return err
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	entry, ok = r.sessions[sessionID]
	if !ok || entry == nil {
		return nil
	}
	_, resolvedMap, _ := applySessionOverrides(discovered, entry.enabledOverride, entry.disabledOverride)
	entry.resolved = resolvedMap
	entry.resolvedGlobalEpoch = curGlobal
	entry.resolvedProjectEpoch = curProj
	entry.resolvedEpochSet = true
	return nil
}

func computeSessionSkillDelta(entry *sessionSkillEntry, suppressedEco string) (*contracts.SessionSkillDelta, map[string]contracts.SkillRecord) {
	sup := strings.ToLower(strings.TrimSpace(suppressedEco))
	isSuppressed := func(rec contracts.SkillRecord) bool {
		return sup != "" && rec.ReadonlyExternal && strings.EqualFold(strings.TrimSpace(rec.OriginEcosystem), sup)
	}

	currentEnabled := make(map[string]contracts.SkillRecord, len(entry.resolved))
	visibleCurrent := make(map[string]contracts.SkillRecord, len(entry.resolved))
	for name, rec := range entry.resolved {
		if rec.Enabled {
			currentEnabled[name] = rec
			if !isSuppressed(rec) {
				visibleCurrent[name] = rec
			}
		}
	}

	visibleBaseline := make(map[string]contracts.SkillRecord, len(entry.baselineEnabled))
	for name, rec := range entry.baselineEnabled {
		if !isSuppressed(rec) {
			visibleBaseline[name] = rec
		}
	}

	var added []contracts.SkillRecord
	for name, rec := range visibleCurrent {
		if _, existed := visibleBaseline[name]; !existed {
			added = append(added, rec)
		}
	}
	var removed []string
	for name := range visibleBaseline {
		if _, exists := visibleCurrent[name]; !exists {
			removed = append(removed, name)
		}
	}

	sort.Slice(added, func(i, j int) bool {
		return added[i].Name < added[j].Name
	})
	sort.Strings(removed)

	return &contracts.SessionSkillDelta{
		Added:        added,
		Removed:      removed,
		TotalEnabled: len(visibleCurrent),
	}, currentEnabled
}

func cloneSessionSkillEntry(src *sessionSkillEntry) *sessionSkillEntry {
	if src == nil {
		return nil
	}
	dst := &sessionSkillEntry{
		projectID:            src.projectID,
		workspaceRoot:        src.workspaceRoot,
		enabledOverride:      make(map[string]struct{}, len(src.enabledOverride)),
		disabledOverride:     make(map[string]struct{}, len(src.disabledOverride)),
		resolved:             copySkillMap(src.resolved),
		resolvedGlobalEpoch:  src.resolvedGlobalEpoch,
		resolvedProjectEpoch: src.resolvedProjectEpoch,
		resolvedEpochSet:     src.resolvedEpochSet,
		baselineInitialized:  src.baselineInitialized,
		baselineEnabled:      copySkillMap(src.baselineEnabled),
	}
	for k := range src.enabledOverride {
		dst.enabledOverride[k] = struct{}{}
	}
	for k := range src.disabledOverride {
		dst.disabledOverride[k] = struct{}{}
	}
	return dst
}

func (r *Registry) getOrCreateSessionLocked(sessionID string) *sessionSkillEntry {
	entry, ok := r.sessions[sessionID]
	if ok {
		return entry
	}
	entry = &sessionSkillEntry{
		enabledOverride:  make(map[string]struct{}),
		disabledOverride: make(map[string]struct{}),
		resolved:         make(map[string]contracts.SkillRecord),
		baselineEnabled:  make(map[string]contracts.SkillRecord),
	}
	r.sessions[sessionID] = entry
	return entry
}

func applySessionOverrides(
	discovered []contracts.SkillRecord,
	enabledOverride map[string]struct{},
	disabledOverride map[string]struct{},
) ([]contracts.SkillRecord, map[string]contracts.SkillRecord, map[string]contracts.SkillRecord) {
	list := make([]contracts.SkillRecord, 0, len(discovered))
	resolvedMap := make(map[string]contracts.SkillRecord, len(discovered))
	enabledMap := make(map[string]contracts.SkillRecord, len(discovered))

	for _, rec := range discovered {
		// 外部只读技能若未处于 active 状态（needs_approval / discovered / disabled_by_user），
		// 严禁被会话级 enabledOverride 绕过安全门禁。
		gatedExternal := rec.ReadonlyExternal && rec.DiscoveryApprovalState != contracts.DiscoveryApprovalActive
		if gatedExternal {
			rec.Enabled = false
		} else {
			rec.Enabled = true
			if _, disabled := disabledOverride[rec.Name]; disabled {
				rec.Enabled = false
			} else if _, enabled := enabledOverride[rec.Name]; enabled {
				rec.Enabled = true
			}
		}
		list = append(list, rec)
		resolvedMap[rec.Name] = rec
		if rec.Enabled {
			enabledMap[rec.Name] = rec
		}
	}
	return list, resolvedMap, enabledMap
}

func filterEnabledSkills(items []contracts.SkillRecord) []contracts.SkillRecord {
	out := make([]contracts.SkillRecord, 0, len(items))
	for _, rec := range items {
		if rec.Enabled {
			out = append(out, rec)
		}
	}
	return out
}

func copySkillMap(src map[string]contracts.SkillRecord) map[string]contracts.SkillRecord {
	dst := make(map[string]contracts.SkillRecord, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

func validateSkillNameList(names []string) ([]string, error) {
	out := make([]string, 0, len(names))
	for _, raw := range names {
		trimmed := strings.TrimSpace(raw)
		if err := ValidateSkillName(trimmed); err != nil {
			return nil, err
		}
		out = append(out, trimmed)
	}
	return out, nil
}
