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
	_ contracts.SkillRegistry      = (*Registry)(nil)
	_ contracts.SkillContentReader = (*Registry)(nil)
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

	mu           sync.RWMutex
	projectCache map[string][]contracts.SkillRecord // 按 projectID 缓存活跃挂载仓扫描结果
	projectEpoch map[string]uint64                  // 按 projectID 维护缓存失效代次，防止卸载后旧扫描并发回填
	globalEpoch  uint64                             // 全量失效代次
	sessions     map[string]*sessionSkillEntry

	projMu sync.Mutex // 串行化磁盘投影目录软链增删，防止并发修改冲突
}

type sessionSkillEntry struct {
	projectID           string
	workspaceRoot       string
	enabledOverride     map[string]struct{}
	disabledOverride    map[string]struct{}
	resolved            map[string]contracts.SkillRecord
	baselineInitialized bool
	baselineEnabled     map[string]contracts.SkillRecord
}

// NewRegistry 创建并发安全的动态技能注册表实例。
func NewRegistry(opts Options) *Registry {
	return &Registry{
		daemonDir:      strings.TrimSpace(opts.DaemonDir),
		homeDir:        strings.TrimSpace(opts.HomeDir),
		mountProvider:  opts.MountProvider,
		pluginProvider: opts.PluginProvider,
		projectCache:   make(map[string][]contracts.SkillRecord),
		projectEpoch:   make(map[string]uint64),
		sessions:       make(map[string]*sessionSkillEntry),
	}
}

// ==============================
// 导出 contracts.SkillRegistry 方法实现
// ==============================

// Discover 按「虚拟项目活跃挂载仓/工作区 > 用户全局 > 已启用插件」顺序汇聚去重，
// 返回可见技能列表（默认 Enabled == true，不含会话显式覆盖）。
func (r *Registry) Discover(ctx context.Context, workspaceRoot, projectID string) ([]contracts.SkillRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	seen := make(map[string]struct{})
	merged := make([]contracts.SkillRecord, 0, 16)
	appendUnique := func(items []contracts.SkillRecord) {
		for _, item := range items {
			if _, exists := seen[item.Name]; exists {
				continue
			}
			seen[item.Name] = struct{}{}
			merged = append(merged, item)
		}
	}

	// 优先级 ②：虚拟项目活跃挂载仓（或旧版无虚拟项目单仓工作区）。
	projectSkills, err := r.discoverProjectLevel(ctx, strings.TrimSpace(workspaceRoot), strings.TrimSpace(projectID))
	if err != nil {
		return nil, err
	}
	appendUnique(projectSkills)

	// 优先级 ③：用户全局 Skill（优先 <daemonDir>/skills/*/SKILL.md，其次兼容 ~/.agents/skills/*/SKILL.md 与 ImportSkill 全局导入闭环）。
	if r.daemonDir != "" {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		userSkills, userErr := scanSkillDirEntries(filepath.Join(r.daemonDir, "skills"), contracts.SkillScopeUser, "")
		if userErr != nil {
			return nil, userErr
		}
		appendUnique(userSkills)
	}
	if r.homeDir != "" {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		agentsSkills, agentsErr := scanSkillDirEntries(filepath.Join(r.homeDir, ".agents", "skills"), contracts.SkillScopeUser, "")
		if agentsErr != nil {
			return nil, agentsErr
		}
		appendUnique(agentsSkills)
	}

	// 优先级 ④：已启用插件自带 Skill。
	if r.pluginProvider != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		sources, plugErr := r.pluginProvider(ctx)
		if plugErr != nil {
			return nil, fmt.Errorf("list plugin skill dirs: %w", plugErr)
		}
		for _, src := range sources {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			dir := strings.TrimSpace(src.SkillsDir)
			if dir == "" {
				continue
			}
			plugSkills, scanErr := scanSkillDirEntries(dir, contracts.SkillScopePlugin, "")
			if scanErr != nil {
				return nil, scanErr
			}
			pluginID := strings.TrimSpace(src.PluginID)
			marketID := strings.TrimSpace(src.MarketID)
			if pluginID != "" || marketID != "" {
				for i := range plugSkills {
					plugSkills[i].SourcePluginID = pluginID
					plugSkills[i].SourceMarketID = marketID
				}
			}
			appendUnique(plugSkills)
		}
	}

	sort.Slice(merged, func(i, j int) bool {
		return merged[i].Name < merged[j].Name
	})
	return merged, nil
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
	active := filterEnabledSkills(resolved)

	// 无虚拟项目或投影目录为空时严格跳过磁盘投射。
	if projectID == "" || projectionDir == "" {
		return active, nil
	}

	projected := r.collectProjectUnionActiveSkills(projectID, active)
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
	projected := r.collectProjectUnionActiveSkills(projectID, nil)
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
func (r *Registry) PeekSessionDelta(ctx context.Context, sessionID string) (*contracts.SessionSkillDelta, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return nil, fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}

	r.mu.RLock()
	defer r.mu.RUnlock()

	entry, ok := r.sessions[sessionID]
	if !ok || !entry.baselineInitialized {
		return &contracts.SessionSkillDelta{}, nil
	}
	delta, _ := computeSessionSkillDelta(entry)
	return delta, nil
}

// ConsumeSessionDelta 原子计算并返回指定会话自上次消费以来的 Skill 增删差集，
// 随后将基线推进到当前最新启用快照。
func (r *Registry) ConsumeSessionDelta(ctx context.Context, sessionID string) (*contracts.SessionSkillDelta, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return nil, fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	entry, ok := r.sessions[sessionID]
	if !ok || !entry.baselineInitialized {
		return &contracts.SessionSkillDelta{}, nil
	}

	delta, currentEnabled := computeSessionSkillDelta(entry)
	entry.baselineEnabled = copySkillMap(currentEnabled)
	return delta, nil
}

// InvalidateProject 使指定虚拟项目的挂载技能发现缓存失效并递增代次；传空串时清空全部项目缓存。
func (r *Registry) InvalidateProject(projectID string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	projectID = strings.TrimSpace(projectID)
	if projectID == "" {
		r.globalEpoch++
		r.projectCache = make(map[string][]contracts.SkillRecord)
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

func (r *Registry) discoverProjectLevel(ctx context.Context, workspaceRoot, projectID string) ([]contracts.SkillRecord, error) {
	if projectID != "" {
		r.mu.RLock()
		cached, hit := r.projectCache[projectID]
		startGlobal := r.globalEpoch
		startProj := r.projectEpoch[projectID]
		r.mu.RUnlock()
		if hit {
			out := make([]contracts.SkillRecord, len(cached))
			copy(out, cached)
			return out, nil
		}

		if r.mountProvider == nil {
			return nil, nil
		}
		mounts, err := r.mountProvider(ctx, projectID)
		if err != nil {
			return nil, fmt.Errorf("list project mounts for %q: %w", projectID, err)
		}

		seen := make(map[string]struct{})
		collected := make([]contracts.SkillRecord, 0, 8)
		for _, m := range mounts {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if !strings.EqualFold(strings.TrimSpace(m.Status), contracts.MountStatusActive) {
				continue
			}
			rootPath := strings.TrimSpace(m.RootPath)
			if rootPath == "" {
				continue
			}
			repoSkills, scanErr := scanWorkspaceRootSkills(rootPath, strings.TrimSpace(m.RepoID))
			if scanErr != nil {
				return nil, scanErr
			}
			for _, rec := range repoSkills {
				if _, exists := seen[rec.Name]; exists {
					continue
				}
				seen[rec.Name] = struct{}{}
				collected = append(collected, rec)
			}
		}

		// 仅当扫描期间未发生 InvalidateProject 才写回缓存，防止挂载撤销后旧扫描并发回填脏数据。
		r.mu.Lock()
		if r.globalEpoch == startGlobal && r.projectEpoch[projectID] == startProj {
			r.projectCache[projectID] = append([]contracts.SkillRecord(nil), collected...)
		}
		r.mu.Unlock()
		return collected, nil
	}

	if workspaceRoot == "" {
		return nil, nil
	}
	return scanWorkspaceRootSkills(workspaceRoot, "")
}

func scanWorkspaceRootSkills(rootPath, sourceRepoID string) ([]contracts.SkillRecord, error) {
	absRoot, err := filepath.Abs(rootPath)
	if err != nil {
		absRoot = filepath.Clean(rootPath)
	}
	wsRoot, err := os.OpenRoot(absRoot)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("open workspace root %q: %w", absRoot, err)
	}
	defer func() { _ = wsRoot.Close() }()

	relDirs := []string{
		".verdor/skills",
		".agents/skills",
	}
	seen := make(map[string]struct{})
	out := make([]contracts.SkillRecord, 0, 8)
	for _, rel := range relDirs {
		// 经由 wsRoot.OpenRoot 打开工作区内的 skills 目录，阻断 .verdor/skills 或 .agents/skills 指向仓外的软链逃逸。
		skillsRoot, openErr := wsRoot.OpenRoot(rel)
		if openErr != nil {
			continue
		}
		absSkillsDir := filepath.Join(absRoot, filepath.FromSlash(rel))
		items, scanErr := scanSkillDirEntriesWithRoot(skillsRoot, absSkillsDir, contracts.SkillScopeProject, sourceRepoID)
		_ = skillsRoot.Close()
		if scanErr != nil {
			return nil, scanErr
		}
		for _, item := range items {
			if _, exists := seen[item.Name]; exists {
				continue
			}
			seen[item.Name] = struct{}{}
			out = append(out, item)
		}
	}
	return out, nil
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
			return fmt.Errorf("%w: projected skill path %q is a non-symlink entry", contracts.ErrPreconditionFailed, entryPath)
		}

		if filepath.Clean(currentTarget) == desiredTarget {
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

func (r *Registry) collectProjectUnionActiveSkills(projectID string, currentActive []contracts.SkillRecord) []contracts.SkillRecord {
	union := make(map[string]contracts.SkillRecord, len(currentActive))
	for _, rec := range currentActive {
		if rec.Enabled {
			union[rec.Name] = rec
		}
	}

	r.mu.RLock()
	for _, entry := range r.sessions {
		if entry == nil || entry.projectID != projectID {
			continue
		}
		for name, rec := range entry.resolved {
			if !rec.Enabled {
				continue
			}
			if _, exists := union[name]; !exists {
				union[name] = rec
			}
		}
	}
	r.mu.RUnlock()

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

func computeSessionSkillDelta(entry *sessionSkillEntry) (*contracts.SessionSkillDelta, map[string]contracts.SkillRecord) {
	currentEnabled := make(map[string]contracts.SkillRecord, len(entry.resolved))
	for name, rec := range entry.resolved {
		if rec.Enabled {
			currentEnabled[name] = rec
		}
	}

	var added []contracts.SkillRecord
	for name, rec := range currentEnabled {
		if _, existed := entry.baselineEnabled[name]; !existed {
			added = append(added, rec)
		}
	}
	var removed []string
	for name := range entry.baselineEnabled {
		if _, exists := currentEnabled[name]; !exists {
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
		TotalEnabled: len(currentEnabled),
	}, currentEnabled
}

func cloneSessionSkillEntry(src *sessionSkillEntry) *sessionSkillEntry {
	if src == nil {
		return nil
	}
	dst := &sessionSkillEntry{
		projectID:           src.projectID,
		workspaceRoot:       src.workspaceRoot,
		enabledOverride:     make(map[string]struct{}, len(src.enabledOverride)),
		disabledOverride:    make(map[string]struct{}, len(src.disabledOverride)),
		resolved:            copySkillMap(src.resolved),
		baselineInitialized: src.baselineInitialized,
		baselineEnabled:     copySkillMap(src.baselineEnabled),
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
		rec.Enabled = true
		if _, disabled := disabledOverride[rec.Name]; disabled {
			rec.Enabled = false
		} else if _, enabled := enabledOverride[rec.Name]; enabled {
			rec.Enabled = true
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
