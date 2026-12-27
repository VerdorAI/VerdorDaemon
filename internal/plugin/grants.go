package plugin

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出插件信任评估与授权管理器
// ==============================

// TrustEvaluation 汇总单个插件经评估后的信任状态、启用标志、启停归属模式、授权修订号与已授权限集合。
type TrustEvaluation struct {
	Trusted                     bool     // 标识该插件在当前作用域是否已被信任
	Enabled                     bool     // 标识该插件当前是否允许被调度执行
	EnabledMode                 string   // 仅内置插件有效："default"（跟随版本默认）或 "explicit"（用户手动覆写）
	HashMismatch                bool     // 标识工作区插件清单或入口文件哈希发生变更导致失信
	GrantRevision               uint64   // 当前生效的授权修订号，供运行时即时撤权校验
	GrantedPermissions          []string // 与清单声明取交集（及升级无损合并）后的实际已授予权限列表
	PendingSensitivePermissions []string // 清单中声明但尚未获用户显式授权的敏感业务权限列表
	RequiresPermissionReview    bool     // 标识存在未授权且未被历史拒绝的新增敏感权限需用户确认
	Reason                      string   // 未信任或被禁用时的可读原因说明
}

// GrantChangedHook 在授权记录变更（授/撤权、启停、删除）且 grant_revision 递增后同步触发，
// 用于立即吊销活跃回调 Token、驱逐 WASM 热实例、作废未决审批单并清空事件队列。
type GrantChangedHook func(workspaceRoot, pluginID string, newRevision uint64)

// GrantManager 负责评估与持久化插件信任授权，底层由 [contracts.Store]（SQLiteStore）支撑，
// 当 store 为 nil 时自动退化为并发安全的纯内存映射（适用于隔离单元测试）。
type GrantManager struct {
	store contracts.Store // 可选的持久化授权仓库；为 nil 时使用内存表 mem

	mu        sync.RWMutex                            // 保护内存授权映射、修订表与变更钩子的读写互斥锁
	mem       map[string]*contracts.PluginGrantRecord // 内存回退映射，键格式为 workspaceRoot + "\x00" + pluginID
	revisions map[string]uint64                       // 进程内单调递增的授权修订号缓存（含删除后的单调递增记录）
	onChanged GrantChangedHook                        // 授权发生变更时触发的运行时联动撤权回调
}

// NewGrantManager 构造基于 store 的 [GrantManager]；测试场景允许传入 nil 启用纯内存存储。
func NewGrantManager(store contracts.Store) *GrantManager {
	return &GrantManager{
		store:     store,
		mem:       make(map[string]*contracts.PluginGrantRecord),
		revisions: make(map[string]uint64),
	}
}

// SetOnGrantChanged 注册授权变更联动钩子，用于在撤权/停用/卸载时立即失效活跃运行时资源。
func (g *GrantManager) SetOnGrantChanged(fn GrantChangedHook) {
	g.mu.Lock()
	g.onChanged = fn
	g.mu.Unlock()
}

// CurrentRevision 返回指定插件当前的最新单调授权修订号（兼顾内存递增表与持久化存储）。
func (g *GrantManager) CurrentRevision(ctx context.Context, workspaceRoot, pluginID string) uint64 {
	key := grantKey(workspaceRoot, pluginID)
	g.mu.RLock()
	rev := g.revisions[key]
	g.mu.RUnlock()

	if rec, err := g.Get(ctx, workspaceRoot, pluginID); err == nil && rec != nil && rec.GrantRevision > rev {
		rev = rec.GrantRevision
		g.mu.Lock()
		if rev > g.revisions[key] {
			g.revisions[key] = rev
		}
		g.mu.Unlock()
	}
	return rev
}

// Get 读取指定作用域与 pluginID 的已有授权记录；未找到时返回 [contracts.ErrNotFound]。
func (g *GrantManager) Get(ctx context.Context, workspaceRoot, pluginID string) (*contracts.PluginGrantRecord, error) {
	if g.store != nil {
		rec, err := g.store.GetPluginGrant(ctx, workspaceRoot, pluginID)
		if err != nil {
			return nil, err
		}
		if rec != nil {
			if rec.GrantRevision == 0 {
				rec.GrantRevision = 1
			}
			rec.EnabledMode = contracts.NormalizePluginEnabledMode(rec.EnabledMode)
		}
		return rec, nil
	}
	g.mu.RLock()
	defer g.mu.RUnlock()
	rec, ok := g.mem[grantKey(workspaceRoot, pluginID)]
	if !ok {
		return nil, contracts.ErrNotFound
	}
	cp := *rec
	cp.EnabledMode = contracts.NormalizePluginEnabledMode(rec.EnabledMode)
	cp.GrantedPermissions = append([]string(nil), rec.GrantedPermissions...)
	cp.DeniedPermissions = append([]string(nil), rec.DeniedPermissions...)
	return &cp, nil
}

// Upsert 保存或更新一条带清单哈希锁定的插件授权记录，并保证 GrantRevision 单调递增后触发联动撤权钩子。
//
// 当 rec 为 nil 时返回 [contracts.ErrInvalidArgument]；时间戳字段为 0 时自动填充当前 Unix 毫秒时间。
func (g *GrantManager) Upsert(ctx context.Context, rec *contracts.PluginGrantRecord) error {
	if rec == nil {
		return contracts.ErrInvalidArgument
	}
	now := time.Now().UnixMilli()
	cp := *rec
	cp.WorkspaceRoot = strings.TrimSpace(cp.WorkspaceRoot)
	cp.PluginID = strings.TrimSpace(cp.PluginID)
	cp.ManifestHash = strings.TrimSpace(cp.ManifestHash)
	cp.EnabledMode = contracts.NormalizePluginEnabledMode(rec.EnabledMode)
	cp.GrantedPermissions = append([]string(nil), rec.GrantedPermissions...)
	cp.DeniedPermissions = append([]string(nil), rec.DeniedPermissions...)
	if cp.UpdatedUnixMs <= 0 {
		cp.UpdatedUnixMs = now
	}
	if cp.Trusted && cp.TrustedUnixMs <= 0 {
		cp.TrustedUnixMs = cp.UpdatedUnixMs
	}

	key := grantKey(cp.WorkspaceRoot, cp.PluginID)
	prevRev := g.CurrentRevision(ctx, cp.WorkspaceRoot, cp.PluginID)
	nextRev := prevRev + 1
	if cp.GrantRevision > nextRev {
		nextRev = cp.GrantRevision
	}
	cp.GrantRevision = nextRev

	if g.store != nil {
		if err := g.store.UpsertPluginGrant(ctx, &cp); err != nil {
			return err
		}
	} else {
		g.mu.Lock()
		g.mem[key] = &cp
		g.mu.Unlock()
	}

	g.mu.Lock()
	if nextRev > g.revisions[key] {
		g.revisions[key] = nextRev
	}
	hook := g.onChanged
	g.mu.Unlock()

	rec.GrantRevision = nextRev
	if hook != nil {
		hook(cp.WorkspaceRoot, cp.PluginID, nextRev)
	}
	return nil
}

// Delete 移除指定作用域与 pluginID 的插件授权记录，同时递增修订号并触发运行时联动撤权钩子。
func (g *GrantManager) Delete(ctx context.Context, workspaceRoot, pluginID string) error {
	ws := strings.TrimSpace(workspaceRoot)
	id := strings.TrimSpace(pluginID)
	key := grantKey(ws, id)

	prevRev := g.CurrentRevision(ctx, ws, id)
	nextRev := prevRev + 1

	if g.store != nil {
		if err := g.store.DeletePluginGrant(ctx, ws, id); err != nil {
			return err
		}
	} else {
		g.mu.Lock()
		delete(g.mem, key)
		g.mu.Unlock()
	}

	g.mu.Lock()
	if nextRev > g.revisions[key] {
		g.revisions[key] = nextRev
	}
	hook := g.onChanged
	g.mu.Unlock()

	if hook != nil {
		hook(ws, id, nextRev)
	}
	return nil
}

// Evaluate 依据 spec/0005 §6 与 design/0014 §7.1 的敏感权限 Default-Deny 与哈希锁定规则判定插件授权状态。
// 内置插件无显式 grant 记录时默认按 defaultEnabled=true 评估；如需支持默认关闭的内置插件，请调用 [GrantManager.EvaluateWithOptions]。
func (g *GrantManager) Evaluate(
	ctx context.Context,
	source string,
	workspaceRoot string,
	manifest *Manifest,
	currentHash string,
	globallyDisabled []string,
) TrustEvaluation {
	return g.EvaluateWithOptions(ctx, source, workspaceRoot, manifest, currentHash, globallyDisabled, true)
}

// EvaluateWithOptions 依据 spec/0005 §6、design/0014 §7.1 与 design/0078 规则判定插件授权状态，
// 其中 defaultEnabled 仅作用于尚无显式 grant 记录的官方内置（"builtin"）插件：
//
//   - 内置插件（"builtin"）：官方随包可信；无显式 grant 时返回 Trusted=true、Enabled=defaultEnabled，
//     并预设清单权限（确保一键启用即完整可用，未启用时由 requireExecutable 拦截一切执行；详情页可随时收缩权限）；
//   - 全局插件（"global"）：严格执行敏感权限 Default-Deny 与升级增量审阅；
//   - 工作区插件（"workspace"）：默认严格不可信（Default-Deny）与哈希锁定。
func (g *GrantManager) EvaluateWithOptions(
	ctx context.Context,
	source string,
	workspaceRoot string,
	manifest *Manifest,
	currentHash string,
	globallyDisabled []string,
	defaultEnabled bool,
) TrustEvaluation {
	if manifest == nil {
		return TrustEvaluation{Trusted: false, Enabled: false, Reason: "missing manifest"}
	}

	grantScope := ""
	if source == "workspace" {
		grantScope = strings.TrimSpace(workspaceRoot)
	}

	grant, err := g.Get(ctx, grantScope, manifest.ID)
	hasGrant := err == nil && grant != nil
	if err != nil && !errors.Is(err, contracts.ErrNotFound) {
		return TrustEvaluation{Trusted: false, Enabled: false, Reason: err.Error()}
	}

	if slices.Contains(globallyDisabled, manifest.ID) {
		enabledMode := ""
		if source == "builtin" {
			if hasGrant {
				enabledMode = contracts.NormalizePluginEnabledMode(grant.EnabledMode)
			} else {
				enabledMode = contracts.PluginEnabledModeDefault
			}
		}
		return TrustEvaluation{
			Trusted:       source != "workspace",
			Enabled:       false,
			EnabledMode:   enabledMode,
			GrantRevision: g.CurrentRevision(ctx, grantScope, manifest.ID),
			Reason:        "disabled by settings.json",
		}
	}

	if source == "workspace" {
		allSensitive := FilterSensitivePermissions(manifest.Permissions)
		if !hasGrant {
			return TrustEvaluation{
				Trusted:                     false,
				Enabled:                     false,
				GrantRevision:               g.CurrentRevision(ctx, grantScope, manifest.ID),
				PendingSensitivePermissions: allSensitive,
				RequiresPermissionReview:    len(allSensitive) > 0,
				Reason:                      "workspace plugin requires explicit hash-pinned approval before execution",
			}
		}
		if !grant.Trusted {
			return TrustEvaluation{
				Trusted:                     false,
				Enabled:                     false,
				GrantRevision:               grant.GrantRevision,
				PendingSensitivePermissions: allSensitive,
				RequiresPermissionReview:    len(allSensitive) > 0,
				Reason:                      "workspace plugin trust is not granted",
			}
		}
		if grant.ManifestHash == "" || grant.ManifestHash != currentHash {
			// 自动撤销过期的哈希信任并递增 grant_revision，确保被修改的工作区插件绝不会被静默执行。
			revoked := *grant
			revoked.Trusted = false
			revoked.Enabled = false
			revoked.UpdatedUnixMs = time.Now().UnixMilli()
			_ = g.Upsert(ctx, &revoked)
			return TrustEvaluation{
				Trusted:                     false,
				Enabled:                     false,
				HashMismatch:                true,
				GrantRevision:               revoked.GrantRevision,
				PendingSensitivePermissions: allSensitive,
				RequiresPermissionReview:    len(allSensitive) > 0,
				Reason:                      "workspace plugin hash changed; trust automatically revoked",
			}
		}
		granted := filterDeclaredPermissions(manifest.Permissions, grant.GrantedPermissions)
		pending := missingSensitivePermissions(manifest.Permissions, granted)
		// 仅在清单哈希与上次显式审阅不一致时要求重新复核；已针对当前版本明确拒绝过的权限不反复弹窗。
		return TrustEvaluation{
			Trusted:                     true,
			Enabled:                     grant.Enabled,
			GrantRevision:               grant.GrantRevision,
			GrantedPermissions:          granted,
			PendingSensitivePermissions: pending,
			RequiresPermissionReview:    len(pending) > 0 && grant.ManifestHash != currentHash,
		}
	}

	// 内置官方通道（verdor-*，design/0088）：
	// 无显式记录时按 enabled_mode="default" 跟随 manifest.BuiltinDefaultEnabled()，并预设全量清单权限；
	// 有记录时严格区分 enabled_mode="default"（随版本自动切换）与 "explicit"（永久尊重用户设置），
	// 跨版本升级时自动补齐未被显式拒绝的非敏感基础权限，仅对真正新增且未拒绝的敏感权限提示复核。
	if source == "builtin" {
		if hasGrant {
			mode := contracts.NormalizePluginEnabledMode(grant.EnabledMode)
			if !grant.Trusted {
				return TrustEvaluation{
					Trusted:       false,
					Enabled:       false,
					EnabledMode:   mode,
					GrantRevision: grant.GrantRevision,
					Reason:        "plugin trust revoked by user",
				}
			}
			effectiveEnabled := grant.Enabled
			if mode == contracts.PluginEnabledModeDefault {
				effectiveEnabled = defaultEnabled
			}
			upgraded := grant.ManifestHash == "" || grant.ManifestHash != currentHash
			granted := filterDeclaredPermissions(manifest.Permissions, grant.GrantedPermissions)
			if upgraded {
				for _, perm := range manifest.Permissions {
					if !IsSensitivePermission(perm) &&
						!slices.Contains(granted, perm) &&
						!slices.Contains(grant.DeniedPermissions, perm) {
						granted = append(granted, perm)
					}
				}
			}
			pending := missingSensitivePermissions(manifest.Permissions, granted)
			needsReview := upgraded && hasUnreviewedSensitivePermission(pending, grant.DeniedPermissions)
			reason := ""
			if !effectiveEnabled && mode == contracts.PluginEnabledModeDefault {
				reason = "built-in plugin is disabled by default; enable it in Market to activate"
			}
			return TrustEvaluation{
				Trusted:                     true,
				Enabled:                     effectiveEnabled,
				EnabledMode:                 mode,
				GrantRevision:               grant.GrantRevision,
				GrantedPermissions:          granted,
				PendingSensitivePermissions: pending,
				RequiresPermissionReview:    needsReview,
				Reason:                      reason,
			}
		}
		reason := ""
		if !defaultEnabled {
			reason = "built-in plugin is disabled by default; enable it in Market to activate"
		}
		return TrustEvaluation{
			Trusted:            true,
			Enabled:            defaultEnabled,
			EnabledMode:        contracts.PluginEnabledModeDefault,
			GrantRevision:      maxUint64(g.CurrentRevision(ctx, "", manifest.ID), 1),
			GrantedPermissions: append([]string(nil), manifest.Permissions...),
			Reason:             reason,
		}
	}

	// 全局插件：严格执行敏感权限 Default-Deny，彻底废止空列表全授与升级新增敏感权限静默放行。
	if hasGrant {
		if !grant.Trusted {
			pending := FilterSensitivePermissions(manifest.Permissions)
			return TrustEvaluation{
				Trusted:                     false,
				Enabled:                     false,
				GrantRevision:               grant.GrantRevision,
				PendingSensitivePermissions: pending,
				RequiresPermissionReview:    len(pending) > 0,
				Reason:                      "plugin trust revoked by user",
			}
		}
		granted := filterDeclaredPermissions(manifest.Permissions, grant.GrantedPermissions)
		pending := missingSensitivePermissions(manifest.Permissions, granted)
		upgraded := grant.ManifestHash == "" || grant.ManifestHash != currentHash
		needsReview := upgraded && hasUnreviewedSensitivePermission(pending, grant.DeniedPermissions)
		return TrustEvaluation{
			Trusted:                     true,
			Enabled:                     grant.Enabled,
			GrantRevision:               grant.GrantRevision,
			GrantedPermissions:          granted,
			PendingSensitivePermissions: pending,
			RequiresPermissionReview:    needsReview,
		}
	}

	// 无显式 grant 记录的全局插件：仅授予非敏感基础权限，敏感业务权限一律 Default-Deny。
	nonSensitive := FilterNonSensitivePermissions(manifest.Permissions)
	pending := FilterSensitivePermissions(manifest.Permissions)
	return TrustEvaluation{
		Trusted:                     true,
		Enabled:                     true,
		GrantRevision:               maxUint64(g.CurrentRevision(ctx, "", manifest.ID), 1),
		GrantedPermissions:          nonSensitive,
		PendingSensitivePermissions: pending,
		RequiresPermissionReview:    len(pending) > 0,
	}
}

// ==============================
// 私有授权键构造与声明权限交集过滤
// ==============================

func grantKey(workspaceRoot, pluginID string) string {
	return strings.TrimSpace(workspaceRoot) + "\x00" + strings.TrimSpace(pluginID)
}

func filterDeclaredPermissions(declared, granted []string) []string {
	if len(declared) == 0 || len(granted) == 0 {
		return nil
	}
	out := make([]string, 0, len(granted))
	for _, perm := range granted {
		if slices.Contains(declared, perm) && !slices.Contains(out, perm) {
			out = append(out, perm)
		}
	}
	return out
}

func missingSensitivePermissions(declared, granted []string) []string {
	if len(declared) == 0 {
		return nil
	}
	var pending []string
	for _, perm := range declared {
		if IsSensitivePermission(perm) && !slices.Contains(granted, perm) && !slices.Contains(pending, perm) {
			pending = append(pending, perm)
		}
	}
	return pending
}

// computeDeniedPermissions 返回清单声明中未被授予的权限差集（declared \ granted），用于跨版本升级去重与非敏感权限无损合并。
func computeDeniedPermissions(declared, granted []string) []string {
	if len(declared) == 0 {
		return nil
	}
	var denied []string
	for _, perm := range declared {
		if !slices.Contains(granted, perm) && !slices.Contains(denied, perm) {
			denied = append(denied, perm)
		}
	}
	return denied
}

// hasUnreviewedSensitivePermission 判断待确认敏感权限中是否存在尚未被用户显式拒绝过的新增权限。
func hasUnreviewedSensitivePermission(pending, denied []string) bool {
	for _, perm := range pending {
		if !slices.Contains(denied, perm) {
			return true
		}
	}
	return false
}

func maxUint64(a, b uint64) uint64 {
	if a > b {
		return a
	}
	return b
}
