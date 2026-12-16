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

// TrustEvaluation 汇总单个插件经评估后的信任状态、启用标志、授权修订号与已授权限集合。
type TrustEvaluation struct {
	Trusted                     bool     // 标识该插件在当前作用域是否已被信任
	Enabled                     bool     // 标识该插件当前是否允许被调度执行
	HashMismatch                bool     // 标识工作区插件清单或入口文件哈希发生变更导致失信
	GrantRevision               uint64   // 当前生效的授权修订号，供运行时即时撤权校验
	GrantedPermissions          []string // 与清单声明取交集后的实际已授予权限列表
	PendingSensitivePermissions []string // 清单中声明但尚未获用户显式授权的敏感业务权限列表
	RequiresPermissionReview    bool     // 标识存在未授权或升级新增的敏感权限需用户确认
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
		if rec != nil && rec.GrantRevision == 0 {
			rec.GrantRevision = 1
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
	cp.GrantedPermissions = append([]string(nil), rec.GrantedPermissions...)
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
	cp.GrantedPermissions = append([]string(nil), rec.GrantedPermissions...)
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

// Evaluate 依据 spec/0005 §6 与 design/0014 §7.1 的敏感权限 Default-Deny 与哈希锁定规则判定插件授权状态：
//
//   - 内置插件（"builtin"）：除非在 settings.json 中被禁用或显式撤销信任，否则默认信任并启用；
//   - 全局插件（"global"）：
//     - 彻底废止「无 grant 记录静默授予敏感权限」与「空 GrantedPermissions 静默全授」；
//     - 无 grant 记录时仅放行非敏感基础权限，所有敏感业务权限保持 Default-Deny 并标记 PendingSensitivePermissions；
//     - 已有 grant 记录时严格以 GrantedPermissions 与当前清单交集为准，升级新增的敏感权限绝不自动放行；
//   - 工作区插件（"workspace"）：默认严格不可信（Default-Deny），必须存在与
//     (workspaceRoot, pluginID, currentHash) 精确匹配的授权记录；若清单或入口变更哪怕 1 字节，
//     将自动写回撤销授权、递增 grant_revision 并在结果中标记 HashMismatch=true。
func (g *GrantManager) Evaluate(
	ctx context.Context,
	source string,
	workspaceRoot string,
	manifest *Manifest,
	currentHash string,
	globallyDisabled []string,
) TrustEvaluation {
	if manifest == nil {
		return TrustEvaluation{Trusted: false, Enabled: false, Reason: "missing manifest"}
	}

	grantScope := ""
	if source == "workspace" {
		grantScope = strings.TrimSpace(workspaceRoot)
	}

	if slices.Contains(globallyDisabled, manifest.ID) {
		return TrustEvaluation{
			Trusted:       source != "workspace",
			Enabled:       false,
			GrantRevision: g.CurrentRevision(ctx, grantScope, manifest.ID),
			Reason:        "disabled by settings.json",
		}
	}

	grant, err := g.Get(ctx, grantScope, manifest.ID)
	hasGrant := err == nil && grant != nil
	if err != nil && !errors.Is(err, contracts.ErrNotFound) {
		return TrustEvaluation{Trusted: false, Enabled: false, Reason: err.Error()}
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

	// 内置官方通道（verdor-*）：若无显式撤权记录，默认信任并放行。
	if source == "builtin" {
		if hasGrant {
			if !grant.Trusted {
				return TrustEvaluation{
					Trusted:       false,
					Enabled:       false,
					GrantRevision: grant.GrantRevision,
					Reason:        "plugin trust revoked by user",
				}
			}
			return TrustEvaluation{
				Trusted:            true,
				Enabled:            grant.Enabled,
				GrantRevision:      grant.GrantRevision,
				GrantedPermissions: filterDeclaredPermissions(manifest.Permissions, grant.GrantedPermissions),
			}
		}
		return TrustEvaluation{
			Trusted:            true,
			Enabled:            true,
			GrantRevision:      maxUint64(g.CurrentRevision(ctx, "", manifest.ID), 1),
			GrantedPermissions: append([]string(nil), manifest.Permissions...),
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
		needsReview := len(pending) > 0 && (grant.ManifestHash == "" || grant.ManifestHash != currentHash)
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

func maxUint64(a, b uint64) uint64 {
	if a > b {
		return a
	}
	return b
}
