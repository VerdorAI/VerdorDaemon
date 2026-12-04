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

// TrustEvaluation 汇总单个插件经评估后的信任状态、启用标志与已授权限集合。
type TrustEvaluation struct {
	Trusted            bool     // 标识该插件在当前作用域是否已被信任
	Enabled            bool     // 标识该插件当前是否允许被调度执行
	HashMismatch       bool     // 标识工作区插件清单或入口文件哈希发生变更导致失信
	GrantedPermissions []string // 与清单声明取交集后的实际已授予权限列表
	Reason             string   // 未信任或被禁用时的可读原因说明
}

// GrantManager 负责评估与持久化插件信任授权，底层由 [contracts.Store]（SQLiteStore）支撑，
// 当 store 为 nil 时自动退化为并发安全的纯内存映射（适用于隔离单元测试）。
type GrantManager struct {
	store contracts.Store // 可选的持久化授权仓库；为 nil 时使用内存表 mem

	mu  sync.RWMutex                            // 保护内存授权映射 mem 的读写互斥锁
	mem map[string]*contracts.PluginGrantRecord // 内存回退映射，键格式为 workspaceRoot + "\x00" + pluginID
}

// NewGrantManager 构造基于 store 的 [GrantManager]；测试场景允许传入 nil 启用纯内存存储。
func NewGrantManager(store contracts.Store) *GrantManager {
	return &GrantManager{
		store: store,
		mem:   make(map[string]*contracts.PluginGrantRecord),
	}
}

// Get 读取指定作用域与 pluginID 的已有授权记录；未找到时返回 [contracts.ErrNotFound]。
func (g *GrantManager) Get(ctx context.Context, workspaceRoot, pluginID string) (*contracts.PluginGrantRecord, error) {
	if g.store != nil {
		return g.store.GetPluginGrant(ctx, workspaceRoot, pluginID)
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

// Upsert 保存或更新一条带清单哈希锁定的插件授权记录。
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

	if g.store != nil {
		return g.store.UpsertPluginGrant(ctx, &cp)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.mem[grantKey(cp.WorkspaceRoot, cp.PluginID)] = &cp
	return nil
}

// Delete 移除指定作用域与 pluginID 的插件授权记录。
func (g *GrantManager) Delete(ctx context.Context, workspaceRoot, pluginID string) error {
	ws := strings.TrimSpace(workspaceRoot)
	id := strings.TrimSpace(pluginID)
	if g.store != nil {
		return g.store.DeletePluginGrant(ctx, ws, id)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	delete(g.mem, grantKey(ws, id))
	return nil
}

// Evaluate 依据 spec/0005 的 Default-Deny 与哈希锁定规则判定插件的信任、启用及权限状态：
//
//   - 内置插件（"builtin"）：除非在 settings.json 中被禁用或显式撤销信任，否则默认信任并启用；
//   - 全局插件（"global"）：除非在授权记录或 settings.json 中被撤销或禁用，否则默认信任并授予声明权限；
//   - 工作区插件（"workspace"）：默认严格不可信（Default-Deny），必须存在与
//     (workspaceRoot, pluginID, currentHash) 精确匹配的授权记录；若清单或入口变更哪怕 1 字节，
//     将自动写回撤销授权并在结果中标记 HashMismatch=true。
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

	if slices.Contains(globallyDisabled, manifest.ID) {
		return TrustEvaluation{
			Trusted: source != "workspace",
			Enabled: false,
			Reason:  "disabled by settings.json",
		}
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

	if source == "workspace" {
		if !hasGrant {
			return TrustEvaluation{
				Trusted: false,
				Enabled: false,
				Reason:  "workspace plugin requires explicit hash-pinned approval before execution",
			}
		}
		if !grant.Trusted {
			return TrustEvaluation{
				Trusted: false,
				Enabled: false,
				Reason:  "workspace plugin trust is not granted",
			}
		}
		if grant.ManifestHash == "" || grant.ManifestHash != currentHash {
			// 自动撤销过期的哈希信任，确保被修改的工作区插件绝不会被静默执行。
			revoked := *grant
			revoked.Trusted = false
			revoked.Enabled = false
			revoked.UpdatedUnixMs = time.Now().UnixMilli()
			_ = g.Upsert(ctx, &revoked)
			return TrustEvaluation{
				Trusted:      false,
				Enabled:      false,
				HashMismatch: true,
				Reason:       "workspace plugin hash changed; trust automatically revoked",
			}
		}
		granted := filterDeclaredPermissions(manifest.Permissions, grant.GrantedPermissions)
		return TrustEvaluation{
			Trusted:            true,
			Enabled:            grant.Enabled,
			GrantedPermissions: granted,
		}
	}

	// 全局或内置插件。
	if hasGrant {
		if !grant.Trusted {
			return TrustEvaluation{
				Trusted: false,
				Enabled: false,
				Reason:  "plugin trust revoked by user",
			}
		}
		granted := filterDeclaredPermissions(manifest.Permissions, grant.GrantedPermissions)
		if len(grant.GrantedPermissions) == 0 && len(manifest.Permissions) > 0 && grant.ManifestHash == "" {
			granted = append([]string(nil), manifest.Permissions...)
		}
		return TrustEvaluation{
			Trusted:            true,
			Enabled:            grant.Enabled,
			GrantedPermissions: granted,
		}
	}

	return TrustEvaluation{
		Trusted:            true,
		Enabled:            true,
		GrantedPermissions: append([]string(nil), manifest.Permissions...),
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
