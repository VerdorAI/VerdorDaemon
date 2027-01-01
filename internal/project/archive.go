package project

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出项目归档投影摘除与恢复方法（design/0042）
// ==============================

var _ contracts.ProjectProjectionManager = (*Manager)(nil)

// WithStableArchiveTopology 在检查工作树归属到移除之间阻止新增挂载和会话换绑。
// 锁序与 AddWorkspaceToSession 一致；回调不得再次取得项目拓扑锁。
func (m *Manager) WithStableArchiveTopology(fn func() error) error {
	guard, ok := m.store.(contracts.SessionBindingGuard)
	if !ok {
		return contracts.ErrUnsupported
	}
	m.topoMu.Lock()
	defer m.topoMu.Unlock()
	return guard.WithStableSessionBindings(fn)
}

// ArchiveProjectProjection 仅归档不再被活跃会话引用的项目，避免并发绑定时误摘链。
func (m *Manager) ArchiveProjectProjection(ctx context.Context, id string) error {
	return m.updateProjection(ctx, id, archiveUnusedProjection, nil)
}

// RestoreProjectProjection 重建投影并解除归档。targets 只覆盖指定挂载，允许显式切回原仓。
func (m *Manager) RestoreProjectProjection(ctx context.Context, id string, targets map[string]string) error {
	return m.updateProjection(ctx, id, restoreProjection, targets)
}

// ==============================
// 私有投影变更状态机与逆序回滚辅助
// ==============================

type projectionAction uint8

const (
	restoreProjection projectionAction = iota
	archiveUnusedProjection
	archiveExplicitProject
)

func (m *Manager) updateProjection(ctx context.Context, id string, action projectionAction, targets map[string]string) error {
	id = strings.TrimSpace(id)
	if id == "" {
		return fmt.Errorf("%w: project_id is required", contracts.ErrInvalidArgument)
	}
	m.topoMu.Lock()
	defer m.topoMu.Unlock()
	if err := m.checkProjectNotDeleting(id); err != nil {
		return err
	}
	p, err := m.store.GetProject(ctx, id)
	if err != nil {
		return err
	}
	return m.changeProjectionLocked(ctx, p, action, targets)
}

// changeProjectionLocked 先校验所有挂载，再修改链接、目标修订与诊断快照，最后提交项目状态。
// 存储接口仅提供单挂载事务，失败时逆序补偿，且不继承已取消的请求上下文。
func (m *Manager) changeProjectionLocked(ctx context.Context, p *contracts.ProjectRecord, action projectionAction, targets map[string]string) (err error) {
	archive := action != restoreProjection
	root := m.paths.ProjectsDir
	if !filepath.IsAbs(root) || p.ProjectHash != computeProjectHash(p.ProjectID) || p.ProjectionDir != filepath.Join(root, p.ProjectHash) {
		return fmt.Errorf("%w: invalid project projection path", contracts.ErrPreconditionFailed)
	}
	if err := ensurePrivateProjectionDir(root); err != nil {
		return err
	}
	if err := ensurePrivateProjectionDir(p.ProjectionDir); err != nil {
		return err
	}
	mounts, err := m.store.ListProjectMounts(ctx, p.ProjectID, false)
	if err != nil {
		return err
	}
	sessions, err := m.listProjectSessionsForReuseCheck(ctx, p.ProjectID)
	if err != nil {
		return err
	}
	shared := false
	for _, s := range sessions {
		if s != nil && s.ArchivedUnixMs == 0 {
			shared = true
			break
		}
	}

	if shared && action == archiveUnusedProjection {
		return fmt.Errorf("%w: project %q still has active sessions", contracts.ErrPreconditionFailed, p.ProjectID)
	}

	next := *p
	now := m.now().UnixMilli()
	next.UpdatedUnixMs = now
	next.ArchivedUnixMs = 0
	if archive {
		next.ArchivedUnixMs = p.ArchivedUnixMs
		if next.ArchivedUnixMs == 0 {
			next.ArchivedUnixMs = now
		}
	}
	updated := make([]*contracts.ProjectMountRecord, len(mounts))
	links := make([]string, len(mounts))
	matched := 0
	for i, mt := range mounts {
		if mt.ProjectID != p.ProjectID || !filepath.IsLocal(mt.MountAlias) || filepath.Base(mt.MountAlias) != mt.MountAlias || mt.MountAlias == "." || isReservedProjectionEntry(mt.MountAlias) {
			return fmt.Errorf("%w: invalid mount alias %q", contracts.ErrPreconditionFailed, mt.MountAlias)
		}
		// 实体临时克隆目录不走软链摘除与重建，保留实目录原位不动且严禁通过 targets 重定向（design/0105）。
		if mt.IsTempClone() {
			if !archive {
				if _, override := targets[mt.MountID]; override {
					return fmt.Errorf("%w: cannot retarget temp_clone mount %q", contracts.ErrPreconditionFailed, mt.MountID)
				}
			}
			updated[i] = mt
			links[i] = ""
			continue
		}
		link := filepath.Join(p.ProjectionDir, mt.MountAlias)
		old, readErr := os.Readlink(link)
		if readErr != nil && !errors.Is(readErr, os.ErrNotExist) {
			return fmt.Errorf("%w: cannot manage link %q: %v", contracts.ErrPreconditionFailed, link, readErr)
		}
		links[i] = old
		updated[i] = mt
		if archive {
			if shared || old == "" {
				continue
			}
			if NormalizePathKey(old) != NormalizePathKey(mt.ActiveTargetPath) {
				return fmt.Errorf("%w: unexpected mount link %q", contracts.ErrPreconditionFailed, link)
			}
		} else {
			target, override := targets[mt.MountID]
			if override {
				matched++
			} else {
				target = mt.ActiveTargetPath
			}
			updated[i], err = m.restoredMount(ctx, mt, target)
			if err != nil {
				return err
			}
			if shared && NormalizePathKey(target) != NormalizePathKey(mt.ActiveTargetPath) {
				return fmt.Errorf("%w: cannot retarget shared project mount %q", contracts.ErrPreconditionFailed, mt.MountID)
			}
			if old == updated[i].ActiveTargetPath && *updated[i] == *mt {
				continue
			}
		}
		if err := m.enforceNoActiveWrite(ctx, p.ProjectID, mt.MountID); err != nil {
			return err
		}
	}
	if matched != len(targets) {
		return fmt.Errorf("%w: unknown project mount", contracts.ErrInvalidArgument)
	}

	var undo []func() error
	rollbackCtx := context.WithoutCancel(ctx)
	defer func() {
		if err != nil {
			for i := len(undo) - 1; i >= 0; i-- {
				if failure := undo[i](); failure != nil {
					err = errors.Join(err, fmt.Errorf("rollback projection: %w", failure))
				}
			}
		}
	}()
	for i, mt := range updated {
		if mt.IsTempClone() {
			continue
		}
		link, old := filepath.Join(p.ProjectionDir, mt.MountAlias), links[i]
		if archive {
			if shared || old == "" {
				continue
			}
			if err := removeMountLinkSafe(link); err != nil {
				return err
			}
			undo = append(undo, func() error { return createMountLink(link, old) })
		} else if old != mt.ActiveTargetPath {
			if err := atomicReplaceMountLink(link, mt.ActiveTargetPath); err != nil {
				return err
			}
			undo = append(undo, func() error {
				if old == "" {
					return removeMountLinkSafe(link)
				}
				return atomicReplaceMountLink(link, old)
			})
		}
	}
	for i, mt := range updated {
		before := mounts[i]
		if *before == *mt {
			continue
		}
		if err := m.saveProjectionTarget(ctx, mt, now); err != nil {
			return err
		}
		undo = append(undo, func() error { return m.saveProjectionTarget(rollbackCtx, before, now) })
	}
	if err := m.writeProjectSnapshotLocked(&next, updated); err != nil {
		return err
	}
	undo = append(undo, func() error { return m.writeProjectSnapshotLocked(p, mounts) })
	return m.store.UpdateProject(ctx, &next)
}

func (m *Manager) restoredMount(ctx context.Context, mt *contracts.ProjectMountRecord, target string) (*contracts.ProjectMountRecord, error) {
	origin, originKey, err := m.validateManagedRepoPath(mt.OriginRootPath)
	if err != nil {
		return nil, err
	}
	path, key, err := m.validateManagedRepoPath(target)
	if err != nil {
		return nil, err
	}
	next := *mt
	next.Status = contracts.MountStatusActive
	next.ActiveWorktreeBranch = ""
	next.IsWorktree = key != originKey
	if next.IsWorktree {
		if err := m.verifyWorktreeBelongsToOrigin(ctx, origin, path, key); err != nil {
			return nil, err
		}
		// 子目录也会继承 Git common dir，不能把它当作独立工作树。
		top, ok := runGitShort(ctx, path, "rev-parse", "--show-toplevel")
		if !ok || NormalizePathKey(top) != key {
			return nil, fmt.Errorf("%w: not a worktree root %q", contracts.ErrPreconditionFailed, path)
		}
		next.ActiveWorktreeBranch = detectGitBranch(ctx, path)
	} else {
		path = origin
	}
	next.ActiveTargetPath = path
	next.GitCommonDir = detectGitCommonDir(ctx, path)
	if mt.GitCommonDir != "" && NormalizePathKey(mt.GitCommonDir) != NormalizePathKey(next.GitCommonDir) {
		return nil, fmt.Errorf("%w: repository identity changed for mount %q", contracts.ErrPreconditionFailed, mt.MountID)
	}
	return &next, nil
}

func (m *Manager) saveProjectionTarget(ctx context.Context, mt *contracts.ProjectMountRecord, now int64) error {
	rev := &contracts.ProjectMountRevisionRecord{
		RevisionID: m.newID(), ProjectID: mt.ProjectID, MountID: mt.MountID, MountAlias: mt.MountAlias,
		TargetPath: mt.ActiveTargetPath, WorktreeBranch: mt.ActiveWorktreeBranch,
		Action: contracts.MountRevisionActionSwitchWorktree, EffectiveFromUnixMs: now,
	}
	return m.store.UpdateProjectMountTarget(ctx, mt.MountID, mt.ActiveTargetPath, mt.ActiveWorktreeBranch, mt.GitCommonDir, mt.IsWorktree, mt.Status, now, now, rev)
}
