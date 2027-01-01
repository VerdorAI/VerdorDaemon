package project

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出虚拟工作区批量追加至独占对话方法（design/0051）
// ==============================

var _ contracts.WorkspaceAdder = (*Manager)(nil)

// AddWorkspaceToSession 只向独占投影的主对话追加缺项（design/0051 §2.4）。
// 锁序为拓扑、会话归属、单次数据库写入。通知由调用者在释放锁后发送。
func (m *Manager) AddWorkspaceToSession(ctx context.Context, in contracts.AddWorkspaceInput) (*contracts.AddWorkspaceResult, error) {
	in.SessionID = strings.TrimSpace(in.SessionID)
	in.ExpectedProjectID = strings.TrimSpace(in.ExpectedProjectID)
	in.WorkspaceID = strings.TrimSpace(in.WorkspaceID)
	if in.SessionID == "" || in.ExpectedProjectID == "" || in.WorkspaceID == "" || in.ExpectedRevision == 0 {
		return nil, fmt.Errorf("%w: session, expected project, workspace and revision required", contracts.ErrInvalidArgument)
	}
	guard, ok := m.store.(contracts.SessionBindingGuard)
	if !ok {
		return nil, contracts.ErrUnsupported
	}
	m.topoMu.Lock()
	defer m.topoMu.Unlock()
	if err := m.checkProjectNotDeleting(in.ExpectedProjectID); err != nil {
		return nil, err
	}
	var result *contracts.AddWorkspaceResult
	err := guard.WithStableSessionBindings(func() error {
		rec, err := m.store.GetSession(ctx, in.SessionID)
		if err != nil {
			return err
		}
		if rec.SubSessionDepth != 0 || rec.ParentSessionID != "" {
			return contracts.NewCodedError(
				contracts.ErrSubSessionPreset,
				contracts.ReasonSubSessionPresetForbidden,
				"subsession cannot apply workspace presets directly",
				nil,
			)
		}
		if rec.ArchivedUnixMs != 0 {
			return contracts.NewCodedError(
				contracts.ErrPreconditionFailed,
				contracts.ReasonSessionArchivedReadOnly,
				"archived session is read-only",
				nil,
			)
		}
		if rec.ProjectID != in.ExpectedProjectID {
			return fmt.Errorf("%w: session project changed", contracts.ErrPreconditionFailed)
		}
		peers, total, err := m.store.ListSessionsByProject(ctx, rec.ProjectID, 1, 0)
		if err != nil {
			return err
		}
		if total != 1 || len(peers) != 1 || peers[0].SessionID != in.SessionID {
			return fmt.Errorf("%w: shared project", contracts.ErrPreconditionFailed)
		}
		preset, err := m.getWorkspacePresetLocked(ctx, in.WorkspaceID, in.ExpectedRevision)
		if err != nil {
			return err
		}
		if len(preset.RepoIDs) == 0 {
			return fmt.Errorf("%w: workspace preset %q has no projects", contracts.ErrPreconditionFailed, preset.WorkspaceID)
		}
		details, err := m.GetProject(ctx, rec.ProjectID)
		if err != nil {
			return err
		}
		if details.Project.ArchivedUnixMs != 0 {
			return fmt.Errorf("%w: archived project", contracts.ErrPreconditionFailed)
		}
		result, err = m.appendPresetLocked(ctx, details, preset.RepoIDs)
		return err
	})
	return result, err
}

// ==============================
// 私有预设成员预检与批量挂载回滚辅助
// ==============================

// appendPresetLocked 完整预检后才写入。多个别名或工作树只计一个已有成员，不改原挂载。
func (m *Manager) appendPresetLocked(ctx context.Context, details *contracts.ProjectDetails, ids []string) (*contracts.AddWorkspaceResult, error) {
	result := &contracts.AddWorkspaceResult{Details: details}
	pending := make([]*contracts.RegisteredRepoRecord, 0, len(ids))
	for _, id := range ids {
		repo, err := m.store.GetRegisteredRepo(ctx, id)
		if errors.Is(err, contracts.ErrNotFound) {
			return nil, contracts.NewCodedError(
				contracts.ErrPreconditionFailed,
				contracts.ReasonProjectRepoNotFound,
				fmt.Sprintf("unregistered repo %q", id),
				map[string]string{"repo_name": id},
			)
		}
		if err != nil {
			return nil, err
		}
		_, key, err := m.validateManagedRepoPath(repo.OriginRootPath)
		if err != nil {
			return nil, fmt.Errorf("%w: unavailable repo %q", contracts.ErrPreconditionFailed, id)
		}
		present := false
		for _, mt := range details.Mounts {
			if mt.Status == contracts.MountStatusDetached || (mt.RepoID != "" && mt.RepoID != id) {
				continue
			}
			sameRoot := NormalizePathKey(mt.OriginRootPath) == key
			if mt.RepoID == "" && !sameRoot {
				continue
			}
			// 健康巡检与点击之间工作树或投影链接可能已消失，不能仅凭旧状态跳过。
			link := filepath.Join(details.Project.ProjectionDir, mt.MountAlias)
			linked, linkErr := os.Stat(link)
			target, targetErr := os.Stat(mt.ActiveTargetPath)
			if !sameRoot || mt.Status != contracts.MountStatusActive || linkErr != nil || targetErr != nil || !target.IsDir() || !os.SameFile(linked, target) {
				return nil, fmt.Errorf("%w: repair existing mount for repo %q", contracts.ErrPreconditionFailed, id)
			}
			present = true
		}
		if present {
			result.ExistingRepoIDs = append(result.ExistingRepoIDs, id)
		} else {
			pending = append(pending, repo)
		}
	}
	if len(pending) == 0 {
		return result, nil
	}
	var err error
	for _, repo := range pending {
		var mount *contracts.ProjectMountRecord
		mount, err = m.attachMountLocked(ctx, details.Project, repo, "", "", "", false)
		if err != nil {
			break
		}
		result.Added = append(result.Added, mount)
		details.Mounts = append(details.Mounts, mount)
	}
	if err == nil {
		err = m.syncProjectLayoutAndSnapshotLocked(ctx, details.Project, details.Mounts)
	}
	if err == nil {
		return result, nil
	}
	if len(result.Added) == 0 {
		return nil, err
	}
	if rollbackErr := m.rollbackMountBatchLocked(ctx, details.Project, result.Added); rollbackErr != nil {
		// 仅通知复查后确实残留的挂载。读回失败时由客户端主动核对。
		unknown := errors.Join(contracts.ErrMountOutcomeUnknown, err, rollbackErr)
		checkCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		actual, readErr := m.GetProject(checkCtx, details.Project.ProjectID)
		if readErr != nil {
			return nil, errors.Join(unknown, readErr)
		}
		residual := &contracts.AddWorkspaceResult{Details: actual}
		for _, added := range result.Added {
			for _, mt := range actual.Mounts {
				if added.MountID == mt.MountID {
					residual.Added = append(residual.Added, mt)
				}
			}
		}
		return residual, unknown
	}
	return nil, err
}
