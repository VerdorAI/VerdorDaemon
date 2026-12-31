package project

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出挂载健康巡检方法
// ==============================

// CheckMountsHealth 巡检指定虚拟项目（projectID 为空时巡检全量非 detached 挂载）的目标物理目录可达性。
//
// 目标目录不可达或不再为目录时，将挂载状态更新为 [contracts.MountStatusMissing] 并记录问题项；
// 当此前标为 missing 的目录重新恢复可达时，自动将其状态恢复为 [contracts.MountStatusActive]；
// 状态发生变更的虚拟项目会同步刷新只读诊断快照 .verdor-project.json。
func (m *Manager) CheckMountsHealth(ctx context.Context, projectID string) ([]contracts.ProjectHealthIssue, error) {
	projectID = strings.TrimSpace(projectID)

	var (
		mounts []*contracts.ProjectMountRecord
		err    error
	)
	if projectID != "" {
		proj, projErr := m.store.GetProject(ctx, projectID)
		if projErr != nil {
			return nil, projErr
		}
		mounts, err = m.store.ListProjectMounts(ctx, projectID, false)
		if err != nil {
			return nil, err
		}
		if m.hasRecoverablePromoteBackup(proj.ProjectionDir) {
			m.topoMu.Lock()
			freshMounts, listErr := m.store.ListProjectMounts(ctx, proj.ProjectID, false)
			if listErr == nil {
				m.recoverPromoteBackupsLocked(ctx, proj, freshMounts)
				mounts = freshMounts
			}
			m.topoMu.Unlock()
		}
	} else {
		mounts, err = m.store.ListActiveProjectMounts(ctx)
		if err != nil {
			return nil, err
		}
		mountsByProj := make(map[string][]*contracts.ProjectMountRecord)
		for _, mt := range mounts {
			if mt == nil || mt.Status == contracts.MountStatusDetached {
				continue
			}
			mountsByProj[mt.ProjectID] = append(mountsByProj[mt.ProjectID], mt)
		}
		for pid := range mountsByProj {
			proj, projErr := m.store.GetProject(ctx, pid)
			if projErr != nil || proj == nil {
				continue
			}
			if m.hasRecoverablePromoteBackup(proj.ProjectionDir) {
				m.topoMu.Lock()
				if freshMounts, listErr := m.store.ListProjectMounts(ctx, pid, false); listErr == nil {
					m.recoverPromoteBackupsLocked(ctx, proj, freshMounts)
				}
				m.topoMu.Unlock()
			}
		}
	}

	var (
		issues      []contracts.ProjectHealthIssue
		dirtyProjID = make(map[string]struct{})
	)

	for _, mount := range mounts {
		if mount == nil || mount.Status == contracts.MountStatusDetached {
			continue
		}

		var (
			healthy bool
			reason  string
		)
		if mount.IsTempClone() {
			linfo, lstatErr := os.Lstat(mount.ActiveTargetPath)
			reparse, rpErr := false, error(nil)
			if lstatErr == nil {
				reparse, rpErr = isReparsePoint(mount.ActiveTargetPath)
			}
			healthy = lstatErr == nil && linfo.IsDir() && linfo.Mode()&os.ModeSymlink == 0 && rpErr == nil && !reparse
			if !healthy {
				if lstatErr == nil && (linfo.Mode()&os.ModeSymlink != 0 || reparse) {
					reason = "temp_clone mount path must be a real directory, not a symlink or reparse point"
				} else if rpErr != nil {
					reason = rpErr.Error()
				} else {
					reason = healthFailureReason(lstatErr, linfo)
				}
			}
		} else {
			info, statErr := os.Stat(mount.ActiveTargetPath)
			healthy = statErr == nil && info.IsDir()
			if !healthy {
				reason = healthFailureReason(statErr, info)
			}
		}

		if !healthy {
			if mount.Status != contracts.MountStatusMissing {
				if err := m.store.UpdateProjectMountStatus(ctx, mount.MountID, contracts.MountStatusMissing); err != nil {
					return nil, err
				}
				dirtyProjID[mount.ProjectID] = struct{}{}
			}
			issues = append(issues, contracts.ProjectHealthIssue{
				ProjectID:  mount.ProjectID,
				MountID:    mount.MountID,
				MountAlias: mount.MountAlias,
				RepoID:     mount.RepoID,
				TargetPath: mount.ActiveTargetPath,
				Status:     contracts.MountStatusMissing,
				Reason:     reason,
			})
			continue
		}

		if mount.Status != contracts.MountStatusActive {
			if err := m.store.UpdateProjectMountStatus(ctx, mount.MountID, contracts.MountStatusActive); err != nil {
				return nil, err
			}
			dirtyProjID[mount.ProjectID] = struct{}{}
		}
	}

	for pid := range dirtyProjID {
		m.topoMu.Lock()
		_ = m.refreshProjectSnapshotLocked(ctx, pid)
		m.topoMu.Unlock()
	}

	return issues, nil
}

// ==============================
// 私有健康巡检诊断原因辅助函数
// ==============================

func healthFailureReason(statErr error, info os.FileInfo) string {
	if statErr != nil {
		if errors.Is(statErr, os.ErrNotExist) {
			return fmt.Sprintf("ENOENT: %v", statErr)
		}
		return statErr.Error()
	}
	if info != nil && !info.IsDir() {
		return "ENOTDIR: target path is no longer a directory"
	}
	return "target path is unreachable"
}
