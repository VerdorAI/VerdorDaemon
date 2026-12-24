//go:build unix

package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// Mock ProjectManager 测试替身（零依赖 internal/project）
// ==============================

type mockProjectManager struct {
	mu           sync.Mutex
	projBaseDir  string
	writeChecker contracts.ActiveWriteChecker

	nextRepoSeq  int
	nextProjSeq  int
	nextMountSeq int

	repos    map[string]*contracts.RegisteredRepoRecord
	projects map[string]*contracts.ProjectDetails

	attachCalls int
	detachCalls int
	switchCalls int
}

func newMockProjectManager(baseDir string) *mockProjectManager {
	return &mockProjectManager{
		projBaseDir: baseDir,
		repos:       make(map[string]*contracts.RegisteredRepoRecord),
		projects:    make(map[string]*contracts.ProjectDetails),
	}
}

func (m *mockProjectManager) SetActiveWriteChecker(checker contracts.ActiveWriteChecker) {
	m.mu.Lock()
	m.writeChecker = checker
	m.mu.Unlock()
}

func (m *mockProjectManager) RegisterRepo(_ context.Context, req contracts.RegisterRepoInput) (*contracts.RegisteredRepoRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if strings.TrimSpace(req.OriginRootPath) == "" {
		return nil, fmt.Errorf("%w: origin_root_path required", contracts.ErrInvalidArgument)
	}
	m.nextRepoSeq++
	id := fmt.Sprintf("repo_%d", m.nextRepoSeq)
	name := strings.TrimSpace(req.DisplayName)
	if name == "" {
		name = filepath.Base(req.OriginRootPath)
	}
	now := time.Now().UnixMilli()
	rec := &contracts.RegisteredRepoRecord{
		RepoID:            id,
		DisplayName:       name,
		OriginRootPath:    req.OriginRootPath,
		NormalizedPathKey: filepath.Clean(req.OriginRootPath),
		Description:       req.Description,
		Tags:              append([]string(nil), req.Tags...),
		CreatedUnixMs:     now,
		UpdatedUnixMs:     now,
	}
	m.repos[id] = rec
	cp := *rec
	return &cp, nil
}

func (m *mockProjectManager) ListRegisteredRepos(_ context.Context, query string) ([]*contracts.RegisteredRepoRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	q := strings.ToLower(strings.TrimSpace(query))
	out := make([]*contracts.RegisteredRepoRecord, 0, len(m.repos))
	for _, r := range m.repos {
		if q != "" && !strings.Contains(strings.ToLower(r.DisplayName+" "+r.OriginRootPath+" "+r.Description), q) {
			continue
		}
		cp := *r
		out = append(out, &cp)
	}
	return out, nil
}

func (m *mockProjectManager) UpdateRegisteredRepo(_ context.Context, req contracts.UpdateRegisteredRepoInput) (*contracts.RegisteredRepoRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	rec, ok := m.repos[req.RepoID]
	if !ok {
		return nil, contracts.ErrNotFound
	}
	if req.DisplayName != "" {
		rec.DisplayName = req.DisplayName
	}
	if req.OriginRootPath != "" {
		rec.OriginRootPath = req.OriginRootPath
		rec.NormalizedPathKey = filepath.Clean(req.OriginRootPath)
	}
	rec.Description = req.Description
	if req.UpdateTags {
		rec.Tags = append([]string(nil), req.Tags...)
	}
	rec.UpdatedUnixMs = time.Now().UnixMilli()
	cp := *rec
	return &cp, nil
}

func (m *mockProjectManager) UnregisterRepo(_ context.Context, repoID string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.repos[repoID]; !ok {
		return false, contracts.ErrNotFound
	}
	delete(m.repos, repoID)
	return true, nil
}

func (m *mockProjectManager) BatchUpdateRepoTags(_ context.Context, repoIDs, addTagIDs, removeTagIDs []string) (*contracts.BatchUpdateRepoTagsResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(repoIDs) == 0 || len(repoIDs) > contracts.MaxBatchTargets {
		return nil, contracts.ErrInvalidArgument
	}
	res := &contracts.BatchUpdateRepoTagsResult{}
	for _, rid := range repoIDs {
		if _, ok := m.repos[strings.TrimSpace(rid)]; !ok {
			continue
		}
		res.UpdatedCount++
		res.UpdatedRepoIDs = append(res.UpdatedRepoIDs, strings.TrimSpace(rid))
	}
	return res, nil
}

func (m *mockProjectManager) CreateProject(_ context.Context, displayName string, initialRepoIDs []string) (*contracts.ProjectDetails, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.nextProjSeq++
	id := fmt.Sprintf("proj_%d", m.nextProjSeq)
	hash := fmt.Sprintf("%016x", m.nextProjSeq)
	projDir := filepath.Join(m.projBaseDir, hash)
	_ = os.MkdirAll(projDir, 0o700)
	now := time.Now().UnixMilli()

	var mounts []*contracts.ProjectMountRecord
	for i, repoID := range initialRepoIDs {
		repo, ok := m.repos[repoID]
		if !ok {
			return nil, fmt.Errorf("%w: repo %q", contracts.ErrNotFound, repoID)
		}
		m.nextMountSeq++
		mounts = append(mounts, &contracts.ProjectMountRecord{
			MountID:          fmt.Sprintf("mnt_%d", m.nextMountSeq),
			ProjectID:        id,
			RepoID:           repo.RepoID,
			MountAlias:       repo.DisplayName,
			OriginRootPath:   repo.OriginRootPath,
			ActiveTargetPath: repo.OriginRootPath,
			GitCommonDir:     filepath.Join(repo.OriginRootPath, ".git"),
			SortOrder:        int32(i),
			Status:           contracts.MountStatusActive,
			AttachedUnixMs:   now,
		})
	}
	layout := computeLayoutMode(mounts)
	details := &contracts.ProjectDetails{
		Project: &contracts.ProjectRecord{
			ProjectID:     id,
			ProjectHash:   hash,
			DisplayName:   displayName,
			LayoutMode:    layout,
			ProjectionDir: projDir,
			CreatedUnixMs: now,
			UpdatedUnixMs: now,
		},
		Mounts: mounts,
	}
	m.projects[id] = details
	return cloneProjectDetails(details), nil
}

func (m *mockProjectManager) ListProjects(_ context.Context, includeArchived bool, limit, offset uint32) ([]*contracts.ProjectDetails, uint32, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var list []*contracts.ProjectDetails
	for _, d := range m.projects {
		if !includeArchived && d.Project.ArchivedUnixMs > 0 {
			continue
		}
		list = append(list, cloneProjectDetails(d))
	}
	total := uint32(len(list))
	if offset >= total {
		return nil, total, nil
	}
	end := total
	if limit > 0 && offset+limit < end {
		end = offset + limit
	}
	return list[offset:end], total, nil
}

func (m *mockProjectManager) GetProject(_ context.Context, projectID string) (*contracts.ProjectDetails, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	d, ok := m.projects[projectID]
	if !ok {
		return nil, contracts.ErrNotFound
	}
	return cloneProjectDetails(d), nil
}

func (m *mockProjectManager) RenameProject(_ context.Context, projectID, displayName string) (*contracts.ProjectDetails, error) {
	pid := strings.TrimSpace(projectID)
	nextName := strings.TrimSpace(displayName)
	if pid == "" || nextName == "" {
		return nil, contracts.ErrInvalidArgument
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	d, ok := m.projects[pid]
	if !ok {
		return nil, contracts.ErrNotFound
	}
	if d.Project.ArchivedUnixMs != 0 {
		return nil, contracts.ErrPreconditionFailed
	}
	if strings.TrimSpace(d.Project.DisplayName) != nextName {
		d.Project.DisplayName = nextName
		d.Project.UpdatedUnixMs = time.Now().UnixMilli()
	}
	return cloneProjectDetails(d), nil
}

func (m *mockProjectManager) DeleteProject(_ context.Context, projectID string, archiveOnly bool) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	d, ok := m.projects[projectID]
	if !ok {
		return false, contracts.ErrNotFound
	}
	if archiveOnly {
		d.Project.ArchivedUnixMs = time.Now().UnixMilli()
		return true, nil
	}
	delete(m.projects, projectID)
	return true, nil
}

func (m *mockProjectManager) AttachProjectMount(_ context.Context, req contracts.AttachProjectMountInput) (*contracts.ProjectDetails, *contracts.ProjectMountRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	d, ok := m.projects[req.ProjectID]
	if !ok {
		return nil, nil, contracts.ErrNotFound
	}
	repo, ok := m.repos[req.RepoID]
	if !ok {
		return nil, nil, fmt.Errorf("%w: repo %q not registered", os.ErrPermission, req.RepoID)
	}
	m.nextMountSeq++
	alias := req.MountAlias
	if alias == "" {
		alias = repo.DisplayName
	}
	target := repo.OriginRootPath
	isWT := false
	if req.WorktreePath != "" {
		target = req.WorktreePath
		isWT = true
	}
	mount := &contracts.ProjectMountRecord{
		MountID:              fmt.Sprintf("mnt_%d", m.nextMountSeq),
		ProjectID:            req.ProjectID,
		RepoID:               repo.RepoID,
		MountAlias:           alias,
		OriginRootPath:       repo.OriginRootPath,
		ActiveTargetPath:     target,
		ActiveWorktreeBranch: req.WorktreeBranch,
		GitCommonDir:         filepath.Join(repo.OriginRootPath, ".git"),
		IsWorktree:           isWT,
		SortOrder:            int32(len(d.Mounts)),
		Status:               contracts.MountStatusActive,
		AttachedUnixMs:       time.Now().UnixMilli(),
	}
	d.Mounts = append(d.Mounts, mount)
	d.Project.LayoutMode = computeLayoutMode(d.Mounts)
	d.Project.UpdatedUnixMs = time.Now().UnixMilli()
	m.attachCalls++
	cpMount := *mount
	return cloneProjectDetails(d), &cpMount, nil
}

func (m *mockProjectManager) DetachProjectMount(ctx context.Context, projectID, mountID string, force bool) (*contracts.ProjectDetails, error) {
	m.mu.Lock()
	checker := m.writeChecker
	m.mu.Unlock()

	if !force && checker != nil {
		active, turnID, err := checker(ctx, projectID, mountID)
		if err != nil {
			return nil, err
		}
		if active {
			return nil, fmt.Errorf("%w: active turn %q is writing to project %q", contracts.ErrPreconditionFailed, turnID, projectID)
		}
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	d, ok := m.projects[projectID]
	if !ok {
		return nil, contracts.ErrNotFound
	}
	found := false
	for _, mt := range d.Mounts {
		if mt.MountID == mountID && mt.Status != contracts.MountStatusDetached {
			mt.Status = contracts.MountStatusDetached
			mt.DetachedUnixMs = time.Now().UnixMilli()
			found = true
			break
		}
	}
	if !found {
		return nil, contracts.ErrNotFound
	}
	d.Project.LayoutMode = computeLayoutMode(d.Mounts)
	d.Project.UpdatedUnixMs = time.Now().UnixMilli()
	m.detachCalls++
	return cloneProjectDetails(d), nil
}

func (m *mockProjectManager) SwitchMountWorktree(ctx context.Context, req contracts.SwitchMountWorktreeInput) (*contracts.ProjectDetails, *contracts.ProjectMountRecord, error) {
	m.mu.Lock()
	checker := m.writeChecker
	m.mu.Unlock()

	if !req.Force && checker != nil {
		active, turnID, err := checker(ctx, req.ProjectID, req.MountID)
		if err != nil {
			return nil, nil, err
		}
		if active {
			return nil, nil, fmt.Errorf("%w: active turn %q is writing to project %q", contracts.ErrPreconditionFailed, turnID, req.ProjectID)
		}
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	d, ok := m.projects[req.ProjectID]
	if !ok {
		return nil, nil, contracts.ErrNotFound
	}
	for _, mt := range d.Mounts {
		if mt.MountID == req.MountID && mt.Status != contracts.MountStatusDetached {
			switch {
			case req.ResetToOrigin:
				mt.ActiveTargetPath = mt.OriginRootPath
				mt.ActiveWorktreeBranch = ""
				mt.IsWorktree = false
			case req.CreateBranch != "":
				mt.ActiveTargetPath = mt.OriginRootPath + "-wt-" + req.CreateBranch
				mt.ActiveWorktreeBranch = req.CreateBranch
				mt.IsWorktree = true
			default:
				mt.ActiveTargetPath = req.TargetWorktreePath
				mt.ActiveWorktreeBranch = "wt-switched"
				mt.IsWorktree = true
			}
			d.Project.UpdatedUnixMs = time.Now().UnixMilli()
			m.switchCalls++
			cpMount := *mt
			return cloneProjectDetails(d), &cpMount, nil
		}
	}
	return nil, nil, contracts.ErrNotFound
}

func (m *mockProjectManager) TranslateProjectPaths(
	ctx context.Context,
	projectID string,
	direction corev1.PathTranslateDirection,
	paths []string,
	atUnixMs int64,
) ([]contracts.PathTranslationResult, error) {
	out := make([]contracts.PathTranslationResult, 0, len(paths))
	for _, p := range paths {
		var (
			res contracts.PathTranslationResult
			err error
		)
		if direction == corev1.PathTranslateDirection_PATH_TRANSLATE_DIRECTION_REAL_TO_VIRTUAL {
			res, err = m.TranslateRealToVirtual(ctx, projectID, p)
		} else {
			res, err = m.TranslateVirtualToReal(ctx, projectID, p, atUnixMs)
		}
		if err != nil {
			return nil, err
		}
		out = append(out, res)
	}
	return out, nil
}

func (m *mockProjectManager) TranslateVirtualToReal(_ context.Context, projectID, inputPath string, _ int64) (contracts.PathTranslationResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	d, ok := m.projects[projectID]
	if !ok {
		return contracts.PathTranslationResult{InputPath: inputPath, TranslatedPath: inputPath}, nil
	}
	projPrefix := filepath.Clean(d.Project.ProjectionDir) + string(filepath.Separator)
	rel := inputPath
	if strings.HasPrefix(inputPath, projPrefix) {
		rel = strings.TrimPrefix(inputPath, projPrefix)
	}
	for _, mt := range d.Mounts {
		if mt.Status == contracts.MountStatusDetached {
			continue
		}
		if rel == mt.MountAlias {
			return contracts.PathTranslationResult{
				InputPath:      inputPath,
				TranslatedPath: mt.ActiveTargetPath,
				MountID:        mt.MountID,
				MountAlias:     mt.MountAlias,
				Matched:        true,
			}, nil
		}
		prefix := mt.MountAlias + "/"
		if strings.HasPrefix(rel, prefix) {
			sub := strings.TrimPrefix(rel, prefix)
			return contracts.PathTranslationResult{
				InputPath:      inputPath,
				TranslatedPath: filepath.Join(mt.ActiveTargetPath, filepath.FromSlash(sub)),
				MountID:        mt.MountID,
				MountAlias:     mt.MountAlias,
				Matched:        true,
			}, nil
		}
	}
	return contracts.PathTranslationResult{InputPath: inputPath, TranslatedPath: inputPath}, nil
}

func (m *mockProjectManager) TranslateRealToVirtual(_ context.Context, projectID, inputPath string) (contracts.PathTranslationResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	d, ok := m.projects[projectID]
	if !ok {
		return contracts.PathTranslationResult{InputPath: inputPath, TranslatedPath: inputPath}, nil
	}
	cleaned := filepath.Clean(inputPath)
	for _, mt := range d.Mounts {
		if mt.Status == contracts.MountStatusDetached {
			continue
		}
		base := filepath.Clean(mt.ActiveTargetPath)
		if cleaned == base {
			return contracts.PathTranslationResult{
				InputPath:      inputPath,
				TranslatedPath: mt.MountAlias,
				MountID:        mt.MountID,
				MountAlias:     mt.MountAlias,
				Matched:        true,
			}, nil
		}
		if strings.HasPrefix(cleaned, base+string(filepath.Separator)) {
			sub := strings.TrimPrefix(cleaned, base+string(filepath.Separator))
			return contracts.PathTranslationResult{
				InputPath:      inputPath,
				TranslatedPath: filepath.ToSlash(filepath.Join(mt.MountAlias, sub)),
				MountID:        mt.MountID,
				MountAlias:     mt.MountAlias,
				Matched:        true,
			}, nil
		}
	}
	return contracts.PathTranslationResult{InputPath: inputPath, TranslatedPath: inputPath}, nil
}

func (m *mockProjectManager) ResolveAuthorizedMountPath(_ context.Context, _ string) (string, *contracts.ProjectMountRecord, string, error) {
	return "", nil, "", contracts.ErrNotFound
}

func (m *mockProjectManager) EnsureLegacyWorkspaceProject(_ context.Context, workspaceRoot, worktreePath, worktreeBranch string) (*contracts.ProjectDetails, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.nextProjSeq++
	m.nextMountSeq++
	id := fmt.Sprintf("proj_legacy_%d", m.nextProjSeq)
	hash := fmt.Sprintf("%016x", 1000+m.nextProjSeq)
	projDir := filepath.Join(m.projBaseDir, hash)
	_ = os.MkdirAll(projDir, 0o700)
	now := time.Now().UnixMilli()

	target := workspaceRoot
	isWT := false
	if worktreePath != "" {
		target = worktreePath
		isWT = true
	}
	mount := &contracts.ProjectMountRecord{
		MountID:              fmt.Sprintf("mnt_%d", m.nextMountSeq),
		ProjectID:            id,
		MountAlias:           filepath.Base(workspaceRoot),
		OriginRootPath:       workspaceRoot,
		ActiveTargetPath:     target,
		ActiveWorktreeBranch: worktreeBranch,
		GitCommonDir:         filepath.Join(workspaceRoot, ".git"),
		IsWorktree:           isWT,
		Status:               contracts.MountStatusActive,
		AttachedUnixMs:       now,
	}
	details := &contracts.ProjectDetails{
		Project: &contracts.ProjectRecord{
			ProjectID:     id,
			ProjectHash:   hash,
			DisplayName:   filepath.Base(workspaceRoot),
			LayoutMode:    contracts.ProjectLayoutSingle,
			ProjectionDir: projDir,
			CreatedUnixMs: now,
			UpdatedUnixMs: now,
		},
		Mounts: []*contracts.ProjectMountRecord{mount},
	}
	m.projects[id] = details
	return cloneProjectDetails(details), nil
}

func (m *mockProjectManager) BuildRegisteredReposSummary(_ context.Context) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.repos) == 0 {
		return "Registered project library: (empty)", nil
	}
	var lines []string
	lines = append(lines, "Registered project library (request_project_mount whitelist):")
	for _, r := range m.repos {
		lines = append(lines, fmt.Sprintf("- %s (%s): %s", r.RepoID, r.DisplayName, r.Description))
	}
	return strings.Join(lines, "\n"), nil
}

func (m *mockProjectManager) CheckMountsHealth(_ context.Context, _ string) ([]contracts.ProjectHealthIssue, error) {
	return nil, nil
}

func computeLayoutMode(mounts []*contracts.ProjectMountRecord) string {
	active := 0
	for _, mt := range mounts {
		if mt != nil && mt.Status != contracts.MountStatusDetached {
			active++
		}
	}
	switch {
	case active == 0:
		return contracts.ProjectLayoutEmpty
	case active == 1:
		return contracts.ProjectLayoutSingle
	default:
		return contracts.ProjectLayoutMulti
	}
}

func cloneProjectDetails(d *contracts.ProjectDetails) *contracts.ProjectDetails {
	if d == nil {
		return nil
	}
	var projCopy *contracts.ProjectRecord
	if d.Project != nil {
		p := *d.Project
		projCopy = &p
	}
	mounts := make([]*contracts.ProjectMountRecord, 0, len(d.Mounts))
	for _, mt := range d.Mounts {
		if mt != nil {
			cp := *mt
			mounts = append(mounts, &cp)
		}
	}
	return &contracts.ProjectDetails{Project: projCopy, Mounts: mounts}
}

type fakeNoticeStream struct {
	corev1.NoticeService_WatchNoticesServer
	ctx    context.Context
	frames chan *corev1.NoticeFrame
}

func newFakeNoticeStream(ctx context.Context) *fakeNoticeStream {
	return &fakeNoticeStream{
		ctx:    ctx,
		frames: make(chan *corev1.NoticeFrame, 128),
	}
}

func (s *fakeNoticeStream) Context() context.Context { return s.ctx }
func (s *fakeNoticeStream) Send(f *corev1.NoticeFrame) error {
	s.frames <- f
	return nil
}

func waitNoticeFrame(t *testing.T, stream *fakeNoticeStream, match func(*corev1.NoticeFrame) bool) *corev1.NoticeFrame {
	t.Helper()
	deadline := time.After(3 * time.Second)
	for {
		select {
		case f := <-stream.frames:
			if match(f) {
				return f
			}
		case <-deadline:
			t.Fatal("timed out waiting for expected NoticeFrame")
		}
	}
}

// ==============================
// 虚拟项目集成测试
// ==============================

func TestProjectServerAllTwelveRPCsAndNilGuard(t *testing.T) {
	ctx := context.Background()

	// 1. pm == nil 时返回 Unimplemented。
	unimplSrv := NewProjectServer(nil, nil, nil)
	if _, err := unimplSrv.ListRegisteredRepos(ctx, &corev1.ListRegisteredReposRequest{}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("expected Unimplemented when pm is nil, got %v", err)
	}
	if _, err := unimplSrv.CreateProject(ctx, &corev1.CreateProjectRequest{}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("expected Unimplemented when pm is nil, got %v", err)
	}

	pm := newMockProjectManager(t.TempDir())
	bus := NewNoticeBus("epoch-proj-12", time.Hour)
	defer bus.Close()
	store := newMemStore()
	pool := NewDaemonCorePool(CorePoolConfig{
		Store:     store,
		NoticeBus: bus,
	}, WithProjectManager(pm))
	defer func() { _ = pool.Close(ctx) }()

	srv := NewProjectServer(pm, bus, pool)

	watchCtx, watchCancel := context.WithCancel(ctx)
	defer watchCancel()
	noticeStream := newFakeNoticeStream(watchCtx)
	go func() { _ = bus.WatchNotices(&corev1.WatchNoticesRequest{}, noticeStream) }()
	// 消费首帧心跳确认流就绪。
	waitNoticeFrame(t, noticeStream, func(f *corev1.NoticeFrame) bool { return f.GetHeartbeat() != nil })

	repoADir := t.TempDir()
	// RPC 1: RegisterRepo
	regResp, err := srv.RegisterRepo(ctx, &corev1.RegisterRepoRequest{
		OriginRootPath: repoADir,
		DisplayName:    "repo-a",
		Description:    "backend service",
		Tags:           []string{"go"},
	})
	if err != nil || regResp.GetRepo().GetRepoId() == "" {
		t.Fatalf("RegisterRepo failed: %v %v", regResp, err)
	}
	repoID := regResp.GetRepo().GetRepoId()

	// RPC 2: ListRegisteredRepos
	listReposResp, err := srv.ListRegisteredRepos(ctx, &corev1.ListRegisteredReposRequest{Query: "backend"})
	if err != nil || len(listReposResp.GetRepos()) != 1 {
		t.Fatalf("ListRegisteredRepos failed: %v %v", listReposResp, err)
	}

	// RPC 3: UpdateRegisteredRepo
	updResp, err := srv.UpdateRegisteredRepo(ctx, &corev1.UpdateRegisteredRepoRequest{
		RepoId:      repoID,
		DisplayName: "repo-alpha",
		Description: "updated desc",
		Tags:        []string{"go", "core"},
		UpdateTags:  true,
	})
	if err != nil || updResp.GetRepo().GetDisplayName() != "repo-alpha" || len(updResp.GetRepo().GetTags()) != 2 {
		t.Fatalf("UpdateRegisteredRepo failed: %v %v", updResp, err)
	}

	// RPC 5: CreateProject (0 挂载)
	createProjResp, err := srv.CreateProject(ctx, &corev1.CreateProjectRequest{
		DisplayName: "Empty Sandbox",
	})
	if err != nil || createProjResp.GetProject().GetLayoutMode() != contracts.ProjectLayoutEmpty {
		t.Fatalf("CreateProject failed: %v %v", createProjResp, err)
	}
	projID := createProjResp.GetProject().GetProjectId()
	projDir := createProjResp.GetProject().GetProjectionDir()

	// RPC 6: ListProjects
	listProjResp, err := srv.ListProjects(ctx, &corev1.ListProjectsRequest{})
	if err != nil || listProjResp.GetTotal() != 1 {
		t.Fatalf("ListProjects failed: %v %v", listProjResp, err)
	}

	// RPC 7: GetProject
	getProjResp, err := srv.GetProject(ctx, &corev1.GetProjectRequest{ProjectId: projID})
	if err != nil || getProjResp.GetProject().GetProjectId() != projID {
		t.Fatalf("GetProject failed: %v %v", getProjResp, err)
	}

	// RPC 9: AttachProjectMount + 广播 Notice
	attachResp, err := srv.AttachProjectMount(ctx, &corev1.AttachProjectMountRequest{
		ProjectId: projID,
		RepoId:    repoID,
	})
	if err != nil || attachResp.GetMount().GetMountAlias() != "repo-alpha" {
		t.Fatalf("AttachProjectMount failed: %v %v", attachResp, err)
	}
	mountID := attachResp.GetMount().GetMountId()
	topoFrame := waitNoticeFrame(t, noticeStream, func(f *corev1.NoticeFrame) bool {
		n := f.GetProjectTopologyChanged()
		return n != nil && n.GetProjectId() == projID && n.GetAction() == contracts.MountRevisionActionAttach
	})
	if topoFrame.GetProjectTopologyChanged().GetLayoutMode() != contracts.ProjectLayoutSingle {
		t.Fatalf("unexpected layout_mode in attach notice: %v", topoFrame.GetProjectTopologyChanged())
	}

	// RPC 11: SwitchMountWorktree + 广播 Notice
	switchResp, err := srv.SwitchMountWorktree(ctx, &corev1.SwitchMountWorktreeRequest{
		ProjectId:    projID,
		MountId:      mountID,
		CreateBranch: "feat/virtual",
	})
	if err != nil || switchResp.GetMount().GetActiveWorktreeBranch() != "feat/virtual" {
		t.Fatalf("SwitchMountWorktree failed: %v %v", switchResp, err)
	}
	waitNoticeFrame(t, noticeStream, func(f *corev1.NoticeFrame) bool {
		n := f.GetProjectTopologyChanged()
		return n != nil && n.GetAction() == contracts.MountRevisionActionSwitchWorktree && n.GetActiveWorktreeBranch() == "feat/virtual"
	})

	// RPC 12: TranslateProjectPaths
	trResp, err := srv.TranslateProjectPaths(ctx, &corev1.TranslateProjectPathsRequest{
		ProjectId: projID,
		Direction: corev1.PathTranslateDirection_PATH_TRANSLATE_DIRECTION_VIRTUAL_TO_REAL,
		Paths:     []string{filepath.Join(projDir, "repo-alpha", "main.go")},
	})
	if err != nil || len(trResp.GetEntries()) != 1 || !trResp.GetEntries()[0].GetMatched() {
		t.Fatalf("TranslateProjectPaths failed: %v %v", trResp, err)
	}
	wantReal := filepath.Join(switchResp.GetMount().GetActiveTargetPath(), "main.go")
	if trResp.GetEntries()[0].GetTranslatedPath() != wantReal {
		t.Fatalf("translated path got %q, want %q", trResp.GetEntries()[0].GetTranslatedPath(), wantReal)
	}

	// RPC 10: DetachProjectMount + 广播 Notice
	detachResp, err := srv.DetachProjectMount(ctx, &corev1.DetachProjectMountRequest{
		ProjectId: projID,
		MountId:   mountID,
	})
	if err != nil || detachResp.GetProject().GetLayoutMode() != contracts.ProjectLayoutEmpty {
		t.Fatalf("DetachProjectMount failed: %v %v", detachResp, err)
	}
	waitNoticeFrame(t, noticeStream, func(f *corev1.NoticeFrame) bool {
		n := f.GetProjectTopologyChanged()
		return n != nil && n.GetAction() == contracts.MountRevisionActionDetach
	})

	// RPC 8: DeleteProject + 广播 Notice
	delResp, err := srv.DeleteProject(ctx, &corev1.DeleteProjectRequest{ProjectId: projID})
	if err != nil || !delResp.GetDeleted() {
		t.Fatalf("DeleteProject failed: %v %v", delResp, err)
	}
	waitNoticeFrame(t, noticeStream, func(f *corev1.NoticeFrame) bool {
		n := f.GetProjectTopologyChanged()
		return n != nil && n.GetAction() == "deleted" && n.GetProjectId() == projID
	})

	// RPC 4: UnregisterRepo
	unregResp, err := srv.UnregisterRepo(ctx, &corev1.UnregisterRepoRequest{RepoId: repoID})
	if err != nil || !unregResp.GetRemoved() {
		t.Fatalf("UnregisterRepo failed: %v %v", unregResp, err)
	}
}

func TestZeroMountCreateSessionTopologyInjectionAndWriteLock(t *testing.T) {
	ctx := context.Background()
	pm := newMockProjectManager(t.TempDir())
	store := newMemStore()
	bus := NewNoticeBus("epoch-zero-mount", time.Hour)
	defer bus.Close()

	repoDir := t.TempDir()
	repo, err := pm.RegisterRepo(ctx, contracts.RegisterRepoInput{
		OriginRootPath: repoDir,
		DisplayName:    "repo-core",
		Description:    "core repository",
	})
	if err != nil {
		t.Fatal(err)
	}

	var (
		mu              sync.Mutex
		capturedOpenOpt contracts.OpenSessionOptions
		capturedPrompts []string
		releaseTurnCh   = make(chan struct{})
	)

	hp := &mockHarnessProvider{
		factory: func(opts contracts.OpenSessionOptions) *mockHarnessSession {
			mu.Lock()
			capturedOpenOpt = opts
			mu.Unlock()
			sess := newMockHarnessSession(opts.HarnessKind, &corev1.HarnessCapabilities{SupportsToolApproval: true})
			sess.onStartTurn = func(_ context.Context, in contracts.TurnInput, emit func(contracts.CanonicalEvent)) {
				mu.Lock()
				capturedPrompts = append(capturedPrompts, in.Prompt)
				callNo := len(capturedPrompts)
				mu.Unlock()

				if callNo == 1 {
					// 模拟活跃 Turn 持有写锁，等待测试验证拒绝后再释放。
					<-releaseTurnCh
					// 顺带发一条含虚拟投影路径的工具输出，验证前端路径还原。
					emit(contracts.CanonicalEvent{
						Kind:       contracts.CanonicalEventToolCallStarted,
						TurnID:     in.TurnID,
						ToolCallID: "tc_read_1",
						ToolName:   "read_file",
						InputJSON:  fmt.Sprintf(`{"path":%q}`, filepath.Join(opts.EffectiveCWD, "repo-core", "README.md")),
					})
					emit(contracts.CanonicalEvent{
						Kind:       contracts.CanonicalEventToolCallCompleted,
						TurnID:     in.TurnID,
						ToolCallID: "tc_read_1",
						ToolName:   "read_file",
						Output:     "Read " + filepath.Join(opts.EffectiveCWD, "repo-core", "README.md"),
					})
				}
				emit(contracts.CanonicalEvent{
					Kind:       contracts.CanonicalEventTurnSettled,
					TurnID:     in.TurnID,
					TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED,
				})
			}
			return sess
		},
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:     store,
		Harnesses: hp,
		NoticeBus: bus,
	}, WithProjectManager(pm))
	defer func() { _ = pool.Close(ctx) }()

	projSrv := NewProjectServer(pm, bus, pool)

	// 1. 0 挂载 CreateSession（三者全空，严禁退回 os.Getwd()）。
	cwd, _ := os.Getwd()
	created, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{})
	if err != nil {
		t.Fatalf("CreateSession (0-mount) failed: %v", err)
	}
	sessSum := created.GetSession()
	if sessSum.GetProjectId() == "" || sessSum.GetProjectHash() == "" {
		t.Fatalf("expected non-empty project_id and project_hash, got %+v", sessSum)
	}
	if sessSum.GetWorkspaceRoot() != "" {
		t.Fatalf("expected empty workspace_root for 0-mount session, got %q", sessSum.GetWorkspaceRoot())
	}
	if sessSum.GetEffectiveCwd() == cwd {
		t.Fatalf("0-mount session must not fall back to os.Getwd() %q", cwd)
	}
	if len(sessSum.GetMountedRepos()) != 0 {
		t.Fatalf("expected 0 mounted repos, got %d", len(sessSum.GetMountedRepos()))
	}

	mu.Lock()
	openOpt := capturedOpenOpt
	mu.Unlock()
	if openOpt.ProjectID != sessSum.GetProjectId() {
		t.Fatalf("OpenSessionOptions.ProjectID got %q, want %q", openOpt.ProjectID, sessSum.GetProjectId())
	}
	if !strings.Contains(openOpt.RegisteredReposSummary, repo.RepoID) {
		t.Fatalf("expected RegisteredReposSummary to mention %q, got %q", repo.RepoID, openOpt.RegisteredReposSummary)
	}

	// 2. 通过 ProjectServer 动态 Attach 仓库，验证 ListSessions 按 project_id 过滤与 MountedRepos 实时填充。
	attachResp, err := projSrv.AttachProjectMount(ctx, &corev1.AttachProjectMountRequest{
		ProjectId: sessSum.GetProjectId(),
		RepoId:    repo.RepoID,
	})
	if err != nil {
		t.Fatalf("AttachProjectMount failed: %v", err)
	}
	mountID := attachResp.GetMount().GetMountId()

	listResp, err := pool.ListSessions(ctx, &corev1.ListSessionsRequest{ProjectId: sessSum.GetProjectId()})
	if err != nil || len(listResp.GetSessions()) != 1 {
		t.Fatalf("ListSessions by project_id failed: %v %v", listResp, err)
	}
	if len(listResp.GetSessions()[0].GetMountedRepos()) != 1 || listResp.GetSessions()[0].GetMountedRepos()[0].GetMountAlias() != "repo-core" {
		t.Fatalf("expected mounted repo-core in ListSessions summary, got %+v", listResp.GetSessions()[0])
	}

	// 3. 提交首轮 Turn：验证自动前置注入 [Project Topology Update]，且活跃期间未带 force 的热切被写锁拒绝！
	clientCtx := withClient(ctx, "desktop", "desk-1")
	_, err = pool.SendSessionCommand(clientCtx, &corev1.SendSessionCommandRequest{
		SessionId:   sessSum.GetSessionId(),
		ClientCmdId: "cmd-turn-1",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "hello turn 1"},
		},
	})
	if err != nil {
		t.Fatalf("SubmitTurn 1 failed: %v", err)
	}

	// 等待 Turn 1 进入执行中，验证未带 force 的 SwitchMountWorktree / DetachProjectMount 返回 FailedPrecondition。
	deadline := time.Now().Add(2 * time.Second)
	for {
		mu.Lock()
		n := len(capturedPrompts)
		mu.Unlock()
		if n >= 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for turn 1 to start")
		}
		time.Sleep(10 * time.Millisecond)
	}

	if _, err := projSrv.SwitchMountWorktree(ctx, &corev1.SwitchMountWorktreeRequest{
		ProjectId:    sessSum.GetProjectId(),
		MountId:      mountID,
		CreateBranch: "feat/blocked",
		Force:        false,
	}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition during active turn write lock, got %v", err)
	}

	if _, err := projSrv.DetachProjectMount(ctx, &corev1.DetachProjectMountRequest{
		ProjectId: sessSum.GetProjectId(),
		MountId:   mountID,
		Force:     false,
	}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition for detach during active turn, got %v", err)
	}

	// 放行 Turn 1 结算。
	close(releaseTurnCh)
	waitUntilIdle := time.Now().Add(2 * time.Second)
	for {
		active, _, _ := pool.HasActiveWriteOnProject(ctx, sessSum.GetProjectId(), mountID)
		if !active {
			break
		}
		if time.Now().After(waitUntilIdle) {
			t.Fatal("timed out waiting for turn 1 to settle")
		}
		time.Sleep(10 * time.Millisecond)
	}

	mu.Lock()
	firstPrompt := capturedPrompts[0]
	mu.Unlock()
	if !strings.Contains(firstPrompt, "[Project Topology Update]") || !strings.Contains(firstPrompt, "repo-core") {
		t.Fatalf("expected [Project Topology Update] prepended to harness prompt, got %q", firstPrompt)
	}

	// 验证 GetSessionSnapshot 还原了虚拟路径，未泄露投影目录 p/<hash>/。
	snap, err := pool.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: sessSum.GetSessionId()})
	if err != nil {
		t.Fatalf("GetSessionSnapshot failed: %v", err)
	}
	sawTranslatedTool := false
	for _, f := range snap.GetRecentEvents() {
		if tc := f.GetToolCallStarted(); tc != nil && tc.GetToolCallId() == "tc_read_1" {
			if strings.Contains(tc.GetInputJson(), sessSum.GetEffectiveCwd()) {
				t.Fatalf("internal projection dir leaked in ToolCallStarted: %s", tc.GetInputJson())
			}
			if strings.Contains(tc.GetInputJson(), filepath.Join(repoDir, "README.md")) {
				sawTranslatedTool = true
			}
		}
	}
	if !sawTranslatedTool {
		t.Fatalf("expected translated real path %q in ToolCallStarted", filepath.Join(repoDir, "README.md"))
	}

	// 4. Turn 1 结束后，无 force 热切应成功，且队列清空后再发 Turn 2 收到新切换声明。
	if _, err := projSrv.SwitchMountWorktree(ctx, &corev1.SwitchMountWorktreeRequest{
		ProjectId:    sessSum.GetProjectId(),
		MountId:      mountID,
		CreateBranch: "feat/after-turn",
	}); err != nil {
		t.Fatalf("SwitchMountWorktree after turn settled failed: %v", err)
	}

	_, err = pool.SendSessionCommand(clientCtx, &corev1.SendSessionCommandRequest{
		SessionId:   sessSum.GetSessionId(),
		ClientCmdId: "cmd-turn-2",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "hello turn 2"},
		},
	})
	if err != nil {
		t.Fatalf("SubmitTurn 2 failed: %v", err)
	}
	deadline = time.Now().Add(2 * time.Second)
	for {
		mu.Lock()
		n := len(capturedPrompts)
		mu.Unlock()
		if n >= 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for turn 2")
		}
		time.Sleep(10 * time.Millisecond)
	}
	mu.Lock()
	secondPrompt := capturedPrompts[1]
	mu.Unlock()
	if !strings.Contains(secondPrompt, "[Project Topology Update]") || !strings.Contains(secondPrompt, "feat/after-turn") {
		t.Fatalf("expected switch_worktree topology update in turn 2 prompt, got %q", secondPrompt)
	}
}

func TestRequestProjectMountSecurityAndApprovalFlow(t *testing.T) {
	ctx := context.Background()
	pm := newMockProjectManager(t.TempDir())
	store := newMemStore()
	bus := NewNoticeBus("epoch-pm-tool", time.Hour)
	defer bus.Close()

	repoDir := t.TempDir()
	repo, err := pm.RegisterRepo(ctx, contracts.RegisterRepoInput{
		OriginRootPath: repoDir,
		DisplayName:    "desktop-ui",
		Description:    "Electron frontend",
	})
	if err != nil {
		t.Fatal(err)
	}

	var capturedRuntime contracts.PluginToolRuntime
	var capturedTools []contracts.PluginToolSpec
	hp := &mockHarnessProvider{
		factory: func(opts contracts.OpenSessionOptions) *mockHarnessSession {
			capturedRuntime = opts.PluginRuntime
			capturedTools = opts.PluginTools
			return newMockHarnessSession(opts.HarnessKind, &corev1.HarnessCapabilities{SupportsToolApproval: true})
		},
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:     store,
		Harnesses: hp,
		NoticeBus: bus,
	}, WithProjectManager(pm))
	defer func() { _ = pool.Close(ctx) }()

	created, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{})
	if err != nil {
		t.Fatalf("CreateSession failed: %v", err)
	}
	sessionID := created.GetSession().GetSessionId()
	projectID := created.GetSession().GetProjectId()

	// 验证内置工具已自动注册且强制 RequiresApproval=true。
	foundTool := false
	for _, spec := range capturedTools {
		if spec.QualifiedName == ToolNameRequestProjectMount {
			foundTool = true
			if !spec.RequiresApproval {
				t.Fatal("request_project_mount MUST enforce RequiresApproval=true")
			}
		}
	}
	if !foundTool || capturedRuntime == nil {
		t.Fatalf("expected builtin %s in OpenSessionOptions.PluginTools", ToolNameRequestProjectMount)
	}

	// 1. 越权校验：伪造 repo_id 立即返回 PermissionDenied，绝不生成 PendingApproval。
	if _, _, err := pool.SubmitProjectMountApproval(ctx, sessionID, "tc_bad_1", `{"action":"attach","repo_id":"repo_forged","reason":"try sneak"}`); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for forged repo_id, got %v", err)
	}
	// 越权校验：企图通过原始路径绕过白名单立即返回 PermissionDenied，绝不生成 PendingApproval。
	if _, _, err := pool.SubmitProjectMountApproval(ctx, sessionID, "tc_bad_2", `{"action":"attach","path":"/etc/passwd","reason":"try path"}`); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for raw unregistered path, got %v", err)
	}
	pending, err := pool.Approvals().PendingForSession(ctx, sessionID)
	if err != nil || len(pending) != 0 {
		t.Fatalf("expected 0 pending approvals after rejected attempts, got %d (%v)", len(pending), err)
	}

	watchCtx, watchCancel := context.WithCancel(ctx)
	defer watchCancel()
	noticeStream := newFakeNoticeStream(watchCtx)
	go func() { _ = bus.WatchNotices(&corev1.WatchNoticesRequest{}, noticeStream) }()
	waitNoticeFrame(t, noticeStream, func(f *corev1.NoticeFrame) bool { return f.GetHeartbeat() != nil })

	// 2. 合法 repo_id -> DENY 分支：生成 PendingApproval & 广播 ApprovalPendingNotice，拒绝后磁盘零改动。
	validInput := fmt.Sprintf(`{"action":"attach","repo_id":%q,"reason":"need to inspect proto"}`, repo.RepoID)
	denyRec, denyCh, err := pool.SubmitProjectMountApproval(ctx, sessionID, "tc_deny_1", validInput)
	if err != nil {
		t.Fatalf("SubmitProjectMountApproval failed: %v", err)
	}
	if denyRec.ToolName != ToolNameRequestProjectMount {
		t.Fatalf("unexpected approval tool_name: %q", denyRec.ToolName)
	}
	waitNoticeFrame(t, noticeStream, func(f *corev1.NoticeFrame) bool {
		n := f.GetApprovalPending()
		return n != nil && n.GetApprovalId() == denyRec.ApprovalID && n.GetToolName() == ToolNameRequestProjectMount
	})

	clientCtx := withClient(ctx, "desktop", "desk-reviewer")
	_, err = pool.SendSessionCommand(clientCtx, &corev1.SendSessionCommandRequest{
		SessionId:   sessionID,
		ClientCmdId: "cmd-deny-mount",
		Command: &corev1.SendSessionCommandRequest_ResolveApproval{
			ResolveApproval: &corev1.ResolveApprovalCommand{
				ApprovalId: denyRec.ApprovalID,
				Decision:   corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_DENY,
				Reason:     "not now",
			},
		},
	})
	if err != nil {
		t.Fatalf("ResolveApproval(DENY) failed: %v", err)
	}
	denyRes := <-denyCh
	if denyRes.Approved || status.Code(denyRes.Err) != codes.PermissionDenied {
		t.Fatalf("expected denied tool result, got %+v", denyRes)
	}
	if pm.attachCalls != 0 {
		t.Fatalf("DENY must cause zero attach calls, got %d", pm.attachCalls)
	}

	// 3. 合法 repo_id -> ALLOW 分支（通过 PluginRuntime.ExecuteAITool 端到端闭环）：生效 + 广播拓扑通知 + 返回物理路径。
	execDone := make(chan struct {
		out string
		err error
	}, 1)
	go func() {
		out, execErr := capturedRuntime.ExecuteAITool(ctx, "", sessionID, ToolNameRequestProjectMount, validInput)
		execDone <- struct {
			out string
			err error
		}{out: out, err: execErr}
	}()

	pendingNotice := waitNoticeFrame(t, noticeStream, func(f *corev1.NoticeFrame) bool {
		n := f.GetApprovalPending()
		return n != nil && n.GetApprovalId() != denyRec.ApprovalID && n.GetToolName() == ToolNameRequestProjectMount
	})
	allowApprovalID := pendingNotice.GetApprovalPending().GetApprovalId()

	_, err = pool.SendSessionCommand(clientCtx, &corev1.SendSessionCommandRequest{
		SessionId:   sessionID,
		ClientCmdId: "cmd-allow-mount",
		Command: &corev1.SendSessionCommandRequest_ResolveApproval{
			ResolveApproval: &corev1.ResolveApprovalCommand{
				ApprovalId: allowApprovalID,
				Decision:   corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
			},
		},
	})
	if err != nil {
		t.Fatalf("ResolveApproval(ALLOW) failed: %v", err)
	}

	waitNoticeFrame(t, noticeStream, func(f *corev1.NoticeFrame) bool {
		n := f.GetProjectTopologyChanged()
		return n != nil && n.GetProjectId() == projectID && n.GetAction() == contracts.MountRevisionActionAttach
	})

	allowRes := <-execDone
	if allowRes.err != nil {
		t.Fatalf("ExecuteAITool(ALLOW) failed: %v", allowRes.err)
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(allowRes.out), &payload); err != nil {
		t.Fatalf("unmarshal tool output failed: %v (%s)", err, allowRes.out)
	}
	if payload["approved"] != true || payload["origin_root_path"] != repoDir {
		t.Fatalf("unexpected tool output payload: %+v", payload)
	}
	if pm.attachCalls != 1 {
		t.Fatalf("expected exactly 1 attach call, got %d", pm.attachCalls)
	}

	// 验证拒绝不存在的普通工具仍安全返回 ErrNotFound。
	if _, err := capturedRuntime.ExecuteAITool(ctx, "", sessionID, "nonexistent_tool", "{}"); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("expected ErrNotFound for unknown tool, got %v", err)
	}
}
