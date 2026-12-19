package daemon

import (
	"context"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/project"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestWorkspacePresetRPCAndCompatibleNotices(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	store, err := storage.Open(filepath.Join(root, "workspace.sqlite3"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	pm := project.NewManager(store, contracts.Paths{RootDir: root, DaemonDir: root, ProjectsDir: filepath.Join(root, "p")}, nil)
	bus := NewNoticeBus("workspace", 0)
	defer bus.Close()
	srv := NewProjectServer(pm, bus, nil)
	var ids []string
	for _, name := range []string{"Desktop", "Daemon", "CLI", "Mobile"} {
		r, err := srv.RegisterRepo(ctx, &corev1.RegisterRepoRequest{OriginRootPath: t.TempDir(), DisplayName: name})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, r.Repo.RepoId)
	}
	proj, err := pm.CreateProject(ctx, "demo", []string{ids[2]})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.CreateSession(ctx, &contracts.SessionRecord{SessionID: "s", ProjectID: proj.Project.ProjectID}); err != nil {
		t.Fatal(err)
	}
	var groups []*corev1.WorkspacePreset
	for i, members := range [][]string{ids[:2], {ids[1], ids[3]}} {
		resp, err := srv.SaveWorkspacePreset(ctx, &corev1.SaveWorkspacePresetRequest{Name: []string{"desktop", "mobile"}[i], RepoIds: members})
		if err != nil {
			t.Fatal(err)
		}
		groups = append(groups, resp.Preset)
	}
	list, err := srv.ListWorkspacePresets(ctx, &corev1.ListWorkspacePresetsRequest{})
	if err != nil || len(list.GetPresets()) != 2 {
		t.Fatalf("list: %v %v", list, err)
	}
	for i, g := range groups {
		req := &corev1.AddWorkspaceToSessionRequest{SessionId: "s", ExpectedProjectId: proj.Project.ProjectID, WorkspaceId: g.WorkspaceId, ExpectedRevision: g.Revision}
		out, err := srv.AddWorkspaceToSession(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 && !slices.Equal(out.AddedRepoIds, ids[:2]) {
			t.Fatal(out)
		}
		if i == 1 && (!slices.Equal(out.AddedRepoIds, ids[3:]) || !slices.Equal(out.ExistingRepoIds, ids[1:2])) {
			t.Fatal(out)
		}
		retry, err := srv.AddWorkspaceToSession(ctx, req)
		if err != nil || len(retry.AddedRepoIds) != 0 {
			t.Fatalf("retry: %v %v", retry, err)
		}
		req.ExpectedRevision++
		if _, err = srv.AddWorkspaceToSession(ctx, req); status.Code(err) != codes.Aborted {
			t.Fatalf("revision: %v", err)
		}
		if _, err = srv.DeleteWorkspacePreset(ctx, &corev1.DeleteWorkspacePresetRequest{WorkspaceId: g.WorkspaceId, ExpectedRevision: g.Revision}); err != nil {
			t.Fatal(err)
		}
	}
	var topoNotices, repoNotices int
	for _, notice := range bus.history {
		switch {
		case notice.GetProjectTopologyChanged() != nil:
			if notice.GetProjectTopologyChanged().GetAction() != "attach" {
				t.Fatal(notice)
			}
			topoNotices++
		case notice.GetRepoLibraryChanged() != nil:
			if notice.GetRepoLibraryChanged().GetAction() != "registered" {
				t.Fatal(notice)
			}
			repoNotices++
		default:
			t.Fatalf("unexpected notice: %v", notice)
		}
	}
	if topoNotices != 3 || repoNotices != 4 {
		t.Fatalf("unexpected notice counts: topo=%d repo=%d total=%d", topoNotices, repoNotices, len(bus.history))
	}
	after, err := pm.GetProject(ctx, proj.Project.ProjectID)
	if err != nil || len(after.Mounts) != 4 || after.Mounts[0].MountID != proj.Mounts[0].MountID {
		t.Fatalf("manual selection or existing groups lost: %+v %v", after, err)
	}
}

type captureCreateSessionStream struct {
	grpc.ServerStream
	ctx    context.Context
	frames []*corev1.CreateSessionStreamFrame
}

func (s *captureCreateSessionStream) Context() context.Context { return s.ctx }
func (s *captureCreateSessionStream) SetHeader(metadata.MD) error { return nil }
func (s *captureCreateSessionStream) SendHeader(metadata.MD) error { return nil }
func (s *captureCreateSessionStream) SetTrailer(metadata.MD) {}
func (s *captureCreateSessionStream) SendMsg(any) error { return nil }
func (s *captureCreateSessionStream) RecvMsg(any) error { return nil }
func (s *captureCreateSessionStream) Send(f *corev1.CreateSessionStreamFrame) error {
	s.frames = append(s.frames, f)
	return nil
}

func TestWorkspacePresetV28MetadataAndSessionWorkspaceID(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	store, err := storage.Open(filepath.Join(root, "v28.sqlite3"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	pm := project.NewManager(store, contracts.Paths{RootDir: root, DaemonDir: root, ProjectsDir: filepath.Join(root, "p")}, nil)
	bus := NewNoticeBus("v28", 0)
	defer bus.Close()
	pool := NewDaemonCorePool(CorePoolConfig{
		Store:     store,
		Projects:  pm,
		NoticeBus: bus,
	})
	defer func() { _ = pool.Close(ctx) }()
	projSrv := NewProjectServer(pm, bus, pool)
	sessSrv := NewSessionServer(pool)

	repoResp, err := projSrv.RegisterRepo(ctx, &corev1.RegisterRepoRequest{
		OriginRootPath: t.TempDir(),
		DisplayName:    "CoreRepo",
	})
	if err != nil {
		t.Fatalf("RegisterRepo failed: %v", err)
	}

	// 1. 校验 description 非法输入被拒。
	for _, badDesc := range []string{strings.Repeat("x", 201), "hello\nworld"} {
		if _, err := projSrv.SaveWorkspacePreset(ctx, &corev1.SaveWorkspacePresetRequest{
			Name:        "bad-desc",
			Description: badDesc,
		}); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("expected InvalidArgument for description %q, got %v", badDesc, err)
		}
	}

	// 2. 创建空成员草稿工作区，透传 description 与 pinned。
	draftResp, err := projSrv.SaveWorkspacePreset(ctx, &corev1.SaveWorkspacePresetRequest{
		Name:        "草稿工作区",
		Description: "  用于跨仓联调  ",
		Pinned:      true,
	})
	if err != nil {
		t.Fatalf("SaveWorkspacePreset draft failed: %v", err)
	}
	draft := draftResp.GetPreset()
	if draft.GetDescription() != "用于跨仓联调" || !draft.GetPinned() || len(draft.GetRepoIds()) != 0 {
		t.Fatalf("unexpected draft proto: %+v", draft)
	}

	listed, err := projSrv.ListWorkspacePresets(ctx, &corev1.ListWorkspacePresetsRequest{})
	if err != nil || len(listed.GetPresets()) != 1 || listed.GetPresets()[0].GetDescription() != "用于跨仓联调" || !listed.GetPresets()[0].GetPinned() {
		t.Fatalf("ListWorkspacePresets mismatch: %+v %v", listed, err)
	}

	// 3. CreateSession 与 CreateSessionStream 透传 workspace_id 并在 SessionSummary 返回。
	createResp, err := sessSrv.CreateSession(ctx, &corev1.CreateSessionRequest{
		Title:       "工作区直连对话",
		RepoIds:     []string{repoResp.GetRepo().GetRepoId()},
		WorkspaceId: "  " + draft.GetWorkspaceId() + "  ",
	})
	if err != nil {
		t.Fatalf("CreateSession failed: %v", err)
	}
	if createResp.GetSession().GetWorkspaceId() != draft.GetWorkspaceId() {
		t.Fatalf("CreateSession workspace_id mismatch: got %q want %q", createResp.GetSession().GetWorkspaceId(), draft.GetWorkspaceId())
	}

	stream := &captureCreateSessionStream{ctx: ctx}
	if err := sessSrv.CreateSessionStream(&corev1.CreateSessionRequest{
		Title:       "流式建会工作区对话",
		RepoIds:     []string{repoResp.GetRepo().GetRepoId()},
		WorkspaceId: draft.GetWorkspaceId(),
	}, stream); err != nil {
		t.Fatalf("CreateSessionStream failed: %v", err)
	}
	var readySummary *corev1.SessionSummary
	for _, frame := range stream.frames {
		if r := frame.GetReady(); r != nil {
			readySummary = r.GetSession()
		}
	}
	if readySummary == nil || readySummary.GetWorkspaceId() != draft.GetWorkspaceId() {
		t.Fatalf("CreateSessionStream ready summary workspace_id mismatch: %+v", readySummary)
	}

	// 4. AddWorkspaceToSession 对空成员工作区返回 FailedPrecondition。
	if _, err := projSrv.AddWorkspaceToSession(ctx, &corev1.AddWorkspaceToSessionRequest{
		SessionId:         createResp.GetSession().GetSessionId(),
		ExpectedProjectId: createResp.GetSession().GetProjectId(),
		WorkspaceId:       draft.GetWorkspaceId(),
		ExpectedRevision:  draft.GetRevision(),
	}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition for empty workspace, got %v", err)
	}

	// 5. 删除工作区后，已创建的会话及其 workspace_id 完好保留。
	delResp, err := projSrv.DeleteWorkspacePreset(ctx, &corev1.DeleteWorkspacePresetRequest{
		WorkspaceId:      draft.GetWorkspaceId(),
		ExpectedRevision: draft.GetRevision(),
	})
	if err != nil || !delResp.GetDeleted() {
		t.Fatalf("DeleteWorkspacePreset failed: %+v %v", delResp, err)
	}
	snap, err := sessSrv.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{
		SessionId: createResp.GetSession().GetSessionId(),
	})
	if err != nil || snap.GetSession().GetWorkspaceId() != draft.GetWorkspaceId() {
		t.Fatalf("GetSessionSnapshot after workspace delete: %+v %v", snap.GetSession(), err)
	}
}
