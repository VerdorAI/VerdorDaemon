package daemon

import (
	"path/filepath"
	"slices"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/project"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"google.golang.org/grpc/codes"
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
