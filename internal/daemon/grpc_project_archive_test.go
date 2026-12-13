package daemon

import (
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/project"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestProjectArchiveRPCNotices(t *testing.T) {
	ctx := t.Context()
	store, err := storage.Open(t.TempDir() + "/test.sqlite3")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	pm := project.NewManager(store, contracts.Paths{ProjectsDir: t.TempDir()}, nil)
	bus := NewNoticeBus("test", 0)
	defer bus.Close()
	s := NewProjectServer(pm, bus, nil)
	d, err := pm.CreateProject(ctx, "empty", nil)
	if err != nil {
		t.Fatal(err)
	}
	id := d.Project.ProjectID
	if _, err := s.UnarchiveProject(ctx, nil); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("nil: %v", err)
	}
	if _, err := s.UnarchiveProject(ctx, &corev1.UnarchiveProjectRequest{ProjectId: "missing"}); status.Code(err) != codes.NotFound {
		t.Fatalf("missing: %v", err)
	}
	if _, err := s.DeleteProject(ctx, &corev1.DeleteProjectRequest{ProjectId: id, ArchiveOnly: true}); err != nil {
		t.Fatal(err)
	}
	r, err := s.UnarchiveProject(ctx, &corev1.UnarchiveProjectRequest{ProjectId: id})
	if err != nil || r.GetProject().GetProjectId() != id || r.GetProject().GetArchivedUnixMs() != 0 {
		t.Fatalf("restore: %v %v", r, err)
	}
	if _, err := s.DeleteProject(ctx, &corev1.DeleteProjectRequest{ProjectId: id}); err != nil {
		t.Fatal(err)
	}
	if len(bus.history) != 3 {
		t.Fatalf("notices: %v", bus.history)
	}
	for i, want := range []string{"archived", "unarchived", "deleted"} {
		n := bus.history[i].GetProjectTopologyChanged()
		if n.GetProjectId() != id || n.GetAction() != want {
			t.Fatalf("notice %d: %v", i, n)
		}
	}
}
