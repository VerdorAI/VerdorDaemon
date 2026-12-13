//go:build unix

package daemon

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/project"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
)

// 真实建会、批量挂载和下一轮注入，只替换底层模型执行，不需要登录。
func TestWorkspacePresetOneTopologyUpdatePerBatch(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	root := t.TempDir()
	store, err := storage.Open(filepath.Join(root, "workspace.sqlite3"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	pm := project.NewManager(store, contracts.Paths{RootDir: root, DaemonDir: root, ProjectsDir: filepath.Join(root, "p")}, nil)
	prompts := make(chan string, 2)
	hp := &mockHarnessProvider{factory: func(opts contracts.OpenSessionOptions) *mockHarnessSession {
		s := newMockHarnessSession(opts.HarnessKind, &corev1.HarnessCapabilities{})
		s.onStartTurn = func(_ context.Context, in contracts.TurnInput, emit func(contracts.CanonicalEvent)) {
			prompts <- in.Prompt
			emit(contracts.CanonicalEvent{Kind: contracts.CanonicalEventTurnSettled, TurnID: in.TurnID, TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED})
		}
		return s
	}}
	bus := NewNoticeBus("batch", time.Hour)
	defer bus.Close()
	pool := NewDaemonCorePool(CorePoolConfig{Store: store, Harnesses: hp, NoticeBus: bus}, WithProjectManager(pm))
	defer pool.Close(ctx)
	srv := NewProjectServer(pm, bus, pool)
	var ids []string
	for _, name := range []string{"Desktop", "Daemon"} {
		r, err := pm.RegisterRepo(ctx, contracts.RegisterRepoInput{DisplayName: name, OriginRootPath: t.TempDir()})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, r.RepoID)
	}
	group, err := pm.SaveWorkspacePreset(ctx, contracts.SaveWorkspacePresetInput{Name: "联调", RepoIDs: ids})
	if err != nil {
		t.Fatal(err)
	}
	created, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{})
	if err != nil {
		t.Fatal(err)
	}
	sid := created.Session.SessionId
	pool.mu.RLock()
	actor := pool.actors[sid]
	pool.mu.RUnlock()
	if actor == nil {
		t.Fatal("missing session actor")
	}
	for range 2 {
		_, err = srv.AddWorkspaceToSession(ctx, &corev1.AddWorkspaceToSessionRequest{SessionId: sid, ExpectedProjectId: created.Session.ProjectId, WorkspaceId: group.WorkspaceID, ExpectedRevision: group.Revision})
		if err != nil {
			t.Fatal(err)
		}
	}
	actor.metaMu.RLock()
	queued := len(actor.pendingTopoUpdates)
	actor.metaMu.RUnlock()
	if queued != 1 {
		t.Fatalf("queued updates: %d", queued)
	}
	_, err = pool.SendSessionCommand(withClient(ctx, "desktop", "test"), &corev1.SendSessionCommandRequest{SessionId: sid, ClientCmdId: "next", Command: &corev1.SendSessionCommandRequest_SubmitTurn{SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "hello"}}})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case text := <-prompts:
		for _, part := range []string{"[Project Topology Update]", `mount "Desktop" attached`, `mount "Daemon" attached`, "hello"} {
			if strings.Count(text, part) != 1 {
				t.Fatalf("expected %q once in %q", part, text)
			}
		}
		if remaining := actor.drainTopologyUpdates(); len(remaining) != 0 {
			t.Fatalf("leftover notices: %v", remaining)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}
