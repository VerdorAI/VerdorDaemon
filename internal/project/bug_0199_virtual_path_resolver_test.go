package project

import (
	"context"
	"path/filepath"
	"sync/atomic"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

type countingProjectStore struct {
	contracts.Store
	findRevAtCalls atomic.Int32
	listRevsCalls  atomic.Int32
}

func (c *countingProjectStore) FindProjectMountRevisionAt(ctx context.Context, projectID, mountAlias string, atUnixMs int64) (*contracts.ProjectMountRevisionRecord, error) {
	c.findRevAtCalls.Add(1)
	return c.Store.FindProjectMountRevisionAt(ctx, projectID, mountAlias, atUnixMs)
}

func (c *countingProjectStore) ListProjectMountRevisions(ctx context.Context, projectID string) ([]*contracts.ProjectMountRevisionRecord, error) {
	c.listRevsCalls.Add(1)
	return c.Store.ListProjectMountRevisions(ctx, projectID)
}

func TestBug0199_TranslateProjectPathsUsesPreloadedResolverWithoutNPlusOne(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	repoA := t.TempDir()
	reg, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{
		OriginRootPath: repoA,
		DisplayName:    "RepoA",
	})
	if err != nil {
		t.Fatalf("RegisterRepo: %v", err)
	}
	details, err := env.mgr.CreateProject(ctx, "PreloadProj", []string{reg.RepoID})
	if err != nil {
		t.Fatalf("CreateProject: %v", err)
	}
	proj := details.Project
	mount := details.Mounts[0]

	wrapped := &countingProjectStore{Store: env.store}
	mgr := NewManager(wrapped, env.paths, env.ws)

	batch := make([]string, 0, 20)
	for i := 0; i < 20; i++ {
		batch = append(batch, filepath.Join(proj.ProjectionDir, mount.MountAlias, "pkg", "file.go"))
	}

	atMs := mount.AttachedUnixMs + 100
	results, err := mgr.TranslateProjectPaths(
		ctx,
		proj.ProjectID,
		corev1.PathTranslateDirection_PATH_TRANSLATE_DIRECTION_VIRTUAL_TO_REAL,
		batch,
		atMs,
	)
	if err != nil {
		t.Fatalf("TranslateProjectPaths: %v", err)
	}
	if len(results) != len(batch) {
		t.Fatalf("expected %d results, got %d", len(batch), len(results))
	}
	wantReal := filepath.Join(mount.ActiveTargetPath, "pkg", "file.go")
	for i, res := range results {
		if !res.Matched || res.TranslatedPath != wantReal {
			t.Fatalf("result[%d] = %+v, want matched %q", i, res, wantReal)
		}
	}
	if wrapped.findRevAtCalls.Load() != 0 {
		t.Fatalf("expected 0 FindProjectMountRevisionAt N+1 queries, got %d", wrapped.findRevAtCalls.Load())
	}
	if wrapped.listRevsCalls.Load() != 1 {
		t.Fatalf("expected exactly 1 preloaded ListProjectMountRevisions query, got %d", wrapped.listRevsCalls.Load())
	}
}
