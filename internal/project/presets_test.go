package project

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestWorkspacePresetValidationAndSoftReferences(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)
	m := env.mgr
	path := filepath.Join(env.reposBase, "repo")
	moved := filepath.Join(env.reposBase, "moved")
	for _, dir := range []string{path, moved} {
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	register := func(dir string) string {
		rec, err := m.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: dir})
		if err != nil {
			t.Fatal(err)
		}
		return rec.RepoID
	}
	id := register(path)
	ids := []string{" " + id + " "}
	for _, in := range []contracts.SaveWorkspacePresetInput{
		{Name: " ", RepoIDs: ids}, {Name: "x\ny", RepoIDs: ids}, {Name: strings.Repeat("界", 65), RepoIDs: ids},
		{Name: "x", Description: "line1\nline2", RepoIDs: ids},
		{Name: "x", Description: "bad\tcontrol", RepoIDs: ids},
		{Name: "x", Description: strings.Repeat("描", 201), RepoIDs: ids},
		{Name: "x", Description: string([]byte{0xff, 0xfe}), RepoIDs: ids},
		{Name: "x", RepoIDs: []string{" "}}, {Name: "x", RepoIDs: []string{id, " " + id}},
		{Name: "x", RepoIDs: ids, ExpectedRevision: 1}, {Name: "x", RepoIDs: ids, WorkspaceID: "unknown"},
	} {
		if _, err := m.SaveWorkspacePreset(ctx, in); !errors.Is(err, contracts.ErrInvalidArgument) {
			t.Errorf("%+v: %v", in, err)
		}
	}
	name := strings.Repeat("界", 63) + "Ä"
	desc := strings.Repeat("描", 200)
	p, err := m.SaveWorkspacePreset(ctx, contracts.SaveWorkspacePresetInput{Name: " " + name + " ", Description: " " + desc + " ", Pinned: true, RepoIDs: ids})
	if err != nil || p.Name != name || p.Description != desc || !p.Pinned || p.WorkspaceID == "" || p.Revision != 1 || p.RepoIDs[0] != id {
		t.Fatalf("create: %+v %v", p, err)
	}
	if _, err = m.SaveWorkspacePreset(ctx, contracts.SaveWorkspacePresetInput{Name: strings.ToLower(name), RepoIDs: ids}); !errors.Is(err, contracts.ErrWorkspacePresetNameTaken) {
		t.Fatal(err)
	}
	assertUnchanged := func() {
		t.Helper()
		got, err := m.ListWorkspacePresets(ctx)
		if err != nil || len(got) != 1 || !reflect.DeepEqual(got[0], p) {
			t.Fatalf("list: %+v %v", got, err)
		}
	}
	// 依据 design/0076，物理路径登记后不可修改；仅允许更新名称/简介/标签且不影响工作区引用。
	if _, err = m.UpdateRegisteredRepo(ctx, contracts.UpdateRegisteredRepoInput{RepoID: id, OriginRootPath: moved}); !errors.Is(err, contracts.ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument when mutating origin_root_path, got %v", err)
	}
	if _, err = m.UpdateRegisteredRepo(ctx, contracts.UpdateRegisteredRepoInput{RepoID: id, DisplayName: "renamed"}); err != nil {
		t.Fatal(err)
	}
	assertUnchanged()
	if ok, err := m.UnregisterRepo(ctx, id); err != nil || !ok {
		t.Fatalf("unregister: %v %v", ok, err)
	}
	replacement := register(moved)
	if replacement == id {
		t.Fatal("reused repo ID")
	}
	in := contracts.SaveWorkspacePresetInput{WorkspaceID: p.WorkspaceID, ExpectedRevision: 1, Name: "repair", RepoIDs: []string{replacement, id}}
	if _, err = m.SaveWorkspacePreset(ctx, in); !errors.Is(err, contracts.ErrPreconditionFailed) || !strings.Contains(err.Error(), id) {
		t.Fatal(err)
	}
	assertUnchanged()
	in.RepoIDs = []string{replacement}
	if got, err := m.SaveWorkspacePreset(ctx, in); err != nil || got.Revision != 2 || got.RepoIDs[0] != replacement {
		t.Fatalf("repair: %+v %v", got, err)
	}
	// 允许移除最后一个项目成为空草稿工作区，并独立创建 0 成员草稿。
	if emptied, err := m.SaveWorkspacePreset(ctx, contracts.SaveWorkspacePresetInput{
		WorkspaceID: p.WorkspaceID, ExpectedRevision: 2, Name: "repair", Description: "清空成员", Pinned: false, RepoIDs: nil,
	}); err != nil || emptied.Revision != 3 || len(emptied.RepoIDs) != 0 || emptied.Description != "清空成员" || emptied.Pinned {
		t.Fatalf("empty existing preset: %+v %v", emptied, err)
	}
	draft, err := m.SaveWorkspacePreset(ctx, contracts.SaveWorkspacePresetInput{
		Name: "blank-draft", Description: "  草稿说明  ", Pinned: true,
	})
	if err != nil || draft.WorkspaceID == "" || draft.Revision != 1 || len(draft.RepoIDs) != 0 || draft.Description != "草稿说明" || !draft.Pinned {
		t.Fatalf("create empty draft: %+v %v", draft, err)
	}
}

func TestWorkspacePresetStoreOptional(t *testing.T) {
	ctx := context.Background()
	m := &Manager{store: struct{ contracts.Store }{}}
	_, listErr := m.ListWorkspacePresets(ctx)
	_, saveErr := m.SaveWorkspacePreset(ctx, contracts.SaveWorkspacePresetInput{Name: "team", RepoIDs: []string{"a"}})
	_, deleteErr := m.DeleteWorkspacePreset(ctx, "team", 1)
	m.topoMu.Lock()
	_, getErr := m.getWorkspacePresetLocked(ctx, "team", 1)
	m.topoMu.Unlock()
	for op, err := range map[string]error{"list": listErr, "save": saveErr, "delete": deleteErr, "get": getErr} {
		if !errors.Is(err, contracts.ErrUnsupported) {
			t.Errorf("%s: got %v, want ErrUnsupported", op, err)
		}
	}
}

func TestWorkspacePresetConcurrentEditors(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)
	m := env.mgr
	if err := env.store.CreateRegisteredRepo(ctx, &contracts.RegisteredRepoRecord{RepoID: "a", DisplayName: "a", OriginRootPath: "/a", NormalizedPathKey: "/a"}); err != nil {
		t.Fatal(err)
	}
	in := contracts.SaveWorkspacePresetInput{Name: "original", RepoIDs: []string{"a"}}
	p, err := m.SaveWorkspacePreset(ctx, in)
	if err != nil {
		t.Fatal(err)
	}
	in.WorkspaceID = p.WorkspaceID
	in.ExpectedRevision = p.Revision
	start := make(chan struct{})
	results := make(chan error, 2)
	for _, name := range []string{"one", "two"} {
		go func(edit contracts.SaveWorkspacePresetInput, name string) {
			<-start
			edit.Name = name
			_, err := m.SaveWorkspacePreset(ctx, edit)
			results <- err
		}(in, name)
	}
	close(start)
	a, b := <-results, <-results
	if a == nil {
		a, b = b, a
	}
	if b != nil || !errors.Is(a, contracts.ErrWorkspacePresetConflict) {
		t.Fatalf("editors: %v %v", a, b)
	}
	get := func(revision uint64) (*contracts.WorkspacePresetRecord, error) {
		m.topoMu.Lock()
		defer m.topoMu.Unlock()
		return m.getWorkspacePresetLocked(ctx, p.WorkspaceID, revision)
	}
	if _, err = get(1); !errors.Is(err, contracts.ErrWorkspacePresetConflict) {
		t.Fatal(err)
	}
	if ok, err := m.DeleteWorkspacePreset(ctx, p.WorkspaceID, 1); ok || !errors.Is(err, contracts.ErrWorkspacePresetConflict) {
		t.Fatalf("stale delete: %v %v", ok, err)
	}
	if got, err := get(2); err != nil || got.Revision != 2 {
		t.Fatalf("winner: %+v %v", got, err)
	}
	for _, want := range []bool{true, false} {
		if ok, err := m.DeleteWorkspacePreset(ctx, p.WorkspaceID, 2); ok != want || err != nil {
			t.Fatalf("delete: %v %v", ok, err)
		}
	}
	if _, err = get(2); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatal(err)
	}
	if _, err = m.SaveWorkspacePreset(ctx, in); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatal(err)
	}
}
