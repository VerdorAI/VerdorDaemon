package workspace

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestCheckpointManager_Bug0095_CancelledContextNeverFallsBackToWalkDir(t *testing.T) {
	dir := t.TempDir()
	// 放入一些普通文件，验证已取消上下文不会继续扫盘或污染缓存。
	if err := os.WriteFile(filepath.Join(dir, "a.txt"), []byte("hello"), 0o600); err != nil {
		t.Fatalf("write file: %v", err)
	}
	mgr := NewCheckpointManager(CheckpointManagerOptions{
		DaemonDir: t.TempDir(),
	})

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	if mgr.SupportsWorkspace(canceledCtx, contracts.WorkspaceScope{SessionID: "s1", EffectiveCWD: dir}) {
		t.Fatalf("expected SupportsWorkspace=false for canceled context")
	}

	// 取消上下文不得写入负缓存，后续健康上下文仍应判定可用。
	if !mgr.SupportsWorkspace(context.Background(), contracts.WorkspaceScope{SessionID: "s1", EffectiveCWD: dir}) {
		t.Fatalf("expected SupportsWorkspace=true for healthy context after canceled probe")
	}
}

func TestCheckpointManager_Bug0095_SupportsWorkspaceFastZeroGitForkAndPreloadedMounts(t *testing.T) {
	// 构造 200 个带 .git 目录的模拟工作区，并清空 PATH 确保即使尝试 fork git 也会立刻失败。
	base := t.TempDir()
	dirs := make([]string, 0, 200)
	for i := range 200 {
		d := filepath.Join(base, "repo-"+string(rune('a'+i%26))+"-"+time.Now().Format("150405")+"-"+filepath.Base(t.TempDir()))
		if err := os.MkdirAll(filepath.Join(d, ".git"), 0o700); err != nil {
			t.Fatalf("mkdir .git: %v", err)
		}
		dirs = append(dirs, d)
	}

	mountsResolverCalls := 0
	mgr := NewCheckpointManager(CheckpointManagerOptions{
		DaemonDir: t.TempDir(),
		MountsResolver: func(context.Context, string) ([]*contracts.ProjectMountRecord, error) {
			mountsResolverCalls++
			return nil, nil
		},
	})

	t.Setenv("PATH", "")

	start := time.Now()
	for i, d := range dirs {
		ok := mgr.SupportsWorkspaceFast(
			context.Background(),
			contracts.WorkspaceScope{SessionID: "s", ProjectID: "proj"},
			[]*contracts.ProjectMountRecord{
				{
					MountID:          "m1",
					MountAlias:       "repo",
					Status:           contracts.MountStatusActive,
					ActiveTargetPath: d,
				},
			},
			true,
		)
		if !ok {
			t.Fatalf("expected SupportsWorkspaceFast=true for repo %d (%s)", i, d)
		}
	}
	elapsed := time.Since(start)
	if mountsResolverCalls != 0 {
		t.Fatalf("expected 0 mountsResolver calls when preloaded mounts provided, got %d", mountsResolverCalls)
	}
	if elapsed > 500*time.Millisecond {
		t.Fatalf("expected 200 fast checks to complete well under 500ms, took %v", elapsed)
	}
}
