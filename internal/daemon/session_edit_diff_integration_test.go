package daemon

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"github.com/VerdorAI/VerdorDaemon/internal/workspace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

type editDiffNoticeStream struct {
	ctx    context.Context
	mu     sync.Mutex
	frames []*corev1.NoticeFrame
	ch     chan *corev1.SessionChangedNotice
}

func newEditDiffNoticeStream(ctx context.Context) *editDiffNoticeStream {
	return &editDiffNoticeStream{ctx: ctx, ch: make(chan *corev1.SessionChangedNotice, 64)}
}

func (s *editDiffNoticeStream) Send(f *corev1.NoticeFrame) error {
	s.mu.Lock()
	s.frames = append(s.frames, f)
	s.mu.Unlock()
	if sc := f.GetSessionChanged(); sc != nil {
		select {
		case s.ch <- sc:
		default:
		}
	}
	return nil
}
func (s *editDiffNoticeStream) SetHeader(metadata.MD) error  { return nil }
func (s *editDiffNoticeStream) SendHeader(metadata.MD) error { return nil }
func (s *editDiffNoticeStream) SetTrailer(metadata.MD)       {}
func (s *editDiffNoticeStream) Context() context.Context     { return s.ctx }
func (s *editDiffNoticeStream) SendMsg(any) error            { return nil }
func (s *editDiffNoticeStream) RecvMsg(any) error            { return nil }

var _ grpc.ServerStreamingServer[corev1.NoticeFrame] = (*editDiffNoticeStream)(nil)

func runDaemonTestGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.CommandContext(context.Background(), "git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(),
		"GIT_TERMINAL_PROMPT=0",
		"LC_ALL=C",
		"GIT_AUTHOR_NAME=Tester",
		"GIT_AUTHOR_EMAIL=test@verdor.local",
		"GIT_COMMITTER_NAME=Tester",
		"GIT_COMMITTER_EMAIL=test@verdor.local",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
	}
	return strings.TrimSpace(string(out))
}

func initDaemonTestRepo(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if realDir, err := filepath.EvalSymlinks(dir); err == nil {
		dir = realDir
	}
	runDaemonTestGit(t, dir, "init", "-q", "-b", "main")
	if err := os.WriteFile(filepath.Join(dir, "app.go"), []byte("package app\nfunc A() {}\n"), 0o600); err != nil {
		t.Fatalf("write app.go: %v", err)
	}
	runDaemonTestGit(t, dir, "add", "app.go")
	runDaemonTestGit(t, dir, "commit", "-q", "-m", "initial")
	return dir
}

func TestExtractWriteToolTargetPathsSixEngines(t *testing.T) {
	t.Parallel()

	nb := ExtractWriteToolTargetPaths("NotebookEdit", "NotebookEdit", `{"notebook_path":"notebooks/demo.ipynb"}`, "")
	if len(nb) != 1 || nb[0] != "notebooks/demo.ipynb" {
		t.Fatalf("Claude NotebookEdit extraction failed: %+v", nb)
	}

	fc := ExtractWriteToolTargetPaths("file_change", "file_change", `{"changes":[{"path":"a.go"},{"path":"b.go"}]}`, "")
	if len(fc) != 2 || fc[0] != "a.go" || fc[1] != "b.go" {
		t.Fatalf("Codex file_change extraction failed: %+v", fc)
	}

	ap := ExtractWriteToolTargetPaths("apply_patch", "apply_patch", `{"patch":"*** Begin Patch\n*** Update File: x.go\n*** Move to: y.go\n*** Add File: z.go\n*** Delete File: old.go\n*** End Patch"}`, "")
	if len(ap) != 4 {
		t.Fatalf("Codex multi-file apply_patch expected 4 paths, got %+v", ap)
	}

	acp := ExtractWriteToolTargetPaths("edit", "edit", `{"locations":[{"path":"file:///repo/main.go"}]}`, "")
	if len(acp) != 1 || acp[0] != "/repo/main.go" {
		t.Fatalf("ACP locations extraction failed: %+v", acp)
	}

	readOnly := ExtractWriteToolTargetPaths("read_file", "read_file", `{"path":"a.go"}`, "")
	if len(readOnly) != 0 {
		t.Fatalf("read_file must not match write extractor: %+v", readOnly)
	}
}

func TestSessionEditDiffE2EToolToBackgroundCommitAndNoResurrection(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	repoDir := initDaemonTestRepo(t)
	st, err := storage.Open(filepath.Join(t.TempDir(), "state.sqlite3"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = st.Close() }()

	bus := NewNoticeBus("epoch-1", time.Minute)
	defer bus.Close()
	stream := newEditDiffNoticeStream(ctx)
	go func() { _ = bus.WatchNotices(&corev1.WatchNoticesRequest{}, stream) }()
	time.Sleep(40 * time.Millisecond)

	tracker := NewSessionEditDiffTracker(SessionEditDiffTrackerConfig{
		Store:        st,
		NoticeBus:    bus,
		PollInterval: 300 * time.Millisecond,
	})
	defer tracker.Close()

	rec := &contracts.SessionRecord{
		SessionID:     "sess-e2e-1",
		Title:         "edit diff e2e",
		WorkspaceRoot: repoDir,
		EffectiveCWD:  repoDir,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
	}
	if err := st.CreateSession(ctx, rec); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	hSess := newMockRollbackHarnessSession(corev1.HarnessKind_HARNESS_KIND_BAMBOO, "ext-1")
	hSess.onTurn = func(input contracts.TurnInput) {
		// 模拟 Started 有参、Completed 空 InputJSON（六引擎常态）。
		hSess.events <- contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventToolCallStarted,
			TurnID:          input.TurnID,
			ToolCallID:      "tc-1",
			ToolName:        "write_file",
			InputJSON:       `{"path":"app.go"}`,
			TimestampUnixMs: time.Now().UnixMilli(),
		}
		_ = os.WriteFile(filepath.Join(repoDir, "app.go"), []byte("package app\nfunc A() {}\nfunc B() {}\nfunc C() {}\n"), 0o600)
		hSess.events <- contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventToolCallCompleted,
			TurnID:          input.TurnID,
			ToolCallID:      "tc-1",
			ToolName:        "write_file",
			InputJSON:       "",
			Output:          "ok",
			IsError:         false,
			TimestampUnixMs: time.Now().UnixMilli(),
		}
	}

	actor := NewSessionActor(SessionActorConfig{
		Session:         rec,
		Harness:         hSess,
		Store:           st,
		NoticeBus:       bus,
		EditDiffTracker: tracker,
	})
	defer func() { _ = actor.Close(context.Background()) }()

	_, err = actor.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   rec.SessionID,
		ClientCmdId: "cmd-1",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "add funcs"},
		},
	}, ClientIdentity{ID: "cli-1"})
	if err != nil {
		t.Fatalf("SubmitTurn: %v", err)
	}

	// 等待 turn_settled 或 edit_diff_changed 携带 +2 -0。
	waitForEditDiff := func(wantAdd, wantDel, wantFiles uint32, wantNonZeroTs bool) *corev1.SessionEditDiffSummary {
		t.Helper()
		deadline := time.After(5 * time.Second)
		for {
			select {
			case sc := <-stream.ch:
				if sc.GetSessionId() != rec.SessionID {
					continue
				}
				ed := sc.GetEditDiff()
				if ed != nil && ed.GetAdditions() == wantAdd && ed.GetDeletions() == wantDel && ed.GetFilesChanged() == wantFiles {
					if !wantNonZeroTs || ed.GetUpdatedUnixMs() > 0 {
						return ed
					}
				}
			case <-deadline:
				got, _ := st.GetSession(ctx, rec.SessionID)
				t.Fatalf("timed out waiting for edit_diff (+%d -%d files=%d); db has +%d -%d files=%d ts=%d",
					wantAdd, wantDel, wantFiles, got.EditDiffAdditions, got.EditDiffDeletions, got.EditDiffFiles, got.EditDiffUpdatedUnixMs)
			}
		}
	}

	gotEd := waitForEditDiff(2, 0, 1, true)
	listed, _, err := st.ListSessions(ctx, repoDir, 10, 0)
	if err != nil || len(listed) != 1 || listed[0].EditDiffAdditions != 2 || listed[0].EditDiffFiles != 1 {
		t.Fatalf("ListSessions edit_diff mismatch: %+v err=%v", listed, err)
	}

	// 无任何前台 Workspace 订阅：外部执行 git commit，由 activeRepoGitWatcher 自动核销归零并保留单调时间戳。
	runDaemonTestGit(t, repoDir, "add", "app.go")
	runDaemonTestGit(t, repoDir, "commit", "-q", "-m", "external commit")
	settledEd := waitForEditDiff(0, 0, 0, true)
	if settledEd.GetUpdatedUnixMs() <= gotEd.GetUpdatedUnixMs() {
		t.Fatalf("expected strictly monotonic updated_unix_ms on settle: got %d <= %d", settledEd.GetUpdatedUnixMs(), gotEd.GetUpdatedUnixMs())
	}

	// 提交后外部再次修改同文件，已核销会话绝不复活脏 diff。
	if err := os.WriteFile(filepath.Join(repoDir, "app.go"), []byte("package app\n// external follow-up\n"), 0o600); err != nil {
		t.Fatalf("external re-edit: %v", err)
	}
	if err := tracker.ReconcileRepoNow(ctx, repoDir); err != nil {
		t.Fatalf("ReconcileRepoNow: %v", err)
	}
	afterExt, err := st.GetSession(ctx, rec.SessionID)
	if err != nil || afterExt.EditDiffAdditions != 0 || afterExt.EditDiffDeletions != 0 || afterExt.EditDiffFiles != 0 {
		t.Fatalf("settled session resurrected after external re-edit: %+v err=%v", afterExt, err)
	}
}

func TestSessionEditDiffRollbackArchiveMigrateAndDeletePrune(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	repoDir := initDaemonTestRepo(t)
	st, err := storage.Open(filepath.Join(t.TempDir(), "rb.sqlite3"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = st.Close() }()

	bus := NewNoticeBus("epoch-2", time.Minute)
	defer bus.Close()
	tracker := NewSessionEditDiffTracker(SessionEditDiffTrackerConfig{Store: st, NoticeBus: bus})
	defer tracker.Close()

	ckpt := workspace.NewCheckpointManager(workspace.CheckpointManagerOptions{DaemonDir: t.TempDir()})
	rec := &contracts.SessionRecord{
		SessionID:     "sess-rb-1",
		Title:         "rollback test",
		WorkspaceRoot: repoDir,
		EffectiveCWD:  repoDir,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
	}
	if err := st.CreateSession(ctx, rec); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	hSess := newMockRollbackHarnessSession(corev1.HarnessKind_HARNESS_KIND_BAMBOO, "ext-rb")
	hSess.onTurn = func(_ contracts.TurnInput) {
		_ = os.WriteFile(filepath.Join(repoDir, "app.go"), []byte("package app\nfunc A() {}\nfunc RB() {}\n"), 0o600)
	}

	actor := NewSessionActor(SessionActorConfig{
		Session:               rec,
		Harness:               hSess,
		Store:                 st,
		NoticeBus:             bus,
		RollbackFactory:       harness.NewRollbackCoordinatorFactory(),
		WorkspaceCheckpointer: ckpt,
		EditDiffTracker:       tracker,
	})
	defer func() { _ = actor.Close(context.Background()) }()

	resp, err := actor.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   rec.SessionID,
		ClientCmdId: "cmd-rb-1",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "edit app.go"},
		},
	}, ClientIdentity{ID: "cli-rb"})
	if err != nil || resp.GetTurnId() == "" {
		t.Fatalf("SubmitTurn: resp=%+v err=%v", resp, err)
	}

	// 等待回合完成并确认双树检查点记录到 +1 -0。
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		cur, _ := st.GetSession(ctx, rec.SessionID)
		if cur != nil && cur.ActiveTurnID == "" && cur.EditDiffAdditions == 1 && cur.EditDiffFiles == 1 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	cur, _ := st.GetSession(ctx, rec.SessionID)
	if cur.EditDiffAdditions != 1 || cur.EditDiffFiles != 1 {
		t.Fatalf("expected +1 -0 files=1 from dual-tree checkpoint settle, got +%d -%d files=%d",
			cur.EditDiffAdditions, cur.EditDiffDeletions, cur.EditDiffFiles)
	}

	// 1. 回退文件后 RollbackSessionResponse.Session.EditDiff 同步归零且保留时间戳。
	rbResp, err := actor.RollbackSession(ctx, &corev1.RollbackSessionRequest{
		SessionId: rec.SessionID,
		Steps:     1,
		Mode:      corev1.RollbackMode_ROLLBACK_MODE_FILES_ONLY,
		Force:     true,
	})
	if err != nil {
		t.Fatalf("RollbackSession: %v", err)
	}
	ed := rbResp.GetSession().GetEditDiff()
	if ed == nil || ed.GetAdditions() != 0 || ed.GetDeletions() != 0 || ed.GetFilesChanged() != 0 || ed.GetUpdatedUnixMs() == 0 {
		t.Fatalf("expected RollbackSessionResponse.Session.EditDiff zeroed with non-zero timestamp, got %+v", ed)
	}

	// 2. 验证预脏钉扎 + 归档移树核销 + 解档新路径迁移 + 删除会话摘除隐藏 ref。
	preBlob, err := workspace.WriteBlobObjectFromBytes(ctx, repoDir, []byte("pre-dirty-blob\n"))
	if err != nil {
		t.Fatalf("WriteBlobObjectFromBytes: %v", err)
	}
	ref, err := workspace.PinEditBaseBlobs(ctx, repoDir, rec.SessionID, "primary", []string{preBlob})
	if err != nil || ref == "" {
		t.Fatalf("PinEditBaseBlobs: ref=%q err=%v", ref, err)
	}
	if err := st.UpsertSessionEditedFiles(ctx, []contracts.SessionEditedFileUpsert{{
		SessionID: rec.SessionID, RepoRoot: repoDir, RelPath: "app.go", MountKey: "primary",
		BaseBlobSHA: preBlob, BasePinnedRef: ref, EditedUnixMs: time.Now().UnixMilli(),
	}}); err != nil {
		t.Fatalf("upsert for migrate/settle: %v", err)
	}
	newDir := filepath.Join(t.TempDir(), "migrated-wt")
	if err := tracker.MigrateSessionRepoRoot(ctx, rec.SessionID, repoDir, newDir); err != nil {
		t.Fatalf("MigrateSessionRepoRoot: %v", err)
	}
	if err := tracker.SettleSessionRepo(ctx, rec.SessionID, newDir, repoDir); err != nil {
		t.Fatalf("SettleSessionRepo: %v", err)
	}
	tracker.PruneSessionRefsOnDelete(ctx, rec.SessionID, []string{repoDir, newDir})

	out := runDaemonTestGit(t, repoDir, "for-each-ref", "refs/verdor/edit-bases/")
	if strings.TrimSpace(out) != "" {
		t.Fatalf("expected all edit-bases refs pruned, remaining: %s", out)
	}
}
