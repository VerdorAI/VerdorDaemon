package daemon

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
)

func TestExtractWriteToolTargetPathsRealtimeEdgeCases(t *testing.T) {
	t.Parallel()

	// 1. Codex file_change 完成帧 output 为顶层 JSON 数组（item/started 时 changes 可能为空）。
	codexArr := ExtractWriteToolTargetPaths("file_change", "file_change", `{"changes":[]}`, `[{"path":"src/a.go","kind":"update"},{"path":"src/b.go","kind":"create"}]`)
	if len(codexArr) != 2 || codexArr[0] != "src/a.go" || codexArr[1] != "src/b.go" {
		t.Fatalf("Codex file_change JSON array output failed: got %+v", codexArr)
	}

	// 2. ACP 省略 Name，仅传人类可读 Title（含路径/后缀）与 Locations。
	acpTitle := ExtractWriteToolTargetPaths("Edit src/sidebar.tsx", "Edit src/sidebar.tsx", `{"path":"src/sidebar.tsx"}`, "")
	if len(acpTitle) != 1 || acpTitle[0] != "src/sidebar.tsx" {
		t.Fatalf("ACP human title Edit <path> failed: got %+v", acpTitle)
	}

	// 3. ACP Title 带路径但未带 RawInput，仅在 Title 尾部提供目标文件。
	acpTitleOnly := ExtractWriteToolTargetPaths("Write docs/notes.md", "Write docs/notes.md", `{}`, "")
	if len(acpTitleOnly) != 1 || acpTitleOnly[0] != "docs/notes.md" {
		t.Fatalf("ACP title-only path extraction failed: got %+v", acpTitleOnly)
	}

	// 4. 对齐 IsStreamingEditTool 的写工具名（str_replace_editor / patchText）。
	strRep := ExtractWriteToolTargetPaths("str_replace_editor", "str_replace_editor", `{"path":"pkg/main.go"}`, "")
	if len(strRep) != 1 || strRep[0] != "pkg/main.go" {
		t.Fatalf("str_replace_editor extraction failed: got %+v", strRep)
	}

	patchTxt := ExtractWriteToolTargetPaths("apply_patch", "apply_patch", `{"patchText":"*** Begin Patch\n*** Update File: pkg/u.go\n*** End Patch"}`, "")
	if len(patchTxt) != 1 || patchTxt[0] != "pkg/u.go" {
		t.Fatalf("apply_patch patchText extraction failed: got %+v", patchTxt)
	}

	// 5. ACP ToolKind=edit + 任意非英文人类标题 + Content.Diff extraPaths 同样立即命中。
	acpKindPaths := ExtractWriteToolTargetPathsWithHint("编辑侧栏组件", "编辑侧栏组件", "edit", `{}`, "", []string{"src/a.tsx", "src/b.tsx"})
	if len(acpKindPaths) != 2 || acpKindPaths[0] != "src/a.tsx" || acpKindPaths[1] != "src/b.tsx" {
		t.Fatalf("ACP ToolKind=edit with extraPaths failed: got %+v", acpKindPaths)
	}

	// 6. 非文件领域标题（Update steps / Create task）严禁误判为写文件工具。
	if nonFile := ExtractWriteToolTargetPaths("Update steps", "Update steps", `{"path":"ignored.go"}`, ""); len(nonFile) != 0 {
		t.Fatalf("Update steps must not match write file tool: got %+v", nonFile)
	}

	// 7. 过去时 ACP 人类标题（"Edited /path/a.ts" / "Wrote docs/b.md" / "Created pkg/c.go"）。
	pastTitle := ExtractWriteToolTargetPaths("Edited src/a.ts", "Edited src/a.ts", `{}`, "")
	if len(pastTitle) != 1 || pastTitle[0] != "src/a.ts" {
		t.Fatalf("past-tense ACP title failed: got %+v", pastTitle)
	}
	wroteTitle := ExtractWriteToolTargetPaths("Wrote docs/b.md", "Wrote docs/b.md", `{}`, "")
	if len(wroteTitle) != 1 || wroteTitle[0] != "docs/b.md" {
		t.Fatalf("past-tense Wrote title failed: got %+v", wroteTitle)
	}

	// 8. Antigravity/ACP PascalCase 嵌套包装与数组键（Arguments / Files / Edits / Path）。
	pascalPaths := ExtractWriteToolTargetPaths("edit_file", "edit_file", `{"Arguments":{"Files":[{"Path":"src/p1.ts"},{"FileUri":"file:///repo/src/p2.ts"}]}}`, "")
	if len(pascalPaths) != 2 || pascalPaths[0] != "src/p1.ts" || pascalPaths[1] != "/repo/src/p2.ts" {
		t.Fatalf("PascalCase JSON extraction failed: got %+v", pascalPaths)
	}

	// 9. 入参缺失时从完成摘要文本兜底提取目标路径。
	summaryPaths := ExtractWriteToolTargetPaths("edit_file", "edit_file", `{}`, "Applied 3 edits (3 replacements) in /repo/src/foo.tsx (+10/-2 lines).")
	if len(summaryPaths) != 1 || summaryPaths[0] != "/repo/src/foo.tsx" {
		t.Fatalf("summary output path extraction failed: got %+v", summaryPaths)
	}
}

func TestSessionEditDiffMidTurnImmediateRefreshForACPTitleAndCodexArray(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	repoDir := initDaemonTestRepo(t)
	st, err := storage.Open(filepath.Join(t.TempDir(), "state.sqlite3"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = st.Close() }()

	bus := NewNoticeBus("epoch-rt", time.Minute)
	defer bus.Close()
	stream := newEditDiffNoticeStream(ctx)
	go func() { _ = bus.WatchNotices(&corev1.WatchNoticesRequest{}, stream) }()
	time.Sleep(30 * time.Millisecond)

	tracker := NewSessionEditDiffTracker(SessionEditDiffTrackerConfig{
		Store:        st,
		NoticeBus:    bus,
		PollInterval: 30 * time.Second, // 禁用 15s 兜底干扰，严格验证工具完成实时推送
	})
	defer tracker.Close()

	rec := &contracts.SessionRecord{
		SessionID:     "sess-rt-1",
		Title:         "realtime edit diff",
		WorkspaceRoot: repoDir,
		EffectiveCWD:  repoDir,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
	}
	if err := st.CreateSession(ctx, rec); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	releaseTurn := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseTurn) }) }
	secondStep := make(chan struct{})
	thirdStep := make(chan struct{})

	hSess := newMockRollbackHarnessSession(corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, "ext-rt")
	hSess.onTurn = func(input contracts.TurnInput) {
		// 步骤 1：ACP 代理（如 agy acp）Title 为 "编辑文件"，Kind="edit"，完成帧携带 ToolTargetPaths。
		hSess.events <- contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventToolCallStarted,
			TurnID:          input.TurnID,
			ToolCallID:      "tc-acp-1",
			ToolName:        "编辑文件",
			ToolKind:        "edit",
			InputJSON:       `{}`,
			TimestampUnixMs: time.Now().UnixMilli(),
		}
		_ = os.WriteFile(filepath.Join(repoDir, "app.go"), []byte("package app\nfunc A() {}\nfunc Live1() {}\nfunc Live2() {}\n"), 0o600)
		hSess.events <- contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventToolCallCompleted,
			TurnID:          input.TurnID,
			ToolCallID:      "tc-acp-1",
			ToolName:        "编辑文件",
			ToolKind:        "edit",
			ToolTargetPaths: []string{filepath.Join(repoDir, "app.go")},
			Output:          "diff app.go\n+func Live1() {}",
			TimestampUnixMs: time.Now().UnixMilli(),
		}

		<-secondStep

		// 步骤 2：Codex file_change item/started 空 changes、item/completed 输出顶层 JSON 数组。
		hSess.events <- contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventToolCallStarted,
			TurnID:          input.TurnID,
			ToolCallID:      "tc-codex-2",
			ToolName:        "file_change",
			InputJSON:       `{"changes":[]}`,
			TimestampUnixMs: time.Now().UnixMilli(),
		}
		_ = os.WriteFile(filepath.Join(repoDir, "extra.go"), []byte("package app\nfunc Extra() {}\n"), 0o600)
		hSess.events <- contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventToolCallCompleted,
			TurnID:          input.TurnID,
			ToolCallID:      "tc-codex-2",
			ToolName:        "file_change",
			Output:          `[{"path":"extra.go","kind":"create"}]`,
			TimestampUnixMs: time.Now().UnixMilli(),
		}

		// 步骤 3：非写文件白名单命令工具（run_command）原地修改本会话已追踪文件，必须立刻触发刷新而非等待 15s 兜底。
		<-thirdStep
		hSess.events <- contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventToolCallStarted,
			TurnID:          input.TurnID,
			ToolCallID:      "tc-shell-3",
			ToolName:        "run_command",
			InputJSON:       `{"CommandLine":"printf '// fmt\\n' >> app.go"}`,
			TimestampUnixMs: time.Now().UnixMilli(),
		}
		_ = os.WriteFile(filepath.Join(repoDir, "app.go"), []byte("package app\nfunc A() {}\nfunc Live1() {}\nfunc Live2() {}\nfunc Live3() {}\n"), 0o600)
		hSess.events <- contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventToolCallCompleted,
			TurnID:          input.TurnID,
			ToolCallID:      "tc-shell-3",
			ToolName:        "run_command",
			Output:          "ok",
			TimestampUnixMs: time.Now().UnixMilli(),
		}

		<-releaseTurn
	}

	actor := NewSessionActor(SessionActorConfig{
		Session:         rec,
		Harness:         hSess,
		Store:           st,
		NoticeBus:       bus,
		EditDiffTracker: tracker,
	})
	defer func() {
		release()
		time.Sleep(40 * time.Millisecond)
		_ = actor.Close(context.Background())
	}()

	if _, err := actor.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   rec.SessionID,
		ClientCmdId: "cmd-rt-1",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "edit files mid-turn"},
		},
	}, ClientIdentity{ID: "cli-rt"}); err != nil {
		t.Fatalf("SubmitTurn: %v", err)
	}

	waitForLiveDiff := func(wantAdd, wantDel, wantFiles uint32) {
		t.Helper()
		deadline := time.After(2 * time.Second)
		for {
			select {
			case sc := <-stream.ch:
				if sc.GetSessionId() == rec.SessionID && sc.GetAction() == "edit_diff_changed" {
					ed := sc.GetEditDiff()
					if ed != nil && ed.GetAdditions() == wantAdd && ed.GetDeletions() == wantDel && ed.GetFilesChanged() == wantFiles {
						return
					}
				}
			case <-deadline:
				got, _ := st.GetSession(ctx, rec.SessionID)
				t.Fatalf("timed out waiting for mid-turn edit_diff_changed (+%d -%d files=%d); db has +%d -%d files=%d",
					wantAdd, wantDel, wantFiles, got.EditDiffAdditions, got.EditDiffDeletions, got.EditDiffFiles)
			}
		}
	}

	// 回合尚未结束时，第 1 个 ACP 编辑工具完成后立即收到 +2 -0 files=1，且 HasActiveRepo 命中。
	waitForLiveDiff(2, 0, 1)
	if !tracker.HasActiveRepo(repoDir) {
		t.Fatalf("expected HasActiveRepo(%q) == true after live tool edit", repoDir)
	}

	// 放行第 2 个 Codex file_change 工具，回合仍未结束即刻递增至 +4 -0 files=2。
	close(secondStep)
	waitForLiveDiff(4, 0, 2)

	// 放行第 3 个 run_command 工具修改已追踪的 app.go，回合未结束即刻递增至 +5 -0 files=2。
	if !tracker.HasActiveSession(rec.SessionID) {
		t.Fatalf("expected HasActiveSession(%q) == true", rec.SessionID)
	}
	close(thirdStep)
	waitForLiveDiff(5, 0, 2)
}

func TestSessionEditDiffScheduleBurstMaxWaitNotStarved(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	repoDir := initDaemonTestRepo(t)
	st, err := storage.Open(filepath.Join(t.TempDir(), "burst.sqlite3"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = st.Close() }()

	bus := NewNoticeBus("epoch-burst", time.Minute)
	defer bus.Close()
	stream := newEditDiffNoticeStream(ctx)
	go func() { _ = bus.WatchNotices(&corev1.WatchNoticesRequest{}, stream) }()
	time.Sleep(30 * time.Millisecond)

	tracker := NewSessionEditDiffTracker(SessionEditDiffTrackerConfig{
		Store:        st,
		NoticeBus:    bus,
		PollInterval: 30 * time.Second,
	})
	defer tracker.Close()

	rec := &contracts.SessionRecord{
		SessionID:     "sess-burst-1",
		Title:         "burst test",
		WorkspaceRoot: repoDir,
		EffectiveCWD:  repoDir,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
	}
	if err := st.CreateSession(ctx, rec); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	if err := os.WriteFile(filepath.Join(repoDir, "app.go"), []byte("package app\nfunc A() {}\nfunc Burst() {}\n"), 0o600); err != nil {
		t.Fatalf("write app.go: %v", err)
	}
	if err := tracker.RecordToolFileEdits(ctx, ToolFileEditsInput{
		SessionID: rec.SessionID,
		Targets:   []ResolvedEditTarget{{RepoRoot: repoDir, MountKey: "primary", RelPath: "app.go"}},
	}); err != nil {
		t.Fatalf("RecordToolFileEdits: %v", err)
	}

	// 先排空 0ms Leading-edge 推送出的 +1 首帧，避免误把首次即时核销当成 maxWait 压测结果。
	leadDeadline := time.After(1500 * time.Millisecond)
	for {
		select {
		case sc := <-stream.ch:
			if sc.GetSessionId() == rec.SessionID && sc.GetAction() == "edit_diff_changed" && sc.GetEditDiff().GetAdditions() == 1 {
				goto drainedLead
			}
		case <-leadDeadline:
			t.Fatal("leading-edge +1 edit_diff_changed not received")
		}
	}
drainedLead:

	// 立即追加第 2 行，并在 80ms 冷却窗内每 30ms 高频重置排期，真正验证 editDiffToolMaxWait (160ms) 防饿死护栏。
	if err := os.WriteFile(filepath.Join(repoDir, "app.go"), []byte("package app\nfunc A() {}\nfunc Burst() {}\nfunc Burst2() {}\n"), 0o600); err != nil {
		t.Fatalf("write app.go second burst: %v", err)
	}
	tracker.ScheduleReconcileSession(rec.SessionID, editDiffToolDebounceDelay)

	stopSpam := make(chan struct{})
	defer close(stopSpam)
	go func() {
		tk := time.NewTicker(30 * time.Millisecond)
		defer tk.Stop()
		for {
			select {
			case <-stopSpam:
				return
			case <-tk.C:
				tracker.ScheduleReconcileSession(rec.SessionID, editDiffToolDebounceDelay)
			}
		}
	}()

	deadline := time.After(1500 * time.Millisecond)
	for {
		select {
		case sc := <-stream.ch:
			if sc.GetSessionId() == rec.SessionID && sc.GetAction() == "edit_diff_changed" && sc.GetEditDiff().GetAdditions() == 2 {
				return
			}
		case <-deadline:
			t.Fatal("ScheduleReconcileSession starved under rapid edits despite maxWait cap")
		}
	}
}

func TestExtractWriteToolTargetPathsUnifiedDeleteAndOutputGuard(t *testing.T) {
	t.Parallel()

	// P2-1a：标准 unified diff 纯删除文件（--- a/deleted.go + +++ /dev/null）与重命名旧路径必须提取。
	deletedPaths := ExtractWriteToolTargetPaths("apply_patch", "apply_patch", `{}`, "diff --git a/pkg/old.go b/pkg/new.go\n--- a/pkg/old.go\n+++ b/pkg/new.go\ndiff --git a/pkg/gone.go b/pkg/gone.go\n--- a/pkg/gone.go\n+++ /dev/null\n")
	wantSet := map[string]bool{"pkg/old.go": true, "pkg/new.go": true, "pkg/gone.go": true}
	for _, p := range deletedPaths {
		delete(wantSet, p)
	}
	if len(wantSet) != 0 {
		t.Fatalf("unified diff delete/rename missing paths %+v, got %+v", wantSet, deletedPaths)
	}

	// P2-1b：ToolKind=edit 且已从入参拿到精确路径时，严禁扫描 rawOutput 中无关 JSON 路径导致误绑预脏文件。
	guarded := ExtractWriteToolTargetPathsWithHint(
		"edit_file",
		"edit_file",
		"edit",
		`{"path":"src/real.ts"}`,
		`{"status":"ok","from":"src/unrelated_predirty.ts","files":[{"path":"src/another.ts"}]}`,
		nil,
	)
	if len(guarded) != 1 || guarded[0] != "src/real.ts" {
		t.Fatalf("ToolKind=edit with known input path must not scan rawOutput JSON, got %+v", guarded)
	}

	// P2-2：mayMutateWorkspaceTool 必须放过只读人类标题与常见只读/委派工具，仅放行潜在写工作区工具。
	for _, ro := range [][3]string{
		{"Read src/a.ts", "Read src/a.ts", ""},
		{"Viewing pkg/b.go", "Viewing pkg/b.go", "other"},
		{"WebSearch", "WebSearch", ""},
		{"AskUserQuestion", "AskUserQuestion", ""},
		{"Agent", "Agent", ""},
		{"codebase_search", "codebase_search", ""},
		{"get_diagnostics", "get_diagnostics", ""},
	} {
		if mayMutateWorkspaceTool(ro[0], ro[1], ro[2], false) {
			t.Fatalf("expected read-only/meta tool %+v to return false", ro)
		}
	}
	if !mayMutateWorkspaceTool("run_command", "run_command", "", false) {
		t.Fatal("expected run_command to return true")
	}
}

func TestResolveSingleRepoEditTargetEnforcesMountBoundary(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	monoRoot := initDaemonTestRepo(t)
	appA := filepath.Join(monoRoot, "packages", "app-a")
	appB := filepath.Join(monoRoot, "packages", "app-b")
	if err := os.MkdirAll(appA, 0o755); err != nil {
		t.Fatalf("mkdir app-a: %v", err)
	}
	if err := os.MkdirAll(appB, 0o755); err != nil {
		t.Fatalf("mkdir app-b: %v", err)
	}

	// 授权挂载边界为 packages/app-a 时，严禁 ../app-b 或绝对路径跨挂载越界记账。
	if _, ok := resolveSingleRepoEditTarget(ctx, appA, appA, "mount-a", "../app-b/leak.go"); ok {
		t.Fatal("expected sibling monorepo relative traversal to be rejected")
	}
	if _, ok := resolveSingleRepoEditTarget(ctx, appA, appA, "mount-a", filepath.Join(appB, "leak.go")); ok {
		t.Fatal("expected sibling monorepo absolute path outside mount boundary to be rejected")
	}
	target, ok := resolveSingleRepoEditTarget(ctx, appA, appA, "mount-a", "index.ts")
	if !ok || target.MountKey != "mount-a" || target.RelPath != "packages/app-a/index.ts" {
		t.Fatalf("expected in-boundary target packages/app-a/index.ts, got ok=%v target=%+v", ok, target)
	}
}

func TestSessionEditDiffLifecycleActiveSetsAndMigrateMultiSession(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	repoA := initDaemonTestRepo(t)
	repoB := initDaemonTestRepo(t)
	st, err := storage.Open(filepath.Join(t.TempDir(), "state.sqlite3"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = st.Close() }()

	tracker := NewSessionEditDiffTracker(SessionEditDiffTrackerConfig{
		Store:        st,
		PollInterval: 30 * time.Second,
	})
	defer tracker.Close()

	for _, id := range []string{"sess-mig-1", "sess-mig-2"} {
		if err := st.CreateSession(ctx, &contracts.SessionRecord{
			SessionID:     id,
			Title:         id,
			WorkspaceRoot: repoA,
			EffectiveCWD:  repoA,
			HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
		}); err != nil {
			t.Fatalf("CreateSession(%s): %v", id, err)
		}
		if err := tracker.RecordToolFileEdits(ctx, ToolFileEditsInput{
			SessionID: id,
			Targets:   []ResolvedEditTarget{{RepoRoot: repoA, MountKey: "primary", RelPath: "app.go"}},
		}); err != nil {
			t.Fatalf("RecordToolFileEdits(%s): %v", id, err)
		}
	}

	// P2-3b：HasActiveRepo 即使在 repoGitCache 清空后仍可纯内存命中活跃仓子目录。
	tracker.mu.Lock()
	clear(tracker.repoGitCache)
	tracker.mu.Unlock()
	if !tracker.HasActiveRepo(filepath.Join(repoA, "nested", "sub")) {
		t.Fatal("expected HasActiveRepo to match subdirectory via activeRepoSet prefix fallback")
	}

	// P1-2：迁移 sess-mig-1 至 repoB 时，repoA 仍有 sess-mig-2 活跃记录，不得误摘 repoA。
	if err := tracker.MigrateSessionRepoRoot(ctx, "sess-mig-1", repoA, repoB); err != nil {
		t.Fatalf("MigrateSessionRepoRoot: %v", err)
	}
	if !tracker.HasActiveRepo(repoA) {
		t.Fatal("expected repoA to remain in activeRepoSet while sess-mig-2 is still active")
	}
	if !tracker.HasActiveRepo(repoB) {
		t.Fatal("expected repoB to be added to activeRepoSet")
	}

	// P1-2：删除会话时必须立即清理 activeSessionSet 与定时器状态。
	tracker.PruneSessionRefsOnDelete(ctx, "sess-mig-2", []string{repoA})
	if tracker.HasActiveSession("sess-mig-2") {
		t.Fatal("expected PruneSessionRefsOnDelete to remove session from activeSessionSet")
	}
}
