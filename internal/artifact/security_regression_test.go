package artifact

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// P0-6：WatchArtifactEvents 带 project_id 完整送达 writing / hold_changed / 工作区 comment_changed
// ==============================

func TestP06WatchArtifactEventsWithProjectIDReceivesWritingHoldAndWorkspaceComment(t *testing.T) {
	ctx := context.Background()
	svc, _, _, _ := newTestArtifactService(t)

	artAlpha, err := svc.CreateArtifact(ctx, &corev1.CreateArtifactRequest{
		ProjectId: "proj_alpha",
		SessionId: "sess_alpha",
		Title:     "Alpha Doc",
		TypeName:  TypeDocument,
		Files:     []*corev1.ArtifactFileInput{{Path: "document.md", InlineContent: []byte("# Alpha\n")}},
	})
	if err != nil {
		t.Fatalf("CreateArtifact alpha: %v", err)
	}
	artBeta, err := svc.CreateArtifact(ctx, &corev1.CreateArtifactRequest{
		ProjectId: "proj_beta",
		SessionId: "sess_beta",
		Title:     "Beta Doc",
		TypeName:  TypeDocument,
		Files:     []*corev1.ArtifactFileInput{{Path: "document.md", InlineContent: []byte("# Beta\n")}},
	})
	if err != nil {
		t.Fatalf("CreateArtifact beta: %v", err)
	}

	alphaID := artAlpha.GetArtifact().GetArtifactId()
	betaID := artBeta.GetArtifact().GetArtifactId()

	projAlphaCh, unsubAlpha := svc.SubscribeArtifactEvents(&corev1.WatchArtifactEventsRequest{
		ProjectId: "proj_alpha",
	})
	defer unsubAlpha()

	onlyAlphaArtCh, unsubOnlyArt := svc.SubscribeArtifactEvents(&corev1.WatchArtifactEventsRequest{
		ArtifactId: alphaID,
	})
	defer unsubOnlyArt()

	// 1. 触发 proj_alpha 与 proj_beta 的 Turn 锁与落笔事件。
	svc.AcquireTurnLock(alphaID, "sess_alpha", "turn_1", []string{"document.md"})
	svc.EmitWritingProgress(&corev1.ArtifactWritingEvent{
		ArtifactId: alphaID,
		SessionId:  "sess_alpha",
		TurnId:     "turn_1",
		CallId:     "call_a1",
		Path:       "document.md",
		Live:       true,
	})
	svc.EmitWritingProgress(&corev1.ArtifactWritingEvent{
		ArtifactId: alphaID,
		SessionId:  "sess_alpha",
		TurnId:     "turn_1",
		CallId:     "call_a1",
		Path:       "document.md",
		Live:       false,
	})
	svc.ReleaseTurnLocks("sess_alpha", "turn_1", "done")

	// proj_beta 事件绝不应泄漏到 proj_alpha 订阅流。
	svc.AcquireTurnLock(betaID, "sess_beta", "turn_b", []string{"document.md"})
	svc.EmitWritingProgress(&corev1.ArtifactWritingEvent{
		ArtifactId: betaID,
		SessionId:  "sess_beta",
		TurnId:     "turn_b",
		CallId:     "call_b1",
		Path:       "document.md",
		Live:       true,
	})
	svc.ReleaseTurnLocks("sess_beta", "turn_b", "done")

	// 2. 创建工作区 Markdown 文件评论线程 -> 带 project_id 的订阅者必须能收到且不被误杀；仅按 artifact_id 订阅者不收到。
	wsComment, err := svc.CreateCommentThread(ctx, &corev1.CreateCommentThreadRequest{
		TargetKind:       corev1.CommentTargetKind_COMMENT_TARGET_KIND_WORKSPACE_FILE,
		TargetId:         "repo:r1:README.md",
		CreatorSessionId: "sess_alpha",
		Body:             "Workspace markdown review note",
	})
	if err != nil {
		t.Fatalf("CreateCommentThread workspace_file: %v", err)
	}

	var (
		sawHoldTrue, sawHoldFalse      bool
		sawWritingTrue, sawWritingDone bool
		sawWSComment                   bool
	)
drainAlpha:
	for {
		select {
		case ev := <-projAlphaCh:
			if h := ev.GetHoldChanged(); h != nil {
				if h.GetArtifactId() == betaID {
					t.Fatalf("proj_alpha subscriber must NOT receive proj_beta hold_changed event")
				}
				if h.GetArtifactId() == alphaID {
					if h.GetHeld() {
						sawHoldTrue = true
					} else {
						sawHoldFalse = true
					}
				}
			}
			if w := ev.GetWriting(); w != nil {
				if w.GetArtifactId() == betaID {
					t.Fatalf("proj_alpha subscriber must NOT receive proj_beta writing event")
				}
				if w.GetArtifactId() == alphaID {
					if w.GetLive() {
						sawWritingTrue = true
					} else {
						sawWritingDone = true
					}
				}
			}
			if cc := ev.GetCommentChanged(); cc != nil {
				if cc.GetTargetKind() == corev1.CommentTargetKind_COMMENT_TARGET_KIND_WORKSPACE_FILE &&
					cc.GetThread().GetThreadId() == wsComment.GetThread().GetThreadId() {
					sawWSComment = true
				}
			}
		default:
			break drainAlpha
		}
	}

	if !sawHoldTrue || !sawHoldFalse || !sawWritingTrue || !sawWritingDone || !sawWSComment {
		t.Fatalf("missing expected events on project_id subscription: holdTrue=%v holdFalse=%v writeTrue=%v writeDone=%v wsComment=%v",
			sawHoldTrue, sawHoldFalse, sawWritingTrue, sawWritingDone, sawWSComment)
	}

	// 验证仅按 artifact_id 订阅的流绝不混入工作区文件评论。
drainOnlyArt:
	for {
		select {
		case ev := <-onlyAlphaArtCh:
			if cc := ev.GetCommentChanged(); cc != nil && cc.GetTargetKind() == corev1.CommentTargetKind_COMMENT_TARGET_KIND_WORKSPACE_FILE {
				t.Fatalf("artifact_id subscriber must NOT receive workspace_file comment_changed event")
			}
		default:
			break drainOnlyArt
		}
	}
}

// ==============================
// P0-7：linked_relative_path 强制 .md/.markdown 与并发 UpdateArtifact 写盘时序锁
// ==============================

func TestP07LinkedMarkdownPathValidationAndConcurrentWriteSerialization(t *testing.T) {
	ctx := context.Background()

	var (
		syncCalls   atomic.Int32
		inFlight    atomic.Int32
		maxInFlight atomic.Int32
		syncMu      sync.Mutex
		syncedTexts []string
	)

	svc, _, _, _ := newTestArtifactService(t, func(c *Config) {
		c.WorkspaceSyncer = func(_ context.Context, _, _, _, _, _ string, content []byte) (string, error) {
			cur := inFlight.Add(1)
			for {
				prev := maxInFlight.Load()
				if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
					break
				}
			}
			defer inFlight.Add(-1)

			// 模拟短暂磁盘 IO，放大并发窗口以检验产物级写锁是否彻底阻止落败版本污盘。
			time.Sleep(25 * time.Millisecond)
			syncCalls.Add(1)
			syncMu.Lock()
			syncedTexts = append(syncedTexts, string(content))
			syncMu.Unlock()
			return "sha_ok", nil
		}
	})

	// 1. 非 .md/.markdown 扩展名必须被 CreateArtifact 拦截。
	for _, badPath := range []string{"scripts/evil.sh", "config.json", "docs/readme.txt", "../escape.md"} {
		_, err := svc.CreateArtifact(ctx, &corev1.CreateArtifactRequest{
			ProjectId:          "proj_p07",
			SessionId:          "sess_1",
			Title:              "Bad Linked Path",
			TypeName:           TypeDocument,
			LinkedMountId:      "mnt_1",
			LinkedRelativePath: badPath,
			Files:              []*corev1.ArtifactFileInput{{Path: "document.md", InlineContent: []byte("# hi\n")}},
		})
		assertErrorReason(t, err, contracts.ReasonArtifactInvalidPath)
	}
	if syncCalls.Load() != 0 {
		t.Fatalf("expected 0 WorkspaceSyncer calls on rejected non-md linked paths, got %d", syncCalls.Load())
	}

	// 2. 合法 .markdown / .MD 扩展名放行。
	created, err := svc.CreateArtifact(ctx, &corev1.CreateArtifactRequest{
		ProjectId:          "proj_p07",
		SessionId:          "sess_1",
		Title:              "Concurrent Linked Doc",
		TypeName:           TypeDocument,
		LinkedMountId:      "mnt_1",
		LinkedRelativePath: "docs/PLAN.MARKDOWN",
		Files:              []*corev1.ArtifactFileInput{{Path: "document.md", InlineContent: []byte("# v1\n")}},
	})
	if err != nil {
		t.Fatalf("CreateArtifact valid .MARKDOWN failed: %v", err)
	}
	artID := created.GetArtifact().GetArtifactId()
	syncCalls.Store(0)

	// 3. 并发 4 个 goroutine 同时以 BaseVersion=1 发起更新：仅允许 1 个获胜并写盘，其余 3 个返回 Conflict=true 且绝不调用 WorkspaceSyncer！
	const workers = 4
	var wg sync.WaitGroup
	startCh := make(chan struct{})
	var winners, conflicts atomic.Int32
	errs := make(chan error, workers)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-startCh
			resp, uErr := svc.UpdateArtifact(ctx, &corev1.UpdateArtifactRequest{
				ArtifactId:  artID,
				BaseVersion: 1,
				SessionId:   "sess_1",
				Files:       []*corev1.ArtifactFileInput{{Path: "document.md", InlineContent: []byte("# winner-" + string(rune('A'+idx)) + "\n")}},
			})
			if uErr != nil {
				errs <- uErr
				return
			}
			if resp.GetConflict() {
				conflicts.Add(1)
			} else {
				winners.Add(1)
			}
		}(i)
	}
	close(startCh)
	wg.Wait()
	close(errs)

	for uErr := range errs {
		t.Fatalf("unexpected concurrent UpdateArtifact error: %v", uErr)
	}
	if winners.Load() != 1 || conflicts.Load() != workers-1 {
		t.Fatalf("expected 1 winner and %d conflicts, got winners=%d conflicts=%d", workers-1, winners.Load(), conflicts.Load())
	}
	if syncCalls.Load() != 1 {
		t.Fatalf("losing concurrent UpdateArtifact MUST NOT pollute workspace disk: expected 1 sync call, got %d", syncCalls.Load())
	}
	if maxInFlight.Load() != 1 {
		t.Fatalf("expected strictly serialized workspace sync per artifact, maxInFlight=%d", maxInFlight.Load())
	}
}

// ==============================
// P0-8：多挂载虚拟项目别名剥离与严禁回落 WorkspaceRoot
// ==============================

func TestP08MultiMountAliasStripAndNoFallbackToWorkspaceRoot(t *testing.T) {
	ctx := context.Background()
	base := t.TempDir()
	dirMain := filepath.Join(base, "main_root")
	dirAPI := filepath.Join(base, "repo_api")
	dirWeb := filepath.Join(base, "repo_web")
	for _, d := range []string{
		filepath.Join(dirMain, "docs"),
		filepath.Join(dirAPI, "docs"),
		dirWeb,
	} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatalf("mkdir %s: %v", d, err)
		}
	}
	// 在 dirMain 放一个诱饵文件，确保多挂载未指定 mount 时绝不会悄悄回落到 WorkspaceRoot！
	if err := os.WriteFile(filepath.Join(dirMain, "docs", "ambiguous.md"), []byte("# MAIN TRAP\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dirAPI, "docs", "spec.md"), []byte("# API SPEC\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dirWeb, "README.md"), []byte("# WEB README\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	resolver := &stubSessionResolver{
		contexts: map[string]*contracts.ArtifactSessionContext{
			"sess_multi": {
				SessionID:     "sess_multi",
				ProjectID:     "proj_multi",
				WorkspaceRoot: dirMain,
				AuthorizedMounts: []contracts.ArtifactMountInfo{
					{MountID: "mnt_api", RepoID: "repo_api", MountAlias: "api", ActiveTargetPath: dirAPI},
					{MountID: "mnt_web", RepoID: "repo_web", MountAlias: "web", ActiveTargetPath: dirWeb},
				},
			},
			"sess_single_mount": {
				SessionID:     "sess_single_mount",
				ProjectID:     "proj_single",
				WorkspaceRoot: dirMain,
				AuthorizedMounts: []contracts.ArtifactMountInfo{
					{MountID: "mnt_web", RepoID: "repo_web", MountAlias: "web", ActiveTargetPath: dirWeb},
				},
			},
			"sess_zero_mount": {
				SessionID:     "sess_zero_mount",
				WorkspaceRoot: dirMain,
			},
		},
	}

	svc, _, _, _ := newTestArtifactService(t, func(c *Config) {
		c.SessionResolver = resolver
	})

	// 1. 多挂载未指定 source_mount_id，但首段唯一命中别名 "api" -> 自动剥离首段从 dirAPI 导入成功！
	shaAPI, _, _, err := svc.ImportWorkspaceSource(ctx, "sess_multi", "", "api/docs/spec.md")
	if err != nil {
		t.Fatalf("expected alias-prefixed multi-mount import to succeed, got %v", err)
	}
	dataAPI, err := svc.readBlobAll(ctx, shaAPI)
	if err != nil || string(dataAPI) != "# API SPEC\n" {
		t.Fatalf("unexpected imported api content: %q err=%v", string(dataAPI), err)
	}

	// 2. 多挂载未指定 source_mount_id 且首段未命中任何别名 -> 严禁回落 WorkspaceRoot（即使 dirMain/docs/ambiguous.md 存在），返回 ReasonArtifactInvalidPath！
	_, _, _, err = svc.ImportWorkspaceSource(ctx, "sess_multi", "", "docs/ambiguous.md")
	assertErrorReason(t, err, contracts.ReasonArtifactInvalidPath)

	// 3. 多挂载显式指定 source_mount_id="mnt_web" -> 精准命中 dirWeb。
	shaWeb, _, _, err := svc.ImportWorkspaceSource(ctx, "sess_multi", "mnt_web", "README.md")
	if err != nil {
		t.Fatalf("expected explicit mount import to succeed, got %v", err)
	}
	dataWeb, err := svc.readBlobAll(ctx, shaWeb)
	if err != nil || string(dataWeb) != "# WEB README\n" {
		t.Fatalf("unexpected imported web content: %q err=%v", string(dataWeb), err)
	}

	// 4. 单挂载未指定 source_mount_id -> 取唯一挂载 dirWeb；零挂载 -> 取 WorkspaceRoot (dirMain)。
	if _, _, _, err := svc.ImportWorkspaceSource(ctx, "sess_single_mount", "", "README.md"); err != nil {
		t.Fatalf("expected single-mount import to succeed, got %v", err)
	}
	shaMain, _, _, err := svc.ImportWorkspaceSource(ctx, "sess_zero_mount", "", "docs/ambiguous.md")
	if err != nil {
		t.Fatalf("expected zero-mount fallback to WorkspaceRoot to succeed, got %v", err)
	}
	dataMain, _ := svc.readBlobAll(ctx, shaMain)
	if string(dataMain) != "# MAIN TRAP\n" {
		t.Fatalf("unexpected zero-mount content: %q", string(dataMain))
	}
}

// ==============================
// P1-4：CommonMark §4.5 反引号围栏、引用式/嵌套括号外链图与引号状态机 HTML 净化
// ==============================

func TestP14MarkdownSafetyCommonMarkFenceRefImagesAndHTMLStateMachine(t *testing.T) {
	blockedCases := []struct {
		name string
		md   string
	}{
		{
			name: "backtick_info_string_fence_bypass",
			md:   "```a`\n<script>alert(1)</script>\n```",
		},
		{
			name: "four_space_indented_not_a_fence",
			md:   "    ```html\n<script>alert(1)</script>\n    ```",
		},
		{
			name: "tab_indented_not_a_fence",
			md:   "\t```html\n<script>alert(1)</script>\n\t```",
		},
		{
			name: "inline_backtick_cannot_cross_blank_line",
			md:   "start `unclosed\n\n<script>alert(1)</script>\n\n` end",
		},
		{
			name: "nested_brackets_alt_external_image",
			md:   "![outer [inner] alt](https://evil.test/pixel.png)",
		},
		{
			name: "ref_style_full_external_image",
			md:   "![alt text][tracker]\n\n[tracker]: https://evil.test/t.png",
		},
		{
			name: "ref_style_collapsed_external_image",
			md:   "![tracker][]\n\n[tracker]: <http://evil.test/t.png>",
		},
		{
			name: "ref_style_shortcut_external_image",
			md:   "![tracker]\n\n[tracker]: //evil.test/t.png",
		},
		{
			name: "dangerous_tag_svg",
			md:   "<svg onload=\"alert(1)\"></svg>",
		},
		{
			name: "dangerous_tag_math",
			md:   "<math><mtext>x</mtext></math>",
		},
		{
			name: "dangerous_tag_meta",
			md:   "<meta http-equiv=\"refresh\" content=\"0;url=https://evil.test\">",
		},
		{
			name: "dangerous_tag_link",
			md:   "<link rel=\"stylesheet\" href=\"https://evil.test/a.css\">",
		},
		{
			name: "dangerous_tag_style",
			md:   "<style>body { background: url(https://evil.test/b.png); }</style>",
		},
		{
			name: "dangerous_tag_form",
			md:   "<form action=\"https://evil.test/steal\"><button>go</button></form>",
		},
		{
			name: "dangerous_tag_base",
			md:   "<base href=\"https://evil.test/\">",
		},
		{
			name: "quoted_gt_attr_onerror_double_quote",
			md:   `<img alt="a>b" onerror="alert(1)">`,
		},
		{
			name: "quoted_gt_attr_onclick_single_quote",
			md:   `<div title='x>y' onclick=alert(1)>hi</div>`,
		},
		{
			name: "quoted_gt_attr_javascript_href",
			md:   `<a title="a>b" href="javascript:alert(1)">click</a>`,
		},
		{
			name: "quoted_gt_attr_external_src",
			md:   `<img alt="a>b" src="https://evil.test/leak.png">`,
		},
		{
			name: "quoted_gt_attr_external_href",
			md:   `<a title="a>b" href="https://evil.test/phish">click</a>`,
		},
	}

	for _, tc := range blockedCases {
		t.Run("block_"+tc.name, func(t *testing.T) {
			err := ValidateDocumentFiles([]ResolvedArtifactFile{{
				Path:    "document.md",
				Content: []byte(tc.md),
			}})
			if err == nil {
				t.Fatalf("case %q MUST be rejected, got nil error for md=%q", tc.name, tc.md)
			}
		})
	}

	// 确认合法技术文档不会被误杀。
	validMD := `# 技术架构说明

普通数学比较式不应误报：当 a < b 且 c > d 时返回真。

普通 Markdown 文本链接与引用链接允许外链：[官方文档](https://example.com) 与 [参考][doc-ref]。

[doc-ref]: https://example.com/docs

嵌套括号本地图片允许：![架构图 [v1]](images/arch.png)。

行内代码允许演示标签：` + "`<svg><script>alert(1)</script></svg>`" + `。

合法 3 空格缩进围栏代码块允许示例：

   ` + "```html" + `
   <svg onload="alert(1)"></svg>
   <img alt="a>b" onerror="alert(1)" src="https://evil.test/a.png">
   ` + "```" + `
`
	if err := ValidateDocumentFiles([]ResolvedArtifactFile{{
		Path:    "document.md",
		Content: []byte(validMD),
	}}); err != nil {
		t.Fatalf("expected valid technical markdown document to pass safety check, got %v", err)
	}
}
