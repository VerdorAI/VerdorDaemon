//go:build unix

package daemon

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/mcpbridge"
	"github.com/VerdorAI/VerdorDaemon/internal/project"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type unifiedTagsTestFixture struct {
	store    *storage.SQLiteStore
	pm       *project.Manager
	pool     *DaemonCorePool
	sessSrv  *SessionServer
	projSrv  *ProjectServer
	reposDir string
}

func newUnifiedTagsTestFixture(t *testing.T) *unifiedTagsTestFixture {
	t.Helper()
	root := t.TempDir()
	daemonDir, reposDir := filepath.Join(root, "daemon"), filepath.Join(root, "repos")
	if err := os.MkdirAll(reposDir, 0o700); err != nil {
		t.Fatalf("mkdir repos: %v", err)
	}
	store, err := storage.Open(filepath.Join(daemonDir, "database.sqlite3"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	pm := project.NewManager(store, contracts.Paths{RootDir: daemonDir, ProjectsDir: filepath.Join(daemonDir, "p")}, nil)
	notice := NewNoticeBus("epoch-unified-tags", 0)
	t.Cleanup(notice.Close)
	pool := NewDaemonCorePool(CorePoolConfig{
		Store:    store,
		Projects: pm,
		Harnesses: &mockHarnessProvider{factory: func(_ contracts.OpenSessionOptions) *mockHarnessSession {
			return newMockHarnessSession(corev1.HarnessKind_HARNESS_KIND_BAMBOO, &corev1.HarnessCapabilities{})
		}},
		NoticeBus: notice,
	})
	t.Cleanup(func() { _ = pool.Close(context.Background()) })

	return &unifiedTagsTestFixture{
		store: store, pm: pm, pool: pool,
		sessSrv: NewSessionServer(pool), projSrv: NewProjectServer(pm, notice, pool), reposDir: reposDir,
	}
}

func (f *unifiedTagsTestFixture) makeRepoDir(t *testing.T, name string) string {
	t.Helper()
	dir := filepath.Join(f.reposDir, name)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatalf("mkdir %s: %v", name, err)
	}
	return dir
}

func (f *unifiedTagsTestFixture) mustTag(t *testing.T, ctx context.Context, name, icon, color string) *corev1.SessionTagDefinition {
	t.Helper()
	resp, err := f.sessSrv.UpsertTagDefinition(ctx, &corev1.UpsertTagDefinitionRequest{Name: name, Icon: icon, ColorToken: color})
	if err != nil {
		t.Fatalf("UpsertTagDefinition(%s): %v", name, err)
	}
	return resp.GetTag()
}

func TestNormalizeTagIconLucideKebabCase(t *testing.T) {
	maxValid := strings.Repeat("a", contracts.MaxTagIconLength)
	cases := []struct{ name, raw, want string }{
		{"default_tag", "tag", "tag"},
		{"lucide_kebab", "git-branch", "git-branch"},
		{"lucide_digit_segment", "folder-git-2", "folder-git-2"},
		{"trim_and_lower", "  Arrow-Up-Right  ", "arrow-up-right"},
		{"exact_64_bytes", maxValid, maxValid},
		{"empty_fallback", "", contracts.DefaultTagIcon},
		{"whitespace_fallback", "   ", contracts.DefaultTagIcon},
		{"leading_dash", "-bug", contracts.DefaultTagIcon},
		{"trailing_dash", "bug-", contracts.DefaultTagIcon},
		{"double_dash", "git--branch", contracts.DefaultTagIcon},
		{"underscore_invalid", "git_branch", contracts.DefaultTagIcon},
		{"space_invalid", "git branch", contracts.DefaultTagIcon},
		{"symbol_invalid", "bug!", contracts.DefaultTagIcon},
		{"non_ascii_invalid", "图标", contracts.DefaultTagIcon},
		{"exceed_64_bytes", maxValid + "a", contracts.DefaultTagIcon},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := contracts.NormalizeTagIcon(tc.raw); got != tc.want {
				t.Fatalf("NormalizeTagIcon(%q) = %q, want %q", tc.raw, got, tc.want)
			}
		})
	}
}

func TestUnifiedTagsMergeFull8SessionAndBatchDelete(t *testing.T) {
	ctx := context.Background()
	f := newUnifiedTagsTestFixture(t)

	srcA := f.mustTag(t, ctx, "源甲", "git-branch", "lapis")
	srcB := f.mustTag(t, ctx, "源乙", "terminal-square", "amber")
	target := f.mustTag(t, ctx, "主目标", "sparkles", "bamboo")
	fillers := make([]string, 0, 7)
	for i := 1; i <= 7; i++ {
		fillers = append(fillers, f.mustTag(t, ctx, fmt.Sprintf("占位%d", i), "circle-dot", "neutral").GetTagId())
	}

	// sFull 满载 8 标签（srcA 为 AI 来源 + 7 占位）；sBoth 同持 srcA/srcB/target；r1 绑定 srcA/srcB。
	sFull, err := f.sessSrv.CreateSession(ctx, &corev1.CreateSessionRequest{Title: "满载会话", InitialTagIds: fillers})
	if err != nil {
		t.Fatalf("CreateSession(sFull): %v", err)
	}
	sFullID := sFull.GetSession().GetSessionId()
	if _, err := f.store.AddSessionTags(ctx, sFullID, []*contracts.SessionTagBindingRecord{{
		TagID: srcA.GetTagId(), Origin: contracts.TagOriginAI, TaggedByModel: "test-model", Reason: "自动归类",
	}}); err != nil {
		t.Fatalf("AddSessionTags(sFull): %v", err)
	}

	sBoth, err := f.sessSrv.CreateSession(ctx, &corev1.CreateSessionRequest{
		Title: "重叠会话", InitialTagIds: []string{srcB.GetTagId(), target.GetTagId()},
	})
	if err != nil {
		t.Fatalf("CreateSession(sBoth): %v", err)
	}
	if _, err := f.store.AddSessionTags(ctx, sBoth.GetSession().GetSessionId(), []*contracts.SessionTagBindingRecord{{
		TagID: srcA.GetTagId(), Origin: contracts.TagOriginAI,
	}}); err != nil {
		t.Fatalf("AddSessionTags(sBoth): %v", err)
	}

	repoResp, err := f.projSrv.RegisterRepo(ctx, &corev1.RegisterRepoRequest{
		OriginRootPath: f.makeRepoDir(t, "core-repo"), DisplayName: "CoreRepo",
		TagIds: []string{srcA.GetTagId(), srcB.GetTagId()},
	})
	if err != nil {
		t.Fatalf("RegisterRepo: %v", err)
	}
	repoID := repoResp.GetRepo().GetRepoId()

	if _, err := f.sessSrv.MergeTagDefinitions(ctx, &corev1.MergeTagDefinitionsRequest{
		SourceTagIds: []string{target.GetTagId()}, TargetTagId: target.GetTagId(),
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("self-only merge code = %v, want InvalidArgument", status.Code(err))
	}

	mergeResp, err := f.sessSrv.MergeTagDefinitions(ctx, &corev1.MergeTagDefinitionsRequest{
		SourceTagIds: []string{srcA.GetTagId(), srcB.GetTagId(), target.GetTagId(), srcA.GetTagId()},
		TargetTagId:  target.GetTagId(),
	})
	if err != nil {
		t.Fatalf("MergeTagDefinitions: %v", err)
	}
	if mergeResp.GetMergedTagCount() != 2 || mergeResp.GetAffectedSessionCount() != 2 || mergeResp.GetAffectedRepoCount() != 1 ||
		mergeResp.GetTargetTag().GetSessionCount() != 2 || mergeResp.GetTargetTag().GetRepoCount() != 1 {
		t.Fatalf("unexpected merge response: %+v", mergeResp)
	}

	fullTags, err := f.store.GetSessionTags(ctx, sFullID)
	if err != nil || len(fullTags) != contracts.MaxSessionTags {
		t.Fatalf("sFull tags len = %d (err=%v), want 8", len(fullTags), err)
	}
	migratedAI := false
	for _, b := range fullTags {
		if b.TagID == target.GetTagId() && b.Origin == contracts.TagOriginAI && b.TaggedByModel == "test-model" {
			migratedAI = true
		}
	}
	if !migratedAI {
		t.Fatalf("expected sFull merged target tag to retain AI origin, got %+v", fullTags)
	}

	reloadedRepo, err := f.store.GetRegisteredRepo(ctx, repoID)
	if err != nil || !slices.Equal(reloadedRepo.Tags, []string{"主目标"}) || len(reloadedRepo.TagRefs) != 1 {
		t.Fatalf("repo after merge unexpected: tags=%v refs=%+v err=%v", reloadedRepo.Tags, reloadedRepo.TagRefs, err)
	}

	tooMany := make([]string, contracts.MaxBatchTagDefs+1)
	for i := range tooMany {
		tooMany[i] = fmt.Sprintf("tag_%d", i)
	}
	if _, err := f.sessSrv.BatchDeleteTagDefinitions(ctx, &corev1.BatchDeleteTagDefinitionsRequest{TagIds: tooMany}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("BatchDeleteTagDefinitions(>100) code = %v, want InvalidArgument", status.Code(err))
	}
	delResp, err := f.sessSrv.BatchDeleteTagDefinitions(ctx, &corev1.BatchDeleteTagDefinitionsRequest{
		TagIds: []string{target.GetTagId(), fillers[0]},
	})
	if err != nil || delResp.GetDeletedCount() != 2 || delResp.GetAffectedSessionCount() != 2 || delResp.GetAffectedRepoCount() != 1 {
		t.Fatalf("unexpected batch delete response: %+v err=%v", delResp, err)
	}
}

func TestBatchUpdateSessionTagsArchivedLimitDeltaAndAutoTagSilence(t *testing.T) {
	ctx := context.Background()
	f := newUnifiedTagsTestFixture(t)

	tAI := f.mustTag(t, ctx, "AI旧标", "code-2", "lapis").GetTagId()
	tNew := f.mustTag(t, ctx, "新增目标", "code-2", "bamboo").GetTagId()
	eightTags := make([]string, 0, contracts.MaxSessionTags)
	for i := 1; i <= contracts.MaxSessionTags; i++ {
		eightTags = append(eightTags, f.mustTag(t, ctx, fmt.Sprintf("满额%d", i), "tag", "neutral").GetTagId())
	}

	sActive, err := f.sessSrv.CreateSession(ctx, &corev1.CreateSessionRequest{Title: "活跃会话"})
	if err != nil {
		t.Fatalf("CreateSession(sActive): %v", err)
	}
	sActiveID := sActive.GetSession().GetSessionId()
	if _, err := f.store.AddSessionTags(ctx, sActiveID, []*contracts.SessionTagBindingRecord{{
		TagID: tAI, Origin: contracts.TagOriginAI, TaggedByModel: "bamboo", Reason: "首轮归类",
	}}); err != nil {
		t.Fatalf("AddSessionTags: %v", err)
	}
	sFull, err := f.sessSrv.CreateSession(ctx, &corev1.CreateSessionRequest{Title: "满载8标会话", InitialTagIds: eightTags})
	if err != nil {
		t.Fatalf("CreateSession(sFull): %v", err)
	}
	sArch, err := f.sessSrv.CreateSession(ctx, &corev1.CreateSessionRequest{Title: "已归档会话"})
	if err != nil {
		t.Fatalf("CreateSession(sArch): %v", err)
	}
	sArchID := sArch.GetSession().GetSessionId()
	if err := f.store.ArchiveSessions(ctx, []*corev1.SessionArchiveSnapshot{{SessionId: sArchID, ArchivedUnixMs: 123456}}); err != nil {
		t.Fatalf("ArchiveSessions: %v", err)
	}

	resp, err := f.sessSrv.BatchUpdateSessionTags(ctx, &corev1.BatchUpdateSessionTagsRequest{
		SessionIds:   []string{sActiveID, sFull.GetSession().GetSessionId(), sArchID, "sess_missing"},
		AddTagIds:    []string{tNew},
		RemoveTagIds: []string{tAI},
	})
	if err != nil || resp.GetUpdatedCount() != 1 || resp.GetSkippedArchivedCount() != 2 || resp.GetSkippedLimitCount() != 1 {
		t.Fatalf("unexpected BatchUpdateSessionTags response: %+v err=%v", resp, err)
	}

	deltas, err := f.store.ListPendingContextDeltas(ctx, sActiveID)
	if err != nil || len(deltas) != 2 {
		t.Fatalf("sActive pending deltas = %d (err=%v), want 2", len(deltas), err)
	}
	if gotActive, gErr := f.store.GetSession(ctx, sActiveID); gErr != nil || gotActive.AutoTagState != 2 {
		t.Fatalf("sActive AutoTagState = %d (err=%v), want 2", gotActive.AutoTagState, gErr)
	}
	if gotFullTags, _ := f.store.GetSessionTags(ctx, sFull.GetSession().GetSessionId()); len(gotFullTags) != contracts.MaxSessionTags {
		t.Fatalf("sFull tags len = %d, want 8", len(gotFullTags))
	}
}

func TestRepoTagsCompatBatchUpdateAndMax12Limit(t *testing.T) {
	ctx := context.Background()
	f := newUnifiedTagsTestFixture(t)
	existingTag := f.mustTag(t, ctx, "前端", "layout-grid", "plum")

	// 旧客户端 RegisterRepo / UpdateRegisteredRepo 仅传 tags 字符串：复用全局定义并按需新建，双向维持一致。
	legacyRepo, err := f.projSrv.RegisterRepo(ctx, &corev1.RegisterRepoRequest{
		OriginRootPath: f.makeRepoDir(t, "legacy-client-repo"), DisplayName: "LegacyRepo",
		Tags: []string{"  前端  ", "Desktop"},
	})
	if err != nil {
		t.Fatalf("RegisterRepo(legacy tags): %v", err)
	}
	repoID := legacyRepo.GetRepo().GetRepoId()
	if !slices.Equal(legacyRepo.GetRepo().GetTags(), []string{"前端", "Desktop"}) ||
		len(legacyRepo.GetRepo().GetTagRefs()) != 2 ||
		legacyRepo.GetRepo().GetTagRefs()[0].GetTagId() != existingTag.GetTagId() ||
		legacyRepo.GetRepo().GetTagRefs()[0].GetIcon() != "layout-grid" {
		t.Fatalf("legacy RegisterRepo tag compat mismatch: %+v", legacyRepo.GetRepo())
	}

	legacyUpd, err := f.projSrv.UpdateRegisteredRepo(ctx, &corev1.UpdateRegisteredRepoRequest{
		RepoId: repoID, UpdateTags: true, Tags: []string{"前端", "WebSPA"},
	})
	if err != nil || !slices.Equal(legacyUpd.GetRepo().GetTags(), []string{"前端", "WebSPA"}) || len(legacyUpd.GetRepo().GetTagRefs()) != 2 {
		t.Fatalf("legacy UpdateRegisteredRepo mismatch: repo=%+v err=%v", legacyUpd.GetRepo(), err)
	}

	// 新客户端 UpdateRegisteredRepo(update_tag_ids=true) 支持空数组清空。
	cleared, err := f.projSrv.UpdateRegisteredRepo(ctx, &corev1.UpdateRegisteredRepoRequest{
		RepoId: repoID, UpdateTagIds: true, TagIds: nil,
	})
	if err != nil || len(cleared.GetRepo().GetTags()) != 0 || len(cleared.GetRepo().GetTagRefs()) != 0 {
		t.Fatalf("expected cleared repo tags: repo=%+v err=%v", cleared.GetRepo(), err)
	}

	// 批量项目打标：单项目 12 标签上限跳过计数。
	twelveIDs := make([]string, 0, contracts.MaxRepoTags)
	for i := 1; i <= contracts.MaxRepoTags; i++ {
		twelveIDs = append(twelveIDs, f.mustTag(t, ctx, fmt.Sprintf("仓标%d", i), "tag", "neutral").GetTagId())
	}
	fullRepo, err := f.projSrv.RegisterRepo(ctx, &corev1.RegisterRepoRequest{
		OriginRootPath: f.makeRepoDir(t, "full-12-repo"), DisplayName: "FullRepo", TagIds: twelveIDs,
	})
	if err != nil {
		t.Fatalf("RegisterRepo(12 tags): %v", err)
	}
	batchResp, err := f.projSrv.BatchUpdateRepoTags(ctx, &corev1.BatchUpdateRepoTagsRequest{
		RepoIds: []string{repoID, fullRepo.GetRepo().GetRepoId()}, AddTagIds: []string{existingTag.GetTagId()},
	})
	if err != nil || batchResp.GetUpdatedCount() != 1 || batchResp.GetSkippedLimitCount() != 1 {
		t.Fatalf("unexpected BatchUpdateRepoTags response: %+v err=%v", batchResp, err)
	}
	reloaded, err := f.store.GetRegisteredRepo(ctx, repoID)
	if err != nil || !slices.Equal(reloaded.Tags, []string{"前端"}) || len(reloaded.TagRefs) != 1 {
		t.Fatalf("legacyRepo after batch add unexpected: tags=%v refs=%+v err=%v", reloaded.Tags, reloaded.TagRefs, err)
	}
}

func TestCreateSessionInitialTagIDsAndBug0157NoAIWrite(t *testing.T) {
	ctx := context.Background()
	f := newUnifiedTagsTestFixture(t)
	tid := f.mustTag(t, ctx, "专项联调", "git-pull-request", "bamboo").GetTagId()

	// 1. CreateSession 与 CreateSessionStream 携带 initial_tag_ids：立即绑定 origin="user" 且零首轮 ContextDelta。
	created, err := f.sessSrv.CreateSession(ctx, &corev1.CreateSessionRequest{Title: "预带标签新对话", InitialTagIds: []string{tid}})
	if err != nil {
		t.Fatalf("CreateSession(initial_tag_ids): %v", err)
	}
	sum := created.GetSession()
	if len(sum.GetTags()) != 1 || sum.GetTags()[0].GetTagId() != tid || sum.GetTags()[0].GetOrigin() != corev1.TagOrigin_TAG_ORIGIN_USER || sum.GetPendingContextDeltaCount() != 0 {
		t.Fatalf("unexpected CreateSession initial tags/delta: tags=%+v deltas=%d", sum.GetTags(), sum.GetPendingContextDeltaCount())
	}

	stream := newFakeCreateSessionStream(ctx)
	if err := f.sessSrv.CreateSessionStream(&corev1.CreateSessionRequest{Title: "流式预带标签", InitialTagIds: []string{tid}}, stream); err != nil {
		t.Fatalf("CreateSessionStream(initial_tag_ids): %v", err)
	}
	var readySess *corev1.SessionSummary
	for _, fr := range stream.snapshotFrames() {
		if r := fr.GetReady(); r != nil {
			readySess = r.GetSession()
		}
	}
	if readySess == nil || len(readySess.GetTags()) != 1 || readySess.GetTags()[0].GetTagId() != tid || readySess.GetPendingContextDeltaCount() != 0 {
		t.Fatalf("unexpected CreateSessionStream ready session tags: %+v", readySess)
	}

	if _, err := f.sessSrv.CreateSession(ctx, &corev1.CreateSessionRequest{
		Title: "非法标签", InitialTagIds: []string{"tag_does_not_exist"},
	}); status.Code(err) != codes.NotFound {
		t.Fatalf("CreateSession(missing initial_tag_id) code = %v, want NotFound", status.Code(err))
	}

	// 2. BUG 0157 回归：AI 经 verdor_manage_session_tags 对全局标签库严格只读且对 repo_tag_bindings 零写入。
	repoResp, err := f.projSrv.RegisterRepo(ctx, &corev1.RegisterRepoRequest{
		OriginRootPath: f.makeRepoDir(t, "bug0157-repo"), DisplayName: "Bug0157Repo", TagIds: []string{tid},
	})
	if err != nil {
		t.Fatalf("RegisterRepo: %v", err)
	}
	prov, err := mcpbridge.NewTagToolProvider(f.store, f.pool.ResolveSessionTagMeta, f.pool.NotifySessionTagsChanged)
	if err != nil {
		t.Fatalf("NewTagToolProvider: %v", err)
	}
	for _, payload := range []string{
		`{"action":"add","tags":["AI私建新标"]}`,
		`{"action":"create","tags":["AI私建新标"]}`,
		`{"action":"merge","tags":["专项联调"]}`,
		`{"action":"delete","tags":["专项联调"]}`,
	} {
		res, callErr := prov.CallTool(ctx, contracts.MCPToolCallRequest{
			SessionID: sum.GetSessionId(), ToolName: mcpbridge.ToolNameManageSessionTags, ArgumentsJSON: payload,
		})
		if callErr != nil || !res.IsError {
			t.Fatalf("expected BUG 0157 rejection for %s, got res=%+v err=%v", payload, res, callErr)
		}
	}
	if defs, err := f.store.ListTagDefinitions(ctx); err != nil || len(defs) != 1 || defs[0].TagID != tid {
		t.Fatalf("global tag definitions mutated by AI: %+v err=%v", defs, err)
	}
	if repoTags, err := f.store.GetRepoTags(ctx, repoResp.GetRepo().GetRepoId()); err != nil || len(repoTags) != 1 || repoTags[0].TagID != tid {
		t.Fatalf("repo_tag_bindings mutated by AI: %+v err=%v", repoTags, err)
	}
}
