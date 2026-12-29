package github

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

func TestGraphQLTimelineParsingInlineAttachmentAndDismissalBackfill(t *testing.T) {
	p := NewPlugin()
	// 预热审阅者头像缓存，验证全员头像汇入 avatarMap。
	bobAvatar := "https://avatars.githubusercontent.com/u/3?v=4"
	if norm, ok := normalizeGitHubAvatarURL(bobAvatar); ok {
		p.avatars.put(norm, "data:image/png;base64,iVBORw0KGgo=", false, avatarPositiveTTL, time.Now())
	}
	mock := newTestMockHost("gho_timeline_gql")
	mock.httpHandler = func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
		if req.GetMethod() == http.MethodPost && strings.HasSuffix(req.GetUrl(), "/graphql") {
			return &pluginv1.HttpFetchResponse{
				StatusCode: 200,
				Body: []byte(`{"data":{"repository":{"pullRequest":{
					"number":251,"title":"Timeline PR","body":"desc","state":"OPEN","isDraft":false,"merged":false,
					"url":"https://github.com/momentstream/billing-service/pull/251",
					"createdAt":"2026-12-28T09:00:00Z","updatedAt":"2026-12-28T11:00:00Z",
					"authorAssociation":"OWNER","additions":10,"deletions":2,"changedFiles":1,"reviewDecision":"CHANGES_REQUESTED",
					"headRefName":"feat/tl","headRefOid":"aaaa1111","baseRefName":"main","baseRefOid":"00001111",
					"author":{"login":"author1","avatarUrl":"https://avatars.githubusercontent.com/u/1?v=4"},
					"comments":{"totalCount":1,"nodes":[{"databaseId":9001,"body":"hi","createdAt":"2026-12-28T09:10:00Z","url":"https://github.com/momentstream/billing-service/pull/251#issuecomment-9001","author":{"login":"alice","avatarUrl":"https://avatars.githubusercontent.com/u/2?v=4"}}]},
					"latestOpinionatedReviews":{"nodes":[{"databaseId":302,"state":"CHANGES_REQUESTED","submittedAt":"2026-12-28T10:15:00Z","author":{"login":"bob","avatarUrl":"https://avatars.githubusercontent.com/u/3?v=4"}}]},
					"latestReviews":{"nodes":[{"databaseId":302,"state":"CHANGES_REQUESTED","submittedAt":"2026-12-28T10:15:00Z","author":{"login":"bob","avatarUrl":"https://avatars.githubusercontent.com/u/3?v=4"}}]},
					"reviewRequests":{"nodes":[{"requestedReviewer":{"__typename":"Bot","login":"copilot-reviewer"}},{"requestedReviewer":{"__typename":"Team","name":"Core","slug":"core","combinedSlug":"momentstream/core"}}]},
					"reviews":{"totalCount":2,"nodes":[{"databaseId":302,"state":"CHANGES_REQUESTED"}]},
					"reviewThreads":{"nodes":[{"id":"PRRT_1","isResolved":false,"isOutdated":false,"path":"calc.go","line":18,"startLine":16,"diffSide":"LEFT","comments":{"nodes":[{"databaseId":7001,"body":"fix rounding","createdAt":"2026-12-28T10:15:00Z","url":"https://github.com/momentstream/billing-service/pull/251#discussion_r7001","author":{"login":"bob","avatarUrl":"https://avatars.githubusercontent.com/u/3?v=4"},"pullRequestReview":{"databaseId":302}}]}}]},
					"timelineItems":{"totalCount":9,"nodes":[
						{"__typename":"PullRequestCommit","id":"PRC_1","url":"https://github.com/momentstream/billing-service/pull/251/commits/aaaa11112222","commit":{"oid":"aaaa11112222","abbreviatedOid":"aaaa111","messageHeadline":"feat: init","committedDate":"2026-12-28T09:05:00Z","author":{"name":"Author","user":{"login":"author1"}},"statusCheckRollup":{"state":"SUCCESS"}}},
						{"__typename":"IssueComment","id":"IC_1","databaseId":9001,"body":"hi","authorAssociation":"MEMBER","createdAt":"2026-12-28T09:10:00Z","author":{"login":"alice"}},
						{"__typename":"RenamedTitleEvent","id":"EV_RN","createdAt":"2026-12-28T09:12:00Z","actor":{"login":"author1"},"previousTitle":"Old","currentTitle":"Timeline PR"},
						{"__typename":"PullRequestReview","id":"PRR_301","databaseId":301,"state":"DISMISSED","body":"","submittedAt":"2026-12-28T09:30:00Z","commit":{"oid":"aaaa11112222","abbreviatedOid":"aaaa111"},"author":{"login":"carol"}},
						{"__typename":"ReviewDismissedEvent","id":"EV_DM","createdAt":"2026-12-28T09:40:00Z","dismissalMessage":"outdated","actor":{"login":"maintainer"},"review":{"databaseId":301,"author":{"login":"carol"}}},
						{"__typename":"PullRequestReview","id":"PRR_302","databaseId":302,"state":"CHANGES_REQUESTED","body":"Needs fix","submittedAt":"2026-12-28T10:15:00Z","commit":{"oid":"aaaa11112222","abbreviatedOid":"aaaa111"},"author":{"login":"bob","avatarUrl":"https://avatars.githubusercontent.com/u/3?v=4"}},
						{"__typename":"AssignedEvent","id":"EV_AS","createdAt":"2026-12-28T10:20:00Z","actor":{"login":"author1"},"assignee":{"__typename":"Bot","login":"merge-bot"}},
						{"__typename":"ReferencedEvent","id":"EV_RNUL","createdAt":"2026-12-28T10:25:00Z","actor":{"login":"bob"},"commit":null,"commitRepository":null},
						{"__typename":"HeadRefForcePushedEvent","id":"EV_FP","createdAt":"2026-12-28T10:30:00Z","actor":{"login":"author1"},"beforeCommit":{"oid":"00001111","abbreviatedOid":"0000111"},"afterCommit":{"oid":"aaaa11112222","abbreviatedOid":"aaaa111"}}
					]},
					"commits":{"nodes":[]}
				}}}}`),
			}
		}
		return defaultMockGitHubHTTP(req)
	}
	ctx := pluginsdk.WithLocale(pluginsdk.WithCallHostClient(context.Background(), pluginsdk.NewHostClient(mock, "")), pluginsdk.LocaleZhCN)

	resp, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{DataKey: "pr:momentstream/billing-service#251:discussion"})
	if err != nil || resp.GetErrorMessage() != "" {
		t.Fatalf("QueryData(discussion) failed: %+v err=%v", resp, err)
	}
	var got struct {
		Timeline       []sliceTimelineEntry `json:"timeline"`
		ReviewsSummary sliceReviewsSummary  `json:"reviewsSummary"`
		TimelineMeta   sliceTimelineMeta    `json:"timelineMeta"`
		AvatarMap      map[string]string    `json:"avatarMap"`
	}
	if err := json.Unmarshal([]byte(resp.GetPayloadJson()), &got); err != nil {
		t.Fatalf("unmarshal discussion payload: %v", err)
	}
	if got.TimelineMeta.Source != "graphql" || got.TimelineMeta.TotalCount != 9 || got.TimelineMeta.ShownCount != 9 || got.TimelineMeta.Truncated {
		t.Fatalf("unexpected timelineMeta: %+v", got.TimelineMeta)
	}
	if len(got.Timeline) != 8 {
		t.Fatalf("expected 8 entries, got %d", len(got.Timeline))
	}
	if cg := got.Timeline[0]; cg.EntryKind != "commit_group" || cg.ID != "commits-aaaa111" || cg.Commits[0].StatusTone != "done" {
		t.Fatalf("unexpected commit_group: %+v", cg)
	}
	if r1 := got.Timeline[3]; r1.ID != "review-301" || r1.DismissedBy != "maintainer" || r1.DismissalMessage != "outdated" {
		t.Fatalf("review-301 dismissal backfill mismatch: %+v", r1)
	}
	if r2 := got.Timeline[5]; r2.ID != "review-302" || len(r2.InlineComments) != 1 || r2.InlineComments[0].Path != "calc.go" || r2.InlineComments[0].Side != "deletions" {
		t.Fatalf("review-302 inline comment mismatch: %+v", r2)
	}
	if got.ReviewsSummary.ChangesRequestedCount != 1 || got.ReviewsSummary.PendingCount != 2 || got.AvatarMap[bobAvatar] == "" || got.Timeline[6].Detail.Targets[0].Login != "merge-bot" {
		t.Fatalf("summary/avatar/bot mismatch: sum=%+v avatars=%+v ev=%+v", got.ReviewsSummary, got.AvatarMap, got.Timeline[6])
	}

	prSheet, _ := p.Server().GetView(ctx, &pluginv1.GetViewRequest{ViewId: "pr-momentstream/billing-service#251", Slot: "sheet"})
	prThread := findViewNode(prSheet.GetDocument().GetRoot(), "pr-comment-thread")
	for _, want := range []string{`"diffTabStateKey":"detail_tab"`, `"diffTargetId":"pr-diff-viewer"`, `"commitViewIdPrefix":"commit-momentstream/billing-service@"`, `"openItemActionId":"open_item"`} {
		if !strings.Contains(prThread.GetPropsJson(), want) {
			t.Fatalf("pr-comment-thread missing prop %s", want)
		}
	}
	issSheet, _ := p.Server().GetView(ctx, &pluginv1.GetViewRequest{ViewId: "issue-momentstream/billing-service#77", Slot: "sheet"})
	if !strings.Contains(issSheet.GetDocument().GetRoot().GetPropsJson(), `"commitViewIdPrefix":"commit-momentstream/billing-service@"`) {
		t.Fatalf("issue-comment-thread missing commitViewIdPrefix")
	}
}

func TestReviewsSummaryAuthoritativeFoldingNoOverwriteAndSafeAnchors(t *testing.T) {
	pr := &ghPullRequest{User: ghUser{Login: "prAuthor"}}
	opinionated := []ghPullRequestReview{
		{ID: 101, User: ghUser{Login: "alice"}, State: "APPROVED", SubmittedAt: "2026-12-28T10:00:00Z"},
		{ID: 99, User: ghUser{Login: "oldRev"}, State: "CHANGES_REQUESTED", SubmittedAt: "2026-12-27T08:00:00Z"},
	}
	latest := []ghPullRequestReview{
		{ID: 102, User: ghUser{Login: "alice"}, State: "COMMENTED", SubmittedAt: "2026-12-28T10:05:00Z"},
		{ID: 103, User: ghUser{Login: "prAuthor"}, State: "COMMENTED", SubmittedAt: "2026-12-28T10:06:00Z"},
		{ID: 104, User: ghUser{Login: "commenter"}, State: "COMMENTED", SubmittedAt: "2026-12-28T10:07:00Z"},
		{ID: 105, User: ghUser{Login: "rereq"}, State: "APPROVED", SubmittedAt: "2026-12-28T09:00:00Z"},
	}
	requests := []ghReviewRequest{{Login: "rereq"}, {Login: "org/platform", IsTeam: true}}
	timeline := []sliceTimelineEntry{
		{ID: "review-101", EntryKind: "review", State: "approved"},
		{ID: "review-104", EntryKind: "review", State: "commented"},
	}
	sum := buildReviewsSummary(pluginsdk.LocaleZhCN, pr, opinionated, latest, requests, timeline)
	if sum.Decision != "CHANGES_REQUESTED" || sum.ChangesRequestedCount != 1 || sum.ApprovedCount != 1 || sum.PendingCount != 2 || len(sum.Reviewers) != 5 {
		t.Fatalf("unexpected summary: %+v", sum)
	}
	// 排序：changes_requested(oldRev 无死锚) -> approved(alice 不被 COMMENTED 覆写) -> pending(org/platform, rereq) -> commented(commenter)；排除 prAuthor。
	if sum.Reviewers[0].Login != "oldRev" || sum.Reviewers[0].LatestReviewAnchorID != "" ||
		sum.Reviewers[1].Login != "alice" || sum.Reviewers[1].State != "approved" || sum.Reviewers[1].LatestReviewAnchorID != "review-101" ||
		sum.Reviewers[2].State != "pending" || sum.Reviewers[3].State != "pending" || sum.Reviewers[3].LatestReviewAnchorID != "" ||
		sum.Reviewers[4].Login != "commenter" || sum.Reviewers[4].LatestReviewAnchorID != "review-104" {
		t.Fatalf("unexpected folded reviewers: %+v", sum.Reviewers)
	}
	if emptySum := buildReviewsSummary(pluginsdk.LocaleZhCN, &ghPullRequest{User: ghUser{Login: "me"}}, nil, nil, nil, nil); emptySum.Decision != "" || emptySum.DecisionLabel != "" {
		t.Fatalf("empty PR must derive empty decision, got %+v", emptySum)
	}
	if pendingOnly := buildReviewsSummary(pluginsdk.LocaleZhCN, &ghPullRequest{User: ghUser{Login: "me"}}, nil, nil, []ghReviewRequest{{Login: "alice"}}, nil); pendingOnly.Decision != "REVIEW_REQUIRED" {
		t.Fatalf("pending-only PR must derive REVIEW_REQUIRED, got %+v", pendingOnly)
	}
}

func TestRESTTimelineSlidingTailWindowHeterogeneousJSONAndDegradation(t *testing.T) {
	makeEvents := func(start, count int) []byte {
		arr := make([]map[string]any, 0, count)
		for i := 0; i < count; i++ {
			id := start + i
			arr = append(arr, map[string]any{
				"id": id, "event": "labeled", "created_at": fmt.Sprintf("2026-12-28T10:%02d:%02dZ", (id/60)%60, id%60),
				"actor": map[string]any{"login": fmt.Sprintf("u%d", id)}, "label": map[string]any{"name": fmt.Sprintf("l%d", id)},
			})
		}
		raw, _ := json.Marshal(arr)
		return raw
	}

	// 1. 101 条（lastPage==2）：完整拼接 page1+page2 全部 101 条（不截断丢弃早期历史），且解析 committed Git 作者与安全 URL。
	p := NewPlugin()
	var calls101 atomic.Int32
	mock := newTestMockHost("")
	mock.httpHandler = func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
		calls101.Add(1)
		if strings.Contains(req.GetUrl(), "page=2") {
			return &pluginv1.HttpFetchResponse{StatusCode: 200, Body: []byte(`[{"event":"committed","sha":"abcdef1234567","message":"fix: tail\nbody","author":{"name":"Git Author","email":"a@b.c","date":"2026-12-28T12:00:00Z"},"url":"https://api.github.com/repos/o/r/git/commits/abcdef1234567"}]`)}
		}
		return &pluginv1.HttpFetchResponse{
			StatusCode: 200, Headers: map[string]string{"Link": `<https://api.github.com/repos/o/r/issues/1/timeline?per_page=100&page=2>; rel="last"`},
			Body: makeEvents(1, 100),
		}
	}
	hc := pluginsdk.NewHostClient(mock, "")
	ctx := pluginsdk.WithCallHostClient(context.Background(), hc)
	tl101, err := p.fetchIssueTimeline(ctx, hc, "o", "r", 1)
	if err != nil || tl101.TotalCount != 101 || tl101.RawShownCount != 101 || tl101.Truncated || calls101.Load() != 2 {
		t.Fatalf("101-event full pagination mismatch: res=%+v calls=%d err=%v", tl101, calls101.Load(), err)
	}
	if last := tl101.Items[len(tl101.Items)-1]; last.CommitItem == nil || last.CommitItem.Author != "Git Author" || strings.Contains(last.CommitItem.URL, "api.github.com") {
		t.Fatalf("committed git author/url mismatch: %+v", last)
	}

	// 2. lastPage==3（共 210 条）：完整拉取 3 页全部 210 条动态，不截断。
	p.invalidateHTTPCache()
	var calls3 atomic.Int32
	mock.httpHandler = func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
		calls3.Add(1)
		switch {
		case strings.Contains(req.GetUrl(), "page=3"):
			return &pluginv1.HttpFetchResponse{StatusCode: 200, Body: makeEvents(201, 10)}
		case strings.Contains(req.GetUrl(), "page=2"):
			return &pluginv1.HttpFetchResponse{StatusCode: 200, Body: makeEvents(101, 100)}
		default:
			return &pluginv1.HttpFetchResponse{StatusCode: 200, Headers: map[string]string{"Link": `<https://api.github.com/repos/o/r/issues/2/timeline?per_page=100&page=3>; rel="last"`}, Body: makeEvents(1, 100)}
		}
	}
	tl210, err := p.fetchIssueTimeline(ctx, hc, "o", "r", 2)
	if err != nil || tl210.TotalCount != 210 || tl210.RawShownCount != 210 || tl210.Truncated || calls3.Load() != 3 {
		t.Fatalf("lastPage=3 full pagination mismatch: res=%+v calls=%d err=%v", tl210, calls3.Load(), err)
	}

	// 3. commit_url API 地址转网页 URL + cross-referenced merged + REST review_dismissed 回填 + 403 降级保 CommentsErr==nil。
	rawMix := []json.RawMessage{
		json.RawMessage(`{"id":10,"event":"referenced","created_at":"2026-12-28T10:00:00Z","actor":{"login":"bob"},"commit_id":"deadbeef1234","commit_url":"https://api.github.com/repos/other/repo/commits/deadbeef1234"}`),
		json.RawMessage(`{"event":"cross-referenced","created_at":"2026-12-28T10:05:00Z","actor":{"login":"alice"},"source":{"type":"issue","issue":{"number":88,"title":"Fix","state":"closed","html_url":"https://github.com/o/r/pull/88","pull_request":{"merged_at":"2026-12-28T09:50:00Z"}}}}`),
		json.RawMessage(`{"id":20,"event":"review_dismissed","created_at":"2026-12-28T10:10:00Z","actor":{"login":"lead"},"dismissed_review":{"review_id":555,"dismissal_message":"stale"}}`),
	}
	parsedItems, _ := parseRESTTimelineEvents(rawMix, "github.com", "o", "r", pluginsdk.LocaleZhCN)
	backfillReviewDismissals(parsedItems, []ghPullRequestReview{{ID: 555, User: ghUser{Login: "reviewerX"}}})
	if d := parsedItems[0].Entry.Detail; d == nil || d.CommitURL != "https://github.com/other/repo/commit/deadbeef1234" || d.CommitOpenViewID != "commit-other/repo@deadbeef1234" {
		t.Fatalf("commit_url conversion failed: %+v", d)
	}
	if s := parsedItems[1].Entry.Detail.Source; s == nil || s.Kind != "pr" || s.State != "merged" || s.OpenViewID != "pr-o/r#88" {
		t.Fatalf("cross-referenced merged mismatch: %+v", s)
	}
	if d := parsedItems[2].Entry.Detail; d == nil || d.ReviewAuthor != "reviewerX" || d.DismissalMessage != "stale" {
		t.Fatalf("REST review_dismissed backfill failed: %+v", d)
	}

	p.invalidateHTTPCache()
	mock.httpHandler = func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
		if strings.Contains(req.GetUrl(), "/issues/251/timeline") || strings.Contains(req.GetUrl(), "/pulls/251/reviews") {
			return &pluginv1.HttpFetchResponse{StatusCode: http.StatusForbidden, Body: []byte(`{"message":"forbidden"}`)}
		}
		return defaultMockGitHubHTTP(req)
	}
	bundle, bErr := p.fetchPullRequestBundle(ctx, hc, "momentstream", "billing-service", 251)
	if bErr != nil || bundle.CommentsErr != nil || !bundle.TimelineDegraded || !bundle.Partial || len(bundle.IssueComments) != 1 {
		t.Fatalf("403 degradation must keep CommentsErr==nil: bundle=%+v err=%v", bundle, bErr)
	}
}

func TestTimelineCompactionRFC3339WindowCommitsAndEmptyReviews(t *testing.T) {
	mkEv := func(idx int, evType, actor, rawTime string, d *sliceTimelineEventDetail) rawTimelineItem {
		ts, ok := parseRFC3339Time(rawTime)
		return rawTimelineItem{OrigIndex: idx, OccurredAt: ts, HasTime: ok, Entry: sliceTimelineEntry{ID: fmt.Sprintf("ev-%d", idx), EntryKind: "event", EventType: evType, Actor: actor, CreatedAt: formatTimelineDisplayTime(rawTime, ts, ok), Detail: d}}
	}
	mustT := func(s string) time.Time { ts, _ := parseRFC3339Time(s); return ts }
	items := []rawTimelineItem{
		mkEv(0, "labeled", "alice", "2026-12-28T10:00:00Z", &sliceTimelineEventDetail{Labels: []sliceTimelineLabelRef{{Name: "bug", Color: "ff0000"}}}),
		mkEv(1, "labeled", "alice", "2026-12-28T10:04:00Z", &sliceTimelineEventDetail{Labels: []sliceTimelineLabelRef{{Name: "p0", Color: "00ff00"}}}),
		mkEv(2, "labeled", "alice", "2026-12-28T10:06:00Z", &sliceTimelineEventDetail{Labels: []sliceTimelineLabelRef{{Name: "later"}}}),
		{OrigIndex: 3, OccurredAt: mustT("2026-12-28T10:10:00Z"), HasTime: true, CommitItem: &sliceTimelineCommitRef{SHA: "1111111a", ShortSHA: "1111111", Message: "c1", Author: "dev"}},
		{OrigIndex: 4, OccurredAt: mustT("2026-12-28T10:11:00Z"), HasTime: true, CommitItem: &sliceTimelineCommitRef{SHA: "2222222b", ShortSHA: "2222222", Message: "c2", Author: "dev"}},
		{OrigIndex: 5, OccurredAt: mustT("2026-12-28T10:12:00Z"), HasTime: true, RawReviewState: "APPROVED", Entry: sliceTimelineEntry{ID: "review-1", EntryKind: "review", State: "approved"}},
		{OrigIndex: 6, OccurredAt: mustT("2026-12-28T10:13:00Z"), HasTime: true, RawReviewState: "COMMENTED", Entry: sliceTimelineEntry{ID: "review-2", EntryKind: "review", State: "commented"}},
		{OrigIndex: 7, OccurredAt: mustT("2026-12-28T10:14:00Z"), HasTime: true, RawReviewState: "PENDING", Entry: sliceTimelineEntry{ID: "review-3", EntryKind: "review", State: "commented", Body: "draft"}},
		{OrigIndex: 8, OccurredAt: mustT("2026-12-28T10:15:00Z"), HasTime: true, RawReviewState: "COMMENTED", Entry: sliceTimelineEntry{ID: "review-4", EntryKind: "review", State: "commented", InlineComments: []sliceReviewInlineComment{{ID: "1", Path: "a.go", Line: 1, Side: "additions", Body: "nit"}}}},
	}
	got := compactTimelineEntries(items)
	if len(got) != 5 || len(got[0].Detail.Labels) != 2 || len(got[1].Detail.Labels) != 1 || got[1].Detail.Labels[0].Name != "later" ||
		got[2].EntryKind != "commit_group" || got[2].ID != "commits-1111111" || len(got[2].Commits) != 2 ||
		got[3].ID != "review-1" || got[4].ID != "review-4" {
		t.Fatalf("compaction mismatch (len=%d): %+v", len(got), got)
	}
}

func TestPollingProbeConvergenceZeroToOneRenameAndCrossPageEviction(t *testing.T) {
	p := NewPlugin()
	var (
		mu             sync.Mutex
		gqlCalls       atomic.Int32
		prTitle        = "PR Stable"
		prETag         = `"pr-1"`
		prReviewsJSON  = `[{"id":201,"state":"APPROVED"},{"id":202,"state":"COMMENTED"}]`
		prReviewsETag  = `"rev-1"`
		prGQLRevCount  = 2
		prGQLRevNodes  = `[{"databaseId":202,"state":"COMMENTED"}]`
		prGQLTimeline  = `[{"__typename":"PullRequestReview","id":"R201","databaseId":201,"state":"APPROVED","body":"","submittedAt":"2026-12-28T09:50:00Z","author":{"login":"alice"}},{"__typename":"PullRequestReview","id":"R202","databaseId":202,"state":"COMMENTED","body":"","submittedAt":"2026-12-28T09:55:00Z","author":{"login":"bob"}}]`
		issueETag      = `"iss-1"`
		issueUpdatedAt = "2026-12-28T10:00:00Z"
		issueHas101    = false
	)
	page1Events := make([]map[string]any, 100)
	for i := range page1Events {
		page1Events[i] = map[string]any{"id": i + 1, "event": "labeled", "created_at": "2026-12-28T09:00:00Z", "actor": map[string]any{"login": fmt.Sprintf("u%d", i)}, "label": map[string]any{"name": fmt.Sprintf("l%d", i)}}
	}
	page1Body, _ := json.Marshal(page1Events)

	mock := &mockHostClient{
		token: "ghp_probe_tok", remoteHost: "github.com", remoteSlug: "VerdorAI/VerdorDaemon",
		httpHandler: func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
			u := req.GetUrl()
			mu.Lock()
			title, pET, rJSON, rET := prTitle, prETag, prReviewsJSON, prReviewsETag
			gRevCnt, gRevNodes, gTL := prGQLRevCount, prGQLRevNodes, prGQLTimeline
			iET, iUpd, has101 := issueETag, issueUpdatedAt, issueHas101
			mu.Unlock()

			etagResp := func(etag string, body []byte, extra ...map[string]string) *pluginv1.HttpFetchResponse {
				if req.GetHeaders()["If-None-Match"] == etag {
					return &pluginv1.HttpFetchResponse{StatusCode: http.StatusNotModified, Headers: map[string]string{"ETag": etag}}
				}
				hdrs := map[string]string{"ETag": etag}
				for _, m := range extra {
					for k, v := range m {
						hdrs[k] = v
					}
				}
				return &pluginv1.HttpFetchResponse{StatusCode: 200, Headers: hdrs, Body: body}
			}

			switch {
			case strings.HasSuffix(u, "/graphql"):
				gqlCalls.Add(1)
				return &pluginv1.HttpFetchResponse{StatusCode: 200, Body: []byte(fmt.Sprintf(`{"data":{"repository":{"pullRequest":{
					"number":20,"title":%q,"body":"b","state":"OPEN","isDraft":false,"merged":false,"updatedAt":"2026-12-28T10:00:00Z",
					"headRefName":"feat","headRefOid":"sha20","baseRefName":"main","author":{"login":"a"},
					"comments":{"totalCount":0,"nodes":[]},"reviews":{"totalCount":%d,"nodes":%s},
					"timelineItems":{"totalCount":%d,"nodes":%s},"reviewThreads":{"nodes":[]},"commits":{"nodes":[]}
				}}}}`, title, gRevCnt, gRevNodes, gRevCnt, gTL))}
			case strings.Contains(u, "/pulls/20/reviews"):
				return etagResp(rET, []byte(rJSON))
			case strings.Contains(u, "/issues/20/timeline"):
				return etagResp(`"tl20"`, []byte(`[]`))
			case strings.Contains(u, "/pulls/20"):
				return etagResp(pET, []byte(fmt.Sprintf(`{"number":20,"title":%q,"state":"open","head":{"ref":"feat","sha":"sha20"},"base":{"ref":"main"},"updated_at":"2026-12-28T10:00:00Z","user":{"login":"a"}}`, title)))
			case strings.Contains(u, "/issues/30/timeline") && strings.Contains(u, "page=2"):
				return etagResp(`"tl30-p2"`, []byte(`[{"id":101,"event":"commented","created_at":"2026-12-28T11:00:00Z","body":"event-101","user":{"login":"zoe"}}]`))
			case strings.Contains(u, "/issues/30/timeline"):
				var extra map[string]string
				if has101 {
					extra = map[string]string{"Link": `<https://api.github.com/repos/VerdorAI/VerdorDaemon/issues/30/timeline?per_page=100&page=2>; rel="last"`}
				}
				return etagResp(`"tl30-p1"`, page1Body, extra)
			case strings.Contains(u, "/issues/30"):
				return etagResp(iET, []byte(fmt.Sprintf(`{"number":30,"title":"Big Issue","state":"open","updated_at":%q,"user":{"login":"a"}}`, iUpd)))
			default:
				return &pluginv1.HttpFetchResponse{StatusCode: 404}
			}
		},
	}
	ctx := pluginsdk.WithCallHostClient(context.Background(), pluginsdk.NewHostClient(mock, ""))

	// 1. 首次 GraphQL 含被过滤空壳 COMMENTED，连续条件探针收敛 NotModified（零 30s 风暴）。
	pr1, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{DataKey: "pr:VerdorAI/VerdorDaemon#20:discussion"})
	if err != nil || gqlCalls.Load() != 1 {
		t.Fatalf("initial PR load failed: err=%v gql=%d", err, gqlCalls.Load())
	}
	for round := 1; round <= 2; round++ {
		prCond, _ := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{DataKey: "pr:VerdorAI/VerdorDaemon#20:discussion", KnownEtag: pr1.GetEtag(), ParamsJson: `{"__verdor_revalidate":"conditional"}`})
		if !prCond.GetNotModified() || gqlCalls.Load() != 1 {
			t.Fatalf("round %d expected zero-storm NotModified, got notMod=%v gql=%d", round, prCond.GetNotModified(), gqlCalls.Load())
		}
	}

	// 2. 0 -> 1 新增审阅与标题改名均立即打破 304。
	p.invalidateHTTPCache()
	mu.Lock()
	prGQLRevCount, prGQLRevNodes, prGQLTimeline, prReviewsJSON, prReviewsETag = 0, `[]`, `[]`, `[]`, `"rev-0"`
	mu.Unlock()
	prZero, _ := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{DataKey: "pr:VerdorAI/VerdorDaemon#20:discussion"})
	mu.Lock()
	prReviewsJSON, prReviewsETag = `[{"id":301,"state":"APPROVED"}]`, `"rev-0-to-1"`
	prGQLRevCount, prGQLRevNodes = 1, `[{"databaseId":301,"state":"APPROVED"}]`
	prGQLTimeline = `[{"__typename":"PullRequestReview","id":"R301","databaseId":301,"state":"APPROVED","body":"LGTM","submittedAt":"2026-12-28T10:05:00Z","author":{"login":"alice"}}]`
	mu.Unlock()
	gqlBefore := gqlCalls.Load()
	prOne, _ := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{DataKey: "pr:VerdorAI/VerdorDaemon#20:discussion", KnownEtag: prZero.GetEtag(), ParamsJson: `{"__verdor_revalidate":"conditional"}`})
	if prOne.GetNotModified() || gqlCalls.Load() <= gqlBefore || !strings.Contains(prOne.GetPayloadJson(), `"review-301"`) {
		t.Fatalf("0->1 review must break 304 and return review-301: notMod=%v gql=%d->%d", prOne.GetNotModified(), gqlBefore, gqlCalls.Load())
	}
	mu.Lock()
	prTitle, prETag = "PR Renamed Title", `"pr-2"`
	mu.Unlock()
	prRenamed, _ := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{DataKey: "pr:VerdorAI/VerdorDaemon#20:discussion", KnownEtag: prOne.GetEtag(), ParamsJson: `{"__verdor_revalidate":"conditional"}`})
	if prRenamed.GetNotModified() || !strings.Contains(prRenamed.GetPayloadJson(), "PR Renamed Title") {
		t.Fatalf("PR title rename must break 304, got notMod=%v", prRenamed.GetNotModified())
	}

	// 3. Issue 100 -> 101 跨页驱逐软 TTL 缓存立刻拿到第 101 条事件，随后收敛 304。
	iss100, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{DataKey: "issue:VerdorAI/VerdorDaemon#30:discussion"})
	if err != nil || !strings.Contains(iss100.GetPayloadJson(), `"totalCount":100`) {
		t.Fatalf("initial 100-event issue failed: %+v err=%v", iss100, err)
	}
	mu.Lock()
	issueETag, issueUpdatedAt, issueHas101 = `"iss-2"`, "2026-12-28T11:00:00Z", true
	mu.Unlock()
	iss101, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{DataKey: "issue:VerdorAI/VerdorDaemon#30:discussion", KnownEtag: iss100.GetEtag(), ParamsJson: `{"__verdor_revalidate":"conditional"}`})
	if err != nil || iss101.GetNotModified() || !strings.Contains(iss101.GetPayloadJson(), "event-101") || !strings.Contains(iss101.GetPayloadJson(), `"totalCount":101`) {
		t.Fatalf("100->101 cross-page must return event-101, got notMod=%v err=%v", iss101.GetNotModified(), err)
	}
	if issStable, _ := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{DataKey: "issue:VerdorAI/VerdorDaemon#30:discussion", KnownEtag: iss101.GetEtag(), ParamsJson: `{"__verdor_revalidate":"conditional"}`}); !issStable.GetNotModified() {
		t.Fatalf("post-101 unchanged conditional probe must converge to NotModified")
	}
}
