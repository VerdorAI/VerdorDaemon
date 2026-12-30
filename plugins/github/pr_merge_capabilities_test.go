package github

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

func TestPRDiscussion_GraphQLPermissionsAllowedMethodsAndGateSignals(t *testing.T) {
	t.Run("write_user_single_squash_method_waiting_checks_and_unresolved_threads", func(t *testing.T) {
		p := NewPlugin()
		mock := &mockHostClient{
			token:      "ghp_write_tok",
			remoteHost: "github.com",
			remoteSlug: "VerdorAI/VerdorDaemon",
			httpHandler: func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
				if req.GetMethod() == http.MethodPost && strings.HasSuffix(req.GetUrl(), "/graphql") {
					return &pluginv1.HttpFetchResponse{
						StatusCode: http.StatusOK,
						Body: []byte(`{"data":{"repository":{
							"isArchived":false,
							"viewerPermission":"WRITE",
							"mergeCommitAllowed":false,
							"squashMergeAllowed":true,
							"rebaseMergeAllowed":false,
							"deleteBranchOnMerge":true,
							"deployments":{"nodes":[]},
							"pullRequest":{
								"id":"PR_kwDO_101","number":101,"title":"feat: gate checks","body":"body",
								"state":"OPEN","isDraft":false,"merged":false,
								"mergeable":"MERGEABLE","mergeStateStatus":"BLOCKED",
								"canBeRebased":false,"viewerCanMergeAsAdmin":false,
								"viewerCanUpdateBranch":true,"viewerCanUpdate":true,
								"viewerCanClose":true,"viewerCanReopen":false,
								"reviewDecision":"REVIEW_REQUIRED",
								"headRefName":"feat/gate","headRefOid":"sha101","baseRefName":"main",
								"baseRef":{"branchProtectionRule":{"requiresApprovingReviews":true,"requiredApprovingReviewCount":2}},
								"author":{"login":"alice"},
								"comments":{"totalCount":0,"nodes":[]},
								"timelineItems":{"totalCount":0,"pageInfo":{"hasNextPage":false},"nodes":[]},
								"reviewThreads":{"nodes":[
									{"id":"th-1","isResolved":false,"isOutdated":false,"path":"a.go","line":10,"comments":{"nodes":[]}},
									{"id":"th-2","isResolved":true,"isOutdated":false,"path":"b.go","line":20,"comments":{"nodes":[]}},
									{"id":"th-3","isResolved":false,"isOutdated":false,"path":"c.go","line":30,"comments":{"nodes":[]}}
								]},
								"commits":{"nodes":[{"commit":{"statusCheckRollup":{
									"state":"FAILURE",
									"contexts":{"nodes":[
										{"__typename":"CheckRun","name":"deploy-prod","status":"WAITING","conclusion":""},
										{"__typename":"CheckRun","name":"unit-tests","status":"COMPLETED","conclusion":"FAILURE"},
										{"__typename":"CheckRun","name":"lint","status":"IN_PROGRESS","conclusion":""},
										{"__typename":"CheckRun","name":"build","status":"COMPLETED","conclusion":"SUCCESS"}
									]}
								}}}]}
							}
						}}}`),
					}
				}
				t.Fatalf("unexpected HTTP fallback: %s %s", req.GetMethod(), req.GetUrl())
				return nil
			},
		}

		ctx := pluginsdk.WithCallHostClient(context.Background(), pluginsdk.NewHostClient(mock, ""))
		resp, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{DataKey: "pr:VerdorAI/VerdorDaemon#101:discussion"})
		if err != nil || resp.GetErrorMessage() != "" {
			t.Fatalf("QueryData failed: resp=%+v err=%v", resp, err)
		}
		var payload struct {
			ViewerAuthenticated bool               `json:"viewerAuthenticated"`
			ReviewDecision      string             `json:"reviewDecision"`
			Lifecycle           *ghPRLifecycleInfo `json:"lifecycle"`
		}
		if err := json.Unmarshal([]byte(resp.GetPayloadJson()), &payload); err != nil {
			t.Fatalf("unmarshal failed: %v", err)
		}
		if !payload.ViewerAuthenticated || payload.ReviewDecision != "REVIEW_REQUIRED" {
			t.Fatalf("unexpected auth/decision: %+v", payload)
		}
		lc := payload.Lifecycle
		if lc == nil {
			t.Fatalf("expected non-nil lifecycle")
		}
		if lc.ViewerPermission != "WRITE" || lc.ViewerCanMerge == nil || !*lc.ViewerCanMerge {
			t.Fatalf("expected WRITE viewerCanMerge=true, got %+v", lc)
		}
		if lc.ViewerCanMergeAsAdmin == nil || *lc.ViewerCanMergeAsAdmin {
			t.Fatalf("expected viewerCanMergeAsAdmin=false, got %+v", lc)
		}
		if lc.AllowedMergeMethods == nil || strings.Join(*lc.AllowedMergeMethods, ",") != "squash" {
			t.Fatalf("expected allowedMergeMethods=[squash], got %+v", lc.AllowedMergeMethods)
		}
		if lc.CanBeRebased == nil || *lc.CanBeRebased {
			t.Fatalf("expected canBeRebased=false, got %+v", lc.CanBeRebased)
		}
		if lc.DeleteBranchOnMerge == nil || !*lc.DeleteBranchOnMerge {
			t.Fatalf("expected deleteBranchOnMerge=true, got %+v", lc.DeleteBranchOnMerge)
		}
		if lc.TotalThreadCount != 3 || lc.ResolvedThreadCount != 1 || lc.UnresolvedThreadCount != 2 {
			t.Fatalf("expected 3 total / 1 resolved / 2 unresolved threads, got %+v", lc)
		}
		if lc.RequiredApprovals != 2 {
			t.Fatalf("expected requiredApprovals=2, got %d", lc.RequiredApprovals)
		}
		if lc.CheckRollupState != "FAILURE" || lc.ChecksTotalCount != 4 || lc.ChecksPassedCount != 1 || lc.ChecksWaitingCount != 1 || lc.ChecksFailedCount != 1 || lc.ChecksPendingCount != 1 {
			t.Fatalf("unexpected check counts: %+v", lc)
		}
	})

	t.Run("read_only_user_and_archived_repo_block_mutations", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			isArchived bool
			perm       string
		}{
			{name: "read_only", isArchived: false, perm: "READ"},
			{name: "archived_admin", isArchived: true, perm: "ADMIN"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				p := NewPlugin()
				archivedStr := "false"
				if tc.isArchived {
					archivedStr = "true"
				}
				mock := &mockHostClient{
					token:      "ghp_tok",
					remoteHost: "github.com",
					remoteSlug: "VerdorAI/VerdorDaemon",
					httpHandler: func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
						return &pluginv1.HttpFetchResponse{
							StatusCode: http.StatusOK,
							Body: []byte(`{"data":{"repository":{
								"isArchived":` + archivedStr + `,
								"viewerPermission":"` + tc.perm + `",
								"mergeCommitAllowed":true,"squashMergeAllowed":true,"rebaseMergeAllowed":false,
								"deployments":{"nodes":[]},
								"pullRequest":{
									"id":"PR_kwDO_102","number":102,"title":"PR","body":"",
									"state":"OPEN","isDraft":false,"merged":false,
									"mergeable":"MERGEABLE","mergeStateStatus":"CLEAN",
									"viewerCanMergeAsAdmin":` + archivedStr + `,
									"viewerCanUpdateBranch":false,"viewerCanUpdate":false,
									"viewerCanClose":false,"viewerCanReopen":false,
									"headRefName":"feat","headRefOid":"sha102","baseRefName":"main",
									"author":{"login":"other"},
									"comments":{"totalCount":0,"nodes":[]},
									"timelineItems":{"totalCount":0,"pageInfo":{"hasNextPage":false},"nodes":[]},
									"reviewThreads":{"nodes":[]},"commits":{"nodes":[]}
								}
							}}}`),
						}
					},
				}
				ctx := pluginsdk.WithCallHostClient(context.Background(), pluginsdk.NewHostClient(mock, ""))
				resp, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{DataKey: "pr:VerdorAI/VerdorDaemon#102:discussion"})
				if err != nil || resp.GetErrorMessage() != "" {
					t.Fatalf("QueryData failed: resp=%+v err=%v", resp, err)
				}
				var payload struct {
					Lifecycle *ghPRLifecycleInfo `json:"lifecycle"`
				}
				if err := json.Unmarshal([]byte(resp.GetPayloadJson()), &payload); err != nil {
					t.Fatalf("unmarshal failed: %v", err)
				}
				lc := payload.Lifecycle
				if lc == nil || lc.ViewerCanMerge == nil || *lc.ViewerCanMerge {
					t.Fatalf("expected viewerCanMerge=false for %s, got %+v", tc.name, lc)
				}
				if lc.ViewerCanClose == nil || *lc.ViewerCanClose || lc.ViewerCanUpdate == nil || *lc.ViewerCanUpdate {
					t.Fatalf("expected close/update disabled for %s, got %+v", tc.name, lc)
				}
				if tc.isArchived && (!lc.RepoArchived || lc.ViewerCanMergeAsAdmin == nil || *lc.ViewerCanMergeAsAdmin) {
					t.Fatalf("archived repo must force repoArchived=true and disable admin bypass, got %+v", lc)
				}
			})
		}
	})
}

func TestPRAndIssueDiscussion_RESTPermissionsAndAnonymousSafety(t *testing.T) {
	t.Run("pr_rest_fallback_reads_repo_merge_modes_and_permissions", func(t *testing.T) {
		p := NewPlugin()
		mock := &mockHostClient{
			token:      "ghp_rest_tok",
			remoteHost: "github.com",
			remoteSlug: "VerdorAI/VerdorDaemon",
			httpHandler: func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
				u := req.GetUrl()
				switch {
				case strings.HasSuffix(u, "/graphql"):
					return &pluginv1.HttpFetchResponse{StatusCode: http.StatusInternalServerError, Body: []byte(`{"message":"boom"}`)}
				case strings.HasSuffix(u, "/repos/VerdorAI/VerdorDaemon"):
					return &pluginv1.HttpFetchResponse{
						StatusCode: http.StatusOK,
						Body:       []byte(`{"allow_merge_commit":true,"allow_squash_merge":false,"allow_rebase_merge":true,"delete_branch_on_merge":false,"permissions":{"admin":false,"maintain":false,"push":true,"triage":true,"pull":true}}`),
					}
				case strings.HasSuffix(u, "/pulls/50"):
					return &pluginv1.HttpFetchResponse{
						StatusCode: http.StatusOK,
						Body:       []byte(`{"number":50,"title":"REST PR","state":"open","mergeable":true,"mergeable_state":"clean","rebaseable":false,"head":{"ref":"feat","sha":"sha50"},"base":{"ref":"main"},"user":{"login":"alice"}}`),
					}
				case strings.Contains(u, "/check-runs"):
					return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Body: []byte(`{"total_count":1,"check_runs":[{"name":"deploy","status":"completed","conclusion":"action_required"}]}`)}
				case strings.Contains(u, "/user"):
					return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Body: []byte(`{"login":"maintainer"}`)}
				default:
					return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Body: []byte(`[]`)}
				}
			},
		}
		ctx := pluginsdk.WithCallHostClient(context.Background(), pluginsdk.NewHostClient(mock, ""))
		resp, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{DataKey: "pr:VerdorAI/VerdorDaemon#50:discussion"})
		if err != nil || resp.GetErrorMessage() != "" {
			t.Fatalf("QueryData failed: resp=%+v err=%v", resp, err)
		}
		var payload struct {
			Lifecycle *ghPRLifecycleInfo `json:"lifecycle"`
		}
		if err := json.Unmarshal([]byte(resp.GetPayloadJson()), &payload); err != nil {
			t.Fatalf("unmarshal failed: %v", err)
		}
		lc := payload.Lifecycle
		if lc == nil || lc.ViewerCanMerge == nil || !*lc.ViewerCanMerge {
			t.Fatalf("expected push user viewerCanMerge=true, got %+v", lc)
		}
		if lc.AllowedMergeMethods == nil || strings.Join(*lc.AllowedMergeMethods, ",") != "merge,rebase" {
			t.Fatalf("expected allowedMergeMethods=[merge,rebase], got %+v", lc.AllowedMergeMethods)
		}
		if lc.CanBeRebased == nil || *lc.CanBeRebased {
			t.Fatalf("expected canBeRebased=false from REST rebaseable, got %+v", lc.CanBeRebased)
		}
		if lc.ChecksWaitingCount != 1 {
			t.Fatalf("expected action_required counted as ChecksWaitingCount=1, got %+v", lc)
		}
	})

	t.Run("issue_permissions_for_anonymous_bystander_and_author", func(t *testing.T) {
		runCase := func(token, viewerLogin, repoJSON string) (bool, *ghPRLifecycleInfo) {
			p := NewPlugin()
			mock := &mockHostClient{
				token:      token,
				remoteHost: "github.com",
				remoteSlug: "VerdorAI/VerdorDaemon",
				httpHandler: func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
					u := req.GetUrl()
					switch {
					case strings.HasSuffix(u, "/repos/VerdorAI/VerdorDaemon"):
						return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Body: []byte(repoJSON)}
					case strings.HasSuffix(u, "/issues/12"):
						return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Body: []byte(`{"number":12,"title":"Issue","state":"open","user":{"login":"author-user"}}`)}
					case strings.HasSuffix(u, "/user"):
						return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Body: []byte(`{"login":"` + viewerLogin + `"}`)}
					default:
						return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Body: []byte(`[]`)}
					}
				},
			}
			ctx := pluginsdk.WithCallHostClient(context.Background(), pluginsdk.NewHostClient(mock, ""))
			resp, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{DataKey: "issue:VerdorAI/VerdorDaemon#12:discussion"})
			if err != nil || resp.GetErrorMessage() != "" {
				t.Fatalf("QueryData failed: resp=%+v err=%v", resp, err)
			}
			var payload struct {
				ViewerAuthenticated bool               `json:"viewerAuthenticated"`
				Lifecycle           *ghPRLifecycleInfo `json:"lifecycle"`
			}
			if err := json.Unmarshal([]byte(resp.GetPayloadJson()), &payload); err != nil {
				t.Fatalf("unmarshal failed: %v", err)
			}
			return payload.ViewerAuthenticated, payload.Lifecycle
		}

		// 匿名：严禁关闭/重开
		authAnon, lcAnon := runCase("", "", `{}`)
		if authAnon || lcAnon == nil || lcAnon.ViewerCanClose == nil || *lcAnon.ViewerCanClose {
			t.Fatalf("anonymous issue must forbid close, auth=%v lc=%+v", authAnon, lcAnon)
		}
		// 已登录但仅 pull 权限且非作者：严禁关闭
		authRead, lcRead := runCase("ghp_read", "bystander", `{"permissions":{"admin":false,"maintain":false,"push":false,"triage":false,"pull":true}}`)
		if !authRead || lcRead == nil || lcRead.ViewerCanClose == nil || *lcRead.ViewerCanClose {
			t.Fatalf("read-only bystander must not close issue, lc=%+v", lcRead)
		}
		// 已登录作者本人（即使仅 pull 权限）：允许关闭与编辑
		_, lcAuthor := runCase("ghp_author", "author-user", `{"permissions":{"admin":false,"maintain":false,"push":false,"triage":false,"pull":true}}`)
		if lcAuthor == nil || lcAuthor.ViewerCanClose == nil || !*lcAuthor.ViewerCanClose || lcAuthor.ViewerCanUpdate == nil || !*lcAuthor.ViewerCanUpdate {
			t.Fatalf("issue author should be able to close/update own issue, lc=%+v", lcAuthor)
		}
	})
}
