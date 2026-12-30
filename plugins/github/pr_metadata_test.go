package github

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"sync"
	"testing"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

func TestParseAndMatchCodeOwners_LastMatchWinsAndGlobs(t *testing.T) {
	raw := `
# Global default owner
* @default-owner
*.go @go-lead @org/go-team
/docs/ @docs-owner
sub/ @sub-owner
/internal/secret/** @sec-team
# Explicitly unowned override
/docs/generated/
`
	rules := parseCodeOwnersFile(raw)
	if len(rules) != 6 {
		t.Fatalf("expected 6 CODEOWNERS rules, got %d: %+v", len(rules), rules)
	}

	paths := []string{
		"README.md",
		"cmd/app/main.go",
		"docs/guide/intro.md",
		"docs/generated/api.md",
		"a/sub/file.txt",
		"internal/secret/keys/cert.go",
	}
	lookup, entries := matchCodeOwners(rules, paths)

	assertPaths := func(key string, want []string) {
		t.Helper()
		got := lookup[key]
		if strings.Join(got, ",") != strings.Join(want, ",") {
			t.Fatalf("owner %q matched paths=%v, want %v", key, got, want)
		}
	}
	assertPaths("default-owner", []string{"README.md"})
	assertPaths("go-lead", []string{"cmd/app/main.go"})
	assertPaths("team:org/go-team", []string{"cmd/app/main.go"})
	assertPaths("docs-owner", []string{"docs/guide/intro.md"})
	assertPaths("sub-owner", []string{"a/sub/file.txt"})
	assertPaths("sec-team", []string{"internal/secret/keys/cert.go"})
	if len(entries) != 6 {
		t.Fatalf("expected 6 structured code owner entries, got %d", len(entries))
	}
}

func TestPRDiscussion_GraphQLRichMetadataAndPartialScopeResilience(t *testing.T) {
	p := NewPlugin()
	gqlCalls := 0
	mock := &mockHostClient{
		token:      "ghp_meta_token",
		remoteHost: "github.com",
		remoteSlug: "VerdorAI/VerdorDaemon",
		httpHandler: func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
			if req.GetMethod() == http.MethodPost && strings.HasSuffix(req.GetUrl(), "/graphql") {
				gqlCalls++
				// 模拟 Token 缺少 read:project 权限时返回局部 INSUFFICIENT_SCOPES 错误但主数据完整。
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Body: []byte(`{
						"data": {
							"repository": {
								"codeownersGithub": { "text": "*.go @alice @VerdorAI/core\n" },
								"deployments": {
									"nodes": [
										{
											"commitOid": "headsha999",
											"environment": "preview",
											"state": "ACTIVE",
											"updatedAt": "2026-12-29T10:00:00Z",
											"ref": { "name": "feat/workbench" },
											"creator": { "login": "bot" },
											"latestStatus": {
												"state": "SUCCESS",
												"environmentUrl": "https://preview.verdor.dev/pr-42",
												"updatedAt": "2026-12-29T10:05:00Z"
											}
										},
										{
											"commitOid": "other-sha",
											"environment": "production",
											"state": "ACTIVE",
											"updatedAt": "2026-12-28T08:00:00Z",
											"ref": { "name": "main" }
										}
									]
								},
								"pullRequest": {
									"id": "PR_kwDO_node42",
									"number": 42,
									"title": "feat: full workbench",
									"body": "Body text",
									"state": "OPEN",
									"isDraft": false,
									"merged": false,
									"mergeable": "MERGEABLE",
									"mergeStateStatus": "BEHIND",
									"viewerCanUpdateBranch": true,
									"url": "https://github.com/VerdorAI/VerdorDaemon/pull/42",
									"createdAt": "2026-12-28T09:00:00Z",
									"updatedAt": "2026-12-29T10:05:00Z",
									"headRefName": "feat/workbench",
									"headRefOid": "headsha999",
									"baseRefName": "main",
									"author": {
										"login": "konata",
										"avatarUrl": "",
										"status": { "emoji": "🌙", "message": "In deep focus", "indicatesLimitedAvailability": true }
									},
									"labels": { "nodes": [{ "name": "enhancement", "color": "0e8a16" }] },
									"assignees": {
										"nodes": [{
											"login": "bob",
											"avatarUrl": "",
											"status": { "message": "OOO", "indicatesLimitedAvailability": true }
										}]
									},
									"milestone": {
										"number": 3,
										"title": "v1.2",
										"state": "OPEN",
										"openIssues": { "totalCount": 2 },
										"closedIssues": { "totalCount": 8 }
									},
									"files": { "nodes": [{ "path": "plugins/github/pr_metadata.go" }] },
									"closingIssuesReferences": {
										"nodes": [{
											"number": 88,
											"title": "Support full sidebar",
											"state": "OPEN",
											"url": "https://github.com/VerdorAI/VerdorDaemon/issues/88",
											"repository": { "nameWithOwner": "VerdorAI/VerdorDaemon" }
										}]
									},
									"projectItems": null,
									"comments": { "totalCount": 0, "nodes": [] },
									"latestOpinionatedReviews": {
										"nodes": [{
											"databaseId": 501,
											"state": "APPROVED",
											"submittedAt": "2026-12-29T09:00:00Z",
											"author": {
												"login": "alice",
												"avatarUrl": "",
												"status": { "message": "Vacation", "indicatesLimitedAvailability": true }
											}
										}]
									},
									"latestReviews": { "nodes": [] },
									"reviewRequests": {
										"nodes": [{
											"asCodeOwner": true,
											"requestedReviewer": {
												"__typename": "Team",
												"name": "Core",
												"slug": "core",
												"combinedSlug": "VerdorAI/core"
											}
										}]
									},
									"reviews": { "totalCount": 1, "nodes": [{ "databaseId": 501, "state": "APPROVED" }] },
									"timelineItems": { "totalCount": 0, "pageInfo": { "hasNextPage": false }, "nodes": [] },
									"reviewThreads": { "nodes": [] },
									"commits": { "nodes": [] }
								}
							}
						},
						"errors": [{
							"type": "INSUFFICIENT_SCOPES",
							"path": ["repository", "pullRequest", "projectItems"],
							"message": "Your token has not been granted the required scopes."
						}]
					}`),
				}
			}
			t.Fatalf("unexpected fallback HTTP call %s %s (partial GraphQL scope error must not degrade to REST)", req.GetMethod(), req.GetUrl())
			return nil
		},
	}

	ctx := pluginsdk.WithCallHostClient(context.Background(), pluginsdk.NewHostClient(mock, ""))
	resp, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{
		DataKey: "pr:VerdorAI/VerdorDaemon#42:discussion",
	})
	if err != nil || resp.GetErrorMessage() != "" {
		t.Fatalf("QueryData failed: resp=%+v err=%v", resp, err)
	}
	if gqlCalls != 1 {
		t.Fatalf("expected exactly 1 GraphQL call, got %d", gqlCalls)
	}

	var payload struct {
		BodyRaw          string              `json:"bodyRaw"`
		BodyAuthorStatus *ghUserStatus       `json:"bodyAuthorStatus"`
		Milestone        map[string]any      `json:"milestone"`
		Assignees        []map[string]any    `json:"assignees"`
		LinkedIssues     []ghLinkedIssueRef  `json:"linkedIssues"`
		Deployments      []ghDeploymentItem  `json:"deployments"`
		Lifecycle        *ghPRLifecycleInfo  `json:"lifecycle"`
		CodeOwners       []sliceCodeOwnerEntry `json:"codeOwners"`
		ReviewsSummary   sliceReviewsSummary `json:"reviewsSummary"`
	}
	if err := json.Unmarshal([]byte(resp.GetPayloadJson()), &payload); err != nil {
		t.Fatalf("unmarshal payload failed: %v", err)
	}
	if payload.BodyRaw != "Body text" {
		t.Fatalf("expected bodyRaw='Body text', got %q", payload.BodyRaw)
	}
	if payload.BodyAuthorStatus == nil || !payload.BodyAuthorStatus.IndicatesLimitedAvailability {
		t.Fatalf("expected busy author status, got %+v", payload.BodyAuthorStatus)
	}
	if len(payload.Assignees) != 1 || payload.Assignees[0]["statusBusy"] != true {
		t.Fatalf("expected busy assignee status, got %+v", payload.Assignees)
	}
	if payload.Milestone["number"] != float64(3) {
		t.Fatalf("expected milestone number 3, got %+v", payload.Milestone)
	}
	if len(payload.LinkedIssues) != 1 || payload.LinkedIssues[0].Number != 88 || payload.LinkedIssues[0].OpenViewID != "issue-VerdorAI/VerdorDaemon#88" {
		t.Fatalf("unexpected linkedIssues: %+v", payload.LinkedIssues)
	}
	if len(payload.Deployments) != 1 || payload.Deployments[0].Environment != "preview" || payload.Deployments[0].TargetURL != "https://preview.verdor.dev/pr-42" {
		t.Fatalf("unexpected deployments: %+v", payload.Deployments)
	}
	if payload.Lifecycle == nil || payload.Lifecycle.NodeID != "PR_kwDO_node42" || payload.Lifecycle.ViewerCanUpdateBranch == nil || !*payload.Lifecycle.ViewerCanUpdateBranch || payload.Lifecycle.MergeStateStatus != "BEHIND" {
		t.Fatalf("unexpected lifecycle: %+v", payload.Lifecycle)
	}
	if len(payload.CodeOwners) != 2 {
		t.Fatalf("expected 2 codeOwners, got %+v", payload.CodeOwners)
	}
	// 已批准审阅者 alice 仍须通过 CODEOWNERS 文件匹配保留 isCodeOwner + statusBusy。
	var aliceFound, teamFound bool
	for _, r := range payload.ReviewsSummary.Reviewers {
		if r.Login == "alice" {
			aliceFound = true
			if !r.IsCodeOwner || len(r.CodeOwnerPaths) != 1 || !r.StatusBusy || r.StatusMessage != "Vacation" {
				t.Fatalf("alice reviewer metadata mismatch: %+v", r)
			}
		}
		if r.Login == "VerdorAI/core" && r.IsTeam {
			teamFound = true
			if !r.IsCodeOwner {
				t.Fatalf("team reviewer should be flagged as code owner: %+v", r)
			}
		}
	}
	if !aliceFound || !teamFound {
		t.Fatalf("missing expected reviewers: %+v", payload.ReviewsSummary.Reviewers)
	}
}

func TestRepoMetadataOptionsAndWriteActions(t *testing.T) {
	p := NewPlugin()
	var (
		mu       sync.Mutex
		recorded []string
	)
	record := func(method, path, body string) {
		mu.Lock()
		recorded = append(recorded, method+" "+path+" "+body)
		mu.Unlock()
	}

	mock := &mockHostClient{
		token:      "ghp_write_token",
		remoteHost: "github.com",
		remoteSlug: "VerdorAI/VerdorDaemon",
		httpHandler: func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
			u := req.GetUrl()
			m := req.GetMethod()
			body := string(req.GetBody())
			record(m, u, body)

			switch {
			case m == http.MethodPost && strings.HasSuffix(u, "/graphql"):
				if strings.Contains(body, "assignableUsers") {
					return &pluginv1.HttpFetchResponse{
						StatusCode: http.StatusOK,
						Body:       []byte(`{"data":{"repository":{"assignableUsers":{"nodes":[{"login":"alice","name":"Alice","status":{"indicatesLimitedAvailability":true,"message":"Busy"}}]}}}}`),
					}
				}
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Body:       []byte(`{"data":{"convertPullRequestToDraft":{"pullRequest":{"id":"PR_1","isDraft":true}}}}`),
				}
			case m == http.MethodGet && strings.Contains(u, "/labels"):
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Body: []byte(`[{"name":"bug","color":"d73a4a"}]`)}
			case m == http.MethodGet && strings.Contains(u, "/milestones"):
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Body: []byte(`[{"number":5,"title":"v2.0","state":"open","open_issues":1,"closed_issues":3}]`)}
			case m == http.MethodGet && strings.Contains(u, "/teams"):
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Body: []byte(`[{"slug":"core","name":"Core"}]`)}
			case m == http.MethodGet && strings.Contains(u, "/issues?"):
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Body: []byte(`[{"number":77,"title":"Fix bug","state":"open"}]`)}
			case m == http.MethodGet && strings.HasSuffix(u, "/user"):
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Body: []byte(`{"login":"konata"}`)}
			case m == http.MethodGet && strings.Contains(u, "/pulls/42"):
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Body: []byte(`{"number":42,"node_id":"PR_1","body":"Initial PR body","head":{"ref":"feat/demo"}}`)}
			case m == http.MethodPut && strings.Contains(u, "/pulls/42/merge"):
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Body: []byte(`{"sha":"mergedsha","merged":true}`)}
			default:
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Body: []byte(`{}`)}
			}
		},
	}

	ctx := pluginsdk.WithCallHostClient(context.Background(), pluginsdk.NewHostClient(mock, ""))

	// 1. 懒加载 metadata_options 切片
	optResp, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{
		DataKey: "repo:VerdorAI/VerdorDaemon:metadata_options",
	})
	if err != nil || optResp.GetErrorMessage() != "" {
		t.Fatalf("metadata_options failed: %+v err=%v", optResp, err)
	}
	if !strings.Contains(optResp.GetPayloadJson(), `"statusBusy":true`) || !strings.Contains(optResp.GetPayloadJson(), `"combinedSlug":"VerdorAI/core"`) {
		t.Fatalf("unexpected metadata_options payload: %s", optResp.GetPayloadJson())
	}

	invoke := func(actionID, payload string) *pluginv1.InvokeActionResponse {
		t.Helper()
		res, iErr := p.Server().InvokeAction(ctx, &pluginv1.InvokeActionRequest{
			ViewId:      "pr-VerdorAI/VerdorDaemon#42:rail",
			ActionId:    actionID,
			PayloadJson: payload,
		})
		if iErr != nil || !res.GetOk() {
			t.Fatalf("action %s failed: resp=%+v err=%v", actionID, res, iErr)
		}
		return res
	}

	// 2. 全部 10 项写动作闭环验证
	invoke("update_entity_reviewers", `{"add":["@alice"],"remove":["bob"],"addTeams":["VerdorAI/core"],"reRequest":"carol"}`)
	invoke("update_entity_assignees", `{"assignSelf":true,"remove":["old"]}`)
	invoke("update_entity_labels", `{"labels":["bug","urgent"]}`)
	invoke("update_entity_milestone", `{"milestone":5}`)
	invoke("update_entity_content", `{"title":"Updated title","body":"Updated markdown"}`)
	invoke("update_entity_comment", `{"commentId":901,"body":"Edited comment"}`)
	invoke("delete_entity_comment", `{"commentId":902}`)
	invoke("update_pr_review", `{"reviewId":301,"body":"Edited review"}`)
	invoke("set_pull_request_draft", `{"draft":true,"nodeId":"PR_1"}`)
	invoke("set_entity_state", `{"state":"closed","stateReason":"completed"}`)
	invoke("update_pull_request_branch", `{}`)
	invoke("link_development_issue", `{"issueNumber":77,"linked":true}`)
	mergeRes := invoke("merge_pull_request", `{"mergeMethod":"squash","commitTitle":"feat: ship","deleteBranch":true,"headRef":"feat/demo"}`)
	if !strings.Contains(mergeRes.GetResultJson(), `"branchDeleted":true`) {
		t.Fatalf("expected branchDeleted=true in merge result, got %s", mergeRes.GetResultJson())
	}

	mu.Lock()
	joined := strings.Join(recorded, "\n")
	mu.Unlock()
	for _, want := range []string{
		"POST https://api.github.com/repos/VerdorAI/VerdorDaemon/pulls/42/requested_reviewers",
		`"team_reviewers":["core"]`,
		"DELETE https://api.github.com/repos/VerdorAI/VerdorDaemon/pulls/42/requested_reviewers",
		"POST https://api.github.com/repos/VerdorAI/VerdorDaemon/issues/42/assignees",
		"PUT https://api.github.com/repos/VerdorAI/VerdorDaemon/issues/42/labels",
		"PATCH https://api.github.com/repos/VerdorAI/VerdorDaemon/issues/42",
		"PATCH https://api.github.com/repos/VerdorAI/VerdorDaemon/issues/comments/901",
		"DELETE https://api.github.com/repos/VerdorAI/VerdorDaemon/issues/comments/902",
		"PUT https://api.github.com/repos/VerdorAI/VerdorDaemon/pulls/42/reviews/301",
		"PUT https://api.github.com/repos/VerdorAI/VerdorDaemon/pulls/42/update-branch",
		"Closes #77",
		"PUT https://api.github.com/repos/VerdorAI/VerdorDaemon/pulls/42/merge",
		"DELETE https://api.github.com/repos/VerdorAI/VerdorDaemon/git/refs/heads/feat/demo",
	} {
		if !strings.Contains(joined, want) {
			t.Fatalf("expected recorded HTTP call containing %q, got:\n%s", want, joined)
		}
	}
}

func TestUpdateClosingIssueReferenceInBody(t *testing.T) {
	linked := updateClosingIssueReferenceInBody("Fix parser edge case.", 77, true)
	if linked != "Fix parser edge case.\n\nCloses #77" {
		t.Fatalf("unexpected linked body: %q", linked)
	}
	// 幂等不重复追加
	if again := updateClosingIssueReferenceInBody(linked, 77, true); again != linked {
		t.Fatalf("linking twice should be idempotent, got %q", again)
	}
	// 取消关联时干净移除该行
	if unlinked := updateClosingIssueReferenceInBody(linked, 77, false); unlinked != "Fix parser edge case." {
		t.Fatalf("unexpected unlinked body: %q", unlinked)
	}
}
