package github

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

func TestDMN08_CachedResponsePreservesOAuthScopesAcrossSoftTTLAnd304(t *testing.T) {
	p := NewPlugin()
	mock := newTestMockHost("ghp_scope_token")
	host := pluginsdk.NewHostClient(mock, "cb-token")
	ctx := context.Background()

	var calls atomic.Int32
	mock.httpHandler = func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
		n := calls.Add(1)
		if !strings.HasSuffix(req.GetUrl(), "/user") {
			return &pluginv1.HttpFetchResponse{StatusCode: http.StatusNotFound}
		}
		if n == 1 {
			return &pluginv1.HttpFetchResponse{
				StatusCode: http.StatusOK,
				Headers: map[string]string{
					"Content-Type":   "application/json",
					"ETag":           `"user-etag-v1"`,
					"X-OAuth-Scopes": "repo, read:user",
				},
				Body: []byte(`{"login":"octocat","name":"Octo Cat"}`),
			}
		}
		if req.GetHeaders()["If-None-Match"] != `"user-etag-v1"` {
			return &pluginv1.HttpFetchResponse{
				StatusCode: http.StatusInternalServerError,
				Body:       []byte(`{"message":"missing If-None-Match"}`),
			}
		}
		// 304 Not Modified without repeating X-OAuth-Scopes header.
		return &pluginv1.HttpFetchResponse{
			StatusCode: http.StatusNotModified,
			Headers: map[string]string{
				"ETag": `"user-etag-v1"`,
			},
		}
	}

	wantScopes := []string{"repo", "read:user"}

	// 1. Cold fetch populates HTTP cache with headers.
	u1, scopes1, err := p.fetchAuthenticatedUserWithToken(ctx, host, "github.com", "ghp_scope_token")
	if err != nil {
		t.Fatalf("cold fetch failed: %v", err)
	}
	if u1.Login != "octocat" || !slices.Equal(scopes1, wantScopes) {
		t.Fatalf("cold fetch mismatch: user=%+v scopes=%v", u1, scopes1)
	}
	if calls.Load() != 1 {
		t.Fatalf("expected 1 upstream call, got %d", calls.Load())
	}

	// 2. Soft-TTL cache hit returns cached scopes without upstream call.
	u2, scopes2, err := p.fetchAuthenticatedUserWithToken(ctx, host, "github.com", "ghp_scope_token")
	if err != nil {
		t.Fatalf("soft-TTL fetch failed: %v", err)
	}
	if u2.Login != "octocat" || !slices.Equal(scopes2, wantScopes) {
		t.Fatalf("soft-TTL fetch lost scopes: user=%+v scopes=%v", u2, scopes2)
	}
	if calls.Load() != 1 {
		t.Fatalf("expected soft-TTL hit with 1 upstream call, got %d", calls.Load())
	}

	// 3. Expire soft-TTL and verify 304 Not Modified preserves cached X-OAuth-Scopes.
	p.mu.Lock()
	for k, ent := range p.httpCache {
		ent.fetchedAt = time.Now().Add(-2 * httpCacheSoftTTL)
		p.httpCache[k] = ent
	}
	p.mu.Unlock()

	u3, scopes3, err := p.fetchAuthenticatedUserWithToken(ctx, host, "github.com", "ghp_scope_token")
	if err != nil {
		t.Fatalf("304 revalidated fetch failed: %v", err)
	}
	if u3.Login != "octocat" || !slices.Equal(scopes3, wantScopes) {
		t.Fatalf("304 revalidated fetch lost scopes: user=%+v scopes=%v", u3, scopes3)
	}
	if calls.Load() != 2 {
		t.Fatalf("expected 2 upstream calls after 304 revalidation, got %d", calls.Load())
	}
}

func TestDMN08_SaveManualPATRejectsInvalidResponsesWithoutPersisting(t *testing.T) {
	p := NewPlugin()
	ctx := context.Background()

	failCases := []struct {
		name string
		resp *pluginv1.HttpFetchResponse
	}{
		{
			name: "401 unauthorized",
			resp: &pluginv1.HttpFetchResponse{StatusCode: http.StatusUnauthorized, Body: []byte(`{"message":"Bad credentials"}`)},
		},
		{
			name: "403 forbidden",
			resp: &pluginv1.HttpFetchResponse{StatusCode: http.StatusForbidden, Body: []byte(`{"message":"Forbidden"}`)},
		},
		{
			name: "404 not found",
			resp: &pluginv1.HttpFetchResponse{StatusCode: http.StatusNotFound, Body: []byte(`{"message":"Not Found"}`)},
		},
		{
			name: "network error",
			resp: &pluginv1.HttpFetchResponse{StatusCode: 0, ErrorMessage: "dial tcp timeout"},
		},
		{
			name: "200 empty login",
			resp: &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Body: []byte(`{"login":"   ","name":"Ghost"}`)},
		},
	}

	for _, tc := range failCases {
		t.Run(tc.name, func(t *testing.T) {
			mock := newTestMockHost("")
			mock.httpHandler = func(_ *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
				return tc.resp
			}
			host := pluginsdk.NewHostClient(mock, "cb-token")
			out, err := p.saveManualPATAction(ctx, host, pluginsdk.LocaleEnUS, &pluginv1.InvokeActionRequest{
				ActionId:    "save_manual_pat",
				PayloadJson: `{"token":"ghp_bad_token"}`,
			})
			if err != nil {
				t.Fatalf("unexpected rpc error: %v", err)
			}
			if out.GetOk() || strings.TrimSpace(out.GetErrorMessage()) == "" {
				t.Fatalf("expected failure for %s, got ok=%v msg=%q", tc.name, out.GetOk(), out.GetErrorMessage())
			}
			if mock.token != "" || mock.accountMeta != nil {
				t.Fatalf("expected invalid PAT not to be saved, got token=%q meta=%+v", mock.token, mock.accountMeta)
			}
		})
	}

	// Valid PAT succeeds and persists login + scopes.
	mock := newTestMockHost("")
	mock.httpHandler = func(_ *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
		return &pluginv1.HttpFetchResponse{
			StatusCode: http.StatusOK,
			Headers:    map[string]string{"X-OAuth-Scopes": "repo, workflow"},
			Body:       []byte(`{"login":"valid-user","name":"Valid User"}`),
		}
	}
	host := pluginsdk.NewHostClient(mock, "cb-token")
	out, err := p.saveManualPATAction(ctx, host, pluginsdk.LocaleEnUS, &pluginv1.InvokeActionRequest{
		ActionId:    "save_manual_pat",
		PayloadJson: `{"token":"ghp_good_token"}`,
	})
	if err != nil || !out.GetOk() {
		t.Fatalf("expected valid PAT to succeed, err=%v out=%+v", err, out)
	}
	if mock.token != "ghp_good_token" || mock.accountMeta.GetAccountLogin() != "valid-user" {
		t.Fatalf("unexpected saved account: token=%q meta=%+v", mock.token, mock.accountMeta)
	}
	if !slices.Equal(mock.accountMeta.GetScopes(), []string{"repo", "workflow"}) {
		t.Fatalf("unexpected saved scopes: %v", mock.accountMeta.GetScopes())
	}
}

func TestDMN08_PollDeviceFlowRetries5xxAndNon2xxEmptyError(t *testing.T) {
	p := NewPlugin()
	p.devicePollBaseInterval = time.Millisecond
	t.Cleanup(func() { _ = p.OnDeactivate(context.Background()) })

	mock := newTestMockHost("")
	mock.settings[settingOAuthClientIDKey] = `"Iv1.unit_test_client"`

	var tokenPolls atomic.Int32
	mock.httpHandler = func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
		u := req.GetUrl()
		switch {
		case strings.HasSuffix(u, "/login/device/code"):
			return &pluginv1.HttpFetchResponse{
				StatusCode: http.StatusOK,
				Body:       []byte(`{"device_code":"dev-code-1","user_code":"ABCD-1234","verification_uri":"https://github.com/login/device","expires_in":60,"interval":1}`),
			}
		case strings.HasSuffix(u, "/login/oauth/access_token"):
			switch tokenPolls.Add(1) {
			case 1:
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusBadGateway, Body: []byte(`<html>502 Bad Gateway</html>`)}
			case 2:
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusServiceUnavailable, Body: []byte(`{"message":"upstream overloaded"}`)}
			case 3:
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusBadRequest, Body: []byte(`{}`)}
			default:
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Body:       []byte(`{"access_token":"gho_recovered_token","token_type":"bearer","scope":"repo read:user"}`),
				}
			}
		case strings.HasSuffix(u, "/user"):
			return &pluginv1.HttpFetchResponse{
				StatusCode: http.StatusOK,
				Headers:    map[string]string{"X-OAuth-Scopes": "repo, read:user"},
				Body:       []byte(`{"login":"device-octo","name":"Device Octo"}`),
			}
		default:
			return defaultMockGitHubHTTP(req)
		}
	}

	host := pluginsdk.NewHostClient(mock, "cb-token")
	resp, err := p.startDeviceFlowAction(context.Background(), host, pluginsdk.LocaleEnUS)
	if err != nil || !resp.GetOk() {
		t.Fatalf("startDeviceFlowAction failed: err=%v resp=%+v", err, resp)
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		mock.mu.Lock()
		savedTok := mock.token
		savedMeta := mock.accountMeta
		mock.mu.Unlock()
		if savedTok == "gho_recovered_token" {
			if savedMeta.GetAccountLogin() != "device-octo" {
				t.Fatalf("unexpected device account login: %+v", savedMeta)
			}
			if tokenPolls.Load() < 4 {
				t.Fatalf("expected >= 4 token polls across transient errors, got %d", tokenPolls.Load())
			}
			return
		}
		snap := p.currentDeviceAuthSnapshot()
		if snap.Status == "error" {
			t.Fatalf("device flow prematurely entered permanent error state on transient failure: %+v", snap)
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for device flow recovery; polls=%d snap=%+v", tokenPolls.Load(), p.currentDeviceAuthSnapshot())
}

func TestDMN08_PRPaginationHeadFilterAndGraphQLTotalComments(t *testing.T) {
	p := NewPlugin()
	mock := newTestMockHost("ghp_graphql_token")
	host := pluginsdk.NewHostClient(mock, "cb-token")
	ctx := context.Background()

	var capturedPRQueries []url.Values
	mock.httpHandler = func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
		parsedURL, err := url.Parse(req.GetUrl())
		if err != nil {
			return &pluginv1.HttpFetchResponse{StatusCode: http.StatusBadRequest}
		}
		switch {
		case req.GetMethod() == http.MethodGet && strings.HasSuffix(parsedURL.Path, "/repos/verdor/daemon/pulls"):
			mock.mu.Lock()
			capturedPRQueries = append(capturedPRQueries, parsedURL.Query())
			mock.mu.Unlock()
			return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Body: []byte(`[{"number":12,"title":"PR 12","state":"open"}]`)}

		case req.GetMethod() == http.MethodGet && strings.HasSuffix(parsedURL.Path, "/repos/verdor/daemon/pulls/42/comments"):
			page := parsedURL.Query().Get("page")
			var items []ghReviewComment
			switch page {
			case "1":
				items = make([]ghReviewComment, 100)
				for i := range items {
					items[i] = ghReviewComment{ID: int64(i + 1), Body: fmt.Sprintf("c-%d", i+1)}
				}
			case "2":
				items = make([]ghReviewComment, 25)
				for i := range items {
					items[i] = ghReviewComment{ID: int64(101 + i), Body: fmt.Sprintf("c-%d", 101+i)}
				}
			default:
				items = []ghReviewComment{}
			}
			raw, _ := json.Marshal(items)
			return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Body: raw}

		case req.GetMethod() == http.MethodPost && strings.HasSuffix(parsedURL.Path, "/graphql"):
			return &pluginv1.HttpFetchResponse{
				StatusCode: http.StatusOK,
				Body: []byte(`{"data":{"repository":{"pullRequest":{
					"number":42,"title":"GraphQL PR","state":"OPEN","url":"https://github.com/verdor/daemon/pull/42",
					"headRefName":"feat/gql","headRefOid":"abc123","baseRefName":"main","baseRefOid":"def456",
					"author":{"login":"octo"},
					"comments":{"totalCount":87,"nodes":[{"databaseId":901,"body":"latest comment","author":{"login":"alice"}}]},
					"reviewThreads":{"nodes":[]},
					"commits":{"nodes":[]}
				}}}}`),
			}
		default:
			return &pluginv1.HttpFetchResponse{StatusCode: http.StatusNotFound}
		}
	}

	// 1. fetchPullRequests keeps limit=50 (not 15), clamps 150 -> 100, and sends head=owner:branch.
	if _, err := p.fetchPullRequests(ctx, host, "verdor", "daemon", "open", 50, "feat/head-test"); err != nil {
		t.Fatalf("fetchPullRequests(50) failed: %v", err)
	}
	if _, err := p.fetchPullRequests(ctx, host, "verdor", "daemon", "all", 150, "forkuser:custom"); err != nil {
		t.Fatalf("fetchPullRequests(150) failed: %v", err)
	}
	if len(capturedPRQueries) != 2 {
		t.Fatalf("expected 2 PR list requests, got %d", len(capturedPRQueries))
	}
	if got := capturedPRQueries[0].Get("per_page"); got != "50" {
		t.Fatalf("expected limit=50 -> per_page=50, got %q", got)
	}
	if got := capturedPRQueries[0].Get("head"); got != "verdor:feat/head-test" {
		t.Fatalf("expected auto-prefixed head=verdor:feat/head-test, got %q", got)
	}
	if got := capturedPRQueries[1].Get("per_page"); got != "100" {
		t.Fatalf("expected limit=150 clamped -> per_page=100, got %q", got)
	}
	if got := capturedPRQueries[1].Get("head"); got != "forkuser:custom" {
		t.Fatalf("expected explicit head=forkuser:custom, got %q", got)
	}

	// 2. fetchPullRequestReviewComments fetches bounded multi-page results (100 + 25 = 125).
	rcs, err := p.fetchPullRequestReviewComments(ctx, host, "verdor", "daemon", 42)
	if err != nil {
		t.Fatalf("fetchPullRequestReviewComments failed: %v", err)
	}
	if len(rcs) != 125 || rcs[0].ID != 1 || rcs[124].ID != 125 {
		t.Fatalf("expected 125 multi-page review comments, got len=%d", len(rcs))
	}

	// 3. GraphQL PR bundle populates pr.Comments from comments.totalCount (87) even when nodes has 1 item.
	bundle, err := p.fetchPullRequestBundle(ctx, host, "verdor", "daemon", 42)
	if err != nil {
		t.Fatalf("fetchPullRequestBundle GraphQL failed: %v", err)
	}
	if !bundle.ViaGraphQL || bundle.PR == nil || bundle.PR.Comments != 87 || len(bundle.IssueComments) != 1 {
		t.Fatalf("expected GraphQL PR Comments=87 with 1 node, got viaGQL=%v comments=%d nodes=%d",
			bundle.ViaGraphQL, bundle.PR.Comments, len(bundle.IssueComments))
	}
}
