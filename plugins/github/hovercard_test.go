package github

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

func TestUserAndEntityHovercardSlicesWithGraphQLAndCache(t *testing.T) {
	t.Parallel()

	var gqlHits atomic.Int32
	mock := &mockHostClient{
		token:      "gho_hovercard_tok",
		remoteHost: "github.com",
		remoteSlug: "VerdorAI/VerdorDesktop",
		httpHandler: func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
			u := req.GetUrl()
			switch {
			case strings.HasSuffix(u, "/graphql"):
				gqlHits.Add(1)
				body := string(req.GetBody())
				if strings.Contains(body, "UserHovercard") {
					return &pluginv1.HttpFetchResponse{
						StatusCode: http.StatusOK,
						Headers:    map[string]string{"Content-Type": "application/json"},
						Body: []byte(`{"data":{"user":{"login":"xiaolfeng","name":"Xiao Lfeng","avatarUrl":"https://avatars.githubusercontent.com/u/1?v=4","bio":"Building Verdor","company":"VerdorAI","location":"Shanghai","url":"https://github.com/xiaolfeng","repositories":{"totalCount":42},"followers":{"totalCount":120},"status":{"emoji":"🎯","message":"Shipping hovercards","indicatesLimitedAvailability":true}}}}`),
					}
				}
				if strings.Contains(body, "EntityHovercard") {
					return &pluginv1.HttpFetchResponse{
						StatusCode: http.StatusOK,
						Headers:    map[string]string{"Content-Type": "application/json"},
						Body: []byte(`{"data":{"repository":{"issueOrPullRequest":{"__typename":"PullRequest","number":971,"title":"docs(switchboard): async video callback","state":"OPEN","isDraft":false,"merged":false,"body":"## Summary\n\nAdds callback **support** with ` + "`code`" + ` and [link](https://verdor.dev).","url":"https://github.com/VerdorAI/VerdorDesktop/pull/971","createdAt":"2026-12-25T10:00:00Z","additions":571,"deletions":12,"author":{"login":"xiaolfeng","avatarUrl":"https://avatars.githubusercontent.com/u/1?v=4"},"labels":{"nodes":[{"name":"docs","color":"0075ca"}]}}}}}`),
					}
				}
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusBadRequest}
			case strings.Contains(u, "avatars.githubusercontent.com/u/1"):
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Headers:    map[string]string{"Content-Type": "image/png"},
					Body:       validTinyPNG,
				}
			default:
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusNotFound}
			}
		},
	}

	p := NewPlugin()
	hc := pluginsdk.NewHostClient(mock, "")
	ctx := context.Background()

	// 1. user:hovercard 返回用户状态与内联头像，二次命中 LRU 缓存零网络开销。
	uRes1, err := p.QueryData(ctx, hc, &pluginv1.QueryDataRequest{
		DataKey:    "user:hovercard",
		ParamsJson: `{"login":"@xiaolfeng"}`,
	})
	if err != nil {
		t.Fatalf("user:hovercard err: %v", err)
	}
	var uOut struct {
		Found bool                   `json:"found"`
		User  ghUserHovercardPayload `json:"user"`
	}
	if err := json.Unmarshal([]byte(uRes1.GetPayloadJson()), &uOut); err != nil {
		t.Fatalf("unmarshal user hovercard: %v", err)
	}
	if !uOut.Found || uOut.User.Login != "xiaolfeng" || !uOut.User.StatusBusy || uOut.User.StatusMessage != "Shipping hovercards" || !strings.HasPrefix(uOut.User.AvatarDataURL, "data:image/png;base64,") {
		t.Fatalf("unexpected user hovercard: %+v", uOut)
	}
	_, _ = p.QueryData(ctx, hc, &pluginv1.QueryDataRequest{
		DataKey:    "user:hovercard",
		ParamsJson: `{"login":"xiaolfeng"}`,
	})
	if gqlHits.Load() != 1 {
		t.Fatalf("expected cached user:hovercard to make 1 GraphQL call, got %d", gqlHits.Load())
	}

	// 2. entity:hovercard 返回 PR 状态、摘要、标签、增删行数与 openViewId，同样走缓存。
	eRes, err := p.QueryData(ctx, hc, &pluginv1.QueryDataRequest{
		DataKey:    "entity:hovercard",
		ParamsJson: `{"repo":"VerdorAI/VerdorDesktop","number":971}`,
	})
	if err != nil {
		t.Fatalf("entity:hovercard err: %v", err)
	}
	var eOut struct {
		Found  bool                     `json:"found"`
		Entity ghEntityHovercardPayload `json:"entity"`
	}
	if err := json.Unmarshal([]byte(eRes.GetPayloadJson()), &eOut); err != nil {
		t.Fatalf("unmarshal entity hovercard: %v", err)
	}
	if !eOut.Found || eOut.Entity.EntityKind != "pr" || eOut.Entity.Number != 971 || eOut.Entity.Additions != 571 || eOut.Entity.OpenViewID != "pr-VerdorAI/VerdorDesktop#971" {
		t.Fatalf("unexpected entity hovercard: %+v", eOut)
	}
	if strings.Contains(eOut.Entity.BodyExcerpt, "##") || !strings.Contains(eOut.Entity.BodyExcerpt, "Adds callback") {
		t.Fatalf("unexpected plain bodyExcerpt: %q", eOut.Entity.BodyExcerpt)
	}
}

func TestInvalidateHTTPCacheClearsEntityHovercardsButPreservesUsers(t *testing.T) {
	t.Parallel()

	var userHits atomic.Int32
	var entityHits atomic.Int32
	mock := &mockHostClient{
		token:      "gho_hovercard_invalidation_tok",
		remoteHost: "github.com",
		remoteSlug: "VerdorAI/VerdorDesktop",
		httpHandler: func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
			if !strings.HasSuffix(req.GetUrl(), "/graphql") {
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusNotFound}
			}
			body := string(req.GetBody())
			if strings.Contains(body, "UserHovercard") {
				userHits.Add(1)
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Headers:    map[string]string{"Content-Type": "application/json"},
					Body:       []byte(`{"data":{"user":{"login":"xiaolfeng","name":"Xiao Lfeng","url":"https://github.com/xiaolfeng"}}}`),
				}
			}
			if strings.Contains(body, "EntityHovercard") {
				hit := entityHits.Add(1)
				state := "OPEN"
				merged := "false"
				if hit >= 2 {
					state = "MERGED"
					merged = "true"
				}
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Headers:    map[string]string{"Content-Type": "application/json"},
					Body:       []byte(`{"data":{"repository":{"issueOrPullRequest":{"__typename":"PullRequest","number":42,"title":"sync hovercard","state":"` + state + `","isDraft":false,"merged":` + merged + `,"url":"https://github.com/VerdorAI/VerdorDesktop/pull/42"}}}}`),
				}
			}
			return &pluginv1.HttpFetchResponse{StatusCode: http.StatusBadRequest}
		},
	}

	p := NewPlugin()
	hc := pluginsdk.NewHostClient(mock, "")
	ctx := context.Background()

	// 预热 user 与 entity 浮卡缓存
	if _, err := p.QueryData(ctx, hc, &pluginv1.QueryDataRequest{DataKey: "user:hovercard", ParamsJson: `{"login":"xiaolfeng"}`}); err != nil {
		t.Fatalf("user:hovercard err: %v", err)
	}
	res1, err := p.QueryData(ctx, hc, &pluginv1.QueryDataRequest{DataKey: "entity:hovercard", ParamsJson: `{"repo":"VerdorAI/VerdorDesktop","number":42}`})
	if err != nil {
		t.Fatalf("entity:hovercard first err: %v", err)
	}
	if !strings.Contains(res1.GetPayloadJson(), `"state":"open"`) {
		t.Fatalf("expected initial open state, got %s", res1.GetPayloadJson())
	}

	// 触发软失效：必须驱逐 entity 浮卡（重新拉取拿到 merged），同时保留 user 浮卡不重复请求
	p.invalidateHTTPCache()

	if _, err := p.QueryData(ctx, hc, &pluginv1.QueryDataRequest{DataKey: "user:hovercard", ParamsJson: `{"login":"xiaolfeng"}`}); err != nil {
		t.Fatalf("user:hovercard after invalidate err: %v", err)
	}
	if userHits.Load() != 1 {
		t.Fatalf("expected user hovercard to remain cached after invalidateHTTPCache, got %d hits", userHits.Load())
	}

	res2, err := p.QueryData(ctx, hc, &pluginv1.QueryDataRequest{DataKey: "entity:hovercard", ParamsJson: `{"repo":"VerdorAI/VerdorDesktop","number":42}`})
	if err != nil {
		t.Fatalf("entity:hovercard second err: %v", err)
	}
	if entityHits.Load() != 2 || !strings.Contains(res2.GetPayloadJson(), `"state":"merged"`) {
		t.Fatalf("expected entity hovercard to refetch merged state after invalidateHTTPCache (hits=%d), got %s", entityHits.Load(), res2.GetPayloadJson())
	}
}
