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
