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

func TestOrderUnifiedCommitsTopoNewestFirst(t *testing.T) {
	t.Parallel()

	// 模拟 GitHub REST `/pulls/{n}/commits` 从旧到新返回顺序
	oldestFirst := []unifiedCommitItem{
		{Hash: "c1", ParentHashes: []string{"ext_base"}, AuthorTimeUnix: 100},
		{Hash: "c2", ParentHashes: []string{"c1"}, AuthorTimeUnix: 200},
		{Hash: "c3", ParentHashes: []string{"c2"}, AuthorTimeUnix: 300, IsHead: true},
	}
	ordered := orderUnifiedCommitsTopoNewestFirst(oldestFirst)
	if len(ordered) != 3 || ordered[0].Hash != "c3" || ordered[1].Hash != "c2" || ordered[2].Hash != "c1" {
		t.Fatalf("expected newest-first [c3 c2 c1], got %+v", ordered)
	}

	// 菱形合并拓扑：子提交严格位于父提交之前
	diamond := []unifiedCommitItem{
		{Hash: "base", ParentHashes: []string{"ext_root"}, AuthorTimeUnix: 100},
		{Hash: "left", ParentHashes: []string{"base"}, AuthorTimeUnix: 200},
		{Hash: "right", ParentHashes: []string{"base"}, AuthorTimeUnix: 250},
		{Hash: "merge", ParentHashes: []string{"left", "right"}, AuthorTimeUnix: 300, IsHead: true},
	}
	gotDiamond := orderUnifiedCommitsTopoNewestFirst(diamond)
	if gotDiamond[0].Hash != "merge" || gotDiamond[3].Hash != "base" {
		t.Fatalf("unexpected diamond topo order: %+v", gotDiamond)
	}
}

func TestPRCommitsSliceReordersNewestFirstAndDecoratesHead(t *testing.T) {
	t.Parallel()

	mock := &mockHostClient{
		token:      "ghp_pr_commits_tok",
		remoteHost: "github.com",
		remoteSlug: "VerdorAI/VerdorDaemon",
		httpHandler: func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
			u := req.GetUrl()
			switch {
			case strings.Contains(u, "/pulls/1027/commits"):
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Body: []byte(`[
						{"sha":"1111111aaaa","html_url":"https://github.com/VerdorAI/VerdorDaemon/commit/1111111aaaa","commit":{"message":"docs: oldest step","author":{"name":"xiaolfeng","email":"xiao@example.com","date":"2026-12-30T08:00:00Z"}},"author":{"login":"xiaolfeng"},"parents":[{"sha":"0000000base"}]},
						{"sha":"2222222bbbb","html_url":"https://github.com/VerdorAI/VerdorDaemon/commit/2222222bbbb","commit":{"message":"docs: middle step","author":{"name":"xiaolfeng","email":"xiao@example.com","date":"2026-12-30T09:00:00Z"}},"author":{"login":"xiaolfeng"},"parents":[{"sha":"1111111aaaa"}]},
						{"sha":"3333333cccc","html_url":"https://github.com/VerdorAI/VerdorDaemon/commit/3333333cccc","commit":{"message":"docs: latest head\n\nDetailed body","author":{"name":"XiaoLFeng","email":"xiao@example.com","date":"2026-12-30T10:00:00Z"}},"author":{"login":"xiaolfeng"},"parents":[{"sha":"2222222bbbb"}]}
					]`),
				}
			case strings.Contains(u, "/pulls/1027"):
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Body:       []byte(`{"number":1027,"title":"Test PR","state":"open","head":{"ref":"docs/switchboard-callback","sha":"3333333cccc"},"base":{"ref":"main","sha":"0000000base"},"user":{"login":"xiaolfeng"}}`),
				}
			default:
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusNotFound}
			}
		},
	}

	p := NewPlugin()
	ctx := pluginsdk.WithCallHostClient(context.Background(), pluginsdk.NewHostClient(mock, ""))
	resp, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{DataKey: "pr:VerdorAI/VerdorDaemon#1027:commits"})
	if err != nil || resp.GetErrorMessage() != "" {
		t.Fatalf("pr commits query failed: resp=%+v err=%v", resp, err)
	}

	var payload struct {
		HeadRef string              `json:"headRef"`
		BaseRef string              `json:"baseRef"`
		Commits []unifiedCommitItem `json:"commits"`
	}
	if err := json.Unmarshal([]byte(resp.GetPayloadJson()), &payload); err != nil {
		t.Fatalf("unmarshal commits payload: %v", err)
	}
	if payload.HeadRef != "docs/switchboard-callback" || payload.BaseRef != "main" {
		t.Fatalf("expected headRef/baseRef metadata, got head=%q base=%q", payload.HeadRef, payload.BaseRef)
	}
	if len(payload.Commits) != 3 {
		t.Fatalf("expected 3 commits, got %d", len(payload.Commits))
	}
	if payload.Commits[0].Hash != "3333333cccc" || payload.Commits[1].Hash != "2222222bbbb" || payload.Commits[2].Hash != "1111111aaaa" {
		t.Fatalf("expected newest-first order, got %+v", payload.Commits)
	}
	if !payload.Commits[0].IsHead || len(payload.Commits[0].Refs) != 1 || payload.Commits[0].Refs[0] != "docs/switchboard-callback" {
		t.Fatalf("expected HEAD commit decorated with branch ref, got %+v", payload.Commits[0])
	}
	if payload.Commits[0].AuthorEmail != "xiao@example.com" {
		t.Fatalf("expected authorEmail populated, got %q", payload.Commits[0].AuthorEmail)
	}
}
