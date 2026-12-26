package market

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/rpcerr"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func buildMinimalSkillZip(t *testing.T) ([]byte, string) {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	f, err := zw.Create("SKILL.md")
	if err != nil {
		t.Fatalf("zw.Create: %v", err)
	}
	if _, err := f.Write([]byte("---\nname: demo-skill\ndescription: Demo\n---\n# Demo\n")); err != nil {
		t.Fatalf("write SKILL.md: %v", err)
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("zw.Close: %v", err)
	}
	raw := buf.Bytes()
	sum := sha256.Sum256(raw)
	return raw, hex.EncodeToString(sum[:])
}

func TestBUG0168_StructuredMarketDownloadStatusMapping(t *testing.T) {
	ctx := context.Background()
	zipBytes, zipSHA := buildMinimalSkillZip(t)

	var mode atomic.Value
	mode.Store("404")

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/index.json" {
			snap := SnapshotWire{
				SchemaVersion: 1,
				Protocol:      MarketProtocolV1,
				Items: []ListingWire{{
					ID:            "demo/pkg",
					Section:       "mcp_skills",
					Kind:          "skill",
					DisplayName:   "Demo Skill",
					LatestVersion: "1.0.0",
					Versions: []VersionWire{{
						Version: "1.0.0",
						Status:  "live",
						Artifacts: []ArtifactWire{{
							Target: "any",
							Format: "skill_zip",
							URL:    srv.URL + "/pkg.zip",
							SHA256: zipSHA,
						}},
					}},
				}},
			}
			_ = json.NewEncoder(w).Encode(snap)
			return
		}
		switch mode.Load().(string) {
		case "404":
			w.WriteHeader(http.StatusNotFound)
		case "410":
			w.WriteHeader(http.StatusGone)
		case "401":
			w.WriteHeader(http.StatusUnauthorized)
		case "403":
			w.WriteHeader(http.StatusForbidden)
		case "429":
			w.WriteHeader(http.StatusTooManyRequests)
		case "502":
			w.WriteHeader(http.StatusBadGateway)
		case "too_large":
			w.Header().Set("Content-Length", "200000000")
			w.WriteHeader(http.StatusOK)
		case "timeout":
			time.Sleep(150 * time.Millisecond)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(zipBytes)
		}
	}))
	defer srv.Close()

	base := t.TempDir()
	svc := NewService(ServiceConfig{
		PluginsDir:     filepath.Join(base, "plugins"),
		PluginDataDir:  filepath.Join(base, "plugin-data"),
		StateDir:       filepath.Join(base, "state"),
		DownloadClient: &http.Client{Timeout: 50 * time.Millisecond},
	})
	if _, err := svc.UpsertSource(ctx, &corev1.UpsertMarketSourceRequest{
		Id:      "custom-mkt",
		Name:    "Custom",
		Kind:    SourceKindStaticIndex,
		Url:     srv.URL + "/index.json",
		Enabled: true,
	}); err != nil {
		t.Fatalf("UpsertSource: %v", err)
	}

	cases := []struct {
		mode       string
		wantCode   codes.Code
		wantReason contracts.ErrorReason
	}{
		{"404", codes.NotFound, contracts.ReasonMarketArtifactNotFound},
		{"410", codes.NotFound, contracts.ReasonMarketArtifactNotFound},
		{"401", codes.PermissionDenied, contracts.ReasonMarketArtifactAuthFailed},
		{"403", codes.PermissionDenied, contracts.ReasonMarketArtifactAuthFailed},
		{"429", codes.ResourceExhausted, contracts.ReasonMarketArtifactRateLimited},
		{"timeout", codes.DeadlineExceeded, contracts.ReasonMarketArtifactDownloadTimeout},
		{"too_large", codes.FailedPrecondition, contracts.ReasonMarketArtifactTooLarge},
		{"502", codes.FailedPrecondition, contracts.ReasonMarketArtifactDownloadFailed},
	}

	for _, tc := range cases {
		mode.Store(tc.mode)
		_, err := svc.InstallItem(ctx, &corev1.InstallMarketItemRequest{
			SourceId:       "custom-mkt",
			ListingId:      "demo/pkg",
			ExpectedSha256: zipSHA,
		})
		if err == nil {
			t.Fatalf("mode %s: expected error, got nil", tc.mode)
		}
		if gotCode := status.Code(err); gotCode != tc.wantCode {
			t.Fatalf("mode %s: status.Code = %v, want %v (err=%v)", tc.mode, gotCode, tc.wantCode, err)
		}
		gotReason, _ := rpcerr.ExtractErrorReason(err)
		if gotReason != tc.wantReason {
			t.Fatalf("mode %s: ErrorReason = %q, want %q (err=%v)", tc.mode, gotReason, tc.wantReason, err)
		}
	}
}

func TestDMN07_SameOriginHostRedirectAuthStripAndSubrepoNoSourcePollution(t *testing.T) {
	// 1. sameOriginHost 严格校验协议降级、userinfo 欺骗与端口差异。
	if !sameOriginHost("https://Market.Example.com/v1/index.json", "https://market.example.com/pkg/a.zip") {
		t.Fatal("expected same https origin to match")
	}
	for _, badTarget := range []string{
		"http://market.example.com/pkg/a.zip",                  // https -> http 降级禁带令牌
		"https://market.example.com@evil.attacker.com/a.zip",   // userinfo 欺骗主机名
		"https://user:pass@market.example.com/pkg/a.zip",       // 含 User 凭据段
		"https://market.example.com:8443/pkg/a.zip",            // 端口不一致
		"https://cdn.other-domain.com/pkg/a.zip",               // 跨域主机
	} {
		if sameOriginHost("https://market.example.com/v1/index.json", badTarget) {
			t.Fatalf("sameOriginHost must reject %q for https://market.example.com", badTarget)
		}
	}

	// 2. downloadClient 在跨域重定向与 https -> http 降级重定向时必须自动剥离 Authorization 头。
	zipBytes, zipSHA := buildMinimalSkillZip(t)
	var leakedAuthOnCDN atomic.Bool
	var leakedAuthOnHTTPDowngrade atomic.Bool

	cdnPlainHTTP := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.TrimSpace(r.Header.Get("Authorization")) != "" {
			if r.URL.Path == "/downgraded.zip" {
				leakedAuthOnHTTPDowngrade.Store(true)
			} else {
				leakedAuthOnCDN.Store(true)
			}
		}
		_, _ = w.Write(zipBytes)
	}))
	defer cdnPlainHTTP.Close()

	var redirectTarget atomic.Value
	redirectTarget.Store(cdnPlainHTTP.URL + "/cdn.zip")

	var originTLS *httptest.Server
	originTLS = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/index.json":
			if r.Header.Get("Authorization") != "Bearer secret-mkt-token" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			_ = json.NewEncoder(w).Encode(SnapshotWire{
				SchemaVersion: 1,
				Protocol:      MarketProtocolV1,
				Items: []ListingWire{{
					ID:            "demo/redir-skill",
					Section:       "mcp_skills",
					Kind:          "skill",
					DisplayName:   "Redir Skill",
					LatestVersion: "1.0.0",
					Versions: []VersionWire{{
						Version: "1.0.0",
						Status:  "live",
						Artifacts: []ArtifactWire{{
							Target: "any",
							Format: "skill_zip",
							URL:    originTLS.URL + "/download",
							SHA256: zipSHA,
						}},
					}},
				}},
			})
		case "/download":
			http.Redirect(w, r, redirectTarget.Load().(string), http.StatusFound)
		}
	}))
	defer originTLS.Close()

	ctx := context.Background()
	base := t.TempDir()
	svc := NewService(ServiceConfig{
		PluginsDir:     filepath.Join(base, "plugins"),
		PluginDataDir:  filepath.Join(base, "plugin-data"),
		StateDir:       filepath.Join(base, "state"),
		HTTPClient:     originTLS.Client(),
		DownloadClient: originTLS.Client(),
	})
	if _, err := svc.UpsertSource(ctx, &corev1.UpsertMarketSourceRequest{
		Id:        "priv-tls",
		Name:      "Private TLS",
		Kind:      SourceKindStaticIndex,
		Url:       originTLS.URL + "/index.json",
		AuthToken: "secret-mkt-token",
		Enabled:   true,
	}); err != nil {
		t.Fatalf("UpsertSource priv-tls: %v", err)
	}

	if _, err := svc.InstallItem(ctx, &corev1.InstallMarketItemRequest{
		SourceId:       "priv-tls",
		ListingId:      "demo/redir-skill",
		PluginId:       "redir-cdn-skill",
		ExpectedSha256: zipSHA,
	}); err != nil {
		t.Fatalf("InstallItem via cross-origin redirect failed: %v", err)
	}
	if leakedAuthOnCDN.Load() {
		t.Fatal("Authorization token leaked across cross-origin download redirect!")
	}

	// 模拟同主机名 https -> http 降级重定向（与 cdnPlainHTTP 同 host:port 但源请求为 https 协议头）。
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, cdnPlainHTTP.URL+"/downgraded.zip", nil)
	prevReq, _ := http.NewRequest(http.MethodGet, strings.Replace(cdnPlainHTTP.URL, "http://", "https://", 1)+"/pkg", nil)
	req.Header.Set("Authorization", "Bearer secret-mkt-token")
	if err := svc.downloadClient.CheckRedirect(req, []*http.Request{prevReq}); err != nil {
		t.Fatalf("CheckRedirect: %v", err)
	}
	if got := req.Header.Get("Authorization"); got != "" || leakedAuthOnHTTPDowngrade.Load() {
		t.Fatalf("expected Authorization stripped on https->http downgrade redirect, got %q", got)
	}

	// 3. Agent 市场源索引健康但单个第三方子仓不存在时，InspectItem 返回 NOT_FOUND 且不得污染市场源 LastError。
	deadGitSrv := httptest.NewServer(http.NotFoundHandler())
	defer deadGitSrv.Close()

	localMktJSON := filepath.Join(base, "local-agent-mkt.json")
	mktContent := `{"name":"healthy-mkt","plugins":[{"name":"dead-subrepo-plugin","description":"Dead repo","source":{"source":"url","url":"` + deadGitSrv.URL + `/missing/repo.git"}}]}`
	if err := os.WriteFile(localMktJSON, []byte(mktContent), 0o600); err != nil {
		t.Fatalf("write local-agent-mkt.json: %v", err)
	}
	if _, err := svc.UpsertSource(ctx, &corev1.UpsertMarketSourceRequest{
		Id:      "healthy-agent-src",
		Name:    "Healthy Agent Mkt",
		Kind:    SourceKindAgentMarketplaceLocal,
		Url:     localMktJSON,
		Enabled: true,
	}); err != nil {
		t.Fatalf("UpsertSource healthy-agent-src: %v", err)
	}
	// 先执行检索，确认源自身同步成功且 LastError 为空。
	searchResp, err := svc.Search(ctx, &corev1.SearchMarketRequest{SourceId: "healthy-agent-src"})
	if err != nil || len(searchResp.GetItems()) != 1 {
		t.Fatalf("Search healthy-agent-src: resp=%+v err=%v", searchResp, err)
	}

	_, insErr := svc.InspectItem(ctx, &corev1.InspectMarketItemRequest{
		SourceId:  "healthy-agent-src",
		ListingId: "dead-subrepo-plugin@healthy-mkt",
	})
	if status.Code(insErr) != codes.NotFound {
		t.Fatalf("expected codes.NotFound for missing third-party git subrepo, got %v", insErr)
	}

	srcsResp, err := svc.ListSources(ctx, &corev1.ListMarketSourcesRequest{})
	if err != nil {
		t.Fatalf("ListSources: %v", err)
	}
	for _, sInfo := range srcsResp.GetSources() {
		if sInfo.GetId() == "healthy-agent-src" && sInfo.GetLastError() != "" {
			t.Fatalf("single dead subrepo must not pollute healthy marketplace source LastError: %q", sInfo.GetLastError())
		}
	}
}
