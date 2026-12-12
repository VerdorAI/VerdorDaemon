package plugin

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/plugin/market"
)

func TestBrokerMarketDefaultDenyAndOriginLifecycle(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()

	// 构造含 scripts/ 的 Skill Zip（即使索引声明 T0，解压后也会强制升级为 T3）。
	var zipBuf bytes.Buffer
	zw := zip.NewWriter(&zipBuf)
	for name, content := range map[string]string{
		"SKILL.md":           "---\nname: scripted-skill\ndescription: Skill with scripts\n---\nRun carefully\n",
		"scripts/helper.sh":  "#!/bin/sh\necho hi\n",
	} {
		w, err := zw.Create(name)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = w.Write([]byte(content))
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	skillZip := zipBuf.Bytes()
	sum := sha256.Sum256(skillZip)
	skillSHA := hex.EncodeToString(sum[:])

	var srvURL string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/skill.zip":
			_, _ = w.Write(skillZip)
		case "/api/v1/snapshot":
			snap := market.SnapshotWire{
				SchemaVersion: 1,
				Protocol:      market.MarketProtocolV1,
				Items: []market.ListingWire{
					{
						ID:          "acme/scripted-skill",
						Section:     "mcp_skills",
						Kind:        "skill",
						DisplayName: "Scripted Skill",
						Summary:     "Contains local script",
						TrustTier:   "T0", // 故意宣称 T0，验证解压 scripts/ 后强制升级 T3
						Versions: []market.VersionWire{{
							Version: "1.0.0",
							Status:  "live",
							Artifacts: []market.ArtifactWire{{
								Target: "any",
								Format: "skill_zip",
								URL:    srvURL + "/skill.zip",
								SHA256: skillSHA,
							}},
						}},
					},
					{
						ID:          "acme/stdio-mcp",
						Section:     "mcp_skills",
						Kind:        "mcp_server",
						DisplayName: "Stdio MCP",
						EnvRequirements: []market.EnvRequirementWire{{
							Name:     "ACME_API_KEY",
							Required: true,
						}},
						Versions: []market.VersionWire{{
							Version: "1.0.0",
							Status:  "live",
							Artifacts: []market.ArtifactWire{{
								Target:     "any",
								Format:     "npm_pkg",
								PackageRef: "@acme/mcp-server@1.0.0",
							}},
						}},
					},
				},
			}
			_ = json.NewEncoder(w).Encode(snap)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()
	srvURL = srv.URL

	spy := &spyNoticePublisher{}
	changedCount := 0
	broker := NewBroker(BrokerConfig{
		GlobalPluginDirs: []string{filepath.Join(tmp, "plugins")},
		PluginDataDir:    filepath.Join(tmp, "plugin-data"),
		SocketDir:        filepath.Join(tmp, "state"),
		HostVersion:      "0.3.0",
		Notices:          spy,
		OnPluginsChanged: func() { changedCount++ },
	})
	defer func() { _ = broker.Close() }()

	if _, err := broker.UpsertMarketSource(ctx, &corev1.UpsertMarketSourceRequest{
		Id:      "test-api",
		Name:    "Test API",
		Kind:    market.SourceKindHTTPAPI,
		Url:     srvURL,
		Enabled: true,
	}); err != nil {
		t.Fatalf("UpsertMarketSource: %v", err)
	}

	// 1. T3 安装且 approve_execution=false -> Default-Deny（Trusted=false, Enabled=false），不暴露 Skill！
	untrustedResp, err := broker.InstallMarketItem(ctx, &corev1.InstallMarketItemRequest{
		SourceId:         "test-api",
		ListingId:        "acme/scripted-skill",
		ExpectedSha256:   skillSHA,
		ApproveExecution: false,
	})
	if err != nil {
		t.Fatalf("InstallMarketItem untrusted: %v", err)
	}
	if untrustedResp.GetInspection().GetTrustTier() != market.TrustTierT3 {
		t.Fatalf("expected effective trust tier upgraded to T3, got %s", untrustedResp.GetInspection().GetTrustTier())
	}
	if untrustedResp.GetPlugin().GetTrusted() || untrustedResp.GetPlugin().GetEnabled() {
		t.Fatalf("expected T3 plugin with approve_execution=false to be untrusted & disabled, got %+v", untrustedResp.GetPlugin())
	}
	if untrustedResp.GetPlugin().GetState() != corev1.PluginLifecycleState_PLUGIN_LIFECYCLE_STATE_UNTRUSTED {
		t.Fatalf("expected UNTRUSTED state, got %v", untrustedResp.GetPlugin().GetState())
	}
	if dirs := broker.ListEnabledSkillDirs(ctx); len(dirs) != 0 {
		t.Fatalf("untrusted T3 skill must not be exposed, got %+v", dirs)
	}
	if orig := untrustedResp.GetPlugin().GetMarketOrigin(); orig == nil || orig.GetListingId() != "acme/scripted-skill" || orig.GetTrustTier() != market.TrustTierT3 {
		t.Fatalf("expected MarketOrigin populated on PluginInfo, got %+v", orig)
	}

	// 2. T3 安装且 approve_execution=true + 敏感 env_values -> 启用、隔离保存密钥、暴露 MCP，且 ListPlugins 填充 MarketOrigin。
	trustedResp, err := broker.InstallMarketItem(ctx, &corev1.InstallMarketItemRequest{
		SourceId:         "test-api",
		ListingId:        "acme/stdio-mcp",
		ApproveExecution: true,
		EnvValues:        map[string]string{"ACME_API_KEY": "sk-secret-value"},
	})
	if err != nil {
		t.Fatalf("InstallMarketItem trusted: %v", err)
	}
	if !trustedResp.GetPlugin().GetTrusted() || !trustedResp.GetPlugin().GetEnabled() {
		t.Fatalf("expected approved T3 plugin trusted & enabled, got %+v", trustedResp.GetPlugin())
	}

	// 验证 ListPlugins 返回 MarketOrigin。
	listResp, err := broker.ListPlugins(ctx, &corev1.ListPluginsRequest{IncludeDisabled: true})
	if err != nil {
		t.Fatalf("ListPlugins: %v", err)
	}
	foundOriginCount := 0
	for _, p := range listResp.GetPlugins() {
		if p.GetMarketOrigin() != nil {
			foundOriginCount++
		}
	}
	if foundOriginCount != 2 {
		t.Fatalf("expected 2 plugins with MarketOrigin populated in ListPlugins, got %d", foundOriginCount)
	}

	// 验证 MCP 已注册并解析了隔离密钥，且 OnPluginsChanged 与 PluginStateChangedNotice 均触发。
	mcps := broker.ListEnabledMcpServers(ctx)
	if len(mcps) != 1 || mcps[0].Env["ACME_API_KEY"] != "sk-secret-value" {
		t.Fatalf("expected 1 enabled MCP with resolved secret env, got %+v", mcps)
	}
	if changedCount < 2 {
		t.Fatalf("expected OnPluginsChanged called >= 2 times, got %d", changedCount)
	}
	spy.mu.Lock()
	noticeLen := len(spy.states)
	spy.mu.Unlock()
	if noticeLen < 2 {
		t.Fatalf("expected >= 2 PluginStateChangedNotice events, got %d", noticeLen)
	}
}
