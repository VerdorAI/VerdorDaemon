package plugin

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
	ghplugin "github.com/VerdorAI/VerdorDaemon/plugins/github"
	"google.golang.org/grpc/metadata"
)

type localeCapturePluginServer struct {
	pluginv1.UnimplementedVerdorPluginServiceServer

	lastReqLocale string
	lastCtxLocale string
	lastMDLocale  string
}

func (s *localeCapturePluginServer) record(ctx context.Context, reqLocale string) {
	s.lastReqLocale = reqLocale
	s.lastCtxLocale = pluginsdk.LocaleFromContext(ctx)
	s.lastMDLocale = ""
	if md, ok := metadata.FromOutgoingContext(ctx); ok {
		if vals := md.Get(contracts.MetadataClientLocale); len(vals) > 0 {
			s.lastMDLocale = vals[0]
		}
	}
}

func (s *localeCapturePluginServer) GetView(ctx context.Context, req *pluginv1.GetViewRequest) (*pluginv1.GetViewResponse, error) {
	s.record(ctx, req.GetLocale())
	return &pluginv1.GetViewResponse{
		Document: &pluginv1.ViewDocument{ViewId: "main", Title: "ok"},
	}, nil
}

func (s *localeCapturePluginServer) InvokeAction(ctx context.Context, req *pluginv1.InvokeActionRequest) (*pluginv1.InvokeActionResponse, error) {
	s.record(ctx, req.GetLocale())
	return &pluginv1.InvokeActionResponse{Ok: true}, nil
}

func (s *localeCapturePluginServer) GetBoardStatus(ctx context.Context, req *pluginv1.GetBoardStatusRequest) (*pluginv1.GetBoardStatusResponse, error) {
	s.record(ctx, req.GetLocale())
	return &pluginv1.GetBoardStatusResponse{}, nil
}

func (s *localeCapturePluginServer) CallTool(ctx context.Context, req *pluginv1.CallToolRequest) (*pluginv1.CallToolResponse, error) {
	s.record(ctx, req.GetLocale())
	return &pluginv1.CallToolResponse{Ok: true, OutputText: "ok"}, nil
}

func (s *localeCapturePluginServer) ListSlashCommands(ctx context.Context, req *pluginv1.ListSlashCommandsRequest) (*pluginv1.ListSlashCommandsResponse, error) {
	s.record(ctx, req.GetLocale())
	return &pluginv1.ListSlashCommandsResponse{
		Commands: []*pluginv1.PluginSlashCommand{{Name: "ping", Description: "ping"}},
	}, nil
}

func (s *localeCapturePluginServer) InvokeSlashCommand(ctx context.Context, req *pluginv1.InvokeSlashCommandRequest) (*pluginv1.InvokeSlashCommandResponse, error) {
	s.record(ctx, req.GetLocale())
	return &pluginv1.InvokeSlashCommandResponse{Ok: true}, nil
}

func (s *localeCapturePluginServer) CompletePluginMention(ctx context.Context, req *pluginv1.CompletePluginMentionRequest) (*pluginv1.CompletePluginMentionResponse, error) {
	s.record(ctx, req.GetLocale())
	return &pluginv1.CompletePluginMentionResponse{}, nil
}

func (s *localeCapturePluginServer) ResolvePluginMention(ctx context.Context, req *pluginv1.ResolvePluginMentionRequest) (*pluginv1.ResolvePluginMentionResponse, error) {
	s.record(ctx, req.GetLocale())
	return &pluginv1.ResolvePluginMentionResponse{Ok: true}, nil
}

func TestBroker_PropagatesLocaleToPluginRequestsAndMetadata(t *testing.T) {
	t.Parallel()

	broker := NewBroker(BrokerConfig{
		PluginDataDir: t.TempDir(),
	})
	defer func() { _ = broker.Close() }()

	capSrv := &localeCapturePluginServer{}
	manifest := &Manifest{
		SchemaVersion: 1,
		ID:            "verdor-locale-probe",
		DisplayName:   "Locale Probe",
		Version:       "1.0.0",
		Runtime:       RuntimeConfig{Kind: "builtin"},
		Builtin:       testBuiltinDefaultEnabled(),
		Abilities: AbilitiesConfig{
			Provides: []string{
				pluginsdk.AbilityUISDUI,
				pluginsdk.AbilityBoardStatus,
				pluginsdk.AbilityAITools,
				pluginsdk.AbilityCommandSlash,
				pluginsdk.AbilityContextMention,
			},
		},
		Tools: []ToolConfig{{Name: "probe", Description: "probe"}},
	}
	if err := broker.RegisterBuiltin(BuiltinPluginEntry{
		Manifest: manifest,
		Server:   capSrv,
	}); err != nil {
		t.Fatalf("RegisterBuiltin: %v", err)
	}

	ctxZh := i18n.WithLocale(context.Background(), "zh-CN")

	assertCaptured := func(name, want string) {
		t.Helper()
		if capSrv.lastReqLocale != want || capSrv.lastCtxLocale != want || capSrv.lastMDLocale != want {
			t.Fatalf("%s locale mismatch: req=%q ctx=%q md=%q (want %q)",
				name, capSrv.lastReqLocale, capSrv.lastCtxLocale, capSrv.lastMDLocale, want)
		}
	}

	if _, err := broker.GetPluginView(ctxZh, &corev1.GetPluginViewRequest{PluginId: "verdor-locale-probe", ViewId: "main"}); err != nil {
		t.Fatalf("GetPluginView: %v", err)
	}
	assertCaptured("GetPluginView", "zh-CN")

	if _, err := broker.InvokePluginAction(ctxZh, &corev1.InvokePluginActionRequest{PluginId: "verdor-locale-probe", ActionId: "refresh"}); err != nil {
		t.Fatalf("InvokePluginAction: %v", err)
	}
	assertCaptured("InvokePluginAction", "zh-CN")

	if _, err := broker.ListPluginBoardStatus(ctxZh, &corev1.ListPluginBoardStatusRequest{}); err != nil {
		t.Fatalf("ListPluginBoardStatus: %v", err)
	}
	assertCaptured("ListPluginBoardStatus", "zh-CN")

	if _, err := broker.ExecuteAITool(ctxZh, "", "", QualifiedToolName("verdor-locale-probe", "probe"), "{}"); err != nil {
		t.Fatalf("ExecuteAITool: %v", err)
	}
	assertCaptured("ExecuteAITool", "zh-CN")

	if _, err := broker.ListPluginSlashCommands(ctxZh, &corev1.ListPluginSlashCommandsRequest{}); err != nil {
		t.Fatalf("ListPluginSlashCommands: %v", err)
	}
	assertCaptured("ListPluginSlashCommands", "zh-CN")

	if _, err := broker.InvokePluginSlashCommand(ctxZh, &corev1.InvokePluginSlashCommandRequest{PluginId: "verdor-locale-probe", Command: "ping"}); err != nil {
		t.Fatalf("InvokePluginSlashCommand: %v", err)
	}
	assertCaptured("InvokePluginSlashCommand", "zh-CN")

	if _, err := broker.CompletePluginMention(ctxZh, &corev1.CompletePluginMentionRequest{Query: "a"}); err != nil {
		t.Fatalf("CompletePluginMention: %v", err)
	}
	assertCaptured("CompletePluginMention", "zh-CN")

	if _, err := broker.ResolvePluginMention(ctxZh, &corev1.ResolvePluginMentionRequest{PluginId: "verdor-locale-probe", MentionId: "m1"}); err != nil {
		t.Fatalf("ResolvePluginMention: %v", err)
	}
	assertCaptured("ResolvePluginMention", "zh-CN")
}

func TestBroker_ListPluginsAndSlashCommandsManifestProjectionBilingual(t *testing.T) {
	t.Parallel()

	broker := NewBroker(BrokerConfig{
		PluginDataDir: t.TempDir(),
	})
	defer func() { _ = broker.Close() }()

	gh := ghplugin.NewPlugin()
	raw := ghplugin.ManifestRaw()
	var manifest Manifest
	if err := json.Unmarshal(raw, &manifest); err != nil {
		t.Fatalf("unmarshal verdor-github manifest: %v", err)
	}
	if err := broker.RegisterBuiltin(BuiltinPluginEntry{
		Manifest:    &manifest,
		ManifestRaw: raw,
		AssetsFS:    ghplugin.AssetsFS(),
		Server:      gh.Server(),
	}); err != nil {
		t.Fatalf("RegisterBuiltin(verdor-github): %v", err)
	}

	ctxEn := metadata.NewIncomingContext(context.Background(), metadata.Pairs(contracts.MetadataClientLocale, "en-US"))
	ctxZh := metadata.NewIncomingContext(context.Background(), metadata.Pairs(contracts.MetadataClientLocale, "zh-CN"))

	respEn, err := broker.ListPlugins(ctxEn, &corev1.ListPluginsRequest{IncludeDisabled: true})
	if err != nil {
		t.Fatalf("ListPlugins(en-US): %v", err)
	}
	respZh, err := broker.ListPlugins(ctxZh, &corev1.ListPluginsRequest{IncludeDisabled: true})
	if err != nil {
		t.Fatalf("ListPlugins(zh-CN): %v", err)
	}

	findGH := func(resp *corev1.ListPluginsResponse) *corev1.PluginInfo {
		for _, p := range resp.GetPlugins() {
			if p.GetPluginId() == ghplugin.PluginID {
				return p
			}
		}
		return nil
	}
	ghEn := findGH(respEn)
	ghZh := findGH(respZh)
	if ghEn == nil || ghZh == nil {
		t.Fatalf("verdor-github missing from ListPlugins: en=%v zh=%v", ghEn, ghZh)
	}
	if !strings.Contains(ghEn.GetDescription(), "Connect GitHub Pull Requests") {
		t.Fatalf("expected English description for verdor-github under en-US header, got %q", ghEn.GetDescription())
	}
	if !strings.Contains(ghZh.GetDescription(), "连接 GitHub 仓库") {
		t.Fatalf("expected Chinese description for verdor-github under zh-CN header, got %q", ghZh.GetDescription())
	}
	if len(ghEn.GetTools()) == 0 || !strings.Contains(ghEn.GetTools()[0].GetDescription(), "Fetch title") {
		t.Fatalf("expected English tool description under en-US, got %+v", ghEn.GetTools())
	}
	if len(ghZh.GetTools()) == 0 || !strings.Contains(ghZh.GetTools()[0].GetDescription(), "获取指定或当前关联") {
		t.Fatalf("expected Chinese tool description under zh-CN, got %+v", ghZh.GetTools())
	}

	// 验证 ListPluginSlashCommands 随请求语言返回中英文斜杠命令描述与提示（需先启用默认关闭的 verdor-github）。
	if _, err := broker.SetPluginTrust(context.Background(), &corev1.SetPluginTrustRequest{
		PluginId:           ghplugin.PluginID,
		ManifestHash:       ghZh.GetManifestHash(),
		Trusted:            true,
		Enabled:            true,
		GrantedPermissions: ghZh.GetPermissions(),
		EnabledOverrideOp:  corev1.PluginEnabledOverrideOp_PLUGIN_ENABLED_OVERRIDE_OP_SET_EXPLICIT,
	}); err != nil {
		t.Fatalf("SetPluginTrust(verdor-github): %v", err)
	}
	slashEn, err := broker.ListPluginSlashCommands(ctxEn, &corev1.ListPluginSlashCommandsRequest{})
	if err != nil || len(slashEn.GetCommands()) == 0 {
		t.Fatalf("ListPluginSlashCommands(en-US) failed: resp=%+v err=%v", slashEn, err)
	}
	slashZh, err := broker.ListPluginSlashCommands(ctxZh, &corev1.ListPluginSlashCommandsRequest{})
	if err != nil || len(slashZh.GetCommands()) == 0 {
		t.Fatalf("ListPluginSlashCommands(zh-CN) failed: resp=%+v err=%v", slashZh, err)
	}
	if slashEn.GetCommands()[0].GetArgumentHint() != "[number]" || slashZh.GetCommands()[0].GetArgumentHint() != "[编号]" {
		t.Fatalf("ListPluginSlashCommands bilingual mismatch: en=%+v zh=%+v", slashEn.GetCommands()[0], slashZh.GetCommands()[0])
	}
}

type stubLocaleConfigManager struct {
	contracts.ConfigManager
	locale string
}

func (s *stubLocaleConfigManager) Settings(context.Context) (*contracts.SettingsConfig, error) {
	return &contracts.SettingsConfig{Locale: s.locale}, nil
}

func (s *stubLocaleConfigManager) Paths() contracts.Paths {
	return contracts.Paths{}
}

func TestBroker_AIToolsFallbackToConfiguredSettingsLocaleWhenContextMissingLocale(t *testing.T) {
	t.Parallel()

	broker := NewBroker(BrokerConfig{
		PluginDataDir: t.TempDir(),
		ConfigManager: &stubLocaleConfigManager{locale: "zh-CN"},
	})
	defer func() { _ = broker.Close() }()

	capSrv := &localeCapturePluginServer{}
	manifest := &Manifest{
		SchemaVersion: 1,
		ID:            "verdor-locale-fallback",
		DisplayName:   "Locale Fallback",
		Version:       "1.0.0",
		Runtime:       RuntimeConfig{Kind: "builtin"},
		Builtin:       testBuiltinDefaultEnabled(),
		Abilities:     AbilitiesConfig{Provides: []string{pluginsdk.AbilityAITools}},
		Tools: []ToolConfig{
			{
				Name:                 "check",
				Description:          "Check status",
				TimelineDefaultTitle: "Checked status",
			},
		},
		I18n: map[string]ManifestI18n{
			"zh-CN": {
				Tools:              map[string]string{"check": "检查状态"},
				ToolTimelineTitles: map[string]string{"check": "已检查状态"},
			},
		},
	}
	if err := broker.RegisterBuiltin(BuiltinPluginEntry{
		Manifest: manifest,
		Server:   capSrv,
	}); err != nil {
		t.Fatalf("RegisterBuiltin: %v", err)
	}

	// 模拟 MCP Bridge / 后台执行链路：ctx 不含 x-verdor-locale 时应自动回落到全局设置中的 zh-CN。
	specs, err := broker.ListAITools(context.Background(), "")
	if err != nil {
		t.Fatalf("ListAITools: %v", err)
	}
	if len(specs) != 1 || specs[0].TimelineDefaultTitle != "已检查状态" || specs[0].Description != "检查状态" {
		t.Fatalf("expected zh-CN localized tool spec from ConfigManager fallback, got %+v", specs)
	}

	if _, err := broker.ExecuteAITool(context.Background(), "", "", QualifiedToolName("verdor-locale-fallback", "check"), "{}"); err != nil {
		t.Fatalf("ExecuteAITool: %v", err)
	}
	if capSrv.lastReqLocale != "zh-CN" || capSrv.lastCtxLocale != "zh-CN" || capSrv.lastMDLocale != "zh-CN" {
		t.Fatalf("expected zh-CN locale propagated from ConfigManager fallback, got req=%q ctx=%q md=%q",
			capSrv.lastReqLocale, capSrv.lastCtxLocale, capSrv.lastMDLocale)
	}
}
