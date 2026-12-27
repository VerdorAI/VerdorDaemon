package plugin

import (
	"context"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type stubSecretRequiredBuiltin struct {
	pluginv1.UnimplementedVerdorPluginServiceServer
}

func (s *stubSecretRequiredBuiltin) InvokeAction(_ context.Context, _ *pluginv1.InvokeActionRequest) (*pluginv1.InvokeActionResponse, error) {
	return &pluginv1.InvokeActionResponse{
		Ok:           false,
		ErrorMessage: "执行 GitHub 写操作前，请先在插件详情的凭据配置中填写 GitHub 访问令牌",
	}, nil
}

func (s *stubSecretRequiredBuiltin) InvokeSlashCommand(_ context.Context, _ *pluginv1.InvokeSlashCommandRequest) (*pluginv1.InvokeSlashCommandResponse, error) {
	return &pluginv1.InvokeSlashCommandResponse{
		Ok:           false,
		ErrorMessage: "GitHub 访问令牌无效或已过期，请在插件详情中重新配置访问令牌",
	}, nil
}

func (s *stubSecretRequiredBuiltin) ResolveLinkCard(_ context.Context, _ *pluginv1.ResolveLinkCardRequest) (*pluginv1.ResolveLinkCardResponse, error) {
	return &pluginv1.ResolveLinkCardResponse{
		Matched:       true,
		Ok:            false,
		FailureReason: "未找到目标 GitHub 资源（如为私有仓库，请先配置访问令牌）",
	}, nil
}

func extractPluginStatusDetails(t *testing.T, err error) (codes.Code, *errdetails.ErrorInfo, *errdetails.LocalizedMessage) {
	t.Helper()
	if err == nil {
		t.Fatal("expected non-nil error")
	}
	st, ok := status.FromError(err)
	if !ok {
		t.Fatalf("expected gRPC status, got %v", err)
	}
	var info *errdetails.ErrorInfo
	var lm *errdetails.LocalizedMessage
	for _, d := range st.Details() {
		switch typed := d.(type) {
		case *errdetails.ErrorInfo:
			info = typed
		case *errdetails.LocalizedMessage:
			lm = typed
		}
	}
	return st.Code(), info, lm
}

func TestPluginBrokerStructuredErrors_Stage2A(t *testing.T) {
	b := NewBroker(BrokerConfig{
		PluginDataDir: t.TempDir(),
	})
	defer b.Close()

	manifest := &Manifest{
		SchemaVersion: 1,
		ID:            "verdor-github",
		DisplayName:   "GitHub",
		Version:       "1.0.0",
		Runtime:       RuntimeConfig{Kind: "builtin"},
		Builtin:       testBuiltinDefaultEnabled(),
		Abilities: AbilitiesConfig{
			Provides: []string{
				pluginsdk.AbilityUISDUI,
				pluginsdk.AbilityCommandSlash,
				pluginsdk.AbilityLinkCard,
			},
			Uses: []string{pluginsdk.AbilityHostSecret},
		},
		Permissions: []string{"secret:github_token"},
		Links: []LinkRuleConfig{
			{ID: "gh-pr", Patterns: []string{"https://github.com/*/*/pull/*"}},
		},
	}
	if err := b.RegisterBuiltin(BuiltinPluginEntry{
		Manifest:    manifest,
		ManifestRaw: []byte(`{"id":"verdor-github","version":"1.0.0"}`),
		Server:      &stubSecretRequiredBuiltin{},
	}); err != nil {
		t.Fatalf("RegisterBuiltin failed: %v", err)
	}

	ctxZh := metadata.NewIncomingContext(context.Background(), metadata.Pairs(contracts.MetadataClientLocale, "zh-CN"))
	ctxEn := metadata.NewIncomingContext(context.Background(), metadata.Pairs(contracts.MetadataClientLocale, "en-US"))

	// 1. PLUGIN_NOT_FOUND
	_, err := b.SetPluginTrust(ctxZh, &corev1.SetPluginTrustRequest{PluginId: "non-existent"})
	code, info, lm := extractPluginStatusDetails(t, err)
	if code != codes.NotFound || info.GetReason() != string(contracts.ReasonPluginNotFound) || lm.GetLocale() != "zh-CN" {
		t.Fatalf("PLUGIN_NOT_FOUND: code=%v info=%+v lm=%+v", code, info, lm)
	}

	// 2. PLUGIN_MANIFEST_HASH_MISMATCH
	_, err = b.SetPluginTrust(ctxEn, &corev1.SetPluginTrustRequest{
		PluginId:     "verdor-github",
		Trusted:      true,
		Enabled:      true,
		ManifestHash: "stale-hash-value",
	})
	code, info, lm = extractPluginStatusDetails(t, err)
	if code != codes.FailedPrecondition || info.GetReason() != string(contracts.ReasonPluginManifestHashMismatch) || info.GetMetadata()["plugin_name"] != "GitHub" || lm.GetLocale() != "en-US" {
		t.Fatalf("PLUGIN_MANIFEST_HASH_MISMATCH: code=%v info=%+v lm=%+v", code, info, lm)
	}

	// 3. PLUGIN_PERMISSION_DENIED (undeclared secret key & missing ui.iframe@v1 ability)
	_, err = b.SetPluginSecrets(ctxZh, &corev1.SetPluginSecretsRequest{
		PluginId:  "verdor-github",
		SetValues: map[string]string{"undeclared_key": "val"},
	})
	code, info, lm = extractPluginStatusDetails(t, err)
	if code != codes.PermissionDenied || info.GetReason() != string(contracts.ReasonPluginPermissionDenied) || info.GetMetadata()["plugin_name"] != "GitHub" || lm.GetLocale() != "zh-CN" {
		t.Fatalf("PLUGIN_PERMISSION_DENIED (secret): code=%v info=%+v lm=%+v", code, info, lm)
	}
	_, err = b.ReadPluginAsset(ctxEn, &corev1.ReadPluginAssetRequest{
		PluginId:  "verdor-github",
		AssetPath: "index.html",
	})
	code, info, lm = extractPluginStatusDetails(t, err)
	if code != codes.PermissionDenied || info.GetReason() != string(contracts.ReasonPluginPermissionDenied) || info.GetMetadata()["plugin_name"] != "GitHub" || info.GetMetadata()["permission"] != pluginsdk.AbilityUIIframe || lm.GetLocale() != "en-US" {
		t.Fatalf("PLUGIN_PERMISSION_DENIED (ability): code=%v info=%+v lm=%+v", code, info, lm)
	}

	// 4. InvokePluginAction / InvokePluginSlashCommand / ResolveLinkCard -> PLUGIN_SECRET_REQUIRED + plugin_name
	actResp, err := b.InvokePluginAction(ctxZh, &corev1.InvokePluginActionRequest{
		PluginId: "verdor-github",
		ActionId: "comment",
	})
	if err != nil || actResp.GetOk() || actResp.GetErrorReason() != string(contracts.ReasonPluginSecretRequired) || actResp.GetErrorMetadata()["plugin_name"] != "GitHub" {
		t.Fatalf("InvokePluginAction secret required: resp=%+v err=%v", actResp, err)
	}

	slashResp, err := b.InvokePluginSlashCommand(ctxZh, &corev1.InvokePluginSlashCommandRequest{
		PluginId: "verdor-github",
		Command:  "pr",
	})
	if err != nil || slashResp.GetOk() || slashResp.GetErrorReason() != string(contracts.ReasonPluginSecretRequired) || slashResp.GetErrorMetadata()["plugin_name"] != "GitHub" {
		t.Fatalf("InvokePluginSlashCommand secret required: resp=%+v err=%v", slashResp, err)
	}

	linkResp, matched, err := b.ResolveLinkCard(ctxZh, &corev1.PreviewLinkRequest{
		Url: "https://github.com/VerdorAI/VerdorDaemon/pull/42",
	})
	if err != nil || !matched || linkResp.GetOk() || linkResp.GetErrorReason() != string(contracts.ReasonPluginSecretRequired) || linkResp.GetErrorMetadata()["plugin_name"] != "GitHub" {
		t.Fatalf("ResolveLinkCard secret required: matched=%v resp=%+v err=%v", matched, linkResp, err)
	}
}
