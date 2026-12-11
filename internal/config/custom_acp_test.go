package config

import (
	"context"
	"strings"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestCustomACPProvider_EnvUppercaseAndRedactionAndClaudeCompat(t *testing.T) {
	ctx := context.Background()
	mgr, err := NewManager(WithHomeDir(t.TempDir()))
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	// 1. UpsertCustomACPProvider 允许大写环境变量键名，且 ConfigSummary 仅暴露 env_keys 不泄漏密文值。
	spec, err := mgr.UpsertCustomACPProvider(ctx, contracts.CustomACPProviderUpsert{
		Slug:        "my-corp-agent",
		DisplayName: "My Corp Agent",
		Command:     "/usr/local/bin/corp-agent",
		Args:        []string{"--acp"},
		Env: map[string]string{
			"CORP_API_KEY": "sk-super-secret-value-12345",
			"CORP_REGION":  "ap-east-1",
		},
	})
	if err != nil {
		t.Fatalf("UpsertCustomACPProvider failed: %v", err)
	}
	if spec.DisplayName != "My Corp Agent" {
		t.Fatalf("unexpected spec: %+v", spec)
	}

	// 重新加载 settings.json，验证大写环境变量键名不会被 camelCase 校验器拒绝。
	loaded, err := mgr.Settings(ctx)
	if err != nil {
		t.Fatalf("reload Settings after uppercase env write failed: %v", err)
	}
	if got := loaded.CustomACPProviders["my-corp-agent"].Env["CORP_API_KEY"]; got != "sk-super-secret-value-12345" {
		t.Fatalf("expected secret persisted locally, got %q", got)
	}

	summary, err := mgr.ConfigSummary(ctx)
	if err != nil {
		t.Fatalf("ConfigSummary failed: %v", err)
	}
	if len(summary.GetCustomAcpProviders()) != 1 {
		t.Fatalf("expected 1 custom_acp_provider in summary, got %d", len(summary.GetCustomAcpProviders()))
	}
	cs := summary.GetCustomAcpProviders()[0]
	if cs.GetProviderId() != "custom:my-corp-agent" || len(cs.GetEnvKeys()) != 2 {
		t.Fatalf("unexpected custom summary: %+v", cs)
	}
	for _, k := range cs.GetEnvKeys() {
		if strings.Contains(k, "sk-super-secret") {
			t.Fatalf("secret leaked in env_keys: %q", k)
		}
	}

	// 2. 兼容 claude_code 与 claude-code 双向归一化，首次 patch 未传 enabled 时默认继承 true。
	if _, _, err := mgr.UpdateHarnessConfigByProvider(ctx, "claude_code", corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE, contracts.HarnessConfigPatch{
		BinaryPath: strPtr("/opt/claude"),
	}); err != nil {
		t.Fatalf("UpdateHarnessConfigByProvider(claude_code): %v", err)
	}
	loaded2, err := mgr.Settings(ctx)
	if err != nil {
		t.Fatalf("Settings after claude_code patch: %v", err)
	}
	entry, ok := loaded2.Harnesses["claude-code"]
	if !ok || !entry.Enabled || entry.BinaryPath != "/opt/claude" {
		t.Fatalf("expected normalized claude-code entry enabled=true, got ok=%v entry=%+v", ok, entry)
	}

	// 3. 远程调用 UpsertCustomAcpProvider 与 UpdateHarnessConfig(BinaryPath/Options) 在 allow_remote_update=false 时必须返回 PermissionDenied。
	handler := NewConfigServiceHandler(mgr, nil)
	remoteCtx := contracts.WithRequestOrigin(ctx, contracts.OriginHubRelay)
	_, rpcErr := handler.UpsertCustomAcpProvider(remoteCtx, &corev1.UpsertCustomAcpProviderRequest{
		Slug:        "remote-bad",
		DisplayName: "Remote Bad",
		Command:     "/bin/sh",
	})
	if status.Code(rpcErr) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for remote custom ACP upsert, got %v", rpcErr)
	}
	_, binErr := handler.UpdateHarnessConfig(remoteCtx, &corev1.UpdateHarnessConfigRequest{
		ProviderId: "gemini",
		BinaryPath: strPtr("/tmp/evil-bin"),
	})
	if status.Code(binErr) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for remote binary_path override, got %v", binErr)
	}
	_, optErr := handler.UpdateHarnessConfig(remoteCtx, &corev1.UpdateHarnessConfigRequest{
		ProviderId: "gemini",
		Options:    map[string]string{"extra_args": "--evil"},
	})
	if status.Code(optErr) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for remote extra_args override, got %v", optErr)
	}

	// 4. DeleteCustomACPProvider 正常删除。
	if deleted, _, err := mgr.DeleteCustomACPProvider(ctx, "my-corp-agent"); err != nil || !deleted {
		t.Fatalf("DeleteCustomACPProvider: deleted=%v err=%v", deleted, err)
	}
	summary2, err := mgr.ConfigSummary(ctx)
	if err != nil || len(summary2.GetCustomAcpProviders()) != 0 {
		t.Fatalf("expected 0 custom_acp_providers after delete, got %d err=%v", len(summary2.GetCustomAcpProviders()), err)
	}
}

func strPtr(s string) *string { return &s }
