package plugin

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type stubActivationResolver struct {
	scope   InvocationScope
	targets []ActivationMountTarget
}

func (s *stubActivationResolver) ResolveActivationTargets(_ context.Context, _, _ string, _ []string, _ bool) (InvocationScope, []ActivationMountTarget, error) {
	return s.scope, s.targets, nil
}

type funcActivationEvaluator struct {
	calls atomic.Int32
	fn    func(ctx context.Context, req *pluginv1.EvaluateActivationRequest) (*pluginv1.EvaluateActivationResponse, error)
}

func (f *funcActivationEvaluator) EvaluateActivation(ctx context.Context, _ *pluginsdk.HostClient, req *pluginv1.EvaluateActivationRequest) (*pluginv1.EvaluateActivationResponse, error) {
	f.calls.Add(1)
	return f.fn(ctx, req)
}

func TestIsSettingJSONConfiguredSemanticsAndFileProberBudget(t *testing.T) {
	falseCases := []string{"", " ", "null", `""`, `"   "`, "false", "[]", "{}", "not-json"}
	for _, raw := range falseCases {
		if isSettingJSONConfigured(raw) {
			t.Fatalf("isSettingJSONConfigured(%q) = true, want false", raw)
		}
	}
	trueCases := []string{`"ghe.corp"`, "true", "0", "42", `["x"]`, `{"k":1}`}
	for _, raw := range trueCases {
		if !isSettingJSONConfigured(raw) {
			t.Fatalf("isSettingJSONConfigured(%q) = false, want true", raw)
		}
	}

	// 验证 activationFileProber 共享 64 次 Stat 预算硬上限（跨多路径查询绝不越界）。
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "target.txt"), []byte("ok"), 0o600); err != nil {
		t.Fatal(err)
	}
	prober := newActivationFileProber([]ActivationMountTarget{{MountID: "m1", PhysicalRoot: root}}, 3)
	defer prober.Close()

	// 前 3 次耗尽预算，第 4 次即使真实文件存在也必须短路返回 false。
	for i := range 3 {
		if prober.existsInRoot(0, fmt.Sprintf("missing-%d.txt", i)) {
			t.Fatalf("unexpected hit for missing file")
		}
	}
	if prober.existsInRoot(0, "target.txt") {
		t.Fatalf("expected Stat budget exhaustion to return false")
	}
}

type stubActivationGHCLIProvider struct {
	available *bool
}

func (s *stubActivationGHCLIProvider) Resolve(_ context.Context, _ string) GHCLIAuthSnapshot {
	if s.available != nil && *s.available {
		return GHCLIAuthSnapshot{Available: true, Token: "gho_cli_token", Login: "octocat", Host: "github.com"}
	}
	return GHCLIAuthSnapshot{}
}

func (s *stubActivationGHCLIProvider) Invalidate() {}

func TestStaticActivationAnyOfFilesSettingsSecretsAndGHCLI(t *testing.T) {
	ctx := context.Background()
	wsA := t.TempDir()
	wsB := t.TempDir()
	if err := os.WriteFile(filepath.Join(wsA, "go.mod"), []byte("module a\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wsB, "package.json"), []byte("{}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wsB, "tsconfig.json"), []byte("{}\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	resolver := &stubActivationResolver{
		scope: InvocationScope{ProjectID: "proj-42", BoundSessionID: "sess-1"},
		targets: []ActivationMountTarget{
			{MountID: "m-a", PhysicalRoot: wsA, IsGitRepo: true, GitHostKind: "local"},
			{MountID: "m-b", PhysicalRoot: wsB, IsGitRepo: false},
		},
	}
	notices := &spyNoticePublisher{}
	ghAuthAvailable := false
	broker := NewBroker(BrokerConfig{
		PluginDataDir: t.TempDir(),
		SocketDir:     t.TempDir(),
		Notices:       notices,
		GHCLIAuth:     &stubActivationGHCLIProvider{available: &ghAuthAvailable},
		Domains:       HostDomainProviders{ActivationResolver: resolver},
	})
	defer broker.Close()

	// 注册三分支 anyOf（类 verdor-github）+ 文件规则 + secret 规则内置插件。
	ghManifest := &Manifest{
		SchemaVersion: 1,
		ID:            "verdor-github",
		DisplayName:   "GitHub",
		Runtime:       RuntimeConfig{Kind: "builtin"},
		Builtin:       testBuiltinDefaultEnabled(),
		Abilities:     AbilitiesConfig{Provides: []string{pluginsdk.AbilityUIRightSide}, Uses: []string{pluginsdk.AbilityHostUiEffect}},
		Permissions:   []string{"storage:own", "secret:github_token"},
		RightSide: &RightSideConfig{
			Register: true,
			Activation: &SurfaceActivationConfig{
				Contexts: []string{"session", "welcome"},
				AnyOf: []ActivationConditionClause{
					{GitHostKinds: []string{"github"}},
					{RequiresGitRepo: true, RequiredSettings: []string{"github_host"}},
					{RequiredSettings: []string{"default_repo:{project_id}"}},
				},
				InactiveHint: "选择 GitHub 仓库后可用",
			},
		},
	}
	fileManifest := &Manifest{
		SchemaVersion: 1,
		ID:            "verdor-ts-check",
		DisplayName:   "TS Check",
		Runtime:       RuntimeConfig{Kind: "builtin"},
		Builtin:       testBuiltinDefaultEnabled(),
		Abilities:     AbilitiesConfig{Provides: []string{pluginsdk.AbilityUIRightSide}, Uses: []string{pluginsdk.AbilityHostUiEffect}},
		Permissions:   []string{"secret:api_key"},
		RightSide: &RightSideConfig{
			Register: true,
			Activation: &SurfaceActivationConfig{
				Contexts:          []string{"session", "welcome"},
				AllWorkspaceFiles: []string{"package.json", "tsconfig.json"},
				RequiredSecrets:   []string{"api_key"},
			},
		},
	}
	if err := broker.RegisterBuiltin(BuiltinPluginEntry{Manifest: ghManifest, Server: pluginsdk.NewServer(pluginsdk.ServeConfig{PluginID: ghManifest.ID})}); err != nil {
		t.Fatal(err)
	}
	if err := broker.RegisterBuiltin(BuiltinPluginEntry{Manifest: fileManifest, Server: pluginsdk.NewServer(pluginsdk.ServeConfig{PluginID: fileManifest.ID})}); err != nil {
		t.Fatal(err)
	}

	eval := func(ctxKind, sessID string, archived bool) map[string]*corev1.PluginActivationResult {
		t.Helper()
		resp, err := broker.EvaluatePluginActivations(ctx, &corev1.EvaluatePluginActivationsRequest{
			PluginIds: []string{"verdor-github", "verdor-ts-check"},
			Context: &corev1.PluginActivationContext{
				Surface:           "right_side",
				ContextKind:       ctxKind,
				SessionId:         sessID,
				IsArchivedSession: archived,
			},
		})
		if err != nil {
			t.Fatalf("EvaluatePluginActivations: %v", err)
		}
		out := make(map[string]*corev1.PluginActivationResult, len(resp.GetResults()))
		for _, r := range resp.GetResults() {
			out[r.GetPluginId()] = r
		}
		return out
	}

	// 初始：local git 仓库且无 github_host / default_repo -> verdor-github 未激活；verdor-ts-check 缺少 api_key -> secret_required。
	res := eval("session", "sess-1", false)
	if res["verdor-github"].GetActive() {
		t.Fatalf("verdor-github should be inactive initially, got %+v", res["verdor-github"])
	}
	if res["verdor-ts-check"].GetActive() || res["verdor-ts-check"].GetReasonCode() != "secret_required" {
		t.Fatalf("verdor-ts-check expected secret_required, got %+v", res["verdor-ts-check"])
	}

	// 写入 api_key 凭据 -> 触发 RefreshActivation 通知且 verdor-ts-check 变为 active（wsB 同时命中 package.json 与 tsconfig.json）。
	if _, err := broker.SetPluginSecrets(ctx, &corev1.SetPluginSecretsRequest{
		PluginId:  "verdor-ts-check",
		SetValues: map[string]string{"api_key": "sk-test-secret"},
	}); err != nil {
		t.Fatalf("SetPluginSecrets: %v", err)
	}
	res = eval("session", "sess-1", false)
	if !res["verdor-ts-check"].GetActive() {
		t.Fatalf("verdor-ts-check should be active after setting secret, got %+v", res["verdor-ts-check"])
	}

	// 写入 default_repo:proj-42 -> 会话态命中分支 3，但欢迎草稿态（ProjectID=""）不命中！
	ghDataDir := filepath.Join(broker.cfg.PluginDataDir, "verdor-github")
	ghAuth := &PluginSessionAuth{
		PluginID:           "verdor-github",
		DataDir:            ghDataDir,
		Manifest:           ghManifest,
		GrantedPermissions: []string{"storage:own"},
	}
	ghManifest.Abilities.Uses = []string{pluginsdk.AbilityHostStorage}
	if _, err := broker.callback.SetSettingForAuth(ctx, ghAuth, &pluginv1.SetSettingRequest{
		Key:       "default_repo:proj-42",
		ValueJson: `"org/repo"`,
	}); err != nil {
		t.Fatalf("SetSettingForAuth(default_repo): %v", err)
	}
	if !eval("session", "sess-1", false)["verdor-github"].GetActive() {
		t.Fatalf("verdor-github should activate via default_repo:{project_id} in session")
	}
	resolver.scope = InvocationScope{IsDraftScope: true}
	if eval("welcome", "", false)["verdor-github"].GetActive() {
		t.Fatalf("default_repo:{project_id} must NOT activate when ProjectID is empty in welcome draft scope")
	}

	// 写入 github_host（GHE）-> 欢迎草稿态命中分支 2（local git + github_host），删除后回到 inactive 并广播 RefreshActivation。
	if _, err := broker.callback.SetSettingForAuth(ctx, ghAuth, &pluginv1.SetSettingRequest{
		Key:       "github_host",
		ValueJson: `"ghe.internal"`,
	}); err != nil {
		t.Fatalf("SetSettingForAuth(github_host): %v", err)
	}
	if !eval("welcome", "", false)["verdor-github"].GetActive() {
		t.Fatalf("verdor-github should activate via local git + github_host")
	}
	if _, err := broker.callback.DeleteSettingForAuth(ctx, ghAuth, &pluginv1.DeleteSettingRequest{Key: "github_host"}); err != nil {
		t.Fatalf("DeleteSettingForAuth: %v", err)
	}
	if eval("welcome", "", false)["verdor-github"].GetActive() {
		t.Fatalf("verdor-github should become inactive after deleting github_host")
	}

	// 验证 SetPluginSecrets 与 SetSetting/DeleteSetting 均广播了 RefreshActivation=true。
	notices.mu.Lock()
	refreshCount := 0
	for _, eff := range notices.effects {
		if eff.GetRefreshActivation() {
			refreshCount++
		}
	}
	notices.mu.Unlock()
	if refreshCount < 3 {
		t.Fatalf("expected >= 3 RefreshActivation notices, got %d", refreshCount)
	}

	// 验证 GH CLI 认证回落对 verdor-github 的 requiredSecrets 生效。
	if broker.callback.hasPluginSecretForActivation(ctx, "verdor-github", ghDataDir, "github_token") {
		t.Fatalf("expected false when neither secrets.json nor gh cli has token")
	}
	ghAuthAvailable = true
	if !broker.callback.hasPluginSecretForActivation(ctx, "verdor-github", ghDataDir, "github_token") {
		t.Fatalf("expected true when gh cli auth is available for verdor-github")
	}
}

func TestDynamicActivationShortCircuitCacheTTLClampFailOpenAndSanitize(t *testing.T) {
	ctx := context.Background()
	notices := &spyNoticePublisher{}
	resolver := &stubActivationResolver{
		scope:   InvocationScope{ProjectID: "proj-dyn", BoundSessionID: "sess-dyn"},
		targets: nil, // 初始无工作区，触发静态短路
	}
	broker := NewBroker(BrokerConfig{
		PluginDataDir: t.TempDir(),
		SocketDir:     t.TempDir(),
		Notices:       notices,
		Domains:       HostDomainProviders{ActivationResolver: resolver},
	})
	defer broker.Close()

	dynMode := "custom_inactive"
	evalStub := &funcActivationEvaluator{
		fn: func(callCtx context.Context, _ *pluginv1.EvaluateActivationRequest) (*pluginv1.EvaluateActivationResponse, error) {
			switch dynMode {
			case "custom_inactive":
				// 携带疑似令牌 + 超过 120 字符文案 + 越界 TTL(999999ms)，验证脱敏、截断与 TTL 钳位。
				longMsg := "token ghp_1234567890abcdef1234567890abcdef1234 " + strings.Repeat("说明", 80)
				return &pluginv1.EvaluateActivationResponse{
					Active:         false,
					ReasonCode:     "remote_disabled",
					ReasonMessage:  longMsg,
					InactiveAction: "open_settings",
					TtlMs:          999_999,
				}, nil
			case "unimplemented":
				return nil, status.Error(codes.Unimplemented, "not implemented")
			case "slow":
				select {
				case <-callCtx.Done():
					return nil, callCtx.Err()
				case <-time.After(3 * time.Second):
					return &pluginv1.EvaluateActivationResponse{Active: false}, nil
				}
			default:
				return &pluginv1.EvaluateActivationResponse{Active: true, TtlMs: 100}, nil
			}
		},
	}

	dynManifest := &Manifest{
		SchemaVersion: 1,
		ID:            "verdor-dyn",
		DisplayName:   "Dyn",
		Runtime:       RuntimeConfig{Kind: "builtin"},
		Builtin:       testBuiltinDefaultEnabled(),
		Abilities:     AbilitiesConfig{Provides: []string{pluginsdk.AbilityUIRightSide}, Uses: []string{pluginsdk.AbilityHostUiEffect}},
		RightSide: &RightSideConfig{
			Register: true,
			Activation: &SurfaceActivationConfig{
				Contexts:          []string{"session"},
				RequiresWorkspace: true,
				DynamicCheck:      true,
			},
		},
	}
	if err := broker.RegisterBuiltin(BuiltinPluginEntry{
		Manifest: dynManifest,
		Server:   pluginsdk.NewServer(pluginsdk.ServeConfig{PluginID: dynManifest.ID, Activation: evalStub}),
	}); err != nil {
		t.Fatal(err)
	}

	req := &corev1.EvaluatePluginActivationsRequest{
		PluginIds: []string{"verdor-dyn"},
		Context:   &corev1.PluginActivationContext{Surface: "right_side", ContextKind: "session", SessionId: "sess-dyn"},
	}

	// 1. 静态门禁未通过（无工作区）-> 立即短路返回 workspace_required，零动态调用。
	r1, err := broker.EvaluatePluginActivations(ctx, req)
	if err != nil || r1.GetResults()[0].GetActive() || r1.GetResults()[0].GetReasonCode() != "workspace_required" {
		t.Fatalf("static short-circuit mismatch: %+v err=%v", r1, err)
	}
	if evalStub.calls.Load() != 0 {
		t.Fatalf("dynamic evaluator must NOT be invoked when static gate fails, calls=%d", evalStub.calls.Load())
	}

	// 2. 注入工作区后动态调用 -> 命中脱敏、120 Rune 截断、TTL 钳位 300s，且第二次命中指纹缓存不再调用。
	resolver.targets = []ActivationMountTarget{{MountID: "m1", PhysicalRoot: t.TempDir()}}
	r2, err := broker.EvaluatePluginActivations(ctx, req)
	if err != nil || len(r2.GetResults()) != 1 {
		t.Fatalf("dynamic eval failed: %+v err=%v", r2, err)
	}
	item := r2.GetResults()[0]
	if item.GetActive() || item.GetTtlMs() != activationMaxTTLMs {
		t.Fatalf("expected inactive + clamped 300000ms TTL, got %+v", item)
	}
	if strings.Contains(item.GetReasonMessage(), "ghp_1234567890") {
		t.Fatalf("secret leaked in reason_message: %q", item.GetReasonMessage())
	}
	if utf8.RuneCountInString(item.GetReasonMessage()) > 120 {
		t.Fatalf("reason_message exceeded 120 runes: %d", utf8.RuneCountInString(item.GetReasonMessage()))
	}
	_, _ = broker.EvaluatePluginActivations(ctx, req)
	if evalStub.calls.Load() != 1 {
		t.Fatalf("expected fingerprint cache hit (calls=1), got %d", evalStub.calls.Load())
	}

	// 3. EmitUiEffect(RefreshActivation=true) 清除缓存并广播通知；切至 Unimplemented -> Fail-Open 降级（且不缓存）。
	_, err = broker.callback.EmitUiEffectForAuth(ctx, &PluginSessionAuth{PluginID: "verdor-dyn", Manifest: dynManifest}, &pluginv1.EmitUiEffectRequest{
		RefreshActivation: true,
	})
	if err != nil {
		t.Fatalf("EmitUiEffectForAuth: %v", err)
	}
	dynMode = "unimplemented"
	r3, err := broker.EvaluatePluginActivations(ctx, req)
	if err != nil || !r3.GetResults()[0].GetActive() || !r3.GetResults()[0].GetDegraded() {
		t.Fatalf("expected fail-open Active=true, Degraded=true on Unimplemented, got %+v err=%v", r3, err)
	}

	// 4. 失败降级不写缓存：切回正常返回 100ms TTL -> 钳位到最小 5000ms。
	dynMode = "ok_small_ttl"
	r4, err := broker.EvaluatePluginActivations(ctx, req)
	if err != nil || !r4.GetResults()[0].GetActive() || r4.GetResults()[0].GetDegraded() || r4.GetResults()[0].GetTtlMs() != activationMinTTLMs {
		t.Fatalf("expected Active=true, Degraded=false, clamped 5000ms TTL, got %+v err=%v", r4, err)
	}
	_ = json.Valid(nil)
}
