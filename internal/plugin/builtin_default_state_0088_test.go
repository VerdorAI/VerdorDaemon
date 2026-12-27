package plugin

import (
	"context"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestBuiltinManifestValidationAndAutoHash(t *testing.T) {
	t.Parallel()

	defaultOn := true
	// 1. 非内置通道声明 builtin 块必须被拒绝。
	extManifest := &Manifest{
		SchemaVersion: 1,
		ID:            "third-party-ext",
		Version:       "1.0.0",
		Runtime:       RuntimeConfig{Kind: "assets"},
		Builtin:       &BuiltinManifestConfig{Stage: BuiltinStageBeta, DefaultEnabled: &defaultOn},
	}
	if err := ValidateManifest(extManifest, false); err == nil {
		t.Fatal("expected external manifest with builtin block to fail validation")
	}

	// 2. allowReserved=true 但 runtime.kind != "builtin" 声明 builtin 块必须被拒绝。
	mismatchRuntime := &Manifest{
		SchemaVersion: 1,
		ID:            "verdor-mismatch",
		Version:       "1.0.0",
		Runtime:       RuntimeConfig{Kind: "grpc", Entrypoint: "./bin"},
		Builtin:       &BuiltinManifestConfig{Stage: BuiltinStageStable, DefaultEnabled: &defaultOn},
	}
	if err := ValidateManifest(mismatchRuntime, true); err == nil {
		t.Fatal("expected non-builtin runtime with builtin block to fail validation")
	}

	// 3. 非法 stage 必须被拒绝。
	badStage := &Manifest{
		SchemaVersion: 1,
		ID:            "verdor-bad-stage",
		Version:       "1.0.0",
		Runtime:       RuntimeConfig{Kind: "builtin"},
		Builtin:       &BuiltinManifestConfig{Stage: "alpha"},
	}
	if err := ValidateManifest(badStage, true); err == nil {
		t.Fatal("expected invalid builtin.stage to fail validation")
	}

	// 4. 省略 builtin 或 defaultEnabled 时保守归一化为 stage="stable", defaultEnabled=false。
	minimal := &Manifest{
		SchemaVersion: 1,
		ID:            "verdor-minimal",
		Version:       "1.0.0",
		Runtime:       RuntimeConfig{Kind: "builtin"},
	}
	if err := ValidateManifest(minimal, true); err != nil {
		t.Fatalf("ValidateManifest minimal failed: %v", err)
	}
	if minimal.BuiltinStage() != BuiltinStageStable || minimal.BuiltinDefaultEnabled() {
		t.Fatalf("expected fail-closed defaults stable/false, got stage=%q default=%v", minimal.BuiltinStage(), minimal.BuiltinDefaultEnabled())
	}

	// 5. RegisterBuiltin 无 ManifestRaw 时自动 JSON 序列化回填，确保哈希反映 builtin 变化。
	broker := NewBroker(BrokerConfig{PluginDataDir: t.TempDir()})
	defer func() { _ = broker.Close() }()
	srv := pluginsdk.NewServer(pluginsdk.ServeConfig{PluginID: "verdor-hash-check", Version: "1.0.0"})
	m1 := &Manifest{
		SchemaVersion: 1, ID: "verdor-hash-check", Version: "1.0.0",
		Runtime: RuntimeConfig{Kind: "builtin"}, Builtin: testBuiltinDefaultDisabled(BuiltinStageBeta),
	}
	if err := broker.RegisterBuiltin(BuiltinPluginEntry{Manifest: m1, Server: srv}); err != nil {
		t.Fatalf("RegisterBuiltin v1: %v", err)
	}
	resp1, _ := broker.ListPlugins(context.Background(), &corev1.ListPluginsRequest{IncludeDisabled: true})
	hash1 := resp1.GetPlugins()[0].GetManifestHash()

	m2 := &Manifest{
		SchemaVersion: 1, ID: "verdor-hash-check", Version: "1.0.0",
		Runtime: RuntimeConfig{Kind: "builtin"}, Builtin: testBuiltinDefaultEnabled(),
	}
	if err := broker.RegisterBuiltin(BuiltinPluginEntry{Manifest: m2, Server: srv}); err != nil {
		t.Fatalf("RegisterBuiltin v2: %v", err)
	}
	resp2, _ := broker.ListPlugins(context.Background(), &corev1.ListPluginsRequest{IncludeDisabled: true})
	hash2 := resp2.GetPlugins()[0].GetManifestHash()
	if hash1 == "" || hash2 == "" || hash1 == hash2 {
		t.Fatalf("expected auto-serialized manifest hash to reflect builtin change: hash1=%q hash2=%q", hash1, hash2)
	}
}

func TestBuiltinDefaultStateUpgradePermissionsPreserveAndExplicit(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	dbPath := filepath.Join(t.TempDir(), "state.db")
	store, err := storage.Open(dbPath)
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	// 1. Beta 阶段（defaultEnabled=false）：未操作过 → 禁用态 + DEFAULT；仅调权限(PRESERVE)不锁死启停态。
	var act1, deact1 atomic.Int32
	b1 := NewBroker(BrokerConfig{Store: store, PluginDataDir: t.TempDir()})
	mBeta := &Manifest{
		SchemaVersion: 1,
		ID:            "verdor-evo",
		DisplayName:   "Evo",
		Version:       "0.2.0",
		Runtime:       RuntimeConfig{Kind: "builtin"},
		Builtin:       testBuiltinDefaultDisabled(BuiltinStageBeta),
		Permissions:   []string{"network:api.github.com", "ui:toast", "git:status", "git:worktrees"},
	}
	srv := pluginsdk.NewServer(pluginsdk.ServeConfig{PluginID: mBeta.ID, Version: mBeta.Version})
	if err := b1.RegisterBuiltin(BuiltinPluginEntry{
		Manifest: mBeta,
		Server:   srv,
		OnActivate: func(context.Context, *pluginsdk.HostClient) error {
			act1.Add(1)
			return nil
		},
		OnDeactivate: func(context.Context) error {
			deact1.Add(1)
			return nil
		},
	}); err != nil {
		t.Fatalf("RegisterBuiltin beta: %v", err)
	}
	b1.ActivateEnabledBuiltins(ctx)
	if act1.Load() != 0 {
		t.Fatalf("beta defaultDisabled plugin should not activate, got %d", act1.Load())
	}
	listBeta, err := b1.ListPlugins(ctx, &corev1.ListPluginsRequest{IncludeDisabled: true})
	if err != nil || len(listBeta.GetPlugins()) != 1 {
		t.Fatalf("ListPlugins beta: %+v err=%v", listBeta, err)
	}
	pBeta := listBeta.GetPlugins()[0]
	if pBeta.GetEnabled() || pBeta.GetDefaultEnabled() || pBeta.GetReleaseStage() != BuiltinStageBeta ||
		pBeta.GetEnabledMode() != corev1.PluginEnabledMode_PLUGIN_ENABLED_MODE_DEFAULT {
		t.Fatalf("unexpected beta PluginInfo: %+v", pBeta)
	}

	// 仅在 Beta 默认关闭态取消 ui:toast（非敏感）与 git:worktrees（敏感），调用 PRESERVE 绝不能锁死启停模式。
	savedPerm, err := b1.SetPluginTrust(ctx, &corev1.SetPluginTrustRequest{
		PluginId:           mBeta.ID,
		ManifestHash:       pBeta.GetManifestHash(),
		Trusted:            true,
		Enabled:            false,
		GrantedPermissions: []string{"network:api.github.com", "git:status"},
		EnabledOverrideOp:  corev1.PluginEnabledOverrideOp_PLUGIN_ENABLED_OVERRIDE_OP_PRESERVE,
	})
	if err != nil {
		t.Fatalf("SetPluginTrust PRESERVE: %v", err)
	}
	if savedPerm.GetPlugin().GetEnabled() || savedPerm.GetPlugin().GetEnabledMode() != corev1.PluginEnabledMode_PLUGIN_ENABLED_MODE_DEFAULT {
		t.Fatalf("PRESERVE should keep DEFAULT disabled mode, got %+v", savedPerm.GetPlugin())
	}
	_ = b1.Close()

	// 2. 模拟 Daemon 升级至正式版（stage="stable", defaultEnabled=true），并新增非敏感与敏感权限各一项。
	var act2 atomic.Int32
	b2 := NewBroker(BrokerConfig{Store: store, PluginDataDir: t.TempDir()})
	defer func() { _ = b2.Close() }()
	mStable := &Manifest{
		SchemaVersion: 1,
		ID:            "verdor-evo",
		DisplayName:   "Evo",
		Version:       "1.0.0",
		Runtime:       RuntimeConfig{Kind: "builtin"},
		Builtin:       testBuiltinDefaultEnabled(),
		Permissions:   []string{"network:api.github.com", "network:uploads.github.com", "ui:toast", "git:status", "git:worktrees", "workspace:write"},
	}
	if err := b2.RegisterBuiltin(BuiltinPluginEntry{
		Manifest: mStable,
		Server:   srv,
		OnActivate: func(context.Context, *pluginsdk.HostClient) error {
			act2.Add(1)
			return nil
		},
	}); err != nil {
		t.Fatalf("RegisterBuiltin stable: %v", err)
	}
	b2.ActivateEnabledBuiltins(ctx)
	if act2.Load() != 1 {
		t.Fatalf("expected upgraded defaultEnabled=true builtin to auto-activate once, got %d", act2.Load())
	}
	listStable, _ := b2.ListPlugins(ctx, &corev1.ListPluginsRequest{IncludeDisabled: true})
	pStable := listStable.GetPlugins()[0]
	if !pStable.GetEnabled() || !pStable.GetDefaultEnabled() || pStable.GetReleaseStage() != BuiltinStageStable ||
		pStable.GetEnabledMode() != corev1.PluginEnabledMode_PLUGIN_ENABLED_MODE_DEFAULT {
		t.Fatalf("unexpected upgraded PluginInfo: %+v", pStable)
	}
	// 新增非敏感 network:uploads.github.com 自动授予；历史拒绝的 ui:toast 不恢复；
	// 真正新增敏感权限 workspace:write 触发复核，不因历史拒绝的 git:worktrees 反复触发。
	if !slices.Contains(pStable.GetGrantedPermissions(), "network:uploads.github.com") {
		t.Fatalf("expected new non-sensitive permission auto-granted, got %v", pStable.GetGrantedPermissions())
	}
	if slices.Contains(pStable.GetGrantedPermissions(), "ui:toast") {
		t.Fatalf("denied non-sensitive permission ui:toast must not be restored, got %v", pStable.GetGrantedPermissions())
	}
	if !pStable.GetRequiresPermissionReview() || !slices.Contains(pStable.GetPendingSensitivePermissions(), "workspace:write") {
		t.Fatalf("expected RequiresPermissionReview for new workspace:write, got review=%v pending=%v",
			pStable.GetRequiresPermissionReview(), pStable.GetPendingSensitivePermissions())
	}

	// 用户复核保存（保留原权限拒绝 workspace:write），再次小版本升级到 1.0.1 不应重复触发复核。
	if _, err := b2.SetPluginTrust(ctx, &corev1.SetPluginTrustRequest{
		PluginId:           mStable.ID,
		ManifestHash:       pStable.GetManifestHash(),
		Trusted:            true,
		Enabled:            true,
		GrantedPermissions: pStable.GetGrantedPermissions(),
		EnabledOverrideOp:  corev1.PluginEnabledOverrideOp_PLUGIN_ENABLED_OVERRIDE_OP_PRESERVE,
	}); err != nil {
		t.Fatalf("SetPluginTrust review save: %v", err)
	}
	mPatch := *mStable
	mPatch.Version = "1.0.1"
	if err := b2.RegisterBuiltin(BuiltinPluginEntry{Manifest: &mPatch, Server: srv}); err != nil {
		t.Fatalf("RegisterBuiltin 1.0.1: %v", err)
	}
	listPatch, _ := b2.ListPlugins(ctx, &corev1.ListPluginsRequest{IncludeDisabled: true})
	if listPatch.GetPlugins()[0].GetRequiresPermissionReview() {
		t.Fatalf("previously denied sensitive permissions must not re-trigger review on minor upgrade")
	}

	// 3. 手动显式关闭（SET_EXPLICIT）后，再升级到 1.1.0 绝不能强行重新打开；调用 FOLLOW_DEFAULT 立即切回默认开启。
	offResp, err := b2.SetPluginTrust(ctx, &corev1.SetPluginTrustRequest{
		PluginId:           mStable.ID,
		ManifestHash:       listPatch.GetPlugins()[0].GetManifestHash(),
		Trusted:            true,
		Enabled:            false,
		GrantedPermissions: listPatch.GetPlugins()[0].GetGrantedPermissions(),
		EnabledOverrideOp:  corev1.PluginEnabledOverrideOp_PLUGIN_ENABLED_OVERRIDE_OP_SET_EXPLICIT,
	})
	if err != nil {
		t.Fatalf("SetPluginTrust SET_EXPLICIT off: %v", err)
	}
	if offResp.GetPlugin().GetEnabled() || offResp.GetPlugin().GetEnabledMode() != corev1.PluginEnabledMode_PLUGIN_ENABLED_MODE_EXPLICIT {
		t.Fatalf("expected explicit disabled, got %+v", offResp.GetPlugin())
	}
	mNext := *mStable
	mNext.Version = "1.1.0"
	if err := b2.RegisterBuiltin(BuiltinPluginEntry{Manifest: &mNext, Server: srv}); err != nil {
		t.Fatalf("RegisterBuiltin 1.1.0: %v", err)
	}
	listNext, _ := b2.ListPlugins(ctx, &corev1.ListPluginsRequest{IncludeDisabled: true})
	if listNext.GetPlugins()[0].GetEnabled() || listNext.GetPlugins()[0].GetEnabledMode() != corev1.PluginEnabledMode_PLUGIN_ENABLED_MODE_EXPLICIT {
		t.Fatalf("explicit disabled must survive upgrade, got %+v", listNext.GetPlugins()[0])
	}

	resetResp, err := b2.SetPluginTrust(ctx, &corev1.SetPluginTrustRequest{
		PluginId:          mStable.ID,
		ManifestHash:      listNext.GetPlugins()[0].GetManifestHash(),
		Trusted:           true,
		EnabledOverrideOp: corev1.PluginEnabledOverrideOp_PLUGIN_ENABLED_OVERRIDE_OP_FOLLOW_DEFAULT,
	})
	if err != nil {
		t.Fatalf("SetPluginTrust FOLLOW_DEFAULT: %v", err)
	}
	if !resetResp.GetPlugin().GetEnabled() || resetResp.GetPlugin().GetEnabledMode() != corev1.PluginEnabledMode_PLUGIN_ENABLED_MODE_DEFAULT {
		t.Fatalf("FOLLOW_DEFAULT should restore default enabled state, got %+v", resetResp.GetPlugin())
	}
	if len(resetResp.GetPlugin().GetGrantedPermissions()) == 0 {
		t.Fatalf("FOLLOW_DEFAULT with empty permissions must preserve prior permissions, got empty")
	}
}

func TestBuiltinFollowDefaultGuardsDisabledPluginsAndRuntimeToggle(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	var pluginsEnabled atomic.Bool
	pluginsEnabled.Store(true)
	var actCount, deactCount atomic.Int32

	broker := NewBroker(BrokerConfig{PluginDataDir: t.TempDir()})
	defer func() { _ = broker.Close() }()
	broker.SetMarketplaceSettingsProvider(func(context.Context) contracts.ResolvedMarketplaceSettings {
		s := contracts.ResolveMarketplaceSettings(nil)
		s.PluginsEnabled = pluginsEnabled.Load()
		return s
	})

	m := &Manifest{
		SchemaVersion: 1,
		ID:            "verdor-lifecycle-guard",
		Version:       "1.0.0",
		Runtime:       RuntimeConfig{Kind: "builtin"},
		Builtin:       testBuiltinDefaultEnabled(),
		Permissions:   []string{"project:read"},
	}
	if err := broker.RegisterBuiltin(BuiltinPluginEntry{
		Manifest: m,
		Server:   pluginsdk.NewServer(pluginsdk.ServeConfig{PluginID: m.ID, Version: m.Version}),
		OnActivate: func(context.Context, *pluginsdk.HostClient) error {
			actCount.Add(1)
			return nil
		},
		OnDeactivate: func(context.Context) error {
			deactCount.Add(1)
			return nil
		},
	}); err != nil {
		t.Fatalf("RegisterBuiltin: %v", err)
	}

	// 1. 启动激活 → 运行期关闭总开关触发停用 → 重新打开总开关触发再次激活。
	broker.ActivateEnabledBuiltins(ctx)
	if actCount.Load() != 1 || deactCount.Load() != 0 {
		t.Fatalf("expected 1 activate / 0 deactivate, got %d/%d", actCount.Load(), deactCount.Load())
	}
	pluginsEnabled.Store(false)
	broker.SyncBuiltinLifecycles(ctx)
	if deactCount.Load() != 1 {
		t.Fatalf("expected deactivate on global toggle off, got %d", deactCount.Load())
	}
	pluginsEnabled.Store(true)
	broker.SyncBuiltinLifecycles(ctx)
	if actCount.Load() != 2 {
		t.Fatalf("expected re-activate on global toggle on, got %d", actCount.Load())
	}

	// 2. FOLLOW_DEFAULT 拒绝 trusted=false；撤信后再恢复默认自动回填出厂权限防零权限空壳。
	if _, err := broker.SetPluginTrust(ctx, &corev1.SetPluginTrustRequest{
		PluginId:          m.ID,
		Trusted:           false,
		EnabledOverrideOp: corev1.PluginEnabledOverrideOp_PLUGIN_ENABLED_OVERRIDE_OP_FOLLOW_DEFAULT,
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for FOLLOW_DEFAULT with trusted=false, got %v", err)
	}
	if _, err := broker.SetPluginTrust(ctx, &corev1.SetPluginTrustRequest{
		PluginId:          m.ID,
		Trusted:           false,
		Enabled:           false,
		EnabledOverrideOp: corev1.PluginEnabledOverrideOp_PLUGIN_ENABLED_OVERRIDE_OP_SET_EXPLICIT,
	}); err != nil {
		t.Fatalf("revoke trust: %v", err)
	}
	restored, err := broker.SetPluginTrust(ctx, &corev1.SetPluginTrustRequest{
		PluginId:          m.ID,
		Trusted:           true,
		EnabledOverrideOp: corev1.PluginEnabledOverrideOp_PLUGIN_ENABLED_OVERRIDE_OP_FOLLOW_DEFAULT,
	})
	if err != nil {
		t.Fatalf("restore from untrusted via FOLLOW_DEFAULT: %v", err)
	}
	if !restored.GetPlugin().GetEnabled() || !slices.Contains(restored.GetPlugin().GetGrantedPermissions(), "project:read") {
		t.Fatalf("expected restored default permissions and enabled=true, got %+v", restored.GetPlugin())
	}
}

func TestBuiltinDisabledBySettingsCannotBeBypassedBySetPluginTrust(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	var actCount atomic.Int32
	cfgStub := &stubDisabledPluginsConfigManager{disabledIDs: []string{"verdor-cfg-blocked"}}
	broker := NewBroker(BrokerConfig{
		ConfigManager: cfgStub,
		PluginDataDir: t.TempDir(),
	})
	defer func() { _ = broker.Close() }()

	m := &Manifest{
		SchemaVersion: 1,
		ID:            "verdor-cfg-blocked",
		Version:       "1.0.0",
		Runtime:       RuntimeConfig{Kind: "builtin"},
		Builtin:       testBuiltinDefaultEnabled(),
		Permissions:   []string{"project:read"},
	}
	if err := broker.RegisterBuiltin(BuiltinPluginEntry{
		Manifest: m,
		Server:   pluginsdk.NewServer(pluginsdk.ServeConfig{PluginID: m.ID, Version: m.Version}),
		OnActivate: func(context.Context, *pluginsdk.HostClient) error {
			actCount.Add(1)
			return nil
		},
	}); err != nil {
		t.Fatalf("RegisterBuiltin: %v", err)
	}

	resp, err := broker.SetPluginTrust(ctx, &corev1.SetPluginTrustRequest{
		PluginId:           m.ID,
		Trusted:            true,
		Enabled:            true,
		GrantedPermissions: []string{"project:read"},
		EnabledOverrideOp:  corev1.PluginEnabledOverrideOp_PLUGIN_ENABLED_OVERRIDE_OP_SET_EXPLICIT,
	})
	if err != nil {
		t.Fatalf("SetPluginTrust: %v", err)
	}
	if resp.GetPlugin().GetEnabled() || actCount.Load() != 0 {
		t.Fatalf("disabled_plugins must block activation and report enabled=false, got enabled=%v act=%d",
			resp.GetPlugin().GetEnabled(), actCount.Load())
	}
}

type stubDisabledPluginsConfigManager struct {
	contracts.ConfigManager
	disabledIDs []string
}

func (s *stubDisabledPluginsConfigManager) Settings(context.Context) (*contracts.SettingsConfig, error) {
	return &contracts.SettingsConfig{
		Plugins: &contracts.PluginsConfig{
			DisabledPlugins: append([]string(nil), s.disabledIDs...),
		},
	}, nil
}

func (s *stubDisabledPluginsConfigManager) Paths() contracts.Paths {
	return contracts.Paths{}
}
