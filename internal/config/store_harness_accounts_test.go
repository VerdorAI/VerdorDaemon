package config

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestHarnessAccountsCRUDAndPiModelsCopy(t *testing.T) {
	ctx := context.Background()
	mgr := newTestManager(t)
	handler := NewConfigServiceHandler(mgr, nil)

	// 1. 默认列表隐式包含宿主机 default 账号。
	listResp, err := handler.ListHarnessAccounts(ctx, &corev1.ListHarnessAccountsRequest{
		ProviderId: "antigravity",
	})
	if err != nil {
		t.Fatalf("ListHarnessAccounts failed: %v", err)
	}
	if listResp.GetDefaultAccountId() != contracts.DefaultHarnessAccountID {
		t.Fatalf("expected default_account_id=%q, got %q", contracts.DefaultHarnessAccountID, listResp.GetDefaultAccountId())
	}
	if len(listResp.GetAccounts()) != 1 || listResp.GetAccounts()[0].GetAccountId() != contracts.DefaultHarnessAccountID {
		t.Fatalf("expected implicit default account, got %+v", listResp.GetAccounts())
	}

	// 2. 创建 env_profile 账号（校验拒绝 !command 注入）。
	if _, err := handler.CreateHarnessAccount(ctx, &corev1.CreateHarnessAccountRequest{
		ProviderId: "codex",
		Label:      "坏凭据",
		Kind:       corev1.HarnessAccountKind_HARNESS_ACCOUNT_KIND_ENV_PROFILE,
		Env:        map[string]string{"OPENAI_API_KEY": "!cat /etc/passwd"},
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for !command env value, got %v", err)
	}

	createdWork, err := handler.CreateHarnessAccount(ctx, &corev1.CreateHarnessAccountRequest{
		ProviderId:   "codex",
		Label:        "工作账号",
		Kind:         corev1.HarnessAccountKind_HARNESS_ACCOUNT_KIND_ENV_PROFILE,
		Env:          map[string]string{"OPENAI_API_KEY": "sk-test-secret-123"},
		SetAsDefault: true,
	})
	if err != nil {
		t.Fatalf("CreateHarnessAccount failed: %v", err)
	}
	workID := createdWork.GetAccount().GetAccountId()
	if !strings.HasPrefix(workID, "acct_") || !createdWork.GetAccount().GetIsDefault() {
		t.Fatalf("unexpected created account: %+v", createdWork.GetAccount())
	}
	if len(createdWork.GetAccount().GetEnvKeys()) != 1 || createdWork.GetAccount().GetEnvKeys()[0] != "OPENAI_API_KEY" {
		t.Fatalf("expected sanitized env_keys=[OPENAI_API_KEY], got %v", createdWork.GetAccount().GetEnvKeys())
	}

	// 验证隔离目录权限 0700 与 auth.json 权限 0600，且 env 密钥写入 auth.json 而非 settings.json。
	workDir, err := HarnessAccountDir(mgr.Paths().StateDir, "codex", workID)
	if err != nil {
		t.Fatalf("HarnessAccountDir failed: %v", err)
	}
	if runtime.GOOS != "windows" {
		if fi, statErr := os.Stat(workDir); statErr != nil || fi.Mode().Perm() != 0o700 {
			t.Fatalf("expected 0700 account dir, err=%v mode=%v", statErr, fi)
		}
		if fi, statErr := os.Stat(mgr.Paths().AuthFile); statErr != nil || fi.Mode().Perm() != 0o600 {
			t.Fatalf("expected 0600 auth.json, err=%v mode=%v", statErr, fi)
		}
	}
	settingsRaw, err := os.ReadFile(mgr.Paths().SettingsFile)
	if err != nil {
		t.Fatalf("read settings.json failed: %v", err)
	}
	if strings.Contains(string(settingsRaw), "sk-test-secret-123") {
		t.Fatalf("secret leaked into settings.json")
	}

	// 3. 验证 Pi copy_models_template 仅拷贝 models.json，绝不拷贝宿主机 auth.json。
	hostPiDir := filepath.Join(mgr.Paths().HomeDir, ".pi", "agent")
	if err := os.MkdirAll(hostPiDir, 0o700); err != nil {
		t.Fatalf("mkdir host pi dir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(hostPiDir, "models.json"), []byte(`{"models":["m1"]}`), 0o600); err != nil {
		t.Fatalf("write host models.json: %v", err)
	}
	if err := os.WriteFile(filepath.Join(hostPiDir, "auth.json"), []byte(`{"token":"host-secret"}`), 0o600); err != nil {
		t.Fatalf("write host auth.json: %v", err)
	}
	createdPi, err := handler.CreateHarnessAccount(ctx, &corev1.CreateHarnessAccountRequest{
		ProviderId:         "pi",
		Label:              "团队模型",
		Kind:               corev1.HarnessAccountKind_HARNESS_ACCOUNT_KIND_MANAGED_ISOLATED,
		CopyModelsTemplate: true,
	})
	if err != nil {
		t.Fatalf("create pi account failed: %v", err)
	}
	piTeamDir, _ := HarnessAccountDir(mgr.Paths().StateDir, "pi", createdPi.GetAccount().GetAccountId())
	if _, err := os.Stat(filepath.Join(piTeamDir, "models.json")); err != nil {
		t.Fatalf("expected models.json to be copied to pi isolated dir: %v", err)
	}
	if _, err := os.Stat(filepath.Join(piTeamDir, "auth.json")); !os.IsNotExist(err) {
		t.Fatalf("host pi auth.json MUST NOT be copied into isolated account dir")
	}
}

func TestDeleteHarnessAccountGuardsAndSymlinkSafeRemoval(t *testing.T) {
	ctx := context.Background()
	mgr := newTestManager(t)
	handler := NewConfigServiceHandler(mgr, nil)

	// macOS 下 antigravity（agy）共享系统默认 Keychain，诚实拒绝创建非默认隔离账号；其他平台支持原生目录隔离。
	if runtime.GOOS == "darwin" {
		if _, err := handler.CreateHarnessAccount(ctx, &corev1.CreateHarnessAccountRequest{
			ProviderId: "antigravity",
			Label:      "副号",
			Kind:       corev1.HarnessAccountKind_HARNESS_ACCOUNT_KIND_MANAGED_ISOLATED,
		}); status.Code(err) != codes.Unimplemented {
			t.Fatalf("expected Unimplemented for antigravity managed account on darwin, got %v", err)
		}
	}

	created, err := handler.CreateHarnessAccount(ctx, &corev1.CreateHarnessAccountRequest{
		ProviderId:   "codex",
		Label:        "工作号",
		Kind:         corev1.HarnessAccountKind_HARNESS_ACCOUNT_KIND_MANAGED_ISOLATED,
		SetAsDefault: true,
	})
	if err != nil {
		t.Fatalf("create work account: %v", err)
	}
	workID := created.GetAccount().GetAccountId()

	// 活跃回合存在时拒绝删除。
	activeTurns := 1
	handler.SetActiveAccountTurnChecker(func(_ context.Context, _, _ string) (int, error) {
		return activeTurns, nil
	})
	if _, err := handler.DeleteHarnessAccount(ctx, &corev1.DeleteHarnessAccountRequest{
		ProviderId: "codex",
		AccountId:  workID,
	}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition when active turn exists, got %v", err)
	}

	// 无活跃回合但存在历史会话且未确认时拒绝删除。
	activeTurns = 0
	handler.SetAccountHistorySessionCounter(func(_ context.Context, _, _ string) (uint32, error) {
		return 3, nil
	})
	if _, err := handler.DeleteHarnessAccount(ctx, &corev1.DeleteHarnessAccountRequest{
		ProviderId: "codex",
		AccountId:  workID,
	}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition when history sessions unacknowledged, got %v", err)
	}

	// 在隔离目录内放入指向外部文件的符号链接，验证删除账号目录时不会跟随删除外部宿主机文件。
	outsideFile := filepath.Join(t.TempDir(), "host-victim.txt")
	if err := os.WriteFile(outsideFile, []byte("keep-me"), 0o600); err != nil {
		t.Fatalf("write outside file: %v", err)
	}
	workDir, _ := HarnessAccountDir(mgr.Paths().StateDir, "codex", workID)
	if runtime.GOOS != "windows" {
		if err := os.Symlink(outsideFile, filepath.Join(workDir, "escape-link")); err != nil {
			t.Fatalf("create symlink: %v", err)
		}
	}

	// 确认历史会话后删除成功，默认账号自动回退到 default，且外部文件完好无损。
	delResp, err := handler.DeleteHarnessAccount(ctx, &corev1.DeleteHarnessAccountRequest{
		ProviderId:                 "codex",
		AccountId:                  workID,
		AcknowledgeHistorySessions: true,
	})
	if err != nil {
		t.Fatalf("DeleteHarnessAccount with ack failed: %v", err)
	}
	if !delResp.GetDeleted() || delResp.GetFallbackDefaultAccountId() != contracts.DefaultHarnessAccountID || delResp.GetAffectedHistorySessionCount() != 3 {
		t.Fatalf("unexpected delete response: %+v", delResp)
	}
	if _, err := os.Stat(workDir); !os.IsNotExist(err) {
		t.Fatalf("expected workDir removed, stat err=%v", err)
	}
	if data, err := os.ReadFile(outsideFile); err != nil || string(data) != "keep-me" {
		t.Fatalf("symlink target outside account dir was damaged: err=%v data=%q", err, string(data))
	}
}

func TestMigrateManagedHarnessConfigToSystem(t *testing.T) {
	ctx := context.Background()
	mgr := newTestManager(t)
	managedDir := filepath.Join(mgr.Paths().DaemonDir, "harnesses", "codex")

	// 预置托管来源配置 + 引擎专属参数 + 隔离模式 + 多账号。
	enabled := true
	binPath := filepath.Join(managedDir, "bin", "codex")
	isoMode := "verdor_managed"
	if _, _, err := mgr.UpdateHarnessConfigByProvider(ctx, "codex", corev1.HarnessKind_HARNESS_KIND_CODEX, contracts.HarnessConfigPatch{
		Enabled:       &enabled,
		BinaryPath:    &binPath,
		IsolationMode: &isoMode,
		Options: map[string]string{
			"prefer_source": "managed",
			"launch_mode":   "npx",
			"thought_level": "high",
			"add_dir":       "/tmp/shared",
		},
	}); err != nil {
		t.Fatalf("seed harness config failed: %v", err)
	}
	createdWork, _, _, err := mgr.CreateHarnessAccount(ctx, contracts.CreateHarnessAccountSpec{
		ProviderID:   "codex",
		Label:        "工作号",
		Kind:         contracts.HarnessAccountKindManagedIsolated,
		SetAsDefault: true,
	})
	if err != nil {
		t.Fatalf("create work account: %v", err)
	}

	migratedFields, err := mgr.MigrateManagedHarnessConfigToSystem(ctx, "codex", managedDir)
	if err != nil {
		t.Fatalf("MigrateManagedHarnessConfigToSystem failed: %v", err)
	}
	if len(migratedFields) == 0 {
		t.Fatalf("expected non-empty migrated fields")
	}

	settings, err := mgr.Settings(ctx)
	if err != nil {
		t.Fatalf("read settings failed: %v", err)
	}
	entry := settings.Harnesses["codex"]
	if !entry.Enabled {
		t.Fatalf("expected enabled preserved")
	}
	if entry.IsolationMode != "verdor_managed" {
		t.Fatalf("expected isolation_mode preserved, got %q", entry.IsolationMode)
	}
	if entry.BinaryPath != "" {
		t.Fatalf("expected managed binary_path cleared, got %q", entry.BinaryPath)
	}
	if entry.Options["prefer_source"] != "" || entry.Options["launch_mode"] != "" {
		t.Fatalf("expected managed prefer_source & launch_mode stripped, got %+v", entry.Options)
	}
	if entry.Options["thought_level"] != "high" || entry.Options["add_dir"] != "/tmp/shared" {
		t.Fatalf("expected engine options preserved, got %+v", entry.Options)
	}
	if entry.DefaultAccountID != createdWork.AccountID || len(entry.Accounts) != 1 {
		t.Fatalf("expected accounts preserved, got default=%q accounts=%+v", entry.DefaultAccountID, entry.Accounts)
	}
}
