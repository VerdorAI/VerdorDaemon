package plugin

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

func baseRightSideManifestForActivation(runtimeKind string) *Manifest {
	m := &Manifest{
		SchemaVersion: 1,
		ID:            "demo-activation",
		DisplayName:   "Demo Activation",
		Version:       "1.0.0",
		Runtime: RuntimeConfig{
			Kind:       runtimeKind,
			Entrypoint: "./plugin.wasm",
		},
		Abilities: AbilitiesConfig{
			Provides: []string{pluginsdk.AbilityUIRightSide},
		},
		RightSide: &RightSideConfig{
			Register: true,
			Title:    "Demo",
		},
	}
	switch runtimeKind {
	case "assets":
		m.Runtime.Entrypoint = ""
	case "mcp":
		m.Runtime.Entrypoint = ""
		m.Runtime.McpServer = "demo-mcp"
	case "grpc":
		m.Runtime.Entrypoint = "./bin/server"
	case "builtin":
		m.Runtime.Entrypoint = ""
		m.Builtin = testBuiltinDefaultEnabled()
	}
	return m
}

func TestValidateManifestActivationDefaultsImplicationsAndProjection(t *testing.T) {
	allowArchivedFalse := false
	m := baseRightSideManifestForActivation("wasm")
	m.Permissions = []string{"secret:api_token"}
	m.RightSide.Activation = &SurfaceActivationConfig{
		Contexts:             []string{"welcome", "session", "welcome"},
		AllowArchivedSession: &allowArchivedFalse,
		GitHostKinds:         []string{"GitHub", "github"},
		AnyOf: []ActivationConditionClause{
			{AnyWorkspaceFiles: []string{"package.json"}},
			{RequiredSettings: []string{"custom_host"}, RequiredSecrets: []string{"api_token"}},
		},
		InactiveHint:   "选择项目或配置密钥后可用",
		InactiveAction: "select_project",
	}
	m.I18n = map[string]ManifestI18n{
		"en-US": {RightSideInactiveHint: "Select a project or configure token"},
	}

	if err := ValidateManifest(m, false); err != nil {
		t.Fatalf("ValidateManifest failed: %v", err)
	}
	act := m.RightSide.Activation
	if !slices.Equal(act.Contexts, []string{"welcome", "session"}) {
		t.Fatalf("contexts not deduped in order: %v", act.Contexts)
	}
	if !act.RequiresGitRepo || !act.RequiresWorkspace {
		t.Fatalf("gitHostKinds should auto-imply requiresGitRepo and requiresWorkspace: %+v", act)
	}
	if !slices.Equal(act.GitHostKinds, []string{"github"}) {
		t.Fatalf("gitHostKinds not normalized/deduped: %v", act.GitHostKinds)
	}
	if !act.AnyOf[0].RequiresWorkspace {
		t.Fatalf("anyWorkspaceFiles in anyOf should auto-imply requiresWorkspace")
	}

	// 验证 pluginRightSideToCore 投影：optional bool AllowArchivedSession(false)、本地化 InactiveHint 与 RequiresDaemonEvaluation。
	zhInfo := pluginRightSideToCore(m, "zh-CN")
	enInfo := pluginRightSideToCore(m, "en-US")
	if zhInfo.GetActivation().AllowArchivedSession == nil || zhInfo.GetActivation().GetAllowArchivedSession() {
		t.Fatalf("expected optional AllowArchivedSession=false preserved, got %v", zhInfo.GetActivation().AllowArchivedSession)
	}
	if zhInfo.GetActivation().GetInactiveHint() != "选择项目或配置密钥后可用" {
		t.Fatalf("zh inactive hint = %q", zhInfo.GetActivation().GetInactiveHint())
	}
	if enInfo.GetActivation().GetInactiveHint() != "Select a project or configure token" {
		t.Fatalf("en inactive hint = %q", enInfo.GetActivation().GetInactiveHint())
	}
	if !zhInfo.GetActivation().GetRequiresDaemonEvaluation() {
		t.Fatalf("expected RequiresDaemonEvaluation=true when anyOf uses files/settings/secrets")
	}

	// 缺省 activation：contexts=["session"], allowArchivedSession=true。
	plain := baseRightSideManifestForActivation("wasm")
	plain.RightSide.Activation = &SurfaceActivationConfig{RequiresWorkspace: true}
	if err := ValidateManifest(plain, false); err != nil {
		t.Fatalf("plain ValidateManifest failed: %v", err)
	}
	if !slices.Equal(plain.RightSide.Activation.EffectiveContexts(), []string{"session"}) ||
		!plain.RightSide.Activation.EffectiveAllowArchivedSession() {
		t.Fatalf("defaults mismatch: %+v", plain.RightSide.Activation)
	}
	if pluginRightSideToCore(plain, "zh-CN").GetActivation().GetRequiresDaemonEvaluation() {
		t.Fatalf("pure workspace rule should not require daemon evaluation")
	}
}

func TestValidateActivationWorkspaceFilePathAndManifestGuards(t *testing.T) {
	badPaths := []string{
		"",
		"/etc/passwd",
		`C:\Windows\win.ini`,
		"C:/foo/bar",
		`dir\file.txt`,
		"../secret.env",
		"a/../b",
		"./package.json",
		"a//b",
		"dir/",
		"*.json",
		"foo?.txt",
		"a[0].txt",
		"bad\x00name",
		"bad\nname",
		strings.Repeat("a", 129),
	}
	for _, p := range badPaths {
		if err := validateActivationWorkspaceFilePath(p); err == nil {
			t.Fatalf("validateActivationWorkspaceFilePath(%q) expected error, got nil", p)
		}
	}
	for _, okPath := range []string{"package.json", ".github/workflows", "src/main.go", ".env.local"} {
		if err := validateActivationWorkspaceFilePath(okPath); err != nil {
			t.Fatalf("validateActivationWorkspaceFilePath(%q) unexpected error: %v", okPath, err)
		}
	}

	// 1. 禁止二层嵌套 anyOf（通过真实 JSON 反序列化路径验证）。
	nestedRaw := `{
		"schemaVersion": 1,
		"id": "nested-anyof",
		"runtime": {"kind": "wasm", "entrypoint": "./p.wasm"},
		"abilities": {"provides": ["ui.right_side@v1"]},
		"rightSide": {
			"register": true,
			"activation": {
				"anyOf": [
					{"requiresWorkspace": true, "anyOf": [{"requiresGitRepo": true}]}
				]
			}
		}
	}`
	var nested Manifest
	if err := json.Unmarshal([]byte(nestedRaw), &nested); err != nil {
		t.Fatalf("unmarshal nested manifest: %v", err)
	}
	if err := ValidateManifest(&nested, false); err == nil {
		t.Fatalf("expected nested anyOf to be rejected")
	}

	// 2. requiredSecrets 必须与 permissions 中 secret:<key> 交叉校验。
	missingSecret := baseRightSideManifestForActivation("wasm")
	missingSecret.RightSide.Activation = &SurfaceActivationConfig{
		RequiredSecrets: []string{"github_token"},
	}
	if err := ValidateManifest(missingSecret, false); err == nil {
		t.Fatalf("expected missing secret:<key> permission to be rejected")
	}

	// 3. assets / mcp 运行时禁止声明 dynamicCheck=true。
	for _, rt := range []string{"assets", "mcp"} {
		m := baseRightSideManifestForActivation(rt)
		m.RightSide.Activation = &SurfaceActivationConfig{DynamicCheck: true}
		if err := ValidateManifest(m, false); err == nil {
			t.Fatalf("runtime %q must reject dynamicCheck=true", rt)
		}
	}

	// 4. inactiveHint 与 i18n.rightSideInactiveHint 长度（<=120 Rune）与 HTML/控制字符校验。
	longHint := baseRightSideManifestForActivation("wasm")
	longHint.RightSide.Activation = &SurfaceActivationConfig{InactiveHint: strings.Repeat("字", 121)}
	if err := ValidateManifest(longHint, false); err == nil {
		t.Fatalf("expected 121-rune inactiveHint to be rejected")
	}
	htmlHint := baseRightSideManifestForActivation("wasm")
	htmlHint.RightSide.Activation = &SurfaceActivationConfig{InactiveHint: "点击 <b>设置</b>"}
	if err := ValidateManifest(htmlHint, false); err == nil {
		t.Fatalf("expected HTML tags in inactiveHint to be rejected")
	}
	badI18nHint := baseRightSideManifestForActivation("wasm")
	badI18nHint.RightSide.Activation = &SurfaceActivationConfig{}
	badI18nHint.I18n = map[string]ManifestI18n{
		"en-US": {RightSideInactiveHint: "bad\nnewline"},
	}
	if err := ValidateManifest(badI18nHint, false); err == nil {
		t.Fatalf("expected control char in i18n.rightSideInactiveHint to be rejected")
	}

	// 5. inactiveAction 白名单校验。
	badAction := baseRightSideManifestForActivation("wasm")
	badAction.RightSide.Activation = &SurfaceActivationConfig{InactiveAction: "exec_shell"}
	if err := ValidateManifest(badAction, false); err == nil {
		t.Fatalf("expected invalid inactiveAction to be rejected")
	}

	// 6. 核验内置 plugins/github/manifest.json 通过全量校验且满足 design/0102 三分支规则。
	ghManifestPath := filepath.Clean(filepath.Join("..", "..", "plugins", "github", "manifest.json"))
	raw, err := os.ReadFile(ghManifestPath)
	if err != nil {
		t.Fatalf("read github manifest: %v", err)
	}
	var gh Manifest
	if err := json.Unmarshal(raw, &gh); err != nil {
		t.Fatalf("unmarshal github manifest: %v", err)
	}
	if err := ValidateManifest(&gh, true); err != nil {
		t.Fatalf("builtin github manifest failed validation: %v", err)
	}
	if gh.RightSide == nil || gh.RightSide.Activation == nil || len(gh.RightSide.Activation.AnyOf) != 3 {
		t.Fatalf("expected github manifest 3-branch anyOf activation rule, got %+v", gh.RightSide)
	}
	if gh.LocalizedRightSideInactiveHint("en-US") != "Select a GitHub repository project to enable" {
		t.Fatalf("unexpected en-US rightSideInactiveHint: %q", gh.LocalizedRightSideInactiveHint("en-US"))
	}
}
