package plugin

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 1. 清单注册表、camelCase 字段与安全硬拦截测试
// ==============================

func TestManifestArtifactAbilitiesAndValidation(t *testing.T) {
	// 1. 核验开放 Ability 注册表与宿主握手能力列表已增补至 28 项（含 ui.window@v1 与 host.window@v1）。
	if len(KnownOpenAbilities) != 28 {
		t.Fatalf("expected 28 KnownOpenAbilities, got %d", len(KnownOpenAbilities))
	}
	if KnownOpenAbilities[pluginsdk.AbilityArtifactType] != "provides" {
		t.Fatalf("expected %s direction=provides", pluginsdk.AbilityArtifactType)
	}
	if KnownOpenAbilities[pluginsdk.AbilityHostArtifact] != "uses" {
		t.Fatalf("expected %s direction=uses", pluginsdk.AbilityHostArtifact)
	}
	if len(HostSupportedAbilities) != 28 {
		t.Fatalf("expected 28 HostSupportedAbilities, got %d", len(HostSupportedAbilities))
	}

	// 2. 核验 artifact:* 统一归口 Default-Deny 敏感权限，且纯 CAS artifact:write 不塞入 IsHighRiskPermission。
	for _, p := range []string{"artifact:read", "artifact:write", "artifact:comment"} {
		if !IsSensitivePermission(p) {
			t.Fatalf("expected %q to be classified as sensitive permission", p)
		}
		if IsHighRiskPermission(p) {
			t.Fatalf("pure CAS permission %q must not be forced into IsHighRiskPermission", p)
		}
	}

	// 3. 合法 camelCase JSON 清单解析与默认值归一化。
	rawJSON := `{
		"schemaVersion": 1,
		"id": "demo-diagram",
		"displayName": "Demo Diagram",
		"version": "1.0.0",
		"runtime": { "kind": "wasm", "entrypoint": "./wasm/plugin.wasm" },
		"abilities": {
			"provides": ["artifact.type@v1", "ui.sdui@v1"],
			"uses": ["host.artifact@v1"]
		},
		"permissions": ["artifact:read", "artifact:write", "artifact:comment"],
		"artifactTypes": [{
			"typeName": "diagram",
			"description": "Mermaid flowchart diagrams",
			"entryFile": "diagram.mmd",
			"guidance": "# Diagram Guide",
			"references": [{
				"name": "syntax",
				"path": "docs/syntax.md"
			}],
			"viewer": { "kind": "sdui" }
		}]
	}`
	var parsed Manifest
	if err := json.Unmarshal([]byte(rawJSON), &parsed); err != nil {
		t.Fatalf("unmarshal camelCase artifactTypes manifest: %v", err)
	}
	if err := ValidateManifest(&parsed, false); err != nil {
		t.Fatalf("expected valid artifact.type@v1 manifest, got error: %v", err)
	}
	if parsed.ArtifactTypes[0].FormatVersion != 1 || parsed.ArtifactTypes[0].DisplayName != "diagram" {
		t.Fatalf("expected normalized formatVersion=1 and displayName=diagram, got %+v", parsed.ArtifactTypes[0])
	}
	if parsed.ArtifactTypes[0].References[0].Title != "syntax" {
		t.Fatalf("expected normalized reference title=syntax, got %+v", parsed.ArtifactTypes[0].References[0])
	}

	// 4. 拦截红线 ①：禁止 mcp / assets 运行时声明 artifact.type@v1 或 host.artifact@v1。
	for _, kind := range []string{"mcp", "assets"} {
		rt := RuntimeConfig{Kind: kind}
		if kind == "mcp" {
			rt.McpServer = "some-mcp"
		}
		mType := &Manifest{
			SchemaVersion: 1,
			ID:            "bad-rt-type",
			Runtime:       rt,
			Abilities:     AbilitiesConfig{Provides: []string{pluginsdk.AbilityArtifactType}},
			ArtifactTypes: []ArtifactTypeManifest{{TypeName: "diagram"}},
		}
		if err := ValidateManifest(mType, false); err == nil {
			t.Fatalf("expected runtime.kind=%q with artifact.type@v1 to be rejected", kind)
		}
		mHost := &Manifest{
			SchemaVersion: 1,
			ID:            "bad-rt-host",
			Runtime:       rt,
			Abilities:     AbilitiesConfig{Uses: []string{pluginsdk.AbilityHostArtifact}},
			Permissions:   []string{"artifact:read"},
		}
		if err := ValidateManifest(mHost, false); err == nil {
			t.Fatalf("expected runtime.kind=%q with host.artifact@v1 to be rejected", kind)
		}
	}

	// 5. 拦截红线 ②：声明 artifact.type@v1 必须至少包含一个合法 artifactTypes 条目。
	emptyTypes := &Manifest{
		SchemaVersion: 1,
		ID:            "empty-types",
		Runtime:       RuntimeConfig{Kind: "wasm", Entrypoint: "./wasm/plugin.wasm"},
		Abilities:     AbilitiesConfig{Provides: []string{pluginsdk.AbilityArtifactType}},
	}
	if err := ValidateManifest(emptyTypes, false); err == nil {
		t.Fatal("expected artifact.type@v1 with empty artifactTypes to be rejected")
	}

	// 6. 拦截红线 ③：禁止内置类型 document / web 以及保留前缀 verdor- / core- / builtin- / system-。
	for _, forbidden := range []string{"document", "web", "verdor-chart", "core-doc", "builtin-slide", "system-page"} {
		m := &Manifest{
			SchemaVersion: 1,
			ID:            "bad-typename",
			Runtime:       RuntimeConfig{Kind: "grpc", Entrypoint: "./bin/plugin"},
			Abilities:     AbilitiesConfig{Provides: []string{pluginsdk.AbilityArtifactType}},
			ArtifactTypes: []ArtifactTypeManifest{{TypeName: forbidden}},
		}
		if err := ValidateManifest(m, false); err == nil {
			t.Fatalf("expected forbidden artifact typeName %q to be rejected", forbidden)
		}
		// 即使 allowReserved=true 也严禁插件覆写 document/web 或使用保留前缀作为 typeName。
		if err := ValidateManifest(m, true); err == nil {
			t.Fatalf("expected forbidden artifact typeName %q to be rejected even with allowReserved=true", forbidden)
		}
	}

	// 7. 拦截非法的 viewer.kind、entryFile 路径穿越、重复 typeName 与非法 artifact:* 权限。
	badViewer := &Manifest{
		SchemaVersion: 1,
		ID:            "bad-viewer",
		Runtime:       RuntimeConfig{Kind: "wasm", Entrypoint: "./wasm/plugin.wasm"},
		Abilities:     AbilitiesConfig{Provides: []string{pluginsdk.AbilityArtifactType}},
		ArtifactTypes: []ArtifactTypeManifest{{TypeName: "diagram", Viewer: &ArtifactTypeViewerConfig{Kind: "webview"}}},
	}
	if err := ValidateManifest(badViewer, false); err == nil {
		t.Fatal("expected unsupported viewer.kind=webview to be rejected")
	}

	badEntry := &Manifest{
		SchemaVersion: 1,
		ID:            "bad-entry",
		Runtime:       RuntimeConfig{Kind: "wasm", Entrypoint: "./wasm/plugin.wasm"},
		Abilities:     AbilitiesConfig{Provides: []string{pluginsdk.AbilityArtifactType}},
		ArtifactTypes: []ArtifactTypeManifest{{TypeName: "diagram", EntryFile: "../secret.md"}},
	}
	if err := ValidateManifest(badEntry, false); err == nil {
		t.Fatal("expected traversal entryFile to be rejected")
	}

	for _, badPerm := range []string{"artifact:*", "artifact:erase", "artifact:delete", "artifact:admin"} {
		m := &Manifest{
			SchemaVersion: 1,
			ID:            "bad-perm",
			Runtime:       RuntimeConfig{Kind: "wasm", Entrypoint: "./wasm/plugin.wasm"},
			Abilities:     AbilitiesConfig{Uses: []string{pluginsdk.AbilityHostArtifact}},
			Permissions:   []string{badPerm},
		}
		if err := ValidateManifest(m, false); err == nil {
			t.Fatalf("expected disallowed artifact permission %q to be rejected", badPerm)
		}
	}
}

// ==============================
// 2. Default-Deny 授权与细粒度权限矩阵测试
// ==============================

func TestArtifactPermissionsDefaultDenyAndUpgradeReview(t *testing.T) {
	store, err := storage.Open(":memory:")
	if err != nil {
		t.Fatalf("open memory sqlite: %v", err)
	}
	defer store.Close()

	globalDir := t.TempDir()
	pluginDir := filepath.Join(globalDir, "art-helper")
	if err := os.MkdirAll(filepath.Join(pluginDir, "wasm"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(pluginDir, "wasm", "plugin.wasm"), []byte("dummy"), 0o600); err != nil {
		t.Fatal(err)
	}
	manifestJSON := `{
		"schemaVersion": 1,
		"id": "art-helper",
		"displayName": "Artifact Helper",
		"version": "1.0.0",
		"runtime": { "kind": "wasm", "entrypoint": "./wasm/plugin.wasm" },
		"abilities": { "uses": ["host.storage@v1", "host.artifact@v1"] },
		"permissions": ["storage:own", "artifact:read", "artifact:write", "artifact:comment"]
	}`
	if err := os.WriteFile(filepath.Join(pluginDir, "manifest.json"), []byte(manifestJSON), 0o600); err != nil {
		t.Fatal(err)
	}

	broker := NewBroker(BrokerConfig{
		Store:            store,
		GlobalPluginDirs: []string{globalDir},
		PluginDataDir:    t.TempDir(),
		SocketDir:        t.TempDir(),
	})
	defer broker.Close()

	ctx := context.Background()
	listed, err := broker.ListPlugins(ctx, &corev1.ListPluginsRequest{IncludeDisabled: true})
	if err != nil || len(listed.Plugins) != 1 {
		t.Fatalf("ListPlugins failed: %+v err=%v", listed, err)
	}
	info := listed.Plugins[0]
	// 全局插件默认仅放行非敏感 storage:own，全部 3 项 artifact:* 强制 Default-Deny。
	if !info.RequiresPermissionReview || len(info.PendingSensitivePermissions) != 3 {
		t.Fatalf("expected all 3 artifact:* permissions pending review (Default-Deny), got %+v", info)
	}
	if len(info.GrantedPermissions) != 1 || info.GrantedPermissions[0] != "storage:own" {
		t.Fatalf("expected only storage:own auto-granted, got %v", info.GrantedPermissions)
	}

	// 验证细粒度权限矩阵（read / write / comment）。
	facade := newTestArtifactFacade()
	hub := NewHostCallbackHub(nil, nil)
	hub.SetDomainProviders(HostDomainProviders{Artifacts: facade})

	baseManifest := &Manifest{
		SchemaVersion: 1,
		ID:            "art-helper",
		Runtime:       RuntimeConfig{Kind: "wasm", Entrypoint: "./wasm/plugin.wasm"},
		Abilities:     AbilitiesConfig{Uses: []string{pluginsdk.AbilityHostArtifact}},
		Permissions:   []string{"artifact:read", "artifact:write", "artifact:comment"},
	}
	mkAuth := func(granted ...string) *PluginSessionAuth {
		return &PluginSessionAuth{
			PluginID:           "art-helper",
			Manifest:           baseManifest,
			GrantedPermissions: granted,
			Scope:              InvocationScope{ProjectID: "proj-a", BoundSessionID: "sess-a", GrantRevision: 1},
		}
	}

	// 无授权时全部拒绝。
	if _, err := hub.ListScopedArtifactsForAuth(ctx, mkAuth(), &pluginv1.ListScopedArtifactsRequest{}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED {
		t.Fatalf("expected PERMISSION_DENIED without artifact:read, got %v", err)
	}
	if _, err := hub.ListScopedCommentsForAuth(ctx, mkAuth(), &pluginv1.ListScopedCommentsRequest{ArtifactId: "art-a"}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED {
		t.Fatalf("expected PERMISSION_DENIED without artifact:read or artifact:comment, got %v", err)
	}

	// 仅授 artifact:read：允许读产物与读评论，拒绝写产物与回复/解决评论。
	readAuth := mkAuth("artifact:read")
	if _, err := hub.ListScopedArtifactsForAuth(ctx, readAuth, &pluginv1.ListScopedArtifactsRequest{}); err != nil {
		t.Fatalf("expected artifact:read list ok, got %v", err)
	}
	if _, err := hub.ListScopedCommentsForAuth(ctx, readAuth, &pluginv1.ListScopedCommentsRequest{ArtifactId: "art-a"}); err != nil {
		t.Fatalf("expected ListScopedComments allowed with artifact:read, got %v", err)
	}
	if _, err := hub.CreatePluginArtifactForAuth(ctx, readAuth, &pluginv1.CreatePluginArtifactRequest{
		Title: "x", TypeName: "diagram", Files: []*pluginv1.PluginArtifactFileInput{{Path: "a.mmd", InlineContent: []byte("hi")}},
	}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED {
		t.Fatalf("expected PERMISSION_DENIED on create with only artifact:read, got %v", err)
	}
	if _, err := hub.ReplyScopedCommentForAuth(ctx, readAuth, &pluginv1.ReplyScopedCommentRequest{ThreadId: "thr-a", Body: "hi"}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED {
		t.Fatalf("expected PERMISSION_DENIED on reply with only artifact:read, got %v", err)
	}
	if _, err := hub.ResolveScopedCommentForAuth(ctx, readAuth, &pluginv1.ResolveScopedCommentRequest{ThreadId: "thr-a", Resolved: true}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED {
		t.Fatalf("expected PERMISSION_DENIED on resolve with only artifact:read, got %v", err)
	}

	// 仅授 artifact:comment：允许读评论、回复与解决，但拒绝读产物正文与写产物。
	commentAuth := mkAuth("artifact:comment")
	if _, err := hub.ListScopedCommentsForAuth(ctx, commentAuth, &pluginv1.ListScopedCommentsRequest{ArtifactId: "art-a"}); err != nil {
		t.Fatalf("expected ListScopedComments allowed with artifact:comment, got %v", err)
	}
	if _, err := hub.ReplyScopedCommentForAuth(ctx, commentAuth, &pluginv1.ReplyScopedCommentRequest{ThreadId: "thr-a", Body: "ok"}); err != nil {
		t.Fatalf("expected ReplyScopedComment allowed with artifact:comment, got %v", err)
	}
	if _, err := hub.ResolveScopedCommentForAuth(ctx, commentAuth, &pluginv1.ResolveScopedCommentRequest{ThreadId: "thr-a", Resolved: true}); err != nil {
		t.Fatalf("expected ResolveScopedComment allowed with artifact:comment, got %v", err)
	}
	if _, err := hub.GetScopedArtifactForAuth(ctx, commentAuth, &pluginv1.GetScopedArtifactRequest{ArtifactId: "art-a"}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED {
		t.Fatalf("expected PERMISSION_DENIED on GetScopedArtifact with only artifact:comment, got %v", err)
	}
}

// ==============================
// 3. 作用域隔离、防跨产物哈希撞库、1 MiB 分片上限与工作区写回审批屏障测试
// ==============================

func TestHostArtifactScopeIsolationAntiBlobProbingAndChunkCaps(t *testing.T) {
	ctx := context.Background()
	facade := newTestArtifactFacade()
	hub := NewHostCallbackHub(nil, nil)
	hub.SetDomainProviders(HostDomainProviders{Artifacts: facade})

	m := &Manifest{
		SchemaVersion: 1,
		ID:            "scoped-plugin",
		Runtime:       RuntimeConfig{Kind: "wasm", Entrypoint: "./wasm/plugin.wasm"},
		Abilities:     AbilitiesConfig{Uses: []string{pluginsdk.AbilityHostArtifact}},
		Permissions:   []string{"artifact:read", "artifact:write", "artifact:comment"},
	}
	allPerms := []string{"artifact:read", "artifact:write", "artifact:comment"}

	// 1. 空作用域一律返回 SCOPE_MISMATCH。
	emptyScopeAuth := &PluginSessionAuth{PluginID: m.ID, Manifest: m, GrantedPermissions: allPerms}
	if _, err := hub.ListScopedArtifactsForAuth(ctx, emptyScopeAuth, &pluginv1.ListScopedArtifactsRequest{}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH {
		t.Fatalf("expected SCOPE_MISMATCH for empty scope ListScopedArtifacts, got %v", err)
	}
	if _, err := hub.GetScopedArtifactForAuth(ctx, emptyScopeAuth, &pluginv1.GetScopedArtifactRequest{ArtifactId: "art-a"}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH {
		t.Fatalf("expected SCOPE_MISMATCH for empty scope GetScopedArtifact, got %v", err)
	}
	if _, err := hub.UploadPluginArtifactBlobChunkForAuth(ctx, emptyScopeAuth, &pluginv1.UploadPluginArtifactBlobChunkRequest{Chunk: []byte("a"), IsFinal: true}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH {
		t.Fatalf("expected SCOPE_MISMATCH for empty scope UploadPluginArtifactBlobChunk, got %v", err)
	}

	// 2. 跨项目访问（proj-a 访问 proj-b 产物及评论）一律返回 SCOPE_MISMATCH。
	projAAuth := &PluginSessionAuth{
		PluginID:           m.ID,
		Manifest:           m,
		GrantedPermissions: allPerms,
		Scope:              InvocationScope{ProjectID: "proj-a", BoundSessionID: "sess-a", GrantRevision: 1},
	}
	if _, err := hub.GetScopedArtifactForAuth(ctx, projAAuth, &pluginv1.GetScopedArtifactRequest{ArtifactId: "art-b"}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH {
		t.Fatalf("expected cross-project GetScopedArtifact SCOPE_MISMATCH, got %v", err)
	}
	if _, err := hub.GetScopedArtifactVersionForAuth(ctx, projAAuth, &pluginv1.GetScopedArtifactVersionRequest{ArtifactId: "art-b", Version: 1}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH {
		t.Fatalf("expected cross-project GetScopedArtifactVersion SCOPE_MISMATCH, got %v", err)
	}
	if _, err := hub.UpdatePluginArtifactForAuth(ctx, projAAuth, &pluginv1.UpdatePluginArtifactRequest{
		ArtifactId: "art-b", BaseVersion: 1, Files: []*pluginv1.PluginArtifactFileInput{{Path: "x.md", InlineContent: []byte("hijack")}},
	}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH {
		t.Fatalf("expected cross-project UpdatePluginArtifact SCOPE_MISMATCH, got %v", err)
	}
	if _, err := hub.ListScopedCommentsForAuth(ctx, projAAuth, &pluginv1.ListScopedCommentsRequest{ArtifactId: "art-b"}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH {
		t.Fatalf("expected cross-project ListScopedComments SCOPE_MISMATCH, got %v", err)
	}
	if _, err := hub.ReplyScopedCommentForAuth(ctx, projAAuth, &pluginv1.ReplyScopedCommentRequest{ThreadId: "thr-b", Body: "hijack"}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH {
		t.Fatalf("expected cross-project ReplyScopedComment SCOPE_MISMATCH, got %v", err)
	}
	if _, err := hub.ResolveScopedCommentForAuth(ctx, projAAuth, &pluginv1.ResolveScopedCommentRequest{ThreadId: "thr-b", Resolved: true}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH {
		t.Fatalf("expected cross-project ResolveScopedComment SCOPE_MISMATCH, got %v", err)
	}
	// 工作区文件评论线程绝不可通过 host.artifact@v1 修改。
	if _, err := hub.ReplyScopedCommentForAuth(ctx, projAAuth, &pluginv1.ReplyScopedCommentRequest{ThreadId: "thr-ws-file", Body: "hijack"}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH {
		t.Fatalf("expected workspace_file comment thread SCOPE_MISMATCH, got %v", err)
	}

	// 3. 仅绑定会话作用域（ProjectID=""）时，跨会话访问拒止。
	sessOnlyAuth := &PluginSessionAuth{
		PluginID:           m.ID,
		Manifest:           m,
		GrantedPermissions: allPerms,
		Scope:              InvocationScope{BoundSessionID: "sess-only-1", GrantRevision: 1},
	}
	if _, err := hub.GetScopedArtifactForAuth(ctx, sessOnlyAuth, &pluginv1.GetScopedArtifactRequest{ArtifactId: "art-a"}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH {
		t.Fatalf("expected cross-session GetScopedArtifact SCOPE_MISMATCH, got %v", err)
	}

	// 4. 防跨产物凭哈希撞库读取：合法 artifact_id (art-a) + 另一产物 art-b 的 blob_sha256 -> SCOPE_MISMATCH！
	if _, err := hub.ReadArtifactBlobChunkForAuth(ctx, projAAuth, &pluginv1.ReadArtifactBlobChunkRequest{
		ArtifactId: "art-a",
		BlobSha256: facade.shaOfB,
		Offset:     0,
		MaxBytes:   1024,
	}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH {
		t.Fatalf("expected cross-artifact blob hash probing blocked with SCOPE_MISMATCH, got %v", err)
	}
	// 读取同一授权产物 art-a 的历史版本 v1 的 blob（即使 head 已更新到 v2）必须放行。
	histChunk, err := hub.ReadArtifactBlobChunkForAuth(ctx, projAAuth, &pluginv1.ReadArtifactBlobChunkRequest{
		ArtifactId: "art-a",
		BlobSha256: facade.shaOfAV1,
		Offset:     0,
		MaxBytes:   1024,
	})
	if err != nil || string(histChunk.GetChunk()) != "art-a-v1-body" || !histChunk.GetEof() {
		t.Fatalf("expected historical version blob of authorized artifact readable, got resp=%+v err=%v", histChunk, err)
	}

	// 5. 单片 1 MiB 硬上限检查（读与上传均不得超过 contracts.ArtifactMaxUploadChunkBytes）。
	if _, err := hub.ReadArtifactBlobChunkForAuth(ctx, projAAuth, &pluginv1.ReadArtifactBlobChunkRequest{
		ArtifactId: "art-a",
		BlobSha256: facade.shaOfAV2,
		MaxBytes:   uint32(contracts.ArtifactMaxUploadChunkBytes + 1),
	}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_QUOTA_EXCEEDED {
		t.Fatalf("expected QUOTA_EXCEEDED when ReadArtifactBlobChunk max_bytes > 1 MiB, got %v", err)
	}
	oversized := make([]byte, contracts.ArtifactMaxUploadChunkBytes+1)
	if _, err := hub.UploadPluginArtifactBlobChunkForAuth(ctx, projAAuth, &pluginv1.UploadPluginArtifactBlobChunkRequest{
		Chunk:   oversized,
		IsFinal: true,
	}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_QUOTA_EXCEEDED {
		t.Fatalf("expected QUOTA_EXCEEDED when UploadPluginArtifactBlobChunk len > 1 MiB, got %v", err)
	}

	// 6. 关联工作区文件的产物禁止通过 UpdatePluginArtifact 静默写回（必须返回 APPROVAL_REQUIRED）。
	if _, err := hub.UpdatePluginArtifactForAuth(ctx, projAAuth, &pluginv1.UpdatePluginArtifactRequest{
		ArtifactId:  "art-linked",
		BaseVersion: 1,
		Files:       []*pluginv1.PluginArtifactFileInput{{Path: "document.md", InlineContent: []byte("bypass")}},
	}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_APPROVAL_REQUIRED {
		t.Fatalf("expected APPROVAL_REQUIRED for workspace-linked artifact update, got %v", err)
	}

	// 7. 纯 CAS 乐观锁冲突正常返回 Conflict + LatestVersion + ChangedPaths。
	conflictResp, err := hub.UpdatePluginArtifactForAuth(ctx, projAAuth, &pluginv1.UpdatePluginArtifactRequest{
		ArtifactId:  "art-a",
		BaseVersion: 1, // art-a 当前 head=2
		Files:       []*pluginv1.PluginArtifactFileInput{{Path: "diagram.mmd", InlineContent: []byte("stale")}},
	})
	if err != nil || !conflictResp.GetConflict() || conflictResp.GetLatestVersion() != 2 {
		t.Fatalf("expected optimistic lock conflict response, got resp=%+v err=%v", conflictResp, err)
	}

	// 8. 永久不暴露 EraseArtifact。
	for _, method := range pluginv1.HostCallbackService_ServiceDesc.Methods {
		if strings.Contains(strings.ToLower(method.MethodName), "erase") {
			t.Fatalf("HostCallbackService must never expose %q", method.MethodName)
		}
	}
}

// ==============================
// 4. grant_revision 实时撤权测试
// ==============================

func TestHostArtifactGrantRevisionInstantRevocation(t *testing.T) {
	ctx := context.Background()
	gm := NewGrantManager(nil)
	facade := newTestArtifactFacade()
	hub := NewHostCallbackHub(nil, nil)
	hub.SetDomainProviders(HostDomainProviders{Artifacts: facade})
	hub.SetGrantRevisionChecker(func(ws, pid string) uint64 {
		return gm.CurrentRevision(ctx, ws, pid)
	})
	gm.SetOnGrantChanged(func(ws, pid string, _ uint64) {
		hub.RevokePluginTokens(ws, pid)
	})

	m := &Manifest{
		SchemaVersion: 1,
		ID:            "rev-art-plugin",
		Runtime:       RuntimeConfig{Kind: "wasm", Entrypoint: "./wasm/plugin.wasm"},
		Abilities:     AbilitiesConfig{Uses: []string{pluginsdk.AbilityHostArtifact}},
		Permissions:   []string{"artifact:read", "artifact:write"},
	}
	rec := &contracts.PluginGrantRecord{
		PluginID:           m.ID,
		Trusted:            true,
		Enabled:            true,
		GrantedPermissions: []string{"artifact:read", "artifact:write"},
	}
	if err := gm.Upsert(ctx, rec); err != nil {
		t.Fatal(err)
	}

	auth := &PluginSessionAuth{
		PluginID:           m.ID,
		Manifest:           m,
		GrantedPermissions: []string{"artifact:read", "artifact:write"},
		Scope: InvocationScope{
			ProjectID:      "proj-a",
			BoundSessionID: "sess-a",
			GrantRevision:  rec.GrantRevision,
		},
	}

	// 撤权前正常访问。
	if _, err := hub.GetScopedArtifactForAuth(ctx, auth, &pluginv1.GetScopedArtifactRequest{ArtifactId: "art-a"}); err != nil {
		t.Fatalf("expected authorized artifact read before revocation, got %v", err)
	}

	// 撤权导致 grant_revision 递增后，旧 auth 快照立即失效。
	if err := gm.Delete(ctx, "", m.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := hub.GetScopedArtifactForAuth(ctx, auth, &pluginv1.GetScopedArtifactRequest{ArtifactId: "art-a"}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED {
		t.Fatalf("expected instant PERMISSION_DENIED after grant_revision advance, got %v", err)
	}
}

// ==============================
// 5. inProcessHostCallbackClient 零特权直通测试
// ==============================

func TestInProcessHostCallbackClientArtifactZeroPrivilege(t *testing.T) {
	ctx := context.Background()
	facade := newTestArtifactFacade()
	hub := NewHostCallbackHub(nil, nil)
	hub.SetDomainProviders(HostDomainProviders{Artifacts: facade})

	m := &Manifest{
		SchemaVersion: 1,
		ID:            "verdor-builtin-art-test",
		Runtime:       RuntimeConfig{Kind: "builtin"},
		Abilities:     AbilitiesConfig{Uses: []string{pluginsdk.AbilityHostArtifact}},
		Permissions:   []string{"artifact:read", "artifact:write", "artifact:comment"},
	}
	// 内置插件未获 artifact:write 权限时，经 inProcessHostCallbackClient 同样被拒绝（零特权）。
	readOnlyAuth := &PluginSessionAuth{
		PluginID:           m.ID,
		Manifest:           m,
		GrantedPermissions: []string{"artifact:read"},
		Scope:              InvocationScope{ProjectID: "proj-a", BoundSessionID: "sess-a", GrantRevision: 1},
	}
	hc := newInProcessHostClient(hub, readOnlyAuth)

	if listResp, err := hc.Artifact().ListScopedArtifacts(ctx, &pluginv1.ListScopedArtifactsRequest{}); err != nil || len(listResp.GetArtifacts()) == 0 {
		t.Fatalf("in-process ListScopedArtifacts failed: resp=%+v err=%v", listResp, err)
	}
	if _, err := hc.Artifact().CreateArtifact(ctx, &pluginv1.CreatePluginArtifactRequest{
		Title: "blocked", TypeName: "diagram", Files: []*pluginv1.PluginArtifactFileInput{{Path: "a.mmd", InlineContent: []byte("x")}},
	}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED {
		t.Fatalf("expected in-process builtin without artifact:write to be denied, got %v", err)
	}
	// 内置插件跨项目与跨产物哈希探测同样被拒止。
	if _, err := hc.Artifact().GetScopedArtifact(ctx, &pluginv1.GetScopedArtifactRequest{ArtifactId: "art-b"}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH {
		t.Fatalf("expected in-process cross-project access blocked with SCOPE_MISMATCH, got %v", err)
	}
	if _, err := hc.Artifact().ReadBlobChunk(ctx, &pluginv1.ReadArtifactBlobChunkRequest{
		ArtifactId: "art-a", BlobSha256: facade.shaOfB, MaxBytes: 512,
	}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH {
		t.Fatalf("expected in-process cross-artifact blob probing blocked with SCOPE_MISMATCH, got %v", err)
	}
}

// ==============================
// 6. Broker ArtifactTypeRegistry 回调、静态回退与优雅降级测试
// ==============================

type stubArtifactTypeProvider struct {
	unimplementedGuidance bool
	unimplementedValidate bool
	migrateFail           bool
}

func (s *stubArtifactTypeProvider) GetArtifactTypeGuidance(_ context.Context, _ *pluginsdk.HostClient, req *pluginv1.GetArtifactTypeGuidanceRequest) (*pluginv1.GetArtifactTypeGuidanceResponse, error) {
	if s.unimplementedGuidance {
		return nil, status.Error(codes.Unimplemented, "static only")
	}
	return &pluginv1.GetArtifactTypeGuidanceResponse{
		TypeName:         req.GetTypeName(),
		FormatVersion:    1,
		GuidanceMarkdown: "# Dynamic Plugin Guidance",
	}, nil
}
func (s *stubArtifactTypeProvider) ValidateArtifact(_ context.Context, _ *pluginsdk.HostClient, req *pluginv1.ValidateArtifactRequest) (*pluginv1.ValidateArtifactResponse, error) {
	if s.unimplementedValidate {
		return nil, status.Error(codes.Unimplemented, "manifest fallback")
	}
	return &pluginv1.ValidateArtifactResponse{Valid: len(req.GetFiles()) > 0}, nil
}
func (s *stubArtifactTypeProvider) DiffArtifact(_ context.Context, _ *pluginsdk.HostClient, _ *pluginv1.DiffArtifactRequest) (*pluginv1.DiffArtifactResponse, error) {
	return &pluginv1.DiffArtifactResponse{
		Entries: []*pluginv1.PluginArtifactDiffEntry{{Path: "diagram.mmd", ChangeKind: "added", AfterExcerpt: "graph TD"}},
	}, nil
}
func (s *stubArtifactTypeProvider) MigrateArtifact(_ context.Context, _ *pluginsdk.HostClient, req *pluginv1.MigrateArtifactRequest) (*pluginv1.MigrateArtifactResponse, error) {
	if s.migrateFail {
		return &pluginv1.MigrateArtifactResponse{Migrated: false, FailureReason: "unsupported legacy syntax"}, nil
	}
	return &pluginv1.MigrateArtifactResponse{
		Migrated:         true,
		NewFormatVersion: req.GetToFormatVersion(),
		Files:            []*pluginv1.PluginArtifactFileInput{{Path: "diagram.mmd", InlineContent: []byte("migrated")}},
	}, nil
}
func (s *stubArtifactTypeProvider) ExportArtifact(ctx context.Context, host *pluginsdk.HostClient, req *pluginv1.ExportArtifactRequest) (*pluginv1.ExportArtifactResponse, error) {
	up, err := host.Artifact().UploadBlobChunk(ctx, &pluginv1.UploadPluginArtifactBlobChunkRequest{
		Chunk:      []byte("<svg/>"),
		TotalBytes: 6,
		IsFinal:    true,
	})
	if err != nil {
		return nil, err
	}
	return &pluginv1.ExportArtifactResponse{
		BlobSha256:        up.GetBlobSha256(),
		MimeType:          "image/svg+xml",
		SuggestedFilename: "out.svg",
		SizeBytes:         up.GetSizeBytes(),
	}, nil
}

func TestBrokerArtifactTypeRegistryAndGracefulDegradation(t *testing.T) {
	ctx := context.Background()
	facade := newTestArtifactFacade()
	broker := NewBroker(BrokerConfig{
		PluginDataDir: t.TempDir(),
		SocketDir:     t.TempDir(),
		Domains:       HostDomainProviders{Artifacts: facade},
	})
	defer broker.Close()

	provider := &stubArtifactTypeProvider{}
	m := &Manifest{
		SchemaVersion: 1,
		ID:            "verdor-diagram-test",
		DisplayName:   "Diagram Test",
		Version:       "1.0.0",
		Runtime:       RuntimeConfig{Kind: "builtin"},
		Builtin:       testBuiltinDefaultEnabled(),
		Abilities: AbilitiesConfig{
			Provides: []string{pluginsdk.AbilityArtifactType, pluginsdk.AbilityUISDUI},
			Uses:     []string{pluginsdk.AbilityHostArtifact},
		},
		Permissions: []string{"artifact:read", "artifact:write"},
		ArtifactTypes: []ArtifactTypeManifest{{
			TypeName:      "flow-diagram",
			DisplayName:   "Flow Diagram",
			Description:   "Flowchart artifact type",
			FormatVersion: 1,
			EntryFile:     "diagram.mmd",
			Guidance:      "# Static Manifest Guidance",
			References: []ArtifactTypeReference{{
				Name: "syntax",
				Path: "docs/syntax.md",
			}},
			Viewer: &ArtifactTypeViewerConfig{Kind: "sdui"},
		}},
	}
	assets := fstest.MapFS{"docs/syntax.md": {Data: []byte("Static reference from bundle file")}}
	if err := broker.RegisterBuiltin(BuiltinPluginEntry{
		Manifest:    m,
		ManifestRaw: []byte(`{"schemaVersion":1,"id":"verdor-diagram-test","runtime":{"kind":"builtin"}}`),
		AssetsFS:    assets,
		Server:      pluginsdk.NewServer(pluginsdk.ServeConfig{PluginID: m.ID, ArtifactTypes: provider}),
	}); err != nil {
		t.Fatal(err)
	}

	// 1. 启用状态：ListPluginArtifactTypes + 优先动态回调 Guidance + 缺失参考页字段回退静态文件。
	types := broker.ListPluginArtifactTypes(ctx, "")
	if len(types) != 1 || types[0].GetTypeName() != "flow-diagram" || types[0].GetViewerKind() != "sdui" || !types[0].GetAvailable() {
		t.Fatalf("unexpected plugin artifact types: %+v", types)
	}
	gResp, err := broker.GetPluginArtifactTypeGuidance(ctx, "flow-diagram", "syntax", "", "zh-CN")
	if err != nil || gResp.GetGuidanceMarkdown() != "# Dynamic Plugin Guidance" || gResp.GetReferenceMarkdown() != "Static reference from bundle file" {
		t.Fatalf("expected dynamic guidance merged with static bundle reference, got resp=%+v err=%v", gResp, err)
	}

	// 2. 插件未实现 GetArtifactTypeGuidance / ValidateArtifact 时自动回退清单静态定义。
	provider.unimplementedGuidance = true
	provider.unimplementedValidate = true
	gFallback, err := broker.GetPluginArtifactTypeGuidance(ctx, "flow-diagram", "syntax", "", "zh-CN")
	if err != nil || gFallback.GetGuidanceMarkdown() != "# Static Manifest Guidance" || gFallback.GetReferenceMarkdown() != "Static reference from bundle file" {
		t.Fatalf("expected static manifest fallback guidance, got resp=%+v err=%v", gFallback, err)
	}
	vFail, err := broker.ValidatePluginArtifact(ctx, m.ID, "flow-diagram", 1, []contracts.ArtifactTypeFilePreview{{Path: "other.txt"}}, "zh-CN")
	if err != nil || vFail.Valid || len(vFail.Issues) == 0 {
		t.Fatalf("expected manifest entryFile fallback validation to flag missing diagram.mmd, got res=%+v err=%v", vFail, err)
	}

	// 3. 迁移失败时保留旧格式版本（migrated=false, newFormat=fromFormat）。
	provider.migrateFail = true
	migrated, newFmt, _, err := broker.MigratePluginArtifact(ctx, m.ID, "flow-diagram", 1, 2, nil, "zh-CN")
	if migrated || newFmt != 1 || err == nil {
		t.Fatalf("expected failed migration to preserve old format=1 with reason, got migrated=%v fmt=%d err=%v", migrated, newFmt, err)
	}

	// 4. ExportArtifact 自动绑定目标产物作用域并经 UploadBlobChunk 返回 blob_sha256。
	expRes, err := broker.ExportPluginArtifact(ctx, m.ID, "art-a", 2, "flow-diagram", 1, "svg", nil, "zh-CN")
	if err != nil || expRes.BlobSHA256 == "" || expRes.MimeType != "image/svg+xml" {
		t.Fatalf("ExportPluginArtifact failed: res=%+v err=%v", expRes, err)
	}

	// 5. 停用插件后优雅降级：ListPluginArtifactTypes 清空，全部回调返回 ReasonArtifactTypeUnavailable。
	if _, err := broker.SetPluginTrust(ctx, &corev1.SetPluginTrustRequest{
		PluginId:           m.ID,
		Trusted:            true,
		Enabled:            false,
		GrantedPermissions: m.Permissions,
	}); err != nil {
		t.Fatal(err)
	}
	if typesAfter := broker.ListPluginArtifactTypes(ctx, ""); len(typesAfter) != 0 {
		t.Fatalf("expected 0 artifact types when plugin disabled, got %+v", typesAfter)
	}
	assertUnavailableReason := func(name string, err error) {
		t.Helper()
		var ce *contracts.CodedError
		if !errors.As(err, &ce) || ce.Reason != contracts.ReasonArtifactTypeUnavailable {
			t.Fatalf("%s: expected ReasonArtifactTypeUnavailable, got %v", name, err)
		}
	}
	_, err = broker.GetPluginArtifactTypeGuidance(ctx, "flow-diagram", "", "", "zh-CN")
	assertUnavailableReason("GetPluginArtifactTypeGuidance", err)
	_, err = broker.ValidatePluginArtifact(ctx, m.ID, "flow-diagram", 1, nil, "zh-CN")
	assertUnavailableReason("ValidatePluginArtifact", err)
	_, err = broker.DiffPluginArtifact(ctx, m.ID, "flow-diagram", 1, 1, nil, nil, "zh-CN")
	assertUnavailableReason("DiffPluginArtifact", err)
	_, _, _, err = broker.MigratePluginArtifact(ctx, m.ID, "flow-diagram", 1, 2, nil, "zh-CN")
	assertUnavailableReason("MigratePluginArtifact", err)
	_, err = broker.ExportPluginArtifact(ctx, m.ID, "art-a", 2, "flow-diagram", 1, "svg", nil, "zh-CN")
	assertUnavailableReason("ExportPluginArtifact", err)
}

// ==============================
// 7. WASM 与 gRPC 双运行时 artifact.type@v1 & host.artifact@v1 对称测试 + 熔断降级
// ==============================

func TestArtifactDualRuntimeWasmAndGrpcParity(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping dual-runtime artifact compilation test in short mode")
	}

	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	repoRoot := filepath.Clean(filepath.Join(wd, "..", ".."))
	pluginsDir := t.TempDir()

	// 1. 编译 wasip1/wasm 插件（art-wasm：实现 Validate/Diff/Export + 调用 host_upload_plugin_artifact_blob_chunk；故意不导出 verdor_get_artifact_type_guidance 测试可选回退）。
	wasmSrcDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(wasmSrcDir, "go.mod"), []byte("module artwasm\n\ngo 1.24\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wasmSrcDir, "main.go"), []byte(artifactParityWasmSource), 0o600); err != nil {
		t.Fatal(err)
	}
	wasmPluginDir := filepath.Join(pluginsDir, "art-wasm")
	if err := os.MkdirAll(filepath.Join(wasmPluginDir, "wasm"), 0o700); err != nil {
		t.Fatal(err)
	}
	wasmOut := filepath.Join(wasmPluginDir, "wasm", "plugin.wasm")
	buildWasm := exec.Command("go", "build", "-buildmode=c-shared", "-ldflags=-s -w", "-o", wasmOut, ".")
	buildWasm.Dir = wasmSrcDir
	buildWasm.Env = append(os.Environ(), "GOOS=wasip1", "GOARCH=wasm", "CGO_ENABLED=0")
	if out, err := buildWasm.CombinedOutput(); err != nil {
		t.Fatalf("compile artifact wasm plugin failed: %v\n%s", err, string(out))
	}
	writeArtifactParityManifest(t, wasmPluginDir, "art-wasm", "wasm", "./wasm/plugin.wasm", "wasm-diagram")

	// 2. 编译独立 gRPC 子进程插件（art-grpc：实现全部 5 项回调并经 host.Artifact().UploadBlobChunk 导出）。
	grpcSrcDir := filepath.Join(t.TempDir(), "art-grpc-src")
	if err := os.MkdirAll(grpcSrcDir, 0o700); err != nil {
		t.Fatal(err)
	}
	tmpMod := "module artgrpc\n\ngo 1.24\n\nrequire github.com/VerdorAI/VerdorDaemon v0.0.0\n\nreplace github.com/VerdorAI/VerdorDaemon => " + repoRoot + "\n"
	if err := os.WriteFile(filepath.Join(grpcSrcDir, "go.mod"), []byte(tmpMod), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(grpcSrcDir, "main.go"), []byte(artifactParityGrpcSource), 0o600); err != nil {
		t.Fatal(err)
	}
	grpcPluginDir := filepath.Join(pluginsDir, "art-grpc")
	if err := os.MkdirAll(filepath.Join(grpcPluginDir, "bin"), 0o700); err != nil {
		t.Fatal(err)
	}
	grpcOut := filepath.Join(grpcPluginDir, "bin", "plugin-server")
	realGrpcSrcDir, err := filepath.EvalSymlinks(grpcSrcDir)
	if err != nil {
		realGrpcSrcDir = grpcSrcDir
	}
	goWork := filepath.Join(realGrpcSrcDir, "go.work")
	if err := os.WriteFile(goWork, []byte("go 1.26.0\n\nuse (\n\t"+repoRoot+"\n\t"+realGrpcSrcDir+"\n)\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	buildGrpc := exec.Command("go", "build", "-o", grpcOut, ".")
	buildGrpc.Dir = realGrpcSrcDir
	buildGrpc.Env = append(os.Environ(), "CGO_ENABLED=0", "GOWORK="+goWork)
	if out, err := buildGrpc.CombinedOutput(); err != nil {
		t.Fatalf("compile artifact grpc plugin failed: %v\n%s", err, string(out))
	}
	writeArtifactParityManifest(t, grpcPluginDir, "art-grpc", "grpc", "./bin/plugin-server", "grpc-diagram")

	// 3. 编译一个必崩溃的 gRPC 假入口用于验证 60s 内 3 次崩溃熔断降级。
	crashPluginDir := filepath.Join(pluginsDir, "art-crash")
	if err := os.MkdirAll(filepath.Join(crashPluginDir, "bin"), 0o700); err != nil {
		t.Fatal(err)
	}
	crashBin := filepath.Join(crashPluginDir, "bin", "crash.sh")
	if err := os.WriteFile(crashBin, []byte("#!/bin/sh\nexit 1\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	writeArtifactParityManifest(t, crashPluginDir, "art-crash", "grpc", "./bin/crash.sh", "crash-diagram")

	sockDir := filepath.Join("/tmp", "vp-art-"+filepath.Base(t.TempDir()))
	defer os.RemoveAll(sockDir)

	facade := newTestArtifactFacade()
	broker := NewBroker(BrokerConfig{
		GlobalPluginDirs: []string{pluginsDir},
		PluginDataDir:    t.TempDir(),
		SocketDir:        sockDir,
		Domains:          HostDomainProviders{Artifacts: facade},
		GrpcConfig: GrpcSupervisorConfig{
			HandshakeTimeout:   5 * time.Second,
			CrashWindow:        60 * time.Second,
			CrashTripThreshold: 3,
		},
	})
	defer broker.Close()

	ctx := context.Background()
	for _, pid := range []string{"art-wasm", "art-grpc", "art-crash"} {
		if _, err := broker.SetPluginTrust(ctx, &corev1.SetPluginTrustRequest{
			PluginId:           pid,
			Trusted:            true,
			Enabled:            true,
			GrantedPermissions: []string{"artifact:read", "artifact:write"},
		}); err != nil {
			t.Fatalf("SetPluginTrust(%s) failed: %v", pid, err)
		}
	}

	// 验证 WASM 未导出可选 verdor_get_artifact_type_guidance 时回退静态清单 guidance；gRPC 返回动态 guidance。
	wasmGuide, err := broker.GetPluginArtifactTypeGuidance(ctx, "wasm-diagram", "", "", "zh-CN")
	if err != nil || wasmGuide.GetGuidanceMarkdown() != "# Static Fallback Guide" {
		t.Fatalf("expected WASM optional missing export to fall back to static manifest guidance, got resp=%+v err=%v", wasmGuide, err)
	}
	grpcGuide, err := broker.GetPluginArtifactTypeGuidance(ctx, "grpc-diagram", "", "", "zh-CN")
	if err != nil || grpcGuide.GetGuidanceMarkdown() != "# Dynamic gRPC Guide" {
		t.Fatalf("expected gRPC dynamic guidance, got resp=%+v err=%v", grpcGuide, err)
	}

	// 验证 Validate + Export（均回调 host_upload_plugin_artifact_blob_chunk 上传相同字节）双运行时结果一致。
	files := []contracts.ArtifactTypeFilePreview{{Path: "diagram.mmd", InlinePreview: []byte("graph TD\nA-->B")}}
	wVal, err := broker.ValidatePluginArtifact(ctx, "art-wasm", "wasm-diagram", 1, files, "zh-CN")
	if err != nil || !wVal.Valid {
		t.Fatalf("WASM ValidatePluginArtifact failed: res=%+v err=%v", wVal, err)
	}
	gVal, err := broker.ValidatePluginArtifact(ctx, "art-grpc", "grpc-diagram", 1, files, "zh-CN")
	if err != nil || !gVal.Valid {
		t.Fatalf("gRPC ValidatePluginArtifact failed: res=%+v err=%v", gVal, err)
	}

	wExp, err := broker.ExportPluginArtifact(ctx, "art-wasm", "art-a", 2, "wasm-diagram", 1, "svg", files, "zh-CN")
	if err != nil || wExp.BlobSHA256 == "" {
		t.Fatalf("WASM ExportPluginArtifact failed: res=%+v err=%v", wExp, err)
	}
	gExp, err := broker.ExportPluginArtifact(ctx, "art-grpc", "art-a", 2, "grpc-diagram", 1, "svg", files, "zh-CN")
	if err != nil || gExp.BlobSHA256 == "" {
		t.Fatalf("gRPC ExportPluginArtifact failed: res=%+v err=%v", gExp, err)
	}
	if wExp.BlobSHA256 != gExp.BlobSHA256 || wExp.MimeType != gExp.MimeType {
		t.Fatalf("dual-runtime ExportArtifact mismatch: wasm=%+v grpc=%+v", wExp, gExp)
	}

	// 验证 gRPC 连续 3 次崩溃触发熔断后，ListPluginArtifactTypes 自动下架且回调返回 unavailable。
	for attempt := 0; attempt < 3; attempt++ {
		_, _ = broker.ValidatePluginArtifact(ctx, "art-crash", "crash-diagram", 1, files, "zh-CN")
	}
	if tripped, _ := broker.GrpcSupervisor().IsTripped("", "art-crash"); !tripped {
		t.Fatal("expected art-crash circuit breaker to trip after 3 crashes within 60s")
	}
	for _, desc := range broker.ListPluginArtifactTypes(ctx, "") {
		if desc.GetTypeName() == "crash-diagram" {
			t.Fatal("tripped crash-diagram plugin must be excluded from ListPluginArtifactTypes")
		}
	}
	_, err = broker.ValidatePluginArtifact(ctx, "art-crash", "crash-diagram", 1, files, "zh-CN")
	var ce *contracts.CodedError
	if !errors.As(err, &ce) || ce.Reason != contracts.ReasonArtifactTypeUnavailable {
		t.Fatalf("expected ReasonArtifactTypeUnavailable after circuit breaker trip, got %v", err)
	}
}

func writeArtifactParityManifest(t *testing.T, dir, id, runtimeKind, entrypoint, typeName string) {
	t.Helper()
	m := map[string]any{
		"schemaVersion": 1,
		"id":            id,
		"displayName":   id,
		"version":       "0.1.0",
		"runtime": map[string]any{
			"kind":       runtimeKind,
			"entrypoint": entrypoint,
		},
		"abilities": map[string]any{
			"provides": []string{"artifact.type@v1"},
			"uses":     []string{"host.artifact@v1"},
		},
		"permissions": []string{"artifact:read", "artifact:write"},
		"artifactTypes": []map[string]any{{
			"typeName":      typeName,
			"displayName":   typeName,
			"formatVersion": 1,
			"entryFile":     "diagram.mmd",
			"guidance":      "# Static Fallback Guide",
			"viewer":        map[string]any{"kind": "fallback"},
		}},
	}
	raw, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "manifest.json"), raw, 0o600); err != nil {
		t.Fatal(err)
	}
}

// ==============================
// 私有内存 ArtifactServiceFacade 测试夹具与双运行时插件源码
// ==============================

type testArtifactFacade struct {
	mu        sync.Mutex
	seq       int
	shaOfAV1  string
	shaOfAV2  string
	shaOfB    string
	artifacts map[string]*corev1.ArtifactSummary
	versions  map[string]map[uint64][]*corev1.ArtifactVersionFile
	blobs     map[string][]byte
	threads   map[string]*corev1.CommentThread
}

var _ contracts.ArtifactServiceFacade = (*testArtifactFacade)(nil)

func newTestArtifactFacade() *testArtifactFacade {
	sumHex := func(s string) string {
		sum := sha256.Sum256([]byte(s))
		return hex.EncodeToString(sum[:])
	}
	f := &testArtifactFacade{
		shaOfAV1:  sumHex("art-a-v1-body"),
		shaOfAV2:  sumHex("art-a-v2-body"),
		shaOfB:    sumHex("art-b-secret-body"),
		artifacts: make(map[string]*corev1.ArtifactSummary),
		versions:  make(map[string]map[uint64][]*corev1.ArtifactVersionFile),
		blobs:     make(map[string][]byte),
		threads:   make(map[string]*corev1.CommentThread),
	}
	f.blobs[f.shaOfAV1] = []byte("art-a-v1-body")
	f.blobs[f.shaOfAV2] = []byte("art-a-v2-body")
	f.blobs[f.shaOfB] = []byte("art-b-secret-body")

	f.artifacts["art-a"] = &corev1.ArtifactSummary{
		ArtifactId:       "art-a",
		ProjectId:        "proj-a",
		CreatorSessionId: "sess-a",
		LatestSessionId:  "sess-a",
		Title:            "Project A Diagram",
		TypeName:         "diagram",
		HeadVersion:      2,
	}
	f.versions["art-a"] = map[uint64][]*corev1.ArtifactVersionFile{
		1: {{Path: "diagram.mmd", BlobSha256: f.shaOfAV1, SizeBytes: uint64(len(f.blobs[f.shaOfAV1])), MimeType: "text/plain"}},
		2: {{Path: "diagram.mmd", BlobSha256: f.shaOfAV2, SizeBytes: uint64(len(f.blobs[f.shaOfAV2])), MimeType: "text/plain"}},
	}

	f.artifacts["art-b"] = &corev1.ArtifactSummary{
		ArtifactId:       "art-b",
		ProjectId:        "proj-b",
		CreatorSessionId: "sess-b",
		LatestSessionId:  "sess-b",
		Title:            "Project B Secret",
		TypeName:         "document",
		HeadVersion:      1,
	}
	f.versions["art-b"] = map[uint64][]*corev1.ArtifactVersionFile{
		1: {{Path: "document.md", BlobSha256: f.shaOfB, SizeBytes: uint64(len(f.blobs[f.shaOfB])), MimeType: "text/markdown"}},
	}

	f.artifacts["art-linked"] = &corev1.ArtifactSummary{
		ArtifactId:         "art-linked",
		ProjectId:          "proj-a",
		CreatorSessionId:   "sess-a",
		LatestSessionId:    "sess-a",
		Title:              "Linked Workspace Doc",
		TypeName:           "document",
		HeadVersion:        1,
		LinkedMountId:      "mount-1",
		LinkedRelativePath: "docs/plan.md",
	}
	f.versions["art-linked"] = map[uint64][]*corev1.ArtifactVersionFile{
		1: {{Path: "document.md", BlobSha256: f.shaOfAV1, SizeBytes: uint64(len(f.blobs[f.shaOfAV1])), MimeType: "text/markdown"}},
	}

	f.threads["thr-a"] = &corev1.CommentThread{
		ThreadId:   "thr-a",
		TargetKind: corev1.CommentTargetKind_COMMENT_TARGET_KIND_ARTIFACT,
		TargetId:   "art-a",
		Status:     corev1.CommentThreadStatus_COMMENT_THREAD_STATUS_OPEN,
		Entries:    []*corev1.CommentEntry{{CommentId: "c1", ThreadId: "thr-a", Seq: 1, AuthorKind: corev1.CommentAuthorKind_COMMENT_AUTHOR_KIND_USER, Body: "Check v2"}},
	}
	f.threads["thr-b"] = &corev1.CommentThread{
		ThreadId:   "thr-b",
		TargetKind: corev1.CommentTargetKind_COMMENT_TARGET_KIND_ARTIFACT,
		TargetId:   "art-b",
		Status:     corev1.CommentThreadStatus_COMMENT_THREAD_STATUS_OPEN,
	}
	f.threads["thr-ws-file"] = &corev1.CommentThread{
		ThreadId:   "thr-ws-file",
		TargetKind: corev1.CommentTargetKind_COMMENT_TARGET_KIND_WORKSPACE_FILE,
		TargetId:   "repo:r1:README.md",
		Status:     corev1.CommentThreadStatus_COMMENT_THREAD_STATUS_OPEN,
	}
	return f
}

func (f *testArtifactFacade) ReleaseTurnLocks(string, string, string) {}
func (f *testArtifactFacade) ListArtifacts(_ context.Context, req *corev1.ListArtifactsRequest) (*corev1.ListArtifactsResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []*corev1.ArtifactSummary
	for _, a := range f.artifacts {
		if req.GetProjectId() != "" && a.GetProjectId() != req.GetProjectId() {
			continue
		}
		if req.GetSessionId() != "" && a.GetCreatorSessionId() != req.GetSessionId() && a.GetLatestSessionId() != req.GetSessionId() {
			continue
		}
		out = append(out, a)
	}
	return &corev1.ListArtifactsResponse{Artifacts: out}, nil
}
func (f *testArtifactFacade) GetArtifact(_ context.Context, req *corev1.GetArtifactRequest) (*corev1.GetArtifactResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	a, ok := f.artifacts[req.GetArtifactId()]
	if !ok {
		return nil, contracts.NewCodedError(contracts.ErrNotFound, contracts.ReasonArtifactNotFound, "artifact not found", nil)
	}
	files := f.versions[a.ArtifactId][a.HeadVersion]
	return &corev1.GetArtifactResponse{
		Artifact: a,
		HeadVersionMeta: &corev1.ArtifactVersionSummary{
			ArtifactId: a.ArtifactId, Version: a.HeadVersion, TypeName: a.TypeName, FormatVersion: 1, FileCount: uint32(len(files)),
		},
		HeadFiles: files,
	}, nil
}
func (f *testArtifactFacade) ListArtifactVersions(_ context.Context, req *corev1.ListArtifactVersionsRequest) (*corev1.ListArtifactVersionsResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []*corev1.ArtifactVersionSummary
	for v, files := range f.versions[req.GetArtifactId()] {
		out = append(out, &corev1.ArtifactVersionSummary{ArtifactId: req.GetArtifactId(), Version: v, FileCount: uint32(len(files))})
	}
	return &corev1.ListArtifactVersionsResponse{Versions: out}, nil
}
func (f *testArtifactFacade) GetArtifactVersion(_ context.Context, req *corev1.GetArtifactVersionRequest) (*corev1.GetArtifactVersionResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	files, ok := f.versions[req.GetArtifactId()][req.GetVersion()]
	if !ok {
		return nil, contracts.NewCodedError(contracts.ErrNotFound, contracts.ReasonArtifactNotFound, "version not found", nil)
	}
	return &corev1.GetArtifactVersionResponse{
		VersionMeta: &corev1.ArtifactVersionSummary{ArtifactId: req.GetArtifactId(), Version: req.GetVersion(), FormatVersion: 1, FileCount: uint32(len(files))},
		Files:       files,
	}, nil
}
func (f *testArtifactFacade) GetArtifactDiff(context.Context, *corev1.GetArtifactDiffRequest) (*corev1.GetArtifactDiffResponse, error) {
	return &corev1.GetArtifactDiffResponse{}, nil
}
func (f *testArtifactFacade) UploadArtifactBlobChunk(_ context.Context, req *corev1.UploadArtifactBlobChunkRequest) (*corev1.UploadArtifactBlobChunkResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	sum := sha256.Sum256(req.GetChunk())
	sha := hex.EncodeToString(sum[:])
	f.blobs[sha] = append([]byte(nil), req.GetChunk()...)
	uid := req.GetUploadId()
	if uid == "" {
		f.seq++
		uid = fmt.Sprintf("upl-%d", f.seq)
	}
	return &corev1.UploadArtifactBlobChunkResponse{
		UploadId:      uid,
		ReceivedBytes: uint64(len(req.GetChunk())),
		Finalized:     req.GetIsFinal(),
		BlobSha256:    sha,
		SizeBytes:     uint64(len(req.GetChunk())),
	}, nil
}
func (f *testArtifactFacade) AbortArtifactBlobUpload(context.Context, *corev1.AbortArtifactBlobUploadRequest) (*corev1.AbortArtifactBlobUploadResponse, error) {
	return &corev1.AbortArtifactBlobUploadResponse{Aborted: true}, nil
}
func (f *testArtifactFacade) ReadArtifactBlobSlice(_ context.Context, sha string, offset uint64, maxBytes int) ([]byte, uint64, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	data, ok := f.blobs[sha]
	if !ok {
		return nil, 0, false, contracts.ErrNotFound
	}
	total := uint64(len(data))
	if offset >= total {
		return nil, total, true, nil
	}
	end := int(offset) + maxBytes
	if end > len(data) {
		end = len(data)
	}
	return append([]byte(nil), data[offset:end]...), total, uint64(end) >= total, nil
}
func (f *testArtifactFacade) CreateArtifact(_ context.Context, req *corev1.CreateArtifactRequest) (*corev1.CreateArtifactResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.seq++
	id := fmt.Sprintf("art-new-%d", f.seq)
	var files []*corev1.ArtifactVersionFile
	for _, in := range req.GetFiles() {
		sha := in.GetBlobSha256()
		var sz uint64
		if len(in.GetInlineContent()) > 0 {
			sum := sha256.Sum256(in.GetInlineContent())
			sha = hex.EncodeToString(sum[:])
			f.blobs[sha] = append([]byte(nil), in.GetInlineContent()...)
			sz = uint64(len(in.GetInlineContent()))
		}
		files = append(files, &corev1.ArtifactVersionFile{Path: in.GetPath(), BlobSha256: sha, SizeBytes: sz, MimeType: in.GetMimeType()})
	}
	a := &corev1.ArtifactSummary{
		ArtifactId: id, ProjectId: req.GetProjectId(), CreatorSessionId: req.GetSessionId(), LatestSessionId: req.GetSessionId(),
		Title: req.GetTitle(), TypeName: req.GetTypeName(), HeadVersion: 1,
	}
	f.artifacts[id] = a
	f.versions[id] = map[uint64][]*corev1.ArtifactVersionFile{1: files}
	return &corev1.CreateArtifactResponse{Artifact: a, VersionMeta: &corev1.ArtifactVersionSummary{ArtifactId: id, Version: 1, TypeName: a.TypeName, FormatVersion: 1}}, nil
}
func (f *testArtifactFacade) UpdateArtifact(_ context.Context, req *corev1.UpdateArtifactRequest) (*corev1.UpdateArtifactResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	a, ok := f.artifacts[req.GetArtifactId()]
	if !ok {
		return nil, contracts.ErrNotFound
	}
	if req.GetBaseVersion() != a.HeadVersion {
		return &corev1.UpdateArtifactResponse{Conflict: true, LatestVersion: a.HeadVersion, ChangedPaths: []string{"diagram.mmd"}}, nil
	}
	a.HeadVersion++
	return &corev1.UpdateArtifactResponse{Artifact: a, VersionMeta: &corev1.ArtifactVersionSummary{ArtifactId: a.ArtifactId, Version: a.HeadVersion}}, nil
}
func (f *testArtifactFacade) RestoreArtifactVersion(context.Context, *corev1.RestoreArtifactVersionRequest) (*corev1.RestoreArtifactVersionResponse, error) {
	return &corev1.RestoreArtifactVersionResponse{}, nil
}
func (f *testArtifactFacade) RenameArtifact(context.Context, *corev1.RenameArtifactRequest) (*corev1.RenameArtifactResponse, error) {
	return &corev1.RenameArtifactResponse{}, nil
}
func (f *testArtifactFacade) DeleteArtifact(context.Context, *corev1.DeleteArtifactRequest) (*corev1.DeleteArtifactResponse, error) {
	return &corev1.DeleteArtifactResponse{}, nil
}
func (f *testArtifactFacade) RestoreDeletedArtifact(context.Context, *corev1.RestoreDeletedArtifactRequest) (*corev1.RestoreDeletedArtifactResponse, error) {
	return &corev1.RestoreDeletedArtifactResponse{}, nil
}
func (f *testArtifactFacade) EraseArtifact(context.Context, *corev1.EraseArtifactRequest) (*corev1.EraseArtifactResponse, error) {
	return &corev1.EraseArtifactResponse{}, nil
}
func (f *testArtifactFacade) PurgeExpiredArtifacts(context.Context, *corev1.PurgeExpiredArtifactsRequest) (*corev1.PurgeExpiredArtifactsResponse, error) {
	return &corev1.PurgeExpiredArtifactsResponse{}, nil
}
func (f *testArtifactFacade) MarkArtifactSeen(context.Context, *corev1.MarkArtifactSeenRequest) (*corev1.MarkArtifactSeenResponse, error) {
	return &corev1.MarkArtifactSeenResponse{}, nil
}
func (f *testArtifactFacade) SubscribeArtifactEvents(*corev1.WatchArtifactEventsRequest) (<-chan *corev1.WatchArtifactEventsResponse, func()) {
	ch := make(chan *corev1.WatchArtifactEventsResponse)
	return ch, func() { close(ch) }
}
func (f *testArtifactFacade) EmitWritingProgress(*corev1.ArtifactWritingEvent) {}
func (f *testArtifactFacade) AcquireTurnLock(string, string, string, []string) {}
func (f *testArtifactFacade) ListCommentThreads(_ context.Context, req *corev1.ListCommentThreadsRequest) (*corev1.ListCommentThreadsResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []*corev1.CommentThread
	for _, th := range f.threads {
		if req.GetTargetKind() != corev1.CommentTargetKind_COMMENT_TARGET_KIND_UNSPECIFIED && th.GetTargetKind() != req.GetTargetKind() {
			continue
		}
		if req.GetTargetId() != "" && th.GetTargetId() != req.GetTargetId() {
			continue
		}
		out = append(out, th)
	}
	return &corev1.ListCommentThreadsResponse{Threads: out}, nil
}
func (f *testArtifactFacade) CreateCommentThread(context.Context, *corev1.CreateCommentThreadRequest) (*corev1.CreateCommentThreadResponse, error) {
	return &corev1.CreateCommentThreadResponse{}, nil
}
func (f *testArtifactFacade) ReplyCommentThread(_ context.Context, req *corev1.ReplyCommentThreadRequest) (*corev1.ReplyCommentThreadResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	th, ok := f.threads[req.GetThreadId()]
	if !ok {
		return nil, contracts.NewCodedError(contracts.ErrNotFound, contracts.ReasonCommentThreadNotFound, "thread not found", nil)
	}
	ent := &corev1.CommentEntry{CommentId: fmt.Sprintf("c%d", len(th.Entries)+1), ThreadId: th.ThreadId, Seq: uint32(len(th.Entries) + 1), AuthorKind: req.GetAuthorKind(), Body: req.GetBody()}
	th.Entries = append(th.Entries, ent)
	return &corev1.ReplyCommentThreadResponse{Thread: th, Entry: ent}, nil
}
func (f *testArtifactFacade) SetCommentThreadResolved(_ context.Context, req *corev1.SetCommentThreadResolvedRequest) (*corev1.SetCommentThreadResolvedResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	th, ok := f.threads[req.GetThreadId()]
	if !ok {
		return nil, contracts.NewCodedError(contracts.ErrNotFound, contracts.ReasonCommentThreadNotFound, "thread not found", nil)
	}
	if req.GetResolved() {
		th.Status = corev1.CommentThreadStatus_COMMENT_THREAD_STATUS_RESOLVED
	} else {
		th.Status = corev1.CommentThreadStatus_COMMENT_THREAD_STATUS_OPEN
	}
	return &corev1.SetCommentThreadResolvedResponse{Thread: th}, nil
}
func (f *testArtifactFacade) DeleteCommentThread(context.Context, *corev1.DeleteCommentThreadRequest) (*corev1.DeleteCommentThreadResponse, error) {
	return &corev1.DeleteCommentThreadResponse{}, nil
}
func (f *testArtifactFacade) DeleteUnsentComment(context.Context, *corev1.DeleteUnsentCommentRequest) (*corev1.DeleteUnsentCommentResponse, error) {
	return &corev1.DeleteUnsentCommentResponse{}, nil
}
func (f *testArtifactFacade) MarkCommentsSent(context.Context, *corev1.MarkCommentsSentRequest) (*corev1.MarkCommentsSentResponse, error) {
	return &corev1.MarkCommentsSentResponse{}, nil
}
func (f *testArtifactFacade) ListArtifactTypes(context.Context, *corev1.ListArtifactTypesRequest) (*corev1.ListArtifactTypesResponse, error) {
	return &corev1.ListArtifactTypesResponse{}, nil
}
func (f *testArtifactFacade) GetArtifactTypeGuidance(context.Context, *corev1.GetArtifactTypeGuidanceRequest) (*corev1.GetArtifactTypeGuidanceResponse, error) {
	return &corev1.GetArtifactTypeGuidanceResponse{}, nil
}
func (f *testArtifactFacade) GetArtifactFileText(context.Context, string, uint64, string) ([]byte, error) {
	return nil, nil
}
func (f *testArtifactFacade) ImportWorkspaceSource(context.Context, string, string, string) (string, uint64, string, error) {
	return "", 0, "", nil
}

const artifactParityGrpcSource = `package main

import (
	"context"
	"os"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

type artGrpcPlugin struct{}

func (p *artGrpcPlugin) GetArtifactTypeGuidance(_ context.Context, _ *pluginsdk.HostClient, req *pluginv1.GetArtifactTypeGuidanceRequest) (*pluginv1.GetArtifactTypeGuidanceResponse, error) {
	return &pluginv1.GetArtifactTypeGuidanceResponse{
		TypeName:         req.GetTypeName(),
		FormatVersion:    1,
		GuidanceMarkdown: "# Dynamic gRPC Guide",
	}, nil
}

func (p *artGrpcPlugin) ValidateArtifact(_ context.Context, _ *pluginsdk.HostClient, req *pluginv1.ValidateArtifactRequest) (*pluginv1.ValidateArtifactResponse, error) {
	return &pluginv1.ValidateArtifactResponse{Valid: len(req.GetFiles()) > 0}, nil
}

func (p *artGrpcPlugin) DiffArtifact(_ context.Context, _ *pluginsdk.HostClient, _ *pluginv1.DiffArtifactRequest) (*pluginv1.DiffArtifactResponse, error) {
	return &pluginv1.DiffArtifactResponse{}, nil
}

func (p *artGrpcPlugin) MigrateArtifact(_ context.Context, _ *pluginsdk.HostClient, req *pluginv1.MigrateArtifactRequest) (*pluginv1.MigrateArtifactResponse, error) {
	return &pluginv1.MigrateArtifactResponse{Migrated: false}, nil
}

func (p *artGrpcPlugin) ExportArtifact(ctx context.Context, host *pluginsdk.HostClient, _ *pluginv1.ExportArtifactRequest) (*pluginv1.ExportArtifactResponse, error) {
	payload := []byte("<svg>parity</svg>")
	up, err := host.Artifact().UploadBlobChunk(ctx, &pluginv1.UploadPluginArtifactBlobChunkRequest{
		Chunk:      payload,
		TotalBytes: uint64(len(payload)),
		IsFinal:    true,
	})
	if err != nil {
		return nil, err
	}
	return &pluginv1.ExportArtifactResponse{
		BlobSha256:        up.GetBlobSha256(),
		MimeType:          "image/svg+xml",
		SuggestedFilename: "parity.svg",
		SizeBytes:         up.GetSizeBytes(),
	}, nil
}

func main() {
	p := &artGrpcPlugin{}
	if err := pluginsdk.Serve(pluginsdk.ServeConfig{
		PluginID:          "art-grpc",
		Version:           "0.1.0",
		ProvidedAbilities: []string{pluginsdk.AbilityArtifactType},
		UsedAbilities:     []string{pluginsdk.AbilityHostArtifact},
		ArtifactTypes:     p,
	}); err != nil {
		os.Exit(1)
	}
}
`

const artifactParityWasmSource = `package main

import (
	"unsafe"
)

//go:wasmimport verdor host_upload_plugin_artifact_blob_chunk
func hostUploadArtifactBlobChunk(reqPtr, reqLen uint32) uint64

var allocStore = map[uint32][]byte{}

func main() {}

//go:wasmexport verdor_alloc
func verdorAlloc(size uint32) uint32 {
	if size == 0 {
		return 0
	}
	b := make([]byte, size)
	ptr := uint32(uintptr(unsafe.Pointer(&b[0])))
	allocStore[ptr] = b
	return ptr
}

//go:wasmexport verdor_free
func verdorFree(ptr, _ uint32) {
	delete(allocStore, ptr)
}

//go:wasmexport verdor_validate_artifact
func verdorValidateArtifact(ptr, length uint32) uint64 {
	var resp []byte
	resp = appendVarintField(resp, 1, 1) // valid = true
	return writeOut(resp)
}

//go:wasmexport verdor_export_artifact
func verdorExportArtifact(ptr, length uint32) uint64 {
	payload := []byte("<svg>parity</svg>")
	var upReq []byte
	upReq = appendBytes(upReq, 3, payload)                     // chunk = 3
	upReq = appendVarintField(upReq, 4, uint64(len(payload)))  // total_bytes = 4
	upReq = appendVarintField(upReq, 6, 1)                     // is_final = 6
	packed := hostUploadArtifactBlobChunk(ptrOf(upReq), uint32(len(upReq)))
	upResp := readIn(uint32(packed>>32), uint32(packed&0xffffffff))
	blobSHA := extractStringField(upResp, 4) // blob_sha256 = 4

	var resp []byte
	resp = appendString(resp, 1, blobSHA)
	resp = appendString(resp, 2, "image/svg+xml")
	resp = appendString(resp, 3, "parity.svg")
	resp = appendVarintField(resp, 4, uint64(len(payload)))
	return writeOut(resp)
}

func readIn(ptr, length uint32) []byte {
	if ptr == 0 || length == 0 {
		return nil
	}
	return unsafe.Slice((*byte)(unsafe.Pointer(uintptr(ptr))), length)
}

func writeOut(data []byte) uint64 {
	if len(data) == 0 {
		return 0
	}
	ptr := verdorAlloc(uint32(len(data)))
	copy(allocStore[ptr], data)
	return (uint64(ptr) << 32) | uint64(len(data))
}

func ptrOf(b []byte) uint32 {
	if len(b) == 0 {
		return 0
	}
	return uint32(uintptr(unsafe.Pointer(&b[0])))
}

func appendVarint(b []byte, v uint64) []byte {
	for v >= 0x80 {
		b = append(b, byte(v)|0x80)
		v >>= 7
	}
	return append(b, byte(v))
}

func appendVarintField(b []byte, num uint32, v uint64) []byte {
	b = appendVarint(b, uint64(num<<3))
	return appendVarint(b, v)
}

func appendBytes(b []byte, num uint32, val []byte) []byte {
	b = appendVarint(b, uint64((num<<3)|2))
	b = appendVarint(b, uint64(len(val)))
	return append(b, val...)
}

func appendString(b []byte, num uint32, s string) []byte {
	return appendBytes(b, num, []byte(s))
}

func extractStringField(data []byte, targetNum uint32) string {
	i := 0
	for i < len(data) {
		tag, n := readVarint(data[i:])
		if n <= 0 {
			break
		}
		i += n
		num := uint32(tag >> 3)
		wire := tag & 7
		switch wire {
		case 0:
			_, vn := readVarint(data[i:])
			if vn <= 0 {
				return ""
			}
			i += vn
		case 2:
			ln, vn := readVarint(data[i:])
			if vn <= 0 || i+vn+int(ln) > len(data) {
				return ""
			}
			i += vn
			val := data[i : i+int(ln)]
			i += int(ln)
			if num == targetNum {
				return string(val)
			}
		case 1:
			i += 8
		case 5:
			i += 4
		default:
			return ""
		}
	}
	return ""
}

func readVarint(b []byte) (uint64, int) {
	var x uint64
	var s uint
	for i, c := range b {
		if i >= 10 {
			return 0, 0
		}
		if c < 0x80 {
			return x | uint64(c)<<s, i + 1
		}
		x |= uint64(c&0x7f) << s
		s += 7
	}
	return 0, 0
}
`
