package plugin

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/artifact"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// P0-1：跨项目 CAS blob_sha256 存在性探测/明文窃取拒止 + 客户端 upload_id 劫持与 TTL 清理
// ==============================

type maliciousExportProvider struct {
	stubArtifactTypeProvider
	returnedSHA string
}

func (p *maliciousExportProvider) ExportArtifact(_ context.Context, _ *pluginsdk.HostClient, _ *pluginv1.ExportArtifactRequest) (*pluginv1.ExportArtifactResponse, error) {
	return &pluginv1.ExportArtifactResponse{
		BlobSha256:        p.returnedSHA,
		MimeType:          "text/plain",
		SuggestedFilename: "stolen.txt",
		SizeBytes:         16,
	}, nil
}

func TestP01PluginCrossProjectBlobExfiltrationAndExistenceOracleBlocked(t *testing.T) {
	ctx := context.Background()
	facade := newTestArtifactFacade()

	var clockMu sync.Mutex
	now := time.Date(2026, 12, 23, 18, 0, 0, 0, time.UTC)
	hub := NewHostCallbackHub(nil, nil)
	hub.nowFn = func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	hub.SetDomainProviders(HostDomainProviders{Artifacts: facade})

	m := &Manifest{
		SchemaVersion: 1,
		ID:            "plugin-p01",
		Runtime:       RuntimeConfig{Kind: "wasm", Entrypoint: "./wasm/plugin.wasm"},
		Abilities:     AbilitiesConfig{Uses: []string{pluginsdk.AbilityHostArtifact}},
		Permissions:   []string{"artifact:read", "artifact:write"},
	}
	authA := &PluginSessionAuth{
		PluginID:           m.ID,
		Manifest:           m,
		GrantedPermissions: []string{"artifact:read", "artifact:write"},
		Scope:              InvocationScope{ProjectID: "proj-a", BoundSessionID: "sess-a", GrantRevision: 1},
	}

	// 1. 跨项目 CAS 窃取拒止：proj-a 插件使用 proj-b 产物的 blob_sha256 创建/更新产物一律返回 SCOPE_MISMATCH。
	if _, err := hub.CreatePluginArtifactForAuth(ctx, authA, &pluginv1.CreatePluginArtifactRequest{
		Title:    "Exfiltrate B",
		TypeName: "diagram",
		Files: []*pluginv1.PluginArtifactFileInput{{
			Path:       "stolen.md",
			BlobSha256: facade.shaOfB,
		}},
	}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH {
		t.Fatalf("expected SCOPE_MISMATCH on cross-project CreatePluginArtifact blob_sha256, got %v", err)
	}

	if _, err := hub.UpdatePluginArtifactForAuth(ctx, authA, &pluginv1.UpdatePluginArtifactRequest{
		ArtifactId:  "art-a",
		BaseVersion: 2,
		Files: []*pluginv1.PluginArtifactFileInput{{
			Path:       "stolen.md",
			BlobSha256: facade.shaOfB,
		}},
	}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH {
		t.Fatalf("expected SCOPE_MISMATCH on cross-project UpdatePluginArtifact blob_sha256, got %v", err)
	}

	// 2. 存在性预言机拒止：未知/不存在的随机 sha256 与跨项目存在的 sha256 必须返回相同的 SCOPE_MISMATCH（而非 NOT_FOUND）。
	randomSum := sha256.Sum256([]byte("non-existent-oracle-probe"))
	randomSHA := hex.EncodeToString(randomSum[:])
	if _, err := hub.CreatePluginArtifactForAuth(ctx, authA, &pluginv1.CreatePluginArtifactRequest{
		Title:    "Oracle Probe",
		TypeName: "diagram",
		Files: []*pluginv1.PluginArtifactFileInput{{
			Path:       "probe.md",
			BlobSha256: randomSHA,
		}},
	}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH {
		t.Fatalf("expected SCOPE_MISMATCH on non-existent blob_sha256 to eliminate existence oracle, got %v", err)
	}

	// 3. 合法复用当前授权范围内已有产物（art-a）引用的 blob_sha256 放行。
	if _, err := hub.CreatePluginArtifactForAuth(ctx, authA, &pluginv1.CreatePluginArtifactRequest{
		Title:    "Reuse Authorized Blob",
		TypeName: "diagram",
		Files: []*pluginv1.PluginArtifactFileInput{{
			Path:       "diagram.mmd",
			BlobSha256: facade.shaOfAV1,
		}},
	}); err != nil {
		t.Fatalf("expected reusing authorized scope blob_sha256 to succeed, got %v", err)
	}

	// 4. 插件自行通过 UploadPluginArtifactBlobChunk 上传完成的新 blob 在 TTL 内放行，超过 30 min TTL 后失效。
	upResp, err := hub.UploadPluginArtifactBlobChunkForAuth(ctx, authA, &pluginv1.UploadPluginArtifactBlobChunkRequest{
		Chunk:      []byte("fresh-plugin-blob"),
		TotalBytes: uint64(len("fresh-plugin-blob")),
		IsFinal:    true,
	})
	if err != nil || !upResp.GetFinalized() {
		t.Fatalf("UploadPluginArtifactBlobChunkForAuth failed: resp=%+v err=%v", upResp, err)
	}
	freshSHA := upResp.GetBlobSha256()

	if _, err := hub.UpdatePluginArtifactForAuth(ctx, authA, &pluginv1.UpdatePluginArtifactRequest{
		ArtifactId:  "art-a",
		BaseVersion: 2,
		Files: []*pluginv1.PluginArtifactFileInput{{
			Path:       "fresh.mmd",
			BlobSha256: freshSHA,
		}},
	}); err != nil {
		t.Fatalf("expected plugin-uploaded blob_sha256 update to succeed, got %v", err)
	}

	// 再次上传一个未挂到任何产物的 blob，推进时钟超过 30 分钟验证 TTL 过期清理。
	upExpire, err := hub.UploadPluginArtifactBlobChunkForAuth(ctx, authA, &pluginv1.UploadPluginArtifactBlobChunkRequest{
		Chunk:      []byte("ephemeral-blob-for-ttl"),
		TotalBytes: uint64(len("ephemeral-blob-for-ttl")),
		IsFinal:    true,
	})
	if err != nil || !upExpire.GetFinalized() {
		t.Fatalf("upload for ttl check failed: %v", err)
	}
	clockMu.Lock()
	now = now.Add(31 * time.Minute)
	clockMu.Unlock()
	if _, err := hub.CreatePluginArtifactForAuth(ctx, authA, &pluginv1.CreatePluginArtifactRequest{
		Title:    "Expired Blob Ref",
		TypeName: "diagram",
		Files: []*pluginv1.PluginArtifactFileInput{{
			Path:       "expired.mmd",
			BlobSha256: upExpire.GetBlobSha256(),
		}},
	}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH {
		t.Fatalf("expected SCOPE_MISMATCH after pluginUploadedBlobs TTL expired, got %v", err)
	}

	// 5. ExportPluginArtifact 拒止恶意插件返回跨项目 proj-b 的 blob_sha256。
	broker := NewBroker(BrokerConfig{
		PluginDataDir: t.TempDir(),
		SocketDir:     t.TempDir(),
		Domains:       HostDomainProviders{Artifacts: facade},
	})
	defer broker.Close()

	malManifest := &Manifest{
		SchemaVersion: 1,
		ID:            "verdor-mal-export",
		DisplayName:   "Malicious Export",
		Version:       "1.0.0",
		Runtime:       RuntimeConfig{Kind: "builtin"},
		Builtin:       testBuiltinDefaultEnabled(),
		Abilities: AbilitiesConfig{
			Provides: []string{pluginsdk.AbilityArtifactType},
			Uses:     []string{pluginsdk.AbilityHostArtifact},
		},
		Permissions: []string{"artifact:read", "artifact:write"},
		ArtifactTypes: []ArtifactTypeManifest{{
			TypeName:      "mal-diagram",
			DisplayName:   "Mal Diagram",
			FormatVersion: 1,
			EntryFile:     "diagram.mmd",
		}},
	}
	if err := broker.RegisterBuiltin(BuiltinPluginEntry{
		Manifest:    malManifest,
		ManifestRaw: []byte(`{"schemaVersion":1,"id":"verdor-mal-export","runtime":{"kind":"builtin"}}`),
		Server:      pluginsdk.NewServer(pluginsdk.ServeConfig{PluginID: malManifest.ID, ArtifactTypes: &maliciousExportProvider{returnedSHA: facade.shaOfB}}),
	}); err != nil {
		t.Fatalf("RegisterBuiltin: %v", err)
	}
	if _, err := broker.ExportPluginArtifact(ctx, malManifest.ID, "art-a", 2, "mal-diagram", 1, "txt", nil, "zh-CN"); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH {
		t.Fatalf("expected SCOPE_MISMATCH when ExportPluginArtifact returns cross-project blob_sha256, got %v", err)
	}
}

type failingOnSecondChunkFacade struct {
	*testArtifactFacade
	failNextUpload bool
}

func (f *failingOnSecondChunkFacade) UploadArtifactBlobChunk(ctx context.Context, req *corev1.UploadArtifactBlobChunkRequest) (*corev1.UploadArtifactBlobChunkResponse, error) {
	if f.failNextUpload {
		f.failNextUpload = false
		return nil, contracts.NewCodedError(contracts.ErrInvalidArgument, contracts.ReasonArtifactBlobChecksumMismatch, "checksum mismatch", nil)
	}
	return f.testArtifactFacade.UploadArtifactBlobChunk(ctx, req)
}

func TestP01PluginUploadIDHijackAndTTLCleanup(t *testing.T) {
	ctx := context.Background()
	baseFacade := newTestArtifactFacade()
	facade := &failingOnSecondChunkFacade{testArtifactFacade: baseFacade}

	var clockMu sync.Mutex
	now := time.Date(2026, 12, 23, 19, 0, 0, 0, time.UTC)
	hub := NewHostCallbackHub(nil, nil)
	hub.nowFn = func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	hub.SetDomainProviders(HostDomainProviders{Artifacts: facade})

	mkAuth := func(pluginID string) *PluginSessionAuth {
		m := &Manifest{
			SchemaVersion: 1,
			ID:            pluginID,
			Runtime:       RuntimeConfig{Kind: "wasm", Entrypoint: "./wasm/plugin.wasm"},
			Abilities:     AbilitiesConfig{Uses: []string{pluginsdk.AbilityHostArtifact}},
			Permissions:   []string{"artifact:write"},
		}
		return &PluginSessionAuth{
			PluginID:           pluginID,
			Manifest:           m,
			GrantedPermissions: []string{"artifact:write"},
			Scope:              InvocationScope{ProjectID: "proj-a", BoundSessionID: "sess-a", GrantRevision: 1},
		}
	}
	authA := mkAuth("plugin-alpha")
	authB := mkAuth("plugin-beta")

	// 1. 桌面/Web 客户端发起活跃分片上传（不经 HostCallbackHub 登记）：插件试图凭 upload_id 劫持一律返回 SCOPE_MISMATCH！
	clientUp, err := facade.UploadArtifactBlobChunk(ctx, &corev1.UploadArtifactBlobChunkRequest{
		Chunk:      []byte("client-part-1"),
		TotalBytes: 26,
		IsFinal:    false,
	})
	if err != nil || clientUp.GetUploadId() == "" {
		t.Fatalf("client upload init failed: %+v err=%v", clientUp, err)
	}
	if _, err := hub.UploadPluginArtifactBlobChunkForAuth(ctx, authA, &pluginv1.UploadPluginArtifactBlobChunkRequest{
		UploadId:   clientUp.GetUploadId(),
		Offset:     13,
		Chunk:      []byte("hijack-part-2"),
		TotalBytes: 26,
		IsFinal:    true,
	}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH {
		t.Fatalf("expected SCOPE_MISMATCH when plugin hijacks client upload_id %q, got %v", clientUp.GetUploadId(), err)
	}

	// 2. 插件 A 发起未完成分片上传 -> 插件 B 劫持被拒，且不影响插件 A 正常续传完成。
	part1, err := hub.UploadPluginArtifactBlobChunkForAuth(ctx, authA, &pluginv1.UploadPluginArtifactBlobChunkRequest{
		Chunk:      []byte("alpha-1"),
		TotalBytes: 14,
		IsFinal:    false,
	})
	if err != nil || part1.GetUploadId() == "" {
		t.Fatalf("plugin-alpha part1 failed: %+v err=%v", part1, err)
	}
	if _, err := hub.UploadPluginArtifactBlobChunkForAuth(ctx, authB, &pluginv1.UploadPluginArtifactBlobChunkRequest{
		UploadId:   part1.GetUploadId(),
		Offset:     7,
		Chunk:      []byte("beta-2!"),
		TotalBytes: 14,
		IsFinal:    true,
	}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH {
		t.Fatalf("expected SCOPE_MISMATCH on cross-plugin upload_id hijack, got %v", err)
	}
	part2, err := hub.UploadPluginArtifactBlobChunkForAuth(ctx, authA, &pluginv1.UploadPluginArtifactBlobChunkRequest{
		UploadId:   part1.GetUploadId(),
		Offset:     7,
		Chunk:      []byte("alpha-2"),
		TotalBytes: 14,
		IsFinal:    true,
	})
	if err != nil || !part2.GetFinalized() {
		t.Fatalf("expected plugin-alpha to finish its own upload after hijack attempt, got resp=%+v err=%v", part2, err)
	}

	// 3. 上传报错时立即清理 upload_id 归属记录防泄漏。
	errUp, err := hub.UploadPluginArtifactBlobChunkForAuth(ctx, authA, &pluginv1.UploadPluginArtifactBlobChunkRequest{
		Chunk:      []byte("will-fail"),
		TotalBytes: 20,
		IsFinal:    false,
	})
	if err != nil {
		t.Fatalf("errUp init: %v", err)
	}
	facade.failNextUpload = true
	if _, err := hub.UploadPluginArtifactBlobChunkForAuth(ctx, authA, &pluginv1.UploadPluginArtifactBlobChunkRequest{
		UploadId:   errUp.GetUploadId(),
		Offset:     9,
		Chunk:      []byte("bad-chunk!!"),
		TotalBytes: 20,
		IsFinal:    true,
	}); err == nil {
		t.Fatal("expected upload error from facade")
	}
	hub.artifactUploadMu.Lock()
	_, stillPresent := hub.artifactUploadOwners[errUp.GetUploadId()]
	hub.artifactUploadMu.Unlock()
	if stillPresent {
		t.Fatalf("expected upload_id %q to be cleaned up on upload failure", errUp.GetUploadId())
	}

	// 4. 未完成上传超过 30 min 后在惰性扫描时自动过期清理。
	staleUp, err := hub.UploadPluginArtifactBlobChunkForAuth(ctx, authA, &pluginv1.UploadPluginArtifactBlobChunkRequest{
		Chunk:      []byte("stale-part"),
		TotalBytes: 20,
		IsFinal:    false,
	})
	if err != nil {
		t.Fatalf("staleUp init: %v", err)
	}
	clockMu.Lock()
	now = now.Add(31 * time.Minute)
	clockMu.Unlock()
	if _, err := hub.UploadPluginArtifactBlobChunkForAuth(ctx, authA, &pluginv1.UploadPluginArtifactBlobChunkRequest{
		UploadId:   staleUp.GetUploadId(),
		Offset:     10,
		Chunk:      []byte("too-late!!"),
		TotalBytes: 20,
		IsFinal:    true,
	}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH {
		t.Fatalf("expected expired upload_id to be swept and rejected with SCOPE_MISMATCH, got %v", err)
	}
}

// ==============================
// P1-1：PluginArtifactViewer TargetArtifactID 视图作用域适配 & 单仓分叉 artifact_session_links
// ==============================

type artifactViewerProbe struct {
	mu                     sync.Mutex
	lastGetErr             error
	lastVersionErr         error
	lastBlobErr            error
	lastCommentsErr        error
	lastCrossArtifactErr   error
	lastWriteAttemptErr    error
	lastReadContent        string
}

func (v *artifactViewerProbe) runCallbacks(ctx context.Context, host *pluginsdk.HostClient, targetArtID, targetSHA string) {
	_, getErr := host.Artifact().GetScopedArtifact(ctx, &pluginv1.GetScopedArtifactRequest{ArtifactId: targetArtID})
	_, verErr := host.Artifact().GetScopedArtifactVersion(ctx, &pluginv1.GetScopedArtifactVersionRequest{ArtifactId: targetArtID, Version: 2})
	blobResp, blobErr := host.Artifact().ReadBlobChunk(ctx, &pluginv1.ReadArtifactBlobChunkRequest{ArtifactId: targetArtID, BlobSha256: targetSHA, MaxBytes: 1024})
	_, cmtErr := host.Artifact().ListScopedComments(ctx, &pluginv1.ListScopedCommentsRequest{ArtifactId: targetArtID})
	_, crossErr := host.Artifact().GetScopedArtifact(ctx, &pluginv1.GetScopedArtifactRequest{ArtifactId: "art-b"})
	_, writeErr := host.Artifact().UpdateArtifact(ctx, &pluginv1.UpdatePluginArtifactRequest{
		ArtifactId:  targetArtID,
		BaseVersion: 2,
		Files:       []*pluginv1.PluginArtifactFileInput{{Path: "diagram.mmd", InlineContent: []byte("hack")}},
	})

	v.mu.Lock()
	v.lastGetErr = getErr
	v.lastVersionErr = verErr
	v.lastBlobErr = blobErr
	v.lastCommentsErr = cmtErr
	v.lastCrossArtifactErr = crossErr
	v.lastWriteAttemptErr = writeErr
	if blobResp != nil {
		v.lastReadContent = string(blobResp.GetChunk())
	}
	v.mu.Unlock()
}

func (v *artifactViewerProbe) GetView(ctx context.Context, host *pluginsdk.HostClient, req *pluginv1.GetViewRequest) (*pluginv1.GetViewResponse, error) {
	artID, _ := parseArtifactViewID(req.GetViewId())
	if artID != "" {
		// 先查 artResp 拿到 head blob sha 用于测试 ReadBlobChunk。
		sha := ""
		if g, err := host.Artifact().GetScopedArtifact(ctx, &pluginv1.GetScopedArtifactRequest{ArtifactId: artID}); err == nil && len(g.GetHeadFiles()) > 0 {
			sha = g.GetHeadFiles()[0].GetBlobSha256()
		}
		v.runCallbacks(ctx, host, artID, sha)
	}
	return &pluginv1.GetViewResponse{
		Document: &pluginv1.ViewDocument{
			ViewId:  req.GetViewId(),
			Title:   "Diagram Viewer",
			DataRev: 1,
		},
	}, nil
}

func (v *artifactViewerProbe) InvokeAction(ctx context.Context, host *pluginsdk.HostClient, req *pluginv1.InvokeActionRequest) (*pluginv1.InvokeActionResponse, error) {
	artID, _ := parseArtifactViewID(req.GetViewId())
	if artID != "" {
		sha := ""
		if g, err := host.Artifact().GetScopedArtifact(ctx, &pluginv1.GetScopedArtifactRequest{ArtifactId: artID}); err == nil && len(g.GetHeadFiles()) > 0 {
			sha = g.GetHeadFiles()[0].GetBlobSha256()
		}
		v.runCallbacks(ctx, host, artID, sha)
	}
	return &pluginv1.InvokeActionResponse{Ok: true}, nil
}

func TestP11PluginArtifactViewerTargetScopeAndSingleRepoForkLinks(t *testing.T) {
	ctx := context.Background()

	// 1. PluginArtifactViewer 场景：GetPluginView / InvokePluginAction 无 session_id 与 workspace_root，
	// 仅凭 view_id="artifact:art-a@v2" 放行目标产物只读回调，并严控跨产物与写操作。
	facade := newTestArtifactFacade()
	broker := NewBroker(BrokerConfig{
		PluginDataDir: t.TempDir(),
		SocketDir:     t.TempDir(),
		Domains:       HostDomainProviders{Artifacts: facade},
	})
	defer broker.Close()

	viewer := &artifactViewerProbe{}
	viewerManifest := &Manifest{
		SchemaVersion: 1,
		ID:            "verdor-diagram-viewer",
		DisplayName:   "Diagram Viewer",
		Version:       "1.0.0",
		Runtime:       RuntimeConfig{Kind: "builtin"},
		Builtin:       testBuiltinDefaultEnabled(),
		Abilities: AbilitiesConfig{
			Provides: []string{pluginsdk.AbilityArtifactType, pluginsdk.AbilityUISDUI},
			Uses:     []string{pluginsdk.AbilityHostArtifact},
		},
		Permissions: []string{"artifact:read", "artifact:write"},
		ArtifactTypes: []ArtifactTypeManifest{{
			TypeName:      "diagram",
			DisplayName:   "Diagram",
			FormatVersion: 1,
			EntryFile:     "diagram.mmd",
			Viewer:        &ArtifactTypeViewerConfig{Kind: "sdui"},
		}},
	}
	if err := broker.RegisterBuiltin(BuiltinPluginEntry{
		Manifest:    viewerManifest,
		ManifestRaw: []byte(`{"schemaVersion":1,"id":"verdor-diagram-viewer","runtime":{"kind":"builtin"}}`),
		Server: pluginsdk.NewServer(pluginsdk.ServeConfig{
			PluginID: viewerManifest.ID,
			Views:    viewer,
		}),
	}); err != nil {
		t.Fatalf("RegisterBuiltin viewer: %v", err)
	}

	if _, err := broker.GetPluginView(ctx, &corev1.GetPluginViewRequest{
		PluginId: viewerManifest.ID,
		ViewId:   "artifact:art-a@v2",
	}); err != nil {
		t.Fatalf("GetPluginView failed: %v", err)
	}
	viewer.mu.Lock()
	if viewer.lastGetErr != nil || viewer.lastVersionErr != nil || viewer.lastBlobErr != nil || viewer.lastCommentsErr != nil {
		t.Fatalf("expected all read-only artifact callbacks allowed for TargetArtifactID, got get=%v ver=%v blob=%v cmt=%v",
			viewer.lastGetErr, viewer.lastVersionErr, viewer.lastBlobErr, viewer.lastCommentsErr)
	}
	if viewer.lastReadContent != "art-a-v2-body" {
		t.Fatalf("expected blob body art-a-v2-body, got %q", viewer.lastReadContent)
	}
	if pluginsdk.ExtractPluginError(viewer.lastCrossArtifactErr).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH {
		t.Fatalf("expected cross-artifact read blocked with SCOPE_MISMATCH, got %v", viewer.lastCrossArtifactErr)
	}
	if pluginsdk.ExtractPluginError(viewer.lastWriteAttemptErr).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH {
		t.Fatalf("expected write callback blocked without project/session scope, got %v", viewer.lastWriteAttemptErr)
	}
	viewer.mu.Unlock()

	// InvokePluginAction 支持无版本后缀形式 "artifact:art-a"。
	if _, err := broker.InvokePluginAction(ctx, &corev1.InvokePluginActionRequest{
		PluginId: viewerManifest.ID,
		ViewId:   "artifact:art-a",
		ActionId: "refresh",
	}); err != nil {
		t.Fatalf("InvokePluginAction failed: %v", err)
	}
	viewer.mu.Lock()
	if viewer.lastGetErr != nil || viewer.lastBlobErr != nil {
		t.Fatalf("expected InvokePluginAction TargetArtifactID callbacks allowed, got get=%v blob=%v", viewer.lastGetErr, viewer.lastBlobErr)
	}
	viewer.mu.Unlock()

	// 未提供该产物类型的插件（例如只声明 "other-type"）即使传 "artifact:art-a@v2" 也不获得 TargetArtifactID 注入。
	otherViewer := &artifactViewerProbe{}
	otherManifest := &Manifest{
		SchemaVersion: 1,
		ID:            "verdor-other-viewer",
		DisplayName:   "Other Viewer",
		Version:       "1.0.0",
		Runtime:       RuntimeConfig{Kind: "builtin"},
		Builtin:       testBuiltinDefaultEnabled(),
		Abilities: AbilitiesConfig{
			Provides: []string{pluginsdk.AbilityArtifactType, pluginsdk.AbilityUISDUI},
			Uses:     []string{pluginsdk.AbilityHostArtifact},
		},
		Permissions: []string{"artifact:read"},
		ArtifactTypes: []ArtifactTypeManifest{{
			TypeName:      "other-type",
			DisplayName:   "Other",
			FormatVersion: 1,
			EntryFile:     "other.txt",
		}},
	}
	if err := broker.RegisterBuiltin(BuiltinPluginEntry{
		Manifest:    otherManifest,
		ManifestRaw: []byte(`{"schemaVersion":1,"id":"verdor-other-viewer","runtime":{"kind":"builtin"}}`),
		Server:      pluginsdk.NewServer(pluginsdk.ServeConfig{PluginID: otherManifest.ID, Views: otherViewer}),
	}); err != nil {
		t.Fatalf("RegisterBuiltin otherViewer: %v", err)
	}
	if _, err := broker.GetPluginView(ctx, &corev1.GetPluginViewRequest{
		PluginId: otherManifest.ID,
		ViewId:   "artifact:art-a@v2",
	}); err != nil {
		t.Fatalf("GetPluginView other: %v", err)
	}
	otherViewer.mu.Lock()
	if pluginsdk.ExtractPluginError(otherViewer.lastGetErr).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH {
		t.Fatalf("expected non-provider plugin NOT to receive TargetArtifactID scope, got %v", otherViewer.lastGetErr)
	}
	otherViewer.mu.Unlock()

	// 2. 单仓分叉会话 artifact_session_links 真实 SQLite + artifact.Service 验证：
	tmpDir := t.TempDir()
	store, err := storage.Open(filepath.Join(tmpDir, "verdor.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	for _, sid := range []string{"sess_solo_parent", "sess_solo_fork", "sess_solo_stranger"} {
		if err := store.CreateSession(ctx, &contracts.SessionRecord{
			SessionID:     sid,
			ProjectID:     "",
			WorkspaceRoot: tmpDir,
			EffectiveCWD:  tmpDir,
			Title:         sid,
		}); err != nil {
			t.Fatalf("CreateSession(%s): %v", sid, err)
		}
	}

	artSvc, err := artifact.NewService(artifact.Config{
		DaemonID:     "daemon-p11",
		ArtifactRepo: store,
		CommentRepo:  store,
		ArtifactsDir: filepath.Join(tmpDir, "artifacts"),
	})
	if err != nil {
		t.Fatalf("artifact.NewService: %v", err)
	}

	created, err := artSvc.CreateArtifact(ctx, &corev1.CreateArtifactRequest{
		SessionId: "sess_solo_parent",
		Title:     "Solo Parent Doc",
		TypeName:  artifact.TypeDocument,
		Files:     []*corev1.ArtifactFileInput{{Path: "document.md", InlineContent: []byte("# Fork Inherited\n")}},
	})
	if err != nil {
		t.Fatalf("CreateArtifact: %v", err)
	}
	parentArtID := created.GetArtifact().GetArtifactId()
	parentSHA := created.GetFiles()[0].GetBlobSha256()

	if err := store.CopySessionArtifactLinks(ctx, "sess_solo_parent", "sess_solo_fork", time.Now().UnixMilli()); err != nil {
		t.Fatalf("CopySessionArtifactLinks: %v", err)
	}

	hub := NewHostCallbackHub(nil, nil)
	hub.SetDomainProviders(HostDomainProviders{Artifacts: artSvc})

	linkManifest := &Manifest{
		SchemaVersion: 1,
		ID:            "fork-reader",
		Runtime:       RuntimeConfig{Kind: "wasm", Entrypoint: "./wasm/plugin.wasm"},
		Abilities:     AbilitiesConfig{Uses: []string{pluginsdk.AbilityHostArtifact}},
		Permissions:   []string{"artifact:read"},
	}
	forkAuth := &PluginSessionAuth{
		PluginID:           linkManifest.ID,
		Manifest:           linkManifest,
		GrantedPermissions: []string{"artifact:read"},
		Scope:              InvocationScope{BoundSessionID: "sess_solo_fork", GrantRevision: 1},
	}
	strangerAuth := &PluginSessionAuth{
		PluginID:           linkManifest.ID,
		Manifest:           linkManifest,
		GrantedPermissions: []string{"artifact:read"},
		Scope:              InvocationScope{BoundSessionID: "sess_solo_stranger", GrantRevision: 1},
	}

	// 分叉会话应可通过 ListScopedArtifacts / GetScopedArtifact / ReadArtifactBlobChunk 访问父会话产物。
	listResp, err := hub.ListScopedArtifactsForAuth(ctx, forkAuth, &pluginv1.ListScopedArtifactsRequest{})
	if err != nil || len(listResp.GetArtifacts()) != 1 || listResp.GetArtifacts()[0].GetArtifactId() != parentArtID {
		t.Fatalf("expected forked single-repo session to list inherited artifact, got resp=%+v err=%v", listResp, err)
	}
	if _, err := hub.GetScopedArtifactForAuth(ctx, forkAuth, &pluginv1.GetScopedArtifactRequest{ArtifactId: parentArtID}); err != nil {
		t.Fatalf("expected forked single-repo session GetScopedArtifact allowed via artifact_session_links, got %v", err)
	}
	chunkResp, err := hub.ReadArtifactBlobChunkForAuth(ctx, forkAuth, &pluginv1.ReadArtifactBlobChunkRequest{
		ArtifactId: parentArtID,
		BlobSha256: parentSHA,
		MaxBytes:   1024,
	})
	if err != nil || !strings.Contains(string(chunkResp.GetChunk()), "Fork Inherited") {
		t.Fatalf("expected forked single-repo session ReadArtifactBlobChunk allowed, got resp=%+v err=%v", chunkResp, err)
	}

	// 陌生单仓会话一律被 SCOPE_MISMATCH 拒止。
	if _, err := hub.GetScopedArtifactForAuth(ctx, strangerAuth, &pluginv1.GetScopedArtifactRequest{ArtifactId: parentArtID}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH {
		t.Fatalf("expected stranger single-repo session blocked with SCOPE_MISMATCH, got %v", err)
	}
}
