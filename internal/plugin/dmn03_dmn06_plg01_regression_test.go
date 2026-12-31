package plugin

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

type failingDataBoardBuiltin struct {
	pluginv1.UnimplementedVerdorPluginServiceServer
	errMsg string
}

func (s *failingDataBoardBuiltin) QueryData(context.Context, *pluginv1.QueryDataRequest) (*pluginv1.QueryDataResponse, error) {
	return &pluginv1.QueryDataResponse{ErrorMessage: s.errMsg}, nil
}

func (s *failingDataBoardBuiltin) TrackBoardStatus(context.Context, *pluginv1.TrackBoardStatusRequest) (*pluginv1.TrackBoardStatusResponse, error) {
	return &pluginv1.TrackBoardStatusResponse{Ok: false, ErrorMessage: s.errMsg}, nil
}

func (s *failingDataBoardBuiltin) UntrackBoardStatus(context.Context, *pluginv1.UntrackBoardStatusRequest) (*pluginv1.UntrackBoardStatusResponse, error) {
	return &pluginv1.UntrackBoardStatusResponse{Ok: false, ErrorMessage: s.errMsg}, nil
}

func TestDMN03_QueryPluginDataAndBoardTrackingNeverSwallowErrors(t *testing.T) {
	ctx := context.Background()
	srv := &failingDataBoardBuiltin{}
	manifestRaw := []byte(`{
		"schemaVersion": 1,
		"id": "verdor-errprobe",
		"displayName": "ErrProbe",
		"version": "0.1.0",
		"runtime": {"kind": "builtin"},
		"abilities": {"provides": ["ui.sdui@v1", "board.status@v1"]}
	}`)
	var m Manifest
	if err := ValidateManifest(&Manifest{
		SchemaVersion: 1,
		ID:            "verdor-errprobe",
		DisplayName:   "ErrProbe",
		Version:       "0.1.0",
		Runtime:       RuntimeConfig{Kind: "builtin"},
		Builtin:       testBuiltinDefaultEnabled(),
		Abilities:     AbilitiesConfig{Provides: []string{pluginsdk.AbilityUISDUI, pluginsdk.AbilityBoardStatus}},
	}, true); err != nil {
		t.Fatalf("ValidateManifest: %v", err)
	}
	m = Manifest{
		SchemaVersion: 1,
		ID:            "verdor-errprobe",
		DisplayName:   "ErrProbe",
		Version:       "0.1.0",
		Runtime:       RuntimeConfig{Kind: "builtin"},
		Builtin:       testBuiltinDefaultEnabled(),
		Abilities:     AbilitiesConfig{Provides: []string{pluginsdk.AbilityUISDUI, pluginsdk.AbilityBoardStatus}},
	}

	broker := NewBroker(BrokerConfig{PluginDataDir: t.TempDir()})
	defer func() { _ = broker.Close() }()
	broker.RegisterBuiltin(BuiltinPluginEntry{
		Manifest:    &m,
		ManifestRaw: manifestRaw,
		Server:      srv,
	})

	cases := []struct {
		errMsg     string
		wantReason contracts.ErrorReason
	}{
		{"GitHub secondary rate limit (HTTP 429)", contracts.ReasonPluginRateLimited},
		{"请求过于频繁，触发频率上限", contracts.ReasonPluginRateLimited},
		{"当前工作区未关联任何 GitHub 仓库", contracts.ReasonNotFound},
		{"pull request #999 not found (404)", contracts.ReasonNotFound},
		{"upstream graphql decode failure with Bearer ghp_secret123456789", contracts.ReasonPluginDataQueryFailed},
	}

	for _, tc := range cases {
		srv.errMsg = tc.errMsg
		qResp, err := broker.QueryPluginData(ctx, &corev1.QueryPluginDataRequest{
			PluginId: "verdor-errprobe",
			DataKey:  "repo:prs",
		})
		if err != nil {
			t.Fatalf("QueryPluginData(%q) unexpected rpc err: %v", tc.errMsg, err)
		}
		if qResp.GetErrorReason() != string(tc.wantReason) {
			t.Fatalf("QueryPluginData(%q) ErrorReason = %q, want %q", tc.errMsg, qResp.GetErrorReason(), tc.wantReason)
		}
		detail := qResp.GetErrorMetadata()["detail"]
		if detail == "" || strings.Contains(detail, "ghp_secret123456789") {
			t.Fatalf("expected sanitized non-empty detail metadata for %q, got %q", tc.errMsg, detail)
		}

		trResp, err := broker.TrackPluginBoardStatus(ctx, &corev1.TrackPluginBoardStatusRequest{
			PluginId:  "verdor-errprobe",
			SessionId: "sess-errprobe",
			TargetKey: "pr:1",
		})
		if err != nil || trResp.GetOk() || trResp.GetErrorReason() != string(tc.wantReason) {
			t.Fatalf("TrackPluginBoardStatus(%q) = %+v err=%v, want reason %q", tc.errMsg, trResp, err, tc.wantReason)
		}

		unResp, err := broker.UntrackPluginBoardStatus(ctx, &corev1.UntrackPluginBoardStatusRequest{
			PluginId:  "verdor-errprobe",
			SessionId: "sess-errprobe",
			ItemId:    "item-1",
		})
		if err != nil || unResp.GetOk() || unResp.GetErrorReason() != string(tc.wantReason) {
			t.Fatalf("UntrackPluginBoardStatus(%q) = %+v err=%v, want reason %q", tc.errMsg, unResp, err, tc.wantReason)
		}
	}
}

func TestPLG01_WindowsGRPCEntrypointExeFallbackAndSymlinkRejection(t *testing.T) {
	pluginDir := t.TempDir()
	binDir := filepath.Join(pluginDir, "bin")
	if err := os.MkdirAll(binDir, 0o700); err != nil {
		t.Fatalf("mkdir bin: %v", err)
	}
	exePath := filepath.Join(binDir, "my-plugin.exe")
	if err := os.WriteFile(exePath, []byte("PE-BINARY-PAYLOAD"), 0o700); err != nil {
		t.Fatalf("write exe: %v", err)
	}
	manifestBytes := []byte(`{"schemaVersion":1,"id":"my-plugin","runtime":{"kind":"grpc","entrypoint":"bin/my-plugin"}}`)

	// 1. Windows + grpc：无后缀入口不存在时安全回退至同目录 .exe 并计算一致哈希。
	resolved, err := resolveEntrypointForOS("windows", "grpc", pluginDir, "bin/my-plugin")
	if err != nil || resolved != exePath {
		t.Fatalf("resolveEntrypointForOS(windows, grpc) = (%q, %v), want %q", resolved, err, exePath)
	}
	hashNoExt, err := computeManifestHashForOS("windows", pluginDir, manifestBytes, "grpc", "bin/my-plugin")
	if err != nil || hashNoExt == "" {
		t.Fatalf("computeManifestHashForOS(windows, grpc) failed: %v", err)
	}
	hashWithExt, err := computeManifestHashForOS("windows", pluginDir, manifestBytes, "grpc", "bin/my-plugin.exe")
	if err != nil || hashNoExt != hashWithExt {
		t.Fatalf("expected identical manifest hash for .exe fallback: %q vs %q (err=%v)", hashNoExt, hashWithExt, err)
	}

	// 2. 非 Windows 或 wasm 运行时严禁回退至 .exe。
	if _, err := resolveEntrypointForOS("darwin", "grpc", pluginDir, "bin/my-plugin"); err == nil {
		t.Fatal("darwin must not fall back to .exe")
	}
	if _, err := resolveEntrypointForOS("windows", "wasm", pluginDir, "bin/my-plugin"); err == nil {
		t.Fatal("wasm runtime must not fall back to .exe")
	}

	// 3. 若 .exe 为符号链接或目录逃逸，必须严格拒绝。
	outsideFile := filepath.Join(t.TempDir(), "evil.exe")
	_ = os.WriteFile(outsideFile, []byte("evil"), 0o600)
	symExe := filepath.Join(binDir, "symlinked.exe")
	if err := os.Symlink(outsideFile, symExe); err == nil {
		if _, err := resolveEntrypointForOS("windows", "grpc", pluginDir, "bin/symlinked"); err == nil {
			t.Fatal("expected symlinked .exe fallback to be rejected")
		}
	}
	if _, err := resolveEntrypointForOS("windows", "grpc", pluginDir, "../outside"); err == nil {
		t.Fatal("expected escaping entrypoint to be rejected")
	}
}

func TestDMN06_HostCallbackHubEditProposalsReclaimedOnApplyExpireCapRevokeAndClose(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC)

	hub := NewHostCallbackHub(nil, nil)
	hub.nowFn = func() time.Time { return now }
	approvals := NewPluginActionApprovalBroker(nil)
	approvals.nowFn = func() time.Time { return now }
	hub.SetActionApprovalBroker(approvals)
	hub.SetDomainProviders(HostDomainProviders{
		WorkspaceWriter: &stubEditWriter{},
	})

	manifest := &Manifest{
		SchemaVersion: 1,
		ID:            "edit-plugin",
		DisplayName:   "Edit Plugin",
		Runtime:       RuntimeConfig{Kind: "wasm", Entrypoint: "p.wasm"},
		Abilities:     AbilitiesConfig{Uses: []string{pluginsdk.AbilityHostWorkspace}},
		Permissions:   []string{"workspace:write", "workspace:create"},
	}
	auth := &PluginSessionAuth{
		PluginID:           "edit-plugin",
		WorkspaceRoot:      "/ws/a",
		Manifest:           manifest,
		GrantedPermissions: []string{"workspace:write", "workspace:create"},
		Scope:              InvocationScope{ProjectID: "proj-1", AllowedMountIDs: []string{"m-1"}},
	}

	// 1. 应用成功后立即从 editProposals 中移除并清空缓冲。
	p1, err := hub.ProposeWorkspaceEditForAuth(ctx, auth, &pluginv1.ProposeWorkspaceEditRequest{
		MountId:      "m-1",
		RelativePath: "a.txt",
		NewContent:   strings.Repeat("A", 4096),
		CreateNew:    true,
	})
	if err != nil {
		t.Fatalf("ProposeWorkspaceEdit p1: %v", err)
	}
	if _, err := approvals.Resolve(p1.GetApprovalId(), true, "ok"); err != nil {
		t.Fatalf("Resolve p1: %v", err)
	}
	if _, err := hub.ApplyApprovedWorkspaceEditForAuth(ctx, auth, &pluginv1.ApplyApprovedWorkspaceEditRequest{
		ProposalId: p1.GetProposalId(),
		ApprovalId: p1.GetApprovalId(),
	}); err != nil {
		t.Fatalf("ApplyApprovedWorkspaceEdit p1: %v", err)
	}
	hub.proposalMu.Lock()
	_, existsAfterApply := hub.editProposals[p1.GetProposalId()]
	hub.proposalMu.Unlock()
	if existsAfterApply {
		t.Fatal("expected applied proposal deleted from editProposals immediately")
	}

	// 2. 单插件上限与过期清理：连续写入超过 maxEditProposalsPerPlugin 时严格有界。
	for i := 0; i < maxEditProposalsPerPlugin+6; i++ {
		if _, err := hub.ProposeWorkspaceEditForAuth(ctx, auth, &pluginv1.ProposeWorkspaceEditRequest{
			MountId:      "m-1",
			RelativePath: fmt.Sprintf("f-%d.txt", i),
			NewContent:   "hello",
			CreateNew:    true,
		}); err != nil {
			t.Fatalf("Propose #%d: %v", i, err)
		}
	}
	hub.proposalMu.Lock()
	cappedLen := len(hub.editProposals)
	hub.proposalMu.Unlock()
	if cappedLen > maxEditProposalsPerPlugin {
		t.Fatalf("expected editProposals capped at %d, got %d", maxEditProposalsPerPlugin, cappedLen)
	}

	// 推进时钟超过 5 分钟 TTL 后新提案自动淘汰全部过期条目。
	now = now.Add(6 * time.Minute)
	if _, err := hub.ProposeWorkspaceEditForAuth(ctx, auth, &pluginv1.ProposeWorkspaceEditRequest{
		MountId:      "m-1",
		RelativePath: "fresh.txt",
		NewContent:   "fresh",
		CreateNew:    true,
	}); err != nil {
		t.Fatalf("Propose fresh: %v", err)
	}
	hub.proposalMu.Lock()
	afterExpireLen := len(hub.editProposals)
	hub.proposalMu.Unlock()
	if afterExpireLen != 1 {
		t.Fatalf("expected expired proposals pruned down to 1, got %d", afterExpireLen)
	}

	// 3. RevokePluginTokens 与 Close() 同步清理提案内存。
	hub.RevokePluginTokens("/ws/a", "edit-plugin")
	hub.proposalMu.Lock()
	afterRevokeLen := len(hub.editProposals)
	hub.proposalMu.Unlock()
	if afterRevokeLen != 0 {
		t.Fatalf("expected 0 proposals after RevokePluginTokens, got %d", afterRevokeLen)
	}

	_, _ = hub.ProposeWorkspaceEditForAuth(ctx, auth, &pluginv1.ProposeWorkspaceEditRequest{
		MountId: "m-1", RelativePath: "before-close.txt", NewContent: "x", CreateNew: true,
	})
	_ = hub.Close()
	hub.proposalMu.Lock()
	closedMap := hub.editProposals
	hub.proposalMu.Unlock()
	if len(closedMap) != 0 {
		t.Fatalf("expected editProposals nil/empty after Close(), got %d", len(closedMap))
	}
}

type stubEditWriter struct{}

func (*stubEditWriter) ApplyWorkspaceEdit(_ context.Context, _, _, _, content, _ string, _ bool) (string, int64, error) {
	return "sha-new", int64(len(content)), nil
}
