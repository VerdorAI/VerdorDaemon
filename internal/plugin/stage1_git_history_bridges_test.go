package plugin

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// ==============================
// Stage 1.3 & 1.5 host.git@v1 扩展、56 RPC 直通与 WASM 宿主桥接测试
// ==============================

type stubGitHistoryDomains struct {
	stubWave1Domains
}

func (s *stubGitHistoryDomains) ListGitCommits(_ context.Context, _, mountID, branchRef, query, _ string, _ uint32) (*pluginv1.ListGitCommitsResponse, error) {
	return &pluginv1.ListGitCommitsResponse{
		MountId: mountID,
		Commits: []*pluginv1.PluginGitCommitSummary{{
			Hash:       "abcdef1234567",
			ShortHash:  "abcdef1",
			Subject:    "feat: " + branchRef + ":" + query,
			AuthorName: "Verdor Dev",
			IsHead:     true,
		}},
	}, nil
}

func (s *stubGitHistoryDomains) GetGitCommitDetail(_ context.Context, _, mountID, commitSHA string) (*pluginv1.GetGitCommitDetailResponse, error) {
	return &pluginv1.GetGitCommitDetailResponse{
		MountId: mountID,
		Commit:  &pluginv1.PluginGitCommitSummary{Hash: commitSHA, ShortHash: "abcdef1", ChangedFilesCount: 1},
		Body:    "commit body",
		Files:   []*pluginv1.PluginGitCommitFileChange{{RelativePath: "internal/plugin/manifest.go", Status: "M", Additions: 10, Deletions: 2}},
	}, nil
}

func (s *stubGitHistoryDomains) GetGitCommitFileDiff(_ context.Context, _, mountID, commitSHA, relPath string, _, _ uint32) (*pluginv1.GetGitCommitFileDiffResponse, error) {
	return &pluginv1.GetGitCommitFileDiffResponse{
		MountId:      mountID,
		CommitSha:    commitSHA,
		RelativePath: relPath,
		UnifiedDiff:  strings.Repeat("+diff-line\n", 30_000), // ~330 KiB，验证宿主 256 KiB 硬截断
		Additions:    30_000,
	}, nil
}

func (s *stubGitHistoryDomains) CompareGitRefs(_ context.Context, _, mountID, baseRef, headRef string, _ uint32) (*pluginv1.CompareGitRefsResponse, error) {
	return &pluginv1.CompareGitRefsResponse{
		MountId:     mountID,
		BaseRef:     baseRef,
		HeadRef:     headRef,
		AheadCount:  3,
		BehindCount: 1,
		Commits:     []*pluginv1.PluginGitCommitSummary{{Hash: "abcdef1234567", ShortHash: "abcdef1", Subject: "feat: compare"}},
	}, nil
}

func TestHostGitHistoryPermissionsScopeAndRefGuards(t *testing.T) {
	ctx := context.Background()
	hub := NewHostCallbackHub(nil, nil)
	hub.SetDomainProviders(HostDomainProviders{GitReader: &stubGitHistoryDomains{}})

	m := &Manifest{
		SchemaVersion: 1,
		ID:            "git-history-probe",
		Runtime:       RuntimeConfig{Kind: "grpc", Entrypoint: "./bin/p"},
		Abilities:     AbilitiesConfig{Uses: []string{pluginsdk.AbilityHostGit}},
		Permissions:   []string{"git:diff", "git:history"},
	}

	// 1. 仅授予 git:diff 时：ListGitCommits / GetGitCommitDetail / CompareGitRefs 被拒，但 GetGitCommitFileDiff 允许且遵守 256 KiB 硬截断。
	diffOnlyAuth := &PluginSessionAuth{
		PluginID:           m.ID,
		Manifest:           m,
		GrantedPermissions: []string{"git:diff"},
		Scope:              InvocationScope{ProjectID: "proj-1", AllowedMountIDs: []string{"m-1"}, GrantRevision: 1},
	}
	if _, err := hub.ListGitCommitsForAuth(ctx, diffOnlyAuth, &pluginv1.ListGitCommitsRequest{MountId: "m-1"}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED {
		t.Fatalf("expected ListGitCommits denied without git:history, got %v", err)
	}
	if _, err := hub.GetGitCommitDetailForAuth(ctx, diffOnlyAuth, &pluginv1.GetGitCommitDetailRequest{MountId: "m-1"}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED {
		t.Fatalf("expected GetGitCommitDetail denied without git:history, got %v", err)
	}
	if _, err := hub.CompareGitRefsForAuth(ctx, diffOnlyAuth, &pluginv1.CompareGitRefsRequest{MountId: "m-1", BaseRef: "main"}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED {
		t.Fatalf("expected CompareGitRefs denied without git:history, got %v", err)
	}
	diffResp, err := hub.GetGitCommitFileDiffForAuth(ctx, diffOnlyAuth, &pluginv1.GetGitCommitFileDiffRequest{
		MountId:      "m-1",
		CommitSha:    "HEAD",
		RelativePath: "internal/plugin/manifest.go",
		MaxBytes:     512 * 1024,
	})
	if err != nil || len(diffResp.GetUnifiedDiff()) > maxWorkspaceDiffBytes || !diffResp.GetTruncated() {
		t.Fatalf("expected <=256 KiB truncated commit file diff under git:diff, got len=%d trunc=%v err=%v",
			len(diffResp.GetUnifiedDiff()), diffResp.GetTruncated(), err)
	}
	if _, err := hub.GetGitCommitFileDiffForAuth(ctx, diffOnlyAuth, &pluginv1.GetGitCommitFileDiffRequest{
		MountId:      "m-1",
		RelativePath: ".env.production",
	}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED {
		t.Fatalf("expected .env.production diff blocked, got %v", err)
	}

	// 2. 授予 git:history 后放行全部 4 个 RPC（并经 inProcessHostCallbackClient 零网络直通核验）。
	historyAuth := &PluginSessionAuth{
		PluginID:           m.ID,
		Manifest:           m,
		GrantedPermissions: []string{"git:history"},
		Scope:              InvocationScope{ProjectID: "proj-1", AllowedMountIDs: []string{"m-1"}, GrantRevision: 1},
	}
	hc := newInProcessHostClient(hub, historyAuth)
	commitsResp, err := hc.Git().ListCommits(ctx, &pluginv1.ListGitCommitsRequest{MountId: "m-1", BranchRef: "main", Query: "feat"})
	if err != nil || len(commitsResp.GetCommits()) != 1 {
		t.Fatalf("ListCommits via inProcessHostCallbackClient failed: %+v err=%v", commitsResp, err)
	}
	detailResp, err := hc.Git().GetCommitDetail(ctx, &pluginv1.GetGitCommitDetailRequest{MountId: "m-1", CommitSha: "abcdef1"})
	if err != nil || detailResp.GetCommit().GetHash() != "abcdef1" {
		t.Fatalf("GetCommitDetail failed: %+v err=%v", detailResp, err)
	}
	cmpResp, err := hc.Git().CompareRefs(ctx, &pluginv1.CompareGitRefsRequest{MountId: "m-1", BaseRef: "main"})
	if err != nil || cmpResp.GetHeadRef() != "HEAD" || cmpResp.GetAheadCount() != 3 {
		t.Fatalf("CompareRefs failed: %+v err=%v", cmpResp, err)
	}

	// 3. 跨挂载越界返回 SCOPE_MISMATCH；refs/verdor/* 返回 PERMISSION_DENIED (PLUGIN_GIT_REF_FORBIDDEN)；选项注入返回 INVALID_ARGUMENT。
	if _, err := hc.Git().CompareRefs(ctx, &pluginv1.CompareGitRefsRequest{MountId: "m-evil", BaseRef: "main"}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH {
		t.Fatalf("expected SCOPE_MISMATCH on unauthorized mount, got %v", err)
	}
	_, refErr := hc.Git().ListCommits(ctx, &pluginv1.ListGitCommitsRequest{MountId: "m-1", BranchRef: "refs/verdor/checkpoints/1"})
	pe := pluginsdk.ExtractPluginError(refErr)
	if pe.GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED || !strings.Contains(pe.GetDetailJson(), "PLUGIN_GIT_REF_FORBIDDEN") {
		t.Fatalf("expected PERMISSION_DENIED with PLUGIN_GIT_REF_FORBIDDEN, got %+v", pe)
	}
	if _, err := hc.Git().CompareRefs(ctx, &pluginv1.CompareGitRefsRequest{MountId: "m-1", BaseRef: "--upload-pack=evil"}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT {
		t.Fatalf("expected INVALID_ARGUMENT on '-' option injection, got %v", err)
	}
}

func TestWasmWave5HostBridgesAndOptionalQueryDataExports(t *testing.T) {
	ctx := context.Background()
	if got := len(pluginv1.HostCallbackService_ServiceDesc.Methods); got != 56 {
		t.Fatalf("expected 56 open Unary HostCallbackService RPCs, got %d", got)
	}

	hub := NewHostCallbackHub(nil, nil)
	rt := NewWasmRuntime(hub)
	defer func() { _ = rt.Close() }()

	encodedResp, err := proto.Marshal(&pluginv1.QueryDataResponse{
		Etag:        `"wasm-etag-1"`,
		PayloadJson: `{"ok":true}`,
	})
	if err != nil {
		t.Fatal(err)
	}
	wasmPath := filepath.Join(t.TempDir(), "wave5_probe.wasm")
	if err := os.WriteFile(wasmPath, buildWave5ProbeWasm(encodedResp), 0o600); err != nil {
		t.Fatal(err)
	}

	auth := &PluginSessionAuth{
		PluginID: "wave5-wasm",
		Manifest: &Manifest{SchemaVersion: 1, ID: "wave5-wasm"},
	}

	// 模块同时导入全部 7 个新增 WASM Host Functions 并导出 plugin_query_data：实例化与调用必须零错误成功。
	qResp, err := rt.QueryData(ctx, auth, wasmPath, &pluginv1.QueryDataRequest{DataKey: "slice-1"})
	if err != nil || qResp.GetEtag() != `"wasm-etag-1"` || qResp.GetPayloadJson() != `{"ok":true}` {
		t.Fatalf("WasmRuntime.QueryData failed: resp=%+v err=%v", qResp, err)
	}
	// 未导出可选 plugin_track_board_status 时，必须平滑返回 codes.Unimplemented。
	if _, err := rt.TrackBoardStatus(ctx, auth, wasmPath, &pluginv1.TrackBoardStatusRequest{}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("expected Unimplemented when optional plugin_track_board_status is absent, got %v", err)
	}
}

func buildWave5ProbeWasm(queryRespBytes []byte) []byte {
	hostImports := []string{
		"host_get_auth_account",
		"host_save_auth_account",
		"host_clear_auth_account",
		"host_list_git_commits",
		"host_get_git_commit_detail",
		"host_get_git_commit_file_diff",
		"host_compare_git_refs",
	}
	const respOffset = 256

	var mod bytes.Buffer
	mod.Write([]byte{0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00})
	writeWasmSection(&mod, 1, []byte{
		0x03,
		0x60, 0x02, 0x7f, 0x7f, 0x01, 0x7e,
		0x60, 0x01, 0x7f, 0x01, 0x7f,
		0x60, 0x02, 0x7f, 0x7f, 0x00,
	})

	var imp bytes.Buffer
	imp.WriteByte(byte(len(hostImports)))
	for _, name := range hostImports {
		writeWasmStr(&imp, "verdor")
		writeWasmStr(&imp, name)
		imp.Write([]byte{0x00, 0x00})
	}
	writeWasmSection(&mod, 2, imp.Bytes())
	writeWasmSection(&mod, 3, []byte{0x03, 0x01, 0x02, 0x00})
	writeWasmSection(&mod, 5, []byte{0x01, 0x00, 0x01})

	var exp bytes.Buffer
	exp.WriteByte(0x04)
	writeWasmStr(&exp, "memory")
	exp.Write([]byte{0x02, 0x00})
	writeWasmStr(&exp, "verdor_alloc")
	exp.Write([]byte{0x00, 0x07})
	writeWasmStr(&exp, "verdor_free")
	exp.Write([]byte{0x00, 0x08})
	writeWasmStr(&exp, "plugin_query_data")
	exp.Write([]byte{0x00, 0x09})
	writeWasmSection(&mod, 7, exp.Bytes())

	packedRet := (int64(respOffset) << 32) | int64(len(queryRespBytes))
	var fnQuery bytes.Buffer
	fnQuery.WriteByte(0x00)
	fnQuery.WriteByte(0x42)
	writeSignedLEB128(&fnQuery, packedRet)
	fnQuery.WriteByte(0x0b)

	var code bytes.Buffer
	code.WriteByte(0x03)
	writeWasmBytes(&code, []byte{0x00, 0x41, 0x80, 0x08, 0x0b})
	writeWasmBytes(&code, []byte{0x00, 0x0b})
	writeWasmBytes(&code, fnQuery.Bytes())
	writeWasmSection(&mod, 10, code.Bytes())

	var data bytes.Buffer
	data.Write([]byte{0x01, 0x00, 0x41, 0x80, 0x02, 0x0b})
	writeWasmBytes(&data, queryRespBytes)
	writeWasmSection(&mod, 11, data.Bytes())
	return mod.Bytes()
}

func writeWasmSection(dst *bytes.Buffer, id byte, payload []byte) {
	dst.WriteByte(id)
	writeWasmBytes(dst, payload)
}

func writeWasmStr(dst *bytes.Buffer, s string) {
	writeWasmBytes(dst, []byte(s))
}

func writeWasmBytes(dst *bytes.Buffer, b []byte) {
	n := uint32(len(b))
	for {
		c := byte(n & 0x7f)
		n >>= 7
		if n != 0 {
			dst.WriteByte(c | 0x80)
		} else {
			dst.WriteByte(c)
			break
		}
	}
	dst.Write(b)
}

func writeSignedLEB128(dst *bytes.Buffer, v int64) {
	for {
		b := byte(v & 0x7f)
		v >>= 7
		if (v == 0 && b&0x40 == 0) || (v == -1 && b&0x40 != 0) {
			dst.WriteByte(b)
			return
		}
		dst.WriteByte(b | 0x80)
	}
}
