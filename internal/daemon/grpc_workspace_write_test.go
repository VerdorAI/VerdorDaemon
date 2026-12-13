package daemon

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/workspace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func TestWorkspaceServerWriteWorkspaceFileGRPC(t *testing.T) {
	ctx := t.Context()

	// 1. 未注入 workspace manager 时返回 Unimplemented。
	unconfigured := NewWorkspaceServer(nil, nil)
	if _, err := unconfigured.WriteWorkspaceFile(ctx, &corev1.WriteWorkspaceFileRequest{}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("expected Unimplemented when workspace manager is nil, got %v", err)
	}

	// 2. 通过真实 gRPC Server + Client 验证默认入口 WorkspaceServer.WriteWorkspaceFile（T01）。
	ws := workspace.NewManager()
	srv := NewWorkspaceServer(ws, nil)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	grpcServer := grpc.NewServer()
	corev1.RegisterWorkspaceServiceServer(grpcServer, srv)
	go func() {
		_ = grpcServer.Serve(lis)
	}()
	t.Cleanup(func() {
		grpcServer.Stop()
		_ = lis.Close()
	})

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	client := corev1.NewWorkspaceServiceClient(conn)

	root := t.TempDir()
	docPath := filepath.Join(root, "docs", "spec.md")
	if err := os.MkdirAll(filepath.Dir(docPath), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(docPath, []byte("# v1\n"), 0o644); err != nil {
		t.Fatalf("write fixture: %v", err)
	}
	if err := os.Symlink(docPath, filepath.Join(root, "docs", "link.md")); err != nil {
		t.Fatalf("symlink: %v", err)
	}

	initial, err := client.ReadWorkspaceFile(ctx, &corev1.ReadWorkspaceFileRequest{
		WorkspaceRoot: root,
		RelativePath:  "docs/spec.md",
	})
	if err != nil {
		t.Fatalf("ReadWorkspaceFile: %v", err)
	}

	// 顺序写回成功且不返回 UNIMPLEMENTED。
	writeResp, err := client.WriteWorkspaceFile(ctx, &corev1.WriteWorkspaceFileRequest{
		WorkspaceRoot:  root,
		RelativePath:   "docs/spec.md",
		TextContent:    "# v2\n",
		ExpectedSha256: initial.GetSha256(),
	})
	if err != nil {
		t.Fatalf("WriteWorkspaceFile via WorkspaceServer: %v", err)
	}
	if writeResp.GetConflict() || writeResp.GetSha256() == "" || writeResp.GetModTimeUnixMs() <= 0 {
		t.Fatalf("unexpected writeResp: %+v", writeResp)
	}

	// 乐观锁冲突返回 conflict=true 及最新文本/摘要。
	conflictResp, err := client.WriteWorkspaceFile(ctx, &corev1.WriteWorkspaceFileRequest{
		WorkspaceRoot:  root,
		RelativePath:   "docs/spec.md",
		TextContent:    "# stale\n",
		ExpectedSha256: initial.GetSha256(),
	})
	if err != nil {
		t.Fatalf("conflict WriteWorkspaceFile returned err: %v", err)
	}
	if !conflictResp.GetConflict() ||
		conflictResp.GetLatestTextContent() != "# v2\n" ||
		conflictResp.GetLatestSha256() != writeResp.GetSha256() {
		t.Fatalf("unexpected conflictResp: %+v", conflictResp)
	}

	// force_overwrite=true 覆盖成功。
	forcedResp, err := client.WriteWorkspaceFile(ctx, &corev1.WriteWorkspaceFileRequest{
		WorkspaceRoot:  root,
		RelativePath:   "docs/spec.md",
		TextContent:    "# v3\n",
		ExpectedSha256: initial.GetSha256(),
		ForceOverwrite: true,
	})
	if err != nil || forcedResp.GetConflict() {
		t.Fatalf("force overwrite failed: resp=%+v err=%v", forcedResp, err)
	}

	// 外部删除后 create_if_missing=false 返回 NotFound，create_if_missing=true 重建成功。
	if err := os.Remove(docPath); err != nil {
		t.Fatalf("remove: %v", err)
	}
	if _, err := client.WriteWorkspaceFile(ctx, &corev1.WriteWorkspaceFileRequest{
		WorkspaceRoot:   root,
		RelativePath:    "docs/spec.md",
		TextContent:     "# recreated\n",
		CreateIfMissing: false,
	}); status.Code(err) != codes.NotFound {
		t.Fatalf("expected NotFound after delete with create_if_missing=false, got %v", err)
	}
	recreated, err := client.WriteWorkspaceFile(ctx, &corev1.WriteWorkspaceFileRequest{
		WorkspaceRoot:   root,
		RelativePath:    "docs/spec.md",
		TextContent:     "# recreated\n",
		CreateIfMissing: true,
	})
	if err != nil || recreated.GetConflict() || recreated.GetTotalBytes() != uint64(len("# recreated\n")) {
		t.Fatalf("recreate failed: resp=%+v err=%v", recreated, err)
	}

	// 符号链接与路径越界错误码与 WorkspaceServiceHandler 保持一致。
	handler := workspace.NewWorkspaceServiceHandler(ws, nil)
	for _, tc := range []struct {
		rel  string
		want codes.Code
	}{
		{"docs/link.md", codes.PermissionDenied},
		{"../escape.md", codes.InvalidArgument},
	} {
		req := &corev1.WriteWorkspaceFileRequest{
			WorkspaceRoot: root,
			RelativePath:  tc.rel,
			TextContent:   "x",
		}
		_, serverErr := client.WriteWorkspaceFile(ctx, req)
		_, handlerErr := handler.WriteWorkspaceFile(context.Background(), req)
		if status.Code(serverErr) != tc.want || status.Code(handlerErr) != tc.want {
			t.Fatalf("error code parity mismatch for %q: server=%v handler=%v want=%v",
				tc.rel, status.Code(serverErr), status.Code(handlerErr), tc.want)
		}
	}
}
