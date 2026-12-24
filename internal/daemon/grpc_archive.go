package daemon

import (
	"context"
	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// PreviewArchiveSession 执行只读四阶段归档风险预检（零副作用）。
func (s *SessionServer) PreviewArchiveSession(ctx context.Context, req *corev1.PreviewArchiveSessionRequest) (*corev1.PreviewArchiveSessionResponse, error) {
	if s.pool == nil {
		return nil, status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	return s.pool.PreviewArchiveSession(ctx, req)
}

// ArchiveSession 归档对话及其直属子会话。
func (s *SessionServer) ArchiveSession(ctx context.Context, req *corev1.ArchiveSessionRequest) (*corev1.ArchiveSessionResponse, error) {
	if s.pool == nil {
		return nil, status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	return s.pool.ArchiveSession(ctx, req)
}

// UnarchiveSession 恢复对话及其工作区。
func (s *SessionServer) UnarchiveSession(ctx context.Context, req *corev1.UnarchiveSessionRequest) (*corev1.UnarchiveSessionResponse, error) {
	if s.pool == nil {
		return nil, status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	return s.pool.UnarchiveSession(ctx, req)
}

// GetSessionArchiveSnapshot 读取最近一次冻结的快照和可选补丁。
func (s *SessionServer) GetSessionArchiveSnapshot(ctx context.Context, req *corev1.GetSessionArchiveSnapshotRequest) (*corev1.GetSessionArchiveSnapshotResponse, error) {
	if s.pool == nil {
		return nil, status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	return s.pool.GetSessionArchiveSnapshot(ctx, req)
}

// ReclaimArchivedWorktree 释放已归档会话独占的受管工作树。
func (s *SessionServer) ReclaimArchivedWorktree(ctx context.Context, req *corev1.ReclaimArchivedWorktreeRequest) (*corev1.ReclaimArchivedWorktreeResponse, error) {
	if s.pool == nil {
		return nil, status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	return s.pool.ReclaimArchivedWorktree(ctx, req)
}
