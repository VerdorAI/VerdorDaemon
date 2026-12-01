package daemon

import (
	"context"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// SessionServer adapts DaemonCorePool to corev1.SessionServiceServer.
type SessionServer struct {
	corev1.UnimplementedSessionServiceServer
	pool *DaemonCorePool
}

// NewSessionServer constructs a SessionServer backed by pool.
func NewSessionServer(pool *DaemonCorePool) *SessionServer {
	return &SessionServer{pool: pool}
}

func (s *SessionServer) CreateSession(ctx context.Context, req *corev1.CreateSessionRequest) (*corev1.CreateSessionResponse, error) {
	if s.pool == nil {
		return nil, status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	return s.pool.CreateSession(ctx, req)
}

func (s *SessionServer) ListSessions(ctx context.Context, req *corev1.ListSessionsRequest) (*corev1.ListSessionsResponse, error) {
	if s.pool == nil {
		return nil, status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	return s.pool.ListSessions(ctx, req)
}

func (s *SessionServer) GetSessionSnapshot(ctx context.Context, req *corev1.GetSessionSnapshotRequest) (*corev1.GetSessionSnapshotResponse, error) {
	if s.pool == nil {
		return nil, status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	return s.pool.GetSessionSnapshot(ctx, req)
}

func (s *SessionServer) DeleteSession(ctx context.Context, req *corev1.DeleteSessionRequest) (*corev1.DeleteSessionResponse, error) {
	if s.pool == nil {
		return nil, status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	return s.pool.DeleteSession(ctx, req)
}

func (s *SessionServer) WatchSession(req *corev1.WatchSessionRequest, stream corev1.SessionService_WatchSessionServer) error {
	if s.pool == nil {
		return status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	return s.pool.WatchSession(req, stream)
}

func (s *SessionServer) SendSessionCommand(ctx context.Context, req *corev1.SendSessionCommandRequest) (*corev1.SendSessionCommandResponse, error) {
	if s.pool == nil {
		return nil, status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	return s.pool.SendSessionCommand(ctx, req)
}
