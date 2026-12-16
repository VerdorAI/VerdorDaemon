package daemon

import (
	"context"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 导出会话 Right Side 状态 RPC 方法
// ==============================

// GetSessionRightSideState 读取指定会话持久化的 Right Side 协作面板状态，不唤醒休眠 SessionActor（design/0063）。
func (s *SessionServer) GetSessionRightSideState(
	ctx context.Context,
	req *corev1.GetSessionRightSideStateRequest,
) (*corev1.GetSessionRightSideStateResponse, error) {
	if s.pool == nil {
		return nil, status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	sessionID := strings.TrimSpace(req.GetSessionId())
	if sessionID == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}
	store, ok := s.pool.store.(contracts.SessionRightSideStore)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "session right side store unavailable")
	}
	rec, err := store.GetSessionRightSide(ctx, sessionID)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return &corev1.GetSessionRightSideStateResponse{State: rec.ToProto()}, nil
}

// UpsertSessionRightSideState 在乐观并发与安全门禁下持久化会话 Right Side 状态，
// 不写入 events 流水亦不唤醒休眠 SessionActor；写入成功且无并发冲突时通过 NoticeBus 广播多端同步通知（design/0063）。
func (s *SessionServer) UpsertSessionRightSideState(
	ctx context.Context,
	req *corev1.UpsertSessionRightSideStateRequest,
) (*corev1.UpsertSessionRightSideStateResponse, error) {
	if s.pool == nil {
		return nil, status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	sessionID := strings.TrimSpace(req.GetSessionId())
	if sessionID == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}
	if strings.TrimSpace(req.GetStateJson()) == "" {
		return nil, status.Error(codes.InvalidArgument, "state_json is required")
	}
	store, ok := s.pool.store.(contracts.SessionRightSideStore)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "session right side store unavailable")
	}
	res, err := store.UpsertSessionRightSide(ctx, contracts.UpsertSessionRightSideInput{
		SessionID:        sessionID,
		SchemaVersion:    req.GetSchemaVersion(),
		ExpectedRevision: req.GetExpectedRevision(),
		StateJSON:        req.GetStateJson(),
		ClientID:         req.GetClientId(),
	})
	if err != nil {
		return nil, mapDomainError(err)
	}
	if res == nil {
		return &corev1.UpsertSessionRightSideStateResponse{}, nil
	}
	if !res.Conflict && res.State != nil && s.pool.noticeBus != nil {
		s.pool.noticeBus.PublishSessionRightSideChanged(&corev1.SessionRightSideChangedNotice{
			SessionId:         res.State.SessionID,
			Revision:          res.State.Revision,
			UpdatedByClientId: res.State.UpdatedByClientID,
			UpdatedUnixMs:     res.State.UpdatedUnixMs,
		})
	}
	return &corev1.UpsertSessionRightSideStateResponse{
		State:    res.State.ToProto(),
		Conflict: res.Conflict,
	}, nil
}

// DeleteSessionRightSideState 幂等删除指定会话的 Right Side 持久化状态，不唤醒休眠 SessionActor（design/0063）。
func (s *SessionServer) DeleteSessionRightSideState(
	ctx context.Context,
	req *corev1.DeleteSessionRightSideStateRequest,
) (*corev1.DeleteSessionRightSideStateResponse, error) {
	if s.pool == nil {
		return nil, status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	sessionID := strings.TrimSpace(req.GetSessionId())
	if sessionID == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}
	store, ok := s.pool.store.(contracts.SessionRightSideStore)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "session right side store unavailable")
	}
	if err := store.DeleteSessionRightSide(ctx, sessionID); err != nil {
		return nil, mapDomainError(err)
	}
	return &corev1.DeleteSessionRightSideStateResponse{}, nil
}
