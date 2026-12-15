package daemon

import (
	"context"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// GetComposerDraft 读取指定草稿键（会话草稿或欢迎页草稿）对应的持久化输入框草稿，不唤醒 SessionActor（BUG 0133）。
func (s *SessionServer) GetComposerDraft(ctx context.Context, req *corev1.GetComposerDraftRequest) (*corev1.GetComposerDraftResponse, error) {
	if s.pool == nil {
		return nil, status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	key := strings.TrimSpace(req.GetDraftKey())
	if key == "" {
		return nil, status.Error(codes.InvalidArgument, "draft_key is required")
	}
	store, ok := s.pool.store.(contracts.ComposerDraftStore)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "composer draft store unavailable")
	}
	rec, err := store.GetComposerDraft(ctx, key)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return &corev1.GetComposerDraftResponse{Draft: rec.ToProto()}, nil
}

// UpsertComposerDraft 幂等持久化或更新指定草稿，不写入 session_events 亦不唤醒 SessionActor（BUG 0133）。
func (s *SessionServer) UpsertComposerDraft(ctx context.Context, req *corev1.UpsertComposerDraftRequest) (*corev1.UpsertComposerDraftResponse, error) {
	if s.pool == nil {
		return nil, status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	draft := req.GetDraft()
	if draft == nil {
		return nil, status.Error(codes.InvalidArgument, "draft is required")
	}
	store, ok := s.pool.store.(contracts.ComposerDraftStore)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "composer draft store unavailable")
	}
	saved, err := store.UpsertComposerDraft(ctx, contracts.ComposerDraftRecord{
		DraftKey:      draft.GetDraftKey(),
		SessionID:     draft.GetSessionId(),
		Markup:        draft.GetMarkup(),
		Attachments:   draft.GetAttachments(),
		PayloadJSON:   draft.GetPayloadJson(),
		UpdatedUnixMs: draft.GetUpdatedUnixMs(),
	})
	if err != nil {
		return nil, mapDomainError(err)
	}
	return &corev1.UpsertComposerDraftResponse{Draft: saved.ToProto()}, nil
}

// DeleteComposerDraft 幂等删除指定草稿键对应的持久化草稿（BUG 0133）。
func (s *SessionServer) DeleteComposerDraft(ctx context.Context, req *corev1.DeleteComposerDraftRequest) (*corev1.DeleteComposerDraftResponse, error) {
	if s.pool == nil {
		return nil, status.Error(codes.Unavailable, "daemon core pool unavailable")
	}
	key := strings.TrimSpace(req.GetDraftKey())
	if key == "" {
		return nil, status.Error(codes.InvalidArgument, "draft_key is required")
	}
	store, ok := s.pool.store.(contracts.ComposerDraftStore)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "composer draft store unavailable")
	}
	if err := store.DeleteComposerDraft(ctx, key); err != nil {
		return nil, mapDomainError(err)
	}
	return &corev1.DeleteComposerDraftResponse{}, nil
}
