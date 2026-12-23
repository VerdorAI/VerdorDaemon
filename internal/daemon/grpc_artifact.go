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
// 导出 ArtifactService gRPC / Connect 双栖适配器（design/0071 §3.2）
// ==============================

// 编译期接口一致性断言。
var _ corev1.ArtifactServiceServer = (*ArtifactServer)(nil)

// ArtifactServer 实现 `verdor.core.v1.ArtifactService`，将 Unary 与 Server-Streaming RPC
// 委托给 [contracts.ArtifactServiceFacade]。
type ArtifactServer struct {
	corev1.UnimplementedArtifactServiceServer
	svc contracts.ArtifactServiceFacade
}

// NewArtifactServer 构造绑定 svc 的 [ArtifactServer] 实例。
func NewArtifactServer(svc contracts.ArtifactServiceFacade) *ArtifactServer {
	return &ArtifactServer{svc: svc}
}

func (s *ArtifactServer) ListArtifacts(ctx context.Context, req *corev1.ListArtifactsRequest) (*corev1.ListArtifactsResponse, error) {
	if s == nil || s.svc == nil {
		return nil, status.Error(codes.Unavailable, "artifact service is not initialized")
	}
	resp, err := s.svc.ListArtifacts(ctx, req)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return resp, nil
}

func (s *ArtifactServer) GetArtifact(ctx context.Context, req *corev1.GetArtifactRequest) (*corev1.GetArtifactResponse, error) {
	if s == nil || s.svc == nil {
		return nil, status.Error(codes.Unavailable, "artifact service is not initialized")
	}
	resp, err := s.svc.GetArtifact(ctx, req)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return resp, nil
}

func (s *ArtifactServer) ListArtifactVersions(ctx context.Context, req *corev1.ListArtifactVersionsRequest) (*corev1.ListArtifactVersionsResponse, error) {
	if s == nil || s.svc == nil {
		return nil, status.Error(codes.Unavailable, "artifact service is not initialized")
	}
	resp, err := s.svc.ListArtifactVersions(ctx, req)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return resp, nil
}

func (s *ArtifactServer) GetArtifactVersion(ctx context.Context, req *corev1.GetArtifactVersionRequest) (*corev1.GetArtifactVersionResponse, error) {
	if s == nil || s.svc == nil {
		return nil, status.Error(codes.Unavailable, "artifact service is not initialized")
	}
	resp, err := s.svc.GetArtifactVersion(ctx, req)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return resp, nil
}

func (s *ArtifactServer) GetArtifactDiff(ctx context.Context, req *corev1.GetArtifactDiffRequest) (*corev1.GetArtifactDiffResponse, error) {
	if s == nil || s.svc == nil {
		return nil, status.Error(codes.Unavailable, "artifact service is not initialized")
	}
	resp, err := s.svc.GetArtifactDiff(ctx, req)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return resp, nil
}

func (s *ArtifactServer) UploadArtifactBlobChunk(ctx context.Context, req *corev1.UploadArtifactBlobChunkRequest) (*corev1.UploadArtifactBlobChunkResponse, error) {
	if s == nil || s.svc == nil {
		return nil, status.Error(codes.Unavailable, "artifact service is not initialized")
	}
	resp, err := s.svc.UploadArtifactBlobChunk(ctx, req)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return resp, nil
}

func (s *ArtifactServer) AbortArtifactBlobUpload(ctx context.Context, req *corev1.AbortArtifactBlobUploadRequest) (*corev1.AbortArtifactBlobUploadResponse, error) {
	if s == nil || s.svc == nil {
		return nil, status.Error(codes.Unavailable, "artifact service is not initialized")
	}
	resp, err := s.svc.AbortArtifactBlobUpload(ctx, req)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return resp, nil
}

// PullArtifactBlob 按 offset 与 chunk_bytes（默认 256 KiB、上限 1 MiB）分块流式拉取 CAS 对象，
// 同时兼容本地 gRPC、Direct TLS 与 VerdorHub Noise NK + yamux Connect HTTP/1.1 通道。
func (s *ArtifactServer) PullArtifactBlob(req *corev1.PullArtifactBlobRequest, stream corev1.ArtifactService_PullArtifactBlobServer) error {
	if s == nil || s.svc == nil {
		return status.Error(codes.Unavailable, "artifact service is not initialized")
	}
	if stream == nil {
		return status.Error(codes.InvalidArgument, "stream is required")
	}
	if req == nil || strings.TrimSpace(req.GetBlobSha256()) == "" {
		return status.Error(codes.InvalidArgument, "blob_sha256 is required")
	}

	ctx := stream.Context()
	shaHex := strings.ToLower(strings.TrimSpace(req.GetBlobSha256()))
	chunkBytes := int(req.GetChunkBytes())
	if chunkBytes <= 0 {
		chunkBytes = contracts.ArtifactDefaultPullChunkBytes
	}
	if chunkBytes > contracts.ArtifactMaxUploadChunkBytes {
		chunkBytes = contracts.ArtifactMaxUploadChunkBytes
	}

	offset := req.GetOffset()
	for {
		if err := ctx.Err(); err != nil {
			return mapDomainError(err)
		}
		chunk, total, eof, err := s.svc.ReadArtifactBlobSlice(ctx, shaHex, offset, chunkBytes)
		if err != nil {
			return mapDomainError(err)
		}
		if sendErr := stream.Send(&corev1.PullArtifactBlobResponse{
			BlobSha256: shaHex,
			Offset:     offset,
			TotalBytes: total,
			Chunk:      chunk,
			Eof:        eof,
		}); sendErr != nil {
			return normalizeStreamError(ctx, sendErr)
		}
		offset += uint64(len(chunk))
		if eof || len(chunk) == 0 {
			return nil
		}
	}
}

func (s *ArtifactServer) CreateArtifact(ctx context.Context, req *corev1.CreateArtifactRequest) (*corev1.CreateArtifactResponse, error) {
	if s == nil || s.svc == nil {
		return nil, status.Error(codes.Unavailable, "artifact service is not initialized")
	}
	resp, err := s.svc.CreateArtifact(ctx, req)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return resp, nil
}

func (s *ArtifactServer) UpdateArtifact(ctx context.Context, req *corev1.UpdateArtifactRequest) (*corev1.UpdateArtifactResponse, error) {
	if s == nil || s.svc == nil {
		return nil, status.Error(codes.Unavailable, "artifact service is not initialized")
	}
	resp, err := s.svc.UpdateArtifact(ctx, req)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return resp, nil
}

func (s *ArtifactServer) RestoreArtifactVersion(ctx context.Context, req *corev1.RestoreArtifactVersionRequest) (*corev1.RestoreArtifactVersionResponse, error) {
	if s == nil || s.svc == nil {
		return nil, status.Error(codes.Unavailable, "artifact service is not initialized")
	}
	resp, err := s.svc.RestoreArtifactVersion(ctx, req)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return resp, nil
}

func (s *ArtifactServer) RenameArtifact(ctx context.Context, req *corev1.RenameArtifactRequest) (*corev1.RenameArtifactResponse, error) {
	if s == nil || s.svc == nil {
		return nil, status.Error(codes.Unavailable, "artifact service is not initialized")
	}
	resp, err := s.svc.RenameArtifact(ctx, req)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return resp, nil
}

func (s *ArtifactServer) DeleteArtifact(ctx context.Context, req *corev1.DeleteArtifactRequest) (*corev1.DeleteArtifactResponse, error) {
	if s == nil || s.svc == nil {
		return nil, status.Error(codes.Unavailable, "artifact service is not initialized")
	}
	resp, err := s.svc.DeleteArtifact(ctx, req)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return resp, nil
}

func (s *ArtifactServer) RestoreDeletedArtifact(ctx context.Context, req *corev1.RestoreDeletedArtifactRequest) (*corev1.RestoreDeletedArtifactResponse, error) {
	if s == nil || s.svc == nil {
		return nil, status.Error(codes.Unavailable, "artifact service is not initialized")
	}
	resp, err := s.svc.RestoreDeletedArtifact(ctx, req)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return resp, nil
}

func (s *ArtifactServer) EraseArtifact(ctx context.Context, req *corev1.EraseArtifactRequest) (*corev1.EraseArtifactResponse, error) {
	if s == nil || s.svc == nil {
		return nil, status.Error(codes.Unavailable, "artifact service is not initialized")
	}
	resp, err := s.svc.EraseArtifact(ctx, req)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return resp, nil
}

func (s *ArtifactServer) PurgeExpiredArtifacts(ctx context.Context, req *corev1.PurgeExpiredArtifactsRequest) (*corev1.PurgeExpiredArtifactsResponse, error) {
	if s == nil || s.svc == nil {
		return nil, status.Error(codes.Unavailable, "artifact service is not initialized")
	}
	resp, err := s.svc.PurgeExpiredArtifacts(ctx, req)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return resp, nil
}

func (s *ArtifactServer) MarkArtifactSeen(ctx context.Context, req *corev1.MarkArtifactSeenRequest) (*corev1.MarkArtifactSeenResponse, error) {
	if s == nil || s.svc == nil {
		return nil, status.Error(codes.Unavailable, "artifact service is not initialized")
	}
	resp, err := s.svc.MarkArtifactSeen(ctx, req)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return resp, nil
}

// WatchArtifactEvents 订阅产物版本变更、流式落笔进度、局部占用锁与评论变更实时事件流。
func (s *ArtifactServer) WatchArtifactEvents(req *corev1.WatchArtifactEventsRequest, stream corev1.ArtifactService_WatchArtifactEventsServer) error {
	if s == nil || s.svc == nil {
		return status.Error(codes.Unavailable, "artifact service is not initialized")
	}
	if stream == nil {
		return status.Error(codes.InvalidArgument, "stream is required")
	}

	ctx := stream.Context()
	ch, unsub := s.svc.SubscribeArtifactEvents(req)
	defer unsub()

	// 订阅注册完成后立即冲刷响应头，避免 HTTP/1.1 Connect 流客户端在首个事件到达前卡在响应头等待。
	_ = stream.SendHeader(nil)

	for {
		select {
		case <-ctx.Done():
			return mapDomainError(ctx.Err())
		case ev, ok := <-ch:
			if !ok {
				return nil
			}
			if err := stream.Send(ev); err != nil {
				return normalizeStreamError(ctx, err)
			}
		}
	}
}

func (s *ArtifactServer) ListCommentThreads(ctx context.Context, req *corev1.ListCommentThreadsRequest) (*corev1.ListCommentThreadsResponse, error) {
	if s == nil || s.svc == nil {
		return nil, status.Error(codes.Unavailable, "artifact service is not initialized")
	}
	resp, err := s.svc.ListCommentThreads(ctx, req)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return resp, nil
}

func (s *ArtifactServer) CreateCommentThread(ctx context.Context, req *corev1.CreateCommentThreadRequest) (*corev1.CreateCommentThreadResponse, error) {
	if s == nil || s.svc == nil {
		return nil, status.Error(codes.Unavailable, "artifact service is not initialized")
	}
	resp, err := s.svc.CreateCommentThread(ctx, req)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return resp, nil
}

func (s *ArtifactServer) ReplyCommentThread(ctx context.Context, req *corev1.ReplyCommentThreadRequest) (*corev1.ReplyCommentThreadResponse, error) {
	if s == nil || s.svc == nil {
		return nil, status.Error(codes.Unavailable, "artifact service is not initialized")
	}
	resp, err := s.svc.ReplyCommentThread(ctx, req)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return resp, nil
}

func (s *ArtifactServer) SetCommentThreadResolved(ctx context.Context, req *corev1.SetCommentThreadResolvedRequest) (*corev1.SetCommentThreadResolvedResponse, error) {
	if s == nil || s.svc == nil {
		return nil, status.Error(codes.Unavailable, "artifact service is not initialized")
	}
	resp, err := s.svc.SetCommentThreadResolved(ctx, req)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return resp, nil
}

func (s *ArtifactServer) DeleteCommentThread(ctx context.Context, req *corev1.DeleteCommentThreadRequest) (*corev1.DeleteCommentThreadResponse, error) {
	if s == nil || s.svc == nil {
		return nil, status.Error(codes.Unavailable, "artifact service is not initialized")
	}
	resp, err := s.svc.DeleteCommentThread(ctx, req)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return resp, nil
}

func (s *ArtifactServer) DeleteUnsentComment(ctx context.Context, req *corev1.DeleteUnsentCommentRequest) (*corev1.DeleteUnsentCommentResponse, error) {
	if s == nil || s.svc == nil {
		return nil, status.Error(codes.Unavailable, "artifact service is not initialized")
	}
	resp, err := s.svc.DeleteUnsentComment(ctx, req)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return resp, nil
}

func (s *ArtifactServer) MarkCommentsSent(ctx context.Context, req *corev1.MarkCommentsSentRequest) (*corev1.MarkCommentsSentResponse, error) {
	if s == nil || s.svc == nil {
		return nil, status.Error(codes.Unavailable, "artifact service is not initialized")
	}
	resp, err := s.svc.MarkCommentsSent(ctx, req)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return resp, nil
}

func (s *ArtifactServer) ListArtifactTypes(ctx context.Context, req *corev1.ListArtifactTypesRequest) (*corev1.ListArtifactTypesResponse, error) {
	if s == nil || s.svc == nil {
		return nil, status.Error(codes.Unavailable, "artifact service is not initialized")
	}
	resp, err := s.svc.ListArtifactTypes(ctx, req)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return resp, nil
}

func (s *ArtifactServer) GetArtifactTypeGuidance(ctx context.Context, req *corev1.GetArtifactTypeGuidanceRequest) (*corev1.GetArtifactTypeGuidanceResponse, error) {
	if s == nil || s.svc == nil {
		return nil, status.Error(codes.Unavailable, "artifact service is not initialized")
	}
	resp, err := s.svc.GetArtifactTypeGuidance(ctx, req)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return resp, nil
}
