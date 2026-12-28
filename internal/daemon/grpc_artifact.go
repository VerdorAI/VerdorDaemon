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

// ListArtifacts 分页列举会话或工作区内的产物摘要；服务未初始化时返回 [codes.Unavailable]。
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

// GetArtifact 读取单个产物的元数据、最新版本与关联评论统计；服务未初始化时返回 [codes.Unavailable]。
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

// ListArtifactVersions 列举指定产物的历史版本列表；服务未初始化时返回 [codes.Unavailable]。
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

// GetArtifactVersion 读取指定产物某个历史版本的元数据与受控正文快照；服务未初始化时返回 [codes.Unavailable]。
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

// GetArtifactDiff 计算指定产物两个版本之间的结构化文本差异；服务未初始化时返回 [codes.Unavailable]。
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

// UploadArtifactBlobChunk 分片上传大体积产物二进制载荷至 CAS 暂存区；服务未初始化时返回 [codes.Unavailable]。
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

// AbortArtifactBlobUpload 终止未完成的分片上传并清理临时暂存对象；服务未初始化时返回 [codes.Unavailable]。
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

// CreateArtifact 创建新产物并写入首个版本记录；服务未初始化时返回 [codes.Unavailable]。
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

// UpdateArtifact 基于乐观版本控制更新产物正文或元数据并生成新版本；服务未初始化时返回 [codes.Unavailable]。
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

// RestoreArtifactVersion 将指定历史版本内容恢复为最新产物版本；服务未初始化时返回 [codes.Unavailable]。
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

// RenameArtifact 重命名指定产物的标题或逻辑路径；服务未初始化时返回 [codes.Unavailable]。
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

// DeleteArtifact 软删除指定产物至回收站；服务未初始化时返回 [codes.Unavailable]。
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

// RestoreDeletedArtifact 从软删除回收站恢复指定产物；服务未初始化时返回 [codes.Unavailable]。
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

// EraseArtifact 永久抹除指定产物及其版本元数据；服务未初始化时返回 [codes.Unavailable]。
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

// PurgeExpiredArtifacts 清理超过保留期的软删除产物与孤立 CAS 对象；服务未初始化时返回 [codes.Unavailable]。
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

// MarkArtifactSeen 更新客户端对指定产物的已读版本水位；服务未初始化时返回 [codes.Unavailable]。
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

// ListCommentThreads 列举指定产物或文件目标下的统一评论线程；服务未初始化时返回 [codes.Unavailable]。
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

// CreateCommentThread 在指定锚点创建新的产物或代码评论线程；服务未初始化时返回 [codes.Unavailable]。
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

// ReplyCommentThread 向既有评论线程追加一条回复；服务未初始化时返回 [codes.Unavailable]。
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

// SetCommentThreadResolved 标记指定评论线程为已解决或重新打开；服务未初始化时返回 [codes.Unavailable]。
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

// DeleteCommentThread 删除整条评论线程；服务未初始化时返回 [codes.Unavailable]。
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

// DeleteUnsentComment 删除尚未发送给 AI 的本地草稿评论；服务未初始化时返回 [codes.Unavailable]。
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

// MarkCommentsSent 将一批草稿评论标记为已随用户回合发送；服务未初始化时返回 [codes.Unavailable]。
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

// ListArtifactTypes 列举守护进程注册的全部产物类型定义；服务未初始化时返回 [codes.Unavailable]。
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

// GetArtifactTypeGuidance 获取指定产物类型的创作格式规范与提示指导；服务未初始化时返回 [codes.Unavailable]。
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
