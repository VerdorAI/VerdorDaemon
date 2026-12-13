package daemon

import (
	"context"
	"errors"
	"os"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// ==============================
// 导出身份结构与提取器
// ==============================

// ClientIdentity 保存从 gRPC 入站请求元数据中解析出的调用方客户端身份信息。
//
// 安全边界：InternalParentMCP 仅允许由进程内 DaemonCorePool 编排器构造并置位；
// 一切经由外部 gRPC 元数据解析的 [ExtractClientIdentity] 恒为 false，严禁客户端伪造。
type ClientIdentity struct {
	Kind              string // 客户端类型标识（对应 x-verdor-client-kind 请求头）
	ID                string // 客户端实例唯一标识（对应 x-verdor-client-id 请求头）
	InternalParentMCP bool   // 仅服务端内部父会话 MCP 调度通道可置位，用于穿透 AI_MANAGED 门禁
}

// ExtractClientIdentity 从入站上下文 ctx 的 gRPC 元数据中提取客户端类型与客户端 ID。
//
// 当 ctx 不含入站元数据或缺少对应键时，返回零值或部分填充的 [ClientIdentity]。
func ExtractClientIdentity(ctx context.Context) ClientIdentity {
	var id ClientIdentity
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if vals := md.Get(contracts.MetadataClientKind); len(vals) > 0 {
			id.Kind = vals[0]
		}
		if vals := md.Get(contracts.MetadataClientID); len(vals) > 0 {
			id.ID = vals[0]
		}
	}
	return id
}

// ==============================
// 私有领域错误码映射
// ==============================

// mapDomainError 将 internal/contracts 中的领域哨兵错误及上下文取消错误映射为标准 gRPC 状态错误。
func mapDomainError(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	switch {
	case errors.Is(err, contracts.ErrMountOutcomeUnknown):
		return status.Error(codes.Unknown, contracts.ErrMountOutcomeUnknown.Error())
	case errors.Is(err, contracts.ErrWorkspacePresetConflict):
		return status.Error(codes.Aborted, err.Error())
	case errors.Is(err, contracts.ErrWorkspacePresetNameTaken):
		return status.Error(codes.AlreadyExists, err.Error())
	case errors.Is(err, contracts.ErrSubSessionPreset), errors.Is(err, os.ErrPermission):
		return status.Error(codes.PermissionDenied, err.Error())
	case errors.Is(err, contracts.ErrNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, contracts.ErrAlreadyExists):
		return status.Error(codes.AlreadyExists, err.Error())
	case errors.Is(err, contracts.ErrInvalidArgument), errors.Is(err, contracts.ErrConfigInvalid):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, contracts.ErrUnsupported):
		return status.Error(codes.Unimplemented, err.Error())
	case errors.Is(err, contracts.ErrPreconditionFailed),
		errors.Is(err, contracts.ErrDirtyWorktree),
		errors.Is(err, contracts.ErrWorkspaceExternalDrift),
		errors.Is(err, contracts.ErrInstructionLoad):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, err.Error())
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, err.Error())
	default:
		return status.Error(codes.Internal, err.Error())
	}
}
