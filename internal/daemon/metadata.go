package daemon

import (
	"context"
	"errors"
	"os"
	"regexp"
	"strings"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/rpcerr"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// ErrorDomainVerdor 是 VerdorDaemon 挂载在 google.rpc.ErrorInfo 上的统一结构化错误域标识（BUG 0112）。
const ErrorDomainVerdor = contracts.ErrorDomainVerdor

// errorWithReason 构造携带标准 google.rpc.ErrorInfo 的 gRPC 状态错误，供多端（Desktop/Mobile/CLI）
// 按机器可读 reason 分流，无需正则匹配报错文案（BUG 0112）。
func errorWithReason(code codes.Code, reason, msg string, meta ...map[string]string) error {
	st := status.New(code, msg)
	if reason == "" {
		return st.Err()
	}
	info := &errdetails.ErrorInfo{
		Reason: reason,
		Domain: ErrorDomainVerdor,
	}
	if len(meta) > 0 && len(meta[0]) > 0 {
		info.Metadata = meta[0]
	}
	if detailed, err := st.WithDetails(info); err == nil {
		return detailed.Err()
	}
	return st.Err()
}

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

// mapDomainError 将 internal/contracts 中的结构化错误、领域哨兵错误及上下文取消错误映射为标准 gRPC 状态错误。
func mapDomainError(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	var ce *contracts.CodedError
	if errors.As(err, &ce) {
		return rpcerr.ToStatusWithoutLocale(err)
	}
	switch {
	case errors.Is(err, contracts.ErrMountOutcomeUnknown):
		return errorWithReason(codes.Unknown, "MOUNT_OUTCOME_UNKNOWN", contracts.ErrMountOutcomeUnknown.Error())
	case errors.Is(err, contracts.ErrWorkspacePresetConflict):
		return errorWithReason(codes.Aborted, "PRESET_REVISION_MISMATCH", err.Error())
	case errors.Is(err, contracts.ErrWorkspacePresetNameTaken):
		return errorWithReason(codes.AlreadyExists, "PRESET_NAME_TAKEN", err.Error())
	case errors.Is(err, contracts.ErrSubSessionPreset):
		return errorWithReason(codes.PermissionDenied, "SUBSESSION_PRESET_FORBIDDEN", err.Error())
	case errors.Is(err, contracts.ErrComputerLocalPeerDenied),
		errors.Is(err, contracts.ErrComputerCallerUnauthorized),
		errors.Is(err, contracts.ErrComputerDenied):
		return errorWithReason(codes.PermissionDenied, "COMPUTER_USE_PERMISSION_DENIED", err.Error())
	case errors.Is(err, contracts.ErrComputerUseDisabled),
		errors.Is(err, contracts.ErrComputerPaused),
		errors.Is(err, contracts.ErrComputerStopped),
		errors.Is(err, contracts.ErrComputerStaleSnapshot),
		errors.Is(err, contracts.ErrComputerDeliveryUnknown):
		return errorWithReason(codes.FailedPrecondition, "COMPUTER_USE_PRECONDITION_FAILED", err.Error())
	case errors.Is(err, contracts.ErrComputerBusy),
		errors.Is(err, contracts.ErrComputerTargetLost),
		errors.Is(err, contracts.ErrComputerUnavailable):
		return errorWithReason(codes.Unavailable, "COMPUTER_USE_UNAVAILABLE", err.Error())
	case errors.Is(err, contracts.ErrRemoteForbidden):
		return errorWithReason(codes.PermissionDenied, string(contracts.ReasonConfigRemoteUpdateForbidden), err.Error())
	case errors.Is(err, contracts.ErrPermissionDenied),
		errors.Is(err, os.ErrPermission):
		return errorWithReason(codes.PermissionDenied, "PERMISSION_DENIED", err.Error())
	case errors.Is(err, contracts.ErrNotFound):
		return errorWithReason(codes.NotFound, "NOT_FOUND", err.Error())
	case errors.Is(err, contracts.ErrAlreadyExists):
		return errorWithReason(codes.AlreadyExists, "ALREADY_EXISTS", err.Error())
	case errors.Is(err, contracts.ErrSocketPathTooLong):
		return errorWithReason(codes.InvalidArgument, string(contracts.ReasonConfigSocketPathTooLong), err.Error())
	case errors.Is(err, contracts.ErrConfigInvalid):
		return errorWithReason(codes.InvalidArgument, "CONFIG_INVALID", err.Error())
	case errors.Is(err, contracts.ErrInvalidArgument):
		return errorWithReason(codes.InvalidArgument, "INVALID_ARGUMENT", err.Error())
	case errors.Is(err, contracts.ErrUnsupported):
		return errorWithReason(codes.Unimplemented, "UNSUPPORTED", err.Error())
	case errors.Is(err, contracts.ErrDirtyWorktree):
		return errorWithReason(codes.FailedPrecondition, "WORKTREE_DIRTY", err.Error())
	case errors.Is(err, contracts.ErrWorkspaceExternalDrift):
		return errorWithReason(codes.FailedPrecondition, "WORKSPACE_EXTERNAL_DRIFT", err.Error())
	case errors.Is(err, contracts.ErrInstructionLoad):
		return errorWithReason(codes.FailedPrecondition, "INSTRUCTION_LOAD_FAILED", err.Error())
	case errors.Is(err, contracts.ErrIsolationProfileConflict):
		return errorWithReason(codes.FailedPrecondition, "HARNESS_ISOLATION_PROFILE_CONFLICT", err.Error())
	case errors.Is(err, contracts.ErrDaemonLocked):
		return errorWithReason(codes.FailedPrecondition, string(contracts.ReasonConfigDaemonLocked), err.Error())
	case errors.Is(err, contracts.ErrCapabilityDisabled):
		return errorWithReason(codes.FailedPrecondition, string(contracts.ReasonConfigCapabilityDisabled), err.Error())
	case errors.Is(err, contracts.ErrModeSwitchRequiresRestart):
		return errorWithReason(codes.FailedPrecondition, string(contracts.ReasonSessionModeSwitchRequiresRestart), err.Error())
	case errors.Is(err, contracts.ErrModelSwitchRequiresRestart):
		return errorWithReason(codes.FailedPrecondition, string(contracts.ReasonSessionModelSwitchRequiresRestart), err.Error())
	case errors.Is(err, contracts.ErrEffortSwitchRequiresRestart):
		return errorWithReason(codes.FailedPrecondition, string(contracts.ReasonSessionEffortSwitchRequiresRestart), err.Error())
	case errors.Is(err, contracts.ErrAuthRequired):
		return errorWithReason(codes.FailedPrecondition, string(contracts.ReasonSessionAuthRequired), err.Error())
	case errors.Is(err, contracts.ErrPreconditionFailed):
		return errorWithReason(codes.FailedPrecondition, "PRECONDITION_FAILED", err.Error())
	case errors.Is(err, context.Canceled):
		return errorWithReason(codes.Canceled, "CANCELED", err.Error())
	case errors.Is(err, context.DeadlineExceeded):
		return errorWithReason(codes.DeadlineExceeded, "DEADLINE_EXCEEDED", err.Error())
	default:
		return status.Error(codes.Internal, err.Error())
	}
}

// mapSessionLookupError 将会话查询返回的 ErrNotFound 提升为带 SESSION_NOT_FOUND 原因码的结构化状态错误。
func mapSessionLookupError(ctx context.Context, sessionID string, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, contracts.ErrNotFound) {
		var ce *contracts.CodedError
		if !errors.As(err, &ce) {
			sid := strings.TrimSpace(sessionID)
			return rpcerr.ToStatus(ctx, contracts.WrapCodedError(
				contracts.ErrNotFound,
				contracts.ReasonSessionNotFound,
				err,
				"session not found",
				map[string]string{"session_id": sid},
			))
		}
	}
	return rpcerr.ToStatus(ctx, err)
}

// archivedSessionReadOnlyError 构造已归档会话只读拒绝的结构化 gRPC 状态错误。
func archivedSessionReadOnlyError(ctx context.Context, fallback string) error {
	if strings.TrimSpace(fallback) == "" {
		fallback = "archived session is read-only"
	}
	return rpcerr.ToStatus(ctx, contracts.NewCodedError(
		contracts.ErrPreconditionFailed,
		contracts.ReasonSessionArchivedReadOnly,
		fallback,
		nil,
	))
}

// isCanceledRPCError 统一判定错误是否属于客户端主动取消（兼容标准 gRPC codes.Canceled 与裸 context.Canceled）。
func isCanceledRPCError(err error) bool {
	return errors.Is(err, context.Canceled) || status.Code(err) == codes.Canceled
}

// normalizeStreamError 将流式 RPC 退出或发送阶段的上下文取消/超时错误规范为标准 gRPC 状态错误，
// 避免裸 context.Canceled / context.DeadlineExceeded 被 gRPC 误编为 codes.Unknown。
//
// 判定顺序不可调换：先保留已实现 gRPC Status 的框架级真实错误（如 codes.Internal 序列化错误），
// 仅在底层返回非 Status 传输错误且流上下文已取消/超时时才归一为对应上下文状态码。
func normalizeStreamError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return mapDomainError(err)
	}
	if ctx != nil && ctx.Err() != nil {
		return mapDomainError(ctx.Err())
	}
	return err
}

var (
	logBearerSecretRe = regexp.MustCompile(`(?i)\b(Bearer\s+)[A-Za-z0-9._~+/=-]{8,}`)
	logKeyValueSecretRe = regexp.MustCompile(`(?i)((?:api[_-]?key|access[_-]?token|refresh[_-]?token|token|secret|password|authorization)\s*[=:]\s*["']?)[^\s"',;&]+`)
	logPrefixSecretRe = regexp.MustCompile(`\b(?:sk-[A-Za-z0-9_-]{12,}|vhub_[A-Za-z0-9_-]{8,}|ghp_[A-Za-z0-9]{16,})`)
)

// sanitizeLogError 对写入守护进程日志的错误摘要执行凭据掩码与长度截断，防止底层 CLI 回显泄露敏感令牌。
func sanitizeLogError(err error) string {
	if err == nil {
		return ""
	}
	s := err.Error()
	s = logBearerSecretRe.ReplaceAllString(s, "${1}[REDACTED]")
	s = logKeyValueSecretRe.ReplaceAllString(s, "${1}[REDACTED]")
	s = logPrefixSecretRe.ReplaceAllString(s, "[REDACTED]")
	s = strings.ReplaceAll(s, "\r", " ")
	s = strings.ReplaceAll(s, "\n", " ")
	const maxLogErrBytes = 512
	if len(s) > maxLogErrBytes {
		s = s[:maxLogErrBytes] + "...(truncated)"
	}
	return s
}
