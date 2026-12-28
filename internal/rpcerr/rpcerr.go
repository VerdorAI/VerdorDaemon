package rpcerr

import (
	"context"
	"errors"
	"os"
	"strings"
	"unicode/utf8"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/VerdorAI/VerdorDaemon/internal/redact"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	spb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/protoadapt"
	"google.golang.org/protobuf/types/known/anypb"
)

// ==============================
// 导出结构化错误编码与状态补全接口
// ==============================

const (
	maxFieldViolations     = 8   // 单次 google.rpc.BadRequest 最多透传的字段校验错误条数（design/0079 §3.4）
	maxFieldViolationRunes = 200 // 单条字段违规描述的最大字符数上限
)

// ToStatus 将 err 编码为携带 google.rpc.ErrorInfo、google.rpc.LocalizedMessage 及可选 google.rpc.BadRequest
// 的标准 gRPC 状态错误，并对 Status.Message 与元数据执行统一安全脱敏（design/0079 §3.1–3.2）。
//
// 若 err 已经是 gRPC status 错误，则直接委托 [EnrichStatus] 补齐缺失的 LocalizedMessage。
func ToStatus(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if _, ok := status.FromError(err); ok {
		return EnrichStatus(ctx, err)
	}
	locale := i18n.LocaleFromContext(ctx)
	return encodeError(err, locale, true)
}

// ToStatusWithoutLocale 将 [contracts.CodedError] 或领域哨兵错误编码为携带 google.rpc.ErrorInfo（与可选 BadRequest）
// 的标准 gRPC 状态错误，但不提前写入固定语种的 LocalizedMessage，以便传输层拦截器按实际请求 locale 经 [EnrichStatus] 补挂。
//
// 当 err 为 [contracts.CodedError] 时保留原始结构化错误链，以便 [EnrichStatus] 按请求真实语种重渲染
// ErrorInfo、LocalizedMessage 与 BadRequest.field_violations；若绕过拦截器直接读取 status.FromError，
// 仍按 [i18n.DefaultLocale] 提供完整兜底状态。
//
// 专为保留既有 0-arg `mapDomainError(err)` 与 `mapConfigError(err)` 签名兼容而设计。
func ToStatusWithoutLocale(err error) error {
	if err == nil {
		return nil
	}
	var ce *contracts.CodedError
	if errors.As(err, &ce) && ce != nil {
		return &deferredCodedStatusError{ce: ce}
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	return encodeError(err, i18n.DefaultLocale, false)
}

// EnrichStatus 在 RPC 出口兜底补全状态错误：
//   - 若 err 为裸或经 [ToStatusWithoutLocale] 延迟包装的 [contracts.CodedError]，直接按 ctx 解析后的真实 locale
//     重新编码 ErrorInfo + LocalizedMessage + BadRequest，确保字段违规描述与请求语种严格一致；
//   - 若 err 为其余 gRPC Status，基于原始 Status Proto 深拷贝原位清洗 Status.Message，并仅追加缺失的
//     ErrorInfo / LocalizedMessage，完整保留既有 BadRequest / RetryInfo 等全部 Details 绝不丢弃；
//   - 其余非 gRPC 错误原样返回。
func EnrichStatus(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	var ce *contracts.CodedError
	if errors.As(err, &ce) && ce != nil {
		locale := i18n.LocaleFromContext(ctx)
		return encodeCodedError(ce, locale, true)
	}
	st, ok := status.FromError(err)
	if !ok {
		return err
	}
	if st.Code() == codes.OK {
		return err
	}

	var (
		errInfo *errdetails.ErrorInfo
		hasLoc  bool
	)
	for _, d := range st.Details() {
		switch typed := d.(type) {
		case *errdetails.ErrorInfo:
			if errInfo == nil {
				errInfo = typed
			}
		case *errdetails.LocalizedMessage:
			if typed != nil && strings.TrimSpace(typed.GetMessage()) != "" {
				hasLoc = true
			}
		}
	}

	cloned, ok := proto.Clone(st.Proto()).(*spb.Status)
	if !ok || cloned == nil {
		return err
	}

	sanitizedMsg := redact.SanitizeFallbackDetail(cloned.GetMessage())
	changed := sanitizedMsg != cloned.GetMessage()
	cloned.Message = sanitizedMsg

	locale := i18n.LocaleFromContext(ctx)
	if errInfo == nil {
		reason := mapGRPCCodeToReason(st.Code())
		info := &errdetails.ErrorInfo{
			Reason: string(reason),
			Domain: contracts.ErrorDomainVerdor,
		}
		if anyInfo, mErr := anypb.New(info); mErr == nil {
			cloned.Details = append(cloned.Details, anyInfo)
			changed = true
		}
		errInfo = info
	}

	if !hasLoc {
		if msg, found := i18n.LookupError(locale, errInfo.GetReason(), errInfo.GetMetadata()); found && msg != "" {
			if anyLoc, mErr := anypb.New(&errdetails.LocalizedMessage{
				Locale:  locale,
				Message: msg,
			}); mErr == nil {
				cloned.Details = append(cloned.Details, anyLoc)
				changed = true
			}
		}
	}

	if !changed {
		return err
	}
	return status.FromProto(cloned).Err()
}

// ExtractErrorReason 从 [contracts.CodedError]、携带 google.rpc.ErrorInfo 的 gRPC 状态错误或领域哨兵错误中
// 提取统一的机器可读 [contracts.ErrorReason] 与经过白名单脱敏的元数据，供流式事件、通知帧与插件响应复用。
func ExtractErrorReason(err error) (contracts.ErrorReason, map[string]string) {
	if err == nil {
		return "", nil
	}
	var ce *contracts.CodedError
	if errors.As(err, &ce) && ce != nil {
		reason := ce.Reason
		if reason == "" {
			_, reason = mapSentinel(ce.Sentinel)
		}
		if reason == "" {
			reason = contracts.ReasonInternal
		}
		return reason, redact.SanitizeErrorMetadata(ce.Metadata)
	}
	if st, ok := status.FromError(err); ok {
		for _, d := range st.Details() {
			if info, ok := d.(*errdetails.ErrorInfo); ok && info != nil && strings.TrimSpace(info.GetReason()) != "" {
				return contracts.ErrorReason(strings.TrimSpace(info.GetReason())), redact.SanitizeErrorMetadata(info.GetMetadata())
			}
		}
		return mapGRPCCodeToReason(st.Code()), nil
	}
	_, reason := mapSentinel(err)
	return reason, nil
}

func mapGRPCCodeToReason(code codes.Code) contracts.ErrorReason {
	switch code {
	case codes.InvalidArgument:
		return contracts.ReasonInvalidArgument
	case codes.NotFound:
		return contracts.ReasonNotFound
	case codes.AlreadyExists:
		return contracts.ReasonAlreadyExists
	case codes.PermissionDenied:
		return contracts.ReasonPermissionDenied
	case codes.FailedPrecondition:
		return contracts.ReasonPreconditionFailed
	case codes.Unimplemented:
		return contracts.ReasonUnsupported
	case codes.Canceled:
		return contracts.ReasonCanceled
	case codes.DeadlineExceeded:
		return contracts.ReasonDeadlineExceeded
	default:
		return contracts.ReasonInternal
	}
}

// ==============================
// 私有编码器与哨兵错误映射
// ==============================

func encodeError(err error, locale string, includeLocalized bool) error {
	var ce *contracts.CodedError
	if errors.As(err, &ce) && ce != nil {
		return encodeCodedError(ce, locale, includeLocalized)
	}

	code, reason := mapSentinel(err)
	msg := redact.SanitizeFallbackDetail(err.Error())
	st := status.New(code, msg)
	if reason == "" {
		return st.Err()
	}

	details := make([]protoadapt.MessageV1, 0, 2)
	details = append(details, &errdetails.ErrorInfo{
		Reason: string(reason),
		Domain: contracts.ErrorDomainVerdor,
	})
	if includeLocalized {
		if locMsg := i18n.RenderError(locale, reason, nil); locMsg != "" {
			details = append(details, &errdetails.LocalizedMessage{
				Locale:  locale,
				Message: locMsg,
			})
		}
	}
	if detailed, wErr := st.WithDetails(details...); wErr == nil {
		return detailed.Err()
	}
	return st.Err()
}

type deferredCodedStatusError struct {
	ce *contracts.CodedError // 待出口拦截器按请求真实语种重渲染的结构化错误
}

// Error 返回按默认语言兜底编码后的 gRPC 状态错误文本。
func (e *deferredCodedStatusError) Error() string {
	return e.GRPCStatus().Err().Error()
}

// GRPCStatus 实现 gRPC status 接口，绕过拦截器直读时提供按默认语言编码的兜底状态。
func (e *deferredCodedStatusError) GRPCStatus() *status.Status {
	return encodeCodedErrorStatus(e.ce, i18n.DefaultLocale, false)
}

// Unwrap 暴露底层 [*contracts.CodedError] 以支持 [errors.As] 与 [EnrichStatus] 延迟按真实语种渲染。
func (e *deferredCodedStatusError) Unwrap() error {
	return e.ce
}

func encodeCodedError(ce *contracts.CodedError, locale string, includeLocalized bool) error {
	return encodeCodedErrorStatus(ce, locale, includeLocalized).Err()
}

func encodeCodedErrorStatus(ce *contracts.CodedError, locale string, includeLocalized bool) *status.Status {
	code, fallbackReason := mapSentinel(ce.Sentinel)
	reason := ce.Reason
	if reason == "" {
		reason = fallbackReason
	}
	if reason == "" {
		reason = contracts.ReasonInternal
	}

	safeMeta := redact.SanitizeErrorMetadata(ce.Metadata)
	rawFallback := strings.TrimSpace(ce.Fallback)
	if rawFallback == "" {
		rawFallback = ce.Error()
	}
	st := status.New(code, redact.SanitizeFallbackDetail(rawFallback))

	details := make([]protoadapt.MessageV1, 0, 3)
	info := &errdetails.ErrorInfo{
		Reason: string(reason),
		Domain: contracts.ErrorDomainVerdor,
	}
	if len(safeMeta) > 0 {
		info.Metadata = safeMeta
	}
	details = append(details, info)

	if includeLocalized {
		if locMsg := i18n.RenderError(locale, reason, safeMeta); locMsg != "" {
			details = append(details, &errdetails.LocalizedMessage{
				Locale:  locale,
				Message: locMsg,
			})
		}
	}

	if badReq := buildBadRequest(ce.Violations, locale); badReq != nil {
		details = append(details, badReq)
	}

	if detailed, wErr := st.WithDetails(details...); wErr == nil {
		return detailed
	}
	return st
}

func buildBadRequest(violations []contracts.FieldViolation, locale string) *errdetails.BadRequest {
	if len(violations) == 0 {
		return nil
	}
	items := make([]*errdetails.BadRequest_FieldViolation, 0, min(len(violations), maxFieldViolations))
	for _, v := range violations {
		if len(items) >= maxFieldViolations {
			break
		}
		field := strings.TrimSpace(v.Field)
		if field == "" {
			continue
		}
		safeMeta := redact.SanitizeErrorMetadata(v.Metadata)
		desc := i18n.RenderError(locale, v.Reason, safeMeta)
		if desc == "" {
			continue
		}
		items = append(items, &errdetails.BadRequest_FieldViolation{
			Field:       field,
			Description: truncateRunes(desc, maxFieldViolationRunes),
		})
	}
	if len(items) == 0 {
		return nil
	}
	return &errdetails.BadRequest{
		FieldViolations: items,
	}
}

func mapSentinel(err error) (codes.Code, contracts.ErrorReason) {
	if err == nil {
		return codes.Internal, contracts.ReasonInternal
	}
	switch {
	case errors.Is(err, contracts.ErrMountOutcomeUnknown):
		return codes.Unknown, contracts.ReasonMountOutcomeUnknown
	case errors.Is(err, contracts.ErrWorkspacePresetConflict):
		return codes.Aborted, contracts.ReasonPresetRevisionMismatch
	case errors.Is(err, contracts.ErrWorkspacePresetNameTaken):
		return codes.AlreadyExists, contracts.ReasonPresetNameTaken
	case errors.Is(err, contracts.ErrSubSessionPreset):
		return codes.PermissionDenied, contracts.ReasonSubSessionPresetForbidden
	case errors.Is(err, contracts.ErrComputerLocalPeerDenied),
		errors.Is(err, contracts.ErrComputerCallerUnauthorized),
		errors.Is(err, contracts.ErrComputerDenied):
		return codes.PermissionDenied, contracts.ReasonComputerUsePermissionDenied
	case errors.Is(err, contracts.ErrComputerUseDisabled),
		errors.Is(err, contracts.ErrComputerPaused),
		errors.Is(err, contracts.ErrComputerStopped),
		errors.Is(err, contracts.ErrComputerStaleSnapshot),
		errors.Is(err, contracts.ErrComputerDeliveryUnknown):
		return codes.FailedPrecondition, contracts.ReasonComputerUsePreconditionFailed
	case errors.Is(err, contracts.ErrComputerBusy),
		errors.Is(err, contracts.ErrComputerTargetLost),
		errors.Is(err, contracts.ErrComputerUnavailable):
		return codes.Unavailable, contracts.ReasonComputerUseUnavailable
	case errors.Is(err, contracts.ErrRemoteForbidden):
		return codes.PermissionDenied, contracts.ReasonConfigRemoteUpdateForbidden
	case errors.Is(err, contracts.ErrPermissionDenied),
		errors.Is(err, os.ErrPermission):
		return codes.PermissionDenied, contracts.ReasonPermissionDenied
	case errors.Is(err, contracts.ErrNotFound):
		return codes.NotFound, contracts.ReasonNotFound
	case errors.Is(err, contracts.ErrAlreadyExists):
		return codes.AlreadyExists, contracts.ReasonAlreadyExists
	case errors.Is(err, contracts.ErrSocketPathTooLong):
		return codes.InvalidArgument, contracts.ReasonConfigSocketPathTooLong
	case errors.Is(err, contracts.ErrConfigInvalid):
		return codes.InvalidArgument, contracts.ReasonConfigInvalid
	case errors.Is(err, contracts.ErrInvalidArgument):
		return codes.InvalidArgument, contracts.ReasonInvalidArgument
	case errors.Is(err, contracts.ErrUnsupported):
		return codes.Unimplemented, contracts.ReasonUnsupported
	case errors.Is(err, contracts.ErrDirtyWorktree):
		return codes.FailedPrecondition, contracts.ReasonWorktreeDirty
	case errors.Is(err, contracts.ErrWorkspaceExternalDrift):
		return codes.FailedPrecondition, contracts.ReasonWorkspaceExternalDrift
	case errors.Is(err, contracts.ErrInstructionLoad):
		return codes.FailedPrecondition, contracts.ReasonInstructionLoadFailed
	case errors.Is(err, contracts.ErrIsolationProfileConflict):
		return codes.FailedPrecondition, contracts.ReasonHarnessIsolationProfileConflict
	case errors.Is(err, contracts.ErrDaemonLocked):
		return codes.FailedPrecondition, contracts.ReasonConfigDaemonLocked
	case errors.Is(err, contracts.ErrCapabilityDisabled):
		return codes.FailedPrecondition, contracts.ReasonConfigCapabilityDisabled
	case errors.Is(err, contracts.ErrModeSwitchRequiresRestart):
		return codes.FailedPrecondition, contracts.ReasonSessionModeSwitchRequiresRestart
	case errors.Is(err, contracts.ErrModelSwitchRequiresRestart):
		return codes.FailedPrecondition, contracts.ReasonSessionModelSwitchRequiresRestart
	case errors.Is(err, contracts.ErrEffortSwitchRequiresRestart):
		return codes.FailedPrecondition, contracts.ReasonSessionEffortSwitchRequiresRestart
	case errors.Is(err, contracts.ErrAuthRequired):
		return codes.FailedPrecondition, contracts.ReasonSessionAuthRequired
	case errors.Is(err, contracts.ErrPreconditionFailed):
		return codes.FailedPrecondition, contracts.ReasonPreconditionFailed
	case errors.Is(err, context.Canceled):
		return codes.Canceled, contracts.ReasonCanceled
	case errors.Is(err, context.DeadlineExceeded),
		errors.Is(err, os.ErrDeadlineExceeded):
		return codes.DeadlineExceeded, contracts.ReasonDeadlineExceeded
	default:
		return codes.Internal, contracts.ReasonInternal
	}
}

func truncateRunes(s string, maxRunes int) string {
	if maxRunes <= 0 || utf8.RuneCountInString(s) <= maxRunes {
		return s
	}
	runes := []rune(s)
	return string(runes[:maxRunes-1]) + "…"
}
