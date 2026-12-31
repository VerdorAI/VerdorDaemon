package pluginsdk

import (
	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 导出结构化插件错误构造与提取辅助
// ==============================

// NewPluginError 构造携带统一 [pluginv1.PluginErrorCode] 与描述信息的结构化错误对象。
func NewPluginError(code pluginv1.PluginErrorCode, message string) *pluginv1.PluginErrorInfo {
	return &pluginv1.PluginErrorInfo{
		Code:    code,
		Message: message,
	}
}

// StatusError 将 [pluginv1.PluginErrorInfo] 包装为携带结构化 Detail 的标准 gRPC status 错误，
// 使 gRPC 插件与 WASM 线性内存插件获得完全一致的错误码语义。
func StatusError(info *pluginv1.PluginErrorInfo) error {
	if info == nil {
		return nil
	}
	grpcCode := GRPCCodeForPluginError(info.GetCode())
	st := status.New(grpcCode, info.GetMessage())
	withDetail, err := st.WithDetails(info)
	if err != nil {
		return st.Err()
	}
	return withDetail.Err()
}

// ExtractPluginError 从 gRPC 返回错误中提取 [pluginv1.PluginErrorInfo]。
// 若错误未附加显式 Detail，则依据 gRPC status code 映射兜底返回等价的结构化错误对象。
func ExtractPluginError(err error) *pluginv1.PluginErrorInfo {
	if err == nil {
		return nil
	}
	st, ok := status.FromError(err)
	if !ok {
		return &pluginv1.PluginErrorInfo{
			Code:    pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INTERNAL,
			Message: err.Error(),
		}
	}
	for _, d := range st.Details() {
		if info, matched := d.(*pluginv1.PluginErrorInfo); matched && info != nil {
			return info
		}
	}
	return &pluginv1.PluginErrorInfo{
		Code:    PluginErrorCodeForGRPC(st.Code()),
		Message: st.Message(),
	}
}

// GRPCCodeForPluginError 将插件结构化错误码映射为对应的 gRPC status code。
func GRPCCodeForPluginError(code pluginv1.PluginErrorCode) codes.Code {
	switch code {
	case pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
		pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH:
		return codes.PermissionDenied
	case pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_CONFLICT:
		return codes.Aborted
	case pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_RATE_LIMITED,
		pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_QUOTA_EXCEEDED:
		return codes.ResourceExhausted
	case pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_APPROVAL_REQUIRED,
		pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_FAILED_PRECONDITION:
		return codes.FailedPrecondition
	case pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_NOT_FOUND:
		return codes.NotFound
	case pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT:
		return codes.InvalidArgument
	case pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE:
		return codes.Unavailable
	default:
		return codes.Internal
	}
}

// PluginErrorCodeForGRPC 将 gRPC status code 兜底映射为对应的插件结构化错误码。
func PluginErrorCodeForGRPC(code codes.Code) pluginv1.PluginErrorCode {
	switch code {
	case codes.PermissionDenied, codes.Unauthenticated:
		return pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED
	case codes.Aborted, codes.AlreadyExists:
		return pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_CONFLICT
	case codes.ResourceExhausted:
		return pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_RATE_LIMITED
	case codes.FailedPrecondition:
		return pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_APPROVAL_REQUIRED
	case codes.NotFound:
		return pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_NOT_FOUND
	case codes.InvalidArgument:
		return pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT
	case codes.Unavailable, codes.Unimplemented:
		return pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE
	default:
		return pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INTERNAL
	}
}
