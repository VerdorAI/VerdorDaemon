// Package rpcerr 提供 VerdorDaemon 跨模块共享的无循环依赖结构化 gRPC 错误编码器与语言协商拦截器。
//
// 本包依据 design/0079（§3.1–3.4）与 design/0080 仅依赖 `internal/contracts`、`internal/redact`、
// `internal/i18n` 及标准 gRPC / `errdetails` 库，可由 `internal/daemon`、`internal/config`、
// `internal/workspace`、`internal/transport`、`internal/background`、`internal/browser` 与 `internal/computer`
// 等任意业务或传输层共同调用，确保全链路错误契约统一且零循环依赖。
//
// # 核心类型与 API
//
//   - 结构化状态编码：[ToStatus] 将 [contracts.CodedError] 及领域哨兵错误编码为携带
//     `google.rpc.ErrorInfo`、`google.rpc.LocalizedMessage` 与可选 `google.rpc.BadRequest` 的标准 gRPC 状态错误；
//   - 延迟本地化编码：[ToStatusWithoutLocale] 供无 ctx 的既有 0-arg 领域映射函数使用，
//     在保留完整 [contracts.CodedError] 链的前提下延后由拦截器按请求真实语种补挂本地化文案；
//   - 出口补全与原因提取：[EnrichStatus] 在 RPC 出口原位清洗 `Status.Message` 并补全缺失的
//     `ErrorInfo` 与 `LocalizedMessage`（完整保留既有 `BadRequest` / `RetryInfo` 等 Details）；
//     [ExtractErrorReason] 提取统一机器可读 [contracts.ErrorReason] 与脱敏元数据，供流式事件与通知帧复用；
//   - 请求语言协商拦截器：[SettingsLocaleProvider]、[ResolveContextLocale]、
//     [UnaryServerInterceptor] 与 [StreamServerInterceptor]。
//
// # 典型用法
//
// 在 gRPC 服务端挂载语言协商与错误补全拦截器，并在处理器内返回结构化错误：
//
//	opts := []grpc.ServerOption{
//		grpc.ChainUnaryInterceptor(rpcerr.UnaryServerInterceptor(loadSettingsLocale)),
//		grpc.ChainStreamInterceptor(rpcerr.StreamServerInterceptor(loadSettingsLocale)),
//	}
//	_ = opts
//	err := rpcerr.ToStatus(ctx, contracts.ErrNotFound)
//	_ = err
//
// # 脱敏与字段校验边界
//
// 编码出的 `ErrorInfo.Metadata` 全部经 [redact.SanitizeErrorMetadata] 白名单清洗，
// `Status.Message` 经 [redact.SanitizeFallbackDetail] 脱敏并限制长度；
// `google.rpc.BadRequest` 单次最多携带 8 条字段违规记录，每条描述截断至 200 字符。
// 所有导出函数均无可变全局状态，可安全并发调用。
package rpcerr
