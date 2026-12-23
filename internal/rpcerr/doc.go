// Package rpcerr 提供 VerdorDaemon 跨模块共享的无循环依赖结构化 gRPC 错误编码器与语言协商拦截器（design/0079 §3.2 · design/0080）。
//
// 本包仅依赖 internal/contracts、internal/redact、internal/i18n 及标准 gRPC/errdetails 库，
// 可由 internal/daemon、internal/config、internal/transport、internal/background、internal/browser
// 等任意业务或传输层共同调用，避免包循环依赖：
//   - [ToStatus] 将 [contracts.CodedError] 及领域哨兵错误编码为携带 google.rpc.ErrorInfo、
//     google.rpc.LocalizedMessage 与可选 google.rpc.BadRequest 的标准 gRPC Status，并清洗 Status.Message；
//   - [ToStatusWithoutLocale] 为无上下文的既有 0-arg 领域映射函数（如 mapDomainError、mapConfigError）提供
//     结构化 ErrorInfo 编码，留待传输层拦截器经 [EnrichStatus] 按请求 locale 补挂 LocalizedMessage；
//   - [UnaryServerInterceptor] 与 [StreamServerInterceptor] 负责为全部三套 gRPC 服务端统一注入解析后的
//     请求 locale，并在出口对所有携带 ErrorInfo 但缺失 LocalizedMessage 的状态错误执行兜底本地化。
package rpcerr
