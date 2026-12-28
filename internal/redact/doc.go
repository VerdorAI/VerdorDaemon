// Package redact 为 VerdorDaemon 提供统一的日志、诊断、用量与结构化错误参数脱敏及用户目录掩码能力。
//
// 本包依据 design/0056、design/0077、design/0079（§4.3）与 design/0081 收口全仓文本与错误元数据清洗规则，
// 保证导出日志、运行期文件日志、后台终端只读日志、配额状态消息及对外 `google.rpc.ErrorInfo.Metadata`
// 均经过幂等脱敏，绝不外泄 API 密钥、OAuth/Hub 令牌、Cookie、私钥块、URL 内嵌凭据或完整邮箱地址。
//
// # 核心常量与 API
//
//   - 占位与配置：[Placeholder]（`"[REDACTED]"`）与 [Options]（控制是否掩码宿主用户主目录段为 `~`）；
//   - 文本与账号脱敏：[SanitizeText]、[SanitizeTextWithOptions]、[SanitizeSecretsWithoutEmail]
//     （面向后台/终端只读日志流，保留 git 作者或测试邮箱不误打码）与 [MaskAccount]；
//   - 结构化错误参数清洗：[SanitizeErrorMetadata]（白名单键过滤、路径基名缩减、最多 12 个键、单值 <= 256 UTF-8 字节）
//     与 [SanitizeFallbackDetail]（清洗 gRPC `Status.Message` 与 L3 诊断兜底摘要，上限 512 UTF-8 字节）。
//
// # 典型用法
//
// 对包含敏感凭据与本机路径的日志行执行脱敏，并过滤即将写入 gRPC ErrorInfo 的元数据：
//
//	cleaned, hits := redact.SanitizeTextWithOptions(rawLine, redact.Options{
//		MaskHomeDir: true,
//	})
//	safeMeta := redact.SanitizeErrorMetadata(map[string]string{
//		"target_name": "/Users/alice/repo",
//		"api_key":     "sk-secret-value",
//	})
//	_, _, _ = cleaned, hits, safeMeta
//
// # 安全与幂等边界
//
// 本包仅依赖 Go 标准库，零外部依赖，且全部导出函数无共享可变状态，可安全并发调用。
// 所有清洗函数均严格满足幂等性（二次调用不产生重复改写，也不会重复累加命中计数），
// UTF-8 字节截断始终对齐合法字符边界，绝不破坏多字节编码。
package redact
