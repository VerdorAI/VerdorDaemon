package contracts

import (
	"errors"
	"maps"
	"strings"
)

// 领域哨兵错误，用于在 gRPC 边界与调用层通过 errors.Is 进行统一语义映射；其运行时错误文本属于对外稳定契约。
var (
	ErrNotFound                  = errors.New("resource not found")                                       // 目标资源或持久化记录不存在。
	ErrAlreadyExists             = errors.New("resource already exists")                                  // 具有相同唯一标识的资源已存在。
	ErrInvalidArgument           = errors.New("invalid argument")                                         // 调用参数为空、格式非法或超出约定范围。
	ErrUnsupported               = errors.New("operation not supported by harness")                       // 当前选择的执行引擎不支持该控制操作。
	ErrPreconditionFailed        = errors.New("precondition failed")                                      // 当前状态或外部依赖未满足执行前置条件。
	ErrDirtyWorktree             = errors.New("git worktree has uncommitted changes")                     // 目标 Git 工作树存在未提交改动。
	ErrAlreadyResolved           = errors.New("approval already resolved")                                // 工具审批请求已被其他客户端率先裁决。
	ErrConfigInvalid             = errors.New("configuration is invalid")                                 // 配置文件结构、键名风格、权限或安全策略不合法。
	ErrInstructionLoad           = errors.New("failed to load global instruction")                        // 加载全局指令文件失败（含符号链接失效或非 UTF-8 内容）。
	ErrSocketPathTooLong         = errors.New("unix socket path exceeds platform byte limit")             // Unix 域套接字路径或其临时接管路径超出平台字节上限。
	ErrDaemonLocked              = errors.New("another daemon instance holds the host lock")              // 另一个守护进程实例当前持有宿主机互斥锁。
	ErrModeSwitchRequiresRestart   = errors.New("permission mode switch requires harness restart")        // 底层执行引擎不支持对话途中热切该权限模式，需经安全边界重启同会话生效。
	ErrModelSwitchRequiresRestart  = errors.New("model switch requires harness restart")                  // 底层执行引擎不支持对话途中热切该模型，需经安全边界重启同会话生效。
	ErrEffortSwitchRequiresRestart = errors.New("effort switch requires harness restart")                 // 底层执行引擎不支持对话途中热切该思考深度，需经安全边界重启同会话生效。
	ErrCapabilityDisabled        = errors.New("platform built-in AI capability is disabled")              // 平台内置高阶能力未开启、目标子能力关闭或尚无可用模型凭据。
	ErrWorkspaceExternalDrift    = errors.New("workspace has uncommitted external edits after last turn") // 对话结束后存在外部手动修改的工作区文件，需显式 force 确认后再还原检查点。
	ErrAuthRequired              = errors.New("authentication required by external harness")              // 外部执行引擎明确要求先完成账号认证（如 ACP -32000）。
	ErrRemoteForbidden           = errors.New("operation is forbidden over remote connections")           // 当前宿主机未开启远程管理授权，禁止经由 Direct TLS / Hub Relay 执行安装或命令注册。
	ErrPermissionDenied          = errors.New("permission denied")                                        // 调用方无权执行目标操作或用户拒绝授权。
	ErrIsolationProfileConflict  = errors.New("harness isolation profile path conflict")                  // 外部引擎托管隔离目录中的白名单条目被非常规类型文件或目录占据，无法建立单层软链。
)

// 标准 gRPC 入站元数据键名，遵循设计规范中的客户端鉴权、身份与语言偏好透传约定（design/0080 §3.1）。
const (
	MetadataAuthorization = "authorization"        // 携带直连 Bearer 令牌的授权头键名。
	MetadataClientKind    = "x-verdor-client-kind" // 标识调用方客户端类型的元数据键名（如 cli 或 desktop）。
	MetadataClientID      = "x-verdor-client-id"   // 标识调用方客户端实例的唯一元数据键名。
	MetadataClientLocale  = "x-verdor-locale"      // 标识调用方请求语言的 BCP-47 元数据键名（如 zh-CN 或 en-US）。
)

// ErrorDomainVerdor 是 VerdorDaemon 挂载在 google.rpc.ErrorInfo 上的统一结构化错误域标识（design/0079 · BUG 0112）。
const ErrorDomainVerdor = "verdor.core.v1"

// ProtocolVersion 是当前 verdor.core.v1 线协议的受支持版本号。
const ProtocolVersion uint32 = 1

// ==============================
// 结构化领域错误契约（design/0079）
// ==============================

// ErrorReason 表示挂载在 google.rpc.ErrorInfo.reason 上的大蛇形机器可读业务原因码。
type ErrorReason string

// FieldViolation 表示单个请求字段的校验失败详情（最终由 internal/rpcerr 映射为 google.rpc.BadRequest）。
type FieldViolation struct {
	Field    string            // 请求 Proto 字段路径，例如 "origin_root_path"
	Reason   ErrorReason       // 字段级机器可读原因码
	Metadata map[string]string // 白名单安全插值参数
}

// CodedError 封装领域哨兵错误、机器可读业务原因码、安全元数据及可选字段违规清单（design/0079 §3.2）。
//
// 通过实现 [CodedError.Unwrap]，确保全仓既有的 `errors.Is(err, contracts.ErrInvalidArgument)` 等断言
// 100% 向后兼容；同时 Cause 仅用于服务端日志与错误链溯源，严禁直接暴露给 L0–L2 用户文案。
type CodedError struct {
	Sentinel   error             // 领域哨兵错误（如 ErrInvalidArgument / ErrPreconditionFailed）
	Reason     ErrorReason       // 机器可读业务原因码（如 ReasonProjectPathContainsVerdorRoot）
	Metadata   map[string]string // 仅允许安全白名单插值参数（经 internal/redact 清洗）
	Violations []FieldViolation  // 可选字段级校验失败详情
	Cause      error             // 可选内部根因（仅用于服务端日志与 errors.Is 匹配）
	Fallback   string            // 英文工程兜底摘要（供日志与开发隔离态 L3 脱敏摘要查阅）
}

// Error 返回面向服务端日志与调试兜底的错误摘要文本。
func (e *CodedError) Error() string {
	if e == nil {
		return ""
	}
	if s := strings.TrimSpace(e.Fallback); s != "" {
		return s
	}
	if e.Cause != nil {
		return e.Cause.Error()
	}
	if e.Sentinel != nil {
		return e.Sentinel.Error()
	}
	return string(e.Reason)
}

// Unwrap 返回关联的 Sentinel 与 Cause 错误，确保 `errors.Is` / `errors.As` 同时命中领域哨兵与底层根因。
func (e *CodedError) Unwrap() error {
	if e == nil {
		return nil
	}
	if e.Sentinel != nil && e.Cause != nil {
		return errors.Join(e.Sentinel, e.Cause)
	}
	if e.Sentinel != nil {
		return e.Sentinel
	}
	return e.Cause
}

// WithCause 为当前 [CodedError] 附带底层根因并返回自身以便链式调用。
func (e *CodedError) WithCause(cause error) *CodedError {
	if e == nil {
		return nil
	}
	e.Cause = cause
	return e
}

// WithViolations 为当前 [CodedError] 追加字段级校验违规详情并返回自身以便链式调用。
func (e *CodedError) WithViolations(violations ...FieldViolation) *CodedError {
	if e == nil {
		return nil
	}
	for _, v := range violations {
		cloned := FieldViolation{
			Field:  strings.TrimSpace(v.Field),
			Reason: v.Reason,
		}
		if len(v.Metadata) > 0 {
			cloned.Metadata = maps.Clone(v.Metadata)
		}
		e.Violations = append(e.Violations, cloned)
	}
	return e
}

// NewCodedError 构造一个不带外部 Cause 的结构化领域错误 [CodedError]。
func NewCodedError(sentinel error, reason ErrorReason, fallback string, metadata map[string]string) *CodedError {
	var meta map[string]string
	if len(metadata) > 0 {
		meta = maps.Clone(metadata)
	}
	return &CodedError{
		Sentinel: sentinel,
		Reason:   reason,
		Metadata: meta,
		Fallback: fallback,
	}
}

// WrapCodedError 构造一个包裹底层根因 cause 的结构化领域错误 [CodedError]。
func WrapCodedError(sentinel error, reason ErrorReason, cause error, fallback string, metadata map[string]string) *CodedError {
	ce := NewCodedError(sentinel, reason, fallback, metadata)
	ce.Cause = cause
	return ce
}

// NewFieldViolation 构造单个字段校验违规记录 [FieldViolation]。
func NewFieldViolation(field string, reason ErrorReason, metadata map[string]string) FieldViolation {
	var meta map[string]string
	if len(metadata) > 0 {
		meta = maps.Clone(metadata)
	}
	return FieldViolation{
		Field:    strings.TrimSpace(field),
		Reason:   reason,
		Metadata: meta,
	}
}
