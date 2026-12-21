package contracts

import "errors"

// 领域哨兵错误，用于在 gRPC 边界与调用层通过 errors.Is 进行统一语义映射；其运行时错误文本属于对外稳定契约。
var (
	ErrNotFound           = errors.New("resource not found")                           // 目标资源或持久化记录不存在。
	ErrAlreadyExists      = errors.New("resource already exists")                      // 具有相同唯一标识的资源已存在。
	ErrInvalidArgument    = errors.New("invalid argument")                             // 调用参数为空、格式非法或超出约定范围。
	ErrUnsupported        = errors.New("operation not supported by harness")           // 当前选择的执行引擎不支持该控制操作。
	ErrPreconditionFailed = errors.New("precondition failed")                          // 当前状态或外部依赖未满足执行前置条件。
	ErrDirtyWorktree      = errors.New("git worktree has uncommitted changes")         // 目标 Git 工作树存在未提交改动。
	ErrAlreadyResolved    = errors.New("approval already resolved")                    // 工具审批请求已被其他客户端率先裁决。
	ErrConfigInvalid      = errors.New("configuration is invalid")                     // 配置文件结构、键名风格、权限或安全策略不合法。
	ErrInstructionLoad    = errors.New("failed to load global instruction")            // 加载全局指令文件失败（含符号链接失效或非 UTF-8 内容）。
	ErrSocketPathTooLong         = errors.New("unix socket path exceeds platform byte limit") // Unix 域套接字路径或其临时接管路径超出平台字节上限。
	ErrDaemonLocked              = errors.New("another daemon instance holds the host lock")  // 另一个守护进程实例当前持有宿主机互斥锁。
	ErrModeSwitchRequiresRestart = errors.New("permission mode switch requires harness restart") // 底层执行引擎不支持对话途中热切该权限模式，需经安全边界重启同会话生效。
	ErrCapabilityDisabled        = errors.New("platform built-in AI capability is disabled")     // 平台内置高阶能力未开启、目标子能力关闭或尚无可用模型凭据。
	ErrWorkspaceExternalDrift    = errors.New("workspace has uncommitted external edits after last turn") // 对话结束后存在外部手动修改的工作区文件，需显式 force 确认后再还原检查点。
	ErrAuthRequired              = errors.New("authentication required by external harness")              // 外部执行引擎明确要求先完成账号认证（如 ACP -32000）。
	ErrRemoteForbidden           = errors.New("operation is forbidden over remote connections")           // 当前宿主机未开启远程管理授权，禁止经由 Direct TLS / Hub Relay 执行安装或命令注册。
	ErrPermissionDenied          = errors.New("permission denied")                                        // 调用方无权执行目标操作或用户拒绝授权。
	ErrIsolationProfileConflict  = errors.New("harness isolation profile path conflict")                  // 外部引擎托管隔离目录中的白名单条目被非常规类型文件或目录占据，无法建立单层软链。
)

// 标准 gRPC 入站元数据键名，遵循设计规范中的客户端鉴权与身份透传约定。
const (
	MetadataAuthorization = "authorization"        // 携带直连 Bearer 令牌的授权头键名。
	MetadataClientKind    = "x-verdor-client-kind" // 标识调用方客户端类型的元数据键名（如 cli 或 desktop）。
	MetadataClientID      = "x-verdor-client-id"   // 标识调用方客户端实例的唯一元数据键名。
)

// ProtocolVersion 是当前 verdor.core.v1 线协议的受支持版本号。
const ProtocolVersion uint32 = 1
