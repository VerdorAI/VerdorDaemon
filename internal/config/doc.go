// Package config 管理 ~/.verdor/daemon/ 与宿主机隔离目录的本地布局、宿主机实例锁、
// 静态身份、端点发布、直连自签名 TLS 证书、严格 snake_case 配置文件、全局指令解析，
// 以及对外提供 ConfigService gRPC 服务处理器。
//
// 本包依据 spec/0004、design/0002、design/0030、design/0032、design/0033 与 design/0036 维护宿主机配置唯一真源，
// 并遵守 incidents/0008（多节点热更新与配置脱敏边界）的安全回归约束。
//
// # 核心类型与入口
//
// 典型使用入口通过 [NewManager] 创建线程安全且跨进程互斥的 [Manager]（实现 [contracts.ConfigManager] 契约）：
//
//   - 路径与目录布局：[ResolvePaths]、[ComputeHostHash]、[EnsureLayout] 与 [Option] 选项组
//     （[WithHomeDir]、[WithMachineID]、[WithHostname]、[WithExtraTLSSANs]、[WithNow]）；
//   - 宿主机生命周期组件：[HostLock]（基于 flock 的非阻塞互斥锁）、[LoadOrCreateIdentity]、
//     [WriteEndpointAtomically]、[ReadEndpoint]、[RemoveEndpointIfOwned]；
//   - 安全传输与全局指令：[EnsureDirectTLS]、[ReadDirectCertSHA256]、[ResolveGlobalInstruction]；
//   - 多 Hub 中继与运行时钩子：[ResolveConfiguredHubRelays]、[NormalizeHubEndpoint]、[FormatRelayTokenPrefix]、
//     [HubRelayMultiRuntimeHook]（统一聚合 `settings.hubs` 与 `auth.relay.nodes` 并按配置变更增量热重载）；
//   - 配置读写与模型/凭据管理：[Manager.Settings]、[Manager.UpdateSettings]（含 `bamboo_capabilities`、
//     `harness_pool` 与 `update` 频道配置；`allow_remote_update` 显式默认 `false` 且仅允许本地编辑开启）、
//     [Manager.Models]、[Manager.UpsertModelProvider]、[Manager.Auth]、[Manager.SetProviderAuth]、
//     [Manager.DeleteProviderAuth]、[Manager.ResolveModelAuth]、[Manager.UpdateHarnessConfig]、
//     [Manager.ListMcpServers]、[DefaultProviderPresets] 与 [FetchProviderModelsFromUpstream]；
//   - 脱敏视图与 RPC 处理器：[Manager.ConfigSummary]、[Manager.Diagnostics]、
//     [NewConfigServiceHandler] 与 [ConfigServiceHandler]。
//
// # 典型用法
//
// 初始化配置管理器、写入局部设置与提供商凭据，并生成脱敏摘要：
//
//	mgr, err := config.NewManager()
//	if err != nil {
//		return err
//	}
//	provider := "gateway"
//	model := "gpt-4o"
//	if _, err := mgr.UpdateSettings(ctx, contracts.SettingsPatch{
//		DefaultProvider: &provider,
//		DefaultModel:    &model,
//	}); err != nil {
//		return err
//	}
//	if err := mgr.SetProviderAuth(ctx, provider, contracts.ModelProviderAuthConfig{
//		Type: "api_key",
//		Key:  "${GATEWAY_API_KEY}",
//	}); err != nil {
//		return err
//	}
//	summary, err := mgr.ConfigSummary(ctx)
//
// # 路径、权限与安全边界
//
// 本包管理的所有宿主机私有目录（RootDir、DaemonDir、hosts/<hosthash>、state、logs）
// 强制使用 0700 权限；敏感文件（identity.json、auth.json、direct-key.pem 等），
// 必须为当前用户所有、非符号链接的常规文件且无组/其他用户权限位（0600）。
// 发现权限过宽或符号链接逃逸时返回 [contracts.ErrConfigInvalid]，绝不自动篡改既有权限位掩盖风险。
//
// [NewManager] 与 [EnsureLayout] 刻意不会自动创建 AGENTS.md 或 ~/.verdor/desktop/ 目录。
// [ValidateSocketPath] 要求 Unix 域套接字路径为绝对路径，且路径本身及其接管临时路径
// （<socket>.tmp.<pid>）严格小于 [MaxSocketPathBytes]（100 UTF-8 字节），超出时直接返回
// [contracts.ErrSocketPathTooLong]，绝不静默改写或回退至 /tmp。
//
// # 格式校验、凭据解析与全局指令优先级
//
// settings.json、models.json 与 auth.json 严格执行 snake_case 键名检查，拒绝出现任何
// camelCase 键并返回 [contracts.ErrConfigInvalid]，但对外部 HTTP 请求头 headers、
// 引擎选项 options、MCP 环境变量 env、auth extra 及 model_overrides 下的键名按透传边界保留。
// models.json 中的未知提供商级字段保存于 [contracts.ModelProviderConfig.Extra] 并在写回时完整保留；
// auth.json 按 relay、direct、models_provider 独立分区更新，互不覆盖。
//
// [Manager.ResolveModelAuth] 遵循 auth.json models_provider 优先于 models.json providers[].api_key
// 的查找优先级，严禁回退至 relay 或 direct 凭据，禁止 "!command" 命令执行凭据，
// 严格展开 "${ENV_VAR}"（环境变量未设置或为空时返回 [contracts.ErrConfigInvalid]），
// 并拒绝已过期的 OAuth 访问令牌（返回 [contracts.ErrPreconditionFailed]）。
//
// [ResolveGlobalInstruction] 按 ~/.verdor/daemon/AGENTS.md → ~/.claude/CLAUDE.md →
// ~/.agents/AGENTS.md 优先级解析全局指令。仅当 Lstat 确认候选文件不存在（ENOENT）时回退，
// 存在空文件或纯空白文件即视为显式空指令并终止回退；悬空/环状符号链接、目录、不可读文件，
// 或非 UTF-8 内容均立即返回 [contracts.ErrInstructionLoad]，且错误消息绝不泄漏文件内容。
//
// # 并发、跨进程锁与脱敏约束
//
// [Manager] 在读写与修改配置文件、生成身份和直连证书时，先获取进程内互斥锁 configMu，
// 再对 ~/.verdor/daemon/.config.lock 加阻塞式排他 flock(2)，实现同进程多 goroutine 与跨进程并发安全；
// 落盘均通过 [WriteFileAtomically] 经同目录临时文件、fsync 与原子 rename 完成。
//
// [HostLock] 在 daemon/hosts/<hosthash>/daemon.lock 上使用非阻塞排他锁（LOCK_EX|LOCK_NB）
// 保障同宿主机单实例运行，冲突时立即返回 [contracts.ErrDaemonLocked]；解锁时保持锁文件不删除，
// 确保后续竞争者围绕同一 inode 互斥。
//
// [Manager.ConfigSummary]、[Manager.Diagnostics] 与 [ConfigServiceHandler] 的公开响应视图，
// 严禁包含任何明文 API 密钥、OAuth 令牌、中继/直连凭据或全局指令正文。
package config
