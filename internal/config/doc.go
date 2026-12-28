// Package config 管理 `~/.verdor/daemon/`（及 `VERDOR_HOME` 隔离根目录）的本地布局、宿主机实例锁、
// 静态身份、端点发布、直连自签名 TLS 证书与元数据签名、严格 snake_case 配置文件、全局指令解析、
// 多引擎原生模型配置双向同步（Codex / Claude Code / Pi）、多账号凭据管理、诊断日志脱敏导出，
// 以及对外提供 `ConfigService` gRPC 服务处理器。
//
// 本包依据 spec/0004、design/0002、design/0030、design/0032、design/0033、design/0036、design/0037、
// design/0058、design/0067、design/0068、design/0069、design/0077、design/0080、design/0085、
// design/0087、design/0089 与 design/0092 维护宿主机配置唯一真源，并遵守 incidents/0007、
// incidents/0008 与 incidents/0013 的权限边界、符号链接防御与局部更新防覆盖回归约束。
//
// # 核心类型与入口
//
// 典型使用入口通过 [NewManager] 创建线程安全且跨进程互斥的 [Manager]（实现 [contracts.ConfigManager] 契约）：
//
//   - 路径与跨平台隔离布局：[ResolvePaths]、[ComputeHostHash]、[CanonicalPathForHash]、[ComputeRootHash]、
//     [IsDefaultVerdorRoot]、[FitsUnixSocketBudget]、[EnsureLayout] 与 [Option] 选项组
//     （[WithHomeDir]、[WithVerdorHome]、[WithMachineID]、[WithHostname]、[WithExtraTLSSANs]、[WithNow]）；
//     Unix 严守 `0700`/`0600` 权限，Windows 通过受保护 NTFS DACL 与 SDDL 校验替代伪 POSIX 权限位并拒绝 Reparse Point（incidents/0013）；
//   - 宿主机生命周期与直连安全：[HostLock]、[LoadOrCreateIdentity]、[WriteEndpointAtomically]、[ReadEndpoint]、
//     [RemoveEndpointIfOwned]、[EnsureDirectTLS]、[ReadDirectCertSHA256]、[SignDirectMetadata]、
//     [VerifyDirectMetadataSignature]（ECDSA P-256 签名，design/0085）与 [ResolveGlobalInstruction]；
//   - 多 Hub 中继与运行期钩子：[ResolveConfiguredHubRelays]、[NormalizeHubEndpoint]、[FormatRelayTokenPrefix]、
//     [HubRelayRuntimeHook]、[HubRelayMultiRuntimeHook]、[BrowserSettingsHook]、[ComputerSettingsHook]、
//     [AutomationSettingsHook] 与 [PlatformAIHook]；
//   - 配置读写、多账号与原生模型同步：[Manager.Settings]、[Manager.UpdateSettings]（涵盖 `bamboo_capabilities`、
//     `harness_pool`、`update`、`direct`、`plugins` 市场发现与 `network_proxy`）、[Manager.Models]、
//     [Manager.UpsertModelProvider]、[Manager.Auth]、[Manager.SetProviderAuth]、[Manager.ResolveModelAuth]、
//     [DefaultProviderPresets] / [FetchProviderModelsFromUpstream]（[NewProviderConnectionTester]、[SetDefaultProviderProbeProxy]），
//     以及 Codex `config.toml`（[ReadCodexNativeModelConfig]、[PatchCodexNativeModelConfig]、[SanitizeCodexConfigTOML]）、
//     Claude Code `settings.json`（[ReadClaudeNativeModelConfig]、[PatchClaudeNativeModelConfig]）与
//     Pi 只读 `models.json`（[ReadPiNativeModelConfig]、[LookupPiNativeContextWindow]）；
//   - 脱敏视图、日志导出与 RPC 处理器：[Manager.ConfigSummary]、[Manager.Diagnostics]、
//     [NewConfigServiceHandler]、[ConfigServiceHandler]（含 `ExportDiagnosticLogs` 4 MiB/8 MiB 脱敏导出、`DetectSystemProxy` / `TestNetworkProxy`、多账号与模型上下文映射接口）。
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
// 本包管理的所有宿主机私有目录（`RootDir`、`DaemonDir`、`hosts/<hosthash>`、`state`、`logs`）
// 在 Unix 强制使用 `0700` 权限，敏感文件（`identity.json`、`auth.json`、`direct-key.pem` 等）必须为当前用户所有、
// 非符号链接的常规文件且无组/其他用户权限位（`0600`）；Windows 上通过 NTFS DACL 拒绝 `Everyone` / `Anonymous` / NULL DACL 并拦截重解析点。
// 发现权限过宽或符号链接逃逸时返回 [contracts.ErrConfigInvalid]，绝不自动篡改既有权限位掩盖风险。
//
// [ValidateSocketPath] 在 Unix 要求 UDS 路径及其临时接管路径严格小于 [MaxSocketPathBytes]（100 UTF-8 字节），
// Windows 校验规范 `\\.\pipe\<name>` 且不超过 [MaxNamedPipePathChars]（256 字符），绝不静默截断或回退至 `/tmp`。
//
// # 格式校验、凭据解析与全局指令优先级
//
// `settings.json`、`models.json` 与 `auth.json` 严格执行 `snake_case` 键名检查（对外置透传键如 `headers`、`options`、`env`、
// `extra`、`model_overrides` 按透传边界保留）；`auth.json` 按 `relay`、`direct`、`proxy`、`models_provider` 等分区独立更新，互不覆盖。
//
// [Manager.ResolveModelAuth] 遵循 `auth.json` `models_provider` 优先于 `models.json` `providers[].api_key` 的优先级，
// 严禁回退至 `relay` 或 `direct` 凭据，禁止 `"!command"` 外壳命令凭据，严格展开 `"${ENV_VAR}"` 并拒绝过期 OAuth 令牌。
//
// [ResolveGlobalInstruction] 按 `~/.verdor/daemon/AGENTS.md` → `~/.claude/CLAUDE.md` → `~/.agents/AGENTS.md`
// 优先级解析全局指令；仅当 `Lstat` 确认文件不存在（`ENOENT`）时回退，空文件视为显式空指令并终止回退。
//
// # 并发、跨进程锁与脱敏约束
//
// [Manager] 在读写与修改配置文件时先获取进程内互斥锁 `configMu`，再对 `.config.lock` 加阻塞式排他文件锁，
// 落盘通过 [WriteFileAtomically] 经同目录临时文件、`fsync` 与原子重命名完成。
// [Manager.ConfigSummary]、[Manager.Diagnostics]、[ConfigServiceHandler.ExportDiagnosticLogs] 与所有公开 RPC 响应
// 严禁包含任何明文 API 密钥、OAuth 令牌、代理密码、中继/直连凭据或全局指令正文。
package config
