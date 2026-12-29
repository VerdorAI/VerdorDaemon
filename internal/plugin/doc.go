// Package plugin 实现 VerdorDaemon 的多运行时插件宿主、清单与权限治理、
// HostCallbackService 权限代理以及面向 AI 工具、UI 视图和链接卡片的能力调度中心。
//
// 本包依据 spec/0005、spec/0010、design/0014、design/0015、design/0028、design/0071、design/0078、
// design/0080、design/0087、design/0088、design/0089 与 design/0091 统一编排五类插件运行形态
// （外部 go-grpc-plugins 子进程 `grpc`、进程内 tetratelabs/wazero WASM 沙盒 `wasm`、
// 现有 MCP 服务器适配 `mcp`、免代码纯资产包 `assets` 与官方保留的 `builtin` 直通通道），
// 向上实现 [contracts.PluginToolRuntime] 与 [preview.PluginLinkCardResolver]，
// 并向 internal/daemon 提供插件生命周期、外部生态发现/导入、双区市场与界面 RPC。
//
// # 核心组件与协作关系
//
//   - [Broker]：中央插件注册、发现、信任拦截与多运行时调度器（由 [NewBroker] 与
//     [BrokerConfig] 构造），支持通过 [Broker.RegisterBuiltin] 注册官方内置插件（[BuiltinPluginEntry]），
//     并暴露基于 `internal/plugin/importer` 的外部生态插件扫描、预览、安装、更新与卸载入口
//     （[Broker.ScanLocalExternalPlugins]、[Broker.InspectExternalPlugin]、[Broker.InstallExternalPlugin]、[Broker.UpdateImportedPlugin]）；
//   - [GrantManager]：安全授权管理器（由 [NewGrantManager] 构造），借助持久化存储或内存回退
//     依据 Default-Deny 与清单哈希锁定策略执行 [GrantManager.Evaluate] 并输出 [TrustEvaluation]；
//   - [HostCallbackHub]：宿主机能力反向代理（由 [NewHostCallbackHub] 构造），在本地 UDS
//     上为 gRPC 子进程提供带随机令牌鉴权的 61 项全 Unary HostCallbackService RPC，
//     并与 [WasmRuntime]（61 项 `"verdor"` 模块 Host Functions）及 `inProcessHostCallbackClient`
//     复用同一套 `*ForAuth` 权限检查实现；
//   - [SystemGHCLIAuthProvider]：宿主内部专用于 `verdor-github`（须获授 `secret:github_token` 与 `auth:account`）的
//     本机 `gh` 登录态只读探测回落实现（非对外开放 Ability，绝不向第三方插件暴露命令执行）；
//   - 嵌入式 Skill 物化：扫描内置插件 `embed.FS` 的 `skillDirs`，按内容 SHA-256 指纹幂等物化至
//     `<dataDir>/.builtin-skills/`（`0700`/`0600` 拒软链，上限 256 文件 / 4 MiB），供技能注册表只读发现；
//   - [GrpcSupervisor]：外部 gRPC 插件子进程监督器（由 [NewGrpcSupervisor] 与
//     [GrpcSupervisorConfig] 构造），负责按需拉起、握手校验、空闲回收与 60 秒内连续 3 次崩溃熔断；
//   - [WasmRuntime]：零 CGO 的进程内 WASM 沙盒运行时（由 [NewWasmRuntime] 构造），
//     复用编译缓存与热实例，并在 Context 超时或取消时硬中断 guest 死循环；
//   - [McpAdapter]：将 `runtime.kind == "mcp"` 的插件映射至全局 settings.json 中配置的
//     MCP 服务器（由 [NewMcpAdapter] 与可选的 [McpToolInvoker] 构造）；
//   - 纯资产与凭据隔离：原生 `runtime.kind == "assets"` 插件暴露 Skill 目录（`SkillDirs`）、托管 MCP 服务清单
//     （`McpServers`）与提示词片段，敏感变量经 [SavePluginSecrets] 原子隔离保存至 `0600` 的 `secrets.json`。
//
// # 典型用法
//
// 初始化中央插件经纪人、列举已发现插件、为工作区插件授予哈希锁定信任并调用工具：
//
//	broker := plugin.NewBroker(plugin.BrokerConfig{
//		ConfigManager: cfgMgr,
//		Store:         store,
//		Notices:       noticeBus,
//		PromptSink:    corePool,
//	})
//	defer broker.Close()
//
//	listResp, err := broker.ListPlugins(ctx, &corev1.ListPluginsRequest{
//		WorkspaceRoot:   wsRoot,
//		IncludeDisabled: true,
//	})
//	if err != nil {
//		return err
//	}
//	_, err = broker.SetPluginTrust(ctx, &corev1.SetPluginTrustRequest{
//		PluginId:           "repo-helper",
//		WorkspaceRoot:      wsRoot,
//		ManifestHash:       listResp.GetPlugins()[0].GetManifestHash(),
//		Trusted:            true,
//		Enabled:            true,
//		GrantedPermissions: []string{"workspace:read"},
//	})
//	out, err := broker.ExecuteAITool(ctx, wsRoot, sessionID, "plugin__repo-helper__check", `{}`)
//
// # 清单校验、开放能力与哈希锁定信任模型
//
// [LoadManifest] 与 [ValidateManifest] 拒绝符号链接 manifest.json，强制 schemaVersion == 1、
// 合法插件 ID 格式、相对入口路径限制及 `MinHostProtocol <= pluginsdk.ProtocolVersion`；
// 除非 allowReserved 为 true（仅限内置注册通道），否则禁止使用 `verdor-`、`core-`、
// `builtin-` 与 `system-` 官方保留前缀（[IsReservedPluginID]）。
//
// [KnownOpenAbilities] 与 [HostSupportedAbilities] 定义 spec/0005、design/0078 与 design/0091 登记的 28 项开放能力及其
// `provides`/`uses` 方向（含独立窗口 `ui.window@v1` 与 `host.window@v1`）；[ClampSheetWidthRatio] 将右侧面板展开比例限制在
// [[MinSheetWidthRatio], [MaxSheetWidthRatio]]（0.45–0.80，默认 [DefaultSheetWidthRatio] 0.75）。
//
// 信任边界严格区分三类来源（详见 spec/0005 §6 与 design/0088）：
//
//   - 官方内置插件（`builtin`）：默认可信，启用态由清单 `builtin.defaultEnabled` 单一真源决定
//     （省略时保守归一化为 `false`，经 `enabled_mode: "default" | "explicit"` 与用户手动覆写正交分离）；
//     无显式授权记录时预设清单权限（确保一键启用即完整可用，未启用时拒绝执行，详情页可随时收缩并经
//     `denied_permissions_json` 持久化拒绝记忆）；
//   - 全局插件（`global`）：默认可信且启用，但无显式授权记录时仅自动授予非敏感基础权限
//     （[FilterNonSensitivePermissions]），全部敏感业务权限严格遵循 Default-Deny 与升级增量复核；
//   - 工作区插件（`<workspace>/.verdor/plugins/`）：默认严格不可信（全量 Default-Deny）与哈希锁定；
//     必须由用户针对 `(workspaceRoot, pluginID, manifestHash)` 显式确认授权。
//     [ComputeManifestHash] 将 manifest.json 与 grpc/wasm 入口产物字节共同纳入 SHA-256（内置插件另用
//     [ComputeBuiltinManifestHash]），任意字节篡改均会触发 HashMismatch 并自动撤销既有信任。
//
// # 反向代理、SSRF 防护与静态资源/终端帧沙盒
//
//   - [HostCallbackHub.HttpFetchForAuth]：强制验证 `host.http@v1` 与按规范化主机名校验的 `network:<hostname>`
//     权限，结合 [netproxy.Manager] 全链路网络代理（design/0089）与双栈 Fake-IP SSRF 防护，
//     并复用 [preview.ValidatePreviewableWebURL] 与 [preview.IsBlockedIP] 阻断内网/回环 SSRF
//     （[WithCallbackAllowPrivateForTest] 仅限测试），默认超时 15s（上限 30s）、最多 3 次重定向并逐跳重检，
//     单次响应读取上限 4 MiB；外部 gRPC 子进程亦通过 [GrpcSupervisor.SetNetworkProxy] 仅在获授 `network:*`
//     权限时按最小权限注入代理环境变量；
//   - [HostCallbackHub.GetSecretForAuth] 与 [HostCallbackHub.GetSettingForAuth]：从插件隔离目录
//     `<dataDir>/secrets.json` 与 `settings.json` 读取 `0600` 常规 JSON 文件（拒符号链接，绝不接触宿主机
//     `auth.json`）；仅 `verdor-github` 的 `github_token` 在获授对应权限时可受控回落至 [SystemGHCLIAuthProvider]；
//   - 域级回调与独立窗口：覆盖 `host.storage@v1`（CAS + 1 MiB/256 键配额）、`host.session_read@v1`、
//     `host.session_delivery@v1`、`host.workspace@v1`（两阶段审批写回）、`host.git@v1`（含提交历史与三点对比、
//     禁 `refs/verdor/*`）、`host.project@v1`、`host.usage@v1`、`host.catalog@v1`、`host.events@v1`（11 个显式事件域）、
//     `host.artifact@v1`（10 项全 Unary，禁硬抹除）、`host.auth@v1`（脱敏账号元信息 + 0600 原子落盘）与
//     `host.window@v1`（单插件并发 `<= 3`、overlay `<= 1`、非手势新开窗 `15s` 冷却）；
//   - [ReadSandboxedAsset] 与 [ReadSandboxedAssetChunk]：使用 os.Root 将静态资源读取严格限定在 `<pluginDir>/ui/`
//     （或只读外部静态包精确白名单）内，拦截 `..`、反斜杠、NUL 字节、符号链接及超过 [MaxPluginAssetBytes]（5 MiB）/
//     [MaxPluginAssetChunkFileBytes]（64 MiB）的文件，并分别返回基于 manifest_hash 的 ETag 与全文件 SHA-256；
//   - [SanitizeAnsiFrame]：剥离备用屏幕缓冲、全屏清屏、RIS 重置、OSC 与 DCS/APC 危险转义序列，
//     并将单帧长度限制在 [MaxTuiFrameBytes]（256 KiB）以内。
//
// # 超时、熔断、并发与资源回收
//
// [Broker] 对外调度均绑定独立超时：AI 工具与动作调用 30 秒、切片数据查询（QueryData）与斜杠调用 15 秒、
// SDUI 视图拉取与提交说明草稿 10 秒、TUI 渲染/看板读写/斜杠列表/Mention 展开/事件批派发 5 秒、
// 链接卡片解析 3 秒、Mention 补全 2 秒；[WasmRuntime] 另设编译 45 秒、初始化 15 秒、关闭 5 秒与 64 MiB 线性内存上限。
// [GrpcSupervisor] 按需启动子进程，在 `StopPlugin` 或 `Close` 时先发送 SIGTERM 并等待 2 秒，
// 超时后以 SIGKILL 强制清理并吊销关联回调令牌；[Broker.Close] 幂等关闭 gRPC 监督器、
// WASM 运行时与回调中心，所有导出类型均可安全并发调用。
package plugin
