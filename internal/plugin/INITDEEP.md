<!-- init-deep:synced@34d452a -->

# plugin · 知识索引

## 概述

`VerdorDaemon` 的多运行时插件宿主与开放插件 API v2 安全治理中心，统一编排四类插件形态（外部 `go-grpc-plugins` 子进程、进程内 `tetratelabs/wazero` WASM 沙盒、托管 MCP 适配与免代码纯资产 `assets`）及随单二进制内置的 `verdor-*` 官方通道（默认关闭），完整落地 28 项开放 Ability（含对称独立窗口与悬浮表面 `ui.window@v1` / `host.window@v1`）与 60 项 `HostCallbackService` 双运行时等价代理（含 `host.window@v1`、`host.auth@v1`、`host.artifact@v1`、`host.git@v1`、`host.events@v1`、`ReadPluginAssetChunk` 64 MiB 分片读取、`QueryPluginData` 切片协商与两阶段写审批），并内嵌多源扩展市场引擎（`market/`）与 Claude Code / Codex（含 `.codex/pets/*` 图集只读发现与导入）外部插件导入管线（`importer/`）。

## 目录结构

```text
internal/plugin/
├── doc.go                                # 包级契约：四类运行时、保留前缀、28 项开放能力与信任边界
├── broker.go / broker_{discovery,rpc,tools,interactive,artifact,import,market}.go
│                                         # Broker：发现、注册、信任拦截、内置插件直通启停、静态 assets 合成视图、数据切片协商、看板状态、产物类型、导入与市场调度
├── manifest.go / grants.go / action_approval.go
│                                         # LoadManifest/ValidateManifest（拒软链、28 项 Ability、rightSide/windows 蓝图）、Default-Deny 哈希锁（含 window:manage / window:pointer_vector）与两阶段写审批
├── inprocess_callback.go                 # inProcessHostCallbackClient：内置插件 60 RPC 零网络直通 HostCallbackHub.*ForAuth
├── host_callback.go / host_callback_handlers.go / host_{auth,artifact,controlled_writes,delivery,gh_cli,git_history,readonly_domains,storage,window}.go
│                                         # HostCallbackHub：本地 UDS 反向代理、60 项全领域 *ForAuth 统一鉴权、host.window@v1 窗口限流与 verdor-github 专用宿主机 gh 登录态只读探测（host_gh_cli.go）
├── builtin_skills.go                     # 内置插件 embed.FS Skill 提取（BundleComponents）与按内容指纹幂等物化至 <dataDir>/.builtin-skills/（0700/0600 拒软链）
├── domain_readers.go / event_router.go / event_mailbox.go / secrets.go
│                                         # 领域只读桥、统一作用域事件路由器/信箱（128 待发 / 256 历史 / 32 批 / 5s）与 0600 常规 JSON 凭据 secrets.json / auth_accounts.json
├── wasm_runtime.go / wasm_host_bridges.go # WasmRuntime（24 verdor_* + 3 plugin_* 导出 ABI、64 MiB 内存、45s/15s/5s 超时、无竞态停机）与 60 项 WASM Host Functions（9 基础 + 51 领域桥）
├── supervisor_grpc.go / supervisor_grpc_process.go # GrpcSupervisor：子进程拉起、Windows 入口兼容、握手与 60s 内 3 次崩溃熔断
├── mcp_adapter.go / assets.go / convert.go # MCP 插件适配、os.Root ui/ 分片静态资源（ReadPluginAssetChunk ≤ 64 MiB + 白名单）与 ANSI 帧消毒（256 KiB）
├── importer/                             # Claude Code / Codex（含 .codex/pets/* 零代码图集）外部生态扫描、兼容分析与原子导入（runtime.kind == "assets"）
│   └── doc.go / types.go / scan.go / detect.go / fetch.go / convert.go / install.go / codex_pet.go
├── market/                               # verdor-market.v1 多源扩展市场引擎（官方/私有源、T0–T3 静态风险分级与供应链校验）
│   └── doc.go / types.go / sources.go / resolver.go / verifier.go / installer.go / updates.go / agent_marketplace.go / perm_*.go
└── *_test.go                             # 清单安全、开放 API v2 双运行时等价、市场/导入/产物能力与结构化错误回归测试
```

## 导航指南

| 任务 | 位置 | 说明 |
| --- | --- | --- |
| 调整插件发现、内置注册、数据切片或工具/视图调度 | `broker.go` / `broker_*.go` | `Broker`、`RegisterBuiltin`、`ExecuteAITool`、`QueryPluginData` |
| 修改 `manifest.json` 校验、28 项 Ability 或哈希锁授权 | `manifest.go` / `grants.go` | 拒软链、`schemaVersion == 1`、`ComputeManifestHash` 覆盖清单 + 入口产物 |
| 增改 60 项 `HostCallbackService` 宿主回调实现 | `host_callback*.go` / `host_*.go` / `inprocess_callback.go` / `wasm_host_bridges.go` | gRPC、WASM 与内置直通必须 100% 共用同一套 `*ForAuth` 实现 |
| 调整事件订阅路由、隔离凭据或内置 `gh` 登录态回落 | `event_router.go` / `event_mailbox.go` / `secrets.go` / `host_auth.go` / `host_gh_cli.go` | `secrets.json` 与 `auth_accounts.json` 0600 常规 JSON 隔离；`host_gh_cli.go` 仅对 `verdor-github` 生效 |
| 调整内置插件嵌入式 Skill 物化 | `builtin_skills.go` | 扫描 `embed.FS` `skillDirs`，按内容指纹物化至 `<dataDir>/.builtin-skills/`（上限 256 文件 / 4 MiB） |
| 调整外部 gRPC 子进程熔断或 WASM 沙盒执行 | `supervisor_grpc*.go` / `wasm_runtime.go` | gRPC 60s 内 3 次崩溃熔断；WASM 单飞预编译解耦实例调用 |
| 调整多源市场检索、T0–T3 分级、签名校验或解压安装 | `market/*.go` | 私有源凭据放 `_market_auth/secrets.json`；下载 ≤128 MiB / 解压 ≤256 MiB / ≤4096 文件 |
| 调整 Claude Code / Codex 外部插件扫描与导入 | `broker_import.go` / `importer/*.go` | `copyTreeNoEscape` 拒逃逸软链，凭据隔离为 `${SECRET:VAR}` |

## 约定

- **三来源分层信任、拒绝记忆与哈希锁定**：工作区插件与市场 T3 高权包严格 Default-Deny（信任绑定 `manifest_hash` 覆盖清单与 grpc/wasm 入口产物）；全局插件无显式记录仅自动授予非敏感基础权限，敏感权限 Default-Deny；官方内置插件遵循 `builtin.defaultEnabled`、`enabled_mode`（`default`/`explicit`）与 `denied_permissions_json`（无记录时预置清单权限、详情页可随时收缩）；
- **保留前缀严格隔离**：非官方内置通道禁止使用 `verdor-`、`core-`、`builtin-`、`system-` 前缀（`IsReservedPluginID`）；
- **三运行时鉴权单一真源与内置专用边界**：外部 gRPC（经 UDS + 随机令牌）、WASM Host Functions（60 项）与内置插件（`inProcessHostCallbackClient` 60 方法）100% 共享同一套 `HostCallbackHub.*ForAuth` 鉴权与 `preview` 四重 SSRF 防护；注：`SystemGHCLIAuthProvider`（`host_gh_cli.go`）与 `ToolApprovalEvaluator` 动态工具审批为面向内置通道的受控内部适配，不向第三方插件开放；
- **市场供应链与防覆盖红线**：`market/` 任一源不可达仅记 `warnings[]` 不阻断其余源；解压严禁 `..`/绝对路径/软链条目；同名不同 `(sourceId, listingId)` 严禁静默覆盖（标记 `id_conflict=true`）；
- **隔离凭据与资源沙盒**：插件凭据限 `<pluginDataDir>/secrets.json`（`0600`），市场源凭据限 `_market_auth/secrets.json`（`0600` / Windows 受保护 DACL）；静态资源经 `os.Root` 限 `<pluginDir>/ui/`（或外部只读静态包精确 `allowedAssetFiles` 白名单），`ReadPluginAssetChunk` 支持 `<= 1 MiB` 分片读取上限 `64 MiB`。

## 反模式

- 放开 `allowReserved` 给工作区插件、外部导入插件或市场社区包；
- 为 gRPC、WASM 与内置通道分别复制三套权限校验逻辑导致安全边界漂移；
- 在插件清单、SQLite 或 `settings.json` 中明文落盘插件密钥或私有市场源 Token；
- 让外部插件或 `host.git@v1` 绕过 `refs/verdor/*` 保护命名空间读取内部快照。

## 调试路径

1. **插件被拒绝加载或授权失效** → 检查 `manifest.json` 软链、`schemaVersion == 1`、保留前缀及 `manifest_hash` 是否因产物变动而失配；
2. **WASM 插件超时或关闭竞态** → 检查 `wasm_runtime.go` 单飞预编译缓存与 `ctx` 取消硬中断路径；
3. **市场安装或外部导入失败** → 核查 `market/verifier.go`（SHA-256/Ed25519、体积上限）与 `importer/fetch.go`（软链逃逸/冲突提示）；
4. **测试验证** → 运行 `go test ./internal/plugin/...`。
