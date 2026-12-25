<!-- init-deep:synced@03c201b -->

# plugin · 知识索引

## 概述

`VerdorDaemon` 的多运行时插件宿主与安全治理中心，依据 `spec/0005` 与 `design/0014` 统一编排三类执行引擎（外部 gRPC 子进程、`tetratelabs/wazero` 进程内 WASM 沙盒与 MCP 服务器适配）及 `verdor-*` 官方内置通道，支持 Claude Code / Codex 外部插件扫描预览转换与原子导入（`importer/`）、每插件隔离凭据管理，并通过 `HostCallbackHub` 与哈希锁定 `GrantManager` 严格隔离权限。

## 目录结构

```text
internal/plugin/
├── doc.go                        # 包级契约：三类运行时、保留前缀与信任边界
├── broker.go / broker_*.go       # Broker：发现、注册、信任拦截、内置插件直通与启停、凭据 RPC、QueryPluginData 切片缓存协商、看板双向状态登记、AI 工具/视图/卡片与导入/卸载调度
├── inprocess_callback.go         # inProcessHostCallbackClient：内置插件 56 RPC 零网络直通 HostCallbackHub.*ForAuth（编译期守卫）
├── manifest.go                   # LoadManifest / ValidateManifest（拒软链、schemaVersion==1、26 项开放 Ability、rightSide.views 蓝图与链接直开模板）
├── grants.go                     # GrantManager：Default-Deny（含 auth:account / git:history / ui:navigate）、清单哈希锁定与内置 DefaultDisabled 评估
├── secrets.go / host_auth.go     # SavePluginSecrets / LoadPluginSecrets（0600 拒软链）与 host.auth@v1 脱敏账号态 auth_accounts.json
├── host_git_history.go           # host.git@v1 只读提交历史、单提交变更、文件 Diff 与 CompareGitRefs（排除 refs/verdor/*）
├── host_callback.go / *_handlers.go # HostCallbackHub：本地 UDS 反向代理与 *ForAuth 校验（含 ui:navigate 逻辑跳转校验）
├── wasm_host_bridges.go          # WASM Host Functions 注册（与 gRPC HostCallbackService 56 RPC 100% 同源）
├── supervisor_grpc.go / *_process.go # GrpcSupervisor：子进程拉起、握手与 60s 内 3 次熔断
├── wasm_runtime.go               # WasmRuntime：零 CGO 沙盒、编译缓存与超时硬中断
├── mcp_adapter.go                # McpAdapter：runtime.kind == "mcp" 适配
├── assets.go / convert.go        # 插件静态资源（os.Root 限定 ui/）与 Proto 类型转换
├── importer/                     # Claude Code / Codex 外部插件只读扫描、远程/Git 拉取、兼容转换与原子安装
│   ├── types.go                  # ImportOriginFile、Candidate、Inspection 与 Proto 映射
│   ├── scan.go                   # ScanLocalExternalPlugins（只读扫描 ~/.claude/plugins 与 ~/.codex）
│   ├── detect.go                 # 外部包结构与市场清单（marketplace）探测
│   ├── fetch.go                  # ResolveSource（本地路径、Git 浅克隆与市场 HTTP URL 安全校验）
│   ├── convert.go                # 转换为 Verdor manifest/skills/mcp/commands 兼容明细与环境需求收集
│   ├── install.go                # 原子落盘至全局插件目录并写入 .verdor-import.json 来源追踪
│   └── importer_test.go          # 扫描转换、逃逸软链拒绝与 Git URL 加固测试
└── *_test.go                     # 清单安全、运行时 Broker、外部导入与参考插件测试
```

## 导航指南

| 任务 | 位置 | 说明 |
| --- | --- | --- |
| 调整插件发现与能力调度 | `broker.go` / `broker_discovery.go` / `broker_rpc.go` | `Broker`、`RegisterBuiltin`、`ExecuteAITool` |
| 调整 Claude/Codex 外部插件导入与更新 | `broker_import.go` / `importer/` | `ScanLocalExternalPlugins`、`InspectExternalPlugin`、`InstallExternalPlugin`、`UpdateImportedPlugin` |
| 修改插件隔离凭据读写或占位符展开 | `secrets.go` | `<pluginDataDir>/secrets.json`（`0600`、`secretPlaceholderRegex` `${SECRET:VAR}`） |
| 修改 `manifest.json` 安全校验 | `manifest.go` | 拒绝软链、强制相对入口、`MinHostProtocol` |
| 调整哈希锁定授权与权限门控 | `grants.go` / `host_callback_handlers.go` | Default-Deny 与 `HostCallback` 复用同一套 `*ForAuth` |
| 排查外部 gRPC 插件熔断或握手 | `supervisor_grpc.go` / `supervisor_grpc_process.go` | 60 秒内连续 3 次崩溃熔断 |
| 调整 WASM 沙盒执行与超时 | `wasm_runtime.go` | `tetratelabs/wazero` 零 CGO 运行时 |

## 约定

- **默认拒绝与哈希锁定**：`GrantManager` 遵循 Default-Deny，信任记录绑定 `manifest_hash`，清单变更后自动失效须重新授权；
- **清单与前缀安全**：拒绝符号链接 `manifest.json`，禁止非内置插件使用 `verdor-`、`core-`、`builtin-`、`system-` 保留前缀（`IsReservedPluginID`）；
- **统一权限代理**：外部 gRPC 子进程经本地 UDS + 随机令牌访问 `HostCallbackService`，与 `WasmRuntime` 共用同一套 `*ForAuth` 鉴权逻辑；
- **外部导入隔离与凭据脱敏**：导入的插件落盘至全局 `~/.verdor/daemon/plugins/<plugin-id>/` 并写 `.verdor-import.json` 追踪来源，拒绝任何逃逸源目录的符号链接；敏感环境变量仅以 `${SECRET:VAR}` 占位符写入清单并单独落盘至 `<pluginDataDir>/secrets.json`（`0600`），绝不触碰宿主机 `auth.json`。

## 反模式

- 放开 `allowReserved` 给工作区发现或外部导入的第三方插件；
- 让 WASM Guest 或 gRPC 插件绕过 `HostCallbackHub` 直接发起 HTTP 请求或读取守护进程 `auth.json`；
- 在外部插件导入或更新时追随指向源包外部的符号链接，或在清单中明文持久化导入密钥。

## 调试路径

1. **插件被拒绝加载** → 检查 `manifest.json` 是否为软链、`schemaVersion == 1`、入口路径是否越界或 ID 命中保留前缀；
2. **插件更新后工具失效** → 核对 `SetPluginTrust` 是否以最新 `ManifestHash` 重新授予权限；
3. **外部插件导入或凭据未生效** → 检查 `importer/detect.go`、`secrets.json` 权限与 `${SECRET:VAR}` 键名匹配；
4. **测试验证** → 运行 `go test ./internal/plugin/...`。
