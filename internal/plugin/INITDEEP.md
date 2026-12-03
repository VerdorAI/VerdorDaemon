<!-- init-deep:synced@eeb7f31 -->

# plugin · 知识索引

## 概述

`VerdorDaemon` 的多运行时插件宿主与安全治理中心，依据 `spec/0005` 与 `design/0014` 统一编排三类执行引擎（外部 gRPC 子进程、`tetratelabs/wazero` 进程内 WASM 沙盒与 MCP 服务器适配）及 `verdor-*` 官方内置通道，并通过 `HostCallbackHub` 与哈希锁定 `GrantManager` 严格隔离权限。

## 目录结构

```text
internal/plugin/
├── doc.go                        # 包级契约：三类运行时、保留前缀与信任边界
├── broker.go / broker_*.go       # Broker：发现、注册、信任拦截、AI 工具/视图/卡片调度
├── manifest.go                   # LoadManifest / ValidateManifest（拒软链、schemaVersion==1）
├── grants.go                     # GrantManager：Default-Deny 与清单哈希锁定评估
├── host_callback.go / *_handlers.go # HostCallbackHub：本地 UDS 反向代理与 *ForAuth 校验
├── supervisor_grpc.go / *_process.go # GrpcSupervisor：子进程拉起、握手与 60s 内 3 次熔断
├── wasm_runtime.go               # WasmRuntime：零 CGO 沙盒、编译缓存与超时硬中断
├── mcp_adapter.go                # McpAdapter：runtime.kind == "mcp" 适配
├── assets.go / convert.go        # 插件静态资源与 Proto 类型转换
└── *_test.go                     # 清单安全、运行时 Broker 与参考插件测试
```

## 导航指南

| 任务 | 位置 | 说明 |
| --- | --- | --- |
| 调整插件发现与能力调度 | `broker.go` / `broker_discovery.go` / `broker_rpc.go` | `Broker`、`RegisterBuiltin`、`ExecuteAITool` |
| 修改 `manifest.json` 安全校验 | `manifest.go` | 拒绝软链、强制相对入口、`MinHostProtocol` |
| 调整哈希锁定授权与权限门控 | `grants.go` / `host_callback_handlers.go` | Default-Deny 与 `HostCallback` 复用同一套 `*ForAuth` |
| 排查外部 gRPC 插件熔断或握手 | `supervisor_grpc.go` / `supervisor_grpc_process.go` | 60 秒内连续 3 次崩溃熔断 |
| 调整 WASM 沙盒执行与超时 | `wasm_runtime.go` | `tetratelabs/wazero` 零 CGO 运行时 |

## 约定

- **默认拒绝与哈希锁定**：`GrantManager` 遵循 Default-Deny，信任记录绑定 `manifest_hash`，清单变更后自动失效须重新授权；
- **清单与前缀安全**：拒绝符号链接 `manifest.json`，禁止非内置插件使用 `verdor-`、`core-`、`builtin-`、`system-` 保留前缀（`IsReservedPluginID`）；
- **统一权限代理**：外部 gRPC 子进程经本地 UDS + 随机令牌访问 `HostCallbackService`，与 `WasmRuntime` 共用同一套 `*ForAuth` 鉴权逻辑。

## 反模式

- 放开 `allowReserved` 给工作区发现的第三方插件；
- 让 WASM Guest 或 gRPC 插件绕过 `HostCallbackHub` 直接发起 HTTP 请求或读取宿主凭据。

## 调试路径

1. **插件被拒绝加载** → 检查 `manifest.json` 是否为软链、`schemaVersion == 1`、入口路径是否越界或 ID 命中保留前缀；
2. **插件更新后工具失效** → 核对 `SetPluginTrust` 是否以最新 `ManifestHash` 重新授予权限；
3. **测试验证** → 运行 `go test ./internal/plugin/...`。
