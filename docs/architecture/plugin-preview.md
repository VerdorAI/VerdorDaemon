# 插件宿主与链接预览层

## 职责与入口

承担多运行时插件宿主与权限治理（`internal/plugin`：`Broker`、`GrantManager`、`HostCallbackHub`、`GrpcSupervisor`、`WasmRuntime`、`McpAdapter`、一等认证中心 `host.auth@v1` 与 `QueryPluginData` 切片通道）、外部 Go 插件开发工具包（`pkg/pluginsdk`：`Serve`、`Server`、`HostClient`、`DataQueryProvider`、`BoardStatusTracker`）、内置官方插件仓（`plugins/github` v0.2.0：基于 `go-gh/v2/pkg/api` + `hostHTTPTransport` 零特权直通）及安全链接卡片解析服务（`internal/preview`：`Service`、`BuiltinProvider`、`WebPreviewService`、`CardImageProxy`）。

## 依赖与数据流

- 允许依赖方向：`internal/plugin` → `internal/contracts`、`internal/preview`、`pkg/pluginsdk`、`gen/verdor/core/v1`、`gen/verdor/plugin/v1`；`internal/preview` → `gen/verdor/core/v1`；`pkg/pluginsdk` → `gen/verdor/plugin/v1`（及标准库/gRPC）。
- 禁止反向依赖：`pkg/pluginsdk` 严禁引入任何 `internal/*` 包，确保外部第三方 Go 插件可完全脱离 `VerdorDaemon` 内部实现独立编译；`internal/preview` 不得反向依赖 `internal/plugin`（通过 `preview.PluginLinkCardResolver` 接口解耦）。
- 数据流：插件发现与清单校验（`LoadManifest`）→ `GrantManager.Evaluate`（Default-Deny + `manifest_hash` 锁定）→ 运行时调度（gRPC 子进程 / `wazero` WASM / MCP 适配）→ 宿主回调统一经 `HostCallbackHub` `*ForAuth` 鉴权代理；链接预览按 `PluginLinkCardResolver`（3s 上限）→ `BuiltinProvider` → `WebPreviewService` 顺序降级解析。

## 边界约束

- **SDK 零内部依赖**：`pkg/pluginsdk` 仅可导入自身包、`gen/verdor/plugin/v1` 与公共三方库，绝不引入 `internal/*`；违反可通过 `go list -f '{{.Imports}}' ./pkg/pluginsdk` 立即检出。
- **清单防软链与保留前缀隔离**：`ValidateManifest` 拒绝符号链接 `manifest.json`、强制 `schemaVersion == 1` 与相对入口路径，且禁止第三方插件使用 `verdor-`、`core-`、`builtin-`、`system-` 保留前缀；违反可在 `internal/plugin/manifest_security_test.go` 检出。
- **Default-Deny 与进程熔断**：`GrantManager` 基于清单哈希授权，清单变动即失效；`GrpcSupervisor` 在 60 秒内连续 3 次崩溃触发熔断；`WasmRuntime` 在 Context 取消/超时时硬中断死循环；违反可在 `internal/plugin/runtime_broker_test.go` 检出。
- **四重 SSRF 防护零豁免**：`internal/preview` 拒绝超过 2048 字节 URL、非 `http`/`https`、携带 userinfo、非默认端口（80/443）、IP 字面量、本地保留域名与非 ICANN 后缀，禁用代理并在拨号前重查 DNS 阻断内网/保留网段与混合重绑定（网页最多 3 跳、图片最多 2 跳）；违反可在 `internal/preview/ssrf_test.go` 检出。

## 验证

- 执行 `go test ./internal/plugin/... ./internal/preview/... ./pkg/pluginsdk/...`，预期全部通过。

## 相关文件

- [架构总览](../../ARCHITECTURE.md)
- [plugin 知识索引](../../internal/plugin/INITDEEP.md)
- [项目知识索引](../../INITDEEP.md)
