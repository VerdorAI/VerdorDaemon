# 插件宿主与链接预览层

## 职责与入口

承担开放插件 API v2 多运行时宿主与安全治理（`internal/plugin`：`Broker`、`GrantManager`、`HostCallbackHub`、`inProcessHostCallbackClient`、`GrpcSupervisor`、`WasmRuntime`、`McpAdapter`、26 项开放 Ability 与 56 项 `HostCallbackService` 双运行时等价代理、两阶段写审批；`internal/plugin/market` 多源扩展市场引擎；`internal/plugin/importer` Claude Code / Codex 外部插件扫描与导入管线）、自包含外部 Go 插件开发工具包（`pkg/pluginsdk`：`Serve`、`Server`、`HostClient`、`ComputeLayoutHash` 及跨端黄金夹具）、随单二进制内置官方插件仓（`plugins/`：`BuiltinSpecs()`、默认关闭的 `verdor-github` v2 工作台与 26 Ability / 56 RPC 全量合规套件）以及四重 SSRF 防护链接预览服务（`internal/preview`：`Service`、`BuiltinProvider`、`WebPreviewService`、`CardImageProxy`、`GRPCHandler`）。

## 依赖与数据流

- 允许依赖方向（经 `go list` 实测验证）：
  - `pkg/pluginsdk` → **仅** `gen/verdor/plugin/v1`（及 Go 标准库与 gRPC）；
  - `plugins` → `gen/verdor/plugin/v1`、`pkg/pluginsdk`、`plugins/github`；`plugins/github` → `gen/verdor/plugin/v1`、`pkg/pluginsdk`（及受限单文件 `github.com/cli/go-gh/v2/pkg/api`）；
  - `internal/preview` → `gen/verdor/core/v1`、`internal/redact`、`internal/rpcerr`、`internal/utility`（及 `golang.org/x/net/{html,publicsuffix}`）；
  - `internal/plugin/importer` → `gen/verdor/core/v1`、`internal/i18n`、`internal/utility`；
  - `internal/plugin/market` → `gen/verdor/core/v1`、`internal/contracts`、`internal/i18n`、`internal/plugin/importer`、`internal/rpcerr`、`internal/utility`、`pkg/pluginsdk`；
  - `internal/plugin` → `gen/verdor/core/v1`、`gen/verdor/plugin/v1`、`internal/contracts`、`internal/i18n`、`internal/plugin/importer`、`internal/plugin/market`、`internal/preview`、`internal/redact`、`internal/rpcerr`、`internal/utility`、`pkg/pluginsdk`（及 `tetratelabs/wazero`、gRPC）。
- 禁止反向依赖：`pkg/pluginsdk` 与 `plugins/` 严禁导入任何 `internal/*`（`plugins/` 另禁 `os/exec`），保证外部第三方 Go 插件与内置插件遵守完全等价的公开契约；`internal/preview` 严禁反向引入 `internal/plugin` 或 `internal/browser`（分别经 `PluginLinkCardResolver` 与受控 Cookie 回调接口解耦）；`internal/plugin` 严禁反向引入 `internal/daemon`、`internal/storage`、`internal/workspace` 或 `internal/artifact`（全部宿主域读写由 `internal/app/plugin_adapters.go` 与 `plugin_git_adapters.go` 经窄接口注入）。
- 数据流：
  - 插件宿主：发现/市场下载/外部导入 → `LoadManifest`/`ValidateManifest` → `GrantManager.Evaluate`（Default-Deny + `manifest_hash` 锁定）→ 四类运行时（外部 `go-grpc-plugins` 子进程 / 进程内 `wazero` WASM / 托管 MCP / 纯资产 `assets`）或内置直通通道（默认关闭）→ 56 项宿主回调统一归口 `HostCallbackHub.*ForAuth` 鉴权代理；
  - 链接预览：`Service.PreviewLink` 严格按「插件 `PluginLinkCardResolver`（3s 上限）→ `BuiltinProvider`（`verdor://` 与 GitHub PR/Issue）→ `WebPreviewService`（公开网页 OG 抓取）」降级解析，图片经 `CardImageProxy` 魔数校验转 data URL。

## 边界约束

- **SDK 与内置插件零内部依赖（AST 强守卫）**：`pkg/pluginsdk` 仅依赖 `gen/verdor/plugin/v1` 与公共库；`plugins/` 及全部子包严禁导入 `internal/*`、`os/exec`、`github.com/cli/cli/v2` 或非 `pkg/api` 的 `go-gh/v2` 子包，且 `github.com/cli/go-gh/v2/pkg/api` 仅允许在 `plugins/github/client.go` 单文件使用并经 `hostHTTPTransport` 走宿主 `host.http@v1` 代理；官方内置插件由内嵌 `manifest.json` 的 `builtin.stage` 与 `builtin.defaultEnabled` 单一真源声明阶段与默认启停（缺省保守为 `false`，`design/0088`），写工具强制 `RequiresApproval = true`；违反可通过 `go list -f '{{.Imports}}' ./pkg/pluginsdk` 及 `plugins/import_boundary_test.go`、`open_api_conformance_test.go` 立即检出。
- **清单防软链、保留前缀隔离与三运行时单一鉴权真源**：`ValidateManifest` 拒绝符号链接 `manifest.json`、强制 `schemaVersion == 1` 与相对入口路径，并禁止非内置通道使用 `verdor-`、`core-`、`builtin-`、`system-` 保留前缀；外部 gRPC、WASM Host Functions 与内置直通（`inProcessHostCallbackClient`）必须 100% 共用同一套 `HostCallbackHub.*ForAuth` 鉴权实现，严禁复制分叉；`host.git@v1` 严禁触碰 `refs/verdor/*`；违反可在 `internal/plugin/manifest_security_test.go`、`dual_runtime_parity_test.go`、`builtin_channel_test.go` 检出。
- **Default-Deny 哈希锁、进程熔断与凭据/资产沙盒**：工作区插件与市场 T3 高权包默认拒绝，`manifest_hash` 覆盖清单与入口产物字节，任意变动即失效重审；`GrpcSupervisor` 在 60s 内连续 3 次崩溃熔断；`WasmRuntime` 采用单飞预编译与实例解耦并在 `ctx` 取消/超时时硬中断；插件凭据隔离于 `0600` 的 `secrets.json`/`auth_accounts.json`，绝不触碰宿主机 `auth.json`；静态资源经 `os.Root` 限 `<pluginDir>/ui/`（≤ 5 MiB）；违反可在 `internal/plugin/runtime_broker_test.go`、`bug_0107_wasm_init_timeout_test.go`、`artifact_security_regression_test.go` 检出。
- **多源市场供应链与外部导入安全边界**：`market/` 任一源异常仅记 `warnings[]` 不阻断其余源；私有源凭据限 `0600` `_market_auth/secrets.json`；下载 ≤ 128 MiB / 解压 ≤ 256 MiB / ≤ 4096 文件，解压拒绝 `..`/绝对路径/软链条目，同名不同 `(sourceId, listingId)` 标记冲突绝不静默覆盖；`importer/` 经 `copyTreeNoEscape` 阻断软链逃逸并将导入结果收敛为 `runtime.kind == "assets"` 与 `${SECRET:VAR}` 占位；违反可在 `internal/plugin/market/market_test.go`、`internal/plugin/importer/convert_boundaries_test.go`、`internal/plugin/broker_market_test.go` 检出。
- **四重 SSRF 防护零豁免与图片/Cookie 隔离**：`internal/preview` 拒绝超过 2048 字节 URL、非 `http`/`https`、携带 userinfo、非默认端口（80/443）、IP 字面量、本地保留域名（`.local`/`.internal`/`.lan`）与非 ICANN 后缀，禁用环境代理并在每次 TCP 拨号前重查 DNS 阻断内网/保留网段与混合重绑定（网页最多 3 跳、图片最多 2 跳，每跳重检并剥离 `Authorization`/`Cookie`）；`CardImageProxy` 仅认二进制魔数 PNG/JPEG/WebP（≤ 512 KiB、≤ 4096px），拒绝 SVG/GIF；受控同域 Cookie 复用严格隔离 `anon:`/`auth:` 缓存前缀；生产装配严禁启用测试替身钩子；违反可在 `internal/preview/ssrf_test.go`、`og_image_proxy_test.go`、`cookie_reuse_test.go` 检出。

## 验证

- 执行 `go test ./internal/plugin/... ./internal/preview/... ./pkg/pluginsdk/... ./plugins/...` 与 `go list -f '{{.Imports}}' ./pkg/pluginsdk`，预期全部通过且 `pkg/pluginsdk` 与 `plugins/` 均不含 `internal/*` 导入。

## 相关文件

- [架构总览](../../ARCHITECTURE.md)
- [plugin 知识索引](../../internal/plugin/INITDEEP.md)
- [preview 知识索引](../../internal/preview/INITDEEP.md)
- [pluginsdk 知识索引](../../pkg/pluginsdk/INITDEEP.md)
- [plugins 知识索引](../../plugins/INITDEEP.md)
- [项目知识索引](../../INITDEEP.md)
