<!-- init-deep:synced@34d452a -->

# pluginsdk · 知识索引

## 概述

面向外部 `go-grpc-plugins` 与仓库内置官方插件的自包含 Go 开发工具包，严格零 `internal/*` 依赖（仅依赖自身公开类型、`gen/verdor/plugin/v1`、标准库与 gRPC）：完整声明 26 项开放 Ability 词汇表、全部 Provider 接口（含 `DataQueryProvider` 切片查询、`BoardStatusTracker` 双向看板、`SlashCommandProvider`、`MentionProvider`、`ArtifactTypeProvider` 等）、`Serve` 进程启动与 stdout 握手协议、`HostClient` 反向回调封装、`ComputeLayoutHash` 确定性缓存协商及跨端黄金测试夹具。

## 目录结构

```text
pkg/pluginsdk/
├── doc.go                  # 包级契约：Ability 词汇表、Provider、Stdout 握手、HostClient 与 SDUI 缓存协商
├── protocol.go             # ProtocolVersion（1）、26 项 Ability* 常量、环境变量名与握手行编解码
├── providers.go            # ToolProvider / ViewProvider / DataQueryProvider / LinkCardProvider / BoardStatusProvider 等全部接口
├── server.go               # Server / ServeConfig：实现 VerdorPluginServiceServer、能力自动推导与 ComputeLayoutHash
├── serve.go                # Serve：MagicCookie 校验、0700/0600 unix 或 127.0.0.1:0 监听、16 MiB gRPC 与优雅停机
├── host_client.go          # HostClient / DialHostCallback：自动注入 x-verdor-plugin-token 元数据的反向回调客户端
├── host_client_domains.go  # 宿主全领域回调封装（HTTP / Secret / Auth / Storage / Session / Workspace / Git / Artifact / Usage / Events）
├── locale.go               # 插件侧 BCP-47 请求语种解析辅助
├── errors.go               # 结构化插件错误码构造辅助
├── fixtures/               # 跨端契约黄金测试夹具（SDUI / LinkCard / 语义 Token JSON 与 Flutter 校验脚本）
└── *_test.go               # SDK 协议、握手、缓存协商与语种解析单元测试
```

## 导航指南

| 任务 | 位置 | 说明 |
| --- | --- | --- |
| 查询或增改 26 项开放 Ability 常量与握手格式 | `protocol.go` | `VERDOR_PLUGIN|<ver>|grpc|<transport>|<endpoint>`，当前 `ProtocolVersion = 1` |
| 查看外部/内置插件可实现的全部 Provider 接口 | `providers.go` | 按需注入 `ServeConfig`，未实现的 RPC 自动优雅返回 `Unimplemented`/空态 |
| 修改 `Serve` 启动握手或 3s 优雅停机流程 | `serve.go` | 校验 `EnvMagicCookie`，Unix 套接字强制 `0700`/`0600` |
| 修改 `Server` 自动能力推导或 `ComputeLayoutHash` | `server.go` | 仅对视图骨架计算 SHA-256，支持 `not_modified` 与 `layout_unchanged` 剥离 `root` |
| 调用或扩展宿主 56 RPC 反向回调客户端 | `host_client.go` / `host_client_domains.go` | 涵盖 `host.http`/`host.auth`/`host.git`/`host.artifact`/`host.events` 等全部域 |
| 对齐 Desktop/Mobile 的 SDUI 与语义 Token 夹具 | `fixtures/` | `sdui_golden_view.json`、`sdui_golden_patches.json`、`link_card_golden.json`、`semantic_tokens.json` |

## 约定

- **严禁引入 `internal/*`**：本包必须保持完全自包含，确保第三方外部 Go 插件（如 `VerdorPlugins`）可独立编译；
- **显式声明布局类 Ability**：`Server.Handshake` 自动推导已注册的 Provider 对应 Ability，但 `ui.right_side@v1` 与 `ui.iframe@v1` 须显式在 `ServeConfig.ProvidedAbilities` 与 `manifest.json` 中声明；
- **令牌自动透传**：`HostClient` 在握手建立反向连接后自动向每条出站回调 RPC 注入 `MetadataPluginToken`，插件业务代码不得自行伪造或持久化宿主令牌；
- **确定性布局哈希**：`ComputeLayoutHash` 忽略动态内容与 `data_rev`，多语种 SDUI 视图须随语种体现区分并在变更时推进 `data_rev`。

## 反模式

- 在 `pkg/pluginsdk` 中 `import` 任何 `github.com/VerdorAI/VerdorDaemon/internal/*` 包；
- 在插件主进程启动后向 `stdout` 打印普通日志（`stdout` 首行严格保留给握手协议串，日志应输出至 `stderr` 或经 `HostClient` 上报）；
- 在 `GetView` 中返回非稳定排序的节点或动态时间戳参与 `layout_hash` 导致缓存失效抖动。

## 调试路径

1. **校验零内部依赖边界** → 执行 `go list -f '{{.Imports}}' ./pkg/pluginsdk` 确认不含任何 `internal/*`；
2. **外部 gRPC 插件握手失败** → 检查 `EnvMagicCookie` 是否匹配、`stdout` 首行是否被多余日志污染；
3. **测试验证** → 运行 `go test ./pkg/pluginsdk/...`。
