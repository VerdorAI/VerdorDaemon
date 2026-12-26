<!-- init-deep:synced@34d452a -->

# plugins · 知识索引

## 概述

随 `VerdorDaemon` 单二进制内置交付的官方插件仓与开放插件 API 合规测试集：所有内置插件严格遵守与第三方外部插件完全一致的公开契约边界（零 `internal/*` 与零 `os/exec` 导入，由 AST 测试强制拦截），默认关闭（`DefaultEnabled = false`）并由用户按需开启；首置官方插件 `verdor-github` v2 工作台（基于纯 Go `go-gh/v2/pkg/api` + `hostHTTPTransport` 零特权直通）以及覆盖全部 26 项开放 Ability 与 56 项宿主回调 RPC 的全量合规套件。

## 目录结构

```text
plugins/
├── doc.go                                # 包级契约：公开依赖白名单、零 internal/* 与默认关闭红线
├── registry.go                           # BuiltinSpec 与 BuiltinSpecs() 聚合注册表（由 internal/app 装配）
├── import_boundary_test.go               # AST 静态守卫：严禁本目录及全部子包导入 internal/* 或 os/exec
├── open_api_conformance_test.go          # 26 项开放 Ability 与 56 项 HostCallbackService RPC 全量合规测试
├── conformance_probe_test.go / conformance_stubs_test.go / conformance_artifact_stub_test.go
│                                         # 合规测试探针与宿主双运行时桩实现
└── github/                               # 官方内置插件 verdor-github（v2 工作台，默认关闭）
    ├── doc.go / README.md / manifest.json # 插件元数据、能力清单与权限声明
    ├── assets.go / locales/              # embed.FS 资产与 zh-CN / en-US 双语词典
    ├── plugin.go                         # NewPlugin / Server / OnActivate / OnDeactivate 生命周期入口
    ├── client.go / repo_resolver.go      # go-gh/v2/pkg/api + hostHTTPTransport 代理、ETag 304 缓存与多仓解析
    ├── auth_device.go                    # RFC 8628 GitHub OAuth Device Flow、手动 PAT 与公开仓匿名只读降级
    ├── tools.go                          # 10 项只读查询工具 + 4 项强制 HITL 审批写工具
    ├── view.go / changes.go              # edge 右侧列表、两栏审阅 Sheet、PR 审批/多行评论与 QueryData 切片水合
    ├── links.go / board_tracker.go / interactive.go / i18n.go
    │                                     # link.card@v1 卡片直开、board.status@v1 双向追踪、斜杠/@引用/提交建议与本地化
    └── *_test.go                         # 视图、工具、鉴权、GraphQL 聚合与回归单测
```

## 导航指南

| 任务 | 位置 | 说明 |
| --- | --- | --- |
| 新增官方内置插件并接入守护进程 | `registry.go` | 追加 `BuiltinSpec`（`DefaultEnabled: false`），并经 `internal/app` 注册至 `Broker` |
| 验证公开边界与 26 Ability / 56 RPC 合规性 | `import_boundary_test.go` / `open_api_conformance_test.go` | 变更开放插件协议或内置插件后必跑 |
| 修改 `verdor-github` API 客户端、代理或 ETag 缓存 | `github/client.go` / `github/repo_resolver.go` | 所有 HTTP 流量经 `hostHTTPTransport` 走宿主 `host.http@v1` 代理 |
| 修改 `verdor-github` 登录闭环（Device Flow / PAT） | `github/auth_device.go` | 经 `host.auth@v1` 落盘 0600 隔离凭据与脱敏账号态 |
| 修改 `verdor-github` AI 工具或审批边界 | `github/tools.go` | 10 只读 + 4 写工具（写工具强制 `RequiresApproval = true`） |
| 修改 `verdor-github` 右侧栏视图、数据切片或实况看板 | `github/view.go` / `github/changes.go` / `github/board_tracker.go` | 支持双语 `layout_hash` 隔离与单调递增追踪时间戳 |

## 约定

- **零特权公开边界**：本目录及全部子包仅允许导入 Go 标准库、`pkg/pluginsdk`、`gen/verdor/plugin/v1` 及经 `spec/0010` 锁定准入的 `github.com/cli/go-gh/v2/pkg/api`（仅限 `plugins/github/client.go`），**绝对禁止导入任何 `internal/*` 或 `os/exec`**；
- **默认关闭按需开启**：所有功能型内置插件在 `BuiltinSpecs()` 中固定 `DefaultEnabled: false`，不经用户显式开启不激活也不占用外部网络请求；
- **凭据与网络经宿主代理**：内置插件通过 `inProcessHostCallbackClient` 与第三方插件走同一套 `*ForAuth` 鉴权与 SSRF 防护，严禁直接读写宿主机 `auth.json` 或发起未授权外连；
- **写操作工具强制人工审批**：任何会改变外部状态（创建/评论/审查 PR 或 Issue 等）的 AI 工具必须标注 `RequiresApproval: true`。

## 反模式

- 在内置插件中图省事直接导入 `internal/daemon`、`internal/config` 或调用本机 `gh` CLI（会立即被 `import_boundary_test.go` 阻断）；
- 将内置功能插件的 `DefaultEnabled` 设为 `true`；
- 未在双语词典 `locales/zh-CN.json` 与 `locales/en-US.json` 同步文案或忽略 `layout_hash` 语种隔离。

## 调试路径

1. **导入边界或合规测试失败** → 运行 `go test -v ./plugins -run TestImportBoundary\|TestOpenAPIConformance` 定位违规包或 RPC 差异；
2. **`verdor-github` 登录或 API 限流异常** → 检查 `github/auth_device.go`、`github/client.go` 的 `OAuth` Scope 保留与 `ETag 304` 逻辑；
3. **测试验证** → 运行 `go test ./plugins/...`。
