<!-- init-deep:synced@34d452a -->

# plugins · 知识索引

## 概述

随 `VerdorDaemon` 单二进制内置交付的官方插件仓与开放插件 API 合规测试集：所有内置插件与第三方插件共享同一套 `verdor.plugin.v1` 公开契约与 `HostCallbackHub.*ForAuth` 处理器（零 `internal/*` 与零 `os/exec` 导入，由 AST 测试强制拦截；注：默认授权初始化为预置清单权限且可随时收缩，`verdor-github` 另受控消费宿主内部 `host_gh_cli.go` 本机 `gh` 凭据回落与 `ToolApprovalEvaluator` 动态工具审批），由内嵌 `manifest.json` 的 `builtin: { stage, defaultEnabled }` 单一真源声明发布阶段与默认启用态（缺省保守为 `false`，用户未手动操作则随版本自动切换，`design/0088`）；内置官方插件含 `verdor-github` v2 工作台（`beta` 默认关闭，基于纯 Go `go-gh/v2/pkg/api` + `hostHTTPTransport` 零特权直通，15 项工具 + 内嵌 `verdor-github-help` Skill）与双形态独立窗口标杆插件 `verdor-pet`（`beta` 默认关闭，含 `mascot` 透明悬浮 + `wardrobe` 独立装扮面板 + 移动端声明式回退，`design/0091`），以及覆盖全部 28 项开放 Ability 与 60 项宿主回调 RPC 的全量合规套件。

## 目录结构

```text
plugins/
├── doc.go                                # 包级契约：公开依赖白名单、零 internal/* 与默认关闭红线
├── registry.go                           # BuiltinSpec 与 BuiltinSpecs() 聚合注册表（由 internal/app 装配）
├── import_boundary_test.go               # AST 静态守卫：严禁本目录及全部子包导入 internal/* 或 os/exec
├── open_api_conformance_test.go          # 28 项开放 Ability 与 60 项 HostCallbackService RPC 全量合规测试
├── conformance_probe_test.go / conformance_stubs_test.go / conformance_artifact_stub_test.go / conformance_pet_test.go / conformance_github_skill_test.go
│                                         # 合规测试探针、宿主双运行时桩实现、verdor-pet 窗口与 verdor-github 嵌入式 Skill 端到端回归
├── github/                               # 官方内置插件 verdor-github（v2 工作台，默认关闭）
    ├── doc.go / README.md / manifest.json # 插件元数据、18 项能力清单、15 项工具与权限声明
    ├── assets.go / locales/ / skills/    # embed.FS 资产、zh-CN / en-US 双语词典与内嵌 verdor-github-help Skill
    ├── plugin.go                         # NewPlugin / Server / OnActivate / OnDeactivate 生命周期入口
    ├── client.go / repo_resolver.go      # go-gh/v2/pkg/api + hostHTTPTransport 代理、ETag 304 缓存与多仓解析
    ├── auth_device.go                    # RFC 8628 GitHub OAuth Device Flow、宿主机 gh 登录态受控回落、手动 PAT 与公开仓匿名只读降级
    ├── tools.go / gh_proxy.go            # 10 项只读查询工具 + 4 项强制 HITL 审批写工具 + 1 项动态审批免装 gh 代理工具（共 15 项）
    ├── view.go / changes.go              # edge 右侧列表、两栏审阅 Sheet、PR 审批/多行评论与 QueryData 切片水合
    ├── links.go / board_tracker.go / interactive.go / i18n.go
    │                                     # link.card@v1 卡片直开、board.status@v1 双向追踪、斜杠/@引用/提交建议与本地化
    └── *_test.go                         # 视图、工具、鉴权、GraphQL 聚合与回归单测
└── pet/                                  # 官方内置标杆插件 verdor-pet（双形态 ui.window@v1 + host.window@v1，默认关闭）
    ├── doc.go / README.md / manifest.json # 元数据、mascot(overlay) + wardrobe(panel) 双窗口蓝图与权限声明
    ├── assets.go / locales/ / i18n.go    # embed.FS 静态资产与 zh-CN / en-US 双语词典
    ├── plugin.go / state.go / view.go    # 生命周期、5 态事件归约/TTL/私有分块外观存取与桌面+移动端三视图
    ├── ui/                               # spritesheet.png（1536×2288 幽篁灵 v2 图集）、overlay.html、wardrobe.html
    └── plugin_test.go                    # Mock HostCallbackServiceClient 全链路单测
```

## 导航指南

| 任务 | 位置 | 说明 |
| --- | --- | --- |
| 新增官方内置插件并接入守护进程 | `registry.go` | 在插件 `manifest.json` 声明 `builtin: { stage, defaultEnabled }`，并于 `registry.go` 追加 `BuiltinSpec` 经 `internal/app` 注册至 `Broker` |
| 验证公开边界与 28 Ability / 60 RPC 合规性 | `import_boundary_test.go` / `open_api_conformance_test.go` | 变更开放插件协议或内置插件后必跑 |
| 修改 `verdor-pet` 伴侣状态机、装扮面板或内置图集 | `pet/{plugin,state,view}.go` / `pet/ui/` | 走 `ui.window@v1` + `host.window@v1` + `host.storage@v1` 公开契约，零私有特权 |
| 修改 `verdor-github` API 客户端、代理或 ETag 缓存 | `github/client.go` / `github/repo_resolver.go` | 所有 HTTP 流量经 `hostHTTPTransport` 走宿主 `host.http@v1` 代理 |
| 修改 `verdor-github` 登录闭环（Device Flow / 宿主机 `gh` 回落 / PAT） | `github/auth_device.go` | 经 `host.auth@v1` 落盘 0600 隔离凭据与脱敏账号态（支持 `gh_cli` / `gh_cli_available` 与 `gh_cli_disabled` 协同） |
| 修改 `verdor-github` AI 工具或审批边界 | `github/tools.go` / `github/gh_proxy.go` | 10 只读 + 4 写工具（`RequiresApproval = true`）+ 1 项 `gh` 代理工具（经 `ToolApprovalEvaluator` 动态判定写子命令审批） |
| 修改 `verdor-github` 右侧栏视图、数据切片或实况看板 | `github/view.go` / `github/changes.go` / `github/board_tracker.go` | 支持双语 `layout_hash` 隔离与单调递增追踪时间戳 |

## 约定

- **零特权公开边界**：本目录及全部子包仅允许导入 Go 标准库、`pkg/pluginsdk`、`gen/verdor/plugin/v1` 及经 `spec/0010` 锁定准入的 `github.com/cli/go-gh/v2/pkg/api`（仅限 `plugins/github/client.go`），**绝对禁止导入任何 `internal/*` 或 `os/exec`**；
- **清单单一真源与默认保守关闭**：内置插件的 `stage`（`beta`/`stable`）与 `defaultEnabled` 统一在自身 `manifest.json` 的 `builtin` 块声明（缺省保守为 `false`）；`beta` 阶段不默认激活、不占用外部网络请求，转正后未手动覆写过的用户随版本自动开启（`design/0088`）；
- **凭据与网络经宿主代理**：内置插件通过 `inProcessHostCallbackClient` 与第三方插件走同一套 `*ForAuth` 鉴权与 SSRF 防护，严禁直接读写宿主机 `auth.json` 或发起未授权外连（宿主机 `gh` 登录态探测严格收口在宿主侧 `internal/plugin/host_gh_cli.go`，插件侧不执行本地 `gh`）；
- **写操作工具强制人工审批**：所有固定写工具必须静态标注 `RequiresApproval: true`；混合读写工具 `gh`（`gh_proxy.go`）通过仅限内置路径的 `pluginsdk.ToolApprovalEvaluator` 按子命令 Fail-Closed 动态判定写操作审批。

## 反模式

- 在内置插件中图省事直接导入 `internal/daemon`、`internal/config` 或调用本机 `gh` CLI（会立即被 `import_boundary_test.go` 阻断）；
- 在 `beta` 阶段或未充分验证前将内置插件 `manifest.json` 的 `builtin.defaultEnabled` 设为 `true`；
- 未在双语词典 `locales/zh-CN.json` 与 `locales/en-US.json` 同步文案或忽略 `layout_hash` 语种隔离。

## 调试路径

1. **导入边界或合规测试失败** → 运行 `go test -v ./plugins -run 'TestPluginsImportBoundary|TestOpenPluginAPIConformance'` 定位违规包或 RPC 差异；
2. **`verdor-github` 登录或 API 限流异常** → 检查 `github/auth_device.go`、`github/client.go` 的 `OAuth` Scope 保留与 `ETag 304` 逻辑；
3. **测试验证** → 运行 `go test ./plugins/...`。
