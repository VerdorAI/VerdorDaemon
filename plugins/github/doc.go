// Package github 实现 VerdorDaemon 随单二进制内置交付的官方插件 `verdor-github`（spec/0005、design/0078）。
//
// 本包严守与第三方外部插件完全一致的公开契约边界（仅依赖 [github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk]、
// `gen/verdor/plugin/v1`、已登记于 spec/0010 §3.2 的纯 Go `github.com/cli/go-gh/v2/pkg/api` 子包及 Go 标准库，
// 零 `internal/*` 与零 `os/exec` 导入），默认处于关闭状态，由用户在客户端按需开启，提供：
//   - `ai.tools@v1`：1 个纯 Go `gh` 代理工具 + 10 个只读查询工具（含 PR 文件树、Unified Diff、本地/远端 Commit 变更）+ 4 个强制 HITL 审批写操作工具，并随包内嵌 `skills/verdor-github-help/SKILL.md` 指导 AI 优先复用插件工具；
//   - `ui.right_side@v1` + `ui.sdui@v1`：`chromeMode: "edge"` 无框紧凑右侧列表、两栏 `:rail` + `sheet` 代码审阅视图与 `QueryData` 切片并发水合；
//   - `host.auth@v1`：RFC 8628 GitHub OAuth Device Flow 免装 `gh` 登录闭环、手动 PAT 与公开仓匿名只读降级；
//   - `link.card@v1`：GitHub PR / Issue / Commit 实时悬浮卡片解析与 `OpenViewId` / `OpenSheet` 直开路由；
//   - `board.status@v1`：会话级实况看板「状态」双向登记（10 个单实体 MCP 工具自动关联 + 拖拽人工置顶 + 移除防重弹）；
//   - `command.slash@v1`（含 `/verdor-github:diff`）、`context.mention@v1`（`#` 引用 PR/Issue/Commit）、`git.commit_message@v1` 与 `host.events@v1` 防抖刷新。
package github
