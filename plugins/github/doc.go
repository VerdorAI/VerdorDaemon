// Package github 实现 VerdorDaemon 首个随二进制内置的官方插件 `verdor-github`（design/0078）。
//
// 本包严守与第三方外部插件完全一致的公开契约边界（仅依赖 `pkg/pluginsdk`、`gen/verdor/plugin/v1`
// 与 Go 标准库，零 `internal/*` 导入），默认处于关闭状态，由用户在客户端按需开启，提供：
//   - `ai.tools@v1`：6 个只读查询工具 + 3 个强制 HITL 审批写操作工具；
//   - `ui.right_side@v1` + `ui.sdui@v1`：跨端原生 GitHub 右侧面板与全高 Sheet 详情视图；
//   - `link.card@v1`：GitHub PR / Issue / Commit 实时悬浮卡片解析与限流/离线降级；
//   - `board.status@v1`：实况看板 PR / CI 紧凑语义状态摘要；
//   - `command.slash@v1`、 `context.mention@v1`（`#` 扩展引用）、`git.commit_message@v1` 与两阶段 `host.events@v1` 自动刷新。
package github
