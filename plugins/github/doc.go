// Package github 实现 VerdorDaemon 随单二进制内置交付的官方插件 `verdor-github`（v2.1）。
//
// 本包依据 spec/0005、spec/0007、spec/0010、design/0011、design/0078、design/0080 与 design/0088 构建，
// 严守与第三方外部插件完全一致的公开契约边界（仅依赖 [github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk]、
// `gen/verdor/plugin/v1`、已登记于 spec/0010 §3.2 的纯 Go `github.com/cli/go-gh/v2/pkg/api` 子包及 Go 标准库，
// 零 `internal/*` 与零 `os/exec` 导入），出厂默认关闭，由用户在客户端按需开启。
//
// # 核心能力与 v2.1 演进特性
//
//   - `ai.tools@v1` 与内嵌帮助技能：提供 1 个纯 Go 免装 `gh` 代理工具 + 10 个只读查询工具
//     （含 PR 文件树、Unified Diff、本地/远端 Commit 变更）+ 4 个强制 HITL 审批写操作工具，
//     所有写工具及 SDUI 写动作经 `emitMutationRefresh` 单次合并联动刷新视图并透传 `sessionID`；
//     随包内嵌 `skills/verdor-github-help/SKILL.md` 及参考文档，指导 AI 优先复用插件工具；
//   - `ui.right_side@v1` + `ui.sdui@v1`：提供 `chromeMode: "edge"` 无框紧凑右侧列表、
//     严格两栏 `:rail` + `sheet` 代码审阅视图（含 PR/Issue/Commit 顶栏人工刷新）、多仓选择与全双语
//     SDUI `layout_hash` 语种隔离，以及 `QueryData` 切片并发水合（含 `pr:*:files` `headSha` 透传、
//     `avatars:resolve` 与 `account:self`）；
//   - ETag 自适应条件轮询（`polling.go`，design/0078 v2.1）：基于 `host.http@v1` 凭据指纹隔离缓存
//     实现已鉴权条件重验（304 免计主配额）、切片快照一致性守卫、PR REST ETag 探针 + 4 分钟 GraphQL 兜底、
//     按 `(host, tokenFP)` 隔离配额退避与正向抖动，并在匿名态或后台失焦时自动停轮询；
//   - 纯内存安全头像代理（`avatar.go`，design/0078 v2.1）：经 `host.http@v1`（仅追加非敏感
//     `network:avatars.githubusercontent.com`）以零凭据 `?s=64` 抓取并执行 `<= 64 KiB` 与
//     `png`/`jpeg`/`webp` 魔数+MIME 双检，采用 in-flight 去重、256 条 / 4 MiB 纯内存 LRU 与 `avatarMap` 去重，
//     免放宽桌面端 CSP 即覆盖全界面及限时 800ms LinkCard 头像展示；
//   - `host.auth@v1`：RFC 8628 GitHub OAuth Device Flow 免装 `gh` 登录闭环、本机 `gh` 受控复用、
//     手动 PAT 与公开仓匿名只读降级；
//   - `link.card@v1`：GitHub PR / Issue / Commit 实时悬浮卡片解析、跨仓 `#编号` `ref:lookup` 探测、
//     统一语义状态图标与 `OpenViewId` / `OpenSheet` 直开路由；
//   - `board.status@v1`：会话级实况看板「状态」双向登记（10 个单实体 MCP 工具自动关联 + 拖拽人工置顶 + 移除防重弹）；
//   - `command.slash@v1`（含 `/verdor-github:diff`）、`context.mention@v1`（`#` 引用 PR/Issue/Commit）、
//     `git.commit_message@v1` 与 `host.events@v1` 防抖刷新。
package github
