# 结构化专用工具速查（15 项）

所有工具均位于 `plugin__verdor-github__*` 命名空间。除明确标注外，`owner` 与 `repo` 均可省略——插件会优先匹配当前会话虚拟项目的默认绑定仓库与活跃挂载的 GitHub 远端；仅在多仓库项目操作非默认仓库或跨仓查询时再显式传入。

## 1. 只读查询工具（11 项 · 免审批直通）

### Pull Request 与 CI 检查

| 工具名 | 作用 | 参数与复用要点 |
| --- | --- | --- |
| `plugin__verdor-github__list_pull_requests` | 列出仓库 PR | 可选 `owner`、`repo`、`state`（`open`/`closed`/`all`）、`author`、`head`、`limit`。适合先定位目标 PR 编号。 |
| `plugin__verdor-github__get_pull_request` | 获取单个 PR 完整概览 | 必填 `number`；返回标题、状态、评审裁决、Checks 汇总、合并信息与正文，**并自动同步当前会话看板**。 |
| `plugin__verdor-github__get_pull_request_files` | 读取 PR 全部变更文件清单 | 必填 `number`，可选 `limit`（上限 300）；返回文件名、状态码与增删行统计，**大 PR 审阅应先查此工具再定向拉 Diff**，自动同步看板。 |
| `plugin__verdor-github__get_pull_request_diff` | 读取 PR 整体或单文件 Unified Diff | 必填 `number`，强烈建议传入 `path` 按单文件读取，可选 `maxBytes`（上限 262144，含体积截断保护），自动同步看板。 |
| `plugin__verdor-github__get_pr_checks` | 查询或阻塞等待 PR / 分支 CI 检查 | `number` 与 `ref` 二选一（均省略查当前分支 HEAD）；传入 `wait: true` 可阻塞等待全部检查到达终态（内部自动走 ETag 304 轮询），`timeout_seconds` 默认 600s、上限 1800s，超时返回 `timed_out: true` 最新快照而不报错。 |
| `plugin__verdor-github__get_action_run` | 查询或阻塞等待 Actions Workflow Run 及 Jobs | 可选 `run_id`（省略自动取最新一条，可配合 `branch` / `workflow` 筛选）；传入 `wait: true` 可阻塞等待运行到达终态（内部自动走 ETag 304 轮询），`timeout_seconds` 默认 600s、上限 1800s，自动同步看板。 |

### Issue

| 工具名 | 作用 | 参数与复用要点 |
| --- | --- | --- |
| `plugin__verdor-github__list_issues` | 列出仓库 Issue（自动排除 PR） | 可选 `owner`、`repo`、`state`（`open`/`closed`/`all`）、`limit`。 |
| `plugin__verdor-github__get_issue` | 读取单个 Issue 详情 | 必填 `number`；返回标题、正文摘要、标签、评论数与状态，**并自动同步当前会话看板**。 |

### 本地优先提交与仓库 Git 状态

| 工具名 | 作用 | 参数与复用要点 |
| --- | --- | --- |
| `plugin__verdor-github__list_repo_commits` | 读取近期提交历史 | 可选 `owner`、`repo`、`mountId`、`branch`、`limit`（上限 50）；优先结合本地未推送标记，无本地挂载时自动回退远端提交列表。 |
| `plugin__verdor-github__get_commit_changes` | 读取本地或远端 Commit 改动 | 可选 `owner`、`repo`、`mountId`、`sha`（省略默认 `HEAD`）、`path`（单文件完整 Unified Diff）；**优先走本地 `host.git@v1` 零网络读取**，自动同步看板。 |
| `plugin__verdor-github__inspect_repo_git` | 汇总本地 Git 与远端 GitHub 标识 | 可选 `mountId`、`filePath`（附带单文件 Diff 统计）；返回分支、HEAD、干净状态、ahead/behind、远端 slug、脏文件数、未推送提交数与 Worktree 数量。 |

## 2. 受审批写入工具（4 项 · 遵循会话审批 / YOLO 策略）

| 工具名 | 作用 | 必填与常用参数 |
| --- | --- | --- |
| `plugin__verdor-github__comment_issue_or_pr` | 向 Issue 或 PR 发表评论 | 必填 `number`、`body`（Markdown）；成功后自动同步看板。 |
| `plugin__verdor-github__review_pull_request_line` | 发表 PR 行内审阅评论或回复既有批注 | 必填 `number`、`body`。新建行内评论须传 `path` 与 `line`（1-based），可选 `startLine`（多行批注）、`side`（`RIGHT` 默认 / `LEFT`）、`commitId`（省略取 PR 最新 HEAD）；回复已有审阅评论传 `inReplyTo`。 |
| `plugin__verdor-github__create_issue` | 创建新 Issue | 必填 `title`，可选 `body`、`labels`（字符串数组）；成功后自动同步看板。 |
| `plugin__verdor-github__create_pull_request` | 创建 Pull Request | 必填 `title`，可选 `body`、`head`（省略自动取当前分支）、`base`（默认 `main`）、`draft`（布尔）；成功后自动同步看板。 |
