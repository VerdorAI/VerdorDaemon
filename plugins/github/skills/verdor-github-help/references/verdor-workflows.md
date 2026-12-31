# Verdor 协同工作流与最佳实践

本参考聚焦如何把 `verdor-github` 工具链与 Verdor 平台独有的虚拟项目、实况看板、链接卡片和审阅抽屉配合使用，最大化开发与协作便利性。

## 1. 充分触发 Verdor 界面联动

- **自动同步实况看板「状态」分组**：
  - 凡调用单实体工具（`get_pull_request`、`get_pull_request_files`、`get_pull_request_diff`、`get_pr_checks`、`get_action_run`、`get_issue`、`get_commit_changes`、`comment_issue_or_pr`、`review_pull_request_line`、`create_issue`、`create_pull_request` 或 `gh` 对应的 `check` / `pr view` / `issue view` / `run view` / `run watch` 等），插件会自动将该 PR / Issue / Commit / Run 幂等登记到当前会话的实况看板。
  - 用户无需手动检索，直接在右侧栏即可跟踪状态并点击展开两栏代码审阅抽屉。
- **回复保留规范 GitHub URL 以触发链接卡片**：
  - 在回复中引用 PR、Issue 或 Commit 时，直接输出工具返回的规范链接格式：
    - PR：`https://<host>/<owner>/<repo>/pull/<number>`
    - Issue：`https://<host>/<owner>/<repo>/issues/<number>`
    - Commit：`https://<host>/<owner>/<repo>/commit/<sha>`
  - Verdor 客户端会自动将其渲染为交互式语义标签与悬浮预览卡，用户点击即可在右侧直接打开对应的审阅抽屉，无需切出浏览器。

## 2. 高频任务推荐调用链

### 场景 A：大 PR 深度代码审阅（避免 Diff 截断）

1. 调用 `plugin__verdor-github__get_pull_request(number=...)` 获取标题、分支拓扑、评审裁决与 Checks 概览。
2. 调用 `plugin__verdor-github__get_pull_request_files(number=...)` 查看完整变更文件树与增删行数，识别重点文件。
3. 针对重点文件逐一调用 `plugin__verdor-github__get_pull_request_diff(number=..., path="...")`，必要时结合本地已挂载源码交叉核验上下文。
4. 如需在 PR 上留痕：总体结论用 `comment_issue_or_pr` 或 `gh(command="pr review ...")`；精确到文件行号的缺陷或建议用 `review_pull_request_line`。

### 场景 B：排查或等待 CI / Actions 流水线最短路径

1. **需要等待最终结果时优先使用阻塞模式**（免去手动循环 `sleep`）：
   - 等待 PR 检查：`plugin__verdor-github__get_pr_checks(number=..., wait=true, timeout_seconds=...)` 或 `gh(command="pr checks <号> --watch")`；
   - 等待 Actions 运行：`plugin__verdor-github__get_action_run(run_id=..., wait=true, timeout_seconds=...)` 或 `gh(command="run watch <run_id>")`；
   - `timeout_seconds` 默认 600s、上限 1800s，由助手按任务耗时自主决策；内部固定按 ETag 304 节拍轮询并实时更新 Timeline 进度；超时返回 `timed_out: true` 的最新快照。
2. 仅需即时查看快照时调用 `get_pr_checks` / `get_action_run`（默认 `wait=false`）或 `gh(command="run list --limit 10")`；确认属于偶发故障且用户要求重试时，调用 `gh(command="run rerun <run_id> --failed")`。

### 场景 C：核对本地未推送提交或准备发起 PR

1. 调用 `plugin__verdor-github__inspect_repo_git` 一次掌握当前分支、脏文件数、ahead/behind、未推送提交与目标 GitHub 仓库标识。
2. 调用 `plugin__verdor-github__list_repo_commits` 与 `plugin__verdor-github__get_commit_changes(sha="HEAD", path=...)` 零网络核查本次提交改动。
3. 推送完成后调用 `plugin__verdor-github__create_pull_request`（可省略 `head` 自动用当前分支）创建 PR，并返回规范 PR 链接触发卡片与看板联动。

## 3. 多仓库消歧与异常边界

- **多挂载虚拟项目消歧**：当当前虚拟项目同时挂载了多个 GitHub 仓库，且本次任务涉及非默认绑定仓库时，先用 `inspect_repo_git` 确认目标 `remote_slug`，并在后续调用中显式传 `owner` + `repo`（或 `gh` 的 `-R owner/repo`）。
- **未认证 / 匿名 / 权限不足处理**：
  - 公开仓库在未登录状态下仍可只读浏览（受 GitHub 匿名速率限制）。
  - 遇到私有仓库 404/401、写操作缺少账号授权或限流错误时，如实说明错误原因即可（可简要提示需连接或检查 GitHub 插件账号权限），**绝不尝试扫描宿主机文件系统去读取或翻找本地凭据文件**，也不要主动输出冗长的界面点击教程。
