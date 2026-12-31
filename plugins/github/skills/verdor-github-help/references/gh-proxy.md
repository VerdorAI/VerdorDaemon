# 内置纯 Go `gh` 代理命令参考（`plugin__verdor-github__gh`）

`plugin__verdor-github__gh` 是内置纯 Go GitHub CLI 代理执行器，**不依赖宿主机安装 `gh` 可执行文件**，全部流量复用插件凭据、自定义 GitHub Host 与 Verdor 全局代理。

## 调用方式与仓库覆写

- 传入 `command`（字符串，如 `"pr view 251"`）或 `args`（数组，如 `["pr", "view", "251"]`），二者选其一。
- **无需前导 `gh`**（若误写 `gh ...` 会自动剥离）。
- 目标仓库默认自动推导当前项目绑定仓库；跨仓或显式指定可用顶层 `owner`/`repo` 字段，或在命令中附带 `-R owner/repo` / `--repo owner/repo`。

## 1. 只读子命令（免审批直通）

| 命令家族 | 支持的子命令与常用参数 | 说明 |
| --- | --- | --- |
| CI 汇总 | `check [PR号\|分支\|SHA] [--watch] [--timeout N]`、`checks [...]` | 并发合并 Check Runs 与 Commit Status；加 `--watch`（或顶层 `wait: true`）按内部 ETag 304 轮询阻塞等待终态，默认超时 600s、上限 1800s。 |
| 环境与账号 | `status`、`auth status` | 查看当前认证模式（已认证 / 匿名 / 可用本机凭据）、主机名、仓库及开放 PR 概览。 |
| Pull Request | `pr view [号]`、`pr list [--state open\|closed\|all] [--author ...] [--head ...] [-L N]`、`pr files [号] [-L N]`、`pr diff [号] [--name-only] [--path ...]`、`pr checks [号] [--watch] [--timeout N]`、`pr status` | 省略 PR 编号时自动尝试匹配当前分支对应的开放 PR；`pr checks --watch` 支持阻塞等待终态。 |
| Issue | `issue list [--state ...] [-L N]`、`issue view <号>` | 自动排除 Pull Request；`view` 自动同步看板。 |
| Actions Run | `run list [--branch ...] [--status ...] [-L N]`、`run view [run_id] [--watch] [--timeout N]`、`run watch [run_id] [--branch ...] [--workflow ...] [--timeout N]` | `run view` / `run watch` 省略 `run_id` 时自动读取最新一条 Run 并并发附带 Jobs 清单；`run watch` 与 `run view --watch` 支持按内部 ETag 304 阻塞等待终态。 |
| Workflow | `workflow list`、`workflow view <id_or_file>` | 列出或查看仓库 Actions 工作流定义。 |
| Release / Repo | `release list [-L N]`、`release view [tag]`、`repo view [owner/repo]` | `release view` 省略 `tag` 时查看 `latest` Release。 |
| Commit | `commit list [--branch ...] [-L N]`、`commit view [sha] [--path ...]`、`commit <sha>` | 优先走本地 Git 零网络读取。 |
| 搜索 | `search prs\|issues\|repos\|commits\|code <query> [-L N]` | 跨仓库检索 PR、Issue、仓库、提交或代码片段。 |
| 底层 API | `api <endpoint> [-H "Key: Value"]`、`api graphql -f query='query { ... }' [-F var=...]` | 支持 `{owner}`、`{repo}`、`{branch}` 路径占位符自动替换；仅单操作只读 GraphQL `query` 与 REST `GET`/`HEAD` 免审批。 |

## 2. 写操作子命令（自动按会话审批 / YOLO 放行）

插件会对解析后的子命令与 HTTP/GraphQL 语义执行 Fail-Closed 分类，以下写入动作统一走 Verdor 会话审批策略：

- **PR 写入**：
  - `pr create -t <title> [-b <body>] [-H <head>] [-B <base>] [-d|--draft]`
  - `pr comment [号] -b <body>`
  - `pr review [号] [--approve \| --request-changes] [-b <body>]`
  - `pr merge [号] [--squash \| --rebase] [-t <subject>] [-b <body>]`
  - `pr close [号] [-c <comment>]`、`pr reopen [号] [-c <comment>]`
  - `pr edit [号] [-t <title>] [-b <body>] [-B <base>]`
- **Issue 写入**：
  - `issue create -t <title> [-b <body>] [-l <label>]`
  - `issue comment <号> -b <body>`
  - `issue close <号> [-c <comment>]`、`issue reopen <号> [-c <comment>]`
  - `issue edit <号> [-t <title>] [-b <body>]`
- **Actions 与 Release 写入**：
  - `run rerun <run_id> [--failed]`、`run cancel <run_id>`
  - `workflow run <workflow> [--ref <branch>] [-f key=value]`
  - `release create <tag> [-t <title>] [-n <notes>] [--target <ref>] [-d|--draft] [-p|--prerelease]`
- **底层 API 写入**：
  - `api <endpoint> -X POST|PATCH|PUT|DELETE [-f k=v] [-F k=typed_val]`
  - `api graphql -f query='mutation { ... }'`
  - 注意：出于安全沙箱边界，`api` **不支持 `--input`** 读取任意本地文件，请改用 `-f`/`-F` 参数传字段。
