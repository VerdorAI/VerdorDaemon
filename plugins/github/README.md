# GitHub（官方内置插件）

将 GitHub 仓库的 Pull Request、Issue 与 CI 检查状态自然融入日常开发协作，默认关闭，开启后即刻生效。

## 主要功能

- **右侧栏 GitHub 面板**：自动识别当前项目的 GitHub 仓库（支持多仓切换或手动绑定），浏览 Open PR、Issue 与检查状态，点击条目弹出详情并可一键引用到对话。
- **链接自动识别与悬浮卡片**：贴入 GitHub PR、Issue 或 Commit 链接时自动收拢为清晰语义标签，悬停查看实时标题、状态与检查结果。
- **对话快捷协作**：
  - 输入 `#` 检索并引用当前仓库的 PR 与 Issue；
  - 输入 `/verdor-github:pr`、`/verdor-github:issue`、`/verdor-github:checks` 快速查询；
  - 在变更面板辅助生成 Conventional Commits 提交说明草稿。
- **受控 AI 工具**：支持只读查询 PR/Issue/CI 与本地 Git 摘要；发表评论、创建 Issue 与创建 PR 均需你手动审批确认。

## 凭据说明

- **公开仓库**：无需配置访问令牌即可直接进行只读浏览与链接预览（受 GitHub 匿名速率限制）。
- **私有仓库与写操作**：在下方「凭据配置」中填写 GitHub Personal Access Token，令牌将以本机私密权限隔离保存在本插件专属目录中，不会回显明文。
