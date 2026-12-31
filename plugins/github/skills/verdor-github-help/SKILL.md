---
name: verdor-github-help
description: GitHub 插件使用帮助（面向 AI 工具复用指引，非用户界面操作教程）：当任务涉及 GitHub PR、Issue、CI 检查、提交差异、代码审阅或 gh 命令时按需读取，以优先复用 plugin__verdor-github__* 内置工具并自动联动 Verdor 实况看板与链接卡片；日常对话无需预读，也无需读取来教用户操作界面。
compatibility: 需在 Verdor（VerdorDaemon）中启用内置 verdor-github 插件；基于纯 Go 宿主代理运行，无需宿主机安装 gh CLI。
metadata:
  title: 使用帮助
  plugin: verdor-github
  audience: ai-agent
  version: "0.2.0"
---

# 使用帮助：GitHub 插件工具复用引导

> 本技能仅供 AI 助手在执行 GitHub 相关任务时按需查阅，帮助优先、充分复用 `verdor-github` 内置工具以提升 Verdor 协同体验。**请勿在用户未询问界面教程时读取或复述步骤来教用户操作界面。**

## 核心原则

1. **优先调用 `plugin__verdor-github__*`，避免绕道终端 `gh` / `curl`**：内置纯 Go 代理免宿主机安装 `gh`，自动复用插件账号凭据（OAuth / PAT / 本机已登录态）、自定义主机名与全局代理；未登录时对公开仓库自动匿名只读。
2. **默认复用 Verdor 上下文与界面联动**：所有工具均可省略 `owner`/`repo`（自动按当前虚拟项目挂载与默认绑定仓库解析）；单实体查询与写入自动登记至当前会话实况看板「状态」分组，回复中保留规范 GitHub URL 会自动渲染可直开审阅抽屉的链接卡片。
3. **专用工具优先、`gh` 代理兜底**：PR / Issue / Commit / CI / 本地仓库状态与评论、行内审阅、创建 Issue/PR 优先选用结构化专用工具；Actions Run、Workflow、Release、Search、PR 评审/合并/编辑或自定义 REST/GraphQL 查询直接调用 `plugin__verdor-github__gh`。
4. **本地优先与安全审批**：Commit 与仓库状态查询优先本地 Git 零网络读取；读操作免打扰直通，写操作统一遵循 Verdor 会话审批或 YOLO 策略。

## 按任务按需读取参考文档

详细参数、子命令清单与场景组合已按主题拆分至 `references/`，仅在当前任务需要查阅对应细节时按需读取（外部引擎可直接读相对路径，或经 `verdor_read_skill(name="verdor-github-help", resourcePath="references/...")` 读取）：

| 当前任务 | 参考文档 | 说明 |
| --- | --- | --- |
| 查询/审阅 PR、Issue、Commit、CI / Actions，或发表评论、行内批注、新建 Issue/PR | [结构化专用工具速查](./references/structured-tools.md) | 11 项只读工具（含 `get_pr_checks` / `get_action_run` 阻塞等待）+ 4 项受审批写工具的参数与自动推导规则 |
| 执行 `gh` 命令（CI `check`、Actions `run`/`workflow`、`release`、`search`、PR 裁决/合并/关闭、`api` REST/GraphQL） | [内置纯 Go `gh` 代理命令参考](./references/gh-proxy.md) | 全部已支持子命令、仓库覆写参数、只读与写操作审批判定边界 |
| 在 Verdor 中高效协同（大 PR 分层审阅、CI 排查、看板与链接卡片联动、多仓消歧、鉴权降级） | [Verdor 协同工作流与最佳实践](./references/verdor-workflows.md) | 贴合 Verdor 虚拟项目、实况看板与审阅抽屉的推荐组合模式 |
