<!-- init-deep:synced@34d452a -->

# skills · 知识索引

## 概述

实现 `VerdorDaemon` 的四级动态 Skill 汇聚发现与会话级启停管理（实现 `contracts.SkillRegistry`），提供「通道 A」虚拟项目投影软链/NTFS Junction 投射（零污染真实仓库）、「通道 B」回合级增量索引差集声明（最多 32 条极简摘要，禁塞正文）以及基于 `os.OpenRoot` 的 `256 KiB` 防逃逸安全只读读取。

## 目录结构

```text
internal/skills/
├── doc.go                  # 包级契约：四级覆盖优先级、双通道动态注入与 os.OpenRoot 读取红线
├── registry.go             # Registry / NewRegistry：发现缓存、projectEpoch 防回填、会话启停与双通道实现
├── parser.go               # SKILL.md YAML Frontmatter 解析与名称/描述校验
├── types.go                # Options、MountSource、PluginSkillSource、ValidateSkillName 与 FormatSkillDeltaNotice
├── link_unix.go            # Unix 投影软链创建与 os.Lstat 单层安全摘除
├── link_windows.go / link_reparse.go
│                           # Windows 免提权 NTFS Directory Junction 与「先探后摘」安全替换
└── *_test.go               # 四级优先级、Frontmatter 兼容、跨平台投影与安全回归测试
```

## 导航指南

| 任务 | 位置 | 说明 |
| --- | --- | --- |
| 调整四级发现顺序、缓存失效或 `ReadSkill` 边界 | `registry.go` | 会话覆盖 > 虚拟项目活跃挂载仓 > 全局 `~/.verdor/daemon/skills/` > 已启用插件 |
| 修改 `SKILL.md` Frontmatter 解析兼容规则 | `parser.go` | 解析 `name` / `description` 字段并拒绝非法名称 |
| 修改通道 B 增量差集提示文案或条数上限 | `types.go` | `FormatSkillDeltaNotice`（最多 32 条索引声明） |
| 修改 Unix/Windows 通道 A 软链/Junction 投射 | `link_unix.go` / `link_windows.go` / `link_reparse.go` | 仅投射至 `<projectionDir>/.agents/skills/<name>`，绝不写入用户真实仓库 |

## 约定

- **四级覆盖优先级（高 → 低）**：会话显式白/黑名单 > 虚拟项目 `status == "active"` 挂载仓（`.verdor/skills/` 与 `.agents/skills/`）> `<daemonDir>/skills/` > 已启用插件自带 `skills/`；
- **通道 A 零仓库污染与单层摘除**：仅向虚拟项目投影目录投射单层软链或免提权 NTFS Junction，投射前校验祖先目录非符号链接；清理前须经 `os.Lstat` / `FILE_ATTRIBUTE_REPARSE_POINT` 核验且 Windows 替换遵循「先探后摘」，绝不追随删除源目录；
- **通道 B 极简索引**：`ConsumeSessionDelta` + `FormatSkillDeltaNotice` 仅下发增删摘要列表（≤ 32 条），严禁把 `SKILL.md` 全文注入每轮提示词；
- **安全只读读取**：`ReadSkill` 仅放行当前会话已启用项，经 `os.OpenRoot(skillDir)` 仅允许读取 `SKILL.md` 或 `references/` 下文件，单次硬限 `256 KiB`，阻断 `..` 与内部软链逃逸；
- **零反向依赖**：不直接依赖 `internal/project` 或 `internal/plugin`，经 `MountProvider` 与 `PluginSkillDirProvider` 接口注入。

## 反模式

- 将 `.agents/skills/` 软链直接写进用户的真实 Git 仓库工作树；
- 未经 `os.Lstat` 或 Reparse Point 校验直接 `os.RemoveAll` 投影技能目录（会误删源 Skill 文件）；
- 绕过 `os.OpenRoot` 按字符串拼接路径读取 `references/` 文件。

## 调试路径

1. **新放进目录的 `SKILL.md` 未被发现** → 检查 Frontmatter 合法性、目录深度及所在挂载是否处于 `status == "active"`；
2. **`ReadSkill` 报拒绝访问或找不到** → 确认该 Skill 在当前会话中已启用、未超 `256 KiB` 且目标路径不含逃逸软链；
3. **测试验证** → 运行 `go test ./internal/skills/...`。
