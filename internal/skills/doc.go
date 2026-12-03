// Package skills 实现 VerdorDaemon 的动态 Skill 汇聚发现、会话级启停开关、
// 跨平台软链/NTFS Junction 投射（通道 A）、Turn 增量索引差集计算（通道 B）
// 以及基于 Go 1.25 os.OpenRoot 的安全只读访问。
//
// 本包向上实现 [contracts.SkillRegistry] 契约，遵循以下四级覆盖优先级（高 → 低）：
//
//  1. 会话级显式覆盖（白名单 enabled / 黑名单 disabled，由 UpdateSessionSkills 维护）
//  2. 虚拟项目活跃挂载仓（status == "active" 下的 .verdor/skills/*/SKILL.md 与 .agents/skills/*/SKILL.md；
//     当 projectID 为空且提供 workspaceRoot 时，扫描该工作区下的同类目录）
//  3. 用户全局 Skill（<daemonDir>/skills/*/SKILL.md，即 ~/.verdor/daemon/skills/）
//  4. 已启用插件自带 Skill（通过 PluginSkillDirProvider 注入的插件 skills/*/SKILL.md）
//
// # 双通道动态注入与安全红线
//
//   - 通道 A（开局原生识别）：仅对绑定虚拟项目的会话向 <projectionDir>/.agents/skills/<name>
//     投射单层软链（Unix）或免提权 NTFS Directory Junction（Windows），绝不向用户真实仓库写入文件。
//     清理与替换严格经 os.Lstat / FILE_ATTRIBUTE_REPARSE_POINT 单层摘除，绝不追随删除源 Skill 目录；
//     Windows 降级替换严格采用「先探后摘」，失败时 100% 保留原有链接。
//   - 通道 B（聊中零重启热插拔）：通过 [Registry.ConsumeSessionDelta] 原子计算自上次下发以来的
//     新增/移除差集，并经 [FormatSkillDeltaNotice] 生成 <= 32 条的极简索引声明（严禁塞入 SKILL.md 全文）。
//   - 安全读取：[Registry.ReadSkill] 仅放行当前会话已启用的 Skill，并经 Go 1.25 os.OpenRoot(skillDir)
//     读取 SKILL.md 或 references/ 下子文件，100% 阻断 ../../ 路径穿越与目录内软链逃逸，单次硬限 256 KiB。
package skills
