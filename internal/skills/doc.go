// Package skills 实现 VerdorDaemon 的动态 Skill 汇聚发现、会话级启停开关、
// 跨平台软链/NTFS Junction 投射（通道 A）、Turn 增量索引差集计算（通道 B）
// 以及基于 Go 1.25 `os.OpenRoot` 的安全只读访问。
//
// 本包依据 design/0017 与 design/0028 向上实现 [contracts.SkillRegistry] 契约，
// 并遵守 incidents/0003 与 incidents/0007 的安全回归红线，遵循以下四级覆盖优先级（高 → 低）：
//
//  1. 会话级显式覆盖（白名单 `enabled` / 黑名单 `disabled`，由 [Registry.UpdateSessionSkills] 维护）
//  2. 虚拟项目活跃挂载仓（`status == "active"` 下的 `.verdor/skills/*/SKILL.md` 与 `.agents/skills/*/SKILL.md`；
//     当 `projectID` 为空且提供 `workspaceRoot` 时，扫描该工作区下的同类目录）
//  3. 用户全局 Skill（`<daemonDir>/skills/*/SKILL.md`，即 `~/.verdor/daemon/skills/`）
//  4. 已启用插件自带 Skill（通过 [PluginSkillDirProvider] 注入的插件 `skills/*/SKILL.md`）
//
// # 核心类型与入口
//
//   - [Registry] 与 [NewRegistry]（接收 [Options]）：聚合 [MountProvider] 与 [PluginSkillDirProvider]，
//     暴露 [Registry.Discover]、[Registry.ResolveSessionSkills]、[Registry.UpdateSessionSkills]、
//     [Registry.ProjectSessionSkills]、[Registry.ConsumeSessionDelta]、[Registry.CleanupSessionSkills] 与 [Registry.ReadSkill]；
//   - [MountSource]、[PluginSkillSource]、[ValidateSkillName] 与 [FormatSkillDeltaNotice]：承载挂载与插件技能源、合法名称校验及增量提示词格式化。
//
// # 典型用法
//
// 在守护进程装配期创建注册表，于开局投射会话技能，并在每回合注入增量差集：
//
//	reg := skills.NewRegistry(skills.Options{DaemonDir: paths.DaemonDir})
//	recs, err := reg.ResolveSessionSkills(ctx, sessionID, workspaceRoot, projectID)
//	if err != nil {
//		return err
//	}
//	_ = recs
//	delta, err := reg.ConsumeSessionDelta(ctx, sessionID)
//	if err == nil && delta != nil {
//		_ = skills.FormatSkillDeltaNotice(delta)
//	}
//
// # 双通道动态注入与安全红线
//
//   - 通道 A（开局原生识别）：仅对绑定虚拟项目的会话向 `<projectionDir>/.agents/skills/<name>`
//     投射单层软链（Unix）或免提权 NTFS Directory Junction（Windows），绝不向用户真实仓库写入文件。
//     投射前校验祖先目录非符号链接（incidents/0007）；清理与替换严格经 `os.Lstat` / `FILE_ATTRIBUTE_REPARSE_POINT` 单层摘除，
//     绝不追随删除源 Skill 目录；Windows 降级替换严格采用「先探后摘」（incidents/0003），失败时 100% 保留原有链接；
//   - 通道 B（聊中零重启热插拔）：通过 [Registry.ConsumeSessionDelta] 原子计算自上次下发以来的
//     新增/移除差集，并经 [FormatSkillDeltaNotice] 生成最多 32 条的极简索引声明（严禁塞入 `SKILL.md` 全文）；
//   - 安全读取：[Registry.ReadSkill] 仅放行当前会话已启用的 Skill，并经 Go 1.25 `os.OpenRoot(skillDir)`
//     读取 `SKILL.md` 或 `references/` 下子文件，100% 阻断 `../../` 路径穿越与目录内软链逃逸，单次硬限 `256 KiB`。
//
// # 并发模型
//
// [Registry] 内部以读写锁保护 `projectCache`、`projectEpoch`（防止卸载后旧扫描并发回填）与会话状态映射，
// 并以独立 `projMu` 互斥锁串行化磁盘投影目录软链增删，支持多 goroutine 与多会话并发安全调用。
package skills
