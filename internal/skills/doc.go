// Package skills 实现 VerdorDaemon 的动态 Skill 多生态汇聚发现、会话级启停开关、
// 跨平台软链/NTFS Junction 投射（通道 A）、Turn 增量索引差集计算（通道 B）
// 以及基于 Go 1.26 `os.OpenRoot` 的安全只读访问。
//
// 本包依据 design/0017、design/0028 与 design/0087 向上实现 [contracts.SkillRegistry]
// 与 [contracts.SkillContentReader] 契约，并遵守 incidents/0003、incidents/0006 与
// incidents/0007 的安全回归红线，按确定性优先级汇聚多来源技能（高 → 低）：
//
//  1. 会话级显式覆盖（白名单 `enabled` / 黑名单 `disabled`，由 [Registry.UpdateSessionSkills] 维护）；
//  2. 虚拟项目活跃挂载仓与单工作区四生态本地目录（`.verdor/skills`、`.agents/skills`、`.claude/skills`、
//     `.codex/skills`）及工作区级插件自带技能（经 [WorkspacePluginSkillDirProvider] 注入）；
//  3. 用户全局技能（`<daemonDir>/skills/*/SKILL.md`）与受控全局外部标准目录自动发现
//     （`~/.agents`、`~/.claude`、`~/.codex` 及通过敏感路径黑名单校验的自定义目录，
//     结合 SQLite v36 `external_discovery_overrides` 只读覆写表与跨生态优先级去重，design/0087）；
//  4. 已启用节点级插件自带 Skill（通过 [PluginSkillDirProvider] 注入的插件 `skills/*/SKILL.md`）。
//
// 在采用原生外部生态透传（passthrough）的外部执行引擎会话中，注册表自动抑制同生态宿主重复发现的外部技能，
// 防止同源 Skill 被双重加载（design/0087）。
//
// # 核心类型与入口
//
//   - [Registry] 与 [NewRegistry]（接收 [Options]）：聚合 [MountProvider]、[PluginSkillDirProvider]
//     与 [WorkspacePluginSkillDirProvider]，支持热注入应用市场设置快照与外部覆写仓储，暴露
//     [Registry.Discover]、[Registry.ResolveSessionSkills]、[Registry.UpdateSessionSkills]、
//     [Registry.ProjectSessionSkills]、[Registry.ConsumeSessionDelta]、[Registry.CleanupSessionSkills]
//     与 [Registry.ReadSkill]；
//   - [MountSource]、[PluginSkillSource]、[ValidateSkillName] 与 [FormatSkillDeltaNotice]：
//     承载挂载与插件技能源、合法名称校验及增量提示词格式化。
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
//     投射前校验祖先目录非符号链接（incidents/0007）；清理与替换严格经 `os.Lstat` /
//     `FILE_ATTRIBUTE_REPARSE_POINT` 单层摘除，绝不追随删除源 Skill 目录；
//     Windows 降级替换严格采用「先探后摘」（incidents/0003），失败时 100% 保留原有链接；
//   - 通道 B（聊中零重启热插拔）：通过 [Registry.ConsumeSessionDelta] 原子计算自上次下发以来的
//     新增/移除差集，并经 [FormatSkillDeltaNotice] 生成最多 32 条的极简索引声明（严禁塞入 `SKILL.md` 全文）；
//   - 安全读取：[Registry.ReadSkill] 仅放行当前会话已启用的 Skill，并经 Go 1.26 `os.OpenRoot(skillDir)`
//     读取 `SKILL.md` 或 `references/` 下子文件，100% 阻断 `../../` 路径穿越与目录内软链逃逸，单次硬限 `256 KiB`。
//
// # 并发模型
//
// [Registry] 内部以读写锁保护 `projectCache`、`projectEpoch`（防止卸载后旧扫描并发回填）、
// `globalEpoch` 与会话状态映射，并以独立 `projMu` 互斥锁串行化磁盘投影目录软链增删，
// 支持多 goroutine 与多会话并发安全调用。
package skills
