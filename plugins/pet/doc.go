// Package pet 实现 VerdorDaemon 随单二进制内置交付的官方标杆伴生插件 `verdor-pet`（spec/0005、design/0088、design/0091）。
//
// 本包严守与第三方开放插件完全一致的零特权公开契约边界（仅依赖
// [github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk]、`gen/verdor/plugin/v1` 与 Go 标准库，
// 零 `internal/*` 与零 `os/exec` 导入），出厂遵循 design/0088 设为 `beta` 且默认关闭，
// 用于端到端验证对称开放双能力 `ui.window@v1` 与 `host.window@v1` 的跨四端闭环：
//   - 双形态独立窗口协同：`mascot`（`overlay` 无边框全透明像素级穿透悬浮挂件，含内置 Codex v2 1536×2288 透明图集）
//     与 `wardrobe`（`panel` 独立可拖拽可缩放装扮与动作调试新界面面板）；
//   - 多会话五态优先级归约：订阅 `host.events@v1`（`events:session`、`events:turn`、`events:approval`、`events:subsession`），
//     在插件内部按 `waiting > failed > review > running > idle` 与 TTL（24h / 1h / 7d）归约状态并同步 `PluginWindowSummary`；
//   - 私有外观空间隔离：通过 `host.storage@v1`（`storage:own`）分块持久化用户导入的自定义 Codex v1/v2 图集与偏好设置，
//     严守跨插件隔离边界且绝不污染幽篁主设置中心；
//   - 全端原生回退：`mascot`、`mascot-popover` 与 `wardrobe` 均提供基于通用 `sprite_sheet` 原语与
//     `$host.activityState` 的纯声明式 `ViewDocument`，支持移动端零 WebView 原生运行与后台实况胶囊同步。
package pet
