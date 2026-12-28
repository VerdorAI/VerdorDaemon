// Package browser 实现 VerdorDaemon 侧的 Browser Use 双向客户端控制枢纽与受控内置浏览器共享 Cookie Store。
//
// 本包承接 design/0013、design/0015、design/0061、design/0085 与 design/0090，
// 并严格遵守 spec/0010 纯 Go（CGO_ENABLED=0）基线，对外提供两条解耦的浏览器能力管线：
//
// # Browser Use 双向控制枢纽（ClientBridgeHub）
//
// [ClientBridgeHub]（由 [NewClientBridgeHub] 与 [BridgeHubOptions] 构造）实现 [contracts.BrowserBackend]，
// 负责管理在线 Electron 桌面端挂载的双向控制流，为 `internal/mcpbridge` 中的 21 项 Browser Use 工具
// （含类人交互 `hover` / `drag` / `select` / `upload_file` / `handle_dialog`、平滑滚动、
// 白名单 CDP 调试与 `verdor_browser_temporary_release` 人工临时释放协作，design/0061 & design/0090）提供统一后端：
//
//   - 单写协程与精确路由：每条客户端双向流由独立单写协程与 64 槽有界发送队列驱动，
//     针对已有 `tab_id` 的动作严格按 `(clientID, connectionGeneration, sessionID, tabID, controlEpoch)`
//     精确路由，绝不跨端或跨会话回落；
//   - 空闲标签自动发现与受控绑定：除已受控/暂停态的 `tabs` 外，同时索引桌面端已打开的 `openTabs`，
//     允许 AI 在合规授权下免手动交接直接选用会话已打开标签；
//   - 临时释放人机协作（design/0090）：支持在受控执行期间按 `reason` 临时交还控制权给用户，
//     用户完成操作后通过 [BridgeHubOptions.OnTemporaryReleaseCompleted] 回调通知上层无缝续跑；
//   - 热切流无损交接（design/0085）：同客户端以更高 `connectionGeneration` 建链且上报标签快照时，
//     原子迁移 `tabs` / `openTabs` 并在替换句柄后再关闭旧流，杜绝切链瞬间误报 `TAB_NOT_FOUND` 或断连。
//
// # 受控共享 Cookie Store（Manager）
//
// [Manager]（由 [NewManager] 与 [ManagerOptions] 构造）管理与桌面端原生 WebContentsView 共享的只读登录态：
//
//   - 显式授权同步（见 [Manager.BrowserImportCookies]）：仅当用户开启 `settings.browser.allow_internal_cookies`
//     时才接收 `persist:verdor-preview` Cookie 快照并落盘至
//     `~/.verdor/daemon/plugin-data/verdor-browser/cookies.json`（`0700` 目录、`0600` 文件、拒绝符号链接）；
//     开关关闭时拒收写入并立即清空本地持久化 Cookie 与预览鉴权缓存；
//   - 精确域名受控复用（见 [Manager.ExactHostCookies] 与 [FilterExactHostCookies]）：
//     仅向宿主内生 `WebPreviewService` / `CardImageProxy` 返回精确匹配目标主机名、路径匹配、
//     未过期且满足 `Secure`（仅 https）约束的 [CookieRecord]，严禁向第三方插件或跨站重定向泄露。
//
// # 并发与依赖边界
//
// [ClientBridgeHub] 与 [Manager] 的全部导出方法均并发安全，当全局开关关闭、调用方 ctx 取消或客户端断连时
// 立即 fail-fast 并下发取消帧。本包仅通过 [BridgeHubOptions] 窄回调与上层解耦，绝不反向导入 `internal/daemon`。
package browser
