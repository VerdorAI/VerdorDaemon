// Package browser 实现 VerdorDaemon 侧的受控内置浏览器共享 Cookie Store 与精确域名过滤，
// 承接 design/0013、design/0015 与 bugs/0033：
//
//   - 与桌面端原生内置浏览器共享唯一登录态（见 [Manager.BrowserImportCookies]）：
//     Electron 桌面端使用原生 WebContentsView 承担 60/120fps 渲染；仅当用户在设置中显式开启
//     `settings.browser.allow_internal_cookies` 后，桌面端才通过实时快照将 `persist:verdor-preview`
//     Cookie 同步至 `~/.verdor/daemon/plugin-data/verdor-browser/cookies.json`（0700 目录、0600 文件、拒绝符号链接）；
//     当开关关闭时，Daemon 拒收同步写入并立即清空本地持久化 Cookie 与预览鉴权缓存。
//   - 精确域名受控复用（见 [Manager.ExactHostCookies] 与 [FilterExactHostCookies]）：
//     仅在 `allow_internal_cookies` 为 true 时向宿主内生 `WebPreviewService` / `CardImageProxy`
//     返回精确匹配目标主机名、路径匹配、未过期且满足 `Secure`（仅 https）约束的 Cookie，
//     严禁向第三方插件或跨站重定向泄露。
//
// 本包严格遵守 spec/0010 纯 Go（CGO_ENABLED=0）基线，仅依赖 Go 标准库。
package browser
