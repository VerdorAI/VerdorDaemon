// Package browser 实现 VerdorDaemon 统一托管的官方内置浏览器运行时（verdor-browser），
// 承接 design/0014 §6、design/0013、design/0015 与 bugs/0033：
//
//   - 四级浏览器内核自动探测瀑布流（见 [ProbeRuntime]）：
//     1. 用户显式配置的 settings.browser.executable_path；
//     2. 跨平台本机已安装 Chromium 系浏览器（Windows Edge/Chrome/Chromium/Brave、
//        macOS Chrome/Edge/Chromium/Brave/Arc/Vivaldi、Linux Chrome/Chromium/Edge/Brave），
//        采用借壳隔离启动（独立 --user-data-dir 与 --headless=new），与个人日常浏览器零文件锁冲突；
//     3. Daemon 托管私有轻量内核缓存目录 ~/.verdor/daemon/browsers/<platform-arch>/（0700、防软链、SHA-256 校验）；
//     4. 零后台静默下载：前三级均未命中时诚实返回 missing 状态，仅在用户主动触发
//        [Manager.InstallManagedBrowserRuntime] 后流式拉取并校验官方精简无头内核。
//   - 唯一 Cookie Store 与受控内部复用（见 [Manager.ExactHostCookies]）：
//     全端（Desktop / Web / Mobile / CLI）与 Daemon 内置服务共享唯一一份受控浏览器实例与 Cookie，
//     仅在 settings.browser.allow_internal_cookies 显式开启时向宿主内部预览服务返回精确匹配目标主机名、
//     未过期且满足 Secure（仅 https）约束的 Cookie，严禁向第三方插件或跨站重定向泄露。
//
// 本包严格遵守 spec/0010 纯 Go（CGO_ENABLED=0）基线，仅依赖 Go 标准库与已锁定模块
// github.com/coder/websocket 与 github.com/google/uuid。
package browser
