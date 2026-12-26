<!-- init-deep:synced@34d452a -->

# browser · 知识索引

## 概述

负责 `VerdorDaemon` 侧的内置浏览器双向控制枢纽（`ClientBridgeHub`，`design/0061`）与受控唯一共享 Cookie 存储（`Manager` + `cookieStore`，`design/0013` / `design/0015`）：一方面接管在线 Electron 桌面端的 `AttachBrowserClient` 双向流，支持 AI 发现并免手动交接控制会话已打开的空闲标签、执行语义与调试指令并在开关关闭时即时撤销；另一方面仅在用户显式开启 `allow_internal_cookies` 时持久化同步并按精确域名向内部链接预览提供 Cookie。

## 目录结构

```text
internal/browser/
├── doc.go                  # 包级契约：受控 Cookie 同步开关、精确域名复用与纯 Go 基线
├── bridge_hub.go           # ClientBridgeHub（实现 contracts.BrowserBackend）：单写协程双向流、标签租约、空闲标签发现与热撤销
├── manager.go              # Manager：BrowserImportCookies、ExactHostCookies、FilterExactHostCookies 与开关联动清空
├── cookie_store.go         # cookieStore：~/.verdor/daemon/plugin-data/verdor-browser/cookies.json（0700/0600 拒符号链接）
└── *_test.go               # 双向控制桥、高代次无损交接、指令取消与 Cookie 精确过滤测试
```

## 导航指南

| 任务 | 位置 | 说明 |
| --- | --- | --- |
| 修改桌面端双向浏览器流接入或无损交接 | `bridge_hub.go` | `AttachStream`、高代次 `connectionGeneration` 交接与 `openTabs` 空闲标签表 |
| 调整浏览器动作路由、租约暂停/待命或全量撤销 | `bridge_hub.go` | `ExecuteCommand`、`UpdateTabControl`、`StandbySession`、`ReleaseSession`、`RevokeAll` |
| 调整设置开关变更后的即时撤权钩子 | `bridge_hub.go` / `manager.go` | `OnBrowserSettingsChanged` 关闭即中止在途指令并清空持久化 Cookie |
| 调整 Cookie 导入校验或精确域名/路径/`Secure` 过滤 | `manager.go` / `cookie_store.go` | `BrowserImportCookies`、`ExactHostCookies`、`FilterExactHostCookies` |

## 约定

- **单写协程与精确路由**：`ClientBridgeHub` 每条双向 gRPC 流独占单一写协程与 64 槽有界发送队列；针对已有 `tab_id` 的动作严格按 `(clientID, connectionGeneration, sessionID, tabID, controlEpoch)` 精确路由，绝不跨端回落；
- **开关关闭即 Fail-Fast**：`settings.browser.browser_use_enabled` 关闭、调用方 `ctx` 取消或客户端断线时立即中止在途命令并下发 `CancelBrowserCommand` / 撤销受控租约；
- **受控 Cookie 边界**：仅在 `settings.browser.allow_internal_cookies == true` 时才接收桌面端 `persist:verdor-preview` Cookie 同步并向内部链接预览返回精确主机匹配的未过期 Cookie（`Secure` Cookie 仅放行 `https`），关闭开关时立即清空本地 `cookies.json` 与预览鉴权缓存；
- **零泄露与文件权限**：`cookies.json` 强制 `0700` 目录、`0600` 文件并拒绝符号链接，严禁向第三方插件或跨站重定向泄露 Cookie。

## 反模式

- 多协程并发调用同一条 `AttachBrowserClient` gRPC Stream 的 `Send`；
- 将 `ExactHostCookies` 暴露给第三方插件或放宽为父域通配匹配（破坏 `anon:`/`auth:` 隔离与同域安全边界）；
- 在 `allow_internal_cookies == false` 时仍保留旧 `cookies.json` 文件供预览复用。

## 调试路径

1. **AI 报无在线浏览器或指令超时** → 检查 `ClientBridgeHub.Status` 确认桌面端已连入 `AttachBrowserClient` 且 `browser_use_enabled` 为 `true`（默认单指令超时 30s）；
2. **链接预览未复用登录态** → 核查 `settings.browser.allow_internal_cookies` 是否开启、目标协议是否满足 `Secure` 要求及主机名是否精确一致；
3. **测试验证** → 运行 `go test ./internal/browser/...`。
