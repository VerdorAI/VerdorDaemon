<!-- init-deep:synced@34d452a -->

# preview · 知识索引

## 概述

实现具备零豁免四重 SSRF 防护与 DNS 重绑定阻断的链接预览服务，按「插件优先（3 秒上限）→ 内置高价值实体（`verdor://` 与 GitHub PR/Issue）→ 公开网页 OpenGraph/Twitter Card 抓取」顺序解析链接卡片，同时提供基于二进制魔数校验的图片安全代理 `CardImageProxy`、受控同域 Cookie 复用与 `anon:`/`auth:` 缓存隔离、卡片清洗器及 gRPC 适配器。

## 目录结构

```text
internal/preview/
├── doc.go                  # 包级契约：三段解析优先级、四重 SSRF 防护与图片/卡片硬约束
├── service.go / service_fetch.go
│                           # Service、WebPreviewService（4 并发槽、256 KiB 原始 / 512 KiB 解压上限、30m/5m 缓存）与 opt-in 同域 Cookie 复用
├── builtin_provider.go     # BuiltinProvider：verdor://session|artifact 与 GitHub PR/Issue 卡片（2s 富化 + 离线降级）
├── ssrf.go                 # ValidatePreviewableWebURL / IsPreviewableWebURL / IsBlockedIP 四重校验与拨号前 DNS 重查
├── og_parser.go            # TruncateToHead / ParseHTMLHead / IsJunkPageTitle（仅解析 </head> 前元数据并过滤反爬标题）
├── image_proxy.go          # CardImageProxy：魔数校验 PNG/JPEG/WebP（<=512 KiB、<=4096px、128 项 15m LRU）转 data URL
├── lru.go                  # 并发安全有界 TTL LRU 缓存实现
├── grpc_handler.go         # GRPCHandler：适配 Service 至 PluginService.PreviewLink
└── *_test.go               # SSRF 拦截、OG/图片代理、Cookie 隔离复用与服务优先级测试
```

## 导航指南

| 任务 | 位置 | 说明 |
| --- | --- | --- |
| 调整三段链接解析顺序或卡片清洗规则 | `service.go` | `Service.PreviewLink`、`SanitizeResponse`、`SanitizeLinkCard` |
| 修改网页抓取并发、解压预算或 Cookie 隔离缓存 | `service_fetch.go` | `anon:` / `auth:` 缓存键隔离，取消 `ctx` 不写失败缓存 |
| 修改四重 SSRF 规则、保留后缀或拨号 DNS 重查 | `ssrf.go` | `MaxPreviewURLLength`（2048）、禁 IP 字面量/非 80&443 端口/非 ICANN 后缀 |
| 调整 `<head>` 元数据提取或反爬占位标题过滤 | `og_parser.go` | 支持 identity/gzip/deflate，遇 `<body>` 即停 |
| 修改卡片图片代理体积、尺寸或魔数限制 | `image_proxy.go` | 拒绝 SVG/GIF、超过 512 KiB 或宽/高超过 4096px |
| 修改内置 `verdor://` 或 GitHub 降级卡片 | `builtin_provider.go` | `NewBuiltinProvider` 与可选 `BuiltinEnricher` |

## 约定

- **四重 SSRF 防护零豁免**：仅允许 `http`/`https`、长度 ≤ 2048 字节、无 userinfo、默认端口（80/443）、非 IP 字面量、非 `.local`/`.internal`/`.lan` 与有效 ICANN 公共后缀域名；禁用环境代理并在每次 TCP 拨号前重查 DNS，任一解析 IP 落入私网/回环/链路本地/CGNAT/文档网段即拒整次请求；
- **重定向与凭据脱敏**：网页最多 3 跳、图片最多 2 跳，每跳重新执行 SSRF 校验并剥离 `Authorization` 与 `Cookie` 请求头；
- **魔数优先于 `Content-Type`**：`CardImageProxy` 严格依据二进制文件头识别 PNG/JPEG/WebP，绝不信任上游 `Content-Type`；
- **不反向依赖 `internal/plugin`**：通过窄接口 `PluginLinkCardResolver` 解耦插件链接卡片解析；
- **测试替身禁用红线**：`WithAllowPrivateForTest`、`WithHTTPClientForTest` 等仅允许在单元测试中使用，生产装配严禁开启。

## 反模式

- 在生产代码中调用 `WithAllowPrivateForTest` 或对特定内网域名开设 SSRF 白名单豁免；
- 信任上游响应的 `Content-Type` 直接放行 SVG 等可执行脚本载体进入图片 data URL；
- 在未隔离 `anon:`/`auth:` 缓存前缀时混用已登录与匿名预览缓存。

## 调试路径

1. **合法外网链接预览返回 `Ok=false`** → 排查 `ssrf.go` 是否因非标准端口、重定向超 3 跳或目标 DNS 含私网记录被阻断；
2. **图片未显示** → 检查 `image_proxy.go` 是否因超出 512 KiB、分辨率超 4096px 或格式为 SVG/GIF 被拒；
3. **测试验证** → 运行 `go test ./internal/preview/...`。
