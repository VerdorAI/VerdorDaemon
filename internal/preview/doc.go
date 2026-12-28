// Package preview 实现具备四重 SSRF 防护的链接预览解析、HTML 元数据提取、
// 图片安全代理、内置实体卡片渲染与链接卡片安全清洗服务。
//
// 本包依据 spec/0005、spec/0010、design/0014、design/0015、design/0078、design/0089 与 incidents/0019，
// 向上通过 [GRPCHandler] 向传输层提供 [corev1.PluginServiceServer] 的 PreviewLink 端点
// （亦可由 internal/daemon 组合复用），并允许通过 [PluginLinkCardResolver] 接口在命中声明式规则时
// 优先委托插件运行时解析外部平台链接卡片（如内置 `verdor-github` 插件承接 GitHub PR/Issue）。
//
// # 核心组件与解析顺序
//
//   - [Service]：统一链接预览编排入口（由 [NewService] 与 [ServiceOption] 构造），
//     在 [Service.PreviewLink] 中严格按以下优先级顺序解析目标 URL：
//     1. 已注册的 [PluginLinkCardResolver]（单次调用强制 3 秒超时上限）；
//     2. [BuiltinProvider]（内置幽篁内部协议实体：`verdor://session/<id>` 与 `verdor://artifact/<id>`；
//     外部 GitHub 链接硬编码已按 design/0078 剥离并交由内置插件按需承接）；
//     3. [WebPreviewService]（公开网页 OpenGraph / Twitter Card 抓取与图片代理，支持通过
//     [InternalCookieProvider] 按精确域名受控复用内置浏览器 Cookie）。
//   - [BuiltinProvider]：由 [NewBuiltinProvider] 构造，解析内部协议引用并支持可选 [BuiltinEnricher] 扩展签名。
//   - [WebPreviewService]：由 [NewWebPreviewService] 与 [WebPreviewOption] 构造，
//     在固定并发槽位（默认 4）和超时预算内抓取网页 HTML 头部并缓存结果。
//   - [CardImageProxy]：由 [NewCardImageProxy] 与 [ImageProxyOption] 构造，
//     在同等 SSRF 约束下抓取外部图片或站点图标并编码为安全的 base64 data URL。
//   - [GRPCHandler]：由 [NewGRPCHandler] 构造，适配 [*Service] 至 gRPC PreviewLink 接口。
//
// # 典型用法
//
// 初始化带插件扩展点（或纯内置+网页解析）的预览服务并解析链接：
//
//	svc := preview.NewService(preview.WithPluginResolver(pluginBroker))
//	resp, err := svc.PreviewLink(ctx, &corev1.PreviewLinkRequest{
//		Url: "https://example.com/article",
//	})
//	if err != nil {
//		return err
//	}
//	if resp.GetOk() {
//		card := resp.GetCard()
//		_ = card.GetTitle()
//	}
//
// # 四重 SSRF 防护、代理适配与重定向边界
//
// 所有公网网页与图片抓取默认零豁免启用以下四重 SSRF 防护（见 [ValidatePreviewableWebURL]、
// [IsPreviewableWebURL] 与 [IsBlockedIP]）：
//
//   - 协议与长度：URL 长度不得超过 [MaxPreviewURLLength]（2048），禁止控制字符，
//     且仅允许 http 与 https（[ErrURLTooLong]、[ErrUnsupportedScheme]）；
//   - 禁止凭据注入：拒绝携带用户名或密码的 URL（[ErrUserinfoNotAllowed]）；
//   - 默认端口锁死：仅允许省略端口、http:80 或 https:443（[ErrPortNotAllowed]）；
//   - 公网域名约束：拒绝所有 IPv4/IPv6 字面量（[ErrIPLiteralNotAllowed]）、
//     localhost 与本地保留域名标签（.local、.internal、.lan 等）及非 ICANN 公共后缀域名
//     （[ErrNonICANNHost]）。
//
// 在传输与拨号阶段，依据 design/0089 支持注入可选的 `*netproxy.Manager`（ProfileApp）走统一代理路由
// 并兼容双栈 Fake-IP 场景下的双路径 SSRF 校验；未注入代理时禁用环境变量代理（Proxy: nil），
// 并在实际建立 TCP 连接前重新解析 DNS：只要任一解析结果落入私有、回环、链路本地、
// CGNAT、文档/测试网段或 IPv4 映射 IPv6 地址，即拒绝整次请求（[ErrBlockedIP]），
// 从而阻断混合 DNS 记录重绑定攻击。重定向次数受限（网页最多 3 跳、图片最多 2 跳，
// 超限返回 [ErrTooManyRedirects]），每跳均重新执行 URL 校验并剔除 Authorization 与 Cookie 请求头。
//
// # HTML 解析、图片代理与内存收敛契约
//
// [WebPreviewService] 限制原始响应读取上限为 256 KiB、解压后 HTML 上限为 512 KiB，
// 支持 identity、gzip 与 deflate（zlib/raw flate）解压，并由 [TruncateToHead] 与
// [ParseHTMLHead] 仅解析 `</head>` 之前（遇到 `<body>` 即停止）的元数据。
// [IsJunkPageTitle] 过滤反爬虫、人机验证或 HTTP 错误占位标题；
// 命中缓存采用去除了 URL fragment 的规范键，按 incidents/0019 收敛为容量 96 的 TTL-LRU
// （匿名成功缓存 30 分钟、携带内置浏览器 Cookie 的成功结果缓存 5 分钟、失败结果缓存 5 分钟，
// 调用方主动取消 ctx 时不写入失败缓存），写入新条目时顺带扫描并清理队尾最多 8 个过期项。
//
// [CardImageProxy.Fetch] 按 15 分钟 TTL、收敛后的容量 64（incidents/0019）LRU 缓存有效图片；
// 仅依据二进制魔数识别 PNG、JPEG 与 WebP（VP8/VP8L/VP8X），忽略不可信的 Content-Type，
// 拒绝大于 512 KiB（[ErrImageTooLarge]）、非支持格式如 SVG/GIF（[ErrUnsupportedImageType]）
// 或宽高超出 4096 像素（[ErrInvalidImageBounds]）的负载。
//
// [SanitizeResponse] 与 [SanitizeLinkCard] 对所有来源返回的卡片执行统一约束：
// 规范化合法模板与徽章色调、按 UTF-8 rune 安全截断文本字段、将徽章和属性字段各限制为最多 4 项、
// 仅保留安全的 PNG/JPEG/WebP base64 图片 data URL，并在缺失媒体图片时将媒体模板降级为 SUMMARY。
//
// # 测试替身、并发与使用边界
//
// [WithAllowPrivateForTest]、[WithHTTPClientForTest]、[WithImageAllowPrivateForTest] 与
// [WithImageHTTPClientForTest] 仅用于隔离单元测试中的本地 httptest 服务，严禁在生产装配中启用。
//
// [Service]、[WebPreviewService]、[CardImageProxy]、[BuiltinProvider] 与 [GRPCHandler]
// 均支持多 goroutine 并发安全调用；外部请求严格遵循调用方 ctx 取消控制。
// [Service.PreviewLink] 将业务级预览失败封装在 PreviewLinkResponse（Ok=false）中返回，
// 不向上返回错误；仅当 [GRPCHandler] 未绑定底层服务时返回 [codes.Unavailable]。
package preview
