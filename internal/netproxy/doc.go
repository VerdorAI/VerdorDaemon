// Package netproxy 为 VerdorDaemon 提供纯 Go 零 CGO 的全链路网络代理中枢、跨平台系统代理探测、
// 本地透明安全代理桥接、受控子进程环境变量收口、双路径 SSRF 防护与连通性探测能力。
//
// 本包依据 design/0089 与 spec/0009、spec/0010 统一收口守护进程本体、插件体系、智能体引擎、
// PTY 终端、外置 MCP、自更新与 VerdorHub 中继连接的网络代理路由与安全边界，严禁新增未登记第三方依赖。
//
// # 核心类型与 API
//
//   - 总控与快照：[Manager]（由 [NewManager] 构造）通过原子指针无锁发布不可变 [ResolvedProxy] 快照，
//     提供 [Manager.Reload]、[Manager.DetectSystemProxy]、[Manager.Subscribe]、[Manager.Transport]、
//     [Manager.HTTPClient]、[Manager.ApplyProcessEnv]、[Manager.Summary] 与 [Manager.Close]；
//   - 作用域与协议配置：[HTTPProfile]（[ProfileApp]、[ProfileHarness]、[ProfileTerminal]）、
//     [EnvScope]（[ScopeApp]、[ScopeHarness]、[ScopeTerminal]）与 [Endpoint]；
//   - 跨平台系统代理探测：[CaptureInitialProxyEnv]、[InitialEnvSnapshot]、[SystemProxyDetector]、
//     [DetectedSystemProxy] 以及跨平台纯函数解析器 [DetectFromInitialEnv]、[ParseScutilProxyOutput]、
//     [ParseWindowsProxyValues]、[ParseGSettingsIgnoreHosts] 与 [ParseKDEProxyConfig]；
//   - 绕过规则与回环锁定：[BypassMatcher]（[NewBypassMatcher]）、[LockedLoopbackEntries]、
//     [ValidateBypassList] 与 [NormalizeBypassEntry]；
//   - 动态热切换与双路径 SSRF 防护：[DynamicTransport]（[NewDynamicTransport]）、
//     [NewSSRFProtectedRoundTripper]、[SSRFTransportOptions]、[ValidatePublicWebURL]、[IsBlockedIP]、
//     [IsFakeIP]、[SanitizeURLError] 及哨兵错误 [ErrSSRFInvalidURL] 等；
//   - 本地安全桥接与子进程环境：[LocalProxyBridge]（[StartLocalProxyBridge]）、[StripProxyEnv]、
//     [FinalizeChildEnv] 以及带 SSRF 校验的连通性探测入口 [Probe]（默认探测 [DefaultProbeTargetURL]）。
//
// # 典型用法
//
// 进程入口捕获初始代理环境变量，构建总控中枢并为内部组件与子进程获取代理能力：
//
//	netproxy.CaptureInitialProxyEnv()
//	mgr := netproxy.NewManager(ctx, settings.NetworkProxy, auth.Proxy)
//	defer mgr.Close()
//
//	httpClient := mgr.HTTPClient(netproxy.ProfileApp, 0)
//	childEnv := mgr.ApplyProcessEnv(os.Environ(), netproxy.ScopeHarness)
//	_, _ = httpClient, childEnv
//
// # 安全防线与并发边界
//
//   - 回环永久直连：[LockedLoopbackEntries]（`localhost`、`127.0.0.1`、`::1`、`[::1]`）永远处于绕过集合，
//     [FinalizeChildEnv] 会在高优先级自定义环境叠加后统一对齐大小写配对键、合并 Windows 单键并强行并集补回回环 `NO_PROXY`；
//   - 凭据隔离与按需桥接：代理密码强绑定 `(protocol, host, port)` 端点键且仅驻留内存；遇到带认证代理或纯 SOCKS5 上游时，
//     [LocalProxyBridge] 仅监听 `127.0.0.1:0`，使用一次性随机令牌 `vprx:<32hex>` 执行逐请求常量时间鉴权、
//     剥离 `Proxy-*` 逐跳头并硬拦截指向自身监听端口的回环/DNS 自环递归拨号（返回 403）；
//   - 双路径 SSRF 防护：[NewSSRFProtectedRoundTripper] 在直连路径通过 `safeDialContext` 锁定公网安全 IP（兼容 TUN Fake-IP 并防同族混杂投毒），
//     在代理路径先校验公网域名并执行默认 1.5s 本地 DNS 防 Split-Horizon 预检，再使用干净拨号器连接代理服务器本身，绝不误杀本机/内网代理；
//   - 并发与零泄漏：[Manager] 使用弱指针集合追踪已派生 [*http.Transport] 并在热重载时关闭旧空闲连接，
//     [Manager.Snapshot] 无锁可读，所有导出方法均支持多 goroutine 并发安全调用。
package netproxy
