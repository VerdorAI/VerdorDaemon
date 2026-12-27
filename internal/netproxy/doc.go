// Package netproxy 为 VerdorDaemon 提供纯 Go 零 CGO 的全链路网络代理中枢（design/0089）。
//
// 核心能力分组：
//   - 跨平台系统代理自动探测（启动初始环境变量快照 + macOS scutil / Windows Registry / Linux gsettings & KDE）；
//   - 回环永久锁定的绕过匹配器（BypassMatcher）与跨语言 NO_PROXY 归一化；
//   - 动态热切换 HTTP/HTTPS/SOCKS5 传输层与双路径 SSRF 防护 RoundTripper（preview 与 host.http@v1 共用）；
//   - 按需 127.0.0.1:0 本地安全代理桥接器（LocalProxyBridge）：认证密码零暴露隔离、SOCKS5→HTTP 透明翻译、
//     逐请求 Keep-Alive 鉴权剥头与自回环递归拨号 DoS 阻断；
//   - 受控子进程环境变量生成（ApplyProcessEnv + FinalizeChildEnv）与连通性探测（Probe）。
package netproxy
