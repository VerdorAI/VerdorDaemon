<!-- init-deep:synced@34d452a -->

# transport · 知识索引

## 概述

实现 `VerdorDaemon` 的多监听器与远程接入传输层：跨平台本机端点监听与拨号（Unix `< 100` 字节原子 UDS 接管 / Windows `go-winio` Named Pipe + 当前用户 SDDL）、操作系统内核级本机对端凭据与图形会话校验（C3，守护仅限本机的 `ComputerService`）、带握手前公网源 IP 拦截（`OriginFilterListener`）与结构化 `vpair_`/`vdir_` 鉴权的强制 TLS 1.3 直连 TCP、无状态直连网卡端点探测（LAN/Tailscale/Custom）、请求来源标记（`RequestOrigin`）、全局 Panic 恢复与双语错误详情拦截器（`rpcerr`）、面向 `VerdorHub` 的 Noise NK/yamux 零知识中继与纯标准库 Connect HTTP/1.1 JSON 桥接，以及与 `verdor.core.v1` 物理隔离的独立通用 Webhook HTTP 监听控制器。

## 目录结构

```text
internal/transport/
├── doc.go                        # 包级契约：UDS 原子接管、TLS 1.3、Hub 中继与双协议嗅探
├── server.go                     # Services（13 项公共 verdor.core.v1 服务）、RegisterAllServices、Recovery 拦截器与 UDS/DirectTLS 插件构造
├── origin.go                     # RequestOrigin（local_uds / direct_tls / hub_relay）拦截器与上下文传递
├── local.go / local_unix.go / local_windows.go
│                                 # 跨平台本机监听/拨号抽象（Unix 原子 UDS / Windows Named Pipe + 当前用户 SDDL）与 NewLocalGRPCClient
├── local_peer_creds.go / local_peer_creds_{darwin,linux,windows,other}.go
│                                 # C3 本机内核 PID/UID 与图形登录会话/锁屏校验（纯 Go，适配 macOS/Linux systemd-logind/Windows）
├── uds.go / uds_unix.go          # Unix 原子 UDS 接管（<100 字节）、500ms 死套接字探活与设备号/inode 归属校验
├── direct_tls.go                 # ListenDirectTLSWithFilter、OriginFilterListener（握手前公网拦截）、DirectAuthValidator（vpair_/vdir_/静态令牌）与 ClientTLSConfigWithPin
├── endpoints.go                  # DiscoverDirectEndpoints：无状态网卡分类（lan / tailscale / custom，最多 8 条）
├── hub_connector.go              # HubConnector（/bridge/v1/relay/daemon/control 外拨 WSS、endpoints_updated 推送、指数退避与 401/403 永久止连）
├── noise_conn.go                 # NoiseNKResponderConn（Noise_NK_25519_ChaChaPoly_SHA256、64 KiB 帧与半开写死锁兜底）
├── hub_listener.go               # HubVirtualListener（yamux.Server 保活写超时对齐 + 首字节嗅探分流 HTTP/2 gRPC 与 HTTP/1.1）
├── hub_connect_bridge.go         # ConnectHTTP1Handler（纯标准库 Connect v1 JSON Unary/Envelope/NDJSON 桥接 + ErrorInfo/LocalizedMessage 详情序列化）
├── webhook_server.go             # WebhookServerController：独立于 verdor.core.v1 控制面的通用 Webhook HTTP 监听热重绑控制器
└── *_test.go                     # UDS/Named Pipe、内核对端凭据、Direct TLS 源过滤、Noise/Yamux 稳定性、Connect 错误详情与 Webhook 测试
```

## 导航指南

| 任务 | 位置 | 说明 |
| --- | --- | --- |
| 增减暴露的 `verdor.core.v1` gRPC 服务 | `server.go` + `hub_connect_bridge.go` | `Services` 涵盖 13 项公共服务；`ComputerService` 仅挂 `UDSPluginConfig.LocalComputer` |
| 调整本机 UDS / Windows Named Pipe 监听或拨号 | `local*.go` / `uds*.go` | Unix 500ms 探活后 `0600` + `os.Rename`；Windows `\\.\pipe\verdor-...` + 当前用户 SID SDDL |
| 调整本机内核对端身份与图形会话校验（C3） | `local_peer_creds*.go` | 800ms 超时核验 PID/UID/图形会话/锁屏状态，不信任客户端自报头 |
| 修改 Direct TLS 源过滤、证书钉扎或 `vpair_`/`vdir_` 鉴权 | `direct_tls.go` | `OriginFilterListener` 握手前拦截公网 IP；`DirectAuthValidator` 支持 `vpair_` CAS 核销与 `vdir_` 哈希校验 |
| 调整无状态网卡直连端点探测分类 | `endpoints.go` | `lan`（RFC1918/ULA）→ `tailscale`（100.64/10 + TUN/P2P 特征防 CGNAT 误判）→ `custom` |
| 调整 VerdorHub 控制面、Noise 帧或 Yamux 保活 | `hub_connector.go` / `noise_conn.go` / `hub_listener.go` | 首字节匹配 HTTP/2 Preface 与 `POST `，受 `sniffSem` 与 10s `SniffTimeout` 约束 |
| 调整浏览器 Connect JSON 桥接或结构化错误序列化 | `hub_connect_bridge.go` | 纯标准库 `net/http` + `protojson`，支持 `application/json`、`application/connect+json` 与 `x-ndjson` |
| 调整独立自动化 Webhook HTTP 监听器 | `webhook_server.go` | 默认关闭、`127.0.0.1:0` 回环默认绑定、零控制面服务暴露 |

## 约定

- **UDS 路径硬上限**：`ValidateUnixSocketPath` 要求目标路径及其同目录临时接管路径（`.p<8hex>.s`）严格 `< 100` UTF-8 字节，超限直接报错，绝不截断或回退至 `/tmp`；
- **`ComputerService` 本机物理隔离**：严禁将 `ComputerService` 加入 `Services` 或 `RegisterAllServices`，仅允许经 `UDSPluginConfig.LocalComputer` 暴露在带 `LocalPeerCredentials` 的本机监听器；
- **Direct TLS 握手前守卫**：强制最低 TLS 1.3 + `"h2"` ALPN，且默认（`allow_public_wan=false`）在 TLS 握手前经 `OriginFilterListener` 关闭非私网/非 Tailscale/非回环连接；所有非 UDS 通道必须注入真实 `RequestOrigin`；
- **无阻塞中继与纯标准库 Connect**：`HubConnector` 后台异步拨号绝不阻塞 UDS 启动；收到 HTTP `401`/`403` 或 `revoke_notice` 永久进入 `HubStateRevoked` 止连态；`ConnectHTTP1Handler` 严禁引入外部 Connect 运行时依赖；
- **无状态网卡探测**：`endpoints.go` 保持零副作用纯函数分类，15s 轮询与 `NoticeBus`/Hub 广播归口 `internal/app/direct_tls_ctrl.go`。

## 反模式

- 把 `ComputerService` 注册进 `RegisterAllServices` 使其经 Direct TLS 或 Hub Relay 可达；
- 在 `AtomicUnixListener.Close` 时不校验设备号/inode 盲目删除套接字文件（会误删继任实例端点）；
- 在 `DirectTLS` 或 `HubRelay` 路径遗漏 `Origin*Interceptor` / `rpcerr.*ServerInterceptor` / `Recovery*Interceptor`；
- 将 Webhook 路由混挂到 `ConnectHTTP1Handler` 或 gRPC 监听端口。

## 调试路径

1. **UDS 接管报 `ErrLiveSocketExists` 或 `ErrSocketPathTooLong`** → 核查路径 UTF-8 字节长度（须 `< 100`）与宿主机存活实例；
2. **Direct TLS 被握手前断开或报鉴权失败** → 检查源 IP 是否为私网/Tailscale（或 `allow_public_wan`）、`vpair_`/`vdir_` 令牌状态及叶证书 SHA-256 指纹；
3. **VerdorHub 隧道抖动或显示 `revoked`** → 检查 `noise_conn.go` 写超时、`hub_listener.go` Yamux 保活参数及 `auth.relay` 令牌；
4. **测试验证** → 运行 `go test ./internal/transport/...`。
