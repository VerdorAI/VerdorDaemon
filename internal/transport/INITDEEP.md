<!-- init-deep:synced@03c201b -->

# transport · 知识索引

## 概述

实现 `VerdorDaemon` 的多监听器与远程接入传输层：本机原子 Unix Domain Socket 接管（`ListenAtomicUDS`）、强制 TLS 1.3 直连 TCP（`ListenDirectTLS`）、常量时间 Bearer 鉴权与请求来源标记（`RequestOrigin`），以及面向 `VerdorHub` 零知识中继的外拨控制/数据隧道（`HubConnector`、`NoiseNKResponderConn`、`HubVirtualListener` 首字节双协议嗅探与零新增依赖 `ConnectHTTP1Handler`）。

## 目录结构

```text
internal/transport/
├── doc.go                  # 包级契约：UDS 原子接管、TLS 1.3、Hub 中继与双协议嗅探
├── server.go               # Services 聚合全套 verdor.core.v1 服务与 DefaultServerOptions
├── origin.go               # RequestOrigin（local_uds / direct_tls / hub_relay）拦截器与上下文传递
├── local.go / local_unix.go / local_windows.go # 跨平台本机监听/拨号抽象（Unix 原子 UDS / Windows Named Pipe + 当前用户 SDDL）与 NewLocalGRPCClient
├── uds.go / uds_unix.go    # Unix 原子 UDS 接管（<100 字节）、死套接字探活与设备号/inode 归属识别
├── direct_tls.go           # ListenDirectTLS（强制 TLS 1.3 + h2）、ClientTLSConfigWithPin 与 Bearer 拦截器
├── hub_connector.go        # HubConnector（/bridge/v1/relay/daemon/control 外拨 WSS + 指数退避）与 NewHubRelayPlugin
├── noise_conn.go           # NoiseNKResponderConn（Noise_NK_25519_ChaChaPoly_SHA256 握手与 64 KiB 帧）
├── hub_listener.go         # HubVirtualListener（yamux.Server + 首字节嗅探分流 HTTP/2 gRPC 与 HTTP/1.1）
├── hub_connect_bridge.go   # ConnectHTTP1Handler（纯标准库 Connect v1 JSON Unary / Envelope / NDJSON 桥接）
└── *_test.go               # UDS/TLS 鉴权、Origin 注入、Noise NK 握手与双协议并发桥接测试
```

## 导航指南

| 任务 | 位置 | 说明 |
| --- | --- | --- |
| 增减暴露的 `verdor.core.v1` gRPC 服务 | `server.go` + `hub_connect_bridge.go` | `Services` 需同时覆盖本地 gRPC 与 `ConnectHTTP1Handler` 路由表 |
| 调整本机 UDS / Windows Named Pipe 监听与拨号 | `local*.go` / `uds*.go` | Unix 先 500ms 探活再 `0600` + `os.Rename`；Windows 经 `go-winio` + 当前用户 SID SDDL 监听 `\\.\pipe\verdor-...` |
| 修改 Direct TLS 或 Bearer 校验 | `direct_tls.go` | 强制 TLS 1.3、`h2` ALPN 与 `subtle.ConstantTimeCompare` |
| 调整请求来源权限标记 | `origin.go` | 为远端通道（Direct TLS / Hub Relay）区分 `IsRemoteOrigin` |
| 调整 VerdorHub 控制面外拨与重连 | `hub_connector.go` | 处理 `register_control`/`connect_request`/`revoke_notice` 与 401/403 永久止连 |
| 排查 Noise NK 加密隧道或 yamux 分流 | `noise_conn.go` / `hub_listener.go` | 首字节匹配 24 字节 HTTP/2 Preface 与 HTTP/1.1 `POST ` |
| 调整浏览器 Connect JSON / 流式桥接 | `hub_connect_bridge.go` | 支持 `application/json`、`application/connect+json` 5 字节帧与 `x-ndjson` |

## 约定

- `ValidateUnixSocketPath` 要求目标路径及其同目录临时接管路径（`.p<8hex>.s`）均严格 `< 100` UTF-8 字节（`MaxUnixSocketPathBytes`），超限直接报错，绝不截断或回退至 `/tmp`；
- `DirectTLS` 强制最低 TLS 1.3 并开启 `"h2"` ALPN；所有非 UDS 监听器必须通过 `OriginUnaryInterceptor` / `OriginStreamInterceptor` 或 `ConnectHTTP1Options.Origin` 注入真实 `RequestOrigin`；
- `HubConnector` 为后台异步拨号，绝不阻塞本机 UDS 启动；收到 HTTP `401`/`403` 或 `revoke_notice`（`token_revoked` / `node_removed`）时进入不可恢复 `HubStateRevoked` 止连态；
- `ConnectHTTP1Handler` 严格仅使用 Go 标准库 `net/http` 与 `protojson`，禁止引入外部 Connect 运行时依赖，且支持通过 `HubRelayPluginConfig.DisableHTTP1Connect` 回滚禁用 HTTP/1.1 分支；
- `HubVirtualListener` 首字节嗅探受 `sniffSem` 并发信号量与 10 秒 `SniffTimeout` 约束，防止慢连接耗尽资源。

## 反模式

- 在 `HubConnector` 失败或离线时阻塞本机 UDS `xGrpc` 插件启动；
- 在 `AtomicUnixListener.Close` 时不校验文件设备号/inode 就盲目删除套接字文件（会误删继任守护进程新端点）；
- 在 `DirectTLS` 或 `HubRelay` 路径缺失 `RequestOrigin` 注入（会导致远端更新开关等来源鉴权退化）；
- 在 `NoiseNKResponderConn` 外明文传输未加密 `yamux` 帧或日志打印 `vhub_` 节点令牌。

## 调试路径

1. **UDS 接管报 `ErrLiveSocketExists` 或 `ErrSocketPathTooLong`** → 核查路径 UTF-8 字节长度（须 `< 100`）与宿主机是否已有活跃实例；
2. **VerdorHub 无法接入或显示 `revoked`** → 检查 `settings.json` `hubs`/`hub.endpoint`、`auth.relay` 令牌及 `hub_connector.go` 握手状态日志；
3. **浏览器经 Hub 访问 Connect JSON 报 404/415** → 确认请求为 `POST /verdor.core.v1.<Service>/<Method>` 且携带 `application/json` 或 `application/connect+json`；
4. **测试验证** → 运行 `go test ./internal/transport/...`。
