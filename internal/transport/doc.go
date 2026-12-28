// Package transport 实现 VerdorDaemon 的多监听器 gRPC / Connect 传输层与独立 Webhook 控制器，
// 涵盖跨平台本机端点（Unix 原子 UDS / Windows 当前用户 SDDL Named Pipe）与内核对端凭据校验、
// 强制 TLS 1.3 直连 TCP 与握手前源 IP 守卫、网卡直连端点自动分类、结构化 Bearer 令牌鉴权、
// VerdorHub 零知识 E2EE 中继双协议嗅探虚拟监听器、以及通用 Webhook HTTP 监听控制器。
//
// 本包依据 spec/0002、spec/0010、design/0001、design/0002、design/0004、design/0033、
// design/0061、design/0062、design/0065、design/0071、design/0079、design/0080、design/0085、
// design/0089、design/0094 与 research/0004、research/0005、research/0006 并遵守 incidents/0013 跨平台本机端点约束，
// 处于进程通信接入边界，在保证全套 `verdor.core.v1` 服务注册一致性的同时，为不同信任边界施加对应的传输安全、
// 来源标记、语言协商与错误补全拦截器。
//
// # 核心类型与装配入口
//
//   - 服务集合与默认选项：[Services] 与 [RegisterAllServices] 汇总并注册全部 13 个公共 `verdor.core.v1` 服务
//     （Node、Notice、Callback、Session、Background、Workspace、Config、Plugin、Project、Usage、Browser、Automation、Artifact；
//     `ComputerService` 严禁进入公共服务集合，仅在本机 UDS/Named Pipe 端点单独暴露）；
//     [DefaultServerOptions] 配置 `KeepaliveEnforcementPolicy`（`MinTime = 10s`、`PermitWithoutStream = true`，匹配 design/0094 客户端 15s 保活）
//     及 `64 MiB` 单消息收发上限；[RecoveryUnaryInterceptor] 与 [RecoveryStreamInterceptor] 兜底捕获 handler panic。
//   - 本机端点与内核对端校验：[ListenLocalEndpoint]、[DialLocalEndpoint]、[LocalTransportName]、
//     [ValidateLocalEndpointPath]、[NewLocalGRPCClient]、[NewUDSPlugin]（[UDSPluginConfig]）与
//     [NewLocalPeerCredentials] / [LocalPeerSessionVerifier] / [LocalPeerUnaryInterceptor] / [LocalPeerStreamInterceptor]
//     （Unix 通过原子 UDS 接管，Windows 通过当前用户 SID 受保护 SDDL 的 Named Pipe，并在传输握手层提取内核 PID/UID 校验本机图形会话，阻断 SSH/socat 远程转发）。
//   - Direct TLS 直连与多设备选路：[ListenDirectTLS]、[ListenDirectTLSWithFilter]、[OriginFilterListener]、
//     [DirectAuthValidator]、[DirectAuthUnaryInterceptor]、[DirectAuthStreamInterceptor]、
//     [NewDirectTLSGRPCServer]、[NewDirectTLSPlugin]、[ClientTLSConfigWithPin] 与无状态网卡探测 [DiscoverDirectEndpoints] /
//     [DiscoverDirectEndpointsFromSnapshots] / [IsPrivateOrTailscaleIP]（design/0085）。
//   - VerdorHub 零知识中继与双协议桥接：[NewHubRelayPlugin]、[HubConnector]、[HubVirtualListener]、
//     [ConnectHTTP1Handler] 与 [NoiseNKResponderConn]（Noise_NK_25519_ChaChaPoly_SHA256 + `yamux.Server` 30s/45s 保活与 8 MiB 窗口 + 首字节双协议嗅探，
//     支持 HTTP/2 gRPC 与零新增依赖 HTTP/1.1 Connect Protocol v1 JSON/Envelope/NDJSON，支持 [HubEndpointsPusher] 与 [HubProxyNotifier]）。
//   - 请求来源与独立 Webhook：[RequestOrigin]、[OriginUnaryInterceptor]、[OriginStreamInterceptor]、
//     [IsRemoteOrigin] 及与控制面物理隔离的 [WebhookServerController]（默认绑定 [DefaultWebhookListenAddr]）。
//
// # 典型用法
//
// 将本地服务集合装配为 UDS 与 Direct TLS 两个 `bamboo-base` Worker 插件，并可选使用指纹钉扎拨号：
//
//	udsInfo, udsFactory := transport.NewUDSPlugin(transport.UDSPluginConfig{
//		SocketPath: sockPath,
//		Services:   svcs,
//	})
//	if err := baseApp.RegisterWorker(udsInfo, udsFactory); err != nil {
//		return err
//	}
//	tlsCfg := transport.ClientTLSConfigWithPin(expectedCertSHA256)
//	_ = tlsCfg
//
// # 原子 UDS / Named Pipe 与路径约束
//
// Unix 下 [ValidateUnixSocketPath] 要求目标路径及其同目录临时接管路径（`.p<8hex>.s`）UTF-8 字节长度均严格小于
// [MaxUnixSocketPathBytes]（100 字节）；[ListenAtomicUDS] 采用「500ms 拨号探活 → 0600 临时绑定 → 禁用自动 unlink → os.Rename 原子替换」流程，
// 已有存活实例时返回包裹 [ErrLiveSocketExists] 的错误，关闭时仅在 `UnlinkOwnOnClose` 为 true 且设备号/inode 仍归属自身时清理。
//
// Windows 下 [ValidateNamedPipePath] 校验规范 `\\.\pipe\<name>` 格式且不超过 [MaxNamedPipePathChars]（256 字符），
// `ListenLocalEndpoint` 强制附带仅授权当前用户 SID、SYSTEM 与 Administrators 的非继承 SDDL（incidents/0013）。
//
// # Direct TLS、源 IP 守卫与结构化鉴权边界
//
// [ListenDirectTLSWithFilter] 强制 TLS 1.3 与 ALPN `"h2"`，并在 `tls.NewListener` 外层包裹 [OriginFilterListener]：
// 当 `allowPublicWAN` 为 false 时，在 TLS 握手前直接关闭一切非 Loopback / RFC1918 / RFC4193 ULA / Tailscale 源 IP 连接，守住公网零暴露红线（design/0085）。
// [DirectAuthUnaryInterceptor] 与 [DirectAuthStreamInterceptor] 支持每客户端 `vdir_` 令牌、一次性 `vpair_` 配对码（严格限定仅放行 `NodeService.IssueDirectCredential` 且禁止一切流式 RPC）与向后兼容静态令牌。
//
// # 中继代理热切换与并发保证
//
// [HubConnector] 后台异步外拨与指数退避重连（`1s → 30s`），绝不阻断本机 UDS 启动；收到 401/403（排除明文 ws 经代理 403）
// 或 `token_revoked` / `node_removed` 时永久止连并经 [HubVirtualListener.CloseActiveSessions] 切断既有隧道；
// 通过 [HubConnector.OnNetworkProxyChanged] 感知 [netproxy.Manager] 有效出口路由变更并即时重拨（design/0089）。
// 本包所有监听器、拦截器、[HubConnector]、[HubVirtualListener] 与 [WebhookServerController] 均可多 goroutine 并发安全调用。
package transport
