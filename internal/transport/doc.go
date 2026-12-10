// Package transport 实现 VerdorDaemon 的多监听器 gRPC 传输层，涵盖原子 Unix Domain Socket 接管、强制 TLS 1.3 直连 TCP、常量时间 Bearer 令牌鉴权以及基于 bamboo-base/plugins/grpc/v2 的工作插件装配。
//
// 本包依据 spec/0002、spec/0010、design/0001、design/0002、design/0004、design/0033、
// research/0004、research/0005 与 research/0006 处于进程通信接入边界，负责将 `verdor.core.v1` 服务集合同时暴露给本机 Unix Domain Socket（UDS）与可选的远端 Direct TLS TCP 端点，
// 在保持两类入口注册服务一致性的同时，为不同信任边界施加对应的传输安全与接管保护。
//
// # 核心类型与装配入口
//
//   - [Services] 与 [RegisterAllServices]：汇总并绑定全套 `verdor.core.v1` gRPC 服务实现，供本地与直连监听器复用同一份服务视图。
//   - [DefaultServerOptions]：提供标准化的 gRPC 服务端选项（含 10 秒保活最小间隔及 `PermitWithoutStream` 与 16 MiB 收发消息上限），防止跨重连与 NAT/frp 链路被误断。
//   - [NewUDSPlugin] 与 [UDSPluginConfig]：构造绑定在 [AtomicUnixListener] 上的 `bamboo-base` `xGrpc` 工作插件（默认键 [PluginKeyUDS]）。
//   - [NewDirectTLSPlugin] 与 [DirectTLSPluginConfig]：构造绑定在强制 TLS 1.3 TCP 监听器上的 `xGrpc` 工作插件（默认键 [PluginKeyDirectTLS]），自动挂载 [BearerUnaryInterceptor] 与 [BearerStreamInterceptor]。
//   - [NewHubRelayPlugin]、[HubConnector]、[HubVirtualListener]、[ConnectHTTP1Handler] 与 [NoiseNKResponderConn]：实现可选的 VerdorHub 零知识中继接入（Noise_NK_25519_ChaChaPoly_SHA256 握手 + `yamux.Server` 首字节双协议嗅探虚拟监听器：HTTP/2 Preface 分流至既有 `grpc.Server`，HTTP/1.1 `POST ` 分流至零新增依赖的 [ConnectHTTP1Handler] 承接浏览器 Connect Protocol v1 JSON Unary 与 Server-Streaming 请求），默认键 [PluginKeyHubRelay]，后台异步拨号绝不阻断本机 UDS 启动。
//
// # 典型用法
//
// 以下示例将本地服务集合装配为 UDS 与 Direct TLS 两个 `bamboo-base` Worker 插件：
//
//	udsInfo, udsFactory := transport.NewUDSPlugin(transport.UDSPluginConfig{
//		SocketPath: sockPath,
//		Services:   svcs,
//	})
//	if err := baseApp.RegisterWorker(udsInfo, udsFactory); err != nil {
//		return err
//	}
//	tlsInfo, tlsFactory := transport.NewDirectTLSPlugin(transport.DirectTLSPluginConfig{
//		ListenAddr:    "127.0.0.1:0",
//		TLSBundle:     loadTLSBundle,
//		TokenProvider: loadBearerToken,
//		Services:      svcs,
//	})
//	if err := baseApp.RegisterWorker(tlsInfo, tlsFactory); err != nil {
//		return err
//	}
//
// 若客户端通过指纹固定连接 Direct TLS 端点，可使用 [ClientTLSConfigWithPin] 构建校验服务端叶证书 SHA-256 摘要的 `*tls.Config`。
//
// # 原子 UDS 接管与路径约束
//
// 受限于内核 `sun_path` 长度上限，[ValidateUnixSocketPath] 要求目标路径及其同目录临时接管路径（`.p<8hex>.s`）的 UTF-8 字节长度均严格小于 [MaxUnixSocketPathBytes]（100 字节），
// 空路径返回包裹 [contracts.ErrInvalidArgument] 的错误，超长路径返回包裹 [contracts.ErrSocketPathTooLong] 的错误，绝不静默截断或改写目录。
//
// [ListenAtomicUDS] 采用「先探活、后临时绑定、再原子重命名」流程：
// 若目标路径已存在，则以 500 毫秒超时尝试连接；拨号成功表明已有存活实例，返回包裹 [ErrLiveSocketExists] 的错误；
// 仅当平台探活判定原端点已失效时才在同目录以 `0600` 权限绑定临时套接字，调用 `SetUnlinkOnClose(false)` 禁用标准库自动删文件行为后通过 `os.Rename` 原子替换。
// [AtomicUnixListener.Close] 基于 `sync.Once` 保证幂等性，仅在 `UnlinkOwnOnClose` 为 true 且当前路径的设备号/inode 仍与自身一致时才删除套接字文件，绝不误删继任守护进程的新端点。
//
// # Direct TLS 与 Bearer 鉴权边界
//
// [ListenDirectTLS] 校验监听地址与证书配置非空（缺失时返回包裹 [contracts.ErrConfigInvalid] 的错误），
// 克隆 TLS 配置后强制将最低版本提升至 TLS 1.3 并确保 ALPN 包含 `"h2"`。
// [BearerUnaryInterceptor] 与 [BearerStreamInterceptor] 通过 [TokenProvider] 动态获取有效令牌，
// 从入站 metadata 读取 `authorization` 头并使用 `subtle.ConstantTimeCompare` 校验 `Bearer ` 凭据，任意缺失、无效或未配置状态均返回 `codes.Unauthenticated`。
//
// # 跨平台与并发保证
//
// 除 `uds_unix.go` 与 `uds_windows.go` 中平台特定的文件身份与死套接字拨号判定辅助外，传输层接口跨平台可用；
// Unix 平台通过 `syscall.Stat_t` 的设备号与 inode 识别文件归属，Windows 平台回退为比较路径与文件大小且仅将 `os.ErrNotExist` 视作死套接字。
// [AtomicUnixListener.Close] 与令牌鉴权拦截器均支持多 goroutine 并发安全调用。
package transport
