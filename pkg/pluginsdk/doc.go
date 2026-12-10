// Package pluginsdk 为 Verdor 外部 gRPC 插件（go-grpc-plugins）提供自包含的 Go 开发工具包。
//
// 本包依据 spec/0005 与 design/0014 仅依赖自身公开类型与 [pluginv1] Protobuf 契约，
// 不引入 VerdorDaemon 内部实现包。外部插件只需实现所需的能力 Provider 接口并调用 [Serve]，
// 即可自动完成启动校验、本地监听、标准输出握手与双向 gRPC 能力注册。
//
// # 核心 Ability 词汇表
//
// Verdor 插件通过 manifest.json 与握手响应中的 Ability 标识声明能力边界，
// 分为插件对外提供的能力（provides）与向宿主申请调用的受控能力（uses）：
//
//   - [AbilityAITools]（provides）：向 AI 注册并执行自定义工具，对应实现 [ToolProvider]；
//   - [AbilityUIRightSide]（provides）：声明右侧栏面板入口与 Sheet 策略（由清单配置驱动）；
//   - [AbilityUISDUI]（provides）：提供声明式跨端 SDUI 视图与动作响应，对应实现 [ViewProvider]；
//   - [AbilityUIIframe]（provides）：提供桌面端沙盒静态前端资源目录（由清单配置驱动）；
//   - [AbilityUITuiCanvas]（provides）：提供 RustTUI 字符帧与行级差分渲染，对应实现 [TuiCanvasProvider]；
//   - [AbilityLinkCard]（provides）：解析自定义 URL 悬停预览卡片，对应实现 [LinkCardProvider]；
//   - [AbilityBoardStatus]（provides）：向实况看板推送状态摘要行，对应实现 [BoardStatusProvider]；
//   - [AbilityHostHTTP]（uses）：经宿主代理与 SSRF 防护发起 HTTP 请求，对应 [HostClient.HttpFetch]；
//   - [AbilityHostSecret]（uses）：读取本插件命名空间下的加密凭据，对应 [HostClient.GetSecret]；
//   - [AbilityHostSession]（uses）：向会话注入引用或触发新 AI 回合，对应 [HostClient.SendSessionPrompt]；
//   - [AbilityHostUiEffect]（uses）：驱动客户端切换 Tab、局部刷新或弹窗，对应 [HostClient.EmitUiEffect]。
//
// # 五大 Provider 接口与 Server
//
// 插件按需实现 [ToolProvider]、[ViewProvider]、[LinkCardProvider]、
// [TuiCanvasProvider] 与 [BoardStatusProvider] 中的一项或多项，通过 [ServeConfig]
// 注入由 [NewServer] 创建的 [Server]（或直接交给 [Serve] 托管）。
//
// 若 [ServeConfig.ProvidedAbilities] 留空，[Server.Handshake] 会根据非空的
// Provider 字段自动推导并上报对应的开放能力（包括 [AbilityAITools]、
// [AbilityUISDUI]、[AbilityLinkCard]、[AbilityUITuiCanvas] 与 [AbilityBoardStatus]）；
// [AbilityUIRightSide] 与 [AbilityUIIframe] 须由调用方在配置中显式列出。
//
// # 进程启动与 Stdout 握手协议
//
// [Serve] 作为插件进程主入口执行以下握手与监听流程：
//
//   - 校验环境变量 [EnvMagicCookie] 是否匹配 [ServeConfig.MagicCookie]
//     （留空时回退为 [DefaultMagicCookieValue]），不匹配时向 [ServeConfig.Stderr] 输出提示并退出；
//   - 根据 [EnvTransport] 选择本地监听方式：默认 "unix" 会在
//     [EnvSocketDir]（或系统临时目录）下创建 0700 目录与 0600 权限的套接字文件；
//     "tcp" 则监听 127.0.0.1:0 回环随机端口；
//   - 启动最大收发消息限制为 16 MiB 的 gRPC 服务，并向 [ServeConfig.Stdout] 打印由
//     [FormatHandshakeLine] 生成的单行握手串（格式为 VERDOR_PLUGIN|<ver>|grpc|<transport>|<endpoint>）。
//
// VerdorDaemon 在拉起子进程时同时注入 [EnvProtocolVersion]、[EnvDataDir]、
// [EnvSocketDir] 与 [EnvTransport]，并通过 [ParseHandshakeLine] 解析首行握手串。
// 当前协议版本常量 [ProtocolVersion] 为 1。
//
// # 宿主回调与 Token 鉴权
//
// 当 [Server.Handshake] 收到的请求包含非空宿主回调端点时，[Server] 会自动调用
// [DialHostCallback] 建立反向 gRPC 客户端 [HostClient]，并在收到合法回调令牌后，
// 自动于每次出站 RPC 的 gRPC metadata 中附加键名为 [MetadataPluginToken] 的会话令牌。
//
// 调用方可通过 [Server.Host] 获取当前关联的 [HostClient]（握手完成前或服务关闭后为 nil）；
// 单元测试场景可直接通过 [NewHostClient] 包装自定义客户端桩实例。
//
// # SDUI 布局哈希与缓存协商
//
// [ComputeLayoutHash] 对 ViewDocument 的 view_id、root 节点树及 footer_actions
// 骨架字段计算确定性 SHA-256 十六进制摘要，忽略 data_rev、state_json、text 等动态内容。
//
// [Server.GetView] 与 [Server.InvokeAction] 会在视图文档未填写 layout_hash 时自动补算；
// 在 [Server.GetView] 中若请求携带的 known_layout_hash 与当前一致，且 known_data_rev > 0
// 并与当前 data_rev 相等，服务端会直接返回 not_modified = true；若仅布局一致而数据更新，
// 则标记 layout_unchanged = true 并剥离响应文档中的 root 节点以节省传输开销。
//
// # 典型用法
//
// 以下示例展示如何实现自定义工具接口并启动插件进程：
//
//	func main() {
//		cfg := pluginsdk.ServeConfig{
//			PluginID: "my-plugin",
//			Version:  "0.1.0",
//			Tools:    myToolProvider{},
//		}
//		if err := pluginsdk.Serve(cfg); err != nil {
//			os.Exit(1)
//		}
//	}
//
// # 错误处理与边界
//
// 未注册对应 Provider 时，[Server.CallTool]、[Server.GetView]、[Server.InvokeAction]
// 与 [Server.RenderTui] 返回 gRPC codes.Unimplemented；[Server.ResolveLinkCard] 返回
// Matched 为 false 的响应；[Server.GetBoardStatus] 返回空列表响应。
//
// [Server.Handshake] 收到 nil 请求时返回 codes.InvalidArgument；宿主协议版本低于
// [ProtocolVersion] 时返回 Compatible 为 false；回调拨号失败返回 codes.Internal；
// [ServeConfig.OnHandshake] 返回错误时返回 codes.FailedPrecondition。
//
// [HostClient] 为 nil 或未建立连接时调用业务回调方法将返回错误；[HostClient.Close]
// 对 nil 接收器或未持有连接的情况安全返回 nil。[ComputeLayoutHash] 传入 nil 返回空字符串。
//
// # 并发与生命周期
//
// [Server] 内部使用读写锁保护 [HostClient] 引用，支持多个 gRPC 请求处理器并发读取；
// 重复调用 [Server.Handshake] 建立新回调连接时，会自动关闭此前持有的旧 [HostClient]。
//
// [Serve] 阻塞至服务退出或收到 SIGINT / SIGTERM 信号，随后先尝试在 3 秒内执行
// GracefulStop，超时后强制 Stop，并在退出时通过 [Server.Close] 与监听器清理函数释放资源。
package pluginsdk
