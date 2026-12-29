// Package pluginsdk 为 Verdor 外部 gRPC 插件（go-grpc-plugins）与仓库内置官方插件提供自包含的 Go 开发工具包。
//
// 本包依据 spec/0005、design/0014、design/0071、design/0078、design/0080 与 design/0091 仅依赖自身公开类型、
// [pluginv1] Protobuf 契约、Go 标准库与 gRPC，严禁引入 VerdorDaemon 任何 internal/* 包。
// 插件按需实现对应能力 Provider 接口并调用 [Serve]，即可自动完成启动校验、本地监听、
// 标准输出握手与双向 Unary gRPC 能力注册。
//
// # 28 项开放 Ability 词汇表
//
// Verdor 插件通过 manifest.json 与握手响应中的 Ability 标识声明能力边界，
// 分为插件对外提供的 12 项能力（provides）与向宿主申请调用的 16 项受控能力（uses）：
//
//   - 首批 11 项基础能力：[AbilityAITools]（provides，对应 [ToolProvider]）、
//     [AbilityUIRightSide]（provides，清单驱动）、[AbilityUISDUI]（provides，对应 [ViewProvider] 及可选 [DataQueryProvider]）、
//     [AbilityUIIframe]（provides，清单驱动）、[AbilityUITuiCanvas]（provides，对应 [TuiCanvasProvider]）、
//     [AbilityLinkCard]（provides，对应 [LinkCardProvider]）、[AbilityBoardStatus]（provides，对应 [BoardStatusProvider] 及可选 [BoardStatusTracker]）、
//     [AbilityHostHTTP]（uses）、[AbilityHostSecret]（uses）、[AbilityHostSession]（uses，冻结边界）与 [AbilityHostUiEffect]（uses）；
//   - 第二批 12 项域级聚合能力（spec/0005 §4.2 · design/0014 §7）：[AbilityHostStorage]（uses）、
//     [AbilityHostSessionRead]（uses）、[AbilityHostSessionDelivery]（uses）、[AbilityHostWorkspace]（uses）、
//     [AbilityHostGit]（uses）、[AbilityHostProject]（uses）、[AbilityHostUsage]（uses）、
//     [AbilityHostCatalog]（uses）、[AbilityHostEvents]（uses，异步派发对应 [EventProvider]）、
//     [AbilityCommandSlash]（provides，对应 [SlashCommandProvider]）、[AbilityContextMention]（provides，对应 [MentionProvider]）与
//     [AbilityGitCommitMessage]（provides，对应 [CommitMessageProvider]）；
//   - 产物子系统 2 项能力（spec/0005 §4.3 · design/0071）：[AbilityArtifactType]（provides，对应 [ArtifactTypeProvider]）与
//     [AbilityHostArtifact]（uses，全 Unary 分页读写产物与评论，永禁硬抹除）；
//   - 一等插件认证中心 1 项能力（spec/0005 §4.4 · design/0078）：[AbilityHostAuth]（uses，管理脱敏账号元信息与 0600 隔离凭据）；
//   - 独立窗口与自由悬浮表面 2 项对称能力（spec/0005 §4.5 · design/0091）：[AbilityUIWindow]（provides，清单驱动，配套 [WindowPresetPanel]、
//     [WindowPresetOverlay]、[WindowChromeStandard]、[WindowChromeFrameless] 与 [WindowClickThroughNone]/[WindowClickThroughRegions]/[WindowClickThroughDynamic]）与
//     [AbilityHostWindow]（uses，动态管理本插件独立窗口）。
//
// # 13 个能力接口与 Server 能力推导
//
// 插件按需实现 [ToolProvider]、[ViewProvider]、[LinkCardProvider]、[TuiCanvasProvider]、
// [BoardStatusProvider]、[BoardStatusTracker]、[DataQueryProvider]、[EventProvider]、
// [SlashCommandProvider]、[MentionProvider]、[CommitMessageProvider] 与 [ArtifactTypeProvider]，
// 并通过 [ServeConfig] 的 12 个能力注入槽交给 [NewServer] 或 [Serve] 托管。
// 此外 [ToolApprovalEvaluator] 允许按单次入参动态判定写操作是否需要人工审批，但当前仅在宿主进程内
// `builtin` 运行时生效；外部 `grpc` / `wasm` 插件的写工具必须在 manifest.json 静态声明 `"requiresApproval": true`。
//
// [Server.Handshake] 的能力上报遵循「显式优先、留空自动推导」：当 [ServeConfig.ProvidedAbilities] 非空时，
// 直接按显式列表上报；仅当其为空时，依据非空的 9 类业务 Provider 字段自动推导（Tools / Views / LinkCards /
// TuiCanvas / BoardStatus / SlashCommands / Mentions / CommitMessage / ArtifactTypes）。
// 清单驱动的布局类能力 [AbilityUIRightSide]、[AbilityUIIframe] 与 [AbilityUIWindow] 无法从 Go 接口推导，
// 须由调用方在 [ServeConfig.ProvidedAbilities] 与 manifest.json 中显式声明。
// 若未单独注入 [ServeConfig.DataQueries] 或 [ServeConfig.BoardTracker]，[Server] 会自动回退检查
// [ServeConfig.Views] 与 [ServeConfig.BoardStatus] 是否同时实现了 [DataQueryProvider] / [BoardStatusTracker]。
//
// # 进程启动与 Stdout 握手协议
//
// [Serve] 作为外部 gRPC 插件进程主入口执行以下握手与监听流程：
//
//   - 校验环境变量 [EnvMagicCookie] 是否匹配 [ServeConfig.MagicCookie]
//     （留空时回退为 [DefaultMagicCookieValue]），不匹配时向 [ServeConfig.Stderr] 输出提示并退出；
//   - 根据 [EnvTransport] 选择本地监听方式：默认 "unix" 在 [EnvSocketDir]（或系统临时目录）下
//     创建 0700 目录与 0600 权限套接字文件；"tcp" 则监听 127.0.0.1:0 回环随机端口；
//   - 启动单消息收发上限 16 MiB 的 gRPC 服务，并向 [ServeConfig.Stdout] 打印由
//     [FormatHandshakeLine] 生成的单行握手串（VERDOR_PLUGIN|<ver>|grpc|<transport>|<endpoint>）。
//
// VerdorDaemon 启动子进程时注入 [EnvProtocolVersion]、[EnvDataDir]、[EnvSocketDir] 与 [EnvTransport]，
// 并通过 [ParseHandshakeLine] 解析首行握手串。当前协议版本常量 [ProtocolVersion] 为 1。
//
// # 宿主回调（61 RPC）、12 领域子客户端与 Token 鉴权
//
// 当 [Server.Handshake] 收到非空宿主回调端点时，[Server] 自动调用 [DialHostCallback] 建立反向
// [HostClient]，并在每次出站 RPC 的 gRPC metadata 中自动附加键名为 [MetadataPluginToken] 的会话令牌；
// 进程内调用链亦可通过 [WithCallHostClient] 与 [HostClientFromContext] 按次注入并发隔离的 [HostClient]。
//
// [HostClient] 提供 6 个基础/通用回调方法（[HostClient.HttpFetch]、[HostClient.GetSecret]、[HostClient.GetSetting]、
// [HostClient.EmitUiEffect]、[HostClient.SendSessionPrompt]、[HostClient.ReportToolProgress]）及 12 个强类型领域子客户端访问器：
// [HostClient.Storage]、[HostClient.Session]、[HostClient.Delivery]、[HostClient.Workspace]、
// [HostClient.Git]、[HostClient.Project]、[HostClient.Usage]、[HostClient.Catalog]、
// [HostClient.Events]、[HostClient.Artifact]、[HostClient.Auth] 与 [HostClient.Window]，
// 完整覆盖 [pluginv1.HostCallbackServiceClient] 全部 61 个全 Unary RPC。
// 注意：[HostClient.GetSecret] 与 [HostClient.Auth] 读写本插件隔离目录中 0600 权限保护的常规 JSON 文件（拒符号链接），
// 并非密文加密存储；单元测试可直接通过 [NewHostClient] 包装自定义桩实现。
//
// # 语种归一化、结构化错误与 SDUI 布局哈希
//
//   - 语种解析（design/0080）：[NormalizeLocale]、[WithLocale] 与 [LocaleFromContext] 从上下文及
//     [MetadataClientLocale]（x-verdor-locale）读取 BCP-47 风格输入，当前归一化为 [LocaleZhCN]（zh-CN）与
//     [LocaleEnUS]（en-US，默认 [DefaultLocale]）；
//   - 结构化错误：[NewPluginError]、[StatusError]、[ExtractPluginError]、[GRPCCodeForPluginError] 与
//     [PluginErrorCodeForGRPC] 封装 11 个 [pluginv1.PluginErrorCode] 枚举与 gRPC 状态码的双向转换；
//   - 布局骨架哈希：[ComputeLayoutHash] 对 [pluginv1.ViewDocument] 的 view_id、root 节点树及 footer_actions
//     骨架字段（id/kind/label/tone/surface/state_key/visible_when/disabled_when/action_id/action_kind/children）
//     计算确定性 SHA-256 摘要，忽略 data_rev、title、subtitle、state_json、text、props_json 及
//     client_only/link_target_id/optimistic_sheet_json/data_key 等增量/动态字段；[Server.GetView] 与
//     [Server.InvokeAction] 在 layout_hash 为空时自动补算，并依 known_layout_hash 与 known_data_rev 协商
//     not_modified 或 layout_unchanged（剥离 root）。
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
// 未注册对应 Provider 时，[Server.CallTool]、[Server.GetView]、[Server.InvokeAction]、
// [Server.RenderTui]、[Server.QueryData]、[Server.InvokeSlashCommand]、[Server.ResolvePluginMention]、
// [Server.SuggestCommitMessage]、[Server.TrackBoardStatus]、[Server.UntrackBoardStatus] 以及
// [ArtifactTypeProvider] 的 5 项回调均返回 gRPC codes.Unimplemented；[Server.ResolveLinkCard] 返回
// Matched 为 false；[Server.GetBoardStatus]、[Server.ListSlashCommands] 与 [Server.CompletePluginMention]
// 返回空列表；[Server.OnEvent] 返回 Ok 为 true 的空确认。
//
// [Server.Handshake] 收到 nil 请求时返回 codes.InvalidArgument；宿主协议版本低于 [ProtocolVersion]
// 时返回 Compatible 为 false；回调拨号失败返回 codes.Internal；[ServeConfig.OnHandshake] 返回错误时
// 返回 codes.FailedPrecondition。[HostClient] 为 nil 或未建连时调用业务回调返回错误；[HostClient.Close]
// 对 nil 接收器安全返回 nil；[ComputeLayoutHash] 传入 nil 返回空字符串。
//
// # 并发与生命周期
//
// [Server] 内部使用读写锁保护 [HostClient] 引用，支持多个 gRPC 请求处理器并发读取；
// 重复调用 [Server.Handshake] 建立新回调连接时会自动关闭旧 [HostClient]。
// [Serve] 阻塞至服务退出或收到 SIGINT / SIGTERM 信号，先尝试在 3 秒内执行 GracefulStop，
// 超时后强制 Stop，并在退出时经 [Server.Close] 与监听器清理函数释放套接字资源。
package pluginsdk
