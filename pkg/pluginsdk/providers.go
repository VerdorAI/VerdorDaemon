package pluginsdk

import (
	"context"
	"io"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
)

// ==============================
// 插件能力 Provider 接口
// ==============================

// ToolProvider 由对外提供 [AbilityAITools] 能力的插件实现。
type ToolProvider interface {
	// Tools 返回当前插件声明并暴露给 AI 的全部工具定义，在握手阶段上报给宿主。
	Tools() []*pluginv1.ToolDefinition

	// CallTool 执行指定的插件工具调用。host 为当前已建立的宿主回调客户端，可能为 nil。
	CallTool(ctx context.Context, host *HostClient, req *pluginv1.CallToolRequest) (*pluginv1.CallToolResponse, error)
}

// ToolApprovalEvaluator 允许提供通用多子命令工具的插件按单次调用入参动态判定是否需要人工审批
// （如只读子命令免审批直通，写操作子命令由宿主按普通/YOLO 会话策略判定审批）。
//
// 契约边界：当前该接口仅对宿主进程内 `builtin` 运行时插件生效；
// 外部 `grpc` / `wasm` 插件的写操作工具必须在 `manifest.json` 中静态声明 `"requiresApproval": true`，
// 切勿依赖本接口承担审批拦截，否则宿主侧不会触发远程动态回调。
type ToolApprovalEvaluator interface {
	// ToolRequiresApproval 返回指定工具在给定 inputJSON 下是否属于写操作或高风险动作而需要审批。
	ToolRequiresApproval(toolName, inputJSON string) bool
}

// ViewProvider 由对外提供 [AbilityUISDUI] 能力的插件实现。
type ViewProvider interface {
	// GetView 构造并返回指定视图的声明式 SDUI 文档或增量补丁。
	// 当返回文档未预设 layout_hash 时，[Server.GetView] 会自动补全并参与缓存协商。
	GetView(ctx context.Context, host *HostClient, req *pluginv1.GetViewRequest) (*pluginv1.GetViewResponse, error)

	// InvokeAction 处理客户端触发的显式 SDUI 交互动作。
	// 若返回 UpdatedDocument 且其 layout_hash 为空，[Server.InvokeAction] 会自动补全摘要。
	InvokeAction(ctx context.Context, host *HostClient, req *pluginv1.InvokeActionRequest) (*pluginv1.InvokeActionResponse, error)
}

// LinkCardProvider 由对外提供 [AbilityLinkCard] 能力的插件实现。
type LinkCardProvider interface {
	// ResolveLinkCard 根据输入 URL 尝试匹配并解析为统一的 LinkCard 悬停卡片。
	// 若不匹配当前插件负责的 URL 模式，应返回 Matched 为 false 且 error 为 nil。
	ResolveLinkCard(ctx context.Context, host *HostClient, req *pluginv1.ResolveLinkCardRequest) (*pluginv1.ResolveLinkCardResponse, error)
}

// TuiCanvasProvider 由对外提供 [AbilityUITuiCanvas] 能力的插件实现。
type TuiCanvasProvider interface {
	// RenderTui 依据终端尺寸与键盘事件渲染完整 ANSI 字符帧或行级差分 dirty_rows。
	RenderTui(ctx context.Context, host *HostClient, req *pluginv1.RenderTuiRequest) (*pluginv1.RenderTuiResponse, error)
}

// BoardStatusProvider 由对外提供 [AbilityBoardStatus] 能力的插件实现。
type BoardStatusProvider interface {
	// GetBoardStatus 返回推送至实况看板「状态」卡片的紧凑状态摘要行列表。
	GetBoardStatus(ctx context.Context, host *HostClient, req *pluginv1.GetBoardStatusRequest) (*pluginv1.GetBoardStatusResponse, error)
}

// BoardStatusTracker 由支持会话级双向看板状态登记（人工拖拽登记与移除）的插件可选实现。
type BoardStatusTracker interface {
	// TrackBoardStatus 将指定插件实体登记至当前会话看板「状态」分组（如人工拖拽 Label 登记）。
	TrackBoardStatus(ctx context.Context, host *HostClient, req *pluginv1.TrackBoardStatusRequest) (*pluginv1.TrackBoardStatusResponse, error)

	// UntrackBoardStatus 从当前会话看板「状态」分组移除已登记条目。
	UntrackBoardStatus(ctx context.Context, host *HostClient, req *pluginv1.UntrackBoardStatusRequest) (*pluginv1.UntrackBoardStatusResponse, error)
}

// DataQueryProvider 由支持按 data_key 切片并发水合与 ETag 304 协商（design/0078 v2）的插件可选实现。
type DataQueryProvider interface {
	// QueryData 按独立 data_key 返回结构化 JSON 切片或 NotModified=true。
	QueryData(ctx context.Context, host *HostClient, req *pluginv1.QueryDataRequest) (*pluginv1.QueryDataResponse, error)
}

// EventProvider 由订阅 [AbilityHostEvents] 异步事件推送的插件实现。
type EventProvider interface {
	// OnEvent 接收宿主事件路由器分发的脱敏事件批次，并返回已消费确认游标。
	OnEvent(ctx context.Context, host *HostClient, req *pluginv1.OnEventRequest) (*pluginv1.OnEventResponse, error)
}

// SlashCommandProvider 由对外提供 [AbilityCommandSlash] 能力的插件实现。
type SlashCommandProvider interface {
	// ListSlashCommands 返回插件在命名空间下注册的斜杠命令列表。
	ListSlashCommands(ctx context.Context, host *HostClient, req *pluginv1.ListSlashCommandsRequest) (*pluginv1.ListSlashCommandsResponse, error)

	// InvokeSlashCommand 执行用户触发的命名空间斜杠命令。
	InvokeSlashCommand(ctx context.Context, host *HostClient, req *pluginv1.InvokeSlashCommandRequest) (*pluginv1.InvokeSlashCommandResponse, error)
}

// MentionProvider 由对外提供 [AbilityContextMention] 能力的插件实现。
type MentionProvider interface {
	// CompletePluginMention 根据输入关键字返回外部资源 @-Mention 补全候选项。
	CompletePluginMention(ctx context.Context, host *HostClient, req *pluginv1.CompletePluginMentionRequest) (*pluginv1.CompletePluginMentionResponse, error)

	// ResolvePluginMention 将用户选中的候选项展开为预览摘要与可注入上下文。
	ResolvePluginMention(ctx context.Context, host *HostClient, req *pluginv1.ResolvePluginMentionRequest) (*pluginv1.ResolvePluginMentionResponse, error)
}

// CommitMessageProvider 由对外提供 [AbilityGitCommitMessage] 能力的插件实现。
type CommitMessageProvider interface {
	// SuggestCommitMessage 基于授权仓库的限长 Diff 摘要生成提交说明草稿（绝不直接执行提交）。
	SuggestCommitMessage(ctx context.Context, host *HostClient, req *pluginv1.SuggestCommitMessageRequest) (*pluginv1.SuggestCommitMessageResponse, error)
}

// ArtifactTypeProvider 由对外提供 [AbilityArtifactType] 能力的插件实现（全部为 Unary 回调）。
type ArtifactTypeProvider interface {
	// GetArtifactTypeGuidance 返回自定义产物类型的写作规范与参考页（渐进披露）。
	GetArtifactTypeGuidance(ctx context.Context, host *HostClient, req *pluginv1.GetArtifactTypeGuidanceRequest) (*pluginv1.GetArtifactTypeGuidanceResponse, error)
	// ValidateArtifact 校验即将入库的自定义产物文件清单与内容合法性。
	ValidateArtifact(ctx context.Context, host *HostClient, req *pluginv1.ValidateArtifactRequest) (*pluginv1.ValidateArtifactResponse, error)
	// DiffArtifact 基于两个版本的真实文件计算语义级差异条目。
	DiffArtifact(ctx context.Context, host *HostClient, req *pluginv1.DiffArtifactRequest) (*pluginv1.DiffArtifactResponse, error)
	// MigrateArtifact 执行旧格式版本向当前格式版本的逐级迁移。
	MigrateArtifact(ctx context.Context, host *HostClient, req *pluginv1.MigrateArtifactRequest) (*pluginv1.MigrateArtifactResponse, error)
	// ExportArtifact 将产物导出为目标格式；大体积结果应经 host.Artifact().UploadBlobChunk 写入后仅返回 blob_sha256。
	ExportArtifact(ctx context.Context, host *HostClient, req *pluginv1.ExportArtifactRequest) (*pluginv1.ExportArtifactResponse, error)
}

// ActivationEvaluator 由在 manifest.json 显式声明 rightSide.activation.dynamicCheck=true 的插件可选实现，
// 基于宿主透传的脱敏逻辑上下文（不含宿主机物理路径）判定右侧栏页签激活态（design/0102）。
type ActivationEvaluator interface {
	// EvaluateActivation 返回当前上下文下该插件页签是否可激活、失活原因与建议缓存窗口。
	EvaluateActivation(ctx context.Context, host *HostClient, req *pluginv1.EvaluateActivationRequest) (*pluginv1.EvaluateActivationResponse, error)
}

// ==============================
// 服务运行配置
// ==============================

// ServeConfig 定义创建 [Server] 或通过 [Serve] 启动插件服务所需的配置与能力注入项。
type ServeConfig struct {
	PluginID          string   // 插件唯一标识，同时用于握手响应与拼接默认 UDS 套接字文件名
	Version           string   // 插件语义版本号，为空时在 [NewServer] 中默认回退为 "0.1.0"
	ProvidedAbilities []string // 显式声明对外提供的 Ability 列表；为空时依据非空 Provider 自动推导
	UsedAbilities     []string // 声明需要向宿主申请调用的受控 Ability 列表
	MagicCookie       string   // 期望的启动握手魔术 Cookie 值，为空时回退为 [DefaultMagicCookieValue]

	Tools         ToolProvider          // [AbilityAITools] 能力实现；为 nil 时 CallTool 返回 Unimplemented
	Views         ViewProvider          // [AbilityUISDUI] 能力实现；为 nil 时 GetView 与 InvokeAction 返回 Unimplemented
	LinkCards     LinkCardProvider      // [AbilityLinkCard] 能力实现；为 nil 时 ResolveLinkCard 返回未匹配响应
	TuiCanvas     TuiCanvasProvider     // [AbilityUITuiCanvas] 能力实现；为 nil 时 RenderTui 返回 Unimplemented
	BoardStatus   BoardStatusProvider   // [AbilityBoardStatus] 能力实现；为 nil 时 GetBoardStatus 返回空列表
	Events        EventProvider         // [AbilityHostEvents] 异步事件接收实现；为 nil 时 OnEvent 返回 Ok=true 空确认
	SlashCommands SlashCommandProvider  // [AbilityCommandSlash] 能力实现；为 nil 时 ListSlashCommands 返回空列表
	Mentions      MentionProvider       // [AbilityContextMention] 能力实现；为 nil 时 CompletePluginMention 返回空列表
	CommitMessage CommitMessageProvider // [AbilityGitCommitMessage] 能力实现；为 nil 时 SuggestCommitMessage 返回 Unimplemented
	ArtifactTypes ArtifactTypeProvider  // [AbilityArtifactType] 能力实现；为 nil 时对应回调返回 Unimplemented
	DataQueries   DataQueryProvider     // 可选切片数据查询实现；为 nil 时回退检测 Views 是否实现 DataQueryProvider，否则返回 Unimplemented
	BoardTracker  BoardStatusTracker    // 可选会话级看板状态双向登记实现；为 nil 时回退检测 BoardStatus 是否实现 BoardStatusTracker，否则返回 Unimplemented
	Activation    ActivationEvaluator   // 可选动态激活态判定实现（design/0102）；为 nil 时回退检测 Views 是否实现 ActivationEvaluator，否则返回 Unimplemented

	OnHandshake func(ctx context.Context, host *HostClient, req *pluginv1.HandshakeRequest) error // 握手建连完成后的可选钩子，返回错误将导致 Handshake 失败
	Stdout      io.Writer                                                                         // 输出首行握手串的目标写入器，为 nil 时默认使用 os.Stdout
	Stderr      io.Writer                                                                         // 输出握手校验错误提示的目标写入器，为 nil 时默认使用 os.Stderr
}
