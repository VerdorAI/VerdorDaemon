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

	OnHandshake func(ctx context.Context, host *HostClient, req *pluginv1.HandshakeRequest) error // 握手建连完成后的可选钩子，返回错误将导致 Handshake 失败
	Stdout      io.Writer                                                                         // 输出首行握手串的目标写入器，为 nil 时默认使用 os.Stdout
	Stderr      io.Writer                                                                         // 输出握手校验错误提示的目标写入器，为 nil 时默认使用 os.Stderr
}
