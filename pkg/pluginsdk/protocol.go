package pluginsdk

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
)

// ==============================
// 协议版本、环境变量与认证常量
// ==============================

// 协议版本、stdout 握手前缀、标准注入环境变量与宿主回调鉴权元数据键。
const (
	ProtocolVersion         uint32 = 1                                // 当前 verdor.plugin.v1 协议版本号
	HandshakePrefix                = "VERDOR_PLUGIN"                  // go-grpc-plugins 进程首行 stdout 握手的固定前缀
	DefaultMagicCookieValue        = "verdor-plugin-v1-handshake"     // VerdorDaemon 默认校验的握手魔术 Cookie 值
	EnvMagicCookie                 = "VERDOR_PLUGIN_MAGIC_COOKIE"     // 传入魔术 Cookie 的环境变量名
	EnvProtocolVersion             = "VERDOR_PLUGIN_PROTOCOL_VERSION" // 传入宿主协议版本的环境变量名
	EnvDataDir                     = "VERDOR_PLUGIN_DATA_DIR"         // 传入插件私有数据目录路径的环境变量名
	EnvSocketDir                   = "VERDOR_PLUGIN_SOCKET_DIR"       // 传入本地 Unix Domain Socket 目录的环境变量名
	EnvTransport                   = "VERDOR_PLUGIN_TRANSPORT"        // 传入传输模式（unix 或 tcp）的环境变量名
	MetadataPluginToken            = "x-verdor-plugin-token"          // 宿主回调 RPC 出站 gRPC metadata 中携带会话鉴权令牌的键名
)

// ==============================
// 开放 Ability 能力标识
// ==============================

// 对齐 spec/0005 开放能力注册表的 28 项 Ability 标识符常量（12 provides + 16 uses：首批 11 项 + 第二批域级聚合 12 项 + 产物子系统 2 项 + 认证中心 1 项 + 独立窗口与悬浮表面 2 项）。
const (
	AbilityAITools      = "ai.tools@v1"       // 插件向 AI 暴露自定义工具的能力标识（provides）
	AbilityUIRightSide  = "ui.right_side@v1"  // 插件注册右侧栏面板入口与 Sheet 策略的能力标识（provides）
	AbilityUISDUI       = "ui.sdui@v1"        // 插件提供声明式跨端 SDUI 界面的能力标识（provides）
	AbilityUIIframe     = "ui.iframe@v1"      // 插件提供桌面端沙盒静态前端资源的能力标识（provides）
	AbilityUITuiCanvas  = "ui.tui_canvas@v1"  // 插件提供 RustTUI 字符画布与行级差分帧的能力标识（provides）
	AbilityLinkCard     = "link.card@v1"      // 插件解析自定义 URL 悬停预览卡片的能力标识（provides）
	AbilityBoardStatus  = "board.status@v1"   // 插件向实况看板推送紧凑状态行的能力标识（provides）
	AbilityHostHTTP     = "host.http@v1"      // 插件经宿主代理发起受控 HTTP 请求的能力标识（uses）
	AbilityHostSecret   = "host.secret@v1"    // 插件读取本插件命名空间加密凭据的能力标识（uses）
	AbilityHostSession  = "host.session@v1"   // 既有兼容能力：向会话注入引用或触发传统单轮提示词（uses，冻结边界）
	AbilityHostUiEffect = "host.ui_effect@v1" // 插件经 NoticeService 下发界面联动与增量补丁的能力标识（uses）

	// 第二批域级聚合开放 Ability（spec/0005 §4.2 · design/0014 §7）。
	AbilityHostStorage         = "host.storage@v1"          // 插件私有非敏感 KV 存储与日志上报能力（uses）
	AbilityHostSessionRead     = "host.session_read@v1"     // 会话只读上下文、运行态、Recap、命令与 SubSession 查询能力（uses）
	AbilityHostSessionDelivery = "host.session_delivery@v1" // 受控会话投递（AUTO/ENQUEUE）、幂等结果与队列脱敏查询能力（uses）
	AbilityHostWorkspace       = "host.workspace@v1"        // 授权 Mount 内目录/文件只读、Mention 与两阶段审批写回能力（uses）
	AbilityHostGit             = "host.git@v1"              // 授权仓库 Git 摘要、Diff、Worktree 拓扑与宿主审批写操作能力（uses）
	AbilityHostProject         = "host.project@v1"          // 当前授权虚拟项目多仓拓扑只读能力（uses）
	AbilityHostUsage           = "host.usage@v1"            // 授权用量聚合、配额窗口只读与限流刷新能力（uses）
	AbilityHostCatalog         = "host.catalog@v1"          // 宿主只读生态目录（模型缓存、Skill、MCP 摘要、后台任务状态）（uses）
	AbilityHostEvents          = "host.events@v1"           // 统一作用域事件订阅路由器能力（uses）
	AbilityCommandSlash        = "command.slash@v1"         // 原生斜杠命令命名空间扩展能力（provides）
	AbilityContextMention      = "context.mention@v1"       // 原生 @ 补全外部资源候选扩展能力（provides）
	AbilityGitCommitMessage    = "git.commit_message@v1"    // Git 提交说明草稿生成扩展能力（provides）

	// 产物子系统开放 Ability（spec/0005 §4.3 · design/0071）。
	AbilityArtifactType = "artifact.type@v1" // 插件注册自定义产物类型校验/Diff/迁移/导出扩展能力（provides）
	AbilityHostArtifact = "host.artifact@v1" // 插件在授权作用域内全 Unary 分页读写产物与评论的能力（uses）

	// 一等通用插件账号与认证中心开放 Ability（spec/0005 §4.4 · design/0078 v2）。
	AbilityHostAuth = "host.auth@v1" // 插件管理脱敏账号元信息并原子写入 0600 隔离凭据库的能力（uses）

	// 独立窗口与自由悬浮表面开放 Ability（spec/0005 §4.5 · design/0091）。
	AbilityUIWindow   = "ui.window@v1"   // 插件声明独立可拖拽自由面板（panel）或无边框透明悬浮窗（overlay）蓝图的能力标识（provides）
	AbilityHostWindow = "host.window@v1" // 插件动态打开、更新、关闭与列举本插件独立窗口的宿主回调能力标识（uses）
)

// 独立窗口预设与模式常量（对齐 design/0091）。
const (
	WindowPresetPanel         = "panel"            // 独立可缩放可聚焦新界面面板窗口
	WindowPresetOverlay       = "overlay"          // 无边框全透明紧凑悬浮挂件窗口
	WindowChromeStandard      = "standard"         // 宿主渲染 36px 身份顶栏模式
	WindowChromeFrameless     = "frameless"        // 无框画布配右上角不可遮挡安全胶囊模式
	WindowClickThroughNone    = "none"             // 常规鼠标命中，不做穿透
	WindowClickThroughRegions = "regions"          // 静态交互矩形区域外透明穿透
	WindowClickThroughDynamic = "dynamic_hit_test" // 动态位图或实时点测像素级穿透
)

// ==============================
// 握手编码解析与 SDUI 布局哈希
// ==============================

// FormatHandshakeLine 按规范格式生成插件启动时向标准输出打印的首行握手串。
// 返回格式固定为 "VERDOR_PLUGIN|<ProtocolVersion>|grpc|<transport>|<endpoint>"，
// 不对输入做额外空白裁剪。
func FormatHandshakeLine(transport, endpoint string) string {
	return fmt.Sprintf("%s|%d|grpc|%s|%s", HandshakePrefix, ProtocolVersion, transport, endpoint)
}

// ParseHandshakeLine 解析插件首行 stdout 握手串，提取协议版本号、传输方式与监听端点。
//
// 输入会被先执行两端空白裁剪并按 "|" 切分为 5 段；当协议前缀不为 [HandshakePrefix]、
// 协议栈不为 "grpc"、协议版本不是正整数、或 transport 与 endpoint 任意为空时返回错误。
func ParseHandshakeLine(line string) (protocolVersion uint32, transport string, endpoint string, err error) {
	parts := strings.Split(strings.TrimSpace(line), "|")
	if len(parts) != 5 || parts[0] != HandshakePrefix || parts[2] != "grpc" {
		return 0, "", "", fmt.Errorf("invalid plugin handshake line %q", line)
	}
	var ver uint32
	if _, scanErr := fmt.Sscanf(parts[1], "%d", &ver); scanErr != nil || ver == 0 {
		return 0, "", "", fmt.Errorf("invalid plugin protocol version %q", parts[1])
	}
	transport = strings.TrimSpace(parts[3])
	endpoint = strings.TrimSpace(parts[4])
	if transport == "" || endpoint == "" {
		return 0, "", "", fmt.Errorf("handshake transport and endpoint are required")
	}
	return ver, transport, endpoint, nil
}

// ComputeLayoutHash 对 ViewDocument 的结构骨架计算确定性 SHA-256 十六进制摘要。
//
// 该摘要仅覆盖 view_id、root 节点树及 footer_actions 的布局骨架字段，
// 刻意忽略 data_rev、title、subtitle、state_json、节点 text、action_payload_json
// 与 props_json 等动态数据，用于驱动 [Server.GetView] 的布局缓存协商。
// 若 doc 为 nil，则返回空字符串。
func ComputeLayoutHash(doc *pluginv1.ViewDocument) string {
	if doc == nil {
		return ""
	}
	payload := viewSkeletonPayload{
		ViewID: doc.GetViewId(),
		Root:   buildViewSkeletonNode(doc.GetRoot()),
	}
	for _, f := range doc.GetFooterActions() {
		payload.Footer = append(payload.Footer, buildViewSkeletonNode(f))
	}
	raw, _ := json.Marshal(payload)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// ==============================
// 私有布局骨架辅助结构
// ==============================

type viewSkeletonPayload struct {
	ViewID string             `json:"view_id"`          // 视图唯一标识
	Root   viewSkeletonNode   `json:"root"`             // 根节点结构骨架
	Footer []viewSkeletonNode `json:"footer,omitempty"` // 页脚动作按钮结构骨架列表
}

type viewSkeletonNode struct {
	ID           string             `json:"id"`                      // 节点唯一标识
	Kind         string             `json:"kind"`                    // 节点语义组件类型
	Label        string             `json:"label,omitempty"`         // 控件展示标签
	Tone         string             `json:"tone,omitempty"`          // 语义色调角色
	Surface      string             `json:"surface,omitempty"`       // 语义表面层级角色
	StateKey     string             `json:"state_key,omitempty"`     // 绑定的状态键路径
	VisibleWhen  string             `json:"visible_when,omitempty"`  // 可见性白名单表达式
	DisabledWhen string             `json:"disabled_when,omitempty"` // 禁用状态白名单表达式
	ActionID     string             `json:"action_id,omitempty"`     // 绑定动作标识
	ActionKind   string             `json:"action_kind,omitempty"`   // 绑定动作调度类型
	Children     []viewSkeletonNode `json:"children,omitempty"`      // 子节点骨架切片
}

func buildViewSkeletonNode(n *pluginv1.ViewNode) viewSkeletonNode {
	if n == nil {
		return viewSkeletonNode{}
	}
	out := viewSkeletonNode{
		ID:           n.GetId(),
		Kind:         n.GetKind(),
		Label:        n.GetLabel(),
		Tone:         n.GetTone(),
		Surface:      n.GetSurface(),
		StateKey:     n.GetStateKey(),
		VisibleWhen:  n.GetVisibleWhen(),
		DisabledWhen: n.GetDisabledWhen(),
		ActionID:     n.GetActionId(),
		ActionKind:   n.GetActionKind(),
	}
	for _, ch := range n.GetChildren() {
		out.Children = append(out.Children, buildViewSkeletonNode(ch))
	}
	return out
}
