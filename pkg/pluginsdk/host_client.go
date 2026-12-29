package pluginsdk

import (
	"context"
	"fmt"
	"net"
	"strings"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

// ==============================
// 宿主回调客户端与生命周期
// ==============================

// HostClient 封装 HostCallbackService 客户端，在每次出站 RPC
// 中自动注入会话级插件鉴权令牌（键名见 [MetadataPluginToken]）。
type HostClient struct {
	conn   *grpc.ClientConn                   // 由 DialHostCallback 建立并归属本实例的 gRPC 连接，包装注入桩时为 nil
	client pluginv1.HostCallbackServiceClient // 底层 gRPC 宿主回调服务存根
	token  string                             // 当前会话分配的插件回调鉴权令牌
}

// DialHostCallback 连接 VerdorDaemon 暴露的本地 HostCallbackService 回调端点。
//
// 支持的端点格式包括：
//
//   - "unix:///path/to.sock"、"unix:/path/to.sock" 或 "/path/to.sock"：通过本地 Unix Domain Socket 拨号；
//   - "tcp://127.0.0.1:port" 或 "127.0.0.1:port"：通过本地回环 TCP 拨号。
//
// 当 endpoint 裁剪空白后为空时返回错误。返回的 [HostClient] 持有底层 gRPC 连接，
// 调用方或 [Server.Close] 应在不再使用时调用 [HostClient.Close] 释放连接。
func DialHostCallback(endpoint, token string) (*HostClient, error) {
	ep := strings.TrimSpace(endpoint)
	if ep == "" {
		return nil, fmt.Errorf("host callback endpoint is empty")
	}

	var (
		target string
		opts   []grpc.DialOption
	)
	opts = append(opts,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithNoProxy(),
	)

	switch {
	case strings.HasPrefix(ep, "unix://"):
		sock := strings.TrimPrefix(ep, "unix://")
		target = "passthrough:///unix"
		opts = append(opts, grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", sock)
		}))
	case strings.HasPrefix(ep, "unix:"):
		sock := strings.TrimPrefix(ep, "unix:")
		target = "passthrough:///unix"
		opts = append(opts, grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", sock)
		}))
	case strings.HasPrefix(ep, "/"):
		sock := ep
		target = "passthrough:///unix"
		opts = append(opts, grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", sock)
		}))
	default:
		target = strings.TrimPrefix(ep, "tcp://")
	}

	conn, err := grpc.NewClient(target, opts...)
	if err != nil {
		return nil, fmt.Errorf("dial host callback %q: %w", endpoint, err)
	}
	return &HostClient{
		conn:   conn,
		client: pluginv1.NewHostCallbackServiceClient(conn),
		token:  token,
	}, nil
}

// NewHostClient 包装既有的 [pluginv1.HostCallbackServiceClient] 与鉴权令牌。
// 返回实例不持有外部连接，主要供单元测试注入桩或进程内内置插件直通宿主回调时使用。
func NewHostClient(client pluginv1.HostCallbackServiceClient, token string) *HostClient {
	return &HostClient{client: client, token: token}
}

type callHostClientContextKey struct{}

// WithCallHostClient 将本次调用专属的受控 [HostClient] 绑定到 ctx 中。
// 进程内内置插件及高并发单元测试可借此在单实例 [Server] 上按次隔离不同会话与项目的调用作用域。
func WithCallHostClient(ctx context.Context, host *HostClient) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if host == nil {
		return ctx
	}
	return context.WithValue(ctx, callHostClientContextKey{}, host)
}

// HostClientFromContext 提取通过 [WithCallHostClient] 绑定在 ctx 中的 [HostClient]；未绑定时返回 nil。
func HostClientFromContext(ctx context.Context) *HostClient {
	if ctx == nil {
		return nil
	}
	hc, _ := ctx.Value(callHostClientContextKey{}).(*HostClient)
	return hc
}

// Close 关闭由 [DialHostCallback] 建立并归属于本客户端的底层 gRPC 连接。
// 对 nil 接收器或由 [NewHostClient] 创建的不持有连接的实例安全返回 nil。
func (c *HostClient) Close() error {
	if c == nil || c.conn == nil {
		return nil
	}
	return c.conn.Close()
}

// ==============================
// 宿主受控回调方法
// ==============================

// HttpFetch 经由 VerdorDaemon 内置且受 SSRF 保护与域名白名单约束的代理发起出站 HTTP 请求。
// 插件须在 manifest.json 声明 [AbilityHostHTTP] 及对应 "network:<host>" 权限。
// 当 c 为 nil 或未绑定客户端时返回错误。
func (c *HostClient) HttpFetch(ctx context.Context, req *pluginv1.HttpFetchRequest) (*pluginv1.HttpFetchResponse, error) {
	if c == nil || c.client == nil {
		return nil, fmt.Errorf("host callback client is not connected")
	}
	return c.client.HttpFetch(c.withToken(ctx), req)
}

// GetSecret 读取严格限定于当前插件命名空间与授权列表的加密凭据。
// 插件须在 manifest.json 声明 [AbilityHostSecret] 及对应 "secret:<key>" 权限。
// 返回凭据明文、是否存在标记与调用错误；当 c 为 nil 或未绑定客户端时返回错误。
func (c *HostClient) GetSecret(ctx context.Context, key string) (string, bool, error) {
	if c == nil || c.client == nil {
		return "", false, fmt.Errorf("host callback client is not connected")
	}
	resp, err := c.client.GetSecret(c.withToken(ctx), &pluginv1.GetSecretRequest{Key: key})
	if err != nil {
		return "", false, err
	}
	return resp.GetValue(), resp.GetFound(), nil
}

// GetSetting 读取当前插件命名空间下以 JSON 字符串序列化的非密文配置项。
// 返回配置 JSON 文本、是否存在标记与调用错误；当 c 为 nil 或未绑定客户端时返回错误。
func (c *HostClient) GetSetting(ctx context.Context, key string) (string, bool, error) {
	if c == nil || c.client == nil {
		return "", false, fmt.Errorf("host callback client is not connected")
	}
	resp, err := c.client.GetSetting(c.withToken(ctx), &pluginv1.GetSettingRequest{Key: key})
	if err != nil {
		return "", false, err
	}
	return resp.GetValueJson(), resp.GetFound(), nil
}

// EmitUiEffect 经宿主 NoticeService 向已连接的多端客户端推送界面联动指令或增量 ViewPatch。
// 插件须声明 [AbilityHostUiEffect]；若请求开启 OpenTab，须额外拥有 "ui:open_tab" 权限。
// 当 c 为 nil 或未绑定客户端时返回错误。
func (c *HostClient) EmitUiEffect(ctx context.Context, req *pluginv1.EmitUiEffectRequest) error {
	if c == nil || c.client == nil {
		return fmt.Errorf("host callback client is not connected")
	}
	_, err := c.client.EmitUiEffect(c.withToken(ctx), req)
	return err
}

// SendSessionPrompt 向指定会话注入引用文本或直接启动一轮新的 AI 对话回合。
// 插件须声明 [AbilityHostSession]，且非仅引用（quote_only 为 false）的主动触发须具备 "session:send" 权限。
// 当 c 为 nil 或未绑定客户端时返回错误。
func (c *HostClient) SendSessionPrompt(ctx context.Context, req *pluginv1.SendSessionPromptRequest) (*pluginv1.SendSessionPromptResponse, error) {
	if c == nil || c.client == nil {
		return nil, fmt.Errorf("host callback client is not connected")
	}
	return c.client.SendSessionPrompt(c.withToken(ctx), req)
}

// ==============================
// 私有鉴权元数据注入
// ==============================

func (c *HostClient) withToken(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if c == nil || c.token == "" {
		return ctx
	}
	return metadata.AppendToOutgoingContext(ctx, MetadataPluginToken, c.token)
}
