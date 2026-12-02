package pluginsdk

import (
	"context"
	"fmt"
	"net"
	"strings"

	pluginv1 "github.com/zephyr-agentic/ZephyrDaemon/gen/verdor/plugin/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

// HostClient wraps HostCallbackService with automatic per-session plugin token injection.
type HostClient struct {
	conn   *grpc.ClientConn
	client pluginv1.HostCallbackServiceClient
	token  string
}

// DialHostCallback connects to VerdorDaemon's local HostCallbackService endpoint.
// Supported endpoint formats: "unix:///path/to.sock", "unix:/path/to.sock",
// "/path/to.sock", or "tcp://127.0.0.1:port" / "127.0.0.1:port".
func DialHostCallback(endpoint, token string) (*HostClient, error) {
	ep := strings.TrimSpace(endpoint)
	if ep == "" {
		return nil, fmt.Errorf("host callback endpoint is empty")
	}

	var (
		target string
		opts   []grpc.DialOption
	)
	opts = append(opts, grpc.WithTransportCredentials(insecure.NewCredentials()))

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

// NewHostClient wraps an existing HostCallbackServiceClient (useful in unit tests).
func NewHostClient(client pluginv1.HostCallbackServiceClient, token string) *HostClient {
	return &HostClient{client: client, token: token}
}

// Close closes the underlying gRPC connection if owned by HostClient.
func (c *HostClient) Close() error {
	if c == nil || c.conn == nil {
		return nil
	}
	return c.conn.Close()
}

func (c *HostClient) withToken(ctx context.Context) context.Context {
	if c == nil || c.token == "" {
		return ctx
	}
	return metadata.AppendToOutgoingContext(ctx, MetadataPluginToken, c.token)
}

// HttpFetch proxies an outbound HTTP request through VerdorDaemon's SSRF-guarded client.
func (c *HostClient) HttpFetch(ctx context.Context, req *pluginv1.HttpFetchRequest) (*pluginv1.HttpFetchResponse, error) {
	if c == nil || c.client == nil {
		return nil, fmt.Errorf("host callback client is not connected")
	}
	return c.client.HttpFetch(c.withToken(ctx), req)
}

// GetSecret fetches a secret scoped strictly to this plugin's namespace and declared permissions.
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

// GetSetting fetches a plugin-scoped non-secret setting serialized as JSON.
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

// EmitUiEffect pushes a UI effect or incremental ViewPatch to connected clients via NoticeService.
func (c *HostClient) EmitUiEffect(ctx context.Context, req *pluginv1.EmitUiEffectRequest) error {
	if c == nil || c.client == nil {
		return fmt.Errorf("host callback client is not connected")
	}
	_, err := c.client.EmitUiEffect(c.withToken(ctx), req)
	return err
}

// SendSessionPrompt injects a quote or starts a new AI turn when authorized with session:send.
func (c *HostClient) SendSessionPrompt(ctx context.Context, req *pluginv1.SendSessionPromptRequest) (*pluginv1.SendSessionPromptResponse, error) {
	if c == nil || c.client == nil {
		return nil, fmt.Errorf("host callback client is not connected")
	}
	return c.client.SendSessionPrompt(c.withToken(ctx), req)
}
