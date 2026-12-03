package plugin

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	pluginv1 "github.com/zephyr-agentic/ZephyrDaemon/gen/verdor/plugin/v1"
	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/pkg/pluginsdk"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// ==============================
// 导出回调依赖接口与会话鉴权上下文
// ==============================

// NoticePublisher 广播插件生命周期变更、UI 副作用指令以及 SDUI 局部视图补丁通知。
type NoticePublisher interface {
	// PublishPluginStateChanged 广播插件信任、启用状态或熔断变更通知。
	PublishPluginStateChanged(*corev1.PluginStateChangedNotice)

	// PublishPluginUiEffect 广播由插件触发的客户端页签、面板展开、刷新或吐司提示指令。
	PublishPluginUiEffect(*corev1.PluginUiEffectNotice)

	// PublishPluginViewPatched 广播由插件推送的增量 SDUI 节点补丁事件。
	PublishPluginViewPatched(*corev1.PluginViewPatchedNotice)
}

// SessionPromptSink 将已获授权的插件会话提示词投递至核心会话运行池。
type SessionPromptSink interface {
	// SendPluginSessionPrompt 向目标会话投递提示词或仅引用的引用内容并返回回合 ID。
	SendPluginSessionPrompt(ctx context.Context, pluginID, sessionID, prompt string, mentions []string, quoteOnly bool) (string, error)
}

// PluginSessionAuth 描述绑定至单个运行中插件令牌或 WASM 调用上下文的权限上下文。
type PluginSessionAuth struct {
	PluginID           string    // 所属插件的唯一标识符
	WorkspaceRoot      string    // 关联的工作区根路径；全局或内置插件为空
	DataDir            string    // 分配给该插件的隔离持久化数据目录
	Manifest           *Manifest // 解析并验证完成的插件清单快照
	GrantedPermissions []string  // 当前生效且经用户授予的细粒度权限集合
}

// HostCallbackOption 用于定制 [HostCallbackHub]（主要用于隔离单元测试）。
type HostCallbackOption func(*HostCallbackHub)

// WithCallbackHTTPClientForTest 覆盖 HttpFetch 使用的底层 HTTP 客户端，仅用于测试。
func WithCallbackHTTPClientForTest(client *http.Client) HostCallbackOption {
	return func(h *HostCallbackHub) {
		h.httpClient = client
	}
}

// WithCallbackAllowPrivateForTest 放宽 SSRF 主机与 IP 拦截限制，仅用于访问本地 httptest 服务。
func WithCallbackAllowPrivateForTest() HostCallbackOption {
	return func(h *HostCallbackHub) {
		h.allowPrivate = true
	}
}

// ==============================
// 导出宿主回调中心与令牌生命周期管理
// ==============================

// HostCallbackHub 在本地 Unix 域套接字上为 gRPC 插件子进程提供 HostCallbackService 服务，
// 同时向进程内 [WasmRuntime] 暴露完全一致的 `*ForAuth` 权限检查入口。
type HostCallbackHub struct {
	pluginv1.UnimplementedHostCallbackServiceServer // 嵌入默认未实现桩以保障前向兼容

	notices      NoticePublisher   // 广播 UI 副作用与视图补丁的通知发布器
	promptSink   SessionPromptSink // 可选的插件会话提示词投递接收器
	httpClient   *http.Client      // 代理插件 HTTP 请求的安全客户端
	allowPrivate bool              // 测试专用的私网访问豁免开关

	mu         sync.RWMutex                  // 保护令牌表与 UDS 监听生命周期字段的互斥锁
	tokens     map[string]*PluginSessionAuth // 活跃回调令牌到会话权限上下文的映射
	endpoint   string                        // 对外暴露的 unix:// 监听端点地址
	listener   net.Listener                  // 本地 Unix 域套接字监听器
	grpcServer *grpc.Server                  // 承载 HostCallbackService 的 gRPC 服务端实例
	sockPath   string                        // UDS 套接字文件路径，关闭时自动清理
}

// NewHostCallbackHub 构造 [HostCallbackHub] 实例；如需向外部 gRPC 子进程暴露服务，
// 调用方或 [GrpcSupervisor] 需随后调用 [HostCallbackHub.Start]。
func NewHostCallbackHub(notices NoticePublisher, promptSink SessionPromptSink, opts ...HostCallbackOption) *HostCallbackHub {
	h := &HostCallbackHub{
		notices:    notices,
		promptSink: promptSink,
		tokens:     make(map[string]*PluginSessionAuth),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(h)
		}
	}
	if h.httpClient == nil {
		h.httpClient = buildSafeCallbackHTTPClient(h.allowPrivate)
	}
	return h
}

// Start 在 socketDir 中绑定本地 Unix 域套接字并启动 HostCallbackService；
// 若已启动则幂等返回既有 endpoint。
func (h *HostCallbackHub) Start(socketDir string) (string, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.endpoint != "" {
		return h.endpoint, nil
	}
	if strings.TrimSpace(socketDir) == "" {
		socketDir = os.TempDir()
	}
	if err := os.MkdirAll(socketDir, 0o700); err != nil {
		return "", fmt.Errorf("create host callback socket dir: %w", err)
	}

	var randBytes [6]byte
	_, _ = rand.Read(randBytes[:])
	sockPath := filepath.Join(socketDir, fmt.Sprintf("hc-%s.sock", hex.EncodeToString(randBytes[:])))
	_ = os.Remove(sockPath)

	lis, err := net.Listen("unix", sockPath)
	if err != nil {
		return "", fmt.Errorf("listen host callback unix %s: %w", sockPath, err)
	}
	_ = os.Chmod(sockPath, 0o600)

	srv := grpc.NewServer(
		grpc.MaxRecvMsgSize(16*1024*1024),
		grpc.MaxSendMsgSize(16*1024*1024),
	)
	pluginv1.RegisterHostCallbackServiceServer(srv, h)
	go func() {
		_ = srv.Serve(lis)
	}()

	h.listener = lis
	h.grpcServer = srv
	h.sockPath = sockPath
	h.endpoint = "unix://" + sockPath
	return h.endpoint, nil
}

// Endpoint 返回当前监听的本地回调端点地址（尚未调用 Start 时返回空字符串）。
func (h *HostCallbackHub) Endpoint() string {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.endpoint
}

// Close 停止本地回调 gRPC 服务、清空所有已签发令牌并移除 UDS 套接字文件。
func (h *HostCallbackHub) Close() error {
	h.mu.Lock()
	srv := h.grpcServer
	lis := h.listener
	sock := h.sockPath
	h.grpcServer = nil
	h.listener = nil
	h.sockPath = ""
	h.endpoint = ""
	h.tokens = make(map[string]*PluginSessionAuth)
	h.mu.Unlock()

	if srv != nil {
		srv.Stop()
	}
	if lis != nil {
		_ = lis.Close()
	}
	if sock != "" {
		_ = os.Remove(sock)
	}
	return nil
}

// IssueToken 为 auth 签发 256 位随机十六进制回调令牌，用于校验来自 gRPC 子进程的入站请求。
func (h *HostCallbackHub) IssueToken(auth *PluginSessionAuth) (string, error) {
	if auth == nil || auth.Manifest == nil {
		return "", errors.New("plugin session auth requires manifest")
	}
	var raw [32]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("generate plugin token: %w", err)
	}
	tok := hex.EncodeToString(raw[:])
	cp := *auth
	cp.GrantedPermissions = append([]string(nil), auth.GrantedPermissions...)

	h.mu.Lock()
	h.tokens[tok] = &cp
	h.mu.Unlock()
	return tok, nil
}

// RevokeToken 吊销指定的插件回调令牌；传入空串时静默返回。
func (h *HostCallbackHub) RevokeToken(token string) {
	if token == "" {
		return
	}
	h.mu.Lock()
	delete(h.tokens, token)
	h.mu.Unlock()
}

// HttpFetch 校验 gRPC 入站令牌后委托 [HostCallbackHub.HttpFetchForAuth] 执行受控 HTTP 代理请求。
func (h *HostCallbackHub) HttpFetch(ctx context.Context, req *pluginv1.HttpFetchRequest) (*pluginv1.HttpFetchResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.HttpFetchForAuth(ctx, auth, req)
}

// GetSecret 校验 gRPC 入站令牌后委托 [HostCallbackHub.GetSecretForAuth] 读取插件隔离密钥。
func (h *HostCallbackHub) GetSecret(ctx context.Context, req *pluginv1.GetSecretRequest) (*pluginv1.GetSecretResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.GetSecretForAuth(ctx, auth, req)
}

// GetSetting 校验 gRPC 入站令牌后委托 [HostCallbackHub.GetSettingForAuth] 读取插件配置项。
func (h *HostCallbackHub) GetSetting(ctx context.Context, req *pluginv1.GetSettingRequest) (*pluginv1.GetSettingResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.GetSettingForAuth(ctx, auth, req)
}

// EmitUiEffect 校验 gRPC 入站令牌后委托 [HostCallbackHub.EmitUiEffectForAuth] 广播界面副作用与补丁。
func (h *HostCallbackHub) EmitUiEffect(ctx context.Context, req *pluginv1.EmitUiEffectRequest) (*pluginv1.EmitUiEffectResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.EmitUiEffectForAuth(ctx, auth, req)
}

// SendSessionPrompt 校验 gRPC 入站令牌后委托 [HostCallbackHub.SendSessionPromptForAuth] 向会话投递提示词。
func (h *HostCallbackHub) SendSessionPrompt(ctx context.Context, req *pluginv1.SendSessionPromptRequest) (*pluginv1.SendSessionPromptResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.SendSessionPromptForAuth(ctx, auth, req)
}

// ==============================
// 私有入站鉴权与权限判定辅助
// ==============================

func (a *PluginSessionAuth) hasAbilityAndPermission(ability, perm string) bool {
	if a == nil || a.Manifest == nil {
		return false
	}
	if !a.Manifest.HasUsedAbility(ability) {
		return false
	}
	if perm == "" {
		return true
	}
	return a.Manifest.HasPermission(perm) && slices.Contains(a.GrantedPermissions, perm)
}

func (h *HostCallbackHub) authenticateContext(ctx context.Context) (*PluginSessionAuth, error) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return nil, status.Error(codes.Unauthenticated, "missing plugin callback metadata")
	}
	vals := md.Get(pluginsdk.MetadataPluginToken)
	if len(vals) == 0 || strings.TrimSpace(vals[0]) == "" {
		return nil, status.Error(codes.Unauthenticated, "missing x-verdor-plugin-token")
	}
	h.mu.RLock()
	auth := h.tokens[vals[0]]
	h.mu.RUnlock()
	if auth == nil {
		return nil, status.Error(codes.Unauthenticated, "invalid or revoked plugin token")
	}
	return auth, nil
}
