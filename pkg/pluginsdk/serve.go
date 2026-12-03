package pluginsdk

import (
	"errors"
	"fmt"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	pluginv1 "github.com/zephyr-agentic/ZephyrDaemon/gen/verdor/plugin/v1"
	"google.golang.org/grpc"
)

// ==============================
// 进程启动与生命周期入口
// ==============================

// Serve 校验魔术 Cookie 环境变量并启动本地 gRPC 插件进程主循环。
//
// 该函数按以下顺序执行并在退出时释放底层资源：
//
//   - 校验 [EnvMagicCookie] 是否匹配配置值（缺省为 [DefaultMagicCookieValue]），
//     校验失败时向 [ServeConfig.Stderr] 输出提示并返回错误；
//   - 根据 [EnvTransport] 绑定 UDS（默认）或回环 TCP 监听地址，并在退出时移除自动创建的套接字文件；
//   - 注册收发消息上限均为 16 MiB 的 gRPC 服务实例，并向 [ServeConfig.Stdout] 写入首行握手串；
//   - 阻塞直到服务退出或收到 SIGTERM / SIGINT 信号，随后尝试在 3 秒内优雅停止 gRPC 服务，超时则强制终止。
func Serve(cfg ServeConfig) error {
	stdout := cfg.Stdout
	if stdout == nil {
		stdout = os.Stdout
	}
	stderr := cfg.Stderr
	if stderr == nil {
		stderr = os.Stderr
	}

	expectedCookie := cfg.MagicCookie
	if expectedCookie == "" {
		expectedCookie = DefaultMagicCookieValue
	}
	if os.Getenv(EnvMagicCookie) != expectedCookie {
		_, _ = fmt.Fprintln(stderr, "This binary is a Verdor plugin and must be launched by VerdorDaemon.")
		return errors.New("missing or mismatched VERDOR_PLUGIN_MAGIC_COOKIE")
	}

	lis, transportKind, endpoint, cleanupSock, err := listenPluginEndpoint(cfg.PluginID)
	if err != nil {
		return err
	}
	defer func() {
		_ = lis.Close()
		if cleanupSock != "" {
			_ = os.Remove(cleanupSock)
		}
	}()

	srv := NewServer(cfg)
	defer srv.Close()

	grpcServer := grpc.NewServer(
		grpc.MaxRecvMsgSize(16*1024*1024),
		grpc.MaxSendMsgSize(16*1024*1024),
	)
	pluginv1.RegisterVerdorPluginServiceServer(grpcServer, srv)

	serveErrCh := make(chan error, 1)
	go func() {
		serveErrCh <- grpcServer.Serve(lis)
	}()

	if _, err := fmt.Fprintln(stdout, FormatHandshakeLine(transportKind, endpoint)); err != nil {
		grpcServer.Stop()
		return fmt.Errorf("write handshake line: %w", err)
	}

	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
	defer signal.Stop(sigCh)

	select {
	case err := <-serveErrCh:
		return err
	case <-sigCh:
		done := make(chan struct{})
		go func() {
			grpcServer.GracefulStop()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			grpcServer.Stop()
		}
		return nil
	}
}

// ==============================
// 私有传输监听辅助函数
// ==============================

func listenPluginEndpoint(pluginID string) (lis net.Listener, transportKind, endpoint, cleanupSock string, err error) {
	transportKind = strings.ToLower(strings.TrimSpace(os.Getenv(EnvTransport)))
	if transportKind == "" {
		transportKind = "unix"
	}

	switch transportKind {
	case "unix":
		sockDir := strings.TrimSpace(os.Getenv(EnvSocketDir))
		if sockDir == "" {
			sockDir = os.TempDir()
		}
		if mkErr := os.MkdirAll(sockDir, 0o700); mkErr != nil {
			return nil, "", "", "", fmt.Errorf("create socket dir %q: %w", sockDir, mkErr)
		}
		endpoint = filepath.Join(sockDir, fmt.Sprintf("p-%s-%d.sock", buildSafePluginSlug(pluginID), os.Getpid()))
		_ = os.Remove(endpoint)
		lis, err = net.Listen("unix", endpoint)
		if err != nil {
			return nil, "", "", "", fmt.Errorf("listen unix %s: %w", endpoint, err)
		}
		_ = os.Chmod(endpoint, 0o600)
		return lis, transportKind, endpoint, endpoint, nil
	case "tcp":
		lis, err = net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return nil, "", "", "", fmt.Errorf("listen loopback tcp: %w", err)
		}
		return lis, transportKind, lis.Addr().String(), "", nil
	default:
		return nil, "", "", "", fmt.Errorf("unsupported VERDOR_PLUGIN_TRANSPORT %q", transportKind)
	}
}

func buildSafePluginSlug(pluginID string) string {
	safeID := strings.Map(func(r rune) rune {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' {
			return r
		}
		return '-'
	}, strings.ToLower(pluginID))
	if len(safeID) > 16 {
		return safeID[:16]
	}
	return safeID
}
