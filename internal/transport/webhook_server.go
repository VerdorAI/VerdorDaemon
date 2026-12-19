package transport

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出常量与独立 Webhook HTTP 监听控制器
// ==============================

// DefaultWebhookListenAddr 是用户开启通用 Webhook 监听但未显式指定地址时的默认回环绑定地址。
const DefaultWebhookListenAddr = "127.0.0.1:0"

// WebhookServerController 管理独立于 verdor.core.v1 控制面的通用 Webhook HTTP 监听器生命周期。
// 该控制器默认关闭，仅挂载调用方传入的纯 Webhook [http.Handler]，绝不暴露任何 gRPC/Connect 控制面服务，
// 支持按配置幂等开启、关闭与监听地址热重绑。
type WebhookServerController struct {
	handler http.Handler

	opMu           sync.Mutex // 串行化 Reconcile 与 Close 生命周期状态变更
	stateMu        sync.RWMutex
	srv            *http.Server
	configuredAddr string
	boundAddr      string
	done           chan struct{}
}

// NewWebhookServerController 构造默认关闭的独立 Webhook HTTP 监听控制器。
func NewWebhookServerController(handler http.Handler) *WebhookServerController {
	return &WebhookServerController{
		handler: handler,
	}
}

// Reconcile 按目标启停状态与监听地址收敛 Webhook HTTP 监听器：
//   - enabled=false：若正在运行则优雅停机并释放端口，否则幂等返回 nil；
//   - enabled=true：未指定 listenAddr 时默认绑定 [DefaultWebhookListenAddr]；
//     目标地址未变化且已在运行时幂等返回 nil；地址变化时先优雅关闭旧监听再绑定新监听。
func (c *WebhookServerController) Reconcile(ctx context.Context, enabled bool, listenAddr string) error {
	if c == nil {
		return fmt.Errorf("%w: webhook server controller is nil", contracts.ErrInvalidArgument)
	}
	c.opMu.Lock()
	defer c.opMu.Unlock()

	if !enabled {
		return c.stopLocked(ctx)
	}
	if c.handler == nil {
		return fmt.Errorf("%w: webhook handler is required", contracts.ErrInvalidArgument)
	}

	targetAddr := strings.TrimSpace(listenAddr)
	if targetAddr == "" {
		targetAddr = DefaultWebhookListenAddr
	}

	c.stateMu.RLock()
	alreadyRunning := c.srv != nil
	sameAddr := alreadyRunning && (c.configuredAddr == targetAddr || c.boundAddr == targetAddr)
	c.stateMu.RUnlock()
	if sameAddr {
		return nil
	}

	if alreadyRunning {
		if err := c.stopLocked(ctx); err != nil {
			return fmt.Errorf("transport: stop previous webhook server before rebind: %w", err)
		}
	}

	if ctx == nil {
		ctx = context.Background()
	}
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", targetAddr)
	if err != nil {
		return fmt.Errorf("transport: listen webhook server on %q: %w", targetAddr, err)
	}

	srv := &http.Server{
		Handler:           c.handler,
		ReadHeaderTimeout: webhookReadHeaderTimeout,
		ReadTimeout:       webhookReadTimeout,
		WriteTimeout:      webhookWriteTimeout,
		IdleTimeout:       webhookIdleTimeout,
		MaxHeaderBytes:    webhookMaxHeaderBytes,
	}
	done := make(chan struct{})
	boundAddr := ln.Addr().String()

	c.stateMu.Lock()
	c.srv = srv
	c.configuredAddr = targetAddr
	c.boundAddr = boundAddr
	c.done = done
	c.stateMu.Unlock()

	go func(s *http.Server, l net.Listener, ch chan struct{}, addr string) {
		defer close(ch)
		if serveErr := s.Serve(l); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			slog.Warn("webhook HTTP server exited unexpectedly", "addr", addr, "error", serveErr)
		}
	}(srv, ln, done, boundAddr)

	return nil
}

// Addr 返回当前实际监听地址（如 `127.0.0.1:54321`）；未运行时返回空字符串。
func (c *WebhookServerController) Addr() string {
	if c == nil {
		return ""
	}
	c.stateMu.RLock()
	defer c.stateMu.RUnlock()
	return c.boundAddr
}

// Running 返回独立 Webhook HTTP 监听器当前是否处于运行监听态。
func (c *WebhookServerController) Running() bool {
	if c == nil {
		return false
	}
	c.stateMu.RLock()
	defer c.stateMu.RUnlock()
	return c.srv != nil
}

// Close 优雅停止当前运行的 Webhook HTTP 监听器并等待端口释放；重复调用安全幂等。
func (c *WebhookServerController) Close(ctx context.Context) error {
	if c == nil {
		return nil
	}
	c.opMu.Lock()
	defer c.opMu.Unlock()
	return c.stopLocked(ctx)
}

// ==============================
// 私有默认超时与停机辅助
// ==============================

const (
	webhookReadHeaderTimeout = 5 * time.Second
	webhookReadTimeout       = 10 * time.Second
	webhookWriteTimeout      = 10 * time.Second
	webhookIdleTimeout       = 30 * time.Second
	webhookShutdownFallback  = 5 * time.Second
	webhookMaxHeaderBytes    = 64 * 1024
)

func (c *WebhookServerController) stopLocked(ctx context.Context) error {
	c.stateMu.Lock()
	srv := c.srv
	done := c.done
	c.srv = nil
	c.configuredAddr = ""
	c.boundAddr = ""
	c.done = nil
	c.stateMu.Unlock()

	if srv == nil {
		return nil
	}

	if ctx == nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(context.Background(), webhookShutdownFallback)
		defer cancel()
	}

	err := srv.Shutdown(ctx)
	if err != nil {
		_ = srv.Close()
	}
	if done != nil {
		<-done
	}
	return err
}
