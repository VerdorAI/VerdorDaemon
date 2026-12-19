package transport

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func reserveFreeLoopbackAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve loopback port: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func TestWebhookServerControllerLifecycleAndIsolation(t *testing.T) {
	ctx := context.Background()
	var hits atomic.Int32
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/webhooks/v1/automations/") {
			hits.Add(1)
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"accepted":true}`))
			return
		}
		http.NotFound(w, r)
	})

	ctrl := NewWebhookServerController(handler)
	t.Cleanup(func() {
		_ = ctrl.Close(context.Background())
	})

	// 1. 默认关闭，不监听任何端口，幂等关闭不报错。
	if ctrl.Running() || ctrl.Addr() != "" {
		t.Fatalf("expected controller closed by default, running=%v addr=%q", ctrl.Running(), ctrl.Addr())
	}
	if err := ctrl.Reconcile(ctx, false, ""); err != nil {
		t.Fatalf("idempotent Reconcile(false) failed: %v", err)
	}

	// 2. 动态开启并默认绑定回环端口。
	if err := ctrl.Reconcile(ctx, true, ""); err != nil {
		t.Fatalf("enable webhook server: %v", err)
	}
	addr1 := ctrl.Addr()
	if !ctrl.Running() || !strings.HasPrefix(addr1, "127.0.0.1:") {
		t.Fatalf("expected loopback addr, running=%v addr=%q", ctrl.Running(), addr1)
	}

	// 同配置重复 Reconcile 幂等且不重绑端口。
	if err := ctrl.Reconcile(ctx, true, DefaultWebhookListenAddr); err != nil {
		t.Fatalf("idempotent Reconcile(true) failed: %v", err)
	}
	if ctrl.Addr() != addr1 {
		t.Fatalf("expected unchanged addr %q, got %q", addr1, ctrl.Addr())
	}

	client := &http.Client{Timeout: 2 * time.Second}

	// 3. 合法 Webhook 路由仅到达挂载的 Webhook Handler。
	resp, err := client.Post("http://"+addr1+"/webhooks/v1/automations/sched-1", "application/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatalf("POST webhook endpoint: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted || hits.Load() != 1 || !strings.Contains(string(body), `"accepted":true`) {
		t.Fatalf("unexpected webhook response: code=%d hits=%d body=%s", resp.StatusCode, hits.Load(), string(body))
	}

	// 控制面 RPC 路径在此监听器上物理不存在（返回 404，绝不暴露 verdor.core.v1）。
	ctrlResp, err := client.Post("http://"+addr1+"/verdor.core.v1.NodeService/Handshake", "application/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatalf("POST control-plane route: %v", err)
	}
	_ = ctrlResp.Body.Close()
	if ctrlResp.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 on control-plane path, got %d", ctrlResp.StatusCode)
	}

	// 4. 关闭后地址清空、连接被拒且端口完全释放。
	if err := ctrl.Reconcile(ctx, false, ""); err != nil {
		t.Fatalf("disable webhook server: %v", err)
	}
	if ctrl.Running() || ctrl.Addr() != "" {
		t.Fatalf("expected stopped state after disable, running=%v addr=%q", ctrl.Running(), ctrl.Addr())
	}
	if _, dialErr := net.DialTimeout("tcp", addr1, 300*time.Millisecond); dialErr == nil {
		t.Fatalf("expected port %q to refuse connections after shutdown", addr1)
	}
	// 验证系统已释放端口，可立即重新绑定。
	rebindLn, err := net.Listen("tcp", addr1)
	if err != nil {
		t.Fatalf("expected port %q released after Close, listen failed: %v", addr1, err)
	}
	_ = rebindLn.Close()
}

func TestWebhookServerControllerHotRebindAndNilHandler(t *testing.T) {
	ctx := context.Background()

	// nil handler 启用时应显式拒绝。
	nilCtrl := NewWebhookServerController(nil)
	if err := nilCtrl.Reconcile(ctx, true, ""); !errors.Is(err, contracts.ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for nil handler, got %v", err)
	}

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusAccepted)
	})
	ctrl := NewWebhookServerController(handler)
	t.Cleanup(func() {
		_ = ctrl.Close(context.Background())
	})

	addrA := reserveFreeLoopbackAddr(t)
	addrB := reserveFreeLoopbackAddr(t)
	if addrA == addrB {
		addrB = reserveFreeLoopbackAddr(t)
	}

	if err := ctrl.Reconcile(ctx, true, addrA); err != nil {
		t.Fatalf("bind addrA %q: %v", addrA, err)
	}
	if ctrl.Addr() != addrA {
		t.Fatalf("expected bound addrA %q, got %q", addrA, ctrl.Addr())
	}

	// 切换监听地址触发优雅停旧 + 绑定新地址。
	if err := ctrl.Reconcile(ctx, true, addrB); err != nil {
		t.Fatalf("rebind to addrB %q: %v", addrB, err)
	}
	if ctrl.Addr() != addrB {
		t.Fatalf("expected bound addrB %q, got %q", addrB, ctrl.Addr())
	}

	// 旧地址已释放拒绝连接，新地址正常响应。
	if _, dialErr := net.DialTimeout("tcp", addrA, 300*time.Millisecond); dialErr == nil {
		t.Fatalf("expected old addr %q closed after rebind", addrA)
	}
	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Post("http://"+addrB+"/webhooks/v1/automations/sched-2", "application/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatalf("POST new addrB %q: %v", addrB, err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("expected 202 from new addrB, got %d", resp.StatusCode)
	}

	if err := ctrl.Close(ctx); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	// 重复 Close 幂等。
	if err := ctrl.Close(ctx); err != nil {
		t.Fatalf("second Close failed: %v", err)
	}
}
