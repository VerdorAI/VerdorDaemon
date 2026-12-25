package browser

import (
	"context"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestBrowserBridgeHubLosslessHandoffOnHigherGenerationWithInitialTabs(t *testing.T) {
	t.Parallel()

	hub := NewClientBridgeHub(BridgeHubOptions{
		ConfigManager: newStubBrowserConfigMgr(true, false),
	})

	// 1. 建立 generation=1 的旧连接并注册一个受控标签与一个空闲标签。
	ctx1, cancel1 := context.WithCancel(context.Background())
	stream1 := newFakeBrowserStream(ctx1)
	done1 := make(chan error, 1)
	go func() { done1 <- hub.AttachStream(stream1) }()

	stream1.recvCh <- &corev1.BrowserClientFrame{
		Payload: &corev1.BrowserClientFrame_Hello{
			Hello: &corev1.BrowserClientHello{
				ClientId:             "desktop-handoff-1",
				ClientKind:           "desktop_electron",
				ActiveSessionId:      "sess-cutover",
				ConnectionGeneration: 1,
				MaxSurfaces:          8,
				InitialTabs: []*corev1.BrowserTabBinding{
					{
						TabId:          "tab-ctrl",
						OwnerSessionId: "sess-cutover",
						ControlState:   corev1.BrowserControlState_BROWSER_CONTROL_STATE_AGENT_CONTROLLED,
						ControlEpoch:   3,
						DisplayHost:    "app.local",
					},
					{
						TabId:          "tab-open",
						OwnerSessionId: "sess-cutover",
						ControlState:   corev1.BrowserControlState_BROWSER_CONTROL_STATE_IDLE,
						DisplayHost:    "docs.local",
					},
				},
			},
		},
	}

	deadline := time.Now().Add(2 * time.Second)
	for {
		b, err := hub.ResolveBindingForSession("sess-cutover", "tab-ctrl")
		if err == nil && b.ControlEpoch == 3 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for initial tab registration: last err=%v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}

	// 2. 在旧流仍活跃时，新通道以同一 client_id、更高 connection_generation=2 及 initial_tabs 接入。
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	stream2 := newFakeBrowserStream(ctx2)
	done2 := make(chan error, 1)
	go func() { done2 <- hub.AttachStream(stream2) }()

	stream2.recvCh <- &corev1.BrowserClientFrame{
		Payload: &corev1.BrowserClientFrame_Hello{
			Hello: &corev1.BrowserClientHello{
				ClientId:             "desktop-handoff-1",
				ClientKind:           "desktop_electron",
				ActiveSessionId:      "sess-cutover",
				ConnectionGeneration: 2,
				MaxSurfaces:          8,
				InitialTabs: []*corev1.BrowserTabBinding{
					{
						TabId:          "tab-ctrl",
						OwnerSessionId: "sess-cutover",
						ControlState:   corev1.BrowserControlState_BROWSER_CONTROL_STATE_AGENT_CONTROLLED,
						ControlEpoch:   3,
						DisplayHost:    "app.local",
					},
					{
						TabId:          "tab-open",
						OwnerSessionId: "sess-cutover",
						ControlState:   corev1.BrowserControlState_BROWSER_CONTROL_STATE_IDLE,
						DisplayHost:    "docs.local",
					},
				},
			},
		},
	}

	// 等待 stream2 的 Hello 完成 registerClient 交接（旧流此时尚未收到 EOF，验证并发切流零空窗）。
	handoffDeadline := time.Now().Add(2 * time.Second)
	for {
		hub.mu.RLock()
		cur := hub.clients["desktop-handoff-1"]
		migrated := cur != nil && cur.connectionGeneration == 2
		hub.mu.RUnlock()
		if migrated {
			break
		}
		if time.Now().After(handoffDeadline) {
			t.Fatal("timed out waiting for stream2 generation=2 registration")
		}
		time.Sleep(10 * time.Millisecond)
	}

	// 旧流尚未退出前，标签已立即可查且无中断。
	if b, err := hub.ResolveBindingForSession("sess-cutover", "tab-ctrl"); err != nil || b.ControlEpoch != 3 {
		t.Fatalf("expected controlled tab available immediately upon stream2 Hello: b=%+v err=%v", b, err)
	}

	// 模拟旧通道关闭并触发 defer unregisterClient(prev)，不得误删已迁移至 generation=2 的标签。
	cancel1()
	close(stream1.recvCh)
	select {
	case <-done1:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for superseded stream1 to exit")
	}

	// 3. 验证旧流完全退场后，受控标签与空闲标签均完整留在新代次上，无 TAB_NOT_FOUND。
	ctrlBinding, err := hub.ResolveBindingForSession("sess-cutover", "tab-ctrl")
	if err != nil {
		t.Fatalf("ResolveBindingForSession controlled tab after cutover failed: %v", err)
	}
	if ctrlBinding.ControlEpoch != 3 || ctrlBinding.DisplayHost != "app.local" {
		t.Fatalf("unexpected controlled binding after handoff: %+v", ctrlBinding)
	}
	openBinding, err := hub.ResolveBindingForSession("sess-cutover", "tab-open")
	if err != nil || openBinding.DisplayHost != "docs.local" {
		t.Fatalf("ResolveBindingForSession open tab after cutover failed: %+v err=%v", openBinding, err)
	}

	// 4. 在新通道上执行 ExecuteCommand 必须路由到 stream2 并返回成功，绝不出现 CLIENT_DISCONNECTED。
	execDone := make(chan struct{})
	var execResp contracts.BrowserCommandResponse
	var execErr error
	go func() {
		defer close(execDone)
		execResp, execErr = hub.ExecuteCommand(context.Background(), contracts.BrowserCommandRequest{
			RequestID:            "req-after-cutover",
			SessionID:            "sess-cutover",
			TabID:                "tab-ctrl",
			Action:               "snapshot",
			ExpectedControlEpoch: 3,
			TimeoutMs:            3000,
		})
	}()

	select {
	case frame := <-stream2.sendCh:
		cmd := frame.GetCommandRequest()
		if cmd == nil || cmd.GetRequestId() != "req-after-cutover" {
			t.Fatalf("expected command on stream2, got %+v", frame)
		}
		stream2.recvCh <- &corev1.BrowserClientFrame{
			Payload: &corev1.BrowserClientFrame_CommandResponse{
				CommandResponse: &corev1.BrowserCommandResponse{
					RequestId:  "req-after-cutover",
					Ok:         true,
					ResultJson: `{"ok":true}`,
				},
			},
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for ExecuteCommand on migrated stream2")
	}

	<-execDone
	if execErr != nil || !execResp.OK {
		t.Fatalf("ExecuteCommand after lossless handoff failed: resp=%+v err=%v", execResp, execErr)
	}

	cancel2()
	close(stream2.recvCh)
	<-done2
}
