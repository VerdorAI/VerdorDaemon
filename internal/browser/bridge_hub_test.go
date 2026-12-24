package browser

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc/metadata"
)

type fakeBrowserStream struct {
	ctx    context.Context
	recvCh chan *corev1.BrowserClientFrame
	sendCh chan *corev1.BrowserDaemonFrame
}

func newFakeBrowserStream(ctx context.Context) *fakeBrowserStream {
	return &fakeBrowserStream{
		ctx:    ctx,
		recvCh: make(chan *corev1.BrowserClientFrame, 32),
		sendCh: make(chan *corev1.BrowserDaemonFrame, 32),
	}
}

func (s *fakeBrowserStream) Send(f *corev1.BrowserDaemonFrame) error {
	select {
	case s.sendCh <- f:
		return nil
	case <-s.ctx.Done():
		return s.ctx.Err()
	}
}

func (s *fakeBrowserStream) Recv() (*corev1.BrowserClientFrame, error) {
	select {
	case f, ok := <-s.recvCh:
		if !ok {
			return nil, io.EOF
		}
		return f, nil
	case <-s.ctx.Done():
		return nil, s.ctx.Err()
	}
}

func (s *fakeBrowserStream) SetHeader(metadata.MD) error  { return nil }
func (s *fakeBrowserStream) SendHeader(metadata.MD) error { return nil }
func (s *fakeBrowserStream) SetTrailer(metadata.MD)       {}
func (s *fakeBrowserStream) Context() context.Context     { return s.ctx }
func (s *fakeBrowserStream) SendMsg(any) error            { return nil }
func (s *fakeBrowserStream) RecvMsg(any) error            { return nil }

type stubBrowserConfigMgr struct {
	contracts.ConfigManager
	mu  sync.RWMutex
	cfg *contracts.SettingsConfig
}

func newStubBrowserConfigMgr(enabled, fullCDP bool) *stubBrowserConfigMgr {
	e := enabled
	c := fullCDP
	return &stubBrowserConfigMgr{
		cfg: &contracts.SettingsConfig{
			Browser: &contracts.BrowserConfig{
				BrowserUseEnabled:   &e,
				EnableFullCDPAccess: &c,
			},
		},
	}
}

func (m *stubBrowserConfigMgr) Settings(_ context.Context) (*contracts.SettingsConfig, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	cp := *m.cfg
	if m.cfg.Browser != nil {
		bcp := *m.cfg.Browser
		cp.Browser = &bcp
	}
	return &cp, nil
}

func (m *stubBrowserConfigMgr) setEnabled(v bool) {
	m.mu.Lock()
	m.cfg.Browser.BrowserUseEnabled = &v
	m.mu.Unlock()
}

func attachTestClient(t *testing.T, hub *ClientBridgeHub, clientID string, gen uint64, activeSession string) (*fakeBrowserStream, func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	stream := newFakeBrowserStream(ctx)
	done := make(chan error, 1)
	go func() { done <- hub.AttachStream(stream) }()

	stream.recvCh <- &corev1.BrowserClientFrame{
		Payload: &corev1.BrowserClientFrame_Hello{
			Hello: &corev1.BrowserClientHello{
				ClientId:             clientID,
				ClientKind:           "desktop_electron",
				ConnectionGeneration: gen,
				ActiveSessionId:      activeSession,
				MaxSurfaces:          16,
			},
		},
	}
	// 等待当前 clientID 精确注册完成（避免多客户端场景下仅判断 DesktopClientAvailable 提前返回）。
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		hub.mu.RLock()
		c := hub.clients[clientID]
		hub.mu.RUnlock()
		if c != nil && c.connectionGeneration == gen {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	return stream, func() {
		cancel()
		close(stream.recvCh)
		<-done
	}
}

func TestClientBridgeHub_AttachExecuteCancelAndReclaim(t *testing.T) {
	cfg := newStubBrowserConfigMgr(true, false)
	var notices []*corev1.BrowserControlStateNotice
	var noticeMu sync.Mutex
	hub := NewClientBridgeHub(BridgeHubOptions{
		ConfigManager: cfg,
		PublishNotice: func(payload any) {
			if n, ok := payload.(*corev1.BrowserControlStateNotice); ok {
				noticeMu.Lock()
				notices = append(notices, n)
				noticeMu.Unlock()
			}
		},
	})

	// 无客户端在线时诚实返回不可用。
	if _, err := hub.ExecuteCommand(context.Background(), contracts.BrowserCommandRequest{
		SessionID: "sess-1", Action: "open",
	}); !errors.Is(err, contracts.ErrBrowserClientUnavailable) {
		t.Fatalf("expected ErrBrowserClientUnavailable, got %v", err)
	}

	stream, cleanup := attachTestClient(t, hub, "desk-1", 101, "sess-1")
	defer cleanup()

	// 上报受控标签页并验证状态与广播。
	stream.recvCh <- &corev1.BrowserClientFrame{
		Payload: &corev1.BrowserClientFrame_TabStateChanged{
			TabStateChanged: &corev1.BrowserTabBinding{
				TabId:          "tab-1",
				OwnerSessionId: "sess-1",
				ControlState:   corev1.BrowserControlState_BROWSER_CONTROL_STATE_AGENT_CONTROLLED,
				ControlEpoch:   1,
				DisplayHost:    "localhost:3000",
				Title:          "Local App",
			},
		},
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if len(hub.Status(context.Background(), "sess-1").SessionTabs) == 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if len(hub.Status(context.Background(), "sess-1").SessionTabs) != 1 {
		t.Fatalf("expected 1 bound tab for sess-1")
	}

	// 跨会话访问同一 tab 必须拒绝。
	if _, err := hub.ExecuteCommand(context.Background(), contracts.BrowserCommandRequest{
		SessionID: "sess-other", TabID: "tab-1", Action: "snapshot",
	}); !errors.Is(err, contracts.ErrBrowserTabNotFound) {
		t.Fatalf("expected ErrBrowserTabNotFound for cross-session access, got %v", err)
	}

	// 正常执行指令并收回应答。
	go func() {
		frame := <-stream.sendCh
		req := frame.GetCommandRequest()
		stream.recvCh <- &corev1.BrowserClientFrame{
			Payload: &corev1.BrowserClientFrame_CommandResponse{
				CommandResponse: &corev1.BrowserCommandResponse{
					RequestId:  req.GetRequestId(),
					Ok:         true,
					ResultJson: `{"ok":true}`,
				},
			},
		}
	}()
	resp, err := hub.ExecuteCommand(context.Background(), contracts.BrowserCommandRequest{
		SessionID: "sess-1", TabID: "tab-1", Action: "snapshot",
	})
	if err != nil || !resp.OK || resp.ResultJSON != `{"ok":true}` {
		t.Fatalf("unexpected execute result: resp=%+v err=%v", resp, err)
	}

	// 调用方取消时应向桌面端下发 CancelBrowserCommand。
	cancelCtx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		_, e := hub.ExecuteCommand(cancelCtx, contracts.BrowserCommandRequest{
			SessionID: "sess-1", TabID: "tab-1", Action: "wait",
		})
		errCh <- e
	}()
	reqFrame := <-stream.sendCh
	reqID := reqFrame.GetCommandRequest().GetRequestId()
	cancel()
	if err := <-errCh; !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	cancelFrame := <-stream.sendCh
	if cancelFrame.GetCancelCommand().GetRequestId() != reqID {
		t.Fatalf("expected CancelBrowserCommand for %q, got %+v", reqID, cancelFrame)
	}

	// 远程 handoff 必须被拒绝。
	if _, err := hub.UpdateTabControl(context.Background(), "sess-1", "tab-1", "handoff"); !errors.Is(err, contracts.ErrPermissionDenied) {
		t.Fatalf("expected ErrPermissionDenied for remote handoff, got %v", err)
	}

	// 暂停与收回流程。
	paused, err := hub.UpdateTabControl(context.Background(), "sess-1", "tab-1", "pause")
	if err != nil || paused.ControlState != contracts.BrowserControlStatePausedByHuman {
		t.Fatalf("expected paused state, got %+v err=%v", paused, err)
	}
	<-stream.sendCh // directive: pause

	reclaimed, err := hub.UpdateTabControl(context.Background(), "sess-1", "tab-1", "reclaim")
	if err != nil || reclaimed.ControlState != contracts.BrowserControlStateIdle {
		t.Fatalf("expected idle state after reclaim, got %+v err=%v", reclaimed, err)
	}
	<-stream.sendCh // directive: reclaim

	if len(hub.Status(context.Background(), "sess-1").SessionTabs) != 0 {
		t.Fatalf("expected 0 tabs after reclaim")
	}

	noticeMu.Lock()
	gotNotices := len(notices)
	noticeMu.Unlock()
	if gotNotices == 0 {
		t.Fatalf("expected BrowserControlStateNotice to be published")
	}
}

func TestClientBridgeHub_MultiClientArbitrationAndSettingsRevoke(t *testing.T) {
	cfg := newStubBrowserConfigMgr(true, false)
	hub := NewClientBridgeHub(BridgeHubOptions{ConfigManager: cfg})

	s1, clean1 := attachTestClient(t, hub, "desk-a", 1, "sess-a")
	defer clean1()
	s2, clean2 := attachTestClient(t, hub, "desk-b", 2, "sess-b")
	defer clean2()

	// 未匹配任何窗口激活会话时，新建标签页必须返回歧义错误，绝不猜测。
	if _, err := hub.ExecuteCommand(context.Background(), contracts.BrowserCommandRequest{
		SessionID: "sess-unknown", Action: "open",
	}); !errors.Is(err, contracts.ErrBrowserAmbiguousClient) {
		t.Fatalf("expected ErrBrowserAmbiguousClient, got %v", err)
	}

	// 激活会话精确命中 desk-b 时，仅向 s2 派发。
	go func() {
		f := <-s2.sendCh
		s2.recvCh <- &corev1.BrowserClientFrame{
			Payload: &corev1.BrowserClientFrame_CommandResponse{
				CommandResponse: &corev1.BrowserCommandResponse{
					RequestId:  f.GetCommandRequest().GetRequestId(),
					Ok:         true,
					ResultJson: `{"tab_id":"tab-b"}`,
				},
			},
		}
	}()
	if _, err := hub.ExecuteCommand(context.Background(), contracts.BrowserCommandRequest{
		SessionID: "sess-b", Action: "open",
	}); err != nil {
		t.Fatalf("expected exact routing to desk-b, got %v", err)
	}

	// 在 s1 挂一个受控标签后关闭全局开关，验证 RevokeAll 下发 reclaim 指令与绑定清空。
	s1.recvCh <- &corev1.BrowserClientFrame{
		Payload: &corev1.BrowserClientFrame_TabStateChanged{
			TabStateChanged: &corev1.BrowserTabBinding{
				TabId:          "tab-a",
				OwnerSessionId: "sess-a",
				ControlState:   corev1.BrowserControlState_BROWSER_CONTROL_STATE_AGENT_CONTROLLED,
				ControlEpoch:   1,
			},
		},
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if len(hub.Status(context.Background(), "sess-a").SessionTabs) == 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	cfg.setEnabled(false)
	hub.OnBrowserSettingsChanged(context.Background())

	revokeFrame := <-s1.sendCh
	if revokeFrame.GetControlDirective().GetAction() != "reclaim" || revokeFrame.GetControlDirective().GetTabId() != "tab-a" {
		t.Fatalf("expected reclaim ControlDirective for tab-a, got %+v", revokeFrame)
	}
	if len(hub.Status(context.Background(), "sess-a").SessionTabs) != 0 {
		t.Fatalf("expected tabs cleared after RevokeAll")
	}
}

func TestClientBridgeHub_StandbyOnTurnEndAndAutoResumeOnNextCommand(t *testing.T) {
	cfg := newStubBrowserConfigMgr(true, false)
	var notices []*corev1.BrowserControlStateNotice
	var noticeMu sync.Mutex
	hub := NewClientBridgeHub(BridgeHubOptions{
		ConfigManager: cfg,
		PublishNotice: func(payload any) {
			if n, ok := payload.(*corev1.BrowserControlStateNotice); ok {
				noticeMu.Lock()
				notices = append(notices, n)
				noticeMu.Unlock()
			}
		},
	})

	stream, cleanup := attachTestClient(t, hub, "desk-standby", 7, "sess-turn")
	defer cleanup()

	stream.recvCh <- &corev1.BrowserClientFrame{
		Payload: &corev1.BrowserClientFrame_TabStateChanged{
			TabStateChanged: &corev1.BrowserTabBinding{
				TabId:          "tab-s1",
				OwnerSessionId: "sess-turn",
				ControlState:   corev1.BrowserControlState_BROWSER_CONTROL_STATE_AGENT_CONTROLLED,
				ControlEpoch:   1,
				DisplayHost:    "localhost:5173",
				Title:          "Vite App",
			},
		},
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if len(hub.Status(context.Background(), "sess-turn").SessionTabs) == 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	// 回合结束：StandbySession 将活跃受控标签降级为灰色待命锁定态，且不递增 ControlEpoch。
	hub.StandbySession(context.Background(), "sess-turn", "turn_settled_TURN_STATUS_COMPLETED")

	standbyDirective := <-stream.sendCh
	if standbyDirective.GetControlDirective().GetAction() != "standby" ||
		standbyDirective.GetControlDirective().GetTabId() != "tab-s1" {
		t.Fatalf("expected standby directive for tab-s1, got %+v", standbyDirective)
	}
	st := hub.Status(context.Background(), "sess-turn")
	if len(st.SessionTabs) != 1 ||
		st.SessionTabs[0].ControlState != contracts.BrowserControlStateAgentStandby ||
		st.SessionTabs[0].ControlEpoch != 1 {
		t.Fatalf("expected agent_standby with epoch=1, got %+v", st.SessionTabs)
	}

	// 下一轮对话省略 tab_id 调用 snapshot：应无缝命中唯一待命标签并自动重新点亮为 agent_controlled。
	go func() {
		f := <-stream.sendCh
		req := f.GetCommandRequest()
		stream.recvCh <- &corev1.BrowserClientFrame{
			Payload: &corev1.BrowserClientFrame_CommandResponse{
				CommandResponse: &corev1.BrowserCommandResponse{
					RequestId:  req.GetRequestId(),
					Ok:         true,
					ResultJson: `{"snapshot_epoch":2}`,
				},
			},
		}
	}()
	resp, err := hub.ExecuteCommand(context.Background(), contracts.BrowserCommandRequest{
		SessionID: "sess-turn",
		Action:    "snapshot",
	})
	if err != nil || !resp.OK {
		t.Fatalf("expected standby tab to accept next-turn command, got resp=%+v err=%v", resp, err)
	}
	stAfter := hub.Status(context.Background(), "sess-turn")
	if len(stAfter.SessionTabs) != 1 ||
		stAfter.SessionTabs[0].ControlState != contracts.BrowserControlStateAgentControlled {
		t.Fatalf("expected tab awakened back to agent_controlled, got %+v", stAfter.SessionTabs)
	}

	noticeMu.Lock()
	var sawStandby, sawReawakened bool
	for _, n := range notices {
		if n.GetControlState() == corev1.BrowserControlState_BROWSER_CONTROL_STATE_AGENT_STANDBY {
			sawStandby = true
		}
		if sawStandby && n.GetControlState() == corev1.BrowserControlState_BROWSER_CONTROL_STATE_AGENT_CONTROLLED {
			sawReawakened = true
		}
	}
	noticeMu.Unlock()
	if !sawStandby || !sawReawakened {
		t.Fatalf("expected standby and re-awakened notices, sawStandby=%v sawReawakened=%v", sawStandby, sawReawakened)
	}
}

func TestClientBridgeHub_OpenIdleTabsAutoAttachAndSessionIsolation(t *testing.T) {
	cfg := newStubBrowserConfigMgr(true, false)
	hub := NewClientBridgeHub(BridgeHubOptions{ConfigManager: cfg})

	stream, cleanup := attachTestClient(t, hub, "desk-open", 11, "sess-1")
	defer cleanup()

	// 心跳上报两个不同会话里同名 tab-1 的未受控（idle）打开标签页。
	stream.recvCh <- &corev1.BrowserClientFrame{
		Payload: &corev1.BrowserClientFrame_Heartbeat{
			Heartbeat: &corev1.BrowserClientHeartbeat{
				ActiveSessionId:      "sess-1",
				ConnectionGeneration: 11,
				Tabs: []*corev1.BrowserTabBinding{
					{
						TabId:          "tab-1",
						OwnerSessionId: "sess-1",
						ControlState:   corev1.BrowserControlState_BROWSER_CONTROL_STATE_IDLE,
						DisplayHost:    "github.com",
						Title:          "Issue #934",
					},
					{
						TabId:          "tab-1",
						OwnerSessionId: "sess-2",
						ControlState:   corev1.BrowserControlState_BROWSER_CONTROL_STATE_IDLE,
						DisplayHost:    "docs.verdor.dev",
						Title:          "Verdor Docs",
					},
				},
			},
		},
	}

	// 等待心跳同步生效：校验 ResolveBindingForSession 可直接冻结未受控打开标签且按会话严格隔离。
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if b1, err := hub.ResolveBindingForSession("sess-1", "tab-1"); err == nil && b1.DisplayHost == "github.com" {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	b1, err := hub.ResolveBindingForSession("sess-1", "tab-1")
	if err != nil || b1.DisplayHost != "github.com" || b1.ControlEpoch != 0 {
		t.Fatalf("expected sess-1 idle tab resolved, got %+v err=%v", b1, err)
	}
	b2, err := hub.ResolveBindingForSession("sess-2", "tab-1")
	if err != nil || b2.DisplayHost != "docs.verdor.dev" {
		t.Fatalf("expected sess-2 idle tab isolated, got %+v err=%v", b2, err)
	}
	if err := hub.VerifyBindingSnapshot("sess-1", "tab-1", 0, "github.com"); err != nil {
		t.Fatalf("expected VerifyBindingSnapshot pass for idle open tab, got %v", err)
	}
	if _, err := hub.ResolveBindingForSession("sess-3", "tab-1"); !errors.Is(err, contracts.ErrBrowserTabNotFound) {
		t.Fatalf("expected ErrBrowserTabNotFound for unrelated session, got %v", err)
	}

	// 1. list_tabs 实时下发到在线桌面端。
	go func() {
		f := <-stream.sendCh
		req := f.GetCommandRequest()
		if req.GetAction() != "list_tabs" || req.GetSessionId() != "sess-1" {
			return
		}
		stream.recvCh <- &corev1.BrowserClientFrame{
			Payload: &corev1.BrowserClientFrame_CommandResponse{
				CommandResponse: &corev1.BrowserCommandResponse{
					RequestId:  req.GetRequestId(),
					Ok:         true,
					ResultJson: `{"tabs":[{"tab_id":"tab-1","url":"https://github.com/org/repo/issues/934","title":"Issue #934","control_state":"idle"}]}`,
				},
			},
		}
	}()
	listResp, err := hub.ExecuteCommand(context.Background(), contracts.BrowserCommandRequest{
		SessionID: "sess-1",
		Action:    "list_tabs",
	})
	if err != nil || !listResp.OK {
		t.Fatalf("expected list_tabs success, got resp=%+v err=%v", listResp, err)
	}

	// 2. AI 无需人工 handoff，直接选中 idle 标签 tab-1 执行 snapshot。
	go func() {
		f := <-stream.sendCh
		req := f.GetCommandRequest()
		if req.GetAction() != "snapshot" || req.GetTabId() != "tab-1" || req.GetSessionId() != "sess-1" {
			return
		}
		stream.recvCh <- &corev1.BrowserClientFrame{
			Payload: &corev1.BrowserClientFrame_CommandResponse{
				CommandResponse: &corev1.BrowserCommandResponse{
					RequestId:  req.GetRequestId(),
					Ok:         true,
					ResultJson: `{"tab_id":"tab-1","snapshot_epoch":1}`,
				},
			},
		}
	}()
	snapResp, err := hub.ExecuteCommand(context.Background(), contracts.BrowserCommandRequest{
		SessionID: "sess-1",
		TabID:     "tab-1",
		Action:    "snapshot",
	})
	if err != nil || !snapResp.OK {
		t.Fatalf("expected auto-attach snapshot on idle open tab to succeed, got resp=%+v err=%v", snapResp, err)
	}
}
