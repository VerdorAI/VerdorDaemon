package browser

import (
	"context"
	"errors"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestClientBridgeHub_TemporaryReleaseInTurnWaitAutoReclaimAndPostTurnCallback(t *testing.T) {
	cfg := newStubBrowserConfigMgr(true, false)

	type completedEvent struct {
		sessionID string
		tabID     string
		host      string
		title     string
		reason    string
	}
	completedCh := make(chan completedEvent, 2)

	hub := NewClientBridgeHub(BridgeHubOptions{
		ConfigManager: cfg,
		OnTemporaryReleaseCompleted: func(sessionID, tabID, displayHost, title, reason string) {
			completedCh <- completedEvent{
				sessionID: sessionID,
				tabID:     tabID,
				host:      displayHost,
				title:     title,
				reason:    reason,
			}
		},
	})

	stream, cleanup := attachTestClient(t, hub, "desk-temp", 1, "sess-login")
	defer cleanup()

	// 先登记一个受控标签页。
	stream.recvCh <- &corev1.BrowserClientFrame{
		Payload: &corev1.BrowserClientFrame_TabStateChanged{
			TabStateChanged: &corev1.BrowserTabBinding{
				TabId:          "ai-login-1",
				OwnerSessionId: "sess-login",
				ControlState:   corev1.BrowserControlState_BROWSER_CONTROL_STATE_AGENT_CONTROLLED,
				ControlEpoch:   1,
				DisplayHost:    "github.com",
				Title:          "Sign in",
			},
		},
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if len(hub.Status(context.Background(), "sess-login").SessionTabs) == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// 1. 下发 temporary_release：验证下发帧 TimeoutMs == 0（无 30s 短超时限制），且桌面端回传恢复结果时当轮无缝返回。
	type cmdOut struct {
		resp contracts.BrowserCommandResponse
		err  error
	}
	outCh := make(chan cmdOut, 1)
	go func() {
		resp, err := hub.ExecuteCommand(context.Background(), contracts.BrowserCommandRequest{
			SessionID:   "sess-login",
			TabID:       "ai-login-1",
			Action:      "temporary_release",
			PayloadJSON: `{"reason":"请完成登录与二次验证"}`,
		})
		outCh <- cmdOut{resp: resp, err: err}
	}()

	var sentFrame *corev1.BrowserDaemonFrame
	select {
	case sentFrame = <-stream.sendCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for temporary_release frame")
	}
	cmdReq := sentFrame.GetCommandRequest()
	if cmdReq == nil || cmdReq.GetAction() != "temporary_release" || cmdReq.GetTimeoutMs() != 0 {
		t.Fatalf("expected temporary_release with timeout_ms=0, got %+v", cmdReq)
	}

	// 桌面端先上报进入 temp_release 暂停态。
	stream.recvCh <- &corev1.BrowserClientFrame{
		Payload: &corev1.BrowserClientFrame_TabStateChanged{
			TabStateChanged: &corev1.BrowserTabBinding{
				TabId:          "ai-login-1",
				OwnerSessionId: "sess-login",
				ControlState:   corev1.BrowserControlState_BROWSER_CONTROL_STATE_PAUSED_BY_HUMAN,
				ControlEpoch:   2,
				DisplayHost:    "github.com",
				Title:          "Two-factor authentication",
				PauseReason:    "temp_release:请完成登录与二次验证",
			},
		},
	}

	// 用户在当轮内点击「完成并继续」-> 桌面端回传 CommandResponse。
	stream.recvCh <- &corev1.BrowserClientFrame{
		Payload: &corev1.BrowserClientFrame_CommandResponse{
			CommandResponse: &corev1.BrowserCommandResponse{
				RequestId:  cmdReq.GetRequestId(),
				Ok:         true,
				ResultJson: `{"status":"resumed","url":"https://github.com/dashboard"}`,
			},
		},
	}

	select {
	case got := <-outCh:
		if got.err != nil || !got.resp.OK {
			t.Fatalf("expected in-turn temporary_release to succeed, got %+v err=%v", got.resp, got.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for temporary_release response")
	}

	// 2. 下轮自动接管：当标签仍处于 temp_release:<reason> 态时，新回合调用 snapshot 不会被 ErrBrowserPausedByHuman 拦截。
	go func() {
		f := <-stream.sendCh
		if r := f.GetCommandRequest(); r != nil {
			stream.recvCh <- &corev1.BrowserClientFrame{
				Payload: &corev1.BrowserClientFrame_CommandResponse{
					CommandResponse: &corev1.BrowserCommandResponse{
						RequestId:  r.GetRequestId(),
						Ok:         true,
						ResultJson: `{"tree":"ok"}`,
					},
				},
			}
		}
	}()
	if _, err := hub.ExecuteCommand(context.Background(), contracts.BrowserCommandRequest{
		SessionID: "sess-login",
		Action:    "snapshot",
	}); err != nil {
		t.Fatalf("expected auto-reclaim from temp_release to succeed without ErrBrowserPausedByHuman, got %v", err)
	}

	// 对比：用户主动点击暂停（paused_by_user）仍必须严格返回 ErrBrowserPausedByHuman。
	stream.recvCh <- &corev1.BrowserClientFrame{
		Payload: &corev1.BrowserClientFrame_TabStateChanged{
			TabStateChanged: &corev1.BrowserTabBinding{
				TabId:          "ai-login-1",
				OwnerSessionId: "sess-login",
				ControlState:   corev1.BrowserControlState_BROWSER_CONTROL_STATE_PAUSED_BY_HUMAN,
				ControlEpoch:   4,
				DisplayHost:    "github.com",
				PauseReason:    "paused_by_user",
			},
		},
	}
	time.Sleep(30 * time.Millisecond)
	if _, err := hub.ExecuteCommand(context.Background(), contracts.BrowserCommandRequest{
		SessionID: "sess-login",
		Action:    "snapshot",
	}); !errors.Is(err, contracts.ErrBrowserPausedByHuman) {
		t.Fatalf("expected manual paused_by_user to reject with ErrBrowserPausedByHuman, got %v", err)
	}

	// 3. 对话已结束（无在途指令）后，用户在桌面端点击「完成并继续」上报 temp_release_completed:<reason> -> 自动触发 OnTemporaryReleaseCompleted。
	stream.recvCh <- &corev1.BrowserClientFrame{
		Payload: &corev1.BrowserClientFrame_TabStateChanged{
			TabStateChanged: &corev1.BrowserTabBinding{
				TabId:          "ai-login-1",
				OwnerSessionId: "sess-login",
				ControlState:   corev1.BrowserControlState_BROWSER_CONTROL_STATE_AGENT_CONTROLLED,
				ControlEpoch:   5,
				DisplayHost:    "github.com",
				Title:          "Dashboard",
				PauseReason:    "temp_release_completed:请完成登录与二次验证",
			},
		},
	}

	select {
	case ev := <-completedCh:
		if ev.sessionID != "sess-login" || ev.tabID != "ai-login-1" || ev.reason != "请完成登录与二次验证" {
			t.Fatalf("unexpected OnTemporaryReleaseCompleted payload: %+v", ev)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("expected OnTemporaryReleaseCompleted to be invoked when turn already ended")
	}

	// 内存绑定中的一次性 completed 前缀应已被归一化清空。
	st := hub.Status(context.Background(), "sess-login")
	if len(st.SessionTabs) != 1 || st.SessionTabs[0].PauseReason != "" {
		t.Fatalf("expected normalized empty PauseReason after completion edge, got %+v", st.SessionTabs)
	}
}
