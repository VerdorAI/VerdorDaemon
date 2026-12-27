package daemon

import (
	"context"
	"strings"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestAuthorizeBrowserTool_YOLOAutoApproveMidFlightSwitchAndTempReleaseResumeTurn(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	harnesses := newYOLORecordingHarnessProvider()
	wsDir := t.TempDir()

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:     store,
		Harnesses: harnesses,
	})
	defer func() { _ = pool.Close(ctx) }()

	// 1. YOLO 会话调用 AuthorizeBrowserTool 必须零审批卡直接自动放行。
	yoloResp, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot:  wsDir,
		HarnessOptions: contracts.HarnessOptionsForPermissionMode(contracts.DefaultYOLOModeValue),
	})
	if err != nil {
		t.Fatalf("CreateSession YOLO: %v", err)
	}
	yoloSID := yoloResp.GetSession().GetSessionId()

	allowed, reason, err := pool.AuthorizeBrowserTool(
		ctx,
		yoloSID,
		"verdor_browser_evaluate",
		"允许执行页面脚本",
		`{"expression":"document.title"}`,
	)
	if err != nil || !allowed {
		t.Fatalf("YOLO session AuthorizeBrowserTool must auto-approve, allowed=%v reason=%q err=%v", allowed, reason, err)
	}
	if pending, pErr := pool.approvals.PendingForSession(ctx, yoloSID); pErr != nil || len(pending) != 0 {
		t.Fatalf("expected 0 pending approvals in YOLO session, got %d err=%v", len(pending), pErr)
	}

	// 2. 普通（default）会话挂起浏览器审批时，autoApproveOnYOLO=true，切入 YOLO 模式即刻自动放行。
	stdResp, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: wsDir,
	})
	if err != nil {
		t.Fatalf("CreateSession default: %v", err)
	}
	stdSID := stdResp.GetSession().GetSessionId()

	type authOutcome struct {
		allowed bool
		reason  string
		err     error
	}
	outCh := make(chan authOutcome, 1)
	go func() {
		a, r, e := pool.AuthorizeBrowserTool(
			ctx,
			stdSID,
			"verdor_browser_open",
			"允许访问外部域名 github.com",
			`{"url":"https://github.com"}`,
		)
		outCh <- authOutcome{allowed: a, reason: r, err: e}
	}()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if ids := pool.externalApprovals.ListYOLOAutoApproveIDs(stdSID); len(ids) == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if ids := pool.externalApprovals.ListYOLOAutoApproveIDs(stdSID); len(ids) != 1 {
		t.Fatalf("expected pending browser approval in ListYOLOAutoApproveIDs, got %v", ids)
	}

	// 将会话实时切换至 YOLO 模式，挂起中的浏览器审批应被自动批准。
	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   stdSID,
		ClientCmdId: "switch-to-yolo",
		Command: &corev1.SendSessionCommandRequest_SetConfigOption{
			SetConfigOption: &corev1.SetSessionConfigOptionCommand{
				OptionId: contracts.DefaultPermissionModeOptionID,
				Value:    contracts.DefaultYOLOModeValue,
			},
		},
	}); err != nil {
		t.Fatalf("switch session to YOLO: %v", err)
	}

	select {
	case out := <-outCh:
		if out.err != nil || !out.allowed {
			t.Fatalf("expected browser approval to auto-resolve on YOLO switch, got %+v", out)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for browser approval auto-resolve on YOLO switch")
	}

	// 3. 对话已结束（空闲）时，用户在浏览器点击临时释放「完成并继续」-> 自动向该会话投递续跑回合。
	pool.ResumeSessionAfterBrowserTempRelease(
		ctx,
		yoloSID,
		"ai-tab-1",
		"github.com",
		"GitHub Dashboard",
		"请完成账号登录",
	)

	var foundResumePrompt bool
	waitDeadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(waitDeadline) {
		events, lErr := store.ListEventsAfter(ctx, yoloSID, 0, 0)
		if lErr == nil {
			for _, ev := range events {
				if ev != nil && ev.Frame != nil && ev.Frame.GetUserTurnCommitted() != nil {
					txt := ev.Frame.GetUserTurnCommitted().GetPrompt()
					if strings.Contains(txt, "请完成账号登录") && strings.Contains(txt, "GitHub Dashboard") {
						foundResumePrompt = true
						break
					}
				}
			}
		}
		if foundResumePrompt {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if !foundResumePrompt {
		t.Fatal("expected ResumeSessionAfterBrowserTempRelease to submit a continuation turn on idle session")
	}
}
