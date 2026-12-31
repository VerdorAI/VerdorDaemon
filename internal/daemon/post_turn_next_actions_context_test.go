//go:build unix

package daemon

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/platformai"
	"github.com/bamboo-services/bamboo-messages/bamboo"
)

func TestPostTurnBundle_MultiTurnAutoSendsRecentThreeTurnsAndHonorsClear(t *testing.T) {
	var (
		mu       sync.Mutex
		payloads [][]platformai.VisibleTurn
	)

	f := newPlatformAISessionFixture(t, map[string]bool{
		string(platformai.FeatureSessionRecap):          true,
		string(platformai.FeatureNextActionSuggestions): true,
	}, func(_ context.Context, messages []bamboo.BambooMessage, _ string, _ *bamboo.RequestConfig) (*bamboo.Response, error) {
		var p struct {
			Turns []platformai.VisibleTurn `json:"turns"`
		}
		if raw := extractDaemonBundleMessageText(messages); raw != "" {
			_ = json.Unmarshal([]byte(raw), &p)
		}
		mu.Lock()
		callIdx := len(payloads) + 1
		payloads = append(payloads, p.Turns)
		mu.Unlock()
		return &bamboo.Response{
			Content: []bamboo.ContentBlock{bamboo.NewTextBlock(fmt.Sprintf(`{
				"done": ["完成第 %d 轮整理"],
				"next_actions": ["运行第 %d 轮对应的单元测试验证改动", "检查相关边界条件处理"]
			}`, callIdx, callIdx))},
			Usage: bamboo.Usage{InputTokens: 60, OutputTokens: 30},
		}, nil
	})
	f.pool.recaps.quiet = 20 * time.Millisecond

	ctx := withClient(context.Background(), "desktop", "desk-recent-turns")
	created, err := f.server.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
		Title:         "多轮下一步推荐上下文窗口验证",
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sid := created.GetSession().GetSessionId()
	st, _ := watchAndAttach(t, ctx, f.pool, sid)

	runTurn := func(idx int, prompt, reply string) []platformai.VisibleTurn {
		t.Helper()
		mu.Lock()
		beforeCalls := len(payloads)
		mu.Unlock()
		if _, err := f.server.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
			SessionId:   sid,
			ClientCmdId: fmt.Sprintf("cmd-recent-%d", idx),
			Command: &corev1.SendSessionCommandRequest_SubmitTurn{
				SubmitTurn: &corev1.SubmitTurnCommand{Prompt: prompt},
			},
		}); err != nil {
			t.Fatalf("SubmitTurn(%d): %v", idx, err)
		}
		h := f.prov.sessions[0]
		h.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTextDelta, TextDelta: reply}
		h.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTurnSettled, TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED}
		waitDaemonFrame(t, st.recvCh, func(fr *corev1.SessionServerFrame) bool { return fr.GetTurnSettled() != nil }, fmt.Sprintf("turn %d settled", idx))

		waitPlatformAICondition(t, 3*time.Second, fmt.Sprintf("bundle call %d completed", beforeCalls+1), func() bool {
			mu.Lock()
			defer mu.Unlock()
			return len(payloads) == beforeCalls+1
		})
		// 确保本轮回顾已写库，下一轮才会走常规「已有 Previous.ThroughSeq」增量路径。
		wantDone := fmt.Sprintf("完成第 %d 轮整理", beforeCalls+1)
		waitPlatformAICondition(t, 3*time.Second, fmt.Sprintf("recap %d saved", beforeCalls+1), func() bool {
			snap, sErr := f.server.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: sid})
			return sErr == nil && snap.GetRecap() != nil && len(snap.GetRecap().GetDone()) == 1 && snap.GetRecap().GetDone()[0] == wantDone
		})
		mu.Lock()
		defer mu.Unlock()
		return append([]platformai.VisibleTurn(nil), payloads[len(payloads)-1]...)
	}

	t1 := runTurn(1, "第1轮：定位提示词问题", "已定位 prompts_i18n.go 规则过紧。")
	if len(t1) != 1 || t1[0].User != "第1轮：定位提示词问题" {
		t.Fatalf("turn 1 turns mismatch: %+v", t1)
	}

	t2 := runTurn(2, "第2轮：改成最近3轮", "已修改 storage/session_recap.go。")
	if len(t2) != 2 || t2[0].User != "第1轮：定位提示词问题" || t2[1].User != "第2轮：改成最近3轮" {
		t.Fatalf("turn 2 must carry recent 2 turns [t1, t2], got: %+v", t2)
	}

	t3 := runTurn(3, "第3轮：补全提示词完整句约束", "已重构双语提示词与截断拦截。")
	if len(t3) != 3 || t3[0].User != "第1轮：定位提示词问题" || t3[2].User != "第3轮：补全提示词完整句约束" {
		t.Fatalf("turn 3 must carry recent 3 turns [t1, t2, t3], got: %+v", t3)
	}

	t4 := runTurn(4, "第4轮：好的，继续验证", "全量测试已跑完，等待确认下一步。")
	if len(t4) != 3 || t4[0].User != "第2轮：改成最近3轮" || t4[1].User != "第3轮：补全提示词完整句约束" || t4[2].User != "第4轮：好的，继续验证" {
		t.Fatalf("turn 4 must roll window to recent 3 turns [t2, t3, t4], got: %+v", t4)
	}

	// 清除回顾后 valid_after 水位推进，第 5 轮绝不能回读清除前的旧轮次。
	if _, err := f.server.ClearSessionRecap(ctx, &corev1.ClearSessionRecapRequest{SessionId: sid}); err != nil {
		t.Fatalf("ClearSessionRecap: %v", err)
	}
	t5 := runTurn(5, "第5轮：全新话题开始", "已切换至新话题。")
	if len(t5) != 1 || t5[0].User != "第5轮：全新话题开始" {
		t.Fatalf("turn 5 after ClearSessionRecap must not include pre-clear turns, got: %+v", t5)
	}
}
