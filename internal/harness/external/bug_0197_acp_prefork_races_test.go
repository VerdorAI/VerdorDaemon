package external

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

type acpPreForkRig struct {
	sess         *acpSession
	strat        *acpRollbackStrategy
	isoDir       string
	forkCount    atomic.Int32
	closeCount   atomic.Int32
	forkDelayMs  atomic.Int64
	forkGate     chan struct{} // 非 nil 时 session/fork 阻塞等待此通道关闭（确定性竞态同步）
	forkGateMu   sync.Mutex
	forkEntered  chan int32
	orphanNotify chan string
}

func newACPPreForkRig(t *testing.T) *acpPreForkRig {
	t.Helper()
	s, scanner, responsesW, _ := startRawACPPipeSession(t)
	isoDir := t.TempDir()
	profJSON, _ := json.Marshal(antigravityPurgeProfile{GeminiDir: isoDir})
	s.sessionID = "sess-prefork"
	s.supportsFork = true
	s.supportsResume = true
	s.supportsClose = true
	s.purgeProfileJSON = string(profJSON)
	s.prefork.maxDBBytes = 4096
	s.prefork.maxTotalBytes = 16384
	s.prefork.idleJoinWait = 150 * time.Millisecond

	rig := &acpPreForkRig{
		sess:         s,
		isoDir:       isoDir,
		forkEntered:  make(chan int32, 16),
		orphanNotify: make(chan string, 16),
	}

	var writeMu sync.Mutex
	go func() {
		for scanner.Scan() {
			var req struct {
				ID     int64  `json:"id"`
				Method string `json:"method"`
			}
			if err := json.Unmarshal(scanner.Bytes(), &req); err != nil {
				continue
			}
			switch req.Method {
			case "session/fork":
				n := rig.forkCount.Add(1)
				select {
				case rig.forkEntered <- n:
				default:
				}
				delay := time.Duration(rig.forkDelayMs.Load()) * time.Millisecond
				rig.forkGateMu.Lock()
				gate := rig.forkGate
				rig.forkGateMu.Unlock()
				go func(reqID int64, seq int32, d time.Duration, g chan struct{}) {
					if g != nil {
						<-g
					}
					if d > 0 {
						time.Sleep(d)
					}
					resp := fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"result":{"sessionId":"snap-fork-%d"}}`+"\n", reqID, seq)
					writeMu.Lock()
					_, _ = responsesW.Write([]byte(resp))
					writeMu.Unlock()
				}(req.ID, n, delay, gate)
			case "session/close":
				rig.closeCount.Add(1)
				resp := fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"result":{}}`+"\n", req.ID)
				writeMu.Lock()
				_, _ = responsesW.Write([]byte(resp))
				writeMu.Unlock()
			}
		}
	}()

	strat := s.RollbackStrategy().(*acpRollbackStrategy)
	strat.SetOrphanPurgeHandler(func(targets []contracts.HarnessStoragePurgeTarget) {
		for _, tgt := range targets {
			select {
			case rig.orphanNotify <- tgt.ExternalSessionID:
			default:
			}
		}
	})
	rig.strat = strat
	return rig
}

func waitForStagedSnap(t *testing.T, s *acpSession, want string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		s.prefork.mu.Lock()
		got := s.prefork.stagedSnapID
		s.prefork.mu.Unlock()
		if got == want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for stagedSnapID=%q", want)
}

func TestACPIdlePreForkZeroLatencyClaimRealBytesBudgetAndCloseCleanup(t *testing.T) {
	rig := newACPPreForkRig(t)

	// P1-5.3：多次调用 RollbackStrategy 必须返回同一稳定实例指针。
	if rig.sess.RollbackStrategy() != rig.strat {
		t.Fatalf("RollbackStrategy must return cached stable strategy pointer")
	}

	// 1. 空闲期后台预分叉 -> BeforeTurn O(1) 零延迟领用（绝不再发第二次 fork）。
	rig.strat.OnTurnSettled(context.Background(), "turn-1")
	waitForStagedSnap(t, rig.sess, "snap-fork-1")

	start := time.Now()
	anchor, err := rig.strat.BeforeTurn(context.Background(), 1, "turn-2")
	if err != nil || anchor == nil || anchor.PreTurnExternalID != "snap-fork-1" {
		t.Fatalf("expected instant claim of snap-fork-1, got anchor=%+v err=%v", anchor, err)
	}
	if time.Since(start) > 100*time.Millisecond {
		t.Fatalf("expected zero-latency claim, took %v", time.Since(start))
	}
	if got := rig.forkCount.Load(); got != 1 {
		t.Fatalf("expected 1 fork RPC, got %d", got)
	}

	// 2. P2-2：按真实已存活跃预分叉字节计算总预算，严禁因 maxConv=50 误杀正常小会话！
	rig.sess.prefork.mu.Lock()
	rig.sess.prefork.maxDBBytes = 16 * 1024
	rig.sess.prefork.maxTotalBytes = 32 * 1024
	rig.sess.prefork.mu.Unlock()
	rig.strat.SetMaxPreForkCheckpoints(50)
	rig.strat.SetActivePreForkIDs(nil)

	mainDB := mustWriteDummyConvDB(t, rig.isoDir, rig.sess.externalSessionID, 10*1024)
	if rig.strat.shouldSkipPreFork(rig.sess.externalSessionID) {
		t.Fatalf("P2-2 violation: 10KiB DB with 0 active snapshots must not trip 32KiB budget even when maxConv=50")
	}
	// 当真实活跃快照总和达到 30KiB（3 * 10KiB）时，30KiB + 10KiB > 32KiB 精确熔断。
	var activeIDs []string
	for i := 0; i < 3; i++ {
		id := uuid.NewString()
		mustWriteDummyConvDB(t, rig.isoDir, id, 10*1024)
		activeIDs = append(activeIDs, id)
	}
	rig.strat.SetActivePreForkIDs(activeIDs)
	if !rig.strat.shouldSkipPreFork(rig.sess.externalSessionID) {
		t.Fatalf("expected real active snapshots budget (30KiB + 10KiB > 32KiB) to trip circuit breaker")
	}
	// 清空活跃快照且主库超过 maxDBBytes（16KiB）-> 单库熔断；压缩回阈值内后自动恢复。
	rig.strat.SetActivePreForkIDs(nil)
	if err := os.WriteFile(mainDB, make([]byte, 20*1024), 0o600); err != nil {
		t.Fatalf("grow main db: %v", err)
	}
	skipped, err := rig.strat.BeforeTurn(context.Background(), 2, "turn-3")
	if err != nil || skipped != nil {
		t.Fatalf("expected single-db circuit breaker skip, got anchor=%+v err=%v", skipped, err)
	}
	if err := os.WriteFile(mainDB, make([]byte, 512), 0o600); err != nil {
		t.Fatalf("shrink main db: %v", err)
	}

	// 3. 空闲预热但会话通过公开 Close(ctx) 关闭（未发下一轮）：必须自动回收未消费快照（L-1）！
	rig.strat.OnTurnSettled(context.Background(), "turn-3")
	waitForStagedSnap(t, rig.sess, "snap-fork-2")
	_ = rig.sess.Close(context.Background())
	select {
	case got := <-rig.orphanNotify:
		if got != "snap-fork-2" {
			t.Fatalf("expected unconsumed snap-fork-2 purged on Close, got %q", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for snap-fork-2 orphan purge on Close")
	}
}

func TestACPPreForkPreventsUseAfterDisposeStalePoisoningAndConcurrentStorm(t *testing.T) {
	rig := newACPPreForkRig(t)

	// === 场景 A（P0-1 Use-After-Dispose 零复现）===
	// 放行可控闸门：BeforeTurn 正在等待 syncFlight.done 期间，并发 DiscardStagedSnapshot 推进代次；
	// 闸门释放后 runForkAsync 必须标记 flight.disposed=true 并送入 orphanNotify，
	// 且 BeforeTurn 绝不能领用这个已被销毁的 snap-fork-1！
	gate1 := make(chan struct{})
	rig.forkGateMu.Lock()
	rig.forkGate = gate1
	rig.forkGateMu.Unlock()

	type beforeResult struct {
		anchor *contracts.TurnRollbackAnchor
		err    error
	}
	resCh := make(chan beforeResult, 1)
	go func() {
		anc, err := rig.strat.BeforeTurn(context.Background(), 1, "turn-p01")
		resCh <- beforeResult{anchor: anc, err: err}
	}()

	select {
	case <-rig.forkEntered:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for P0-1 session/fork entry")
	}

	// P1-3 顺带验证：在旧 fork 仍卡在远端未返回时，OnTurnSettled 与并发 BeforeTurn 绝不派生第二个并发 fork！
	rig.strat.OnTurnSettled(context.Background(), "turn-concurrent-idle")
	if got := rig.forkCount.Load(); got != 1 {
		t.Fatalf("P1-3 violation: OnTurnSettled launched concurrent fork while inFlight active, count=%d", got)
	}

	// 推进代次使在途 fork 失效，随后释放闸门让 runForkAsync 完成。
	_ = rig.strat.DiscardStagedSnapshot()
	// 此时 generation 已推进但旧 inFlight 仍未完成，再调一次 BeforeTurn 也绝不能启动第二条并发 fork（P1-3）。
	ancDuringOld, errDuringOld := rig.strat.BeforeTurn(context.Background(), 2, "turn-p13")
	if errDuringOld != nil || ancDuringOld != nil {
		t.Fatalf("expected P1-3 skip while old-gen inFlight still active, got anchor=%+v err=%v", ancDuringOld, errDuringOld)
	}
	if got := rig.forkCount.Load(); got != 1 {
		t.Fatalf("P1-3 violation: BeforeTurn launched second concurrent fork while old-gen inFlight active, count=%d", got)
	}

	close(gate1)

	// 验证 snap-fork-1 被送入 orphanNotify，且原等待的 BeforeTurn 绝没有领用它！
	select {
	case gotOrphan := <-rig.orphanNotify:
		if gotOrphan != "snap-fork-1" {
			t.Fatalf("expected invalidated snap-fork-1 routed to orphan purge, got %q", gotOrphan)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for P0-1 disposed snapshot orphan notification")
	}
	res := <-resCh
	if res.anchor != nil && res.anchor.PreTurnExternalID == "snap-fork-1" {
		t.Fatalf("P0-1 SECURITY VIOLATION: BeforeTurn claimed Use-After-Dispose snapshot snap-fork-1!")
	}

	// === 场景 B（P0-2 跨轮 Stale-Snapshot 投毒零复现）===
	// Turn 1 空闲期预分叉出 snap-fork-2 落入 stagedSnapID；随后新轮次未领用直接 StartTurn（调用 invalidateStagedPreForkForTurnStart），
	// snap-fork-2 必须立即被弹出回收，下一轮 BeforeTurn 绝不能领用到 Turn 1 的陈旧 snap-fork-2！
	rig.forkGateMu.Lock()
	rig.forkGate = nil
	rig.forkGateMu.Unlock()

	rig.strat.OnTurnSettled(context.Background(), "turn-1")
	waitForStagedSnap(t, rig.sess, "snap-fork-2")

	rig.sess.invalidateStagedPreForkForTurnStart()
	select {
	case gotOrphan := <-rig.orphanNotify:
		if gotOrphan != "snap-fork-2" {
			t.Fatalf("P0-2 violation: expected stale staged snap-fork-2 disposed on turn start, got %q", gotOrphan)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for P0-2 stale staged snapshot disposal")
	}

	ancNext, errNext := rig.strat.BeforeTurn(context.Background(), 3, "turn-3")
	if errNext != nil || ancNext == nil || ancNext.PreTurnExternalID == "snap-fork-2" {
		t.Fatalf("P0-2 violation: Turn 3 must receive fresh snap-fork-3, got anchor=%+v err=%v", ancNext, errNext)
	}
	if ancNext.PreTurnExternalID != "snap-fork-3" {
		t.Fatalf("expected fresh snap-fork-3, got %q", ancNext.PreTurnExternalID)
	}
}
