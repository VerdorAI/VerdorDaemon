package external

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func mustWriteDummyConvDB(t *testing.T, geminiDir, id string, size int) string {
	t.Helper()
	convDir := filepath.Join(geminiDir, "antigravity-cli", "conversations")
	if err := os.MkdirAll(convDir, 0o700); err != nil {
		t.Fatalf("mkdir conversations: %v", err)
	}
	p := filepath.Join(convDir, id+".db")
	if err := os.WriteFile(p, make([]byte, size), 0o600); err != nil {
		t.Fatalf("write dummy db: %v", err)
	}
	return p
}

func TestAntigravityPurgeControlledHomeAndRefusesSilentNotFound(t *testing.T) {
	if runtime.GOOS == "windows" {
		return
	}
	stateDir := t.TempDir()
	acctGemini := filepath.Join(stateDir, "harness-accounts", "antigravity", "acct_test01", ".gemini")
	cleanGemini := filepath.Join(stateDir, "harness-profiles", "agy-clean")

	// 1. 模拟真实 agy 忽略 GEMINI_DIR、仅按 $HOME/.gemini/antigravity-cli/conversations/ 删除的桩脚本。
	logPath := filepath.Join(stateDir, "calls.log")
	realLikeAgy := filepath.Join(stateDir, "mock-agy-home-only.sh")
	script := `#!/bin/sh
echo "HOME=$HOME ARGS=$*" >> "` + logPath + `"
if [ "$1" = "conversations" ] && [ "$2" = "clean" ] && [ "$3" = "--yes" ]; then
  shift 3
  for id in "$@"; do
    f="$HOME/.gemini/antigravity-cli/conversations/$id.db"
    if [ ! -f "$f" ]; then
      echo "Error: conversation \"$id\" not found" >&2
      exit 1
    fi
    rm -f "$f"
  done
  exit 0
fi
exit 2
`
	if err := os.WriteFile(realLikeAgy, []byte(script), 0o700); err != nil {
		t.Fatalf("write mock agy: %v", err)
	}

	// 2. 构造一个永远报 "not found" 却不删文件的故障脚本，验证绝不静默假成功！
	buggyAgy := filepath.Join(stateDir, "mock-agy-notfound.sh")
	buggyScript := "#!/bin/sh\necho 'Error: conversation \"stub\" not found' >&2\nexit 1\n"
	if err := os.WriteFile(buggyAgy, []byte(buggyScript), 0o700); err != nil {
		t.Fatalf("write buggy agy: %v", err)
	}

	drv := NewAntigravityDriverWithPaths("", stateDir)

	// 2A. 故障脚本返回 not found 但文件仍在磁盘上 -> 必须报错！
	stuckID := uuid.NewString()
	stuckPath := mustWriteDummyConvDB(t, acctGemini, stuckID, 1024)
	buggyProf, _ := json.Marshal(antigravityPurgeProfile{BinaryPath: buggyAgy, GeminiDir: acctGemini})
	err := drv.PurgeExternalSession(context.Background(), contracts.HarnessStoragePurgeTarget{
		OriginSessionID:   "sess-stuck",
		HarnessKind:       corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		ProviderID:        "antigravity",
		ExternalSessionID: stuckID,
		LaunchProfileJSON: string(buggyProf),
	})
	if err == nil || !strings.Contains(err.Error(), "left snapshot") {
		t.Fatalf("expected post-clean Lstat error when file stays on disk, got: %v", err)
	}
	if _, sErr := os.Lstat(stuckPath); sErr != nil {
		t.Fatalf("expected stuck file still on disk, stat err=%v", sErr)
	}

	// 2B. 独立多账号目录 acct_test01/.gemini：直指 HOME=acct_test01 精准物理删除。
	acctID := uuid.NewString()
	acctPath := mustWriteDummyConvDB(t, acctGemini, acctID, 2048)
	acctProf, _ := json.Marshal(antigravityPurgeProfile{BinaryPath: realLikeAgy, GeminiDir: acctGemini})
	if err := drv.PurgeExternalSession(context.Background(), contracts.HarnessStoragePurgeTarget{
		OriginSessionID:   "sess-acct",
		HarnessKind:       corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		ProviderID:        "antigravity",
		ExternalSessionID: acctID,
		LaunchProfileJSON: string(acctProf),
	}); err != nil {
		t.Fatalf("PurgeExternalSession acct failed: %v", err)
	}
	if _, sErr := os.Lstat(acctPath); !os.IsNotExist(sErr) {
		t.Fatalf("expected acct db removed from disk, stat err=%v", sErr)
	}

	// 2C. 旧隔离目录 agy-clean（无 .gemini 中间层）：通过 0700 临时桥接 HOME 精准删除。
	cleanID := uuid.NewString()
	cleanPath := mustWriteDummyConvDB(t, cleanGemini, cleanID, 2048)
	cleanProf, _ := json.Marshal(antigravityPurgeProfile{BinaryPath: realLikeAgy, GeminiDir: cleanGemini})
	if err := drv.PurgeExternalSession(context.Background(), contracts.HarnessStoragePurgeTarget{
		OriginSessionID:   "sess-clean",
		HarnessKind:       corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		ProviderID:        "antigravity",
		ExternalSessionID: cleanID,
		LaunchProfileJSON: string(cleanProf),
	}); err != nil {
		t.Fatalf("PurgeExternalSession agy-clean failed: %v", err)
	}
	if _, sErr := os.Lstat(cleanPath); !os.IsNotExist(sErr) {
		t.Fatalf("expected agy-clean db removed from disk, stat err=%v", sErr)
	}

	// 2D. 归档/压缩兜底：LaunchProfileJSON 仅含 account_id、缺少 gemini_dir 时按 stateDir 精准路由！
	archID := uuid.NewString()
	archPath := mustWriteDummyConvDB(t, acctGemini, archID, 1024)
	archProf, _ := json.Marshal(antigravityPurgeProfile{BinaryPath: realLikeAgy, AccountID: "acct_test01"})
	if err := drv.PurgeExternalSession(context.Background(), contracts.HarnessStoragePurgeTarget{
		OriginSessionID:   "sess-arch",
		HarnessKind:       corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		ProviderID:        "antigravity",
		ExternalSessionID: archID,
		LaunchProfileJSON: string(archProf),
	}); err != nil {
		t.Fatalf("PurgeExternalSession archive fallback failed: %v", err)
	}
	if _, sErr := os.Lstat(archPath); !os.IsNotExist(sErr) {
		t.Fatalf("expected archive fallback db removed, stat err=%v", sErr)
	}

	// 2E. 同域批量清理：3 个文件在单次 agy 调用中全量清空。
	_ = os.Remove(logPath)
	b1, b2, b3 := uuid.NewString(), uuid.NewString(), uuid.NewString()
	p1 := mustWriteDummyConvDB(t, acctGemini, b1, 512)
	p2 := mustWriteDummyConvDB(t, acctGemini, b2, 512)
	p3 := mustWriteDummyConvDB(t, acctGemini, b3, 512)
	batchErrs := drv.PurgeExternalSessionsBatch(context.Background(), []contracts.HarnessStoragePurgeTarget{
		{HarnessKind: corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, ProviderID: "antigravity", ExternalSessionID: b1, LaunchProfileJSON: string(acctProf)},
		{HarnessKind: corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, ProviderID: "antigravity", ExternalSessionID: b2, LaunchProfileJSON: string(acctProf)},
		{HarnessKind: corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, ProviderID: "antigravity", ExternalSessionID: b3, LaunchProfileJSON: string(acctProf)},
	})
	if len(batchErrs) != 0 {
		t.Fatalf("expected zero batch errors, got %v", batchErrs)
	}
	for _, p := range []string{p1, p2, p3} {
		if _, sErr := os.Lstat(p); !os.IsNotExist(sErr) {
			t.Fatalf("expected batch db %s removed, stat err=%v", p, sErr)
		}
	}
	logRaw, _ := os.ReadFile(logPath)
	lines := strings.Split(strings.TrimSpace(string(logRaw)), "\n")
	if len(lines) != 1 {
		t.Fatalf("expected single batched agy invocation for 3 same-dir IDs, got %d calls: %q", len(lines), string(logRaw))
	}
}

func TestACPIdlePreForkZeroLatencyClaimCircuitBreakerAndTimeoutOrphan(t *testing.T) {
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

	var (
		forkCount    atomic.Int32
		closeCount   atomic.Int32
		forkDelayMs  atomic.Int64
		orphansMu    sync.Mutex
		orphanIDs    []string
		orphanNotify = make(chan string, 8)
		writeMu      sync.Mutex
	)

	// 后台模拟 ACP 服务端处理 session/fork 与 session/close。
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
				n := forkCount.Add(1)
				delay := time.Duration(forkDelayMs.Load()) * time.Millisecond
				go func(reqID int64, seq int32, d time.Duration) {
					if d > 0 {
						time.Sleep(d)
					}
					resp := fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"result":{"sessionId":"snap-fork-%d"}}`+"\n", reqID, seq)
					writeMu.Lock()
					_, _ = responsesW.Write([]byte(resp))
					writeMu.Unlock()
				}(req.ID, n, delay)
			case "session/close":
				closeCount.Add(1)
				resp := fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"result":{}}`+"\n", req.ID)
				writeMu.Lock()
				_, _ = responsesW.Write([]byte(resp))
				writeMu.Unlock()
			}
		}
	}()

	strat := s.RollbackStrategy().(*acpRollbackStrategy)
	strat.SetOrphanPurgeHandler(func(targets []contracts.HarnessStoragePurgeTarget) {
		orphansMu.Lock()
		for _, tgt := range targets {
			orphanIDs = append(orphanIDs, tgt.ExternalSessionID)
			select {
			case orphanNotify <- tgt.ExternalSessionID:
			default:
			}
		}
		orphansMu.Unlock()
	})

	// 1. 空闲期后台预分叉 -> BeforeTurn O(1) 零延迟领用（绝不再发第二次 fork）。
	strat.OnTurnSettled(context.Background(), "turn-1")
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		s.prefork.mu.Lock()
		ready := s.prefork.stagedSnapID != ""
		s.prefork.mu.Unlock()
		if ready {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	start := time.Now()
	anchor, err := strat.BeforeTurn(context.Background(), 1, "turn-2")
	elapsed := time.Since(start)
	if err != nil || anchor == nil || anchor.PreTurnExternalID != "snap-fork-1" {
		t.Fatalf("expected instant claim of snap-fork-1, got anchor=%+v err=%v", anchor, err)
	}
	if elapsed > 100*time.Millisecond {
		t.Fatalf("expected zero-latency claim, took %v", elapsed)
	}
	if got := forkCount.Load(); got != 1 {
		t.Fatalf("expected exactly 1 fork RPC, got %d", got)
	}

	// 2. 体积硬熔断：主库 .db 超过 maxDBBytes（4096）后跳过预分叉；压缩回阈值内后自动恢复。
	mainDB := mustWriteDummyConvDB(t, isoDir, s.externalSessionID, 8192)
	skippedAnchor, err := strat.BeforeTurn(context.Background(), 2, "turn-3")
	if err != nil || skippedAnchor != nil {
		t.Fatalf("expected size circuit breaker to skip pre-fork cleanly, got anchor=%+v err=%v", skippedAnchor, err)
	}
	if got := forkCount.Load(); got != 1 {
		t.Fatalf("circuit breaker must not issue session/fork, forkCount=%d", got)
	}
	if err := os.WriteFile(mainDB, make([]byte, 512), 0o600); err != nil {
		t.Fatalf("shrink main db: %v", err)
	}

	// 3. 超时防孤儿：BeforeTurn 等待超时退出后，迟到完成的 snap-fork-2 必须自动关闭并送入 orphanHandler！
	forkDelayMs.Store(120)
	shortCtx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	_, timeoutErr := strat.BeforeTurn(shortCtx, 3, "turn-4")
	cancel()
	if timeoutErr == nil {
		t.Fatalf("expected context deadline exceeded from short BeforeTurn")
	}
	select {
	case gotOrphan := <-orphanNotify:
		if gotOrphan != "snap-fork-2" {
			t.Fatalf("expected late timed-out snap-fork-2 routed to orphan purge, got %q", gotOrphan)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for late timed-out fork snap-fork-2 to be routed to orphan purge")
	}

	// 4. 空闲预热但用户直接关闭会话（未发下一轮）：Close() 必须回收未消费的 snap-fork-3！
	forkDelayMs.Store(0)
	strat.OnTurnSettled(context.Background(), "turn-4")
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		s.prefork.mu.Lock()
		ready := s.prefork.stagedSnapID == "snap-fork-3"
		s.prefork.mu.Unlock()
		if ready {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	s.discardStagedPreForkOnClose()
	select {
	case gotOrphan := <-orphanNotify:
		if gotOrphan != "snap-fork-3" {
			t.Fatalf("expected unconsumed staged snap-fork-3 purged on close, got %q", gotOrphan)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for unconsumed staged snapshot purge on close")
	}
	if closeCount.Load() < 3 {
		t.Fatalf("expected CloseSession called for forked checkpoints, got %d", closeCount.Load())
	}
}
