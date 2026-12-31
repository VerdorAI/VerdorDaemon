package background

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestStreamSanitizerDoesNotDeadlockInteractivePrompts(t *testing.T) {
	t.Parallel()

	san := NewStreamSanitizer("sess_prompt", nil, nil)
	prompts := []string{
		"Password: ",
		"Enter secret: ",
		"Secret: ",
		"sudo password for alice: ",
		"Password:",
		"Proceed? [y/N] ",
	}
	for _, p := range prompts {
		got := string(san.Write([]byte(p)))
		if got != p {
			t.Fatalf("interactive prompt %q was swallowed/held: got %q", p, got)
		}
	}
	// HTTP 认证头前缀（无值）同样不得挂起，应立即输出（允许由脱敏器原地掩码）。
	if got := string(san.Write([]byte("Authorization: "))); got == "" {
		t.Fatal("expected Authorization: prompt not held/deadlocked")
	}

	// 一旦冒号后出现真实非空白值字符，仍须跨块脱敏（不回归既有防泄漏能力）。
	part1 := string(san.Write([]byte("password=top_")))
	part2 := string(san.Write([]byte("secret_val\n")))
	part3 := string(san.Flush())
	combined := part1 + part2 + part3
	if strings.Contains(combined, "top_secret_val") {
		t.Fatalf("expected secret value redacted across chunks, got %q", combined)
	}
}

func TestTranscriptCleanerStreaming10MiBProgressBarsZeroHeadLoss(t *testing.T) {
	t.Parallel()

	var out bytes.Buffer
	cleaner := NewTranscriptCleaner(func(chunk []byte) {
		out.Write(chunk)
	}, 0)

	// 1. 首部写入关键报错行（带 ANSI 颜色与跨块拆分的中文字符）。
	head := "\x1b[31mERROR: 关键依赖编译失败\x1b[0m\r\n"
	for i := 0; i < len(head); i += 2 {
		end := min(i+2, len(head))
		cleaner.Write([]byte(head[i:end]))
	}

	// 2. 注入 >10 MiB 的高频 \r 进度条刷新流（5000 帧 × ~2.1 KiB），验证 O(1) 行缓冲原地折叠零丢头。
	frameBody := strings.Repeat("#", 2048)
	for i := 1; i <= 5000; i++ {
		frame := fmt.Sprintf("\x1b[32m[%04d/5000] %s\x1b[0m\r", i, frameBody)
		cleaner.Write([]byte(frame))
	}
	cleaner.Write([]byte("\x1b]0;build title\x07\x1b[2K[5000/5000] DONE\n"))
	// 3. 验证退格 \b 对多字节中文符文的准确回删。
	cleaner.Write([]byte("完成测\b试\n"))
	cleaner.Flush()

	st := cleaner.Stats()
	if st.BinaryOmitted {
		t.Fatal("expected ANSI progress output not flagged as binary")
	}
	if st.TotalLines != 3 {
		t.Fatalf("expected 3 clean lines after folding 5000 CR frames, got %d:\n%s", st.TotalLines, out.String())
	}
	got := out.String()
	if !utf8.ValidString(got) {
		t.Fatal("cleaned transcript must be valid UTF-8")
	}
	if !strings.Contains(got, "ERROR: 关键依赖编译失败\n") {
		t.Fatalf("head error line lost after 10 MiB progress stream: %q", got)
	}
	if !strings.Contains(got, "[5000/5000] DONE\n") {
		t.Fatalf("final folded progress line missing: %q", got)
	}
	if !strings.Contains(got, "完成试\n") {
		t.Fatalf("UTF-8 backspace folding failed: %q", got)
	}
	if strings.Contains(got, "\x1b") {
		t.Fatalf("ANSI escape leaked into cleaned transcript: %q", got)
	}
}

func TestTranscriptCleaner64KiBLineCapAndBinarySampling(t *testing.T) {
	t.Parallel()

	// 1. 超过 64 KiB 无换行超长行必须在 64 KiB 边界自动切分，避免活动行缓冲失控。
	var longOut bytes.Buffer
	longCleaner := NewTranscriptCleaner(func(chunk []byte) {
		longOut.Write(chunk)
	}, 0)
	longCleaner.Write(bytes.Repeat([]byte("A"), contracts.QuickShellStreamLineBufferMaxBytes+100))
	longCleaner.Flush()
	if st := longCleaner.Stats(); st.TotalLines < 2 {
		t.Fatalf("expected >64 KiB line split into >=2 lines, got %d", st.TotalLines)
	}

	// 2. 前 8 KiB 样本出现 NUL 或 >15% 控制字节时立即判定 binaryOmitted=true。
	var binOut bytes.Buffer
	binCleaner := NewTranscriptCleaner(func(chunk []byte) {
		binOut.Write(chunk)
	}, 0)
	binCleaner.Write([]byte{0x89, 'P', 'N', 'G', 0x00, 0x01, 0x02, 0x03, 0xff})
	binCleaner.Flush()
	if !binCleaner.Stats().BinaryOmitted {
		t.Fatal("expected binary payload flagged as binaryOmitted")
	}
	if binOut.Len() != 0 {
		t.Fatalf("expected zero emitted bytes for binary payload, got %d", binOut.Len())
	}

	var ctrlOut bytes.Buffer
	ctrlCleaner := NewTranscriptCleaner(func(chunk []byte) { ctrlOut.Write(chunk) }, 0)
	ctrlCleaner.Write(append(bytes.Repeat([]byte("a"), 50), bytes.Repeat([]byte{0x01}, 20)...))
	ctrlCleaner.Flush()
	if !ctrlCleaner.Stats().BinaryOmitted {
		t.Fatal("expected >15% control bytes flagged as binaryOmitted")
	}
}

func TestBuildExcerpt25Head75TailAndGrepFallbackEarlyStop(t *testing.T) {
	t.Parallel()

	var sb strings.Builder
	for i := 1; i <= 500; i++ {
		fmt.Fprintf(&sb, "line-%03d: 幽篁构建日志内容 payload-%03d\n", i, i)
	}
	raw := []byte(sb.String())

	// 1. 25%/75% 头尾截断摘录。
	ex := BuildQuickShellExcerptFromBytes("bg_t1", raw, false, false, true, "task-logs/s/bg_t1.txt", 2048, 40)
	if !ex.Truncated || ex.TotalLines != 500 || len(ex.Content) > 2048 || !utf8.ValidString(ex.Content) {
		t.Fatalf("unexpected excerpt: truncated=%v lines=%d len=%d valid=%v", ex.Truncated, ex.TotalLines, len(ex.Content), utf8.ValidString(ex.Content))
	}
	if !strings.Contains(ex.Content, "line-001:") || !strings.Contains(ex.Content, "line-500:") {
		t.Fatalf("excerpt must preserve head and tail lines:\n%s", ex.Content)
	}
	if !strings.Contains(ex.Content, "verdor_read_shell_output") {
		t.Fatalf("excerpt truncation marker missing tool guidance:\n%s", ex.Content)
	}

	// 2. 非法 RE2 正则（如 "[unclosed"）自动平滑回退字面子串匹配，不报错。
	rawWithBracket := append(raw, []byte("line-501: fatal [unclosed token here\n")...)
	page := ReadQuickShellTranscriptFromBytes("bg_t1", "go test", rawWithBracket, false, false, "task-logs/s/bg_t1.txt", transcriptReadOpts{
		grep:         "[UNCLOSED",
		contextLines: 1,
		maxBytes:     4096,
	})
	if !strings.Contains(page.Content, "fatal [unclosed token here") {
		t.Fatalf("expected bad regex to fall back to literal match, got: %q", page.Content)
	}

	// 3. 达到 max_bytes 硬上限立即早停并标记 Truncated=true。
	capped := ReadQuickShellTranscriptFromBytes("bg_t1", "go test", raw, false, false, "task-logs/s/bg_t1.txt", transcriptReadOpts{
		startLine: 1,
		lineCount: 500,
		maxBytes:  512,
	})
	if !capped.Truncated || len(capped.Content) > 512 || !utf8.ValidString(capped.Content) || capped.StartLine != 1 {
		t.Fatalf("unexpected capped page: truncated=%v len=%d start=%d end=%d", capped.Truncated, len(capped.Content), capped.StartLine, capped.EndLine)
	}
}

func TestTaskLogStorePairedLogAndTxtRestartQuotaAndEviction(t *testing.T) {
	t.Parallel()

	baseDir := t.TempDir()
	active := map[string]bool{"bg_live": true}
	var evicted []string

	store, err := NewTaskLogStore(TaskLogStoreOptions{
		BaseDir:           baseDir,
		MaxTaskBytes:      1024,
		RetainTaskBytes:   768,
		SessionQuotaBytes: 220,
		GlobalQuotaBytes:  500,
		IsTaskActive:      func(taskID string) bool { return active[taskID] },
		OnLogEvicted:      func(taskID, _ string) { evicted = append(evicted, taskID) },
	})
	if err != nil {
		t.Fatalf("NewTaskLogStore: %v", err)
	}

	oldLog, _ := RelPathForTask("sess_pair", "", "bg_old")
	oldTxt, _ := TranscriptRelPath(oldLog)
	liveLog, _ := RelPathForTask("sess_pair", "", "bg_live")
	liveTxt, _ := TranscriptRelPath(liveLog)
	newLog, _ := RelPathForTask("sess_pair", "", "bg_new")
	newTxt, _ := TranscriptRelPath(newLog)

	if _, err := store.Append(oldLog, bytes.Repeat([]byte("a"), 60)); err != nil {
		t.Fatalf("append oldLog: %v", err)
	}
	if _, _, err := store.AppendTranscript(oldTxt, bytes.Repeat([]byte("a"), 60), 1024); err != nil {
		t.Fatalf("append oldTxt: %v", err)
	}
	past := time.Now().Add(-15 * time.Minute)
	_ = os.Chtimes(filepath.Join(baseDir, filepath.FromSlash(oldLog)), past, past)
	_ = os.Chtimes(filepath.Join(baseDir, filepath.FromSlash(oldTxt)), past, past)

	if _, err := store.Append(liveLog, bytes.Repeat([]byte("b"), 40)); err != nil {
		t.Fatalf("append liveLog: %v", err)
	}
	if _, _, err := store.AppendTranscript(liveTxt, bytes.Repeat([]byte("b"), 40), 1024); err != nil {
		t.Fatalf("append liveTxt: %v", err)
	}

	// 模拟进程重启：重新扫描磁盘须同时计入 .log 与 .txt 体积，且 extractTaskIDFromRelPath 保护活跃 bg_live.txt。
	reopened, err := NewTaskLogStore(TaskLogStoreOptions{
		BaseDir:           baseDir,
		MaxTaskBytes:      1024,
		RetainTaskBytes:   768,
		SessionQuotaBytes: 220,
		GlobalQuotaBytes:  500,
		IsTaskActive:      func(taskID string) bool { return active[taskID] },
		OnLogEvicted:      func(taskID, _ string) { evicted = append(evicted, taskID) },
	})
	if err != nil {
		t.Fatalf("reopen TaskLogStore: %v", err)
	}

	// 写入 bg_new (.log 30 + .txt 30 = 60)，总计 260 > 220 -> 成对淘汰 bg_old (.log + .txt)，严禁误删活跃 bg_live.txt。
	if _, err := reopened.Append(newLog, bytes.Repeat([]byte("c"), 30)); err != nil {
		t.Fatalf("append newLog: %v", err)
	}
	if _, _, err := reopened.AppendTranscript(newTxt, bytes.Repeat([]byte("c"), 30), 1024); err != nil {
		t.Fatalf("append newTxt: %v", err)
	}

	if len(evicted) != 1 || evicted[0] != "bg_old" {
		t.Fatalf("expected paired eviction of bg_old only, got %v", evicted)
	}
	if _, err := reopened.ReadTranscriptFile(oldTxt); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected oldTxt deleted with oldLog, err=%v", err)
	}
	if liveData, err := reopened.ReadTranscriptFile(liveTxt); err != nil || len(liveData) != 40 {
		t.Fatalf("expected active liveTxt preserved, len=%d err=%v", len(liveData), err)
	}
}
