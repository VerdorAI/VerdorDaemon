package background

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/VerdorAI/VerdorDaemon/internal/redact"
)

func TestRelPathForTaskLayoutAndValidation(t *testing.T) {
	t.Parallel()

	p1, err := RelPathForTask("sess_123", "/ws/a", "bg_1")
	if err != nil || p1 != "task-logs/sess_123/bg_1.log" {
		t.Fatalf("unexpected session log rel path: %q err=%v", p1, err)
	}

	p2, err := RelPathForTask("", "/ws/project-a", "bg_2")
	if err != nil || !strings.HasPrefix(p2, "task-logs/_workspace/") || !strings.HasSuffix(p2, "/bg_2.log") {
		t.Fatalf("unexpected workspace log rel path: %q err=%v", p2, err)
	}
	parts := strings.Split(p2, "/")
	if len(parts) != 4 || len(parts[2]) != 16 {
		t.Fatalf("expected 16-hex workspace hash bucket, got %q", p2)
	}

	p3, err := RelPathForTask("", "", "bg_3")
	if err != nil || p3 != "task-logs/_workspace/_global/bg_3.log" {
		t.Fatalf("unexpected global workspace log rel path: %q err=%v", p3, err)
	}

	if _, err := RelPathForTask("../escape", "", "bg_4"); err == nil {
		t.Fatal("expected error for traversal sessionID")
	}
	if _, err := RelPathForTask("sess_1", "", "bad/id"); err == nil {
		t.Fatal("expected error for slash in taskID")
	}
}

func TestTaskLogStorePermissionsSymlinkGuardAndRollingUTF8(t *testing.T) {
	t.Parallel()

	baseDir := t.TempDir()
	store, err := NewTaskLogStore(TaskLogStoreOptions{
		BaseDir:         baseDir,
		MaxTaskBytes:    90,
		RetainTaskBytes: 50,
	})
	if err != nil {
		t.Fatalf("NewTaskLogStore: %v", err)
	}

	relPath, err := RelPathForTask("sess_utf8", "", "bg_roll")
	if err != nil {
		t.Fatalf("RelPathForTask: %v", err)
	}

	// 写入 40 个中文字符（120 字节 > MaxTaskBytes=90），触发 UTF-8 边界安全滚动截断。
	fullText := strings.Repeat("幽篁测试", 10) // 40 runes = 120 bytes
	res1, err := store.Append(relPath, []byte(fullText[:60]))
	if err != nil {
		t.Fatalf("Append part1: %v", err)
	}
	if res1.Truncated || res1.TotalOffset != 60 || res1.EarliestOffset != 0 {
		t.Fatalf("unexpected res1: %+v", res1)
	}

	res2, err := store.Append(relPath, []byte(fullText[60:]))
	if err != nil {
		t.Fatalf("Append part2: %v", err)
	}
	if !res2.Truncated || res2.TotalOffset != 120 || res2.DiskSize > 50 || res2.EarliestOffset != res2.TotalOffset-res2.DiskSize {
		t.Fatalf("unexpected res2 after roll truncation: %+v", res2)
	}

	// Unix 下核验 0700 目录与 0600 文件权限。
	if runtime.GOOS != "windows" {
		dirInfo, err := os.Stat(filepath.Join(baseDir, "task-logs", "sess_utf8"))
		if err != nil {
			t.Fatalf("stat session log dir: %v", err)
		}
		if perm := dirInfo.Mode().Perm(); perm != 0o700 {
			t.Fatalf("expected session dir perm 0700, got %o", perm)
		}
		fileInfo, err := os.Stat(filepath.Join(baseDir, filepath.FromSlash(relPath)))
		if err != nil {
			t.Fatalf("stat log file: %v", err)
		}
		if perm := fileInfo.Mode().Perm(); perm != 0o600 {
			t.Fatalf("expected log file perm 0600, got %o", perm)
		}
	}

	// 模拟进程重启后使用新 TaskLogStore 实例与 SQLite 持久化的 totalOffset 无损读取分页。
	reopened, err := NewTaskLogStore(TaskLogStoreOptions{BaseDir: baseDir})
	if err != nil {
		t.Fatalf("reopen TaskLogStore: %v", err)
	}

	// 1. 先按小窗口 tail_bytes=20 读取尾部，再按 before_offset 逐页向上翻至 earliestAvail，
	// 拼接结果必须 100% 合法 UTF-8 且与完整截断后尾部一致。
	var pages [][]byte
	tail, sOff, eOff, earliest, hasMore, err := reopened.ReadRange(relPath, res2.TotalOffset, 0, 20, 0, 0)
	if err != nil {
		t.Fatalf("ReadRange tail: %v", err)
	}
	if !utf8.Valid(tail) || eOff != res2.TotalOffset || earliest != res2.EarliestOffset {
		t.Fatalf("invalid tail read: valid=%v s=%d e=%d earliest=%d", utf8.Valid(tail), sOff, eOff, earliest)
	}
	pages = append(pages, tail)
	cursor := sOff
	for hasMore {
		prev, ps, pe, _, more, rErr := reopened.ReadRange(relPath, res2.TotalOffset, 0, 20, cursor, 0)
		if rErr != nil {
			t.Fatalf("ReadRange before %d: %v", cursor, rErr)
		}
		if !utf8.Valid(prev) || pe != cursor {
			t.Fatalf("invalid before page: valid=%v ps=%d pe=%d cursor=%d", utf8.Valid(prev), ps, pe, cursor)
		}
		pages = append([][]byte{prev}, pages...)
		cursor = ps
		hasMore = more
	}
	var stitched bytes.Buffer
	for _, p := range pages {
		stitched.Write(p)
	}
	if uint64(stitched.Len()) != res2.DiskSize || !utf8.Valid(stitched.Bytes()) {
		t.Fatalf("stitched len=%d want=%d valid=%v", stitched.Len(), res2.DiskSize, utf8.Valid(stitched.Bytes()))
	}
	if !strings.HasSuffix(fullText, stitched.String()) {
		t.Fatalf("expected stitched tail %q to be suffix of fullText", stitched.String())
	}

	// 2. 验证 after_offset 增量续读与 UTF-8 尾部对齐。
	var forward bytes.Buffer
	fwdCur := earliest
	for fwdCur < res2.TotalOffset {
		part, fs, fe, _, _, rErr := reopened.ReadRange(relPath, res2.TotalOffset, 0, 17, 0, fwdCur)
		if rErr != nil {
			t.Fatalf("ReadRange after %d: %v", fwdCur, rErr)
		}
		if !utf8.Valid(part) || fs != fwdCur || fe <= fwdCur {
			t.Fatalf("invalid after page: valid=%v fs=%d fe=%d cur=%d", utf8.Valid(part), fs, fe, fwdCur)
		}
		forward.Write(part)
		fwdCur = fe
	}
	if forward.String() != stitched.String() {
		t.Fatalf("forward incremental %q != backward stitched %q", forward.String(), stitched.String())
	}

	// 3. 拒绝路径穿越与符号链接。
	if _, err := store.Append("task-logs/../../outside.log", []byte("x")); err == nil {
		t.Fatal("expected traversal path rejected")
	}
	if runtime.GOOS != "windows" {
		targetFile := filepath.Join(t.TempDir(), "outside.txt")
		_ = os.WriteFile(targetFile, []byte("secret"), 0o600)
		linkRel := "task-logs/sess_utf8/symlink_task.log"
		if err := os.Symlink(targetFile, filepath.Join(baseDir, filepath.FromSlash(linkRel))); err != nil {
			t.Fatalf("create test symlink: %v", err)
		}
		if _, err := store.Append(linkRel, []byte("evil")); err == nil {
			t.Fatal("expected symlink Append rejected")
		}
		if _, _, _, _, _, err := store.ReadRange(linkRel, 10, 0, 64, 0, 0); err == nil {
			t.Fatal("expected symlink ReadRange rejected")
		}
		if err := store.DeleteLog(linkRel); err == nil {
			t.Fatal("expected symlink DeleteLog rejected")
		}
	}
}

func TestTaskLogStoreQuotaLRUEvictionAndDeleteSession(t *testing.T) {
	t.Parallel()

	baseDir := t.TempDir()
	active := map[string]bool{"bg_active": true}
	var evictedIDs []string

	store, err := NewTaskLogStore(TaskLogStoreOptions{
		BaseDir:           baseDir,
		MaxTaskBytes:      1024,
		RetainTaskBytes:   768,
		SessionQuotaBytes: 120,
		GlobalQuotaBytes:  200,
		IsTaskActive: func(taskID string) bool {
			return active[taskID]
		},
		OnLogEvicted: func(taskID, _ string) {
			evictedIDs = append(evictedIDs, taskID)
		},
	})
	if err != nil {
		t.Fatalf("NewTaskLogStore: %v", err)
	}

	relOld, _ := RelPathForTask("sess_q", "", "bg_old")
	relActive, _ := RelPathForTask("sess_q", "", "bg_active")
	relNew, _ := RelPathForTask("sess_q", "", "bg_new")

	if _, err := store.Append(relOld, bytes.Repeat([]byte("a"), 60)); err != nil {
		t.Fatalf("append bg_old: %v", err)
	}
	// 显式将 bg_old 修改时间设为更早，保证确定性 LRU 排序。
	oldTime := time.Now().Add(-10 * time.Minute)
	_ = os.Chtimes(filepath.Join(baseDir, filepath.FromSlash(relOld)), oldTime, oldTime)

	if _, err := store.Append(relActive, bytes.Repeat([]byte("b"), 50)); err != nil {
		t.Fatalf("append bg_active: %v", err)
	}
	// 追加 bg_new（50 字节）后总计 160 > SessionQuotaBytes(120)，应仅淘汰终态 bg_old 而保护活跃 bg_active。
	if _, err := store.Append(relNew, bytes.Repeat([]byte("c"), 50)); err != nil {
		t.Fatalf("append bg_new: %v", err)
	}

	if len(evictedIDs) != 1 || evictedIDs[0] != "bg_old" {
		t.Fatalf("expected only bg_old evicted, got %+v", evictedIDs)
	}
	if _, _, _, _, _, err := store.ReadRange(relOld, 60, 0, 64, 0, 0); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected bg_old removed, got err=%v", err)
	}
	if chunk, _, _, _, _, err := store.ReadRange(relActive, 50, 0, 64, 0, 0); err != nil || len(chunk) != 50 {
		t.Fatalf("expected active bg_active preserved, len=%d err=%v", len(chunk), err)
	}

	// DeleteSessionDir 彻底清理会话日志目录。
	if err := store.DeleteSessionDir("sess_q"); err != nil {
		t.Fatalf("DeleteSessionDir: %v", err)
	}
	if _, err := os.Stat(filepath.Join(baseDir, "task-logs", "sess_q")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected session log dir removed, got err=%v", err)
	}
}

func TestStreamSanitizerCrossChunkUTF8SecretsAndInteractivePrompt(t *testing.T) {
	t.Parallel()

	sessionTok := "mcp_live_secret_token_987654"
	san := NewStreamSanitizer(
		"sess_s1",
		func(sessionID string) []string {
			if sessionID == "sess_s1" {
				return []string{sessionTok}
			}
			return nil
		},
		func(_ string, raw string) string {
			return strings.ReplaceAll(raw, "/real/host/repo", "/virtual/repo")
		},
	)

	// 1. 普通交互提示符不得被挂起，必须零延迟透出。
	if out := san.Write([]byte("verdor$ ")); string(out) != "verdor$ " {
		t.Fatalf("expected prompt emitted immediately, got %q", string(out))
	}

	// 2. 跨分片拆断的多字节中文 UTF-8 字符必须在合并后完整透出。
	zh := []byte("你好世界")
	var zhOut bytes.Buffer
	for i := 0; i < len(zh); i++ {
		part := san.Write(zh[i : i+1])
		if !utf8.Valid(part) {
			t.Fatalf("chunk %d produced invalid UTF-8: %x", i, part)
		}
		zhOut.Write(part)
	}
	if zhOut.String() != "你好世界" {
		t.Fatalf("expected intact UTF-8 string, got %q", zhOut.String())
	}

	// 3. 跨 chunk 拆分的 VERDOR_MCP_TOKEN、Bearer 令牌与会话精确密钥均须完整脱敏，同时保留邮箱与翻译虚拟路径。
	chunks := []string{
		"\nAuthor: Alice <author@example.com> at /real/host/repo\n",
		"export VERDOR_MCP_",
		"TOKEN=env_secret_",
		"part2\n",
		"Header: Bearer sk-ant-",
		"split_secret_xyz\n",
		"exact=mcp_live_sec",
		"ret_token_987654 ok\n",
		"tail_eof VERDOR_MCP_TOKEN=eof_secret_val",
	}
	var all bytes.Buffer
	for _, c := range chunks {
		part := san.Write([]byte(c))
		if !utf8.Valid(part) {
			t.Fatalf("invalid UTF-8 emitted for chunk %q", c)
		}
		all.Write(part)
	}
	all.Write(san.Flush())
	got := all.String()

	for _, leaked := range []string{"env_secret_part2", "split_secret_xyz", sessionTok, "eof_secret_val", "/real/host/repo"} {
		if strings.Contains(got, leaked) {
			t.Fatalf("StreamSanitizer leaked %q in:\n%s", leaked, got)
		}
	}
	if !strings.Contains(got, "author@example.com") {
		t.Fatalf("expected email preserved verbatim, got:\n%s", got)
	}
	if !strings.Contains(got, "/virtual/repo") {
		t.Fatalf("expected virtual path translation applied, got:\n%s", got)
	}
	if !strings.Contains(got, redact.Placeholder) {
		t.Fatalf("expected placeholder in sanitized output:\n%s", got)
	}
}
