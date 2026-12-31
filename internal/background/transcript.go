package background

import (
	"bytes"
	"context"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出流式增量清洗器与洁净摘录/分页读取接口（design/0104 §4.2）
// ==============================

// TranscriptStats 描述流式增量清洗器累计产出的洁净 UTF-8 统计快照。
type TranscriptStats struct {
	TotalLines    uint32 // 已提交的洁净总行数
	TotalBytes    uint64 // 已提交的洁净总字节数
	BinaryOmitted bool   // 是否在前 8 KiB 样本中检测到二进制载荷并省略正文
	HasOutput     bool   // 是否收到过任意原始输出字节
}

type ansiParseState uint8

const (
	ansiStateNormal ansiParseState = iota
	ansiStateEsc
	ansiStateCSI
	ansiStateOSC
	ansiStateDCS
	ansiStateAPC
	ansiStatePMOrSOS
	ansiStateCharset
	ansiStateEscIntermediate
)

const maxANSISequenceBytes = 4096 // 防御畸形未闭合 OSC/DCS/APC 吞噬整段输出

// TranscriptCleaner 是恒定 O(1) 内存的增量流式终端输出清洗器：
//   - 维护严格 <= 64 KiB 的当前未换行活动行缓冲，杜绝退出瞬间内存尖峰；
//   - 跨块解析并剥离 ANSI CSI/OSC/DCS/APC/2-byte 转义序列；
//   - 在活动行内原地折叠 `\r` 进度条覆盖与 `\b` UTF-8 符文退格，正确保留 `\r\n` 换行；
//   - 在前 8 KiB 有效负载样本中检测 NUL 或 >15% 控制/非法 UTF-8 字节并置 binaryOmitted=true。
type TranscriptCleaner struct {
	mu           sync.Mutex
	onCleanChunk func([]byte)
	memLimit     int

	state        ansiParseState
	escInString  bool
	escBytesRead int

	utf8Pending []byte
	lineBuf     []byte
	pendingCR   bool

	sampledBytes   int
	sampleBadBytes int
	binaryOmitted  bool
	hasOutput      bool

	totalLines uint32
	totalBytes uint64
	memBuf     bytes.Buffer
}

// NewTranscriptCleaner 创建新的流式增量清洗器。
// onCleanChunk 在每行闭合、行缓冲达 64 KiB 上限或 Flush 时接收纯 UTF-8 字节；
// keepInMemoryBytes > 0 时同时在内存中保留有界副本（供无磁盘 TaskLogStore 的轻量场景回退）。
func NewTranscriptCleaner(onCleanChunk func([]byte), keepInMemoryBytes int) *TranscriptCleaner {
	if keepInMemoryBytes < 0 {
		keepInMemoryBytes = 0
	}
	return &TranscriptCleaner{
		onCleanChunk: onCleanChunk,
		memLimit:     keepInMemoryBytes,
		lineBuf:      make([]byte, 0, 256),
	}
}

// Write 向增量清洗器馈送已完成脱敏的原始字节分片，并按需触发洁净行回调。
func (c *TranscriptCleaner) Write(raw []byte) {
	if c == nil || len(raw) == 0 {
		return
	}

	var toEmit [][]byte

	c.mu.Lock()
	c.hasOutput = true
	if c.binaryOmitted {
		c.mu.Unlock()
		return
	}

	for _, b := range raw {
		if c.binaryOmitted {
			break
		}
		if c.consumeANSIByteLocked(b) {
			continue
		}
		c.consumePayloadByteLocked(b, &toEmit)
	}
	c.checkBinaryThresholdLocked()
	if c.binaryOmitted {
		toEmit = nil
	}
	cb := c.onCleanChunk
	c.mu.Unlock()

	if cb != nil {
		for _, chunk := range toEmit {
			cb(chunk)
		}
	}
}

// Flush 排空末尾残余未闭合字节与当前未换行活动行（用于进程退出收尾）。
func (c *TranscriptCleaner) Flush() {
	if c == nil {
		return
	}

	var toEmit [][]byte

	c.mu.Lock()
	if !c.binaryOmitted {
		if len(c.utf8Pending) > 0 {
			c.recordSampleBadLocked(len(c.utf8Pending))
			c.utf8Pending = nil
			c.checkBinaryThresholdLocked()
		}
		if !c.binaryOmitted && len(c.lineBuf) > 0 {
			c.commitActiveLineLocked(false, &toEmit)
		}
	}
	cb := c.onCleanChunk
	c.mu.Unlock()

	if cb != nil {
		for _, chunk := range toEmit {
			cb(chunk)
		}
	}
}

// Stats 返回清洗器当前的只读累计统计快照。
func (c *TranscriptCleaner) Stats() TranscriptStats {
	if c == nil {
		return TranscriptStats{}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return TranscriptStats{
		TotalLines:    c.totalLines,
		TotalBytes:    c.totalBytes,
		BinaryOmitted: c.binaryOmitted,
		HasOutput:     c.hasOutput,
	}
}

// PendingLine 返回当前尚未遇到换行的活动行副本（用于运行中快照如 detach_if_running）。
func (c *TranscriptCleaner) PendingLine() []byte {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.binaryOmitted || len(c.lineBuf) == 0 {
		return nil
	}
	cp := make([]byte, len(c.lineBuf))
	copy(cp, c.lineBuf)
	return cp
}

// InMemorySnapshot 返回无磁盘日志库场景下内存保留的洁净文本（含当前活动行）。
func (c *TranscriptCleaner) InMemorySnapshot() []byte {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.binaryOmitted {
		return nil
	}
	out := make([]byte, 0, c.memBuf.Len()+len(c.lineBuf))
	out = append(out, c.memBuf.Bytes()...)
	if len(c.lineBuf) > 0 {
		out = append(out, c.lineBuf...)
	}
	return out
}

// CleanBytesOneShot 对存量原始 .log 字节执行一次性清洗（仅用于缺失 .txt 时的兼容回退）。
func CleanBytesOneShot(raw []byte) (clean []byte, totalLines uint32, binaryOmitted bool) {
	var out bytes.Buffer
	cleaner := NewTranscriptCleaner(func(chunk []byte) {
		out.Write(chunk)
	}, 0)
	cleaner.Write(raw)
	cleaner.Flush()
	st := cleaner.Stats()
	if st.BinaryOmitted {
		return nil, 0, true
	}
	return out.Bytes(), st.TotalLines, false
}

// ==============================
// 导出 25%/75% 摘录构建与分页/Grep 检索实现
// ==============================

type transcriptReadOpts struct {
	startLine    uint32
	endLine      uint32
	lineCount    uint32
	tailLines    uint32
	grep         string
	contextLines uint32
	maxBytes     uint32
}

// BuildQuickShellExcerptFromBytes 基于洁净 UTF-8 文本构建 25% 头部 + 75% 尾部有界摘录（design/0104 §4.2）。
//
// 未超限时完整保留正文；超限时严格对齐 UTF-8 字符与完整行边界，并在省略处注入溯源工具指引。
func BuildQuickShellExcerptFromBytes(
	taskID string,
	raw []byte,
	rawLogRolled bool,
	binaryOmitted bool,
	transcriptAvail bool,
	displayPath string,
	maxBytes int,
	maxLines int,
) *contracts.QuickShellExcerpt {
	if maxBytes <= 0 {
		maxBytes = contracts.QuickShellDefaultExcerptMaxBytes
	}
	if maxBytes > contracts.QuickShellMaxExcerptBytes {
		maxBytes = contracts.QuickShellMaxExcerptBytes
	}
	if maxLines <= 0 {
		maxLines = contracts.QuickShellDefaultExcerptMaxLines
	}

	if binaryOmitted {
		return &contracts.QuickShellExcerpt{
			TaskID:                taskID,
			Content:               "",
			Truncated:             false,
			TotalLines:            0,
			TotalBytes:            uint64(len(raw)),
			RawLogRolled:          rawLogRolled,
			BinaryOmitted:         true,
			TranscriptAvailable:   transcriptAvail,
			TranscriptDisplayPath: displayPath,
		}
	}

	lines := splitCleanLines(raw)
	totalLines := uint32(len(lines))
	totalBytes := uint64(len(raw))
	full := strings.Join(lines, "\n")

	if len(full) <= maxBytes && len(lines) <= maxLines {
		return &contracts.QuickShellExcerpt{
			TaskID:                taskID,
			Content:               full,
			Truncated:             false,
			TotalLines:            totalLines,
			TotalBytes:            totalBytes,
			RawLogRolled:          rawLogRolled,
			BinaryOmitted:         false,
			TranscriptAvailable:   transcriptAvail,
			TranscriptDisplayPath: displayPath,
		}
	}

	// 预留省略标记空间，将剩余字节预算按 25% 头部 / 75% 尾部切分。
	markerTemplate := fmt.Sprintf(
		"\n... [omitted %d lines; use verdor_read_shell_output(task_id=%q, start_line=%d) for details] ...\n",
		totalLines, taskID, totalLines,
	)
	markerReserve := len(markerTemplate) + 16
	usableBytes := maxBytes - markerReserve
	if usableBytes < 64 {
		// 极小 maxBytes 时直接按 UTF-8 尾部安全截取，保证永不超上限。
		return &contracts.QuickShellExcerpt{
			TaskID:                taskID,
			Content:               string(trimToValidUTF8Prefix([]byte(full), maxBytes)),
			Truncated:             true,
			TotalLines:            totalLines,
			TotalBytes:            totalBytes,
			RawLogRolled:          rawLogRolled,
			BinaryOmitted:         false,
			TranscriptAvailable:   transcriptAvail,
			TranscriptDisplayPath: displayPath,
		}
	}

	headByteBudget := max(32, usableBytes/4)
	tailByteBudget := usableBytes - headByteBudget
	headLineBudget := max(1, maxLines/4)
	tailLineBudget := max(1, maxLines-headLineBudget)

	var headLines []string
	headBytes := 0
	for i := 0; i < len(lines) && len(headLines) < headLineBudget; i++ {
		line := lines[i]
		addBytes := len(line)
		if len(headLines) > 0 {
			addBytes++
		}
		if headBytes+addBytes > headByteBudget {
			if len(headLines) == 0 {
				headLines = append(headLines, string(trimToValidUTF8Prefix([]byte(line), headByteBudget)))
			}
			break
		}
		headLines = append(headLines, line)
		headBytes += addBytes
	}

	headEndIdx := len(headLines) // 0-based exclusive
	var tailRev []string
	tailBytes := 0
	for i := len(lines) - 1; i >= headEndIdx && len(tailRev) < tailLineBudget; i-- {
		line := lines[i]
		addBytes := len(line)
		if len(tailRev) > 0 {
			addBytes++
		}
		if tailBytes+addBytes > tailByteBudget {
			if len(tailRev) == 0 {
				tailRev = append(tailRev, string(trimToValidUTF8Suffix([]byte(line), tailByteBudget)))
			}
			break
		}
		tailRev = append(tailRev, line)
		tailBytes += addBytes
	}
	for i, j := 0, len(tailRev)-1; i < j; i, j = i+1, j-1 {
		tailRev[i], tailRev[j] = tailRev[j], tailRev[i]
	}

	tailStartIdx := len(lines) - len(tailRev) // 0-based inclusive
	omittedLines := max(0, tailStartIdx-headEndIdx)
	marker := fmt.Sprintf(
		"\n... [omitted %d lines; use verdor_read_shell_output(task_id=%q, start_line=%d) for details] ...\n",
		omittedLines, taskID, headEndIdx+1,
	)

	var out strings.Builder
	out.WriteString(strings.Join(headLines, "\n"))
	out.WriteString(marker)
	out.WriteString(strings.Join(tailRev, "\n"))
	result := out.String()
	if len(result) > maxBytes {
		result = string(trimToValidUTF8Prefix([]byte(result), maxBytes))
	}

	return &contracts.QuickShellExcerpt{
		TaskID:                taskID,
		Content:               result,
		Truncated:             true,
		TotalLines:            totalLines,
		TotalBytes:            totalBytes,
		RawLogRolled:          rawLogRolled,
		BinaryOmitted:         false,
		TranscriptAvailable:   transcriptAvail,
		TranscriptDisplayPath: displayPath,
	}
}

// ReadQuickShellTranscriptFromBytes 对洁净 UTF-8 文本执行按行区间、尾部或 grep（RE2 优先、坏正则回退字面子串）检索，
// 累计返回达到 max_bytes 硬上限（默认 32 KiB，最高 128 KiB）时立即早停。
func ReadQuickShellTranscriptFromBytes(
	taskID string,
	commandSummary string,
	raw []byte,
	rawLogRolled bool,
	binaryOmitted bool,
	displayPath string,
	opts transcriptReadOpts,
) *contracts.QuickShellTranscriptPage {
	maxBytes := int(opts.maxBytes)
	if maxBytes <= 0 {
		maxBytes = contracts.QuickShellDefaultReadMaxBytes
	}
	if maxBytes > contracts.QuickShellMaxReadBytes {
		maxBytes = contracts.QuickShellMaxReadBytes
	}

	if binaryOmitted {
		return &contracts.QuickShellTranscriptPage{
			TaskID:                taskID,
			CommandSummary:        commandSummary,
			Content:               "",
			StartLine:             0,
			EndLine:               0,
			TotalLines:            0,
			TotalBytes:            uint64(len(raw)),
			Truncated:             false,
			RawLogRolled:          rawLogRolled,
			BinaryOmitted:         true,
			TranscriptDisplayPath: displayPath,
		}
	}

	lines := splitCleanLines(raw)
	totalLines := uint32(len(lines))
	totalBytes := uint64(len(raw))

	if totalLines == 0 {
		return &contracts.QuickShellTranscriptPage{
			TaskID:                taskID,
			CommandSummary:        commandSummary,
			Content:               "",
			StartLine:             0,
			EndLine:               0,
			TotalLines:            0,
			TotalBytes:            totalBytes,
			Truncated:             false,
			RawLogRolled:          rawLogRolled,
			BinaryOmitted:         false,
			TranscriptDisplayPath: displayPath,
		}
	}

	grepQuery := strings.TrimSpace(opts.grep)
	if grepQuery != "" {
		if rs := []rune(grepQuery); len(rs) > 256 {
			grepQuery = string(rs[:256])
		}
		return readTranscriptWithGrep(taskID, commandSummary, lines, totalBytes, rawLogRolled, displayPath, grepQuery, opts, maxBytes)
	}

	start := int(opts.startLine)
	end := int(opts.endLine)
	if opts.tailLines > 0 && start == 0 {
		tailN := int(opts.tailLines)
		start = max(1, len(lines)-tailN+1)
		end = len(lines)
	} else {
		if start <= 0 {
			start = 1
		}
		if start > len(lines) {
			return &contracts.QuickShellTranscriptPage{
				TaskID:                taskID,
				CommandSummary:        commandSummary,
				Content:               "",
				StartLine:             0,
				EndLine:               0,
				TotalLines:            totalLines,
				TotalBytes:            totalBytes,
				Truncated:             false,
				RawLogRolled:          rawLogRolled,
				BinaryOmitted:         false,
				TranscriptDisplayPath: displayPath,
			}
		}
		switch {
		case end > 0:
			if end < start {
				end = start
			}
			if end > len(lines) {
				end = len(lines)
			}
		case opts.lineCount > 0:
			end = min(len(lines), start+int(opts.lineCount)-1)
		default:
			end = min(len(lines), start+contracts.QuickShellDefaultExcerptMaxLines-1)
		}
	}

	var (
		out         strings.Builder
		actualStart uint32
		actualEnd   uint32
		truncated   bool
	)
	for lineNum := start; lineNum <= end; lineNum++ {
		line := lines[lineNum-1]
		addLen := len(line)
		if out.Len() > 0 {
			addLen++
		}
		if out.Len()+addLen > maxBytes {
			if out.Len() == 0 {
				part := string(trimToValidUTF8Prefix([]byte(line), maxBytes))
				out.WriteString(part)
				actualStart = uint32(lineNum)
				actualEnd = uint32(lineNum)
			}
			truncated = true
			break
		}
		if out.Len() > 0 {
			out.WriteByte('\n')
		}
		out.WriteString(line)
		if actualStart == 0 {
			actualStart = uint32(lineNum)
		}
		actualEnd = uint32(lineNum)
	}
	if actualEnd < totalLines && end < len(lines) {
		truncated = true
	}

	return &contracts.QuickShellTranscriptPage{
		TaskID:                taskID,
		CommandSummary:        commandSummary,
		Content:               out.String(),
		StartLine:             actualStart,
		EndLine:               actualEnd,
		TotalLines:            totalLines,
		TotalBytes:            totalBytes,
		Truncated:             truncated,
		RawLogRolled:          rawLogRolled,
		BinaryOmitted:         false,
		TranscriptDisplayPath: displayPath,
	}
}

// ==============================
// 私有异步洁净文本写盘器、ANSI 状态机与检索辅助
// ==============================

type taskTranscriptWriter struct {
	store     *TaskLogStore
	relPath   string
	maxBytes  uint64
	onWritten func(diskSize uint64, capped bool)

	mu        sync.Mutex
	pending   [][]byte
	flushWait []chan struct{}
	closed    bool
	notify    chan struct{}
	done      chan struct{}
}

func newTaskTranscriptWriter(
	store *TaskLogStore,
	relPath string,
	maxBytes uint64,
	onWritten func(diskSize uint64, capped bool),
) *taskTranscriptWriter {
	w := &taskTranscriptWriter{
		store:     store,
		relPath:   relPath,
		maxBytes:  maxBytes,
		onWritten: onWritten,
		notify:    make(chan struct{}, 1),
		done:      make(chan struct{}),
	}
	go w.loop()
	return w
}

func (w *taskTranscriptWriter) enqueue(chunk []byte) {
	if w == nil || len(chunk) == 0 {
		return
	}
	cp := make([]byte, len(chunk))
	copy(cp, chunk)

	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return
	}
	w.pending = append(w.pending, cp)
	w.mu.Unlock()

	select {
	case w.notify <- struct{}{}:
	default:
	}
}

func (w *taskTranscriptWriter) flush(ctx context.Context) {
	if w == nil {
		return
	}
	waitCh := make(chan struct{})
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		select {
		case <-w.done:
		case <-ctx.Done():
		}
		return
	}
	w.flushWait = append(w.flushWait, waitCh)
	w.mu.Unlock()

	select {
	case w.notify <- struct{}{}:
	default:
	}

	select {
	case <-waitCh:
	case <-w.done:
	case <-ctx.Done():
	}
}

func (w *taskTranscriptWriter) isClosed() bool {
	if w == nil {
		return true
	}
	w.mu.Lock()
	closed := w.closed
	w.mu.Unlock()
	return closed
}

func (w *taskTranscriptWriter) closeAndWait() {
	if w == nil {
		return
	}
	w.mu.Lock()
	already := w.closed
	w.closed = true
	w.mu.Unlock()

	if !already {
		select {
		case w.notify <- struct{}{}:
		default:
		}
	}
	<-w.done
}

func (w *taskTranscriptWriter) loop() {
	defer close(w.done)

	for {
		w.mu.Lock()
		batch := w.pending
		w.pending = nil
		waiters := w.flushWait
		w.flushWait = nil
		closed := w.closed
		w.mu.Unlock()

		if len(batch) > 0 {
			combined := joinByteChunks(batch)
			if diskSize, capped, err := w.store.AppendTranscript(w.relPath, combined, w.maxBytes); err == nil && w.onWritten != nil {
				w.onWritten(diskSize, capped)
			}
		}

		for _, ch := range waiters {
			close(ch)
		}

		if closed {
			w.mu.Lock()
			empty := len(w.pending) == 0 && len(w.flushWait) == 0
			w.mu.Unlock()
			if empty {
				return
			}
			continue
		}

		<-w.notify
	}
}

// consumeANSIByteLocked 消费单个字节；若该字节属于转义序列则返回 true。
func (c *TranscriptCleaner) consumeANSIByteLocked(b byte) bool {
	switch c.state {
	case ansiStateNormal:
		if b == 0x1b {
			c.state = ansiStateEsc
			c.escInString = false
			c.escBytesRead = 0
			return true
		}
		return false

	case ansiStateEsc:
		switch b {
		case '[':
			c.state = ansiStateCSI
			c.escBytesRead = 0
		case ']':
			c.state = ansiStateOSC
			c.escInString = false
			c.escBytesRead = 0
		case 'P':
			c.state = ansiStateDCS
			c.escInString = false
			c.escBytesRead = 0
		case '_':
			c.state = ansiStateAPC
			c.escInString = false
			c.escBytesRead = 0
		case '^', 'X':
			c.state = ansiStatePMOrSOS
			c.escInString = false
			c.escBytesRead = 0
		case '(', ')', '*', '+', '-', '.', '/':
			c.state = ansiStateCharset
		default:
			if b >= 0x20 && b <= 0x2f {
				c.state = ansiStateEscIntermediate
				c.escBytesRead = 0
			} else {
				c.state = ansiStateNormal
			}
		}
		return true

	case ansiStateCharset:
		c.state = ansiStateNormal
		return true

	case ansiStateEscIntermediate:
		c.escBytesRead++
		if (b >= 0x30 && b <= 0x7e) || c.escBytesRead >= maxANSISequenceBytes {
			c.state = ansiStateNormal
		}
		return true

	case ansiStateCSI:
		c.escBytesRead++
		if (b >= 0x40 && b <= 0x7e) || c.escBytesRead >= maxANSISequenceBytes {
			c.state = ansiStateNormal
		}
		return true

	case ansiStateOSC:
		c.escBytesRead++
		if b == 0x07 || c.escBytesRead >= maxANSISequenceBytes {
			c.state = ansiStateNormal
			c.escInString = false
			return true
		}
		if c.escInString {
			if b == '\\' {
				c.state = ansiStateNormal
				c.escInString = false
				return true
			}
			c.escInString = b == 0x1b
			return true
		}
		if b == 0x1b {
			c.escInString = true
		}
		return true

	case ansiStateDCS, ansiStateAPC, ansiStatePMOrSOS:
		c.escBytesRead++
		if c.escBytesRead >= maxANSISequenceBytes {
			c.state = ansiStateNormal
			c.escInString = false
			return true
		}
		if c.escInString {
			if b == '\\' {
				c.state = ansiStateNormal
				c.escInString = false
				return true
			}
			c.escInString = b == 0x1b
			return true
		}
		if b == 0x1b {
			c.escInString = true
		}
		return true
	}
	c.state = ansiStateNormal
	return false
}

func (c *TranscriptCleaner) consumePayloadByteLocked(b byte, toEmit *[][]byte) {
	// 1. NUL 字节立即判定二进制输出（前 8 KiB 采样窗口内）。
	if c.sampledBytes < contracts.QuickShellBinarySampleBytes {
		if b == 0x00 {
			c.sampledBytes++
			c.sampleBadBytes++
			c.binaryOmitted = true
			c.lineBuf = c.lineBuf[:0]
			c.utf8Pending = nil
			return
		}
	}

	// 2. 纯 ASCII 字节快捷路径。
	if len(c.utf8Pending) == 0 && b < utf8.RuneSelf {
		if c.sampledBytes < contracts.QuickShellBinarySampleBytes {
			c.sampledBytes++
			if (b < 0x20 && b != '\t' && b != '\n' && b != '\r' && b != '\b' && b != '\f' && b != '\v') || b == 0x7f {
				c.sampleBadBytes++
			}
		}
		c.applyRuneLocked(rune(b), toEmit)
		return
	}

	// 3. 多字节 UTF-8 跨块拼装路径。
	c.utf8Pending = append(c.utf8Pending, b)
	if !utf8.FullRune(c.utf8Pending) {
		if len(c.utf8Pending) < utf8.UTFMax {
			return
		}
	}
	for len(c.utf8Pending) > 0 && (utf8.FullRune(c.utf8Pending) || len(c.utf8Pending) >= utf8.UTFMax) {
		r, sz := utf8.DecodeRune(c.utf8Pending)
		if r == utf8.RuneError && sz == 1 {
			c.recordSampleBadLocked(1)
			c.utf8Pending = c.utf8Pending[1:]
			continue
		}
		if c.sampledBytes < contracts.QuickShellBinarySampleBytes {
			c.sampledBytes += sz
		}
		c.utf8Pending = c.utf8Pending[sz:]
		c.applyRuneLocked(r, toEmit)
	}
}

func (c *TranscriptCleaner) recordSampleBadLocked(n int) {
	if c.sampledBytes >= contracts.QuickShellBinarySampleBytes {
		return
	}
	rem := contracts.QuickShellBinarySampleBytes - c.sampledBytes
	if n > rem {
		n = rem
	}
	c.sampledBytes += n
	c.sampleBadBytes += n
}

func (c *TranscriptCleaner) checkBinaryThresholdLocked() {
	if c.binaryOmitted || c.sampledBytes == 0 {
		return
	}
	if c.sampledBytes >= 16 && c.sampleBadBytes*100 > c.sampledBytes*15 {
		c.binaryOmitted = true
		c.lineBuf = c.lineBuf[:0]
		c.utf8Pending = nil
	}
}

func (c *TranscriptCleaner) applyRuneLocked(r rune, toEmit *[][]byte) {
	switch r {
	case '\r':
		c.pendingCR = true
		return
	case '\n':
		c.pendingCR = false
		c.commitActiveLineLocked(true, toEmit)
		return
	case '\b':
		if c.pendingCR {
			return
		}
		if len(c.lineBuf) > 0 {
			_, sz := utf8.DecodeLastRune(c.lineBuf)
			if sz > 0 && sz <= len(c.lineBuf) {
				c.lineBuf = c.lineBuf[:len(c.lineBuf)-sz]
			}
		}
		return
	case '\f', '\v':
		// 忽略罕见换页/垂直制表符，避免干扰洁净文本。
		return
	default:
		if r < 0x20 && r != '\t' || r == 0x7f {
			return
		}
	}

	if c.pendingCR {
		c.lineBuf = c.lineBuf[:0]
		c.pendingCR = false
	}

	var enc [utf8.UTFMax]byte
	n := utf8.EncodeRune(enc[:], r)
	if len(c.lineBuf)+n > contracts.QuickShellStreamLineBufferMaxBytes {
		c.commitActiveLineLocked(true, toEmit)
	}
	c.lineBuf = append(c.lineBuf, enc[:n]...)
}

func (c *TranscriptCleaner) commitActiveLineLocked(withNewline bool, toEmit *[][]byte) {
	chunkLen := len(c.lineBuf)
	if withNewline {
		chunkLen++
	}
	chunk := make([]byte, chunkLen)
	copy(chunk, c.lineBuf)
	if withNewline {
		chunk[len(c.lineBuf)] = '\n'
	}
	c.lineBuf = c.lineBuf[:0]

	c.totalLines++
	c.totalBytes += uint64(len(chunk))
	if c.memLimit > 0 && c.memBuf.Len() < c.memLimit {
		avail := c.memLimit - c.memBuf.Len()
		if len(chunk) <= avail {
			c.memBuf.Write(chunk)
		} else {
			c.memBuf.Write(trimToValidUTF8Prefix(chunk, avail))
		}
	}
	*toEmit = append(*toEmit, chunk)
}

func readTranscriptWithGrep(
	taskID string,
	commandSummary string,
	lines []string,
	totalBytes uint64,
	rawLogRolled bool,
	displayPath string,
	grepQuery string,
	opts transcriptReadOpts,
	maxBytes int,
) *contracts.QuickShellTranscriptPage {
	ctxLines := int(opts.contextLines)
	if ctxLines < 0 {
		ctxLines = 0
	}
	if ctxLines > 10 {
		ctxLines = 10
	}

	var matcher func(string) bool
	if re, err := regexp.Compile(grepQuery); err == nil {
		matcher = re.MatchString
	} else {
		lowerQ := strings.ToLower(grepQuery)
		matcher = func(line string) bool {
			return strings.Contains(strings.ToLower(line), lowerQ)
		}
	}

	startIdx := 0
	if opts.startLine > 1 {
		startIdx = int(opts.startLine) - 1
	}
	endIdx := len(lines)
	if opts.endLine > 0 && int(opts.endLine) < endIdx {
		endIdx = int(opts.endLine)
	}
	if startIdx >= endIdx {
		return &contracts.QuickShellTranscriptPage{
			TaskID:                taskID,
			CommandSummary:        commandSummary,
			TotalLines:            uint32(len(lines)),
			TotalBytes:            totalBytes,
			RawLogRolled:          rawLogRolled,
			TranscriptDisplayPath: displayPath,
		}
	}

	maxReturnedLines := int(opts.lineCount)
	if maxReturnedLines <= 0 {
		maxReturnedLines = contracts.QuickShellDefaultExcerptMaxLines
	}

	selected := make([]bool, len(lines))
	matchedAny := false
	for i := startIdx; i < endIdx; i++ {
		if matcher(lines[i]) {
			matchedAny = true
			lo := max(startIdx, i-ctxLines)
			hi := min(endIdx-1, i+ctxLines)
			for j := lo; j <= hi; j++ {
				selected[j] = true
			}
		}
	}

	if !matchedAny {
		return &contracts.QuickShellTranscriptPage{
			TaskID:                taskID,
			CommandSummary:        commandSummary,
			TotalLines:            uint32(len(lines)),
			TotalBytes:            totalBytes,
			RawLogRolled:          rawLogRolled,
			TranscriptDisplayPath: displayPath,
		}
	}

	var (
		out         strings.Builder
		actualStart uint32
		actualEnd   uint32
		emitted     int
		prevLineNum int
		truncated   bool
	)
	for i := startIdx; i < endIdx; i++ {
		if !selected[i] {
			continue
		}
		if emitted >= maxReturnedLines {
			truncated = true
			break
		}
		lineNum := i + 1
		var piece strings.Builder
		if out.Len() > 0 {
			if ctxLines > 0 && prevLineNum > 0 && lineNum > prevLineNum+1 {
				piece.WriteString("\n--\n")
			} else {
				piece.WriteByte('\n')
			}
		}
		fmt.Fprintf(&piece, "%d: %s", lineNum, lines[i])
		entry := piece.String()
		if out.Len()+len(entry) > maxBytes {
			if out.Len() == 0 {
				out.WriteString(string(trimToValidUTF8Prefix([]byte(entry), maxBytes)))
				actualStart = uint32(lineNum)
				actualEnd = uint32(lineNum)
			}
			truncated = true
			break
		}
		out.WriteString(entry)
		if actualStart == 0 {
			actualStart = uint32(lineNum)
		}
		actualEnd = uint32(lineNum)
		prevLineNum = lineNum
		emitted++
	}

	return &contracts.QuickShellTranscriptPage{
		TaskID:                taskID,
		CommandSummary:        commandSummary,
		Content:               out.String(),
		StartLine:             actualStart,
		EndLine:               actualEnd,
		TotalLines:            uint32(len(lines)),
		TotalBytes:            totalBytes,
		Truncated:             truncated,
		RawLogRolled:          rawLogRolled,
		TranscriptDisplayPath: displayPath,
	}
}

func splitCleanLines(raw []byte) []string {
	if len(raw) == 0 {
		return nil
	}
	s := string(raw)
	s = strings.TrimSuffix(s, "\n")
	if s == "" {
		return nil
	}
	return strings.Split(s, "\n")
}

func trimToValidUTF8Suffix(b []byte, maxBytes int) []byte {
	if maxBytes <= 0 || len(b) == 0 {
		return nil
	}
	if len(b) <= maxBytes {
		return b
	}
	start := len(b) - maxBytes
	for start < len(b) && !utf8.RuneStart(b[start]) {
		start++
	}
	if start >= len(b) {
		return nil
	}
	return b[start:]
}
