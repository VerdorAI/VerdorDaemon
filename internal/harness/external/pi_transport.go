package external

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/supervisor"
)

// ==============================
// 私有 Pi 管道 I/O、RPC 与生命周期收敛
// ==============================

func (s *piSession) startBackgroundLoops(mp *supervisor.ManagedProcess) {
	stdoutDone := make(chan struct{})
	stderrDone := make(chan struct{})

	go func() {
		defer close(stderrDone)
		s.readStderrLoop()
	}()
	go func() {
		defer close(stdoutDone)
		s.readStdoutLoop()
	}()
	go func() {
		defer close(s.cmdWaitDone)
		err := mp.Wait()
		s.exitMu.Lock()
		s.exitErr = err
		s.exitMu.Unlock()
	}()
	go s.waitLoop(stdoutDone, stderrDone)
}

func (s *piSession) writeJSONLine(v any) error {
	return s.writeTurnJSONLine("", v)
}

func (s *piSession) writeTurnJSONLine(turnID string, v any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	raw = append(raw, '\n')

	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	// 在写锁内复核轮次，避免模式同步期间结算后把旧引导写到新 prompt 之后。
	if turnID != "" {
		s.stateMu.Lock()
		valid := s.activeTurnID == turnID && !s.turnSettled && !s.closing && !s.abortRequested
		s.stateMu.Unlock()
		if !valid {
			return fmt.Errorf("%w: pi turn no longer active", contracts.ErrPreconditionFailed)
		}
	}
	if s.stdinClosed || s.stdin == nil {
		return errors.New("pi stdin closed")
	}
	_, err = s.stdin.Write(raw)
	return err
}

func (s *piSession) sendCommand(ctx context.Context, req piRPCRequest) (piRPCResponse, error) {
	return s.sendTurnCommand(ctx, "", req)
}

func (s *piSession) sendTurnCommand(ctx context.Context, turnID string, req piRPCRequest) (piRPCResponse, error) {
	if err := ctx.Err(); err != nil {
		return piRPCResponse{}, err
	}
	if req.ID == "" {
		req.ID = fmt.Sprintf("pi-%d", s.cmdSeq.Add(1))
	}
	respCh := make(chan piRPCResponse, 1)

	s.cmdMu.Lock()
	if s.pendingCmds == nil {
		s.cmdMu.Unlock()
		return piRPCResponse{}, errors.New("pi session already terminated")
	}
	s.pendingCmds[req.ID] = respCh
	s.cmdMu.Unlock()

	cleanup := func() {
		s.cmdMu.Lock()
		if s.pendingCmds != nil {
			delete(s.pendingCmds, req.ID)
		}
		s.cmdMu.Unlock()
	}

	if err := s.writeTurnJSONLine(turnID, req); err != nil {
		cleanup()
		return piRPCResponse{}, err
	}

	select {
	case resp, ok := <-respCh:
		if !ok {
			return piRPCResponse{}, errors.New("pi process exited before responding")
		}
		return resp, nil
	case <-s.doneCh:
		cleanup()
		return piRPCResponse{}, errors.New("pi process exited before responding")
	case <-ctx.Done():
		cleanup()
		return piRPCResponse{}, ctx.Err()
	}
}

func (s *piSession) failAllPendingCommands() {
	s.cmdMu.Lock()
	pending := s.pendingCmds
	s.pendingCmds = nil
	s.cmdMu.Unlock()
	for _, ch := range pending {
		close(ch)
	}
}

func (s *piSession) readStderrLoop() {
	defer func() { _ = s.stderr.Close() }()
	buf := make([]byte, 4096)
	for {
		n, err := s.stderr.Read(buf)
		if n > 0 {
			_, _ = s.stderrTail.Write(buf[:n])
		}
		if err != nil {
			return
		}
	}
}

// readStdoutLoop 使用 bufio.NewReaderSize 配合 ReadBytes('\n') 逐行读取任意长度的 LF 分隔 JSONL 记录，
// 避免 bufio.Scanner 的单行上限导致超过 256 KiB 的大型工具输出或消息流被截断。
func (s *piSession) readStdoutLoop() {
	defer func() { _ = s.stdout.Close() }()
	reader := bufio.NewReaderSize(s.stdout, piStdoutReaderBufSize)
	for {
		line, err := reader.ReadBytes('\n')
		if len(line) > 0 {
			s.handleStdoutLine(line)
		}
		if err != nil {
			return
		}
	}
}

func (s *piSession) waitLoop(stdoutDone, stderrDone <-chan struct{}) {
	defer close(s.doneCh)

	<-stdoutDone
	<-stderrDone
	<-s.cmdWaitDone

	s.exitMu.Lock()
	exitErr := s.exitErr
	s.exitMu.Unlock()

	s.failAllPendingCommands()

	s.stateMu.Lock()
	closing := s.closing
	activeTurn := s.activeTurnID
	settled := s.turnSettled
	s.stateMu.Unlock()

	if !closing && (exitErr != nil || (activeTurn != "" && !settled)) {
		tail := strings.TrimSpace(s.stderrTail.String())
		var msg string
		switch {
		case exitErr != nil && tail != "":
			msg = fmt.Sprintf("pi subprocess exited unexpectedly: %v; stderr: %s", exitErr, tail)
		case exitErr != nil:
			msg = fmt.Sprintf("pi subprocess exited unexpectedly: %v", exitErr)
		case tail != "":
			msg = fmt.Sprintf("pi subprocess terminated before turn settled; stderr: %s", tail)
		default:
			msg = "pi subprocess terminated before turn settled"
		}
		s.settleTurn(activeTurn, corev1.TurnStatus_TURN_STATUS_FAILED, msg)
	}

	s.closeEvents()
}

func (s *piSession) currentTurnID() string {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	return s.activeTurnID
}

func (s *piSession) emit(ev contracts.CanonicalEvent) {
	if ev.TimestampUnixMs == 0 {
		ev.TimestampUnixMs = time.Now().UnixMilli()
	}
	if ev.ExternalSessionID == "" {
		ev.ExternalSessionID = s.ExternalSessionID()
	}

	s.eventsMu.RLock()
	if s.eventsClosed {
		s.eventsMu.RUnlock()
		return
	}
	select {
	case s.events <- ev:
	case <-s.stopEmitCh:
	}
	s.eventsMu.RUnlock()
}

func (s *piSession) closeEvents() {
	s.stopEmitOnce.Do(func() {
		close(s.stopEmitCh)
	})
	s.eventsMu.Lock()
	if !s.eventsClosed {
		s.eventsClosed = true
		close(s.events)
	}
	s.eventsMu.Unlock()
}

// ==============================
// 私有环形标准错误尾部缓冲
// ==============================

// piTailBuffer 是线程安全的定长环形缓冲区，仅保留最近写入的 cap 字节 stderr 诊断内容。
type piTailBuffer struct {
	mu   sync.Mutex // 保护环形指针与缓冲区的互斥锁
	cap  int        // 缓冲区固定总容量（字节）
	buf  []byte     // 预分配的定长底层字节切片
	head int        // 下次写入的位置游标
	full bool       // 标识缓冲区是否至少绕回覆盖一次
}

func newPiTailBuffer(capacity int) *piTailBuffer {
	if capacity <= 0 {
		capacity = piStderrTailCap
	}
	return &piTailBuffer{
		cap: capacity,
		buf: make([]byte, capacity),
	}
}

func (b *piTailBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := len(p)
	if n == 0 {
		return 0, nil
	}
	if n >= b.cap {
		copy(b.buf, p[n-b.cap:])
		b.head = 0
		b.full = true
		return n, nil
	}
	remain := b.cap - b.head
	if n <= remain {
		copy(b.buf[b.head:], p)
		b.head += n
		if b.head == b.cap {
			b.head = 0
			b.full = true
		}
	} else {
		copy(b.buf[b.head:], p[:remain])
		copy(b.buf[0:], p[remain:])
		b.head = n - remain
		b.full = true
	}
	return n, nil
}

func (b *piTailBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.full {
		return string(b.buf[:b.head])
	}
	out := make([]byte, b.cap)
	copy(out, b.buf[b.head:])
	copy(out[b.cap-b.head:], b.buf[:b.head])
	return string(out)
}
