package external

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
	"github.com/VerdorAI/VerdorDaemon/internal/supervisor"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 导出 Codex 按桶复用连接池与隔离桶键（design/0049 & design/0032）
// ==============================

// CodexBucketKey 精确刻画可复用同一 `codex app-server --stdio` 进程的不可热变运行边界。
// 当会话启用 `MCPBridge` 时强制将 `MCPBridgeTokenHash` 纳入分桶键，
// 保证不同会话各自独立的 `VERDOR_MCP_TOKEN` 环境变量绝不串号、亦不互相触发 401（design/0049 §二.1）。
type CodexBucketKey struct {
	AccountID             string
	BinaryPath            string
	BinaryModTimeUnixNano int64
	BinarySize            int64
	IsolationMode         string
	CodexHomeDir          string
	MCPBridgeTokenHash    string
	MCPBridgeEndpointHash string
	MCPBridgeServerName   string
	SandboxMode           string
	ArgsFingerprint       string
	EnvHash               string
	Purpose               string // 可选用途标识（如 "ephemeral" 对应 design/0092 平台高阶能力无持久对话专桶）
}

// Hash 返回当前 [CodexBucketKey] 的确定性 SHA-256 十六进制摘要。
func (k CodexBucketKey) Hash() string {
	h := sha256.New()
	writeField := func(v string) {
		_, _ = h.Write([]byte(v))
		_, _ = h.Write([]byte{0})
	}
	writeField(contracts.NormalizeAccountID(k.AccountID))
	writeField(k.BinaryPath)
	writeField(fmt.Sprintf("%d", k.BinaryModTimeUnixNano))
	writeField(fmt.Sprintf("%d", k.BinarySize))
	writeField(k.IsolationMode)
	writeField(k.CodexHomeDir)
	writeField(k.MCPBridgeTokenHash)
	writeField(k.MCPBridgeEndpointHash)
	writeField(k.MCPBridgeServerName)
	writeField(k.SandboxMode)
	writeField(k.ArgsFingerprint)
	writeField(k.EnvHash)
	if p := strings.TrimSpace(k.Purpose); p != "" {
		writeField("purpose:" + p)
	}
	return hex.EncodeToString(h.Sum(nil))
}

func buildCodexBucketKey(
	accountID string,
	binaryPath string,
	isoMode string,
	codexHome string,
	mcpSpec *contracts.MCPBridgeSpec,
	sandboxMode string,
	args []string,
	env []string,
) CodexBucketKey {
	absBin, modTime, size := resolveBinaryFingerprint(binaryPath)
	var tokHash, epHash, srvName string
	if mcpSpec != nil {
		if tok := strings.TrimSpace(mcpSpec.Token); tok != "" {
			tokHash = utility.SHA256Hex([]byte(tok))
		}
		if ep := strings.TrimSpace(mcpSpec.EndpointURL); ep != "" {
			epHash = utility.SHA256Hex([]byte(ep))
		}
		srvName = strings.TrimSpace(mcpSpec.ServerName)
		if srvName == "" {
			srvName = contracts.DefaultMCPBridgeServerName
		}
	}
	absHome := strings.TrimSpace(codexHome)
	if absHome != "" {
		if a, err := filepath.Abs(absHome); err == nil {
			absHome = a
		} else {
			absHome = filepath.Clean(absHome)
		}
	}
	return CodexBucketKey{
		AccountID:             contracts.NormalizeAccountID(accountID),
		BinaryPath:            absBin,
		BinaryModTimeUnixNano: modTime,
		BinarySize:            size,
		IsolationMode:         strings.TrimSpace(isoMode),
		CodexHomeDir:          absHome,
		MCPBridgeTokenHash:    tokHash,
		MCPBridgeEndpointHash: epHash,
		MCPBridgeServerName:   srvName,
		SandboxMode:           strings.TrimSpace(sandboxMode),
		ArgsFingerprint:       fingerprintACPArgs(args),
		EnvHash:               hashProcessEnv(env),
	}
}

// ==============================
// 私有 codexMuxPool 与多路复用连接实现
// ==============================

type codexLaunchSpec struct {
	BinaryPath string
	WorkDir    string
	Args       []string
	Env        []string
	SessionID  string
	BucketKey  CodexBucketKey
	Supervisor *supervisor.ProcessSupervisor
}

type codexMuxPool struct {
	mu       sync.Mutex
	closed   bool
	buckets  map[string]*codexMuxConn
	draining map[*codexMuxConn]struct{}
	inflight map[string]*codexInflightDial
}

type codexInflightDial struct {
	done chan struct{}
	conn *codexMuxConn
	err  error
}

func newCodexMuxPool() *codexMuxPool {
	return &codexMuxPool{
		buckets:  make(map[string]*codexMuxConn),
		draining: make(map[*codexMuxConn]struct{}),
		inflight: make(map[string]*codexInflightDial),
	}
}

// acquireConn 按桶键获取或无锁创建并完成 `initialize` 握手的 [codexMuxConn]。
// 严守 incidents/0006 与 incidents/0012：绝不在持有 p.mu 期间启动子进程或执行阻塞握手 I/O。
func (p *codexMuxPool) acquireConn(ctx context.Context, spec codexLaunchSpec) (*codexMuxConn, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	bHash := spec.BucketKey.Hash()

	for {
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			return nil, fmt.Errorf("%w: codex connection pool is closed", contracts.ErrPreconditionFailed)
		}
		existing := p.buckets[bHash]
		if existing != nil && existing.isHealthyForAttach() {
			p.mu.Unlock()
			return existing, nil
		}
		if existing != nil {
			delete(p.buckets, bHash)
			p.draining[existing] = struct{}{}
			go p.retireDrainedConn(existing)
		}
		if wait, ok := p.inflight[bHash]; ok {
			p.mu.Unlock()
			select {
			case <-wait.done:
				if wait.err != nil {
					return nil, wait.err
				}
				if wait.conn != nil && wait.conn.isHealthyForAttach() {
					return wait.conn, nil
				}
				continue
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}

		dial := &codexInflightDial{done: make(chan struct{})}
		p.inflight[bHash] = dial
		p.mu.Unlock()

		conn, err := startAndInitializeCodexMuxConn(ctx, spec, bHash, func(dead *codexMuxConn) {
			p.evictBrokenConn(bHash, dead)
		})

		p.mu.Lock()
		delete(p.inflight, bHash)
		if err == nil && !p.closed {
			p.buckets[bHash] = conn
		} else if err == nil && p.closed {
			p.draining[conn] = struct{}{}
			go p.retireDrainedConn(conn)
			err = fmt.Errorf("%w: codex connection pool closed during dial", contracts.ErrPreconditionFailed)
			conn = nil
		}
		dial.conn = conn
		dial.err = err
		close(dial.done)
		p.mu.Unlock()

		return conn, err
	}
}

func (p *codexMuxPool) anyLiveConn() *codexMuxConn {
	return p.liveConnForAccount(contracts.DefaultHarnessAccountID, "")
}

// liveConnForAccount 仅返回严格匹配目标 accountID（及非空 codexHome）的健康复用连接，杜绝多账号串号（design/0068）。
func (p *codexMuxPool) liveConnForAccount(accountID, codexHome string) *codexMuxConn {
	normAccount := contracts.NormalizeAccountID(accountID)
	wantHome := strings.TrimSpace(codexHome)
	if wantHome != "" {
		if a, err := filepath.Abs(wantHome); err == nil {
			wantHome = a
		} else {
			wantHome = filepath.Clean(wantHome)
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, c := range p.buckets {
		if c == nil || !c.isHealthyForAttach() {
			continue
		}
		if contracts.NormalizeAccountID(c.accountID) != normAccount {
			continue
		}
		if wantHome != "" && c.codexHomeDir != "" && filepath.Clean(c.codexHomeDir) != filepath.Clean(wantHome) {
			continue
		}
		return c
	}
	return nil
}

// InvalidateAccount 仅将归属 accountID 的 Codex 复用连接标记为 draining 并立刻回收空置连接，绝不波及同引擎其他账号。
func (p *codexMuxPool) InvalidateAccount(accountID string) {
	normAccount := contracts.NormalizeAccountID(accountID)
	p.mu.Lock()
	var toClose []*codexMuxConn
	for hash, c := range p.buckets {
		if c == nil {
			delete(p.buckets, hash)
			continue
		}
		if contracts.NormalizeAccountID(c.accountID) != normAccount {
			continue
		}
		delete(p.buckets, hash)
		c.markDraining()
		if c.activeThreadCount() == 0 {
			toClose = append(toClose, c)
		} else {
			p.draining[c] = struct{}{}
		}
	}
	p.mu.Unlock()

	for _, c := range toClose {
		_ = c.close(context.Background())
	}
}

func (p *codexMuxPool) evictBrokenConn(bHash string, dead *codexMuxConn) {
	if dead == nil {
		return
	}
	p.mu.Lock()
	if cur := p.buckets[bHash]; cur == dead {
		delete(p.buckets, bHash)
	}
	delete(p.draining, dead)
	p.mu.Unlock()
}

func (p *codexMuxPool) retireDrainedConn(c *codexMuxConn) {
	if c == nil {
		return
	}
	if c.activeThreadCount() == 0 {
		_ = c.close(context.Background())
		p.mu.Lock()
		delete(p.draining, c)
		p.mu.Unlock()
	}
}

// InvalidateAll 清空全部复用桶并将已有长连接标记为排空态，无活跃线程的连接立即关闭。
func (p *codexMuxPool) InvalidateAll() {
	p.mu.Lock()
	var toClose []*codexMuxConn
	for hash, c := range p.buckets {
		delete(p.buckets, hash)
		if c != nil {
			c.markDraining()
			if c.activeThreadCount() == 0 {
				toClose = append(toClose, c)
			} else {
				p.draining[c] = struct{}{}
			}
		}
	}
	p.mu.Unlock()

	for _, c := range toClose {
		_ = c.close(context.Background())
	}
}

// LiveProcessCount 返回复用桶与排空集中当前未关闭的去重 Codex 常驻进程总数。
func (p *codexMuxPool) LiveProcessCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	seen := make(map[*codexMuxConn]struct{})
	count := 0
	for _, c := range p.buckets {
		if c != nil && !c.isClosed() {
			seen[c] = struct{}{}
			count++
		}
	}
	for c := range p.draining {
		if c != nil && !c.isClosed() {
			if _, dup := seen[c]; !dup {
				count++
			}
		}
	}
	return count
}

// EvictIdle 按空闲时长阈值与强制淘汰数回收无活跃线程的 Codex 复用进程并返回实际关闭数量。
func (p *codexMuxPool) EvictIdle(ctx context.Context, idleTTL time.Duration, forceCount int) int {
	if ctx == nil {
		ctx = context.Background()
	}
	now := time.Now()
	p.mu.Lock()
	type cand struct {
		hash     string
		conn     *codexMuxConn
		lastUsed time.Time
		draining bool
	}
	var toEvict []*codexMuxConn
	var idleCands []cand
	for hash, c := range p.buckets {
		if c == nil || c.isClosed() {
			delete(p.buckets, hash)
			continue
		}
		if c.activeThreadCount() > 0 {
			continue
		}
		lu := c.lastActivity()
		if idleTTL > 0 && now.Sub(lu) >= idleTTL {
			delete(p.buckets, hash)
			toEvict = append(toEvict, c)
		} else {
			idleCands = append(idleCands, cand{hash: hash, conn: c, lastUsed: lu})
		}
	}
	for c := range p.draining {
		if c == nil || c.isClosed() {
			delete(p.draining, c)
			continue
		}
		if c.activeThreadCount() == 0 {
			delete(p.draining, c)
			toEvict = append(toEvict, c)
		}
	}
	if forceCount > 0 && len(idleCands) > 0 {
		// 按最久未活跃顺序淘汰多余空桶进程。
		for i := 0; i < len(idleCands); i++ {
			for j := i + 1; j < len(idleCands); j++ {
				if idleCands[j].lastUsed.Before(idleCands[i].lastUsed) {
					idleCands[i], idleCands[j] = idleCands[j], idleCands[i]
				}
			}
		}
		for i := 0; i < len(idleCands) && i < forceCount; i++ {
			delete(p.buckets, idleCands[i].hash)
			toEvict = append(toEvict, idleCands[i].conn)
		}
	}
	p.mu.Unlock()

	for _, c := range toEvict {
		_ = c.close(ctx)
	}
	return len(toEvict)
}

// InspectAndReclaimFDs 巡检池中各 Codex 进程的打开文件描述符数，超软上限者转排空并按需立即回收。
func (p *codexMuxPool) InspectAndReclaimFDs(ctx context.Context, softMaxFDs int) []contracts.PooledProcessFDStatus {
	p.mu.Lock()
	var snap []struct {
		hash string
		conn *codexMuxConn
		inDr bool
	}
	for h, c := range p.buckets {
		snap = append(snap, struct {
			hash string
			conn *codexMuxConn
			inDr bool
		}{hash: h, conn: c})
	}
	for c := range p.draining {
		snap = append(snap, struct {
			hash string
			conn *codexMuxConn
			inDr bool
		}{conn: c, inDr: true})
	}
	p.mu.Unlock()

	var out []contracts.PooledProcessFDStatus
	for _, item := range snap {
		if item.conn == nil || item.conn.isClosed() {
			continue
		}
		pid := item.conn.pid()
		if pid <= 0 {
			continue
		}
		fdCount, ok := supervisor.ProcessOpenFDCount(pid)
		if !ok || (softMaxFDs > 0 && fdCount < softMaxFDs) {
			continue
		}
		item.conn.markDraining()
		evicted := false
		if item.conn.activeThreadCount() == 0 {
			_ = item.conn.close(ctx)
			evicted = true
		}
		p.mu.Lock()
		if !item.inDr && item.hash != "" {
			if cur := p.buckets[item.hash]; cur == item.conn {
				delete(p.buckets, item.hash)
			}
			if !evicted {
				p.draining[item.conn] = struct{}{}
			}
		} else if item.inDr && evicted {
			delete(p.draining, item.conn)
		}
		p.mu.Unlock()

		out = append(out, contracts.PooledProcessFDStatus{
			ProcessKey: fmt.Sprintf("pid:%d", pid),
			PID:        pid,
			FDCount:    fdCount,
			Drained:    true,
			Evicted:    evicted,
		})
	}
	return out
}

// ForceCloseProcess 按进程键定位并立即摘除关闭指定的 Codex 复用进程。
func (p *codexMuxPool) ForceCloseProcess(ctx context.Context, processKey string) bool {
	trimmed := strings.TrimSpace(processKey)
	if trimmed == "" {
		return false
	}
	p.mu.Lock()
	var target *codexMuxConn
	for h, c := range p.buckets {
		if c != nil && fmt.Sprintf("pid:%d", c.pid()) == trimmed {
			delete(p.buckets, h)
			target = c
			break
		}
	}
	if target == nil {
		for c := range p.draining {
			if c != nil && fmt.Sprintf("pid:%d", c.pid()) == trimmed {
				delete(p.draining, c)
				target = c
				break
			}
		}
	}
	p.mu.Unlock()

	if target == nil {
		return false
	}
	_ = target.close(ctx)
	return true
}

// Close 关闭整个 Codex 复用池并终止所有常驻及排空中的 app-server 子进程。
func (p *codexMuxPool) Close(ctx context.Context) error {
	p.mu.Lock()
	p.closed = true
	var all []*codexMuxConn
	for h, c := range p.buckets {
		delete(p.buckets, h)
		if c != nil {
			all = append(all, c)
		}
	}
	for c := range p.draining {
		delete(p.draining, c)
		if c != nil {
			all = append(all, c)
		}
	}
	p.mu.Unlock()

	var errs []error
	for _, c := range all {
		if err := c.close(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

type codexMuxConn struct {
	bucketHash    string
	accountID     string
	codexHomeDir  string
	isolationMode string
	sandboxMode   string
	hasMCPBridge  bool
	isEphemeral   bool
	startedAt     time.Time
	pool          *codexMuxPool
	sup           *supervisor.ProcessSupervisor
	mp            *supervisor.ManagedProcess
	stdin         *os.File
	stdout        *os.File
	stderr        *os.File
	stderrTail    *tailBuffer
	onExit        func(*codexMuxConn)

	writeMu sync.Mutex

	rpcMu      sync.Mutex
	rpcSeq     atomic.Int64
	pendingRPC map[int64]chan codexRPCMessage

	mu                 sync.RWMutex
	draining           bool
	closed             bool
	lastActiveAt       time.Time
	idleSince          time.Time
	cumulativeSessions uint32
	ephemeralActive    uint32
	threads            map[string]*codexSession
	childThreads       map[string]*codexSession
	cachedModels       []codexModelItem
	poolWorkDir        string // 共享池进程专属洁净空临时工作目录（退出或关闭时清理）

	procDone  chan struct{}
	closeOnce sync.Once
}

func startAndInitializeCodexMuxConn(
	ctx context.Context,
	spec codexLaunchSpec,
	bucketHash string,
	onExit func(*codexMuxConn),
) (*codexMuxConn, error) {
	sup := spec.Supervisor
	if sup == nil {
		var err error
		sup, err = supervisor.NewProcessSupervisor("", "codex-pool-fallback")
		if err != nil {
			return nil, fmt.Errorf("codex pool init fallback supervisor: %w", err)
		}
	}

	// 当未显式指定进程 WorkDir（如共享复用池连接）时，为常驻 codex app-server 分配独立洁净空临时目录，
	// 防止进程 CWD 锁死会话虚拟项目 p/<hash> 实体临时克隆目录，同时避免暴露系统临时根目录（design/0105）。
	var poolWorkDir string
	procDir := strings.TrimSpace(spec.WorkDir)
	if procDir == "" {
		var mkErr error
		poolWorkDir, mkErr = os.MkdirTemp("", "verdor-codex-pool-*")
		if mkErr != nil || strings.TrimSpace(poolWorkDir) == "" {
			if mkErr == nil {
				mkErr = fmt.Errorf("empty isolated codex pool workdir")
			}
			return nil, fmt.Errorf("codex create isolated pool workdir: %w", mkErr)
		}
		procDir = poolWorkDir
		if abs, absErr := filepath.Abs(procDir); absErr == nil {
			procDir = abs
		}
	}
	cleanupPoolWorkDir := func() {
		if poolWorkDir != "" {
			_ = os.RemoveAll(poolWorkDir)
		}
	}

	stdinR, stdinW, err := os.Pipe()
	if err != nil {
		cleanupPoolWorkDir()
		return nil, fmt.Errorf("codex create stdin pipe: %w", err)
	}
	stdoutR, stdoutW, err := os.Pipe()
	if err != nil {
		_ = stdinR.Close()
		_ = stdinW.Close()
		cleanupPoolWorkDir()
		return nil, fmt.Errorf("codex create stdout pipe: %w", err)
	}
	stderrR, stderrW, err := os.Pipe()
	if err != nil {
		_ = stdinR.Close()
		_ = stdinW.Close()
		_ = stdoutR.Close()
		_ = stdoutW.Close()
		cleanupPoolWorkDir()
		return nil, fmt.Errorf("codex create stderr pipe: %w", err)
	}

	launchEnv := spec.Env
	if len(launchEnv) > 0 {
		launchEnv = netproxy.FinalizeChildEnv(launchEnv)
	}
	cmdPath, wrappedArgs := wrapWindowsCmdIfNeeded(spec.BinaryPath, spec.Args)
	mp, err := sup.StartCommand(nil, supervisor.ProcessSpec{
		Name:      cmdPath,
		Args:      wrappedArgs,
		Dir:       procDir,
		Env:       launchEnv,
		Stdin:     stdinR,
		Stdout:    stdoutW,
		Stderr:    stderrW,
		Scope:     "harness",
		SessionID: spec.SessionID,
		Label:     "codex-app-server",
		WithTTY:   false,
	})
	_ = stdinR.Close()
	_ = stdoutW.Close()
	_ = stderrW.Close()
	if err != nil {
		_ = stdinW.Close()
		_ = stdoutR.Close()
		_ = stderrR.Close()
		cleanupPoolWorkDir()
		return nil, fmt.Errorf("codex start app-server: %w", err)
	}

	now := time.Now()
	conn := &codexMuxConn{
		bucketHash:    bucketHash,
		accountID:     contracts.NormalizeAccountID(spec.BucketKey.AccountID),
		codexHomeDir:  spec.BucketKey.CodexHomeDir,
		isolationMode: strings.TrimSpace(spec.BucketKey.IsolationMode),
		sandboxMode:   strings.TrimSpace(spec.BucketKey.SandboxMode),
		hasMCPBridge:  strings.TrimSpace(spec.BucketKey.MCPBridgeTokenHash) != "",
		isEphemeral:   strings.EqualFold(strings.TrimSpace(spec.BucketKey.Purpose), "ephemeral"),
		startedAt:     now,
		sup:           sup,
		mp:            mp,
		stdin:         stdinW,
		stdout:        stdoutR,
		stderr:        stderrR,
		stderrTail:    newTailBuffer(defaultStderrTailBytes),
		onExit:        onExit,
		pendingRPC:    make(map[int64]chan codexRPCMessage),
		lastActiveAt:  now,
		idleSince:     now,
		threads:       make(map[string]*codexSession),
		childThreads:  make(map[string]*codexSession),
		poolWorkDir:   poolWorkDir,
		procDone:      make(chan struct{}),
	}

	go conn.runIOLoops()

	initParams := codexInitializeParams{
		ClientInfo: codexClientInfo{
			Name:    "verdor-daemon",
			Version: "0.1.0",
		},
		Capabilities: &codexInitCapabilities{ExperimentalAPI: true},
	}
	if _, err := conn.call(ctx, "initialize", initParams); err != nil {
		_ = conn.close(context.Background())
		tail := strings.TrimSpace(conn.stderrTail.String())
		if tail != "" {
			return nil, fmt.Errorf("codex initialize failed: %w (stderr: %s)", err, tail)
		}
		return nil, fmt.Errorf("codex initialize failed: %w", err)
	}
	if err := conn.notify("initialized", nil); err != nil {
		_ = conn.close(context.Background())
		return nil, fmt.Errorf("codex initialized notification failed: %w", err)
	}
	return conn, nil
}

func (c *codexMuxConn) pid() int {
	if c == nil || c.mp == nil {
		return 0
	}
	return c.mp.Record.PID
}

func (c *codexMuxConn) isClosed() bool {
	c.mu.RLock()
	closed := c.closed
	c.mu.RUnlock()
	return closed
}

func (c *codexMuxConn) isHealthyForAttach() bool {
	c.mu.RLock()
	ok := !c.closed && !c.draining
	c.mu.RUnlock()
	return ok
}

func (c *codexMuxConn) markDraining() {
	c.mu.Lock()
	c.draining = true
	c.mu.Unlock()
}

func (c *codexMuxConn) activeThreadCount() int {
	c.mu.RLock()
	n := len(c.threads)
	c.mu.RUnlock()
	return n
}

func (c *codexMuxConn) lastActivity() time.Time {
	c.mu.RLock()
	t := c.lastActiveAt
	c.mu.RUnlock()
	return t
}

func (c *codexMuxConn) touchActivity() {
	c.mu.Lock()
	c.lastActiveAt = time.Now()
	c.mu.Unlock()
}

func (c *codexMuxConn) attachThread(threadID string, sess *codexSession) {
	if strings.TrimSpace(threadID) == "" || sess == nil {
		return
	}
	c.mu.Lock()
	c.threads[threadID] = sess
	c.cumulativeSessions++
	c.idleSince = time.Time{}
	c.lastActiveAt = time.Now()
	c.mu.Unlock()
}

func (c *codexMuxConn) attachChildThread(childThreadID string, sess *codexSession) {
	trimmed := strings.TrimSpace(childThreadID)
	if c == nil || trimmed == "" || sess == nil {
		return
	}
	c.mu.Lock()
	if !c.closed {
		if c.childThreads == nil {
			c.childThreads = make(map[string]*codexSession)
		}
		if _, isPrimary := c.threads[trimmed]; !isPrimary {
			c.childThreads[trimmed] = sess
		}
		c.lastActiveAt = time.Now()
	}
	c.mu.Unlock()
}

func (c *codexMuxConn) detachThread(threadID string, sess *codexSession) {
	if c == nil {
		return
	}
	trimmed := strings.TrimSpace(threadID)
	c.mu.Lock()
	var removedSess *codexSession
	if trimmed != "" {
		if cur, ok := c.threads[trimmed]; ok && (sess == nil || cur == sess) {
			removedSess = cur
			delete(c.threads, trimmed)
		}
	}
	targetSess := sess
	if targetSess == nil {
		targetSess = removedSess
	}
	if targetSess != nil && len(c.childThreads) > 0 {
		for childTID, owner := range c.childThreads {
			if owner == targetSess {
				delete(c.childThreads, childTID)
			}
		}
	}
	if len(c.threads) == 0 && c.ephemeralActive == 0 {
		c.idleSince = time.Now()
	}
	c.lastActiveAt = time.Now()
	c.mu.Unlock()
}

// SnapshotPools 无锁外溢地拷贝并返回当前 Codex 复用池中全部存活连接的只读快照（design/0101）。
func (p *codexMuxPool) SnapshotPools() []contracts.PooledHarnessSnapshot {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	seen := make(map[*codexMuxConn]struct{})
	conns := make([]*codexMuxConn, 0, len(p.buckets)+len(p.draining))
	for _, c := range p.buckets {
		if c != nil {
			if _, dup := seen[c]; !dup {
				seen[c] = struct{}{}
				conns = append(conns, c)
			}
		}
	}
	for c := range p.draining {
		if c != nil {
			if _, dup := seen[c]; !dup {
				seen[c] = struct{}{}
				conns = append(conns, c)
			}
		}
	}
	p.mu.Unlock()

	out := make([]contracts.PooledHarnessSnapshot, 0, len(conns))
	for _, c := range conns {
		if snap, ok := c.runtimeSnapshot(); ok {
			out = append(out, snap)
		}
	}
	return out
}

func (c *codexMuxConn) runtimeSnapshot() (contracts.PooledHarnessSnapshot, bool) {
	if c == nil || c.mp == nil || c.mp.Record.PID <= 0 {
		return contracts.PooledHarnessSnapshot{}, false
	}
	pid := c.mp.Record.PID
	pgid := c.mp.Record.PGID

	c.mu.RLock()
	if c.closed {
		c.mu.RUnlock()
		return contracts.PooledHarnessSnapshot{}, false
	}
	draining := c.draining
	idleSince := c.idleSince
	cumulative := c.cumulativeSessions
	ephemeralActive := c.ephemeralActive
	boundIDs := make([]string, 0, len(c.threads))
	seenSID := make(map[string]struct{}, len(c.threads))
	for _, sess := range c.threads {
		if sess == nil {
			continue
		}
		sid := strings.TrimSpace(sess.sessionID)
		if sid == "" {
			continue
		}
		if _, dup := seenSID[sid]; !dup {
			seenSID[sid] = struct{}{}
			boundIDs = append(boundIDs, sid)
		}
	}
	c.mu.RUnlock()

	sort.Strings(boundIDs)

	lifecycle := corev1.HarnessRuntimeLifecycle_HARNESS_RUNTIME_LIFECYCLE_IDLE
	if draining {
		lifecycle = corev1.HarnessRuntimeLifecycle_HARNESS_RUNTIME_LIFECYCLE_DRAINING
	} else if len(boundIDs) > 0 || ephemeralActive > 0 {
		lifecycle = corev1.HarnessRuntimeLifecycle_HARNESS_RUNTIME_LIFECYCLE_ACTIVE
	}

	var idleSinceMs int64
	if lifecycle == corev1.HarnessRuntimeLifecycle_HARNESS_RUNTIME_LIFECYCLE_IDLE && !idleSince.IsZero() {
		idleSinceMs = idleSince.UnixMilli()
	}
	var startedMs int64
	if !c.startedAt.IsZero() {
		startedMs = c.startedAt.UnixMilli()
	}

	accountLabel := contracts.NormalizeAccountID(c.accountID)
	if accountLabel == contracts.DefaultHarnessAccountID {
		accountLabel = contracts.DefaultHarnessAccountLabel
	}

	scopeLabel := formatCodexBucketScopeLabel(c.isEphemeral, c.isolationMode, c.sandboxMode, c.hasMCPBridge)

	return contracts.PooledHarnessSnapshot{
		InstanceID:           fmt.Sprintf("codex-pool:%d", pid),
		HarnessKind:          corev1.HarnessKind_HARNESS_KIND_CODEX,
		ProviderID:           "codex",
		DisplayName:          "Codex",
		AccountLabel:         accountLabel,
		Lifecycle:            lifecycle,
		PID:                  pid,
		PGID:                 pgid,
		BucketScopeLabel:     scopeLabel,
		StartedUnixMs:        startedMs,
		IdleSinceUnixMs:      idleSinceMs,
		CumulativeSessions:   cumulative,
		BoundSessionIDs:      boundIDs,
		IsEphemeralPlatform:  c.isEphemeral,
		EphemeralActiveCount: ephemeralActive,
		EstimatedGoroutines:  3,
	}, true
}

func formatCodexBucketScopeLabel(isEphemeral bool, isoMode, sandboxMode string, hasMCPBridge bool) string {
	if isEphemeral {
		return "ephemeral_platform"
	}
	parts := make([]string, 0, 3)
	if isoMode != "" {
		parts = append(parts, isoMode)
	}
	if sandboxMode != "" {
		parts = append(parts, sandboxMode)
	}
	if hasMCPBridge {
		parts = append(parts, "isolated_mcp_bucket")
	} else {
		parts = append(parts, "shared_pool")
	}
	return strings.Join(parts, " · ")
}

func (c *codexMuxConn) listModelsCached(ctx context.Context) ([]codexModelItem, error) {
	c.mu.RLock()
	if len(c.cachedModels) > 0 {
		out := append([]codexModelItem(nil), c.cachedModels...)
		c.mu.RUnlock()
		return out, nil
	}
	c.mu.RUnlock()

	raw, err := c.call(ctx, "model/list", codexModelListParams{IncludeHidden: false})
	if err != nil {
		return nil, err
	}
	var resp codexModelListResponse
	if err := json.Unmarshal(raw, &resp); err != nil {
		return nil, err
	}
	c.mu.Lock()
	c.cachedModels = append([]codexModelItem(nil), resp.Data...)
	c.mu.Unlock()
	return resp.Data, nil
}

func (c *codexMuxConn) call(ctx context.Context, method string, params any) (json.RawMessage, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if c.isClosed() {
		return nil, errors.New("codex mux connection is closed")
	}

	reqID := c.rpcSeq.Add(1)
	idBytes, _ := json.Marshal(reqID)
	var paramsRaw json.RawMessage
	if params != nil {
		b, err := json.Marshal(params)
		if err != nil {
			return nil, err
		}
		paramsRaw = b
	}

	ch := make(chan codexRPCMessage, 1)
	c.rpcMu.Lock()
	c.pendingRPC[reqID] = ch
	c.rpcMu.Unlock()

	defer func() {
		c.rpcMu.Lock()
		delete(c.pendingRPC, reqID)
		c.rpcMu.Unlock()
	}()

	if err := c.writeJSON(codexRPCMessage{
		ID:     idBytes,
		Method: method,
		Params: paramsRaw,
	}); err != nil {
		return nil, err
	}

	select {
	case resp, ok := <-ch:
		if !ok {
			return nil, errors.New("codex rpc connection closed")
		}
		if resp.Error != nil {
			return nil, fmt.Errorf("codex rpc %s error (%d): %s", method, resp.Error.Code, resp.Error.Message)
		}
		c.touchActivity()
		return resp.Result, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (c *codexMuxConn) notify(method string, params any) error {
	var paramsRaw json.RawMessage
	if params != nil {
		b, err := json.Marshal(params)
		if err != nil {
			return err
		}
		paramsRaw = b
	}
	return c.writeJSON(codexRPCMessage{
		Method: method,
		Params: paramsRaw,
	})
}

func (c *codexMuxConn) sendServerResponse(rawID json.RawMessage, result any, rpcErr *codexRPCError) error {
	var resRaw json.RawMessage
	if result != nil {
		b, err := json.Marshal(result)
		if err != nil {
			return err
		}
		resRaw = b
	}
	return c.writeJSON(codexRPCMessage{
		ID:     rawID,
		Result: resRaw,
		Error:  rpcErr,
	})
}

func (c *codexMuxConn) writeJSON(msg codexRPCMessage) error {
	raw, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	raw = append(raw, '\n')

	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.isClosed() || c.stdin == nil {
		return errors.New("codex stdin is closed")
	}
	_, err = c.stdin.Write(raw)
	return err
}

func (c *codexMuxConn) runIOLoops() {
	defer close(c.procDone)

	var ioWG sync.WaitGroup
	ioWG.Add(2)

	go func() {
		defer ioWG.Done()
		buf := make([]byte, 4096)
		for {
			n, err := c.stderr.Read(buf)
			if n > 0 {
				_, _ = c.stderrTail.Write(buf[:n])
			}
			if err != nil {
				return
			}
		}
	}()

	var readErr error
	go func() {
		defer ioWG.Done()
		readErr = harness.ReadLineFrames(
			context.Background(),
			c.stdout,
			harness.DefaultMaxFrameBytes,
			nil,
			harness.JSONLineNormalizerFunc(func(line []byte, _ *harness.EventEmitter) error {
				c.dispatchInboundFrame(line)
				return nil
			}),
		)
	}()

	waitErr := c.mp.Wait()
	ioWG.Wait()

	c.mu.Lock()
	wasClosed := c.closed
	c.closed = true
	attached := make([]*codexSession, 0, len(c.threads))
	for tid, sess := range c.threads {
		if sess != nil {
			attached = append(attached, sess)
		}
		delete(c.threads, tid)
	}
	clear(c.childThreads)
	c.mu.Unlock()

	errMsg := buildCodexUnexpectedExitMessage(waitErr, readErr, c.stderrTail.String())
	c.rpcMu.Lock()
	for id, ch := range c.pendingRPC {
		select {
		case ch <- codexRPCMessage{Error: &codexRPCError{Code: -32000, Message: errMsg}}:
		default:
		}
		delete(c.pendingRPC, id)
	}
	c.rpcMu.Unlock()

	if c.poolWorkDir != "" {
		_ = os.RemoveAll(c.poolWorkDir)
	}
	if c.onExit != nil {
		c.onExit(c)
	}

	if !wasClosed {
		for _, sess := range attached {
			sess.handleMuxConnBroken(errMsg)
		}
	}
}

func (c *codexMuxConn) dispatchInboundFrame(line []byte) {
	var msg codexRPCMessage
	if err := json.Unmarshal(line, &msg); err != nil {
		return
	}
	c.touchActivity()

	// 1. 带有 id 且无 method：ClientRequest 响应。
	if len(msg.ID) > 0 && msg.Method == "" {
		var numericID int64
		if json.Unmarshal(msg.ID, &numericID) == nil {
			c.rpcMu.Lock()
			ch := c.pendingRPC[numericID]
			c.rpcMu.Unlock()
			if ch != nil {
				select {
				case ch <- msg:
				default:
				}
			}
		}
		return
	}

	// 提取 threadId 进行线程级路由。
	var threadIDHolder struct {
		ThreadID string `json:"threadId"`
		Thread   *struct {
			ID string `json:"id"`
		} `json:"thread"`
	}
	if len(msg.Params) > 0 {
		_ = json.Unmarshal(msg.Params, &threadIDHolder)
	}
	tid := strings.TrimSpace(threadIDHolder.ThreadID)
	if tid == "" && threadIDHolder.Thread != nil {
		tid = strings.TrimSpace(threadIDHolder.Thread.ID)
	}

	c.mu.RLock()
	sess := c.threads[tid]
	if sess == nil && tid != "" {
		sess = c.childThreads[tid]
	}
	c.mu.RUnlock()

	// 2. 带有 id 且带 method：服务端反向 ServerRequest（审批 / 问答 / 权限请求）。
	if len(msg.ID) > 0 && msg.Method != "" {
		if sess != nil {
			sess.handleServerRequest(msg.ID, msg.Method, msg.Params)
		} else {
			_ = c.sendServerResponse(msg.ID, nil, &codexRPCError{
				Code:    -32601,
				Message: "no active session attached for thread " + tid,
			})
		}
		return
	}

	// 3. ServerNotification：投递给所属 threadId 会话；
	// 账号级通知（如 account/rateLimits/updated）不携带 threadId，在释放池锁后转发给任一活跃会话执行旁路配额上报。
	if msg.Method != "" {
		if sess != nil {
			sess.handleServerNotification(msg.Method, msg.Params)
			return
		}
		if msg.Method == "account/rateLimits/updated" {
			c.mu.RLock()
			candidates := make([]*codexSession, 0, len(c.threads))
			for _, candidate := range c.threads {
				if candidate != nil {
					candidates = append(candidates, candidate)
				}
			}
			c.mu.RUnlock()
			var target *codexSession
			for _, candidate := range candidates {
				if !candidate.isClosed() {
					target = candidate
					break
				}
			}
			if target != nil {
				target.handleServerNotification(msg.Method, msg.Params)
			}
		}
	}
}

func (c *codexMuxConn) close(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	c.closeOnce.Do(func() {
		c.mu.Lock()
		c.closed = true
		c.mu.Unlock()

		c.writeMu.Lock()
		if c.stdin != nil {
			_ = c.stdin.Close()
		}
		c.writeMu.Unlock()

		waitCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		select {
		case <-c.procDone:
			cancel()
		case <-waitCtx.Done():
			cancel()
			if c.mp != nil {
				_ = c.mp.Kill()
			}
			_ = c.stdout.Close()
			_ = c.stderr.Close()
			<-c.procDone
		}
		_ = c.stdout.Close()
		_ = c.stderr.Close()
		if c.poolWorkDir != "" {
			_ = os.RemoveAll(c.poolWorkDir)
		}
	})
	return nil
}

func buildCodexUnexpectedExitMessage(waitErr, readErr error, stderrTail string) string {
	parts := make([]string, 0, 3)
	if waitErr != nil {
		parts = append(parts, waitErr.Error())
	} else if readErr != nil && !errors.Is(readErr, io.EOF) {
		parts = append(parts, readErr.Error())
	} else {
		parts = append(parts, "codex app-server exited unexpectedly")
	}
	if tail := strings.TrimSpace(stderrTail); tail != "" {
		parts = append(parts, "stderr: "+tail)
	}
	return strings.Join(parts, "; ")
}
