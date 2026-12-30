package plugin

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"time"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// ==============================
// 私有受管子进程实例与生命周期管理
// ==============================

type managedGrpcProcess struct {
	mu sync.Mutex // 保护该插件进程启停、连接、令牌与熔断状态字段的互斥锁

	key           string             // 注册表唯一键（workspaceRoot + "\x00" + pluginID）
	pluginID      string             // 所属插件标识符
	workspaceRoot string             // 所属工作区根路径（全局插件为空）
	manifest      *Manifest          // 最近一次启动使用的插件清单
	entrypoint    string             // 最近一次启动的二进制绝对路径
	dataDir       string             // 插件持久化数据与工作目录
	auth          *PluginSessionAuth // 绑定给当前进程的权限上下文

	cmd          *exec.Cmd                          // 运行中的外部插件进程句柄
	conn         *grpc.ClientConn                   // 与插件服务建立的本地 gRPC 客户端连接
	client       pluginv1.VerdorPluginServiceClient // 强类型插件 RPC 客户端桩
	token        string                             // 当前进程持有的宿主回调鉴权令牌
	handshake    *pluginv1.HandshakeResponse        // 握手 RPC 返回的能力与元信息快照
	startedAt    time.Time                          // 进程启动时刻，供任务管理器只读上报
	lastUsed     time.Time                          // 最近一次通过 EnsureClient 活跃使用的时间点
	running      bool                               // 标识进程与客户端连接当前是否存活可用
	exitedCh     chan struct{}                      // 子进程退出回收完成时关闭的通知通道
	stopping     bool                               // 标识进程是否处于宿主主动停止流程中（豁免异常崩溃统计）
	crashTimes   []time.Time                        // 滑动窗口内非预期退出的时间戳切片
	tripped      bool                               // 标识是否已触发崩溃熔断器
	trippedCause string                             // 触发熔断的原因摘要
}

func (s *GrpcSupervisor) startLocked(
	ctx context.Context,
	p *managedGrpcProcess,
	auth *PluginSessionAuth,
	entrypoint string,
) error {
	s.stopProcessLocked(p)

	if err := os.MkdirAll(auth.DataDir, 0o700); err != nil {
		return fmt.Errorf("create plugin data dir: %w", err)
	}
	if err := os.MkdirAll(s.cfg.SocketDir, 0o700); err != nil {
		return fmt.Errorf("create plugin socket dir: %w", err)
	}

	var (
		callbackEndpoint string
		token            string
		err              error
	)
	if s.callback != nil {
		callbackEndpoint = s.callback.Endpoint()
		if callbackEndpoint == "" {
			callbackEndpoint, err = s.callback.Start(s.cfg.SocketDir)
			if err != nil {
				return fmt.Errorf("start host callback hub: %w", err)
			}
		}
		token, err = s.callback.IssueToken(auth)
		if err != nil {
			return fmt.Errorf("issue plugin callback token: %w", err)
		}
	}

	cmd := utility.NewHiddenCommand(entrypoint)
	cmd.Dir = auth.DataDir
	cmd.Env = append(buildGrpcPluginChildEnv(os.Environ(), auth, s.currentNetworkProxy()),
		fmt.Sprintf("%s=%s", pluginsdk.EnvMagicCookie, pluginsdk.DefaultMagicCookieValue),
		fmt.Sprintf("%s=%d", pluginsdk.EnvProtocolVersion, pluginsdk.ProtocolVersion),
		fmt.Sprintf("%s=%s", pluginsdk.EnvDataDir, auth.DataDir),
		fmt.Sprintf("%s=%s", pluginsdk.EnvSocketDir, s.cfg.SocketDir),
	)

	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		s.revokeToken(token)
		return fmt.Errorf("stdout pipe: %w", err)
	}
	stderrPipe, err := cmd.StderrPipe()
	if err != nil {
		s.revokeToken(token)
		return fmt.Errorf("stderr pipe: %w", err)
	}

	if err := cmd.Start(); err != nil {
		s.revokeToken(token)
		return fmt.Errorf("start grpc plugin %q: %w", auth.PluginID, err)
	}

	// 持续排空 stderr，防止子进程因管道缓冲区写满而死锁。
	go func() {
		_, _ = io.Copy(io.Discard, stderrPipe)
	}()

	lineCh := make(chan string, 1)
	errCh := make(chan error, 1)
	reader := bufio.NewReader(stdoutPipe)
	go func() {
		line, rerr := reader.ReadString('\n')
		if rerr != nil && strings.TrimSpace(line) == "" {
			errCh <- rerr
			return
		}
		lineCh <- strings.TrimSpace(line)
		// 握手行读取完成后继续排空子进程后续标准输出。
		_, _ = io.Copy(io.Discard, reader)
	}()

	hsCtx, cancel := context.WithTimeout(ctx, s.cfg.HandshakeTimeout)
	defer cancel()

	var hsLine string
	select {
	case hsLine = <-lineCh:
	case rerr := <-errCh:
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		s.revokeToken(token)
		s.recordCrashLocked(p, fmt.Sprintf("exited before handshake: %v", rerr))
		return fmt.Errorf("plugin %q exited before emitting handshake: %w", auth.PluginID, rerr)
	case <-hsCtx.Done():
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		s.revokeToken(token)
		s.recordCrashLocked(p, "handshake stdout timeout")
		return fmt.Errorf("plugin %q handshake timed out", auth.PluginID)
	}

	protoVer, transportKind, endpoint, err := pluginsdk.ParseHandshakeLine(hsLine)
	if err != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		s.revokeToken(token)
		s.recordCrashLocked(p, err.Error())
		return err
	}
	if protoVer != pluginsdk.ProtocolVersion {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		s.revokeToken(token)
		return fmt.Errorf("plugin %q protocol version %d unsupported (expected %d)", auth.PluginID, protoVer, pluginsdk.ProtocolVersion)
	}

	conn, err := dialPluginEndpoint(transportKind, endpoint)
	if err != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		s.revokeToken(token)
		s.recordCrashLocked(p, err.Error())
		return fmt.Errorf("dial plugin %q (%s %s): %w", auth.PluginID, transportKind, endpoint, err)
	}

	client := pluginv1.NewVerdorPluginServiceClient(conn)
	hsResp, err := client.Handshake(hsCtx, &pluginv1.HandshakeRequest{
		HostProtocolVersion:  pluginsdk.ProtocolVersion,
		HostVersion:          s.cfg.HostVersion,
		PluginId:             auth.PluginID,
		DataDir:              auth.DataDir,
		HostAbilities:        HostSupportedAbilities,
		HostCallbackEndpoint: callbackEndpoint,
		PluginToken:          token,
	})
	if err != nil {
		_ = conn.Close()
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		s.revokeToken(token)
		s.recordCrashLocked(p, err.Error())
		return fmt.Errorf("plugin %q Handshake RPC failed: %w", auth.PluginID, err)
	}
	if !hsResp.GetCompatible() {
		_ = conn.Close()
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		s.revokeToken(token)
		reason := hsResp.GetIncompatibilityReason()
		if reason == "" {
			reason = "incompatible protocol version; please upgrade plugin SDK or VerdorDaemon"
		}
		return errors.New(reason)
	}

	exitedCh := make(chan struct{})
	p.manifest = auth.Manifest
	p.entrypoint = entrypoint
	p.dataDir = auth.DataDir
	p.auth = auth
	p.cmd = cmd
	p.conn = conn
	p.client = client
	p.token = token
	p.handshake = hsResp
	now := time.Now()
	p.startedAt = now
	p.lastUsed = now
	p.running = true
	p.stopping = false
	p.exitedCh = exitedCh

	go s.watchExit(p, cmd, exitedCh)
	return nil
}

func (s *GrpcSupervisor) watchExit(p *managedGrpcProcess, cmd *exec.Cmd, exitedCh chan struct{}) {
	err := cmd.Wait()
	close(exitedCh)

	var (
		trippedNow bool
		cause      string
		pluginID   string
		wsRoot     string
	)

	p.mu.Lock()
	// 若已被新一轮启动的进程实例替换，则忽略旧进程退出回调。
	if p.cmd == cmd {
		wasStopping := p.stopping
		p.running = false
		if p.conn != nil {
			_ = p.conn.Close()
			p.conn = nil
		}
		p.client = nil
		s.revokeToken(p.token)
		p.token = ""
		p.cmd = nil
		if !wasStopping {
			reason := "unexpected process exit"
			if err != nil {
				reason = fmt.Sprintf("unexpected exit: %v", err)
			}
			prevTripped := p.tripped
			s.recordCrashLocked(p, reason)
			if !prevTripped && p.tripped {
				trippedNow = true
				cause = p.trippedCause
				pluginID = p.pluginID
				wsRoot = p.workspaceRoot
			}
		}
	}
	p.mu.Unlock()

	if trippedNow && s.cfg.OnCircuitTrip != nil {
		s.cfg.OnCircuitTrip(pluginID, wsRoot, cause)
	}
}

func (s *GrpcSupervisor) stopProcessLocked(p *managedGrpcProcess) {
	if !p.running || p.cmd == nil {
		if p.conn != nil {
			_ = p.conn.Close()
			p.conn = nil
		}
		if p.token != "" {
			s.revokeToken(p.token)
			p.token = ""
		}
		p.client = nil
		p.running = false
		return
	}

	p.stopping = true
	cmd := p.cmd
	exitedCh := p.exitedCh
	if p.conn != nil {
		_ = p.conn.Close()
		p.conn = nil
	}
	s.revokeToken(p.token)
	p.token = ""
	p.client = nil
	p.running = false

	if cmd.Process != nil {
		_ = cmd.Process.Signal(syscall.SIGTERM)
		// 短暂释放 p.mu 等待子进程优雅退出，避免与 watchExit 死锁。
		p.mu.Unlock()
		select {
		case <-exitedCh:
		case <-time.After(2 * time.Second):
			_ = cmd.Process.Kill()
			select {
			case <-exitedCh:
			case <-time.After(1 * time.Second):
			}
		}
		p.mu.Lock()
	}
}

func hasNetworkPermission(auth *PluginSessionAuth) bool {
	if auth == nil || auth.Manifest == nil {
		return false
	}
	for _, perm := range auth.GrantedPermissions {
		p := strings.TrimSpace(perm)
		if strings.HasPrefix(p, "network:") && len(p) > len("network:") && auth.Manifest.HasPermission(p) {
			return true
		}
	}
	return false
}

// buildGrpcPluginChildEnv 严格按插件 network:* 最小权限门禁构造子进程环境变量（design/0089 §4.1）：
// 仅当插件已获授任一 network:<host> 权限时按 ScopeApp 注入代理/桥接环境；
// 零网络权限插件一律剥离全部代理环境变量并锁定回环 NO_PROXY，严禁下发 LocalProxyBridge 凭据。
func buildGrpcPluginChildEnv(baseEnv []string, auth *PluginSessionAuth, proxyMgr *netproxy.Manager) []string {
	if !hasNetworkPermission(auth) {
		return netproxy.StripProxyEnv(baseEnv)
	}
	if proxyMgr != nil {
		return proxyMgr.ApplyProcessEnv(baseEnv, netproxy.ScopeApp)
	}
	return netproxy.FinalizeChildEnv(baseEnv)
}

func dialPluginEndpoint(transportKind, endpoint string) (*grpc.ClientConn, error) {
	opts := []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithNoProxy(),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(16*1024*1024),
			grpc.MaxCallSendMsgSize(16*1024*1024),
		),
	}
	var target string
	switch transportKind {
	case "unix":
		sock := strings.TrimPrefix(endpoint, "unix://")
		target = "passthrough:///unix"
		opts = append(opts, grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return (&net.Dialer{Timeout: 5 * time.Second}).DialContext(ctx, "unix", sock)
		}))
	case "tcp":
		target = strings.TrimPrefix(endpoint, "tcp://")
	default:
		return nil, fmt.Errorf("unsupported grpc plugin transport %q", transportKind)
	}
	return grpc.NewClient(target, opts...)
}
