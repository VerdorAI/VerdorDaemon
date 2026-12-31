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

type grpcStartFlight struct {
	done       chan struct{}
	cancel     context.CancelFunc // 仅由 StopPlugin / Close 或配置代次切换触发，严禁由调用方短超时取消
	entrypoint string
	grantRev   uint64
	err        error
}

type managedGrpcProcess struct {
	mu sync.Mutex // 保护该插件进程启停、连接、令牌与熔断状态字段的互斥锁

	key           string             // 注册表唯一键（workspaceRoot + "\x00" + pluginID）
	pluginID      string             // 所属插件标识符
	workspaceRoot string             // 所属工作区根路径（全局插件为空）
	manifest      *Manifest          // 最近一次启动使用的插件清单
	entrypoint    string             // 最近一次启动的二进制绝对路径
	dataDir       string             // 插件持久化数据与工作目录
	auth          *PluginSessionAuth // 绑定给当前进程的权限上下文
	starting      *grpcStartFlight   // 在途冷启动单飞句柄（design/0102）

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

// startSingleFlightLocked 停止旧进程并在独立后台协程中按监督器 HandshakeTimeout 执行单飞冷启动握手（design/0102）。
// 调用方必须持有 p.mu。
func (s *GrpcSupervisor) startSingleFlightLocked(
	p *managedGrpcProcess,
	auth *PluginSessionAuth,
	entrypoint string,
) *grpcStartFlight {
	s.stopProcessLocked(p)

	startCtx, startCancel := context.WithTimeout(s.lifecycleCtx, s.cfg.HandshakeTimeout)
	flight := &grpcStartFlight{
		done:       make(chan struct{}),
		cancel:     startCancel,
		entrypoint: entrypoint,
		grantRev:   auth.Scope.GrantRevision,
	}
	p.starting = flight

	authSnap := *auth
	authSnap.GrantedPermissions = append([]string(nil), auth.GrantedPermissions...)
	authSnap.Scope.AllowedMountIDs = append([]string(nil), auth.Scope.AllowedMountIDs...)
	authSnap.Scope.DraftMounts = cloneDraftMounts(auth.Scope.DraftMounts)

	s.startWG.Add(1)
	go s.runStartFlight(p, flight, startCtx, startCancel, &authSnap, entrypoint)
	return flight
}

func (s *GrpcSupervisor) runStartFlight(
	p *managedGrpcProcess,
	flight *grpcStartFlight,
	startCtx context.Context,
	startCancel context.CancelFunc,
	auth *PluginSessionAuth,
	entrypoint string,
) {
	defer s.startWG.Done()
	defer startCancel()

	var (
		cmd         *exec.Cmd
		conn        *grpc.ClientConn
		client      pluginv1.VerdorPluginServiceClient
		token       string
		hsResp      *pluginv1.HandshakeResponse
		startErr    error
		recordCrash bool
		crashReason string
	)

	finishFailure := func(err error, crash bool, reason string) {
		startErr = err
		recordCrash = crash
		crashReason = reason
	}

	if err := os.MkdirAll(auth.DataDir, 0o700); err != nil {
		finishFailure(fmt.Errorf("create plugin data dir: %w", err), false, "")
	} else if err := os.MkdirAll(s.cfg.SocketDir, 0o700); err != nil {
		finishFailure(fmt.Errorf("create plugin socket dir: %w", err), false, "")
	} else {
		var callbackEndpoint string
		if s.callback != nil {
			callbackEndpoint = s.callback.Endpoint()
			if callbackEndpoint == "" {
				var cbErr error
				callbackEndpoint, cbErr = s.callback.Start(s.cfg.SocketDir)
				if cbErr != nil {
					finishFailure(fmt.Errorf("start host callback hub: %w", cbErr), false, "")
				}
			}
			if startErr == nil {
				var tokErr error
				token, tokErr = s.callback.IssueToken(auth)
				if tokErr != nil {
					finishFailure(fmt.Errorf("issue plugin callback token: %w", tokErr), false, "")
				}
			}
		}

		if startErr == nil {
			cmd = utility.NewHiddenCommand(entrypoint)
			cmd.Dir = auth.DataDir
			cmd.Env = append(buildGrpcPluginChildEnv(os.Environ(), auth, s.currentNetworkProxy()),
				fmt.Sprintf("%s=%s", pluginsdk.EnvMagicCookie, pluginsdk.DefaultMagicCookieValue),
				fmt.Sprintf("%s=%d", pluginsdk.EnvProtocolVersion, pluginsdk.ProtocolVersion),
				fmt.Sprintf("%s=%s", pluginsdk.EnvDataDir, auth.DataDir),
				fmt.Sprintf("%s=%s", pluginsdk.EnvSocketDir, s.cfg.SocketDir),
			)

			stdoutPipe, pipeErr := cmd.StdoutPipe()
			if pipeErr != nil {
				s.revokeToken(token)
				token = ""
				finishFailure(fmt.Errorf("stdout pipe: %w", pipeErr), false, "")
			} else if stderrPipe, seErr := cmd.StderrPipe(); seErr != nil {
				s.revokeToken(token)
				token = ""
				finishFailure(fmt.Errorf("stderr pipe: %w", seErr), false, "")
			} else if execErr := cmd.Start(); execErr != nil {
				s.revokeToken(token)
				token = ""
				finishFailure(fmt.Errorf("start grpc plugin %q: %w", auth.PluginID, execErr), false, "")
			} else {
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

				var hsLine string
				select {
				case hsLine = <-lineCh:
				case rerr := <-errCh:
					_ = cmd.Process.Kill()
					_ = cmd.Wait()
					s.revokeToken(token)
					token = ""
					finishFailure(fmt.Errorf("plugin %q exited before emitting handshake: %w", auth.PluginID, rerr), true, fmt.Sprintf("exited before handshake: %v", rerr))
				case <-startCtx.Done():
					_ = cmd.Process.Kill()
					_ = cmd.Wait()
					s.revokeToken(token)
					token = ""
					// 仅当独立 HandshakeTimeout 真正超时（而非宿主主动 Stop/Close 取消）时才计入崩溃熔断。
					timedOut := errors.Is(startCtx.Err(), context.DeadlineExceeded) && s.lifecycleCtx.Err() == nil
					finishFailure(fmt.Errorf("plugin %q handshake timed out", auth.PluginID), timedOut, "handshake stdout timeout")
				}

				if startErr == nil {
					protoVer, transportKind, endpoint, parseErr := pluginsdk.ParseHandshakeLine(hsLine)
					if parseErr != nil {
						_ = cmd.Process.Kill()
						_ = cmd.Wait()
						s.revokeToken(token)
						token = ""
						finishFailure(parseErr, true, parseErr.Error())
					} else if protoVer != pluginsdk.ProtocolVersion {
						_ = cmd.Process.Kill()
						_ = cmd.Wait()
						s.revokeToken(token)
						token = ""
						finishFailure(fmt.Errorf("plugin %q protocol version %d unsupported (expected %d)", auth.PluginID, protoVer, pluginsdk.ProtocolVersion), false, "")
					} else {
						var dialErr error
						conn, dialErr = dialPluginEndpoint(transportKind, endpoint)
						if dialErr != nil {
							_ = cmd.Process.Kill()
							_ = cmd.Wait()
							s.revokeToken(token)
							token = ""
							finishFailure(fmt.Errorf("dial plugin %q (%s %s): %w", auth.PluginID, transportKind, endpoint, dialErr), true, dialErr.Error())
						} else {
							client = pluginv1.NewVerdorPluginServiceClient(conn)
							var hsErr error
							hsResp, hsErr = client.Handshake(startCtx, &pluginv1.HandshakeRequest{
								HostProtocolVersion:  pluginsdk.ProtocolVersion,
								HostVersion:          s.cfg.HostVersion,
								PluginId:             auth.PluginID,
								DataDir:              auth.DataDir,
								HostAbilities:        HostSupportedAbilities,
								HostCallbackEndpoint: callbackEndpoint,
								PluginToken:          token,
							})
							if hsErr != nil {
								_ = conn.Close()
								conn = nil
								_ = cmd.Process.Kill()
								_ = cmd.Wait()
								s.revokeToken(token)
								token = ""
								intentionalCancel := errors.Is(startCtx.Err(), context.Canceled) || s.lifecycleCtx.Err() != nil
								finishFailure(fmt.Errorf("plugin %q Handshake RPC failed: %w", auth.PluginID, hsErr), !intentionalCancel, hsErr.Error())
							} else if !hsResp.GetCompatible() {
								_ = conn.Close()
								conn = nil
								_ = cmd.Process.Kill()
								_ = cmd.Wait()
								s.revokeToken(token)
								token = ""
								reason := hsResp.GetIncompatibilityReason()
								if reason == "" {
									reason = "incompatible protocol version; please upgrade plugin SDK or VerdorDaemon"
								}
								finishFailure(errors.New(reason), false, "")
							}
						}
					}
				}
			}
		}
	}

	var (
		trippedNow bool
		tripCause  string
		pluginID   string
		wsRoot     string
	)

	p.mu.Lock()
	if startErr == nil && (startCtx.Err() != nil || s.lifecycleCtx.Err() != nil) {
		// 握手刚完成但监督器正在主动停机或切换代次：清理新子进程且绝不计入崩溃。
		if conn != nil {
			_ = conn.Close()
		}
		if cmd != nil && cmd.Process != nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
		s.revokeToken(token)
		startErr = context.Canceled
		recordCrash = false
	}

	if startErr == nil {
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
		if p.starting == flight {
			p.starting = nil
		}
		flight.err = nil
		go s.watchExit(p, cmd, exitedCh)
	} else {
		if recordCrash && s.lifecycleCtx.Err() == nil && !errors.Is(startCtx.Err(), context.Canceled) {
			prevTripped := p.tripped
			s.recordCrashLocked(p, crashReason)
			if !prevTripped && p.tripped {
				trippedNow = true
				tripCause = p.trippedCause
				pluginID = p.pluginID
				wsRoot = p.workspaceRoot
			}
		}
		if p.starting == flight {
			p.starting = nil
		}
		flight.err = startErr
	}
	p.mu.Unlock()

	close(flight.done)

	if trippedNow && s.cfg.OnCircuitTrip != nil {
		s.cfg.OnCircuitTrip(pluginID, wsRoot, tripCause)
	}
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
	if p.starting != nil {
		flight := p.starting
		flight.cancel()
		p.mu.Unlock()
		<-flight.done
		p.mu.Lock()
	}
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
