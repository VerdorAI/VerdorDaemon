//go:build unix

package app

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/background"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/supervisor"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type stubConfigManager struct {
	paths     contracts.Paths            // 测试隔离路径布局
	identity  *contracts.HostIdentity    // 模拟主机身份记录
	settings  *contracts.SettingsConfig  // 模拟非秘密运行配置
	auth      *contracts.AuthConfig      // 模拟认证凭据配置
	tlsBundle *contracts.DirectTLSBundle // 模拟直连 TLS 1.3 证书包
}

func newStubConfigManager(t *testing.T, baseDir string) *stubConfigManager {
	t.Helper()
	hostDir := filepath.Join(baseDir, "hosts", "abcd1234abcd1234")
	paths := contracts.Paths{
		HomeDir:           baseDir,
		RootDir:           baseDir,
		DaemonDir:         baseDir,
		HostDir:           hostDir,
		StateDir:          filepath.Join(hostDir, "state"),
		LogsDir:           filepath.Join(hostDir, "logs"),
		DefaultSocketPath: filepath.Join(baseDir, "d.sock"),
		IdentityFile:      filepath.Join(hostDir, "identity.json"),
		LockFile:          filepath.Join(hostDir, "daemon.lock"),
		EndpointFile:      filepath.Join(hostDir, "endpoint.json"),
	}

	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "verdor-app-test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatalf("CreateCertificate: %v", err)
	}
	sum := sha256.Sum256(der)

	return &stubConfigManager{
		paths: paths,
		identity: &contracts.HostIdentity{
			SchemaVersion:              1,
			DaemonID:                   "daemon-test-id",
			HostHash:                   "abcd1234abcd1234",
			Hostname:                   "test-mac",
			StaticPublicKeyHex:         "00112233",
			StaticPublicKeyFingerprint: "fp-test",
		},
		settings: &contracts.SettingsConfig{
			Direct: &contracts.DirectConfig{
				Enabled:    true,
				ListenAddr: "127.0.0.1:0",
			},
		},
		auth: &contracts.AuthConfig{
			Direct: &contracts.DirectAuthConfig{BearerToken: "test-bearer-token"},
		},
		tlsBundle: &contracts.DirectTLSBundle{
			TLSConfig: &tls.Config{
				MinVersion: tls.VersionTLS13,
				Certificates: []tls.Certificate{
					{Certificate: [][]byte{der}, PrivateKey: priv},
				},
			},
			CertSHA256: hex.EncodeToString(sum[:]),
		},
	}
}

func (c *stubConfigManager) Paths() contracts.Paths { return c.paths }
func (c *stubConfigManager) Identity(_ context.Context) (*contracts.HostIdentity, error) {
	return c.identity, nil
}
func (c *stubConfigManager) Settings(_ context.Context) (*contracts.SettingsConfig, error) {
	return c.settings, nil
}
func (c *stubConfigManager) Models(_ context.Context) (*contracts.ModelsConfig, error) {
	return &contracts.ModelsConfig{Providers: map[string]contracts.ModelProviderConfig{}}, nil
}
func (c *stubConfigManager) Auth(_ context.Context) (*contracts.AuthConfig, error) {
	return c.auth, nil
}
func (c *stubConfigManager) ResolveModelAuth(_ context.Context, _ string) (*contracts.ModelProviderAuthConfig, error) {
	return nil, contracts.ErrNotFound
}
func (c *stubConfigManager) DirectTLSConfig(_ context.Context) (*contracts.DirectTLSBundle, error) {
	return c.tlsBundle, nil
}
func (c *stubConfigManager) ResolveInstruction(_ context.Context) (*contracts.InstructionSnapshot, error) {
	return &contracts.InstructionSnapshot{Source: corev1.InstructionSource_INSTRUCTION_SOURCE_NONE}, nil
}
func (c *stubConfigManager) ConfigSummary(_ context.Context) (*corev1.GetConfigSummaryResponse, error) {
	return &corev1.GetConfigSummaryResponse{SocketPath: c.paths.DefaultSocketPath}, nil
}
func (c *stubConfigManager) UpdateSettings(_ context.Context, _ contracts.SettingsPatch) (*contracts.SettingsConfig, error) {
	return c.settings, nil
}
func (c *stubConfigManager) UpsertModelProvider(_ context.Context, _ string, cfg contracts.ModelProviderConfig) (*contracts.ModelProviderConfig, error) {
	return &cfg, nil
}
func (c *stubConfigManager) DeleteModelProvider(_ context.Context, _ string, _ bool) (*contracts.DeleteModelProviderResult, error) {
	return &contracts.DeleteModelProviderResult{}, nil
}
func (c *stubConfigManager) SetProviderAuth(_ context.Context, _ string, _ contracts.ModelProviderAuthConfig) error {
	return nil
}
func (c *stubConfigManager) DeleteProviderAuth(_ context.Context, _ string) (bool, error) {
	return false, nil
}
func (c *stubConfigManager) UpdateHarnessConfig(_ context.Context, _ corev1.HarnessKind, _ contracts.HarnessConfigPatch) (*contracts.HarnessConfigEntry, error) {
	return &contracts.HarnessConfigEntry{}, nil
}
func (c *stubConfigManager) ListMcpServers(_ context.Context) ([]contracts.McpServerConfig, error) {
	return nil, nil
}
func (c *stubConfigManager) Diagnostics(_ context.Context, _ contracts.Store) (*corev1.GetDiagnosticsResponse, error) {
	return &corev1.GetDiagnosticsResponse{
		DaemonDir:  c.paths.DaemonDir,
		SocketPath: c.paths.DefaultSocketPath,
		DatabaseOk: true,
		Checks: []*corev1.DiagnosticCheck{
			{Name: "config", Status: "ok", Message: "valid"},
		},
	}, nil
}

type stubOnceHarnessSession struct {
	events chan contracts.CanonicalEvent // 用于推送测试事件的缓冲通道
}

func (s *stubOnceHarnessSession) Kind() corev1.HarnessKind {
	return corev1.HarnessKind_HARNESS_KIND_BAMBOO
}
func (s *stubOnceHarnessSession) Capabilities() *corev1.HarnessCapabilities {
	return &corev1.HarnessCapabilities{}
}
func (s *stubOnceHarnessSession) ExternalSessionID() string               { return "" }
func (s *stubOnceHarnessSession) Events() <-chan contracts.CanonicalEvent { return s.events }
func (s *stubOnceHarnessSession) Close(_ context.Context) error           { return nil }
func (s *stubOnceHarnessSession) Steer(_ context.Context, _ string) error {
	return contracts.ErrUnsupported
}
func (s *stubOnceHarnessSession) FollowUp(_ context.Context, _ string) error {
	return contracts.ErrUnsupported
}
func (s *stubOnceHarnessSession) Interrupt(_ context.Context, _, _ string) error { return nil }
func (s *stubOnceHarnessSession) ResolveApproval(_ context.Context, _ string, _ contracts.ApprovalDecision) error {
	return nil
}
func (s *stubOnceHarnessSession) StartTurn(_ context.Context, in contracts.TurnInput) (contracts.TurnHandle, error) {
	go func() {
		s.events <- contracts.CanonicalEvent{
			Kind:      contracts.CanonicalEventTextDelta,
			TurnID:    in.TurnID,
			TextDelta: "echo: " + in.Prompt,
		}
		s.events <- contracts.CanonicalEvent{
			Kind:       contracts.CanonicalEventTurnSettled,
			TurnID:     in.TurnID,
			TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED,
		}
	}()
	return contracts.TurnHandle{TurnID: in.TurnID}, nil
}

type stubHarnessProvider struct{}

func (p *stubHarnessProvider) ListHarnesses(_ context.Context, _ bool) ([]*corev1.HarnessInfo, error) {
	return []*corev1.HarnessInfo{
		{Kind: corev1.HarnessKind_HARNESS_KIND_BAMBOO, Id: "bamboo", DisplayName: "Bamboo", Available: true, Version: "0.1.0"},
	}, nil
}

func (p *stubHarnessProvider) OpenSession(_ context.Context, _ contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
	return &stubOnceHarnessSession{events: make(chan contracts.CanonicalEvent, 16)}, nil
}

func dialHandshake(t *testing.T, sockPath string) *corev1.HandshakeResponse {
	t.Helper()
	conn, err := grpc.NewClient(
		"unix://"+sockPath,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient(%s): %v", sockPath, err)
	}
	defer func() { _ = conn.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	resp, err := corev1.NewNodeServiceClient(conn).Handshake(ctx, &corev1.HandshakeRequest{
		ClientKind:      "cli",
		ClientId:        "test-client",
		ProtocolVersion: contracts.ProtocolVersion,
	})
	if err != nil {
		t.Fatalf("Handshake(%s): %v", sockPath, err)
	}
	return resp
}

func TestEphemeralSidecarCoexistsWithPersistentDaemonAndExitsOnParentEOF(t *testing.T) {
	// macOS 下 UDS 路径长度受限于 100 字节上限，使用 /tmp 下短临时目录。
	tmpDir, err := os.MkdirTemp("/tmp", "zapp-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(tmpDir) })

	cfgMgr := newStubConfigManager(t, tmpDir)

	// 1. 启动常驻守护进程实例。
	persistentRT, err := NewRuntime(RuntimeDeps{
		Config:        cfgMgr,
		Harnesses:     &stubHarnessProvider{},
		DaemonVersion: "0.1.0-persistent",
	})
	if err != nil {
		t.Fatalf("NewRuntime persistent: %v", err)
	}
	persistentCtx, cancelPersistent := context.WithCancel(context.Background())
	persistentErrCh := make(chan error, 1)
	go func() {
		persistentErrCh <- persistentRT.Run(persistentCtx)
	}()

	select {
	case <-persistentRT.Ready():
	case <-time.After(5 * time.Second):
		t.Fatal("persistent daemon did not become ready")
	}
	defer func() {
		cancelPersistent()
		_ = persistentRT.Shutdown()
		<-persistentErrCh
	}()

	// 确认常驻模式已原子发布 endpoint.json 且成功开启 Direct TLS TCP。
	epBefore, err := ReadEndpoint(cfgMgr.Paths().EndpointFile)
	if err != nil {
		t.Fatalf("ReadEndpoint persistent: %v", err)
	}
	if epBefore.DaemonEpoch != persistentRT.DaemonEpoch() {
		t.Fatalf("endpoint epoch mismatch: got %s want %s", epBefore.DaemonEpoch, persistentRT.DaemonEpoch())
	}
	if persistentRT.DirectAddr() == "" {
		t.Fatal("expected Direct TLS TCP enabled on persistent daemon")
	}

	// 2. 在同一主目录下启动第二个常驻实例必须因主机锁冲突而返回 ErrDaemonLocked。
	dupRT, err := NewRuntime(RuntimeDeps{Config: cfgMgr})
	if err != nil {
		t.Fatalf("NewRuntime dup: %v", err)
	}
	if err := dupRT.Run(context.Background()); !errors.Is(err, contracts.ErrDaemonLocked) {
		t.Fatalf("expected ErrDaemonLocked for duplicate persistent daemon, got %v", err)
	}

	// 3. 在同一配置主目录下使用私有临时套接字启动 --ephemeral 边车。
	ephemeralSock := filepath.Join(tmpDir, "sidecar.sock")
	pipeR, pipeW := io.Pipe()
	ephemeralRT, err := NewRuntime(RuntimeDeps{
		Config:                cfgMgr,
		Harnesses:             &stubHarnessProvider{},
		DaemonVersion:         "0.1.0-ephemeral",
		Ephemeral:             true,
		SocketPath:            ephemeralSock,
		ParentWatchReader:     pipeR,
		DisableParentPIDWatch: true,
	})
	if err != nil {
		t.Fatalf("NewRuntime ephemeral: %v", err)
	}
	ephemeralErrCh := make(chan error, 1)
	go func() {
		ephemeralErrCh <- ephemeralRT.Run(context.Background())
	}()

	select {
	case <-ephemeralRT.Ready():
	case <-time.After(5 * time.Second):
		t.Fatal("ephemeral sidecar did not become ready")
	}

	// 验证边车关闭了 Direct TLS TCP 且未篡改公共 endpoint.json。
	if ephemeralRT.DirectAddr() != "" {
		t.Fatalf("ephemeral sidecar must disable Direct TLS TCP, got %s", ephemeralRT.DirectAddr())
	}
	epDuring, err := ReadEndpoint(cfgMgr.Paths().EndpointFile)
	if err != nil || epDuring.DaemonEpoch != persistentRT.DaemonEpoch() {
		t.Fatalf("ephemeral sidecar must not modify endpoint.json: got=%+v err=%v", epDuring, err)
	}

	// 同时对常驻端点与边车端点执行握手。
	hsPersist := dialHandshake(t, persistentRT.SocketPath())
	hsEphem := dialHandshake(t, ephemeralSock)
	if hsPersist.GetEphemeral() {
		t.Fatal("persistent Handshake reported ephemeral=true")
	}
	if !hsEphem.GetEphemeral() || hsEphem.GetDaemonEpoch() == hsPersist.GetDaemonEpoch() {
		t.Fatalf("unexpected ephemeral Handshake: %+v", hsEphem)
	}

	// 4. 模拟父 Electron 进程关闭标准输入管道，验证边车自动触发停机退出。
	_ = pipeW.Close()
	select {
	case err := <-ephemeralErrCh:
		if err != nil {
			t.Fatalf("ephemeral Run exited with error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("ephemeral sidecar failed to auto-shutdown after parent pipe EOF")
	}

	// 5. 边车退出后常驻守护进程仍保持健康并可正常握手。
	hsAfter := dialHandshake(t, persistentRT.SocketPath())
	if hsAfter.GetDaemonEpoch() != persistentRT.DaemonEpoch() {
		t.Fatalf("persistent daemon epoch changed after sidecar exit: got %s want %s", hsAfter.GetDaemonEpoch(), persistentRT.DaemonEpoch())
	}

	// 6. 验证 CLI ctl 与 once 模式在运行中的常驻实例旁正常工作。
	var outBuf bytes.Buffer
	factory := DependencyFactory{
		DaemonVersion: "0.1.0-cli",
		NewConfig: func(_ string) (contracts.ConfigManager, error) {
			return cfgMgr, nil
		},
		NewHarnesses: func(_ contracts.ConfigManager, _ *supervisor.ProcessSupervisor, _ *background.BackgroundManager) (contracts.HarnessProvider, error) {
			return &stubHarnessProvider{}, nil
		},
		Stdout: &outBuf,
		Stderr: &outBuf,
	}

	if err := RunCLI(context.Background(), []string{"ctl", "status", "--json"}, factory); err != nil {
		t.Fatalf("ctl status: %v", err)
	}
	var statusPayload map[string]any
	if err := json.Unmarshal(outBuf.Bytes(), &statusPayload); err != nil {
		t.Fatalf("unmarshal ctl status json: %v (raw=%s)", err, outBuf.String())
	}
	if running, _ := statusPayload["running"].(bool); !running {
		t.Fatalf("expected ctl status running=true, got %+v", statusPayload)
	}

	outBuf.Reset()
	if err := RunCLI(context.Background(), []string{"once", "ping-verdor"}, factory); err != nil {
		t.Fatalf("verdor once: %v", err)
	}
	if !strings.Contains(outBuf.String(), "echo: ping-verdor") {
		t.Fatalf("expected once output to contain 'echo: ping-verdor', got %q", outBuf.String())
	}
}

func TestSetupDaemonFileLoggerSecurityAndRotation(t *testing.T) {
	// 测试前台双写模式，不继承宿主守护进程的仅文件日志设置。
	t.Setenv("VERDOR_DETACHED_FILE_LOG_ONLY", "")
	logsDir := t.TempDir()
	var stderr bytes.Buffer

	// 1. 初次创建 daemon.log 应落盘且权限为 0600。
	cleanup := setupDaemonFileLogger(logsDir, &stderr)
	if cleanup == nil {
		t.Fatal("expected non-nil cleanup function from setupDaemonFileLogger")
	}
	slog.Info("hello-daemon-log")
	cleanup()

	logPath := filepath.Join(logsDir, "daemon.log")
	info, err := os.Stat(logPath)
	if err != nil {
		t.Fatalf("stat daemon.log: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("expected daemon.log permission 0600, got %o", perm)
	}
	content, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatalf("read daemon.log: %v", err)
	}
	if !strings.Contains(string(content), "hello-daemon-log") || !strings.Contains(stderr.String(), "hello-daemon-log") {
		t.Fatalf("expected log message in both file and stderr: file=%q stderr=%q", string(content), stderr.String())
	}

	// 2. 超过 daemonLogMaxBytes 时应先轮转为 daemon.log.1。
	if err := os.WriteFile(logPath, bytes.Repeat([]byte("a"), int(daemonLogMaxBytes)+16), 0o600); err != nil {
		t.Fatalf("seed oversized daemon.log: %v", err)
	}
	cleanup2 := setupDaemonFileLogger(logsDir, nil)
	if cleanup2 == nil {
		t.Fatal("expected cleanup2 after rotation")
	}
	slog.Info("after-rotation")
	cleanup2()

	if _, err := os.Stat(filepath.Join(logsDir, "daemon.log.1")); err != nil {
		t.Fatalf("expected rotated daemon.log.1: %v", err)
	}

	// 3. 若 daemon.log 为符号链接必须拒绝写入。
	_ = os.Remove(logPath)
	symTarget := filepath.Join(logsDir, "outside.txt")
	_ = os.WriteFile(symTarget, []byte("keep"), 0o600)
	if err := os.Symlink(symTarget, logPath); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	if cleanupSym := setupDaemonFileLogger(logsDir, nil); cleanupSym != nil {
		cleanupSym()
		t.Fatal("expected nil cleanup when daemon.log is a symlink")
	}
	afterSym, _ := os.ReadFile(symTarget)
	if string(afterSym) != "keep" {
		t.Fatalf("symlink target was modified: %q", string(afterSym))
	}
}

func TestSetupDaemonFileLoggerRuntimeRotationAndRedaction(t *testing.T) {
	t.Setenv("VERDOR_DETACHED_FILE_LOG_ONLY", "1")
	logsDir := t.TempDir()

	// 使用较小滚动阈值（512 字节）验证常驻运行期实时滚动与写入脱敏。
	cleanup := setupDaemonFileLoggerWithLimit(logsDir, nil, 512)
	if cleanup == nil {
		t.Fatal("expected non-nil cleanup from setupDaemonFileLoggerWithLimit")
	}
	for i := 0; i < 12; i++ {
		slog.Info("runtime-rotation-entry",
			"seq", i,
			"token", "Bearer sk-ant-LIVE_RUNTIME_SECRET",
			"payload", strings.Repeat("x", 48),
		)
	}
	cleanup()

	activeBytes, err := os.ReadFile(filepath.Join(logsDir, "daemon.log"))
	if err != nil {
		t.Fatalf("read active daemon.log: %v", err)
	}
	bakBytes, err := os.ReadFile(filepath.Join(logsDir, "daemon.log.1"))
	if err != nil {
		t.Fatalf("expected runtime-rotated daemon.log.1: %v", err)
	}
	combined := string(activeBytes) + "\n" + string(bakBytes)
	if strings.Contains(combined, "LIVE_RUNTIME_SECRET") {
		t.Fatalf("runtime log file leaked secret:\n%s", combined)
	}
	if !strings.Contains(combined, "[REDACTED]") {
		t.Fatalf("expected redacted marker in runtime logs:\n%s", combined)
	}
}
