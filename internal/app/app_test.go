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
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/background"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/supervisor"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type stubConfigManager struct {
	paths     contracts.Paths
	identity  *contracts.HostIdentity
	settings  *contracts.SettingsConfig
	auth      *contracts.AuthConfig
	tlsBundle *contracts.DirectTLSBundle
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
		Subject:      pkix.Name{CommonName: "zephyr-app-test"},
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
	events chan contracts.CanonicalEvent
}

func (s *stubOnceHarnessSession) Kind() corev1.HarnessKind               { return corev1.HarnessKind_HARNESS_KIND_BAMBOO }
func (s *stubOnceHarnessSession) Capabilities() *corev1.HarnessCapabilities { return &corev1.HarnessCapabilities{} }
func (s *stubOnceHarnessSession) ExternalSessionID() string              { return "" }
func (s *stubOnceHarnessSession) Events() <-chan contracts.CanonicalEvent { return s.events }
func (s *stubOnceHarnessSession) Close(_ context.Context) error          { return nil }
func (s *stubOnceHarnessSession) Steer(_ context.Context, _ string) error { return contracts.ErrUnsupported }
func (s *stubOnceHarnessSession) FollowUp(_ context.Context, _ string) error { return contracts.ErrUnsupported }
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
	// Keep paths short (<100 bytes for UDS on macOS).
	tmpDir, err := os.MkdirTemp("/tmp", "zapp-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(tmpDir) })

	cfgMgr := newStubConfigManager(t, tmpDir)

	// 1. Start persistent daemon.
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

	// Verify endpoint.json was published and Direct TLS TCP is bound on persistent daemon.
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

	// 2. A second persistent daemon in the same home must fail with ErrDaemonLocked.
	dupRT, err := NewRuntime(RuntimeDeps{Config: cfgMgr})
	if err != nil {
		t.Fatalf("NewRuntime dup: %v", err)
	}
	if err := dupRT.Run(context.Background()); !errors.Is(err, contracts.ErrDaemonLocked) {
		t.Fatalf("expected ErrDaemonLocked for duplicate persistent daemon, got %v", err)
	}

	// 3. Start --ephemeral sidecar in the exact same config home with a private temp socket.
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

	// Verify ephemeral did NOT start Direct TLS TCP and did NOT overwrite endpoint.json.
	if ephemeralRT.DirectAddr() != "" {
		t.Fatalf("ephemeral sidecar must disable Direct TLS TCP, got %s", ephemeralRT.DirectAddr())
	}
	epDuring, err := ReadEndpoint(cfgMgr.Paths().EndpointFile)
	if err != nil || epDuring.DaemonEpoch != persistentRT.DaemonEpoch() {
		t.Fatalf("ephemeral sidecar must not modify endpoint.json: got=%+v err=%v", epDuring, err)
	}

	// Handshake both sockets simultaneously.
	hsPersist := dialHandshake(t, persistentRT.SocketPath())
	hsEphem := dialHandshake(t, ephemeralSock)
	if hsPersist.GetEphemeral() {
		t.Fatal("persistent Handshake reported ephemeral=true")
	}
	if !hsEphem.GetEphemeral() || hsEphem.GetDaemonEpoch() == hsPersist.GetDaemonEpoch() {
		t.Fatalf("unexpected ephemeral Handshake: %+v", hsEphem)
	}

	// 4. Simulate parent Electron process closing stdin pipe -> ephemeral sidecar must auto-shutdown cleanly.
	_ = pipeW.Close()
	select {
	case err := <-ephemeralErrCh:
		if err != nil {
			t.Fatalf("ephemeral Run exited with error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("ephemeral sidecar failed to auto-shutdown after parent pipe EOF")
	}

	// 5. Persistent daemon must remain completely healthy and Handshakeable after sidecar exit!
	hsAfter := dialHandshake(t, persistentRT.SocketPath())
	if hsAfter.GetDaemonEpoch() != persistentRT.DaemonEpoch() {
		t.Fatalf("persistent daemon epoch changed after sidecar exit: got %s want %s", hsAfter.GetDaemonEpoch(), persistentRT.DaemonEpoch())
	}

	// 6. Test CLI ctl & once modes against the running persistent daemon.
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
	if err := RunCLI(context.Background(), []string{"once", "ping-zephyr"}, factory); err != nil {
		t.Fatalf("zephyr once: %v", err)
	}
	if !strings.Contains(outBuf.String(), "echo: ping-zephyr") {
		t.Fatalf("expected once output to contain 'echo: ping-zephyr', got %q", outBuf.String())
	}
}
