package daemon

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/updater"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type stubNodeConfigManager struct {
	contracts.ConfigManager
	settings *contracts.SettingsConfig
}

func (m *stubNodeConfigManager) Settings(_ context.Context) (*contracts.SettingsConfig, error) {
	if m.settings == nil {
		return &contracts.SettingsConfig{}, nil
	}
	return m.settings, nil
}

type mockUpdateDaemonStream struct {
	grpc.ServerStream
	ctx    context.Context
	mu     sync.Mutex
	frames []*corev1.UpdateDaemonResponse
}

func (s *mockUpdateDaemonStream) Context() context.Context { return s.ctx }

func (s *mockUpdateDaemonStream) Send(resp *corev1.UpdateDaemonResponse) error {
	s.mu.Lock()
	s.frames = append(s.frames, resp)
	s.mu.Unlock()
	return nil
}

func (s *mockUpdateDaemonStream) snapshot() []*corev1.UpdateDaemonResponse {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*corev1.UpdateDaemonResponse, len(s.frames))
	copy(out, s.frames)
	return out
}

type mockNoticeStream struct {
	grpc.ServerStream
	ctx    context.Context
	frames chan *corev1.NoticeFrame
}

func (s *mockNoticeStream) Context() context.Context { return s.ctx }

func (s *mockNoticeStream) Send(frame *corev1.NoticeFrame) error {
	select {
	case s.frames <- frame:
		return nil
	case <-s.ctx.Done():
		return s.ctx.Err()
	}
}

func signedTestReleaseServer(
	t *testing.T,
	latestVersion string,
	payload []byte,
	tamperSHA bool,
	tamperSig bool,
	hasUpdate bool,
	slowDownload chan struct{},
) (*httptest.Server, string, *atomic.Value) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	sum := sha256.Sum256(payload)
	shaHex := hex.EncodeToString(sum[:])
	if tamperSHA {
		shaHex = "0000000000000000000000000000000000000000000000000000000000000000"
	}
	sig := ed25519.Sign(priv, payload)
	if tamperSig {
		sig[0] ^= 0xff
	}
	sigB64 := base64.StdEncoding.EncodeToString(sig)

	filename := fmt.Sprintf("verdor-daemon-%s-%s-%s", latestVersion, runtime.GOOS, runtime.GOARCH)
	if runtime.GOOS == "windows" {
		filename += ".exe"
	}

	var lastChannel atomic.Value
	lastChannel.Store("")

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/update/api/v1/check":
			ch := r.URL.Query().Get("channel")
			lastChannel.Store(ch)
			resp := updater.CheckResponse{
				App:             "daemon",
				Channel:         ch,
				HasUpdate:       hasUpdate,
				UpdateUrgency:   "recommended",
				LatestVersion:   latestVersion,
				Mandatory:       false,
				MinCoreProtocol: 1,
				ReleaseNotes:    "notes for " + latestVersion,
				PublishedAt:     "2026-12-08T00:00:00Z",
				HTMLURL:         "https://verdor.dev/releases/" + latestVersion,
			}
			if hasUpdate {
				resp.Asset = &updater.AssetInfo{
					Filename:     filename,
					OS:           runtime.GOOS,
					Arch:         runtime.GOARCH,
					Kind:         "binary",
					Format:       "raw",
					URL:          srv.URL + "/download/" + filename,
					Sources:      []updater.SourceEntry{{Kind: "primary", Priority: 1, URL: srv.URL + "/download/" + filename}},
					Size:         int64(len(payload)),
					SHA256:       shaHex,
					SignatureAlg: "ed25519",
					Signature:    sigB64,
				}
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(resp)
		case "/download/" + filename:
			if slowDownload != nil {
				<-slowDownload
			}
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(payload)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(payload)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	return srv, base64.StdEncoding.EncodeToString(pub), &lastChannel
}

func TestNodeServerHandshakeIntrospectionAndCheckUpdate(t *testing.T) {
	srv, _, lastChannel := signedTestReleaseServer(t, "0.9.0", []byte("binary"), false, false, true, nil)

	node := NewNodeServer(NodeServerConfig{
		Config: &stubNodeConfigManager{
			settings: &contracts.SettingsConfig{
				Update: &contracts.DaemonUpdateConfig{
					Channel:           "beta",
					AllowRemoteUpdate: true,
				},
			},
		},
		DaemonID:      "daemon_test_1",
		DaemonEpoch:   "epoch_1",
		Hostname:      "host-1",
		DaemonVersion: "0.2.0",
		InstallInfo: InstallInfo{
			InstallKind:         corev1.DaemonInstallKind_DAEMON_INSTALL_KIND_MANAGED_LOCAL,
			Updatable:           true,
			UpdateBlockedReason: "",
		},
		ActiveTurnCounter:  func() uint32 { return 2 },
		RunningTaskCounter: func() uint32 { return 3 },
		UpdateOps: DaemonUpdateOps{
			BaseURL: srv.URL,
		},
	})

	hs, err := node.Handshake(context.Background(), &corev1.HandshakeRequest{})
	if err != nil {
		t.Fatalf("Handshake: %v", err)
	}
	if !slices.Contains(hs.GetCapabilities(), "daemon_update.v1") {
		t.Fatalf("expected daemon_update.v1 capability, got %v", hs.GetCapabilities())
	}
	if hs.GetDaemonOs() != normalizeDaemonOS(runtime.GOOS) || hs.GetDaemonArch() != normalizeDaemonArch(runtime.GOARCH) {
		t.Fatalf("unexpected os/arch: %s/%s", hs.GetDaemonOs(), hs.GetDaemonArch())
	}
	if hs.GetReleaseChannel() != "beta" || !hs.GetRemoteUpdateAllowed() {
		t.Fatalf("unexpected channel/remote_allowed: %q / %v", hs.GetReleaseChannel(), hs.GetRemoteUpdateAllowed())
	}
	if hs.GetInstallKind() != corev1.DaemonInstallKind_DAEMON_INSTALL_KIND_MANAGED_LOCAL || !hs.GetUpdatable() {
		t.Fatalf("unexpected install introspection: %v / %v", hs.GetInstallKind(), hs.GetUpdatable())
	}
	if hs.GetActiveTurnCount() != 2 || hs.GetRunningTaskCount() != 3 {
		t.Fatalf("unexpected load counters: turns=%d tasks=%d", hs.GetActiveTurnCount(), hs.GetRunningTaskCount())
	}

	// 空请求频道回落 settings.update.channel（beta）。
	chk, err := node.CheckDaemonUpdate(context.Background(), &corev1.CheckDaemonUpdateRequest{})
	if err != nil {
		t.Fatalf("CheckDaemonUpdate default channel: %v", err)
	}
	if !chk.GetHasUpdate() || chk.GetLatestVersion() != "0.9.0" || chk.GetChannel() != "beta" {
		t.Fatalf("unexpected check response: %+v", chk)
	}
	if lastChannel.Load() != "beta" {
		t.Fatalf("expected index queried with channel=beta, got %v", lastChannel.Load())
	}

	// 显式传 preview 归一为 beta；传非法频道报错。
	chkPreview, err := node.CheckDaemonUpdate(context.Background(), &corev1.CheckDaemonUpdateRequest{Channel: "preview"})
	if err != nil || chkPreview.GetChannel() != "beta" {
		t.Fatalf("expected preview normalized to beta, resp=%+v err=%v", chkPreview, err)
	}
	if _, err := node.CheckDaemonUpdate(context.Background(), &corev1.CheckDaemonUpdateRequest{Channel: "invalid"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for invalid channel, got %v", err)
	}
}

func TestNodeServerUpdateDaemonGuardsAndLifecycle(t *testing.T) {
	newPayload := []byte("verified-new-verdor-binary-v0.9.0-content-payload")

	t.Run("RemoteDisabledBlocked", func(t *testing.T) {
		node := NewNodeServer(NodeServerConfig{
			Config: &stubNodeConfigManager{
				settings: &contracts.SettingsConfig{
					Update: &contracts.DaemonUpdateConfig{AllowRemoteUpdate: false},
				},
			},
			DaemonVersion: "0.2.0",
			InstallInfo: InstallInfo{
				InstallKind: corev1.DaemonInstallKind_DAEMON_INSTALL_KIND_STANDALONE,
				Updatable:   true,
			},
		})
		for _, origin := range []contracts.RequestOrigin{contracts.OriginDirectTLS, contracts.OriginHubRelay} {
			st := &mockUpdateDaemonStream{ctx: contracts.WithRequestOrigin(context.Background(), origin)}
			if err := node.UpdateDaemon(&corev1.UpdateDaemonRequest{Restart: true}, st); err != nil {
				t.Fatalf("UpdateDaemon(%s): %v", origin, err)
			}
			frames := st.snapshot()
			if len(frames) != 1 || frames[0].GetStage() != corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_FAILED ||
				frames[0].GetErrorCode() != UpdateErrRemoteDisabled {
				t.Fatalf("origin=%s expected REMOTE_UPDATE_DISABLED, got %+v", origin, frames)
			}
		}
	})

	t.Run("NotUpdatableBlocked", func(t *testing.T) {
		node := NewNodeServer(NodeServerConfig{
			DaemonVersion: "0.2.0",
			InstallInfo: InstallInfo{
				InstallKind:         corev1.DaemonInstallKind_DAEMON_INSTALL_KIND_CONTAINER,
				Updatable:           false,
				UpdateBlockedReason: "container_image_managed",
			},
		})
		st := &mockUpdateDaemonStream{ctx: contracts.WithRequestOrigin(context.Background(), contracts.OriginLocalUDS)}
		if err := node.UpdateDaemon(&corev1.UpdateDaemonRequest{}, st); err != nil {
			t.Fatalf("UpdateDaemon: %v", err)
		}
		frames := st.snapshot()
		if len(frames) != 1 || frames[0].GetStage() != corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_FAILED ||
			frames[0].GetErrorCode() != UpdateErrNotUpdatable {
			t.Fatalf("expected NOT_UPDATABLE, got %+v", frames)
		}
	})

	t.Run("BusyGuardBlocksAndForceProceeds", func(t *testing.T) {
		srv, pubB64, _ := signedTestReleaseServer(t, "0.9.0", newPayload, false, false, true, nil)
		targetBin := filepath.Join(t.TempDir(), "verdor")
		if err := os.WriteFile(targetBin, []byte("old-binary"), 0o755); err != nil {
			t.Fatalf("write old binary: %v", err)
		}

		node := NewNodeServer(NodeServerConfig{
			DaemonVersion: "0.2.0",
			InstallInfo: InstallInfo{
				InstallKind: corev1.DaemonInstallKind_DAEMON_INSTALL_KIND_STANDALONE,
				Updatable:   true,
			},
			ActiveTurnCounter:  func() uint32 { return 1 },
			RunningTaskCounter: func() uint32 { return 2 },
			UpdateOps: DaemonUpdateOps{
				BaseURL:         srv.URL,
				PublicKeyBase64: pubB64,
				TargetBinary:    targetBin,
			},
		})

		// 未加 force_when_busy -> BLOCKED_BUSY。
		st1 := &mockUpdateDaemonStream{ctx: contracts.WithRequestOrigin(context.Background(), contracts.OriginLocalUDS)}
		if err := node.UpdateDaemon(&corev1.UpdateDaemonRequest{ForceWhenBusy: false, Restart: false}, st1); err != nil {
			t.Fatalf("UpdateDaemon busy: %v", err)
		}
		frames1 := st1.snapshot()
		if len(frames1) != 1 || frames1[0].GetStage() != corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_BLOCKED_BUSY ||
			frames1[0].GetErrorCode() != UpdateErrBusyActiveTurns ||
			frames1[0].GetActiveTurnCount() != 1 || frames1[0].GetRunningTaskCount() != 2 {
			t.Fatalf("expected BLOCKED_BUSY with counts 1/2, got %+v", frames1)
		}

		// force_when_busy=true -> 正常完成替换（restart=false）。
		st2 := &mockUpdateDaemonStream{ctx: contracts.WithRequestOrigin(context.Background(), contracts.OriginLocalUDS)}
		if err := node.UpdateDaemon(&corev1.UpdateDaemonRequest{ForceWhenBusy: true, Restart: false}, st2); err != nil {
			t.Fatalf("UpdateDaemon force: %v", err)
		}
		frames2 := st2.snapshot()
		last := frames2[len(frames2)-1]
		if last.GetStage() != corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_STAGING || last.GetRestartScheduled() {
			t.Fatalf("expected final STAGING with restart_scheduled=false, got %+v", last)
		}
		gotBytes, err := os.ReadFile(targetBin)
		if err != nil || string(gotBytes) != string(newPayload) {
			t.Fatalf("expected target binary replaced, got %q err=%v", string(gotBytes), err)
		}
	})

	t.Run("IntegrityFailedDoesNotModifyBinary", func(t *testing.T) {
		srv, pubB64, _ := signedTestReleaseServer(t, "0.9.0", newPayload, false, true, true, nil)
		targetBin := filepath.Join(t.TempDir(), "verdor")
		if err := os.WriteFile(targetBin, []byte("untouched-old"), 0o755); err != nil {
			t.Fatalf("write old binary: %v", err)
		}
		node := NewNodeServer(NodeServerConfig{
			DaemonVersion: "0.2.0",
			InstallInfo: InstallInfo{
				InstallKind: corev1.DaemonInstallKind_DAEMON_INSTALL_KIND_STANDALONE,
				Updatable:   true,
			},
			UpdateOps: DaemonUpdateOps{
				BaseURL:         srv.URL,
				PublicKeyBase64: pubB64,
				TargetBinary:    targetBin,
			},
		})
		st := &mockUpdateDaemonStream{ctx: context.Background()}
		if err := node.UpdateDaemon(&corev1.UpdateDaemonRequest{Restart: true}, st); err != nil {
			t.Fatalf("UpdateDaemon tampered: %v", err)
		}
		frames := st.snapshot()
		last := frames[len(frames)-1]
		if last.GetStage() != corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_FAILED ||
			last.GetErrorCode() != UpdateErrIntegrityFailed {
			t.Fatalf("expected INTEGRITY_FAILED, got %+v", last)
		}
		gotBytes, _ := os.ReadFile(targetBin)
		if string(gotBytes) != "untouched-old" {
			t.Fatalf("binary must remain untouched after failed verification, got %q", string(gotBytes))
		}
	})

	t.Run("ConcurrentUpdateRejectedWithUpdateInProgress", func(t *testing.T) {
		gate := make(chan struct{})
		srv, pubB64, _ := signedTestReleaseServer(t, "0.9.0", newPayload, false, false, true, gate)
		targetBin := filepath.Join(t.TempDir(), "verdor")
		_ = os.WriteFile(targetBin, []byte("old"), 0o755)

		node := NewNodeServer(NodeServerConfig{
			DaemonVersion: "0.2.0",
			InstallInfo: InstallInfo{
				InstallKind: corev1.DaemonInstallKind_DAEMON_INSTALL_KIND_STANDALONE,
				Updatable:   true,
			},
			UpdateOps: DaemonUpdateOps{
				BaseURL:         srv.URL,
				PublicKeyBase64: pubB64,
				TargetBinary:    targetBin,
			},
		})

		firstDone := make(chan error, 1)
		st1 := &mockUpdateDaemonStream{ctx: context.Background()}
		go func() {
			firstDone <- node.UpdateDaemon(&corev1.UpdateDaemonRequest{Restart: false}, st1)
		}()

		// 等待第一个调用进入下载持锁状态。
		deadline := time.Now().Add(3 * time.Second)
		for !node.updating.Load() {
			if time.Now().After(deadline) {
				close(gate)
				t.Fatal("timed out waiting for first update to start")
			}
			time.Sleep(10 * time.Millisecond)
		}

		// 并发第二个调用应立即收到 UPDATE_IN_PROGRESS。
		st2 := &mockUpdateDaemonStream{ctx: context.Background()}
		if err := node.UpdateDaemon(&corev1.UpdateDaemonRequest{Restart: false}, st2); err != nil {
			close(gate)
			t.Fatalf("second UpdateDaemon err: %v", err)
		}
		frames2 := st2.snapshot()
		if len(frames2) != 1 || frames2[0].GetStage() != corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_FAILED ||
			frames2[0].GetErrorCode() != UpdateErrInProgress {
			close(gate)
			t.Fatalf("expected UPDATE_IN_PROGRESS, got %+v", frames2)
		}

		close(gate)
		if err := <-firstDone; err != nil {
			t.Fatalf("first UpdateDaemon failed: %v", err)
		}
	})

	t.Run("FullSuccessFlowBroadcastsNoticesAndSchedulesRestart", func(t *testing.T) {
		srv, pubB64, _ := signedTestReleaseServer(t, "0.9.1", newPayload, false, false, true, nil)
		targetBin := filepath.Join(t.TempDir(), "verdor")
		if err := os.WriteFile(targetBin, []byte("old-binary"), 0o755); err != nil {
			t.Fatalf("write old binary: %v", err)
		}

		bus := NewNoticeBus("epoch_live", 5*time.Second)
		defer bus.Close()
		watchCtx, watchCancel := context.WithCancel(context.Background())
		defer watchCancel()
		nStream := &mockNoticeStream{
			ctx:    watchCtx,
			frames: make(chan *corev1.NoticeFrame, 16),
		}
		go func() {
			_ = bus.WatchNotices(&corev1.WatchNoticesRequest{}, nStream)
		}()
		// 消费首帧心跳，确保订阅已就绪。
		select {
		case <-nStream.frames:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for initial notice heartbeat")
		}

		restartedCh := make(chan struct{}, 1)
		node := NewNodeServer(NodeServerConfig{
			Config: &stubNodeConfigManager{
				settings: &contracts.SettingsConfig{
					Update: &contracts.DaemonUpdateConfig{
						Channel:           "stable",
						AllowRemoteUpdate: true,
					},
				},
			},
			NoticeBus:     bus,
			DaemonEpoch:   "epoch_live",
			DaemonVersion: "0.2.0",
			InstallInfo: InstallInfo{
				InstallKind: corev1.DaemonInstallKind_DAEMON_INSTALL_KIND_STANDALONE,
				Updatable:   true,
			},
			RestartFunc: func(context.Context) error {
				select {
				case restartedCh <- struct{}{}:
				default:
				}
				return nil
			},
			UpdateOps: DaemonUpdateOps{
				BaseURL:         srv.URL,
				PublicKeyBase64: pubB64,
				TargetBinary:    targetBin,
				RestartDelay:    30 * time.Millisecond,
			},
		})

		callCtx := contracts.WithRequestOrigin(
			metadata.NewIncomingContext(context.Background(), metadata.Pairs(contracts.MetadataClientID, "cli-test-client")),
			contracts.OriginHubRelay,
		)
		st := &mockUpdateDaemonStream{ctx: callCtx}
		if err := node.UpdateDaemon(&corev1.UpdateDaemonRequest{Restart: true}, st); err != nil {
			t.Fatalf("UpdateDaemon full success: %v", err)
		}

		frames := st.snapshot()
		var stages []corev1.DaemonUpdateStage
		for _, f := range frames {
			stages = append(stages, f.GetStage())
		}
		for _, want := range []corev1.DaemonUpdateStage{
			corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_CHECKING,
			corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_DOWNLOADING,
			corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_VERIFYING,
			corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_STAGING,
			corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_RESTARTING,
		} {
			if !slices.Contains(stages, want) {
				t.Fatalf("missing stage %v in %v", want, stages)
			}
		}
		last := frames[len(frames)-1]
		if last.GetStage() != corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_RESTARTING ||
			!last.GetRestartScheduled() || last.GetTargetVersion() != "0.9.1" {
			t.Fatalf("unexpected final frame: %+v", last)
		}

		// 验证重启回调异步触发。
		select {
		case <-restartedCh:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for scheduled restart callback")
		}

		// 验证 NoticeBus 收到 DOWNLOADING 与 RESTARTING 两条 DaemonUpdateNotice。
		var gotNotices []*corev1.DaemonUpdateNotice
		deadline := time.After(2 * time.Second)
		for len(gotNotices) < 2 {
			select {
			case frame := <-nStream.frames:
				if du := frame.GetDaemonUpdate(); du != nil {
					gotNotices = append(gotNotices, du)
				}
			case <-deadline:
				t.Fatalf("expected 2 DaemonUpdateNotice frames, got %d (%+v)", len(gotNotices), gotNotices)
			}
		}
		if gotNotices[0].GetStage() != corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_DOWNLOADING ||
			gotNotices[1].GetStage() != corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_RESTARTING {
			t.Fatalf("unexpected notice stages: %+v", gotNotices)
		}
		if gotNotices[1].GetTriggeredByClientId() != "cli-test-client" ||
			gotNotices[1].GetDaemonEpoch() != "epoch_live" ||
			gotNotices[1].GetTargetVersion() != "0.9.1" {
			t.Fatalf("unexpected notice metadata: %+v", gotNotices[1])
		}
	})

	startNoticeWatcher := func(t *testing.T, epoch string) (*NoticeBus, *mockNoticeStream) {
		t.Helper()
		bus := NewNoticeBus(epoch, 5*time.Second)
		t.Cleanup(bus.Close)
		watchCtx, watchCancel := context.WithCancel(context.Background())
		t.Cleanup(watchCancel)
		nStream := &mockNoticeStream{
			ctx:    watchCtx,
			frames: make(chan *corev1.NoticeFrame, 16),
		}
		go func() {
			_ = bus.WatchNotices(&corev1.WatchNoticesRequest{}, nStream)
		}()
		select {
		case <-nStream.frames:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for initial notice heartbeat")
		}
		return bus, nStream
	}

	collectDaemonUpdateNotices := func(t *testing.T, nStream *mockNoticeStream, wantCount int) []*corev1.DaemonUpdateNotice {
		t.Helper()
		var out []*corev1.DaemonUpdateNotice
		deadline := time.After(2 * time.Second)
		for len(out) < wantCount {
			select {
			case frame := <-nStream.frames:
				if du := frame.GetDaemonUpdate(); du != nil {
					out = append(out, du)
				}
			case <-deadline:
				t.Fatalf("expected %d DaemonUpdateNotice frames, got %d (%+v)", wantCount, len(out), out)
			}
		}
		return out
	}

	t.Run("PostVerifyBusyRecheckBlocksReplacementAndBroadcastsTerminalNotice", func(t *testing.T) {
		gate := make(chan struct{})
		srv, pubB64, _ := signedTestReleaseServer(t, "0.9.2", newPayload, false, false, true, gate)
		targetBin := filepath.Join(t.TempDir(), "verdor")
		if err := os.WriteFile(targetBin, []byte("old-untouched-binary"), 0o755); err != nil {
			t.Fatalf("write old binary: %v", err)
		}

		bus, nStream := startNoticeWatcher(t, "epoch_busy_recheck")
		var activeTurns atomic.Uint32
		var runningTasks atomic.Uint32
		var restartCalled atomic.Int32

		node := NewNodeServer(NodeServerConfig{
			NoticeBus:     bus,
			DaemonEpoch:   "epoch_busy_recheck",
			DaemonVersion: "0.2.0",
			InstallInfo: InstallInfo{
				InstallKind: corev1.DaemonInstallKind_DAEMON_INSTALL_KIND_STANDALONE,
				Updatable:   true,
			},
			ActiveTurnCounter:  func() uint32 { return activeTurns.Load() },
			RunningTaskCounter: func() uint32 { return runningTasks.Load() },
			RestartFunc: func(context.Context) error {
				restartCalled.Add(1)
				return nil
			},
			UpdateOps: DaemonUpdateOps{
				BaseURL:         srv.URL,
				PublicKeyBase64: pubB64,
				TargetBinary:    targetBin,
				RestartDelay:    10 * time.Millisecond,
			},
		})

		done := make(chan error, 1)
		st := &mockUpdateDaemonStream{ctx: contracts.WithRequestOrigin(context.Background(), contracts.OriginLocalUDS)}
		go func() {
			done <- node.UpdateDaemon(&corev1.UpdateDaemonRequest{ForceWhenBusy: false, Restart: true}, st)
		}()

		// 等待观察端先收到 DOWNLOADING 通知，证明已通过初始空闲检查并进入下载。
		first := collectDaemonUpdateNotices(t, nStream, 1)
		if first[0].GetStage() != corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_DOWNLOADING {
			t.Fatalf("expected DOWNLOADING notice first, got %+v", first[0])
		}

		// 在下载完成前模拟新活跃回合与后台任务涌入，然后放行下载完成与验签。
		activeTurns.Store(2)
		runningTasks.Store(1)
		close(gate)

		if err := <-done; err != nil {
			t.Fatalf("UpdateDaemon returned error: %v", err)
		}

		frames := st.snapshot()
		last := frames[len(frames)-1]
		if last.GetStage() != corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_BLOCKED_BUSY ||
			last.GetErrorCode() != UpdateErrBusyActiveTurns ||
			last.GetActiveTurnCount() != 2 ||
			last.GetRunningTaskCount() != 1 {
			t.Fatalf("expected final BLOCKED_BUSY with counts 2/1, got %+v", last)
		}

		// 旧二进制必须毫发无损且未触发重启。
		gotBytes, err := os.ReadFile(targetBin)
		if err != nil || string(gotBytes) != "old-untouched-binary" {
			t.Fatalf("expected old binary untouched after post-verify busy block, got %q err=%v", string(gotBytes), err)
		}
		if restartCalled.Load() != 0 {
			t.Fatalf("expected restart callback not called, got %d", restartCalled.Load())
		}

		// 观察端必须收到 BLOCKED_BUSY 终态通知，避免永久卡在 DOWNLOADING。
		second := collectDaemonUpdateNotices(t, nStream, 1)
		if second[0].GetStage() != corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_BLOCKED_BUSY {
			t.Fatalf("expected terminal BLOCKED_BUSY notice, got %+v", second[0])
		}
	})

	t.Run("TerminalNoticesBroadcastOnVerifyFailNoRestartAndCancel", func(t *testing.T) {
		// 1. 验签失败 -> 观察端收到 DOWNLOADING -> FAILED。
		srvBad, pubB64Bad, _ := signedTestReleaseServer(t, "0.9.3", newPayload, false, true, true, nil)
		busFail, nStreamFail := startNoticeWatcher(t, "epoch_fail")
		nodeFail := NewNodeServer(NodeServerConfig{
			NoticeBus:     busFail,
			DaemonEpoch:   "epoch_fail",
			DaemonVersion: "0.2.0",
			InstallInfo: InstallInfo{
				InstallKind: corev1.DaemonInstallKind_DAEMON_INSTALL_KIND_STANDALONE,
				Updatable:   true,
			},
			UpdateOps: DaemonUpdateOps{
				BaseURL:         srvBad.URL,
				PublicKeyBase64: pubB64Bad,
				TargetBinary:    filepath.Join(t.TempDir(), "verdor"),
			},
		})
		stFail := &mockUpdateDaemonStream{ctx: context.Background()}
		if err := nodeFail.UpdateDaemon(&corev1.UpdateDaemonRequest{Restart: true}, stFail); err != nil {
			t.Fatalf("UpdateDaemon verify fail: %v", err)
		}
		failNotices := collectDaemonUpdateNotices(t, nStreamFail, 2)
		if failNotices[0].GetStage() != corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_DOWNLOADING ||
			failNotices[1].GetStage() != corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_FAILED {
			t.Fatalf("expected DOWNLOADING -> FAILED notices on verify error, got %+v", failNotices)
		}

		// 2. restart=false 替换完成 -> 观察端收到 DOWNLOADING -> STAGING。
		srvOK, pubB64OK, _ := signedTestReleaseServer(t, "0.9.4", newPayload, false, false, true, nil)
		busStage, nStreamStage := startNoticeWatcher(t, "epoch_stage")
		targetBin := filepath.Join(t.TempDir(), "verdor")
		if err := os.WriteFile(targetBin, []byte("old"), 0o755); err != nil {
			t.Fatalf("write old binary: %v", err)
		}
		nodeStage := NewNodeServer(NodeServerConfig{
			NoticeBus:     busStage,
			DaemonEpoch:   "epoch_stage",
			DaemonVersion: "0.2.0",
			InstallInfo: InstallInfo{
				InstallKind: corev1.DaemonInstallKind_DAEMON_INSTALL_KIND_STANDALONE,
				Updatable:   true,
			},
			UpdateOps: DaemonUpdateOps{
				BaseURL:         srvOK.URL,
				PublicKeyBase64: pubB64OK,
				TargetBinary:    targetBin,
			},
		})
		stStage := &mockUpdateDaemonStream{ctx: context.Background()}
		if err := nodeStage.UpdateDaemon(&corev1.UpdateDaemonRequest{Restart: false}, stStage); err != nil {
			t.Fatalf("UpdateDaemon restart=false: %v", err)
		}
		stageNotices := collectDaemonUpdateNotices(t, nStreamStage, 2)
		if stageNotices[0].GetStage() != corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_DOWNLOADING ||
			stageNotices[1].GetStage() != corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_STAGING {
			t.Fatalf("expected DOWNLOADING -> STAGING notices when restart=false, got %+v", stageNotices)
		}

		// 3. 下载中途 context 取消 -> 观察端收到 DOWNLOADING -> FAILED。
		cancelGate := make(chan struct{})
		srvSlow, pubB64Slow, _ := signedTestReleaseServer(t, "0.9.5", newPayload, false, false, true, cancelGate)
		t.Cleanup(func() { close(cancelGate) })
		busCancel, nStreamCancel := startNoticeWatcher(t, "epoch_cancel")
		nodeCancel := NewNodeServer(NodeServerConfig{
			NoticeBus:     busCancel,
			DaemonEpoch:   "epoch_cancel",
			DaemonVersion: "0.2.0",
			InstallInfo: InstallInfo{
				InstallKind: corev1.DaemonInstallKind_DAEMON_INSTALL_KIND_STANDALONE,
				Updatable:   true,
			},
			UpdateOps: DaemonUpdateOps{
				BaseURL:         srvSlow.URL,
				PublicKeyBase64: pubB64Slow,
				TargetBinary:    filepath.Join(t.TempDir(), "verdor"),
			},
		})
		callCtx, callCancel := context.WithCancel(context.Background())
		stCancel := &mockUpdateDaemonStream{ctx: callCtx}
		doneCancel := make(chan error, 1)
		go func() {
			doneCancel <- nodeCancel.UpdateDaemon(&corev1.UpdateDaemonRequest{Restart: true}, stCancel)
		}()
		firstCancel := collectDaemonUpdateNotices(t, nStreamCancel, 1)
		if firstCancel[0].GetStage() != corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_DOWNLOADING {
			t.Fatalf("expected DOWNLOADING notice before cancel, got %+v", firstCancel[0])
		}
		callCancel()
		<-doneCancel
		secondCancel := collectDaemonUpdateNotices(t, nStreamCancel, 1)
		if secondCancel[0].GetStage() != corev1.DaemonUpdateStage_DAEMON_UPDATE_STAGE_FAILED {
			t.Fatalf("expected terminal FAILED notice after cancel, got %+v", secondCancel[0])
		}
	})
}
