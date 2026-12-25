package app

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/daemon"
	"github.com/VerdorAI/VerdorDaemon/internal/rpcerr"
	"github.com/VerdorAI/VerdorDaemon/internal/transport"
	"github.com/coder/websocket"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func newShortSocketConfigManager(t *testing.T) *config.Manager {
	t.Helper()
	cfgMgr, err := config.NewManager(config.WithHomeDir(t.TempDir()))
	if err != nil {
		t.Fatalf("config.NewManager: %v", err)
	}
	sockDir, err := os.MkdirTemp("", "vdir-")
	if err != nil {
		t.Fatalf("MkdirTemp sockDir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	sockPath := filepath.Join(sockDir, "d.sock")
	if _, err := cfgMgr.UpdateSettings(context.Background(), contracts.SettingsPatch{
		SocketPath: &sockPath,
	}); err != nil {
		t.Fatalf("UpdateSettings SocketPath: %v", err)
	}
	return cfgMgr
}

func startTestRuntime(t *testing.T, cfgMgr *config.Manager) (*Runtime, func()) {
	t.Helper()
	rt, err := NewRuntime(RuntimeDeps{
		Config:                   cfgMgr,
		Harnesses:                &stubHarnessProvider{},
		DaemonVersion:            "0.2.0-direct-test",
		DisableModelCatalogFetch: true,
	})
	if err != nil {
		t.Fatalf("NewRuntime: %v", err)
	}
	rtCtx, rtCancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- rt.Run(rtCtx) }()

	select {
	case <-rt.Ready():
	case <-time.After(5 * time.Second):
		t.Fatal("Runtime did not become ready in time")
	}
	cleanup := func() {
		rtCancel()
		_ = rt.Shutdown()
		if runErr := <-errCh; runErr != nil {
			t.Errorf("Runtime.Run returned error: %v", runErr)
		}
	}
	return rt, cleanup
}

func TestDirectTLSBindFailureDoesNotBlockUDSAndPureLocalStaysClosed(t *testing.T) {
	t.Parallel()

	// 1. 纯本机（无 Hub 且 direct.enabled=false）绝不开启 TCP 监听。
	localCfg := newShortSocketConfigManager(t)
	localRT, stopLocal := startTestRuntime(t, localCfg)
	defer stopLocal()

	if addr := localRT.DirectAddr(); addr != "" {
		t.Fatalf("pure-local daemon with no Hub and direct.enabled=false must NOT open TCP listener, got %q", addr)
	}
	epLocal, err := ReadEndpoint(localCfg.Paths().EndpointFile)
	if err != nil || epLocal.Address != localRT.SocketPath() {
		t.Fatalf("expected valid endpoint.json for pure-local daemon: ep=%+v err=%v", epLocal, err)
	}

	// 2. DirectTLS 监听端口已被占用导致绑定失败时，绝不阻塞本机 UDS 与 endpoint.json 发布。
	occupiedLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("occupy port: %v", err)
	}
	defer func() { _ = occupiedLn.Close() }()

	failCfg := newShortSocketConfigManager(t)
	directOn := true
	busyAddr := occupiedLn.Addr().String()
	if _, err := failCfg.UpdateSettings(context.Background(), contracts.SettingsPatch{
		DirectEnabled:    &directOn,
		DirectListenAddr: &busyAddr,
	}); err != nil {
		t.Fatalf("UpdateSettings busy DirectListenAddr: %v", err)
	}

	failRT, stopFail := startTestRuntime(t, failCfg)
	defer stopFail()

	if failRT.DirectAddr() != "" {
		t.Fatalf("expected DirectAddr empty when port bind fails, got %q", failRT.DirectAddr())
	}
	epFail, err := ReadEndpoint(failCfg.Paths().EndpointFile)
	if err != nil || epFail.DaemonEpoch != failRT.DaemonEpoch() {
		t.Fatalf("expected endpoint.json published despite DirectTLS bind failure: ep=%+v err=%v", epFail, err)
	}
	hs := dialHandshake(t, failRT.SocketPath())
	if hs.GetDaemonEpoch() != failRT.DaemonEpoch() {
		t.Fatalf("UDS Handshake failed after DirectTLS bind failure: %+v", hs)
	}
}

func TestZeroConfigDirectPairLinkVpairInterceptorCASAndSelfRenewal(t *testing.T) {
	t.Parallel()

	cfgMgr := newShortSocketConfigManager(t)
	rt, stopRT := startTestRuntime(t, cfgMgr)
	defer stopRT()

	// 零配新机确认无任何静态 bearer_token 且初始未开直连监听。
	if rt.DirectAddr() != "" {
		t.Fatalf("expected no initial DirectTLS listener on fresh local daemon, got %q", rt.DirectAddr())
	}

	udsConn, err := grpc.NewClient("unix://"+rt.SocketPath(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial UDS: %v", err)
	}
	defer func() { _ = udsConn.Close() }()
	udsNode := corev1.NewNodeServiceClient(udsConn)

	// 1. 经 UDS 调用 CreateDirectPairLink 自动热拉起 DirectTLS 并持久化高位端口。
	pairResp, err := udsNode.CreateDirectPairLink(context.Background(), &corev1.CreateDirectPairLinkRequest{TtlSec: 300})
	if err != nil {
		t.Fatalf("CreateDirectPairLink: %v", err)
	}
	if rt.DirectAddr() == "" {
		t.Fatal("expected CreateDirectPairLink to auto-start DirectTLS listener")
	}
	stateRec, err := config.ReadDirectState(cfgMgr.Paths().DirectStateFile)
	if err != nil || stateRec.AutoListenPort <= 0 {
		t.Fatalf("expected persisted auto_listen_port in direct_state.json, got %+v err=%v", stateRec, err)
	}

	parsedURI, err := url.Parse(pairResp.GetPairUri())
	if err != nil || parsedURI.Scheme != "verdor" || parsedURI.Host != "direct" || parsedURI.Path != "/pair" {
		t.Fatalf("unexpected pair_uri: %q (err=%v)", pairResp.GetPairUri(), err)
	}
	pairCode := parsedURI.Fragment
	if !strings.HasPrefix(pairCode, contracts.DirectPairCodePrefix) || parsedURI.Query().Get("fp") != pairResp.GetCertSha256() {
		t.Fatalf("unexpected pair_uri query/fragment: %q", pairResp.GetPairUri())
	}

	// 2. 通过 DirectTLS（指纹钉扎）携带 Bearer vpair_ 测试拦截器白名单与 CAS 单次核销。
	_, port, _ := net.SplitHostPort(rt.DirectAddr())
	tlsConn, err := grpc.NewClient(
		net.JoinHostPort("127.0.0.1", port),
		grpc.WithTransportCredentials(credentials.NewTLS(transport.ClientTLSConfigWithPin(pairResp.GetCertSha256()))),
	)
	if err != nil {
		t.Fatalf("dial DirectTLS: %v", err)
	}
	defer func() { _ = tlsConn.Close() }()
	tlsNode := corev1.NewNodeServiceClient(tlsConn)
	tlsNotice := corev1.NewNoticeServiceClient(tlsConn)

	pairCtx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs(
		contracts.MetadataAuthorization, "Bearer "+pairCode,
	))

	// 2a. Bearer vpair_ 调用非 IssueDirectCredential 的 Unary RPC 必须被拒返 Unauthenticated。
	if _, err := tlsNode.Handshake(pairCtx, &corev1.HandshakeRequest{}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected Unauthenticated for vpair_ on Handshake, got %v", err)
	}
	// 2b. Bearer vpair_ 调用任何 Stream RPC 必须被拒返 Unauthenticated。
	stream, sErr := tlsNotice.WatchNotices(pairCtx, &corev1.WatchNoticesRequest{})
	if sErr == nil {
		_, sErr = stream.Recv()
	}
	if status.Code(sErr) != codes.Unauthenticated {
		t.Fatalf("expected Unauthenticated for vpair_ on WatchNotices stream, got %v", sErr)
	}

	// 2c. Bearer vpair_ 调用 IssueDirectCredential 成功换发 vdir_ 与权威 SPKI DER。
	issued, err := tlsNode.IssueDirectCredential(pairCtx, &corev1.IssueDirectCredentialRequest{
		ClientId:   "desk-offline-1",
		DeviceName: "MacBook Offline",
		ClientKind: "desktop",
	})
	if err != nil {
		t.Fatalf("IssueDirectCredential via vpair_ failed: %v", err)
	}
	if !strings.HasPrefix(issued.GetBearerToken(), contracts.DirectClientTokenPrefix) || len(issued.GetCertSpkiDer()) == 0 {
		t.Fatalf("unexpected issued direct credential: %+v", issued)
	}

	// 2d. 重放同一 Bearer vpair_ 必须因 CAS 单次消费返回 Unauthenticated + ReasonDirectPairCodeInvalid。
	if _, err := tlsNode.IssueDirectCredential(pairCtx, &corev1.IssueDirectCredentialRequest{
		ClientId: "desk-offline-replay",
	}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected Unauthenticated replaying vpair_, got %v", err)
	} else if reason, _ := rpcerr.ExtractErrorReason(err); reason != contracts.ReasonDirectPairCodeInvalid {
		t.Fatalf("expected ReasonDirectPairCodeInvalid on replay, got %q", reason)
	}

	// 3. 使用换发的 vdir_ 测试 OriginDirectTLS 作用域隔离与防跨槽续期越权。
	vdirCtx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs(
		contracts.MetadataAuthorization, "Bearer "+issued.GetBearerToken(),
	))
	if _, err := tlsNode.Handshake(vdirCtx, &corev1.HandshakeRequest{}); err != nil {
		t.Fatalf("Handshake with vdir_ failed: %v", err)
	}
	// 先经 UDS 签发第二个客户端槽位，用于验证跨槽隔离。
	otherIssued, err := udsNode.IssueDirectCredential(context.Background(), &corev1.IssueDirectCredentialRequest{
		ClientId:   "desk-other-2",
		DeviceName: "Other Desk",
		ClientKind: "desktop",
	})
	if err != nil {
		t.Fatalf("UDS IssueDirectCredential other: %v", err)
	}

	// ListDirectCredentials over DirectTLS 仅能看到自己单条记录。
	selfList, err := tlsNode.ListDirectCredentials(vdirCtx, &corev1.ListDirectCredentialsRequest{})
	if err != nil || len(selfList.GetCredentials()) != 1 || selfList.GetCredentials()[0].GetCredentialId() != issued.GetCredentialId() {
		t.Fatalf("expected DirectTLS ListDirectCredentials to return only self, got %+v err=%v", selfList, err)
	}

	// 跨槽 renew_credential_id 或留空 renew_credential_id 必须返回 PermissionDenied + ReasonDirectCredentialOriginForbidden。
	for _, badReq := range []*corev1.IssueDirectCredentialRequest{
		{ClientId: "desk-offline-1", RenewCredentialId: otherIssued.GetCredentialId()},
		{ClientId: "desk-offline-1", RenewCredentialId: ""},
		{ClientId: "desk-other-2", RenewCredentialId: issued.GetCredentialId()},
	} {
		_, rErr := tlsNode.IssueDirectCredential(vdirCtx, badReq)
		if status.Code(rErr) != codes.PermissionDenied {
			t.Fatalf("expected PermissionDenied for cross-slot/empty renew %+v, got %v", badReq, rErr)
		}
		if reason, _ := rpcerr.ExtractErrorReason(rErr); reason != contracts.ReasonDirectCredentialOriginForbidden {
			t.Fatalf("expected ReasonDirectCredentialOriginForbidden, got %q", reason)
		}
	}

	// 匹配自身 credential_id 与 client_id 的续期必须成功、轮换新令牌并使旧令牌立即失效。
	renewed, err := tlsNode.IssueDirectCredential(vdirCtx, &corev1.IssueDirectCredentialRequest{
		ClientId:          "desk-offline-1",
		RenewCredentialId: issued.GetCredentialId(),
	})
	if err != nil || renewed.GetCredentialId() != issued.GetCredentialId() || renewed.GetBearerToken() == issued.GetBearerToken() {
		t.Fatalf("self-renewal failed: renewed=%+v err=%v", renewed, err)
	}
	if _, err := tlsNode.Handshake(vdirCtx, &corev1.HandshakeRequest{}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected rotated old vdir_ token to fail with Unauthenticated, got %v", err)
	}
	renewedCtx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs(
		contracts.MetadataAuthorization, "Bearer "+renewed.GetBearerToken(),
	))

	// OriginDirectTLS 调用 RevokeDirectCredential / CreateDirectPairLink 必须被拒。
	if _, err := tlsNode.RevokeDirectCredential(renewedCtx, &corev1.RevokeDirectCredentialRequest{CredentialId: otherIssued.GetCredentialId()}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied revoking over DirectTLS, got %v", err)
	}
	if _, err := tlsNode.CreateDirectPairLink(renewedCtx, &corev1.CreateDirectPairLinkRequest{}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied CreateDirectPairLink over DirectTLS, got %v", err)
	}

	// 4. 经 ConnectHTTP1Handler（OriginHubRelay）调用 ListDirectCredentials 与 RevokeDirectCredential 必须成功。
	connectHandler := transport.NewConnectHTTP1Handler(transport.Services{
		Node: daemon.NewNodeServer(daemon.NodeServerConfig{
			Config: cfgMgr, DaemonID: rt.daemonID, DaemonEpoch: rt.DaemonEpoch(), DirectController: rt.directCtrl,
		}),
	})
	recList := httptest.NewRecorder()
	reqList := httptest.NewRequest(http.MethodPost, "/verdor.core.v1.NodeService/ListDirectCredentials", bytes.NewReader([]byte(`{}`)))
	reqList.Header.Set("Content-Type", "application/json")
	connectHandler.ServeHTTP(recList, reqList)
	var listJSON struct{ Credentials []struct{ CredentialID string `json:"credentialId"` } `json:"credentials"` }
	if recList.Code != http.StatusOK || json.Unmarshal(recList.Body.Bytes(), &listJSON) != nil || len(listJSON.Credentials) != 2 {
		t.Fatalf("ConnectHTTP1 ListDirectCredentials failed: code=%d body=%s", recList.Code, recList.Body.String())
	}
	revokeBody, _ := json.Marshal(map[string]string{"credentialId": otherIssued.GetCredentialId()})
	recRevoke := httptest.NewRecorder()
	reqRevoke := httptest.NewRequest(http.MethodPost, "/verdor.core.v1.NodeService/RevokeDirectCredential", bytes.NewReader(revokeBody))
	reqRevoke.Header.Set("Content-Type", "application/json")
	connectHandler.ServeHTTP(recRevoke, reqRevoke)
	if recRevoke.Code != http.StatusOK || !strings.Contains(recRevoke.Body.String(), `"revoked":true`) {
		t.Fatalf("ConnectHTTP1 RevokeDirectCredential failed: code=%d body=%s", recRevoke.Code, recRevoke.Body.String())
	}
}

func TestDirectTLSControllerHubRegisterMetadataAndUnbindRevokesHubTokens(t *testing.T) {
	t.Parallel()
	regCh := make(chan map[string]any, 2)
	mockHub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != transport.HubDaemonControlWSPath {
			http.NotFound(w, r)
			return
		}
		ws, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = ws.CloseNow() }()
		_, raw, err := ws.Read(r.Context())
		if err != nil {
			return
		}
		var doc map[string]any
		if json.Unmarshal(raw, &doc) == nil {
			select {
			case regCh <- doc:
			default:
			}
		}
		ack, _ := json.Marshal(map[string]any{"type": "register_ack", "conn_gen": 1, "heartbeat_interval_sec": 30})
		_ = ws.Write(r.Context(), websocket.MessageText, ack)
		for {
			if _, _, err := ws.Read(r.Context()); err != nil {
				return
			}
		}
	}))
	defer mockHub.Close()

	cfgMgr := newShortSocketConfigManager(t)
	if err := cfgMgr.ConfigureHubRelay(context.Background(), mockHub.URL, "vhub_direct_meta_token_001", false); err != nil {
		t.Fatalf("ConfigureHubRelay: %v", err)
	}
	if _, err := cfgMgr.UpdateSettings(context.Background(), contracts.SettingsPatch{
		DirectAdvertiseAddrs: &[]string{"192.168.50.10:54321"},
	}); err != nil {
		t.Fatalf("UpdateSettings DirectAdvertiseAddrs: %v", err)
	}
	rt, stopRT := startTestRuntime(t, cfgMgr)
	defer stopRT()
	if rt.DirectAddr() == "" {
		t.Fatal("expected DirectTLS auto-started when Hub relay is configured")
	}
	select {
	case reg := <-regCh:
		sigB64, _ := reg["direct_meta_sig"].(string)
		sigBytes, err := base64.StdEncoding.DecodeString(sigB64)
		certFP, _ := reg["direct_cert_sha256"].(string)
		if reg["type"] != "register_control" || err != nil || len(sigBytes) == 0 || len(certFP) != 64 {
			t.Fatalf("unexpected register_control direct metadata: %+v err=%v", reg, err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for Hub register_control with direct metadata")
	}

	_, _ = cfgMgr.UpsertDirectClientToken(context.Background(), contracts.DirectClientTokenRecord{
		ClientID: "hub-client", TokenPrefix: "vdir_hub00000", TokenHashSHA256: strings.Repeat("1", 64), OriginKind: contracts.DirectTokenOriginHubRelay,
	})
	_, _ = cfgMgr.UpsertDirectClientToken(context.Background(), contracts.DirectClientTokenRecord{
		ClientID: "pair-client", TokenPrefix: "vdir_pair0000", TokenHashSHA256: strings.Repeat("2", 64), OriginKind: contracts.DirectTokenOriginDirectPair,
	})
	udsConn, err := grpc.NewClient("unix://"+rt.SocketPath(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial UDS: %v", err)
	}
	defer func() { _ = udsConn.Close() }()
	if _, err := corev1.NewConfigServiceClient(udsConn).SetHubRelayConfig(context.Background(), &corev1.SetHubRelayConfigRequest{Clear: true}); err != nil {
		t.Fatalf("SetHubRelayConfig clear: %v", err)
	}
	if rt.DirectAddr() != "" {
		t.Fatalf("expected DirectTLS hot-stopped after clearing all Hubs, got %q", rt.DirectAddr())
	}
	remaining, err := cfgMgr.ListDirectClientTokens(context.Background())
	if err != nil || len(remaining) != 1 || remaining[0].ClientID != "pair-client" {
		t.Fatalf("expected only direct_pair credential preserved after Hub unbind, got %+v err=%v", remaining, err)
	}
}
