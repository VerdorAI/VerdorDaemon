package transport

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/daemon"
	"github.com/bamboo-services/bamboo-base-go/application/v2"
	"github.com/bamboo-services/bamboo-base-go/foundation/v2/apperr"
	"github.com/coder/websocket"
	"github.com/hashicorp/yamux"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// ==============================
// 测试桩服务实现
// ==============================

type bridgeTestNodeServer struct {
	corev1.UnimplementedNodeServiceServer
	handshakeFn func(ctx context.Context, req *corev1.HandshakeRequest) (*corev1.HandshakeResponse, error)
}

func (s *bridgeTestNodeServer) Handshake(ctx context.Context, req *corev1.HandshakeRequest) (*corev1.HandshakeResponse, error) {
	if s.handshakeFn != nil {
		return s.handshakeFn(ctx, req)
	}
	return &corev1.HandshakeResponse{
		ProtocolVersion: contracts.ProtocolVersion,
		DaemonId:        "daemon-bridge-1",
		DaemonEpoch:     "epoch-bridge-1",
		Hostname:        "bridge-host",
		DaemonVersion:   "0.2.0-bridge",
		Capabilities:    []string{"hub_relay", "connect_http1"},
	}, nil
}

type bridgeTestWorkspaceServer struct {
	corev1.UnimplementedWorkspaceServiceServer
	readFileFn func(ctx context.Context, req *corev1.ReadWorkspaceFileRequest) (*corev1.ReadWorkspaceFileResponse, error)
}

func (s *bridgeTestWorkspaceServer) ReadWorkspaceFile(ctx context.Context, req *corev1.ReadWorkspaceFileRequest) (*corev1.ReadWorkspaceFileResponse, error) {
	if s.readFileFn != nil {
		return s.readFileFn(ctx, req)
	}
	return &corev1.ReadWorkspaceFileResponse{
		TextContent:  "hello-connect",
		BinaryData:   []byte{0xde, 0xad, 0xbe, 0xef},
		IsBinary:     true,
		DetectedMime: "application/octet-stream",
		TotalBytes:   4,
		Sha256:       "deadbeef",
	}, nil
}

type bridgeTestNoticeServer struct {
	corev1.UnimplementedNoticeServiceServer
	watchFn func(req *corev1.WatchNoticesRequest, stream grpc.ServerStreamingServer[corev1.NoticeFrame]) error
}

func (s *bridgeTestNoticeServer) WatchNotices(req *corev1.WatchNoticesRequest, stream grpc.ServerStreamingServer[corev1.NoticeFrame]) error {
	if s.watchFn != nil {
		return s.watchFn(req, stream)
	}
	for i := uint64(1); i <= 2; i++ {
		if err := stream.Send(&corev1.NoticeFrame{
			NoticeId:        req.GetAfterNoticeId() + i,
			TimestampUnixMs: 1700000000000 + int64(i),
			Payload: &corev1.NoticeFrame_Heartbeat{
				Heartbeat: &corev1.NoticeHeartbeat{DaemonEpoch: "epoch-notice"},
			},
		}); err != nil {
			return err
		}
	}
	return nil
}

type bridgeTestSessionServer struct {
	corev1.UnimplementedSessionServiceServer
	watchFn     func(req *corev1.WatchSessionRequest, stream grpc.ServerStreamingServer[corev1.SessionServerFrame]) error
	bootstrapFn func(req *corev1.CreateSessionRequest, stream grpc.ServerStreamingServer[corev1.CreateSessionStreamFrame]) error
}

func (s *bridgeTestSessionServer) WatchSession(req *corev1.WatchSessionRequest, stream grpc.ServerStreamingServer[corev1.SessionServerFrame]) error {
	if s.watchFn != nil {
		return s.watchFn(req, stream)
	}
	return stream.Send(&corev1.SessionServerFrame{
		SessionId:       req.GetSessionId(),
		Seq:             req.GetAfterSeq() + 1,
		TimestampUnixMs: 1700000000100,
		TurnId:          "turn-1",
		Event: &corev1.SessionServerFrame_TextDelta{
			TextDelta: &corev1.TextDeltaEvent{ItemId: "item-1", Delta: "hello stream"},
		},
	})
}

func (s *bridgeTestSessionServer) CreateSessionStream(req *corev1.CreateSessionRequest, stream grpc.ServerStreamingServer[corev1.CreateSessionStreamFrame]) error {
	if s.bootstrapFn != nil {
		return s.bootstrapFn(req, stream)
	}
	return stream.Send(&corev1.CreateSessionStreamFrame{
		Event: &corev1.CreateSessionStreamFrame_Ready{
			Ready: &corev1.BootstrapReadyEvent{},
		},
	})
}

type bridgeTestBackgroundServer struct {
	corev1.UnimplementedBackgroundServiceServer
	watchFn func(req *corev1.WatchBackgroundRequest, stream grpc.ServerStreamingServer[corev1.BackgroundServerFrame]) error
}

func (s *bridgeTestBackgroundServer) WatchBackground(req *corev1.WatchBackgroundRequest, stream grpc.ServerStreamingServer[corev1.BackgroundServerFrame]) error {
	if s.watchFn != nil {
		return s.watchFn(req, stream)
	}
	return stream.Send(&corev1.BackgroundServerFrame{
		TaskId:          req.GetTaskId(),
		Offset:          req.GetAfterOffset() + 5,
		TimestampUnixMs: 1700000000200,
		Event: &corev1.BackgroundServerFrame_PtyOutput{
			PtyOutput: &corev1.PtyOutputEvent{Data: []byte("hello")},
		},
	})
}

// ==============================
// 辅助编码与解码函数
// ==============================

func encodeConnectEnvelope(flags byte, payload []byte) []byte {
	out := make([]byte, connectEnvelopeHeaderLen+len(payload))
	out[0] = flags
	binary.BigEndian.PutUint32(out[1:5], uint32(len(payload)))
	copy(out[5:], payload)
	return out
}

type decodedEnvelope struct {
	flags   byte
	payload []byte
}

func readConnectEnvelope(r io.Reader) (decodedEnvelope, error) {
	var hdr [connectEnvelopeHeaderLen]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return decodedEnvelope{}, err
	}
	n := binary.BigEndian.Uint32(hdr[1:5])
	payload := make([]byte, n)
	if n > 0 {
		if _, err := io.ReadFull(r, payload); err != nil {
			return decodedEnvelope{}, err
		}
	}
	return decodedEnvelope{flags: hdr[0], payload: payload}, nil
}

func newYamuxHTTPClient(sess *yamux.Session) *http.Client {
	return &http.Client{
		Transport: &http.Transport{
			DisableKeepAlives: true,
			DialContext: func(_ context.Context, _, _ string) (net.Conn, error) {
				return sess.OpenStream()
			},
		},
	}
}

// ==============================
// 1. 全量路由覆盖与请求校验测试
// ==============================

func TestConnectHTTP1HandlerProcedureCoverageAndValidation(t *testing.T) {
	fullSvcs := Services{
		Node:       &corev1.UnimplementedNodeServiceServer{},
		Notice:     &corev1.UnimplementedNoticeServiceServer{},
		Callback:   &corev1.UnimplementedCallbackServiceServer{},
		Session:    &corev1.UnimplementedSessionServiceServer{},
		Background: &corev1.UnimplementedBackgroundServiceServer{},
		Workspace:  &corev1.UnimplementedWorkspaceServiceServer{},
		Config:     &corev1.UnimplementedConfigServiceServer{},
		Plugin:     &corev1.UnimplementedPluginServiceServer{},
		Project:    &corev1.UnimplementedProjectServiceServer{},
	}

	h := NewConnectHTTP1HandlerWithOptions(fullSvcs, ConnectHTTP1Options{
		MaxRecvMsgBytes: 64,
	})

	expectedUnaryCount := len(corev1.NodeService_ServiceDesc.Methods) +
		len(corev1.NoticeService_ServiceDesc.Methods) +
		len(corev1.CallbackService_ServiceDesc.Methods) +
		len(corev1.SessionService_ServiceDesc.Methods) +
		len(corev1.BackgroundService_ServiceDesc.Methods) +
		len(corev1.WorkspaceService_ServiceDesc.Methods) +
		len(corev1.ConfigService_ServiceDesc.Methods) +
		len(corev1.PluginService_ServiceDesc.Methods) +
		len(corev1.ProjectService_ServiceDesc.Methods)

	if got := len(h.UnaryProcedures()); got != expectedUnaryCount {
		t.Fatalf("unary procedures count = %d, want %d", got, expectedUnaryCount)
	}

	wantStreams := []string{
		"/verdor.core.v1.BackgroundService/WatchBackground",
		"/verdor.core.v1.CallbackService/SubscribeCallbacks",
		"/verdor.core.v1.NodeService/InstallHarness",
		"/verdor.core.v1.NodeService/StartHarnessAuth",
		"/verdor.core.v1.NodeService/UpdateDaemon",
		"/verdor.core.v1.NodeService/WatchRuntimeMonitor",
		"/verdor.core.v1.NoticeService/WatchNotices",
		"/verdor.core.v1.SessionService/CreateSessionStream",
		"/verdor.core.v1.SessionService/GenerateContinuationSummary",
		"/verdor.core.v1.SessionService/WatchSession",
	}
	gotStreams := h.StreamProcedures()
	if len(gotStreams) != len(wantStreams) {
		t.Fatalf("stream procedures = %v, want %v", gotStreams, wantStreams)
	}
	for i := range wantStreams {
		if gotStreams[i] != wantStreams[i] {
			t.Fatalf("stream procedure[%d] = %q, want %q", i, gotStreams[i], wantStreams[i])
		}
	}

	// 非 POST 返回 405。
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/verdor.core.v1.NodeService/Handshake", nil)
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusMethodNotAllowed || rec.Header().Get("Allow") != http.MethodPost {
		t.Fatalf("GET status=%d allow=%q, want 405 POST", rec.Code, rec.Header().Get("Allow"))
	}

	// 未知路由返回 404 + code=unimplemented。
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/verdor.core.v1.NodeService/DoesNotExist", strings.NewReader(`{}`))
	req.Header.Set("Content-Type", "application/json")
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("unknown route status=%d, want 404", rec.Code)
	}
	var errBody connectErrorBody
	if err := json.Unmarshal(rec.Body.Bytes(), &errBody); err != nil || errBody.Code != "unimplemented" {
		t.Fatalf("unknown route body=%s err=%v", rec.Body.String(), err)
	}

	// 非法 Content-Type 返回 415。
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/verdor.core.v1.NodeService/Handshake", strings.NewReader(`{}`))
	req.Header.Set("Content-Type", "application/proto")
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("bad content-type status=%d, want 415", rec.Code)
	}

	// 请求体超限返回 429 + resource_exhausted。
	rec = httptest.NewRecorder()
	oversized := `{"clientId":"` + strings.Repeat("a", 80) + `"}`
	req = httptest.NewRequest(http.MethodPost, "/verdor.core.v1.NodeService/Handshake", strings.NewReader(oversized))
	req.Header.Set("Content-Type", "application/json")
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("oversized status=%d, want 429", rec.Code)
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &errBody); err != nil || errBody.Code != "resource_exhausted" {
		t.Fatalf("oversized body=%s err=%v", rec.Body.String(), err)
	}

	// 畸形 JSON 返回 400 + invalid_argument。
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/verdor.core.v1.NodeService/Handshake", strings.NewReader(`{broken`))
	req.Header.Set("Content-Type", "application/json")
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("malformed json status=%d, want 400", rec.Code)
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &errBody); err != nil || errBody.Code != "invalid_argument" {
		t.Fatalf("malformed json body=%s err=%v", rec.Body.String(), err)
	}
}

// ==============================
// 2. Unary JSON 编解码、Metadata 透传与错误码映射测试
// ==============================

func TestConnectHTTP1HandlerUnaryJSONMetadataAndErrors(t *testing.T) {
	var capturedIdentity daemon.ClientIdentity
	var capturedReq *corev1.HandshakeRequest
	var returnErr error

	h := NewConnectHTTP1Handler(Services{
		Node: &bridgeTestNodeServer{
			handshakeFn: func(ctx context.Context, req *corev1.HandshakeRequest) (*corev1.HandshakeResponse, error) {
				capturedIdentity = daemon.ExtractClientIdentity(ctx)
				capturedReq = req
				if returnErr != nil {
					return nil, returnErr
				}
				return &corev1.HandshakeResponse{
					ProtocolVersion: 1,
					DaemonId:        "daemon-camel-check",
					DaemonEpoch:     "epoch-42",
					Hostname:        "web-host",
					DaemonVersion:   "0.3.0",
				}, nil
			},
		},
		Workspace: &bridgeTestWorkspaceServer{},
	})

	// 验证 lowerCamelCase 入参、DiscardUnknown、Metadata 透传与 lowerCamelCase 出参。
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(
		http.MethodPost,
		"/verdor.core.v1.NodeService/Handshake",
		strings.NewReader(`{"clientKind":"web","clientId":"browser-1","protocolVersion":1,"futureUnknownField":"ignored"}`),
	)
	req.Header.Set("Content-Type", "application/json; charset=utf-8")
	req.Header.Set("Connect-Protocol-Version", "1")
	req.Header.Set(contracts.MetadataClientKind, "web")
	req.Header.Set(contracts.MetadataClientID, "browser-1")
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("Handshake status=%d body=%s", rec.Code, rec.Body.String())
	}
	if capturedIdentity.Kind != "web" || capturedIdentity.ID != "browser-1" {
		t.Fatalf("unexpected extracted identity: %+v", capturedIdentity)
	}
	if capturedReq.GetClientKind() != "web" || capturedReq.GetClientId() != "browser-1" || capturedReq.GetProtocolVersion() != 1 {
		t.Fatalf("unexpected decoded HandshakeRequest: %+v", capturedReq)
	}
	var rawMap map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &rawMap); err != nil {
		t.Fatalf("unmarshal response json: %v", err)
	}
	if rawMap["daemonId"] != "daemon-camel-check" || rawMap["daemonEpoch"] != "epoch-42" {
		t.Fatalf("expected lowerCamelCase keys in response, got %v", rawMap)
	}
	if _, hasSnake := rawMap["daemon_id"]; hasSnake {
		t.Fatalf("unexpected snake_case key daemon_id in response: %v", rawMap)
	}

	// 验证 bytes (Base64) 与 uint64 (string) 编码。
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/verdor.core.v1.WorkspaceService/ReadWorkspaceFile", strings.NewReader(`{}`))
	req.Header.Set("Content-Type", "application/json")
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("ReadWorkspaceFile status=%d body=%s", rec.Code, rec.Body.String())
	}
	rawMap = nil
	if err := json.Unmarshal(rec.Body.Bytes(), &rawMap); err != nil {
		t.Fatalf("unmarshal ReadWorkspaceFile: %v", err)
	}
	if rawMap["binaryData"] != base64.StdEncoding.EncodeToString([]byte{0xde, 0xad, 0xbe, 0xef}) {
		t.Fatalf("unexpected binaryData: %v", rawMap["binaryData"])
	}
	if rawMap["totalBytes"] != "4" {
		t.Fatalf("expected uint64 string \"4\", got %#v", rawMap["totalBytes"])
	}

	// 验证 Connect v1 错误码与 HTTP 状态码映射表。
	errorCases := []struct {
		grpcErr    error
		wantStatus int
		wantCode   string
	}{
		{status.Error(codes.InvalidArgument, "bad arg"), http.StatusBadRequest, "invalid_argument"},
		{status.Error(codes.Unauthenticated, "no auth"), http.StatusUnauthorized, "unauthenticated"},
		{status.Error(codes.PermissionDenied, "denied"), http.StatusForbidden, "permission_denied"},
		{status.Error(codes.NotFound, "missing"), http.StatusNotFound, "not_found"},
		{status.Error(codes.AlreadyExists, "dup"), http.StatusConflict, "already_exists"},
		{status.Error(codes.FailedPrecondition, "dirty"), http.StatusPreconditionFailed, "failed_precondition"},
		{status.Error(codes.ResourceExhausted, "quota"), http.StatusTooManyRequests, "resource_exhausted"},
		{status.Error(codes.Unimplemented, "nope"), http.StatusNotFound, "unimplemented"},
		{status.Error(codes.Unavailable, "down"), http.StatusServiceUnavailable, "unavailable"},
		{status.Error(codes.Internal, "boom"), http.StatusInternalServerError, "internal"},
	}
	for _, tc := range errorCases {
		returnErr = tc.grpcErr
		rec = httptest.NewRecorder()
		req = httptest.NewRequest(http.MethodPost, "/verdor.core.v1.NodeService/Handshake", strings.NewReader(`{}`))
		req.Header.Set("Content-Type", "application/json")
		h.ServeHTTP(rec, req)
		if rec.Code != tc.wantStatus {
			t.Fatalf("err=%v status=%d want %d", tc.grpcErr, rec.Code, tc.wantStatus)
		}
		var eb connectErrorBody
		if err := json.Unmarshal(rec.Body.Bytes(), &eb); err != nil || eb.Code != tc.wantCode {
			t.Fatalf("err=%v body=%s want code=%q", tc.grpcErr, rec.Body.String(), tc.wantCode)
		}
	}
}

// ==============================
// 3. Server-Streaming 双模测试（Connect 5 字节 Envelope + NDJSON 兼容）
// ==============================

func TestConnectHTTP1HandlerServerStreamingEnvelopeAndNDJSON(t *testing.T) {
	sessionErrCh := make(chan error, 1)
	h := NewConnectHTTP1Handler(Services{
		Notice: &bridgeTestNoticeServer{},
		Session: &bridgeTestSessionServer{
			watchFn: func(req *corev1.WatchSessionRequest, stream grpc.ServerStreamingServer[corev1.SessionServerFrame]) error {
				select {
				case err := <-sessionErrCh:
					return err
				default:
				}
				return stream.Send(&corev1.SessionServerFrame{
					SessionId: req.GetSessionId(),
					Seq:       req.GetAfterSeq() + 1,
					TurnId:    "t1",
					Event: &corev1.SessionServerFrame_TextDelta{
						TextDelta: &corev1.TextDeltaEvent{ItemId: "i1", Delta: "delta-ok"},
					},
				})
			},
		},
		Background: &bridgeTestBackgroundServer{},
	})

	// 3.1 application/connect+json 5 字节 Envelope：WatchNotices 多帧 + 正常 End-Stream {}。
	reqEnv := encodeConnectEnvelope(connectFlagData, []byte(`{"afterNoticeId":"10"}`))
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/verdor.core.v1.NoticeService/WatchNotices", bytes.NewReader(reqEnv))
	req.Header.Set("Content-Type", "application/connect+json")
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK || !strings.HasPrefix(rec.Header().Get("Content-Type"), "application/connect+json") {
		t.Fatalf("WatchNotices status=%d ct=%q", rec.Code, rec.Header().Get("Content-Type"))
	}
	br := bytes.NewReader(rec.Body.Bytes())
	f1, err := readConnectEnvelope(br)
	if err != nil || f1.flags != connectFlagData || !strings.Contains(string(f1.payload), `"noticeId":"11"`) {
		t.Fatalf("frame1=%+v err=%v payload=%s", f1, err, string(f1.payload))
	}
	f2, err := readConnectEnvelope(br)
	if err != nil || f2.flags != connectFlagData || !strings.Contains(string(f2.payload), `"noticeId":"12"`) {
		t.Fatalf("frame2=%+v err=%v payload=%s", f2, err, string(f2.payload))
	}
	endFrame, err := readConnectEnvelope(br)
	if err != nil || endFrame.flags != connectFlagEndStream || string(endFrame.payload) != `{}` {
		t.Fatalf("endFrame=%+v err=%v payload=%s", endFrame, err, string(endFrame.payload))
	}

	// 3.2 application/connect+json 业务错误编码为 flags=0x02 End-Stream JSON 帧。
	sessionErrCh <- status.Error(codes.PermissionDenied, "session forbidden")
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(
		http.MethodPost,
		"/verdor.core.v1.SessionService/WatchSession",
		bytes.NewReader(encodeConnectEnvelope(connectFlagData, []byte(`{"sessionId":"s1","afterSeq":"0"}`))),
	)
	req.Header.Set("Content-Type", "application/connect+json")
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("connect stream error must return HTTP 200 with end-stream frame, got %d", rec.Code)
	}
	errEnv, err := readConnectEnvelope(bytes.NewReader(rec.Body.Bytes()))
	if err != nil || errEnv.flags != connectFlagEndStream {
		t.Fatalf("expected end-stream error frame, got flags=0x%02x err=%v", errEnv.flags, err)
	}
	var endBody connectEndStreamBody
	if err := json.Unmarshal(errEnv.payload, &endBody); err != nil || endBody.Error == nil || endBody.Error.Code != "permission_denied" {
		t.Fatalf("unexpected end-stream error payload: %s", string(errEnv.payload))
	}

	// 3.3 application/connect+json 压缩帧拒绝（unimplemented）与多余尾随字节拒绝（invalid_argument）。
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(
		http.MethodPost,
		"/verdor.core.v1.BackgroundService/WatchBackground",
		bytes.NewReader(encodeConnectEnvelope(connectFlagCompressed, []byte(`{}`))),
	)
	req.Header.Set("Content-Type", "application/connect+json")
	h.ServeHTTP(rec, req)
	compEnv, err := readConnectEnvelope(bytes.NewReader(rec.Body.Bytes()))
	if err != nil || compEnv.flags != connectFlagEndStream || !strings.Contains(string(compEnv.payload), `"unimplemented"`) {
		t.Fatalf("expected unimplemented end-stream for compressed envelope, got %+v %s err=%v", compEnv, string(compEnv.payload), err)
	}

	// 3.4 application/json NDJSON 兼容模式：CreateSessionStream / WatchBackground / WatchSession。
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/verdor.core.v1.BackgroundService/WatchBackground", strings.NewReader(`{"taskId":"pty-1","afterOffset":"3"}`))
	req.Header.Set("Content-Type", "application/json")
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.HasPrefix(rec.Header().Get("Content-Type"), "application/x-ndjson") {
		t.Fatalf("WatchBackground NDJSON status=%d ct=%q", rec.Code, rec.Header().Get("Content-Type"))
	}
	lines := strings.Split(strings.TrimSpace(rec.Body.String()), "\n")
	if len(lines) != 1 || !strings.Contains(lines[0], `"taskId":"pty-1"`) || !strings.Contains(lines[0], `"offset":"8"`) {
		t.Fatalf("unexpected NDJSON lines: %v", lines)
	}

	// NDJSON 模式下首帧前出错直接返回标准 Connect HTTP 错误状态码。
	sessionErrCh <- status.Error(codes.NotFound, "no such session")
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/verdor.core.v1.SessionService/WatchSession", strings.NewReader(`{"sessionId":"missing"}`))
	req.Header.Set("Content-Type", "application/json")
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound || !strings.Contains(rec.Body.String(), `"not_found"`) {
		t.Fatalf("NDJSON pre-frame error status=%d body=%s", rec.Code, rec.Body.String())
	}
}

// ==============================
// 4. HubVirtualListener 首字节嗅探边界与回滚开关测试
// ==============================

func TestHubVirtualListenerSniffingEdgeCasesAndRollback(t *testing.T) {
	t.Run("fragmented_prefaces_bad_bytes_and_slow_timeout_isolated", func(t *testing.T) {
		cConn, sConn := net.Pipe()
		ln := NewHubVirtualListenerWithOptions(HubVirtualListenerOptions{
			SniffTimeout: 120 * time.Millisecond,
		})
		defer func() { _ = ln.Close() }()

		serveCtx, serveCancel := context.WithCancel(context.Background())
		defer serveCancel()
		serveDone := make(chan error, 1)
		go func() {
			serveDone <- ln.ServeEncryptedConn(serveCtx, sConn)
		}()

		ycfg := yamux.DefaultConfig()
		ycfg.LogOutput = io.Discard
		clientYamux, err := yamux.Client(cConn, ycfg)
		if err != nil {
			t.Fatalf("yamux.Client: %v", err)
		}
		defer func() { _ = clientYamux.Close() }()

		// 4.1 慢连接：只发 1 字节 'P' 挂起，应在 SniffTimeout 内被服务端关闭且不阻塞其他流。
		slowSt, err := clientYamux.OpenStream()
		if err != nil {
			t.Fatalf("open slow stream: %v", err)
		}
		if _, err := slowSt.Write([]byte("P")); err != nil {
			t.Fatalf("write slow byte: %v", err)
		}

		// 4.2 非法协议首字节（GET）应立即关闭，无需等待 SniffTimeout。
		badSt, err := clientYamux.OpenStream()
		if err != nil {
			t.Fatalf("open bad stream: %v", err)
		}
		badStart := time.Now()
		_, _ = badSt.Write([]byte("GET / HTTP/1.1\r\n\r\n"))
		_ = badSt.SetReadDeadline(time.Now().Add(1 * time.Second))
		if _, rErr := badSt.Read(make([]byte, 8)); rErr == nil {
			t.Fatal("expected bad GET stream to be closed by sniffer")
		}
		if elapsed := time.Since(badStart); elapsed > 100*time.Millisecond {
			t.Fatalf("bad GET stream took too long to reject: %v", elapsed)
		}
		_ = badSt.Close()

		// 4.3 分片发送 HTTP/2 Preface，验证无损投递至 Accept() 并完整读回。
		h2St, err := clientYamux.OpenStream()
		if err != nil {
			t.Fatalf("open h2 stream: %v", err)
		}
		h2Payload := append(append([]byte(nil), http2ClientPrefaceBytes...), []byte("H2_BODY_TAIL")...)
		go func() {
			for i := 0; i < len(h2Payload); i += 3 {
				end := i + 3
				if end > len(h2Payload) {
					end = len(h2Payload)
				}
				_, _ = h2St.Write(h2Payload[i:end])
				time.Sleep(2 * time.Millisecond)
			}
		}()
		srvH2, err := ln.Accept()
		if err != nil {
			t.Fatalf("ln.Accept h2: %v", err)
		}
		gotH2 := make([]byte, len(h2Payload))
		if _, err := io.ReadFull(srvH2, gotH2); err != nil {
			t.Fatalf("read peeked h2 conn: %v", err)
		}
		if !bytes.Equal(gotH2, h2Payload) {
			t.Fatalf("h2 peek replay mismatch: got %q want %q", gotH2, h2Payload)
		}
		_ = srvH2.Close()
		_ = h2St.Close()

		// 4.4 分片发送 HTTP/1.1 POST，验证无损投递至 HTTP1Listener().Accept() 并完整读回。
		h1St, err := clientYamux.OpenStream()
		if err != nil {
			t.Fatalf("open h1 stream: %v", err)
		}
		h1Payload := []byte("POST /verdor.core.v1.NodeService/Handshake HTTP/1.1\r\n\r\n")
		go func() {
			_, _ = h1St.Write(h1Payload[:2])
			time.Sleep(2 * time.Millisecond)
			_, _ = h1St.Write(h1Payload[2:5])
			time.Sleep(2 * time.Millisecond)
			_, _ = h1St.Write(h1Payload[5:])
		}()
		srvH1, err := ln.HTTP1Listener().Accept()
		if err != nil {
			t.Fatalf("HTTP1Listener.Accept: %v", err)
		}
		gotH1 := make([]byte, len(h1Payload))
		if _, err := io.ReadFull(srvH1, gotH1); err != nil {
			t.Fatalf("read peeked h1 conn: %v", err)
		}
		if !bytes.Equal(gotH1, h1Payload) {
			t.Fatalf("h1 peek replay mismatch: got %q want %q", gotH1, h1Payload)
		}
		_ = srvH1.Close()
		_ = h1St.Close()

		// 4.5 确认慢连接已在 SniffTimeout 后被服务端自动关闭。
		_ = slowSt.SetReadDeadline(time.Now().Add(1 * time.Second))
		if _, rErr := slowSt.Read(make([]byte, 8)); rErr == nil {
			t.Fatal("expected slow stream to be closed after SniffTimeout")
		}
		_ = slowSt.Close()

		serveCancel()
		_ = clientYamux.Close()
		<-serveDone
	})

	t.Run("disable_http1_rollback_switch", func(t *testing.T) {
		cConn, sConn := net.Pipe()
		ln := NewHubVirtualListenerWithOptions(HubVirtualListenerOptions{
			DisableHTTP1: true,
			SniffTimeout: 200 * time.Millisecond,
		})
		defer func() { _ = ln.Close() }()

		serveCtx, serveCancel := context.WithCancel(context.Background())
		defer serveCancel()
		serveDone := make(chan error, 1)
		go func() {
			serveDone <- ln.ServeEncryptedConn(serveCtx, sConn)
		}()

		ycfg := yamux.DefaultConfig()
		ycfg.LogOutput = io.Discard
		clientYamux, err := yamux.Client(cConn, ycfg)
		if err != nil {
			t.Fatalf("yamux.Client: %v", err)
		}
		defer func() { _ = clientYamux.Close() }()

		// 禁用 HTTP/1.1 时 POST 流被立即拒绝。
		postSt, err := clientYamux.OpenStream()
		if err != nil {
			t.Fatalf("open post stream: %v", err)
		}
		_, _ = postSt.Write([]byte("POST /verdor.core.v1.NodeService/Handshake HTTP/1.1\r\n\r\n"))
		_ = postSt.SetReadDeadline(time.Now().Add(1 * time.Second))
		if _, rErr := postSt.Read(make([]byte, 8)); rErr == nil {
			t.Fatal("expected POST stream to be rejected when DisableHTTP1 is true")
		}
		_ = postSt.Close()

		// 但 HTTP/2 流依然 100% 正常放行。
		h2St, err := clientYamux.OpenStream()
		if err != nil {
			t.Fatalf("open h2 stream: %v", err)
		}
		_, _ = h2St.Write(http2ClientPrefaceBytes)
		srvH2, err := ln.Accept()
		if err != nil {
			t.Fatalf("ln.Accept h2 with DisableHTTP1: %v", err)
		}
		_ = srvH2.Close()
		_ = h2St.Close()

		serveCancel()
		_ = clientYamux.Close()
		<-serveDone
	})
}

// ==============================
// 5. 同监听器双协议并发、大载荷与客户端主动取消流防泄漏测试
// ==============================

func TestHubVirtualListenerDualProtocolConcurrencyLargePayloadAndCancellation(t *testing.T) {
	largePayload := bytes.Repeat([]byte("VerdorDualProtocolPayload-0123456789ABCDEF"), 48*1024) // ~2 MiB
	streamStarted := make(chan struct{}, 1)
	streamCanceled := make(chan struct{}, 1)
	var activeLongStreams atomic.Int32

	svcs := Services{
		Node: &bridgeTestNodeServer{},
		Workspace: &bridgeTestWorkspaceServer{
			readFileFn: func(_ context.Context, req *corev1.ReadWorkspaceFileRequest) (*corev1.ReadWorkspaceFileResponse, error) {
				if req.GetRelativePath() == "large.bin" {
					return &corev1.ReadWorkspaceFileResponse{
						BinaryData:   largePayload,
						IsBinary:     true,
						DetectedMime: "application/octet-stream",
						TotalBytes:   uint64(len(largePayload)),
						Sha256:       "large-sha",
					}, nil
				}
				return &corev1.ReadWorkspaceFileResponse{TextContent: "small:" + req.GetRelativePath()}, nil
			},
		},
		Notice: &bridgeTestNoticeServer{},
		Session: &bridgeTestSessionServer{
			watchFn: func(req *corev1.WatchSessionRequest, stream grpc.ServerStreamingServer[corev1.SessionServerFrame]) error {
				if req.GetSessionId() == "cancel-probe" {
					activeLongStreams.Add(1)
					defer activeLongStreams.Add(-1)
					if err := stream.Send(&corev1.SessionServerFrame{
						SessionId: "cancel-probe",
						Seq:       1,
						Event: &corev1.SessionServerFrame_TextDelta{
							TextDelta: &corev1.TextDeltaEvent{ItemId: "init", Delta: "started"},
						},
					}); err != nil {
						return err
					}
					select {
					case streamStarted <- struct{}{}:
					default:
					}
					<-stream.Context().Done()
					select {
					case streamCanceled <- struct{}{}:
					default:
					}
					return stream.Context().Err()
				}
				for i := uint64(1); i <= 5; i++ {
					if err := stream.Send(&corev1.SessionServerFrame{
						SessionId: req.GetSessionId(),
						Seq:       req.GetAfterSeq() + i,
						Event: &corev1.SessionServerFrame_TextDelta{
							TextDelta: &corev1.TextDeltaEvent{ItemId: "item", Delta: fmt.Sprintf("chunk-%d", i)},
						},
					}); err != nil {
						return err
					}
				}
				return nil
			},
		},
		Background: &bridgeTestBackgroundServer{},
	}

	ln := NewHubVirtualListener()
	defer func() { _ = ln.Close() }()

	grpcSrv := grpc.NewServer(DefaultServerOptions()...)
	RegisterAllServices(grpcSrv, svcs)
	grpcDone := make(chan struct{})
	go func() {
		defer close(grpcDone)
		_ = grpcSrv.Serve(ln)
	}()

	httpCtx, httpCancel := context.WithCancel(context.Background())
	httpSrv := &http.Server{
		Handler:           NewConnectHTTP1Handler(svcs),
		ReadHeaderTimeout: 5 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return httpCtx },
	}
	httpDone := make(chan struct{})
	go func() {
		defer close(httpDone)
		_ = httpSrv.Serve(ln.HTTP1Listener())
	}()

	// 建立同一条底层双向管道，挂载 yamux 会话同时跑 HTTP/2 gRPC 与 HTTP/1.1 Connect JSON。
	cConn, sConn := net.Pipe()
	serveCtx, serveCancel := context.WithCancel(context.Background())
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- ln.ServeEncryptedConn(serveCtx, sConn)
	}()

	ycfg := yamux.DefaultConfig()
	ycfg.MaxStreamWindowSize = hubYamuxMaxStreamWindowBytes
	ycfg.LogOutput = io.Discard
	clientYamux, err := yamux.Client(cConn, ycfg)
	if err != nil {
		t.Fatalf("yamux.Client: %v", err)
	}
	defer func() { _ = clientYamux.Close() }()

	// 原生 HTTP/2 gRPC 客户端。
	grpcConn, err := grpc.NewClient(
		"passthrough:///dual-proto-test",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(defaultMaxRecvMsgBytes)),
		grpc.WithContextDialer(func(_ context.Context, _ string) (net.Conn, error) {
			return clientYamux.OpenStream()
		}),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	defer func() { _ = grpcConn.Close() }()

	// HTTP/1.1 Connect JSON 客户端（每请求走新 yamux stream，与浏览器 fetchImpl 模型一致）。
	httpClient := newYamuxHTTPClient(clientYamux)

	// 5.1 并发 16 路 HTTP/2 gRPC + 16 路 HTTP/1.1 Connect（含 Unary、Streaming 与 2 MiB 大载荷）。
	var wg sync.WaitGroup
	errCh := make(chan error, 64)
	callCtx, callCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer callCancel()

	for i := 0; i < 8; i++ {
		idx := i
		// HTTP/2 Unary + Large Payload
		wg.Add(1)
		go func() {
			defer wg.Done()
			hs, err := corev1.NewNodeServiceClient(grpcConn).Handshake(callCtx, &corev1.HandshakeRequest{
				ClientKind:      "cli",
				ClientId:        fmt.Sprintf("h2-%d", idx),
				ProtocolVersion: 1,
			})
			if err != nil || hs.GetDaemonId() != "daemon-bridge-1" {
				errCh <- fmt.Errorf("h2 handshake[%d]: resp=%v err=%v", idx, hs, err)
				return
			}
			if idx == 0 {
				rf, err := corev1.NewWorkspaceServiceClient(grpcConn).ReadWorkspaceFile(callCtx, &corev1.ReadWorkspaceFileRequest{
					RelativePath: "large.bin",
				})
				if err != nil || !bytes.Equal(rf.GetBinaryData(), largePayload) {
					errCh <- fmt.Errorf("h2 large payload mismatch: len=%d err=%v", len(rf.GetBinaryData()), err)
				}
			}
		}()

		// HTTP/2 Server-Streaming
		wg.Add(1)
		go func() {
			defer wg.Done()
			st, err := corev1.NewNoticeServiceClient(grpcConn).WatchNotices(callCtx, &corev1.WatchNoticesRequest{AfterNoticeId: uint64(idx * 10)})
			if err != nil {
				errCh <- fmt.Errorf("h2 WatchNotices[%d]: %v", idx, err)
				return
			}
			count := 0
			for {
				_, rErr := st.Recv()
				if errors.Is(rErr, io.EOF) {
					break
				}
				if rErr != nil {
					errCh <- fmt.Errorf("h2 WatchNotices[%d] recv: %v", idx, rErr)
					return
				}
				count++
			}
			if count != 2 {
				errCh <- fmt.Errorf("h2 WatchNotices[%d] got %d frames, want 2", idx, count)
			}
		}()

		// HTTP/1.1 Connect JSON Unary + Large Payload
		wg.Add(1)
		go func() {
			defer wg.Done()
			req, _ := http.NewRequestWithContext(
				callCtx,
				http.MethodPost,
				"http://verdor-relay.internal/verdor.core.v1.NodeService/Handshake",
				strings.NewReader(fmt.Sprintf(`{"clientKind":"web","clientId":"h1-%d","protocolVersion":1}`, idx)),
			)
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Connect-Protocol-Version", "1")
			resp, err := httpClient.Do(req)
			if err != nil {
				errCh <- fmt.Errorf("h1 handshake[%d]: %v", idx, err)
				return
			}
			body, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), `"daemonId":"daemon-bridge-1"`) {
				errCh <- fmt.Errorf("h1 handshake[%d] status=%d body=%s", idx, resp.StatusCode, string(body))
				return
			}

			if idx == 0 {
				lReq, _ := http.NewRequestWithContext(
					callCtx,
					http.MethodPost,
					"http://verdor-relay.internal/verdor.core.v1.WorkspaceService/ReadWorkspaceFile",
					strings.NewReader(`{"relativePath":"large.bin"}`),
				)
				lReq.Header.Set("Content-Type", "application/json")
				lResp, err := httpClient.Do(lReq)
				if err != nil {
					errCh <- fmt.Errorf("h1 large payload req: %v", err)
					return
				}
				lBody, err := io.ReadAll(lResp.Body)
				_ = lResp.Body.Close()
				if err != nil || lResp.StatusCode != http.StatusOK {
					errCh <- fmt.Errorf("h1 large payload status=%d err=%v", lResp.StatusCode, err)
					return
				}
				var parsed struct {
					BinaryData string `json:"binaryData"`
					TotalBytes string `json:"totalBytes"`
				}
				if err := json.Unmarshal(lBody, &parsed); err != nil {
					errCh <- fmt.Errorf("h1 large payload unmarshal: %v", err)
					return
				}
				decoded, err := base64.StdEncoding.DecodeString(parsed.BinaryData)
				if err != nil || !bytes.Equal(decoded, largePayload) {
					errCh <- fmt.Errorf("h1 large payload mismatch: len=%d err=%v", len(decoded), err)
				}
			}
		}()

		// HTTP/1.1 Connect 5-byte Envelope Server-Streaming (WatchSession)
		wg.Add(1)
		go func() {
			defer wg.Done()
			envBody := encodeConnectEnvelope(connectFlagData, []byte(fmt.Sprintf(`{"sessionId":"sess-%d","afterSeq":"0"}`, idx)))
			req, _ := http.NewRequestWithContext(
				callCtx,
				http.MethodPost,
				"http://verdor-relay.internal/verdor.core.v1.SessionService/WatchSession",
				bytes.NewReader(envBody),
			)
			req.Header.Set("Content-Type", "application/connect+json")
			req.Header.Set("Connect-Protocol-Version", "1")
			resp, err := httpClient.Do(req)
			if err != nil {
				errCh <- fmt.Errorf("h1 WatchSession[%d]: %v", idx, err)
				return
			}
			defer func() { _ = resp.Body.Close() }()
			if resp.StatusCode != http.StatusOK {
				errCh <- fmt.Errorf("h1 WatchSession[%d] status=%d", idx, resp.StatusCode)
				return
			}
			dataFrames := 0
			for {
				frame, fErr := readConnectEnvelope(resp.Body)
				if fErr != nil {
					errCh <- fmt.Errorf("h1 WatchSession[%d] read frame: %v", idx, fErr)
					return
				}
				if frame.flags == connectFlagEndStream {
					if string(frame.payload) != `{}` {
						errCh <- fmt.Errorf("h1 WatchSession[%d] unexpected end frame: %s", idx, string(frame.payload))
					}
					break
				}
				if frame.flags != connectFlagData {
					errCh <- fmt.Errorf("h1 WatchSession[%d] unexpected flags=0x%02x", idx, frame.flags)
					return
				}
				dataFrames++
			}
			if dataFrames != 5 {
				errCh <- fmt.Errorf("h1 WatchSession[%d] got %d frames, want 5", idx, dataFrames)
			}
		}()
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent dual-protocol error: %v", err)
	}

	// 5.2 客户端主动关闭 yamux stream（模拟浏览器 AbortSignal -> RST），验证下游长流立即取消且零泄漏！
	rawSt, err := clientYamux.OpenStream()
	if err != nil {
		t.Fatalf("open cancel-probe yamux stream: %v", err)
	}
	reqPayload := encodeConnectEnvelope(connectFlagData, []byte(`{"sessionId":"cancel-probe","afterSeq":"0"}`))
	rawReq := fmt.Sprintf(
		"POST /verdor.core.v1.SessionService/WatchSession HTTP/1.1\r\nHost: verdor-relay.internal\r\nContent-Type: application/connect+json\r\nContent-Length: %d\r\n\r\n",
		len(reqPayload),
	)
	if _, err := rawSt.Write(append([]byte(rawReq), reqPayload...)); err != nil {
		t.Fatalf("write cancel-probe request: %v", err)
	}

	// 等待收到 HTTP 响应头与首条数据帧。
	br := bufio.NewReader(rawSt)
	httpResp, err := http.ReadResponse(br, &http.Request{Method: http.MethodPost})
	if err != nil {
		t.Fatalf("read cancel-probe response header: %v", err)
	}
	if httpResp.StatusCode != http.StatusOK {
		t.Fatalf("cancel-probe status=%d", httpResp.StatusCode)
	}
	firstFrame, err := readConnectEnvelope(httpResp.Body)
	if err != nil || firstFrame.flags != connectFlagData || !strings.Contains(string(firstFrame.payload), `"started"`) {
		t.Fatalf("cancel-probe first frame=%+v err=%v payload=%s", firstFrame, err, string(firstFrame.payload))
	}
	select {
	case <-streamStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for server cancel-probe stream start")
	}

	// 模拟浏览器 AbortSignal：直接关闭底层 yamux stream（向对端发 FIN/RST）。
	_ = rawSt.Close()

	select {
	case <-streamCanceled:
	case <-time.After(1 * time.Second):
		t.Fatal("server WatchSession stream did NOT cancel promptly after yamux stream close")
	}
	deadline := time.Now().Add(500 * time.Millisecond)
	for activeLongStreams.Load() != 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := activeLongStreams.Load(); got != 0 {
		t.Fatalf("expected 0 active long streams after cancel, got %d", got)
	}

	// 清理停机，验证全部协程退出。
	httpCancel()
	_ = httpSrv.Close()
	<-httpDone
	grpcSrv.Stop()
	<-grpcDone
	serveCancel()
	_ = clientYamux.Close()
	_ = ln.Close()
	<-serveDone
}

// ==============================
// 6. HubRelayPlugin 全链路双协议端到端集成测试（Noise NK + yamux + gRPC + Connect HTTP/1.1）
// ==============================

func TestHubRelayPluginEndToEndDualProtocolGRPCAndConnectHTTP1(t *testing.T) {
	ident, _, pub32 := generateTestX25519Identity(t, "daemon-dual-e2e", "dual-host")
	const relaySecret = "vhub_dual_e2e_secret"
	t.Setenv("VERDOR_TEST_HUB_DUAL_TOKEN", relaySecret)

	var (
		ctrlReadyCh   = make(chan struct{})
		ctrlOnce      sync.Once
		ctrlWriteMu   sync.Mutex
		activeCtrlWS  *websocket.Conn
		pendingClient = make(chan *websocket.Conn, 1)
		pendingDaemon = make(chan *websocket.Conn, 1)
	)

	mockHub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case HubDaemonControlWSPath:
			ws, err := websocket.Accept(w, r, nil)
			if err != nil {
				return
			}
			defer func() { _ = ws.CloseNow() }()
			if _, _, err := ws.Read(r.Context()); err != nil {
				return
			}
			ackBytes, _ := json.Marshal(hubRegisterAckFrame{
				Type:                 hubFrameRegisterAck,
				ConnGen:              1,
				HeartbeatIntervalSec: 20,
			})
			ctrlWriteMu.Lock()
			activeCtrlWS = ws
			_ = ws.Write(r.Context(), websocket.MessageText, ackBytes)
			ctrlWriteMu.Unlock()
			ctrlOnce.Do(func() { close(ctrlReadyCh) })
			for {
				if _, _, rErr := ws.Read(r.Context()); rErr != nil {
					return
				}
			}

		case HubDaemonDataWSPath:
			ws, err := websocket.Accept(w, r, nil)
			if err != nil {
				return
			}
			pendingDaemon <- ws
			<-r.Context().Done()

		case "/bridge/v1/relay/client":
			ws, err := websocket.Accept(w, r, nil)
			if err != nil {
				return
			}
			pendingClient <- ws
			<-r.Context().Done()

		default:
			http.NotFound(w, r)
		}
	}))
	defer mockHub.Close()

	pipeCtx, pipeCancel := context.WithCancel(context.Background())
	defer pipeCancel()
	go func() {
		var cws, dws *websocket.Conn
		select {
		case cws = <-pendingClient:
		case <-pipeCtx.Done():
			return
		}
		select {
		case dws = <-pendingDaemon:
		case <-pipeCtx.Done():
			_ = cws.CloseNow()
			return
		}
		cws.SetReadLimit(NoiseWSReadLimitBytes)
		dws.SetReadLimit(NoiseWSReadLimitBytes)
		var wg sync.WaitGroup
		wg.Add(2)
		forward := func(src, dst *websocket.Conn) {
			defer wg.Done()
			for {
				typ, payload, err := src.Read(pipeCtx)
				if err != nil {
					_ = dst.CloseNow()
					return
				}
				if err := dst.Write(pipeCtx, typ, payload); err != nil {
					_ = src.CloseNow()
					return
				}
			}
		}
		go forward(cws, dws)
		go forward(dws, cws)
		wg.Wait()
	}()

	nodeSrv := daemon.NewNodeServer(daemon.NodeServerConfig{
		DaemonID:      ident.DaemonID,
		DaemonEpoch:   "epoch-dual-e2e",
		Hostname:      ident.Hostname,
		DaemonVersion: "0.2.0-dual",
	})
	baseApp := application.New(
		application.WithStartTimeout(5*time.Second),
		application.WithGraceTimeout(2*time.Second),
		application.WithCleanupTimeout(3*time.Second),
		application.WithShutdownTimeout(5*time.Second),
	)
	hubInfo, hubFactory := NewHubRelayPlugin(HubRelayPluginConfig{
		Endpoint: mockHub.URL,
		IdentityProvider: func(_ context.Context) (*contracts.HostIdentity, error) {
			return ident, nil
		},
		TokenProvider: func(_ context.Context) (string, error) {
			return "env:VERDOR_TEST_HUB_DUAL_TOKEN", nil
		},
		Services: Services{
			Node:   nodeSrv,
			Notice: &bridgeTestNoticeServer{},
		},
		InitialBackoff: 50 * time.Millisecond,
		MaxBackoff:     200 * time.Millisecond,
	})
	if err := baseApp.RegisterWorker(hubInfo, hubFactory); err != nil {
		t.Fatalf("RegisterWorker: %v", err)
	}

	runDone := make(chan *apperr.Error, 1)
	go func() { runDone <- baseApp.Run() }()

	select {
	case <-ctrlReadyCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for hub control registration")
	}

	callCtx, callCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer callCancel()

	wsBase := "ws" + strings.TrimPrefix(mockHub.URL, "http")
	clientWS, _, err := websocket.Dial(callCtx, wsBase+"/bridge/v1/relay/client", nil)
	if err != nil {
		t.Fatalf("dial client ws: %v", err)
	}
	defer func() { _ = clientWS.CloseNow() }()

	reqBytes, _ := json.Marshal(hubConnectRequestFrame{
		Type:            hubFrameConnectRequest,
		SessionID:       "sess-dual-1",
		DaemonTicket:    "dticket-dual",
		RelayWSPath:     HubDaemonDataWSPath,
		ExpiresAtUnixMs: time.Now().Add(30 * time.Second).UnixMilli(),
	})
	ctrlWriteMu.Lock()
	writeErr := activeCtrlWS.Write(callCtx, websocket.MessageText, reqBytes)
	ctrlWriteMu.Unlock()
	if writeErr != nil {
		t.Fatalf("send connect_request: %v", writeErr)
	}

	clientNoise, err := handshakeTestNoiseNKInitiator(callCtx, clientWS, pub32, NoiseRelayPrologue)
	if err != nil {
		t.Fatalf("client noise handshake: %v", err)
	}
	defer func() { _ = clientNoise.Close() }()

	ycfg := yamux.DefaultConfig()
	ycfg.LogOutput = io.Discard
	clientYamux, err := yamux.Client(clientNoise, ycfg)
	if err != nil {
		t.Fatalf("yamux.Client: %v", err)
	}
	defer func() { _ = clientYamux.Close() }()

	// 1) 在加密 yamux 隧道上执行原生 HTTP/2 gRPC Handshake。
	grpcConn, err := grpc.NewClient(
		"passthrough:///dual-hub-relay",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(_ context.Context, _ string) (net.Conn, error) {
			return clientYamux.OpenStream()
		}),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	defer func() { _ = grpcConn.Close() }()

	hsGRPC, err := corev1.NewNodeServiceClient(grpcConn).Handshake(callCtx, &corev1.HandshakeRequest{
		ClientKind:      "cli",
		ClientId:        "dual-cli",
		ProtocolVersion: contracts.ProtocolVersion,
	})
	if err != nil || hsGRPC.GetDaemonId() != ident.DaemonID {
		t.Fatalf("gRPC Handshake over dual relay failed: resp=%v err=%v", hsGRPC, err)
	}

	// 2) 在同一条加密 yamux 隧道上执行 HTTP/1.1 Connect JSON Handshake + WatchNotices Envelope 流。
	httpClient := newYamuxHTTPClient(clientYamux)
	h1Req, _ := http.NewRequestWithContext(
		callCtx,
		http.MethodPost,
		"http://verdor-relay.internal/verdor.core.v1.NodeService/Handshake",
		strings.NewReader(`{"clientKind":"web","clientId":"dual-web","protocolVersion":1}`),
	)
	h1Req.Header.Set("Content-Type", "application/json")
	h1Req.Header.Set("Connect-Protocol-Version", "1")
	h1Resp, err := httpClient.Do(h1Req)
	if err != nil {
		t.Fatalf("HTTP/1.1 Connect Handshake failed: %v", err)
	}
	h1Body, _ := io.ReadAll(h1Resp.Body)
	_ = h1Resp.Body.Close()
	if h1Resp.StatusCode != http.StatusOK || !strings.Contains(string(h1Body), `"daemonEpoch":"epoch-dual-e2e"`) {
		t.Fatalf("unexpected HTTP/1.1 Handshake response: status=%d body=%s", h1Resp.StatusCode, string(h1Body))
	}

	nReq, _ := http.NewRequestWithContext(
		callCtx,
		http.MethodPost,
		"http://verdor-relay.internal/verdor.core.v1.NoticeService/WatchNotices",
		bytes.NewReader(encodeConnectEnvelope(connectFlagData, []byte(`{"afterNoticeId":"100"}`))),
	)
	nReq.Header.Set("Content-Type", "application/connect+json")
	nResp, err := httpClient.Do(nReq)
	if err != nil {
		t.Fatalf("HTTP/1.1 Connect WatchNotices failed: %v", err)
	}
	defer func() { _ = nResp.Body.Close() }()
	nf1, err := readConnectEnvelope(nResp.Body)
	if err != nil || nf1.flags != connectFlagData || !strings.Contains(string(nf1.payload), `"noticeId":"101"`) {
		t.Fatalf("unexpected WatchNotices frame1: %+v err=%v payload=%s", nf1, err, string(nf1.payload))
	}
	nf2, err := readConnectEnvelope(nResp.Body)
	if err != nil || nf2.flags != connectFlagData || !strings.Contains(string(nf2.payload), `"noticeId":"102"`) {
		t.Fatalf("unexpected WatchNotices frame2: %+v err=%v payload=%s", nf2, err, string(nf2.payload))
	}
	nEnd, err := readConnectEnvelope(nResp.Body)
	if err != nil || nEnd.flags != connectFlagEndStream || string(nEnd.payload) != `{}` {
		t.Fatalf("unexpected WatchNotices end frame: %+v err=%v payload=%s", nEnd, err, string(nEnd.payload))
	}

	// 优雅停机验证 0 错误返回。
	_ = grpcConn.Close()
	_ = clientYamux.Close()
	pipeCancel()
	if err := baseApp.Shutdown(); err != nil {
		t.Fatalf("baseApp.Shutdown: %v", err)
	}
	if runErr := <-runDone; runErr != nil {
		t.Fatalf("baseApp.Run returned error: %v", runErr)
	}
}

// ==============================
// 6. 请求体读期限（P1.9）与长连接推流免受影响回归测试
// ==============================

func TestConnectHTTP1HandlerReadBodyDeadlineAndLongStream(t *testing.T) {
	readTimeout := 90 * time.Millisecond
	h := NewConnectHTTP1HandlerWithOptions(Services{
		Node: &bridgeTestNodeServer{},
		Notice: &bridgeTestNoticeServer{
			watchFn: func(req *corev1.WatchNoticesRequest, stream grpc.ServerStreamingServer[corev1.NoticeFrame]) error {
				// 故意等待超过 ReadBodyTimeout，验证请求体读完后已清除连接读期限，不影响后续长连接推流。
				select {
				case <-time.After(220 * time.Millisecond):
				case <-stream.Context().Done():
					return stream.Context().Err()
				}
				return stream.Send(&corev1.NoticeFrame{
					NoticeId: req.GetAfterNoticeId() + 1,
					Payload: &corev1.NoticeFrame_Heartbeat{
						Heartbeat: &corev1.NoticeHeartbeat{DaemonEpoch: "epoch-after-clear"},
					},
				})
			},
		},
	}, ConnectHTTP1Options{
		MaxRecvMsgBytes: 4096,
		ReadBodyTimeout: readTimeout,
	})

	srv := httptest.NewServer(h)
	defer srv.Close()

	// 6.1 Unary JSON 请求体挂起不发送完整载荷：应在 ReadBodyTimeout 后迅速返回 408 deadline_exceeded。
	t.Run("unary_stalled_body_times_out", func(t *testing.T) {
		conn, err := net.DialTimeout("tcp", srv.Listener.Addr().String(), time.Second)
		if err != nil {
			t.Fatalf("dial server: %v", err)
		}
		defer func() { _ = conn.Close() }()

		rawReq := "POST /verdor.core.v1.NodeService/Handshake HTTP/1.1\r\n" +
			"Host: localhost\r\n" +
			"Content-Type: application/json\r\n" +
			"Content-Length: 64\r\n\r\n" +
			`{"clientId":"slow`
		start := time.Now()
		if _, err := conn.Write([]byte(rawReq)); err != nil {
			t.Fatalf("write partial unary request: %v", err)
		}
		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
		if err != nil {
			t.Fatalf("read unary timeout response: %v", err)
		}
		defer func() { _ = resp.Body.Close() }()
		body, _ := io.ReadAll(resp.Body)
		elapsed := time.Since(start)
		if resp.StatusCode != http.StatusRequestTimeout {
			t.Fatalf("stalled unary status=%d want 408 body=%s", resp.StatusCode, string(body))
		}
		if !strings.Contains(string(body), `"deadline_exceeded"`) {
			t.Fatalf("expected deadline_exceeded error code, got body=%s", string(body))
		}
		if elapsed > time.Second {
			t.Fatalf("stalled unary took too long: %v", elapsed)
		}
	})

	// 6.2 Server-Streaming 5 字节 Connect Envelope 载荷挂起不发齐：应在 ReadBodyTimeout 后返回 deadline_exceeded End-Stream 帧。
	t.Run("stream_envelope_stalled_body_times_out", func(t *testing.T) {
		conn, err := net.DialTimeout("tcp", srv.Listener.Addr().String(), time.Second)
		if err != nil {
			t.Fatalf("dial server: %v", err)
		}
		defer func() { _ = conn.Close() }()

		var hdr [connectEnvelopeHeaderLen]byte
		hdr[0] = connectFlagData
		binary.BigEndian.PutUint32(hdr[1:5], 32) // 声称 32 字节但只发 4 字节后挂起

		rawReq := "POST /verdor.core.v1.NoticeService/WatchNotices HTTP/1.1\r\n" +
			"Host: localhost\r\n" +
			"Content-Type: application/connect+json\r\n" +
			"Content-Length: 37\r\n\r\n"
		if _, err := conn.Write(append(append([]byte(rawReq), hdr[:]...), []byte(`{"af`)...)); err != nil {
			t.Fatalf("write partial envelope request: %v", err)
		}
		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
		if err != nil {
			t.Fatalf("read stream timeout response: %v", err)
		}
		defer func() { _ = resp.Body.Close() }()
		env, err := readConnectEnvelope(resp.Body)
		if err != nil {
			t.Fatalf("read end-stream envelope: %v", err)
		}
		if env.flags != connectFlagEndStream || !strings.Contains(string(env.payload), `"deadline_exceeded"`) {
			t.Fatalf("expected deadline_exceeded end-stream frame, got flags=0x%02x payload=%s", env.flags, string(env.payload))
		}
	})

	// 6.3 Envelope 长度超限直接返回 resource_exhausted，不盲分配内存。
	t.Run("stream_envelope_oversized_length_rejected_before_alloc", func(t *testing.T) {
		var hdr [connectEnvelopeHeaderLen]byte
		hdr[0] = connectFlagData
		binary.BigEndian.PutUint32(hdr[1:5], 0x7fffffff) // 声明 ~2 GiB 但实际无载荷

		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/verdor.core.v1.NoticeService/WatchNotices", bytes.NewReader(hdr[:]))
		req.Header.Set("Content-Type", "application/connect+json")
		h.ServeHTTP(rec, req)

		env, err := readConnectEnvelope(bytes.NewReader(rec.Body.Bytes()))
		if err != nil || env.flags != connectFlagEndStream || !strings.Contains(string(env.payload), `"resource_exhausted"`) {
			t.Fatalf("expected resource_exhausted end-stream, got flags=0x%02x payload=%s err=%v", env.flags, string(env.payload), err)
		}
	})

	// 6.4 请求体正常读完后清除读期限：超过 ReadBodyTimeout 的长连接 Server-Streaming 推流仍正常完成。
	t.Run("long_stream_unaffected_after_read_deadline_cleared", func(t *testing.T) {
		reqBody := encodeConnectEnvelope(connectFlagData, []byte(`{"afterNoticeId":"50"}`))
		req, err := http.NewRequest(http.MethodPost, srv.URL+"/verdor.core.v1.NoticeService/WatchNotices", bytes.NewReader(reqBody))
		if err != nil {
			t.Fatalf("new request: %v", err)
		}
		req.Header.Set("Content-Type", "application/connect+json")
		resp, err := srv.Client().Do(req)
		if err != nil {
			t.Fatalf("do long stream request: %v", err)
		}
		defer func() { _ = resp.Body.Close() }()

		frame, err := readConnectEnvelope(resp.Body)
		if err != nil || frame.flags != connectFlagData || !strings.Contains(string(frame.payload), `"epoch-after-clear"`) {
			t.Fatalf("unexpected delayed data frame: flags=0x%02x payload=%s err=%v", frame.flags, string(frame.payload), err)
		}
		endFrame, err := readConnectEnvelope(resp.Body)
		if err != nil || endFrame.flags != connectFlagEndStream || string(endFrame.payload) != `{}` {
			t.Fatalf("unexpected end-stream frame: flags=0x%02x payload=%s err=%v", endFrame.flags, string(endFrame.payload), err)
		}
	})
}

func TestConnectHTTP1BridgeExposesSessionRightSideRPCs(t *testing.T) {
	h := NewConnectHTTP1Handler(Services{
		Session: corev1.UnimplementedSessionServiceServer{},
	})
	registered := make(map[string]struct{})
	for _, proc := range h.UnaryProcedures() {
		registered[proc] = struct{}{}
	}
	for _, want := range []string{
		corev1.SessionService_GetSessionRightSideState_FullMethodName,
		corev1.SessionService_UpsertSessionRightSideState_FullMethodName,
		corev1.SessionService_DeleteSessionRightSideState_FullMethodName,
	} {
		if _, ok := registered[want]; !ok {
			t.Fatalf("expected ConnectHTTP1Handler to expose %s", want)
		}
	}
}
