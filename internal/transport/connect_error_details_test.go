package transport

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/VerdorAI/VerdorDaemon/internal/rpcerr"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/protobuf/proto"
)

type connectErrorDetailsTestNode struct {
	corev1.UnimplementedNodeServiceServer
	lastLocale string
	errFn      func(ctx context.Context) error
}

func (n *connectErrorDetailsTestNode) Handshake(ctx context.Context, _ *corev1.HandshakeRequest) (*corev1.HandshakeResponse, error) {
	n.lastLocale = i18n.LocaleFromContext(ctx)
	return nil, n.errFn(ctx)
}

type connectErrorDetailsTestNotice struct {
	corev1.UnimplementedNoticeServiceServer
	lastLocale string
	errFn      func(ctx context.Context) error
}

func (n *connectErrorDetailsTestNotice) WatchNotices(_ *corev1.WatchNoticesRequest, stream corev1.NoticeService_WatchNoticesServer) error {
	n.lastLocale = i18n.LocaleFromContext(stream.Context())
	return n.errFn(stream.Context())
}

func TestConnectHTTP1Handler_UnaryErrorDetailsAndLocale(t *testing.T) {
	t.Parallel()

	node := &connectErrorDetailsTestNode{
		errFn: func(ctx context.Context) error {
			ce := contracts.NewCodedError(
				contracts.ErrInvalidArgument,
				contracts.ReasonProjectPathContainsVerdorRoot,
				"path contains verdor root",
				map[string]string{
					"target_name":      "VerdorDesktop",
					"runtime_dir_name": ".verdor-dev",
				},
			).WithViolations(
				contracts.NewFieldViolation("origin_root_path", contracts.ReasonProjectPathContainsVerdorRoot, map[string]string{
					"target_name":      "VerdorDesktop",
					"runtime_dir_name": ".verdor-dev",
				}),
			)
			return rpcerr.ToStatus(ctx, ce)
		},
	}

	h := NewConnectHTTP1HandlerWithOptions(Services{Node: node}, ConnectHTTP1Options{
		SettingsLocaleProvider: func(context.Context) string { return "en-US" },
	})

	req := httptest.NewRequest(http.MethodPost, "/verdor.core.v1.NodeService/Handshake", strings.NewReader("{}"))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Verdor-Locale", "zh-CN")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("http status=%d, want 400 (body=%s)", rec.Code, rec.Body.String())
	}
	if node.lastLocale != "zh-CN" {
		t.Fatalf("node.lastLocale=%q, want zh-CN", node.lastLocale)
	}

	var body connectErrorBody
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("unmarshal error body: %v", err)
	}
	if body.Code != "invalid_argument" {
		t.Fatalf("code=%q, want invalid_argument", body.Code)
	}
	if len(body.Details) != 3 {
		t.Fatalf("expected 3 details (ErrorInfo, LocalizedMessage, BadRequest), got %d: %+v", len(body.Details), body.Details)
	}

	byType := make(map[string]connectErrorDetail, len(body.Details))
	for _, d := range body.Details {
		if strings.Contains(d.Type, "type.googleapis.com/") {
			t.Fatalf("detail type must strip type.googleapis.com/ prefix: %q", d.Type)
		}
		if strings.Contains(d.Value, "=") {
			t.Fatalf("detail value must use unpadded base64.RawStdEncoding: %q", d.Value)
		}
		byType[d.Type] = d
	}

	// 1. google.rpc.ErrorInfo
	eiDetail, ok := byType["google.rpc.ErrorInfo"]
	if !ok {
		t.Fatalf("missing google.rpc.ErrorInfo detail: %+v", body.Details)
	}
	eiBytes, err := base64.RawStdEncoding.DecodeString(eiDetail.Value)
	if err != nil {
		t.Fatalf("decode ErrorInfo base64: %v", err)
	}
	var ei errdetails.ErrorInfo
	if err := proto.Unmarshal(eiBytes, &ei); err != nil {
		t.Fatalf("unmarshal ErrorInfo: %v", err)
	}
	if ei.GetReason() != string(contracts.ReasonProjectPathContainsVerdorRoot) || ei.GetDomain() != contracts.ErrorDomainVerdor {
		t.Fatalf("unexpected ErrorInfo: %+v", &ei)
	}
	if len(eiDetail.Debug) == 0 || !strings.Contains(string(eiDetail.Debug), "PROJECT_PATH_CONTAINS_VERDOR_ROOT") {
		t.Fatalf("expected protojson debug on ErrorInfo, got %s", string(eiDetail.Debug))
	}

	// 2. google.rpc.LocalizedMessage
	lmDetail, ok := byType["google.rpc.LocalizedMessage"]
	if !ok {
		t.Fatalf("missing google.rpc.LocalizedMessage detail: %+v", body.Details)
	}
	lmBytes, err := base64.RawStdEncoding.DecodeString(lmDetail.Value)
	if err != nil {
		t.Fatalf("decode LocalizedMessage base64: %v", err)
	}
	var lm errdetails.LocalizedMessage
	if err := proto.Unmarshal(lmBytes, &lm); err != nil {
		t.Fatalf("unmarshal LocalizedMessage: %v", err)
	}
	if lm.GetLocale() != "zh-CN" || !strings.Contains(lm.GetMessage(), "VerdorDesktop") || !strings.Contains(lm.GetMessage(), "递归循环") {
		t.Fatalf("unexpected LocalizedMessage: %+v", &lm)
	}

	// 3. google.rpc.BadRequest
	brDetail, ok := byType["google.rpc.BadRequest"]
	if !ok {
		t.Fatalf("missing google.rpc.BadRequest detail: %+v", body.Details)
	}
	brBytes, err := base64.RawStdEncoding.DecodeString(brDetail.Value)
	if err != nil {
		t.Fatalf("decode BadRequest base64: %v", err)
	}
	var br errdetails.BadRequest
	if err := proto.Unmarshal(brBytes, &br); err != nil {
		t.Fatalf("unmarshal BadRequest: %v", err)
	}
	if len(br.GetFieldViolations()) != 1 || br.GetFieldViolations()[0].GetField() != "origin_root_path" {
		t.Fatalf("unexpected BadRequest: %+v", &br)
	}
}

func TestConnectHTTP1Handler_StreamEndFrameIncludesEnrichedDetails(t *testing.T) {
	t.Parallel()

	notice := &connectErrorDetailsTestNotice{
		errFn: func(_ context.Context) error {
			// 返回尚未挂载 LocalizedMessage 的 ErrorInfo，验证 ConnectHTTP1Handler 出口自动按 locale 补挂并写入 EndStream 帧 details[]。
			return rpcerr.ToStatusWithoutLocale(contracts.ErrDirtyWorktree)
		},
	}

	h := NewConnectHTTP1HandlerWithOptions(Services{Notice: notice}, ConnectHTTP1Options{
		SettingsLocaleProvider: func(context.Context) string { return "zh-CN" },
	})

	var reqBuf bytes.Buffer
	_ = writeConnectEnvelopeFrame(&reqBuf, connectFlagData, []byte("{}"))

	req := httptest.NewRequest(http.MethodPost, "/verdor.core.v1.NoticeService/WatchNotices", &reqBuf)
	req.Header.Set("Content-Type", connectContentTypeStreamJSON)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("stream http status=%d, want 200", rec.Code)
	}
	if notice.lastLocale != "zh-CN" {
		t.Fatalf("notice.lastLocale=%q, want zh-CN", notice.lastLocale)
	}

	raw := rec.Body.Bytes()
	if len(raw) < connectEnvelopeHeaderLen {
		t.Fatalf("response too short: %d bytes", len(raw))
	}
	if raw[0] != connectFlagEndStream {
		t.Fatalf("flags=0x%02x, want 0x%02x", raw[0], connectFlagEndStream)
	}
	payloadLen := binary.BigEndian.Uint32(raw[1:5])
	payload := raw[5 : 5+payloadLen]

	var endBody connectEndStreamBody
	if err := json.Unmarshal(payload, &endBody); err != nil {
		t.Fatalf("unmarshal end-stream body: %v", err)
	}
	if endBody.Error == nil || endBody.Error.Code != "failed_precondition" {
		t.Fatalf("unexpected end-stream error: %+v", endBody.Error)
	}
	if len(endBody.Error.Details) != 2 {
		t.Fatalf("expected 2 details (ErrorInfo + enriched LocalizedMessage), got %d: %+v", len(endBody.Error.Details), endBody.Error.Details)
	}
	var gotReason, gotLocMsg string
	for _, d := range endBody.Error.Details {
		b, err := base64.RawStdEncoding.DecodeString(d.Value)
		if err != nil {
			t.Fatalf("decode detail %s: %v", d.Type, err)
		}
		switch d.Type {
		case "google.rpc.ErrorInfo":
			var ei errdetails.ErrorInfo
			_ = proto.Unmarshal(b, &ei)
			gotReason = ei.GetReason()
		case "google.rpc.LocalizedMessage":
			var lm errdetails.LocalizedMessage
			_ = proto.Unmarshal(b, &lm)
			gotLocMsg = lm.GetMessage()
		}
	}
	if gotReason != string(contracts.ReasonWorktreeDirty) {
		t.Fatalf("reason=%q, want %q", gotReason, contracts.ReasonWorktreeDirty)
	}
	if !strings.Contains(gotLocMsg, "未提交") {
		t.Fatalf("expected zh-CN LocalizedMessage in EndStream frame, got %q", gotLocMsg)
	}
}
