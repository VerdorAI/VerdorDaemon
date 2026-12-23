package rpcerr

import (
	"context"
	"strings"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestToStatus_CodedErrorWithDetailsAndRedaction(t *testing.T) {
	t.Parallel()

	ce := contracts.NewCodedError(
		contracts.ErrInvalidArgument,
		contracts.ReasonProjectPathContainsVerdorRoot,
		"path /Users/alice/VerdorDesktop contains Bearer sk-ant-oat01-SECRET999",
		map[string]string{
			"target_name":      "/Users/alice/VerdorDesktop",
			"runtime_dir_name": "/Users/alice/VerdorDesktop/.verdor-dev",
			"secret":           "must_drop",
		},
	).WithViolations(
		contracts.NewFieldViolation("origin_root_path", contracts.ReasonProjectPathContainsVerdorRoot, map[string]string{
			"target_name":      "VerdorDesktop",
			"runtime_dir_name": ".verdor-dev",
		}),
	)

	ctxZh := i18n.WithLocale(context.Background(), "zh-CN")
	errZh := ToStatus(ctxZh, ce)
	st, ok := status.FromError(errZh)
	if !ok {
		t.Fatalf("expected gRPC status, got %v", errZh)
	}
	if st.Code() != codes.InvalidArgument {
		t.Fatalf("code=%v, want InvalidArgument", st.Code())
	}
	if strings.Contains(st.Message(), "SECRET999") || strings.Contains(st.Message(), "/Users/alice") {
		t.Fatalf("Status.Message leaked sensitive data: %q", st.Message())
	}

	var (
		errInfo *errdetails.ErrorInfo
		locMsg  *errdetails.LocalizedMessage
		badReq  *errdetails.BadRequest
	)
	for _, d := range st.Details() {
		switch typed := d.(type) {
		case *errdetails.ErrorInfo:
			errInfo = typed
		case *errdetails.LocalizedMessage:
			locMsg = typed
		case *errdetails.BadRequest:
			badReq = typed
		}
	}
	if errInfo == nil || errInfo.GetReason() != string(contracts.ReasonProjectPathContainsVerdorRoot) {
		t.Fatalf("unexpected ErrorInfo: %+v", errInfo)
	}
	if errInfo.GetDomain() != contracts.ErrorDomainVerdor {
		t.Fatalf("domain=%q, want %q", errInfo.GetDomain(), contracts.ErrorDomainVerdor)
	}
	if errInfo.GetMetadata()["target_name"] != "VerdorDesktop" || errInfo.GetMetadata()["runtime_dir_name"] != ".verdor-dev" {
		t.Fatalf("unexpected sanitized metadata: %+v", errInfo.GetMetadata())
	}
	if _, leaked := errInfo.GetMetadata()["secret"]; leaked {
		t.Fatal("non-whitelisted metadata key 'secret' was not dropped")
	}

	if locMsg == nil || locMsg.GetLocale() != "zh-CN" || !strings.Contains(locMsg.GetMessage(), "VerdorDesktop") || !strings.Contains(locMsg.GetMessage(), "递归循环") {
		t.Fatalf("unexpected zh-CN LocalizedMessage: %+v", locMsg)
	}

	if badReq == nil || len(badReq.GetFieldViolations()) != 1 {
		t.Fatalf("unexpected BadRequest: %+v", badReq)
	}
	fv := badReq.GetFieldViolations()[0]
	if fv.GetField() != "origin_root_path" || !strings.Contains(fv.GetDescription(), "递归循环") {
		t.Fatalf("unexpected FieldViolation: %+v", fv)
	}

	// 同一个 CodedError 在 en-US 上下文下应输出英文 LocalizedMessage。
	ctxEn := i18n.WithLocale(context.Background(), "en-US")
	stEn, _ := status.FromError(ToStatus(ctxEn, ce))
	var locEn *errdetails.LocalizedMessage
	for _, d := range stEn.Details() {
		if lm, ok := d.(*errdetails.LocalizedMessage); ok {
			locEn = lm
		}
	}
	if locEn == nil || locEn.GetLocale() != "en-US" || !strings.Contains(locEn.GetMessage(), "recursive loop") {
		t.Fatalf("unexpected en-US LocalizedMessage: %+v", locEn)
	}
}

func TestUnaryAndStreamInterceptors_InjectLocaleAndEnrichStatus(t *testing.T) {
	t.Parallel()

	// 1. 客户端携带 x-verdor-locale: zh-CN 时，拦截器不查询 settingsLocale 并自动为裸 ErrorInfo 补挂中文 LocalizedMessage。
	settingsCalled := false
	unary := UnaryServerInterceptor(func(_ context.Context) string {
		settingsCalled = true
		return "en-US"
	})

	inCtx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(contracts.MetadataClientLocale, "zh-CN"))
	var seenLocale string
	_, err := unary(inCtx, nil, &grpc.UnaryServerInfo{FullMethod: "/test/Call"}, func(ctx context.Context, _ any) (any, error) {
		seenLocale = i18n.LocaleFromContext(ctx)
		return nil, ToStatusWithoutLocale(contracts.ErrDirtyWorktree)
	})
	if settingsCalled {
		t.Fatal("settingsLocale should not be called when x-verdor-locale header is present")
	}
	if seenLocale != "zh-CN" {
		t.Fatalf("seenLocale=%q, want zh-CN", seenLocale)
	}
	st, ok := status.FromError(err)
	if !ok || st.Code() != codes.FailedPrecondition {
		t.Fatalf("unexpected status: %v", err)
	}
	var locMsg *errdetails.LocalizedMessage
	for _, d := range st.Details() {
		if lm, ok := d.(*errdetails.LocalizedMessage); ok {
			locMsg = lm
		}
	}
	if locMsg == nil || locMsg.GetLocale() != "zh-CN" || !strings.Contains(locMsg.GetMessage(), "未提交") {
		t.Fatalf("expected enriched zh-CN LocalizedMessage, got %+v", locMsg)
	}

	// 2. 流式拦截器回落 settingsLocale 并对裸 CodedError 自动编码。
	stream := StreamServerInterceptor(func(_ context.Context) string { return "zh-CN" })
	mockSS := &testServerStream{ctx: context.Background()}
	streamErr := stream(nil, mockSS, &grpc.StreamServerInfo{FullMethod: "/test/Stream"}, func(_ any, ss grpc.ServerStream) error {
		if got := i18n.LocaleFromContext(ss.Context()); got != "zh-CN" {
			t.Errorf("stream locale=%q, want zh-CN", got)
		}
		return contracts.NewCodedError(contracts.ErrNotFound, contracts.ReasonSessionNotFound, "session missing", nil)
	})
	stStream, ok := status.FromError(streamErr)
	if !ok || stStream.Code() != codes.NotFound {
		t.Fatalf("unexpected stream status: %v", streamErr)
	}
	var streamLoc *errdetails.LocalizedMessage
	for _, d := range stStream.Details() {
		if lm, ok := d.(*errdetails.LocalizedMessage); ok {
			streamLoc = lm
		}
	}
	if streamLoc == nil || streamLoc.GetLocale() != "zh-CN" || !strings.Contains(streamLoc.GetMessage(), "目标对话") {
		t.Fatalf("expected zh-CN LocalizedMessage on stream, got %+v", streamLoc)
	}
}

type testServerStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *testServerStream) Context() context.Context { return s.ctx }

func TestExtractErrorReason_CodedStatusAndSentinel(t *testing.T) {
	t.Parallel()

	ce := contracts.NewCodedError(
		contracts.ErrInvalidArgument,
		contracts.ReasonProjectPathContainsVerdorRoot,
		"self loop",
		map[string]string{
			"target_name":      "/Users/alice/VerdorDesktop",
			"runtime_dir_name": "/Users/alice/VerdorDesktop/.verdor-dev",
			"token":            "must-drop",
		},
	)
	reason, meta := ExtractErrorReason(ce)
	if reason != contracts.ReasonProjectPathContainsVerdorRoot || meta["target_name"] != "VerdorDesktop" || meta["runtime_dir_name"] != ".verdor-dev" {
		t.Fatalf("ExtractErrorReason(CodedError) = (%q, %+v)", reason, meta)
	}
	if _, leaked := meta["token"]; leaked {
		t.Fatal("non-whitelisted key leaked from ExtractErrorReason")
	}

	stErr := ToStatus(i18n.WithLocale(context.Background(), "en-US"), ce)
	reason2, meta2 := ExtractErrorReason(stErr)
	if reason2 != contracts.ReasonProjectPathContainsVerdorRoot || meta2["target_name"] != "VerdorDesktop" {
		t.Fatalf("ExtractErrorReason(gRPC status) = (%q, %+v)", reason2, meta2)
	}

	reason3, _ := ExtractErrorReason(contracts.ErrAuthRequired)
	if reason3 != contracts.ReasonSessionAuthRequired {
		t.Fatalf("ExtractErrorReason(ErrAuthRequired) = %q, want SESSION_AUTH_REQUIRED", reason3)
	}
}

func TestEnrichStatus_BareGRPCStatusGetsRedactedAndLocalized(t *testing.T) {
	t.Parallel()

	bare := status.Error(codes.InvalidArgument, "bad request with Bearer sk-ant-oat01-SECRET999")
	enriched := EnrichStatus(i18n.WithLocale(context.Background(), "en-US"), bare)
	st, ok := status.FromError(enriched)
	if !ok || st.Code() != codes.InvalidArgument {
		t.Fatalf("unexpected status: %v", enriched)
	}
	if strings.Contains(st.Message(), "SECRET999") {
		t.Fatalf("bare status message leaked secret: %q", st.Message())
	}
	var (
		errInfo *errdetails.ErrorInfo
		locMsg  *errdetails.LocalizedMessage
	)
	for _, d := range st.Details() {
		switch typed := d.(type) {
		case *errdetails.ErrorInfo:
			errInfo = typed
		case *errdetails.LocalizedMessage:
			locMsg = typed
		}
	}
	if errInfo == nil || errInfo.GetReason() != string(contracts.ReasonInvalidArgument) {
		t.Fatalf("expected INVALID_ARGUMENT ErrorInfo, got %+v", errInfo)
	}
	if locMsg == nil || locMsg.GetLocale() != "en-US" || strings.TrimSpace(locMsg.GetMessage()) == "" {
		t.Fatalf("expected en-US LocalizedMessage, got %+v", locMsg)
	}
}

func TestToStatusWithoutLocale_EnrichStatusRerendersBadRequestInRequestLocale(t *testing.T) {
	t.Parallel()

	ce := contracts.NewCodedError(
		contracts.ErrInvalidArgument,
		contracts.ReasonProjectPathContainsVerdorRoot,
		"path /Users/alice/VerdorDesktop contains .verdor-dev",
		map[string]string{
			"target_name":      "/Users/alice/VerdorDesktop",
			"runtime_dir_name": "/Users/alice/VerdorDesktop/.verdor-dev",
		},
	).WithViolations(
		contracts.NewFieldViolation("origin_root_path", contracts.ReasonProjectPathContainsVerdorRoot, map[string]string{
			"target_name":      "VerdorDesktop",
			"runtime_dir_name": ".verdor-dev",
		}),
	)

	// 1. 直接绕过拦截器读取 status.FromError 仍可获得完整兜底状态（ErrorInfo + BadRequest）。
	deferred := ToStatusWithoutLocale(ce)
	rawSt, ok := status.FromError(deferred)
	if !ok || rawSt.Code() != codes.InvalidArgument {
		t.Fatalf("expected valid fallback gRPC status, got %v", deferred)
	}
	var rawBadReq *errdetails.BadRequest
	for _, d := range rawSt.Details() {
		if br, ok := d.(*errdetails.BadRequest); ok {
			rawBadReq = br
		}
	}
	if rawBadReq == nil || len(rawBadReq.GetFieldViolations()) != 1 {
		t.Fatalf("expected fallback BadRequest before EnrichStatus, got %+v", rawBadReq)
	}

	// 2. 经 EnrichStatus(ctxZh, ...) 后，LocalizedMessage 与 BadRequest.FieldViolations 均为 zh-CN。
	ctxZh := i18n.WithLocale(context.Background(), i18n.LocaleZhCN)
	enriched := EnrichStatus(ctxZh, deferred)
	stZh, ok := status.FromError(enriched)
	if !ok || stZh.Code() != codes.InvalidArgument {
		t.Fatalf("unexpected enriched status: %v", enriched)
	}
	var (
		infoZh *errdetails.ErrorInfo
		locZh  *errdetails.LocalizedMessage
		brZh   *errdetails.BadRequest
	)
	for _, d := range stZh.Details() {
		switch typed := d.(type) {
		case *errdetails.ErrorInfo:
			infoZh = typed
		case *errdetails.LocalizedMessage:
			locZh = typed
		case *errdetails.BadRequest:
			brZh = typed
		}
	}
	if infoZh == nil || infoZh.GetReason() != string(contracts.ReasonProjectPathContainsVerdorRoot) {
		t.Fatalf("unexpected ErrorInfo: %+v", infoZh)
	}
	if locZh == nil || locZh.GetLocale() != i18n.LocaleZhCN || !strings.Contains(locZh.GetMessage(), "递归循环") {
		t.Fatalf("expected zh-CN LocalizedMessage, got %+v", locZh)
	}
	if brZh == nil || len(brZh.GetFieldViolations()) != 1 {
		t.Fatalf("expected BadRequest with 1 violation, got %+v", brZh)
	}
	fv := brZh.GetFieldViolations()[0]
	if fv.GetField() != "origin_root_path" || !strings.Contains(fv.GetDescription(), "递归循环") {
		t.Fatalf("expected zh-CN FieldViolation description, got %+v", fv)
	}
}

func TestEnrichStatus_PreservesExistingDetailsAndRedactsMessage(t *testing.T) {
	t.Parallel()

	origBadReq := &errdetails.BadRequest{
		FieldViolations: []*errdetails.BadRequest_FieldViolation{
			{Field: "workspace_root", Description: "must not be empty"},
		},
	}
	base, err := status.New(codes.InvalidArgument, "failed for /Users/alice/secret with Bearer sk-ant-oat01-SECRET999").WithDetails(origBadReq)
	if err != nil {
		t.Fatalf("WithDetails failed: %v", err)
	}

	enriched := EnrichStatus(i18n.WithLocale(context.Background(), i18n.LocaleZhCN), base.Err())
	st, ok := status.FromError(enriched)
	if !ok || st.Code() != codes.InvalidArgument {
		t.Fatalf("unexpected status: %v", enriched)
	}
	if strings.Contains(st.Message(), "SECRET999") || strings.Contains(st.Message(), "/Users/alice") {
		t.Fatalf("Status.Message was not redacted: %q", st.Message())
	}

	var (
		errInfo *errdetails.ErrorInfo
		locMsg  *errdetails.LocalizedMessage
		badReq  *errdetails.BadRequest
	)
	for _, d := range st.Details() {
		switch typed := d.(type) {
		case *errdetails.ErrorInfo:
			errInfo = typed
		case *errdetails.LocalizedMessage:
			locMsg = typed
		case *errdetails.BadRequest:
			badReq = typed
		}
	}
	if badReq == nil || len(badReq.GetFieldViolations()) != 1 ||
		badReq.GetFieldViolations()[0].GetField() != "workspace_root" ||
		badReq.GetFieldViolations()[0].GetDescription() != "must not be empty" {
		t.Fatalf("existing BadRequest was lost or altered: %+v", badReq)
	}
	if errInfo == nil || errInfo.GetReason() != string(contracts.ReasonInvalidArgument) {
		t.Fatalf("expected appended ErrorInfo, got %+v", errInfo)
	}
	if locMsg == nil || locMsg.GetLocale() != i18n.LocaleZhCN || strings.TrimSpace(locMsg.GetMessage()) == "" {
		t.Fatalf("expected appended zh-CN LocalizedMessage, got %+v", locMsg)
	}

	// 即使原始 Status 已携带 ErrorInfo 与 LocalizedMessage，敏感 Status.Message 仍须脱敏且既有 Details 完整保留。
	alreadyLoc, err := status.New(codes.InvalidArgument, "leak postgres://admin:topsecret@db.internal:5432/prod").WithDetails(
		&errdetails.ErrorInfo{Reason: string(contracts.ReasonInvalidArgument), Domain: contracts.ErrorDomainVerdor},
		&errdetails.LocalizedMessage{Locale: i18n.LocaleEnUS, Message: "Invalid input"},
		origBadReq,
	)
	if err != nil {
		t.Fatalf("WithDetails(alreadyLoc) failed: %v", err)
	}
	sanitized := EnrichStatus(i18n.WithLocale(context.Background(), i18n.LocaleEnUS), alreadyLoc.Err())
	stSan, _ := status.FromError(sanitized)
	if strings.Contains(stSan.Message(), "topsecret") {
		t.Fatalf("already-localized Status.Message leaked secret: %q", stSan.Message())
	}
	var keptBadReq bool
	for _, d := range stSan.Details() {
		if br, ok := d.(*errdetails.BadRequest); ok && len(br.GetFieldViolations()) == 1 {
			keptBadReq = true
		}
	}
	if !keptBadReq {
		t.Fatalf("existing BadRequest lost during message sanitization: %+v", stSan.Details())
	}
}
