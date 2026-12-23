package config

import (
	"context"
	"runtime"
	"strings"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func extractConfigStatusDetails(t *testing.T, err error) (codes.Code, string, *errdetails.ErrorInfo, *errdetails.LocalizedMessage, *errdetails.BadRequest) {
	t.Helper()
	if err == nil {
		t.Fatal("expected non-nil error")
	}
	st, ok := status.FromError(err)
	if !ok {
		t.Fatalf("expected gRPC status error, got %T (%v)", err, err)
	}
	var (
		info   *errdetails.ErrorInfo
		locMsg *errdetails.LocalizedMessage
		badReq *errdetails.BadRequest
	)
	for _, d := range st.Details() {
		switch typed := d.(type) {
		case *errdetails.ErrorInfo:
			info = typed
		case *errdetails.LocalizedMessage:
			locMsg = typed
		case *errdetails.BadRequest:
			badReq = typed
		}
	}
	return st.Code(), st.Message(), info, locMsg, badReq
}

func TestConfigValidationStructuredErrors_BilingualAndFieldViolations(t *testing.T) {
	mgr := newTestManager(t)
	handler := NewConfigServiceHandler(mgr, nil)

	for _, loc := range []struct {
		header     string
		wantLocale string
	}{
		{header: "zh-CN", wantLocale: "zh-CN"},
		{header: "en-US", wantLocale: "en-US"},
	} {
		t.Run(loc.wantLocale, func(t *testing.T) {
			ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(contracts.MetadataClientLocale, loc.header))

			// 1. 默认模型缺少提供商：CONFIG_DEFAULT_MODEL_MISSING_PROVIDER + default_provider FieldViolation。
			modelOnly := "gpt-4o"
			_, err := handler.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{
				DefaultModel: &modelOnly,
			})
			code, _, info, lm, br := extractConfigStatusDetails(t, err)
			if code != codes.InvalidArgument || info.GetReason() != string(contracts.ReasonConfigDefaultModelMissingProvider) {
				t.Fatalf("default_model missing provider: code=%v info=%+v", code, info)
			}
			if lm == nil || lm.GetLocale() != loc.wantLocale {
				t.Fatalf("default_model missing provider lm=%+v", lm)
			}
			if br == nil || len(br.GetFieldViolations()) != 1 || br.GetFieldViolations()[0].GetField() != "default_provider" {
				t.Fatalf("default_model missing provider br=%+v", br)
			}

			// 2. 回退检查点上限越界：CONFIG_ROLLBACK_LIMIT_OUT_OF_RANGE + max_rollback_checkpoints FieldViolation。
			tooManyRollback := uint32(contracts.MaxRollbackCheckpointsLimit + 10)
			_, err = handler.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{
				MaxRollbackCheckpoints: &tooManyRollback,
			})
			code, _, info, lm, br = extractConfigStatusDetails(t, err)
			if code != codes.InvalidArgument || info.GetReason() != string(contracts.ReasonConfigRollbackLimitOutOfRange) {
				t.Fatalf("rollback limit: code=%v info=%+v", code, info)
			}
			if info.GetMetadata()["limit"] == "" || lm == nil || lm.GetLocale() != loc.wantLocale {
				t.Fatalf("rollback limit meta/lm: meta=%+v lm=%+v", info.GetMetadata(), lm)
			}
			if br == nil || br.GetFieldViolations()[0].GetField() != "max_rollback_checkpoints" {
				t.Fatalf("rollback limit br=%+v", br)
			}

			// 3. 自动化最大并发运行数越界：CONFIG_AUTOMATION_LIMIT_OUT_OF_RANGE + automation_max_concurrent_runs FieldViolation。
			zeroRuns := uint32(0)
			_, err = handler.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{
				AutomationMaxConcurrentRuns: &zeroRuns,
			})
			code, _, info, lm, br = extractConfigStatusDetails(t, err)
			if code != codes.InvalidArgument || info.GetReason() != string(contracts.ReasonConfigAutomationLimitOutOfRange) {
				t.Fatalf("automation limit: code=%v info=%+v", code, info)
			}
			if info.GetMetadata()["limit"] == "" || lm == nil || lm.GetLocale() != loc.wantLocale {
				t.Fatalf("automation limit meta/lm: meta=%+v lm=%+v", info.GetMetadata(), lm)
			}
			if br == nil || br.GetFieldViolations()[0].GetField() != "automation_max_concurrent_runs" {
				t.Fatalf("automation limit br=%+v", br)
			}

			// 4. Socket 路径超长：CONFIG_SOCKET_PATH_TOO_LONG + socket_path FieldViolation + 无敏感绝对路径泄漏。
			longSock := "/Users/alice/" + strings.Repeat("verdor-very-long-segment/", 6) + "daemon.sock"
			leakNeedle := "/Users/alice"
			if runtime.GOOS == "windows" {
				longSock = `\\.\pipe\alice-` + strings.Repeat("verdor-very-long-segment-", 12) + "daemon"
				leakNeedle = "alice-"
			}
			_, err = handler.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{
				SocketPath: &longSock,
			})
			code, msg, info, lm, br := extractConfigStatusDetails(t, err)
			if code != codes.InvalidArgument || info.GetReason() != string(contracts.ReasonConfigSocketPathTooLong) {
				t.Fatalf("socket path too long: code=%v info=%+v", code, info)
			}
			if lm == nil || lm.GetLocale() != loc.wantLocale || br == nil || br.GetFieldViolations()[0].GetField() != "socket_path" {
				t.Fatalf("socket path too long lm/br: lm=%+v br=%+v", lm, br)
			}
			if strings.Contains(msg, leakNeedle) || strings.Contains(lm.GetMessage(), leakNeedle) {
				t.Fatalf("socket path error leaked host user path: msg=%q lm=%q", msg, lm.GetMessage())
			}

			// 5. 远端更新通道被禁止：CONFIG_REMOTE_UPDATE_FORBIDDEN + update_channel FieldViolation。
			remoteCtx := contracts.WithRequestOrigin(ctx, contracts.OriginDirectTLS)
			channel := "beta"
			_, err = handler.UpdateSettings(remoteCtx, &corev1.UpdateSettingsRequest{
				UpdateChannel: &channel,
			})
			code, _, info, lm, br = extractConfigStatusDetails(t, err)
			if code != codes.PermissionDenied || info.GetReason() != string(contracts.ReasonConfigRemoteUpdateForbidden) {
				t.Fatalf("remote update forbidden: code=%v info=%+v", code, info)
			}
			if lm == nil || lm.GetLocale() != loc.wantLocale || br == nil || br.GetFieldViolations()[0].GetField() != "update_channel" {
				t.Fatalf("remote update forbidden lm/br: lm=%+v br=%+v", lm, br)
			}
		})
	}
}
