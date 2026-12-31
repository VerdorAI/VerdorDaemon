package pluginsdk

import (
	"context"
	"testing"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type stubActivationEvaluator struct {
	called bool
	resp   *pluginv1.EvaluateActivationResponse
}

func (s *stubActivationEvaluator) EvaluateActivation(_ context.Context, _ *HostClient, _ *pluginv1.EvaluateActivationRequest) (*pluginv1.EvaluateActivationResponse, error) {
	s.called = true
	return s.resp, nil
}

type stubViewWithActivation struct {
	called bool
}

func (s *stubViewWithActivation) GetView(_ context.Context, _ *HostClient, _ *pluginv1.GetViewRequest) (*pluginv1.GetViewResponse, error) {
	return &pluginv1.GetViewResponse{}, nil
}

func (s *stubViewWithActivation) InvokeAction(_ context.Context, _ *HostClient, _ *pluginv1.InvokeActionRequest) (*pluginv1.InvokeActionResponse, error) {
	return &pluginv1.InvokeActionResponse{Ok: true}, nil
}

func (s *stubViewWithActivation) EvaluateActivation(_ context.Context, _ *HostClient, _ *pluginv1.EvaluateActivationRequest) (*pluginv1.EvaluateActivationResponse, error) {
	s.called = true
	return &pluginv1.EvaluateActivationResponse{Active: false, ReasonCode: "custom_check", TtlMs: 12000}, nil
}

func TestServerEvaluateActivationDispatch(t *testing.T) {
	ctx := context.Background()

	// 1. 未实现 ActivationEvaluator 时返回 codes.Unimplemented。
	plainSrv := NewServer(ServeConfig{PluginID: "plain-plugin"})
	if _, err := plainSrv.EvaluateActivation(ctx, &pluginv1.EvaluateActivationRequest{}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("expected codes.Unimplemented, got %v", err)
	}

	// 2. 显式配置 ServeConfig.Activation 时优先派发。
	explicit := &stubActivationEvaluator{
		resp: &pluginv1.EvaluateActivationResponse{Active: true, TtlMs: 15000},
	}
	viewEval := &stubViewWithActivation{}
	srvExplicit := NewServer(ServeConfig{
		PluginID:   "explicit-plugin",
		Views:      viewEval,
		Activation: explicit,
	})
	resp, err := srvExplicit.EvaluateActivation(ctx, &pluginv1.EvaluateActivationRequest{ContextKind: "welcome"})
	if err != nil || !explicit.called || viewEval.called || !resp.GetActive() || resp.GetTtlMs() != 15000 {
		t.Fatalf("explicit dispatch mismatch: resp=%+v err=%v explicit=%v view=%v", resp, err, explicit.called, viewEval.called)
	}

	// 3. ServeConfig.Activation 为 nil 时自动探测 Views 是否实现 ActivationEvaluator。
	srvFallback := NewServer(ServeConfig{
		PluginID: "fallback-plugin",
		Views:    viewEval,
	})
	resp, err = srvFallback.EvaluateActivation(ctx, &pluginv1.EvaluateActivationRequest{ContextKind: "session"})
	if err != nil || !viewEval.called || resp.GetActive() || resp.GetReasonCode() != "custom_check" {
		t.Fatalf("views fallback mismatch: resp=%+v err=%v called=%v", resp, err, viewEval.called)
	}
}

func TestStatusErrorDistinguishesFailedPreconditionFromApprovalRequired(t *testing.T) {
	fpErr := StatusError(NewPluginError(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_FAILED_PRECONDITION, "draft scope is read-only"))
	if status.Code(fpErr) != codes.FailedPrecondition {
		t.Fatalf("expected gRPC codes.FailedPrecondition, got %v", status.Code(fpErr))
	}
	fpInfo := ExtractPluginError(fpErr)
	if fpInfo.GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_FAILED_PRECONDITION {
		t.Fatalf("extracted code = %v, want FAILED_PRECONDITION", fpInfo.GetCode())
	}

	apErr := StatusError(NewPluginError(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_APPROVAL_REQUIRED, "needs approval"))
	if status.Code(apErr) != codes.FailedPrecondition {
		t.Fatalf("expected gRPC codes.FailedPrecondition for approval, got %v", status.Code(apErr))
	}
	apInfo := ExtractPluginError(apErr)
	if apInfo.GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_APPROVAL_REQUIRED {
		t.Fatalf("extracted code = %v, want APPROVAL_REQUIRED", apInfo.GetCode())
	}
}
