//go:build unix

package plugin

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

type slowHelperActivationEval struct{}

func (slowHelperActivationEval) EvaluateActivation(_ context.Context, _ *pluginsdk.HostClient, req *pluginv1.EvaluateActivationRequest) (*pluginv1.EvaluateActivationResponse, error) {
	return &pluginv1.EvaluateActivationResponse{
		Active:     req.GetHasGitRepo(),
		ReasonCode: "helper_checked",
		TtlMs:      15000,
	}, nil
}

// TestGrpcColdStartHelperProcess 供 TestGrpcSupervisorDecoupledColdStartSingleFlight 作为真实外部 gRPC 插件子进程拉起。
func TestGrpcColdStartHelperProcess(t *testing.T) {
	if os.Getenv("VERDOR_TEST_GRPC_COLDSTART_HELPER") != "1" {
		return
	}
	// 故意延迟 350ms 再输出握手行，模拟慢冷启动的外部 gRPC 插件进程。
	time.Sleep(350 * time.Millisecond)
	if err := pluginsdk.Serve(pluginsdk.ServeConfig{
		PluginID:   "coldstart-grpc",
		Version:    "1.0.0",
		Activation: slowHelperActivationEval{},
	}); err != nil {
		os.Exit(2)
	}
	os.Exit(0)
}

func TestGrpcSupervisorDecoupledColdStartSingleFlight(t *testing.T) {
	sockDir := filepath.Join("/tmp", "vp-cs-"+filepath.Base(t.TempDir()))
	if err := os.MkdirAll(sockDir, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })

	// 构造零编译开销的可执行入口脚本，直接拉起当前测试二进制中的真实 gRPC 插件子进程。
	wrapperDir := t.TempDir()
	entryPath := filepath.Join(wrapperDir, "slow-plugin.sh")
	script := fmt.Sprintf("#!/bin/sh\nexport VERDOR_TEST_GRPC_COLDSTART_HELPER=1\nexec %q -test.run=^TestGrpcColdStartHelperProcess$\n", os.Args[0])
	if err := os.WriteFile(entryPath, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}

	hub := NewHostCallbackHub(nil, nil)
	defer hub.Close()

	tripCount := 0
	sup := NewGrpcSupervisor(hub, GrpcSupervisorConfig{
		SocketDir:          sockDir,
		HandshakeTimeout:   5 * time.Second,
		CrashTripThreshold: 1, // 设为 1：任何误判崩溃都会立即触发熔断，严格检验无误杀。
		CrashWindow:        time.Minute,
		OnCircuitTrip: func(_, _, _ string) {
			tripCount++
		},
	})
	defer sup.Close()

	auth := &PluginSessionAuth{
		PluginID: "coldstart-grpc",
		DataDir:  t.TempDir(),
		Manifest: &Manifest{
			SchemaVersion: 1,
			ID:            "coldstart-grpc",
			Runtime:       RuntimeConfig{Kind: "grpc", Entrypoint: entryPath},
		},
		Scope: InvocationScope{GrantRevision: 1},
	}

	// 1. 首次调用使用短超时（100ms < 子进程 350ms 握手时间），模拟动态激活 1500ms 切尾超时：
	// 必须立刻向调用方返回 DeadlineExceeded，且绝不杀死在途子进程、绝不触发崩溃熔断器！
	shortCtx, cancelShort := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancelShort()
	if _, _, err := sup.EnsureClient(shortCtx, auth, entryPath); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded on short caller ctx, got: %v", err)
	}
	if tripped, cause := sup.IsTripped("", "coldstart-grpc"); tripped || tripCount > 0 {
		t.Fatalf("short caller timeout must NOT trip circuit breaker: tripped=%v cause=%q count=%d", tripped, cause, tripCount)
	}

	// 2. 紧接着发起第二次调用（充足超时），应无缝汇合同一在途单飞握手并成功执行 EvaluateActivation。
	warmCtx, cancelWarm := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelWarm()
	client, _, err := sup.EnsureClient(warmCtx, auth, entryPath)
	if err != nil {
		t.Fatalf("second EnsureClient should attach to warmed flight and succeed, got: %v", err)
	}
	resp, err := client.EvaluateActivation(warmCtx, &pluginv1.EvaluateActivationRequest{
		Surface:     "right_side",
		ContextKind: "welcome",
		HasGitRepo:  true,
	})
	if err != nil || !resp.GetActive() || resp.GetReasonCode() != "helper_checked" {
		t.Fatalf("EvaluateActivation on warmed grpc plugin mismatch: resp=%+v err=%v", resp, err)
	}
	if tripped, _ := sup.IsTripped("", "coldstart-grpc"); tripped || tripCount > 0 {
		t.Fatalf("circuit breaker unexpectedly tripped after warm attach")
	}
}
