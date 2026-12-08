package app

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc"
)

type stubRestartHandshakeNode struct {
	corev1.UnimplementedNodeServiceServer
	resp *corev1.HandshakeResponse
}

func (s *stubRestartHandshakeNode) Handshake(_ context.Context, _ *corev1.HandshakeRequest) (*corev1.HandshakeResponse, error) {
	return s.resp, nil
}

func TestVerifyRestartTargetIdentity(t *testing.T) {
	dir := t.TempDir()
	sockA := filepath.Join(dir, "a.sock")
	sockB := filepath.Join(dir, "b.sock")

	baseHS := &corev1.HandshakeResponse{
		DaemonId:    "daemon-a",
		DaemonEpoch: "epoch-a",
	}
	baseEP := &contracts.EndpointRecord{
		DaemonID:    "daemon-a",
		DaemonEpoch: "epoch-a",
		PID:         12345,
		Address:     sockA,
	}

	if err := verifyRestartTargetIdentity(baseHS, baseEP, sockA); err != nil {
		t.Fatalf("expected identical target to pass, got %v", err)
	}
	// 非规范化写法（含多余路径段）应归一化一致并通过。
	if err := verifyRestartTargetIdentity(baseHS, baseEP, filepath.Join(dir, ".", "a.sock")); err != nil {
		t.Fatalf("expected cleaned equivalent socket path to pass, got %v", err)
	}

	cases := []struct {
		name string
		hs   *corev1.HandshakeResponse
		ep   *contracts.EndpointRecord
		sock string
		want string
	}{
		{
			name: "socket_mismatch",
			hs:   baseHS,
			ep:   baseEP,
			sock: sockB,
			want: "different daemon instances",
		},
		{
			name: "daemon_id_mismatch",
			hs:   &corev1.HandshakeResponse{DaemonId: "daemon-other", DaemonEpoch: "epoch-a"},
			ep:   baseEP,
			sock: sockA,
			want: "daemon_id",
		},
		{
			name: "daemon_epoch_mismatch",
			hs:   &corev1.HandshakeResponse{DaemonId: "daemon-a", DaemonEpoch: "epoch-other"},
			ep:   baseEP,
			sock: sockA,
			want: "daemon_epoch",
		},
		{
			name: "empty_endpoint_address",
			hs:   baseHS,
			ep:   &contracts.EndpointRecord{DaemonID: "daemon-a", DaemonEpoch: "epoch-a", PID: 12345, Address: ""},
			sock: sockA,
			want: "empty socket address",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := verifyRestartTargetIdentity(tc.hs, tc.ep, tc.sock)
			if err == nil {
				t.Fatalf("case %s: expected error, got nil", tc.name)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("case %s: expected error containing %q, got %q", tc.name, tc.want, err.Error())
			}
		})
	}
}

func TestRestartRunningDaemonRejectsCrossInstanceWithoutSignaling(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix domain socket test runs on unix platforms")
	}

	shortDir, err := os.MkdirTemp("/tmp", "vrd-rst-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	defer func() { _ = os.RemoveAll(shortDir) }()

	homeDir := filepath.Join(shortDir, "home")
	if err := os.MkdirAll(homeDir, 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	cfgMgr, err := config.NewManager(config.WithHomeDir(homeDir))
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	// 启动一个真实 UDS fake NodeService，模拟 --socket 指向实例 B。
	sockB := filepath.Join(shortDir, "b.sock")
	lis, err := net.Listen("unix", sockB)
	if err != nil {
		t.Fatalf("listen unix %s: %v", sockB, err)
	}
	srv := grpc.NewServer()
	corev1.RegisterNodeServiceServer(srv, &stubRestartHandshakeNode{
		resp: &corev1.HandshakeResponse{
			DaemonId:    "daemon-b",
			DaemonEpoch: "epoch-b",
			InstallKind: corev1.DaemonInstallKind_DAEMON_INSTALL_KIND_SYSTEM_SERVICE,
		},
	})
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(func() {
		srv.Stop()
		_ = lis.Close()
	})

	// 在 --home 写入指向实例 A（另一 socket / daemon_id / epoch）的 endpoint.json。
	sockA := filepath.Join(shortDir, "a.sock")
	if err := WriteEndpointAtomic(cfgMgr.Paths().EndpointFile, contracts.EndpointRecord{
		DaemonID:    "daemon-a",
		DaemonEpoch: "epoch-a",
		PID:         999999,
		Transport:   "unix",
		Address:     sockA,
	}); err != nil {
		t.Fatalf("WriteEndpointAtomic: %v", err)
	}

	var signalCount atomic.Int32
	origTerminate := terminatePIDFn
	terminatePIDFn = func(int) error {
		signalCount.Add(1)
		return nil
	}
	t.Cleanup(func() { terminatePIDFn = origTerminate })

	// 1. --socket 指向 sockB，与 endpoint.json 的 sockA 不一致 -> 拒绝且不发信号。
	_, err = restartRunningDaemon(context.Background(), cfgMgr, homeDir, sockB, true)
	if err == nil || !strings.Contains(err.Error(), "different daemon instances") {
		t.Fatalf("expected cross-instance socket mismatch error, got %v", err)
	}
	if signalCount.Load() != 0 {
		t.Fatalf("expected 0 signals sent on socket mismatch, got %d", signalCount.Load())
	}

	// 2. 即使 endpoint.json 的 Address 恰好同为 sockB，只要 daemon_id 或 daemon_epoch 不匹配 -> 仍拒绝且不发信号。
	if err := WriteEndpointAtomic(cfgMgr.Paths().EndpointFile, contracts.EndpointRecord{
		DaemonID:    "daemon-a",
		DaemonEpoch: "epoch-b",
		PID:         999999,
		Transport:   "unix",
		Address:     sockB,
	}); err != nil {
		t.Fatalf("WriteEndpointAtomic(id mismatch): %v", err)
	}
	_, err = restartRunningDaemon(context.Background(), cfgMgr, homeDir, sockB, true)
	if err == nil || !strings.Contains(err.Error(), "daemon_id") {
		t.Fatalf("expected daemon_id mismatch error, got %v", err)
	}
	if signalCount.Load() != 0 {
		t.Fatalf("expected 0 signals sent on daemon_id mismatch, got %d", signalCount.Load())
	}

	if err := WriteEndpointAtomic(cfgMgr.Paths().EndpointFile, contracts.EndpointRecord{
		DaemonID:    "daemon-b",
		DaemonEpoch: "epoch-stale",
		PID:         999999,
		Transport:   "unix",
		Address:     sockB,
	}); err != nil {
		t.Fatalf("WriteEndpointAtomic(epoch mismatch): %v", err)
	}
	_, err = restartRunningDaemon(context.Background(), cfgMgr, homeDir, sockB, true)
	if err == nil || !strings.Contains(err.Error(), "daemon_epoch") {
		t.Fatalf("expected daemon_epoch mismatch error, got %v", err)
	}
	if signalCount.Load() != 0 {
		t.Fatalf("expected 0 signals sent on daemon_epoch mismatch, got %d", signalCount.Load())
	}
}
