package daemon

import (
	"context"
	"os"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// DefaultDaemonCapabilities lists the standard runtime capabilities announced in Handshake.
var DefaultDaemonCapabilities = []string{
	"core.v1",
	"pty.v1",
	"approval.v1",
	"worktree.v1",
	"multi_harness.v1",
}

// NodeServerConfig configures NodeServer.
type NodeServerConfig struct {
	Config        contracts.ConfigManager
	Harnesses     contracts.HarnessProvider
	DaemonID      string
	DaemonEpoch   string
	Hostname      string
	DaemonVersion string
	Ephemeral     bool
	Capabilities  []string
}

// NodeServer implements corev1.NodeServiceServer.
type NodeServer struct {
	corev1.UnimplementedNodeServiceServer

	config        contracts.ConfigManager
	harnesses     contracts.HarnessProvider
	daemonID      string
	daemonEpoch   string
	hostname      string
	daemonVersion string
	ephemeral     bool
	capabilities  []string
}

// NewNodeServer constructs a NodeServer.
func NewNodeServer(cfg NodeServerConfig) *NodeServer {
	caps := cfg.Capabilities
	if len(caps) == 0 {
		caps = append([]string(nil), DefaultDaemonCapabilities...)
	}
	hostname := cfg.Hostname
	if hostname == "" {
		hostname, _ = os.Hostname()
	}
	ver := cfg.DaemonVersion
	if ver == "" {
		ver = "0.1.0-dev"
	}
	return &NodeServer{
		config:        cfg.Config,
		harnesses:     cfg.Harnesses,
		daemonID:      cfg.DaemonID,
		daemonEpoch:   cfg.DaemonEpoch,
		hostname:      hostname,
		daemonVersion: ver,
		ephemeral:     cfg.Ephemeral,
		capabilities:  caps,
	}
}

// Handshake returns daemon identity, epoch, capabilities, ephemeral mode, and version.
func (s *NodeServer) Handshake(ctx context.Context, _ *corev1.HandshakeRequest) (*corev1.HandshakeResponse, error) {
	daemonID := s.daemonID
	hostname := s.hostname
	if (daemonID == "" || hostname == "") && s.config != nil {
		if ident, err := s.config.Identity(ctx); err == nil && ident != nil {
			if daemonID == "" {
				daemonID = ident.DaemonID
			}
			if hostname == "" {
				hostname = ident.Hostname
			}
		}
	}
	return &corev1.HandshakeResponse{
		ProtocolVersion: contracts.ProtocolVersion,
		DaemonId:        daemonID,
		DaemonEpoch:     s.daemonEpoch,
		Hostname:        hostname,
		Capabilities:    append([]string(nil), s.capabilities...),
		Ephemeral:       s.ephemeral,
		DaemonVersion:   s.daemonVersion,
	}, nil
}

// ListHarnesses delegates to the configured HarnessProvider.
func (s *NodeServer) ListHarnesses(ctx context.Context, req *corev1.ListHarnessesRequest) (*corev1.ListHarnessesResponse, error) {
	if s.harnesses == nil {
		return &corev1.ListHarnessesResponse{}, nil
	}
	forceProbe := false
	if req != nil {
		forceProbe = req.GetForceProbe()
	}
	list, err := s.harnesses.ListHarnesses(ctx, forceProbe)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "list harnesses: %v", err)
	}
	return &corev1.ListHarnessesResponse{Harnesses: list}, nil
}
