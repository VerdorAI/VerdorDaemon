// Package pluginsdk provides the minimal, self-contained Go SDK for building
// external Verdor plugins (go-grpc-plugins) without depending on VerdorDaemon
// internal packages.
package pluginsdk

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	pluginv1 "github.com/zephyr-agentic/ZephyrDaemon/gen/verdor/plugin/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	// ProtocolVersion is the current verdor.plugin.v1 protocol version.
	ProtocolVersion uint32 = 1

	// HandshakePrefix is the mandatory first-line stdout prefix for go-grpc-plugins.
	HandshakePrefix = "VERDOR_PLUGIN"

	// DefaultMagicCookieValue is the default handshake cookie expected from VerdorDaemon.
	DefaultMagicCookieValue = "verdor-plugin-v1-handshake"

	// Standard environment variables injected by VerdorDaemon on launch.
	EnvMagicCookie     = "VERDOR_PLUGIN_MAGIC_COOKIE"
	EnvProtocolVersion = "VERDOR_PLUGIN_PROTOCOL_VERSION"
	EnvDataDir         = "VERDOR_PLUGIN_DATA_DIR"
	EnvSocketDir       = "VERDOR_PLUGIN_SOCKET_DIR"
	EnvTransport       = "VERDOR_PLUGIN_TRANSPORT"

	// MetadataPluginToken carries the per-session callback authentication token.
	MetadataPluginToken = "x-verdor-plugin-token"
)

// Ability identifiers matching spec/0005.
const (
	AbilityAITools      = "ai.tools@v1"
	AbilityUIRightSide  = "ui.right_side@v1"
	AbilityUISDUI       = "ui.sdui@v1"
	AbilityUIIframe     = "ui.iframe@v1"
	AbilityUITuiCanvas  = "ui.tui_canvas@v1"
	AbilityLinkCard     = "link.card@v1"
	AbilityBoardStatus  = "board.status@v1"
	AbilityHostHTTP     = "host.http@v1"
	AbilityHostSecret   = "host.secret@v1"
	AbilityHostSession  = "host.session@v1"
	AbilityHostUiEffect = "host.ui_effect@v1"
)

// ToolProvider is implemented by plugins exposing ai.tools@v1.
type ToolProvider interface {
	Tools() []*pluginv1.ToolDefinition
	CallTool(ctx context.Context, host *HostClient, req *pluginv1.CallToolRequest) (*pluginv1.CallToolResponse, error)
}

// ViewProvider is implemented by plugins exposing ui.sdui@v1.
type ViewProvider interface {
	GetView(ctx context.Context, host *HostClient, req *pluginv1.GetViewRequest) (*pluginv1.GetViewResponse, error)
	InvokeAction(ctx context.Context, host *HostClient, req *pluginv1.InvokeActionRequest) (*pluginv1.InvokeActionResponse, error)
}

// LinkCardProvider is implemented by plugins exposing link.card@v1.
type LinkCardProvider interface {
	ResolveLinkCard(ctx context.Context, host *HostClient, req *pluginv1.ResolveLinkCardRequest) (*pluginv1.ResolveLinkCardResponse, error)
}

// TuiCanvasProvider is implemented by plugins exposing ui.tui_canvas@v1.
type TuiCanvasProvider interface {
	RenderTui(ctx context.Context, host *HostClient, req *pluginv1.RenderTuiRequest) (*pluginv1.RenderTuiResponse, error)
}

// BoardStatusProvider is implemented by plugins exposing board.status@v1.
type BoardStatusProvider interface {
	GetBoardStatus(ctx context.Context, host *HostClient, req *pluginv1.GetBoardStatusRequest) (*pluginv1.GetBoardStatusResponse, error)
}

// ServeConfig configures a Verdor gRPC plugin server.
type ServeConfig struct {
	PluginID          string
	Version           string
	ProvidedAbilities []string
	UsedAbilities     []string
	MagicCookie       string

	Tools       ToolProvider
	Views       ViewProvider
	LinkCards   LinkCardProvider
	TuiCanvas   TuiCanvasProvider
	BoardStatus BoardStatusProvider

	OnHandshake func(ctx context.Context, host *HostClient, req *pluginv1.HandshakeRequest) error
	Stdout      io.Writer
	Stderr      io.Writer
}

// Server implements pluginv1.VerdorPluginServiceServer on top of ServeConfig.
type Server struct {
	pluginv1.UnimplementedVerdorPluginServiceServer

	cfg ServeConfig

	mu   sync.RWMutex
	host *HostClient
}

// NewServer creates a VerdorPluginServiceServer backed by cfg.
func NewServer(cfg ServeConfig) *Server {
	if cfg.Version == "" {
		cfg.Version = "0.1.0"
	}
	return &Server{cfg: cfg}
}

// Host returns the current HostClient established during Handshake (may be nil before Handshake).
func (s *Server) Host() *HostClient {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.host
}

// Close releases any open HostClient callback connection.
func (s *Server) Close() error {
	s.mu.Lock()
	h := s.host
	s.host = nil
	s.mu.Unlock()
	if h != nil {
		return h.Close()
	}
	return nil
}

// Handshake negotiates protocol version, abilities, tools, and establishes the reverse HostClient.
func (s *Server) Handshake(ctx context.Context, req *pluginv1.HandshakeRequest) (*pluginv1.HandshakeResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "handshake request is required")
	}
	if req.GetHostProtocolVersion() < ProtocolVersion {
		return &pluginv1.HandshakeResponse{
			PluginProtocolVersion: ProtocolVersion,
			PluginId:              s.cfg.PluginID,
			PluginVersion:         s.cfg.Version,
			Compatible:            false,
			IncompatibilityReason: fmt.Sprintf("host protocol %d < required %d; please upgrade VerdorDaemon", req.GetHostProtocolVersion(), ProtocolVersion),
		}, nil
	}

	var hostClient *HostClient
	if ep := strings.TrimSpace(req.GetHostCallbackEndpoint()); ep != "" {
		hc, err := DialHostCallback(ep, req.GetPluginToken())
		if err != nil {
			return nil, status.Errorf(codes.Internal, "dial host callback %q: %v", ep, err)
		}
		hostClient = hc
	}

	s.mu.Lock()
	prev := s.host
	s.host = hostClient
	s.mu.Unlock()
	if prev != nil {
		_ = prev.Close()
	}

	if s.cfg.OnHandshake != nil {
		if err := s.cfg.OnHandshake(ctx, hostClient, req); err != nil {
			return nil, status.Errorf(codes.FailedPrecondition, "plugin handshake hook failed: %v", err)
		}
	}

	provided := append([]string(nil), s.cfg.ProvidedAbilities...)
	if len(provided) == 0 {
		if s.cfg.Tools != nil {
			provided = append(provided, AbilityAITools)
		}
		if s.cfg.Views != nil {
			provided = append(provided, AbilityUISDUI)
		}
		if s.cfg.LinkCards != nil {
			provided = append(provided, AbilityLinkCard)
		}
		if s.cfg.TuiCanvas != nil {
			provided = append(provided, AbilityUITuiCanvas)
		}
		if s.cfg.BoardStatus != nil {
			provided = append(provided, AbilityBoardStatus)
		}
	}

	var tools []*pluginv1.ToolDefinition
	if s.cfg.Tools != nil {
		tools = s.cfg.Tools.Tools()
	}

	return &pluginv1.HandshakeResponse{
		PluginProtocolVersion: ProtocolVersion,
		PluginId:              s.cfg.PluginID,
		PluginVersion:         s.cfg.Version,
		ProvidedAbilities:     provided,
		UsedAbilities:         append([]string(nil), s.cfg.UsedAbilities...),
		Tools:                 tools,
		Compatible:            true,
	}, nil
}

// HealthCheck reports plugin liveness.
func (s *Server) HealthCheck(_ context.Context, _ *pluginv1.HealthCheckRequest) (*pluginv1.HealthCheckResponse, error) {
	return &pluginv1.HealthCheckResponse{Ok: true, Message: "ok"}, nil
}

// CallTool delegates tool execution to the registered ToolProvider.
func (s *Server) CallTool(ctx context.Context, req *pluginv1.CallToolRequest) (*pluginv1.CallToolResponse, error) {
	if s.cfg.Tools == nil {
		return nil, status.Error(codes.Unimplemented, "plugin does not provide ai.tools@v1")
	}
	return s.cfg.Tools.CallTool(ctx, s.Host(), req)
}

// GetView delegates SDUI view building to the registered ViewProvider and applies
// deterministic layout_hash / NOT_MODIFIED negotiation automatically when omitted.
func (s *Server) GetView(ctx context.Context, req *pluginv1.GetViewRequest) (*pluginv1.GetViewResponse, error) {
	if s.cfg.Views == nil {
		return nil, status.Error(codes.Unimplemented, "plugin does not provide ui.sdui@v1")
	}
	resp, err := s.cfg.Views.GetView(ctx, s.Host(), req)
	if err != nil || resp == nil {
		return resp, err
	}
	if resp.NotModified {
		return resp, nil
	}
	if resp.Document != nil {
		if resp.Document.LayoutHash == "" {
			resp.Document.LayoutHash = ComputeLayoutHash(resp.Document)
		}
		if req.GetKnownLayoutHash() != "" && req.GetKnownLayoutHash() == resp.Document.LayoutHash {
			if req.GetKnownDataRev() > 0 && req.GetKnownDataRev() == resp.Document.DataRev {
				return &pluginv1.GetViewResponse{NotModified: true}, nil
			}
			resp.LayoutUnchanged = true
			resp.Document.Root = nil
		}
	}
	return resp, nil
}

// InvokeAction delegates explicit SDUI actions to the registered ViewProvider.
func (s *Server) InvokeAction(ctx context.Context, req *pluginv1.InvokeActionRequest) (*pluginv1.InvokeActionResponse, error) {
	if s.cfg.Views == nil {
		return nil, status.Error(codes.Unimplemented, "plugin does not provide ui.sdui@v1")
	}
	resp, err := s.cfg.Views.InvokeAction(ctx, s.Host(), req)
	if err != nil || resp == nil {
		return resp, err
	}
	if resp.UpdatedDocument != nil && resp.UpdatedDocument.LayoutHash == "" {
		resp.UpdatedDocument.LayoutHash = ComputeLayoutHash(resp.UpdatedDocument)
	}
	return resp, nil
}

// RenderTui delegates differential terminal rendering to the registered TuiCanvasProvider.
func (s *Server) RenderTui(ctx context.Context, req *pluginv1.RenderTuiRequest) (*pluginv1.RenderTuiResponse, error) {
	if s.cfg.TuiCanvas == nil {
		return nil, status.Error(codes.Unimplemented, "plugin does not provide ui.tui_canvas@v1")
	}
	return s.cfg.TuiCanvas.RenderTui(ctx, s.Host(), req)
}

// ResolveLinkCard delegates URL LinkCard resolution to the registered LinkCardProvider.
func (s *Server) ResolveLinkCard(ctx context.Context, req *pluginv1.ResolveLinkCardRequest) (*pluginv1.ResolveLinkCardResponse, error) {
	if s.cfg.LinkCards == nil {
		return &pluginv1.ResolveLinkCardResponse{Matched: false}, nil
	}
	return s.cfg.LinkCards.ResolveLinkCard(ctx, s.Host(), req)
}

// GetBoardStatus delegates board status row reporting to the registered BoardStatusProvider.
func (s *Server) GetBoardStatus(ctx context.Context, req *pluginv1.GetBoardStatusRequest) (*pluginv1.GetBoardStatusResponse, error) {
	if s.cfg.BoardStatus == nil {
		return &pluginv1.GetBoardStatusResponse{}, nil
	}
	return s.cfg.BoardStatus.GetBoardStatus(ctx, s.Host(), req)
}

// FormatHandshakeLine formats the canonical first-line stdout handshake string.
func FormatHandshakeLine(transport, endpoint string) string {
	return fmt.Sprintf("%s|%d|grpc|%s|%s", HandshakePrefix, ProtocolVersion, transport, endpoint)
}

// ParseHandshakeLine parses a plugin's first stdout line into transport and endpoint.
func ParseHandshakeLine(line string) (protocolVersion uint32, transport string, endpoint string, err error) {
	parts := strings.Split(strings.TrimSpace(line), "|")
	if len(parts) != 5 || parts[0] != HandshakePrefix || parts[2] != "grpc" {
		return 0, "", "", fmt.Errorf("invalid plugin handshake line %q", line)
	}
	var ver uint32
	if _, scanErr := fmt.Sscanf(parts[1], "%d", &ver); scanErr != nil || ver == 0 {
		return 0, "", "", fmt.Errorf("invalid plugin protocol version %q", parts[1])
	}
	transport = strings.TrimSpace(parts[3])
	endpoint = strings.TrimSpace(parts[4])
	if transport == "" || endpoint == "" {
		return 0, "", "", fmt.Errorf("handshake transport and endpoint are required")
	}
	return ver, transport, endpoint, nil
}

// ComputeLayoutHash deterministically hashes the structural ViewNode skeleton
// of a ViewDocument (ignoring dynamic data_rev and state_json).
func ComputeLayoutHash(doc *pluginv1.ViewDocument) string {
	if doc == nil {
		return ""
	}
	type skeletonNode struct {
		ID           string         `json:"id"`
		Kind         string         `json:"kind"`
		Label        string         `json:"label,omitempty"`
		Tone         string         `json:"tone,omitempty"`
		Surface      string         `json:"surface,omitempty"`
		StateKey     string         `json:"state_key,omitempty"`
		VisibleWhen  string         `json:"visible_when,omitempty"`
		DisabledWhen string         `json:"disabled_when,omitempty"`
		ActionID     string         `json:"action_id,omitempty"`
		ActionKind   string         `json:"action_kind,omitempty"`
		Children     []skeletonNode `json:"children,omitempty"`
	}
	var build func(n *pluginv1.ViewNode) skeletonNode
	build = func(n *pluginv1.ViewNode) skeletonNode {
		if n == nil {
			return skeletonNode{}
		}
		out := skeletonNode{
			ID:           n.GetId(),
			Kind:         n.GetKind(),
			Label:        n.GetLabel(),
			Tone:         n.GetTone(),
			Surface:      n.GetSurface(),
			StateKey:     n.GetStateKey(),
			VisibleWhen:  n.GetVisibleWhen(),
			DisabledWhen: n.GetDisabledWhen(),
			ActionID:     n.GetActionId(),
			ActionKind:   n.GetActionKind(),
		}
		for _, ch := range n.GetChildren() {
			out.Children = append(out.Children, build(ch))
		}
		return out
	}
	payload := struct {
		ViewID string         `json:"view_id"`
		Root   skeletonNode   `json:"root"`
		Footer []skeletonNode `json:"footer,omitempty"`
	}{
		ViewID: doc.GetViewId(),
		Root:   build(doc.GetRoot()),
	}
	for _, f := range doc.GetFooterActions() {
		payload.Footer = append(payload.Footer, build(f))
	}
	raw, _ := json.Marshal(payload)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// Serve validates the magic cookie environment, binds a local listener (UDS by
// default, or loopback TCP when VERDOR_PLUGIN_TRANSPORT=tcp), emits the
// canonical stdout handshake line, and serves gRPC until SIGTERM/SIGINT.
func Serve(cfg ServeConfig) error {
	stdout := cfg.Stdout
	if stdout == nil {
		stdout = os.Stdout
	}
	stderr := cfg.Stderr
	if stderr == nil {
		stderr = os.Stderr
	}

	expectedCookie := cfg.MagicCookie
	if expectedCookie == "" {
		expectedCookie = DefaultMagicCookieValue
	}
	if os.Getenv(EnvMagicCookie) != expectedCookie {
		_, _ = fmt.Fprintln(stderr, "This binary is a Verdor plugin and must be launched by VerdorDaemon.")
		return errors.New("missing or mismatched VERDOR_PLUGIN_MAGIC_COOKIE")
	}

	transportKind := strings.ToLower(strings.TrimSpace(os.Getenv(EnvTransport)))
	if transportKind == "" {
		transportKind = "unix"
	}

	var (
		lis        net.Listener
		endpoint   string
		cleanupSock string
		err        error
	)

	switch transportKind {
	case "unix":
		sockDir := strings.TrimSpace(os.Getenv(EnvSocketDir))
		if sockDir == "" {
			sockDir = os.TempDir()
		}
		if err := os.MkdirAll(sockDir, 0o700); err != nil {
			return fmt.Errorf("create socket dir %q: %w", sockDir, err)
		}
		safeID := strings.Map(func(r rune) rune {
			if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' {
				return r
			}
			return '-'
		}, strings.ToLower(cfg.PluginID))
		if len(safeID) > 16 {
			safeID = safeID[:16]
		}
		endpoint = filepath.Join(sockDir, fmt.Sprintf("p-%s-%d.sock", safeID, os.Getpid()))
		_ = os.Remove(endpoint)
		lis, err = net.Listen("unix", endpoint)
		if err != nil {
			return fmt.Errorf("listen unix %s: %w", endpoint, err)
		}
		_ = os.Chmod(endpoint, 0o600)
		cleanupSock = endpoint
	case "tcp":
		lis, err = net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return fmt.Errorf("listen loopback tcp: %w", err)
		}
		endpoint = lis.Addr().String()
	default:
		return fmt.Errorf("unsupported VERDOR_PLUGIN_TRANSPORT %q", transportKind)
	}

	defer func() {
		_ = lis.Close()
		if cleanupSock != "" {
			_ = os.Remove(cleanupSock)
		}
	}()

	srv := NewServer(cfg)
	defer srv.Close()

	grpcServer := grpc.NewServer(
		grpc.MaxRecvMsgSize(16*1024*1024),
		grpc.MaxSendMsgSize(16*1024*1024),
	)
	pluginv1.RegisterVerdorPluginServiceServer(grpcServer, srv)

	serveErrCh := make(chan error, 1)
	go func() {
		serveErrCh <- grpcServer.Serve(lis)
	}()

	// Emit the canonical single-line handshake string on stdout.
	if _, err := fmt.Fprintln(stdout, FormatHandshakeLine(transportKind, endpoint)); err != nil {
		grpcServer.Stop()
		return fmt.Errorf("write handshake line: %w", err)
	}

	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
	defer signal.Stop(sigCh)

	select {
	case err := <-serveErrCh:
		return err
	case <-sigCh:
		done := make(chan struct{})
		go func() {
			grpcServer.GracefulStop()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			grpcServer.Stop()
		}
		return nil
	}
}
