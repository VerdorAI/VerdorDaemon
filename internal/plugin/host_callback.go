package plugin

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	pluginv1 "github.com/zephyr-agentic/ZephyrDaemon/gen/verdor/plugin/v1"
	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/preview"
	"github.com/zephyr-agentic/ZephyrDaemon/pkg/pluginsdk"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	maxCallbackHTTPBodyBytes = 4 * 1024 * 1024 // 4 MiB cap for proxied plugin HTTP responses
	defaultCallbackHTTPTimeout = 15 * time.Second
	maxCallbackHTTPRedirects   = 3
)

// NoticePublisher broadcasts plugin lifecycle, UI effects, and ViewPatch notices.
type NoticePublisher interface {
	PublishPluginStateChanged(*corev1.PluginStateChangedNotice)
	PublishPluginUiEffect(*corev1.PluginUiEffectNotice)
	PublishPluginViewPatched(*corev1.PluginViewPatchedNotice)
}

// SessionPromptSink dispatches authorized plugin session prompts into DaemonCorePool.
type SessionPromptSink interface {
	SendPluginSessionPrompt(ctx context.Context, pluginID, sessionID, prompt string, mentions []string, quoteOnly bool) (string, error)
}

// PluginSessionAuth describes the active permission context bound to one plugin token.
type PluginSessionAuth struct {
	PluginID           string
	WorkspaceRoot      string
	DataDir            string
	Manifest           *Manifest
	GrantedPermissions []string
}

func (a *PluginSessionAuth) hasAbilityAndPermission(ability, perm string) bool {
	if a == nil || a.Manifest == nil {
		return false
	}
	if !a.Manifest.HasUsedAbility(ability) {
		return false
	}
	if perm == "" {
		return true
	}
	return a.Manifest.HasPermission(perm) && slices.Contains(a.GrantedPermissions, perm)
}

// HostCallbackHub hosts HostCallbackService over a local UDS listener for gRPC plugins
// and exposes the exact same permission-guarded methods in-process for wazero WASM plugins.
type HostCallbackHub struct {
	pluginv1.UnimplementedHostCallbackServiceServer

	notices      NoticePublisher
	promptSink   SessionPromptSink
	httpClient   *http.Client
	allowPrivate bool

	mu         sync.RWMutex
	tokens     map[string]*PluginSessionAuth
	endpoint   string
	listener   net.Listener
	grpcServer *grpc.Server
	sockPath   string
}

// HostCallbackOption customizes HostCallbackHub (primarily for isolated tests).
type HostCallbackOption func(*HostCallbackHub)

// WithCallbackHTTPClientForTest overrides the HTTP client used by HttpFetch.
func WithCallbackHTTPClientForTest(client *http.Client) HostCallbackOption {
	return func(h *HostCallbackHub) {
		h.httpClient = client
	}
}

// WithCallbackAllowPrivateForTest relaxes SSRF host/IP checks for local httptest servers only.
func WithCallbackAllowPrivateForTest() HostCallbackOption {
	return func(h *HostCallbackHub) {
		h.allowPrivate = true
	}
}

// NewHostCallbackHub constructs a HostCallbackHub. Call Start(socketDir) to expose UDS gRPC.
func NewHostCallbackHub(notices NoticePublisher, promptSink SessionPromptSink, opts ...HostCallbackOption) *HostCallbackHub {
	h := &HostCallbackHub{
		notices:    notices,
		promptSink: promptSink,
		tokens:     make(map[string]*PluginSessionAuth),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(h)
		}
	}
	if h.httpClient == nil {
		h.httpClient = buildSafeCallbackHTTPClient(h.allowPrivate)
	}
	return h
}

// Start binds a local UDS socket in socketDir and begins serving HostCallbackService.
func (h *HostCallbackHub) Start(socketDir string) (string, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.endpoint != "" {
		return h.endpoint, nil
	}
	if strings.TrimSpace(socketDir) == "" {
		socketDir = os.TempDir()
	}
	if err := os.MkdirAll(socketDir, 0o700); err != nil {
		return "", fmt.Errorf("create host callback socket dir: %w", err)
	}

	var randBytes [6]byte
	_, _ = rand.Read(randBytes[:])
	sockPath := filepath.Join(socketDir, fmt.Sprintf("hc-%s.sock", hex.EncodeToString(randBytes[:])))
	_ = os.Remove(sockPath)

	lis, err := net.Listen("unix", sockPath)
	if err != nil {
		return "", fmt.Errorf("listen host callback unix %s: %w", sockPath, err)
	}
	_ = os.Chmod(sockPath, 0o600)

	srv := grpc.NewServer(
		grpc.MaxRecvMsgSize(16*1024*1024),
		grpc.MaxSendMsgSize(16*1024*1024),
	)
	pluginv1.RegisterHostCallbackServiceServer(srv, h)
	go func() {
		_ = srv.Serve(lis)
	}()

	h.listener = lis
	h.grpcServer = srv
	h.sockPath = sockPath
	h.endpoint = "unix://" + sockPath
	return h.endpoint, nil
}

// Endpoint returns the bound local callback endpoint (empty if Start was not called).
func (h *HostCallbackHub) Endpoint() string {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.endpoint
}

// Close stops the local callback server and removes its socket file.
func (h *HostCallbackHub) Close() error {
	h.mu.Lock()
	srv := h.grpcServer
	lis := h.listener
	sock := h.sockPath
	h.grpcServer = nil
	h.listener = nil
	h.sockPath = ""
	h.endpoint = ""
	h.tokens = make(map[string]*PluginSessionAuth)
	h.mu.Unlock()

	if srv != nil {
		srv.Stop()
	}
	if lis != nil {
		_ = lis.Close()
	}
	if sock != "" {
		_ = os.Remove(sock)
	}
	return nil
}

// IssueToken registers an authenticated session context and returns a random hex token.
func (h *HostCallbackHub) IssueToken(auth *PluginSessionAuth) (string, error) {
	if auth == nil || auth.Manifest == nil {
		return "", errors.New("plugin session auth requires manifest")
	}
	var raw [32]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("generate plugin token: %w", err)
	}
	tok := hex.EncodeToString(raw[:])
	cp := *auth
	cp.GrantedPermissions = append([]string(nil), auth.GrantedPermissions...)

	h.mu.Lock()
	h.tokens[tok] = &cp
	h.mu.Unlock()
	return tok, nil
}

// RevokeToken invalidates an active plugin callback token.
func (h *HostCallbackHub) RevokeToken(token string) {
	if token == "" {
		return
	}
	h.mu.Lock()
	delete(h.tokens, token)
	h.mu.Unlock()
}

func (h *HostCallbackHub) authenticateContext(ctx context.Context) (*PluginSessionAuth, error) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return nil, status.Error(codes.Unauthenticated, "missing plugin callback metadata")
	}
	vals := md.Get(pluginsdk.MetadataPluginToken)
	if len(vals) == 0 || strings.TrimSpace(vals[0]) == "" {
		return nil, status.Error(codes.Unauthenticated, "missing x-verdor-plugin-token")
	}
	h.mu.RLock()
	auth := h.tokens[vals[0]]
	h.mu.RUnlock()
	if auth == nil {
		return nil, status.Error(codes.Unauthenticated, "invalid or revoked plugin token")
	}
	return auth, nil
}

// --- gRPC HostCallbackService methods ---

func (h *HostCallbackHub) HttpFetch(ctx context.Context, req *pluginv1.HttpFetchRequest) (*pluginv1.HttpFetchResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.HttpFetchForAuth(ctx, auth, req)
}

func (h *HostCallbackHub) GetSecret(ctx context.Context, req *pluginv1.GetSecretRequest) (*pluginv1.GetSecretResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.GetSecretForAuth(ctx, auth, req)
}

func (h *HostCallbackHub) GetSetting(ctx context.Context, req *pluginv1.GetSettingRequest) (*pluginv1.GetSettingResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.GetSettingForAuth(ctx, auth, req)
}

func (h *HostCallbackHub) EmitUiEffect(ctx context.Context, req *pluginv1.EmitUiEffectRequest) (*pluginv1.EmitUiEffectResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.EmitUiEffectForAuth(ctx, auth, req)
}

func (h *HostCallbackHub) SendSessionPrompt(ctx context.Context, req *pluginv1.SendSessionPromptRequest) (*pluginv1.SendSessionPromptResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.SendSessionPromptForAuth(ctx, auth, req)
}

// --- Direct permission-guarded methods (shared by gRPC & wazero Host Functions) ---

// HttpFetchForAuth enforces host.http@v1, network:<host> allowlist, and SSRF guards.
func (h *HostCallbackHub) HttpFetchForAuth(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.HttpFetchRequest) (*pluginv1.HttpFetchResponse, error) {
	if req == nil || strings.TrimSpace(req.GetUrl()) == "" {
		return nil, status.Error(codes.InvalidArgument, "url is required")
	}
	rawURL := strings.TrimSpace(req.GetUrl())

	var (
		parsed *url.URL
		err    error
	)
	if h.allowPrivate {
		parsed, err = url.Parse(rawURL)
		if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
			return nil, status.Error(codes.InvalidArgument, "invalid http url")
		}
	} else {
		parsed, err = preview.ValidatePreviewableWebURL(rawURL)
		if err != nil {
			return nil, status.Errorf(codes.PermissionDenied, "ssrf guard blocked url: %v", err)
		}
	}

	host := strings.ToLower(parsed.Hostname())
	perm := "network:" + host
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostHTTP, perm) {
		return nil, status.Errorf(codes.PermissionDenied, "plugin %q lacks permission %q (host.http@v1)", auth.PluginID, perm)
	}

	method := strings.ToUpper(strings.TrimSpace(req.GetMethod()))
	if method == "" {
		method = http.MethodGet
	}
	switch method {
	case http.MethodGet, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete, http.MethodHead:
	default:
		return nil, status.Errorf(codes.InvalidArgument, "unsupported http method %q", method)
	}

	timeout := defaultCallbackHTTPTimeout
	if req.GetTimeoutMs() > 0 && req.GetTimeoutMs() <= 30_000 {
		timeout = time.Duration(req.GetTimeoutMs()) * time.Millisecond
	}
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	var bodyReader io.Reader
	if len(req.GetBody()) > 0 {
		bodyReader = bytes.NewReader(req.GetBody())
	}
	httpReq, err := http.NewRequestWithContext(reqCtx, method, parsed.String(), bodyReader)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "build request: %v", err)
	}
	for k, v := range req.GetHeaders() {
		if strings.EqualFold(k, "Host") {
			continue
		}
		httpReq.Header.Set(k, v)
	}

	resp, err := h.httpClient.Do(httpReq)
	if err != nil {
		return &pluginv1.HttpFetchResponse{
			StatusCode:   0,
			ErrorMessage: err.Error(),
		}, nil
	}
	defer resp.Body.Close()

	// Re-check final redirect target against network:<host> allowlist!
	if resp.Request != nil && resp.Request.URL != nil {
		finalHost := strings.ToLower(resp.Request.URL.Hostname())
		if finalHost != host {
			finalPerm := "network:" + finalHost
			if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostHTTP, finalPerm) {
				return nil, status.Errorf(codes.PermissionDenied, "redirect host %q is not in plugin network allowlist", finalHost)
			}
		}
	}

	bodyBytes, err := io.ReadAll(io.LimitReader(resp.Body, maxCallbackHTTPBodyBytes))
	if err != nil {
		return &pluginv1.HttpFetchResponse{
			StatusCode:   int32(resp.StatusCode),
			ErrorMessage: err.Error(),
		}, nil
	}

	respHeaders := make(map[string]string, len(resp.Header))
	for k, vals := range resp.Header {
		if len(vals) > 0 {
			respHeaders[strings.ToLower(k)] = strings.Join(vals, ", ")
		}
	}
	return &pluginv1.HttpFetchResponse{
		StatusCode: int32(resp.StatusCode),
		Headers:    respHeaders,
		Body:       bodyBytes,
	}, nil
}

// GetSecretForAuth reads strictly from `<plugin-data>/<plugin-id>/secrets.json` after
// verifying host.secret@v1 and `secret:<key>` permission. Never accesses daemon auth.json.
func (h *HostCallbackHub) GetSecretForAuth(_ context.Context, auth *PluginSessionAuth, req *pluginv1.GetSecretRequest) (*pluginv1.GetSecretResponse, error) {
	key := strings.TrimSpace(req.GetKey())
	if key == "" {
		return nil, status.Error(codes.InvalidArgument, "secret key is required")
	}
	perm := "secret:" + key
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostSecret, perm) {
		return nil, status.Errorf(codes.PermissionDenied, "plugin %q lacks permission %q (host.secret@v1)", auth.PluginID, perm)
	}
	if strings.TrimSpace(auth.DataDir) == "" {
		return &pluginv1.GetSecretResponse{Found: false}, nil
	}
	secretsPath := filepath.Join(auth.DataDir, "secrets.json")
	raw, err := readRegularFileNoSymlink(secretsPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return &pluginv1.GetSecretResponse{Found: false}, nil
		}
		return nil, status.Errorf(codes.Internal, "read plugin secrets: %v", err)
	}
	var m map[string]string
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, status.Errorf(codes.Internal, "parse plugin secrets: %v", err)
	}
	val, ok := m[key]
	return &pluginv1.GetSecretResponse{Found: ok, Value: val}, nil
}

// GetSettingForAuth reads a non-secret plugin setting from `<plugin-data>/<plugin-id>/settings.json`.
func (h *HostCallbackHub) GetSettingForAuth(_ context.Context, auth *PluginSessionAuth, req *pluginv1.GetSettingRequest) (*pluginv1.GetSettingResponse, error) {
	key := strings.TrimSpace(req.GetKey())
	if key == "" {
		return nil, status.Error(codes.InvalidArgument, "setting key is required")
	}
	if strings.TrimSpace(auth.DataDir) == "" {
		return &pluginv1.GetSettingResponse{Found: false}, nil
	}
	settingsPath := filepath.Join(auth.DataDir, "settings.json")
	raw, err := readRegularFileNoSymlink(settingsPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return &pluginv1.GetSettingResponse{Found: false}, nil
		}
		return nil, status.Errorf(codes.Internal, "read plugin settings: %v", err)
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, status.Errorf(codes.Internal, "parse plugin settings: %v", err)
	}
	val, ok := m[key]
	if !ok {
		return &pluginv1.GetSettingResponse{Found: false}, nil
	}
	return &pluginv1.GetSettingResponse{Found: true, ValueJson: string(val)}, nil
}

// EmitUiEffectForAuth validates host.ui_effect@v1, ui:open_tab, and rightSide.sheet.enabled
// before broadcasting PluginUiEffectNotice and optional PluginViewPatchedNotice.
func (h *HostCallbackHub) EmitUiEffectForAuth(_ context.Context, auth *PluginSessionAuth, req *pluginv1.EmitUiEffectRequest) (*pluginv1.EmitUiEffectResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "ui effect request is required")
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostUiEffect, "") {
		return nil, status.Errorf(codes.PermissionDenied, "plugin %q did not declare host.ui_effect@v1", auth.PluginID)
	}
	if req.GetOpenTab() && !auth.hasAbilityAndPermission(pluginsdk.AbilityHostUiEffect, "ui:open_tab") {
		return nil, status.Errorf(codes.PermissionDenied, "plugin %q lacks ui:open_tab permission", auth.PluginID)
	}
	if req.GetOpenSheet() {
		sheetEnabled, _, _ := auth.Manifest.EffectiveSheetConfig()
		if !sheetEnabled {
			return nil, status.Errorf(codes.PermissionDenied, "plugin %q is locked-compact and cannot open_sheet", auth.PluginID)
		}
	}

	if h.notices != nil {
		h.notices.PublishPluginUiEffect(&corev1.PluginUiEffectNotice{
			PluginId:      auth.PluginID,
			WorkspaceRoot: auth.WorkspaceRoot,
			ViewId:        req.GetViewId(),
			OpenTab:       req.GetOpenTab(),
			OpenSheet:     req.GetOpenSheet(),
			CloseSheet:    req.GetCloseSheet(),
			RefreshView:   req.GetRefreshView(),
			FocusItemId:   req.GetFocusItemId(),
			ToastMessage:  req.GetToastMessage(),
			ToastLevel:    req.GetToastLevel(),
		})
		if len(req.GetPatches()) > 0 {
			h.notices.PublishPluginViewPatched(&corev1.PluginViewPatchedNotice{
				PluginId:      auth.PluginID,
				WorkspaceRoot: auth.WorkspaceRoot,
				ViewId:        req.GetViewId(),
				Patches:       pluginViewPatchesToCore(req.GetPatches()),
			})
		}
	}
	return &pluginv1.EmitUiEffectResponse{Ok: true}, nil
}

// SendSessionPromptForAuth validates host.session@v1 and enforces session:send for active turns.
func (h *HostCallbackHub) SendSessionPromptForAuth(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.SendSessionPromptRequest) (*pluginv1.SendSessionPromptResponse, error) {
	if req == nil || strings.TrimSpace(req.GetPrompt()) == "" {
		return nil, status.Error(codes.InvalidArgument, "prompt is required")
	}
	requiredPerm := ""
	if !req.GetQuoteOnly() {
		requiredPerm = "session:send"
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostSession, requiredPerm) {
		return nil, status.Errorf(codes.PermissionDenied, "plugin %q lacks host.session@v1 / %q permission", auth.PluginID, requiredPerm)
	}
	if h.promptSink == nil {
		return &pluginv1.SendSessionPromptResponse{
			Ok:           false,
			ErrorMessage: "session prompt sink unavailable",
		}, nil
	}
	turnID, err := h.promptSink.SendPluginSessionPrompt(
		ctx,
		auth.PluginID,
		strings.TrimSpace(req.GetSessionId()),
		req.GetPrompt(),
		req.GetMentions(),
		req.GetQuoteOnly(),
	)
	if err != nil {
		return &pluginv1.SendSessionPromptResponse{
			Ok:           false,
			ErrorMessage: err.Error(),
		}, nil
	}
	return &pluginv1.SendSessionPromptResponse{
		Ok:     true,
		TurnId: turnID,
	}, nil
}

func readRegularFileNoSymlink(path string) ([]byte, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return nil, errors.New("file must be a regular non-symlink file")
	}
	return os.ReadFile(path)
}

func buildSafeCallbackHTTPClient(allowPrivate bool) *http.Client {
	dialer := &net.Dialer{Timeout: 8 * time.Second, KeepAlive: 30 * time.Second}
	tr := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		MaxIdleConns:          16,
		IdleConnTimeout:       30 * time.Second,
		TLSHandshakeTimeout:   8 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			if allowPrivate {
				return dialer.DialContext(ctx, network, addr)
			}
			host, port, err := net.SplitHostPort(addr)
			if err != nil {
				return nil, err
			}
			ips, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
			if err != nil {
				return nil, err
			}
			if len(ips) == 0 {
				return nil, preview.ErrInvalidHost
			}
			var safeIP netip.Addr
			for _, ip := range ips {
				if preview.IsBlockedIP(ip) {
					return nil, preview.ErrBlockedIP
				}
				if !safeIP.IsValid() {
					safeIP = ip
				}
			}
			return dialer.DialContext(ctx, network, net.JoinHostPort(safeIP.String(), port))
		},
	}
	return &http.Client{
		Transport: tr,
		Timeout:   defaultCallbackHTTPTimeout,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= maxCallbackHTTPRedirects {
				return preview.ErrTooManyRedirects
			}
			if !allowPrivate {
				if _, err := preview.ValidatePreviewableWebURL(req.URL.String()); err != nil {
					return err
				}
			}
			return nil
		},
	}
}
