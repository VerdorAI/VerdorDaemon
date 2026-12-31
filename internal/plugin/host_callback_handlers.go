package plugin

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path"
	"slices"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
	"github.com/VerdorAI/VerdorDaemon/internal/preview"
	"github.com/VerdorAI/VerdorDaemon/internal/redact"
	"github.com/VerdorAI/VerdorDaemon/internal/rpcerr"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 导出权限受控宿主回调处理器
// ==============================

// HttpFetchForAuth 强制校验 `host.http@v1`、`network:<host>` 白名单权限与双路径 SSRF 防护后代理执行 HTTP 请求。
//
// 除在初始请求发起前校验目标 URL 与主机权限外，若上游返回 3xx 重定向，
// 会在 CheckRedirect 阶段发送跳转请求前预先校验目标 URL 合法性与 `network:<redirectHost>` 授权，
// 并在跨源重定向时剥离 Authorization、Cookie 与 Proxy-Authorization 请求头；响应体最多读取 4 MiB。
func (h *HostCallbackHub) HttpFetchForAuth(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.HttpFetchRequest) (*pluginv1.HttpFetchResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if req == nil || strings.TrimSpace(req.GetUrl()) == "" {
		return nil, status.Error(codes.InvalidArgument, "url is required")
	}
	rawURL := strings.TrimSpace(req.GetUrl())

	h.mu.RLock()
	baseClient := h.httpClient
	allowPrivate := h.allowPrivate
	h.mu.RUnlock()

	var (
		parsed *url.URL
		err    error
	)
	if allowPrivate {
		parsed, err = url.Parse(rawURL)
		if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
			return nil, status.Error(codes.InvalidArgument, "invalid http url")
		}
	} else {
		parsed, err = netproxy.ValidatePublicWebURL(rawURL, true)
		if err != nil {
			slog.Warn("plugin host.http request blocked by ssrf url guard",
				"plugin_id", auth.PluginID,
				"error", redact.SanitizeText(netproxy.SanitizeURLError(err)),
			)
			return nil, status.Errorf(codes.PermissionDenied, "ssrf guard blocked url: %v", err)
		}
	}

	host := strings.ToLower(parsed.Hostname())
	perm := "network:" + host
	if !auth.hasNetworkHostPermission(host) {
		return nil, pluginPermissionDeniedError(ctx, auth, perm, fmt.Sprintf("plugin %q lacks permission %q (host.http@v1)", auth.PluginID, perm))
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

	// 浅拷贝共享连接池的 http.Client，将重定向权限校验与跨源敏感头剥离前置到跳转请求发出之前（design/0089 §5.2）。
	var redirectDeniedErr error
	reqClient := *baseClient
	baseCheck := baseClient.CheckRedirect
	reqClient.CheckRedirect = func(nextReq *http.Request, via []*http.Request) error {
		if len(via) > maxCallbackHTTPRedirects {
			return preview.ErrTooManyRedirects
		}
		if nextReq == nil || nextReq.URL == nil {
			return preview.ErrInvalidHost
		}
		if !allowPrivate {
			if _, vErr := netproxy.ValidatePublicWebURL(nextReq.URL.String(), true); vErr != nil {
				redirectDeniedErr = status.Errorf(codes.PermissionDenied, "ssrf guard blocked redirect url: %v", vErr)
				return redirectDeniedErr
			}
		}
		nextHost := strings.ToLower(nextReq.URL.Hostname())
		nextPerm := "network:" + nextHost
		if !auth.hasNetworkHostPermission(nextHost) {
			redirectDeniedErr = pluginPermissionDeniedError(
				ctx,
				auth,
				nextPerm,
				fmt.Sprintf("redirect host %q is not in plugin network allowlist", nextHost),
			)
			return redirectDeniedErr
		}
		if len(via) > 0 {
			first := via[0]
			prev := via[len(via)-1]
			if (first != nil && first.URL != nil && !sameOriginURL(first.URL, nextReq.URL)) ||
				(prev != nil && prev.URL != nil && !sameOriginURL(prev.URL, nextReq.URL)) {
				nextReq.Header.Del("Authorization")
				nextReq.Header.Del("Cookie")
				nextReq.Header.Del("Proxy-Authorization")
			}
		}
		if baseCheck != nil {
			return baseCheck(nextReq, via)
		}
		return nil
	}

	resp, err := reqClient.Do(httpReq)
	if err != nil {
		if redirectDeniedErr != nil {
			slog.Warn("plugin host.http redirect blocked",
				"plugin_id", auth.PluginID,
				"method", method,
				"host", host,
				"error", redact.SanitizeText(netproxy.SanitizeURLError(redirectDeniedErr)),
			)
			return nil, redirectDeniedErr
		}
		safeErrMsg := redact.SanitizeText(netproxy.SanitizeURLError(err))
		slog.Warn("plugin host.http request failed",
			"plugin_id", auth.PluginID,
			"method", method,
			"host", host,
			"ssrf_blocked", errors.Is(err, netproxy.ErrSSRFBlockedIP) || errors.Is(err, preview.ErrBlockedIP),
			"error", safeErrMsg,
		)
		return &pluginv1.HttpFetchResponse{
			StatusCode:   0,
			ErrorMessage: safeErrMsg,
		}, nil
	}
	defer resp.Body.Close()

	// 纵深防御：兜底核验最终响应请求主机仍在白名单内。
	if resp.Request != nil && resp.Request.URL != nil {
		finalHost := strings.ToLower(resp.Request.URL.Hostname())
		if finalHost != host {
			finalPerm := "network:" + finalHost
			if !auth.hasNetworkHostPermission(finalHost) {
				return nil, pluginPermissionDeniedError(
					ctx,
					auth,
					finalPerm,
					fmt.Sprintf("redirect host %q is not in plugin network allowlist", finalHost),
				)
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

// GetSecretForAuth 校验 `host.secret@v1` 与 `secret:<key>` 权限后，
// 严格从插件隔离目录 `<plugin-data>/<plugin-id>/secrets.json` 读取非符号链接常规文件中的密钥，
// 绝不读取守护进程全局 auth.json。
func (h *HostCallbackHub) GetSecretForAuth(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.GetSecretRequest) (*pluginv1.GetSecretResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	key := strings.TrimSpace(req.GetKey())
	if key == "" {
		return nil, status.Error(codes.InvalidArgument, "secret key is required")
	}
	perm := "secret:" + key
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostSecret, perm) {
		return nil, pluginPermissionDeniedError(ctx, auth, perm, fmt.Sprintf("plugin %q lacks permission %q (host.secret@v1)", auth.PluginID, perm))
	}
	if strings.TrimSpace(auth.DataDir) != "" {
		h.authMu.Lock()
		m, err := LoadPluginSecrets(auth.DataDir)
		h.authMu.Unlock()
		if err != nil {
			return nil, status.Errorf(codes.Internal, "read plugin secrets: %v", err)
		}
		if val, ok := m[key]; ok && strings.TrimSpace(val) != "" {
			return &pluginv1.GetSecretResponse{Found: true, Value: val}, nil
		}
	}
	if snap, disabled := h.resolveGHCLIAuthForPlugin(ctx, auth, key); !disabled && snap.Available && strings.TrimSpace(snap.Token) != "" {
		return &pluginv1.GetSecretResponse{Found: true, Value: snap.Token}, nil
	}
	return &pluginv1.GetSecretResponse{Found: false}, nil
}

// GetSettingForAuth 从插件隔离目录 `<plugin-data>/<plugin-id>/settings.json` 读取非敏感 JSON 配置项，
// 同时兼容新版带 CAS 版本号的 v2 信封格式与旧版纯键值 JSON 格式。
func (h *HostCallbackHub) GetSettingForAuth(_ context.Context, auth *PluginSessionAuth, req *pluginv1.GetSettingRequest) (*pluginv1.GetSettingResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	key := strings.TrimSpace(req.GetKey())
	if key == "" {
		return nil, status.Error(codes.InvalidArgument, "setting key is required")
	}
	if strings.TrimSpace(auth.DataDir) == "" {
		return &pluginv1.GetSettingResponse{Found: false}, nil
	}
	h.storageMu.Lock()
	doc, err := loadPluginSettingsDoc(auth.DataDir)
	h.storageMu.Unlock()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "read plugin settings: %v", err)
	}
	ent, ok := doc.Entries[key]
	if !ok {
		return &pluginv1.GetSettingResponse{Found: false}, nil
	}
	return &pluginv1.GetSettingResponse{Found: true, ValueJson: ent.ValueJSON}, nil
}

// EmitUiEffectForAuth 校验 `host.ui_effect@v1`、`ui:open_tab`、`ui:navigate` 与 `rightSide.sheet.enabled` 约束后，
// 向通知总线广播 [corev1.PluginUiEffectNotice] 及可选的 [corev1.PluginViewPatchedNotice]。
func (h *HostCallbackHub) EmitUiEffectForAuth(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.EmitUiEffectRequest) (*pluginv1.EmitUiEffectResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "ui effect request is required")
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostUiEffect, "") {
		return nil, pluginPermissionDeniedError(ctx, auth, pluginsdk.AbilityHostUiEffect, fmt.Sprintf("plugin %q did not declare host.ui_effect@v1", auth.PluginID))
	}
	if req.GetOpenTab() && !auth.hasAbilityAndPermission(pluginsdk.AbilityHostUiEffect, "ui:open_tab") {
		return nil, pluginPermissionDeniedError(ctx, auth, "ui:open_tab", fmt.Sprintf("plugin %q lacks ui:open_tab permission", auth.PluginID))
	}
	if req.GetOpenSheet() {
		sheetEnabled, _, _ := auth.Manifest.EffectiveSheetConfig()
		if !sheetEnabled {
			return nil, pluginPermissionDeniedError(ctx, auth, "ui:open_sheet", fmt.Sprintf("plugin %q is locked-compact and cannot open_sheet", auth.PluginID))
		}
	}

	navTarget, err := validateAndConvertNavigateTarget(ctx, auth, req.GetNavigateTarget(), true)
	if err != nil {
		return nil, err
	}

	effectSessionID := strings.TrimSpace(req.GetSessionId())
	if auth.Scope.IsDraftScope && effectSessionID != "" {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH,
			"session_id is forbidden in welcome draft scope")
	}
	if bound := strings.TrimSpace(auth.Scope.BoundSessionID); bound != "" {
		if effectSessionID != "" && effectSessionID != bound {
			return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH,
				fmt.Sprintf("ui effect session %q does not match bound invocation scope session", effectSessionID))
		}
		effectSessionID = bound
	}

	if req.GetRefreshActivation() {
		h.notifyRefreshActivation(auth.PluginID)
	}

	if h.notices != nil {
		h.notices.PublishPluginUiEffect(&corev1.PluginUiEffectNotice{
			PluginId:           auth.PluginID,
			WorkspaceRoot:      auth.WorkspaceRoot,
			ViewId:             req.GetViewId(),
			OpenTab:            req.GetOpenTab(),
			OpenSheet:          req.GetOpenSheet(),
			CloseSheet:         req.GetCloseSheet(),
			RefreshView:        req.GetRefreshView(),
			FocusItemId:        req.GetFocusItemId(),
			ToastMessage:       req.GetToastMessage(),
			ToastLevel:         req.GetToastLevel(),
			NavigateTarget:     navTarget,
			RefreshBoardStatus: req.GetRefreshBoardStatus(),
			SessionId:          effectSessionID,
			RefreshActivation:  req.GetRefreshActivation(),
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

// SendSessionPromptForAuth 校验 `host.session@v1` 能力（当 QuoteOnly 为 false 发起真实回合时额外要求 `session:send` 权限）
// 后向目标会话投递提示词。
func (h *HostCallbackHub) SendSessionPromptForAuth(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.SendSessionPromptRequest) (*pluginv1.SendSessionPromptResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if err := rejectIfDraftScope(auth); err != nil {
		return nil, err
	}
	if req == nil || strings.TrimSpace(req.GetPrompt()) == "" {
		return nil, status.Error(codes.InvalidArgument, "prompt is required")
	}
	requiredPerm := ""
	if !req.GetQuoteOnly() {
		requiredPerm = "session:send"
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostSession, requiredPerm) {
		perm := requiredPerm
		if perm == "" {
			perm = pluginsdk.AbilityHostSession
		}
		return nil, pluginPermissionDeniedError(ctx, auth, perm, fmt.Sprintf("plugin %q lacks host.session@v1 / %q permission", auth.PluginID, requiredPerm))
	}
	sessionID, scopeErr := auth.resolveSessionID(req.GetSessionId())
	if scopeErr != nil {
		return nil, scopeErr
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
		sessionID,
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

// ==============================
// 私有代理常量、文件读检与安全 HTTP 客户端
// ==============================

// 反向 HTTP 代理的默认体积、超时与重定向上限常量。
const (
	maxCallbackHTTPBodyBytes   = 4 * 1024 * 1024  // 单次代理 HTTP 响应最大读取字节数（4 MiB）
	defaultCallbackHTTPTimeout = 15 * time.Second // 代理 HTTP 请求默认超时时间
	maxCallbackHTTPRedirects   = 3                // 代理 HTTP 请求允许跟随的最大重定向跳数
)

func readRegularFileNoSymlink(path string) ([]byte, error) {
	regular, err := utility.IsRegularFileNoSymlink(path)
	if err != nil {
		return nil, err
	}
	if !regular {
		return nil, errors.New("file must be a regular non-symlink file")
	}
	return os.ReadFile(path)
}

func buildSafeCallbackHTTPClient(allowPrivate bool) *http.Client {
	return buildSafeCallbackHTTPClientWithOptions(allowPrivate, nil, nil)
}

func buildSafeCallbackHTTPClientWithOptions(allowPrivate bool, proxyMgr *netproxy.Manager, resolver netproxy.IPResolver) *http.Client {
	var tr http.RoundTripper
	if allowPrivate {
		if proxyMgr != nil {
			tr = proxyMgr.Transport(netproxy.ProfileApp, defaultCallbackHTTPTimeout)
		} else {
			tr = &http.Transport{
				MaxIdleConns:          16,
				IdleConnTimeout:       30 * time.Second,
				TLSHandshakeTimeout:   8 * time.Second,
				ExpectContinueTimeout: 1 * time.Second,
			}
		}
	} else {
		tr = netproxy.NewSSRFProtectedRoundTripper(proxyMgr, netproxy.ProfileApp, netproxy.SSRFTransportOptions{
			Timeout:               defaultCallbackHTTPTimeout,
			AllowNonStandardPorts: true,
			IsBlockedIP:           preview.IsBlockedIP,
			Resolver:              resolver,
		})
	}
	return &http.Client{
		Transport: tr,
		Timeout:   defaultCallbackHTTPTimeout,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) > maxCallbackHTTPRedirects {
				return preview.ErrTooManyRedirects
			}
			if !allowPrivate {
				if _, err := netproxy.ValidatePublicWebURL(req.URL.String(), true); err != nil {
					return err
				}
			}
			return nil
		},
	}
}

func sameOriginURL(a, b *url.URL) bool {
	if a == nil || b == nil {
		return false
	}
	schemeA := strings.ToLower(a.Scheme)
	schemeB := strings.ToLower(b.Scheme)
	if schemeA != schemeB {
		return false
	}
	if !strings.EqualFold(a.Hostname(), b.Hostname()) {
		return false
	}
	return effectivePort(schemeA, a.Port()) == effectivePort(schemeB, b.Port())
}

func effectivePort(scheme, port string) string {
	if port != "" {
		return port
	}
	if scheme == "https" {
		return "443"
	}
	if scheme == "http" {
		return "80"
	}
	return ""
}

func validateAndConvertNavigateTarget(
	ctx context.Context,
	auth *PluginSessionAuth,
	raw *pluginv1.PluginUiNavigateTarget,
	requireHostUiEffect bool,
) (*corev1.PluginUiNavigateTarget, error) {
	if raw == nil {
		return nil, nil
	}
	if auth == nil || auth.Manifest == nil {
		return nil, pluginPermissionDeniedError(ctx, auth, "ui:navigate", "plugin session auth is missing")
	}
	if requireHostUiEffect {
		if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostUiEffect, "ui:navigate") {
			return nil, pluginPermissionDeniedError(ctx, auth, "ui:navigate", fmt.Sprintf("plugin %q lacks ui:navigate permission", auth.PluginID))
		}
	} else if !auth.Manifest.HasPermission("ui:navigate") || !slices.Contains(auth.GrantedPermissions, "ui:navigate") {
		return nil, pluginPermissionDeniedError(ctx, auth, "ui:navigate", fmt.Sprintf("plugin %q lacks ui:navigate permission", auth.PluginID))
	}

	mod := strings.ToLower(strings.TrimSpace(raw.GetModule()))
	if mod != "files" && mod != "git" {
		return nil, status.Errorf(codes.InvalidArgument, "invalid navigate_target.module %q (expected files or git)", raw.GetModule())
	}

	mountID := strings.TrimSpace(raw.GetMountId())
	if mountID != "" {
		if len(auth.Scope.AllowedMountIDs) == 0 || !slices.Contains(auth.Scope.AllowedMountIDs, mountID) {
			return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH,
				fmt.Sprintf("navigate_target mount %q is outside plugin invocation scope", mountID))
		}
	}

	rawRel := strings.TrimSpace(raw.GetRelativePath())
	cleanRel := ""
	if rawRel != "" {
		if strings.ContainsRune(rawRel, '\x00') || strings.Contains(rawRel, `\`) || strings.HasPrefix(rawRel, "/") {
			return nil, status.Errorf(codes.InvalidArgument, "invalid navigate_target.relative_path %q", raw.GetRelativePath())
		}
		segs := strings.Split(rawRel, "/")
		for i, seg := range segs {
			if seg == ".." || (i == 0 && strings.Contains(seg, ":")) {
				return nil, status.Errorf(codes.InvalidArgument, "invalid navigate_target.relative_path %q", raw.GetRelativePath())
			}
		}
		cleaned := path.Clean(rawRel)
		if cleaned == ".." || strings.HasPrefix(cleaned, "../") || strings.HasPrefix(cleaned, "/") {
			return nil, status.Errorf(codes.InvalidArgument, "invalid navigate_target.relative_path %q", raw.GetRelativePath())
		}
		if cleaned != "." {
			cleanRel = cleaned
		}
	}

	return &corev1.PluginUiNavigateTarget{
		Module:       mod,
		MountId:      mountID,
		RelativePath: cleanRel,
		Line:         raw.GetLine(),
		Staged:       raw.GetStaged(),
	}, nil
}

func pluginPermissionDeniedError(ctx context.Context, auth *PluginSessionAuth, permission, fallback string) error {
	pluginID := ""
	pluginName := ""
	if auth != nil {
		pluginID = strings.TrimSpace(auth.PluginID)
		pluginName = pluginID
		if auth.Manifest != nil && strings.TrimSpace(auth.Manifest.DisplayName) != "" {
			pluginName = strings.TrimSpace(auth.Manifest.DisplayName)
		}
	}
	return rpcerr.ToStatus(ctx, contracts.NewCodedError(
		contracts.ErrPermissionDenied,
		contracts.ReasonPluginPermissionDenied,
		fallback,
		map[string]string{
			"plugin_name": pluginName,
			"plugin_id":   pluginID,
			"permission":  strings.TrimSpace(permission),
		},
	))
}
