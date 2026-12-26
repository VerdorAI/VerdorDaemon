package github

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// RFC 8628 GitHub OAuth Device Flow 与 host.auth@v1 认证闭环（spec/0005 §4.4、design/0078 §6.3）
// ==============================

const (
	// DefaultGitHubOAuthClientID 为内置 GitHub OAuth App 的默认公开 Client ID 占位常量；
	// 发版前保持空串，运行时按 `oauth_client_id` 设置 → `VERDOR_GITHUB_OAUTH_CLIENT_ID` 环境变量 → 本常量顺序解析。
	DefaultGitHubOAuthClientID = ""

	settingOAuthClientIDKey = "oauth_client_id"
	secretGitHubTokenKey    = "github_token"
	defaultDeviceScope      = "repo read:user"
)

type deviceAuthSession struct {
	Status          string
	Host            string
	UserCode        string
	VerificationURI string
	ExpiresAt       time.Time
	IntervalSec     int
	Message         string
	cancel          context.CancelFunc
	seq             uint64
}

type deviceAuthSnapshot struct {
	Visible         bool
	Status          string
	Host            string
	UserCode        string
	VerificationURI string
	ExpiresInSec    int
	IntervalSec     int
	Message         string
}

type deviceCodeHTTPResponse struct {
	DeviceCode              string `json:"device_code"`
	UserCode                string `json:"user_code"`
	VerificationURI         string `json:"verification_uri"`
	VerificationURIComplete string `json:"verification_uri_complete"`
	ExpiresIn               int    `json:"expires_in"`
	Interval                int    `json:"interval"`
	Error                   string `json:"error"`
	ErrorDescription        string `json:"error_description"`
}

type deviceTokenHTTPResponse struct {
	AccessToken      string `json:"access_token"`
	TokenType        string `json:"token_type"`
	Scope            string `json:"scope"`
	Error            string `json:"error"`
	ErrorDescription string `json:"error_description"`
	Interval         int    `json:"interval"`
}

// resolveOAuthClientID 按 `1) host.Storage().GetSetting("oauth_client_id")` →
// `2) os.Getenv("VERDOR_GITHUB_OAUTH_CLIENT_ID")` → `3) DefaultGitHubOAuthClientID` 优先级解析 OAuth Client ID。
func (p *Plugin) resolveOAuthClientID(ctx context.Context, host *pluginsdk.HostClient) string {
	if host != nil {
		if raw, found, err := host.Storage().GetSetting(ctx, settingOAuthClientIDKey); err == nil && found {
			if val := parseSettingString(raw); val != "" {
				return val
			}
		}
	}
	if envVal := strings.TrimSpace(os.Getenv("VERDOR_GITHUB_OAUTH_CLIENT_ID")); envVal != "" {
		return envVal
	}
	return strings.TrimSpace(DefaultGitHubOAuthClientID)
}

func (p *Plugin) readAccountStatus(ctx context.Context, host *pluginsdk.HostClient) (bool, *pluginv1.PluginAuthAccountMeta) {
	_, hasSecret := p.readToken(ctx, host)
	if host != nil {
		if resp, err := host.Auth().GetAccount(ctx, secretGitHubTokenKey); err == nil && resp != nil && resp.GetError() == nil {
			if resp.GetConfigured() {
				return true, resp.GetAccount()
			}
		}
	}
	return hasSecret, nil
}

func (p *Plugin) currentDeviceAuthSnapshot() deviceAuthSnapshot {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.deviceAuth == nil || p.deviceAuth.Status == "" {
		return deviceAuthSnapshot{}
	}
	rem := 0
	if !p.deviceAuth.ExpiresAt.IsZero() {
		rem = max(int(time.Until(p.deviceAuth.ExpiresAt).Seconds()), 0)
	}
	return deviceAuthSnapshot{
		Visible:         true,
		Status:          p.deviceAuth.Status,
		Host:            p.deviceAuth.Host,
		UserCode:        p.deviceAuth.UserCode,
		VerificationURI: p.deviceAuth.VerificationURI,
		ExpiresInSec:    rem,
		IntervalSec:     p.deviceAuth.IntervalSec,
		Message:         p.deviceAuth.Message,
	}
}

func (p *Plugin) startDeviceFlowAction(ctx context.Context, host *pluginsdk.HostClient, loc string) (*pluginv1.InvokeActionResponse, error) {
	if host == nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "client.err_host_unavailable", nil)}, nil
	}
	ghHost := p.resolveGitHubHost(ctx, host)
	clientID := p.resolveOAuthClientID(ctx, host)

	// Client ID 为空时不崩溃，进入优雅引导态，提示用户可直接在下方填入个人访问令牌（PAT）或配置 OAuth Client ID。
	if clientID == "" {
		p.replaceDeviceAuthSession(&deviceAuthSession{
			Status:  "no_client_id",
			Host:    ghHost,
			Message: t(loc, "auth.no_client_id_hint", nil),
		})
		p.bumpDataRev()
		viewResp, _ := p.GetView(ctx, host, &pluginv1.GetViewRequest{ViewId: "main", Slot: "compact", Locale: loc})
		return &pluginv1.InvokeActionResponse{
			Ok:              true,
			UpdatedDocument: viewResp.GetDocument(),
		}, nil
	}

	form := url.Values{}
	form.Set("client_id", clientID)
	form.Set("scope", defaultDeviceScope)
	endpoint := fmt.Sprintf("https://%s/login/device/code", ghHost)

	resp, err := host.HttpFetch(ctx, &pluginv1.HttpFetchRequest{
		Method: http.MethodPost,
		Url:    endpoint,
		Headers: map[string]string{
			"Accept":       "application/json",
			"Content-Type": "application/x-www-form-urlencoded",
			"User-Agent":   githubUserAgent,
		},
		Body:      []byte(form.Encode()),
		TimeoutMs: 10000,
	})
	if err != nil {
		return &pluginv1.InvokeActionResponse{
			Ok:           false,
			ErrorMessage: t(loc, "client.err_call_failed", map[string]string{"error": err.Error()}),
		}, nil
	}
	var dc deviceCodeHTTPResponse
	if err := json.Unmarshal(resp.GetBody(), &dc); err != nil || int(resp.GetStatusCode()) >= 400 || dc.DeviceCode == "" || dc.UserCode == "" {
		msg := strings.TrimSpace(dc.ErrorDescription)
		if msg == "" {
			msg = strings.TrimSpace(dc.Error)
		}
		if msg == "" {
			msg = t(loc, "auth.err_start_failed", nil)
		}
		p.replaceDeviceAuthSession(&deviceAuthSession{
			Status:  "error",
			Host:    ghHost,
			Message: msg,
		})
		p.bumpDataRev()
		viewResp, _ := p.GetView(ctx, host, &pluginv1.GetViewRequest{ViewId: "main", Slot: "compact", Locale: loc})
		return &pluginv1.InvokeActionResponse{
			Ok:              false,
			ErrorMessage:    msg,
			UpdatedDocument: viewResp.GetDocument(),
		}, nil
	}

	intervalSec := dc.Interval
	if intervalSec <= 0 {
		intervalSec = 5
	}
	expiresIn := dc.ExpiresIn
	if expiresIn <= 0 {
		expiresIn = 900
	}
	verifyURI := strings.TrimSpace(dc.VerificationURI)
	if verifyURI == "" {
		verifyURI = fmt.Sprintf("https://%s/login/device", ghHost)
	}

	pollCtx, cancel := context.WithCancel(context.Background())
	pollCtx = pluginsdk.WithLocale(pollCtx, loc)
	sess := &deviceAuthSession{
		Status:          "pending",
		Host:            ghHost,
		UserCode:        dc.UserCode,
		VerificationURI: verifyURI,
		ExpiresAt:       time.Now().Add(time.Duration(expiresIn) * time.Second),
		IntervalSec:     intervalSec,
		Message:         t(loc, "auth.pending_hint", nil),
		cancel:          cancel,
	}
	seq := p.replaceDeviceAuthSession(sess)
	go p.pollDeviceFlow(pollCtx, host, loc, ghHost, clientID, dc.DeviceCode, sess.ExpiresAt, intervalSec, seq)

	p.bumpDataRev()
	viewResp, _ := p.GetView(ctx, host, &pluginv1.GetViewRequest{ViewId: "main", Slot: "compact", Locale: loc})
	return &pluginv1.InvokeActionResponse{
		Ok:              true,
		UpdatedDocument: viewResp.GetDocument(),
	}, nil
}

func (p *Plugin) replaceDeviceAuthSession(next *deviceAuthSession) uint64 {
	var prevCancel context.CancelFunc
	p.mu.Lock()
	if p.deviceAuth != nil && p.deviceAuth.cancel != nil {
		prevCancel = p.deviceAuth.cancel
	}
	p.deviceAuthSeq++
	seq := p.deviceAuthSeq
	if next != nil {
		next.seq = seq
	}
	p.deviceAuth = next
	p.mu.Unlock()
	if prevCancel != nil {
		prevCancel()
	}
	return seq
}

func (p *Plugin) pollDeviceFlow(
	ctx context.Context,
	host *pluginsdk.HostClient,
	loc, ghHost, clientID, deviceCode string,
	expiresAt time.Time,
	initialIntervalSec int,
	seq uint64,
) {
	intervalSec := max(initialIntervalSec, 1)
	tokenEndpoint := fmt.Sprintf("https://%s/login/oauth/access_token", ghHost)

	for {
		waitDur := p.computeDevicePollWait(intervalSec)
		timer := time.NewTimer(waitDur)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}

		if time.Now().After(expiresAt) {
			p.finishDeviceAuthWithStatus(ctx, host, seq, "expired", t(loc, "auth.expired_hint", nil))
			return
		}

		form := url.Values{}
		form.Set("client_id", clientID)
		form.Set("device_code", deviceCode)
		form.Set("grant_type", "urn:ietf:params:oauth:grant-type:device_code")

		resp, err := host.HttpFetch(ctx, &pluginv1.HttpFetchRequest{
			Method: http.MethodPost,
			Url:    tokenEndpoint,
			Headers: map[string]string{
				"Accept":       "application/json",
				"Content-Type": "application/x-www-form-urlencoded",
				"User-Agent":   githubUserAgent,
			},
			Body:      []byte(form.Encode()),
			TimeoutMs: 10000,
		})
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			continue
		}

		statusCode := int(resp.GetStatusCode())
		if statusCode >= http.StatusInternalServerError || statusCode == http.StatusTooManyRequests || statusCode == 0 {
			if statusCode == http.StatusTooManyRequests {
				intervalSec = min(intervalSec+5, 60)
			} else {
				intervalSec = min(intervalSec+2, 30)
			}
			continue
		}

		var tokResp deviceTokenHTTPResponse
		if json.Unmarshal(resp.GetBody(), &tokResp) != nil {
			continue
		}

		if accessToken := strings.TrimSpace(tokResp.AccessToken); accessToken != "" {
			p.completeDeviceFlowToken(ctx, host, loc, ghHost, accessToken, tokResp.Scope, seq)
			return
		}

		errCode := strings.TrimSpace(tokResp.Error)
		if errCode == "" && (statusCode < 200 || statusCode >= 300) {
			intervalSec = min(intervalSec+2, 30)
			continue
		}

		switch errCode {
		case "authorization_pending":
			continue
		case "slow_down":
			if tokResp.Interval > intervalSec {
				intervalSec = tokResp.Interval
			} else {
				intervalSec += 5
			}
			p.mu.Lock()
			if p.deviceAuth != nil && p.deviceAuth.seq == seq {
				p.deviceAuth.IntervalSec = intervalSec
			}
			p.mu.Unlock()
		case "expired_token":
			p.finishDeviceAuthWithStatus(ctx, host, seq, "expired", t(loc, "auth.expired_hint", nil))
			return
		case "access_denied":
			p.finishDeviceAuthWithStatus(ctx, host, seq, "denied", t(loc, "auth.denied_hint", nil))
			return
		default:
			msg := strings.TrimSpace(tokResp.ErrorDescription)
			if msg == "" {
				msg = t(loc, "auth.err_start_failed", nil)
			}
			p.finishDeviceAuthWithStatus(ctx, host, seq, "error", msg)
			return
		}
	}
}

func (p *Plugin) computeDevicePollWait(intervalSec int) time.Duration {
	p.mu.Lock()
	base := p.devicePollBaseInterval
	p.mu.Unlock()
	if base > 0 {
		return time.Duration(max(intervalSec, 1)) * base
	}
	return time.Duration(max(intervalSec, 5)) * time.Second
}

func (p *Plugin) completeDeviceFlowToken(ctx context.Context, host *pluginsdk.HostClient, loc, ghHost, accessToken, rawScope string, seq uint64) {
	p.mu.Lock()
	validSeq := p.deviceAuth != nil && p.deviceAuth.seq == seq
	p.mu.Unlock()
	if !validSeq || ctx.Err() != nil {
		return
	}

	var login, displayName string
	var scopes []string
	if user, headerScopes, err := p.fetchAuthenticatedUserWithToken(ctx, host, ghHost, accessToken); err == nil && user != nil {
		login = strings.TrimSpace(user.Login)
		displayName = strings.TrimSpace(user.Name)
		scopes = headerScopes
	}
	if len(scopes) == 0 && strings.TrimSpace(rawScope) != "" {
		for _, part := range strings.FieldsFunc(rawScope, func(r rune) bool { return r == ',' || r == ' ' }) {
			if s := strings.TrimSpace(part); s != "" {
				scopes = append(scopes, s)
			}
		}
	}

	meta := &pluginv1.PluginAuthAccountMeta{
		Provider:      "github",
		Host:          ghHost,
		AccountLogin:  login,
		DisplayName:   displayName,
		AuthMethod:    "oauth_device",
		Scopes:        scopes,
		UpdatedUnixMs: time.Now().UnixMilli(),
	}
	saveResp, err := host.Auth().SaveAccount(ctx, secretGitHubTokenKey, accessToken, meta)
	if err != nil || (saveResp != nil && !saveResp.GetOk()) {
		errMsg := t(loc, "auth.err_save_failed", nil)
		if saveResp != nil && saveResp.GetError() != nil && saveResp.GetError().GetMessage() != "" {
			errMsg = saveResp.GetError().GetMessage()
		}
		p.finishDeviceAuthWithStatus(ctx, host, seq, "error", errMsg)
		return
	}

	p.mu.Lock()
	if p.deviceAuth != nil && p.deviceAuth.seq == seq {
		p.deviceAuth = nil
	}
	p.mu.Unlock()

	p.invalidateHTTPCache()
	p.bumpDataRev()
	toast := t(loc, "auth.toast_connected_generic", nil)
	if login != "" {
		toast = t(loc, "auth.toast_connected", map[string]string{"login": login})
	}
	_ = host.EmitUiEffect(ctx, &pluginv1.EmitUiEffectRequest{
		ViewId:       "main",
		RefreshView:  true,
		ToastMessage: toast,
		ToastLevel:   "info",
	})
}

func (p *Plugin) finishDeviceAuthWithStatus(ctx context.Context, host *pluginsdk.HostClient, seq uint64, status, message string) {
	p.mu.Lock()
	matched := p.deviceAuth != nil && p.deviceAuth.seq == seq
	if matched {
		p.deviceAuth.Status = status
		p.deviceAuth.Message = message
		p.deviceAuth.cancel = nil
	}
	p.mu.Unlock()
	if !matched {
		return
	}
	p.bumpDataRev()
	_ = host.EmitUiEffect(ctx, &pluginv1.EmitUiEffectRequest{
		ViewId:      "main",
		RefreshView: true,
	})
}

func (p *Plugin) cancelDeviceFlowAction(ctx context.Context, host *pluginsdk.HostClient, loc string) (*pluginv1.InvokeActionResponse, error) {
	p.replaceDeviceAuthSession(nil)
	p.bumpDataRev()
	viewResp, _ := p.GetView(ctx, host, &pluginv1.GetViewRequest{ViewId: "main", Slot: "compact", Locale: loc})
	return &pluginv1.InvokeActionResponse{
		Ok:              true,
		UpdatedDocument: viewResp.GetDocument(),
	}, nil
}

func (p *Plugin) saveManualPATAction(ctx context.Context, host *pluginsdk.HostClient, loc string, req *pluginv1.InvokeActionRequest) (*pluginv1.InvokeActionResponse, error) {
	if host == nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "client.err_host_unavailable", nil)}, nil
	}
	pat := extractStringField(req.GetPayloadJson(), "token", "pat", "secretValue", "value")
	if pat == "" {
		pat = extractStringField(req.GetStateJson(), "patInput", "manualPat", "token")
	}
	if pat == "" {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "auth.err_empty_pat", nil)}, nil
	}

	ghHost := p.resolveGitHubHost(ctx, host)
	user, headerScopes, err := p.fetchAuthenticatedUserWithToken(ctx, host, ghHost, pat)
	if err != nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
	}
	if user == nil || strings.TrimSpace(user.Login) == "" {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "client.err_unauthorized", nil)}, nil
	}
	login := strings.TrimSpace(user.Login)
	displayName := strings.TrimSpace(user.Name)
	scopes := headerScopes

	saveResp, err := host.Auth().SaveAccount(ctx, secretGitHubTokenKey, pat, &pluginv1.PluginAuthAccountMeta{
		Provider:      "github",
		Host:          ghHost,
		AccountLogin:  login,
		DisplayName:   displayName,
		AuthMethod:    "pat",
		Scopes:        scopes,
		UpdatedUnixMs: time.Now().UnixMilli(),
	})
	if err != nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
	}
	if saveResp != nil && !saveResp.GetOk() {
		msg := t(loc, "auth.err_save_failed", nil)
		if saveResp.GetError() != nil && saveResp.GetError().GetMessage() != "" {
			msg = saveResp.GetError().GetMessage()
		}
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: msg}, nil
	}

	p.replaceDeviceAuthSession(nil)
	p.invalidateHTTPCache()
	p.bumpDataRev()
	toast := t(loc, "auth.toast_connected_generic", nil)
	if login != "" {
		toast = t(loc, "auth.toast_connected", map[string]string{"login": login})
	}
	_ = host.EmitUiEffect(ctx, &pluginv1.EmitUiEffectRequest{
		ViewId:       "main",
		RefreshView:  true,
		ToastMessage: toast,
		ToastLevel:   "info",
	})
	viewResp, _ := p.GetView(ctx, host, &pluginv1.GetViewRequest{ViewId: "main", Slot: "compact", Locale: loc})
	return &pluginv1.InvokeActionResponse{
		Ok:              true,
		UpdatedDocument: viewResp.GetDocument(),
	}, nil
}

func (p *Plugin) disconnectAccountAction(ctx context.Context, host *pluginsdk.HostClient, loc string) (*pluginv1.InvokeActionResponse, error) {
	if host == nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "client.err_host_unavailable", nil)}, nil
	}
	p.replaceDeviceAuthSession(nil)
	clearResp, err := host.Auth().ClearAccount(ctx, secretGitHubTokenKey)
	if err != nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
	}
	if clearResp != nil && !clearResp.GetOk() && clearResp.GetError() != nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: clearResp.GetError().GetMessage()}, nil
	}
	p.invalidateHTTPCache()
	p.bumpDataRev()
	_ = host.EmitUiEffect(ctx, &pluginv1.EmitUiEffectRequest{
		ViewId:       "main",
		RefreshView:  true,
		ToastMessage: t(loc, "auth.toast_disconnected", nil),
		ToastLevel:   "info",
	})
	viewResp, _ := p.GetView(ctx, host, &pluginv1.GetViewRequest{ViewId: "main", Slot: "compact", Locale: loc})
	return &pluginv1.InvokeActionResponse{
		Ok:              true,
		UpdatedDocument: viewResp.GetDocument(),
	}, nil
}

func buildDeviceAuthCardNode(loc string, snap deviceAuthSnapshot, accountMeta *pluginv1.PluginAuthAccountMeta, defaultHost string) *pluginv1.ViewNode {
	ghHost := strings.TrimSpace(snap.Host)
	if ghHost == "" {
		ghHost = strings.TrimSpace(defaultHost)
	}
	if ghHost == "" {
		ghHost = defaultGitHubHost
	}
	var accountLogin, authMethod string
	if accountMeta != nil {
		accountLogin = strings.TrimSpace(accountMeta.GetAccountLogin())
		authMethod = strings.TrimSpace(accountMeta.GetAuthMethod())
		if strings.TrimSpace(accountMeta.GetHost()) != "" && snap.Host == "" {
			ghHost = strings.TrimSpace(accountMeta.GetHost())
		}
	}
	status := strings.TrimSpace(snap.Status)
	msg := strings.TrimSpace(snap.Message)
	if status == "" {
		if accountMeta != nil || authMethod != "" || accountLogin != "" {
			status = "connected"
			if accountLogin != "" {
				msg = t(loc, "auth.connected_hint", map[string]string{"login": accountLogin, "host": ghHost})
			} else {
				msg = t(loc, "auth.toast_connected_generic", nil)
			}
		} else {
			status = "idle"
		}
	}
	return &pluginv1.ViewNode{
		Id:       "gh-device-auth-card",
		Kind:     "device_auth_card",
		Label:    t(loc, "auth.card_title", nil),
		Text:     msg,
		ActionId: "start_device_auth",
		PropsJson: mustJSON(map[string]any{
			"provider":           "github",
			"host":               ghHost,
			"status":             status,
			"userCode":           snap.UserCode,
			"verificationUri":    snap.VerificationURI,
			"expiresInSec":       snap.ExpiresInSec,
			"intervalSec":        snap.IntervalSec,
			"message":            msg,
			"accountLogin":       accountLogin,
			"authMethod":         authMethod,
			"allowManualPat":     true,
			"patStateKey":        "patInput",
			"patPlaceholder":     t(loc, "auth.pat_placeholder", nil),
			"patToggleLabel":     t(loc, "auth.pat_toggle_label", nil),
			"patSaveLabel":       t(loc, "auth.pat_save_btn", nil),
			"copyAndOpenLabel":   t(loc, "auth.copy_and_open_btn", nil),
			"retryLabel":         t(loc, "auth.retry_btn", nil),
			"cancelLabel":        t(loc, "auth.cancel_btn", nil),
			"disconnectLabel":    t(loc, "auth.disconnect_btn", nil),
			"startActionId":      "start_device_auth",
			"copyOpenActionId":   "copy_device_code",
			"cancelActionId":     "cancel_device_auth",
			"disconnectActionId": "disconnect_auth",
			"savePatActionId":    "save_manual_pat",
		}),
	}
}
