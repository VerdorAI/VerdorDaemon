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

// DefaultGitHubOAuthClientID 为内置 GitHub OAuth Device Flow 的默认公开 Client ID
// （默认采用 GitHub CLI 开源公共 Device Flow Client ID 以实现开箱即用；
// 运行时按 `oauth_client_id` 设置 → `VERDOR_GITHUB_OAUTH_CLIENT_ID` 环境变量 → 本变量顺序解析，亦支持编译期 -ldflags 注入）。
var DefaultGitHubOAuthClientID = "178c6fc778ccc68e1d6a"

const (
	settingOAuthClientIDKey = "oauth_client_id"
	settingGHCLIDisabledKey = "gh_cli_disabled"
	secretGitHubTokenKey    = "github_token"
	defaultDeviceScope      = "repo read:user"
)

type deviceAuthSession struct {
	Status                string
	Host                  string
	UserCode              string
	VerificationURI       string
	ExpiresAt             time.Time
	IntervalSec           int
	Message               string
	StartedWhenConfigured bool
	cancel                context.CancelFunc
	seq                   uint64
}

type deviceAuthSnapshot struct {
	Visible               bool
	Status                string
	Host                  string
	UserCode              string
	VerificationURI       string
	ExpiresInSec          int
	IntervalSec           int
	Message               string
	StartedWhenConfigured bool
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

// readCustomOAuthClientID 返回用户在插件设置中显式覆写的自定义 OAuth Client ID（未覆写时返回空串）。
func (p *Plugin) readCustomOAuthClientID(ctx context.Context, host *pluginsdk.HostClient) string {
	if host == nil {
		return ""
	}
	if raw, found, err := host.Storage().GetSetting(ctx, settingOAuthClientIDKey); err == nil && found {
		return parseSettingString(raw)
	}
	return ""
}

// resolveOAuthClientID 按 `1) host.Storage().GetSetting("oauth_client_id")` →
// `2) os.Getenv("VERDOR_GITHUB_OAUTH_CLIENT_ID")` → `3) DefaultGitHubOAuthClientID` 优先级解析 OAuth Client ID。
func (p *Plugin) resolveOAuthClientID(ctx context.Context, host *pluginsdk.HostClient) string {
	if val := p.readCustomOAuthClientID(ctx, host); val != "" {
		return val
	}
	if envVal := strings.TrimSpace(os.Getenv("VERDOR_GITHUB_OAUTH_CLIENT_ID")); envVal != "" {
		return envVal
	}
	return strings.TrimSpace(DefaultGitHubOAuthClientID)
}

func (p *Plugin) readAccountStatus(ctx context.Context, host *pluginsdk.HostClient) (bool, *pluginv1.PluginAuthAccountMeta) {
	if host != nil {
		if resp, err := host.Auth().GetAccount(ctx, secretGitHubTokenKey); err == nil && resp != nil && resp.GetError() == nil {
			if resp.GetConfigured() {
				return true, resp.GetAccount()
			}
			if meta := resp.GetAccount(); meta != nil && strings.EqualFold(strings.TrimSpace(meta.GetAuthMethod()), "gh_cli_available") {
				return false, meta
			}
		}
	}
	_, hasSecret := p.readToken(ctx, host)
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
		Visible:               true,
		Status:                p.deviceAuth.Status,
		Host:                  p.deviceAuth.Host,
		UserCode:              p.deviceAuth.UserCode,
		VerificationURI:       p.deviceAuth.VerificationURI,
		ExpiresInSec:          rem,
		IntervalSec:           p.deviceAuth.IntervalSec,
		Message:               p.deviceAuth.Message,
		StartedWhenConfigured: p.deviceAuth.StartedWhenConfigured,
	}
}

func (p *Plugin) startDeviceFlowAction(ctx context.Context, host *pluginsdk.HostClient, loc string) (*pluginv1.InvokeActionResponse, error) {
	if host == nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "client.err_host_unavailable", nil)}, nil
	}
	ghHost := p.resolveGitHubHost(ctx, host)
	alreadyConfigured, _ := p.readAccountStatus(ctx, host)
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
		p.emitDiagnosticLog(ctx, host, pluginv1.PluginLogLevel_PLUGIN_LOG_LEVEL_WARN, err.Error(), map[string]string{
			"host":   ghHost,
			"action": "start_device_auth",
		})
		friendlyMsg := t(loc, "auth.err_start_failed", nil)
		p.replaceDeviceAuthSession(&deviceAuthSession{
			Status:  "error",
			Host:    ghHost,
			Message: friendlyMsg,
		})
		p.bumpDataRev()
		viewResp, _ := p.GetView(ctx, host, &pluginv1.GetViewRequest{ViewId: "main", Slot: "compact", Locale: loc})
		return &pluginv1.InvokeActionResponse{
			Ok:              false,
			ErrorMessage:    friendlyMsg,
			UpdatedDocument: viewResp.GetDocument(),
		}, nil
	}
	if resp.GetStatusCode() == 0 && strings.TrimSpace(resp.GetErrorMessage()) != "" {
		rawMsg := strings.TrimSpace(resp.GetErrorMessage())
		p.emitDiagnosticLog(ctx, host, pluginv1.PluginLogLevel_PLUGIN_LOG_LEVEL_WARN, rawMsg, map[string]string{
			"host":   ghHost,
			"action": "start_device_auth",
		})
		// 遵守 spec/0007 L0-L2 文案约束：底层网络/SSRF 英文报错仅记 L3 诊断日志，界面正文与 Toast 返回自然本地化提示。
		friendlyMsg := t(loc, "auth.err_start_failed", nil)
		p.replaceDeviceAuthSession(&deviceAuthSession{
			Status:  "error",
			Host:    ghHost,
			Message: friendlyMsg,
		})
		p.bumpDataRev()
		viewResp, _ := p.GetView(ctx, host, &pluginv1.GetViewRequest{ViewId: "main", Slot: "compact", Locale: loc})
		return &pluginv1.InvokeActionResponse{
			Ok:              false,
			ErrorMessage:    friendlyMsg,
			UpdatedDocument: viewResp.GetDocument(),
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
		Status:                "pending",
		Host:                  ghHost,
		UserCode:              dc.UserCode,
		VerificationURI:       verifyURI,
		ExpiresAt:             time.Now().Add(time.Duration(expiresIn) * time.Second),
		IntervalSec:           intervalSec,
		Message:               t(loc, "auth.pending_hint", nil),
		StartedWhenConfigured: alreadyConfigured,
		cancel:                cancel,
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

	var login, displayName, avatarURL string
	var scopes []string
	if user, headerScopes, err := p.fetchAuthenticatedUserWithToken(ctx, host, ghHost, accessToken); err == nil && user != nil {
		login = strings.TrimSpace(user.Login)
		displayName = strings.TrimSpace(user.Name)
		avatarURL = strings.TrimSpace(user.AvatarURL)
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
	if login != "" && avatarURL != "" {
		p.cacheAccountAvatar(ctx, host, ghHost, login, avatarURL)
	}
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
	if login != "" && strings.TrimSpace(user.AvatarURL) != "" {
		p.cacheAccountAvatar(ctx, host, ghHost, login, user.AvatarURL)
	}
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
	prevConfigured, prevMeta := p.readAccountStatus(ctx, host)
	prevHost := p.resolveGitHubHost(ctx, host)
	prevLogin := ""
	if prevConfigured && prevMeta != nil {
		if h := strings.TrimSpace(prevMeta.GetHost()); h != "" {
			prevHost = h
		}
		prevLogin = strings.TrimSpace(prevMeta.GetAccountLogin())
	}
	p.replaceDeviceAuthSession(nil)
	clearResp, err := host.Auth().ClearAccount(ctx, secretGitHubTokenKey)
	if err != nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
	}
	if clearResp != nil && !clearResp.GetOk() && clearResp.GetError() != nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: clearResp.GetError().GetMessage()}, nil
	}
	if prevLogin == "" {
		prevLogin = p.lookupAccountLoginCached(ctx, host, prevHost)
	}
	if prevLogin != "" {
		p.clearAccountAvatar(ctx, host, prevHost, prevLogin)
	}
	p.clearAccountLogin(ctx, host, prevHost)
	// 显式禁用宿主机 gh 自动复用，避免用户点击「断开连接」后立刻被本机 gh 弹回已连接态。
	_, _ = host.Storage().SetSetting(ctx, &pluginv1.SetSettingRequest{
		Key:       settingGHCLIDisabledKey,
		ValueJson: "true",
	})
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

func (p *Plugin) useGHCLIAuthAction(ctx context.Context, host *pluginsdk.HostClient, loc string) (*pluginv1.InvokeActionResponse, error) {
	if host == nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "client.err_host_unavailable", nil)}, nil
	}
	p.replaceDeviceAuthSession(nil)
	// 先清除隔离区覆盖凭据，再重新启用宿主机 gh 自动读取。
	_, _ = host.Auth().ClearAccount(ctx, secretGitHubTokenKey)
	if _, err := host.Storage().SetSetting(ctx, &pluginv1.SetSettingRequest{
		Key:       settingGHCLIDisabledKey,
		ValueJson: "false",
	}); err != nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
	}

	configured, meta := p.readAccountStatus(ctx, host)
	if !configured {
		p.invalidateHTTPCache()
		p.bumpDataRev()
		viewResp, _ := p.GetView(ctx, host, &pluginv1.GetViewRequest{ViewId: "main", Slot: "compact", Locale: loc})
		return &pluginv1.InvokeActionResponse{
			Ok:              false,
			ErrorMessage:    t(loc, "auth.err_gh_cli_unavailable", nil),
			UpdatedDocument: viewResp.GetDocument(),
		}, nil
	}

	p.invalidateHTTPCache()
	// 本机 gh 复用路径默认无 /user 请求，此处在短超时内可失败降级补全账号头像。
	_ = p.resolveCurrentAccountAvatar(ctx, host)
	p.bumpDataRev()
	login := ""
	if meta != nil {
		login = strings.TrimSpace(meta.GetAccountLogin())
	}
	toast := t(loc, "auth.toast_gh_cli_connected_generic", nil)
	if login != "" {
		toast = t(loc, "auth.toast_gh_cli_connected", map[string]string{"login": login})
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

func (p *Plugin) saveOAuthClientIDAction(ctx context.Context, host *pluginsdk.HostClient, loc string, req *pluginv1.InvokeActionRequest) (*pluginv1.InvokeActionResponse, error) {
	if host == nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "client.err_host_unavailable", nil)}, nil
	}
	clientID := extractStringField(req.GetPayloadJson(), "clientId", "oauthClientId", "value")
	if clientID == "" {
		clientID = extractStringField(req.GetStateJson(), "oauthClientIdInput", "oauthClientId")
	}
	var err error
	toast := t(loc, "auth.toast_oauth_client_saved", nil)
	if clientID == "" {
		_, err = host.Storage().DeleteSetting(ctx, &pluginv1.DeleteSettingRequest{Key: settingOAuthClientIDKey})
		toast = t(loc, "auth.toast_oauth_client_reset", nil)
	} else {
		raw, _ := json.Marshal(clientID)
		_, err = host.Storage().SetSetting(ctx, &pluginv1.SetSettingRequest{
			Key:       settingOAuthClientIDKey,
			ValueJson: string(raw),
		})
	}
	if err != nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
	}
	p.replaceDeviceAuthSession(nil)
	p.bumpDataRev()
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

// saveGitHubHostAction 保存自建 GitHub Enterprise 主机名；输入空串或默认 "github.com" 时自动删除
// `github_host` 设置键，防止静态激活规则分支 2 将所有非 GitHub 仓库误判为可激活（design/0102）。
func (p *Plugin) saveGitHubHostAction(ctx context.Context, host *pluginsdk.HostClient, loc string, req *pluginv1.InvokeActionRequest) (*pluginv1.InvokeActionResponse, error) {
	if host == nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "client.err_host_unavailable", nil)}, nil
	}
	rawHost := extractStringField(req.GetPayloadJson(), "host", "githubHost", "github_host", "value")
	if rawHost == "" {
		rawHost = extractStringField(req.GetStateJson(), "githubHostInput", "githubHost", "github_host")
	}
	normHost := ""
	if strings.TrimSpace(rawHost) != "" {
		normHost = normalizeGitHubHostname(rawHost)
	}

	var err error
	toast := t(loc, "auth.toast_github_host_reset", nil)
	if normHost == "" || strings.EqualFold(normHost, defaultGitHubHost) {
		_, err = host.Storage().DeleteSetting(ctx, &pluginv1.DeleteSettingRequest{Key: settingGitHubHostKey})
	} else {
		raw, _ := json.Marshal(normHost)
		_, err = host.Storage().SetSetting(ctx, &pluginv1.SetSettingRequest{
			Key:       settingGitHubHostKey,
			ValueJson: string(raw),
		})
		toast = t(loc, "auth.toast_github_host_saved", map[string]string{"host": normHost})
	}
	if err != nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
	}
	p.replaceDeviceAuthSession(nil)
	p.invalidateHTTPCache()
	p.bumpDataRev()
	_ = host.EmitUiEffect(ctx, &pluginv1.EmitUiEffectRequest{
		ViewId:            "main",
		RefreshView:       true,
		RefreshActivation: true,
		ToastMessage:      toast,
		ToastLevel:        "info",
	})
	viewResp, _ := p.GetView(ctx, host, &pluginv1.GetViewRequest{ViewId: "main", Slot: "compact", Locale: loc})
	return &pluginv1.InvokeActionResponse{
		Ok:              true,
		UpdatedDocument: viewResp.GetDocument(),
	}, nil
}

func formatAuthMethodLabel(loc, method string) string {
	switch strings.ToLower(strings.TrimSpace(method)) {
	case "oauth_device", "oauth_pkce":
		return t(loc, "auth.method_oauth", nil)
	case "gh_cli":
		return t(loc, "auth.method_gh_cli", nil)
	case "pat":
		return t(loc, "auth.method_pat", nil)
	default:
		return ""
	}
}

func buildDeviceAuthCardNode(loc string, snap deviceAuthSnapshot, configured bool, accountMeta *pluginv1.PluginAuthAccountMeta, defaultHost, customClientID, accountAvatar string) *pluginv1.ViewNode {
	ghHost := strings.TrimSpace(snap.Host)
	if ghHost == "" {
		ghHost = strings.TrimSpace(defaultHost)
	}
	if ghHost == "" {
		ghHost = defaultGitHubHost
	}
	var (
		accountLogin      string
		authMethod        string
		localCliAvailable bool
		localCliLogin     string
	)
	if accountMeta != nil {
		rawMethod := strings.TrimSpace(accountMeta.GetAuthMethod())
		if configured {
			accountLogin = strings.TrimSpace(accountMeta.GetAccountLogin())
			authMethod = rawMethod
			if strings.TrimSpace(accountMeta.GetHost()) != "" && snap.Host == "" {
				ghHost = strings.TrimSpace(accountMeta.GetHost())
			}
		} else if strings.EqualFold(rawMethod, "gh_cli_available") {
			localCliAvailable = true
			localCliLogin = strings.TrimSpace(accountMeta.GetAccountLogin())
		}
	}
	status := strings.TrimSpace(snap.Status)
	msg := strings.TrimSpace(snap.Message)
	userCode := snap.UserCode
	verificationURI := snap.VerificationURI
	expiresInSec := snap.ExpiresInSec
	intervalSec := snap.IntervalSec
	// 当宿主凭据已生效（如用户在市场凭据表单写入了 PAT 或完成了其他入口授权）时，
	// 强制归口为 connected 状态并清空残留设备码文案，避免已连接卡片叠显“过期/等待设备码”。
	if configured {
		status = "connected"
		userCode = ""
		verificationURI = ""
		expiresInSec = 0
		intervalSec = 0
		if accountLogin != "" {
			msg = t(loc, "auth.connected_hint", map[string]string{"login": accountLogin, "host": ghHost})
		} else {
			msg = t(loc, "auth.toast_connected_generic", nil)
		}
	} else if status == "" {
		status = "idle"
		msg = t(loc, "auth.idle_hint", nil)
	}
	localCliLabel := t(loc, "auth.use_gh_cli_btn_generic", nil)
	if localCliLogin != "" {
		localCliLabel = t(loc, "auth.use_gh_cli_btn", map[string]string{"login": localCliLogin})
	}
	return &pluginv1.ViewNode{
		Id:       "gh-device-auth-card",
		Kind:     "device_auth_card",
		Label:    t(loc, "auth.card_title", nil),
		Text:     msg,
		ActionId: "start_device_auth",
		PropsJson: mustJSON(map[string]any{
			"provider":                  "github",
			"host":                      ghHost,
			"status":                    status,
			"connected":                 configured,
			"userCode":                  userCode,
			"verificationUri":           verificationURI,
			"expiresInSec":              expiresInSec,
			"intervalSec":               intervalSec,
			"message":                   msg,
			"accountLogin":              accountLogin,
			"accountAvatar":             strings.TrimSpace(accountAvatar),
			"avatarResolveDataKey":      "avatars:resolve",
			"avatarResolveTarget":       avatarAccountSelfToken,
			"authMethod":                authMethod,
			"authMethodLabel":           formatAuthMethodLabel(loc, authMethod),
			"allowManualPat":            true,
			"patStateKey":               "patInput",
			"patPlaceholder":            t(loc, "auth.pat_placeholder", nil),
			"patToggleLabel":            t(loc, "auth.pat_toggle_label", nil),
			"patSaveLabel":              t(loc, "auth.pat_save_btn", nil),
			"startLabel":                t(loc, "auth.start_oauth_btn", nil),
			"copyAndOpenLabel":          t(loc, "auth.copy_and_open_btn", nil),
			"retryLabel":                t(loc, "auth.retry_btn", nil),
			"cancelLabel":               t(loc, "auth.cancel_btn", nil),
			"disconnectLabel":           t(loc, "auth.disconnect_btn", nil),
			"localCliAvailable":         localCliAvailable,
			"localCliLogin":             localCliLogin,
			"localCliActionId":          "use_gh_cli_auth",
			"localCliLabel":             localCliLabel,
			"oauthClientId":             strings.TrimSpace(customClientID),
			"usingDefaultOAuthClient":   strings.TrimSpace(customClientID) == "",
			"saveOAuthClientIdActionId": "save_oauth_client_id",
			"oauthClientIdToggleLabel":  t(loc, "auth.oauth_client_toggle_label", nil),
			"oauthClientIdPlaceholder":  t(loc, "auth.oauth_client_placeholder", nil),
			"oauthClientIdSaveLabel":    t(loc, "auth.oauth_client_save_btn", nil),
			"startActionId":             "start_device_auth",
			"copyOpenActionId":          "copy_device_code",
			"cancelActionId":            "cancel_device_auth",
			"disconnectActionId":        "disconnect_auth",
			"savePatActionId":           "save_manual_pat",
		}),
	}
}
