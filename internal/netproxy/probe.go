package netproxy

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/redact"
)

// ==============================
// 导出代理连通性探测（ConfigService.TestNetworkProxy，design/0089 §5.2）
// ==============================

const (
	// DefaultProbeTargetURL 是连通性测试未指定 target_url 时的默认公网探测地址。
	DefaultProbeTargetURL = "https://verdor.dev/update/api/v1/health"
	minProbeTimeoutMs     = 1000
	maxProbeTimeoutMs     = 15000
	defaultProbeTimeoutMs = 8000
)

// ProbeOptions 配置单次连通性探测的可选测试钩子。
type ProbeOptions struct {
	AllowPrivateTargetForTest bool       // 仅限单元测试对本地 httptest.Server 放行
	Resolver                  IPResolver // 可选自定义 DNS 解析器；为 nil 时使用 net.DefaultResolver
}

// Probe 使用指定代理配置快照对目标公网 URL 发起带 SSRF 防护的最小 HTTP HEAD/GET 探测。
// 目标 URL 强制经过公网 SSRF 校验且禁止重定向至私网，响应与错误信息严格脱敏。
func Probe(
	ctx context.Context,
	snap *ResolvedProxy,
	targetURL string,
	timeoutMs uint32,
	opts ProbeOptions,
) *corev1.TestNetworkProxyResponse {
	target := strings.TrimSpace(targetURL)
	if target == "" {
		target = DefaultProbeTargetURL
	}
	if !opts.AllowPrivateTargetForTest {
		if _, err := ValidatePublicWebURL(target, false); err != nil {
			return &corev1.TestNetworkProxyResponse{
				Ok:            false,
				EffectiveMode: safeModeOf(snap),
				ErrorReason:   string(contracts.ReasonProxyTargetRejected),
				Message:       "target URL rejected by SSRF guard",
				Detail:        redact.SanitizeText(err.Error()),
			}
		}
	}

	if timeoutMs == 0 {
		timeoutMs = defaultProbeTimeoutMs
	}
	if timeoutMs < minProbeTimeoutMs {
		timeoutMs = minProbeTimeoutMs
	}
	if timeoutMs > maxProbeTimeoutMs {
		timeoutMs = maxProbeTimeoutMs
	}
	timeout := time.Duration(timeoutMs) * time.Millisecond

	probeCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// 为本次探测构造临时单快照 Manager 以便复用双路径 SSRF 传输器。
	tempMgr := &Manager{}
	if snap != nil {
		tempMgr.snapshot.Store(snap)
	}
	rt := NewSSRFProtectedRoundTripper(tempMgr, ProfileApp, SSRFTransportOptions{
		Timeout:             timeout,
		AllowPrivateForTest: opts.AllowPrivateTargetForTest,
		Resolver:            opts.Resolver,
	})

	client := &http.Client{
		Timeout:   timeout,
		Transport: rt,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 5 {
				return errors.New("too many redirects")
			}
			if !opts.AllowPrivateTargetForTest {
				if _, err := ValidatePublicWebURL(req.URL.String(), false); err != nil {
					return fmt.Errorf("%w: redirect target blocked: %v", ErrSSRFBlockedIP, err)
				}
			}
			req.Header.Del("Authorization")
			req.Header.Del("Cookie")
			req.Header.Del("Proxy-Authorization")
			return nil
		},
	}

	routeLabel := describeRoute(snap, target)
	start := time.Now()
	req, err := http.NewRequestWithContext(probeCtx, http.MethodGet, target, nil)
	if err != nil {
		return &corev1.TestNetworkProxyResponse{
			Ok:            false,
			EffectiveMode: safeModeOf(snap),
			ResolvedRoute: routeLabel,
			ErrorReason:   string(contracts.ReasonProxyTargetRejected),
			Message:       "invalid test request",
			Detail:        redact.SanitizeText(err.Error()),
		}
	}
	req.Header.Set("User-Agent", "VerdorDaemon-ProxyProbe/1.0")

	resp, err := client.Do(req)
	latencyMs := time.Since(start).Milliseconds()
	if err != nil {
		reason := classifyProbeError(err)
		return &corev1.TestNetworkProxyResponse{
			Ok:            false,
			LatencyMs:     latencyMs,
			EffectiveMode: safeModeOf(snap),
			ResolvedRoute: routeLabel,
			ErrorReason:   string(reason),
			Message:       redact.SanitizeText(err.Error()),
			Detail:        redact.SanitizeText(err.Error()),
		}
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode == http.StatusProxyAuthRequired {
		return &corev1.TestNetworkProxyResponse{
			Ok:            false,
			LatencyMs:     latencyMs,
			HttpStatus:    int32(resp.StatusCode),
			EffectiveMode: safeModeOf(snap),
			ResolvedRoute: routeLabel,
			ErrorReason:   string(contracts.ReasonProxyAuthRequired),
			Message:       "proxy authentication required (HTTP 407)",
			Detail:        fmt.Sprintf("HTTP %d via %s", resp.StatusCode, routeLabel),
		}
	}

	return &corev1.TestNetworkProxyResponse{
		Ok:            true,
		LatencyMs:     latencyMs,
		HttpStatus:    int32(resp.StatusCode),
		EffectiveMode: safeModeOf(snap),
		ResolvedRoute: routeLabel,
		Message:       fmt.Sprintf("HTTP %d", resp.StatusCode),
		Detail:        fmt.Sprintf("HTTP %d via %s (%d ms)", resp.StatusCode, routeLabel, latencyMs),
	}
}

func safeModeOf(snap *ResolvedProxy) string {
	if snap == nil || snap.Mode == "" {
		return contracts.ProxyModeDirect
	}
	return snap.Mode
}

func describeRoute(snap *ResolvedProxy, target string) string {
	if snap == nil || !snap.EffectiveForProfile(ProfileApp) {
		return "direct"
	}
	u, err := ValidatePublicWebURL(target, true)
	if err == nil && snap.Matcher != nil && snap.Matcher.ShouldBypass(u.Host) {
		return "direct (bypass)"
	}
	scheme := "https"
	if strings.HasPrefix(strings.ToLower(target), "http://") {
		scheme = "http"
	}
	if ep := snap.SelectEndpointForScheme(scheme); ep.Valid() {
		return ep.RedactedURL()
	}
	return "direct"
}

func classifyProbeError(err error) contracts.ErrorReason {
	if err == nil {
		return ""
	}
	if errors.Is(err, ErrSSRFBlockedIP) ||
		errors.Is(err, ErrSSRFInvalidURL) ||
		errors.Is(err, ErrSSRFUnsupportedScheme) ||
		errors.Is(err, ErrSSRFUserinfoNotAllowed) ||
		errors.Is(err, ErrSSRFIPLiteralNotAllowed) ||
		errors.Is(err, ErrSSRFNonICANNHost) {
		return contracts.ReasonProxyTargetRejected
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return contracts.ReasonProxyTimeout
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return contracts.ReasonProxyTimeout
	}
	msg := strings.ToLower(err.Error())
	if strings.Contains(msg, "407") || strings.Contains(msg, "proxy authentication") || strings.Contains(msg, "authentication failed") || strings.Contains(msg, "username/password authentication") {
		return contracts.ReasonProxyAuthRequired
	}
	return contracts.ReasonProxyUnreachable
}
