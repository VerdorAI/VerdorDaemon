package config

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"strings"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出 VerdorHub 中继配置原子读写助手
// ==============================

var _ contracts.HubRelayConfigurator = (*Manager)(nil)

// NormalizeHubEndpoint 校验并规范化 VerdorHub 端点 URL：仅允许 https://（或回环调试 http://）。
func NormalizeHubEndpoint(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", fmt.Errorf("%w: hub_endpoint is required", contracts.ErrInvalidArgument)
	}
	parsed, err := url.Parse(trimmed)
	if err != nil || parsed == nil {
		return "", fmt.Errorf("%w: invalid hub_endpoint URL", contracts.ErrConfigInvalid)
	}
	if parsed.User != nil {
		return "", fmt.Errorf("%w: hub_endpoint must not contain userinfo", contracts.ErrConfigInvalid)
	}
	if parsed.RawQuery != "" || parsed.Fragment != "" {
		return "", fmt.Errorf("%w: hub_endpoint must not contain query or fragment", contracts.ErrConfigInvalid)
	}
	scheme := strings.ToLower(strings.TrimSpace(parsed.Scheme))
	host := strings.TrimSpace(parsed.Hostname())
	if host == "" {
		return "", fmt.Errorf("%w: hub_endpoint host is required", contracts.ErrConfigInvalid)
	}
	switch scheme {
	case "https":
	case "http":
		if !isLoopbackHubHost(host) {
			return "", fmt.Errorf("%w: non-loopback hub_endpoint must use https://", contracts.ErrConfigInvalid)
		}
	default:
		return "", fmt.Errorf("%w: hub_endpoint scheme must be https or loopback http", contracts.ErrConfigInvalid)
	}

	pathPart := strings.TrimRight(parsed.Path, "/")
	if pathPart != "" && pathPart != "/" {
		return "", fmt.Errorf("%w: hub_endpoint must not contain path %q", contracts.ErrConfigInvalid, pathPart)
	}
	return scheme + "://" + strings.ToLower(parsed.Host), nil
}

// FormatRelayTokenPrefix 将长期 vhub_ 节点令牌裁剪为严格脱敏的展示前缀（绝不泄露完整密钥）。
func FormatRelayTokenPrefix(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	const prefixLen = 13 // "vhub_" (5) + 8 chars
	if len(trimmed) <= prefixLen {
		if len(trimmed) <= 5 {
			return trimmed + "…"
		}
		return trimmed[:5] + "…"
	}
	return trimmed[:prefixLen] + "…"
}

// ConfigureHubRelay 在单配置锁内原子写入或清空 settings.json（hub.endpoint）与 auth.json（relay.node_credential）。
func (m *Manager) ConfigureHubRelay(_ context.Context, hubEndpoint, relayToken string, clear bool) error {
	if clear {
		unlock, err := m.lockConfig()
		if err != nil {
			return err
		}
		defer unlock()

		settingsCfg, err := m.readSettingsUnlocked()
		if err != nil {
			return err
		}
		authCfg, rawTop, err := m.readAuthUnlocked()
		if err != nil {
			return err
		}

		settingsCfg.Hub = nil
		if err := m.writeSettingsUnlocked(settingsCfg); err != nil {
			return err
		}
		authCfg.Relay = nil
		return m.writeAuthUnlocked(authCfg, rawTop)
	}

	normalizedURL, err := NormalizeHubEndpoint(hubEndpoint)
	if err != nil {
		return err
	}
	trimmedToken := strings.TrimSpace(relayToken)
	if trimmedToken == "" {
		return fmt.Errorf("%w: relay_token is required", contracts.ErrInvalidArgument)
	}
	if strings.HasPrefix(trimmedToken, "!") {
		return fmt.Errorf("%w: shell command credentials (!command) are forbidden", contracts.ErrConfigInvalid)
	}

	unlock, err := m.lockConfig()
	if err != nil {
		return err
	}
	defer unlock()

	settingsCfg, err := m.readSettingsUnlocked()
	if err != nil {
		return err
	}
	authCfg, rawTop, err := m.readAuthUnlocked()
	if err != nil {
		return err
	}

	settingsCfg.Hub = &contracts.HubConfig{Endpoint: normalizedURL}
	if err := m.writeSettingsUnlocked(settingsCfg); err != nil {
		return err
	}
	authCfg.Relay = &contracts.RelayAuthConfig{NodeCredential: trimmedToken}
	return m.writeAuthUnlocked(authCfg, rawTop)
}

func isLoopbackHubHost(host string) bool {
	trimmed := strings.Trim(strings.TrimSpace(host), "[]")
	if strings.EqualFold(trimmed, "localhost") {
		return true
	}
	ip := net.ParseIP(trimmed)
	return ip != nil && ip.IsLoopback()
}
