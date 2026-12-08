package config

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"sort"
	"strings"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出 VerdorHub 中继配置原子读写助手
// ==============================

var _ contracts.HubRelayConfigurator = (*Manager)(nil)

// ResolvedHubRelay 描述单个已解析并归一化后的 VerdorHub 接入端点与脱敏凭据信息。
type ResolvedHubRelay struct {
	Endpoint    string // 规范化后的 VerdorHub 服务端基础地址
	Credential  string // 对应节点的长期 vhub_ 凭据原文或环境变量表达式（绝不写入日志）
	Configured  bool   // 标识端点地址与节点凭据是否均已完整配置
	TokenPrefix string // 严格脱敏后的节点令牌前缀展示串
}

// ResolveConfiguredHubRelays 将 settings.json 与 auth.json 中的多 Hub 及旧单 Hub 配置无损归一化为有序列表。
// 仅以 settings.json（hubs 与向后兼容的 hub.endpoint）作为端点真源，不从孤立的 auth.relay.nodes 条目凭空补发未配置端点。
func ResolveConfiguredHubRelays(settings *contracts.SettingsConfig, auth *contracts.AuthConfig) []ResolvedHubRelay {
	seen := make(map[string]struct{})
	endpoints := make([]string, 0)

	var legacyEP string
	if settings != nil {
		for _, h := range settings.Hubs {
			ep := normalizeHubEndpointForRead(h.Endpoint)
			if ep == "" {
				continue
			}
			if _, ok := seen[ep]; ok {
				continue
			}
			seen[ep] = struct{}{}
			endpoints = append(endpoints, ep)
		}
		if settings.Hub != nil {
			legacyEP = normalizeHubEndpointForRead(settings.Hub.Endpoint)
			if legacyEP != "" {
				if _, ok := seen[legacyEP]; !ok {
					seen[legacyEP] = struct{}{}
					endpoints = append(endpoints, legacyEP)
				}
			}
		}
	}

	if len(endpoints) == 0 {
		return nil
	}

	// 预先构建规范化后的节点凭据查找表，以兼容手写 auth.json 中未完全规范化的 URL 键名。
	var relayAuth *contracts.RelayAuthConfig
	var normalizedNodes map[string]string
	if auth != nil && auth.Relay != nil {
		relayAuth = auth.Relay
		if len(relayAuth.Nodes) > 0 {
			normalizedNodes = make(map[string]string, len(relayAuth.Nodes))
			keys := make([]string, 0, len(relayAuth.Nodes))
			for k := range relayAuth.Nodes {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			for _, k := range keys {
				normK := normalizeHubEndpointForRead(k)
				val := strings.TrimSpace(relayAuth.Nodes[k])
				if normK != "" && val != "" {
					if _, exists := normalizedNodes[normK]; !exists {
						normalizedNodes[normK] = val
					}
				}
			}
		}
	}

	out := make([]ResolvedHubRelay, 0, len(endpoints))
	for _, ep := range endpoints {
		var cred string
		if relayAuth != nil {
			if exact, ok := relayAuth.Nodes[ep]; ok && strings.TrimSpace(exact) != "" {
				cred = strings.TrimSpace(exact)
			} else if normVal, ok := normalizedNodes[ep]; ok && normVal != "" {
				cred = normVal
			} else if (legacyEP != "" && ep == legacyEP) || (len(endpoints) == 1 && len(relayAuth.Nodes) == 0) {
				cred = strings.TrimSpace(relayAuth.NodeCredential)
			}
		}
		out = append(out, ResolvedHubRelay{
			Endpoint:    ep,
			Credential:  cred,
			Configured:  ep != "" && cred != "",
			TokenPrefix: FormatRelayTokenPrefix(cred),
		})
	}
	return out
}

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

// ConfigureHubRelay 在单配置锁内原子写入或清空 VerdorHub 中继配置（委托给 [Manager.ConfigureHubRelayMutation]）。
func (m *Manager) ConfigureHubRelay(ctx context.Context, hubEndpoint, relayToken string, clear bool) error {
	return m.ConfigureHubRelayMutation(ctx, contracts.HubRelayConfigMutation{
		HubEndpoint: hubEndpoint,
		RelayToken:  relayToken,
		Clear:       clear,
	})
}

// ConfigureHubRelayMutation 在单配置锁内原子执行多 VerdorHub 端点与凭据的增量写入、原位更新、跨端点替换或单点/全量清空，
// 并同步维护向后兼容的 settings.hub 与 auth.relay.node_credential 字段。
func (m *Manager) ConfigureHubRelayMutation(_ context.Context, mut contracts.HubRelayConfigMutation) error {
	var (
		normalizedURL string
		trimmedToken  string
		replaceURL    string
		clearTarget   string
		err           error
	)

	if mut.Clear {
		if strings.TrimSpace(mut.HubEndpoint) != "" {
			clearTarget, err = NormalizeHubEndpoint(mut.HubEndpoint)
			if err != nil {
				return err
			}
		}
	} else {
		normalizedURL, err = NormalizeHubEndpoint(mut.HubEndpoint)
		if err != nil {
			return err
		}
		trimmedToken = strings.TrimSpace(mut.RelayToken)
		if trimmedToken == "" {
			return fmt.Errorf("%w: relay_token is required", contracts.ErrInvalidArgument)
		}
		if strings.HasPrefix(trimmedToken, "!") {
			return fmt.Errorf("%w: shell command credentials (!command) are forbidden", contracts.ErrConfigInvalid)
		}
		if strings.TrimSpace(mut.ReplaceHubEndpoint) != "" {
			replaceURL, err = NormalizeHubEndpoint(mut.ReplaceHubEndpoint)
			if err != nil {
				return err
			}
		}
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

	// 将既有单 Hub 或多 Hub 配置无损归一化为有序端点列表与凭据映射，防止升级时丢失首节点。
	existing := ResolveConfiguredHubRelays(settingsCfg, authCfg)
	endpoints := make([]string, 0, len(existing)+1)
	nodes := make(map[string]string, len(existing)+1)
	for _, item := range existing {
		endpoints = append(endpoints, item.Endpoint)
		if item.Credential != "" {
			nodes[item.Endpoint] = item.Credential
		}
	}

	if mut.Clear {
		if clearTarget == "" {
			endpoints = nil
			nodes = nil
		} else {
			filtered := make([]string, 0, len(endpoints))
			for _, ep := range endpoints {
				if ep != clearTarget {
					filtered = append(filtered, ep)
				}
			}
			endpoints = filtered
			delete(nodes, clearTarget)
		}
	} else if replaceURL != "" && replaceURL != normalizedURL {
		endpoints = replaceEndpointInSlice(endpoints, replaceURL, normalizedURL)
		delete(nodes, replaceURL)
		nodes[normalizedURL] = trimmedToken
	} else {
		found := false
		for _, ep := range endpoints {
			if ep == normalizedURL {
				found = true
				break
			}
		}
		if !found {
			endpoints = append(endpoints, normalizedURL)
		}
		nodes[normalizedURL] = trimmedToken
	}

	if len(endpoints) == 0 {
		settingsCfg.Hubs = nil
		settingsCfg.Hub = nil
		authCfg.Relay = nil
	} else {
		hubs := make([]contracts.HubConfig, len(endpoints))
		for i, ep := range endpoints {
			hubs[i] = contracts.HubConfig{Endpoint: ep}
		}
		settingsCfg.Hubs = hubs
		settingsCfg.Hub = &contracts.HubConfig{Endpoint: endpoints[0]}

		cleanNodes := make(map[string]string, len(nodes))
		for _, ep := range endpoints {
			if cred := strings.TrimSpace(nodes[ep]); cred != "" {
				cleanNodes[ep] = cred
			}
		}
		authCfg.Relay = &contracts.RelayAuthConfig{
			NodeCredential: cleanNodes[endpoints[0]],
			Nodes:          cleanNodes,
		}
	}

	if err := m.writeSettingsUnlocked(settingsCfg); err != nil {
		return err
	}
	return m.writeAuthUnlocked(authCfg, rawTop)
}

func normalizeHubEndpointForRead(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	if norm, err := NormalizeHubEndpoint(trimmed); err == nil {
		return norm
	}
	return strings.TrimRight(trimmed, "/")
}

func replaceEndpointInSlice(endpoints []string, oldEP, newEP string) []string {
	replacedInPlace := false
	next := make([]string, 0, len(endpoints)+1)
	seen := make(map[string]struct{}, len(endpoints)+1)
	for _, ep := range endpoints {
		if ep == oldEP {
			if !replacedInPlace {
				if _, dup := seen[newEP]; !dup {
					next = append(next, newEP)
					seen[newEP] = struct{}{}
				}
				replacedInPlace = true
			}
			continue
		}
		if ep == newEP && replacedInPlace {
			continue
		}
		if _, dup := seen[ep]; !dup {
			next = append(next, ep)
			seen[ep] = struct{}{}
		}
	}
	if !replacedInPlace {
		if _, dup := seen[newEP]; !dup {
			next = append(next, newEP)
		}
	}
	return next
}

func isLoopbackHubHost(host string) bool {
	trimmed := strings.Trim(strings.TrimSpace(host), "[]")
	if strings.EqualFold(trimmed, "localhost") {
		return true
	}
	ip := net.ParseIP(trimmed)
	return ip != nil && ip.IsLoopback()
}
