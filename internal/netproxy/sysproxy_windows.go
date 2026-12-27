//go:build windows

package netproxy

import (
	"context"

	"golang.org/x/sys/windows/registry"
)

func detectOSSystemProxy(_ context.Context) DetectedSystemProxy {
	key, err := registry.OpenKey(
		registry.CURRENT_USER,
		`Software\Microsoft\Windows\CurrentVersion\Internet Settings`,
		registry.QUERY_VALUE,
	)
	if err != nil {
		return DetectedSystemProxy{Source: "none"}
	}
	defer func() { _ = key.Close() }()

	proxyEnable, _, _ := key.GetIntegerValue("ProxyEnable")
	proxyServer, _, _ := key.GetStringValue("ProxyServer")
	proxyOverride, _, _ := key.GetStringValue("ProxyOverride")
	autoConfigURL, _, _ := key.GetStringValue("AutoConfigURL")
	return ParseWindowsProxyValues(proxyEnable, proxyServer, proxyOverride, autoConfigURL)
}
