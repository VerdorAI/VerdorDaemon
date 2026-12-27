//go:build !darwin && !windows

package netproxy

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func detectOSSystemProxy(ctx context.Context) DetectedSystemProxy {
	if snap := detectGSettingsProxy(ctx); snap.Active || snap.PACDetected {
		return snap
	}
	if snap := detectKDEProxy(); snap.Active || snap.PACDetected {
		return snap
	}
	return DetectedSystemProxy{Source: "none"}
}

func detectGSettingsProxy(ctx context.Context) DetectedSystemProxy {
	bin, err := exec.LookPath("gsettings")
	if err != nil {
		return DetectedSystemProxy{Source: "none"}
	}
	readKey := func(schema, key string) string {
		cctx, cancel := context.WithTimeout(ctx, 800*time.Millisecond)
		defer cancel()
		out, rerr := exec.CommandContext(cctx, bin, "get", schema, key).Output()
		if rerr != nil {
			return ""
		}
		return strings.Trim(strings.TrimSpace(string(out)), "'\"")
	}
	mode := readKey("org.gnome.system.proxy", "mode")
	switch mode {
	case "auto":
		pac := readKey("org.gnome.system.proxy", "autoconfig-url")
		if pac != "" {
			return DetectedSystemProxy{
				Source:         "linux_gsettings",
				PACDetected:    true,
				PACURLRedacted: redactPACURL(pac),
			}
		}
	case "manual":
		snap := DetectedSystemProxy{Source: "linux_gsettings"}
		readEP := func(sub, proto string) *Endpoint {
			host := readKey("org.gnome.system.proxy."+sub, "host")
			port, pErr := strconv.Atoi(readKey("org.gnome.system.proxy."+sub, "port"))
			if host == "" || pErr != nil || port < 1 || port > 65535 {
				return nil
			}
			return &Endpoint{Protocol: proto, Host: host, Port: uint16(port)}
		}
		snap.HTTP = readEP("http", contracts.ProxyProtocolHTTP)
		snap.HTTPS = readEP("https", contracts.ProxyProtocolHTTP)
		snap.SOCKS5 = readEP("socks", contracts.ProxyProtocolSOCKS5)
		if snap.HTTP.Valid() || snap.HTTPS.Valid() || snap.SOCKS5.Valid() {
			snap.Active = true
			return snap
		}
	}
	return DetectedSystemProxy{Source: "none"}
}

func detectKDEProxy() DetectedSystemProxy {
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return DetectedSystemProxy{Source: "none"}
	}
	cfgPath := filepath.Join(home, ".config", "kioslaverc")
	info, err := os.Lstat(cfgPath)
	if err != nil || info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() || info.Size() > 256*1024 {
		return DetectedSystemProxy{Source: "none"}
	}
	raw, err := os.ReadFile(cfgPath)
	if err != nil {
		return DetectedSystemProxy{Source: "none"}
	}
	inProxySection := false
	kv := make(map[string]string)
	for _, rawLine := range strings.Split(string(raw), "\n") {
		line := strings.TrimSpace(rawLine)
		if strings.HasPrefix(line, "[") && strings.HasSuffix(line, "]") {
			inProxySection = strings.HasPrefix(line, "[Proxy Settings")
			continue
		}
		if !inProxySection || line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if k, v, ok := strings.Cut(line, "="); ok {
			kv[strings.TrimSpace(k)] = strings.TrimSpace(v)
		}
	}
	switch kv["ProxyType"] {
	case "1": // Manual
		snap := DetectedSystemProxy{Source: "linux_kde"}
		snap.HTTP = parseProxyEnvURL(kv["httpProxy"], contracts.ProxyProtocolHTTP)
		snap.HTTPS = parseProxyEnvURL(kv["httpsProxy"], contracts.ProxyProtocolHTTP)
		snap.SOCKS5 = parseProxyEnvURL(kv["socksProxy"], contracts.ProxyProtocolSOCKS5)
		if snap.HTTP.Valid() || snap.HTTPS.Valid() || snap.SOCKS5.Valid() {
			snap.Active = true
			return snap
		}
	case "2": // PAC
		if pac := kv["Proxy Config Script"]; pac != "" {
			return DetectedSystemProxy{
				Source:         "linux_kde",
				PACDetected:    true,
				PACURLRedacted: redactPACURL(pac),
			}
		}
	}
	return DetectedSystemProxy{Source: "none"}
}
