package external

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// ==============================
// 私有白名单直连 npm-prefix 版本解析与缓存（design/0046 · plan/0092）
// ==============================

type acpDirectNPMCacheDocument struct {
	UpdatedUnixMs int64                            `json:"updated_unix_ms,omitempty"`
	Entries       map[string]acpDirectNPMCacheItem `json:"entries,omitempty"`
}

type acpDirectNPMCacheItem struct {
	Package       string `json:"package"`
	Version       string `json:"version"`
	UpdatedUnixMs int64  `json:"updated_unix_ms"`
}

// resolveInstallEntry 按白名单 Profile 路由安装包元信息：
//   - 声明了官方 RegistryID 时沿用官方 ACP Registry 白名单缓存；
//   - 尚未进入官方 Registry 但属于静态白名单直连 npm-prefix 代理（如 deepseek-harness）时，
//     经受控 HTTPS npm 源解析精确版本号并构造等价的 npm-prefix 分发条目。
func (i *ACPManagedInstaller) resolveInstallEntry(
	ctx context.Context,
	profile ACPProviderProfile,
	forceRefresh bool,
) (acpRegistryAgent, error) {
	if !profile.UsesDirectNPMManagedInstall() {
		regDoc, err := i.loadRegistryDoc(ctx, forceRefresh)
		if err != nil {
			return acpRegistryAgent{}, fmt.Errorf("fetch registry failed: %w", err)
		}
		agentEntry, found := regDoc.findByID(profile.RegistryID)
		if !found {
			return acpRegistryAgent{}, fmt.Errorf("agent %q (%s) not found in curated registry", profile.ProviderID, profile.RegistryID)
		}
		return agentEntry, nil
	}

	ver, err := i.fetchDirectNPMLatestVersion(ctx, profile, forceRefresh)
	if err != nil {
		return acpRegistryAgent{}, fmt.Errorf("fetch npm version for %s failed: %w", profile.NPXPackage, err)
	}
	pkgSpec := strings.TrimSpace(profile.NPXPackage)
	if ver != "" {
		pkgSpec = pkgSpec + "@" + ver
	}
	return acpRegistryAgent{
		ID:      profile.ProviderID,
		Name:    profile.DisplayName,
		Version: ver,
		Distribution: acpRegistryDistribution{
			NPX: &acpPackageTarget{
				Package: pkgSpec,
				Args:    append([]string(nil), profile.ACPArgs...),
			},
		},
	}, nil
}

func (i *ACPManagedInstaller) effectiveDirectNPMRegistryBase() string {
	if base := strings.TrimRight(strings.TrimSpace(i.directNPMRegistryURL), "/"); base != "" {
		return base
	}
	if envBase := strings.TrimRight(strings.TrimSpace(os.Getenv("NPM_CONFIG_REGISTRY")), "/"); envBase != "" {
		return envBase
	}
	return DefaultDirectNPMRegistryURL
}

// fetchDirectNPMLatestVersion 经纯 Go HTTPS 解析白名单 npm 包最新版本号，具备 10s 独立子超时、
// 1 MiB 响应体上限、私有镜像 abbreviated packument 回退与 6 小时离线可用缓存。
func (i *ACPManagedInstaller) fetchDirectNPMLatestVersion(
	ctx context.Context,
	profile ACPProviderProfile,
	forceRefresh bool,
) (string, error) {
	if !profile.UsesDirectNPMManagedInstall() {
		return "", fmt.Errorf("provider %q is not a direct npm-prefix whitelist entry", profile.ProviderID)
	}
	pkgName := strings.TrimSpace(profile.NPXPackage)
	cachePath := ""
	if dir := i.resolveDaemonDir(); dir != "" {
		cachePath = filepath.Join(dir, "cache", directNPMCacheFileName)
	}

	if !forceRefresh && cachePath != "" {
		if ver, ok := readFreshDirectNPMCacheItem(cachePath, profile.ProviderID, defaultRegistryTTL); ok {
			return ver, nil
		}
	}

	baseURL := i.effectiveDirectNPMRegistryBase()
	escapedPkg := url.PathEscape(pkgName)
	latestURL := baseURL + "/" + escapedPkg + "/latest"
	if err := i.validateDownloadURL(latestURL); err != nil {
		return "", err
	}

	reqCtx, cancel := context.WithTimeout(ctx, directNPMFetchTimeout)
	defer cancel()

	ver, statusCode, fetchErr := i.requestDirectNPMVersion(reqCtx, latestURL, "application/json", false)
	if fetchErr != nil && (statusCode == http.StatusNotFound || statusCode == http.StatusMethodNotAllowed) {
		// 部分私有 npm 代理（如 Nexus / Artifactory / 旧版 Verdaccio）不支持 `/@scope%2Fpkg/latest`，
		// 回退标准 abbreviated packument 读取 `dist-tags.latest`。
		packumentURL := baseURL + "/" + escapedPkg
		if err := i.validateDownloadURL(packumentURL); err == nil {
			if fallbackVer, _, fbErr := i.requestDirectNPMVersion(reqCtx, packumentURL, "application/vnd.npm.install-v1+json", true); fbErr == nil {
				ver = fallbackVer
				fetchErr = nil
			}
		}
	}
	if fetchErr != nil {
		if cachePath != "" {
			if staleVer, ok := readFreshDirectNPMCacheItem(cachePath, profile.ProviderID, 365*24*time.Hour); ok {
				return staleVer, nil
			}
		}
		return "", fetchErr
	}

	if cachePath != "" {
		_ = upsertDirectNPMCacheAtomic(cachePath, profile.ProviderID, pkgName, ver)
	}
	return ver, nil
}

func (i *ACPManagedInstaller) requestDirectNPMVersion(
	ctx context.Context,
	targetURL string,
	accept string,
	isPackument bool,
) (string, int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	if err != nil {
		return "", 0, fmt.Errorf("create npm metadata request: %w", err)
	}
	req.Header.Set("User-Agent", "VerdorDaemon-ACP-Installer/1.0")
	req.Header.Set("Accept", accept)

	resp, err := i.currentHTTPClient().Do(req)
	if err != nil {
		return "", 0, fmt.Errorf("request npm metadata: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return "", resp.StatusCode, fmt.Errorf("npm registry HTTP %d", resp.StatusCode)
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxDirectNPMResponseBytes))
	if err != nil {
		return "", resp.StatusCode, fmt.Errorf("read npm metadata body: %w", err)
	}

	if isPackument {
		var doc struct {
			DistTags map[string]string `json:"dist-tags"`
		}
		if err := json.Unmarshal(body, &doc); err != nil {
			return "", resp.StatusCode, fmt.Errorf("decode npm packument json: %w", err)
		}
		ver := strings.TrimSpace(doc.DistTags["latest"])
		if ver == "" {
			return "", resp.StatusCode, fmt.Errorf("npm packument missing dist-tags.latest")
		}
		return ver, resp.StatusCode, nil
	}

	var doc struct {
		Version string `json:"version"`
	}
	if err := json.Unmarshal(body, &doc); err != nil {
		return "", resp.StatusCode, fmt.Errorf("decode npm latest json: %w", err)
	}
	ver := strings.TrimSpace(doc.Version)
	if ver == "" {
		return "", resp.StatusCode, fmt.Errorf("npm latest response missing version")
	}
	return ver, resp.StatusCode, nil
}

func readCachedDirectNPMVersion(daemonDir, providerID string) string {
	if strings.TrimSpace(daemonDir) == "" || strings.TrimSpace(providerID) == "" {
		return ""
	}
	cachePath := filepath.Join(daemonDir, "cache", directNPMCacheFileName)
	ver, ok := readFreshDirectNPMCacheItem(cachePath, providerID, 365*24*time.Hour)
	if !ok {
		return ""
	}
	return ver
}

func readFreshDirectNPMCacheItem(cachePath, providerID string, ttl time.Duration) (string, bool) {
	if err := rejectIfSymlink(cachePath); err != nil {
		return "", false
	}
	raw, err := os.ReadFile(cachePath)
	if err != nil {
		return "", false
	}
	var doc acpDirectNPMCacheDocument
	if err := json.Unmarshal(raw, &doc); err != nil {
		return "", false
	}
	item, ok := doc.Entries[strings.ToLower(strings.TrimSpace(providerID))]
	if !ok || strings.TrimSpace(item.Version) == "" {
		return "", false
	}
	if ttl > 0 && item.UpdatedUnixMs > 0 {
		if time.Since(time.UnixMilli(item.UpdatedUnixMs)) > ttl {
			return "", false
		}
	}
	return strings.TrimSpace(item.Version), true
}

func upsertDirectNPMCacheAtomic(cachePath, providerID, pkgName, version string) error {
	if err := rejectIfSymlink(cachePath); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(cachePath), 0o700); err != nil {
		return err
	}
	var doc acpDirectNPMCacheDocument
	if raw, err := os.ReadFile(cachePath); err == nil {
		_ = json.Unmarshal(raw, &doc)
	}
	if doc.Entries == nil {
		doc.Entries = make(map[string]acpDirectNPMCacheItem)
	}
	nowMs := time.Now().UnixMilli()
	doc.UpdatedUnixMs = nowMs
	doc.Entries[strings.ToLower(strings.TrimSpace(providerID))] = acpDirectNPMCacheItem{
		Package:       pkgName,
		Version:       version,
		UpdatedUnixMs: nowMs,
	}
	encoded, err := json.MarshalIndent(&doc, "", "  ")
	if err != nil {
		return err
	}
	tmpPath := fmt.Sprintf("%s.tmp-%d", cachePath, time.Now().UnixNano())
	if err := os.WriteFile(tmpPath, encoded, 0o600); err != nil {
		return err
	}
	if err := renameWithRetry(tmpPath, cachePath, 5, 100*time.Millisecond); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return nil
}
