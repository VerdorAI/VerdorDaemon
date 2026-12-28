package updater

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
)

// ==============================
// 导出常量、响应结构与自更新配置
// ==============================

const (
	// DefaultUpdateOrigin 是 VerdorIndex 更新服务的默认官方基地址。
	DefaultUpdateOrigin = "https://verdor.dev"

	// DefaultCheckTimeout 限制单次检查更新请求的最大等待时间，避免阻塞启动流程。
	DefaultCheckTimeout = 5 * time.Second

	// DefaultDownloadHeaderTimeout 限制单一下载源响应头等待时间，超时即切换下一候选源。
	DefaultDownloadHeaderTimeout = 8 * time.Second

	maxBinaryBytes = 256 * 1024 * 1024
)

// DefaultEd25519PublicKeyBase64 为幽篁 2026 发行离线验签公钥默认值（支持构建期 `-ldflags -X` 注入）。
var DefaultEd25519PublicKeyBase64 = "kgKB2NJ0Ue+V+4LeuSY1qygPvE0Us91iQGr3jLF8KUI="

// SourceEntry 描述单个按优先级排序的可调度下载源。
type SourceEntry struct {
	Kind     string `json:"kind"`     // 下载源类别标识（如 primary、mirror）
	Label    string `json:"label"`    // 面向日志与诊断的可读来源标签
	Priority int    `json:"priority"` // 调度优先级序号（数值越小越优先）
	URL      string `json:"url"`      // 目标下载直链 URL
}

// AssetInfo 描述 `/update/api/v1/check` 返回的目标平台原生裸二进制元信息与校验摘要。
type AssetInfo struct {
	Filename     string        `json:"filename"`         // 目标平台裸二进制文件名（verdor-daemon-<version>-<os>-<arch>[.exe]）
	OS           string        `json:"os"`               // 目标操作系统标识（与 runtime.GOOS 对应）
	Arch         string        `json:"arch"`             // 目标 CPU 架构标识（与 runtime.GOARCH 对应）
	Kind         string        `json:"kind"`             // 产物品类（如 binary）
	Format       string        `json:"format,omitempty"` // 打包格式标识（仅允许空值或 "raw"）
	URL          string        `json:"url"`              // 主下载直链（当 Sources 为空时作为唯一候选源）
	Sources      []SourceEntry `json:"sources"`          // 按优先级排序的多下载源候选列表
	Size         int64         `json:"size"`             // 预期文件字节数，供缺失 Content-Length 时估算进度
	SHA256       string        `json:"sha256"`           // 64 位小写十六进制 SHA-256 完整性摘要
	SignatureAlg string        `json:"signature_alg"`    // 离线签名算法标识（如 ed25519）
	Signature    string        `json:"signature"`        // Base64 编码的二进制签名载荷
}

// CheckResponse 对应 `GET /update/api/v1/check` 返回的 JSON 契约。
type CheckResponse struct {
	App                 string     `json:"app"`                   // 应用标识（固定查询 "daemon"）
	Channel             string     `json:"channel"`               // 更新发布频道（stable、beta 等）
	HasUpdate           bool       `json:"has_update"`            // 是否存在高于当前版本的可用更新
	UpdateUrgency       string     `json:"update_urgency"`        // 更新紧急程度级别（如 optional、recommended、required）
	LatestVersion       string     `json:"latest_version"`        // 远端最新可用语义化版本号
	Mandatory           bool       `json:"mandatory"`             // 是否为强制升级版本
	MinSupportedVersion string     `json:"min_supported_version"` // 服务端声明的最低受支持版本号
	MinCoreProtocol     uint32     `json:"min_core_protocol"`     // 最低受支持的核心 gRPC 协议版本号
	ReleaseNotes        string     `json:"release_notes"`         // 新版发行说明文本
	PublishedAt         string     `json:"published_at"`          // 发行时间（RFC3339 字符串）
	HTMLURL             string     `json:"html_url"`              // 面向用户浏览的发版详情页链接
	Asset               *AssetInfo `json:"asset"`                 // 匹配当前平台的裸二进制下载元信息，无匹配时为 nil
}

// Options 控制自更新检查、验签与替换行为。
type Options struct {
	BaseURL         string            // 更新服务基地址；为空时依次回落 VERDOR_UPDATE_BASE_URL 与 DefaultUpdateOrigin
	Channel         string            // 目标更新频道（空或 stable 归一为 stable；beta/preview/rc 归一为 beta）
	CurrentVersion  string            // 当前运行版本号（允许带 v 前缀；为空时按 "0.1.0" 上报）
	CoreProtocol    uint32            // 当前守护进程核心协议版本号，大于 0 时随查询上报
	PublicKeyBase64 string            // 覆盖默认 Ed25519 验签公钥的 Base64 编码串
	TargetBinary    string            // 待原子替换的目标可执行文件路径；为空时使用 os.Executable()
	HTTPClient      *http.Client      // 可选自定义 HTTP 客户端；为 nil 时按代理配置自动构造受限客户端
	NetworkProxy    *netproxy.Manager // 可选全链路网络代理中枢（绑定 ProfileApp）；为 nil 时回落全局注入实例
}

// WithNetworkProxy 返回绑定指定全链路网络代理中枢（ProfileApp）的 [Options] 副本。
func (o Options) WithNetworkProxy(mgr *netproxy.Manager) Options {
	o.NetworkProxy = mgr
	return o
}

// SetNetworkProxy 设置自更新检查与多源下载默认使用的全链路网络代理中枢（ProfileApp）；
// 传入 nil 时清除注入并恢复默认直连行为（design/0089 §4.1）。
func SetNetworkProxy(mgr *netproxy.Manager) {
	defaultUpdaterProxyMu.Lock()
	defaultUpdaterProxyMgr = mgr
	defaultUpdaterProxyMu.Unlock()
}

// DownloadHTTPClient 返回绑定到 mgr（ProfileApp）的多源下载 [http.Client]；
// 当 mgr 为 nil 时返回 nil，调用方回退默认直连客户端。
func DownloadHTTPClient(mgr *netproxy.Manager) *http.Client {
	tr := cachedUpdaterDownloadTransport(mgr)
	if tr == nil {
		return nil
	}
	return &http.Client{
		Transport: tr,
		Timeout:   5 * time.Minute,
	}
}

// SelfUpdateOutcome 描述一次完整 `SelfUpdate` 执行结果。
type SelfUpdateOutcome struct {
	Checked         CheckResponse `json:"checked"`                   // 版本检查阶段返回的原始响应
	Updated         bool          `json:"updated"`                   // 是否实际下载验签并完成了二进制原子替换
	ReplacedBinary  string        `json:"replaced_binary,omitempty"` // 被替换的目标二进制绝对路径
	SelectedSource  string        `json:"selected_source,omitempty"` // 最终下载成功的候选源 URL
	VerifiedEd25519 bool          `json:"verified_ed25519"`          // 本次更新是否通过了 Ed25519 离线签名校验
}

// ==============================
// 导出检查、下载回退、验签与原子替换函数
// ==============================

// CheckUpdate 向 `VerdorIndex` 发起一次非阻塞短超时版本检查请求。
func CheckUpdate(ctx context.Context, opts Options) (CheckResponse, error) {
	origin := resolveUpdateOrigin(opts.BaseURL)
	if err := validateOriginURL(origin); err != nil {
		return CheckResponse{}, err
	}
	channel := strings.ToLower(strings.TrimSpace(opts.Channel))
	switch channel {
	case "", "stable":
		channel = "stable"
	case "beta", "preview", "rc":
		channel = "beta"
	}
	cur := strings.TrimPrefix(strings.TrimSpace(opts.CurrentVersion), "v")
	if cur == "" {
		cur = "0.1.0"
	}

	u, err := url.Parse(origin + "/update/api/v1/check")
	if err != nil {
		return CheckResponse{}, fmt.Errorf("updater: invalid update url: %w", err)
	}
	q := u.Query()
	q.Set("app", "daemon")
	q.Set("channel", channel)
	q.Set("os", runtime.GOOS)
	q.Set("arch", runtime.GOARCH)
	q.Set("current", cur)
	if opts.CoreProtocol > 0 {
		q.Set("core_protocol", fmt.Sprintf("%d", opts.CoreProtocol))
	}
	u.RawQuery = q.Encode()

	reqCtx, cancel := context.WithTimeout(ctx, DefaultCheckTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, u.String(), nil)
	if err != nil {
		return CheckResponse{}, err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "VerdorDaemon-Updater/1.0")

	client := opts.HTTPClient
	if client == nil {
		allowLoopback := isLoopbackOrigin(origin)
		proxyMgr := opts.NetworkProxy
		if proxyMgr == nil {
			proxyMgr = currentDefaultUpdaterProxy()
		}
		client = &http.Client{
			Timeout:   DefaultCheckTimeout,
			Transport: cachedUpdaterCheckTransport(proxyMgr),
			CheckRedirect: func(req *http.Request, via []*http.Request) error {
				if len(via) >= 5 {
					return errors.New("updater: too many check redirects")
				}
				return validateOriginRedirectTarget(req.URL.String(), allowLoopback)
			},
		}
	}

	resp, err := client.Do(req)
	if err != nil {
		return CheckResponse{}, fmt.Errorf("updater: check request failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return CheckResponse{}, fmt.Errorf("updater: server returned HTTP %d", resp.StatusCode)
	}

	var parsed CheckResponse
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&parsed); err != nil {
		return CheckResponse{}, fmt.Errorf("updater: decode check response: %w", err)
	}
	return parsed, nil
}

// ProgressFunc 接收下载过程中的字节进度与归一化百分比（0..100）。
type ProgressFunc func(downloadedBytes, totalBytes int64, percent uint32)

// ValidateRawBinaryAsset 校验更新清单中的原生裸二进制元信息是否匹配目标平台且文件名安全合规。
func ValidateRawBinaryAsset(asset *AssetInfo, targetOS, targetArch string) error {
	return validateRawBinaryAsset(asset, targetOS, targetArch)
}

// DownloadWithFallback 按优先级依次尝试多下载源，单个源首包超时或非 200 时自动回退下一源。
// 默认按生产安全策略校验下载源（仅当当前生效的更新基地址本身为 loopback 时才放行 loopback 下载源）。
func DownloadWithFallback(
	ctx context.Context,
	sources []SourceEntry,
	dstPath string,
	client *http.Client,
) (string, error) {
	return DownloadWithFallbackProgressForOrigin(ctx, "", sources, dstPath, client, 0, nil)
}

// DownloadWithFallbackForOrigin 按显式更新基地址（baseURL）上下文尝试多下载源。
// 当 baseURL 为公网 HTTPS 地址（或为空回落至默认官方基地址）时，初始下载 URL 与每一跳重定向均强制拒绝 loopback 与非 HTTPS。
func DownloadWithFallbackForOrigin(
	ctx context.Context,
	baseURL string,
	sources []SourceEntry,
	dstPath string,
	client *http.Client,
) (string, error) {
	return DownloadWithFallbackProgressForOrigin(ctx, baseURL, sources, dstPath, client, 0, nil)
}

// DownloadWithFallbackProgress 按优先级依次尝试多下载源，并在下载期间持续向 onProgress 回报实时进度。
// 当响应头缺少 Content-Length 时，将回退使用 expectedSize（大于 0 时）估算百分比。
func DownloadWithFallbackProgress(
	ctx context.Context,
	sources []SourceEntry,
	dstPath string,
	client *http.Client,
	expectedSize int64,
	onProgress ProgressFunc,
) (string, error) {
	return DownloadWithFallbackProgressForOrigin(ctx, "", sources, dstPath, client, expectedSize, onProgress)
}

// DownloadWithFallbackProgressForOrigin 按显式更新基地址（baseURL）上下文尝试多下载源并回报实时进度。
// 仅当 baseURL 解析后本身属于 loopback 主机时，才允许初始下载源或重定向指向 loopback HTTP；
// 公网 HTTPS 基地址下，初始 URL 与每一跳重定向严格执行同一白名单并强制拒绝 loopback 与非 HTTPS。
func DownloadWithFallbackProgressForOrigin(
	ctx context.Context,
	baseURL string,
	sources []SourceEntry,
	dstPath string,
	client *http.Client,
	expectedSize int64,
	onProgress ProgressFunc,
) (string, error) {
	if len(sources) == 0 {
		return "", errors.New("updater: no download sources provided")
	}

	allowLoopback := isLoopbackOrigin(resolveUpdateOrigin(baseURL))

	if client == nil {
		if tr := cachedUpdaterDownloadTransport(currentDefaultUpdaterProxy()); tr != nil {
			client = &http.Client{
				Transport: tr,
				Timeout:   5 * time.Minute,
			}
		} else {
			tr := http.DefaultTransport.(*http.Transport).Clone()
			tr.ResponseHeaderTimeout = DefaultDownloadHeaderTimeout
			client = &http.Client{
				Transport: tr,
				Timeout:   5 * time.Minute,
			}
		}
	}

	// 无论调用方是否注入自定义 HTTPClient，统一强制每跳重定向白名单与防 SSRF 降级校验。
	baseCheckRedirect := client.CheckRedirect
	safeClient := *client
	safeClient.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if len(via) > 5 {
			return errors.New("updater: too many download redirects")
		}
		if err := validateDownloadRedirectTarget(via, req.URL.String(), allowLoopback); err != nil {
			return err
		}
		if baseCheckRedirect != nil {
			return baseCheckRedirect(req, via)
		}
		return nil
	}

	var errs []string
	for _, src := range sources {
		if err := validateDownloadURL(src.URL, allowLoopback); err != nil {
			errs = append(errs, fmt.Sprintf("%s: %v", src.Kind, err))
			continue
		}
		if err := downloadSingleSource(ctx, &safeClient, src.URL, dstPath, expectedSize, onProgress); err != nil {
			errs = append(errs, fmt.Sprintf("%s: %v", src.Kind, err))
			continue
		}
		return src.URL, nil
	}
	return "", fmt.Errorf("updater: all download sources failed (%s)", strings.Join(errs, "; "))
}

// VerifyFileIntegrity 对下载文件同时校验 SHA-256 十六进制摘要与可选（或配置）Ed25519 公钥签名。
func VerifyFileIntegrity(
	filePath string,
	expectedSHA256Hex string,
	signatureB64 string,
	pubKey ed25519.PublicKey,
) error {
	cleanHex := strings.ToLower(strings.TrimSpace(expectedSHA256Hex))
	if len(cleanHex) != 64 {
		return fmt.Errorf("updater: invalid expected sha256 length %d", len(cleanHex))
	}
	expectedDigest, err := hex.DecodeString(cleanHex)
	if err != nil {
		return fmt.Errorf("updater: decode expected sha256: %w", err)
	}

	f, err := os.Open(filePath)
	if err != nil {
		return fmt.Errorf("updater: open file for verify: %w", err)
	}
	defer func() { _ = f.Close() }()

	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return fmt.Errorf("updater: hash file: %w", err)
	}
	actualDigest := h.Sum(nil)
	if subtle.ConstantTimeCompare(actualDigest, expectedDigest) != 1 {
		return errors.New("updater: sha256 checksum mismatch")
	}

	// 若显式传入签名但未提供任何公钥，拒绝静默跳过验签
	if strings.TrimSpace(signatureB64) != "" && len(pubKey) == 0 {
		return errors.New("updater: ed25519 signature provided without public key")
	}

	// 当调用方提供公钥时，对原始内容执行严格 Ed25519 验签
	if len(pubKey) > 0 {
		if len(pubKey) != ed25519.PublicKeySize {
			return fmt.Errorf("updater: invalid ed25519 public key size %d", len(pubKey))
		}
		if strings.TrimSpace(signatureB64) == "" {
			return errors.New("updater: missing required ed25519 signature")
		}
		sigBytes, err := base64.StdEncoding.DecodeString(strings.TrimSpace(signatureB64))
		if err != nil {
			return fmt.Errorf("updater: decode base64 signature: %w", err)
		}
		payload, err := os.ReadFile(filePath)
		if err != nil {
			return fmt.Errorf("updater: read signed payload: %w", err)
		}
		if !ed25519.Verify(pubKey, payload, sigBytes) {
			return errors.New("updater: ed25519 signature verification failed")
		}
	}

	return nil
}

// AtomicReplaceBinary 在同分区使用临时文件安全原子替换运行期二进制（Unix 赋 `0755`，Windows 先移走旧 `.exe` 为 `.old`）。
func AtomicReplaceBinary(newBinaryPath string, targetBinaryPath string) error {
	targetAbs, err := filepath.Abs(targetBinaryPath)
	if err != nil {
		return fmt.Errorf("updater: resolve target path: %w", err)
	}
	targetDir := filepath.Dir(targetAbs)

	src, err := os.Open(newBinaryPath)
	if err != nil {
		return fmt.Errorf("updater: open downloaded binary: %w", err)
	}
	defer func() { _ = src.Close() }()

	tmpFile, err := os.CreateTemp(targetDir, ".verdor-update-*.tmp")
	if err != nil {
		return fmt.Errorf("updater: create staging binary in %s: %w", targetDir, err)
	}
	tmpPath := tmpFile.Name()
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := io.Copy(tmpFile, src); err != nil {
		_ = tmpFile.Close()
		return fmt.Errorf("updater: stage binary bytes: %w", err)
	}
	if runtime.GOOS != "windows" {
		if err := tmpFile.Chmod(0o755); err != nil {
			_ = tmpFile.Close()
			return fmt.Errorf("updater: chmod staging binary: %w", err)
		}
	}
	if err := tmpFile.Close(); err != nil {
		return fmt.Errorf("updater: flush staging binary: %w", err)
	}

	var restoredOld bool
	if runtime.GOOS == "windows" {
		oldPath := targetAbs + ".old"
		_ = os.Remove(oldPath)
		if _, err := os.Stat(targetAbs); err == nil {
			if err := os.Rename(targetAbs, oldPath); err != nil {
				return fmt.Errorf("updater: rename running binary on windows: %w", err)
			}
			restoredOld = true
		}
	}

	if err := os.Rename(tmpPath, targetAbs); err != nil {
		if restoredOld {
			_ = os.Rename(targetAbs+".old", targetAbs)
		}
		return fmt.Errorf("updater: atomic rename to %s: %w", targetAbs, err)
	}
	cleanupTmp = false
	return nil
}

// SelfUpdate 执行端到端自更新流水线：检查版本 -> 多源下载原生裸二进制 -> 完整性验签 -> 原子替换。
func SelfUpdate(ctx context.Context, opts Options) (SelfUpdateOutcome, error) {
	checked, err := CheckUpdate(ctx, opts)
	if err != nil {
		return SelfUpdateOutcome{}, err
	}
	if !checked.HasUpdate || checked.Asset == nil {
		return SelfUpdateOutcome{Checked: checked, Updated: false}, nil
	}

	if err := validateRawBinaryAsset(checked.Asset, runtime.GOOS, runtime.GOARCH); err != nil {
		return SelfUpdateOutcome{}, err
	}

	sources := checked.Asset.Sources
	if len(sources) == 0 && checked.Asset.URL != "" {
		sources = []SourceEntry{{Kind: "primary", Priority: 1, URL: checked.Asset.URL}}
	}

	tmpDir, err := os.MkdirTemp("", "verdor-selfupdate-*")
	if err != nil {
		return SelfUpdateOutcome{}, fmt.Errorf("updater: create temp workspace: %w", err)
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()

	safeBinaryBase := strings.TrimSpace(checked.Asset.Filename)
	downloadedPath := filepath.Join(tmpDir, safeBinaryBase)
	dlClient := opts.HTTPClient
	if dlClient == nil && opts.NetworkProxy != nil {
		dlClient = DownloadHTTPClient(opts.NetworkProxy)
	}
	usedURL, err := DownloadWithFallbackForOrigin(ctx, opts.BaseURL, sources, downloadedPath, dlClient)
	if err != nil {
		return SelfUpdateOutcome{}, err
	}

	pubKey, err := ResolvePublicKey(opts.PublicKeyBase64)
	if err != nil {
		return SelfUpdateOutcome{}, err
	}
	if err := VerifyFileIntegrity(downloadedPath, checked.Asset.SHA256, checked.Asset.Signature, pubKey); err != nil {
		return SelfUpdateOutcome{}, err
	}

	targetBinary := opts.TargetBinary
	if strings.TrimSpace(targetBinary) == "" {
		targetBinary, err = os.Executable()
		if err != nil {
			return SelfUpdateOutcome{}, fmt.Errorf("updater: locate current executable: %w", err)
		}
	}

	if err := AtomicReplaceBinary(downloadedPath, targetBinary); err != nil {
		return SelfUpdateOutcome{}, err
	}

	return SelfUpdateOutcome{
		Checked:         checked,
		Updated:         true,
		ReplacedBinary:  targetBinary,
		SelectedSource:  usedURL,
		VerifiedEd25519: len(pubKey) == ed25519.PublicKeySize,
	}, nil
}

// ResolvePublicKey 解析 Base64 编码的 Ed25519 公钥（优先级：显式参数 -> `VERDOR_UPDATE_PUBKEY` -> 内置常量）。
func ResolvePublicKey(rawB64 string) (ed25519.PublicKey, error) {
	trimmed := strings.TrimSpace(rawB64)
	if trimmed == "" {
		trimmed = strings.TrimSpace(os.Getenv("VERDOR_UPDATE_PUBKEY"))
	}
	if trimmed == "" {
		trimmed = DefaultEd25519PublicKeyBase64
	}
	if trimmed == "" {
		return nil, nil
	}
	raw, err := base64.StdEncoding.DecodeString(trimmed)
	if err != nil {
		return nil, fmt.Errorf("updater: decode ed25519 public key: %w", err)
	}
	if len(raw) != ed25519.PublicKeySize {
		return nil, fmt.Errorf("updater: invalid ed25519 public key length %d", len(raw))
	}
	return ed25519.PublicKey(raw), nil
}

// ==============================
// 私有代理传输缓存、URL 校验与网络下载辅助
// ==============================

var (
	defaultUpdaterProxyMu  sync.RWMutex
	defaultUpdaterProxyMgr *netproxy.Manager
)

func currentDefaultUpdaterProxy() *netproxy.Manager {
	defaultUpdaterProxyMu.RLock()
	mgr := defaultUpdaterProxyMgr
	defaultUpdaterProxyMu.RUnlock()
	return mgr
}

func cachedUpdaterCheckTransport(mgr *netproxy.Manager) http.RoundTripper {
	if mgr == nil {
		return nil
	}
	return mgr.Transport(netproxy.ProfileApp, DefaultCheckTimeout)
}

func cachedUpdaterDownloadTransport(mgr *netproxy.Manager) http.RoundTripper {
	if mgr == nil {
		return nil
	}
	return mgr.Transport(netproxy.ProfileApp, DefaultDownloadHeaderTimeout)
}

func resolveUpdateOrigin(explicit string) string {
	if s := strings.TrimSpace(explicit); s != "" {
		return strings.TrimRight(s, "/")
	}
	if envURL := strings.TrimSpace(os.Getenv("VERDOR_UPDATE_BASE_URL")); envURL != "" {
		return strings.TrimRight(envURL, "/")
	}
	return DefaultUpdateOrigin
}

var forbiddenAssetSuffixes = []string{
	".tar.gz",
	".tgz",
	".zip",
	".sha256",
	".sig",
	".tar.xz",
	".tar.bz2",
	".tar",
	".gz",
	".xz",
	".bz2",
	".7z",
	".dmg",
	".pkg",
	".msi",
	".deb",
	".rpm",
}

func hasForbiddenAssetSuffix(name string) bool {
	lower := strings.ToLower(strings.TrimSpace(name))
	for _, suffix := range forbiddenAssetSuffixes {
		if strings.HasSuffix(lower, suffix) {
			return true
		}
	}
	return false
}

func validateRawBinaryAsset(asset *AssetInfo, targetOS, targetArch string) error {
	if asset == nil {
		return errors.New("updater: missing asset metadata")
	}
	if format := strings.TrimSpace(asset.Format); format != "" && !strings.EqualFold(format, "raw") {
		return fmt.Errorf("updater: unsupported non-raw asset format %q", format)
	}
	if assetOS := strings.TrimSpace(asset.OS); assetOS != "" && !strings.EqualFold(assetOS, targetOS) {
		return fmt.Errorf("updater: asset os %q does not match current platform %q", assetOS, targetOS)
	}
	if assetArch := strings.TrimSpace(asset.Arch); assetArch != "" && !strings.EqualFold(assetArch, targetArch) {
		return fmt.Errorf("updater: asset arch %q does not match current platform %q", assetArch, targetArch)
	}
	return validateRawBinaryFilename(asset.Filename, targetOS, targetArch)
}

func validateRawBinaryFilename(rawName, targetOS, targetArch string) error {
	name := strings.TrimSpace(rawName)
	if name == "" || name == "." || name == ".." {
		return errors.New("updater: invalid asset filename")
	}
	if strings.ContainsAny(name, `/\`) || strings.Contains(name, "..") || filepath.Base(name) != name {
		return fmt.Errorf("updater: disallowed path characters in asset filename %q", name)
	}
	for _, r := range name {
		if !((r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '.' || r == '_' || r == '-') {
			return fmt.Errorf("updater: disallowed character in asset filename %q", name)
		}
	}
	if hasForbiddenAssetSuffix(name) {
		return fmt.Errorf("updater: refusing archive or metadata asset %q as raw binary", name)
	}
	const prefix = "verdor-daemon-"
	if !strings.HasPrefix(name, prefix) {
		return fmt.Errorf("updater: asset filename %q must start with %q", name, prefix)
	}
	lower := strings.ToLower(name)
	if targetOS == "windows" {
		if !strings.HasSuffix(lower, ".exe") {
			return fmt.Errorf("updater: windows asset filename %q must end with .exe", name)
		}
	} else {
		if strings.HasSuffix(lower, ".exe") {
			return fmt.Errorf("updater: unix asset filename %q must not end with .exe", name)
		}
	}
	expectedSuffix := "-" + targetOS + "-" + targetArch
	if targetOS == "windows" {
		expectedSuffix += ".exe"
	}
	if !strings.HasSuffix(name, expectedSuffix) || len(name) <= len(prefix)+len(expectedSuffix) {
		return fmt.Errorf("updater: asset filename %q does not match platform pattern verdor-daemon-<version>%s", name, expectedSuffix)
	}
	return nil
}

func extractRawURLPath(raw string) string {
	afterScheme := raw
	if idx := strings.Index(raw, "://"); idx >= 0 {
		afterScheme = raw[idx+3:]
	}
	if q := strings.IndexAny(afterScheme, "?#"); q >= 0 {
		afterScheme = afterScheme[:q]
	}
	slash := strings.IndexByte(afterScheme, '/')
	if slash < 0 {
		return ""
	}
	return afterScheme[slash:]
}

func validateSafeURLPath(rawURL string, parsed *url.URL) error {
	rawPath := extractRawURLPath(rawURL)
	for _, candidate := range []string{rawPath, parsed.RawPath, parsed.Path} {
		lower := strings.ToLower(candidate)
		if strings.Contains(lower, `\`) ||
			strings.Contains(lower, "%5c") ||
			strings.Contains(lower, "%2e") ||
			strings.Contains(lower, "%2f") ||
			strings.Contains(lower, "%00") ||
			strings.ContainsRune(candidate, '\x00') {
			return errors.New("updater: disallowed ambiguous path encoding or separator")
		}
	}
	for _, seg := range strings.Split(parsed.Path, "/") {
		if seg == "." || seg == ".." {
			return errors.New("updater: disallowed path traversal segment")
		}
	}
	for _, seg := range strings.Split(rawPath, "/") {
		if seg == "." || seg == ".." {
			return errors.New("updater: disallowed path traversal segment")
		}
	}
	return nil
}

func validateCommonURLAuthority(raw string) (*url.URL, string, bool, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.ContainsAny(trimmed, "\r\n\t ") {
		return nil, "", false, errors.New("updater: invalid empty or whitespace url")
	}
	parsed, err := url.Parse(trimmed)
	if err != nil {
		return nil, "", false, err
	}
	if parsed.User != nil {
		return nil, "", false, errors.New("updater: disallowed userinfo in url")
	}
	host := strings.ToLower(parsed.Hostname())
	if host == "" {
		return nil, "", false, errors.New("updater: missing url host")
	}
	if err := validateSafeURLPath(trimmed, parsed); err != nil {
		return nil, "", false, err
	}
	loopback := isLoopbackHost(host)
	if loopback {
		if parsed.Scheme != "https" && parsed.Scheme != "http" {
			return nil, "", false, fmt.Errorf("updater: disallowed scheme %q", parsed.Scheme)
		}
		return parsed, host, true, nil
	}
	if parsed.Scheme != "https" {
		return nil, "", false, fmt.Errorf("updater: disallowed non-https scheme %q", parsed.Scheme)
	}
	if port := parsed.Port(); port != "" && port != "443" {
		return nil, "", false, fmt.Errorf("updater: disallowed non-standard port %q", port)
	}
	return parsed, host, false, nil
}

func validateOriginURL(raw string) error {
	_, _, _, err := validateCommonURLAuthority(raw)
	return err
}

func validateOriginRedirectTarget(raw string, allowLoopback bool) error {
	_, _, loopback, err := validateCommonURLAuthority(raw)
	if err != nil {
		return err
	}
	if loopback && !allowLoopback {
		return errors.New("updater: disallowed redirect from remote origin to loopback")
	}
	return nil
}

func isLoopbackOrigin(origin string) bool {
	_, _, loopback, err := validateCommonURLAuthority(origin)
	return err == nil && loopback
}

func validateDownloadURL(raw string, allowLoopback bool) error {
	parsed, host, loopback, err := validateCommonURLAuthority(raw)
	if err != nil {
		return err
	}
	if loopback {
		if !allowLoopback {
			return fmt.Errorf("updater: disallowed loopback download host %q for non-loopback update origin", host)
		}
		return nil
	}
	if host == "github.com" {
		if !strings.HasPrefix(parsed.Path, "/") {
			return errors.New("disallowed github repository path")
		}
		segs := strings.Split(strings.TrimPrefix(parsed.Path, "/"), "/")
		if len(segs) != 6 {
			return errors.New("disallowed github release path structure")
		}
		for _, seg := range segs {
			if seg == "" || seg == "." || seg == ".." {
				return errors.New("disallowed github release path segment")
			}
		}
		if segs[0] != "VerdorAI" || segs[1] != "VerdorDaemon" || segs[2] != "releases" || segs[3] != "download" {
			return errors.New("disallowed github repository path")
		}
		if hasForbiddenAssetSuffix(segs[5]) {
			return fmt.Errorf("disallowed archive or metadata download asset %q", segs[5])
		}
		return nil
	}
	if host == "objects.githubusercontent.com" ||
		host == "release-assets.githubusercontent.com" ||
		isAllowedVerdorHost(host) {
		return nil
	}
	return fmt.Errorf("disallowed download host %q", host)
}

func validateDownloadRedirectTarget(via []*http.Request, targetRaw string, allowLoopback bool) error {
	if err := validateDownloadURL(targetRaw, allowLoopback); err != nil {
		return err
	}
	if len(via) > 0 && via[0] != nil && via[0].URL != nil {
		initialLoopback := isLoopbackHost(strings.ToLower(via[0].URL.Hostname()))
		targetParsed, err := url.Parse(strings.TrimSpace(targetRaw))
		if err != nil {
			return err
		}
		if !initialLoopback && isLoopbackHost(strings.ToLower(targetParsed.Hostname())) {
			return errors.New("updater: disallowed redirect from remote host to loopback")
		}
	}
	return nil
}

func isAllowedVerdorHost(host string) bool {
	if host == "verdor.dev" {
		return true
	}
	if !strings.HasSuffix(host, ".verdor.dev") {
		return false
	}
	prefix := strings.TrimSuffix(host, ".verdor.dev")
	return prefix != "" && !strings.HasPrefix(prefix, ".") && !strings.HasSuffix(prefix, ".") && !strings.Contains(prefix, "..")
}

func isLoopbackHost(host string) bool {
	return host == "127.0.0.1" || host == "localhost" || host == "::1"
}

func downloadSingleSource(
	ctx context.Context,
	client *http.Client,
	rawURL string,
	dstPath string,
	expectedSize int64,
	onProgress ProgressFunc,
) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return err
	}
	req.Header.Set("User-Agent", "VerdorDaemon-Updater/1.0")

	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("HTTP %d", resp.StatusCode)
	}

	out, err := os.OpenFile(dstPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	defer func() { _ = out.Close() }()

	total := resp.ContentLength
	if total <= 0 && expectedSize > 0 {
		total = expectedSize
	}

	var reader io.Reader = io.LimitReader(resp.Body, maxBinaryBytes+1)
	var pw *progressReader
	if onProgress != nil {
		pw = &progressReader{
			r:          reader,
			total:      total,
			onProgress: onProgress,
		}
		reader = pw
	}

	n, err := io.Copy(out, reader)
	if err != nil {
		return err
	}
	if n > maxBinaryBytes {
		return errors.New("binary exceeds safety size budget")
	}
	if pw != nil {
		pw.finish(n)
	}
	return nil
}

type progressReader struct {
	r           io.Reader
	total       int64
	downloaded  int64
	lastPercent int
	hasReported bool
	onProgress  ProgressFunc
}

// Read 实现 [io.Reader]，在读取下载流的同时按单调递增百分比触发进度回调。
func (p *progressReader) Read(buf []byte) (int, error) {
	n, err := p.r.Read(buf)
	if n > 0 {
		p.downloaded += int64(n)
		if p.total > 0 {
			pct := int((p.downloaded * 100) / p.total)
			if pct > 100 {
				pct = 100
			}
			if !p.hasReported || pct > p.lastPercent {
				p.hasReported = true
				p.lastPercent = pct
				p.onProgress(p.downloaded, p.total, uint32(pct))
			}
		}
	}
	return n, err
}

func (p *progressReader) finish(finalBytes int64) {
	total := p.total
	if total <= 0 {
		total = finalBytes
	}
	if !p.hasReported || p.lastPercent < 100 {
		p.hasReported = true
		p.lastPercent = 100
		p.onProgress(finalBytes, total, 100)
	}
}
