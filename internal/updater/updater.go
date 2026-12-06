package updater

import (
	"archive/tar"
	"archive/zip"
	"compress/gzip"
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
	"time"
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

	maxArchiveBytes = 256 * 1024 * 1024
)

// DefaultEd25519PublicKeyBase64 为幽篁 2026 发行离线验签公钥默认值（支持构建期 `-ldflags -X` 注入）。
var DefaultEd25519PublicKeyBase64 = "kgKB2NJ0Ue+V+4LeuSY1qygPvE0Us91iQGr3jLF8KUI="

// SourceEntry 描述单个按优先级排序的可调度下载源。
type SourceEntry struct {
	Kind     string `json:"kind"`
	Label    string `json:"label"`
	Priority int    `json:"priority"`
	URL      string `json:"url"`
}

// AssetInfo 描述 `/update/api/v1/check` 返回的目标平台安装包元信息与校验摘要。
type AssetInfo struct {
	Filename     string        `json:"filename"`
	OS           string        `json:"os"`
	Arch         string        `json:"arch"`
	Kind         string        `json:"kind"`
	URL          string        `json:"url"`
	Sources      []SourceEntry `json:"sources"`
	Size         int64         `json:"size"`
	SHA256       string        `json:"sha256"`
	SignatureAlg string        `json:"signature_alg"`
	Signature    string        `json:"signature"`
}

// CheckResponse 对应 `GET /update/api/v1/check` 返回的 JSON 契约。
type CheckResponse struct {
	App                 string     `json:"app"`
	Channel             string     `json:"channel"`
	HasUpdate           bool       `json:"has_update"`
	UpdateUrgency       string     `json:"update_urgency"`
	LatestVersion       string     `json:"latest_version"`
	Mandatory           bool       `json:"mandatory"`
	MinSupportedVersion string     `json:"min_supported_version"`
	MinCoreProtocol     uint32     `json:"min_core_protocol"`
	ReleaseNotes        string     `json:"release_notes"`
	PublishedAt         string     `json:"published_at"`
	HTMLURL             string     `json:"html_url"`
	Asset               *AssetInfo `json:"asset"`
}

// Options 控制自更新检查、验签与替换行为。
type Options struct {
	BaseURL         string
	Channel         string
	CurrentVersion  string
	CoreProtocol    uint32
	PublicKeyBase64 string
	TargetBinary    string
	HTTPClient      *http.Client
}

// SelfUpdateOutcome 描述一次完整 `SelfUpdate` 执行结果。
type SelfUpdateOutcome struct {
	Checked         CheckResponse `json:"checked"`
	Updated         bool          `json:"updated"`
	ReplacedBinary  string        `json:"replaced_binary,omitempty"`
	SelectedSource  string        `json:"selected_source,omitempty"`
	VerifiedEd25519 bool          `json:"verified_ed25519"`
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
	channel := strings.TrimSpace(opts.Channel)
	if channel == "" {
		channel = "stable"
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
		client = &http.Client{
			Timeout: DefaultCheckTimeout,
			CheckRedirect: func(req *http.Request, via []*http.Request) error {
				if len(via) >= 5 {
					return errors.New("updater: too many check redirects")
				}
				return validateOriginURL(req.URL.String())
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

// DownloadWithFallback 按优先级依次尝试多下载源，单个源首包超时或非 200 时自动回退下一源。
func DownloadWithFallback(
	ctx context.Context,
	sources []SourceEntry,
	dstPath string,
	client *http.Client,
) (string, error) {
	if len(sources) == 0 {
		return "", errors.New("updater: no download sources provided")
	}

	if client == nil {
		tr := http.DefaultTransport.(*http.Transport).Clone()
		tr.ResponseHeaderTimeout = DefaultDownloadHeaderTimeout
		client = &http.Client{
			Transport: tr,
			Timeout:   5 * time.Minute,
			CheckRedirect: func(req *http.Request, via []*http.Request) error {
				if len(via) >= 6 {
					return errors.New("updater: too many download redirects")
				}
				return validateDownloadURL(req.URL.String())
			},
		}
	}

	var errs []string
	for _, src := range sources {
		if err := validateDownloadURL(src.URL); err != nil {
			errs = append(errs, fmt.Sprintf("%s: %v", src.Kind, err))
			continue
		}
		if err := downloadSingleSource(ctx, client, src.URL, dstPath); err != nil {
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

// ExtractBinary 从 `.tar.gz` / `.zip` 发行归档中安全提取目标二进制至 `extractDir`，防御目录穿越。
func ExtractBinary(archivePath string, targetName string, extractDir string) (string, error) {
	lower := strings.ToLower(archivePath)
	switch {
	case strings.HasSuffix(lower, ".tar.gz") || strings.HasSuffix(lower, ".tgz"):
		return extractFromTarGz(archivePath, targetName, extractDir)
	case strings.HasSuffix(lower, ".zip"):
		return extractFromZip(archivePath, targetName, extractDir)
	default:
		return "", fmt.Errorf("updater: unsupported archive format %q", filepath.Base(archivePath))
	}
}

// AtomicReplaceBinary 在同分区使用临时文件安全原子替换运行期二进制（Windows 先移走旧 `.exe` 为 `.old`）。
func AtomicReplaceBinary(newBinaryPath string, targetBinaryPath string) error {
	targetAbs, err := filepath.Abs(targetBinaryPath)
	if err != nil {
		return fmt.Errorf("updater: resolve target path: %w", err)
	}
	targetDir := filepath.Dir(targetAbs)

	src, err := os.Open(newBinaryPath)
	if err != nil {
		return fmt.Errorf("updater: open extracted binary: %w", err)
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

// SelfUpdate 执行端到端自更新流水线：检查版本 -> 多源下载 -> 完整性验签 -> 解压 -> 原子替换。
func SelfUpdate(ctx context.Context, opts Options) (SelfUpdateOutcome, error) {
	checked, err := CheckUpdate(ctx, opts)
	if err != nil {
		return SelfUpdateOutcome{}, err
	}
	if !checked.HasUpdate || checked.Asset == nil {
		return SelfUpdateOutcome{Checked: checked, Updated: false}, nil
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

	safeArchiveBase := filepath.Base(strings.TrimSpace(checked.Asset.Filename))
	if safeArchiveBase == "" || safeArchiveBase == "." || safeArchiveBase == ".." {
		return SelfUpdateOutcome{}, errors.New("updater: invalid asset filename")
	}
	archivePath := filepath.Join(tmpDir, safeArchiveBase)
	usedURL, err := DownloadWithFallback(ctx, sources, archivePath, opts.HTTPClient)
	if err != nil {
		return SelfUpdateOutcome{}, err
	}

	pubKey, err := ResolvePublicKey(opts.PublicKeyBase64)
	if err != nil {
		return SelfUpdateOutcome{}, err
	}
	if err := VerifyFileIntegrity(archivePath, checked.Asset.SHA256, checked.Asset.Signature, pubKey); err != nil {
		return SelfUpdateOutcome{}, err
	}

	binName := "verdor"
	if runtime.GOOS == "windows" {
		binName = "verdor.exe"
	}
	extractedPath, err := ExtractBinary(archivePath, binName, tmpDir)
	if err != nil {
		return SelfUpdateOutcome{}, err
	}

	targetBinary := opts.TargetBinary
	if strings.TrimSpace(targetBinary) == "" {
		targetBinary, err = os.Executable()
		if err != nil {
			return SelfUpdateOutcome{}, fmt.Errorf("updater: locate current executable: %w", err)
		}
	}

	if err := AtomicReplaceBinary(extractedPath, targetBinary); err != nil {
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

// ==============================
// 私有 URL 校验、网络流与归档解包辅助
// ==============================

func resolveUpdateOrigin(explicit string) string {
	if s := strings.TrimSpace(explicit); s != "" {
		return strings.TrimRight(s, "/")
	}
	if envURL := strings.TrimSpace(os.Getenv("VERDOR_UPDATE_BASE_URL")); envURL != "" {
		return strings.TrimRight(envURL, "/")
	}
	return DefaultUpdateOrigin
}

func validateOriginURL(raw string) error {
	parsed, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return err
	}
	host := strings.ToLower(parsed.Hostname())
	if host == "" {
		return errors.New("updater: missing origin host")
	}
	if isLoopbackHost(host) {
		if parsed.Scheme == "https" || parsed.Scheme == "http" {
			return nil
		}
		return fmt.Errorf("updater: disallowed scheme %q", parsed.Scheme)
	}
	if parsed.Scheme != "https" {
		return fmt.Errorf("updater: disallowed non-https origin %q", parsed.Scheme)
	}
	return nil
}

func validateDownloadURL(raw string) error {
	parsed, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return err
	}
	host := strings.ToLower(parsed.Hostname())
	if host == "" {
		return errors.New("updater: missing download host")
	}
	if isLoopbackHost(host) {
		if parsed.Scheme == "https" || parsed.Scheme == "http" {
			return nil
		}
		return fmt.Errorf("disallowed download scheme %q", parsed.Scheme)
	}
	if parsed.Scheme != "https" {
		return fmt.Errorf("disallowed download scheme %q", parsed.Scheme)
	}
	if host == "github.com" {
		if strings.HasPrefix(parsed.Path, "/VerdorAI/Verdor/") {
			return nil
		}
		return errors.New("disallowed github repository path")
	}
	if host == "objects.githubusercontent.com" ||
		host == "release-assets.githubusercontent.com" ||
		host == "verdor.dev" ||
		strings.HasSuffix(host, ".verdor.dev") {
		return nil
	}
	return fmt.Errorf("disallowed download host %q", host)
}

func isLoopbackHost(host string) bool {
	return host == "127.0.0.1" || host == "localhost" || host == "::1"
}

func downloadSingleSource(ctx context.Context, client *http.Client, rawURL string, dstPath string) error {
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

	n, err := io.Copy(out, io.LimitReader(resp.Body, maxArchiveBytes+1))
	if err != nil {
		return err
	}
	if n > maxArchiveBytes {
		return errors.New("archive exceeds safety size budget")
	}
	return nil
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

func isSafeArchiveBinaryMatch(entryName string, targetName string) bool {
	cleaned := filepath.Clean(entryName)
	if filepath.IsAbs(cleaned) || strings.HasPrefix(cleaned, "..") || strings.Contains(cleaned, ".."+string(filepath.Separator)) {
		return false
	}
	return filepath.Base(cleaned) == targetName
}

func extractFromTarGz(archivePath string, targetName string, extractDir string) (string, error) {
	f, err := os.Open(archivePath)
	if err != nil {
		return "", err
	}
	defer func() { _ = f.Close() }()

	gz, err := gzip.NewReader(f)
	if err != nil {
		return "", fmt.Errorf("updater: open gzip stream: %w", err)
	}
	defer func() { _ = gz.Close() }()

	tr := tar.NewReader(gz)
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return "", fmt.Errorf("updater: read tar header: %w", err)
		}
		if hdr.Typeflag != tar.TypeReg || !isSafeArchiveBinaryMatch(hdr.Name, targetName) {
			continue
		}
		outPath := filepath.Join(extractDir, targetName)
		out, err := os.OpenFile(outPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o755)
		if err != nil {
			return "", err
		}
		_, copyErr := io.Copy(out, io.LimitReader(tr, maxArchiveBytes))
		closeErr := out.Close()
		if copyErr != nil {
			return "", copyErr
		}
		if closeErr != nil {
			return "", closeErr
		}
		return outPath, nil
	}
	return "", fmt.Errorf("updater: binary %q not found in tar.gz archive", targetName)
}

func extractFromZip(archivePath string, targetName string, extractDir string) (string, error) {
	zr, err := zip.OpenReader(archivePath)
	if err != nil {
		return "", fmt.Errorf("updater: open zip archive: %w", err)
	}
	defer func() { _ = zr.Close() }()

	for _, entry := range zr.File {
		mode := entry.Mode()
		if entry.FileInfo().IsDir() || !mode.IsRegular() || !isSafeArchiveBinaryMatch(entry.Name, targetName) {
			continue
		}
		rc, err := entry.Open()
		if err != nil {
			return "", err
		}
		outPath := filepath.Join(extractDir, targetName)
		out, err := os.OpenFile(outPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o755)
		if err != nil {
			_ = rc.Close()
			return "", err
		}
		_, copyErr := io.Copy(out, io.LimitReader(rc, maxArchiveBytes))
		closeOutErr := out.Close()
		_ = rc.Close()
		if copyErr != nil {
			return "", copyErr
		}
		if closeOutErr != nil {
			return "", closeOutErr
		}
		return outPath, nil
	}
	return "", fmt.Errorf("updater: binary %q not found in zip archive", targetName)
}
