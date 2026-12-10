package browser

import (
	"archive/zip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

// ==============================
// 导出托管浏览器内核按需安装器
// ==============================

const (
	// DefaultChromeForTestingManifestURL 是官方 Chrome for Testing 稳定版下载清单地址。
	DefaultChromeForTestingManifestURL = "https://googlechromelabs.github.io/chrome-for-testing/last-known-good-versions-with-downloads.json"

	maxManagedManifestBytes = 4 << 20   // 4 MiB 清单读取上限
	maxManagedArchiveBytes  = 350 << 20 // 350 MiB 归档单包体积上限
	maxExtractedFileBytes   = 400 << 20 // 单文件解压保护上限
	maxExtractedFiles       = 4096      // 归档总文件数上限
)

// ManagedInstallProgress 描述流式安装托管浏览器内核的阶段与进度快照。
type ManagedInstallProgress struct {
	Stage           string
	Percent         uint32
	DownloadedBytes uint64
	TotalBytes      uint64
	Message         string
	Done            bool
	Runtime         RuntimeProbeResult
}

// ManagedInstallerOptions 配置托管轻量浏览器内核下载源与校验行为。
type ManagedInstallerOptions struct {
	DaemonDir      string       // ~/.verdor/daemon 根目录
	ManifestURL    string       // 可选覆盖下载清单地址（默认官方 Chrome for Testing 稳定版）
	HTTPClient     *http.Client // 可选覆盖 HTTP 客户端（用于测试）
	GOOS           string       // 可选覆盖平台（默认 runtime.GOOS）
	GOARCH         string       // 可选覆盖架构（默认 runtime.GOARCH）
	AllowInsecure  bool         // 仅测试用：允许 http:// 本地测试端点
	ExpectedSHA256 string       // 可选调用方显式钉扎的归档 SHA-256（清单未提供时用于校验）
}

type cftManifest struct {
	Channels map[string]struct {
		Version   string `json:"version"`
		Revision  string `json:"revision"`
		Downloads map[string][]struct {
			Platform string `json:"platform"`
			URL      string `json:"url"`
			SHA256   string `json:"sha256,omitempty"`
		} `json:"downloads"`
	} `json:"channels"`
}

// InstallManagedKernel 在用户显式触发后流式下载官方 chrome-headless-shell、校验完整性并原子落盘至
// ~/.verdor/daemon/browsers/<platform-arch>/<revision>/（0700 权限、防 Zip Slip、防软链）。
func InstallManagedKernel(
	ctx context.Context,
	opts ManagedInstallerOptions,
	onProgress func(ManagedInstallProgress),
) (RuntimeProbeResult, error) {
	if strings.TrimSpace(opts.DaemonDir) == "" {
		return RuntimeProbeResult{}, errors.New("browser: daemon dir is required")
	}
	goos := opts.GOOS
	if goos == "" {
		goos = runtime.GOOS
	}
	goarch := opts.GOARCH
	if goarch == "" {
		goarch = runtime.GOARCH
	}
	manifestURL := strings.TrimSpace(opts.ManifestURL)
	if manifestURL == "" {
		manifestURL = DefaultChromeForTestingManifestURL
	}
	if !opts.AllowInsecure && !strings.HasPrefix(strings.ToLower(manifestURL), "https://") {
		return RuntimeProbeResult{}, errors.New("browser: managed manifest url must use https")
	}

	client := opts.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Minute}
	}

	emit := func(p ManagedInstallProgress) {
		if onProgress != nil {
			onProgress(p)
		}
	}

	emit(ManagedInstallProgress{
		Stage:   "resolving",
		Percent: 2,
		Message: "正在获取兼容浏览器内核版本信息…",
	})

	platKey := managedPlatformKey(goos, goarch)
	revision, downloadURL, manifestSHA, err := resolveManagedDownloadURL(ctx, client, manifestURL, platKey, opts.AllowInsecure)
	if err != nil {
		return RuntimeProbeResult{}, err
	}

	browsersRoot := filepath.Join(opts.DaemonDir, "browsers")
	if err := ensurePrivateBrowserDir(browsersRoot); err != nil {
		return RuntimeProbeResult{}, err
	}
	platDir := managedPlatformDir(opts.DaemonDir, goos, goarch)
	if err := ensurePrivateBrowserDir(platDir); err != nil {
		return RuntimeProbeResult{}, err
	}

	tmpZip, err := os.CreateTemp(platDir, "kernel-*.zip.tmp")
	if err != nil {
		return RuntimeProbeResult{}, fmt.Errorf("browser: create temp archive: %w", err)
	}
	tmpZipPath := tmpZip.Name()
	defer func() {
		_ = tmpZip.Close()
		_ = os.Remove(tmpZipPath)
	}()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, downloadURL, nil)
	if err != nil {
		return RuntimeProbeResult{}, fmt.Errorf("browser: build download request: %w", err)
	}
	req.Header.Set("User-Agent", "VerdorDaemon/1.0")
	resp, err := client.Do(req)
	if err != nil {
		return RuntimeProbeResult{}, fmt.Errorf("browser: download managed kernel failed: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return RuntimeProbeResult{}, fmt.Errorf("browser: download managed kernel http %d", resp.StatusCode)
	}
	if resp.ContentLength > maxManagedArchiveBytes {
		return RuntimeProbeResult{}, fmt.Errorf("browser: managed archive exceeds %d bytes limit", maxManagedArchiveBytes)
	}

	totalBytes := uint64(0)
	if resp.ContentLength > 0 {
		totalBytes = uint64(resp.ContentLength)
	}

	hasher := sha256.New()
	limited := io.LimitReader(resp.Body, maxManagedArchiveBytes+1)
	buf := make([]byte, 64*1024)
	var downloaded uint64
	lastReport := time.Time{}

	for {
		n, readErr := limited.Read(buf)
		if n > 0 {
			downloaded += uint64(n)
			if downloaded > maxManagedArchiveBytes {
				return RuntimeProbeResult{}, fmt.Errorf("browser: managed archive exceeds %d bytes limit", maxManagedArchiveBytes)
			}
			if _, wErr := tmpZip.Write(buf[:n]); wErr != nil {
				return RuntimeProbeResult{}, fmt.Errorf("browser: write temp archive: %w", wErr)
			}
			_, _ = hasher.Write(buf[:n])

			now := time.Now()
			if lastReport.IsZero() || now.Sub(lastReport) >= 180*time.Millisecond {
				lastReport = now
				pct := uint32(10)
				if totalBytes > 0 {
					pct = uint32(5 + (downloaded*75)/totalBytes)
					if pct > 80 {
						pct = 80
					}
				}
				emit(ManagedInstallProgress{
					Stage:           "downloading",
					Percent:         pct,
					DownloadedBytes: downloaded,
					TotalBytes:      totalBytes,
					Message:         "正在下载内置浏览器内核…",
				})
			}
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			return RuntimeProbeResult{}, fmt.Errorf("browser: stream download failed: %w", readErr)
		}
	}
	if err := tmpZip.Close(); err != nil {
		return RuntimeProbeResult{}, fmt.Errorf("browser: close temp archive: %w", err)
	}

	emit(ManagedInstallProgress{
		Stage:           "verifying",
		Percent:         84,
		DownloadedBytes: downloaded,
		TotalBytes:      totalBytes,
		Message:         "正在校验安装包完整性…",
	})

	archiveSHA := hex.EncodeToString(hasher.Sum(nil))
	expectedSHA := strings.TrimSpace(opts.ExpectedSHA256)
	if expectedSHA == "" {
		expectedSHA = strings.TrimSpace(manifestSHA)
	}
	if expectedSHA != "" && !strings.EqualFold(archiveSHA, expectedSHA) {
		return RuntimeProbeResult{}, fmt.Errorf("browser: archive sha256 mismatch (got %s, want %s)", archiveSHA, expectedSHA)
	}

	emit(ManagedInstallProgress{
		Stage:           "extracting",
		Percent:         90,
		DownloadedBytes: downloaded,
		TotalBytes:      totalBytes,
		Message:         "正在解压并装配内置浏览器内核…",
	})

	revDirName := sanitizeRevisionDir(revision)
	stagingDir, err := os.MkdirTemp(platDir, "stage-"+revDirName+"-*")
	if err != nil {
		return RuntimeProbeResult{}, fmt.Errorf("browser: create staging dir: %w", err)
	}
	cleanupStaging := true
	defer func() {
		if cleanupStaging {
			_ = os.RemoveAll(stagingDir)
		}
	}()
	if err := os.Chmod(stagingDir, 0o700); err != nil {
		return RuntimeProbeResult{}, fmt.Errorf("browser: chmod staging dir: %w", err)
	}

	if err := safeExtractZip(tmpZipPath, stagingDir); err != nil {
		return RuntimeProbeResult{}, err
	}

	execAbs, err := locateExtractedKernelBinary(stagingDir, goos)
	if err != nil {
		return RuntimeProbeResult{}, err
	}
	if goos != "windows" {
		_ = os.Chmod(execAbs, 0o700)
	}
	binSHA, err := computeFileSHA256(execAbs)
	if err != nil {
		return RuntimeProbeResult{}, fmt.Errorf("browser: hash extracted binary: %w", err)
	}

	finalRevDir := filepath.Join(platDir, revDirName)
	_ = os.RemoveAll(finalRevDir)
	if err := os.Rename(stagingDir, finalRevDir); err != nil {
		return RuntimeProbeResult{}, fmt.Errorf("browser: promote extracted kernel: %w", err)
	}
	cleanupStaging = false

	relFromStage, err := filepath.Rel(stagingDir, execAbs)
	if err != nil {
		return RuntimeProbeResult{}, fmt.Errorf("browser: compute relative binary path: %w", err)
	}
	relFromPlat := filepath.Join(revDirName, relFromStage)

	rec := managedActiveRecord{
		Revision:       revision,
		Platform:       platKey,
		ExecutableRel:  relFromPlat,
		ArchiveSHA256:  archiveSHA,
		BinarySHA256:   binSHA,
		InstalledAtISO: time.Now().UTC().Format(time.RFC3339),
	}
	recBytes, err := json.MarshalIndent(rec, "", "  ")
	if err != nil {
		return RuntimeProbeResult{}, fmt.Errorf("browser: marshal active record: %w", err)
	}
	activeTmp := filepath.Join(platDir, ".active.json.tmp")
	activeFinal := filepath.Join(platDir, "active.json")
	if err := os.WriteFile(activeTmp, append(recBytes, '\n'), 0o600); err != nil {
		return RuntimeProbeResult{}, fmt.Errorf("browser: write active record: %w", err)
	}
	if err := os.Rename(activeTmp, activeFinal); err != nil {
		_ = os.Remove(activeTmp)
		return RuntimeProbeResult{}, fmt.Errorf("browser: commit active record: %w", err)
	}

	probed, ok := probeManagedRuntime(opts.DaemonDir, goos, goarch)
	if !ok {
		return RuntimeProbeResult{}, errors.New("browser: installed managed kernel failed post-install verification")
	}

	emit(ManagedInstallProgress{
		Stage:           "ready",
		Percent:         100,
		DownloadedBytes: downloaded,
		TotalBytes:      totalBytes,
		Message:         "内置浏览器内核已就绪",
		Done:            true,
		Runtime:         probed,
	})
	return probed, nil
}

// ==============================
// 私有清单解析与防 Zip Slip 解压助手
// ==============================

func resolveManagedDownloadURL(
	ctx context.Context,
	client *http.Client,
	manifestURL string,
	platKey string,
	allowInsecure bool,
) (revision, downloadURL, sha256Hex string, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, manifestURL, nil)
	if err != nil {
		return "", "", "", fmt.Errorf("browser: build manifest request: %w", err)
	}
	req.Header.Set("User-Agent", "VerdorDaemon/1.0")
	resp, err := client.Do(req)
	if err != nil {
		return "", "", "", fmt.Errorf("browser: fetch browser manifest: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return "", "", "", fmt.Errorf("browser: manifest http status %d", resp.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxManagedManifestBytes))
	if err != nil {
		return "", "", "", fmt.Errorf("browser: read manifest: %w", err)
	}
	var manifest cftManifest
	if err := json.Unmarshal(raw, &manifest); err != nil {
		return "", "", "", fmt.Errorf("browser: parse manifest json: %w", err)
	}
	stable, ok := manifest.Channels["Stable"]
	if !ok {
		return "", "", "", errors.New("browser: Stable channel missing in manifest")
	}

	// 优先选择体积更小的 chrome-headless-shell，缺失时回退至 chrome。
	for _, bundle := range []string{"chrome-headless-shell", "chrome"} {
		for _, item := range stable.Downloads[bundle] {
			if strings.EqualFold(item.Platform, platKey) && strings.TrimSpace(item.URL) != "" {
				if !allowInsecure && !strings.HasPrefix(strings.ToLower(item.URL), "https://") {
					return "", "", "", errors.New("browser: download url in manifest must use https")
				}
				rev := strings.TrimSpace(stable.Version)
				if rev == "" {
					rev = strings.TrimSpace(stable.Revision)
				}
				if rev == "" {
					rev = "stable"
				}
				return rev, strings.TrimSpace(item.URL), strings.TrimSpace(item.SHA256), nil
			}
		}
	}
	return "", "", "", fmt.Errorf("browser: no compatible managed kernel published for platform %s", platKey)
}

func safeExtractZip(zipPath, destDir string) error {
	zr, err := zip.OpenReader(zipPath)
	if err != nil {
		return fmt.Errorf("browser: open zip archive: %w", err)
	}
	defer zr.Close()

	if len(zr.File) > maxExtractedFiles {
		return fmt.Errorf("browser: archive contains too many entries (%d)", len(zr.File))
	}

	absDest, err := filepath.Abs(destDir)
	if err != nil {
		return err
	}
	destPrefix := absDest + string(filepath.Separator)

	for _, f := range zr.File {
		// 严禁归档内携带符号链接，防解压目录逃逸。
		if f.Mode()&os.ModeSymlink != 0 {
			continue
		}
		cleanName := filepath.Clean(f.Name)
		if cleanName == "." || filepath.IsAbs(cleanName) || strings.HasPrefix(cleanName, "..") {
			return fmt.Errorf("browser: unsafe archive path %q", f.Name)
		}
		targetPath := filepath.Join(absDest, cleanName)
		if !strings.HasPrefix(targetPath, destPrefix) {
			return fmt.Errorf("browser: archive path escapes target dir: %q", f.Name)
		}

		if f.FileInfo().IsDir() {
			if err := os.MkdirAll(targetPath, 0o700); err != nil {
				return fmt.Errorf("browser: mkdir %s: %w", targetPath, err)
			}
			continue
		}
		if err := os.MkdirAll(filepath.Dir(targetPath), 0o700); err != nil {
			return fmt.Errorf("browser: mkdir parent %s: %w", targetPath, err)
		}

		rc, err := f.Open()
		if err != nil {
			return fmt.Errorf("browser: open archive entry %q: %w", f.Name, err)
		}
		perm := f.Mode().Perm() & 0o700
		if perm == 0 {
			perm = 0o600
		}
		outFile, err := os.OpenFile(targetPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, perm)
		if err != nil {
			_ = rc.Close()
			return fmt.Errorf("browser: create extracted file %s: %w", targetPath, err)
		}
		written, copyErr := io.Copy(outFile, io.LimitReader(rc, maxExtractedFileBytes+1))
		closeErr := outFile.Close()
		_ = rc.Close()
		if copyErr != nil {
			return fmt.Errorf("browser: extract %q: %w", f.Name, copyErr)
		}
		if closeErr != nil {
			return fmt.Errorf("browser: close %q: %w", f.Name, closeErr)
		}
		if written > maxExtractedFileBytes {
			return fmt.Errorf("browser: extracted file %q exceeds size limit", f.Name)
		}
	}
	return nil
}

func locateExtractedKernelBinary(rootDir, goos string) (string, error) {
	var wantedNames []string
	switch goos {
	case "windows":
		wantedNames = []string{"chrome-headless-shell.exe", "chrome.exe"}
	case "darwin":
		wantedNames = []string{"chrome-headless-shell", "Google Chrome for Testing", "Chromium"}
	default:
		wantedNames = []string{"chrome-headless-shell", "chrome"}
	}

	var matched string
	_ = filepath.WalkDir(rootDir, func(p string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() || d.Type()&os.ModeSymlink != 0 {
			return nil
		}
		base := d.Name()
		for _, want := range wantedNames {
			if base == want {
				matched = p
				return filepath.SkipAll
			}
		}
		return nil
	})
	if matched == "" {
		return "", errors.New("browser: compatible kernel executable not found inside extracted archive")
	}
	return matched, nil
}

func sanitizeRevisionDir(rev string) string {
	var b strings.Builder
	for _, r := range strings.TrimSpace(rev) {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '.' || r == '-' || r == '_' {
			b.WriteRune(r)
		}
	}
	if b.Len() == 0 {
		return "stable"
	}
	return b.String()
}

func ensurePrivateBrowserDir(dir string) error {
	if info, err := os.Lstat(dir); err == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("browser: private directory %s must not be a symlink", dir)
		}
		if !info.IsDir() {
			return fmt.Errorf("browser: path %s is not a directory", dir)
		}
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return os.MkdirAll(dir, 0o700)
}
