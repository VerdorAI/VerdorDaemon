package browser

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// ==============================
// 导出四级内核探测结果与探测入口
// ==============================

// 浏览器内核探测来源枚举常量。
const (
	RuntimeSourceCustom  = "custom"  // 用户在 settings.browser.executable_path 中显式指定的路径
	RuntimeSourceSystem  = "system"  // 宿主机已安装的 Chromium 系浏览器（Chrome / Edge / Chromium / Brave / Arc / Vivaldi）
	RuntimeSourceManaged = "managed" // Daemon 托管在 ~/.verdor/daemon/browsers/ 下的官方轻量无头内核
	RuntimeSourceMissing = "missing" // 前三级均未命中（需用户一键下载托管内核或手动指定路径）
)

// RuntimeProbeResult 描述一次四级浏览器内核探测的结构化结果。
type RuntimeProbeResult struct {
	Available       bool   // 是否已定位到可执行的兼容 Chromium 内核
	Source          string // 命中来源级别：custom | system | managed | missing
	BrowserName     string // 面向用户的友好浏览器名称（如 Google Chrome、Microsoft Edge、内置浏览器内核）
	ExecutablePath  string // 解析得到的绝对可执行文件路径（missing 时为空）
	ManagedRevision string // 若命中 managed 内核，记录其版本号
	ErrorMessage    string // 自定义路径无效或托管元数据损坏时的简要错误原因
}

// ToConfigSummaryProto 将探测结果映射为 ConfigService 摘要消息。
func (r RuntimeProbeResult) ToConfigSummaryProto() *corev1.BrowserRuntimeSummary {
	return &corev1.BrowserRuntimeSummary{
		Available:       r.Available,
		Source:          r.Source,
		BrowserName:     r.BrowserName,
		ExecutablePath:  r.ExecutablePath,
		ManagedRevision: r.ManagedRevision,
		ErrorMessage:    r.ErrorMessage,
	}
}

// ToPluginInfoProto 将探测结果连同持久化与 Cookie 授权策略映射为 PluginService 运行态消息。
func (r RuntimeProbeResult) ToPluginInfoProto(persistenceMode string, allowInternalCookies bool) *corev1.BrowserRuntimeInfo {
	return &corev1.BrowserRuntimeInfo{
		Available:            r.Available,
		Source:               r.Source,
		BrowserName:          r.BrowserName,
		ExecutablePath:       r.ExecutablePath,
		ManagedRevision:      r.ManagedRevision,
		PersistenceMode:      persistenceMode,
		AllowInternalCookies: allowInternalCookies,
		ErrorMessage:         r.ErrorMessage,
	}
}

// ProbeOptions 允许定制或隔离测试四级内核探测行为。
type ProbeOptions struct {
	DaemonDir          string                                  // ~/.verdor/daemon 根目录（用于定位 browsers/ 托管目录）
	HomeDir            string                                  // 宿主机用户家目录（用于扫描 ~/Applications）
	CustomExecutable   string                                  // settings.browser.executable_path 用户显式覆盖路径
	GOOS               string                                  // 覆盖 runtime.GOOS（测试用）
	GOARCH             string                                  // 覆盖 runtime.GOARCH（测试用）
	LookPath           func(file string) (string, error)       // 覆盖 exec.LookPath（测试用）
	SystemCandidatesFn func(goos, home string) []candidateSpec // 覆盖系统候选列表（测试用）
}

type candidateSpec struct {
	name      string
	paths     []string
	lookNames []string
}

type managedActiveRecord struct {
	Revision       string `json:"revision"`
	Platform       string `json:"platform"`
	ExecutableRel  string `json:"executable_rel"`
	ArchiveSHA256  string `json:"archive_sha256"`
	BinarySHA256   string `json:"binary_sha256"`
	InstalledAtISO string `json:"installed_at_iso"`
}

// ProbeRuntime 严格按「用户显式路径 -> 跨平台本机已装 Chromium 系浏览器 -> Daemon 托管缓存 -> missing」
// 四级瀑布流探测可用浏览器内核，全程零网络请求、绝不后台静默下载大包。
func ProbeRuntime(opts ProbeOptions) RuntimeProbeResult {
	goos := opts.GOOS
	if goos == "" {
		goos = runtime.GOOS
	}
	goarch := opts.GOARCH
	if goarch == "" {
		goarch = runtime.GOARCH
	}
	lookPath := opts.LookPath
	if lookPath == nil {
		lookPath = exec.LookPath
	}

	// 第 1 级：用户显式指定的浏览器可执行文件路径（校验失败时诚实报错，绝不静默偷换）。
	if custom := strings.TrimSpace(opts.CustomExecutable); custom != "" {
		resolved, err := validateExecutableFile(custom, goos)
		if err != nil {
			return RuntimeProbeResult{
				Available:    false,
				Source:       RuntimeSourceCustom,
				BrowserName:  "自定义浏览器",
				ErrorMessage: err.Error(),
			}
		}
		return RuntimeProbeResult{
			Available:      true,
			Source:         RuntimeSourceCustom,
			BrowserName:    inferBrowserDisplayName(resolved),
			ExecutablePath: resolved,
		}
	}

	// 第 2 级：跨平台自动扫描宿主机已安装的 Chromium 系浏览器（零额外下载）。
	candFn := opts.SystemCandidatesFn
	if candFn == nil {
		candFn = defaultSystemCandidates
	}
	for _, cand := range candFn(goos, opts.HomeDir) {
		for _, p := range cand.paths {
			if p == "" {
				continue
			}
			if resolved, err := validateExecutableFile(p, goos); err == nil {
				return RuntimeProbeResult{
					Available:      true,
					Source:         RuntimeSourceSystem,
					BrowserName:    cand.name,
					ExecutablePath: resolved,
				}
			}
		}
		for _, bin := range cand.lookNames {
			if bin == "" {
				continue
			}
			if found, err := lookPath(bin); err == nil && strings.TrimSpace(found) != "" {
				if resolved, vErr := validateExecutableFile(found, goos); vErr == nil {
					return RuntimeProbeResult{
						Available:      true,
						Source:         RuntimeSourceSystem,
						BrowserName:    cand.name,
						ExecutablePath: resolved,
					}
				}
			}
		}
	}

	// 第 3 级：检查 ~/.verdor/daemon/browsers/<platform-arch>/ 下已下载并校验的托管轻量内核。
	if strings.TrimSpace(opts.DaemonDir) != "" {
		if managed, ok := probeManagedRuntime(opts.DaemonDir, goos, goarch); ok {
			return managed
		}
	}

	// 第 4 级：均未命中，返回 missing 等待用户显式一键下载或指定路径。
	return RuntimeProbeResult{
		Available: false,
		Source:    RuntimeSourceMissing,
	}
}

// ==============================
// 私有跨平台候选表与可执行文件安全校验
// ==============================

func managedPlatformKey(goos, goarch string) string {
	switch goos {
	case "darwin":
		if goarch == "arm64" {
			return "mac-arm64"
		}
		return "mac-x64"
	case "windows":
		if goarch == "386" {
			return "win32"
		}
		return "win64"
	case "linux":
		if goarch == "arm64" {
			return "linux-arm64"
		}
		return "linux64"
	default:
		return goos + "-" + goarch
	}
}

func managedPlatformDir(daemonDir, goos, goarch string) string {
	return filepath.Join(daemonDir, "browsers", managedPlatformKey(goos, goarch))
}

func probeManagedRuntime(daemonDir, goos, goarch string) (RuntimeProbeResult, bool) {
	platDir := managedPlatformDir(daemonDir, goos, goarch)
	activeFile := filepath.Join(platDir, "active.json")
	info, err := os.Lstat(activeFile)
	if err != nil || info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return RuntimeProbeResult{}, false
	}
	raw, err := os.ReadFile(activeFile)
	if err != nil {
		return RuntimeProbeResult{}, false
	}
	var rec managedActiveRecord
	if err := json.Unmarshal(raw, &rec); err != nil {
		return RuntimeProbeResult{}, false
	}
	rel := filepath.Clean(strings.TrimSpace(rec.ExecutableRel))
	if rel == "" || rel == "." || filepath.IsAbs(rel) || strings.HasPrefix(rel, "..") {
		return RuntimeProbeResult{}, false
	}
	binPath := filepath.Join(platDir, rel)
	absPlat, err1 := filepath.Abs(platDir)
	absBin, err2 := filepath.Abs(binPath)
	if err1 != nil || err2 != nil || !strings.HasPrefix(absBin, absPlat+string(filepath.Separator)) {
		return RuntimeProbeResult{}, false
	}
	if _, err := validateExecutableFile(absBin, goos); err != nil {
		return RuntimeProbeResult{}, false
	}
	if strings.TrimSpace(rec.BinarySHA256) != "" {
		sum, hashErr := computeFileSHA256(absBin)
		if hashErr != nil || !strings.EqualFold(sum, strings.TrimSpace(rec.BinarySHA256)) {
			return RuntimeProbeResult{}, false
		}
	}
	return RuntimeProbeResult{
		Available:       true,
		Source:          RuntimeSourceManaged,
		BrowserName:     "内置浏览器内核",
		ExecutablePath:  absBin,
		ManagedRevision: rec.Revision,
	}, true
}

func defaultSystemCandidates(goos, homeDir string) []candidateSpec {
	switch goos {
	case "darwin":
		var userApps string
		if strings.TrimSpace(homeDir) != "" {
			userApps = filepath.Join(homeDir, "Applications")
		}
		joinApps := func(rel string) []string {
			out := []string{filepath.Join("/Applications", rel)}
			if userApps != "" {
				out = append(out, filepath.Join(userApps, rel))
			}
			return out
		}
		return []candidateSpec{
			{name: "Google Chrome", paths: joinApps("Google Chrome.app/Contents/MacOS/Google Chrome")},
			{name: "Microsoft Edge", paths: joinApps("Microsoft Edge.app/Contents/MacOS/Microsoft Edge")},
			{name: "Chromium", paths: joinApps("Chromium.app/Contents/MacOS/Chromium")},
			{name: "Brave", paths: joinApps("Brave Browser.app/Contents/MacOS/Brave Browser")},
			{name: "Arc", paths: joinApps("Arc.app/Contents/MacOS/Arc")},
			{name: "Vivaldi", paths: joinApps("Vivaldi.app/Contents/MacOS/Vivaldi")},
		}
	case "windows":
		pf := os.Getenv("ProgramFiles")
		pf86 := os.Getenv("ProgramFiles(x86)")
		localApp := os.Getenv("LocalAppData")
		joinWin := func(suffix string) []string {
			var out []string
			for _, base := range []string{pf, pf86, localApp} {
				if strings.TrimSpace(base) != "" {
					out = append(out, filepath.Join(base, suffix))
				}
			}
			return out
		}
		return []candidateSpec{
			{
				name:      "Microsoft Edge",
				paths:     joinWin(`Microsoft\Edge\Application\msedge.exe`),
				lookNames: []string{"msedge.exe", "msedge"},
			},
			{
				name:      "Google Chrome",
				paths:     joinWin(`Google\Chrome\Application\chrome.exe`),
				lookNames: []string{"chrome.exe", "chrome"},
			},
			{
				name:      "Chromium",
				paths:     joinWin(`Chromium\Application\chrome.exe`),
				lookNames: []string{"chromium.exe"},
			},
			{
				name:      "Brave",
				paths:     joinWin(`BraveSoftware\Brave-Browser\Application\brave.exe`),
				lookNames: []string{"brave.exe"},
			},
		}
	default: // linux 及其他类 Unix
		return []candidateSpec{
			{name: "Google Chrome", lookNames: []string{"google-chrome", "google-chrome-stable"}},
			{name: "Chromium", lookNames: []string{"chromium", "chromium-browser"}},
			{name: "Microsoft Edge", lookNames: []string{"microsoft-edge", "microsoft-edge-stable"}},
			{name: "Brave", lookNames: []string{"brave-browser", "brave"}},
		}
	}
}

func validateExecutableFile(rawPath, goos string) (string, error) {
	cleaned := strings.TrimSpace(rawPath)
	if cleaned == "" {
		return "", errors.New("browser executable path is empty")
	}
	if strings.ContainsAny(cleaned, "\x00\r\n") {
		return "", errors.New("browser executable path contains invalid control characters")
	}
	// macOS 上允许用户直接选择 .app 目录，自动补全 Contents/MacOS/<AppName>。
	if goos == "darwin" && strings.HasSuffix(strings.ToLower(cleaned), ".app") {
		base := strings.TrimSuffix(filepath.Base(cleaned), filepath.Ext(cleaned))
		candidate := filepath.Join(cleaned, "Contents", "MacOS", base)
		if st, err := os.Stat(candidate); err == nil && st.Mode().IsRegular() {
			cleaned = candidate
		}
	}
	absPath, err := filepath.Abs(cleaned)
	if err != nil {
		return "", fmt.Errorf("resolve browser executable path: %w", err)
	}
	info, err := os.Stat(absPath)
	if err != nil {
		return "", fmt.Errorf("browser executable not found: %w", err)
	}
	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("browser executable path is not a regular file: %s", absPath)
	}
	if goos != "windows" && info.Mode().Perm()&0o111 == 0 {
		return "", fmt.Errorf("browser file is not executable: %s", absPath)
	}
	return absPath, nil
}

func inferBrowserDisplayName(execPath string) string {
	lower := strings.ToLower(execPath)
	switch {
	case strings.Contains(lower, "chrome-headless-shell"):
		return "内置浏览器内核"
	case strings.Contains(lower, "msedge") || strings.Contains(lower, "microsoft edge") || strings.Contains(lower, "microsoft-edge"):
		return "Microsoft Edge"
	case strings.Contains(lower, "brave"):
		return "Brave"
	case strings.Contains(lower, "arc"):
		return "Arc"
	case strings.Contains(lower, "vivaldi"):
		return "Vivaldi"
	case strings.Contains(lower, "chromium"):
		return "Chromium"
	case strings.Contains(lower, "chrome"):
		return "Google Chrome"
	default:
		return filepath.Base(execPath)
	}
}

func computeFileSHA256(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}
