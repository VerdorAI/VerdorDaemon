package app

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/daemon"
)

// ==============================
// 导出宿主安装形态与可更新性探测器
// ==============================

// InstallProbeOptions 提供 [ProbeInstallInfo] 的可注入探测依赖，供运行时自省与单元测试全矩阵覆盖。
type InstallProbeOptions struct {
	Ephemeral        bool                // 是否处于 Electron 临时边车模式（--ephemeral）
	ExecutablePath   string              // 可选可执行文件路径覆盖；为空时解析 os.Executable() 真实路径
	HomeDir          string              // 可选用户主目录覆盖；为空时读取 os.UserHomeDir()
	VerdorHome       string              // 可选生效运行时根目录覆盖；为空时依次读取 VERDOR_HOME 或 <HomeDir>/.verdor
	GOOS             string              // 可选操作系统名覆盖；为空时取 runtime.GOOS
	Getenv           func(string) string // 可选环境变量读取函数；为空时取 os.Getenv
	FileExists       func(string) bool   // 可选文件存在性探测函数；为空时取 os.Stat
	CheckDirWritable func(string) bool   // 可选目录可写性探测函数；为空时实测 os.CreateTemp 并立即删除
}

// ProbeInstallInfo 按 design/0036 §二.3 确定性顺序探测当前 VerdorDaemon 的安装形态与原地自更新能力：
//  1. 容器只读/不可变环境（/.dockerenv、/run/.containerenv、VERDOR_CONTAINER=1）；
//  2. 包管理器托管目录（Homebrew Cellar、Nix/Snap 或不可写系统包目录 /usr/bin/、/usr/lib/ 等）；
//  3. ~/.verdor/bin/ 本地托管或 --ephemeral 临时边车模式；
//  4. 外部系统服务监督（VERDOR_SUPERVISED=1 或 INVOCATION_ID 非空）；
//  5. 默认独立常驻形态（实测二进制所在目录写权限）。
func ProbeInstallInfo(opts InstallProbeOptions) daemon.InstallInfo {
	goos := strings.ToLower(strings.TrimSpace(opts.GOOS))
	if goos == "" {
		goos = runtime.GOOS
	}
	getenv := opts.Getenv
	if getenv == nil {
		getenv = os.Getenv
	}
	fileExists := opts.FileExists
	if fileExists == nil {
		fileExists = defaultFileExists
	}
	checkWritable := opts.CheckDirWritable
	if checkWritable == nil {
		checkWritable = defaultCheckDirWritable
	}

	supervised := isExternallySupervised(getenv)
	exePath := resolveProbeExecutable(opts.ExecutablePath)
	exeDir := ""
	if exePath != "" {
		exeDir = filepath.Dir(exePath)
	}

	// 1. 容器环境：不可原地替换镜像内二进制。
	if fileExists("/.dockerenv") ||
		fileExists("/run/.containerenv") ||
		strings.TrimSpace(getenv("VERDOR_CONTAINER")) == "1" {
		return daemon.InstallInfo{
			InstallKind:         corev1.DaemonInstallKind_DAEMON_INSTALL_KIND_CONTAINER,
			Updatable:           false,
			UpdateBlockedReason: "container_image_managed",
			Supervised:          supervised,
			ExecutablePath:      exePath,
		}
	}

	// 2. 包管理器只读目录：Homebrew / Nix / Snap 或无写权限的系统包目录。
	if isPackageManagedExecutable(exePath, exeDir, goos, checkWritable) {
		return daemon.InstallInfo{
			InstallKind:         corev1.DaemonInstallKind_DAEMON_INSTALL_KIND_PACKAGE_MANAGED,
			Updatable:           false,
			UpdateBlockedReason: "package_manager_managed",
			Supervised:          supervised,
			ExecutablePath:      exePath,
		}
	}

	// 3. <effectiveRootDir>/bin/ 本地托管或 --ephemeral 临时边车模式。
	homeDir := resolveProbeHomeDir(opts.HomeDir)
	defaultRoot := ""
	if homeDir != "" {
		defaultRoot = filepath.Join(homeDir, ".verdor")
	}
	effectiveRoot := resolveProbeVerdorHome(opts.VerdorHome, getenv, defaultRoot)
	isIsolatedRoot := effectiveRoot != "" && defaultRoot != "" &&
		config.CanonicalPathForHash(effectiveRoot, goos) != config.CanonicalPathForHash(defaultRoot, goos)

	if opts.Ephemeral {
		return daemon.InstallInfo{
			InstallKind:         corev1.DaemonInstallKind_DAEMON_INSTALL_KIND_MANAGED_LOCAL,
			Updatable:           false,
			UpdateBlockedReason: "managed_by_desktop_ephemeral",
			Supervised:          supervised,
			ExecutablePath:      exePath,
		}
	}
	if isUnderManagedRootBin(exePath, effectiveRoot, goos) {
		if exeDir != "" && checkWritable(exeDir) {
			return daemon.InstallInfo{
				InstallKind:    corev1.DaemonInstallKind_DAEMON_INSTALL_KIND_MANAGED_LOCAL,
				Updatable:      true,
				Supervised:     supervised,
				ExecutablePath: exePath,
			}
		}
		return daemon.InstallInfo{
			InstallKind:         corev1.DaemonInstallKind_DAEMON_INSTALL_KIND_MANAGED_LOCAL,
			Updatable:           false,
			UpdateBlockedReason: "binary_dir_not_writable",
			Supervised:          supervised,
			ExecutablePath:      exePath,
		}
	}

	// 非默认隔离根下，任何不在 <effectiveRootDir>/bin/ 内的外部二进制（源码仓/手选/线上 bin/）一律禁止原地自更新。
	if isIsolatedRoot {
		kind := corev1.DaemonInstallKind_DAEMON_INSTALL_KIND_STANDALONE
		if supervised {
			kind = corev1.DaemonInstallKind_DAEMON_INSTALL_KIND_SYSTEM_SERVICE
		}
		return daemon.InstallInfo{
			InstallKind:         kind,
			Updatable:           false,
			UpdateBlockedReason: "external_binary_in_isolated_root",
			Supervised:          supervised,
			ExecutablePath:      exePath,
		}
	}

	// 4. 操作系统服务管理器托管运行（systemd / launchd / 显式 VERDOR_SUPERVISED=1）。
	if supervised {
		if exeDir != "" && checkWritable(exeDir) {
			return daemon.InstallInfo{
				InstallKind:    corev1.DaemonInstallKind_DAEMON_INSTALL_KIND_SYSTEM_SERVICE,
				Updatable:      true,
				Supervised:     true,
				ExecutablePath: exePath,
			}
		}
		return daemon.InstallInfo{
			InstallKind:         corev1.DaemonInstallKind_DAEMON_INSTALL_KIND_SYSTEM_SERVICE,
			Updatable:           false,
			UpdateBlockedReason: "binary_dir_not_writable",
			Supervised:          true,
			ExecutablePath:      exePath,
		}
	}

	// 5. 默认独立常驻形态：实测二进制同级目录可写性。
	if exeDir != "" && checkWritable(exeDir) {
		return daemon.InstallInfo{
			InstallKind:    corev1.DaemonInstallKind_DAEMON_INSTALL_KIND_STANDALONE,
			Updatable:      true,
			ExecutablePath: exePath,
		}
	}
	return daemon.InstallInfo{
		InstallKind:         corev1.DaemonInstallKind_DAEMON_INSTALL_KIND_STANDALONE,
		Updatable:           false,
		UpdateBlockedReason: "binary_dir_not_writable",
		ExecutablePath:      exePath,
	}
}

// ==============================
// 私有路径归一化、包管理器与目录写权限探测助手
// ==============================

func isExternallySupervised(getenv func(string) string) bool {
	if getenv == nil {
		getenv = os.Getenv
	}
	return strings.TrimSpace(getenv("VERDOR_SUPERVISED")) == "1" ||
		strings.TrimSpace(getenv("INVOCATION_ID")) != ""
}

func resolveProbeExecutable(override string) string {
	raw := strings.TrimSpace(override)
	if raw == "" {
		exe, err := os.Executable()
		if err != nil {
			return ""
		}
		raw = exe
	}
	if resolved, err := filepath.EvalSymlinks(raw); err == nil && resolved != "" {
		return filepath.Clean(resolved)
	}
	return filepath.Clean(raw)
}

func resolveProbeHomeDir(override string) string {
	raw := strings.TrimSpace(override)
	if raw == "" {
		h, err := os.UserHomeDir()
		if err != nil {
			return ""
		}
		raw = h
	}
	if resolved, err := filepath.EvalSymlinks(raw); err == nil && resolved != "" {
		return filepath.Clean(resolved)
	}
	return filepath.Clean(raw)
}

func defaultFileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

func defaultCheckDirWritable(dir string) bool {
	if strings.TrimSpace(dir) == "" {
		return false
	}
	f, err := os.CreateTemp(dir, ".verdor-perm-*")
	if err != nil {
		return false
	}
	name := f.Name()
	_ = f.Close()
	_ = os.Remove(name)
	return true
}

func isPackageManagedExecutable(exePath, exeDir, goos string, checkWritable func(string) bool) bool {
	if exePath == "" {
		return false
	}
	slashed := strings.ReplaceAll(exePath, `\`, "/")
	lower := strings.ToLower(slashed)

	// Homebrew Cellar / Nix / Snap 等确定包管理器索引目录一律拒绝原地覆盖。
	if strings.Contains(slashed, "/Cellar/verdor") ||
		strings.Contains(slashed, "/opt/homebrew/Cellar/") ||
		strings.Contains(lower, "/homebrew/cellar/") ||
		strings.Contains(lower, "/linuxbrew/cellar/") ||
		strings.HasPrefix(lower, "/nix/store/") ||
		strings.HasPrefix(lower, "/snap/") {
		return true
	}

	// 系统只读包目录（/usr/bin、/usr/lib 等）在当前进程无写权限时视为包管理器托管。
	systemReadOnlyPrefixes := []string{
		"/usr/bin/",
		"/usr/sbin/",
		"/usr/lib/",
		"/usr/libexec/",
		"/bin/",
		"/sbin/",
	}
	for _, prefix := range systemReadOnlyPrefixes {
		if strings.HasPrefix(lower, prefix) {
			return !checkWritable(exeDir)
		}
	}

	// Windows Scoop / Winget / WindowsApps 托管目录在无写权限时视为包管理器托管。
	if goos == "windows" {
		if strings.Contains(lower, "/scoop/apps/") ||
			strings.Contains(lower, "/winget/packages/") ||
			strings.Contains(lower, "/program files/windowsapps/") {
			return !checkWritable(exeDir)
		}
	}
	return false
}

func resolveProbeVerdorHome(override string, getenv func(string) string, defaultRoot string) string {
	raw := strings.TrimSpace(override)
	if raw == "" && getenv != nil {
		raw = strings.TrimSpace(getenv("VERDOR_HOME"))
	}
	if raw == "" {
		raw = strings.TrimSpace(defaultRoot)
	}
	if raw == "" {
		return ""
	}
	if resolved, err := filepath.EvalSymlinks(raw); err == nil && resolved != "" {
		return filepath.Clean(resolved)
	}
	return filepath.Clean(raw)
}

func isUnderManagedRootBin(exePath, rootDir, goos string) bool {
	if exePath == "" || rootDir == "" {
		return false
	}
	managedDir := filepath.Clean(filepath.Join(rootDir, "bin"))
	if resolved, err := filepath.EvalSymlinks(managedDir); err == nil && resolved != "" {
		managedDir = filepath.Clean(resolved)
	}
	cleanExe := filepath.Clean(exePath)

	rel, err := filepath.Rel(managedDir, cleanExe)
	if err != nil {
		// 跨盘符或不同斜杠测试夹具兜底比较。
		normBase := strings.TrimRight(strings.ReplaceAll(managedDir, `\`, "/"), "/") + "/"
		normExe := strings.ReplaceAll(cleanExe, `\`, "/")
		if goos == "windows" {
			return strings.HasPrefix(strings.ToLower(normExe), strings.ToLower(normBase))
		}
		return strings.HasPrefix(normExe, normBase)
	}
	if rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return false
	}
	return true
}
