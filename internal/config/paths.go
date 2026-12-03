package config

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
)

// ==============================
// 导出常量、选项类型与路径校验入口
// ==============================

// MaxSocketPathBytes 是 Unix 域套接字路径及其原子接管临时兄弟路径的严格 UTF-8 字节上限（遵循 design/0002）。
const MaxSocketPathBytes = 100

// Option 用于定制路径解析与 [Manager] 行为（主要用于测试注入与定制部署环境）。
type Option func(*options)

// WithHomeDir 使用指定的绝对目录路径覆盖 os.UserHomeDir() 的默认探测结果。
func WithHomeDir(dir string) Option {
	return func(o *options) {
		o.homeDir = dir
	}
}

// WithMachineID 覆盖用于计算宿主机哈希 hosthash 的机器标识检测结果。
func WithMachineID(id string) Option {
	return func(o *options) {
		o.machineID = id
	}
}

// WithHostname 覆盖用于宿主机身份记录与直连 TLS 证书 SAN 的主机名检测结果。
func WithHostname(host string) Option {
	return func(o *options) {
		o.hostname = host
	}
}

// WithExtraTLSSANs 为自动生成的直连 TLS 证书追加额外的 DNS 名称或 IP 地址 SAN。
func WithExtraTLSSANs(sans ...string) Option {
	return func(o *options) {
		o.extraTLSSANs = append(o.extraTLSSANs, sans...)
	}
}

// WithNow 注入自定义时钟源函数，主要用于测试环境控制过期判断与时间戳输出。
func WithNow(fn func() time.Time) Option {
	return func(o *options) {
		o.now = fn
	}
}

// ComputeHostHash 计算 machineID 经 SHA-256 摘要后的 16 字符小写十六进制前缀与完整 64 字符摘要。
func ComputeHostHash(machineID string) (string, string) {
	sum := sha256.Sum256([]byte(machineID))
	fullHex := hex.EncodeToString(sum[:])
	return fullHex[:16], fullHex
}

// ResolvePaths 解析全部 ~/.zephyr/daemon/ 相关绝对路径但不创建任何磁盘目录或文件。
// 若覆盖或探测得到的家目录非绝对路径，则返回 [contracts.ErrInvalidArgument]。
func ResolvePaths(opts ...Option) (contracts.Paths, error) {
	cfg := applyOptions(opts)
	paths, _, _, err := resolvePathsWithMeta(cfg)
	return paths, err
}

// EnsureLayout 以 0700 权限创建所需的 ~/.zephyr/daemon/ 目录树，并核验既有受管目录的所有权与权限位。
// 该函数刻意绝不自动创建 AGENTS.md 或 ~/.zephyr/desktop/ 目录。
func EnsureLayout(paths contracts.Paths) error {
	hostsDir := filepath.Join(paths.DaemonDir, "hosts")
	dirs := []string{
		paths.RootDir,
		paths.DaemonDir,
		hostsDir,
		paths.HostDir,
		paths.StateDir,
		paths.LogsDir,
	}
	for _, dir := range dirs {
		if err := ensurePrivateDir(dir); err != nil {
			return err
		}
	}
	return nil
}

// ValidatePrivateDir 核验 dir 已存在、为真实目录而非符号链接、归属于当前有效用户且无组/其他用户访问权限位。
// 任意安全检查不通过时返回包装了 [contracts.ErrConfigInvalid] 的错误。
func ValidatePrivateDir(dir string) error {
	info, err := os.Lstat(dir)
	if err != nil {
		return fmt.Errorf("stat private dir %s: %w", dir, err)
	}
	return validatePrivateDirInfo(dir, info)
}

// ValidateSensitiveFile 核验已存在的敏感文件非符号链接、为当前用户所有的常规文件且无组/其他用户权限位（应为 0600）。
// 当文件不存在时返回包装有 os.ErrNotExist 的底层错误以便调用方区分缺失与违规。
func ValidateSensitiveFile(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%w: sensitive file %s must not be a symlink", contracts.ErrConfigInvalid, path)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%w: sensitive file %s is not a regular file", contracts.ErrConfigInvalid, path)
	}
	if err := checkOwnership(path, info); err != nil {
		return err
	}
	if info.Mode().Perm()&0o077 != 0 {
		return fmt.Errorf("%w: sensitive file %s has overly permissive mode %04o (expected 0600)",
			contracts.ErrConfigInvalid, path, info.Mode().Perm())
	}
	return nil
}

// ValidateManagedFileNoSymlink 确保若 path 存在，则其必须为当前用户所有的常规文件而非符号链接；
// 当目标文件不存在时安全返回 nil。
func ValidateManagedFileNoSymlink(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%w: managed file %s must not be a symlink", contracts.ErrConfigInvalid, path)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%w: managed path %s is not a regular file", contracts.ErrConfigInvalid, path)
	}
	return checkOwnership(path, info)
}

// TempTakeoverSocketPath 返回指定目标 UDS 路径在执行原子接管时使用的同级临时套接字路径（格式为 <socketPath>.tmp.<pid>）。
func TempTakeoverSocketPath(socketPath string, pid int) string {
	return fmt.Sprintf("%s.tmp.%d", socketPath, pid)
}

// ValidateSocketPath 校验 socketPath 为非空绝对路径，且自身与原子接管临时路径均严格小于 [MaxSocketPathBytes]（100 UTF-8 字节）。
// 超限时返回 [contracts.ErrSocketPathTooLong]，绝不静默改写或回退至 /tmp 目录。
func ValidateSocketPath(socketPath string) error {
	trimmed := strings.TrimSpace(socketPath)
	if trimmed == "" {
		return fmt.Errorf("%w: socket path cannot be empty", contracts.ErrInvalidArgument)
	}
	if !filepath.IsAbs(trimmed) {
		return fmt.Errorf("%w: socket path %q must be absolute", contracts.ErrInvalidArgument, trimmed)
	}
	cleaned := filepath.Clean(trimmed)
	if len(cleaned) >= MaxSocketPathBytes {
		return fmt.Errorf("%w: socket path length %d bytes >= %d byte limit (%s)",
			contracts.ErrSocketPathTooLong, len(cleaned), MaxSocketPathBytes, cleaned)
	}
	tmpPath := TempTakeoverSocketPath(cleaned, os.Getpid())
	if len(tmpPath) >= MaxSocketPathBytes {
		return fmt.Errorf("%w: temporary takeover socket path length %d bytes >= %d byte limit (%s)",
			contracts.ErrSocketPathTooLong, len(tmpPath), MaxSocketPathBytes, tmpPath)
	}
	return nil
}

// WriteFileAtomically 经由同目录临时文件、设置权限、fsync 落盘与原子 rename 将 data 写入 path。
// 若父目录或目标文件为符号链接，函数将立即拒绝写入并返回 [contracts.ErrConfigInvalid]。
func WriteFileAtomically(path string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(path)
	dirInfo, err := os.Lstat(dir)
	if err != nil {
		return fmt.Errorf("stat parent dir %s: %w", dir, err)
	}
	if dirInfo.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%w: parent directory %s must not be a symlink", contracts.ErrConfigInvalid, dir)
	}
	if !dirInfo.IsDir() {
		return fmt.Errorf("%w: parent path %s is not a directory", contracts.ErrConfigInvalid, dir)
	}

	if err := ValidateManagedFileNoSymlink(path); err != nil {
		return err
	}

	tmp, err := os.CreateTemp(dir, ".zephyr-tmp-*")
	if err != nil {
		return fmt.Errorf("create temp file in %s: %w", dir, err)
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()

	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("chmod temp file: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write temp file: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("fsync temp file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close temp file: %w", err)
	}

	if err := os.Rename(tmpName, path); err != nil {
		return fmt.Errorf("atomic rename %s -> %s: %w", tmpName, path, err)
	}
	cleanup = false

	// 尽力执行父目录 fsync，使目录项重命名持久化。
	if df, err := os.Open(dir); err == nil {
		_ = df.Sync()
		_ = df.Close()
	}
	return nil
}

// ==============================
// 私有目录权限常量、配置选项与安全检查助手
// ==============================

// 守护进程受管目录与敏感文件的 POSIX 访问权限位常量。
const (
	privateDirPerm    os.FileMode = 0o700 // 私有目录仅允许当前所有者读写执行。
	sensitiveFilePerm os.FileMode = 0o600 // 敏感配置与密钥文件仅允许当前所有者读写。
)

// options 存储经各 [Option] 汇总后的路径解析与管理器运行时定制参数。
type options struct {
	homeDir      string           // 覆盖用户家目录路径的测试或部署指定值
	machineID    string           // 覆盖机器唯一标识的指定值
	hostname     string           // 覆盖主机名探测结果的指定值
	extraTLSSANs []string         // 附加到直连自签名 TLS 证书中的额外 SAN 列表
	now          func() time.Time // 当前时钟源函数，默认使用 time.Now
}

var ioPlatformUUIDRegex = regexp.MustCompile(`"IOPlatformUUID"\s*=\s*"([^"]+)"`)

func applyOptions(opts []Option) options {
	cfg := options{
		now: time.Now,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.now == nil {
		cfg.now = time.Now
	}
	return cfg
}

func resolvePathsWithMeta(cfg options) (contracts.Paths, string, string, error) {
	homeDir := strings.TrimSpace(cfg.homeDir)
	if homeDir == "" {
		var err error
		homeDir, err = os.UserHomeDir()
		if err != nil {
			return contracts.Paths{}, "", "", fmt.Errorf("resolve user home dir: %w", err)
		}
	}
	homeDir = filepath.Clean(homeDir)
	if !filepath.IsAbs(homeDir) {
		return contracts.Paths{}, "", "", fmt.Errorf("%w: home directory %q must be absolute", contracts.ErrInvalidArgument, homeDir)
	}

	hostname := strings.TrimSpace(cfg.hostname)
	if hostname == "" {
		if h, err := os.Hostname(); err == nil && strings.TrimSpace(h) != "" {
			hostname = strings.TrimSpace(h)
		} else {
			hostname = "localhost"
		}
	}

	machineID := strings.TrimSpace(cfg.machineID)
	if machineID == "" {
		machineID = detectMachineID(hostname)
	}
	hostHash, machineFingerprint := ComputeHostHash(machineID)

	rootDir := filepath.Join(homeDir, ".zephyr")
	daemonDir := filepath.Join(rootDir, "daemon")
	hostDir := filepath.Join(daemonDir, "hosts", hostHash)
	verdorDaemonDir := filepath.Join(homeDir, ".verdor", "daemon")

	paths := contracts.Paths{
		HomeDir:             homeDir,
		RootDir:             rootDir,
		DaemonDir:           daemonDir,
		HostDir:             hostDir,
		StateDir:            filepath.Join(hostDir, "state"),
		LogsDir:             filepath.Join(hostDir, "logs"),
		ModelsFile:          filepath.Join(daemonDir, "models.json"),
		AuthFile:            filepath.Join(daemonDir, "auth.json"),
		SettingsFile:        filepath.Join(daemonDir, "settings.json"),
		DatabaseFile:        filepath.Join(daemonDir, "database.sqlite3"),
		AgentsFile:          filepath.Join(daemonDir, "AGENTS.md"),
		DefaultSocketPath:   filepath.Join(daemonDir, fmt.Sprintf("d-%s.sock", hostHash)),
		IdentityFile:        filepath.Join(hostDir, "identity.json"),
		LockFile:            filepath.Join(hostDir, "daemon.lock"),
		EndpointFile:        filepath.Join(hostDir, "endpoint.json"),
		DirectCertFile:      filepath.Join(hostDir, "direct-cert.pem"),
		DirectKeyFile:       filepath.Join(hostDir, "direct-key.pem"),
		PluginsDir:          filepath.Join(daemonDir, "plugins"),
		PluginDataDir:       filepath.Join(daemonDir, "plugin-data"),
		VerdorPluginsDir:    filepath.Join(verdorDaemonDir, "plugins"),
		VerdorPluginDataDir: filepath.Join(verdorDaemonDir, "plugin-data"),
		HostHash:            hostHash,
	}

	return paths, hostname, machineFingerprint, nil
}

func detectMachineID(hostname string) string {
	// 优先读取 Linux 标准机器标识文件。
	for _, candidate := range []string{"/etc/machine-id", "/var/lib/dbus/machine-id"} {
		if data, err := os.ReadFile(candidate); err == nil {
			if id := strings.TrimSpace(string(data)); id != "" {
				return id
			}
		}
	}

	// macOS 下通过带短超时的 ioreg 命令提取 IOPlatformUUID。
	if runtime.GOOS == "darwin" {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		out, err := exec.CommandContext(ctx, "ioreg", "-rd1", "-c", "IOPlatformExpertDevice").Output()
		if err == nil {
			if match := ioPlatformUUIDRegex.FindSubmatch(out); len(match) == 2 {
				if id := strings.TrimSpace(string(match[1])); id != "" {
					return id
				}
			}
		}
	}

	return fmt.Sprintf("%s:%s:%s", hostname, runtime.GOOS, runtime.GOARCH)
}

func ensurePrivateDir(dir string) error {
	info, err := os.Lstat(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			if mkErr := os.Mkdir(dir, privateDirPerm); mkErr != nil {
				return fmt.Errorf("create private dir %s: %w", dir, mkErr)
			}
			// 显式重设 0700，防止进程 umask 导致初始权限偏宽。
			if chErr := os.Chmod(dir, privateDirPerm); chErr != nil {
				return fmt.Errorf("chmod private dir %s: %w", dir, chErr)
			}
			return nil
		}
		return fmt.Errorf("stat private dir %s: %w", dir, err)
	}
	return validatePrivateDirInfo(dir, info)
}

func validatePrivateDirInfo(dir string, info os.FileInfo) error {
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%w: managed directory %s must not be a symlink", contracts.ErrConfigInvalid, dir)
	}
	if !info.IsDir() {
		return fmt.Errorf("%w: managed path %s is not a directory", contracts.ErrConfigInvalid, dir)
	}
	if err := checkOwnership(dir, info); err != nil {
		return err
	}
	if info.Mode().Perm()&0o077 != 0 {
		return fmt.Errorf("%w: directory %s has overly permissive mode %04o (must not allow group/other access)",
			contracts.ErrConfigInvalid, dir, info.Mode().Perm())
	}
	return nil
}

func checkOwnership(path string, info os.FileInfo) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return nil
	}
	euid := os.Geteuid()
	if euid != 0 && int(st.Uid) != euid {
		return fmt.Errorf("%w: path %s is owned by uid %d, expected current euid %d",
			contracts.ErrConfigInvalid, path, st.Uid, euid)
	}
	return nil
}
