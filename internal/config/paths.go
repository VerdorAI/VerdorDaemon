package config

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 导出常量、选项类型与路径校验入口
// ==============================

// MaxSocketPathBytes 是 Unix 域套接字路径及其原子接管临时兄弟路径的严格 UTF-8 字节上限（遵循 design/0002）。
const MaxSocketPathBytes = 100

// MaxNamedPipePathChars 是 Windows Named Pipe 路径允许的最大字符长度（Win32 限制为 256 字符）。
const MaxNamedPipePathChars = 256

const windowsNamedPipePrefix = `\\.\pipe\`

// Option 用于定制路径解析与 [Manager] 行为（主要用于测试注入与定制部署环境）。
type Option func(*options)

// WithHomeDir 使用指定的绝对目录路径覆盖 os.UserHomeDir() 的默认探测结果。
func WithHomeDir(dir string) Option {
	return func(o *options) {
		o.homeDir = dir
	}
}

// WithVerdorHome 显式指定 Verdor 运行时根目录（替代默认的 `<homeDir>/.verdor`），
// 同时保留真实用户主目录 [contracts.Paths.HomeDir] 供 Git、SSH 与外部 Harness 读取宿主配置。
func WithVerdorHome(dir string) Option {
	return func(o *options) {
		o.verdorHome = dir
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
	fullHex := utility.SHA256Hex([]byte(machineID))
	return fullHex[:16], fullHex
}

// CanonicalPathForHash 按 design/0058 §二.4.2 冻结的四步规范归一化路径，供双端字节级对称哈希：
//  1. 转为绝对路径并 Clean；
//  2. 若路径或祖先存在则做符号链接解析并拼回剩余段（消除 macOS /tmp ↔ /private/tmp 等别名）；
//  3. 剥除非文件系统根的末尾路径分隔符；
//  4. Windows 统一反斜杠 `\` 并转小写，Unix 保留原大小写。
func CanonicalPathForHash(raw, goos string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	targetOS := strings.ToLower(strings.TrimSpace(goos))
	if targetOS == "" {
		targetOS = runtime.GOOS
	}
	if targetOS == "windows" {
		if runtime.GOOS == "windows" {
			cleaned := filepath.Clean(trimmed)
			if abs, err := filepath.Abs(cleaned); err == nil && abs != "" {
				cleaned = abs
			}
			cleaned = evalSymlinksWithExistingAncestor(cleaned)
			return strings.ToLower(trimTrailingWindowsSep(strings.ReplaceAll(cleaned, "/", `\`)))
		}
		return strings.ToLower(trimTrailingWindowsSep(cleanWindowsPathCrossOS(trimmed)))
	}

	if runtime.GOOS == "windows" {
		cleaned := path.Clean(strings.ReplaceAll(trimmed, `\`, "/"))
		for len(cleaned) > 1 && strings.HasSuffix(cleaned, "/") {
			cleaned = strings.TrimSuffix(cleaned, "/")
		}
		return cleaned
	}

	cleaned := filepath.Clean(trimmed)
	if abs, err := filepath.Abs(cleaned); err == nil && abs != "" {
		cleaned = abs
	}
	cleaned = evalSymlinksWithExistingAncestor(cleaned)
	for len(cleaned) > 1 && strings.HasSuffix(cleaned, "/") {
		cleaned = strings.TrimSuffix(cleaned, "/")
	}
	return cleaned
}

// ComputeRootHash 计算运行时根目录经 [CanonicalPathForHash] 归一化后的 SHA-256 摘要，
// 返回 8 字符前缀（Windows Named Pipe 防撞）、12 字符前缀（Unix 短 UDS / 插件目录）与完整 64 字符十六进制摘要。
func ComputeRootHash(rootDir, goos string) (rootHash8, rootHash12, fullHex string) {
	canonical := CanonicalPathForHash(rootDir, goos)
	fullHex = utility.SHA256Hex([]byte(canonical))
	return fullHex[:8], fullHex[:12], fullHex
}

// IsDefaultVerdorRoot 判断 rootDir 是否等价于默认生产根 `<homeDir>/.verdor`。
func IsDefaultVerdorRoot(rootDir, homeDir string) bool {
	return isDefaultVerdorRootForOS(rootDir, homeDir, runtime.GOOS)
}

// FitsUnixSocketBudget 判定 Unix UDS 路径是否同时满足原子接管与插件临时兄弟路径的 `< 100` UTF-8 字节预算：
//   - `len(p + ".tmp.9999999") < 100`（即 `len(p) <= 87` UTF-8 字节）；
//   - `len(filepath.Join(filepath.Dir(p), ".p01234567.s")) < 100`。
func FitsUnixSocketBudget(socketPath string) bool {
	cleaned := filepath.Clean(strings.TrimSpace(socketPath))
	if cleaned == "" || cleaned == "." {
		return false
	}
	if len(cleaned) >= MaxSocketPathBytes {
		return false
	}
	if len(cleaned+".tmp.9999999") >= MaxSocketPathBytes {
		return false
	}
	sibling := filepath.Join(filepath.Dir(cleaned), ".p01234567.s")
	return len(sibling) < MaxSocketPathBytes
}

// EnsurePluginSocketDir 计算并加固插件回调与 gRPC 套接字目录：
// 当默认 `paths.StateDir` 拼接 24 字节插件文件名达到或超过 [MaxSocketPathBytes] 时，
// 在 Unix 平台自动复用确定性短运行时目录下的 `p-<rootHash12>` 并执行 `0700`/属主/拒软链加固。
func EnsurePluginSocketDir(paths contracts.Paths) (string, error) {
	if runtime.GOOS == "windows" {
		return paths.StateDir, nil
	}
	sample := filepath.Join(paths.StateDir, "hc-0123456789abcdef.sock")
	if len(sample) < MaxSocketPathBytes && FitsUnixSocketBudget(sample) {
		return paths.StateDir, nil
	}
	_, rootHash12, _ := ComputeRootHash(paths.RootDir, runtime.GOOS)
	relProbe := filepath.Join("p-"+rootHash12, "hc-0123456789abcdef.sock")
	shortBase, fromXDG, err := resolveShortUnixRuntimeDir(runtime.GOOS, os.Getenv, os.Geteuid(), relProbe)
	if err != nil {
		return "", err
	}
	if fromXDG {
		if err := ValidatePrivateDir(filepath.Dir(shortBase)); err != nil {
			return "", err
		}
	}
	if err := ensurePrivateDir(shortBase); err != nil {
		return "", err
	}
	pluginDir := filepath.Join(shortBase, "p-"+rootHash12)
	if err := ensurePrivateDir(pluginDir); err != nil {
		return "", err
	}
	return pluginDir, nil
}

// ResolvePaths 解析全部 ~/.verdor/daemon/ 相关绝对路径但不创建任何磁盘目录或文件。
// 若覆盖或探测得到的家目录非绝对路径，则返回 [contracts.ErrInvalidArgument]。
func ResolvePaths(opts ...Option) (contracts.Paths, error) {
	cfg := applyOptions(opts)
	paths, _, _, err := resolvePathsWithMeta(cfg)
	return paths, err
}

// EnsureLayout 以 0700 权限创建所需的 ~/.verdor/daemon/（或独立 --verdor-home）目录树，
// 并在必要时补齐 RootDir 父目录、加固短 UDS 目录以及核验既有受管目录的所有权与权限位。
// 该函数刻意绝不自动创建 AGENTS.md 或 desktop/ 目录。
func EnsureLayout(paths contracts.Paths) error {
	parentDir := filepath.Dir(paths.RootDir)
	if parentDir != "" && parentDir != paths.RootDir {
		if _, err := os.Lstat(parentDir); errors.Is(err, os.ErrNotExist) {
			if mkErr := os.MkdirAll(parentDir, privateDirPerm); mkErr != nil {
				return fmt.Errorf("create root parent dir %s: %w", parentDir, mkErr)
			}
		}
	}

	hostsDir := filepath.Join(paths.DaemonDir, "hosts")
	dirs := []string{
		paths.RootDir,
		paths.DaemonDir,
		hostsDir,
		paths.HostDir,
		paths.StateDir,
		paths.LogsDir,
		paths.ProjectsDir,
	}
	for _, dir := range dirs {
		if err := ensurePrivateDir(dir); err != nil {
			return err
		}
	}

	// 若 Unix 平台因隔离根过长派生了独立短 UDS 目录，必须以同样严格的 0700/属主/拒软链校验建树。
	if runtime.GOOS != "windows" && strings.TrimSpace(paths.DefaultSocketPath) != "" {
		sockDir := filepath.Dir(filepath.Clean(paths.DefaultSocketPath))
		if sockDir != filepath.Clean(paths.DaemonDir) {
			if runtime.GOOS == "linux" && filepath.Base(sockDir) == "vd" {
				if err := ValidatePrivateDir(filepath.Dir(sockDir)); err != nil {
					return err
				}
			}
			if err := ensurePrivateDir(sockDir); err != nil {
				return err
			}
			if !FitsUnixSocketBudget(paths.DefaultSocketPath) {
				return fmt.Errorf("%w: derived short socket path %q exceeds <%d byte budget",
					contracts.ErrSocketPathTooLong, paths.DefaultSocketPath, MaxSocketPathBytes)
			}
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
	if isSymlinkOrReparsePoint(path, info) {
		return fmt.Errorf("%w: sensitive file %s must not be a symlink", contracts.ErrConfigInvalid, path)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%w: sensitive file %s is not a regular file", contracts.ErrConfigInvalid, path)
	}
	if err := checkOwnership(path, info); err != nil {
		return err
	}
	if err := checkSensitiveFilePerm(path, info); err != nil {
		return err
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
	if isSymlinkOrReparsePoint(path, info) {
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

// IsWindowsNamedPipe 判断 addr 是否为 Windows Named Pipe 路径前缀（`\\.\pipe\` 或 `//./pipe/`）。
func IsWindowsNamedPipe(addr string) bool {
	trimmed := strings.TrimSpace(addr)
	return strings.HasPrefix(trimmed, windowsNamedPipePrefix) ||
		strings.HasPrefix(trimmed, "//./pipe/")
}

// ValidateNamedPipePath 校验 Windows Named Pipe 路径采用规范 `\\.\pipe\<name>` 格式，
// 拒绝空名称、子路径分隔符、`..`、控制字符以及超过 [MaxNamedPipePathChars] 的超长路径。
func ValidateNamedPipePath(pipePath string) error {
	trimmed := strings.TrimSpace(pipePath)
	if trimmed == "" {
		return contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonConfigInvalid,
			"named pipe path cannot be empty",
			nil,
		).WithViolations(contracts.NewFieldViolation("socket_path", contracts.ReasonConfigInvalid, nil))
	}
	if !strings.HasPrefix(trimmed, windowsNamedPipePrefix) {
		return contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonConfigInvalid,
			fmt.Sprintf("named pipe path must start with %s", windowsNamedPipePrefix),
			nil,
		).WithViolations(contracts.NewFieldViolation("socket_path", contracts.ReasonConfigInvalid, nil))
	}
	if len(trimmed) > MaxNamedPipePathChars {
		meta := map[string]string{
			"limit":  strconv.Itoa(MaxNamedPipePathChars),
			"actual": strconv.Itoa(len(trimmed)),
		}
		return contracts.NewCodedError(
			contracts.ErrSocketPathTooLong,
			contracts.ReasonConfigSocketPathTooLong,
			fmt.Sprintf("named pipe path length %d > %d", len(trimmed), MaxNamedPipePathChars),
			meta,
		).WithViolations(contracts.NewFieldViolation("socket_path", contracts.ReasonConfigSocketPathTooLong, meta))
	}
	name := strings.TrimPrefix(trimmed, windowsNamedPipePrefix)
	if name == "" {
		return contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonConfigInvalid,
			"named pipe name cannot be empty",
			nil,
		).WithViolations(contracts.NewFieldViolation("socket_path", contracts.ReasonConfigInvalid, nil))
	}
	if strings.Contains(name, `\`) || strings.Contains(name, "/") || strings.Contains(name, "..") {
		return contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonConfigInvalid,
			"named pipe name contains illegal path separator or traversal",
			nil,
		).WithViolations(contracts.NewFieldViolation("socket_path", contracts.ReasonConfigInvalid, nil))
	}
	for _, r := range name {
		if r < 0x20 || r == 0x7f {
			return contracts.NewCodedError(
				contracts.ErrInvalidArgument,
				contracts.ReasonConfigInvalid,
				"named pipe path contains control character",
				nil,
			).WithViolations(contracts.NewFieldViolation("socket_path", contracts.ReasonConfigInvalid, nil))
		}
	}
	return nil
}

// ValidateSocketPath 校验本地监听端点路径：
//   - Windows 平台校验规范的 Named Pipe 路径（`\\.\pipe\<name>`）；
//   - Unix 平台校验非空绝对路径，且自身与原子接管临时路径均严格小于 [MaxSocketPathBytes]（100 UTF-8 字节）。
//
// 超限时返回 [contracts.ErrSocketPathTooLong]，绝不静默改写或回退至 /tmp 目录。
func ValidateSocketPath(socketPath string) error {
	trimmed := strings.TrimSpace(socketPath)
	if trimmed == "" {
		return contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonConfigInvalid,
			"socket path cannot be empty",
			nil,
		).WithViolations(contracts.NewFieldViolation("socket_path", contracts.ReasonConfigInvalid, nil))
	}
	if runtime.GOOS == "windows" {
		return ValidateNamedPipePath(trimmed)
	}
	if !filepath.IsAbs(trimmed) {
		return contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonConfigInvalid,
			"socket path must be absolute",
			nil,
		).WithViolations(contracts.NewFieldViolation("socket_path", contracts.ReasonConfigInvalid, nil))
	}
	cleaned := filepath.Clean(trimmed)
	if len(cleaned) >= MaxSocketPathBytes {
		meta := map[string]string{
			"limit":  strconv.Itoa(MaxSocketPathBytes),
			"actual": strconv.Itoa(len(cleaned)),
		}
		return contracts.NewCodedError(
			contracts.ErrSocketPathTooLong,
			contracts.ReasonConfigSocketPathTooLong,
			fmt.Sprintf("socket path length %d bytes >= %d byte limit", len(cleaned), MaxSocketPathBytes),
			meta,
		).WithViolations(contracts.NewFieldViolation("socket_path", contracts.ReasonConfigSocketPathTooLong, meta))
	}
	if !FitsUnixSocketBudget(cleaned) {
		meta := map[string]string{
			"limit":  strconv.Itoa(MaxSocketPathBytes),
			"actual": strconv.Itoa(len(cleaned)),
		}
		return contracts.NewCodedError(
			contracts.ErrSocketPathTooLong,
			contracts.ReasonConfigSocketPathTooLong,
			fmt.Sprintf("socket path exceeds <%d byte budget with takeover/temp suffixes", MaxSocketPathBytes),
			meta,
		).WithViolations(contracts.NewFieldViolation("socket_path", contracts.ReasonConfigSocketPathTooLong, meta))
	}
	tmpPath := TempTakeoverSocketPath(cleaned, os.Getpid())
	if len(tmpPath) >= MaxSocketPathBytes {
		meta := map[string]string{
			"limit":  strconv.Itoa(MaxSocketPathBytes),
			"actual": strconv.Itoa(len(tmpPath)),
		}
		return contracts.NewCodedError(
			contracts.ErrSocketPathTooLong,
			contracts.ReasonConfigSocketPathTooLong,
			fmt.Sprintf("temporary takeover socket path length %d bytes >= %d byte limit", len(tmpPath), MaxSocketPathBytes),
			meta,
		).WithViolations(contracts.NewFieldViolation("socket_path", contracts.ReasonConfigSocketPathTooLong, meta))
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
	if isSymlinkOrReparsePoint(dir, dirInfo) {
		return fmt.Errorf("%w: parent directory %s must not be a symlink", contracts.ErrConfigInvalid, dir)
	}
	if !dirInfo.IsDir() {
		return fmt.Errorf("%w: parent path %s is not a directory", contracts.ErrConfigInvalid, dir)
	}

	if err := ValidateManagedFileNoSymlink(path); err != nil {
		return err
	}

	tmp, err := os.CreateTemp(dir, ".verdor-tmp-*")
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

	// 对私有敏感文件应用平台访问控制加固（Unix 已在 rename 前 chmod 0600，Windows 施加受保护 DACL）。
	if perm&0o077 == 0 {
		if err := hardenSensitiveFile(path); err != nil {
			return fmt.Errorf("harden sensitive file %s: %w", path, err)
		}
	}

	// 尽力执行父目录 fsync，使目录项重命名持久化。
	if df, err := os.Open(dir); err == nil {
		_ = df.Sync()
		_ = df.Close()
	}
	return nil
}

// ReadDirectState 读取并校验 daemon/hosts/<hosthash>/direct_state.json 中的持久化自动端口状态。
// 文件不存在时返回零值记录与 nil；若文件为符号链接、权限过宽或内容非法则返回包装了 [contracts.ErrConfigInvalid] 的错误。
func ReadDirectState(path string) (contracts.DirectStateRecord, error) {
	if strings.TrimSpace(path) == "" {
		return contracts.DirectStateRecord{}, fmt.Errorf("%w: direct state file path is empty", contracts.ErrConfigInvalid)
	}
	if err := ValidateSensitiveFile(path); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return contracts.DirectStateRecord{}, nil
		}
		return contracts.DirectStateRecord{}, err
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return contracts.DirectStateRecord{}, fmt.Errorf("read direct_state.json: %w", err)
	}
	var rec contracts.DirectStateRecord
	if err := json.Unmarshal(data, &rec); err != nil {
		return contracts.DirectStateRecord{}, fmt.Errorf("%w: parse direct_state.json: %v", contracts.ErrConfigInvalid, err)
	}
	if rec.AutoListenPort < 0 || rec.AutoListenPort > 65535 {
		return contracts.DirectStateRecord{}, fmt.Errorf("%w: invalid auto_listen_port %d", contracts.ErrConfigInvalid, rec.AutoListenPort)
	}
	return rec, nil
}

// WriteDirectState 以 0600 权限原子写入 daemon/hosts/<hosthash>/direct_state.json，严格拒绝父目录与目标文件符号链接。
func WriteDirectState(path string, state contracts.DirectStateRecord) error {
	if strings.TrimSpace(path) == "" {
		return fmt.Errorf("%w: direct state file path is empty", contracts.ErrConfigInvalid)
	}
	if state.AutoListenPort < 0 || state.AutoListenPort > 65535 {
		return fmt.Errorf("%w: invalid auto_listen_port %d", contracts.ErrConfigInvalid, state.AutoListenPort)
	}
	raw, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal direct_state.json: %w", err)
	}
	raw = append(raw, '\n')
	return WriteFileAtomically(path, raw, sensitiveFilePerm)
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
	homeDir      string              // 覆盖用户家目录路径的测试或部署指定值
	verdorHome   string              // 显式指定的独立 Verdor 运行时根目录（高于 --home 与 VERDOR_HOME）
	machineID    string              // 覆盖机器唯一标识的指定值
	hostname     string              // 覆盖主机名探测结果的指定值
	extraTLSSANs []string            // 附加到直连自签名 TLS 证书中的额外 SAN 列表
	now          func() time.Time    // 当前时钟源函数，默认使用 time.Now
	goos         string              // 内部测试覆盖的目标操作系统名（为空时使用 runtime.GOOS）
	getenv       func(string) string // 内部测试覆盖的环境变量读取函数（为空时使用 os.Getenv）
	uid          int                 // 内部测试覆盖的有效用户 UID（负值时使用 os.Geteuid()）
}

var ioPlatformUUIDRegex = regexp.MustCompile(`"IOPlatformUUID"\s*=\s*"([^"]+)"`)

func applyOptions(opts []Option) options {
	cfg := options{
		now: time.Now,
		uid: -1,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.now == nil {
		cfg.now = time.Now
	}
	if cfg.goos == "" {
		cfg.goos = runtime.GOOS
	}
	if cfg.getenv == nil {
		cfg.getenv = os.Getenv
	}
	if cfg.uid < 0 {
		cfg.uid = os.Geteuid()
	}
	return cfg
}

func resolvePathsWithMeta(cfg options) (contracts.Paths, string, string, error) {
	targetOS := cfg.goos
	if targetOS == "" {
		targetOS = runtime.GOOS
	}
	getenv := cfg.getenv
	if getenv == nil {
		getenv = os.Getenv
	}
	uid := cfg.uid
	if uid < 0 {
		uid = os.Geteuid()
	}

	explicitHome := strings.TrimSpace(cfg.homeDir)
	homeDir := explicitHome
	if homeDir == "" {
		var err error
		homeDir, err = os.UserHomeDir()
		if err != nil {
			return contracts.Paths{}, "", "", fmt.Errorf("resolve user home dir: %w", err)
		}
	}
	homeDir = cleanPathForOS(homeDir, targetOS)
	if !isAbsForOS(homeDir, targetOS) {
		return contracts.Paths{}, "", "", fmt.Errorf("%w: home directory %q must be absolute", contracts.ErrInvalidArgument, homeDir)
	}

	// 4 级根解析优先级：WithVerdorHome -> 显式 WithHomeDir -> 环境变量 VERDOR_HOME -> 默认 <UserHomeDir>/.verdor。
	var rootDir string
	if explicitVH := strings.TrimSpace(cfg.verdorHome); explicitVH != "" {
		if !isAbsForOS(explicitVH, targetOS) {
			return contracts.Paths{}, "", "", fmt.Errorf("%w: verdor home %q must be absolute", contracts.ErrInvalidArgument, explicitVH)
		}
		rootDir = cleanPathForOS(explicitVH, targetOS)
	} else if explicitHome != "" {
		rootDir = joinPathForOS(homeDir, ".verdor", targetOS)
	} else if envVH := strings.TrimSpace(getenv("VERDOR_HOME")); envVH != "" {
		if !isAbsForOS(envVH, targetOS) {
			return contracts.Paths{}, "", "", fmt.Errorf("%w: VERDOR_HOME %q must be absolute", contracts.ErrInvalidArgument, envVH)
		}
		rootDir = cleanPathForOS(envVH, targetOS)
	} else {
		rootDir = joinPathForOS(homeDir, ".verdor", targetOS)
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

	daemonDir := joinPathForOS(rootDir, "daemon", targetOS)
	hostDir := joinPathForOS(joinPathForOS(daemonDir, "hosts", targetOS), hostHash, targetOS)

	isDefaultRoot := isDefaultVerdorRootForOS(rootDir, homeDir, targetOS)
	rootHash8, rootHash12, _ := ComputeRootHash(rootDir, targetOS)

	var defaultSocketPath string
	if targetOS == "windows" {
		if isDefaultRoot {
			defaultSocketPath = fmt.Sprintf(`%sverdor-d-%s`, windowsNamedPipePrefix, hostHash)
		} else {
			defaultSocketPath = fmt.Sprintf(`%sverdor-d-%s-%s`, windowsNamedPipePrefix, hostHash, rootHash8)
		}
	} else {
		candidate := joinPathForOS(daemonDir, fmt.Sprintf("d-%s.sock", hostHash), targetOS)
		if isDefaultRoot || FitsUnixSocketBudget(candidate) {
			defaultSocketPath = candidate
		} else {
			sockName := fmt.Sprintf("d-%s.sock", rootHash12)
			shortDir, _, err := resolveShortUnixRuntimeDir(targetOS, getenv, uid, sockName)
			if err != nil {
				return contracts.Paths{}, "", "", err
			}
			defaultSocketPath = joinPathForOS(shortDir, sockName, targetOS)
		}
	}

	paths := contracts.Paths{
		HomeDir:           homeDir,
		RootDir:           rootDir,
		DaemonDir:         daemonDir,
		HostDir:           hostDir,
		StateDir:          joinPathForOS(hostDir, "state", targetOS),
		LogsDir:           joinPathForOS(hostDir, "logs", targetOS),
		ModelsFile:        joinPathForOS(daemonDir, "models.json", targetOS),
		AuthFile:          joinPathForOS(daemonDir, "auth.json", targetOS),
		SettingsFile:      joinPathForOS(daemonDir, "settings.json", targetOS),
		DatabaseFile:      joinPathForOS(daemonDir, "database.sqlite3", targetOS),
		AgentsFile:        joinPathForOS(daemonDir, "AGENTS.md", targetOS),
		DefaultSocketPath: defaultSocketPath,
		IdentityFile:      joinPathForOS(hostDir, "identity.json", targetOS),
		LockFile:          joinPathForOS(hostDir, "daemon.lock", targetOS),
		EndpointFile:      joinPathForOS(hostDir, "endpoint.json", targetOS),
		DirectCertFile:    joinPathForOS(hostDir, "direct-cert.pem", targetOS),
		DirectKeyFile:     joinPathForOS(hostDir, "direct-key.pem", targetOS),
		DirectStateFile:   joinPathForOS(hostDir, "direct_state.json", targetOS),
		PluginsDir:        joinPathForOS(daemonDir, "plugins", targetOS),
		PluginDataDir:     joinPathForOS(daemonDir, "plugin-data", targetOS),
		ProjectsDir:       joinPathForOS(daemonDir, "p", targetOS),
		ArtifactsDir:      joinPathForOS(daemonDir, "artifacts", targetOS),
		HostHash:          hostHash,
	}

	return paths, hostname, machineFingerprint, nil
}

func isDefaultVerdorRootForOS(rootDir, homeDir, targetOS string) bool {
	if strings.TrimSpace(rootDir) == "" || strings.TrimSpace(homeDir) == "" {
		return false
	}
	defaultRoot := joinPathForOS(homeDir, ".verdor", targetOS)
	return CanonicalPathForHash(rootDir, targetOS) == CanonicalPathForHash(defaultRoot, targetOS)
}

// resolveShortUnixRuntimeDir 按 design/0058 §二.4.2 两步确定性候选解析 Unix 短运行时目录，零写盘：
//  1. Linux 下若 $XDG_RUNTIME_DIR 合法且与 vd 子目录满足 0700/属主/非软链及 <100 字节预算，返回 <XDG_RUNTIME_DIR>/vd；
//  2. 否则返回 /tmp/verdor-u<uid> 并复检 <100 字节预算。
func resolveShortUnixRuntimeDir(targetOS string, getenv func(string) string, uid int, relProbe string) (string, bool, error) {
	if targetOS == "linux" && getenv != nil {
		if xdg := strings.TrimSpace(getenv("XDG_RUNTIME_DIR")); xdg != "" && filepath.IsAbs(xdg) {
			xdgClean := filepath.Clean(xdg)
			vdDir := filepath.Join(xdgClean, "vd")
			if FitsUnixSocketBudget(filepath.Join(vdDir, relProbe)) && isValidExistingPrivateDir(xdgClean) && isMissingOrValidPrivateDir(vdDir) {
				return vdDir, true, nil
			}
		}
	}
	if uid < 0 {
		uid = 0
	}
	shortDir := fmt.Sprintf("/tmp/verdor-u%d", uid)
	if !FitsUnixSocketBudget(filepath.Join(shortDir, relProbe)) {
		return "", false, fmt.Errorf("%w: derived short unix runtime dir %q cannot fit %q within <%d bytes",
			contracts.ErrSocketPathTooLong, shortDir, relProbe, MaxSocketPathBytes)
	}
	return shortDir, false, nil
}

func isValidExistingPrivateDir(dir string) bool {
	info, err := os.Lstat(dir)
	if err != nil {
		return false
	}
	return validatePrivateDirInfo(dir, info) == nil
}

func isMissingOrValidPrivateDir(dir string) bool {
	info, err := os.Lstat(dir)
	if err != nil {
		return errors.Is(err, os.ErrNotExist)
	}
	return validatePrivateDirInfo(dir, info) == nil
}

func evalSymlinksWithExistingAncestor(cleaned string) string {
	if resolved, err := filepath.EvalSymlinks(cleaned); err == nil && resolved != "" {
		return filepath.Clean(resolved)
	}
	var tail []string
	cur := cleaned
	for {
		parent := filepath.Dir(cur)
		if parent == cur {
			return cleaned
		}
		tail = append(tail, filepath.Base(cur))
		cur = parent
		if resolved, err := filepath.EvalSymlinks(cur); err == nil && resolved != "" {
			parts := make([]string, 0, len(tail)+1)
			parts = append(parts, filepath.Clean(resolved))
			for i := len(tail) - 1; i >= 0; i-- {
				parts = append(parts, tail[i])
			}
			return filepath.Join(parts...)
		}
	}
}

func isAbsForOS(p, targetOS string) bool {
	trimmed := strings.TrimSpace(p)
	if trimmed == "" {
		return false
	}
	if targetOS == "windows" {
		if len(trimmed) >= 3 && isASCIIAlpha(trimmed[0]) && trimmed[1] == ':' && (trimmed[2] == '\\' || trimmed[2] == '/') {
			return true
		}
		return strings.HasPrefix(trimmed, `\\`) || strings.HasPrefix(trimmed, "//")
	}
	return strings.HasPrefix(trimmed, "/")
}

func isASCIIAlpha(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z')
}

func cleanPathForOS(p, targetOS string) string {
	if targetOS == "windows" && runtime.GOOS != "windows" {
		return cleanWindowsPathCrossOS(p)
	}
	if targetOS != "windows" && runtime.GOOS == "windows" {
		return path.Clean(strings.ReplaceAll(strings.TrimSpace(p), `\`, "/"))
	}
	return filepath.Clean(p)
}

func joinPathForOS(base, elem, targetOS string) string {
	if targetOS == "windows" && runtime.GOOS != "windows" {
		b := trimTrailingWindowsSep(cleanWindowsPathCrossOS(base))
		e := strings.TrimLeft(strings.ReplaceAll(elem, "/", `\`), `\`)
		if strings.HasSuffix(b, `\`) {
			return b + e
		}
		return b + `\` + e
	}
	if targetOS != "windows" && runtime.GOOS == "windows" {
		return path.Join(strings.ReplaceAll(strings.TrimSpace(base), `\`, "/"), strings.ReplaceAll(strings.TrimSpace(elem), `\`, "/"))
	}
	return filepath.Join(base, elem)
}

func cleanWindowsPathCrossOS(raw string) string {
	s := strings.ReplaceAll(strings.TrimSpace(raw), "/", `\`)
	var prefix string
	var rest string
	if len(s) >= 2 && isASCIIAlpha(s[0]) && s[1] == ':' {
		prefix = s[:2] + `\`
		rest = strings.TrimLeft(s[2:], `\`)
	} else if strings.HasPrefix(s, `\\`) {
		prefix = `\\`
		rest = strings.TrimLeft(s[2:], `\`)
	} else {
		rest = s
	}
	var stack []string
	for _, seg := range strings.Split(rest, `\`) {
		switch seg {
		case "", ".":
			continue
		case "..":
			if len(stack) > 0 {
				stack = stack[:len(stack)-1]
			}
		default:
			stack = append(stack, seg)
		}
	}
	if prefix != "" {
		return prefix + strings.Join(stack, `\`)
	}
	if len(stack) == 0 {
		return "."
	}
	return strings.Join(stack, `\`)
}

func trimTrailingWindowsSep(p string) string {
	if len(p) <= 3 && len(p) >= 2 && isASCIIAlpha(p[0]) && p[1] == ':' {
		if len(p) == 2 {
			return p + `\`
		}
		return p
	}
	for len(p) > 3 && strings.HasSuffix(p, `\`) {
		p = strings.TrimSuffix(p, `\`)
	}
	return p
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
				if errors.Is(mkErr, os.ErrExist) {
					// 并发进程（如 daemon 启动与 ctl status 同时 EnsureLayout）抢先创建时，重新 Lstat 并严格校验安全属性。
					reInfo, reErr := os.Lstat(dir)
					if reErr != nil {
						return fmt.Errorf("stat private dir %s after race: %w", dir, reErr)
					}
					return validatePrivateDirInfo(dir, reInfo)
				}
				return fmt.Errorf("create private dir %s: %w", dir, mkErr)
			}
			// Unix 显式重设 0700 防 umask 偏宽；Windows 施加仅限当前用户及系统主体的受保护 DACL。
			if hErr := hardenPrivateDir(dir); hErr != nil {
				return fmt.Errorf("harden private dir %s: %w", dir, hErr)
			}
			return nil
		}
		return fmt.Errorf("stat private dir %s: %w", dir, err)
	}
	return validatePrivateDirInfo(dir, info)
}

func validatePrivateDirInfo(dir string, info os.FileInfo) error {
	if isSymlinkOrReparsePoint(dir, info) {
		return fmt.Errorf("%w: managed directory %s must not be a symlink", contracts.ErrConfigInvalid, dir)
	}
	if !info.IsDir() {
		return fmt.Errorf("%w: managed path %s is not a directory", contracts.ErrConfigInvalid, dir)
	}
	if err := checkOwnership(dir, info); err != nil {
		return err
	}
	if err := checkPrivateDirPerm(dir, info); err != nil {
		return err
	}
	return nil
}
