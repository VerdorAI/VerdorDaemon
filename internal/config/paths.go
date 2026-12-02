// Package config owns ~/.zephyr/daemon/ local layout, host identity, locking,
// endpoint publication, self-signed TLS certificates, snake_case configuration
// files, global instruction resolution, and the ConfigService gRPC handler.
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

const (
	// MaxSocketPathBytes is the strict UTF-8 byte budget for Unix domain socket
	// paths and their temporary atomic takeover siblings (design/0002).
	MaxSocketPathBytes = 100

	privateDirPerm    os.FileMode = 0o700
	sensitiveFilePerm os.FileMode = 0o600
)

type options struct {
	homeDir      string
	machineID    string
	hostname     string
	extraTLSSANs []string
	now          func() time.Time
}

// Option customizes path resolution and ConfigManager behavior (primarily for testing and deployment).
type Option func(*options)

// WithHomeDir overrides os.UserHomeDir() with an explicit absolute directory.
func WithHomeDir(dir string) Option {
	return func(o *options) {
		o.homeDir = dir
	}
}

// WithMachineID overrides machine identity detection used to derive hosthash.
func WithMachineID(id string) Option {
	return func(o *options) {
		o.machineID = id
	}
}

// WithHostname overrides os.Hostname() for host identity and TLS SAN generation.
func WithHostname(host string) Option {
	return func(o *options) {
		o.hostname = host
	}
}

// WithExtraTLSSANs adds additional DNS names or IP addresses to the direct TLS certificate.
func WithExtraTLSSANs(sans ...string) Option {
	return func(o *options) {
		o.extraTLSSANs = append(o.extraTLSSANs, sans...)
	}
}

// WithNow injects a clock function for deterministic tests.
func WithNow(fn func() time.Time) Option {
	return func(o *options) {
		o.now = fn
	}
}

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

// ComputeHostHash computes the 16-character lowercase hex prefix of SHA-256(machineID).
func ComputeHostHash(machineID string) (string, string) {
	sum := sha256.Sum256([]byte(machineID))
	fullHex := hex.EncodeToString(sum[:])
	return fullHex[:16], fullHex
}

// ResolvePaths resolves all ~/.zephyr/daemon/ paths without creating any files on disk.
func ResolvePaths(opts ...Option) (contracts.Paths, error) {
	cfg := applyOptions(opts)
	paths, _, _, err := resolvePathsWithMeta(cfg)
	return paths, err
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

var ioPlatformUUIDRegex = regexp.MustCompile(`"IOPlatformUUID"\s*=\s*"([^"]+)"`)

func detectMachineID(hostname string) string {
	// Linux standard machine-id paths.
	for _, candidate := range []string{"/etc/machine-id", "/var/lib/dbus/machine-id"} {
		if data, err := os.ReadFile(candidate); err == nil {
			if id := strings.TrimSpace(string(data)); id != "" {
				return id
			}
		}
	}

	// macOS IOPlatformUUID via ioreg with a short timeout.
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

// EnsureLayout creates the required ~/.zephyr/daemon/ directory tree with 0700
// permissions and validates ownership/permissions of existing managed directories.
// It deliberately never creates AGENTS.md or ~/.zephyr/desktop/.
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

func ensurePrivateDir(dir string) error {
	info, err := os.Lstat(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			if mkErr := os.Mkdir(dir, privateDirPerm); mkErr != nil {
				return fmt.Errorf("create private dir %s: %w", dir, mkErr)
			}
			// Enforce 0700 in case process umask affected permissions.
			if chErr := os.Chmod(dir, privateDirPerm); chErr != nil {
				return fmt.Errorf("chmod private dir %s: %w", dir, chErr)
			}
			return nil
		}
		return fmt.Errorf("stat private dir %s: %w", dir, err)
	}
	return validatePrivateDirInfo(dir, info)
}

// ValidatePrivateDir verifies that path exists, is a real directory (not a symlink),
// is owned by the current user, and is not accessible to group/other.
func ValidatePrivateDir(dir string) error {
	info, err := os.Lstat(dir)
	if err != nil {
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

// ValidateSensitiveFile verifies that an existing sensitive file is not a symlink,
// is a regular file owned by the current user, and has no group/other permissions.
// Returns os.ErrNotExist wrapped error if the file does not exist.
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

// ValidateManagedFileNoSymlink ensures that if path exists it is a regular file (not a symlink).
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

// TempTakeoverSocketPath returns the sibling temporary socket path used during
// atomic UDS takeover for a given target socket path and process ID.
func TempTakeoverSocketPath(socketPath string, pid int) string {
	return fmt.Sprintf("%s.tmp.%d", socketPath, pid)
}

// ValidateSocketPath verifies that socketPath is an absolute path and that both
// socketPath and its atomic takeover temporary path are strictly under 100 UTF-8 bytes.
// It never silently rewrites or falls back to /tmp.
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

// WriteFileAtomically writes data to path via a sibling temp file, fsync, and rename.
// It refuses to follow symlinks on either the parent directory or the target file.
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

	// Best-effort directory sync to persist the rename entry.
	if df, err := os.Open(dir); err == nil {
		_ = df.Sync()
		_ = df.Close()
	}
	return nil
}
