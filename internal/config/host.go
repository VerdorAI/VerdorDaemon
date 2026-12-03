package config

import (
	"crypto/ecdh"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
)

// ==============================
// 导出宿主机锁、身份与端点发布方法
// ==============================

// HostLock 基于 daemon/hosts/<hosthash>/daemon.lock 与 Unix flock(2)
// 提供非阻塞、独占的宿主机单实例互斥锁。
type HostLock struct {
	path string     // 绑定的宿主机锁文件绝对路径
	mu   sync.Mutex // 保护锁文件描述符状态的进程内互斥锁
	file *os.File   // 当前持有的已加锁文件句柄，未持锁时为 nil
}

// NewHostLock 创建绑定到指定 lockPath 的 [HostLock] 实例。
func NewHostLock(lockPath string) *HostLock {
	return &HostLock{path: lockPath}
}

// TryLock 尝试以非阻塞排他方式获取宿主机实例锁。
// 若已有其他进程持有锁，则返回包装了 [contracts.ErrDaemonLocked] 的错误；
// 本实例重复调用时具有幂等性，直接返回 nil。
func (l *HostLock) TryLock() error {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.file != nil {
		return nil
	}
	if strings.TrimSpace(l.path) == "" {
		return fmt.Errorf("%w: lock path is empty", contracts.ErrInvalidArgument)
	}
	if err := ValidateManagedFileNoSymlink(l.path); err != nil {
		return err
	}
	dir := filepath.Dir(l.path)
	if err := ensurePrivateDir(dir); err != nil {
		return err
	}

	f, err := os.OpenFile(l.path, os.O_CREATE|os.O_RDWR, sensitiveFilePerm)
	if err != nil {
		return fmt.Errorf("open host lock %s: %w", l.path, err)
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return fmt.Errorf("%w: %s", contracts.ErrDaemonLocked, l.path)
		}
		return fmt.Errorf("flock %s: %w", l.path, err)
	}

	// 持锁后尽力写入当前 PID 便于本地排障，忽略写入失败以保证锁本身可用。
	_ = f.Truncate(0)
	_, _ = f.Seek(0, 0)
	_, _ = fmt.Fprintf(f, "pid=%d\n", os.Getpid())
	_ = f.Sync()

	l.file = f
	return nil
}

// Unlock 释放宿主机互斥锁并关闭底层文件句柄。
// 本方法刻意保留锁文件本身而不执行 unlink，使并发竞争者始终围绕同一 inode 争用。
func (l *HostLock) Unlock() error {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.file == nil {
		return nil
	}
	f := l.file
	l.file = nil

	unlockErr := syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
	closeErr := f.Close()
	if unlockErr != nil {
		return unlockErr
	}
	return closeErr
}

// LoadOrCreateIdentity 加载 daemon/hosts/<hosthash>/identity.json，
// 若不存在则以 0600 权限原子生成包含持久 daemon_id 与 X25519 静态密钥对的身份文件。
// 既有文件若权限过宽、为符号链接或密钥校验不匹配，则返回 [contracts.ErrConfigInvalid]。
func LoadOrCreateIdentity(paths contracts.Paths, hostname, machineFingerprint string, now time.Time) (*contracts.HostIdentity, error) {
	if err := EnsureLayout(paths); err != nil {
		return nil, err
	}

	err := ValidateSensitiveFile(paths.IdentityFile)
	if err == nil {
		data, readErr := os.ReadFile(paths.IdentityFile)
		if readErr != nil {
			return nil, fmt.Errorf("read identity file %s: %w", paths.IdentityFile, readErr)
		}
		var id contracts.HostIdentity
		if unmarshalErr := json.Unmarshal(data, &id); unmarshalErr != nil {
			return nil, fmt.Errorf("%w: parse identity.json: %v", contracts.ErrConfigInvalid, unmarshalErr)
		}
		if err := validateIdentity(&id, paths.HostHash); err != nil {
			return nil, err
		}
		return &id, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}

	privKey, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("generate X25519 identity key: %w", err)
	}
	pubBytes := privKey.PublicKey().Bytes()
	privBytes := privKey.Bytes()
	fp := sha256.Sum256(pubBytes)

	id := &contracts.HostIdentity{
		SchemaVersion:              identitySchemaVersion,
		DaemonID:                   uuid.NewString(),
		HostHash:                   paths.HostHash,
		Hostname:                   hostname,
		MachineFingerprint:         machineFingerprint,
		StaticPublicKeyHex:         hex.EncodeToString(pubBytes),
		StaticPrivateKeyHex:        hex.EncodeToString(privBytes),
		StaticPublicKeyFingerprint: hex.EncodeToString(fp[:]),
		CreatedUnixMs:              now.UnixMilli(),
	}

	raw, err := json.MarshalIndent(id, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("marshal identity.json: %w", err)
	}
	raw = append(raw, '\n')
	if err := WriteFileAtomically(paths.IdentityFile, raw, sensitiveFilePerm); err != nil {
		return nil, err
	}
	return id, nil
}

// WriteEndpointAtomically 将活跃监听端点记录原子发布至 daemon/hosts/<hosthash>/endpoint.json。
// 当 Transport 为 "unix" 时同步校验套接字路径长度上限，SchemaVersion 为 0 时默认填为 1。
func WriteEndpointAtomically(paths contracts.Paths, rec contracts.EndpointRecord) error {
	if strings.TrimSpace(rec.DaemonID) == "" {
		return fmt.Errorf("%w: endpoint daemon_id is required", contracts.ErrInvalidArgument)
	}
	if strings.TrimSpace(rec.DaemonEpoch) == "" {
		return fmt.Errorf("%w: endpoint daemon_epoch is required", contracts.ErrInvalidArgument)
	}
	if strings.TrimSpace(rec.Transport) == "" || strings.TrimSpace(rec.Address) == "" {
		return fmt.Errorf("%w: endpoint transport and address are required", contracts.ErrInvalidArgument)
	}
	if rec.Transport == "unix" {
		if err := ValidateSocketPath(rec.Address); err != nil {
			return err
		}
	}
	if rec.SchemaVersion == 0 {
		rec.SchemaVersion = endpointSchemaVersion
	}
	if err := ensurePrivateDir(paths.HostDir); err != nil {
		return err
	}

	raw, err := json.MarshalIndent(rec, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal endpoint.json: %w", err)
	}
	raw = append(raw, '\n')
	return WriteFileAtomically(paths.EndpointFile, raw, sensitiveFilePerm)
}

// ReadEndpoint 在不跟随符号链接的前提下读取并解析 daemon/hosts/<hosthash>/endpoint.json。
// 文件不存在时返回包装了 [contracts.ErrNotFound] 的错误；格式异常或遇符号链接时返回 [contracts.ErrConfigInvalid]。
func ReadEndpoint(paths contracts.Paths) (*contracts.EndpointRecord, error) {
	info, err := os.Lstat(paths.EndpointFile)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("%w: %w", contracts.ErrNotFound, err)
		}
		return nil, err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("%w: endpoint.json must not be a symlink", contracts.ErrConfigInvalid)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%w: endpoint.json is not a regular file", contracts.ErrConfigInvalid)
	}
	data, err := os.ReadFile(paths.EndpointFile)
	if err != nil {
		return nil, err
	}
	var rec contracts.EndpointRecord
	if err := json.Unmarshal(data, &rec); err != nil {
		return nil, fmt.Errorf("%w: parse endpoint.json: %v", contracts.ErrConfigInvalid, err)
	}
	return &rec, nil
}

// RemoveEndpointIfOwned 仅当 endpoint.json 中记录的 daemon_epoch 与调用方传入一致时才将其移除，
// 防止正在退出的旧守护进程实例误删接任者已发布的新端点文件。
func RemoveEndpointIfOwned(paths contracts.Paths, daemonEpoch string) (bool, error) {
	if strings.TrimSpace(daemonEpoch) == "" {
		return false, fmt.Errorf("%w: daemon_epoch is required", contracts.ErrInvalidArgument)
	}
	rec, err := ReadEndpoint(paths)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, contracts.ErrNotFound) {
			return false, nil
		}
		return false, err
	}
	if rec.DaemonEpoch != daemonEpoch {
		return false, nil
	}
	if err := os.Remove(paths.EndpointFile); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// ==============================
// 私有 Schema 版本常量与身份校验助手
// ==============================

// 宿主机身份与端点文件的持久化格式版本号。
const (
	identitySchemaVersion = 1 // identity.json 当前格式版本号。
	endpointSchemaVersion = 1 // endpoint.json 当前格式版本号。
)

func validateIdentity(id *contracts.HostIdentity, expectedHostHash string) error {
	if id.DaemonID == "" {
		return fmt.Errorf("%w: identity.json missing daemon_id", contracts.ErrConfigInvalid)
	}
	if id.HostHash != "" && expectedHostHash != "" && id.HostHash != expectedHostHash {
		return fmt.Errorf("%w: identity.json host_hash %q does not match host %q",
			contracts.ErrConfigInvalid, id.HostHash, expectedHostHash)
	}
	pubBytes, err := hex.DecodeString(id.StaticPublicKeyHex)
	if err != nil || len(pubBytes) != 32 {
		return fmt.Errorf("%w: identity.json invalid static_public_key_hex", contracts.ErrConfigInvalid)
	}
	privBytes, err := hex.DecodeString(id.StaticPrivateKeyHex)
	if err != nil || len(privBytes) != 32 {
		return fmt.Errorf("%w: identity.json invalid static_private_key_hex", contracts.ErrConfigInvalid)
	}
	if _, err := ecdh.X25519().NewPrivateKey(privBytes); err != nil {
		return fmt.Errorf("%w: identity.json invalid X25519 private key: %v", contracts.ErrConfigInvalid, err)
	}
	fp := sha256.Sum256(pubBytes)
	expectedFP := hex.EncodeToString(fp[:])
	if id.StaticPublicKeyFingerprint == "" {
		id.StaticPublicKeyFingerprint = expectedFP
	} else if id.StaticPublicKeyFingerprint != expectedFP {
		return fmt.Errorf("%w: identity.json static_public_key_fingerprint mismatch", contracts.ErrConfigInvalid)
	}
	return nil
}
