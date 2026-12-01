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

const (
	identitySchemaVersion = 1
	endpointSchemaVersion = 1
)

// HostLock provides a non-blocking exclusive per-host daemon instance lock
// backed by daemon/hosts/<hosthash>/daemon.lock via Unix flock(2).
type HostLock struct {
	path string

	mu   sync.Mutex
	file *os.File
}

// NewHostLock creates a HostLock bound to the given lock file path.
func NewHostLock(lockPath string) *HostLock {
	return &HostLock{path: lockPath}
}

// TryLock acquires the non-blocking exclusive host lock.
// Returns contracts.ErrDaemonLocked if another instance already holds it.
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

	// Best-effort record PID for local debugging while holding the lock.
	_ = f.Truncate(0)
	_, _ = f.Seek(0, 0)
	_, _ = fmt.Fprintf(f, "pid=%d\n", os.Getpid())
	_ = f.Sync()

	l.file = f
	return nil
}

// Unlock releases the host lock and closes the descriptor without unlinking the
// lock file so concurrent waiters keep contending on the same inode.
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

// LoadOrCreateIdentity loads daemon/hosts/<hosthash>/identity.json or generates
// a persistent daemon_id + X25519 static keypair atomically with 0600 permissions.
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

// WriteEndpointAtomically publishes daemon/hosts/<hosthash>/endpoint.json atomically.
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

// ReadEndpoint reads daemon/hosts/<hosthash>/endpoint.json without following symlinks.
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

// RemoveEndpointIfOwned removes endpoint.json only if its daemon_epoch matches
// the caller's epoch, preventing a shutting-down instance from deleting a successor's record.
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
