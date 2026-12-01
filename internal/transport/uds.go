// Package transport implements ZephyrDaemon's multi-listener gRPC transport
// layer: atomic Unix Domain Socket takeover, mandatory TLS 1.3 Direct TCP with
// constant-time Bearer token auth, and bamboo-base/plugins/grpc/v2 worker wiring.
package transport

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
)

const (
	// MaxUnixSocketPathBytes is the strict UTF-8 byte length ceiling for UDS paths
	// (guarding macOS 103-byte / Linux 107-byte sun_path kernel limits).
	MaxUnixSocketPathBytes = 100

	udsProbeTimeout = 500 * time.Millisecond
)

// ErrLiveSocketExists is returned when an active daemon is already listening on the target UDS path.
var ErrLiveSocketExists = errors.New("transport: active listener already serves target unix socket")

// ValidateUnixSocketPath checks that both finalPath and a sibling temporary takeover path
// strictly fit under MaxUnixSocketPathBytes (100 bytes).
func ValidateUnixSocketPath(finalPath string) error {
	if finalPath == "" {
		return fmt.Errorf("%w: empty unix socket path", contracts.ErrInvalidArgument)
	}
	if len(finalPath) >= MaxUnixSocketPathBytes {
		return fmt.Errorf("%w: socket path %q is %d bytes (limit <%d)", contracts.ErrSocketPathTooLong, finalPath, len(finalPath), MaxUnixSocketPathBytes)
	}
	// Temporary takeover sibling name format: ".p<8hex>.s" (12 chars).
	dir := filepath.Dir(finalPath)
	sampleTmp := filepath.Join(dir, ".p01234567.s")
	if len(sampleTmp) >= MaxUnixSocketPathBytes {
		return fmt.Errorf("%w: temp socket path %q is %d bytes (limit <%d)", contracts.ErrSocketPathTooLong, sampleTmp, len(sampleTmp), MaxUnixSocketPathBytes)
	}
	return nil
}

// UDSListenOptions customizes atomic Unix Domain Socket listener creation.
type UDSListenOptions struct {
	// UnlinkOwnOnClose removes the socket path on Close ONLY if its inode still
	// matches this listener's own socket (never unlinking a successor's socket).
	// For ephemeral sidecar sockets this cleans up the temp file; for persistent
	// daemon sockets leaving false follows the strict Orca invariant.
	UnlinkOwnOnClose bool
}

// AtomicUnixListener wraps a *net.UnixListener with idempotent Close and
// inode-verified ownership protection so a retiring daemon never unlinks
// a successor's socket path.
type AtomicUnixListener struct {
	inner            *net.UnixListener
	sockPath         string
	identity         fileIdentity
	hasIdentity      bool
	unlinkOwnOnClose bool

	closeOnce sync.Once
	closeErr  error
}

// ListenAtomicUDS creates a Unix Domain Socket listener using probe-then-atomic-rename
// takeover per design/0002 & research/0002.
func ListenAtomicUDS(sockPath string, opts UDSListenOptions) (*AtomicUnixListener, error) {
	if err := ValidateUnixSocketPath(sockPath); err != nil {
		return nil, err
	}

	dir := filepath.Dir(sockPath)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("transport: mkdir %q: %w", dir, err)
	}

	// Probe existing path before takeover.
	if _, statErr := os.Lstat(sockPath); statErr == nil {
		conn, dialErr := net.DialTimeout("unix", sockPath, udsProbeTimeout)
		if dialErr == nil {
			_ = conn.Close()
			return nil, fmt.Errorf("%w: %s", ErrLiveSocketExists, sockPath)
		}
		if !isDeadSocketDialError(dialErr) {
			return nil, fmt.Errorf("transport: cannot prove existing socket %q is dead: %w", sockPath, dialErr)
		}
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return nil, fmt.Errorf("transport: stat %q: %w", sockPath, statErr)
	}

	// Bind a sibling temporary socket with 0600 permissions, then atomically rename into place.
	tmpName, err := randomTempSocketName()
	if err != nil {
		return nil, err
	}
	tmpPath := filepath.Join(dir, tmpName)
	if len(tmpPath) >= MaxUnixSocketPathBytes {
		return nil, fmt.Errorf("%w: temp path %q exceeds %d bytes", contracts.ErrSocketPathTooLong, tmpPath, MaxUnixSocketPathBytes)
	}

	rawLn, err := net.Listen("unix", tmpPath)
	if err != nil {
		return nil, fmt.Errorf("transport: listen temp unix socket %q: %w", tmpPath, err)
	}
	unixLn, ok := rawLn.(*net.UnixListener)
	if !ok {
		_ = rawLn.Close()
		_ = os.Remove(tmpPath)
		return nil, errors.New("transport: expected *net.UnixListener")
	}

	// Crucial: prevent Go stdlib Close() from blindly unlinking paths!
	unixLn.SetUnlinkOnClose(false)

	if err := os.Chmod(tmpPath, 0o600); err != nil {
		_ = unixLn.Close()
		_ = os.Remove(tmpPath)
		return nil, fmt.Errorf("transport: chmod temp unix socket %q: %w", tmpPath, err)
	}

	if err := os.Rename(tmpPath, sockPath); err != nil {
		_ = unixLn.Close()
		_ = os.Remove(tmpPath)
		return nil, fmt.Errorf("transport: atomic rename %q -> %q: %w", tmpPath, sockPath, err)
	}

	ident, hasIdent := readFileIdentity(sockPath)
	return &AtomicUnixListener{
		inner:            unixLn,
		sockPath:         sockPath,
		identity:         ident,
		hasIdentity:      hasIdent,
		unlinkOwnOnClose: opts.UnlinkOwnOnClose,
	}, nil
}

// Accept implements net.Listener.
func (l *AtomicUnixListener) Accept() (net.Conn, error) {
	return l.inner.Accept()
}

// Addr returns a unix net.Addr pointing to the final published socket path.
func (l *AtomicUnixListener) Addr() net.Addr {
	return &net.UnixAddr{Name: l.sockPath, Net: "unix"}
}

// Close closes the underlying listener idempotently. It NEVER unlinks sockPath
// if another process has replaced it (verified via device/inode identity).
func (l *AtomicUnixListener) Close() error {
	l.closeOnce.Do(func() {
		l.closeErr = l.inner.Close()
		if l.unlinkOwnOnClose && l.hasIdentity {
			if cur, ok := readFileIdentity(l.sockPath); ok && cur == l.identity {
				_ = os.Remove(l.sockPath)
			}
		}
	})
	return l.closeErr
}

func randomTempSocketName() (string, error) {
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("transport: random temp socket suffix: %w", err)
	}
	return ".p" + hex.EncodeToString(b[:]) + ".s", nil
}
