//go:build unix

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

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出原子 UDS 监听器（Unix）
// ==============================

// AtomicUnixListener 封装 `*net.UnixListener`，提供幂等关闭与基于文件身份核验的防误删保护，
// 确保退场中的守护进程绝不会移除继任者新绑定的套接字路径。
type AtomicUnixListener struct {
	inner            *net.UnixListener // 底层标准库 Unix 监听器
	sockPath         string            // 原子重命名发布后的最终套接字路径
	identity         fileIdentity      // 发布瞬间采样记录的设备号/inode（或平台替代标识）
	hasIdentity      bool              // 标识是否成功采集到文件身份
	unlinkOwnOnClose bool              // 是否允许在身份匹配时于 Close 阶段清理套接字文件

	closeOnce sync.Once // 确保 Close 仅执行一次关闭与清理逻辑
	closeErr  error     // 缓存首次 Close 返回的错误
}

// ListenAtomicUDS 按「先探活、后临时绑定、再原子重命名」流程创建并接管 Unix Domain Socket 监听器。
// 若目标路径已存在且探活拨号成功，则返回包裹 [ErrLiveSocketExists] 的错误；
// 仅在无法连通且平台判定属于死套接字时执行同目录 `0600` 临时套接字创建与 `os.Rename` 原子替换。
func ListenAtomicUDS(sockPath string, opts UDSListenOptions) (*AtomicUnixListener, error) {
	if err := ValidateUnixSocketPath(sockPath); err != nil {
		return nil, err
	}

	dir := filepath.Dir(sockPath)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("transport: mkdir %q: %w", dir, err)
	}

	// 接管前先探测已存在路径是否仍有活跃监听器。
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

	// 在同目录创建 0600 权限的临时套接字，随后通过原子重命名覆盖发布。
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

	// 关键约束：禁用 Go 标准库在 Close 时自动 unlink 路径的默认行为，避免误删重命名后被继任者接管的路径。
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

// Accept 阻塞等待并接收下一个入站 Unix Domain Socket 连接，实现 `net.Listener` 接口。
func (l *AtomicUnixListener) Accept() (net.Conn, error) {
	return l.inner.Accept()
}

// Addr 返回指向最终发布套接字路径的 Unix 网络地址，实现 `net.Listener` 接口。
func (l *AtomicUnixListener) Addr() net.Addr {
	return &net.UnixAddr{Name: l.sockPath, Net: "unix"}
}

// Close 幂等关闭底层监听器。仅当启用了 UnlinkOwnOnClose 且磁盘路径的设备号/inode 仍与自身一致时才删除套接字文件，
// 若已有继任进程通过原子重命名替换了该路径，绝不删除继任者的文件。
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

// ==============================
// 私有临时名生成
// ==============================

func randomTempSocketName() (string, error) {
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("transport: random temp socket suffix: %w", err)
	}
	return ".p" + hex.EncodeToString(b[:]) + ".s", nil
}
