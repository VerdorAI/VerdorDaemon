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

// ==============================
// 导出常量、错误与原子 UDS 监听器
// ==============================

// MaxUnixSocketPathBytes 是 Unix Domain Socket 路径允许的严格 UTF-8 字节长度上限，
// 用于保护 macOS（103 字节）与 Linux（107 字节）内核 sun_path 缓冲区不溢出。
const MaxUnixSocketPathBytes = 100

// ErrLiveSocketExists 表示目标 Unix Domain Socket 路径上已有存活的监听进程正在服务。
// 调用方可通过 errors.Is 识别该错误并放弃接管，避免误覆盖运行中的守护进程端点。
var ErrLiveSocketExists = errors.New("transport: active listener already serves target unix socket")

// UDSListenOptions 定制原子 Unix Domain Socket 监听器的创建与关闭清理行为。
type UDSListenOptions struct {
	UnlinkOwnOnClose bool // 关闭时是否删除套接字文件；仅当磁盘文件的设备号与 inode 仍匹配本监听器时执行，常驻守护进程应保持 false，临时边车设为 true
}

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

// ValidateUnixSocketPath 校验目标路径 finalPath 及其同目录临时接管路径（格式为 `.p01234567.s`）
// 的字节长度是否均严格小于 [MaxUnixSocketPathBytes]（100 字节）。
// 当 finalPath 为空时返回包裹 [contracts.ErrInvalidArgument] 的错误，超长时返回包裹 [contracts.ErrSocketPathTooLong] 的错误。
func ValidateUnixSocketPath(finalPath string) error {
	if finalPath == "" {
		return fmt.Errorf("%w: empty unix socket path", contracts.ErrInvalidArgument)
	}
	if len(finalPath) >= MaxUnixSocketPathBytes {
		return fmt.Errorf("%w: socket path %q is %d bytes (limit <%d)", contracts.ErrSocketPathTooLong, finalPath, len(finalPath), MaxUnixSocketPathBytes)
	}
	// 临时接管文件采用同目录兄弟文件名 ".p<8hex>.s"（固定 12 个字节）。
	dir := filepath.Dir(finalPath)
	sampleTmp := filepath.Join(dir, ".p01234567.s")
	if len(sampleTmp) >= MaxUnixSocketPathBytes {
		return fmt.Errorf("%w: temp socket path %q is %d bytes (limit <%d)", contracts.ErrSocketPathTooLong, sampleTmp, len(sampleTmp), MaxUnixSocketPathBytes)
	}
	return nil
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
// 私有常量与临时名生成
// ==============================

const udsProbeTimeout = 500 * time.Millisecond // 接管前探测既有 UDS 是否存活的拨号超时

func randomTempSocketName() (string, error) {
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("transport: random temp socket suffix: %w", err)
	}
	return ".p" + hex.EncodeToString(b[:]) + ".s", nil
}
