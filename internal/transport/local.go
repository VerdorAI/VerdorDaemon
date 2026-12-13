package transport

import (
	"context"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// ==============================
// 导出跨平台本地传输常量、错误、校验与客户端构造器
// ==============================

// MaxUnixSocketPathBytes 是 Unix Domain Socket 路径允许的严格 UTF-8 字节长度上限，
// 用于保护 macOS（103 字节）与 Linux（107 字节）内核 sun_path 缓冲区不溢出。
const MaxUnixSocketPathBytes = 100

// MaxNamedPipePathChars 是 Windows Named Pipe 路径允许的最大字符长度（Win32 限制为 256 字符）。
const MaxNamedPipePathChars = 256

const (
	windowsNamedPipePrefix = `\\.\pipe\`          // Windows Named Pipe 规范前缀
	udsProbeTimeout        = 500 * time.Millisecond // 接管前探测既有本机端点是否存活的拨号超时
)

// ErrLiveSocketExists 表示目标本地端点（Unix Domain Socket 或 Windows Named Pipe）上已有存活的监听进程正在服务。
// 调用方可通过 errors.Is 识别该错误并放弃接管，避免误覆盖运行中的守护进程端点。
var ErrLiveSocketExists = errors.New("transport: active listener already serves target local endpoint")

// UDSListenOptions 定制本机监听器（Unix 原子 UDS / Windows Named Pipe）的创建与关闭清理行为。
type UDSListenOptions struct {
	UnlinkOwnOnClose bool // Unix 关闭时是否删除套接字文件；仅当磁盘文件的设备号与 inode 仍匹配本监听器时执行，常驻守护进程应保持 false，临时边车设为 true（Windows Named Pipe 由内核自动回收）
}

// LocalTransportName 返回当前宿主平台写入 `endpoint.json` 的本机传输类型标识（Unix 为 `"unix"`，Windows 为 `"npipe"`）。
func LocalTransportName() string {
	return localTransportName()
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

// ValidateNamedPipePath 校验 Windows Named Pipe 路径采用规范 `\\.\pipe\<name>` 格式，
// 拒绝空名称、子路径分隔符、`..`、控制字符及超过 [MaxNamedPipePathChars] 的路径。
func ValidateNamedPipePath(pipePath string) error {
	trimmed := strings.TrimSpace(pipePath)
	if trimmed == "" {
		return fmt.Errorf("%w: empty named pipe path", contracts.ErrInvalidArgument)
	}
	if !strings.HasPrefix(trimmed, windowsNamedPipePrefix) {
		return fmt.Errorf("%w: named pipe path %q must start with %s", contracts.ErrInvalidArgument, trimmed, windowsNamedPipePrefix)
	}
	if len(trimmed) > MaxNamedPipePathChars {
		return fmt.Errorf("%w: named pipe path %q is %d chars (limit <=%d)", contracts.ErrSocketPathTooLong, trimmed, len(trimmed), MaxNamedPipePathChars)
	}
	name := strings.TrimPrefix(trimmed, windowsNamedPipePrefix)
	if name == "" {
		return fmt.Errorf("%w: named pipe name is empty (%q)", contracts.ErrInvalidArgument, trimmed)
	}
	if strings.Contains(name, `\`) || strings.Contains(name, "/") || strings.Contains(name, "..") {
		return fmt.Errorf("%w: named pipe name %q contains illegal separator or traversal", contracts.ErrInvalidArgument, trimmed)
	}
	for _, r := range name {
		if r < 0x20 || r == 0x7f {
			return fmt.Errorf("%w: named pipe path %q contains control character", contracts.ErrInvalidArgument, trimmed)
		}
	}
	return nil
}

// ValidateLocalEndpointPath 按当前宿主平台校验本机端点地址：
// Windows 校验规范 Named Pipe（`\\.\pipe\<name>`），Unix 校验 UDS `< 100` 字节安全上限。
func ValidateLocalEndpointPath(addr string) error {
	if runtime.GOOS == "windows" {
		return ValidateNamedPipePath(addr)
	}
	return ValidateUnixSocketPath(addr)
}

// NewLocalGRPCClient 构造连接本机守护进程端点（Unix UDS 或 Windows Named Pipe）的非加密 gRPC 客户端通道。
// 使用 `passthrough:///verdor-local` 搭配自定义拨号器，避免 Windows Named Pipe 反斜杠路径触发 gRPC URI 解析歧义。
func NewLocalGRPCClient(addr string, extraOpts ...grpc.DialOption) (*grpc.ClientConn, error) {
	trimmed := strings.TrimSpace(addr)
	if trimmed == "" {
		return nil, fmt.Errorf("%w: local endpoint address is empty", contracts.ErrInvalidArgument)
	}
	opts := make([]grpc.DialOption, 0, 2+len(extraOpts))
	opts = append(opts,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return DialLocalEndpoint(ctx, trimmed)
		}),
	)
	opts = append(opts, extraOpts...)
	return grpc.NewClient("passthrough:///verdor-local", opts...)
}
