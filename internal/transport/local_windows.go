//go:build windows

package transport

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"

	"github.com/Microsoft/go-winio"
	"golang.org/x/sys/windows"
)

// ==============================
// Windows 平台 Named Pipe 监听、当前用户 SDDL 隔离与拨号实现
// ==============================

const windowsNamedPipeBufferBytes = 64 * 1024 // Named Pipe 读写内核缓冲区大小（64 KiB）

// ListenLocalEndpoint 在 Windows 平台以当前用户专属 SDDL（当前用户 + SYSTEM + Administrators）
// 创建受保护的 Named Pipe 监听器；若同名管道已有存活监听进程则返回包裹 [ErrLiveSocketExists] 的错误。
func ListenLocalEndpoint(pipePath string, _ UDSListenOptions) (net.Listener, error) {
	trimmed := strings.TrimSpace(pipePath)
	if err := ValidateNamedPipePath(trimmed); err != nil {
		return nil, err
	}

	// 接管前先探测目标 Named Pipe 是否已有存活服务端。
	probeCtx, cancel := context.WithTimeout(context.Background(), udsProbeTimeout)
	conn, probeErr := winio.DialPipeContext(probeCtx, trimmed)
	cancel()
	if probeErr == nil {
		_ = conn.Close()
		return nil, fmt.Errorf("%w: %s", ErrLiveSocketExists, trimmed)
	}

	sddl, err := currentUserNamedPipeSDDL()
	if err != nil {
		return nil, fmt.Errorf("transport: resolve windows named pipe SDDL: %w", err)
	}

	ln, err := winio.ListenPipe(trimmed, &winio.PipeConfig{
		SecurityDescriptor: sddl,
		InputBufferSize:    windowsNamedPipeBufferBytes,
		OutputBufferSize:   windowsNamedPipeBufferBytes,
	})
	if err != nil {
		if errors.Is(err, windows.ERROR_ACCESS_DENIED) ||
			errors.Is(err, windows.ERROR_ALREADY_EXISTS) ||
			errors.Is(err, windows.ERROR_PIPE_BUSY) {
			return nil, fmt.Errorf("%w: %s (%v)", ErrLiveSocketExists, trimmed, err)
		}
		return nil, fmt.Errorf("transport: listen windows named pipe %q: %w", trimmed, err)
	}
	return ln, nil
}

// DialLocalEndpoint 在 Windows 平台通过 Named Pipe 拨号目标守护进程端点。
func DialLocalEndpoint(ctx context.Context, pipePath string) (net.Conn, error) {
	trimmed := strings.TrimSpace(pipePath)
	if err := ValidateNamedPipePath(trimmed); err != nil {
		return nil, err
	}
	return winio.DialPipeContext(ctx, trimmed)
}

func localTransportName() string {
	return "npipe"
}

func currentUserNamedPipeSDDL() (string, error) {
	tu, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil {
		return "", err
	}
	if tu == nil || tu.User.Sid == nil {
		return "", errors.New("current windows token user SID is empty")
	}
	sid := tu.User.Sid.String()
	// D:P 阻断继承；仅授予当前登录用户、LocalSystem（SY）与 Administrators（BA）完全访问权限。
	return fmt.Sprintf("D:P(A;;GA;;;%s)(A;;GA;;;SY)(A;;GA;;;BA)", sid), nil
}
