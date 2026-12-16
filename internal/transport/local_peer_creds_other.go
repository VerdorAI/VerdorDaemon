//go:build !darwin && !linux && !windows

package transport

import (
	"context"
	"errors"
	"net"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 非受支持平台的 Fail-Closed 本地对端凭据桩实现
// ==============================

func extractRawConnPeerIDs(_ net.Conn) (pid int32, uid, gid uint32, err error) {
	return 0, 0, 0, errors.New("local peer credential verification is unsupported on this platform")
}

func verifyOSLocalPeer(_ context.Context, pid int32, uid, gid uint32) contracts.LocalPeerInfo {
	return contracts.LocalPeerInfo{
		PID:          pid,
		UID:          uid,
		GID:          gid,
		Verified:     false,
		RejectReason: "platform unsupported for computer use local peer verification",
	}
}
