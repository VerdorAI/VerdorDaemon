package skills

import (
	"fmt"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 跨平台重解析点缓冲区构造与路径辅助
// ==============================

// buildMountPointReparseBuffer 按 MS-FSCC 2.1.2.1 构造标准 NTFS Directory Junction
// REPARSE_DATA_BUFFER 字节切片，供 Windows DeviceIoControl(FSCTL_SET_REPARSE_POINT) 直接发送。
func buildMountPointReparseBuffer(targetPath string) ([]byte, error) {
	buf, err := utility.BuildMountPointReparseBuffer(targetPath)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", contracts.ErrInvalidArgument, err)
	}
	return buf, nil
}
