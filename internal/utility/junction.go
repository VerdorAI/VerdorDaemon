package utility

import (
	"encoding/binary"
	"fmt"
	"strings"
	"unicode/utf16"
)

// ==============================
// 导出 Windows Junction 重解析点缓冲区构造
// ==============================

// BuildMountPointReparseBuffer 按 MS-FSCC 2.1.2.1 编码本地 Junction 目标。
// 空目标或超过 16 KiB 时返回错误；UNC 分流和业务错误分类由调用方负责。
func BuildMountPointReparseBuffer(targetPath string) ([]byte, error) {
	printName := strings.ReplaceAll(StripWindowsExtendedPrefix(targetPath), "/", `\`)
	if printName == "" {
		return nil, fmt.Errorf("junction target path cannot be empty")
	}
	if IsWindowsDrivePath(printName) {
		printName = cleanWindowsDrivePath(printName)
	}
	subUTF16 := utf16.Encode([]rune(`\??\` + printName))
	printUTF16 := utf16.Encode([]rune(printName))
	subByteLen := len(subUTF16) * 2
	printByteLen := len(printUTF16) * 2
	// 偏移以 PathBuffer 为基准，长度不含各自的 UTF-16 NUL。
	printOffset := subByteLen + 2
	reparseDataLen := mountPointSubHeaderBytes + printOffset + printByteLen + 2
	totalLen := reparseHeaderBytes + reparseDataLen
	if totalLen > maxReparseDataBufferBytes {
		return nil, fmt.Errorf("junction target path exceeds Windows reparse buffer limit (%d > %d bytes)", totalLen, maxReparseDataBufferBytes)
	}

	buf := make([]byte, totalLen)
	binary.LittleEndian.PutUint32(buf[0:4], ioReparseTagMountPoint)
	binary.LittleEndian.PutUint16(buf[4:6], uint16(reparseDataLen))
	// Reserved、SubstituteNameOffset 和两个终止符保持零值。
	binary.LittleEndian.PutUint16(buf[10:12], uint16(subByteLen))
	binary.LittleEndian.PutUint16(buf[12:14], uint16(printOffset))
	binary.LittleEndian.PutUint16(buf[14:16], uint16(printByteLen))
	pathBuf := buf[reparseHeaderBytes+mountPointSubHeaderBytes:]
	for i, u := range subUTF16 {
		binary.LittleEndian.PutUint16(pathBuf[2*i:], u)
	}
	for i, u := range printUTF16 {
		binary.LittleEndian.PutUint16(pathBuf[printOffset+2*i:], u)
	}
	return buf, nil
}

// ==============================
// 私有 MS-FSCC 重解析点协议常量
// ==============================

const (
	ioReparseTagMountPoint    = 0xA0000003
	maxReparseDataBufferBytes = 16 * 1024
	reparseHeaderBytes        = 8
	mountPointSubHeaderBytes  = 8
)
