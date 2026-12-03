package skills

import (
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"os"
	"path"
	"strings"
	"unicode/utf16"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 跨平台重解析点缓冲区构造与路径辅助
// ==============================

// Win32 NTFS Directory Junction 重解析点协议常量（MS-FSCC 2.1.2.1）。
const (
	ioReparseTagMountPoint    uint32 = 0xA0000003 // IO_REPARSE_TAG_MOUNT_POINT
	maxReparseDataBufferBytes int    = 16384      // MAXIMUM_REPARSE_DATA_BUFFER_SIZE (16 KiB)
	reparseHeaderBytes        int    = 8          // ReparseTag(4) + ReparseDataLength(2) + Reserved(2)
	mountPointSubHeaderBytes  int    = 8          // SubstituteNameOffset/Length + PrintNameOffset/Length
)

// stripWindowsExtendedPrefix 剥离 Windows 扩展长路径前缀（\\?\、\\?\UNC\、\??\、\??\UNC\）。
func stripWindowsExtendedPrefix(raw string) string {
	p := strings.TrimSpace(raw)
	if len(p) < 4 {
		return p
	}
	prefix := p[:4]
	if prefix != `\\?\` && prefix != `\??\` {
		return p
	}
	rest := p[4:]
	if len(rest) >= 4 && strings.EqualFold(rest[:4], `UNC\`) {
		return `\\` + rest[4:]
	}
	return rest
}

// ensureWindowsLongPath 为 Windows 盘符路径或 UNC 路径补全 \\?\ 或 \\?\UNC\ 长路径前缀。
func ensureWindowsLongPath(raw string) string {
	stripped := stripWindowsExtendedPrefix(raw)
	if stripped == "" {
		return stripped
	}
	winPath := strings.ReplaceAll(stripped, "/", `\`)
	if strings.HasPrefix(winPath, `\\`) && !strings.HasPrefix(winPath, `\\.\`) {
		body := strings.TrimLeft(winPath[2:], `\`)
		if body == "" {
			return winPath
		}
		return `\\?\UNC\` + cleanWindowsBackslashPath(body)
	}
	if isWindowsDrivePath(winPath) {
		return `\\?\` + cleanWindowsDrivePath(winPath)
	}
	return stripped
}

// buildMountPointReparseBuffer 按 MS-FSCC 2.1.2.1 构造标准 NTFS Directory Junction
// REPARSE_DATA_BUFFER 字节切片，供 Windows DeviceIoControl(FSCTL_SET_REPARSE_POINT) 直接发送。
func buildMountPointReparseBuffer(targetPath string) ([]byte, error) {
	printName := strings.ReplaceAll(stripWindowsExtendedPrefix(targetPath), "/", `\`)
	if printName == "" {
		return nil, fmt.Errorf("%w: junction target path cannot be empty", contracts.ErrInvalidArgument)
	}
	if isWindowsDrivePath(printName) {
		printName = cleanWindowsDrivePath(printName)
	}
	substituteName := `\??\` + printName

	subUTF16 := utf16.Encode([]rune(substituteName))
	printUTF16 := utf16.Encode([]rune(printName))

	subByteLen := len(subUTF16) * 2
	printByteLen := len(printUTF16) * 2
	reparseDataLen := mountPointSubHeaderBytes + subByteLen + 2 + printByteLen + 2
	totalLen := reparseHeaderBytes + reparseDataLen
	if totalLen > maxReparseDataBufferBytes {
		return nil, fmt.Errorf("%w: junction target path exceeds Windows reparse buffer limit (%d > %d bytes)",
			contracts.ErrInvalidArgument, totalLen, maxReparseDataBufferBytes)
	}

	buf := make([]byte, totalLen)
	binary.LittleEndian.PutUint32(buf[0:4], ioReparseTagMountPoint)
	binary.LittleEndian.PutUint16(buf[4:6], uint16(reparseDataLen))
	binary.LittleEndian.PutUint16(buf[6:8], 0)

	binary.LittleEndian.PutUint16(buf[8:10], 0)
	binary.LittleEndian.PutUint16(buf[10:12], uint16(subByteLen))
	binary.LittleEndian.PutUint16(buf[12:14], uint16(subByteLen+2))
	binary.LittleEndian.PutUint16(buf[14:16], uint16(printByteLen))

	cursor := 16
	for _, u := range subUTF16 {
		binary.LittleEndian.PutUint16(buf[cursor:cursor+2], u)
		cursor += 2
	}
	cursor += 2

	for _, u := range printUTF16 {
		binary.LittleEndian.PutUint16(buf[cursor:cursor+2], u)
		cursor += 2
	}
	return buf, nil
}

func isWindowsDrivePath(p string) bool {
	if len(p) < 2 {
		return false
	}
	c := p[0]
	isAlpha := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
	if !isAlpha || p[1] != ':' {
		return false
	}
	if len(p) == 2 {
		return true
	}
	return p[2] == '\\' || p[2] == '/'
}

func cleanWindowsDrivePath(p string) string {
	replaced := strings.ReplaceAll(p, "/", `\`)
	drive := strings.ToUpper(replaced[:2])
	rest := ""
	if len(replaced) > 2 {
		rest = replaced[2:]
	}
	cleanedRest := path.Clean("/" + strings.ReplaceAll(rest, `\`, "/"))
	cleanedRest = strings.ReplaceAll(cleanedRest, "/", `\`)
	if cleanedRest == `\` {
		return drive + `\`
	}
	return drive + cleanedRest
}

func cleanWindowsBackslashPath(body string) string {
	cleaned := path.Clean("/" + strings.ReplaceAll(body, `\`, "/"))
	cleaned = strings.TrimPrefix(cleaned, "/")
	return strings.ReplaceAll(cleaned, "/", `\`)
}

func randomHexSuffix(numBytes int) string {
	buf := make([]byte, numBytes)
	if _, err := rand.Read(buf); err != nil {
		return fmt.Sprintf("%d", os.Getpid())
	}
	return hex.EncodeToString(buf)
}
