package utility

import (
	"crypto/sha256"
	"encoding/hex"
)

// SHA256Hex 返回原始字节的完整小写十六进制 SHA-256 摘要，不添加前缀或分隔符。
func SHA256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}
