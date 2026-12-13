package utility

import (
	"crypto/rand"
	"encoding/hex"
	"os"
	"strconv"
	"time"
)

// TempHexSuffix 返回 n 个随机字节的小写十六进制临时名称后缀，读取失败时回退到 PID。
// n 必须非负；不预占路径，不用于认证令牌。
func TempHexSuffix(n int) string {
	return tempHexSuffix(n, func() int64 { return int64(os.Getpid()) })
}

// TempHexSuffixOrTime 与 TempHexSuffix 相同，但失败时使用 Unix 纳秒时间戳。
func TempHexSuffixOrTime(n int) string {
	return tempHexSuffix(n, func() int64 { return time.Now().UnixNano() })
}

func tempHexSuffix(n int, fallback func() int64) string {
	buf := make([]byte, n)
	if _, err := rand.Read(buf); err != nil {
		return strconv.FormatInt(fallback(), 10)
	}
	return hex.EncodeToString(buf)
}
