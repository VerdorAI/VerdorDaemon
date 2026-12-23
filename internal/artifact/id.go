package artifact

import (
	"crypto/rand"
	"encoding/binary"
	"strings"
	"sync"
	"time"
)

// ==============================
// 导出 ID 生成器与哈希格式校验
// ==============================

const (
	// crockfordAlphabet 为 Crockford Base32 字符表（不含 I/L/O/U，按 ASCII 严格有序）。
	crockfordAlphabet = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"

	prefixArtifact = "art_"
	prefixThread   = "thr_"
	prefixComment  = "cmt_"
	prefixUpload   = "upl_"
)

// NewArtifactID 生成单调安全的产物唯一标识（格式：art_<26位 Crockford Base32 ULID>）。
func NewArtifactID() string {
	return prefixArtifact + defaultULIDGen.Next(time.Now())
}

// NewThreadID 生成单调安全的统一评论线程唯一标识（格式：thr_<26位 Crockford Base32 ULID>）。
func NewThreadID() string {
	return prefixThread + defaultULIDGen.Next(time.Now())
}

// NewCommentID 生成单调安全的单条评论唯一标识（格式：cmt_<26位 Crockford Base32 ULID>）。
func NewCommentID() string {
	return prefixComment + defaultULIDGen.Next(time.Now())
}

// NewUploadID 生成单调安全的分片上传会话唯一标识（格式：upl_<26位 Crockford Base32 ULID>）。
func NewUploadID() string {
	return prefixUpload + defaultULIDGen.Next(time.Now())
}

// IsValidSHA256Hex 校验字符串是否为合法的 64 位小写十六进制 SHA-256 摘要。
func IsValidSHA256Hex(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

// NormalizeSHA256Hex 规整空白与大小写并校验是否为合法 SHA-256 摘要。
func NormalizeSHA256Hex(raw string) (string, bool) {
	s := strings.ToLower(strings.TrimSpace(raw))
	if !IsValidSHA256Hex(s) {
		return "", false
	}
	return s, true
}

// ==============================
// 私有并发安全单调 ULID 实现
// ==============================

type monotonicULIDGenerator struct {
	mu       sync.Mutex
	lastMs   int64
	lastRand [10]byte
}

var defaultULIDGen = &monotonicULIDGenerator{}

// Next 在同一毫秒内递增 80-bit 随机段，确保并发调用下生成的 26 字符 ULID 严格单调递增。
func (g *monotonicULIDGenerator) Next(now time.Time) string {
	ms := now.UnixMilli()
	if ms < 0 {
		ms = 0
	}

	g.mu.Lock()
	defer g.mu.Unlock()

	if ms > g.lastMs {
		g.lastMs = ms
		fillCryptoRand(g.lastRand[:])
	} else {
		// 时钟未推进或发生微小回拨时，对 80-bit 大端无符号数加 1 以维持单调性。
		if !increment80Bit(&g.lastRand) {
			g.lastMs++
			fillCryptoRand(g.lastRand[:])
		}
		ms = g.lastMs
	}
	return encodeULID(uint64(ms), g.lastRand)
}

func fillCryptoRand(buf []byte) {
	if _, err := rand.Read(buf); err != nil {
		// 极罕见熵源故障时使用当前纳秒时间戳兜底避免 panic。
		binary.BigEndian.PutUint64(buf[:8], uint64(time.Now().UnixNano()))
	}
}

func increment80Bit(b *[10]byte) bool {
	for i := len(b) - 1; i >= 0; i-- {
		b[i]++
		if b[i] != 0 {
			return true
		}
	}
	return false
}

func encodeULID(ms uint64, rnd [10]byte) string {
	var out [26]byte

	// 前 10 位编码 48-bit 毫秒时间戳。
	out[0] = crockfordAlphabet[(ms>>45)&0x1F]
	out[1] = crockfordAlphabet[(ms>>40)&0x1F]
	out[2] = crockfordAlphabet[(ms>>35)&0x1F]
	out[3] = crockfordAlphabet[(ms>>30)&0x1F]
	out[4] = crockfordAlphabet[(ms>>25)&0x1F]
	out[5] = crockfordAlphabet[(ms>>20)&0x1F]
	out[6] = crockfordAlphabet[(ms>>15)&0x1F]
	out[7] = crockfordAlphabet[(ms>>10)&0x1F]
	out[8] = crockfordAlphabet[(ms>>5)&0x1F]
	out[9] = crockfordAlphabet[ms&0x1F]

	// 后 16 位将 80-bit 随机字节拆为高 40-bit 与低 40-bit 编码。
	hi := uint64(rnd[0])<<32 | uint64(rnd[1])<<24 | uint64(rnd[2])<<16 | uint64(rnd[3])<<8 | uint64(rnd[4])
	lo := uint64(rnd[5])<<32 | uint64(rnd[6])<<24 | uint64(rnd[7])<<16 | uint64(rnd[8])<<8 | uint64(rnd[9])

	out[10] = crockfordAlphabet[(hi>>35)&0x1F]
	out[11] = crockfordAlphabet[(hi>>30)&0x1F]
	out[12] = crockfordAlphabet[(hi>>25)&0x1F]
	out[13] = crockfordAlphabet[(hi>>20)&0x1F]
	out[14] = crockfordAlphabet[(hi>>15)&0x1F]
	out[15] = crockfordAlphabet[(hi>>10)&0x1F]
	out[16] = crockfordAlphabet[(hi>>5)&0x1F]
	out[17] = crockfordAlphabet[hi&0x1F]

	out[18] = crockfordAlphabet[(lo>>35)&0x1F]
	out[19] = crockfordAlphabet[(lo>>30)&0x1F]
	out[20] = crockfordAlphabet[(lo>>25)&0x1F]
	out[21] = crockfordAlphabet[(lo>>20)&0x1F]
	out[22] = crockfordAlphabet[(lo>>15)&0x1F]
	out[23] = crockfordAlphabet[(lo>>10)&0x1F]
	out[24] = crockfordAlphabet[(lo>>5)&0x1F]
	out[25] = crockfordAlphabet[lo&0x1F]

	return string(out[:])
}
