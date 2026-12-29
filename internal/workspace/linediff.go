package workspace

import (
	"bytes"
	"crypto/sha1"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
)

// ==============================
// 导出纯 Go Git Blob 哈希与行级差异引擎（design/0098 §5.3）
// ==============================

const (
	// DefaultEditDiffMaxFileBytes 限定行级差异统计与内存预采样的单文件体积上限（2 MiB，design/0098 §8）。
	DefaultEditDiffMaxFileBytes int64 = 2 << 20

	// binaryProbeBytes 沿用 Git buffer_is_binary 约定，在前 8 KiB 内检测 NUL 字节。
	binaryProbeBytes = 8192

	// maxMyersEditDistance 限定纯 Go Myers 最短编辑距离预算，超出时降级为 O(N+M) 频次差以防极端大文件退化。
	maxMyersEditDistance = 4096
)

// ComputeGitBlobSHA1 按 Git 对象格式（"blob <len>\x00" + data）纯内存计算小写 40 位 hex SHA-1。
func ComputeGitBlobSHA1(data []byte) string {
	h := sha1.New()
	_, _ = io.WriteString(h, "blob ")
	_, _ = io.WriteString(h, strconv.Itoa(len(data)))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write(data)
	return hex.EncodeToString(h.Sum(nil))
}

// ComputeNormalizedLFBlobSHA1 在字节流包含 CRLF（\r\n）时先于内存归一化为 LF（\n），
// 再计算对应的 Git Blob SHA-1；不含 \r\n 时与 [ComputeGitBlobSHA1] 等价。
func ComputeNormalizedLFBlobSHA1(data []byte) string {
	if !bytes.Contains(data, []byte("\r\n")) {
		return ComputeGitBlobSHA1(data)
	}
	normalized := bytes.ReplaceAll(data, []byte("\r\n"), []byte("\n"))
	return ComputeGitBlobSHA1(normalized)
}

// HashWorktreeFileBlob 经由 [os.OpenRoot] 防越界读取工作树文件并计算原始字节 Git Blob SHA-1。
//
// 安全与边界守卫（design/0098 §5.3）：
//   - 先执行 root.Lstat：仅当目标不存在（[os.ErrNotExist]）时返回 exists=false；
//   - 遇到符号链接（120000）或目录/子模块（160000）绝不返回 exists=false，保守返回 exists=true, isBinary=true；
//   - 常规文件超出 maxBytes（<=0 时默认 2 MiB）或前 8 KiB 含 NUL 字节时标记 isBinary=true；
//   - 拒绝绝对路径、".." 越界段、".git" 元数据段与父目录软链穿越。
func HashWorktreeFileBlob(root, relPath string, maxBytes int64) (rawSHA string, content []byte, isBinary bool, exists bool, err error) {
	if maxBytes <= 0 {
		maxBytes = DefaultEditDiffMaxFileBytes
	}
	cleanRel, ok := sanitizeEditDiffRelPath(relPath)
	if !ok {
		return "", nil, false, false, fmt.Errorf("invalid relative path %q", relPath)
	}

	fsRoot, err := os.OpenRoot(root)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", nil, false, false, nil
		}
		return "", nil, false, false, fmt.Errorf("open workspace root %q: %w", root, err)
	}
	defer func() { _ = fsRoot.Close() }()

	if err := validateNoSymlinkParents(fsRoot, cleanRel); err != nil {
		return "", nil, false, false, err
	}

	info, err := fsRoot.Lstat(cleanRel)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", nil, false, false, nil
		}
		return "", nil, false, false, err
	}

	// 仓内软链与子模块目录绝不误判为删除，保守记为不透明二进制以保护追踪态。
	if info.Mode()&os.ModeSymlink != 0 || info.IsDir() || !info.Mode().IsRegular() {
		return "", nil, true, true, nil
	}
	if info.Size() > maxBytes {
		return "", nil, true, true, nil
	}

	f, err := fsRoot.Open(cleanRel)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", nil, false, false, nil
		}
		return "", nil, false, false, err
	}
	defer func() { _ = f.Close() }()

	data, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil {
		return "", nil, false, false, err
	}
	if int64(len(data)) > maxBytes {
		return "", nil, true, true, nil
	}

	rawSHA = ComputeGitBlobSHA1(data)
	if isBinaryBuffer(data) {
		return rawSHA, nil, true, true, nil
	}
	return rawSHA, data, false, true, nil
}

// ComputeLineDiffStats 使用纯 Go 标准库 Myers 最短编辑脚本算法计算两段字节流之间的行级净增删行数。
//
// 计算约定（design/0098 §5.3）：
//   - 任一侧超过 2 MiB 或含 NUL 字节时返回 isBinary=true, additions=0, deletions=0；
//   - 比对前对双侧执行 CRLF -> LF 行尾归一化，保留每行末尾 '\n' 以精确对齐 git diff --numstat；
//   - 先剥离公共前后缀以加速局部改动；对极端重写超预算场景自动安全降级为线性频次统计，防止 O(N^2) 退化。
func ComputeLineDiffStats(baseBytes, curBytes []byte) (additions, deletions uint32, isBinary bool) {
	if int64(len(baseBytes)) > DefaultEditDiffMaxFileBytes || int64(len(curBytes)) > DefaultEditDiffMaxFileBytes {
		return 0, 0, true
	}
	if isBinaryBuffer(baseBytes) || isBinaryBuffer(curBytes) {
		return 0, 0, true
	}

	a := splitNormalizedLines(baseBytes)
	b := splitNormalizedLines(curBytes)

	// 剥离公共前缀。
	prefix := 0
	for prefix < len(a) && prefix < len(b) && a[prefix].equal(b[prefix]) {
		prefix++
	}
	a = a[prefix:]
	b = b[prefix:]

	// 剥离公共后缀。
	suffix := 0
	for suffix < len(a) && suffix < len(b) && a[len(a)-1-suffix].equal(b[len(b)-1-suffix]) {
		suffix++
	}
	a = a[:len(a)-suffix]
	b = b[:len(b)-suffix]

	n := len(a)
	m := len(b)
	if n == 0 {
		return uint32(m), 0, false
	}
	if m == 0 {
		return 0, uint32(n), false
	}

	if editDist, ok := myersEditDistance(a, b, maxMyersEditDistance); ok {
		add := (editDist + (m - n)) / 2
		del := (editDist - (m - n)) / 2
		if add < 0 {
			add = 0
		}
		if del < 0 {
			del = 0
		}
		return uint32(add), uint32(del), false
	}

	// 超出 Myers 预算时按行哈希频次估算保守净增删，保障 O(N+M) 线性上界。
	return fallbackFrequencyDiffStats(a, b)
}

// ==============================
// 私有行切分、二进制探测与 Myers 算法实现
// ==============================

type hashedLine struct {
	hash uint64
	text string
}

func (l hashedLine) equal(other hashedLine) bool {
	return l.hash == other.hash && l.text == other.text
}

func isBinaryBuffer(data []byte) bool {
	if len(data) == 0 {
		return false
	}
	probe := len(data)
	if probe > binaryProbeBytes {
		probe = binaryProbeBytes
	}
	return bytes.IndexByte(data[:probe], 0) >= 0
}

func splitNormalizedLines(raw []byte) []hashedLine {
	if len(raw) == 0 {
		return nil
	}
	data := raw
	if bytes.Contains(raw, []byte("\r\n")) {
		data = bytes.ReplaceAll(raw, []byte("\r\n"), []byte("\n"))
	}
	est := bytes.Count(data, []byte{'\n'}) + 1
	out := make([]hashedLine, 0, est)
	start := 0
	for i := 0; i < len(data); i++ {
		if data[i] == '\n' {
			seg := string(data[start : i+1])
			out = append(out, hashedLine{hash: hashLineFNV64a(seg), text: seg})
			start = i + 1
		}
	}
	if start < len(data) {
		seg := string(data[start:])
		out = append(out, hashedLine{hash: hashLineFNV64a(seg), text: seg})
	}
	return out
}

func hashLineFNV64a(s string) uint64 {
	h := fnv.New64a()
	_, _ = io.WriteString(h, s)
	return h.Sum64()
}

// myersEditDistance 计算两段行切片的最短编辑距离 D = additions + deletions。
// 当最小编辑距离超出 maxD 预算时返回 (0, false) 交由线性降级器处理。
func myersEditDistance(a, b []hashedLine, maxD int) (int, bool) {
	n := len(a)
	m := len(b)
	limit := n + m
	if maxD > 0 && limit > maxD {
		limit = maxD
	}
	offset := limit
	v := make([]int, 2*limit+1)

	for d := 0; d <= limit; d++ {
		for k := -d; k <= d; k += 2 {
			var x int
			if k == -d || (k != d && v[offset+k-1] < v[offset+k+1]) {
				x = v[offset+k+1]
			} else {
				x = v[offset+k-1] + 1
			}
			y := x - k
			for x < n && y < m && a[x].equal(b[y]) {
				x++
				y++
			}
			v[offset+k] = x
			if x >= n && y >= m {
				return d, true
			}
		}
	}
	return 0, false
}

func fallbackFrequencyDiffStats(a, b []hashedLine) (additions, deletions uint32, isBinary bool) {
	freq := make(map[string]int, len(a))
	for _, line := range a {
		freq[line.text]++
	}
	common := 0
	for _, line := range b {
		if c := freq[line.text]; c > 0 {
			freq[line.text] = c - 1
			common++
		}
	}
	add := len(b) - common
	del := len(a) - common
	if add < 0 {
		add = 0
	}
	if del < 0 {
		del = 0
	}
	return uint32(add), uint32(del), false
}

func sanitizeEditDiffRelPath(raw string) (string, bool) {
	s := strings.TrimSpace(raw)
	if s == "" || strings.ContainsAny(s, "\x00\r\n") {
		return "", false
	}
	s = strings.ReplaceAll(s, "\\", "/")
	if strings.HasPrefix(s, "/") {
		return "", false
	}
	cleaned := path.Clean(s)
	cleaned = strings.TrimPrefix(cleaned, "./")
	if cleaned == "" || cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") || strings.HasPrefix(cleaned, "/") {
		return "", false
	}
	if hasGitMetadataSegment(cleaned) {
		return "", false
	}
	if filepath.IsAbs(cleaned) {
		return "", false
	}
	return cleaned, true
}
