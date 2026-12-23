package artifact

import (
	"fmt"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出路径安全与体量红线校验（design/0071 §2.3）
// ==============================

// FileManifestEntry 描述参与版本清单红线校验的单个文件元信息。
type FileManifestEntry struct {
	Path      string
	SizeBytes uint64
}

// ValidateRelativePath 严格校验产物内文件相对路径的安全红线：
//   - 非空且为合法 UTF-8，字符数 <= 512；
//   - 禁止 '/' 开头或结尾；
//   - 禁止非法字符 '\' ':' '*' '?' '"' '<' '>' '|' 及全部控制字符；
//   - 禁止空段、'.'、'..'、尾随 '.' 或尾随空格 ' '；
//   - 禁止保留前缀 "_verdor"（大小写无关）。
func ValidateRelativePath(raw string) (string, error) {
	if raw == "" {
		return "", invalidPathError(raw, "path cannot be empty")
	}
	if !utf8.ValidString(raw) {
		return "", invalidPathError(raw, "path must be valid UTF-8")
	}
	if utf8.RuneCountInString(raw) > contracts.ArtifactMaxPathChars {
		return "", invalidPathError(raw, fmt.Sprintf("path exceeds %d characters", contracts.ArtifactMaxPathChars))
	}
	if strings.HasPrefix(raw, "/") || strings.HasSuffix(raw, "/") {
		return "", invalidPathError(raw, "path must not start or end with '/'")
	}

	for _, r := range raw {
		if r < 0x20 || r == 0x7F || unicode.IsControl(r) {
			return "", invalidPathError(raw, "path contains control characters")
		}
		switch r {
		case '\\', ':', '*', '?', '"', '<', '>', '|':
			return "", invalidPathError(raw, "path contains forbidden characters")
		}
	}

	segments := strings.Split(raw, "/")
	for _, seg := range segments {
		if seg == "" {
			return "", invalidPathError(raw, "path contains empty segment")
		}
		if seg == "." || seg == ".." {
			return "", invalidPathError(raw, "path traversal segment '.' or '..' is forbidden")
		}
		if strings.HasSuffix(seg, ".") || strings.HasSuffix(seg, " ") {
			return "", invalidPathError(raw, "path segment must not end with a dot or space")
		}
		if strings.HasPrefix(strings.ToLower(seg), contracts.ArtifactReservedPrefix) {
			return "", invalidPathError(raw, "reserved prefix '_verdor' is forbidden")
		}
	}
	return raw, nil
}

// NormalizePathConflictKey 将合法相对路径执行纯标准库 NFC 折叠与小写归一，
// 用于在跨平台（macOS NFD/APFS、Windows 大小写不敏感、Linux 区分大小写）场景下拦截重名冲突。
func NormalizePathConflictKey(relPath string) string {
	return strings.ToLower(foldCommonNFC(relPath))
}

// ValidateVersionManifest 校验单版本全部文件的路径合法性、NFC 小写重名冲突、父子路径冲突与体量红线：
//   - 至少 1 个文件且文件数 <= 256；
//   - 单文件 <= 20 MiB；
//   - 版本总计 <= 64 MiB。
func ValidateVersionManifest(files []FileManifestEntry) error {
	if len(files) == 0 {
		return invalidPathError("", "artifact version must contain at least one file")
	}
	if len(files) > contracts.ArtifactVersionMaxFiles {
		return sizeLimitError(
			fmt.Sprintf("file count %d exceeds limit %d", len(files), contracts.ArtifactVersionMaxFiles),
			contracts.ArtifactVersionMaxFiles,
			len(files),
		)
	}

	seenPaths := make(map[string]string, len(files))
	dirPrefixes := make(map[string]struct{}, len(files))
	fileKeys := make([]string, 0, len(files))

	var totalBytes uint64
	for _, f := range files {
		if _, err := ValidateRelativePath(f.Path); err != nil {
			return err
		}
		if f.SizeBytes > contracts.ArtifactDiskFileMaxBytes {
			return sizeLimitError(
				fmt.Sprintf("file %q size %d exceeds %d bytes", f.Path, f.SizeBytes, contracts.ArtifactDiskFileMaxBytes),
				contracts.ArtifactDiskFileMaxBytes,
				int(f.SizeBytes),
			)
		}
		totalBytes += f.SizeBytes
		if totalBytes > contracts.ArtifactVersionMaxTotalBytes {
			return sizeLimitError(
				fmt.Sprintf("version total size %d exceeds %d bytes", totalBytes, contracts.ArtifactVersionMaxTotalBytes),
				contracts.ArtifactVersionMaxTotalBytes,
				int(totalBytes),
			)
		}

		normKey := NormalizePathConflictKey(f.Path)
		if prev, exists := seenPaths[normKey]; exists {
			return invalidPathError(f.Path, fmt.Sprintf("path %q conflicts with %q after NFC case-folding", f.Path, prev))
		}
		seenPaths[normKey] = f.Path
		fileKeys = append(fileKeys, normKey)

		// 收集所有父目录归一化前缀，检测文件与目录同名冲突（如 "docs" 与 "docs/a.md"）。
		parts := strings.Split(normKey, "/")
		for i := 1; i < len(parts); i++ {
			dirPrefixes[strings.Join(parts[:i], "/")] = struct{}{}
		}
	}

	for _, fk := range fileKeys {
		if _, isDir := dirPrefixes[fk]; isDir {
			return invalidPathError(seenPaths[fk], fmt.Sprintf("path %q conflicts with directory prefix", seenPaths[fk]))
		}
	}
	return nil
}

// ==============================
// 私有错误构造与纯标准库 NFC 折叠辅助
// ==============================

func invalidPathError(relPath, detail string) error {
	meta := map[string]string{}
	if strings.TrimSpace(relPath) != "" {
		meta["relative_path"] = relPath
	}
	return contracts.NewCodedError(
		contracts.ErrInvalidArgument,
		contracts.ReasonArtifactInvalidPath,
		detail,
		meta,
	)
}

func sizeLimitError(detail string, limit, actual int) error {
	return contracts.NewCodedError(
		contracts.ErrInvalidArgument,
		contracts.ReasonArtifactSizeLimitExceeded,
		detail,
		map[string]string{
			"limit":  strconv.Itoa(limit),
			"actual": strconv.Itoa(actual),
		},
	)
}

// nfcPair 表示（基础字符, 组合附加符）到 Unicode 预组 NFC 字符的映射键。
type nfcPair struct {
	base rune
	comb rune
}

// commonLatinNFCMap 覆盖跨平台文件名中最常见的拉丁字母与组合音标 NFC 预组映射，
// 零第三方依赖即可拦截 macOS NFD（如 "cafe\u0301.md"）与 NFC（"caf\u00e9.md"）重名冲突。
var commonLatinNFCMap = map[nfcPair]rune{
	// Grave U+0300
	{'A', 0x0300}: 0x00C0, {'a', 0x0300}: 0x00E0,
	{'E', 0x0300}: 0x00C8, {'e', 0x0300}: 0x00E8,
	{'I', 0x0300}: 0x00CC, {'i', 0x0300}: 0x00EC,
	{'O', 0x0300}: 0x00D2, {'o', 0x0300}: 0x00F2,
	{'U', 0x0300}: 0x00D9, {'u', 0x0300}: 0x00F9,
	// Acute U+0301
	{'A', 0x0301}: 0x00C1, {'a', 0x0301}: 0x00E1,
	{'C', 0x0301}: 0x0106, {'c', 0x0301}: 0x0107,
	{'E', 0x0301}: 0x00C9, {'e', 0x0301}: 0x00E9,
	{'I', 0x0301}: 0x00CD, {'i', 0x0301}: 0x00ED,
	{'N', 0x0301}: 0x0143, {'n', 0x0301}: 0x0144,
	{'O', 0x0301}: 0x00D3, {'o', 0x0301}: 0x00F3,
	{'S', 0x0301}: 0x015A, {'s', 0x0301}: 0x015B,
	{'U', 0x0301}: 0x00DA, {'u', 0x0301}: 0x00FA,
	{'Y', 0x0301}: 0x00DD, {'y', 0x0301}: 0x00FD,
	{'Z', 0x0301}: 0x0179, {'z', 0x0301}: 0x017A,
	// Circumflex U+0302
	{'A', 0x0302}: 0x00C2, {'a', 0x0302}: 0x00E2,
	{'E', 0x0302}: 0x00CA, {'e', 0x0302}: 0x00EA,
	{'I', 0x0302}: 0x00CE, {'i', 0x0302}: 0x00EE,
	{'O', 0x0302}: 0x00D4, {'o', 0x0302}: 0x00F4,
	{'U', 0x0302}: 0x00DB, {'u', 0x0302}: 0x00FB,
	// Tilde U+0303
	{'A', 0x0303}: 0x00C3, {'a', 0x0303}: 0x00E3,
	{'N', 0x0303}: 0x00D1, {'n', 0x0303}: 0x00F1,
	{'O', 0x0303}: 0x00D5, {'o', 0x0303}: 0x00F5,
	// Diaeresis U+0308
	{'A', 0x0308}: 0x00C4, {'a', 0x0308}: 0x00E4,
	{'E', 0x0308}: 0x00CB, {'e', 0x0308}: 0x00EB,
	{'I', 0x0308}: 0x00CF, {'i', 0x0308}: 0x00EF,
	{'O', 0x0308}: 0x00D6, {'o', 0x0308}: 0x00F6,
	{'U', 0x0308}: 0x00DC, {'u', 0x0308}: 0x00FC,
	{'Y', 0x0308}: 0x0178, {'y', 0x0308}: 0x00FF,
	// Ring above U+030A
	{'A', 0x030A}: 0x00C5, {'a', 0x030A}: 0x00E5,
	{'U', 0x030A}: 0x016E, {'u', 0x030A}: 0x016F,
	// Caron U+030C
	{'C', 0x030C}: 0x010C, {'c', 0x030C}: 0x010D,
	{'S', 0x030C}: 0x0160, {'s', 0x030C}: 0x0161,
	{'Z', 0x030C}: 0x017D, {'z', 0x030C}: 0x017E,
	// Cedilla U+0327
	{'C', 0x0327}: 0x00C7, {'c', 0x0327}: 0x00E7,
	{'S', 0x0327}: 0x015E, {'s', 0x0327}: 0x015F,
	// Kana Dakuten / Handakuten（日语 NFD 文件名在 macOS 同样高频出现）
	{0x304B, 0x3099}: 0x304C, {0x304D, 0x3099}: 0x304E, {0x304F, 0x3099}: 0x3050, {0x3051, 0x3099}: 0x3052, {0x3053, 0x3099}: 0x3054,
	{0x3055, 0x3099}: 0x3056, {0x3057, 0x3099}: 0x3058, {0x3059, 0x3099}: 0x305A, {0x305B, 0x3099}: 0x305C, {0x305D, 0x3099}: 0x305E,
	{0x305F, 0x3099}: 0x3060, {0x3061, 0x3099}: 0x3062, {0x3064, 0x3099}: 0x3065, {0x3066, 0x3099}: 0x3067, {0x3068, 0x3099}: 0x3069,
	{0x306F, 0x3099}: 0x3070, {0x3072, 0x3099}: 0x3073, {0x3075, 0x3099}: 0x3076, {0x3078, 0x3099}: 0x3079, {0x307B, 0x3099}: 0x307C,
	{0x306F, 0x309A}: 0x3071, {0x3072, 0x309A}: 0x3074, {0x3075, 0x309A}: 0x3077, {0x3078, 0x309A}: 0x307A, {0x307B, 0x309A}: 0x307D,
	{0x30AB, 0x3099}: 0x30AC, {0x30AD, 0x3099}: 0x30AE, {0x30AF, 0x3099}: 0x30B0, {0x30B1, 0x3099}: 0x30B2, {0x30B3, 0x3099}: 0x30B4,
	{0x30B5, 0x3099}: 0x30B6, {0x30B7, 0x3099}: 0x30B8, {0x30B9, 0x3099}: 0x30BA, {0x30BB, 0x3099}: 0x30BC, {0x30BD, 0x3099}: 0x30BE,
	{0x30BF, 0x3099}: 0x30C0, {0x30C1, 0x3099}: 0x30C2, {0x30C4, 0x3099}: 0x30C5, {0x30C6, 0x3099}: 0x30C7, {0x30C8, 0x3099}: 0x30C9,
	{0x30CF, 0x3099}: 0x30D0, {0x30D2, 0x3099}: 0x30D3, {0x30D5, 0x3099}: 0x30D6, {0x30D8, 0x3099}: 0x30D9, {0x30DB, 0x3099}: 0x30DC,
	{0x30CF, 0x309A}: 0x30D1, {0x30D2, 0x309A}: 0x30D4, {0x30D5, 0x309A}: 0x30D7, {0x30D8, 0x309A}: 0x30DA, {0x30DB, 0x309A}: 0x30DD,
}

// foldCommonNFC 对字符串执行轻量纯标准库 NFC 预组合（覆盖拉丁音标、假名浊音及全部韩文 Hangul Jamo）。
func foldCommonNFC(s string) string {
	runes := []rune(s)
	if len(runes) < 2 {
		return s
	}
	const (
		hangulSBase  = 0xAC00
		hangulLBase  = 0x1100
		hangulVBase  = 0x1161
		hangulTBase  = 0x11A7
		hangulLCount = 19
		hangulVCount = 21
		hangulTCount = 28
		hangulNCount = hangulVCount * hangulTCount
	)

	out := make([]rune, 0, len(runes))
	for i := 0; i < len(runes); i++ {
		r := runes[i]
		if len(out) > 0 {
			prev := out[len(out)-1]
			// 1. 拉丁/假名常见组合音标折叠。
			if composed, ok := commonLatinNFCMap[nfcPair{base: prev, comb: r}]; ok {
				out[len(out)-1] = composed
				continue
			}
			// 2. Hangul Jamo L + V -> LV 音节组合。
			if prev >= hangulLBase && prev < hangulLBase+hangulLCount &&
				r >= hangulVBase && r < hangulVBase+hangulVCount {
				lIdx := prev - hangulLBase
				vIdx := r - hangulVBase
				out[len(out)-1] = hangulSBase + (lIdx*hangulVCount+vIdx)*hangulTCount
				continue
			}
			// 3. Hangul LV + T -> LVT 音节组合。
			if prev >= hangulSBase && prev < hangulSBase+hangulLCount*hangulNCount &&
				(prev-hangulSBase)%hangulTCount == 0 &&
				r > hangulTBase && r < hangulTBase+hangulTCount {
				out[len(out)-1] = prev + (r - hangulTBase)
				continue
			}
		}
		out = append(out, r)
	}
	return string(out)
}
