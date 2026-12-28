package bgtrack

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// ==============================
// 导出常量、错误值与安全增量采集器
// ==============================

// DefaultSafeTailMaxBytes 定义 [SafeFileTailer.ReadDelta] 在调用方未指定正数上限时的单次读取上限（512 KiB）。
const DefaultSafeTailMaxBytes int64 = 512 << 10

// ErrUnsafeLogPath 表示目标外部日志路径违反白名单根约束、含非法字符、触发路径穿越或指向非常规文件。
var ErrUnsafeLogPath = errors.New("bgtrack: unsafe external log path")

// SafeFileTailer 基于 Go 1.26 [os.OpenRoot] 提供受白名单目录约束的外部日志安全增量读取能力（design/0081）。
//
// 构造时自动并入系统临时目录（[os.TempDir]）及存在的 `/tmp`，并对全部授权根目录执行
// [filepath.EvalSymlinks] 规范化与去重，原生兼容 macOS `/tmp -> /private/tmp`、
// `/var -> /private/var` 软链映射；读取时仅对祖先根前缀执行受控映射，随后在 `os.OpenRoot`
// 内核级 `openat` 边界内逐段校验禁止符号链接与非常规文件（FIFO、目录、设备文件、Unix 套接字）。
type SafeFileTailer struct {
	roots   []allowedRootEntry // 规范化后的授权根目录集合（按前缀长度降序，优先匹配最深根）
	aliases []rootAliasEntry   // 原始未解链前缀到规范化根目录的映射表（按前缀长度降序）
}

// NewSafeFileTailer 创建仅允许访问 allowedRoots 及其子目录内常规文件的 [SafeFileTailer]。
// 方法会自动追加 [os.TempDir] 与存在时的 `/tmp`，并忽略空白、相对路径或包含 NUL 字节的非法根配置。
func NewSafeFileTailer(allowedRoots []string) *SafeFileTailer {
	candidates := make([]string, 0, len(allowedRoots)+2)
	candidates = append(candidates, allowedRoots...)
	if tmpDir := strings.TrimSpace(os.TempDir()); tmpDir != "" {
		candidates = append(candidates, tmpDir)
	}
	if _, err := os.Stat("/tmp"); err == nil {
		candidates = append(candidates, "/tmp")
	}

	seenCanonical := make(map[string]struct{}, len(candidates))
	seenAlias := make(map[string]struct{}, len(candidates)*2)
	roots := make([]allowedRootEntry, 0, len(candidates))
	aliases := make([]rootAliasEntry, 0, len(candidates)*2)

	for _, raw := range candidates {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" || strings.ContainsRune(trimmed, '\x00') || !filepath.IsAbs(trimmed) {
			continue
		}
		cleanRaw := filepath.Clean(trimmed)
		canonical := resolveCanonicalDir(cleanRaw)
		if canonical == "" || !filepath.IsAbs(canonical) {
			continue
		}
		if _, ok := seenCanonical[canonical]; !ok {
			seenCanonical[canonical] = struct{}{}
			roots = append(roots, allowedRootEntry{canonical: canonical})
		}
		if _, ok := seenAlias[canonical]; !ok {
			seenAlias[canonical] = struct{}{}
			aliases = append(aliases, rootAliasEntry{prefix: canonical, canonical: canonical})
		}
		if cleanRaw != canonical {
			if _, ok := seenAlias[cleanRaw]; !ok {
				seenAlias[cleanRaw] = struct{}{}
				aliases = append(aliases, rootAliasEntry{prefix: cleanRaw, canonical: canonical})
			}
		}
	}

	sort.Slice(roots, func(i, j int) bool {
		if len(roots[i].canonical) != len(roots[j].canonical) {
			return len(roots[i].canonical) > len(roots[j].canonical)
		}
		return roots[i].canonical < roots[j].canonical
	})
	sort.Slice(aliases, func(i, j int) bool {
		if len(aliases[i].prefix) != len(aliases[j].prefix) {
			return len(aliases[i].prefix) > len(aliases[j].prefix)
		}
		return aliases[i].prefix < aliases[j].prefix
	})

	return &SafeFileTailer{
		roots:   roots,
		aliases: aliases,
	}
}

// AllowedRoots 返回规范化去重后的授权根目录列表副本。
func (t *SafeFileTailer) AllowedRoots() []string {
	if t == nil || len(t.roots) == 0 {
		return nil
	}
	out := make([]string, len(t.roots))
	for i, r := range t.roots {
		out[i] = r.canonical
	}
	return out
}

// StatSize 在白名单根与 `os.OpenRoot` 安全边界内以 O(1) `Lstat` 查询目标常规文件的当前字节大小，
// 不执行文件打开或内容读取，供热观察（IDLE_WARM_WATCH）阶段低开销探测日志增长。
func (t *SafeFileTailer) StatSize(targetPath string) (size int64, exists bool, err error) {
	if t == nil {
		return 0, false, fmt.Errorf("%w: nil tailer", ErrUnsafeLogPath)
	}
	canonicalRoot, rel, err := t.resolveRootAndRel(targetPath)
	if err != nil {
		return 0, false, err
	}
	root, err := os.OpenRoot(canonicalRoot)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, false, nil
		}
		return 0, false, fmt.Errorf("open allowed root: %w", err)
	}
	defer func() { _ = root.Close() }()

	if ok, err := verifySafeRelSegments(root, rel); err != nil {
		return 0, false, err
	} else if !ok {
		return 0, false, nil
	}

	info, err := root.Lstat(rel)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, false, nil
		}
		return 0, false, fmt.Errorf("%w: lstat target: %v", ErrUnsafeLogPath, err)
	}
	if !info.Mode().IsRegular() {
		return 0, false, fmt.Errorf("%w: target is not a regular file (mode=%s)", ErrUnsafeLogPath, info.Mode().String())
	}
	return info.Size(), true, nil
}

// ReadDelta 从白名单根内的常规文件 targetPath 自偏移 fromOffset 起读取至多 maxBytes 字节增量数据。
//
// 安全与边界语义：
//
//   - 空路径、含 NUL 字节、相对路径、包含 `..` 路径段或落在白名单根外的路径一律返回包装了 [ErrUnsafeLogPath] 的错误；
//   - 经 [os.OpenRoot] 打开规范化根目录后，逐段 `Lstat` 拒绝中间目录软链与目标非常规文件（软链、目录、FIFO、设备、Socket）；
//   - 若目标文件尚不存在或已被外部引擎提前删除（[os.ErrNotExist]），平滑返回 `(nil, fromOffset, false, nil)`；
//   - 若文件体积小于 fromOffset（文件被截断重建），自动重置偏移为 0 重新读取；
//   - 当 maxBytes <= 0 时自动采用 [DefaultSafeTailMaxBytes]（512 KiB）。
func (t *SafeFileTailer) ReadDelta(targetPath string, fromOffset int64, maxBytes int64) (data []byte, nextOffset int64, exists bool, err error) {
	if fromOffset < 0 {
		fromOffset = 0
	}
	if maxBytes <= 0 {
		maxBytes = DefaultSafeTailMaxBytes
	}
	if t == nil {
		return nil, fromOffset, false, fmt.Errorf("%w: nil tailer", ErrUnsafeLogPath)
	}

	canonicalRoot, rel, err := t.resolveRootAndRel(targetPath)
	if err != nil {
		return nil, fromOffset, false, err
	}

	root, err := os.OpenRoot(canonicalRoot)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, fromOffset, false, nil
		}
		return nil, fromOffset, false, fmt.Errorf("open allowed root: %w", err)
	}
	defer func() { _ = root.Close() }()

	// 逐段 Lstat 校验中间目录，拒绝根内目录软链（即使指向根内亦一并禁止以保持最小攻击面）。
	if exists, err := verifySafeRelSegments(root, rel); err != nil {
		return nil, fromOffset, false, err
	} else if !exists {
		return nil, fromOffset, false, nil
	}

	// 最终目标文件 Lstat 强校验常规文件，先于 Open 阻断 FIFO/设备/Socket 阻塞打开与软链逃逸。
	info, err := root.Lstat(rel)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, fromOffset, false, nil
		}
		return nil, fromOffset, false, fmt.Errorf("%w: lstat target: %v", ErrUnsafeLogPath, err)
	}
	if !info.Mode().IsRegular() {
		return nil, fromOffset, false, fmt.Errorf("%w: target is not a regular file (mode=%s)", ErrUnsafeLogPath, info.Mode().String())
	}

	f, err := root.Open(rel)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, fromOffset, false, nil
		}
		return nil, fromOffset, false, fmt.Errorf("%w: open target: %v", ErrUnsafeLogPath, err)
	}
	defer func() { _ = f.Close() }()

	// 对已打开文件描述符二次 Stat 确认 IsRegular，封堵 Lstat 与 Open 之间的 TOCTOU 替换窗口。
	fdInfo, err := f.Stat()
	if err != nil {
		return nil, fromOffset, false, fmt.Errorf("stat opened log file: %w", err)
	}
	if !fdInfo.Mode().IsRegular() {
		return nil, fromOffset, false, fmt.Errorf("%w: opened fd is not a regular file (mode=%s)", ErrUnsafeLogPath, fdInfo.Mode().String())
	}

	size := fdInfo.Size()
	readFrom := fromOffset
	if size < readFrom {
		readFrom = 0
	}
	if size == readFrom {
		return nil, readFrom, true, nil
	}
	if readFrom > 0 {
		if _, err := f.Seek(readFrom, io.SeekStart); err != nil {
			return nil, readFrom, true, fmt.Errorf("seek log file: %w", err)
		}
	}

	chunk, err := io.ReadAll(io.LimitReader(f, maxBytes))
	if err != nil {
		return nil, readFrom, true, fmt.Errorf("read log file delta: %w", err)
	}
	return chunk, readFrom + int64(len(chunk)), true, nil
}

// ==============================
// 私有根目录规范化与路径边界校验
// ==============================

type allowedRootEntry struct {
	canonical string // 经 EvalSymlinks 规范化后的授权根目录路径
}

type rootAliasEntry struct {
	prefix    string // 原始或规范化根前缀路径
	canonical string // 对应的规范化授权根目录路径
}

func resolveCanonicalDir(cleanAbs string) string {
	if resolved, err := filepath.EvalSymlinks(cleanAbs); err == nil {
		return filepath.Clean(resolved)
	}
	// 当授权根目录尚未落盘时，向上定位最深已存在祖先执行 EvalSymlinks 再拼回未创建尾段，
	// 保证 macOS /var/.../future-dir 等路径仍可正确映射至 /private/var/.../future-dir。
	var tail []string
	curr := cleanAbs
	for {
		parent := filepath.Dir(curr)
		if parent == curr {
			return cleanAbs
		}
		tail = append(tail, filepath.Base(curr))
		curr = parent
		if resolved, err := filepath.EvalSymlinks(curr); err == nil {
			parts := make([]string, 0, len(tail)+1)
			parts = append(parts, resolved)
			for i := len(tail) - 1; i >= 0; i-- {
				parts = append(parts, tail[i])
			}
			return filepath.Clean(filepath.Join(parts...))
		}
	}
}

func (t *SafeFileTailer) resolveRootAndRel(targetPath string) (string, string, error) {
	if strings.TrimSpace(targetPath) == "" {
		return "", "", fmt.Errorf("%w: empty path", ErrUnsafeLogPath)
	}
	if strings.ContainsRune(targetPath, '\x00') {
		return "", "", fmt.Errorf("%w: path contains NUL byte", ErrUnsafeLogPath)
	}
	if !filepath.IsAbs(targetPath) {
		return "", "", fmt.Errorf("%w: path must be absolute", ErrUnsafeLogPath)
	}
	if containsDotDotSegment(targetPath) {
		return "", "", fmt.Errorf("%w: path traversal segment rejected", ErrUnsafeLogPath)
	}

	cleanTarget := filepath.Clean(targetPath)

	// 第一步：优先在已规范化根及已登记原始别名（如 /tmp -> /private/tmp）中按最长前缀直接匹配。
	for _, entry := range t.aliases {
		if rel, ok := strictRelWithin(entry.prefix, cleanTarget); ok {
			return entry.canonical, rel, nil
		}
	}

	// 第二步：兼容配置方直接传入已规范化根（如 /private/tmp/sub）但外部引擎上报软链祖先路径
	// （如 /tmp/sub/file.log 或 /var/folders/.../file.log）的场景；仅对目标文件的祖先目录执行
	// EvalSymlinks 对齐授权根，绝不对目标文件本身及其子相对路径执行 EvalSymlinks。
	if canonicalRoot, rel, ok := t.matchByAncestorRoot(cleanTarget); ok {
		return canonicalRoot, rel, nil
	}

	return "", "", fmt.Errorf("%w: path outside allowed roots", ErrUnsafeLogPath)
}

func (t *SafeFileTailer) matchByAncestorRoot(cleanTarget string) (string, string, bool) {
	if len(t.roots) == 0 {
		return "", "", false
	}
	rootSet := make(map[string]struct{}, len(t.roots))
	for _, r := range t.roots {
		rootSet[r.canonical] = struct{}{}
	}

	// 收集目标文件的全部祖先目录并按从浅到深（自顶向下）遍历，
	// 优先把顶层系统软链（如 macOS 的 /tmp -> /private/tmp、/var -> /private/var）规范化后
	// 再对齐最深授权根目录，严禁越过授权根边界继续解析根内符号链接。
	var ancestors []string
	for anc := filepath.Dir(cleanTarget); ; {
		ancestors = append(ancestors, anc)
		parent := filepath.Dir(anc)
		if parent == anc {
			break
		}
		anc = parent
	}

	for i := len(ancestors) - 1; i >= 0; i-- {
		anc := ancestors[i]
		resolvedAnc, err := filepath.EvalSymlinks(anc)
		if err != nil {
			continue
		}
		cleanResolved := filepath.Clean(resolvedAnc)
		if _, ok := rootSet[cleanResolved]; ok {
			if rel, relOK := strictRelWithin(anc, cleanTarget); relOK {
				return cleanResolved, rel, true
			}
		}
		if cleanResolved != anc {
			if tail, relOK := strictRelWithin(anc, cleanTarget); relOK {
				rewritten := filepath.Clean(filepath.Join(cleanResolved, tail))
				for _, r := range t.roots {
					if rel, within := strictRelWithin(r.canonical, rewritten); within {
						return r.canonical, rel, true
					}
				}
			}
		}
	}
	return "", "", false
}

func containsDotDotSegment(p string) bool {
	normalized := strings.ReplaceAll(p, "\\", "/")
	for _, seg := range strings.Split(normalized, "/") {
		if seg == ".." {
			return true
		}
	}
	return false
}

func strictRelWithin(root, target string) (string, bool) {
	rel, err := filepath.Rel(root, target)
	if err != nil {
		return "", false
	}
	if rel == "" || rel == "." || rel == ".." || filepath.IsAbs(rel) {
		return "", false
	}
	if strings.HasPrefix(rel, ".."+string(filepath.Separator)) || containsDotDotSegment(rel) {
		return "", false
	}
	return rel, true
}

func verifySafeRelSegments(root *os.Root, rel string) (bool, error) {
	dir := filepath.Dir(rel)
	if dir == "." || dir == "" {
		return true, nil
	}
	parts := strings.Split(filepath.ToSlash(dir), "/")
	curr := ""
	for _, part := range parts {
		if part == "" || part == "." {
			continue
		}
		if curr == "" {
			curr = part
		} else {
			curr = filepath.Join(curr, part)
		}
		info, err := root.Lstat(curr)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return false, nil
			}
			return false, fmt.Errorf("%w: lstat parent segment %q: %v", ErrUnsafeLogPath, curr, err)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return false, fmt.Errorf("%w: symlink parent directory rejected (%q)", ErrUnsafeLogPath, curr)
		}
		if !info.IsDir() {
			return false, fmt.Errorf("%w: non-directory parent segment (%q)", ErrUnsafeLogPath, curr)
		}
	}
	return true, nil
}
