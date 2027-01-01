package workspace

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/netip"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 导出远端临时克隆与三合一脏检入口（design/0105）
// ==============================

// ValidateRemoteGitURL 校验并规范化远端 Git 仓库地址（design/0105 §2.1）。
//
// 仅放行以下六类合法远端协议：
//   - https://<host>[:port]/<path>（严禁携带 userinfo 凭据，InsecureTransport=false）；
//   - http://<host>[:port]/<path>（允许合法明文远端，严禁 userinfo，强制 InsecureTransport=true）；
//   - git://<host>[:port]/<path>（原生 Git 守护进程明文协议，严禁 userinfo，强制 InsecureTransport=true）；
//   - ssh://[user@]<host>[:port]/<path>（允许用户名但严禁密码段，InsecureTransport=false）；
//   - git+ssh:// 与 ssh+git://[user@]<host>[:port]/<path>（Git 原生 SSH 别名，允许用户名但严禁密码段，InsecureTransport=false）；
//   - SCP 风格 [user@]<host>:<owner>/<repo>(.git)（严禁与 Windows 盘符混淆及 user:pass@，InsecureTransport=false）。
//
// 对空串、控制字符、空白字符、选项注入（`-` 开头）、file://、ext::、fd::、本地路径及明文凭据，
// 统一返回带 [contracts.ReasonProjectTempCloneInvalidURL] 原因码的 [contracts.ErrInvalidArgument]。
func ValidateRemoteGitURL(rawURL string) (*contracts.ValidatedRemoteGitURL, error) {
	if rawURL == "" {
		return nil, newInvalidTempCloneURLError("remote git URL is required")
	}
	for _, r := range rawURL {
		if r == 0 || unicode.IsControl(r) {
			return nil, newInvalidTempCloneURLError("remote git URL contains control characters")
		}
	}
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return nil, newInvalidTempCloneURLError("remote git URL is required")
	}
	if strings.HasPrefix(trimmed, "-") {
		return nil, newInvalidTempCloneURLError("remote git URL must not start with '-'")
	}
	for _, r := range trimmed {
		if unicode.IsSpace(r) {
			return nil, newInvalidTempCloneURLError("remote git URL must not contain whitespace")
		}
	}

	lower := strings.ToLower(trimmed)
	isExplicitRemoteScheme := strings.HasPrefix(lower, "https://") ||
		strings.HasPrefix(lower, "http://") ||
		strings.HasPrefix(lower, "git://") ||
		strings.HasPrefix(lower, "ssh://") ||
		strings.HasPrefix(lower, "git+ssh://") ||
		strings.HasPrefix(lower, "ssh+git://")
	if strings.HasPrefix(lower, "file://") ||
		strings.HasPrefix(lower, "ext::") ||
		strings.HasPrefix(lower, "fd::") ||
		(!isExplicitRemoteScheme && strings.Contains(trimmed, "::")) {
		return nil, newInvalidTempCloneURLError("unsupported or unsafe remote git protocol")
	}
	if strings.HasPrefix(trimmed, "/") ||
		strings.HasPrefix(trimmed, `\`) ||
		strings.HasPrefix(trimmed, "~") ||
		strings.HasPrefix(trimmed, "./") ||
		strings.HasPrefix(trimmed, "../") ||
		strings.HasPrefix(trimmed, `.\`) ||
		strings.HasPrefix(trimmed, `..\`) ||
		utility.IsWindowsDrivePath(trimmed) ||
		utility.IsWindowsUNCPath(trimmed) {
		return nil, newInvalidTempCloneURLError("local filesystem paths are forbidden for temporary clones")
	}

	switch {
	case strings.HasPrefix(lower, "https://"):
		return validateHTTPRemoteGitURL(trimmed, "https", false)
	case strings.HasPrefix(lower, "http://"):
		return validateHTTPRemoteGitURL(trimmed, "http", true)
	case strings.HasPrefix(lower, "git://"):
		return validateHTTPRemoteGitURL(trimmed, "git", true)
	case strings.HasPrefix(lower, "ssh://"):
		return validateSSHRemoteGitURL(trimmed, "ssh")
	case strings.HasPrefix(lower, "git+ssh://"):
		return validateSSHRemoteGitURL(trimmed, "git+ssh")
	case strings.HasPrefix(lower, "ssh+git://"):
		return validateSSHRemoteGitURL(trimmed, "ssh+git")
	case strings.Contains(trimmed, "://"):
		return nil, newInvalidTempCloneURLError("unsupported remote git URL scheme")
	default:
		return validateSCPRemoteGitURL(trimmed)
	}
}

// ValidateRemoteGitURL 委托调用包级 [ValidateRemoteGitURL]，实现 [contracts.TempCloneWorkspaceOps]。
func (m *Manager) ValidateRemoteGitURL(rawURL string) (*contracts.ValidatedRemoteGitURL, error) {
	return ValidateRemoteGitURL(rawURL)
}

// CloneRemoteRepo 在安全 Git 标志、并发信号量限流、网络代理注入与独立进程组超时取消保护下，
// 将远端 Git 仓库克隆至尚未存在的绝对路径 req.TargetDir（design/0105 §2.1）。
//
// 行为与安全保证：
//   - 克隆前执行 URL 校验、目标路径尚未存在校验、CloneRef 防选项注入校验及目标父盘 >= 1 GiB 可用空间预检；
//   - 受并发信号量（默认容量 2）限流与单次最长 180 秒超时上限控制；
//   - 全程禁用 protocol.file/ext、Git Hooks、fsmonitor、核心符号链接及子模块递归；
//   - 克隆后写入 refs/remotes/origin/verdor-clone-base 基准引用，并执行 Git Index mode 120000 与磁盘 Lstat 双重逃逸软链核验；
//   - 任何失败、取消或安全拦截均自动删除 req.TargetDir 避免残留。
func (m *Manager) CloneRemoteRepo(ctx context.Context, req contracts.CloneRemoteRepoInput) (*contracts.CloneRemoteRepoResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	emit := newTempCloneProgressEmitter(req.OnProgress)
	emit("validating", 0, "")

	validated, err := ValidateRemoteGitURL(req.RemoteURL)
	if err != nil {
		emit("failed", 0, "invalid remote git URL")
		return nil, err
	}

	targetDir, err := validateTempCloneTargetDir(req.TargetDir)
	if err != nil {
		emit("failed", 0, "invalid target directory")
		return nil, err
	}

	cloneRef := strings.TrimSpace(req.CloneRef)
	if err := validateTempCloneRef(cloneRef); err != nil {
		emit("failed", 0, "invalid clone ref")
		return nil, err
	}

	diskCheckDir := nearestExistingAncestor(filepath.Dir(targetDir))
	if diskCheckDir == "" {
		return nil, contracts.NewCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonProjectTempCloneFailed,
			"unable to resolve parent directory for disk space check",
			nil,
		)
	}
	freeBytes, diskErr := getTempCloneDiskFreeBytes(diskCheckDir)
	if diskErr != nil {
		emit("failed", 0, "failed to check available disk space")
		return nil, contracts.WrapCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonProjectTempCloneDiskLow,
			diskErr,
			fmt.Sprintf("check free disk space on %q: %v", diskCheckDir, diskErr),
			nil,
		)
	}
	if freeBytes < minTempCloneFreeDiskBytes {
		emit("failed", 0, "insufficient free disk space")
		return nil, contracts.NewCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonProjectTempCloneDiskLow,
			fmt.Sprintf("insufficient free disk space: %d bytes available, minimum %d bytes required", freeBytes, minTempCloneFreeDiskBytes),
			nil,
		)
	}

	releaseSlot, err := m.acquireTempCloneSlot(ctx)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			emit("canceled", 0, "clone canceled")
		} else {
			emit("failed", 0, "concurrent clone limit reached")
		}
		return nil, err
	}
	defer releaseSlot()

	// 再次确认目标目录在等待信号量期间未被并发创建，确保后续 defer RemoveAll 绝不误删既有目录。
	if _, statErr := os.Lstat(targetDir); statErr == nil {
		return nil, contracts.NewCodedError(
			contracts.ErrAlreadyExists,
			contracts.ReasonProjectTempCloneFailed,
			fmt.Sprintf("target clone directory %q already exists", filepath.Base(targetDir)),
			nil,
		)
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return nil, contracts.WrapCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonProjectTempCloneFailed,
			statErr,
			fmt.Sprintf("stat target clone directory %q: %v", filepath.Base(targetDir), statErr),
			nil,
		)
	}

	if mkErr := os.MkdirAll(filepath.Dir(targetDir), 0o700); mkErr != nil {
		return nil, contracts.WrapCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonProjectTempCloneFailed,
			mkErr,
			fmt.Sprintf("create parent directory for clone target: %v", mkErr),
			nil,
		)
	}

	cloneCtx, cancel := context.WithTimeout(ctx, defaultTempCloneTimeout)
	defer cancel()

	succeeded := false
	defer func() {
		if !succeeded {
			_ = removeCloneTempDir(targetDir)
		}
	}()

	var effectiveDepth uint32
	if !req.FullClone {
		if req.Depth == 0 {
			effectiveDepth = 1
		} else {
			effectiveDepth = req.Depth
		}
	}

	cloneEnv := buildTempCloneGitEnv(m.networkProxy())
	emit("cloning", 5, "")

	var cloneErr error
	if isFullHexCommitSHA(cloneRef) {
		cloneErr = m.cloneByCommitSHA(cloneCtx, validated.NormalizedURL, cloneRef, effectiveDepth, targetDir, cloneEnv, emit)
	} else {
		cloneErr = m.cloneByStandardRef(cloneCtx, validated.NormalizedURL, cloneRef, effectiveDepth, targetDir, cloneEnv, emit)
	}
	if cloneErr != nil {
		if errors.Is(ctx.Err(), context.Canceled) {
			emit("canceled", 0, "clone canceled")
			return nil, ctx.Err()
		}
		if errors.Is(cloneCtx.Err(), context.DeadlineExceeded) {
			emit("failed", 0, "clone timed out")
			return nil, contracts.WrapCodedError(
				contracts.ErrPreconditionFailed,
				contracts.ReasonProjectTempCloneFailed,
				cloneCtx.Err(),
				"remote git clone timed out",
				nil,
			)
		}
		emit("failed", 0, "clone failed")
		return nil, cloneErr
	}

	emit("verifying", 95, "")

	if err := verifyNoEscapingSymlinksInClone(cloneCtx, targetDir); err != nil {
		emit("failed", 0, "escaping symlink rejected")
		return nil, err
	}

	headSHA, activeBranch, gitCommonDir, err := finalizeClonedRepoMetadata(cloneCtx, targetDir)
	if err != nil {
		emit("failed", 0, "failed to verify cloned repository metadata")
		return nil, err
	}

	succeeded = true
	emit("ready", 100, "")

	return &contracts.CloneRemoteRepoResult{
		NormalizedURL:     validated.NormalizedURL,
		HeadCommitSHA:     headSHA,
		ActiveBranch:      activeBranch,
		CloneDepth:        effectiveDepth,
		InsecureTransport: validated.InsecureTransport,
		GitCommonDir:      gitCommonDir,
	}, nil
}

// InspectTempClone 对实体临时克隆目录执行三合一 Fail-Closed 未保存改动检测（design/0105 §2.1）。
//
// 检测范围固定涵盖：
//   - 工作区与暂存区未提交修改及未追踪文件（`git status --porcelain=v1 -uall`）；
//   - 全部本地分支与当前 detached HEAD 中尚未推送至 origin 的提交（`git rev-list --count --exclude=refs/stash --all [HEAD] --not --remotes=origin`）；
//   - 未应用储藏条目（`git stash list`）。
//
// 严格遵循 Fail-Closed 铁律：当目录不存在、`.git` 损坏或上述任一探测失败时，
// 始终返回非 nil 结果且置 `InspectFailed = true` 与 `HasUnsavedChanges = true`；
// 仅在调用方父 ctx 已取消时同时返回 ctx.Err()，以便上层保留结构化诊断并拦阻误删。
func (m *Manager) InspectTempClone(ctx context.Context, cloneDir string) (*contracts.TempCloneInspectResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	res := &contracts.TempCloneInspectResult{
		InspectFailed:     true,
		HasUnsavedChanges: true,
	}
	if err := ctx.Err(); err != nil {
		return res, err
	}

	trimmed := strings.TrimSpace(cloneDir)
	if trimmed == "" || !filepath.IsAbs(trimmed) || strings.ContainsRune(trimmed, 0) {
		return res, nil
	}
	cleanDir := filepath.Clean(trimmed)

	st, err := os.Lstat(cleanDir)
	if err != nil || !st.IsDir() || isSymlinkOrReparsePoint(cleanDir, st) {
		return res, nil
	}

	inspectCtx, cancel := context.WithTimeout(ctx, defaultTempCloneInspectTimeout)
	defer cancel()

	res.DiskUsageBytes = computeDirectoryDiskUsageBytes(inspectCtx, cleanDir)

	// 核验目录内部确有独立的 .git 元数据且 git 认定的顶层就是当前目录，防止 .git 被破坏后意外向上回落到宿主父仓库。
	gitEntryPath := filepath.Join(cleanDir, ".git")
	gitEntryStat, gitStatErr := os.Lstat(gitEntryPath)
	if gitStatErr != nil || isSymlinkOrReparsePoint(gitEntryPath, gitEntryStat) || (!gitEntryStat.IsDir() && !gitEntryStat.Mode().IsRegular()) {
		return finalizeInspectFailClosed(ctx, res)
	}

	topOut, _, topErr := runInspectGit(inspectCtx, cleanDir, "--no-optional-locks", "rev-parse", "--is-inside-work-tree", "--show-toplevel")
	if topErr != nil {
		return finalizeInspectFailClosed(ctx, res)
	}
	topLines := strings.Split(strings.TrimSpace(topOut), "\n")
	if len(topLines) < 2 || strings.TrimSpace(topLines[0]) != "true" {
		return finalizeInspectFailClosed(ctx, res)
	}
	if !utility.SameWorkspacePath(cleanDir, strings.TrimSpace(topLines[1])) {
		return finalizeInspectFailClosed(ctx, res)
	}

	inspectFailed := false

	// 1. 未提交修改与未追踪文件计数。
	statusOut, _, statusErr := runInspectGit(inspectCtx, cleanDir, "--no-optional-locks", "status", "--porcelain=v1", "-uall")
	if statusErr != nil {
		inspectFailed = true
	} else {
		res.DirtyFileCount = countNonEmptyLines(statusOut)
	}

	// 2. HEAD / 分支元数据与未推送提交计数（覆盖全部本地分支及 detached HEAD，并排除 refs/stash 防重复计入）。
	hasHead := false
	headOut, _, headErr := runInspectGit(inspectCtx, cleanDir, "--no-optional-locks", "rev-parse", "--verify", "HEAD")
	if headErr == nil {
		hasHead = true
		res.HeadCommitSHA = strings.TrimSpace(headOut)
		if branchOut, _, branchErr := runInspectGit(inspectCtx, cleanDir, "--no-optional-locks", "symbolic-ref", "--short", "-q", "HEAD"); branchErr == nil {
			res.ActiveBranch = strings.TrimSpace(branchOut)
		}
	} else {
		// 若 HEAD 解析失败，仅当 symbolic-ref 指向合法未诞生分支时视为新空仓，否则判定 .git/HEAD 损坏。
		if symOut, _, symErr := runInspectGit(inspectCtx, cleanDir, "--no-optional-locks", "symbolic-ref", "--short", "-q", "HEAD"); symErr == nil && strings.TrimSpace(symOut) != "" {
			res.ActiveBranch = strings.TrimSpace(symOut)
		} else {
			inspectFailed = true
		}
	}

	revListArgs := []string{"--no-optional-locks", "rev-list", "--count", "--exclude=refs/stash", "--all"}
	if hasHead {
		revListArgs = append(revListArgs, "HEAD")
	}
	revListArgs = append(revListArgs, "--not", "--remotes=origin")
	revOut, _, revErr := runInspectGit(inspectCtx, cleanDir, revListArgs...)
	if revErr != nil {
		inspectFailed = true
	} else {
		countVal, parseErr := strconv.ParseUint(strings.TrimSpace(revOut), 10, 32)
		if parseErr != nil {
			inspectFailed = true
		} else {
			res.UnpushedCommitCount = uint32(countVal)
		}
	}

	// 3. Stash 储藏列表计数。
	stashOut, _, stashErr := runInspectGit(inspectCtx, cleanDir, "--no-optional-locks", "stash", "list")
	if stashErr != nil {
		inspectFailed = true
	} else {
		res.StashCount = countNonEmptyLines(stashOut)
	}

	if ctx.Err() != nil {
		res.InspectFailed = true
		res.HasUnsavedChanges = true
		return res, ctx.Err()
	}

	res.InspectFailed = inspectFailed
	res.HasUnsavedChanges = res.InspectFailed ||
		res.DirtyFileCount > 0 ||
		res.UnpushedCommitCount > 0 ||
		res.StashCount > 0
	return res, nil
}

// ==============================
// 私有远端克隆配置、安全校验与进度解析实现
// ==============================

const (
	defaultTempCloneConcurrency    = 2
	defaultTempCloneTimeout        = 180 * time.Second
	defaultTempCloneInspectTimeout = 15 * time.Second
	minTempCloneFreeDiskBytes      = uint64(1 << 30) // 1 GiB 最低磁盘可用空间门槛（design/0105 §2.1）
	tempCloneCmdWaitDelay          = 3 * time.Second
	tempCloneProgressThrottle      = 120 * time.Millisecond
	tempCloneMaxStderrCaptureBytes = 8 * 1024
	tempCloneBaseRefName           = "refs/remotes/origin/verdor-clone-base"
)

var (
	tempCloneSafeGitFlags = []string{
		"-c", "protocol.file.allow=never",
		"-c", "protocol.ext.allow=never",
		"-c", "core.hooksPath=/dev/null",
		"-c", "core.fsmonitor=false",
		"-c", "core.symlinks=false",
	}

	tempCloneDiskFreeMu sync.RWMutex
	tempCloneDiskFreeFn = availableDiskBytes

	gitProgressPercentRegex  = regexp.MustCompile(`(\d{1,3})%`)
	urlCredentialRedactRegex = regexp.MustCompile(`([a-zA-Z][a-zA-Z0-9+.-]*://)([^/\s@]+)@`)

	forbiddenBareSCPHosts = map[string]struct{}{
		"file":  {},
		"ext":   {},
		"fd":    {},
		"http":  {},
		"https": {},
		"ssh":   {},
		"ftp":   {},
		"ftps":  {},
		"git":   {},
	}
)

func getTempCloneDiskFreeBytes(dir string) (uint64, error) {
	tempCloneDiskFreeMu.RLock()
	fn := tempCloneDiskFreeFn
	tempCloneDiskFreeMu.RUnlock()
	return fn(dir)
}

func (m *Manager) acquireTempCloneSlot(ctx context.Context) (func(), error) {
	if m == nil {
		return func() {}, nil
	}
	m.cloneSemMu.Lock()
	if m.cloneSem == nil {
		m.cloneSem = make(chan struct{}, defaultTempCloneConcurrency)
	}
	sem := m.cloneSem
	m.cloneSemMu.Unlock()

	select {
	case sem <- struct{}{}:
		var once sync.Once
		return func() {
			once.Do(func() { <-sem })
		}, nil
	case <-ctx.Done():
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return nil, contracts.WrapCodedError(
				contracts.ErrPreconditionFailed,
				contracts.ReasonProjectTempCloneBusy,
				ctx.Err(),
				"concurrent temporary clone limit reached",
				nil,
			)
		}
		return nil, ctx.Err()
	}
}

func newInvalidTempCloneURLError(detail string) error {
	return contracts.NewCodedError(
		contracts.ErrInvalidArgument,
		contracts.ReasonProjectTempCloneInvalidURL,
		detail,
		nil,
	).WithViolations(contracts.NewFieldViolation("remote_url", contracts.ReasonProjectTempCloneInvalidURL, nil))
}

func validateHTTPRemoteGitURL(raw, scheme string, insecure bool) (*contracts.ValidatedRemoteGitURL, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return nil, newInvalidTempCloneURLError(fmt.Sprintf("invalid %s git URL", scheme))
	}
	if strings.ToLower(u.Scheme) != scheme || u.Opaque != "" {
		return nil, newInvalidTempCloneURLError(fmt.Sprintf("invalid %s git URL structure", scheme))
	}
	if u.User != nil {
		return nil, newInvalidTempCloneURLError(fmt.Sprintf("%s git URL must not contain embedded userinfo credentials", scheme))
	}
	if u.RawQuery != "" || u.Fragment != "" {
		return nil, newInvalidTempCloneURLError(fmt.Sprintf("%s git URL must not contain query parameters or fragments", scheme))
	}
	host, err := validateRemoteURLHost(u)
	if err != nil {
		return nil, err
	}
	cleanPath, err := validateRemoteURLPath(u.Path)
	if err != nil {
		return nil, err
	}
	normalized := fmt.Sprintf("%s://%s%s", scheme, host, cleanPath)
	return &contracts.ValidatedRemoteGitURL{
		NormalizedURL:     normalized,
		Scheme:            scheme,
		Host:              host,
		DefaultAlias:      deriveSafeTempCloneAlias(cleanPath),
		InsecureTransport: insecure,
	}, nil
}

func validateSSHRemoteGitURL(raw, scheme string) (*contracts.ValidatedRemoteGitURL, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return nil, newInvalidTempCloneURLError(fmt.Sprintf("invalid %s git URL", scheme))
	}
	if strings.ToLower(u.Scheme) != scheme || u.Opaque != "" {
		return nil, newInvalidTempCloneURLError(fmt.Sprintf("invalid %s git URL structure", scheme))
	}
	if u.RawQuery != "" || u.Fragment != "" {
		return nil, newInvalidTempCloneURLError(fmt.Sprintf("%s git URL must not contain query parameters or fragments", scheme))
	}

	userPrefix := ""
	if u.User != nil {
		if _, hasPwd := u.User.Password(); hasPwd {
			return nil, newInvalidTempCloneURLError(fmt.Sprintf("%s git URL must not contain an embedded password", scheme))
		}
		username := u.User.Username()
		if err := validateSSHUsername(username); err != nil {
			return nil, err
		}
		userPrefix = username + "@"
	}

	host, err := validateRemoteURLHost(u)
	if err != nil {
		return nil, err
	}
	cleanPath, err := validateRemoteURLPath(u.Path)
	if err != nil {
		return nil, err
	}
	normalized := fmt.Sprintf("%s://%s%s%s", scheme, userPrefix, host, cleanPath)
	return &contracts.ValidatedRemoteGitURL{
		NormalizedURL:     normalized,
		Scheme:            scheme,
		Host:              host,
		DefaultAlias:      deriveSafeTempCloneAlias(cleanPath),
		InsecureTransport: false,
	}, nil
}

func validateSCPRemoteGitURL(raw string) (*contracts.ValidatedRemoteGitURL, error) {
	if strings.ContainsRune(raw, '\\') {
		return nil, newInvalidTempCloneURLError("SCP git URL must not contain backslashes")
	}

	var (
		userPart string
		hostPart string
		repoPath string
		hasUser  bool
	)
	if atIdx := strings.IndexByte(raw, '@'); atIdx >= 0 {
		hasUser = true
		userPart = raw[:atIdx]
		afterAt := raw[atIdx+1:]
		if strings.Contains(userPart, ":") {
			return nil, newInvalidTempCloneURLError("SCP git URL must not contain an embedded password")
		}
		if strings.Contains(afterAt, "@") {
			return nil, newInvalidTempCloneURLError("SCP git URL contains multiple '@' characters")
		}
		if err := validateSSHUsername(userPart); err != nil {
			return nil, err
		}
		var ok bool
		hostPart, repoPath, ok = strings.Cut(afterAt, ":")
		if !ok {
			return nil, newInvalidTempCloneURLError("SCP git URL must use [user@]<host>:<path> format")
		}
	} else {
		var ok bool
		hostPart, repoPath, ok = strings.Cut(raw, ":")
		if !ok {
			return nil, newInvalidTempCloneURLError("unsupported remote git URL format")
		}
		// 拦截单字母 Windows 盘符（如 C:repo）与伪协议前缀（如 file:repo、ext:cmd）。
		if len(hostPart) == 1 && isASCIIAlpha(hostPart[0]) {
			return nil, newInvalidTempCloneURLError("Windows drive paths are forbidden for temporary clones")
		}
		if _, blocked := forbiddenBareSCPHosts[strings.ToLower(hostPart)]; blocked {
			return nil, newInvalidTempCloneURLError("unsupported or unsafe remote git protocol")
		}
		if !strings.ContainsRune(hostPart, '.') {
			return nil, newInvalidTempCloneURLError("SCP git URL without user@ requires a qualified remote host")
		}
	}

	if err := validateHostnameLiteral(hostPart); err != nil {
		return nil, err
	}
	if repoPath == "" || strings.HasPrefix(repoPath, "/") || strings.HasPrefix(repoPath, ":") || strings.HasPrefix(repoPath, "-") {
		return nil, newInvalidTempCloneURLError("invalid repository path in SCP git URL")
	}
	if strings.ContainsAny(repoPath, ":?#@") || utility.HasParentSegment(repoPath) {
		return nil, newInvalidTempCloneURLError("invalid characters or traversal in SCP git URL path")
	}
	cleanRepoPath := strings.TrimRight(repoPath, "/")
	if cleanRepoPath == "" || strings.Contains(cleanRepoPath, "//") {
		return nil, newInvalidTempCloneURLError("empty or malformed repository path in SCP git URL")
	}
	if !hasUser && !strings.ContainsRune(cleanRepoPath, '/') {
		return nil, newInvalidTempCloneURLError("SCP git URL path must include owner/repo")
	}

	normalizedHost := strings.ToLower(hostPart)
	normalized := normalizedHost + ":" + cleanRepoPath
	if hasUser {
		normalized = userPart + "@" + normalized
	}
	return &contracts.ValidatedRemoteGitURL{
		NormalizedURL:     normalized,
		Scheme:            "scp",
		Host:              normalizedHost,
		DefaultAlias:      deriveSafeTempCloneAlias(cleanRepoPath),
		InsecureTransport: false,
	}, nil
}

func validateRemoteURLHost(u *url.URL) (string, error) {
	if u.Host == "" || strings.HasSuffix(u.Host, ":") {
		return "", newInvalidTempCloneURLError("remote git URL host is required")
	}
	hostname := u.Hostname()
	if hostname == "" {
		return "", newInvalidTempCloneURLError("remote git URL host is required")
	}
	if strings.Contains(hostname, ":") {
		if _, err := netip.ParseAddr(hostname); err != nil {
			return "", newInvalidTempCloneURLError("invalid IPv6 host in remote git URL")
		}
	} else if err := validateHostnameLiteral(hostname); err != nil {
		return "", err
	}
	port := u.Port()
	if port != "" {
		n, err := strconv.Atoi(port)
		if err != nil || n < 1 || n > 65535 {
			return "", newInvalidTempCloneURLError("invalid port in remote git URL")
		}
	}
	normHost := strings.ToLower(hostname)
	if strings.Contains(normHost, ":") {
		// IPv6 字面量在规范 URL 中需保留方括号。
		normHost = "[" + normHost + "]"
	}
	if port != "" {
		return normHost + ":" + port, nil
	}
	return normHost, nil
}

func validateHostnameLiteral(hostname string) error {
	if hostname == "" || strings.HasPrefix(hostname, "-") || strings.HasSuffix(hostname, "-") || strings.HasPrefix(hostname, ".") || strings.HasSuffix(hostname, ".") {
		return newInvalidTempCloneURLError("invalid host in remote git URL")
	}
	if strings.Contains(hostname, "..") {
		return newInvalidTempCloneURLError("invalid host in remote git URL")
	}
	for _, r := range hostname {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9'):
		case r == '.' || r == '-':
		default:
			return newInvalidTempCloneURLError("host contains invalid characters")
		}
	}
	return nil
}

func validateSSHUsername(user string) error {
	if user == "" || strings.HasPrefix(user, "-") {
		return newInvalidTempCloneURLError("invalid SSH username in remote git URL")
	}
	if strings.ContainsAny(user, ":/\\@") {
		return newInvalidTempCloneURLError("SSH username contains invalid characters")
	}
	for _, r := range user {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return newInvalidTempCloneURLError("SSH username contains invalid characters")
		}
	}
	return nil
}

func validateRemoteURLPath(rawPath string) (string, error) {
	if strings.ContainsRune(rawPath, '\\') || utility.HasParentSegment(rawPath) {
		return "", newInvalidTempCloneURLError("remote git URL path contains invalid segments")
	}
	trimmed := strings.TrimRight(rawPath, "/")
	if trimmed == "" || trimmed == "/" {
		return "", newInvalidTempCloneURLError("remote git URL repository path is required")
	}
	if !strings.HasPrefix(trimmed, "/") {
		trimmed = "/" + trimmed
	}
	if strings.Contains(trimmed, "//") {
		return "", newInvalidTempCloneURLError("remote git URL path contains empty segments")
	}
	return trimmed, nil
}

func isASCIIAlpha(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z')
}

func deriveSafeTempCloneAlias(repoPath string) string {
	trimmed := strings.TrimRight(strings.TrimSpace(repoPath), "/")
	if idx := strings.LastIndexAny(trimmed, "/:"); idx >= 0 && idx+1 < len(trimmed) {
		trimmed = trimmed[idx+1:]
	}
	if len(trimmed) >= 4 && strings.EqualFold(trimmed[len(trimmed)-4:], ".git") {
		trimmed = trimmed[:len(trimmed)-4]
	}

	var b strings.Builder
	prevDash := false
	for _, r := range trimmed {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' || r == '.':
			b.WriteRune(r)
			prevDash = false
		case r == '-':
			if b.Len() > 0 && !prevDash {
				b.WriteByte('-')
				prevDash = true
			}
		default:
			if b.Len() > 0 && !prevDash {
				b.WriteByte('-')
				prevDash = true
			}
		}
	}

	out := strings.Trim(b.String(), "-_.")
	if utf8.RuneCountInString(out) > contracts.MaxMountAliasRunes {
		out = utility.RunePrefix(out, contracts.MaxMountAliasRunes)
		out = strings.TrimRight(out, "-_.")
	}
	if out == "" || out == "." || out == ".." {
		return "repo"
	}
	return out
}

func validateTempCloneTargetDir(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonProjectTempCloneFailed,
			"target_dir is required",
			nil,
		)
	}
	if strings.ContainsRune(trimmed, 0) || utility.HasParentSegment(trimmed) {
		return "", contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonProjectTempCloneFailed,
			"target_dir contains invalid traversal or NUL byte",
			nil,
		)
	}
	if !filepath.IsAbs(trimmed) {
		return "", contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonProjectTempCloneFailed,
			"target_dir must be an absolute path",
			nil,
		)
	}
	cleaned := filepath.Clean(trimmed)
	if _, err := os.Lstat(cleaned); err == nil {
		return "", contracts.NewCodedError(
			contracts.ErrAlreadyExists,
			contracts.ReasonProjectTempCloneFailed,
			fmt.Sprintf("target_dir %q already exists", filepath.Base(cleaned)),
			nil,
		)
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", contracts.WrapCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonProjectTempCloneFailed,
			err,
			fmt.Sprintf("stat target_dir %q: %v", filepath.Base(cleaned), err),
			nil,
		)
	}
	return cleaned, nil
}

func validateTempCloneRef(ref string) error {
	if ref == "" {
		return nil
	}
	if strings.HasPrefix(ref, "-") ||
		hasGitRefUnsafeChars(ref) ||
		strings.Contains(ref, "..") ||
		strings.ContainsRune(ref, '\\') {
		return contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonProjectTempCloneFailed,
			fmt.Sprintf("invalid clone ref %q", ref),
			nil,
		).WithViolations(contracts.NewFieldViolation("clone_ref", contracts.ReasonProjectTempCloneFailed, nil))
	}
	return nil
}

func isFullHexCommitSHA(ref string) bool {
	if len(ref) != 40 {
		return false
	}
	for i := 0; i < len(ref); i++ {
		c := ref[i]
		isHex := (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
		if !isHex {
			return false
		}
	}
	return true
}

func nearestExistingAncestor(dir string) string {
	cur := filepath.Clean(strings.TrimSpace(dir))
	if cur == "" {
		return ""
	}
	for {
		if st, err := os.Stat(cur); err == nil && st.IsDir() {
			return cur
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return ""
		}
		cur = parent
	}
}

func buildTempCloneGitEnv(proxyMgr *netproxy.Manager) []string {
	base := os.Environ()
	if proxyMgr != nil {
		base = proxyMgr.ApplyProcessEnv(base, netproxy.ScopeTerminal)
	}
	base = append(base,
		"GIT_TERMINAL_PROMPT=0",
		"LC_ALL=C",
		"GIT_LFS_SKIP_SMUDGE=1",
	)
	return netproxy.FinalizeChildEnv(base)
}

func buildLocalTempCloneGitEnv() []string {
	return append(os.Environ(),
		"GIT_TERMINAL_PROMPT=0",
		"LC_ALL=C",
		"GIT_LFS_SKIP_SMUDGE=1",
	)
}

func (m *Manager) cloneByStandardRef(
	ctx context.Context,
	normalizedURL, cloneRef string,
	effectiveDepth uint32,
	targetDir string,
	env []string,
	emit func(stage string, percent uint32, detail string),
) error {
	args := append([]string{}, tempCloneSafeGitFlags...)
	args = append(args, "clone", "--no-recurse-submodules", "--progress")
	if effectiveDepth > 0 {
		args = append(args, "--depth", strconv.FormatUint(uint64(effectiveDepth), 10))
	}
	if cloneRef != "" {
		args = append(args, "--single-branch", "--branch", cloneRef)
	}
	args = append(args, "--", normalizedURL, targetDir)

	stderrTail, err := runTempCloneGitCommand(ctx, "", env, args, emit)
	if err != nil {
		return contracts.WrapCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonProjectTempCloneFailed,
			err,
			formatCloneFailureSummary("git clone", stderrTail, err),
			nil,
		)
	}
	return nil
}

func (m *Manager) cloneByCommitSHA(
	ctx context.Context,
	normalizedURL, commitSHA string,
	effectiveDepth uint32,
	targetDir string,
	env []string,
	emit func(stage string, percent uint32, detail string),
) error {
	localEnv := buildLocalTempCloneGitEnv()

	initArgs := append([]string{}, tempCloneSafeGitFlags...)
	initArgs = append(initArgs, "init", targetDir)
	if stderrTail, err := runTempCloneGitCommand(ctx, "", localEnv, initArgs, nil); err != nil {
		return contracts.WrapCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonProjectTempCloneFailed,
			err,
			formatCloneFailureSummary("git init", stderrTail, err),
			nil,
		)
	}

	remoteArgs := append([]string{}, tempCloneSafeGitFlags...)
	remoteArgs = append(remoteArgs, "-C", targetDir, "remote", "add", "origin", "--", normalizedURL)
	if stderrTail, err := runTempCloneGitCommand(ctx, "", localEnv, remoteArgs, nil); err != nil {
		return contracts.WrapCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonProjectTempCloneFailed,
			err,
			formatCloneFailureSummary("git remote add", stderrTail, err),
			nil,
		)
	}

	fetchArgs := append([]string{}, tempCloneSafeGitFlags...)
	fetchArgs = append(fetchArgs, "-C", targetDir, "fetch", "--progress")
	if effectiveDepth > 0 {
		fetchArgs = append(fetchArgs, "--depth", strconv.FormatUint(uint64(effectiveDepth), 10))
	}
	fetchArgs = append(fetchArgs, "origin", commitSHA)
	if stderrTail, err := runTempCloneGitCommand(ctx, "", env, fetchArgs, emit); err != nil {
		return contracts.WrapCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonProjectTempCloneFailed,
			err,
			formatCloneFailureSummary("git fetch", stderrTail, err),
			nil,
		)
	}

	checkoutArgs := append([]string{}, tempCloneSafeGitFlags...)
	checkoutArgs = append(checkoutArgs, "-C", targetDir, "checkout", "--detach", "FETCH_HEAD")
	if stderrTail, err := runTempCloneGitCommand(ctx, "", localEnv, checkoutArgs, nil); err != nil {
		return contracts.WrapCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonProjectTempCloneFailed,
			err,
			formatCloneFailureSummary("git checkout", stderrTail, err),
			nil,
		)
	}
	return nil
}

func runTempCloneGitCommand(
	ctx context.Context,
	dir string,
	env []string,
	args []string,
	emit func(stage string, percent uint32, detail string),
) (string, error) {
	cmd := utility.NewHiddenCommandContext(ctx, "git", args...)
	if dir != "" {
		cmd.Dir = dir
	}
	cmd.Env = env
	configureTempCloneCmd(cmd)

	cmd.Stdout = io.Discard
	stderrPipe, err := cmd.StderrPipe()
	if err != nil {
		return "", err
	}
	if err := cmd.Start(); err != nil {
		return "", err
	}

	stderrTail := consumeGitProgressStderr(stderrPipe, emit)
	waitErr := cmd.Wait()
	if ctx.Err() != nil {
		return stderrTail, ctx.Err()
	}
	return stderrTail, waitErr
}

func consumeGitProgressStderr(r io.Reader, emit func(stage string, percent uint32, detail string)) string {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 4096), 64*1024)
	scanner.Split(splitCRorLF)

	var tail bytes.Buffer
	for scanner.Scan() {
		line := sanitizeGitProgressLine(scanner.Text())
		if line == "" {
			continue
		}
		if tail.Len() > 0 {
			tail.WriteByte('\n')
		}
		tail.WriteString(line)
		if tail.Len() > tempCloneMaxStderrCaptureBytes {
			excess := tail.Len() - tempCloneMaxStderrCaptureBytes
			tail.Next(excess)
		}
		if emit != nil {
			if pct, ok := parseGitCloneProgressPercent(line); ok {
				emit("cloning", pct, line)
			}
		}
	}
	return strings.TrimSpace(tail.String())
}

func splitCRorLF(data []byte, atEOF bool) (advance int, token []byte, err error) {
	if atEOF && len(data) == 0 {
		return 0, nil, nil
	}
	for i, b := range data {
		if b == '\r' || b == '\n' {
			return i + 1, data[:i], nil
		}
	}
	if atEOF {
		return len(data), data, nil
	}
	return 0, nil, nil
}

func sanitizeGitProgressLine(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	redacted := urlCredentialRedactRegex.ReplaceAllString(trimmed, "${1}***@")
	fields := strings.Fields(redacted)
	out := strings.Join(fields, " ")
	if utf8.RuneCountInString(out) > 200 {
		out = utility.RunePrefix(out, 200)
	}
	return out
}

func parseGitCloneProgressPercent(line string) (uint32, bool) {
	m := gitProgressPercentRegex.FindStringSubmatch(line)
	if len(m) < 2 {
		return 0, false
	}
	rawPct, err := strconv.Atoi(m[1])
	if err != nil {
		return 0, false
	}
	if rawPct < 0 {
		rawPct = 0
	}
	if rawPct > 100 {
		rawPct = 100
	}

	lower := strings.ToLower(line)
	switch {
	case strings.Contains(lower, "counting objects"):
		return uint32(5 + rawPct*15/100), true
	case strings.Contains(lower, "compressing objects"):
		return uint32(20 + rawPct*10/100), true
	case strings.Contains(lower, "receiving objects"):
		return uint32(30 + rawPct*50/100), true
	case strings.Contains(lower, "resolving deltas"):
		return uint32(80 + rawPct*10/100), true
	case strings.Contains(lower, "updating files"):
		return uint32(90 + rawPct*5/100), true
	default:
		if rawPct >= 95 {
			rawPct = 94
		}
		return uint32(rawPct), true
	}
}

func newTempCloneProgressEmitter(cb func(stage string, percent uint32, detail string)) func(stage string, percent uint32, detail string) {
	if cb == nil {
		return func(string, uint32, string) {}
	}
	var (
		mu          sync.Mutex
		lastStage   string
		lastPercent uint32
		lastEmitAt  time.Time
	)
	return func(stage string, percent uint32, detail string) {
		if percent > 100 {
			percent = 100
		}
		cleanDetail := sanitizeGitProgressLine(detail)
		now := time.Now()

		mu.Lock()
		stageChanged := stage != lastStage
		if !stageChanged && percent < lastPercent {
			percent = lastPercent
		}
		if !stageChanged &&
			percent < 100 &&
			!lastEmitAt.IsZero() &&
			now.Sub(lastEmitAt) < tempCloneProgressThrottle &&
			percent == lastPercent {
			mu.Unlock()
			return
		}
		lastStage = stage
		lastPercent = percent
		lastEmitAt = now
		mu.Unlock()

		cb(stage, percent, cleanDetail)
	}
}

func formatCloneFailureSummary(step, stderrTail string, err error) string {
	sanitized := sanitizeGitProgressLine(stderrTail)
	if sanitized != "" {
		return fmt.Sprintf("%s failed: %s", step, sanitized)
	}
	return fmt.Sprintf("%s failed: %v", step, err)
}

func runSafeLocalCloneGit(ctx context.Context, repoDir string, args ...string) (string, string, error) {
	fullArgs := append([]string{}, tempCloneSafeGitFlags...)
	fullArgs = append(fullArgs, "-C", repoDir)
	fullArgs = append(fullArgs, args...)

	cmd := utility.NewHiddenCommandContext(ctx, "git", fullArgs...)
	cmd.Env = buildLocalTempCloneGitEnv()
	configureTempCloneCmd(cmd)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	if ctx.Err() != nil {
		err = ctx.Err()
	}
	return stdout.String(), stderr.String(), err
}

func runInspectGit(ctx context.Context, repoDir string, args ...string) (string, string, error) {
	return runSafeLocalCloneGit(ctx, repoDir, args...)
}

const maxGitSymlinkHops = 16

// verifyNoEscapingSymlinksInClone 执行克隆后双重软链逃逸核验（design/0105 §2.1）：
//  1. 读取 Git Index 中全部 mode 120000 符号链接条目构建映射表，对每条链接执行有界逐段链式解析（最多 16 跳），
//     拒绝任何绝对目标、中间跳出克隆根或循环软链；
//  2. 遍历工作树磁盘条目（跳过 .git）执行 os.Lstat，对所有软链/重解析点解析真实路径（含悬空软链回溯存在祖先并拼回缺失尾段），
//     任何解析失败或越出克隆根一律 Fail-Closed 拒绝。
func verifyNoEscapingSymlinksInClone(ctx context.Context, targetDir string) error {
	// 1. Git Index 120000 条目链式校验（即便 core.symlinks=false 将软链落盘为普通文本文件，仍可提前阻断链式逃逸软链）。
	lsOut, stderr, err := runSafeLocalCloneGit(ctx, targetDir, "--no-optional-locks", "ls-files", "-s", "-z")
	if err != nil {
		return contracts.WrapCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonProjectTempCloneFailed,
			err,
			fmt.Sprintf("git ls-files failed during symlink verification: %s", sanitizeGitProgressLine(stderr)),
			nil,
		)
	}
	symlinks := make(map[string]string)
	var symlinkEntries []string
	for _, rec := range strings.Split(lsOut, "\x00") {
		if rec == "" {
			continue
		}
		meta, entryPath, ok := strings.Cut(rec, "\t")
		if !ok {
			continue
		}
		fields := strings.Fields(meta)
		if len(fields) < 2 || fields[0] != "120000" {
			continue
		}
		oid := fields[1]
		targetRaw, catStderr, catErr := runSafeLocalCloneGit(ctx, targetDir, "--no-optional-locks", "cat-file", "-p", oid)
		if catErr != nil {
			return contracts.WrapCodedError(
				contracts.ErrPreconditionFailed,
				contracts.ReasonProjectTempCloneFailed,
				catErr,
				fmt.Sprintf("git cat-file symlink target failed: %s", sanitizeGitProgressLine(catStderr)),
				nil,
			)
		}
		normEntry, entryOK := normalizeGitIndexRelPath(entryPath)
		if !entryOK {
			return contracts.NewCodedError(
				contracts.ErrPreconditionFailed,
				contracts.ReasonProjectTempCloneFailed,
				fmt.Sprintf("repository contains invalid git symlink path %q", entryPath),
				nil,
			)
		}
		if _, dup := symlinks[normEntry]; !dup {
			symlinkEntries = append(symlinkEntries, normEntry)
		}
		symlinks[normEntry] = targetRaw
	}
	for _, entryPath := range symlinkEntries {
		if !isGitSymlinkChainWithinRoot(entryPath, symlinks, maxGitSymlinkHops) {
			return contracts.NewCodedError(
				contracts.ErrPreconditionFailed,
				contracts.ReasonProjectTempCloneFailed,
				fmt.Sprintf("repository contains escaping git symlink at %q", entryPath),
				nil,
			)
		}
	}

	// 2. 磁盘遍历 Lstat 校验（跳过 .git）。
	canonicalTarget, canonErr := filepath.EvalSymlinks(filepath.Clean(targetDir))
	if canonErr != nil {
		return contracts.WrapCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonProjectTempCloneFailed,
			canonErr,
			fmt.Sprintf("resolve cloned worktree root: %v", canonErr),
			nil,
		)
	}
	canonicalTarget = filepath.Clean(canonicalTarget)

	walkErr := filepath.WalkDir(targetDir, func(p string, d fs.DirEntry, wErr error) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if wErr != nil {
			return wErr
		}
		if p == targetDir {
			return nil
		}
		if d.IsDir() && d.Name() == ".git" {
			return filepath.SkipDir
		}
		info, lErr := os.Lstat(p)
		if lErr != nil {
			return lErr
		}
		if !isSymlinkOrReparsePoint(p, info) {
			return nil
		}
		linkTarget, rErr := os.Readlink(p)
		if rErr != nil {
			return contracts.WrapCodedError(
				contracts.ErrPreconditionFailed,
				contracts.ReasonProjectTempCloneFailed,
				rErr,
				fmt.Sprintf("unable to read symlink target at %q", filepath.Base(p)),
				nil,
			)
		}
		rel, relErr := filepath.Rel(targetDir, p)
		if relErr != nil || !isGitSymlinkTargetWithinRoot(filepath.ToSlash(rel), linkTarget) {
			return contracts.NewCodedError(
				contracts.ErrPreconditionFailed,
				contracts.ReasonProjectTempCloneFailed,
				fmt.Sprintf("repository contains escaping filesystem symlink at %q", filepath.ToSlash(rel)),
				nil,
			)
		}
		resolved, evalErr := resolveDiskSymlinkPreserveMissingTail(p, canonicalTarget, maxGitSymlinkHops)
		if evalErr != nil {
			return contracts.WrapCodedError(
				contracts.ErrPreconditionFailed,
				contracts.ReasonProjectTempCloneFailed,
				evalErr,
				fmt.Sprintf("repository symlink %q failed safe resolution", filepath.ToSlash(rel)),
				nil,
			)
		}
		if !utility.IsPathWithinBase(resolved, canonicalTarget) {
			return contracts.NewCodedError(
				contracts.ErrPreconditionFailed,
				contracts.ReasonProjectTempCloneFailed,
				fmt.Sprintf("repository symlink %q resolves outside clone root", filepath.ToSlash(rel)),
				nil,
			)
		}
		return nil
	})
	if walkErr != nil {
		var ce *contracts.CodedError
		if errors.As(walkErr, &ce) {
			return walkErr
		}
		return contracts.WrapCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonProjectTempCloneFailed,
			walkErr,
			fmt.Sprintf("verify cloned worktree symlinks: %v", walkErr),
			nil,
		)
	}
	return nil
}

func normalizeGitIndexRelPath(raw string) (string, bool) {
	if raw == "" || strings.ContainsRune(raw, 0) {
		return "", false
	}
	slash := strings.ReplaceAll(raw, `\`, "/")
	cleaned := strings.TrimPrefix(path.Clean("/"+slash), "/")
	if cleaned == "" || cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") {
		return "", false
	}
	return cleaned, true
}

func isForbiddenSymlinkTarget(linkTarget string) bool {
	if linkTarget == "" || strings.ContainsRune(linkTarget, 0) {
		return true
	}
	if filepath.IsAbs(linkTarget) ||
		strings.HasPrefix(linkTarget, "/") ||
		strings.HasPrefix(linkTarget, `\`) ||
		utility.IsWindowsDrivePath(linkTarget) ||
		utility.IsWindowsUNCPath(linkTarget) {
		return true
	}
	return false
}

func splitSymlinkTargetSegments(target string) []string {
	norm := strings.ReplaceAll(target, `\`, "/")
	raw := strings.Split(norm, "/")
	out := make([]string, 0, len(raw))
	for _, seg := range raw {
		if seg == "" || seg == "." {
			continue
		}
		out = append(out, seg)
	}
	return out
}

// isGitSymlinkChainWithinRoot 对 Git Index 120000 映射表执行有界逐段链式解析（最多 maxHops 跳），
// 任意一步出现绝对路径、深度 < 0（跳出克隆根）或超跳数循环一律返回 false。
func isGitSymlinkChainWithinRoot(entryPath string, symlinks map[string]string, maxHops int) bool {
	initialTarget, ok := symlinks[entryPath]
	if !ok || isForbiddenSymlinkTarget(initialTarget) {
		return false
	}
	if maxHops <= 0 {
		maxHops = maxGitSymlinkHops
	}

	var curParts []string
	if entryDir := path.Dir(entryPath); entryDir != "." && entryDir != "" {
		for _, seg := range strings.Split(entryDir, "/") {
			if seg != "" && seg != "." {
				curParts = append(curParts, seg)
			}
		}
	}

	pending := splitSymlinkTargetSegments(initialTarget)
	hops := 0
	const maxPendingSegments = 4096

	for len(pending) > 0 {
		seg := pending[0]
		pending = pending[1:]
		switch seg {
		case "", ".":
			continue
		case "..":
			if len(curParts) == 0 {
				return false
			}
			curParts = curParts[:len(curParts)-1]
		default:
			curParts = append(curParts, seg)
			cand := strings.Join(curParts, "/")
			if nextTarget, isLink := symlinks[cand]; isLink {
				if isForbiddenSymlinkTarget(nextTarget) {
					return false
				}
				hops++
				if hops > maxHops {
					return false
				}
				curParts = curParts[:len(curParts)-1]
				nextSegs := splitSymlinkTargetSegments(nextTarget)
				if len(nextSegs)+len(pending) > maxPendingSegments {
					return false
				}
				expanded := make([]string, 0, len(nextSegs)+len(pending))
				expanded = append(expanded, nextSegs...)
				expanded = append(expanded, pending...)
				pending = expanded
			}
		}
	}
	return true
}

// resolveDiskSymlinkPreserveMissingTail 解析磁盘上的符号链接/重解析点：
// 若目标存在则直接经 EvalSymlinks 核验；若为悬空软链（os.ErrNotExist），则从真实父目录出发逐段展开链式软链并保留缺失尾段，
// 任何非 ENOENT 错误、绝对目标、跳出 canonicalBase 或超跳数均 Fail-Closed 返回错误。
func resolveDiskSymlinkPreserveMissingTail(linkPath, canonicalBase string, maxHops int) (string, error) {
	if resolved, evalErr := filepath.EvalSymlinks(linkPath); evalErr == nil {
		return filepath.Clean(resolved), nil
	} else if !errors.Is(evalErr, os.ErrNotExist) {
		return "", evalErr
	}

	if maxHops <= 0 {
		maxHops = maxGitSymlinkHops
	}

	parentReal, err := filepath.EvalSymlinks(filepath.Dir(linkPath))
	if err != nil {
		return "", err
	}
	cur := filepath.Clean(parentReal)
	if !utility.IsPathWithinBase(cur, canonicalBase) {
		return "", fmt.Errorf("symlink parent %q outside clone root", cur)
	}

	initialTarget, err := os.Readlink(linkPath)
	if err != nil {
		return "", err
	}
	if isForbiddenSymlinkTarget(initialTarget) {
		return "", fmt.Errorf("forbidden symlink target %q", initialTarget)
	}

	pending := splitSymlinkTargetSegments(initialTarget)
	hops := 1
	const maxPendingSegments = 4096

	for len(pending) > 0 {
		seg := pending[0]
		pending = pending[1:]
		switch seg {
		case "", ".":
			continue
		case "..":
			parent := filepath.Dir(cur)
			if parent == cur || !utility.IsPathWithinBase(parent, canonicalBase) {
				return "", fmt.Errorf("symlink escapes clone root via parent traversal")
			}
			cur = parent
		default:
			next := filepath.Join(cur, seg)
			st, lErr := os.Lstat(next)
			if lErr != nil {
				if errors.Is(lErr, os.ErrNotExist) {
					cur = next
					continue
				}
				return "", lErr
			}
			if isSymlinkOrReparsePoint(next, st) {
				nextTarget, rErr := os.Readlink(next)
				if rErr != nil {
					return "", rErr
				}
				if isForbiddenSymlinkTarget(nextTarget) {
					return "", fmt.Errorf("forbidden chained symlink target %q", nextTarget)
				}
				hops++
				if hops > maxHops {
					return "", fmt.Errorf("symlink hop limit exceeded")
				}
				nextSegs := splitSymlinkTargetSegments(nextTarget)
				if len(nextSegs)+len(pending) > maxPendingSegments {
					return "", fmt.Errorf("symlink expansion limit exceeded")
				}
				expanded := make([]string, 0, len(nextSegs)+len(pending))
				expanded = append(expanded, nextSegs...)
				expanded = append(expanded, pending...)
				pending = expanded
				continue
			}
			cur = next
		}
	}

	if resolved, err := filepath.EvalSymlinks(cur); err == nil {
		cur = filepath.Clean(resolved)
	}
	return filepath.Clean(cur), nil
}

// isGitSymlinkTargetWithinRoot 校验位于 entrySlashPath 的符号链接目标 linkTarget 在任何中间跳转步骤中均不越出仓库根目录。
func isGitSymlinkTargetWithinRoot(entrySlashPath, linkTarget string) bool {
	if isForbiddenSymlinkTarget(linkTarget) {
		return false
	}

	normEntry := strings.TrimPrefix(path.Clean("/"+strings.ReplaceAll(entrySlashPath, `\`, "/")), "/")
	entryDir := path.Dir(normEntry)
	if entryDir == "." {
		entryDir = ""
	}

	depth := 0
	if entryDir != "" {
		for _, seg := range strings.Split(entryDir, "/") {
			if seg != "" && seg != "." {
				depth++
			}
		}
	}

	normTarget := strings.ReplaceAll(linkTarget, `\`, "/")
	for _, seg := range strings.Split(normTarget, "/") {
		switch seg {
		case "", ".":
			continue
		case "..":
			depth--
			if depth < 0 {
				return false
			}
		default:
			depth++
		}
	}
	return true
}

func finalizeClonedRepoMetadata(ctx context.Context, targetDir string) (headSHA, activeBranch, gitCommonDir string, err error) {
	if headOut, _, headErr := runSafeLocalCloneGit(ctx, targetDir, "--no-optional-locks", "rev-parse", "--verify", "HEAD"); headErr == nil {
		headSHA = strings.TrimSpace(headOut)
	}
	if branchOut, _, branchErr := runSafeLocalCloneGit(ctx, targetDir, "--no-optional-locks", "symbolic-ref", "--short", "-q", "HEAD"); branchErr == nil {
		activeBranch = strings.TrimSpace(branchOut)
	}

	commonOut, commonStderr, commonErr := runSafeLocalCloneGit(ctx, targetDir, "--no-optional-locks", "rev-parse", "--git-common-dir")
	if commonErr != nil {
		return "", "", "", contracts.WrapCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonProjectTempCloneFailed,
			commonErr,
			fmt.Sprintf("resolve git common dir failed: %s", sanitizeGitProgressLine(commonStderr)),
			nil,
		)
	}
	rawCommon := strings.TrimSpace(commonOut)
	if !filepath.IsAbs(rawCommon) {
		rawCommon = filepath.Join(targetDir, rawCommon)
	}
	gitCommonDir = filepath.Clean(rawCommon)
	if resolved, rErr := filepath.EvalSymlinks(gitCommonDir); rErr == nil {
		gitCommonDir = resolved
	}

	// 统一写入初始克隆基准引用 refs/remotes/origin/verdor-clone-base，
	// 使浅克隆、Tag 克隆与 detached 40 位 SHA 克隆在后续未推送提交检测中均以初始 HEAD 为已推送基线。
	if headSHA != "" {
		if _, refStderr, refErr := runSafeLocalCloneGit(ctx, targetDir, "update-ref", tempCloneBaseRefName, headSHA); refErr != nil {
			return "", "", "", contracts.WrapCodedError(
				contracts.ErrPreconditionFailed,
				contracts.ReasonProjectTempCloneFailed,
				refErr,
				fmt.Sprintf("write clone baseline ref failed: %s", sanitizeGitProgressLine(refStderr)),
				nil,
			)
		}
	}
	return headSHA, activeBranch, gitCommonDir, nil
}

func finalizeInspectFailClosed(ctx context.Context, res *contracts.TempCloneInspectResult) (*contracts.TempCloneInspectResult, error) {
	res.InspectFailed = true
	res.HasUnsavedChanges = true
	if ctx != nil && ctx.Err() != nil {
		return res, ctx.Err()
	}
	return res, nil
}

func countNonEmptyLines(output string) uint32 {
	var count uint32
	for _, line := range strings.Split(output, "\n") {
		if strings.TrimRight(line, "\r") != "" {
			count++
		}
	}
	return count
}

func computeDirectoryDiskUsageBytes(ctx context.Context, dir string) uint64 {
	var total uint64
	_ = filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if ctx != nil && ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			return nil
		}
		if d.Type()&os.ModeSymlink != 0 {
			return nil
		}
		if d.IsDir() {
			return nil
		}
		info, iErr := d.Info()
		if iErr != nil {
			return nil
		}
		if info.Mode().IsRegular() && info.Size() > 0 {
			total += uint64(info.Size())
		}
		return nil
	})
	return total
}
