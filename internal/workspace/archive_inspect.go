package workspace

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/VerdorAI/VerdorDaemon/internal/redact"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 导出归档只读轻量预检原语（design/0042）
// ==============================

// MainRepoStatus 表示直挂主仓（is_worktree == false）的轻量只读工作区状态摘要，
// 仅用于在归档确认弹窗阶段 3 温和提醒未提交改动，绝不阻断会话归档（design/0042 §1）。
type MainRepoStatus struct {
	CurrentBranch      string // 当前检出分支名（分离头指针或未知时为空）
	IsDirty            bool   // 是否存在未提交改动或未跟踪文件
	ChangedFileCount   uint32 // 已跟踪文件的修改/增删数量
	UntrackedFileCount uint32 // 未被 .gitignore 忽略的未跟踪文件数量
	StatusUnavailable  bool   // 目录不可达、非 Git 仓或探测超时时为 true（绝不阻断归档）
}

// WorktreeReadiness 表示受管工作树（is_worktree == true）的只读归档就绪度与风险评估结果，
// 供上层归档预检 RPC 展示阶段 4 风险明细与处置选项（design/0042 §2.1）。
type WorktreeReadiness struct {
	WorktreeBranch     string   // 工作树当前分支名称
	MainBranch         string   // 主仓库默认主分支名称
	AheadCount         int32    // 工作树相对主分支领先的提交数
	BehindCount        int32    // 工作树相对主分支落后的提交数
	IsDirty            bool     // 工作树是否存在未提交或未跟踪改动
	ChangedFileCount   uint32   // 已跟踪文件的修改/增删数量
	UntrackedFileCount uint32   // 未跟踪常规文件数量
	DirMissing         bool     // 工作树物理目录是否已缺失
	CanSnapshot        bool     // 是否具备安全捕获归档快照的条件
	RiskReasonCode     string   // 无法拍快照或存在高危项时的受控原因码（如 MISSING_DIR、MERGE_CONFLICT）
	RiskDetail         string   // 面向用户的脱敏风险补充说明
	SkippedEntries     []string // 超体积或受限而无法纳入补丁的跳过路径列表
}

// InspectMainRepoStatus 对直挂主仓执行只读轻量状态探测（内部施加 3s 超时）。
//
// 该函数仅运行 `git status --porcelain=v1 -z -b`，严格不修改索引、不写入对象库、不创建临时文件；
// 当目录不存在、非标准 Git 目录、超时或任意 Git 探测失败时一律返回 StatusUnavailable=true，
// 绝不返回错误阻断主项目对话归档（design/0042 §3.2 · BUG 0185 G1）。
func InspectMainRepoStatus(ctx context.Context, originPath string) MainRepoStatus {
	cleanPath := filepath.Clean(strings.TrimSpace(originPath))
	if cleanPath == "" || !filepath.IsAbs(cleanPath) {
		return MainRepoStatus{StatusUnavailable: true}
	}
	info, err := os.Stat(cleanPath)
	if err != nil || !info.IsDir() {
		return MainRepoStatus{StatusUnavailable: true}
	}
	if gitMeta, err := os.Lstat(filepath.Join(cleanPath, ".git")); err == nil && gitMeta.Mode()&os.ModeSymlink != 0 {
		return MainRepoStatus{StatusUnavailable: true}
	}

	inspectCtx, cancel := context.WithTimeout(ctx, archiveMainRepoInspectTimeout)
	defer cancel()

	g := archiveGit{ctx: inspectCtx, dir: cleanPath}
	out, err := g.gitQuiet("status", "--porcelain=v1", "-z", "-b")
	if err != nil {
		return MainRepoStatus{StatusUnavailable: true}
	}
	branch, changed, untracked := parsePorcelainV1Status(out)
	return MainRepoStatus{
		CurrentBranch:      branch,
		IsDirty:            changed > 0 || untracked > 0,
		ChangedFileCount:   changed,
		UntrackedFileCount: untracked,
		StatusUnavailable:  false,
	}
}

// InspectWorktreeReadiness 对受管工作树执行纯只读归档快照就绪度评估。
//
// 该函数绝不修改主仓或工作树索引、不写入对象、不创建永久 Ref，并严格遵守 `.gitignore` 规则，
// 不会将 `node_modules/`、`dist/`、`target/` 等正常忽略目录误判为脏文件或大文件风险；
// 遇缺失目录、Unborn HEAD、合并冲突、嵌套仓库、非常规文件、超 2 MiB 未跟踪/脏文件或超过 16 MiB
// 的补丁体积时，精确填写 CanSnapshot=false、RiskReasonCode、RiskDetail 与 SkippedEntries
// （design/0042 §3.2 · BUG 0185 G2/G4）。
func InspectWorktreeReadiness(ctx context.Context, originPath, worktreePath string) WorktreeReadiness {
	var res WorktreeReadiness

	cleanOrigin := filepath.Clean(strings.TrimSpace(originPath))
	cleanWT := filepath.Clean(strings.TrimSpace(worktreePath))
	if cleanWT == "" || !filepath.IsAbs(cleanWT) {
		res.RiskReasonCode = "GIT_ERROR"
		res.RiskDetail = "工作树路径无效"
		return res
	}

	inspectCtx, cancel := context.WithTimeout(ctx, archiveWorktreeInspectTimeout)
	defer cancel()

	// 1. 优先识别物理目录缺失。
	info, statErr := os.Stat(cleanWT)
	if errors.Is(statErr, os.ErrNotExist) {
		res.DirMissing = true
		res.CanSnapshot = false
		res.RiskReasonCode = "MISSING_DIR"
		res.RiskDetail = "工作树目录已不存在"
		if cleanOrigin != "" && filepath.IsAbs(cleanOrigin) {
			o := archiveGit{ctx: inspectCtx, dir: cleanOrigin}
			if oc, od, lerr := o.layout(); lerr == nil && oc == od {
				if mainBranch, _, merr := o.main(""); merr == nil {
					res.MainBranch = strings.ToValidUTF8(mainBranch, "?")
				}
			}
		}
		return res
	}
	if statErr != nil || !info.IsDir() {
		res.RiskReasonCode = "GIT_ERROR"
		res.RiskDetail = "工作树路径不可访问或不是有效目录"
		return res
	}

	g := archiveGit{ctx: inspectCtx, dir: cleanWT}
	o := archiveGit{ctx: inspectCtx, dir: cleanOrigin}

	// 2. 校验工作树与主仓 Git 布局。
	common, _, err := g.layout()
	if err != nil {
		res.RiskReasonCode = "GIT_ERROR"
		res.RiskDetail = archiveErrorDetail(err, "工作树 Git 元数据校验失败")
		return res
	}
	oc, od, err := o.layout()
	if err != nil || oc != common || od != oc {
		res.RiskReasonCode = "GIT_ERROR"
		res.RiskDetail = archiveErrorDetail(err, "工作树与源主仓库关联异常")
		return res
	}

	// 3. 采集基础分支、脏文件统计与主仓主分支信息（只读零写入）。
	if statusOut, serr := g.gitQuiet("status", "--porcelain=v1", "-z", "-b"); serr == nil {
		branch, changed, untracked := parsePorcelainV1Status(statusOut)
		res.WorktreeBranch = branch
		res.ChangedFileCount = changed
		res.UntrackedFileCount = untracked
		res.IsDirty = changed > 0 || untracked > 0
	}
	mainBranch, mainHead, mainErr := o.main("")
	if mainErr == nil {
		res.MainBranch = strings.ToValidUTF8(mainBranch, "?")
	}

	// 4. 检测未解决的合并/变基冲突态（纯只读读取索引，不触碰锁）。
	unmerged, err := g.unmergedPaths()
	if err != nil {
		res.RiskReasonCode = "GIT_ERROR"
		res.RiskDetail = archiveErrorDetail(err, "读取工作树索引状态失败")
		return res
	}
	if len(unmerged) > 0 {
		res.IsDirty = true
		res.CanSnapshot = false
		res.RiskReasonCode = "MERGE_CONFLICT"
		res.RiskDetail = fmt.Sprintf("工作树存在 %d 个未解决的合并冲突文件，无法生成完整代码快照", len(unmerged))
		if headCommit, herr := g.gitQuiet("rev-parse", "--verify", "HEAD^{commit}"); herr == nil {
			populateInspectAheadBehind(g, headCommit, mainHead, &res)
		}
		return res
	}

	// 5. 检测尚无首次提交的空仓（Unborn HEAD）。
	headCommit, headErr := g.gitQuiet("rev-parse", "--verify", "HEAD^{commit}")
	if headErr != nil {
		if unborn, branch := g.isUnbornHead(); unborn {
			if res.WorktreeBranch == "" && branch != "" {
				res.WorktreeBranch = branch
			}
			res.CanSnapshot = false
			res.RiskReasonCode = "UNBORN_HEAD"
			res.RiskDetail = "工作树尚未产生首次提交，无法生成标准代码快照"
			return res
		}
		res.RiskReasonCode = "GIT_ERROR"
		res.RiskDetail = archiveErrorDetail(headErr, "无法读取工作树当前提交")
		return res
	}

	// 6. 计算领先/落后提交与共同祖先（孤儿分支安全降级为空 mergeBase，不报错）。
	mergeBase := ""
	if mainHead != "" {
		if base, berr := g.gitQuiet("merge-base", headCommit, mainHead); berr == nil {
			mergeBase = base
		}
	}
	populateInspectAheadBehind(g, headCommit, mainHead, &res)

	// 7. 只读扫描未忽略的工作区修改与未跟踪条目（严格遵守 .gitignore，零误判构建缓存目录）。
	othersRaw, err := g.gitQuiet("ls-files", "-z", "--others", "--exclude-standard")
	if err != nil {
		res.RiskReasonCode = "GIT_ERROR"
		res.RiskDetail = archiveErrorDetail(err, "扫描工作树未跟踪文件失败")
		return res
	}
	modifiedRaw, err := g.gitQuiet("ls-files", "-z", "--modified")
	if err != nil {
		res.RiskReasonCode = "GIT_ERROR"
		res.RiskDetail = archiveErrorDetail(err, "扫描工作树已修改文件失败")
		return res
	}

	root, err := os.OpenRoot(cleanWT)
	if err != nil {
		res.RiskReasonCode = "GIT_ERROR"
		res.RiskDetail = archiveErrorDetail(err, "无法打开工作树目录")
		return res
	}
	defer root.Close()

	var (
		nestedEntries      []string
		unsupportedEntries []string
		largeFileEntries   []string
		untrackedCount     uint32
		untrackedBytes     int64
		hasUnstagedMod     bool
		hasUntrackedReg    bool
		seenPath           = make(map[string]struct{})
	)
	inspectEntry := func(name string, isUntracked bool) {
		if name == "" {
			return
		}
		if _, dup := seenPath[name]; dup {
			return
		}
		seenPath[name] = struct{}{}
		if isUntracked {
			untrackedCount++
		} else {
			hasUnstagedMod = true
		}

		if !utf8.ValidString(name) || !filepath.IsLocal(name) || hasGitMetadataSegment(name) {
			unsupportedEntries = append(unsupportedEntries, strings.ToValidUTF8(name, "?"))
			return
		}
		if strings.HasSuffix(name, "/") {
			nestedEntries = append(nestedEntries, name)
			return
		}
		if err := validateNoSymlinkParents(root, name); err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				unsupportedEntries = append(unsupportedEntries, name)
				return
			}
		}
		st, lerr := root.Lstat(name)
		switch {
		case errors.Is(lerr, os.ErrNotExist):
			return
		case lerr != nil:
			unsupportedEntries = append(unsupportedEntries, name)
			return
		case !st.Mode().IsRegular():
			unsupportedEntries = append(unsupportedEntries, name)
			return
		case st.Size() > archiveFileLimit:
			largeFileEntries = append(largeFileEntries, name)
			return
		default:
			if isUntracked {
				hasUntrackedReg = true
				untrackedBytes += st.Size()
			}
		}
	}

	for name := range strings.SplitSeq(othersRaw, "\x00") {
		inspectEntry(name, true)
	}
	for name := range strings.SplitSeq(modifiedRaw, "\x00") {
		inspectEntry(name, false)
	}
	res.UntrackedFileCount = untrackedCount
	if untrackedCount > 0 || hasUnstagedMod {
		res.IsDirty = true
	}

	allSkipped := make([]string, 0, len(nestedEntries)+len(unsupportedEntries)+len(largeFileEntries))
	allSkipped = append(allSkipped, nestedEntries...)
	allSkipped = append(allSkipped, unsupportedEntries...)
	allSkipped = append(allSkipped, largeFileEntries...)
	if len(allSkipped) > 0 {
		res.IsDirty = true
		res.CanSnapshot = false
		res.SkippedEntries = allSkipped
		switch {
		case len(nestedEntries) > 0:
			res.RiskReasonCode = "NESTED_REPO"
			res.RiskDetail = fmt.Sprintf("工作树包含 %d 个未跟踪的嵌套 Git 仓库，无法生成完整代码快照", len(nestedEntries))
		case len(unsupportedEntries) > 0:
			res.RiskReasonCode = "UNSUPPORTED_FILE"
			res.RiskDetail = fmt.Sprintf("工作树包含 %d 个符号链接或非常规文件，无法生成完整代码快照", len(unsupportedEntries))
		default:
			res.RiskReasonCode = "SKIPPED_LARGE_FILES"
			res.RiskDetail = fmt.Sprintf("工作树包含 %d 个超过 2 MiB 的大文件，无法生成完整代码快照", len(largeFileEntries))
		}
		return res
	}

	// 8. 纯只读流式估算三段补丁体积，校验是否超过 16 MiB 上限（零对象写入、零大内存占用）。
	budget := archivePatchLimit
	diffBaseArgs := []string{
		"diff", "--binary", "--full-index", "--no-renames",
		"--no-ext-diff", "--no-textconv", "--no-color",
		"--src-prefix=a/", "--dst-prefix=b/",
	}
	if mergeBase != "" && mergeBase != headCommit {
		args := append(append([]string(nil), diffBaseArgs...), mergeBase, headCommit, "--")
		n, overflow, derr := g.measureOutput(budget, args...)
		if overflow {
			res.CanSnapshot = false
			res.RiskReasonCode = "PATCH_TOO_LARGE"
			res.RiskDetail = "提交差异体积超过 16 MiB 快照上限，无法生成完整代码快照"
			return res
		}
		if derr != nil {
			res.CanSnapshot = false
			res.RiskReasonCode = "GIT_ERROR"
			res.RiskDetail = archiveErrorDetail(derr, "估算提交差异体积失败")
			return res
		}
		budget -= n
	}

	workArgs := append(append([]string(nil), diffBaseArgs...), headCommit, "--")
	workTrackedBytes, overflow, derr := g.measureOutput(budget, workArgs...)
	if overflow {
		res.CanSnapshot = false
		res.RiskReasonCode = "PATCH_TOO_LARGE"
		res.RiskDetail = "工作区改动体积超过 16 MiB 快照上限，无法生成完整代码快照"
		return res
	}
	if derr != nil {
		res.CanSnapshot = false
		res.RiskReasonCode = "GIT_ERROR"
		res.RiskDetail = archiveErrorDetail(derr, "估算工作区差异体积失败")
		return res
	}
	budget -= workTrackedBytes

	if untrackedBytes > int64(budget) {
		res.CanSnapshot = false
		res.RiskReasonCode = "PATCH_TOO_LARGE"
		res.RiskDetail = "未跟踪文件累计体积超过 16 MiB 快照上限，无法生成完整代码快照"
		return res
	}
	budget -= int(untrackedBytes)

	// 仅当索引与工作区存在差异时，CaptureArchiveRepo 才会独立占用 p[2]（HEAD..index）预算。
	if hasUnstagedMod || hasUntrackedReg {
		cachedArgs := append(append([]string(nil), diffBaseArgs...), "--cached", headCommit, "--")
		_, overflow, derr := g.measureOutput(budget, cachedArgs...)
		if overflow {
			res.CanSnapshot = false
			res.RiskReasonCode = "PATCH_TOO_LARGE"
			res.RiskDetail = "工作区与暂存区差异总计超过 16 MiB 快照上限，无法生成完整代码快照"
			return res
		}
		if derr != nil {
			res.CanSnapshot = false
			res.RiskReasonCode = "GIT_ERROR"
			res.RiskDetail = archiveErrorDetail(derr, "估算暂存区差异体积失败")
			return res
		}
	}

	res.CanSnapshot = true
	return res
}

// ==============================
// 私有只读探测解析与流式计数辅助
// ==============================

type archiveByteCounter struct {
	limit    int
	count    int
	overflow bool
}

// Write 实现 [io.Writer]，累加命令输出字节并在超过限制时触发 [ArchiveErrPatchTooLarge] 中止子进程。
func (c *archiveByteCounter) Write(p []byte) (int, error) {
	if c.count+len(p) > c.limit {
		c.overflow = true
		return 0, &ArchiveSnapshotError{
			Kind:   ArchiveErrPatchTooLarge,
			Detail: "archive git output exceeds 16 MiB",
			Err:    errors.New("archive git output exceeds 16 MiB"),
		}
	}
	c.count += len(p)
	return len(p), nil
}

// measureOutput 流式统计只读 git 命令的标准输出字节数，超出 limit 时立即中止子进程并返回 overflow=true。
func (g archiveGit) measureOutput(limit int, args ...string) (int, bool, error) {
	if limit < 0 {
		return 0, true, nil
	}
	cmd := utility.NewHiddenCommandContext(g.ctx, "git", append(archiveGitBaseOptions(), args...)...)
	cmd.WaitDelay = time.Second
	cmd.Dir = g.dir
	cmd.Env = g.buildEnv()
	counter := archiveByteCounter{limit: limit}
	stderr := boundedBuffer{limit: archiveStderrLimit}
	cmd.Stdout = &counter
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		if counter.overflow {
			return counter.count, true, nil
		}
		detail := redact.SanitizeFallbackDetail(stderr.String())
		if g.ctx.Err() != nil {
			return counter.count, false, classifyArchiveContextErr(g.ctx.Err())
		}
		subcmd := ""
		if len(args) > 0 {
			subcmd = args[0]
		}
		return counter.count, false, &ArchiveSnapshotError{
			Kind:   ArchiveErrFailed,
			Detail: detail,
			Err:    fmt.Errorf("archive git %s: %w", subcmd, err),
		}
	}
	return counter.count, false, nil
}

func populateInspectAheadBehind(g archiveGit, headCommit, mainHead string, res *WorktreeReadiness) {
	if mainHead != "" {
		if counts, err := g.gitQuiet("rev-list", "--left-right", "--count", headCommit+"..."+mainHead); err == nil {
			_, _ = fmt.Sscan(counts, &res.AheadCount, &res.BehindCount)
		}
		return
	}
	if countStr, err := g.gitQuiet("rev-list", "--count", headCommit); err == nil {
		_, _ = fmt.Sscan(countStr, &res.AheadCount)
	}
}

func parsePorcelainV1Status(raw string) (branch string, changed uint32, untracked uint32) {
	entries := strings.Split(raw, "\x00")
	for i := 0; i < len(entries); i++ {
		rec := entries[i]
		if rec == "" {
			continue
		}
		if i == 0 && strings.HasPrefix(rec, "## ") {
			branch = parsePorcelainV1BranchHeader(rec)
			continue
		}
		if len(rec) < 3 {
			continue
		}
		xy := rec[:2]
		if xy == "!!" {
			continue
		}
		if xy == "??" {
			untracked++
			continue
		}
		changed++
		// porcelain=v1 -z 对重命名/复制条目紧随一条 ORIG_PATH 记录，需跳过避免重复计数。
		if xy[0] == 'R' || xy[0] == 'C' || xy[1] == 'R' || xy[1] == 'C' {
			i++
		}
	}
	return branch, changed, untracked
}

func parsePorcelainV1BranchHeader(header string) string {
	s := strings.TrimPrefix(header, "## ")
	s = strings.TrimSpace(s)
	switch {
	case s == "" || s == "HEAD (no branch)" || strings.HasPrefix(s, "HEAD ("):
		return ""
	case strings.HasPrefix(s, "No commits yet on "):
		s = strings.TrimPrefix(s, "No commits yet on ")
	case strings.HasPrefix(s, "Initial commit on "):
		s = strings.TrimPrefix(s, "Initial commit on ")
	}
	if idx := strings.Index(s, "..."); idx >= 0 {
		s = s[:idx]
	}
	return strings.ToValidUTF8(strings.TrimSpace(s), "?")
}

func archiveErrorDetail(err error, fallback string) string {
	if err == nil {
		return fallback
	}
	var snapErr *ArchiveSnapshotError
	if errors.As(err, &snapErr) && strings.TrimSpace(snapErr.Detail) != "" {
		return snapErr.Detail
	}
	if detail := redact.SanitizeFallbackDetail(err.Error()); detail != "" {
		return detail
	}
	return fallback
}
