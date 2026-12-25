package workspace

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

const (
	gitCompareDefaultMaxCommits = 30
	gitCompareHardMaxCommits    = 100
)

// ==============================
// 导出 Git 引用三点对比只读入口
// ==============================

// GitRefComparison 描述授权工作区 Git 仓库内两个引用（`baseRef...headRef`）之间的只读对比结果（design/0078 v2）。
type GitRefComparison struct {
	BaseRef        string                        // 规范化后的基线引用名称
	HeadRef        string                        // 规范化后的目标引用名称（空时默认 "HEAD"）
	AheadCount     uint32                        // headRef 相对共同祖先领先的提交数
	BehindCount    uint32                        // headRef 相对 baseRef 落后的提交数
	Commits        []*corev1.GitCommitSummary    // baseRef..headRef 区间内的提交摘要列表（排除 refs/verdor/*）
	Files          []*corev1.GitCommitFileChange // baseRef...headRef 三点差异变更文件清单（上限 500 项）
	FilesTruncated bool                          // 变更文件数超过 500 项时置为 true
}

// CompareGitRefs 在指定工作区所属 Git 仓库内以 `--no-optional-locks` 只读对比 `baseRef...headRef`，
// 返回落后/领先提交计数、`baseRef..headRef` 提交摘要列表（上限 maxCommits，默认 30、上限 100）
// 以及 `baseRef...headRef` 变更文件清单（上限 500 项，超出时置 FilesTruncated=true）。
//
// 当 headRef 为空时默认使用 `"HEAD"`；严格拦截 `-` 前缀选项注入与 `refs/verdor/*` 内部归档快照引用
// （命中受保护命名空间返回 [contracts.ErrPermissionDenied] + [contracts.ReasonPluginGitRefForbidden]）。
func (m *Manager) CompareGitRefs(
	ctx context.Context,
	workspaceRoot, baseRef, headRef string,
	maxCommits uint32,
) (*GitRefComparison, error) {
	if strings.TrimSpace(workspaceRoot) == "" {
		return nil, fmt.Errorf("%w: workspace_root is required", contracts.ErrInvalidArgument)
	}
	cleanBase, err := validateCompareRefInput(baseRef, false)
	if err != nil {
		return nil, err
	}
	cleanHead, err := validateCompareRefInput(headRef, true)
	if err != nil {
		return nil, err
	}
	limit := normalizeCompareMaxCommits(maxCommits)

	root, err := m.ValidateRoot(ctx, workspaceRoot)
	if err != nil {
		return nil, err
	}
	ok, topLevel := m.isGitRepoCached(ctx, root)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !ok {
		return nil, newNotGitRepoError(root)
	}
	if topLevel == "" {
		topLevel = root
	}

	headCommit, err := readHeadCommit(ctx, topLevel)
	if err != nil {
		return nil, err
	}

	// 1. git rev-list --left-right --count <baseRef>...<headRef> 获取 behind / ahead。
	symRange := cleanBase + "..." + cleanHead
	countOut, countStderr, err := runGitRead(ctx, topLevel, "rev-list", "--left-right", "--count", symRange, "--")
	if err != nil {
		return nil, mapCompareGitRefError(err, countStderr, cleanBase, cleanHead)
	}
	behindCount, aheadCount, err := parseRevListLeftRightCount(countOut)
	if err != nil {
		return nil, err
	}

	// 2. git log 读取 <baseRef>..<headRef> 提交摘要列表（排除 refs/verdor/* 装饰）。
	var commits []*corev1.GitCommitSummary
	if aheadCount > 0 && limit > 0 {
		logOut, logStderr, logErr := runGitRead(
			ctx,
			topLevel,
			"log",
			"--topo-order",
			"-n"+strconv.FormatUint(uint64(limit), 10),
			"--decorate=full",
			"--decorate-refs-exclude="+gitHiddenRefExclude,
			"--format="+gitLogRecordFormat,
			cleanBase+".."+cleanHead,
			"--",
		)
		if logErr != nil {
			return nil, mapCompareGitRefError(logErr, logStderr, cleanBase, cleanHead)
		}
		commits, _ = parseGitLogRecords(logOut, headCommit, int(limit))
	}

	// 3. git diff --find-renames --name-status / --numstat <baseRef>...<headRef> 解析变更文件清单（上限 500 项）。
	nsOut, nsStderr, err := runGitRead(
		ctx,
		topLevel,
		"diff",
		"--find-renames",
		"--no-ext-diff",
		"--no-textconv",
		"--no-color",
		"--name-status",
		"-z",
		symRange,
		"--",
	)
	if err != nil {
		return nil, fmt.Errorf("git diff name-status failed: %w (%s)", err, strings.TrimSpace(nsStderr))
	}
	files, filesTruncated := parseGitCommitNameStatusZ(nsOut, gitHistoryMaxDetailFiles)

	if len(files) > 0 {
		numOut, numStderr, numErr := runGitRead(
			ctx,
			topLevel,
			"diff",
			"--find-renames",
			"--no-ext-diff",
			"--no-textconv",
			"--no-color",
			"--numstat",
			"-z",
			symRange,
			"--",
		)
		if numErr != nil {
			return nil, fmt.Errorf("git diff numstat failed: %w (%s)", numErr, strings.TrimSpace(numStderr))
		}
		stats := parseGitNumstatZ(numOut, "")
		for _, ch := range files {
			if st, ok := stats[ch.Path]; ok {
				ch.Additions = st.additions
				ch.Deletions = st.deletions
				ch.IsBinary = st.isBinary
				ch.HasStats = true
			}
		}
	}

	return &GitRefComparison{
		BaseRef:        cleanBase,
		HeadRef:        cleanHead,
		AheadCount:     aheadCount,
		BehindCount:    behindCount,
		Commits:        commits,
		Files:          files,
		FilesTruncated: filesTruncated,
	}, nil
}

// ==============================
// 私有引用校验与计数解析辅助
// ==============================

func normalizeCompareMaxCommits(raw uint32) uint32 {
	if raw == 0 {
		return gitCompareDefaultMaxCommits
	}
	if raw > gitCompareHardMaxCommits {
		return gitCompareHardMaxCommits
	}
	return raw
}

func isProtectedVerdorRef(raw string) bool {
	lower := strings.ToLower(strings.TrimSpace(raw))
	return lower == "refs/verdor" ||
		strings.HasPrefix(lower, "refs/verdor/") ||
		strings.HasPrefix(lower, "verdor/") ||
		strings.Contains(lower, "refs/verdor")
}

func validateCompareRefInput(raw string, defaultHead bool) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		if defaultHead {
			return "HEAD", nil
		}
		return "", fmt.Errorf("%w: base_ref is required", contracts.ErrInvalidArgument)
	}
	if isProtectedVerdorRef(trimmed) {
		return "", contracts.NewCodedError(
			contracts.ErrPermissionDenied,
			contracts.ReasonPluginGitRefForbidden,
			fmt.Sprintf("git ref %q targets protected internal snapshot namespace", trimmed),
			nil,
		)
	}
	return validateRefFilterInput(trimmed)
}

func parseRevListLeftRightCount(output string) (behind uint32, ahead uint32, err error) {
	fields := strings.Fields(strings.TrimSpace(output))
	if len(fields) != 2 {
		return 0, 0, fmt.Errorf("unexpected git rev-list --left-right --count output %q", strings.TrimSpace(output))
	}
	b, errB := strconv.ParseUint(fields[0], 10, 32)
	a, errA := strconv.ParseUint(fields[1], 10, 32)
	if errB != nil || errA != nil {
		return 0, 0, fmt.Errorf("parse git rev-list count %q: %v %v", strings.TrimSpace(output), errB, errA)
	}
	return uint32(b), uint32(a), nil
}

func mapCompareGitRefError(err error, stderr, baseRef, headRef string) error {
	msg := strings.TrimSpace(stderr)
	lower := strings.ToLower(msg)
	if strings.Contains(lower, "unknown revision") || strings.Contains(lower, "ambiguous argument") || strings.Contains(lower, "bad revision") || strings.Contains(lower, "not a valid object") {
		ref := baseRef + "..." + headRef
		return contracts.WrapCodedError(
			contracts.ErrNotFound,
			contracts.ReasonGitBranchNotFound,
			err,
			fmt.Sprintf("git ref %q not found (%s)", ref, msg),
			map[string]string{"branch": ref},
		)
	}
	return fmt.Errorf("git compare refs failed: %w (%s)", err, msg)
}
