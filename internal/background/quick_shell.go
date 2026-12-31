package background

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/rpcerr"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 导出快捷终端执行（Quick Shell）gRPC 处理器与契约适配器（design/0104）
// ==============================

const (
	defaultQuickShellCols = 100
	defaultQuickShellRows = 24
	quickShellTaskKind    = "user_quick_shell"
)

// SetQuickShellScopeResolver 注入跨层快捷终端作用域与目录边界授权解析器。
func (m *BackgroundManager) SetQuickShellScopeResolver(resolver contracts.QuickShellScopeResolver) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.quickShellScopeResolver = resolver
	m.mu.Unlock()
}

// SetQuickShellExitHook 注册快捷终端退出后的异步通知钩子（design/0104）。
func (m *BackgroundManager) SetQuickShellExitHook(hook contracts.QuickShellExitHook) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.quickShellExitHook = hook
	m.mu.Unlock()
}

// QuickShellRunner 返回实现 [contracts.QuickShellRunner] 的薄适配器，
// 避免 RunQuickShell 与 [corev1.BackgroundServiceServer] 同名 gRPC 方法签名冲突。
func (m *BackgroundManager) QuickShellRunner() contracts.QuickShellRunner {
	return &quickShellRunnerAdapter{mgr: m}
}

// RunQuickShell 实现 [corev1.BackgroundServiceServer.RunQuickShell]，
// 用于代码块一键运行与工作区快捷命令启动单命令 PTY，并以 x-verdor-client-id 初始化视口归属（P0-10）。
func (m *BackgroundManager) RunQuickShell(ctx context.Context, req *corev1.RunQuickShellRequest) (*corev1.RunQuickShellResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	summary, err := m.runQuickShellSpec(ctx, contracts.QuickShellSpec{
		SessionID:        strings.TrimSpace(req.GetSessionId()),
		WorkspaceRoot:    strings.TrimSpace(req.GetWorkspaceRoot()),
		WorkingDir:       strings.TrimSpace(req.GetWorkingDir()),
		Command:          req.GetCommand(),
		ShellHint:        strings.TrimSpace(req.GetShellHint()),
		Source:           req.GetSource(),
		SourceMessageID:  strings.TrimSpace(req.GetSourceMessageId()),
		SourceBlockIndex: req.GetSourceBlockIndex(),
		Cols:             req.GetCols(),
		Rows:             req.GetRows(),
		ClientID:         extractClientID(ctx),
	})
	if err != nil {
		return nil, rpcerr.ToStatus(ctx, err)
	}
	return &corev1.RunQuickShellResponse{Task: summary}, nil
}

// GetQuickShellTranscript 实现 [corev1.BackgroundServiceServer.GetQuickShellTranscript]，
// 支持按行区间、尾部行数与 grep（坏正则自动回退字面子串）分段读取洁净 UTF-8 溯源文本。
func (m *BackgroundManager) GetQuickShellTranscript(ctx context.Context, req *corev1.GetQuickShellTranscriptRequest) (*corev1.GetQuickShellTranscriptResponse, error) {
	if req == nil || strings.TrimSpace(req.GetTaskId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "task_id is required")
	}
	page, err := m.readQuickShellTranscriptOpts(ctx, "", strings.TrimSpace(req.GetTaskId()), false, transcriptReadOpts{
		startLine:    req.GetStartLine(),
		endLine:      req.GetEndLine(),
		tailLines:    req.GetTailLines(),
		grep:         req.GetGrep(),
		contextLines: req.GetContextLines(),
		maxBytes:     req.GetMaxBytes(),
	})
	if err != nil {
		return nil, rpcerr.ToStatus(ctx, err)
	}
	return &corev1.GetQuickShellTranscriptResponse{
		TaskId:                page.TaskID,
		Content:               page.Content,
		StartLine:             page.StartLine,
		EndLine:               page.EndLine,
		TotalLines:            page.TotalLines,
		TotalBytes:            page.TotalBytes,
		Truncated:             page.Truncated,
		RawLogRolled:          page.RawLogRolled,
		BinaryOmitted:         page.BinaryOmitted,
		TranscriptDisplayPath: page.TranscriptDisplayPath,
	}, nil
}

// GetQuickShellExcerpt 构建用于卡片预览或 AI 续答回喂的 25%/75% 头尾截断洁净摘录（design/0104）。
func (m *BackgroundManager) GetQuickShellExcerpt(ctx context.Context, sessionID, taskID string, maxBytes, maxLines int) (*contracts.QuickShellExcerpt, error) {
	tid := strings.TrimSpace(taskID)
	if tid == "" {
		return nil, fmt.Errorf("%w: task_id is required", contracts.ErrInvalidArgument)
	}
	sid := strings.TrimSpace(sessionID)
	task, summary, logRelPath, err := m.resolveQuickShellTask(ctx, tid)
	if err != nil {
		return nil, err
	}
	if sid != "" && strings.TrimSpace(summary.GetSessionId()) != sid {
		return nil, contracts.NewCodedError(
			contracts.ErrPermissionDenied,
			contracts.ReasonPermissionDenied,
			"quick shell task does not belong to current session",
			nil,
		)
	}
	if task != nil {
		return m.buildQuickShellExcerptForTask(ctx, task, summary, maxBytes, maxLines)
	}
	return m.buildQuickShellExcerptFromDisk(summary, logRelPath, maxBytes, maxLines)
}

// ReadQuickShellTranscript 分页或按 grep 条件读取完整洁净 .txt 溯源文本（供 MCP 工具与内部调用）。
func (m *BackgroundManager) ReadQuickShellTranscript(ctx context.Context, q contracts.QuickShellTranscriptQuery) (*contracts.QuickShellTranscriptPage, error) {
	tid := strings.TrimSpace(q.TaskID)
	if tid == "" {
		return nil, fmt.Errorf("%w: task_id is required", contracts.ErrInvalidArgument)
	}
	return m.readQuickShellTranscriptOpts(ctx, strings.TrimSpace(q.SessionID), tid, q.EnforceSID, transcriptReadOpts{
		startLine: q.StartLine,
		lineCount: q.LineCount,
		grep:      q.Grep,
		maxBytes:  q.MaxBytes,
	})
}

// GetQuickShellSummary 读取指定快捷终端任务的最新摘要（内存实时态优先、回退 SQLite 仓储）。
func (m *BackgroundManager) GetQuickShellSummary(ctx context.Context, taskID string) (*corev1.BackgroundTaskSummary, error) {
	tid := strings.TrimSpace(taskID)
	if tid == "" {
		return nil, fmt.Errorf("%w: task_id is required", contracts.ErrInvalidArgument)
	}
	_, summary, _, err := m.resolveQuickShellTask(ctx, tid)
	return summary, err
}

// ==============================
// 私有快捷终端执行引擎、跨平台 Shell 构造与溯源读取
// ==============================

type quickShellRunnerAdapter struct {
	mgr *BackgroundManager
}

var _ contracts.QuickShellRunner = (*quickShellRunnerAdapter)(nil)

func (a *quickShellRunnerAdapter) RunQuickShell(ctx context.Context, spec contracts.QuickShellSpec) (*corev1.BackgroundTaskSummary, error) {
	return a.mgr.runQuickShellSpec(ctx, spec)
}

func (a *quickShellRunnerAdapter) GetQuickShellExcerpt(ctx context.Context, sessionID, taskID string, maxBytes, maxLines int) (*contracts.QuickShellExcerpt, error) {
	return a.mgr.GetQuickShellExcerpt(ctx, sessionID, taskID, maxBytes, maxLines)
}

func (a *quickShellRunnerAdapter) ReadQuickShellTranscript(ctx context.Context, q contracts.QuickShellTranscriptQuery) (*contracts.QuickShellTranscriptPage, error) {
	return a.mgr.ReadQuickShellTranscript(ctx, q)
}

func (a *quickShellRunnerAdapter) GetQuickShellSummary(ctx context.Context, taskID string) (*corev1.BackgroundTaskSummary, error) {
	return a.mgr.GetQuickShellSummary(ctx, taskID)
}

func (a *quickShellRunnerAdapter) SetQuickShellExitHook(hook contracts.QuickShellExitHook) {
	a.mgr.SetQuickShellExitHook(hook)
}

func (m *BackgroundManager) runQuickShellSpec(ctx context.Context, spec contracts.QuickShellSpec) (*corev1.BackgroundTaskSummary, error) {
	if m == nil {
		return nil, fmt.Errorf("%w: background manager is nil", contracts.ErrPreconditionFailed)
	}

	rawCmd := spec.Command
	if strings.TrimSpace(rawCmd) == "" {
		return nil, contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonQuickShellEmptyCommand,
			"quick shell command must not be empty",
			nil,
		)
	}
	if len(rawCmd) > contracts.QuickShellMaxCommandBytes {
		return nil, contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonQuickShellCommandTooLarge,
			fmt.Sprintf("quick shell command exceeds %d bytes limit", contracts.QuickShellMaxCommandBytes),
			nil,
		)
	}

	scope, err := m.resolveQuickShellScope(ctx, spec)
	if err != nil {
		return nil, err
	}

	releaseSlot, err := m.reserveQuickShellConcurrencySlot(scope.SessionID)
	if err != nil {
		return nil, err
	}
	defer releaseSlot()

	execPath, args, tempScriptPath, err := m.buildQuickShellExecSpec(rawCmd, spec.ShellHint)
	if err != nil {
		return nil, err
	}

	cols := spec.Cols
	if cols == 0 {
		cols = defaultQuickShellCols
	}
	rows := spec.Rows
	if rows == 0 {
		rows = defaultQuickShellRows
	}

	displayCommand := m.sanitizePlainText(scope.SessionID, rawCmd)
	title := formatQuickShellTitle(displayCommand)

	task, err := m.spawnPtyTask(spawnSpec{
		scope:            scope.Scope,
		category:         corev1.TaskCategory_TASK_CATEGORY_USER_QUICK_SHELL,
		sourceEngine:     "local",
		sessionID:        scope.SessionID,
		workspaceRoot:    scope.WorkspaceRoot,
		workingDir:       scope.WorkingDir,
		command:          execPath,
		displayCommand:   displayCommand,
		args:             args,
		cols:             cols,
		rows:             rows,
		title:            title,
		kind:             quickShellTaskKind,
		initialOwner:     strings.TrimSpace(spec.ClientID),
		quickShellSource: spec.Source,
		sourceMessageID:  strings.TrimSpace(spec.SourceMessageID),
		sourceBlockIndex: spec.SourceBlockIndex,
		tempScriptPath:   tempScriptPath,
	})
	if err != nil {
		if tempScriptPath != "" {
			_ = os.Remove(tempScriptPath)
		}
		return nil, fmt.Errorf("start quick shell task: %w", err)
	}

	return task.summary(), nil
}

func (m *BackgroundManager) resolveQuickShellScope(ctx context.Context, spec contracts.QuickShellSpec) (*contracts.QuickShellScope, error) {
	if resolver := m.getQuickShellScopeResolver(); resolver != nil {
		scope, err := resolver.ResolveQuickShellScope(ctx, spec.SessionID, spec.WorkspaceRoot, spec.WorkingDir)
		if err != nil {
			return nil, err
		}
		if scope == nil || !scope.AllowWrite {
			return nil, contracts.NewCodedError(
				contracts.ErrPreconditionFailed,
				contracts.ReasonQuickShellInvalidCWD,
				"quick shell target scope does not allow execution",
				nil,
			)
		}
		if err := validateQuickShellWorkingDir(scope.WorkingDir); err != nil {
			return nil, err
		}
		return scope, nil
	}

	wsRoot := strings.TrimSpace(spec.WorkspaceRoot)
	workDir := strings.TrimSpace(spec.WorkingDir)
	if workDir == "" {
		workDir = wsRoot
	}
	if workDir == "" {
		if home := utility.ResolveCanonicalHomeDir(m.homeDir); home != "" {
			workDir = home
		} else {
			workDir, _ = os.Getwd()
		}
	}
	if err := validateQuickShellWorkingDir(workDir); err != nil {
		return nil, err
	}
	absWorkDir, err := filepath.Abs(workDir)
	if err != nil {
		return nil, contracts.NewCodedError(contracts.ErrInvalidArgument, contracts.ReasonQuickShellInvalidCWD, "invalid quick shell working_dir", nil)
	}
	if wsRoot == "" {
		wsRoot = absWorkDir
	} else if absWS, err := filepath.Abs(wsRoot); err == nil {
		wsRoot = absWS
	}

	taskScope := corev1.TaskScope_TASK_SCOPE_WORKSPACE
	if strings.TrimSpace(spec.SessionID) != "" {
		taskScope = corev1.TaskScope_TASK_SCOPE_SESSION
	}
	return &contracts.QuickShellScope{
		SessionID:     strings.TrimSpace(spec.SessionID),
		WorkspaceRoot: wsRoot,
		WorkingDir:    absWorkDir,
		Scope:         taskScope,
		AllowWrite:    true,
	}, nil
}

func validateQuickShellWorkingDir(dir string) error {
	cleaned := strings.TrimSpace(dir)
	if cleaned == "" {
		return contracts.NewCodedError(contracts.ErrInvalidArgument, contracts.ReasonQuickShellInvalidCWD, "working directory is required", nil)
	}
	info, err := os.Lstat(cleaned)
	if err != nil {
		return contracts.NewCodedError(contracts.ErrInvalidArgument, contracts.ReasonQuickShellInvalidCWD, fmt.Sprintf("working directory unavailable: %v", err), nil)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return contracts.NewCodedError(contracts.ErrInvalidArgument, contracts.ReasonQuickShellInvalidCWD, "working directory must not be a symlink", nil)
	}
	if !info.IsDir() {
		return contracts.NewCodedError(contracts.ErrInvalidArgument, contracts.ReasonQuickShellInvalidCWD, "working directory is not a directory", nil)
	}
	return nil
}

func (m *BackgroundManager) reserveQuickShellConcurrencySlot(sessionID string) (func(), error) {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return func() {}, nil
	}

	m.quickShellConcMu.Lock()
	activeCount := m.quickShellInFlight[sid]
	m.mu.RLock()
	for _, t := range m.tasks {
		if t != nil && t.sessionID == sid && t.category == corev1.TaskCategory_TASK_CATEGORY_USER_QUICK_SHELL && IsTaskStatusActive(t.currentStatus()) {
			activeCount++
		}
	}
	m.mu.RUnlock()

	if activeCount >= contracts.QuickShellMaxConcurrentPerSession {
		m.quickShellConcMu.Unlock()
		return nil, contracts.NewCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonQuickShellConcurrencyLimit,
			fmt.Sprintf("session %q reached maximum %d concurrent quick shell tasks", sid, contracts.QuickShellMaxConcurrentPerSession),
			nil,
		)
	}
	m.quickShellInFlight[sid]++
	m.quickShellConcMu.Unlock()

	return func() {
		m.quickShellConcMu.Lock()
		if m.quickShellInFlight[sid] <= 1 {
			delete(m.quickShellInFlight, sid)
		} else {
			m.quickShellInFlight[sid]--
		}
		m.quickShellConcMu.Unlock()
	}, nil
}

func (m *BackgroundManager) buildQuickShellExecSpec(command, shellHint string) (execPath string, args []string, tempScriptPath string, err error) {
	return buildQuickShellExecSpecForOS(runtime.GOOS, command, shellHint, m.privateQuickShellTempDir())
}

func (m *BackgroundManager) privateQuickShellTempDir() string {
	if ls := m.getLogStore(); ls != nil && ls.BaseDir() != "" {
		return filepath.Join(ls.BaseDir(), "tmp")
	}
	return filepath.Join(os.TempDir(), fmt.Sprintf("verdor-qsh-%d", os.Getuid()))
}

func buildQuickShellExecSpecForOS(goos, command, shellHint, tmpBaseDir string) (execPath string, args []string, tempScriptPath string, err error) {
	hint := strings.ToLower(strings.TrimSpace(shellHint))
	useTempScript := len(command) > contracts.QuickShellTempScriptThresholdBytes

	if goos == "windows" {
		return buildWindowsQuickShellExecSpec(command, hint, useTempScript, tmpBaseDir)
	}
	return buildUnixQuickShellExecSpec(command, hint, useTempScript, tmpBaseDir)
}

func buildUnixQuickShellExecSpec(command, hint string, useTempScript bool, tmpBaseDir string) (execPath string, args []string, tempScriptPath string, err error) {
	resolveUnixShell := func(h string) (string, bool) {
		switch h {
		case "sh":
			return "/bin/sh", false
		case "bash":
			if p, e := exec.LookPath("bash"); e == nil {
				return p, true
			}
			return "/bin/sh", false
		case "zsh":
			if p, e := exec.LookPath("zsh"); e == nil {
				return p, true
			}
			return "/bin/sh", false
		case "fish":
			if p, e := exec.LookPath("fish"); e == nil {
				return p, true
			}
			return "/bin/sh", false
		case "pwsh", "powershell", "ps1":
			if p, e := exec.LookPath("pwsh"); e == nil {
				return p, false
			}
		}
		// 默认回退：校验 $SHELL 可执行 -> /bin/zsh -> /bin/bash -> /bin/sh
		if envShell := strings.TrimSpace(os.Getenv("SHELL")); envShell != "" {
			if st, statErr := os.Stat(envShell); statErr == nil && !st.IsDir() {
				base := strings.ToLower(filepath.Base(envShell))
				return envShell, base == "bash" || base == "zsh" || base == "fish"
			}
		}
		for _, candidate := range []string{"/bin/zsh", "/bin/bash"} {
			if st, statErr := os.Stat(candidate); statErr == nil && !st.IsDir() {
				return candidate, true
			}
		}
		return "/bin/sh", false
	}

	shellPath, useLogin := resolveUnixShell(hint)
	baseName := strings.ToLower(filepath.Base(shellPath))
	if baseName == "sh" {
		// 严格遵循 design/0104 §4.1：Unix sh 绝不使用 -l。
		useLogin = false
	}

	if baseName == "pwsh" {
		if useTempScript {
			tmpFile, wErr := writePrivateQuickShellTempScript(tmpBaseDir, ".ps1", command)
			if wErr != nil {
				return "", nil, "", wErr
			}
			return shellPath, []string{"-NoLogo", "-NoProfile", "-NonInteractive", "-File", tmpFile}, tmpFile, nil
		}
		return shellPath, []string{"-NoLogo", "-NoProfile", "-Command", command}, "", nil
	}

	if useTempScript {
		tmpFile, wErr := writePrivateQuickShellTempScript(tmpBaseDir, ".sh", command)
		if wErr != nil {
			return "", nil, "", wErr
		}
		if useLogin {
			return shellPath, []string{"-l", tmpFile}, tmpFile, nil
		}
		return shellPath, []string{tmpFile}, tmpFile, nil
	}

	if useLogin {
		return shellPath, []string{"-lc", command}, "", nil
	}
	return shellPath, []string{"-c", command}, "", nil
}

func buildWindowsQuickShellExecSpec(command, hint string, useTempScript bool, tmpBaseDir string) (execPath string, args []string, tempScriptPath string, err error) {
	isCmd := hint == "cmd" || hint == "bat"
	if isCmd {
		cmdExe := os.Getenv("COMSPEC")
		if strings.TrimSpace(cmdExe) == "" {
			cmdExe = "cmd.exe"
		}
		if useTempScript {
			tmpFile, wErr := writePrivateQuickShellTempScript(tmpBaseDir, ".cmd", command)
			if wErr != nil {
				return "", nil, "", wErr
			}
			return cmdExe, []string{"/D", "/C", tmpFile}, tmpFile, nil
		}
		return cmdExe, []string{"/D", "/C", command}, "", nil
	}

	psExe := "powershell.exe"
	if p, e := exec.LookPath("pwsh.exe"); e == nil {
		psExe = p
	} else if p, e := exec.LookPath("powershell.exe"); e == nil {
		psExe = p
	}

	if useTempScript {
		tmpFile, wErr := writePrivateQuickShellTempScript(tmpBaseDir, ".ps1", command)
		if wErr != nil {
			return "", nil, "", wErr
		}
		// 严格遵循 design/0104 §4.1：Windows PowerShell 临时脚本必带 -NoLogo -NoProfile -NonInteractive -ExecutionPolicy Bypass -File。
		return psExe, []string{"-NoLogo", "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass", "-File", tmpFile}, tmpFile, nil
	}
	return psExe, []string{"-NoLogo", "-NoProfile", "-Command", command}, "", nil
}

func writePrivateQuickShellTempScript(tmpBaseDir, ext, content string) (string, error) {
	if strings.TrimSpace(tmpBaseDir) == "" {
		tmpBaseDir = filepath.Join(os.TempDir(), fmt.Sprintf("verdor-qsh-%d", os.Getuid()))
	}
	if err := ensureSafeBaseDir(tmpBaseDir); err != nil {
		return "", err
	}
	fileName := "qsh_" + uuid.NewString() + ext
	fullPath := filepath.Join(tmpBaseDir, fileName)
	f, err := os.OpenFile(fullPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return "", fmt.Errorf("create quick shell temp script: %w", err)
	}
	_ = f.Chmod(0o600)
	if _, err := f.WriteString(content); err != nil {
		_ = f.Close()
		_ = os.Remove(fullPath)
		return "", fmt.Errorf("write quick shell temp script: %w", err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(fullPath)
		return "", fmt.Errorf("close quick shell temp script: %w", err)
	}
	return fullPath, nil
}

func formatQuickShellTitle(displayCommand string) string {
	trimmed := strings.TrimSpace(displayCommand)
	if idx := strings.IndexAny(trimmed, "\r\n"); idx >= 0 {
		trimmed = strings.TrimSpace(trimmed[:idx])
	}
	if trimmed == "" {
		return "$ quick shell"
	}
	rs := []rune(trimmed)
	if len(rs) > 72 {
		trimmed = string(rs[:69]) + "..."
	}
	return "$ " + trimmed
}

func (m *BackgroundManager) resolveQuickShellTask(ctx context.Context, taskID string) (*managedTask, *corev1.BackgroundTaskSummary, string, error) {
	if t := m.getTask(taskID); t != nil && t.kind != authPtyTaskKind {
		t.ioMu.Lock()
		logRel := t.logRelPath
		t.ioMu.Unlock()
		return t, t.summary(), logRel, nil
	}
	repo := m.getRepo()
	if repo != nil {
		rec, relPath, err := repo.GetBackgroundTask(ctx, taskID)
		if err == nil && rec != nil {
			rec.Capabilities = ComputeTaskCapabilitiesForTask(
				rec.GetCategory(),
				rec.GetStatus(),
				rec.GetScheduleMeta(),
				rec.GetSourceEngine(),
				rec.GetExternalTaskId(),
			)
			return nil, rec, relPath, nil
		}
		if err != nil && !errors.Is(err, contracts.ErrNotFound) {
			return nil, nil, "", err
		}
	}
	return nil, nil, "", fmt.Errorf("%w: quick shell task %q not found", contracts.ErrNotFound, taskID)
}

func (m *BackgroundManager) loadQuickShellCleanBytes(
	ctx context.Context,
	task *managedTask,
	summary *corev1.BackgroundTaskSummary,
	logRelPath string,
) (cleanBytes []byte, binaryOmitted bool, rawLogRolled bool, transcriptAvail bool, displayPath string, err error) {
	rawLogRolled = summary.GetLogTruncated()

	if task != nil {
		m.flushTaskTranscriptWriter(ctx, task)
		m.flushTaskLogWriter(ctx, task)

		task.ioMu.Lock()
		if logRelPath == "" {
			logRelPath = task.logRelPath
		}
		tRel := task.transcriptRelPath
		cleaner := task.transcriptCleaner
		task.ioMu.Unlock()

		var pendingLine []byte
		if cleaner != nil {
			st := cleaner.Stats()
			binaryOmitted = st.BinaryOmitted
			pendingLine = cleaner.PendingLine()
		}
		if binaryOmitted {
			return nil, true, rawLogRolled, false, tRel, nil
		}

		if logStore := m.getLogStore(); logStore != nil {
			if tRel == "" && logRelPath != "" {
				tRel, _ = TranscriptRelPath(logRelPath)
			}
			displayPath = tRel
			if tRel != "" {
				diskBytes, rErr := logStore.ReadTranscriptFile(tRel)
				if rErr == nil {
					if len(pendingLine) > 0 {
						combined := make([]byte, 0, len(diskBytes)+len(pendingLine))
						combined = append(combined, diskBytes...)
						combined = append(combined, pendingLine...)
						return combined, false, rawLogRolled, true, displayPath, nil
					}
					return diskBytes, false, rawLogRolled, true, displayPath, nil
				}
				if !errors.Is(rErr, os.ErrNotExist) {
					return nil, false, rawLogRolled, false, displayPath, rErr
				}
			}
			// 若 .txt 尚不存在且存在未换行活动行或无任何输出，直接返回内存快照而不误报 evicted。
			if len(pendingLine) > 0 {
				return pendingLine, false, rawLogRolled, true, displayPath, nil
			}
			if summary.GetLogSizeBytes() == 0 && strings.TrimSpace(summary.GetStatusReason()) != "log_evicted" {
				return nil, false, rawLogRolled, true, displayPath, nil
			}
			// 回退尝试从 .log 实时清洗。
			if logRelPath != "" {
				if rawLog, lErr := logStore.ReadRawLogFile(logRelPath); lErr == nil {
					cleaned, _, bin := CleanBytesOneShot(rawLog)
					return cleaned, bin, rawLogRolled, !bin, displayPath, nil
				} else if !errors.Is(lErr, os.ErrNotExist) {
					return nil, false, rawLogRolled, false, displayPath, lErr
				}
			}
			return nil, false, rawLogRolled, false, displayPath, contracts.NewCodedError(
				contracts.ErrNotFound,
				contracts.ReasonQuickShellTranscriptEvicted,
				"quick shell transcript was evicted from disk",
				nil,
			)
		}

		// 无磁盘 TaskLogStore 时（单元测试内存态），直接使用清洗器内存快照或环形缓冲即时清洗。
		if cleaner != nil {
			return cleaner.InMemorySnapshot(), false, rawLogRolled, true, "", nil
		}
		if task.ring != nil {
			raw, _, _ := task.ring.ReadSince(0)
			cleaned, _, bin := CleanBytesOneShot(raw)
			return cleaned, bin, rawLogRolled, !bin, "", nil
		}
		return nil, false, rawLogRolled, true, "", nil
	}

	// 历史任务仅存于 SQLite + 磁盘。
	logStore := m.getLogStore()
	if logRelPath == "" && summary != nil {
		if rel, rErr := RelPathForTask(summary.GetSessionId(), summary.GetWorkspaceRoot(), summary.GetTaskId()); rErr == nil {
			logRelPath = rel
		}
	}
	var tRel string
	if logRelPath != "" {
		tRel, _ = TranscriptRelPath(logRelPath)
	}
	displayPath = tRel
	if logStore != nil && tRel != "" {
		diskBytes, rErr := logStore.ReadTranscriptFile(tRel)
		if rErr == nil {
			return diskBytes, false, rawLogRolled, true, displayPath, nil
		}
		if !errors.Is(rErr, os.ErrNotExist) {
			return nil, false, rawLogRolled, false, displayPath, rErr
		}
	}
	// 存量 .log 即时清洗兼容回退。
	if logStore != nil && logRelPath != "" {
		rawLog, lErr := logStore.ReadRawLogFile(logRelPath)
		if lErr == nil {
			cleaned, _, bin := CleanBytesOneShot(rawLog)
			return cleaned, bin, rawLogRolled, !bin, displayPath, nil
		}
		if !errors.Is(lErr, os.ErrNotExist) {
			return nil, false, rawLogRolled, false, displayPath, lErr
		}
	}
	if summary.GetLogSizeBytes() == 0 && summary.GetTranscriptSizeBytes() == 0 && strings.TrimSpace(summary.GetStatusReason()) != "log_evicted" {
		return nil, false, rawLogRolled, true, displayPath, nil
	}
	return nil, false, rawLogRolled, false, displayPath, contracts.NewCodedError(
		contracts.ErrNotFound,
		contracts.ReasonQuickShellTranscriptEvicted,
		"quick shell transcript was evicted from disk",
		nil,
	)
}

func (m *BackgroundManager) buildQuickShellExcerptForTask(
	ctx context.Context,
	task *managedTask,
	summary *corev1.BackgroundTaskSummary,
	maxBytes, maxLines int,
) (*contracts.QuickShellExcerpt, error) {
	task.ioMu.Lock()
	logRel := task.logRelPath
	task.ioMu.Unlock()
	cleanBytes, binOmitted, rolled, avail, displayPath, err := m.loadQuickShellCleanBytes(ctx, task, summary, logRel)
	if err != nil {
		return nil, err
	}
	return BuildQuickShellExcerptFromBytes(summary.GetTaskId(), cleanBytes, rolled, binOmitted, avail, displayPath, maxBytes, maxLines), nil
}

func (m *BackgroundManager) buildQuickShellExcerptFromDisk(
	summary *corev1.BackgroundTaskSummary,
	logRelPath string,
	maxBytes, maxLines int,
) (*contracts.QuickShellExcerpt, error) {
	cleanBytes, binOmitted, rolled, avail, displayPath, err := m.loadQuickShellCleanBytes(context.Background(), nil, summary, logRelPath)
	if err != nil {
		return nil, err
	}
	return BuildQuickShellExcerptFromBytes(summary.GetTaskId(), cleanBytes, rolled, binOmitted, avail, displayPath, maxBytes, maxLines), nil
}

func (m *BackgroundManager) readQuickShellTranscriptOpts(
	ctx context.Context,
	sessionID string,
	taskID string,
	enforceSID bool,
	opts transcriptReadOpts,
) (*contracts.QuickShellTranscriptPage, error) {
	task, summary, logRelPath, err := m.resolveQuickShellTask(ctx, taskID)
	if err != nil {
		return nil, err
	}
	if enforceSID {
		if sessionID == "" || strings.TrimSpace(summary.GetSessionId()) != sessionID {
			return nil, contracts.NewCodedError(
				contracts.ErrPermissionDenied,
				contracts.ReasonPermissionDenied,
				"cross-session quick shell transcript access denied",
				nil,
			)
		}
		if resolver := m.getQuickShellScopeResolver(); resolver != nil {
			if vErr := resolver.VerifyTaskSessionAccess(ctx, sessionID, taskID); vErr != nil {
				return nil, vErr
			}
		}
	}
	cleanBytes, binOmitted, rolled, _, displayPath, err := m.loadQuickShellCleanBytes(ctx, task, summary, logRelPath)
	if err != nil {
		return nil, err
	}
	cmdSummary := formatQuickShellTitle(summary.GetCommand())
	if strings.HasPrefix(cmdSummary, "$ ") {
		cmdSummary = strings.TrimPrefix(cmdSummary, "$ ")
	}
	return ReadQuickShellTranscriptFromBytes(taskID, cmdSummary, cleanBytes, rolled, binOmitted, displayPath, opts), nil
}
