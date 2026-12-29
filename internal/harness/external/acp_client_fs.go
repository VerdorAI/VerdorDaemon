package external

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	acp "github.com/coder/acp-go-sdk"
	"github.com/google/uuid"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/nativetool"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 私有权限审批回调与工作区文件沙箱
// ==============================

// RequestPermission 实现 [acp.Client]，将代理发起的工具权限请求路由至所属主会话或子代理审批管线。
func (h *acpClientHandler) RequestPermission(ctx context.Context, req acp.RequestPermissionRequest) (acp.RequestPermissionResponse, error) {
	sess, sub, ok := h.resolveRoute(req.SessionId)
	if !ok {
		return acp.RequestPermissionResponse{
			Outcome: acp.NewRequestPermissionOutcomeCancelled(),
		}, nil
	}
	return handleACPRequestPermission(ctx, sess, sub, req)
}

func handleACPRequestPermission(ctx context.Context, sess *acpSession, sub *acpSubagentBinding, req acp.RequestPermissionRequest) (acp.RequestPermissionResponse, error) {
	if sess == nil {
		return acp.RequestPermissionResponse{
			Outcome: acp.NewRequestPermissionOutcomeCancelled(),
		}, nil
	}
	subagentID := ""
	subagentTitle := ""
	if sub != nil {
		subagentID = string(sub.ChildSessionID)
		subagentTitle = sub.Title
	}
	approvalID := "apr_" + uuid.NewString()
	tcID := string(req.ToolCall.ToolCallId)
	pending := &pendingApproval{
		approvalID: approvalID,
		toolCallID: tcID,
		subagentID: subagentID,
		ch:         make(chan contracts.ApprovalDecision, 1),
		cancelCh:   make(chan struct{}),
	}

	toolName := ""
	if n, ok := req.ToolCall.Name.Value(); ok && strings.TrimSpace(n) != "" {
		toolName = strings.TrimSpace(n)
	} else if t, ok := req.ToolCall.Title.Value(); ok && strings.TrimSpace(t) != "" {
		toolName = strings.TrimSpace(t)
	}
	rawInput, _ := req.ToolCall.RawInput.Value()
	inputJSON := rawJSONToString(rawInput)
	needBackfillInput := !hasMeaningfulJSONPayload(rawInput)
	slotKey := contracts.ToolCallSlotKey(subagentID, tcID)

	sess.mu.Lock()
	if sess.closing || sess.closed {
		sess.mu.Unlock()
		return acp.RequestPermissionResponse{
			Outcome: acp.NewRequestPermissionOutcomeCancelled(),
		}, nil
	}
	if toolName == "" || needBackfillInput {
		tracked := sess.toolCalls[slotKey]
		if tracked == nil && subagentID == "" {
			tracked = sess.toolCalls[tcID]
		}
		if tracked != nil {
			if toolName == "" {
				toolName = tracked.Name
			}
			if needBackfillInput && strings.TrimSpace(tracked.InputJSON) != "" {
				inputJSON = tracked.InputJSON
			}
		}
	}
	autoApprove := sess.autoApprovePermissions
	currentMode := sess.currentMode
	// BUG 0204 (N5): YOLO 自动审批模式仅放行常规权限工具，严禁自动跳过交互式 AskQuestion 提问工具，
	// 确保用户始终收到提问卡片并作出人工选择。
	if autoApprove && !isACPAskQuestionToolName(toolName) {
		sess.mu.Unlock()
		return acp.RequestPermissionResponse{
			Outcome: mapApprovalDecisionToACP(corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW_ALWAYS, req.Options),
		}, nil
	}
	// 单点权威审批原则（design/0093 §工作方式.5.1）：
	// 非 plan 模式下对 verdor-core 托管工具单次放行（ALLOW，不记 ALLOW_ALWAYS），审批收口至执行现场领域专卡；
	// plan 模式下仅放行只读第一方内置工具，硬拦截写操作。
	unwrapped := nativetool.Unwrap(toolName, inputJSON)
	if unwrapped.ViaVerdorCoreMCP {
		sess.mu.Unlock()
		if strings.Contains(strings.ToLower(strings.TrimSpace(currentMode)), "plan") {
			if unwrapped.Origin == corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_NATIVE && nativetool.IsReadOnlyBuiltin(unwrapped.CanonicalName) {
				return acp.RequestPermissionResponse{
					Outcome: mapApprovalDecisionToACP(corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW, req.Options),
				}, nil
			}
			return acp.RequestPermissionResponse{
				Outcome: mapApprovalDecisionToACP(corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_DENY, req.Options),
			}, nil
		}
		return acp.RequestPermissionResponse{
			Outcome: mapApprovalDecisionToACP(corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW, req.Options),
		}, nil
	}
	sess.pendingApprovals[approvalID] = pending
	sess.mu.Unlock()

	if toolName == "" {
		toolName = "acp_tool"
	}
	reason := ""
	if t, ok := req.ToolCall.Title.Value(); ok && strings.TrimSpace(t) != "" {
		reason = strings.TrimSpace(t)
	}
	if reason == "" {
		reason = fmt.Sprintf("ACP agent requests permission for %s", toolName)
	}

	defer func() {
		sess.mu.Lock()
		delete(sess.pendingApprovals, approvalID)
		sess.mu.Unlock()
	}()

	sess.emit(contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventApprovalRequested,
		ApprovalID:      approvalID,
		ToolCallID:      tcID,
		ToolName:        toolName,
		InputJSON:       inputJSON,
		ApprovalReason:  reason,
		SupportsRewrite: false,
		SubagentID:      subagentID,
		SubagentTitle:   subagentTitle,
		TimestampUnixMs: time.Now().UnixMilli(),
	})

	turnCancelCh := sess.currentTurnCancelCh()

	select {
	case dec := <-pending.ch:
		return acp.RequestPermissionResponse{
			Outcome: mapApprovalDecisionToACP(dec.Kind, req.Options),
		}, nil
	case <-pending.cancelCh:
		return acp.RequestPermissionResponse{
			Outcome: acp.NewRequestPermissionOutcomeCancelled(),
		}, nil
	case <-turnCancelCh:
		return acp.RequestPermissionResponse{
			Outcome: acp.NewRequestPermissionOutcomeCancelled(),
		}, nil
	case <-sess.closedCh:
		return acp.RequestPermissionResponse{
			Outcome: acp.NewRequestPermissionOutcomeCancelled(),
		}, nil
	case <-ctx.Done():
		return acp.RequestPermissionResponse{
			Outcome: acp.NewRequestPermissionOutcomeCancelled(),
		}, nil
	}
}

// ReadTextFile 实现 [acp.Client]，在授权工作区与子代理交集沙箱内经 os.OpenRoot 安全读取文本文件。
func (h *acpClientHandler) ReadTextFile(_ context.Context, req acp.ReadTextFileRequest) (acp.ReadTextFileResponse, error) {
	sess, sub, ok := h.resolveRoute(req.SessionId)
	if !ok {
		return acp.ReadTextFileResponse{}, acp.NewInvalidParams(map[string]any{"error": fmt.Sprintf("unknown ACP sessionId %q", req.SessionId)})
	}
	return handleACPReadTextFile(sess, sub, req)
}

func handleACPReadTextFile(sess *acpSession, sub *acpSubagentBinding, req acp.ReadTextFileRequest) (acp.ReadTextFileResponse, error) {
	if sess == nil {
		return acp.ReadTextFileResponse{}, acp.NewInvalidParams(map[string]any{"error": "ACP session not found"})
	}
	parentAllowed := sess.sandboxAllowedRoots()
	baseDir, allowedRoots, sbErr := resolveSubagentSandboxRoots(sess.effectiveCWD, parentAllowed, sub)
	if sbErr != nil {
		return acp.ReadTextFileResponse{}, acp.NewInvalidParams(map[string]any{"error": sbErr.Error()})
	}
	matchedRoot, relPath, _, err := resolveAllowedWorkspaceRoot(baseDir, allowedRoots, req.Path)
	if err != nil {
		return acp.ReadTextFileResponse{}, acp.NewInvalidParams(map[string]any{"error": err.Error()})
	}
	if sub != nil {
		// 始终以父会话授权根作为 os.OpenRoot 锚点，阻断子目录被替换导致的双重路径解析逃逸。
		matchedRoot, relPath, _, err = resolveAllowedWorkspaceRoot(baseDir, parentAllowed, req.Path)
		if err != nil {
			return acp.ReadTextFileResponse{}, acp.NewInvalidParams(map[string]any{"error": err.Error()})
		}
	}
	if relPath == "" || relPath == "." {
		return acp.ReadTextFileResponse{}, acp.NewInvalidParams(map[string]any{"error": "cannot read directory root as text file"})
	}
	root, err := os.OpenRoot(matchedRoot)
	if err != nil {
		return acp.ReadTextFileResponse{}, err
	}
	defer func() { _ = root.Close() }()

	data, err := root.ReadFile(relPath)
	if err != nil {
		return acp.ReadTextFileResponse{}, err
	}
	content := string(data)
	if req.Line != nil || req.Limit != nil {
		lines := strings.Split(content, "\n")
		start := 0
		if req.Line != nil && *req.Line > 1 {
			start = int(*req.Line - 1)
			if start > len(lines) {
				start = len(lines)
			}
		}
		end := len(lines)
		if req.Limit != nil && *req.Limit > 0 {
			if candidate := start + int(*req.Limit); candidate < end {
				end = candidate
			}
		}
		content = strings.Join(lines[start:end], "\n")
	}
	return acp.ReadTextFileResponse{Content: content}, nil
}

// WriteTextFile 实现 [acp.Client]，在授权工作区沙箱内经 os.OpenRoot 校验非软链后安全写入文本文件。
func (h *acpClientHandler) WriteTextFile(_ context.Context, req acp.WriteTextFileRequest) (acp.WriteTextFileResponse, error) {
	sess, sub, ok := h.resolveRoute(req.SessionId)
	if !ok {
		return acp.WriteTextFileResponse{}, acp.NewInvalidParams(map[string]any{"error": fmt.Sprintf("unknown ACP sessionId %q", req.SessionId)})
	}
	return handleACPWriteTextFile(sess, sub, req)
}

func handleACPWriteTextFile(sess *acpSession, sub *acpSubagentBinding, req acp.WriteTextFileRequest) (acp.WriteTextFileResponse, error) {
	if sess == nil {
		return acp.WriteTextFileResponse{}, acp.NewInvalidParams(map[string]any{"error": "ACP session not found"})
	}
	parentAllowed := sess.sandboxAllowedRoots()
	baseDir, allowedRoots, sbErr := resolveSubagentSandboxRoots(sess.effectiveCWD, parentAllowed, sub)
	if sbErr != nil {
		return acp.WriteTextFileResponse{}, acp.NewInvalidParams(map[string]any{"error": sbErr.Error()})
	}
	matchedRoot, relPath, _, err := resolveAllowedWorkspaceRoot(baseDir, allowedRoots, req.Path)
	if err != nil {
		return acp.WriteTextFileResponse{}, acp.NewInvalidParams(map[string]any{"error": err.Error()})
	}
	if sub != nil {
		// 始终以父会话授权根作为 os.OpenRoot 锚点，阻断子目录被替换导致的双重路径解析逃逸。
		matchedRoot, relPath, _, err = resolveAllowedWorkspaceRoot(baseDir, parentAllowed, req.Path)
		if err != nil {
			return acp.WriteTextFileResponse{}, acp.NewInvalidParams(map[string]any{"error": err.Error()})
		}
	}
	if relPath == "" || relPath == "." {
		return acp.WriteTextFileResponse{}, acp.NewInvalidParams(map[string]any{"error": "cannot write directly to workspace root directory"})
	}
	root, err := os.OpenRoot(matchedRoot)
	if err != nil {
		return acp.WriteTextFileResponse{}, err
	}
	defer func() { _ = root.Close() }()

	if dir := filepath.Dir(relPath); dir != "" && dir != "." {
		if mkErr := root.MkdirAll(dir, 0o755); mkErr != nil {
			return acp.WriteTextFileResponse{}, mkErr
		}
	}
	if info, lstatErr := root.Lstat(relPath); lstatErr == nil && info.Mode()&os.ModeSymlink != 0 {
		return acp.WriteTextFileResponse{}, acp.NewInvalidParams(map[string]any{"error": fmt.Sprintf("refusing to write through symlink %q", req.Path)})
	}
	if err := root.WriteFile(relPath, []byte(req.Content), 0o644); err != nil {
		return acp.WriteTextFileResponse{}, err
	}
	absWritten := filepath.Join(matchedRoot, filepath.FromSlash(relPath))
	subID := ""
	if sub != nil {
		subID = string(sub.ChildSessionID)
	}
	sess.mu.Lock()
	recordACPFSWriteTargetLocked(sess.toolCalls, subID, absWritten)
	sess.mu.Unlock()
	return acp.WriteTextFileResponse{}, nil
}

// recordACPFSWriteTargetLocked 将 ACP 宿主直写文件路径精准归属到对应正在执行的写工具槽位，
// 同时兼容父会话直写与 Claude Code L2 元子代理（meta:*\x00*），避免串写只读/容器/无关并行工具。
func recordACPFSWriteTargetLocked(toolCalls map[string]*trackedToolCall, subID, absWritten string) {
	if len(toolCalls) == 0 || strings.TrimSpace(absWritten) == "" {
		return
	}
	absSlash := filepath.ToSlash(filepath.Clean(absWritten))
	baseName := filepath.Base(absWritten)

	var exactMatches []*trackedToolCall
	var writeKindMatches []*trackedToolCall
	var fallbackMatches []*trackedToolCall

	for slotKey, tc := range toolCalls {
		if tc == nil {
			continue
		}
		if subID == "" {
			if strings.Contains(slotKey, "\x00") && !strings.HasPrefix(slotKey, "meta:") {
				continue
			}
		} else if !strings.HasPrefix(slotKey, subID+"\x00") {
			continue
		}
		// 排除子代理父容器与明确只读/交互类工具，防止 L2 子代理写盘错标到父 Task 或串写并行读工具。
		if tc.IsMetaSubagent || strings.TrimSpace(tc.LinkedSubagentID) != "" {
			continue
		}
		switch tc.Kind {
		case acp.ToolKindRead, acp.ToolKindSearch, acp.ToolKindThink, acp.ToolKindFetch:
			continue
		}
		if isACPFSWriteNonMutatingToolName(tc.Name) {
			continue
		}

		matchedPath := false
		for _, existing := range tc.TargetPaths {
			cleanExisting := filepath.ToSlash(filepath.Clean(strings.TrimSpace(existing)))
			if cleanExisting == "" {
				continue
			}
			if cleanExisting == absSlash || strings.HasSuffix(absSlash, "/"+strings.TrimPrefix(cleanExisting, "./")) ||
				(baseName != "" && filepath.Base(cleanExisting) == baseName) {
				matchedPath = true
				break
			}
		}
		if !matchedPath && tc.InputJSON != "" {
			if strings.Contains(tc.InputJSON, absWritten) || strings.Contains(tc.InputJSON, absSlash) ||
				(baseName != "" && strings.Contains(tc.InputJSON, baseName)) {
				matchedPath = true
			}
		}

		if matchedPath {
			exactMatches = append(exactMatches, tc)
			continue
		}
		switch tc.Kind {
		case acp.ToolKindEdit, acp.ToolKindDelete, acp.ToolKindMove:
			writeKindMatches = append(writeKindMatches, tc)
		default:
			fallbackMatches = append(fallbackMatches, tc)
		}
	}

	targets := exactMatches
	if len(targets) == 0 {
		targets = writeKindMatches
	}
	if len(targets) == 0 {
		targets = fallbackMatches
	}
	for _, tc := range targets {
		tc.TargetPaths = mergeUniqueStrings(tc.TargetPaths, []string{absWritten})
		tc.HadFSWrite = true
	}
}

func isACPFSWriteNonMutatingToolName(raw string) bool {
	s := strings.ToLower(strings.TrimSpace(raw))
	if s == "" {
		return false
	}
	if idx := strings.LastIndexAny(s, "/.:"); idx >= 0 && idx+1 < len(s) {
		s = s[idx+1:]
	}
	compact := strings.NewReplacer("_", "", "-", "").Replace(s)
	switch compact {
	case "read", "readfile", "viewfile", "viewfileoutline", "viewcodeitem", "notebookread",
		"listdir", "listdirectory", "listfiles", "ls", "find", "findbyname", "glob",
		"grep", "grepsearch", "search", "ripgrep", "codebasesearch", "filesearch", "toolsearch",
		"websearch", "searchweb", "webfetch", "fetch", "readurlcontent",
		"askquestion", "askuser", "askuserquestion", "sendmessage",
		"updatesteps", "updateplan", "todowrite", "task", "agent", "invokesubagent", "managesubagents",
		"managetask", "schedule", "listresources", "readresource", "enterplanmode", "exitplanmode",
		"getdiagnostics":
		return true
	}
	return false
}

// CreateTerminal 实现 [acp.Client]，委托宿主托管终端运行器在强只读模式下创建受管命令终端。
func (h *acpClientHandler) CreateTerminal(ctx context.Context, req acp.CreateTerminalRequest) (acp.CreateTerminalResponse, error) {
	if h == nil || h.sess == nil || !h.sess.enableTerminalHost || h.sess.managedTerminal == nil {
		return acp.CreateTerminalResponse{}, acp.NewMethodNotFound(acp.ClientMethodTerminalCreate)
	}
	sess, sub, ok := h.resolveRoute(req.SessionId)
	if !ok || sess == nil {
		return acp.CreateTerminalResponse{}, acp.NewInvalidParams(map[string]any{"error": fmt.Sprintf("unknown ACP sessionId %q", req.SessionId)})
	}
	return handleACPCreateTerminal(ctx, sess, sub, nil, req)
}

// KillTerminal 实现 [acp.Client]，在校验终端归属后终止对应的受管命令进程组。
func (h *acpClientHandler) KillTerminal(ctx context.Context, req acp.KillTerminalRequest) (acp.KillTerminalResponse, error) {
	verdorSessionID, runner, err := h.verifyTerminalOwner(req.SessionId, req.TerminalId, acp.ClientMethodTerminalKill, false)
	if err != nil {
		return acp.KillTerminalResponse{}, err
	}
	if err := runner.KillManagedCommand(ctx, verdorSessionID, string(req.TerminalId)); err != nil {
		return acp.KillTerminalResponse{}, err
	}
	return acp.KillTerminalResponse{}, nil
}

// ReleaseTerminal 实现 [acp.Client]，在校验归属后注销并释放受管终端句柄。
func (h *acpClientHandler) ReleaseTerminal(ctx context.Context, req acp.ReleaseTerminalRequest) (acp.ReleaseTerminalResponse, error) {
	verdorSessionID, runner, err := h.verifyTerminalOwner(req.SessionId, req.TerminalId, acp.ClientMethodTerminalRelease, true)
	if err != nil {
		return acp.ReleaseTerminalResponse{}, err
	}
	if err := runner.ReleaseManagedCommand(ctx, verdorSessionID, string(req.TerminalId)); err != nil {
		return acp.ReleaseTerminalResponse{}, err
	}
	return acp.ReleaseTerminalResponse{}, nil
}

// TerminalOutput 实现 [acp.Client]，读取指定受管终端的截断安全输出与退出状态快照。
func (h *acpClientHandler) TerminalOutput(ctx context.Context, req acp.TerminalOutputRequest) (acp.TerminalOutputResponse, error) {
	verdorSessionID, runner, err := h.verifyTerminalOwner(req.SessionId, req.TerminalId, acp.ClientMethodTerminalOutput, false)
	if err != nil {
		return acp.TerminalOutputResponse{}, err
	}
	output, truncated, exitCode, signal, err := runner.ReadManagedOutput(ctx, verdorSessionID, string(req.TerminalId))
	if err != nil {
		return acp.TerminalOutputResponse{}, err
	}
	return buildACPTerminalOutputResponse(output, truncated, exitCode, signal), nil
}

// WaitForTerminalExit 实现 [acp.Client]，阻塞等待指定受管终端退出并返回退出码或信号。
func (h *acpClientHandler) WaitForTerminalExit(ctx context.Context, req acp.WaitForTerminalExitRequest) (acp.WaitForTerminalExitResponse, error) {
	verdorSessionID, runner, err := h.verifyTerminalOwner(req.SessionId, req.TerminalId, acp.ClientMethodTerminalWaitForExit, false)
	if err != nil {
		return acp.WaitForTerminalExitResponse{}, err
	}
	exitCode, signal, err := runner.WaitManagedExit(ctx, verdorSessionID, string(req.TerminalId))
	if err != nil {
		return acp.WaitForTerminalExitResponse{}, err
	}
	return buildACPWaitForTerminalExitResponse(exitCode, signal), nil
}

func (h *acpClientHandler) verifyTerminalOwner(
	reqSessionID acp.SessionId,
	terminalID acp.TerminalId,
	method string,
	remove bool,
) (verdorSessionID string, runner contracts.ManagedTerminalRunner, err error) {
	if h == nil || h.sess == nil || !h.sess.enableTerminalHost || h.sess.managedTerminal == nil {
		return "", nil, acp.NewMethodNotFound(method)
	}
	sess, sub, ok := h.resolveRoute(reqSessionID)
	if !ok || sess == nil {
		return "", nil, acp.NewInvalidParams(map[string]any{"error": fmt.Sprintf("unknown ACP sessionId %q", reqSessionID)})
	}
	tid := strings.TrimSpace(string(terminalID))
	if tid == "" {
		return "", nil, acp.NewInvalidParams(map[string]any{"error": "terminalId is required"})
	}

	sess.mu.Lock()
	ownerKey := effectiveACPTerminalOwnerKey(sess.externalSessionID, sub, reqSessionID)
	owner, exists := sess.terminalSessionOwners[tid]
	if !exists {
		sess.mu.Unlock()
		return "", nil, acp.NewInvalidParams(map[string]any{"error": fmt.Sprintf("unknown terminalId %q", tid)})
	}
	if owner != ownerKey {
		sess.mu.Unlock()
		return "", nil, acp.NewInvalidParams(map[string]any{"error": fmt.Sprintf("terminal %q does not belong to session %q", tid, reqSessionID)})
	}
	if remove {
		delete(sess.managedTerminals, tid)
		delete(sess.terminalSessionOwners, tid)
	}
	verdorSessionID = sess.effectiveManagedSessionIDLocked()
	runner = sess.managedTerminal
	sess.mu.Unlock()

	if runner == nil {
		return "", nil, acp.NewMethodNotFound(method)
	}
	return verdorSessionID, runner, nil
}

func effectiveACPTerminalOwnerKey(parentExtID string, sub *acpSubagentBinding, reqSessionID acp.SessionId) string {
	if trimmed := strings.TrimSpace(string(reqSessionID)); trimmed != "" {
		return trimmed
	}
	if sub != nil {
		if child := strings.TrimSpace(string(sub.ChildSessionID)); child != "" {
			return child
		}
	}
	return strings.TrimSpace(parentExtID)
}

func buildACPTerminalOutputResponse(output string, truncated bool, exitCode *int32, signal string) acp.TerminalOutputResponse {
	resp := acp.TerminalOutputResponse{
		Output:    output,
		Truncated: truncated,
	}
	sig := strings.TrimSpace(signal)
	if exitCode != nil || sig != "" {
		es := &acp.TerminalExitStatus{}
		if exitCode != nil {
			code := int64(*exitCode)
			es.ExitCode = &code
		}
		if sig != "" {
			es.Signal = &sig
		}
		resp.ExitStatus = es
	}
	return resp
}

func buildACPWaitForTerminalExitResponse(exitCode *int32, signal string) acp.WaitForTerminalExitResponse {
	resp := acp.WaitForTerminalExitResponse{}
	if exitCode != nil {
		code := int64(*exitCode)
		resp.ExitCode = &code
	}
	if sig := strings.TrimSpace(signal); sig != "" {
		resp.Signal = &sig
	}
	return resp
}

// handleACPCreateTerminal 校验会话与沙箱边界后在锁外调用 [contracts.ManagedTerminalRunner.StartManagedCommand]，
// 并在返回前按严格锁序 acpMuxConnection.mu -> acpSession.mu 登记多租户归属；若期间会话已关闭则立刻释放防孤儿。
func handleACPCreateTerminal(
	ctx context.Context,
	sess *acpSession,
	sub *acpSubagentBinding,
	sharedConn *acpMuxConnection,
	req acp.CreateTerminalRequest,
) (acp.CreateTerminalResponse, error) {
	if sess == nil || !sess.enableTerminalHost || sess.managedTerminal == nil {
		return acp.CreateTerminalResponse{}, acp.NewMethodNotFound(acp.ClientMethodTerminalCreate)
	}
	cmd := strings.TrimSpace(req.Command)
	if cmd == "" {
		return acp.CreateTerminalResponse{}, acp.NewInvalidParams(map[string]any{"error": "terminal command is required"})
	}

	sess.mu.Lock()
	if sess.closing || sess.closed || sess.exited {
		sess.mu.Unlock()
		return acp.CreateTerminalResponse{}, acp.NewInvalidParams(map[string]any{"error": "ACP session is closed"})
	}
	verdorSessionID := sess.effectiveManagedSessionIDLocked()
	extID := sess.externalSessionID
	workspaceRoot := sess.workspaceRoot
	effectiveCWD := sess.effectiveCWD
	providerID := sess.providerID
	kind := sess.kind
	runner := sess.managedTerminal
	sess.mu.Unlock()

	if runner == nil {
		return acp.CreateTerminalResponse{}, acp.NewMethodNotFound(acp.ClientMethodTerminalCreate)
	}

	parentAllowed := sess.sandboxAllowedRoots()
	baseDir, allowedRoots, sbErr := resolveSubagentSandboxRoots(effectiveCWD, parentAllowed, sub)
	if sbErr != nil {
		return acp.CreateTerminalResponse{}, acp.NewInvalidParams(map[string]any{"error": sbErr.Error()})
	}
	// 当 req.Cwd 为空时严禁回退至 poolWorkDir 或 os.Getwd()，仅取 sub.CWD 或 sess.effectiveCWD。
	if strings.TrimSpace(baseDir) == "" {
		return acp.CreateTerminalResponse{}, acp.NewInvalidParams(map[string]any{"error": "ACP session has no valid effective working directory"})
	}
	requestedCWD := baseDir
	if req.Cwd != nil && strings.TrimSpace(*req.Cwd) != "" {
		requestedCWD = strings.TrimSpace(*req.Cwd)
	}
	_, _, resolvedCWD, err := resolveAllowedWorkspaceRoot(baseDir, allowedRoots, requestedCWD)
	if err != nil {
		return acp.CreateTerminalResponse{}, acp.NewInvalidParams(map[string]any{"error": err.Error()})
	}
	if sub != nil {
		_, _, resolvedCWD, err = resolveAllowedWorkspaceRoot(baseDir, parentAllowed, resolvedCWD)
		if err != nil {
			return acp.CreateTerminalResponse{}, acp.NewInvalidParams(map[string]any{"error": err.Error()})
		}
	}

	var extraEnv []string
	if len(req.Env) > 0 {
		extraEnv = make([]string, 0, len(req.Env))
		for _, ev := range req.Env {
			name := strings.TrimSpace(ev.Name)
			if name == "" {
				continue
			}
			extraEnv = append(extraEnv, name+"="+ev.Value)
		}
	}
	var outputByteLimit int64
	if req.OutputByteLimit != nil && *req.OutputByteLimit > 0 {
		outputByteLimit = *req.OutputByteLimit
	}
	subagentID := ""
	if sub != nil {
		subagentID = string(sub.ChildSessionID)
	}
	sourceEngine := utility.FirstNonBlank(providerID, contracts.ProviderIDForHarnessKind(kind), "acp")

	spec := contracts.ManagedCommandSpec{
		SessionID:       verdorSessionID,
		SubagentID:      subagentID,
		WorkspaceRoot:   workspaceRoot,
		CWD:             resolvedCWD,
		Command:         cmd,
		Args:            append([]string(nil), req.Args...),
		ExtraEnv:        extraEnv,
		OutputByteLimit: outputByteLimit,
		SourceEngine:    sourceEngine,
	}

	// 进程派生严格在释放所有会话/连接锁之后执行。
	terminalID, err := runner.StartManagedCommand(ctx, spec)
	if err != nil {
		return acp.CreateTerminalResponse{}, err
	}
	terminalID = strings.TrimSpace(terminalID)
	if terminalID == "" {
		return acp.CreateTerminalResponse{}, errors.New("managed terminal runner returned empty terminal ID")
	}

	ownerKey := effectiveACPTerminalOwnerKey(extID, sub, req.SessionId)

	aborted := false
	if sharedConn != nil {
		// 严格遵循 acpMuxConnection.mu -> acpSession.mu 锁序。
		sharedConn.mu.Lock()
		sess.mu.Lock()
		if sharedConn.closing || sharedConn.closed || sharedConn.exited || sess.closing || sess.closed || sess.exited {
			aborted = true
		} else {
			if sharedConn.terminalOwners == nil {
				sharedConn.terminalOwners = make(map[string]string)
			}
			sharedConn.terminalOwners[terminalID] = ownerKey
			if sess.managedTerminals == nil {
				sess.managedTerminals = make(map[string]struct{})
			}
			sess.managedTerminals[terminalID] = struct{}{}
			if sess.terminalSessionOwners == nil {
				sess.terminalSessionOwners = make(map[string]string)
			}
			sess.terminalSessionOwners[terminalID] = ownerKey
		}
		sess.mu.Unlock()
		sharedConn.mu.Unlock()
	} else {
		sess.mu.Lock()
		if sess.closing || sess.closed || sess.exited {
			aborted = true
		} else {
			if sess.managedTerminals == nil {
				sess.managedTerminals = make(map[string]struct{})
			}
			sess.managedTerminals[terminalID] = struct{}{}
			if sess.terminalSessionOwners == nil {
				sess.terminalSessionOwners = make(map[string]string)
			}
			sess.terminalSessionOwners[terminalID] = ownerKey
		}
		sess.mu.Unlock()
	}

	if aborted {
		_ = runner.ReleaseManagedCommand(context.Background(), verdorSessionID, terminalID)
		return acp.CreateTerminalResponse{}, acp.NewInvalidParams(map[string]any{"error": "ACP session closed while creating terminal"})
	}

	return acp.CreateTerminalResponse{
		TerminalId: acp.TerminalId(terminalID),
	}, nil
}

// CreateElicitation 实现 [acp.Client]，将代理发起的结构化提问或 URL 交互桥接为宿主审批卡片。
func (h *acpClientHandler) CreateElicitation(ctx context.Context, req acp.CreateElicitationRequest) (acp.CreateElicitationResponse, error) {
	if h == nil || h.sess == nil || !h.sess.enableElicitation {
		return acp.CreateElicitationResponse{}, acp.NewMethodNotFound(acp.ClientMethodElicitationCreate)
	}
	sid, isRequestScope, ok := extractElicitationScope(req)
	if !ok {
		return declineElicitationResponse(), nil
	}
	if isRequestScope {
		if h == nil || h.sess == nil {
			return declineElicitationResponse(), nil
		}
		return handleACPCreateElicitation(ctx, h.sess, nil, req)
	}
	sess, sub, routed := h.resolveRoute(sid)
	if !routed {
		return declineElicitationResponse(), nil
	}
	return handleACPCreateElicitation(ctx, sess, sub, req)
}

// CompleteElicitation 实现 [acp.Client]，通知目标会话收敛并关闭对应 Elicitation 交互卡片。
func (h *acpClientHandler) CompleteElicitation(_ context.Context, params acp.CompleteElicitationNotification) error {
	if h != nil && h.sess != nil {
		h.sess.completeElicitation(params.ElicitationId)
	}
	return nil
}

func declineElicitationResponse() acp.CreateElicitationResponse {
	return acp.CreateElicitationResponse{
		Decline: &acp.CreateElicitationDecline{Action: "decline"},
	}
}

func cancelElicitationResponse() acp.CreateElicitationResponse {
	return acp.CreateElicitationResponse{
		Cancel: &acp.CreateElicitationCancel{Action: "cancel"},
	}
}

func extractElicitationScope(req acp.CreateElicitationRequest) (sid acp.SessionId, isRequestScope bool, ok bool) {
	switch {
	case req.Form != nil:
		if req.Form.Session != nil {
			return req.Form.Session.SessionId, false, true
		}
		if req.Form.Request != nil {
			return "", true, true
		}
		return "", false, false
	case req.Url != nil:
		if req.Url.Session != nil {
			return req.Url.Session.SessionId, false, true
		}
		if req.Url.Request != nil {
			return "", true, true
		}
		return "", false, false
	default:
		return "", false, false
	}
}

func handleACPCreateElicitation(
	ctx context.Context,
	sess *acpSession,
	sub *acpSubagentBinding,
	req acp.CreateElicitationRequest,
) (acp.CreateElicitationResponse, error) {
	if sess == nil {
		return declineElicitationResponse(), nil
	}
	subagentID := ""
	subagentTitle := ""
	if sub != nil {
		subagentID = string(sub.ChildSessionID)
		subagentTitle = sub.Title
	}

	var (
		interactionKind string
		toolName        string
		toolCallID      string
		inputJSON       string
		reason          string
		supportsRewrite bool
		elicitationID   acp.ElicitationId
		elicitationURL  string
	)
	switch {
	case req.Form != nil:
		interactionKind = "elicitation_form"
		toolName = "acp_elicitation_form"
		supportsRewrite = true
		reason = strings.TrimSpace(req.Form.Message)
		if req.Form.Session != nil && req.Form.Session.ToolCallId != nil {
			toolCallID = string(*req.Form.Session.ToolCallId)
		}
		if rawSchema, err := json.Marshal(req.Form.RequestedSchema); err == nil {
			inputJSON = string(rawSchema)
		} else {
			inputJSON = "{}"
		}
	case req.Url != nil:
		if err := validateElicitationURL(req.Url.Url); err != nil {
			slog.Warn("ACP elicitation url rejected by scheme policy", "url", req.Url.Url, "error", err)
			return declineElicitationResponse(), nil
		}
		interactionKind = "elicitation_url"
		toolName = "acp_elicitation_url"
		supportsRewrite = false
		reason = strings.TrimSpace(req.Url.Message)
		elicitationID = req.Url.ElicitationId
		elicitationURL = strings.TrimSpace(req.Url.Url)
		if req.Url.Session != nil && req.Url.Session.ToolCallId != nil {
			toolCallID = string(*req.Url.Session.ToolCallId)
		}
	default:
		return declineElicitationResponse(), nil
	}

	approvalID := "apr_" + uuid.NewString()
	pending := &pendingApproval{
		approvalID:    approvalID,
		toolCallID:    toolCallID,
		subagentID:    subagentID,
		elicitationID: elicitationID,
		ch:            make(chan contracts.ApprovalDecision, 1),
		cancelCh:      make(chan struct{}),
		completeCh:    make(chan struct{}),
	}

	if elicitationID != "" && sess.sharedConn != nil && sess.sharedConn.hasPendingElicitation(elicitationID) {
		slog.Warn("ACP mux declined duplicate active elicitationId across sessions", "elicitation_id", string(elicitationID))
		return declineElicitationResponse(), nil
	}

	sess.mu.Lock()
	if sess.closing || sess.closed {
		sess.mu.Unlock()
		return cancelElicitationResponse(), nil
	}
	if elicitationID != "" {
		if _, dup := sess.pendingElicitations[elicitationID]; dup {
			sess.mu.Unlock()
			slog.Warn("ACP session declined duplicate active elicitationId", "elicitation_id", string(elicitationID))
			return declineElicitationResponse(), nil
		}
		if sess.pendingElicitations == nil {
			sess.pendingElicitations = make(map[acp.ElicitationId]*pendingApproval)
		}
		sess.pendingElicitations[elicitationID] = pending
	}
	sess.pendingApprovals[approvalID] = pending
	sess.mu.Unlock()

	defer func() {
		sess.mu.Lock()
		if sess.pendingApprovals[approvalID] == pending {
			delete(sess.pendingApprovals, approvalID)
		}
		if elicitationID != "" && sess.pendingElicitations[elicitationID] == pending {
			delete(sess.pendingElicitations, elicitationID)
		}
		sess.mu.Unlock()
	}()

	sess.emit(contracts.CanonicalEvent{
		Kind:               contracts.CanonicalEventApprovalRequested,
		ApprovalID:         approvalID,
		ToolCallID:         toolCallID,
		ToolName:           toolName,
		InputJSON:          inputJSON,
		ApprovalReason:     reason,
		SupportsRewrite:    supportsRewrite,
		InteractionKind:    interactionKind,
		InteractionPrefill: elicitationURL,
		SubagentID:         subagentID,
		SubagentTitle:      subagentTitle,
		ElicitationID:      string(elicitationID),
		ElicitationURL:     elicitationURL,
		TimestampUnixMs:    time.Now().UnixMilli(),
	})

	turnCancelCh := sess.currentTurnCancelCh()

	select {
	case dec := <-pending.ch:
		switch dec.Kind {
		case corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
			corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW_ALWAYS:
			if req.Form != nil {
				content, err := parseElicitationFormContent(dec.UpdatedInputJSON)
				if err != nil {
					slog.Warn("ACP elicitation form payload validation failed, declining", "approval_id", approvalID, "error", err)
					return declineElicitationResponse(), nil
				}
				return acp.CreateElicitationResponse{
					Accept: &acp.CreateElicitationAccept{
						Action:  "accept",
						Content: content,
					},
				}, nil
			}
			return acp.CreateElicitationResponse{
				Accept: &acp.CreateElicitationAccept{Action: "accept"},
			}, nil
		default:
			return declineElicitationResponse(), nil
		}
	case <-pending.completeCh:
		return acp.CreateElicitationResponse{
			Accept: &acp.CreateElicitationAccept{Action: "accept"},
		}, nil
	case <-pending.cancelCh:
		return cancelElicitationResponse(), nil
	case <-turnCancelCh:
		return cancelElicitationResponse(), nil
	case <-sess.closedCh:
		return cancelElicitationResponse(), nil
	case <-ctx.Done():
		return cancelElicitationResponse(), nil
	}
}

// buildACPAllowedPaths 构造会话初始文件沙盒白名单：
// 虚拟项目模式下（projectID 非空或显式提供 SandboxAllowedPaths）严格仅纳入 effectiveCWD、显式附加目录与权威挂载集合，
// 绝不将主挂载 OriginRootPath（workspaceRoot）泄漏进仅授权给 Worktree 的白名单；单仓无虚拟项目模式才兼容纳入 workspaceRoot。
func buildACPAllowedPaths(projectID, workspaceRoot, effectiveCWD string, addDirs, sandboxAllowedPaths []string) []string {
	if strings.TrimSpace(projectID) != "" || len(sandboxAllowedPaths) > 0 {
		return mergeAllowedDirs(
			[]string{effectiveCWD},
			addDirs,
			sandboxAllowedPaths,
		)
	}
	return mergeAllowedDirs(
		[]string{effectiveCWD, workspaceRoot},
		addDirs,
	)
}

// UpdateSandboxAllowedPaths 原子替换运行中 ACP 会话的文件读写沙盒放行路径集合，
// 用于在虚拟项目动态增删挂载或热切 Worktree 后立即同步权限（卸载立撤、新挂立通），并保留显式静态附加目录。
func (s *acpSession) UpdateSandboxAllowedPaths(paths []string) {
	merged := mergeAllowedDirs([]string{s.effectiveCWD}, s.staticAddDirs, paths)
	s.mu.Lock()
	s.allowedPaths = merged
	s.mu.Unlock()
}

// NeedsWorkspaceReopen 报告最新放行路径集合 paths（叠加建会期显式静态附加目录）相对建会期传入的附加目录集合是否发生实质变更。
// 仅对挂载于共享连接池且对端声明支持会话级 AdditionalDirectories 的会话返回变更判定；
// 1:1 独占会话或不支持附加目录能力的代理恒返回 false。
func (s *acpSession) NeedsWorkspaceReopen(paths []string) bool {
	if !s.pooled || !s.supportsAdditionalDirs {
		return false
	}
	effectiveDirs := prepareACPAdditionalDirs(mergeAllowedDirs(s.staticAddDirs, paths), true)
	return fingerprintNormalizedDirs(effectiveDirs) != s.initialAddDirsFP
}

// fingerprintNormalizedDirs 将目录列表规范化为去重绝对路径并按字典序排序后生成稳定指纹。
func fingerprintNormalizedDirs(dirs []string) string {
	norm := mergeAllowedDirs(dirs)
	if len(norm) == 0 {
		return ""
	}
	sort.Strings(norm)
	return strings.Join(norm, "\x00")
}

func (s *acpSession) sandboxAllowedRoots() []string {
	s.mu.Lock()
	paths := append([]string(nil), s.allowedPaths...)
	s.mu.Unlock()
	if len(paths) > 0 {
		return paths
	}
	if s.projectID != "" {
		return mergeAllowedDirs([]string{s.effectiveCWD}, s.staticAddDirs)
	}
	return mergeAllowedDirs([]string{s.effectiveCWD, s.workspaceRoot}, s.staticAddDirs)
}

// validateWorkspacePath 确保 targetPath 在解析符号链接（包含尚未创建的叶节点与中间目录）后严格处于 workspaceRoot 内，
// 用于阻断任何路径穿越、工作区外绝对路径访问与符号链接逃逸攻击。
func validateWorkspacePath(workspaceRoot, targetPath string) (string, error) {
	if strings.TrimSpace(workspaceRoot) == "" {
		return "", errors.New("workspace root is empty")
	}
	return validateAllowedWorkspacePath(workspaceRoot, []string{workspaceRoot}, targetPath)
}

// validateAllowedWorkspacePath 基于 baseDir 解析相对路径并解析符号链接，校验最终真实路径严格落在
// allowedRoots（含投影根目录、活跃挂载 ActiveTargetPath 与共享 GitCommonDir）至少一个合法根之内。
func validateAllowedWorkspacePath(baseDir string, allowedRoots []string, targetPath string) (string, error) {
	_, _, resolved, err := resolveAllowedWorkspaceRoot(baseDir, allowedRoots, targetPath)
	return resolved, err
}

// resolveAllowedWorkspaceRoot 在校验 targetPath 未越界且不含悬空符号链接的前提下，
// 返回最精确命中的授权根真实路径、相对该根的安全子路径（供 [os.OpenRoot] 执行根内无 TOCTOU 读写）及规范绝对路径。
func resolveAllowedWorkspaceRoot(baseDir string, allowedRoots []string, targetPath string) (matchedRoot, relPath, resolvedPath string, err error) {
	if strings.TrimSpace(targetPath) == "" {
		return "", "", "", errors.New("path is empty")
	}
	if len(allowedRoots) == 0 {
		return "", "", "", errors.New("workspace root is empty")
	}

	resolvedBase := strings.TrimSpace(baseDir)
	if resolvedBase == "" {
		resolvedBase = allowedRoots[0]
	}
	baseAbs, err := filepath.Abs(resolvedBase)
	if err != nil {
		return "", "", "", fmt.Errorf("resolve base directory: %w", err)
	}
	baseReal, err := evalSymlinksAllowMissing(baseAbs)
	if err != nil {
		return "", "", "", fmt.Errorf("evaluate base directory symlinks: %w", err)
	}

	candidate := targetPath
	if !filepath.IsAbs(candidate) {
		candidate = filepath.Join(baseReal, candidate)
	}
	candidate = filepath.Clean(candidate)

	resolved, err := evalSymlinksAllowMissing(candidate)
	if err != nil {
		return "", "", "", fmt.Errorf("evaluate target path symlinks: %w", err)
	}

	bestRoot := ""
	bestRel := ""
	for _, allowed := range allowedRoots {
		trimmed := strings.TrimSpace(allowed)
		if trimmed == "" {
			continue
		}
		rootAbs, absErr := filepath.Abs(trimmed)
		if absErr != nil {
			continue
		}
		rootReal, evalErr := evalSymlinksAllowMissing(rootAbs)
		if evalErr != nil {
			continue
		}
		rel, relErr := filepath.Rel(rootReal, resolved)
		if relErr != nil {
			continue
		}
		if rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel) {
			if bestRoot == "" || len(rootReal) > len(bestRoot) {
				bestRoot = rootReal
				bestRel = rel
			}
		}
	}
	if bestRoot != "" {
		return bestRoot, bestRel, resolved, nil
	}
	return "", "", "", fmt.Errorf("path %q escapes allowed workspace roots", targetPath)
}

// evalSymlinksAllowMissing 对 p 最深的现存前缀目录解析真实符号链接路径，
// 再重新拼接尚未落盘的尾部子路径段；若任意路径分量本身为悬空符号链接则立即拒绝，防止写操作跟随悬空链接越界创建文件。
func evalSymlinksAllowMissing(p string) (string, error) {
	cleaned := filepath.Clean(p)
	var suffix []string
	cur := cleaned
	for {
		realPath, err := filepath.EvalSymlinks(cur)
		if err == nil {
			for i := len(suffix) - 1; i >= 0; i-- {
				realPath = filepath.Join(realPath, suffix[i])
			}
			return filepath.Clean(realPath), nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
		// 严格区分“缺失叶节点”与“悬空符号链接”：EvalSymlinks 对悬空链接同样返回 ENOENT，须经 Lstat 拦截。
		if info, lstatErr := os.Lstat(cur); lstatErr == nil && info.Mode()&os.ModeSymlink != 0 {
			return "", fmt.Errorf("dangling symlink %q is not allowed", cur)
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return cleaned, nil
		}
		suffix = append(suffix, filepath.Base(cur))
		cur = parent
	}
}

func mapApprovalDecisionToACP(kind corev1.ApprovalDecisionKind, options []acp.PermissionOption) acp.RequestPermissionOutcome {
	findKind := func(targets ...acp.PermissionOptionKind) (acp.PermissionOptionId, bool) {
		for _, target := range targets {
			for _, opt := range options {
				if opt.Kind == target {
					return opt.OptionId, true
				}
			}
		}
		return "", false
	}

	switch kind {
	case corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW_ALWAYS:
		if id, ok := findKind(acp.PermissionOptionKindAllowAlways, acp.PermissionOptionKindAllowOnce); ok {
			return acp.NewRequestPermissionOutcomeSelected(id)
		}
	case corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW:
		if id, ok := findKind(acp.PermissionOptionKindAllowOnce, acp.PermissionOptionKindAllowAlways); ok {
			return acp.NewRequestPermissionOutcomeSelected(id)
		}
	case corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_DENY:
		if id, ok := findKind(acp.PermissionOptionKindRejectOnce, acp.PermissionOptionKindRejectAlways); ok {
			return acp.NewRequestPermissionOutcomeSelected(id)
		}
		return acp.NewRequestPermissionOutcomeCancelled()
	default:
		return acp.NewRequestPermissionOutcomeCancelled()
	}

	if len(options) > 0 && kind != corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_DENY {
		return acp.NewRequestPermissionOutcomeSelected(options[0].OptionId)
	}
	return acp.NewRequestPermissionOutcomeCancelled()
}
