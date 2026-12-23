package daemon

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/workspace"
	"google.golang.org/grpc/codes"
)

type stubTokenRequiredPluginRuntime struct {
	PluginRuntimeServer
}

func (s *stubTokenRequiredPluginRuntime) InvokePluginAction(_ context.Context, _ *corev1.InvokePluginActionRequest) (*corev1.InvokePluginActionResponse, error) {
	return &corev1.InvokePluginActionResponse{
		Ok:           false,
		ErrorMessage: "执行 GitHub 写操作前，请先在插件详情的凭据配置中填写 GitHub 访问令牌",
	}, nil
}

func (s *stubTokenRequiredPluginRuntime) ListPluginSlashCommands(_ context.Context, _ *corev1.ListPluginSlashCommandsRequest) (*corev1.ListPluginSlashCommandsResponse, error) {
	return &corev1.ListPluginSlashCommandsResponse{}, nil
}

func (s *stubTokenRequiredPluginRuntime) InvokePluginSlashCommand(_ context.Context, _ *corev1.InvokePluginSlashCommandRequest) (*corev1.InvokePluginSlashCommandResponse, error) {
	return &corev1.InvokePluginSlashCommandResponse{
		Ok:           false,
		ErrorMessage: "GitHub 访问令牌无效或已过期，请在插件详情中重新配置访问令牌",
	}, nil
}

func (s *stubTokenRequiredPluginRuntime) CompletePluginMention(_ context.Context, _ *corev1.CompletePluginMentionRequest) (*corev1.CompletePluginMentionResponse, error) {
	return &corev1.CompletePluginMentionResponse{}, nil
}

func (s *stubTokenRequiredPluginRuntime) ResolvePluginMention(_ context.Context, _ *corev1.ResolvePluginMentionRequest) (*corev1.ResolvePluginMentionResponse, error) {
	return &corev1.ResolvePluginMentionResponse{}, nil
}

func (s *stubTokenRequiredPluginRuntime) SuggestPluginCommitMessage(_ context.Context, _ *corev1.SuggestPluginCommitMessageRequest) (*corev1.SuggestPluginCommitMessageResponse, error) {
	return &corev1.SuggestPluginCommitMessageResponse{}, nil
}

func TestGitPluginAndStreamStructuredErrors_Stage2A(t *testing.T) {
	ctxZh := ctxWithLocale(t.Context(), "zh-CN")

	// 1. Git / Workspace 域：非 Git 仓 + 非法分支名 + 脏 Worktree。
	wsMgr := workspace.NewManager()
	wsSrv := NewWorkspaceServer(wsMgr, nil)

	nonGitDir := t.TempDir()
	_, err := wsSrv.CreateWorktree(ctxZh, &corev1.CreateWorktreeRequest{
		WorkspaceRoot: nonGitDir,
		Branch:        "feat/demo",
	})
	code, _, info, lm, _ := extractStatusDetails(t, err)
	if code != codes.FailedPrecondition || info.GetReason() != string(contracts.ReasonProjectNotGitRepo) || lm.GetLocale() != "zh-CN" {
		t.Fatalf("non-git CreateWorktree: code=%v info=%+v lm=%+v", code, info, lm)
	}

	// 初始化真实 Git 仓库验证非法分支名与脏工作树。
	if _, lookErr := exec.LookPath("git"); lookErr == nil {
		gitDir := t.TempDir()
		runCmd := func(dir string, args ...string) {
			t.Helper()
			c := exec.Command("git", append([]string{"-C", dir}, args...)...)
			if out, runErr := c.CombinedOutput(); runErr != nil {
				t.Fatalf("git %v failed: %v (%s)", args, runErr, string(out))
			}
		}
		runCmd(gitDir, "init")
		runCmd(gitDir, "config", "user.email", "test@verdor.dev")
		runCmd(gitDir, "config", "user.name", "Verdor Test")
		if err := os.WriteFile(filepath.Join(gitDir, "README.md"), []byte("init\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		runCmd(gitDir, "add", "README.md")
		runCmd(gitDir, "commit", "-m", "initial")

		_, err = wsSrv.CreateWorktree(ctxZh, &corev1.CreateWorktreeRequest{
			WorkspaceRoot: gitDir,
			Branch:        "-bad..branch",
		})
		code, _, info, lm, br := extractStatusDetails(t, err)
		if code != codes.InvalidArgument || info.GetReason() != string(contracts.ReasonGitBranchInvalidName) || info.GetMetadata()["branch"] != "-bad..branch" {
			t.Fatalf("invalid branch: code=%v info=%+v", code, info)
		}
		if br == nil || br.GetFieldViolations()[0].GetField() != "branch" || lm.GetLocale() != "zh-CN" {
			t.Fatalf("invalid branch br/lm: br=%+v lm=%+v", br, lm)
		}

		wtResp, err := wsSrv.CreateWorktree(ctxZh, &corev1.CreateWorktreeRequest{
			WorkspaceRoot: gitDir,
			Branch:        "feat/dirty-check",
		})
		if err != nil {
			t.Fatalf("CreateWorktree(valid) failed: %v", err)
		}
		wtPath := wtResp.GetWorktree().GetPath()
		if err := os.WriteFile(filepath.Join(wtPath, "dirty.txt"), []byte("uncommitted"), 0o600); err != nil {
			t.Fatal(err)
		}
		_, err = wsSrv.RemoveWorktree(ctxZh, &corev1.RemoveWorktreeRequest{
			WorkspaceRoot: gitDir,
			WorktreePath:  wtPath,
			Force:         false,
		})
		code, _, info, lm, _ = extractStatusDetails(t, err)
		if code != codes.FailedPrecondition || info.GetReason() != string(contracts.ReasonWorktreeDirty) || info.GetMetadata()["mount_alias"] == "" {
			t.Fatalf("dirty worktree: code=%v info=%+v", code, info)
		}
		if lm.GetLocale() != "zh-CN" {
			t.Fatalf("dirty worktree lm mismatch: %+v", lm)
		}
	}

	// 2. 插件响应结构化错误：缺少访问令牌时自动填充 PLUGIN_SECRET_REQUIRED + plugin_name。
	plugSrv := NewPluginServerWithRuntime(nil, &stubTokenRequiredPluginRuntime{})
	actResp, err := plugSrv.InvokePluginAction(ctxZh, &corev1.InvokePluginActionRequest{
		PluginId: "verdor-github",
		ActionId: "comment",
	})
	if err != nil || actResp.GetOk() || actResp.GetErrorReason() != string(contracts.ReasonPluginSecretRequired) || actResp.GetErrorMetadata()["plugin_name"] != "GitHub" {
		t.Fatalf("InvokePluginAction secret required mismatch: resp=%+v err=%v", actResp, err)
	}
	slashResp, err := plugSrv.InvokePluginSlashCommand(ctxZh, &corev1.InvokePluginSlashCommandRequest{
		PluginId: "verdor-github",
		Command:  "pr",
	})
	if err != nil || slashResp.GetOk() || slashResp.GetErrorReason() != string(contracts.ReasonPluginSecretRequired) || slashResp.GetErrorMetadata()["plugin_name"] != "GitHub" {
		t.Fatalf("InvokePluginSlashCommand secret required mismatch: resp=%+v err=%v", slashResp, err)
	}

	// 3. 流式/通知事件结构化错误字段验证（TurnSettledEvent / CompactionUpdatedEvent / DaemonStatusNotice）。
	r1, _ := classifyTurnSettledError(corev1.TurnStatus_TURN_STATUS_FAILED, "", nil, "Media attachments can't answer the agent's pending question; reply in text")
	if r1 != string(contracts.ReasonSessionPendingQuestionTextOnly) {
		t.Fatalf("classifyTurnSettledError pending question = %q", r1)
	}
	r2, _ := classifyCompactionError("failed", "", nil, "context deadline exceeded")
	if r2 != string(contracts.ReasonDeadlineExceeded) {
		t.Fatalf("classifyCompactionError timeout = %q", r2)
	}

	bus := NewNoticeBus("epoch-2a", 0)
	defer bus.Close()
	bus.PublishDaemonStatusError("error", "project registration failed", contracts.NewCodedError(
		contracts.ErrInvalidArgument,
		contracts.ReasonProjectPathContainsVerdorRoot,
		"self-loop",
		map[string]string{
			"target_name":      "/Users/alice/VerdorDesktop",
			"runtime_dir_name": "/Users/alice/VerdorDesktop/.verdor-dev",
			"secret":           "must-drop",
		},
	))
	if len(bus.history) != 1 || bus.history[0].GetDaemonStatus() == nil {
		t.Fatalf("expected DaemonStatusNotice in bus history, got %+v", bus.history)
	}
	dn := bus.history[0].GetDaemonStatus()
	if dn.GetErrorReason() != string(contracts.ReasonProjectPathContainsVerdorRoot) {
		t.Fatalf("DaemonStatusNotice.ErrorReason = %q", dn.GetErrorReason())
	}
	if dn.GetErrorMetadata()["target_name"] != "VerdorDesktop" || dn.GetErrorMetadata()["runtime_dir_name"] != ".verdor-dev" {
		t.Fatalf("DaemonStatusNotice.ErrorMetadata = %+v", dn.GetErrorMetadata())
	}
	if _, leaked := dn.GetErrorMetadata()["secret"]; leaked {
		t.Fatal("DaemonStatusNotice.ErrorMetadata leaked non-whitelisted key")
	}
}
