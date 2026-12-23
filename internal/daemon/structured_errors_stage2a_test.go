package daemon

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/project"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func ctxWithLocale(parent context.Context, locale string) context.Context {
	return metadata.NewIncomingContext(parent, metadata.Pairs(contracts.MetadataClientLocale, locale))
}

func extractStatusDetails(t *testing.T, err error) (codes.Code, string, *errdetails.ErrorInfo, *errdetails.LocalizedMessage, *errdetails.BadRequest) {
	t.Helper()
	if err == nil {
		t.Fatal("expected non-nil error")
	}
	st, ok := status.FromError(err)
	if !ok {
		t.Fatalf("expected gRPC status error, got %T (%v)", err, err)
	}
	var (
		info   *errdetails.ErrorInfo
		locMsg *errdetails.LocalizedMessage
		badReq *errdetails.BadRequest
	)
	for _, d := range st.Details() {
		switch typed := d.(type) {
		case *errdetails.ErrorInfo:
			info = typed
		case *errdetails.LocalizedMessage:
			locMsg = typed
		case *errdetails.BadRequest:
			badReq = typed
		}
	}
	return st.Code(), st.Message(), info, locMsg, badReq
}

func assertNoSensitivePrefix(t *testing.T, sensitivePrefix string, statusMsg string, info *errdetails.ErrorInfo, locMsg *errdetails.LocalizedMessage, badReq *errdetails.BadRequest) {
	t.Helper()
	if sensitivePrefix == "" {
		return
	}
	if strings.Contains(statusMsg, sensitivePrefix) {
		t.Errorf("Status.Message leaked sensitive prefix %q: %q", sensitivePrefix, statusMsg)
	}
	if info != nil {
		for k, v := range info.GetMetadata() {
			if strings.Contains(v, sensitivePrefix) {
				t.Errorf("ErrorInfo.Metadata[%q] leaked sensitive prefix %q: %q", k, sensitivePrefix, v)
			}
		}
	}
	if locMsg != nil && strings.Contains(locMsg.GetMessage(), sensitivePrefix) {
		t.Errorf("LocalizedMessage leaked sensitive prefix %q: %q", sensitivePrefix, locMsg.GetMessage())
	}
	if badReq != nil {
		for _, fv := range badReq.GetFieldViolations() {
			if strings.Contains(fv.GetDescription(), sensitivePrefix) {
				t.Errorf("FieldViolation(%q) leaked sensitive prefix %q: %q", fv.GetField(), sensitivePrefix, fv.GetDescription())
			}
		}
	}
}

func TestProjectAndPresetStructuredErrors_BilingualAndNoPathLeak(t *testing.T) {
	baseDir := t.TempDir()
	// 构造含运行数据目录的宿主机嵌套目录结构，复现实机自环登记场景。
	hostOuter := filepath.Join(baseDir, "VerdorDesktop")
	runtimeRoot := filepath.Join(hostOuter, ".verdor-dev")
	daemonDir := filepath.Join(runtimeRoot, "daemon")
	projectsDir := filepath.Join(daemonDir, "p")
	insideDir := filepath.Join(runtimeRoot, "inner-folder")
	repoDir := filepath.Join(baseDir, "MyAppRepo")
	otherRepoDir := filepath.Join(baseDir, "OtherRepo")
	plainFile := filepath.Join(baseDir, "not-a-dir.txt")
	missingDir := filepath.Join(baseDir, "missing-folder")

	for _, dir := range []string{projectsDir, insideDir, repoDir, otherRepoDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(plainFile, []byte("hello"), 0o600); err != nil {
		t.Fatal(err)
	}
	symlinkDir := filepath.Join(baseDir, "sym-repo")
	if runtime.GOOS != "windows" {
		if err := os.Symlink(otherRepoDir, symlinkDir); err != nil {
			t.Fatal(err)
		}
	}

	store, err := storage.Open(filepath.Join(daemonDir, "test.sqlite3"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	pm := project.NewManager(store, contracts.Paths{
		RootDir:     runtimeRoot,
		DaemonDir:   daemonDir,
		ProjectsDir: projectsDir,
	}, nil)
	srv := NewProjectServer(pm, nil, nil)

	// 先成功登记一个合法项目并绑定至活跃项目 + 创建一个预设，供后续不可变/占用/重名/版本冲突校验。
	regResp, err := srv.RegisterRepo(t.Context(), &corev1.RegisterRepoRequest{
		OriginRootPath: repoDir,
		DisplayName:    "MyApp",
	})
	if err != nil {
		t.Fatalf("RegisterRepo(valid) failed: %v", err)
	}
	repoID := regResp.GetRepo().GetRepoId()
	if _, err := pm.CreateProject(t.Context(), "ActiveProj", []string{repoID}); err != nil {
		t.Fatalf("CreateProject failed: %v", err)
	}
	presetResp, err := srv.SaveWorkspacePreset(t.Context(), &corev1.SaveWorkspacePresetRequest{
		Name:    "FrontendTeam",
		RepoIds: []string{repoID},
	})
	if err != nil {
		t.Fatalf("SaveWorkspacePreset(initial) failed: %v", err)
	}
	presetID := presetResp.GetPreset().GetWorkspaceId()

	for _, loc := range []struct {
		header     string
		wantLocale string
	}{
		{header: "zh-CN", wantLocale: "zh-CN"},
		{header: "en-US", wantLocale: "en-US"},
	} {
		t.Run(loc.wantLocale, func(t *testing.T) {
			ctx := ctxWithLocale(t.Context(), loc.header)

			// 1. 自环目录：PROJECT_PATH_CONTAINS_VERDOR_ROOT + origin_root_path FieldViolation + 无绝对前缀泄漏。
			_, err := srv.RegisterRepo(ctx, &corev1.RegisterRepoRequest{OriginRootPath: hostOuter})
			code, msg, info, lm, br := extractStatusDetails(t, err)
			if code != codes.InvalidArgument || info.GetReason() != string(contracts.ReasonProjectPathContainsVerdorRoot) {
				t.Fatalf("self-loop: code=%v reason=%q", code, info.GetReason())
			}
			if info.GetMetadata()["target_name"] != "VerdorDesktop" || info.GetMetadata()["runtime_dir_name"] != ".verdor-dev" {
				t.Fatalf("self-loop metadata mismatch: %+v", info.GetMetadata())
			}
			if lm == nil || lm.GetLocale() != loc.wantLocale || !strings.Contains(lm.GetMessage(), "VerdorDesktop") {
				t.Fatalf("self-loop localized message mismatch: %+v", lm)
			}
			if br == nil || len(br.GetFieldViolations()) != 1 || br.GetFieldViolations()[0].GetField() != "origin_root_path" {
				t.Fatalf("self-loop field violation mismatch: %+v", br)
			}
			assertNoSensitivePrefix(t, baseDir, msg, info, lm, br)

			// 2. 运行数据内部目录：PROJECT_PATH_INSIDE_VERDOR_ROOT。
			_, err = srv.RegisterRepo(ctx, &corev1.RegisterRepoRequest{OriginRootPath: insideDir})
			code, msg, info, lm, br = extractStatusDetails(t, err)
			if code != codes.InvalidArgument || info.GetReason() != string(contracts.ReasonProjectPathInsideVerdorRoot) {
				t.Fatalf("inside-verdor: code=%v reason=%q", code, info.GetReason())
			}
			if info.GetMetadata()["target_name"] != "inner-folder" || lm.GetLocale() != loc.wantLocale {
				t.Fatalf("inside-verdor meta/locale mismatch: meta=%+v lm=%+v", info.GetMetadata(), lm)
			}
			if br == nil || br.GetFieldViolations()[0].GetField() != "origin_root_path" {
				t.Fatalf("inside-verdor field violation mismatch: %+v", br)
			}
			assertNoSensitivePrefix(t, baseDir, msg, info, lm, br)

			// 3. 不存在目录：PROJECT_PATH_NOT_FOUND。
			_, err = srv.RegisterRepo(ctx, &corev1.RegisterRepoRequest{OriginRootPath: missingDir})
			code, msg, info, lm, br = extractStatusDetails(t, err)
			if code != codes.NotFound || info.GetReason() != string(contracts.ReasonProjectPathNotFound) || info.GetMetadata()["target_name"] != "missing-folder" {
				t.Fatalf("not-found: code=%v info=%+v", code, info)
			}
			if lm.GetLocale() != loc.wantLocale || br == nil || br.GetFieldViolations()[0].GetField() != "origin_root_path" {
				t.Fatalf("not-found lm/br mismatch: lm=%+v br=%+v", lm, br)
			}
			assertNoSensitivePrefix(t, baseDir, msg, info, lm, br)

			// 4. 非目录文件：PROJECT_PATH_NOT_DIRECTORY。
			_, err = srv.RegisterRepo(ctx, &corev1.RegisterRepoRequest{OriginRootPath: plainFile})
			code, msg, info, lm, br = extractStatusDetails(t, err)
			if code != codes.InvalidArgument || info.GetReason() != string(contracts.ReasonProjectPathNotDirectory) || info.GetMetadata()["target_name"] != "not-a-dir.txt" {
				t.Fatalf("not-dir: code=%v info=%+v", code, info)
			}
			if lm.GetLocale() != loc.wantLocale || br == nil || br.GetFieldViolations()[0].GetField() != "origin_root_path" {
				t.Fatalf("not-dir lm/br mismatch: lm=%+v br=%+v", lm, br)
			}
			assertNoSensitivePrefix(t, baseDir, msg, info, lm, br)

			// 5. 符号链接目录：PROJECT_PATH_SYMLINK_FORBIDDEN。
			if runtime.GOOS != "windows" {
				_, err = srv.RegisterRepo(ctx, &corev1.RegisterRepoRequest{OriginRootPath: symlinkDir})
				code, msg, info, lm, br = extractStatusDetails(t, err)
				if code != codes.InvalidArgument || info.GetReason() != string(contracts.ReasonProjectPathSymlinkForbidden) || info.GetMetadata()["target_name"] != "sym-repo" {
					t.Fatalf("symlink: code=%v info=%+v", code, info)
				}
				if lm.GetLocale() != loc.wantLocale || br == nil || br.GetFieldViolations()[0].GetField() != "origin_root_path" {
					t.Fatalf("symlink lm/br mismatch: lm=%+v br=%+v", lm, br)
				}
				assertNoSensitivePrefix(t, baseDir, msg, info, lm, br)
			}

			// 6. 路径不可变：UpdateRegisteredRepo -> PROJECT_PATH_IMMUTABLE。
			_, err = srv.UpdateRegisteredRepo(ctx, &corev1.UpdateRegisteredRepoRequest{
				RepoId:         repoID,
				OriginRootPath: otherRepoDir,
			})
			code, msg, info, lm, br = extractStatusDetails(t, err)
			if code != codes.InvalidArgument || info.GetReason() != string(contracts.ReasonProjectPathImmutable) || info.GetMetadata()["repo_name"] != "MyApp" {
				t.Fatalf("immutable: code=%v info=%+v", code, info)
			}
			if lm.GetLocale() != loc.wantLocale || br == nil || br.GetFieldViolations()[0].GetField() != "origin_root_path" {
				t.Fatalf("immutable lm/br mismatch: lm=%+v br=%+v", lm, br)
			}
			assertNoSensitivePrefix(t, baseDir, msg, info, lm, br)

			// 7. 占用中移出：UnregisterRepo -> PROJECT_REPO_IN_USE + repo_name + project_count。
			_, err = srv.UnregisterRepo(ctx, &corev1.UnregisterRepoRequest{RepoId: repoID})
			code, _, info, lm, _ = extractStatusDetails(t, err)
			if code != codes.FailedPrecondition || info.GetReason() != string(contracts.ReasonProjectRepoInUse) {
				t.Fatalf("repo-in-use: code=%v info=%+v", code, info)
			}
			if info.GetMetadata()["repo_name"] != "MyApp" || info.GetMetadata()["project_count"] != "1" || lm.GetLocale() != loc.wantLocale {
				t.Fatalf("repo-in-use meta/lm mismatch: meta=%+v lm=%+v", info.GetMetadata(), lm)
			}

			// 8. SaveWorkspacePreset 重名：PRESET_NAME_TAKEN + name FieldViolation + workspace_name。
			_, err = srv.SaveWorkspacePreset(ctx, &corev1.SaveWorkspacePresetRequest{
				Name:    "frontendteam",
				RepoIds: []string{repoID},
			})
			code, _, info, lm, br = extractStatusDetails(t, err)
			if code != codes.AlreadyExists || info.GetReason() != string(contracts.ReasonPresetNameTaken) || info.GetMetadata()["workspace_name"] != "frontendteam" {
				t.Fatalf("preset-name-taken: code=%v info=%+v", code, info)
			}
			if lm.GetLocale() != loc.wantLocale || br == nil || br.GetFieldViolations()[0].GetField() != "name" {
				t.Fatalf("preset-name-taken lm/br mismatch: lm=%+v br=%+v", lm, br)
			}

			// 9. SaveWorkspacePreset 版本冲突：PRESET_REVISION_MISMATCH + workspace_name。
			_, err = srv.SaveWorkspacePreset(ctx, &corev1.SaveWorkspacePresetRequest{
				WorkspaceId:      presetID,
				ExpectedRevision: 99,
				Name:             "FrontendTeam",
				RepoIds:          []string{repoID},
			})
			code, _, info, lm, _ = extractStatusDetails(t, err)
			if code != codes.Aborted || info.GetReason() != string(contracts.ReasonPresetRevisionMismatch) || info.GetMetadata()["workspace_name"] != "FrontendTeam" {
				t.Fatalf("preset-rev-mismatch: code=%v info=%+v", code, info)
			}
			if lm.GetLocale() != loc.wantLocale {
				t.Fatalf("preset-rev-mismatch lm mismatch: %+v", lm)
			}
		})
	}
}
