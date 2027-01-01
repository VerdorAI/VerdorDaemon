package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/VerdorAI/VerdorDaemon/internal/modelcatalog"
	"github.com/VerdorAI/VerdorDaemon/internal/nativetool"
	"github.com/VerdorAI/VerdorDaemon/internal/modelid"
	"github.com/VerdorAI/VerdorDaemon/internal/redact"
	"github.com/VerdorAI/VerdorDaemon/internal/rpcerr"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 会话生命周期、快照与路由方法
// ==============================

// CreateSession 校验或创建虚拟项目空间（当注入 [contracts.ProjectManager] 时支持复用 project_id、
// 勾选 repo_ids、0 挂载空沙盒或兼容旧 workspace_root 自动包装）、解析全局指令快照、
// 打开底层 [contracts.HarnessSession]、持久化会话记录并启动对应的 [SessionActor]。
//
// 当 req 为 nil 时返回 [codes.InvalidArgument]；当请求自动创建 Worktree 而工作区管理器未配置时返回
// [codes.FailedPrecondition]；若池已关闭则返回 [codes.Unavailable] 并回滚关闭新建的 Actor。
func (p *DaemonCorePool) CreateSession(ctx context.Context, req *corev1.CreateSessionRequest) (*corev1.CreateSessionResponse, error) {
	summary, err := p.createSessionWithObserver(ctx, req, nil)
	if err != nil {
		return nil, err
	}
	return &corev1.CreateSessionResponse{Session: summary}, nil
}

// CreateSessionStream 与 [DaemonCorePool.CreateSession] 共用同一套建会核心管线，
// 并在各真实执行阶段即时向流推送 [corev1.BootstrapStepEvent]；遇外部引擎鉴权失败时清理未落库资源、
// 下发 [corev1.BootstrapAuthRequiredEvent] 并正常结束流；成功后下发 `ready` 阶段及 [corev1.BootstrapReadyEvent]。
func (p *DaemonCorePool) CreateSessionStream(req *corev1.CreateSessionRequest, stream corev1.SessionService_CreateSessionStreamServer) error {
	if stream == nil {
		return status.Error(codes.InvalidArgument, "stream is required")
	}
	obs := newStreamBootstrapObserver(stream)
	if _, err := p.createSessionWithObserver(stream.Context(), req, obs); err != nil {
		return err
	}
	return obs.sendErr()
}

type createSessionObserver interface {
	onStep(phase string, stepStatus corev1.BootstrapStepStatus, target, detail, errMsg string, durationMs uint64, errOpt ...error)
	onStepStructured(phase string, stepStatus corev1.BootstrapStepStatus, target, detail, errMsg string, durationMs uint64, reason contracts.ErrorReason, meta map[string]string)
	onAuthRequired(ev *corev1.BootstrapAuthRequiredEvent)
	onReady(summary *corev1.SessionSummary)
	sendErr() error
}

type streamBootstrapObserver struct {
	mu     sync.Mutex
	stream corev1.SessionService_CreateSessionStreamServer
	err    error
}

func newStreamBootstrapObserver(stream corev1.SessionService_CreateSessionStreamServer) *streamBootstrapObserver {
	return &streamBootstrapObserver{stream: stream}
}

func (o *streamBootstrapObserver) send(frame *corev1.CreateSessionStreamFrame) {
	if o == nil || o.stream == nil || frame == nil {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.err != nil {
		return
	}
	if ctxErr := o.stream.Context().Err(); ctxErr != nil {
		o.err = mapDomainError(ctxErr)
		return
	}
	if err := o.stream.Send(frame); err != nil {
		o.err = err
	}
}

func (o *streamBootstrapObserver) onStep(phase string, stepStatus corev1.BootstrapStepStatus, target, detail, errMsg string, durationMs uint64, errOpt ...error) {
	var reason contracts.ErrorReason
	var meta map[string]string
	if stepStatus == corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_FAILED && len(errOpt) > 0 && errOpt[0] != nil {
		reason, meta = rpcerr.ExtractErrorReason(errOpt[0])
	}
	o.onStepStructured(phase, stepStatus, target, detail, errMsg, durationMs, reason, meta)
}

func (o *streamBootstrapObserver) onStepStructured(phase string, stepStatus corev1.BootstrapStepStatus, target, detail, errMsg string, durationMs uint64, reason contracts.ErrorReason, meta map[string]string) {
	ev := &corev1.BootstrapStepEvent{
		Phase:        phase,
		Status:       stepStatus,
		Target:       target,
		Detail:       detail,
		DurationMs:   durationMs,
		ErrorMessage: errMsg,
	}
	if reason != "" {
		ev.ErrorReason = string(reason)
	}
	if safeMeta := redact.SanitizeErrorMetadata(meta); len(safeMeta) > 0 {
		ev.ErrorMetadata = safeMeta
	}
	o.send(&corev1.CreateSessionStreamFrame{
		Event: &corev1.CreateSessionStreamFrame_Step{
			Step: ev,
		},
	})
}

func (o *streamBootstrapObserver) onAuthRequired(ev *corev1.BootstrapAuthRequiredEvent) {
	if ev == nil {
		return
	}
	o.send(&corev1.CreateSessionStreamFrame{
		Event: &corev1.CreateSessionStreamFrame_AuthRequired{
			AuthRequired: ev,
		},
	})
}

func (o *streamBootstrapObserver) onReady(summary *corev1.SessionSummary) {
	o.send(&corev1.CreateSessionStreamFrame{
		Event: &corev1.CreateSessionStreamFrame_Ready{
			Ready: &corev1.BootstrapReadyEvent{
				Session: summary,
			},
		},
	})
}

func (o *streamBootstrapObserver) sendErr() error {
	if o == nil {
		return nil
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.err
}

type resolvedWorkspaceContext struct {
	projectID     string
	projectionDir string
	projDetails   *contracts.ProjectDetails
	ownedProjID   string // 本次新建的临时项目或子会话项目 ID，失败/取消时须回滚清理
	wsRoot        string
	effectiveCWD  string
	wtPath        string
	wtBranch      string
	reposSummary  string
	sandboxPaths  []string
}

func (p *DaemonCorePool) createSessionWithObserver(
	ctx context.Context,
	req *corev1.CreateSessionRequest,
	observer createSessionObserver,
) (*corev1.SessionSummary, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return nil, mapDomainError(ctxErr)
	}

	// 前置校验初始预带标签（design/0082）：建会即绑定 origin="user"，不写入首轮 session_context_deltas。
	initialTagIDs := utility.UniqueTrimmed(req.GetInitialTagIds()...)
	if len(initialTagIDs) > contracts.MaxSessionTags {
		return nil, status.Errorf(codes.InvalidArgument, "initial_tag_ids cannot exceed %d tags", contracts.MaxSessionTags)
	}
	if len(initialTagIDs) > 0 {
		if p.store == nil {
			return nil, status.Error(codes.FailedPrecondition, "store unavailable")
		}
		for _, tid := range initialTagIDs {
			if _, tErr := p.store.GetTagDefinition(ctx, tid); tErr != nil {
				return nil, mapDomainError(tErr)
			}
		}
	}

	bootstrapStart := time.Now()
	emitStep := func(phase string, stepStatus corev1.BootstrapStepStatus, target, detail, errMsg string, durationMs uint64, errOpt ...error) {
		if observer == nil {
			return
		}
		observer.onStep(phase, stepStatus, target, detail, errMsg, durationMs, errOpt...)
	}

	reqProviderID := contracts.NormalizeProviderID(req.GetProviderId())
	harnessKind := req.GetHarnessKind()
	if reqProviderID != "" && harnessKind != corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
		expectedKind := contracts.HarnessKindForProviderID(reqProviderID)
		if expectedKind != corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED && expectedKind != harnessKind {
			return nil, status.Errorf(codes.InvalidArgument, "provider_id %q conflicts with harness_kind %s", reqProviderID, harnessKind.String())
		}
	}
	if harnessKind == corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
		if reqProviderID != "" {
			harnessKind = contracts.HarnessKindForProviderID(reqProviderID)
		} else {
			harnessKind = corev1.HarnessKind_HARNESS_KIND_BAMBOO
		}
	}
	effectiveProviderID := contracts.ResolveEffectiveProviderID(reqProviderID, harnessKind)
	resolvedAccountID := strings.TrimSpace(req.GetAccountId())
	if resolvedAccountID == "" {
		resolvedAccountID = p.resolveDefaultAccountID(ctx, effectiveProviderID)
	} else {
		resolvedAccountID = contracts.NormalizeAccountID(resolvedAccountID)
	}

	// P0 安全守卫：远端通道在 allow_remote_update=false 时拒绝任何影响宿主机执行命令/路径/环境变量的 harness_options。
	if contracts.IsRemoteOrigin(ctx) {
		if badKey := contracts.FindDisallowedRemoteHarnessOptionKey(req.GetHarnessOptions()); badKey != "" {
			allowRemote := false
			if p.config != nil {
				if sCfg, sErr := p.config.Settings(ctx); sErr == nil && sCfg != nil {
					_, allowRemote = contracts.ResolveUpdateConfig(sCfg.Update)
				}
			}
			if !allowRemote {
				return nil, status.Errorf(codes.PermissionDenied, "remote override of harness option %q is disabled by host settings (update.allow_remote_update=false)", badKey)
			}
		}
	}

	sessionID := "sess_" + uuid.NewString()
	parentID := strings.TrimSpace(req.GetParentSessionId())
	spawnPurpose := strings.TrimSpace(req.GetSpawnPurpose())
	var (
		parentRec        *contracts.SessionRecord
		subDepth         uint32
		subState         string
		releaseChildSlot func()
	)
	if parentID != "" {
		var err error
		parentRec, err = p.getSessionRecord(ctx, parentID)
		if err != nil {
			return nil, err
		}
		if parentRec == nil {
			return nil, status.Errorf(codes.NotFound, "parent session %q not found", parentID)
		}
		// 严格单层派发红线：仅 depth=0 顶层会话可派生 Verdor SubSession，子会话禁再派生。
		if parentRec.SubSessionDepth >= contracts.MaxSubSessionDepth || strings.TrimSpace(parentRec.ParentSessionID) != "" {
			return nil, status.Errorf(
				codes.FailedPrecondition,
				"subsession %q cannot spawn nested Verdor SubSession (max_subsession_depth=%d); use the underlying harness's native SubAgent for inner subtasks",
				parentID,
				contracts.MaxSubSessionDepth,
			)
		}
		// 单父活跃并发子会话上限与父删除阻断：在池级配额锁内原子预留名额，直至落库并注册 Actor（或失败退出）后释放。
		releaseChildSlot, err = p.reserveChildSlot(ctx, parentID)
		if err != nil {
			return nil, err
		}
		defer releaseChildSlot()

		subDepth = contracts.MaxSubSessionDepth
		subState = contracts.SubSessionStateRunning
	}

	effectiveHarnessOpts, resolvedPermMode := p.resolveSessionHarnessPermissionOptions(
		parentID,
		parentRec,
		harnessKind,
		effectiveProviderID,
		req.GetHarnessOptions(),
	)

	pm := p.projectManager()
	if pm != nil && parentID != "" {
		// 子会话必须拥有独立虚拟项目空间 p/<sub_hash>/，仅允许空（0 挂载沙盒）或指定 repo_ids，
		// 严禁混传不支持的 project_id、workspace_root 或 initial_mounts（其中 temp_clone 严禁向子会话开放）。
		if strings.TrimSpace(req.GetProjectId()) != "" || strings.TrimSpace(req.GetWorkspaceRoot()) != "" {
			return nil, status.Error(codes.InvalidArgument, "subsession CreateSession does not accept project_id or workspace_root; pass repo_ids or leave empty for a 0-mount isolated project")
		}
		if len(req.GetInitialMounts()) > 0 {
			for _, spec := range req.GetInitialMounts() {
				if spec.GetTempClone() != nil {
					return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
						contracts.ErrPermissionDenied,
						contracts.ReasonProjectTempCloneSubSessionForbidden,
						"temp_clone mounts are private to top-level sessions and forbidden in subsessions",
						nil,
					))
				}
			}
			return nil, status.Error(codes.InvalidArgument, "subsession CreateSession does not accept initial_mounts; pass repo_ids or leave empty for a 0-mount isolated project")
		}
	}

	wsCtx, err := p.resolveSessionProjectAndWorktree(ctx, pm, req, parentID, parentRec, sessionID, emitStep, observer)
	if err != nil {
		return nil, err
	}

	newCleanupCtx := func() (context.Context, context.CancelFunc) {
		return context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	}
	cleanupOwnedSubProj := func() {
		if wsCtx.ownedProjID != "" && pm != nil {
			cCtx, cancel := newCleanupCtx()
			defer cancel()
			_, _ = pm.DeleteProject(cCtx, wsCtx.ownedProjID, false)
		}
	}

	if ctxErr := ctx.Err(); ctxErr != nil {
		cleanupOwnedSubProj()
		return nil, mapDomainError(ctxErr)
	}

	var instruction contracts.InstructionSnapshot
	if p.config != nil {
		snap, err := p.config.ResolveInstruction(ctx)
		if err != nil {
			cleanupOwnedSubProj()
			return nil, mapDomainError(err)
		}
		if snap != nil {
			instruction = *snap
		}
	} else {
		instruction.Source = corev1.InstructionSource_INSTRUCTION_SOURCE_NONE
	}

	modelProvider, modelID := normalizeSessionModelPair(harnessKind, req.GetModelProvider(), req.GetModelId())

	title := strings.TrimSpace(req.GetTitle())
	if title == "" {
		switch {
		case spawnPurpose != "":
			title = singleLineSummary(spawnPurpose)
		case wsCtx.projDetails != nil && wsCtx.projDetails.Project != nil && strings.TrimSpace(wsCtx.projDetails.Project.DisplayName) != "":
			title = strings.TrimSpace(wsCtx.projDetails.Project.DisplayName)
		case wsCtx.wsRoot != "":
			title = filepath.Base(wsCtx.wsRoot)
		case pm != nil:
			loc := sessionLocaleOrLegacyZh(ctx)
			if parentID != "" {
				title = i18n.T(loc, "session.subsession", nil)
			} else {
				title = i18n.T(loc, "session.new_chat", nil)
			}
		default:
			title = filepath.Base(wsCtx.effectiveCWD)
		}
	}

	// 建会握手期登记只读上下文，确保外部 ACP 在 session/new 回调 verdor-mcp-bridge tools/list 时可解析尚未落库的会话与派生深度。
	p.mu.Lock()
	if p.openingSessions == nil {
		p.openingSessions = make(map[string]openingSessionContext)
	}
	p.openingSessions[sessionID] = openingSessionContext{
		projectID:       wsCtx.projectID,
		workspaceRoot:   wsCtx.wsRoot,
		effectiveCWD:    wsCtx.effectiveCWD,
		projectionDir:   wsCtx.projectionDir,
		parentSessionID: parentID,
		subSessionDepth: subDepth,
		harnessKind:     harnessKind,
		providerID:      effectiveProviderID,
	}
	p.mu.Unlock()
	defer func() {
		p.mu.Lock()
		delete(p.openingSessions, sessionID)
		p.mu.Unlock()
	}()

	// SubSession 继承父会话显式启停覆盖（挂载仓技能仍由独立虚拟项目隔离，design/0095）。
	if parentID != "" {
		p.cloneParentSkillOverrides(parentID, sessionID)
	}

	deferHarnessOpen := req.GetDeferHarnessOpen() && parentID == ""
	var (
		mcpSpec            *contracts.MCPBridgeSpec
		skillsSummary      string
		totalEnabledSkills uint32
	)
	skillTools := p.skillToolRouter()
	if !deferHarnessOpen && (p.SkillRegistry() != nil || p.MCPBridge() != nil) {
		skillStart := time.Now()
		emitStep("skill_mcp_prepare", corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_RUNNING, "", "", "", 0)
		skillCount, _ := p.prepareSessionSkillsWithCount(ctx, sessionID, wsCtx.projectID, wsCtx.wsRoot, wsCtx.projectionDir)

		var bridgeErr error
		mcpSpec, bridgeErr = p.issueMCPBridgeForSession(sessionID)
		if bridgeErr != nil {
			cCtx, cancel := newCleanupCtx()
			p.cleanupSessionRuntime(cCtx, sessionID, wsCtx.projectID, wsCtx.projectionDir)
			cancel()
			cleanupOwnedSubProj()
			emitStep(
				"skill_mcp_prepare",
				corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_FAILED,
				"",
				"",
				sanitizeBootstrapText(bridgeErr.Error(), sensitiveBootstrapPaths(wsCtx.projectionDir, wsCtx.wsRoot)...),
				uint64(time.Since(skillStart).Milliseconds()),
				bridgeErr,
			)
			return nil, mapDomainError(bridgeErr)
		}
		emitStep(
			"skill_mcp_prepare",
			corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_COMPLETED,
			formatSkillMCPTarget(sessionLocaleOrLegacyZh(ctx), skillCount, mcpSpec != nil),
			"",
			"",
			uint64(time.Since(skillStart).Milliseconds()),
		)
		hasMCPForSkills := mcpSpec != nil &&
			!(harnessKind == corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY && p.isAntigravityStreamJSONProtocol(ctx, sessionID, effectiveProviderID, effectiveHarnessOpts))
		skillsSummary, totalEnabledSkills = p.buildSessionSkillsSummaryForOpen(
			ctx,
			sessionID,
			wsCtx.projectID,
			wsCtx.wsRoot,
			harnessKind,
			hasMCPForSkills,
			skillTools != nil,
		)
	}

	if ctxErr := ctx.Err(); ctxErr != nil {
		cCtx, cancel := newCleanupCtx()
		p.cleanupSessionRuntime(cCtx, sessionID, wsCtx.projectID, wsCtx.projectionDir)
		cancel()
		cleanupOwnedSubProj()
		return nil, mapDomainError(ctxErr)
	}

	var hSess contracts.HarnessSession
	var caps *corev1.HarnessCapabilities
	var configOpts []*corev1.SessionConfigOption
	var extSessionID string
	if deferHarnessOpen {
		// 延迟激活建会快路径：跳过同步 OpenSession 阻塞，立刻落库建好休眠 Actor 并返回 SessionSummary，
		// 首条消息落库后由 SessionActor 在后台单飞激活底层 Harness 并同步刷出真实能力与配置项。
		_, hasDeliveryStore := p.store.(contracts.DeliveryStore)
		caps = applyAuthoritativeDeliveryCapabilities(
			&corev1.HarnessCapabilities{SupportsStreaming: true},
			nil,
			harnessKind,
			hasDeliveryStore,
		)
	} else if p.harnesses != nil {
		p.enforceMaxLiveProcessesForNewOpen(ctx, harnessKind, sessionID)

		providerID := effectiveProviderID
		if providerID == "" {
			providerID = harnessProviderID(harnessKind, modelProvider)
		}
		providerName := harnessProviderDisplayName(harnessKind, effectiveProviderID, effectiveHarnessOpts, modelProvider)
		isolationMode := p.resolveHarnessIsolationMode(ctx, harnessKind, effectiveProviderID)
		pluginTools, pluginRT := p.composeSessionTools(ctx, wsCtx.wsRoot, pm, subDepth)

		isExternal := harnessKind != corev1.HarnessKind_HARNESS_KIND_BAMBOO
		launchStart := time.Now()
		if isExternal {
			emitStep("harness_launch", corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_RUNNING, providerName, "", "", 0)
		} else {
			emitStep("acp_handshake", corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_RUNNING, providerName, "", "", 0)
		}

		hSess, err = p.harnesses.OpenSession(ctx, contracts.OpenSessionOptions{
			SessionID:              sessionID,
			ProjectID:              wsCtx.projectID,
			WorkspaceRoot:          wsCtx.wsRoot,
			EffectiveCWD:           wsCtx.effectiveCWD,
			HarnessKind:            harnessKind,
			ProviderID:             effectiveProviderID,
			AccountID:              resolvedAccountID,
			ModelProvider:          modelProvider,
			ModelID:                modelID,
			Instruction:            instruction,
			RegisteredReposSummary: wsCtx.reposSummary,
			SkillsSummary:          skillsSummary,
			SkillTools:             skillTools,
			ProposeRepoRename:      p.repoRenameTool(sessionID, parentID, harnessKind),
			SandboxAllowedPaths:    wsCtx.sandboxPaths,
			HarnessOptions:         effectiveHarnessOpts,
			PluginTools:            pluginTools,
			PluginRuntime:          pluginRT,
			PluginToolRouter:       p.pluginToolRouterForSession(),
			NativeExternalPlugins:  p.resolveNativeExternalPlugins(ctx),
			IsolationMode:          isolationMode,
			MCPBridge:              mcpSpec,
			ArtifactTools:          p.artifactToolRouter(),
			BrowserTools:           p.browserToolRouterForSession(ctx, sessionID),
			QuickShellTools:        p.quickShellToolRouter(),
			ComputerTools:          p.computerToolRouter(),
			ComputerTokenAuth:      p.computerTokenAuthenticator(),
			HasTempCloneMount:      p.projectHasTempCloneMountOrHistory(ctx, wsCtx.projectID, wsCtx.projDetails),
		})
		if err != nil {
			cCtx, cancel := newCleanupCtx()
			p.cleanupSessionRuntime(cCtx, sessionID, wsCtx.projectID, wsCtx.projectionDir)
			cancel()
			cleanupOwnedSubProj()

			elapsed := uint64(time.Since(launchStart).Milliseconds())
			if observer != nil {
				sensitive := sensitiveBootstrapPaths(wsCtx.projectionDir, wsCtx.wsRoot)
				if ctxErr := ctx.Err(); ctxErr != nil {
					failedPhase := "acp_handshake"
					if isExternal {
						failedPhase = "harness_launch"
					}
					emitStep(failedPhase, corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_FAILED, providerName, "", sanitizeBootstrapText(ctxErr.Error(), sensitive...), elapsed, ctxErr)
					return nil, mapDomainError(ctxErr)
				}
				if isBootstrapAuthRequiredError(err) {
					if isExternal {
						emitStep("harness_launch", corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_COMPLETED, providerName, "", "", elapsed)
						emitStep("acp_handshake", corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_RUNNING, providerName, "", "", 0)
					}
					reason := sanitizeBootstrapAuthReason(sessionLocaleOrLegacyZh(ctx), err.Error(), sensitive...)
					authURL := extractHTTPSURL(err.Error())
					var authMethods []*corev1.HarnessAuthMethod
					var authErr *contracts.AuthRequiredError
					if errors.As(err, &authErr) && authErr != nil {
						if authErr.ProviderID != "" {
							providerID = authErr.ProviderID
						}
						if authErr.AuthURL != "" && authURL == "" {
							authURL = authErr.AuthURL
						}
						authMethods = append(authMethods, authErr.AuthMethods...)
					}
					authAccountID := resolvedAccountID
					if authErr != nil && strings.TrimSpace(authErr.AccountID) != "" {
						authAccountID = contracts.NormalizeAccountID(authErr.AccountID)
					}
					authAccountLabel := ""
					if authErr != nil && strings.TrimSpace(authErr.AccountLabel) != "" {
						authAccountLabel = strings.TrimSpace(authErr.AccountLabel)
					} else {
						authAccountLabel = p.resolveAccountLabel(ctx, providerID, authAccountID)
					}
					observer.onStepStructured(
						"acp_handshake",
						corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_FAILED,
						providerName,
						"",
						reason,
						0,
						contracts.ReasonSessionAuthRequired,
						map[string]string{
							"provider_id": providerID,
							"account_id":  authAccountID,
						},
					)
					observer.onAuthRequired(&corev1.BootstrapAuthRequiredEvent{
						ProviderId:   providerID,
						ProviderName: providerName,
						AccountId:    authAccountID,
						AccountLabel: authAccountLabel,
						Reason:       reason,
						AuthUrl:      authURL,
						FailedPhase:  "acp_handshake",
						AuthMethods:  authMethods,
					})
					return nil, nil
				}
				failedPhase := "acp_handshake"
				if isExternal {
					failedPhase = "harness_launch"
				}
				emitStep(failedPhase, corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_FAILED, providerName, "", sanitizeBootstrapText(err.Error(), sensitive...), elapsed, err)
			}
			return nil, mapDomainError(err)
		}

		if ctxErr := ctx.Err(); ctxErr != nil {
			cCtx, cancel := newCleanupCtx()
			if hSess != nil {
				_ = hSess.Close(cCtx)
			}
			p.cleanupSessionRuntime(cCtx, sessionID, wsCtx.projectID, wsCtx.projectionDir)
			cancel()
			cleanupOwnedSubProj()
			return nil, mapDomainError(ctxErr)
		}

		_, hasDeliveryStore := p.store.(contracts.DeliveryStore)
		caps = applyAuthoritativeDeliveryCapabilities(hSess.Capabilities(), hSess, harnessKind, hasDeliveryStore)
		extSessionID = hSess.ExternalSessionID()
		if cfgSess, ok := hSess.(contracts.ConfigOptionsSession); ok {
			configOpts = cfgSess.ConfigOptions()
		}
		if modelVal := extractModelIDFromConfigOptions(configOpts); modelVal != "" {
			cfgProvider, cfgModelID := normalizeSessionModelPair(harnessKind, modelProvider, modelVal)
			_, _, isCompositeVal := contracts.SplitCompositeModelOptionValue(modelVal)
			if harnessKind == corev1.HarnessKind_HARNESS_KIND_BAMBOO {
				// Driver 已校验并补全唯一绑定，不能再将创建请求中的半组值拼入。
				modelProvider, modelID = normalizeSessionModelPair(harnessKind, "", modelVal)
			} else if harnessKind == corev1.HarnessKind_HARNESS_KIND_PI || isCompositeVal {
				if cfgProvider != "" && cfgModelID != "" {
					modelProvider = cfgProvider
					modelID = cfgModelID
				}
			} else if modelID == "" && cfgModelID != "" {
				if modelProvider == "" && cfgProvider != "" {
					modelProvider = cfgProvider
				}
				modelID = cfgModelID
			}
		}

		elapsed := uint64(time.Since(launchStart).Milliseconds())
		hasSkillToolsChannel := false
		if harnessKind == corev1.HarnessKind_HARNESS_KIND_BAMBOO {
			hasSkillToolsChannel = skillTools != nil
		} else if invSess, ok := hSess.(contracts.ContextInventorySession); ok && invSess != nil {
			hasSkillToolsChannel = invSess.ExposesMCPTools()
		} else {
			hasSkillToolsChannel = mcpSpec != nil
		}
		if hasSkillToolsChannel {
			p.alignSessionSkillsBaseline(ctx, sessionID)
		}
		detail := formatHandshakeDetail(sessionLocaleOrLegacyZh(ctx), configOpts)
		if isExternal {
			emitStep("harness_launch", corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_COMPLETED, providerName, "", "", elapsed)
			hsStart := time.Now()
			emitStep("acp_handshake", corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_RUNNING, providerName, "", "", 0)
			emitStep("acp_handshake", corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_COMPLETED, providerName, detail, "", uint64(time.Since(hsStart).Milliseconds()))
		} else {
			emitStep("acp_handshake", corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_COMPLETED, providerName, detail, "", elapsed)
		}
	}

	if ctxErr := ctx.Err(); ctxErr != nil {
		cCtx, cancel := newCleanupCtx()
		if hSess != nil {
			_ = hSess.Close(cCtx)
		}
		p.cleanupSessionRuntime(cCtx, sessionID, wsCtx.projectID, wsCtx.projectionDir)
		cancel()
		cleanupOwnedSubProj()
		return nil, mapDomainError(ctxErr)
	}
	if observer != nil && observer.sendErr() != nil {
		cCtx, cancel := newCleanupCtx()
		if hSess != nil {
			_ = hSess.Close(cCtx)
		}
		p.cleanupSessionRuntime(cCtx, sessionID, wsCtx.projectID, wsCtx.projectionDir)
		cancel()
		cleanupOwnedSubProj()
		return nil, observer.sendErr()
	}

	if resolvedPermMode != "" {
		configOpts = contracts.EnsureYOLOPermissionModeOptionLocalized(configOpts, resolvedPermMode, sessionLocaleOrLegacyZh(ctx))
	}

	nowMs := currentUnixMs()
	initialControlMode := req.GetInitialControlMode()
	if parentID != "" {
		if initialControlMode == corev1.SessionControlMode_SESSION_CONTROL_MODE_UNSPECIFIED {
			initialControlMode = corev1.SessionControlMode_SESSION_CONTROL_MODE_AI_MANAGED
		}
	} else {
		initialControlMode = contracts.NormalizeSessionControlMode(initialControlMode, subDepth, parentID)
	}
	spawnedByID := strings.TrimSpace(req.GetSpawnedBySessionId())
	rec := &contracts.SessionRecord{
		SessionID:            sessionID,
		ProjectID:            wsCtx.projectID,
		WorkspaceID:          strings.TrimSpace(req.GetWorkspaceId()),
		ParentSessionID:      parentID,
		SubSessionDepth:      subDepth,
		SubSessionState:      subState,
		SpawnPurpose:         spawnPurpose,
		ControlMode:          initialControlMode,
		ControlUpdatedUnixMs: nowMs,
		SpawnedBySessionID:   spawnedByID,
		HandoverToUser:       req.GetHandoverToUserAfterFirstTurn(),
		Title:                title,
		TitleIsPreview:       req.GetTitleIsPreview(),
		WorkspaceRoot:       wsCtx.wsRoot,
		EffectiveCWD:        wsCtx.effectiveCWD,
		WorktreePath:        wsCtx.wtPath,
		WorktreeBranch:      wsCtx.wtBranch,
		HarnessKind:         harnessKind,
		ProviderID:          effectiveProviderID,
		AccountID:           resolvedAccountID,
		AccountLabel:        p.resolveAccountLabel(ctx, effectiveProviderID, resolvedAccountID),
		HarnessCapabilities: caps,
		ConfigOptions:       configOpts,
		ExternalSessionID:   extSessionID,
		Instruction:         instruction,
		ModelProvider:       modelProvider,
		ModelID:             modelID,
		TurnStatus:          corev1.TurnStatus_TURN_STATUS_UNSPECIFIED,
		CreatedUnixMs:       nowMs,
		UpdatedUnixMs:       nowMs,
	}

	if p.store != nil {
		if err := p.store.CreateSession(ctx, rec); err != nil {
			cCtx, cancel := newCleanupCtx()
			if hSess != nil {
				_ = hSess.Close(cCtx)
			}
			p.cleanupSessionRuntime(cCtx, sessionID, wsCtx.projectID, wsCtx.projectionDir)
			cancel()
			cleanupOwnedSubProj()
			emitStep("ready", corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_FAILED, "", "", sanitizeBootstrapText(err.Error(), wsCtx.projectionDir, wsCtx.wsRoot), uint64(time.Since(bootstrapStart).Milliseconds()), err)
			return nil, mapDomainError(err)
		}
		p.invalidateUnarchivedTopLevelCount()
		if len(initialTagIDs) > 0 {
			_, _, boundTags, tagErr := p.store.ReplaceUserSessionTags(ctx, sessionID, initialTagIDs)
			if tagErr != nil {
				cCtx, cancel := newCleanupCtx()
				if hSess != nil {
					_ = hSess.Close(cCtx)
				}
				_ = p.store.DeleteSession(cCtx, sessionID)
				p.invalidateUnarchivedTopLevelCount()
				p.cleanupSessionRuntime(cCtx, sessionID, wsCtx.projectID, wsCtx.projectionDir)
				cancel()
				cleanupOwnedSubProj()
				emitStep("ready", corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_FAILED, "", "", sanitizeBootstrapText(tagErr.Error(), wsCtx.projectionDir, wsCtx.wsRoot), uint64(time.Since(bootstrapStart).Milliseconds()), tagErr)
				return nil, mapDomainError(tagErr)
			}
			protoTags := make([]*corev1.SessionTagBinding, 0, len(boundTags))
			for _, b := range boundTags {
				if b != nil {
					protoTags = append(protoTags, b.ToProto())
				}
			}
			rec.Tags = protoTags
		}
	}

	initialMCPToken := ""
	if mcpSpec != nil {
		initialMCPToken = mcpSpec.Token
	}
	var ensureFn func(context.Context, contracts.SessionRecord) (contracts.HarnessSession, string, error)
	if p.harnesses != nil {
		ensureFn = p.ensureSessionHarness
	}
	var (
		initBaseline       ContextStaticBaseline
		initSkillsInjected bool
	)
	if deferHarnessOpen {
		// 延迟激活建会快路径严禁同步全盘扫描技能目录；仅填零扫盘基础元数据，
		// 完整 ESTIMATED_ONLY 由首次 GetSessionSnapshot / WatchSession 或唤醒按需水合（design/0095）。
		initBaseline = p.buildLightweightDeferredStaticBaseline(ctx, *rec, wsCtx.reposSummary, effectiveHarnessOpts)
		initSkillsInjected = false
	} else {
		initBaseline, initSkillsInjected = p.buildContextStaticBaselineForSessionWithOpts(
			ctx,
			*rec,
			wsCtx.reposSummary,
			skillsSummary,
			totalEnabledSkills,
			effectiveHarnessOpts,
			hSess,
		)
	}
	actor := NewSessionActor(SessionActorConfig{
		Session:                       rec,
		Harness:                       hSess,
		Store:                         p.store,
		Config:                        p.config,
		ModelCatalog:                  p.modelCatalog,
		LookupNativeModelContext:      p.lookupNativeModelContext,
		OnUnmatchedModel:              p.onUnmatchedModel,
		Approvals:                     p.approvals,
		NoticeBus:                     p.noticeBus,
		CallbackBus:                   p.callbackBus,
		QuotaObserver:                 p.quotaObserver,
		BackgroundSink:                p.backgroundSink(),
		QuickShellRunner:              p.quickShellRunnerOrDefault(),
		OnResolveAccountLabel:         p.resolveAccountLabel,
		OnAutomationTurnSettled:       p.notifyAutomationTurnSettled,
		OnTurnSettledWorktreeReconcile: p.triggerAsyncWorktreeReconcileAfterTurn,
		Projects:                      pm,
		Skills:                        p.SkillRegistry(),
		ProjectionDir:                 wsCtx.projectionDir,
		OnResolveMountApproval:           p.resolveExternalToolApproval,
		OnListYOLOAutoApproveExternalIDs: p.externalApprovals.ListYOLOAutoApproveIDs,
		OnResolveChildApproval:        p.notifyChildApprovalResolved,
		OnResolveChildHarnessApproval: p.resolveChildHarnessApproval,
		OnSubSessionStateChanged:      p.handleSubSessionStateChanged,
		OnControlModeChanged:          p.handleControlModeChanged,
		OnListPendingApprovals:        p.listAggregatedPendingApprovalsForSession,
		OnSubSessionApprovalRequested: p.pushLiveFrameToParent,
		OnSubSessionApprovalResolved:  p.pushLiveFrameToParent,
		OnInterruptCleanupApprovals:   p.cancelSessionMemoryApprovalWaiters,
		OnEnsureHarness:               ensureFn,
		OnReopenHarness:               p.reopenSessionHarness,
		OnHibernateCleanup:            p.revokeMCPBridgeTokenStringIfMatch,
		OnHibernateBarrier:            p.registerSessionHibernateBarrier,
		OnWaitHibernateDone:           p.waitSessionHibernateDone,
		InitialMCPToken:                     initialMCPToken,
		InitialPlans:                        []*corev1.SessionPlanSnapshot{},
		InitialStaticContext:                &initBaseline,
		InitialStaticContextDeferred:        deferHarnessOpen,
		InitialSkillsInjectedInSystemPrompt: initSkillsInjected,
		OnBuildStaticBaseline: func(bCtx context.Context, r contracts.SessionRecord, h contracts.HarnessSession) (ContextStaticBaseline, bool) {
			return p.buildContextStaticBaselineForSession(bCtx, r, "", "", 0, h)
		},
		OnHydrateContextWindow: p.hydrateContextWindowForSession,
		InitialClientLocale:    explicitClientLocaleFromContext(ctx),
		recaps:                        p.recaps,
		autoTagger:                    p.autoTagger,
		OnFirstUserPrompt:             p.scheduleAutoSessionTitle,
		OnComputerTurnEnded:           p.revokeComputerTurn,
		OnBrowserTurnEnded:            p.standbyBrowserSession,
		OnArtifactTurnEnded:           p.releaseArtifactTurnLocks,
		OnIssueAutonomousComputerTurn: p.issueAutonomousComputerTurn,
		RollbackFactory:               p.rollbackFactory,
		WorkspaceCheckpointer:         p.workspaceCheckpointer,
		EditDiffTracker:               p.editDiff,
		DeliverySettings:              p.deliverySettings,
		OnResolveMaxCheckpoints: func() int {
			p.mu.RLock()
			live := p.actors[sessionID]
			p.mu.RUnlock()
			if live != nil {
				return p.resolveMaxRollbackCheckpoints(live.HarnessKind(), live.ProviderID(), sessionID)
			}
			return p.resolveMaxRollbackCheckpoints(rec.HarnessKind, rec.ProviderID, rec.SessionID)
		},
		OnResolveHeavyPreForkMaxCheckpoints: func() int {
			p.mu.RLock()
			live := p.actors[sessionID]
			p.mu.RUnlock()
			if live != nil {
				return p.resolveHeavyPreForkMaxRollbackCheckpoints(live.HarnessKind(), live.ProviderID(), sessionID)
			}
			return p.resolveHeavyPreForkMaxRollbackCheckpoints(rec.HarnessKind, rec.ProviderID, rec.SessionID)
		},
		OnPurgeQueued:     p.notifyPurgeWorker,
		DaemonEpoch:       p.daemonEpoch,
		HeartbeatInterval: p.heartbeatInterval,
		SubscriberBufSize: p.subscriberBufSize,
	})

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		cCtx, cancel := newCleanupCtx()
		_ = actor.Close(cCtx)
		if p.store != nil {
			_ = p.store.DeleteSession(cCtx, sessionID)
			p.invalidateUnarchivedTopLevelCount()
		}
		p.cleanupSessionRuntime(cCtx, sessionID, wsCtx.projectID, wsCtx.projectionDir)
		cancel()
		cleanupOwnedSubProj()
		emitStep("ready", corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_FAILED, "", "", "daemon shutting down", uint64(time.Since(bootstrapStart).Milliseconds()), context.Canceled)
		return nil, status.Error(codes.Unavailable, "daemon shutting down")
	}
	p.actors[sessionID] = actor
	if deferHarnessOpen {
		if p.deferredOpenSessions == nil {
			p.deferredOpenSessions = make(map[string]struct{})
		}
		p.deferredOpenSessions[sessionID] = struct{}{}
	}
	if launchOpts := stripPermissionModeHarnessOptions(effectiveHarnessOpts); len(launchOpts) > 0 {
		if p.sessionLaunchOpts == nil {
			p.sessionLaunchOpts = make(map[string]map[string]string)
		}
		p.sessionLaunchOpts[sessionID] = launchOpts
	}
	p.mu.Unlock()

	summary := p.buildSessionSummary(ctx, rec, wsCtx.projDetails)
	if observer != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			p.rollbackPersistedSession(sessionID, actor, wsCtx.projectID, wsCtx.projectionDir, newCleanupCtx, cleanupOwnedSubProj)
			return nil, mapDomainError(ctxErr)
		}
		emitStep("ready", corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_COMPLETED, "", "", "", uint64(time.Since(bootstrapStart).Milliseconds()))
		observer.onReady(summary)
		if sendErr := observer.sendErr(); sendErr != nil {
			p.rollbackPersistedSession(sessionID, actor, wsCtx.projectID, wsCtx.projectionDir, newCleanupCtx, cleanupOwnedSubProj)
			return nil, sendErr
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			p.rollbackPersistedSession(sessionID, actor, wsCtx.projectID, wsCtx.projectionDir, newCleanupCtx, cleanupOwnedSubProj)
			return nil, mapDomainError(ctxErr)
		}
	}

	if parentID != "" {
		p.mu.RLock()
		parentActor := p.actors[parentID]
		p.mu.RUnlock()
		if parentActor != nil {
			parentActor.NotifyChildSubSessionState(
				sessionID,
				title,
				subState == contracts.SubSessionStateRunning || subState == contracts.SubSessionStateWaitingApproval,
			)
		}
	}

	if p.noticeBus != nil {
		p.noticeBus.PublishSessionChanged(&corev1.SessionChangedNotice{
			SessionId:          sessionID,
			Action:             "created",
			Title:              title,
			TurnStatus:         rec.TurnStatus,
			LatestSeq:          rec.LatestSeq,
			SpawnedBySessionId: rec.SpawnedBySessionID,
		})
		if len(initialTagIDs) > 0 {
			p.noticeBus.PublishSessionChanged(&corev1.SessionChangedNotice{
				Action: "tag_definitions_changed",
			})
		}
		if parentID != "" {
			p.noticeBus.PublishSubSessionChanged(&corev1.SubSessionChangedNotice{
				SessionId:       sessionID,
				ParentSessionId: parentID,
				Action:          "spawned",
				SubsessionState: subState,
				Title:           title,
				ControlMode:     rec.ControlMode,
				HarnessKind:     rec.HarnessKind,
				ModelId:         rec.ModelID,
			})
		}
	}

	if wsCtx.projectID != "" {
		p.SyncWorktreeDiscovery(context.Background())
	}

	return summary, nil
}

func (p *DaemonCorePool) rollbackPersistedSession(
	sessionID string,
	actor *SessionActor,
	projectID string,
	projectionDir string,
	newCleanupCtx func() (context.Context, context.CancelFunc),
	cleanupOwnedProj func(),
) {
	p.mu.Lock()
	if cur, ok := p.actors[sessionID]; ok && cur == actor {
		delete(p.actors, sessionID)
	}
	p.mu.Unlock()

	cCtx, cancel := newCleanupCtx()
	if actor != nil {
		_ = actor.Close(cCtx)
	}
	if p.store != nil {
		_ = p.store.DeleteSession(cCtx, sessionID)
		p.invalidateUnarchivedTopLevelCount()
	}
	p.cleanupSessionRuntime(cCtx, sessionID, projectID, projectionDir)
	cancel()
	cleanupOwnedProj()
}

// ListSessions 从持久化存储分页列举已保存会话；支持按 workspace_root / project_id / parent_session_id 过滤，
// 默认仅返回顶层会话（include_subsessions = false），并借助 [contracts.ProjectManager] 填充 project_hash 与 mounted_repos。
func (p *DaemonCorePool) ListSessions(ctx context.Context, req *corev1.ListSessionsRequest) (*corev1.ListSessionsResponse, error) {
	if p.store == nil {
		return &corev1.ListSessionsResponse{}, nil
	}
	var filter contracts.ListSessionsFilter
	if req != nil {
		filter = contracts.ListSessionsFilter{
			ArchiveFilter:      req.GetArchiveFilter(),
			Query:              strings.TrimSpace(req.GetQuery()),
			WorkspaceRoot:      req.GetWorkspaceRoot(),
			ProjectID:          strings.TrimSpace(req.GetProjectId()),
			ParentSessionID:    strings.TrimSpace(req.GetParentSessionId()),
			IncludeSubsessions: req.GetIncludeSubsessions(),
			Limit:              req.GetLimit(),
			Offset:             req.GetOffset(),
		}
	}

	recs, total, err := p.store.ListSessionsFiltered(ctx, filter)
	if err != nil {
		return nil, mapDomainError(err)
	}
	if err := ctx.Err(); err != nil {
		return nil, mapDomainError(err)
	}

	buildOpts := sessionSummaryBuildOpts{
		fastListMode: true,
	}
	if p.config != nil {
		if settings, sErr := p.config.Settings(ctx); sErr == nil && settings != nil {
			buildOpts.hasSettings = true
			buildOpts.settings = settings
		}
	}
	neededProjects := make(map[string]struct{})
	for _, r := range recs {
		if r != nil && r.ProjectID != "" {
			neededProjects[r.ProjectID] = struct{}{}
		}
	}
	if len(neededProjects) > 0 {
		buildOpts.projectsByID = p.batchLoadProjectDetails(ctx, neededProjects)
	}

	summaries := make([]*corev1.SessionSummary, 0, len(recs))
	for _, r := range recs {
		if err := ctx.Err(); err != nil {
			return nil, mapDomainError(err)
		}
		summaries = append(summaries, p.buildSessionSummaryWithOpts(ctx, r, buildOpts))
	}
	_, archiveSupported := p.store.(contracts.SessionArchiveStore)
	return &corev1.ListSessionsResponse{
		ArchiveSupported: archiveSupported,
		Sessions:         summaries,
		Total:            total,
	}, nil
}

// GetSessionSnapshot 从持久化存储读取一致的会话元数据、最新序列号、近期历史消息窗口、待审批记录与近期有序事件帧，
// 并在绑定虚拟项目时自动将虚拟投影路径按消息时间戳还原为原始物理路径。
//
// 当请求或 session_id 为空时返回 [codes.InvalidArgument]；store 为 nil 时返回 [codes.FailedPrecondition]；
// 会话不存在时返回 [codes.NotFound]。
func (p *DaemonCorePool) GetSessionSnapshot(ctx context.Context, req *corev1.GetSessionSnapshotRequest) (*corev1.GetSessionSnapshotResponse, error) {
	if req == nil || req.GetSessionId() == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}
	if p.store == nil {
		return nil, status.Error(codes.FailedPrecondition, "store unavailable")
	}
	snap, err := p.store.GetSnapshotDataWindow(ctx, req.GetSessionId(), req.GetRecentMessageLimit(), req.GetRecentEventLimit())
	if err != nil {
		return nil, mapSessionLookupError(ctx, req.GetSessionId(), err)
	}
	if snap == nil || snap.Session == nil {
		return nil, mapSessionLookupError(ctx, req.GetSessionId(), contracts.ErrNotFound)
	}

	pm := p.projectManager()
	projDetails, projectionDir := p.resolveSessionProjectionContext(ctx, pm, snap.Session)
	snapTranslator := newSnapshotPathTranslator(ctx, pm, snap.Session.ProjectID, projectionDir)

	msgs := translateStoredMessagesWithTranslator(snapTranslator, snap.Messages)
	approvals := make([]*corev1.PendingApproval, 0, len(snap.PendingApprovals))
	seenApprovalIDs := make(map[string]struct{}, len(snap.PendingApprovals))
	for _, a := range snap.PendingApprovals {
		pa := a.ToPendingProto()
		if pa == nil {
			continue
		}
		if snapTranslator != nil {
			pa.InputJson = snapTranslator.translateJSON(pa.InputJson, pa.CreatedUnixMs)
			pa.Reason = snapTranslator.translateFreeText(pa.Reason, pa.CreatedUnixMs)
		}
		nativetool.HydratePendingApprovalMeta(pa)
		seenApprovalIDs[pa.GetApprovalId()] = struct{}{}
		approvals = append(approvals, pa)
	}

	// 顶层父会话聚合其名下子会话的待裁决审批，与 WatchSession 握手共用同一套聚合逻辑。
	if snap.Session.SubSessionDepth == 0 && snap.Session.ParentSessionID == "" {
		approvals = p.appendDirectChildPendingApprovals(ctx, snap.Session.SessionID, approvals, seenApprovalIDs)
	}
	snapshotScopeProv := contracts.ResolveEffectiveProviderID(snap.Session.ProviderID, snap.Session.HarnessKind)
	snapshotModelID := strings.TrimSpace(snap.Session.ModelID)
	if snapshotModelID == "" {
		snapshotModelID = strings.TrimSpace(extractModelIDFromConfigOptions(snap.Session.ConfigOptions))
	}
	var snapshotHasExplicitCtx bool
	if snapshotScopeProv == "antigravity" && snapshotModelID != "" && p.config != nil {
		if modelsCfg, mErr := p.config.Models(ctx); mErr == nil {
			spec := modelcatalog.ResolveEffectiveSpec(modelsCfg, p.modelCatalog, modelcatalog.EffectiveSpecInput{
				ScopeProviderID: snapshotScopeProv,
				AccountID:       strings.TrimSpace(snap.Session.AccountID),
				ModelID:         snapshotModelID,
			})
			snapshotHasExplicitCtx = spec.MatchSource == modelcatalog.MatchSourceExplicit
		}
	}
	clampSnapshotCW := func(cw *corev1.ContextWindowMetrics) {
		if cw == nil || cw.MaxTokens == 0 || snapshotHasExplicitCtx {
			return
		}
		cw.MaxTokens = modelcatalog.ClampContextWindowForProvider(
			snapshotScopeProv,
			snapshotModelID,
			"",
			cw.MaxTokens,
		)
	}

	recent := make([]*corev1.SessionServerFrame, 0, len(snap.RecentEvents))
	for _, ev := range snap.RecentEvents {
		if f := storedEventToFrame(ev); f != nil {
			if snapTranslator != nil {
				f = snapTranslator.translateSessionFrame(f)
			}
			if uu := f.GetUsageUpdated(); uu != nil {
				clampSnapshotCW(uu.GetContextWindow())
			}
			if ts := f.GetTurnSettled(); ts != nil {
				clampSnapshotCW(ts.GetContextWindow())
			}
			recent = append(recent, f)
		}
	}

	sessionSummary := p.buildSessionSummary(ctx, snap.Session, projDetails)
	if snap.Session.ArchivedUnixMs == 0 && snap.Session.HarnessKind == corev1.HarnessKind_HARNESS_KIND_BAMBOO {
		p.refreshBambooSummaryConfigOptions(ctx, snap.Session, sessionSummary)
	}

	var approvalExecs []*corev1.ApprovalExecution
	var runtimeState *corev1.SessionRuntimeState
	externalSubagents := snap.ExternalSubagents
	p.mu.RLock()
	activeActor := p.actors[req.GetSessionId()]
	p.mu.RUnlock()
	if activeActor != nil {
		approvalExecs = activeActor.SnapshotApprovalExecutions()
		runtimeState = activeActor.SnapshotRuntimeState()
		if activeActor.HasLiveHarness() {
			if liveSubs := activeActor.SnapshotExternalSubagents(); len(liveSubs) > 0 {
				externalSubagents = liveSubs
			}
		}
	} else {
		coldPhase := corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_IDLE
		coldWaiting := false
		coldWaitingTurnID := ""
		if snap.Session.ActiveTurnID != "" && snap.Session.TurnStatus == corev1.TurnStatus_TURN_STATUS_RUNNING {
			coldPhase = corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_ACTIVE
		} else if _, waiting, waitTurnID := deriveAskQuestionStateFromMessages(snap.Messages); waiting {
			// BUG 0204 (N2): 空闲休眠卸载或重启后的冷快照（activeActor == nil）须基于持久化消息推导未决问答态，
			// 避免硬编码返回 IDLE / WaitingForDecision=false 导致前端失真并误入 LRU 缓存。
			coldWaiting = true
			coldWaitingTurnID = waitTurnID
			coldPhase = corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_WAITING_DECISION
			if sessionSummary != nil {
				sessionSummary.WaitingForDecision = true
				sessionSummary.ForegroundPhase = coldPhase
			}
		}
		runtimeState = &corev1.SessionRuntimeState{
			Revision:              0,
			ActiveTurnId:          snap.Session.ActiveTurnID,
			TurnStatus:            snap.Session.TurnStatus,
			WaitingForDecision:    coldWaiting,
			WaitingDecisionTurnId: coldWaitingTurnID,
			HarnessState:          corev1.HarnessRuntimeState_HARNESS_RUNTIME_STATE_DORMANT,
			Queue:                 p.deliverySnapshot(snap),
			ApprovalExecutions:    approvalExecs,
			ForegroundPhase:       coldPhase,
		}
	}

	recapStatus := p.recaps.Status(req.GetSessionId(), snap.Recap != nil)
	if recapStatus.GetState() == corev1.SessionRecapState_SESSION_RECAP_STATE_READY &&
		recapStatus.GetUpdatedUnixMs() == 0 && snap.Recap != nil {
		recapStatus.UpdatedUnixMs = snap.Recap.GetGeneratedUnixMs()
	}

	var sessionTasks []*corev1.BackgroundTaskSummary
	if bgSink := p.backgroundSink(); bgSink != nil {
		if tasks, listErr := bgSink.ListSessionTasks(ctx, req.GetSessionId(), true, true); listErr == nil {
			writable := isSnapshotSessionWritableForAgentStop(snap.Session, snap.ActiveContinuation, activeActor)
			sessionTasks = calibrateSessionTasks(tasks, writable)
		} else {
			slog.Warn("hydrate session_tasks in GetSessionSnapshot failed",
				"session_id", req.GetSessionId(),
				"error", listErr,
			)
		}
	}

	plans := snap.Plans
	if snapTranslator != nil && len(plans) > 0 {
		plans = snapTranslator.translateSessionPlans(plans)
	}

	var latestContextWindow *corev1.ContextWindowMetrics
	if activeActor != nil {
		if cw := activeActor.SnapshotLastContextWindow(); cw != nil {
			latestContextWindow = cw.ToProto()
			clampSnapshotCW(latestContextWindow)
		}
	}
	if latestContextWindow == nil {
		if cw, _ := p.hydrateColdContextWindow(ctx, snap.Session, nil, clampSnapshotCW); cw != nil {
			latestContextWindow = cw.ToProto()
		}
	}

	return &corev1.GetSessionSnapshotResponse{
		DeliveryQueue:       p.deliverySnapshot(snap),
		Recap:               snap.Recap,
		RecapStatus:         recapStatus,
		Session:             sessionSummary,
		LatestSeq:           snap.LatestSeq,
		Messages:            msgs,
		PendingApprovals:    approvals,
		RecentEvents:        recent,
		HasMoreMessages:     snap.HasMoreMessages,
		OldestMessageSeq:    snap.OldestMessageSeq,
		ExternalSubagents:   externalSubagents,
		AvailableCommands:   snap.AvailableCommands,
		ContinuationMarkers: snap.ContinuationMarkers,
		ActiveContinuation:  snap.ActiveContinuation,
		ApprovalExecutions:  approvalExecs,
		RuntimeState:        runtimeState,
		ComposerDraft:       snap.ComposerDraft,
		RightSideState:      snap.RightSideState,
		Plans:               plans,
		SessionTasks:        sessionTasks,
		LatestContextWindow: latestContextWindow,
	}, nil
}

// ListSessionMessages 按游标向前分页拉取指定会话更早期的结构化消息切片，供客户端懒加载历史记录。
//
// 当请求或 session_id 为空时返回 [codes.InvalidArgument]；store 为 nil 时返回 [codes.FailedPrecondition]；
// 会话不存在时返回 [codes.NotFound]。
func (p *DaemonCorePool) ListSessionMessages(ctx context.Context, req *corev1.ListSessionMessagesRequest) (*corev1.ListSessionMessagesResponse, error) {
	if req == nil || req.GetSessionId() == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}
	if p.store == nil {
		return nil, status.Error(codes.FailedPrecondition, "store unavailable")
	}
	sess, err := p.store.GetSession(ctx, req.GetSessionId())
	if err != nil {
		return nil, mapDomainError(err)
	}
	page, err := p.store.ListSessionMessages(ctx, req.GetSessionId(), req.GetBeforeSeq(), req.GetLimit())
	if err != nil {
		return nil, mapDomainError(err)
	}
	if page == nil {
		return &corev1.ListSessionMessagesResponse{}, nil
	}

	pm := p.projectManager()
	_, projectionDir := p.resolveSessionProjectionContext(ctx, pm, sess)
	msgs := translateStoredMessagesForClient(ctx, pm, sess.ProjectID, projectionDir, page.Messages)

	return &corev1.ListSessionMessagesResponse{
		Messages:            msgs,
		HasMore:             page.HasMore,
		OldestSeq:           page.OldestSeq,
		ContinuationMarkers: page.ContinuationMarkers,
	}, nil
}

func (p *DaemonCorePool) resolveSessionProjectionContext(
	ctx context.Context,
	pm contracts.ProjectManager,
	sess *contracts.SessionRecord,
) (*contracts.ProjectDetails, string) {
	if sess == nil {
		return nil, ""
	}
	var projDetails *contracts.ProjectDetails
	projectionDir := ""
	if pm != nil && sess.ProjectID != "" {
		if d, derr := pm.GetProject(ctx, sess.ProjectID); derr == nil && d != nil {
			projDetails = d
			if d.Project != nil {
				projectionDir = d.Project.ProjectionDir
			}
		}
	}
	if projectionDir == "" && sess.ProjectID != "" {
		projectionDir = sess.EffectiveCWD
	}
	return projDetails, projectionDir
}

func translateStoredMessagesForClient(
	ctx context.Context,
	pm contracts.ProjectManager,
	projectID string,
	projectionDir string,
	raw []*contracts.StoredMessage,
) []*corev1.StoredMessage {
	snapTranslator := newSnapshotPathTranslator(ctx, pm, projectID, projectionDir)
	return translateStoredMessagesWithTranslator(snapTranslator, raw)
}

func translateStoredMessagesWithTranslator(
	snapTranslator *snapshotPathTranslator,
	raw []*contracts.StoredMessage,
) []*corev1.StoredMessage {
	msgs := make([]*corev1.StoredMessage, 0, len(raw))
	for _, m := range raw {
		pmMsg := m.ToProto()
		if snapTranslator != nil {
			pmMsg = snapTranslator.translateStoredMessage(pmMsg)
		}
		msgs = append(msgs, pmMsg)
	}
	return msgs
}

// DeleteSession 执行完整的会话删除与级联清理流程：
//
//   - 若请求清理 Worktree，先检查其是否存在未提交变更（未设 ForceDirtyWorktree 时返回 [codes.FailedPrecondition]）；
//   - 分离并关闭对应 [SessionActor] 与底层 Harness 会话，同时清理会话级待审批缓存；
//   - 通过后台管理器仅级联终止 TASK_SCOPE_SESSION 任务组，保留 TASK_SCOPE_WORKSPACE 用户终端；
//   - 按需移除 Git Worktree、删除持久化会话行，并向全局总线发布 deleted 通知。
func (p *DaemonCorePool) DeleteSession(ctx context.Context, req *corev1.DeleteSessionRequest) (*corev1.DeleteSessionResponse, error) {
	if req == nil || req.GetSessionId() == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}
	sessionID := req.GetSessionId()
	leave, gateErr := p.archiveGate.enter(sessionID, true)
	if gateErr != nil {
		return nil, gateErr
	}
	defer leave()

	var rec *contracts.SessionRecord
	if p.store != nil {
		var err error
		rec, err = p.store.GetSession(ctx, sessionID)
		if err != nil {
			return nil, mapSessionLookupError(ctx, sessionID, err)
		}
	}

	// 在销毁会话资源前预检 Worktree 脏状态：仅当 Worktree 确认归属本会话且未被父会话或任何其他活跃会话/挂载共享时才执行。
	canRemoveWT := req.GetCleanupWorktree() && p.canSafelyRemoveSessionWorktree(ctx, sessionID, rec)
	if canRemoveWT && p.workspace != nil {
		dirty, err := p.workspace.IsDirty(ctx, rec.WorktreePath)
		if err != nil {
			return nil, rpcerr.ToStatus(ctx, err)
		}
		if dirty && !req.GetForceDirtyWorktree() {
			alias := filepath.Base(rec.WorktreePath)
			return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
				contracts.ErrDirtyWorktree,
				contracts.ReasonWorktreeDirty,
				fmt.Sprintf("worktree %q has uncommitted changes; pass force_dirty_worktree=true to force removal", alias),
				map[string]string{"mount_alias": alias},
			))
		}
	}

	// 顶层独占会话删除前预检其虚拟项目内的活跃 temp_clone 挂载：存在未保存改动且未传强制确认时拦截，绝不静默丢码（design/0105 §2.1）。
	if projID, tempClones := p.exclusiveTopLevelTempCloneMounts(ctx, sessionID, rec); len(tempClones) > 0 && !req.GetForceDirtyWorktree() {
		if tcm, ok := p.projectManager().(contracts.TempCloneAndWorktreeManager); ok {
			for _, mt := range tempClones {
				inspectRes, iErr := tcm.InspectTempCloneMount(ctx, projID, mt.MountID)
				if iErr != nil || inspectRes == nil || inspectRes.HasUnsavedChanges || inspectRes.InspectFailed {
					return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
						contracts.ErrPreconditionFailed,
						contracts.ReasonProjectTempCloneDirty,
						fmt.Sprintf("temp_clone mount %q has unsaved changes; promote or pass force_dirty_worktree=true to discard", mt.MountAlias),
						map[string]string{"mount_alias": mt.MountAlias},
					))
				}
			}
		}
	}

	// 0. 若删除顶层父会话，先在池锁内标记 deletingParents 阻断新派生并等待在途预留完成，
	// 随后级联清理全部直属子会话；任一子会话清理失败立即传播错误，绝不删父记录留下孤儿子会话。
	result := &sessionDeleteResult{DeleteSessionResponse: &corev1.DeleteSessionResponse{
		ExternalPurgeStatus: corev1.ExternalPurgeStatus_EXTERNAL_PURGE_STATUS_NOT_APPLICABLE,
	}, remaining: 2500 * time.Millisecond}
	var killedTasks uint32
	if rec == nil || rec.ParentSessionID == "" {
		endDelete, delErr := p.beginParentDelete(ctx, sessionID)
		if delErr != nil {
			return nil, delErr
		}
		defer endDelete()

		childRecs, err := p.collectChildSessionsForCascadeDelete(ctx, sessionID)
		if err != nil {
			return nil, mapDomainError(err)
		}
		var childErrs []error
		for _, child := range childRecs {
			if child == nil || child.SessionID == "" || child.SessionID == sessionID {
				continue
			}
			childKilled, _, cErr := p.deleteSingleSessionFull(ctx, child.SessionID, child, false, false, result)
			killedTasks += childKilled
			if cErr != nil && status.Code(cErr) != codes.NotFound {
				childErrs = append(childErrs, fmt.Errorf("delete child session %q: %w", child.SessionID, cErr))
			}
		}
		if len(childErrs) > 0 {
			return nil, status.Errorf(codes.Internal, "failed to clean up child sessions before deleting parent %q: %v", sessionID, errors.Join(childErrs...))
		}
	}

	selfKilled, worktreeRemoved, err := p.deleteSingleSessionFull(ctx, sessionID, rec, req.GetCleanupWorktree(), req.GetForceDirtyWorktree(), result)
	if err != nil {
		return nil, err
	}
	killedTasks += selfKilled

	result.Deleted = true
	result.WorktreeRemoved = worktreeRemoved
	result.KilledTaskCount = killedTasks
	return result.DeleteSessionResponse, nil
}

func (p *DaemonCorePool) collectChildSessionsForCascadeDelete(ctx context.Context, parentID string) ([]*contracts.SessionRecord, error) {
	byID := make(map[string]*contracts.SessionRecord)
	if p.store != nil {
		children, err := p.store.ListChildSessions(ctx, parentID)
		if err != nil {
			return nil, err
		}
		for _, c := range children {
			if c != nil && c.SessionID != "" {
				cp := *c
				byID[c.SessionID] = &cp
			}
		}
	}
	p.mu.RLock()
	for sid, a := range p.actors {
		if a != nil && a.ParentSessionID() == parentID {
			if _, ok := byID[sid]; !ok {
				byID[sid] = &contracts.SessionRecord{
					SessionID:       sid,
					ProjectID:       a.ProjectID(),
					ParentSessionID: parentID,
					SubSessionDepth: a.SubSessionDepth(),
					SubSessionState: a.SubSessionState(),
					Title:           a.Title(),
					WorkspaceRoot:   a.WorkspaceRoot(),
					EffectiveCWD:    a.currentProjectionDir(),
				}
			}
		}
	}
	p.mu.RUnlock()

	out := make([]*contracts.SessionRecord, 0, len(byID))
	for _, c := range byID {
		out = append(out, c)
	}
	return out, nil
}

type sessionPurgeStore interface {
	DeleteSessionWithPurges(context.Context, string, []contracts.PendingExternalPurge) error
}

type sessionFastPurger interface {
	PurgeNow(context.Context, contracts.PendingExternalPurge) error
}

type sessionDeleteResult struct {
	*corev1.DeleteSessionResponse
	remaining time.Duration // 父子会话共享快删预算
}

func (p *DaemonCorePool) finishSessionPurges(ctx context.Context, fast sessionFastPurger, live contracts.HarnessSession, purges []contracts.PendingExternalPurge, result *sessionDeleteResult) {
	start := time.Now()
	fastCtx, cancel := context.WithTimeout(ctx, result.remaining)
	defer cancel()
	for i, item := range purges {
		if fastCtx.Err() != nil {
			result.QueuedExternalCount += uint32(len(purges) - i)
			break
		}
		var err error
		if remote, ok := live.(contracts.RemoteDeletableSession); ok && item.ExternalSessionID != "" && item.ExternalSessionID == live.ExternalSessionID() && item.HarnessKind == live.Kind() {
			err = remote.DeleteRemoteSession(fastCtx)
			if err == nil || errors.Is(err, contracts.ErrUnsupported) {
				if ack := p.store.CompleteExternalPurge(fastCtx, item.PurgeID); ack != nil {
					err = ack
				}
			}
		} else if fast != nil {
			err = fast.PurgeNow(fastCtx, item)
		} else {
			result.QueuedExternalCount++
			continue
		}
		switch {
		case err == nil:
			result.PurgedExternalCount++
		case errors.Is(err, contracts.ErrUnsupported):
			result.ExternalPurgeStatus = corev1.ExternalPurgeStatus_EXTERNAL_PURGE_STATUS_UNSUPPORTED_BY_AGENT
		default:
			result.QueuedExternalCount++
		}
	}
	result.remaining -= time.Since(start)
	if result.QueuedExternalCount > 0 {
		p.notifyPurgeWorker()
	}
	// 不支持优先告警；混合结果仍通过计数暴露排队与成功的任务数。
	if result.ExternalPurgeStatus != corev1.ExternalPurgeStatus_EXTERNAL_PURGE_STATUS_UNSUPPORTED_BY_AGENT {
		if result.QueuedExternalCount > 0 {
			result.ExternalPurgeStatus = corev1.ExternalPurgeStatus_EXTERNAL_PURGE_STATUS_QUEUED_RETRY
		} else {
			result.ExternalPurgeStatus = corev1.ExternalPurgeStatus_EXTERNAL_PURGE_STATUS_COMPLETED
		}
	}
}

func (p *DaemonCorePool) deleteSingleSessionFull(
	ctx context.Context,
	sessionID string,
	rec *contracts.SessionRecord,
	cleanupWorktree bool,
	forceDirtyWorktree bool,
	result *sessionDeleteResult,
) (uint32, bool, error) {
	// 删除行之前取出快照句柄；删除失败须保留全部恢复材料。
	if archives, ok := p.store.(contracts.SessionArchiveStore); ok {
		snap, err := archives.GetSessionArchiveSnapshot(ctx, sessionID)
		if err != nil && !errors.Is(err, contracts.ErrNotFound) {
			return 0, false, mapDomainError(err)
		}
		if snap != nil {
			defer func() {
				cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
				defer cancel()
				if _, err := p.store.GetSession(cleanupCtx, sessionID); errors.Is(err, contracts.ErrNotFound) {
					p.discardArchiveAssets(cleanupCtx, snap)
				}
			}()
		}
	}
	// 1. 分离并关闭 SessionActor 及其 HarnessSession。
	p.mu.Lock()
	actor := p.actors[sessionID]
	delete(p.actors, sessionID)
	delete(p.sessionLaunchOpts, sessionID)
	delete(p.deferredOpenSessions, sessionID)
	delete(p.hibernatingDone, sessionID)
	p.mu.Unlock()

	var projectID, projectionDir, parentID, title string
	var activeRollbackStrat contracts.RollbackStrategy
	var live contracts.HarnessSession
	if actor != nil {
		projectID = actor.ProjectID()
		projectionDir = actor.currentProjectionDir()
		parentID = actor.ParentSessionID()
		title = actor.Title()
		activeRollbackStrat = actor.ActiveRollbackStrategy()
		// ACP 热连接要保留至提交后执行 session/delete，但必须先停掉 Actor 写入。
		if h := actor.currentHarness(); h != nil && h.Kind() == corev1.HarnessKind_HARNESS_KIND_ACP && actor.HasLiveHarness() {
			actor.stopOnce.Do(func() { close(actor.stopCh) })
			defer actor.Close(ctx)
			select {
			case <-actor.doneCh:
				actor.waitBgWorker(ctx)
				live = actor.currentHarness()
			case <-ctx.Done():
				return 0, false, mapDomainError(ctx.Err())
			}
		} else if err := actor.Close(ctx); err != nil {
			return 0, false, mapDomainError(err)
		}
	}
	var purges []contracts.PendingExternalPurge
	atomicStore, _ := p.store.(sessionPurgeStore)
	if p.store != nil {
		var err error
		rec, err = p.store.GetSession(ctx, sessionID)
		if err != nil {
			return 0, false, mapSessionLookupError(ctx, sessionID, err)
		}
		if rec == nil {
			return 0, false, mapSessionLookupError(ctx, sessionID, contracts.ErrNotFound)
		}
		if p.rollbackFactory != nil {
			purges, err = p.rollbackFactory.CollectAllPurges(ctx, p.store, rec, activeRollbackStrat)
			if err != nil {
				return 0, false, status.Errorf(codes.Internal, "collect session purges: %v", err)
			}
		} else {
			checkpoints, err := p.store.ListTurnCheckpoints(ctx, sessionID, "")
			redo := strings.TrimSpace(rec.RedoStackJSON)
			if err != nil || len(checkpoints) != 0 || (redo != "" && redo != "[]" && redo != "null") {
				return 0, false, status.Error(codes.FailedPrecondition, "rollback purge collector unavailable")
			}
		}
		isoMode := p.resolveHarnessIsolationMode(ctx, rec.HarnessKind, rec.ProviderID)
		purges = p.collectAllSegmentPurges(ctx, purges, rec, isoMode)
		if len(purges) != 0 && atomicStore == nil {
			return 0, false, status.Error(codes.FailedPrecondition, "atomic external purge outbox unavailable")
		}
		if projectID == "" {
			projectID = rec.ProjectID
		}
		if projectionDir == "" && projectID != "" {
			projectionDir = rec.EffectiveCWD
		}
		if parentID == "" {
			parentID = rec.ParentSessionID
		}
		if title == "" {
			title = rec.Title
		}
	}
	p.cancelAllSessionPendingApprovals(ctx, sessionID, "session deleted")
	p.deleteSubSessionSummary(sessionID)
	p.continuationPreviews.DeleteBySession(sessionID)
	p.cleanupSessionRuntime(ctx, sessionID, projectID, projectionDir)

	// 2. 级联终止 TASK_SCOPE_SESSION 后台任务组（-pgid / Job Object），并清理会话后台任务记录与滚存日志目录，保留 TASK_SCOPE_WORKSPACE 用户终端。
	var killedTasks uint32
	if p.background != nil {
		n, err := p.background.KillBySession(sessionID)
		if err != nil {
			return 0, false, status.Errorf(codes.Internal, "kill session background tasks: %v", err)
		}
		killedTasks = n
	}
	if bgSink := p.backgroundSink(); bgSink != nil {
		if err := bgSink.DeleteSessionTasksAndLogs(ctx, sessionID); err != nil {
			return killedTasks, false, status.Errorf(codes.Internal, "delete session background tasks and logs: %v", err)
		}
	}

	// 3. 如请求清理则二次核验 Worktree 确属本会话独占且位于受管目录后再移除物理目录。
	worktreeRemoved := false
	if cleanupWorktree && p.workspace != nil && p.canSafelyRemoveSessionWorktree(ctx, sessionID, rec) {
		if err := p.workspace.RemoveWorktree(ctx, rec.WorkspaceRoot, rec.WorktreePath, forceDirtyWorktree); err != nil {
			return killedTasks, false, mapDomainError(err)
		}
		worktreeRemoved = true
	}

	// 3.5 顶层独占会话删除前仅执行无损预检与句柄屏障（遇脏且未确认立即阻断删会，绝不提前删盘，design/0105 §2.1）。
	type pendingDeleteTempClone struct {
		projectID    string
		mountID      string
		activeTarget string
		fingerprint  string
	}
	var pendingDeleteTempClones []pendingDeleteTempClone
	var deleteTCM contracts.TempCloneAndWorktreeManager
	if projID, tempClones := p.exclusiveTopLevelTempCloneMounts(ctx, sessionID, rec); len(tempClones) > 0 {
		if tcm, ok := p.projectManager().(contracts.TempCloneAndWorktreeManager); ok {
			deleteTCM = tcm
			for _, mt := range tempClones {
				_, fp, tcErr := tcm.PrepareTempCloneRemovalForArchive(ctx, projID, mt.MountID, forceDirtyWorktree)
				if tcErr != nil {
					return killedTasks, worktreeRemoved, rpcerr.ToStatus(ctx, tcErr)
				}
				pendingDeleteTempClones = append(pendingDeleteTempClones, pendingDeleteTempClone{
					projectID:    projID,
					mountID:      mt.MountID,
					activeTarget: mt.ActiveTargetPath,
					fingerprint:  fp,
				})
			}
		}
	}

	// 4. 主线、检查点和 redo 销毁任务与本地删行一起提交。快路径在提交后执行。
	var trackedEditRepos []string
	if p.editDiff != nil {
		trackedEditRepos = p.editDiff.ListSessionTrackedRepos(ctx, sessionID)
		if rec != nil {
			if strings.TrimSpace(rec.WorktreePath) != "" {
				trackedEditRepos = append(trackedEditRepos, rec.WorktreePath)
			}
			if strings.TrimSpace(rec.WorkspaceRoot) != "" {
				trackedEditRepos = append(trackedEditRepos, rec.WorkspaceRoot)
			}
		}
	}
	if p.store != nil {
		if p.rollbackFactory != nil {
			p.rollbackFactory.PruneWorkspaceCheckpoints(ctx, p.store, rec, p.workspaceCheckpointer)
		}
		fast, _ := p.purgeWorker.(sessionFastPurger)
		if fast != nil || live != nil {
			// 短暂推迟后台领取；即使提交后断电，租期到达后也能重放。
			until := time.Now().Add(3 * time.Second).UnixMilli()
			for i := range purges {
				purges[i].NextRetryUnixMs = until
			}
		}
		var err error
		if atomicStore != nil {
			err = atomicStore.DeleteSessionWithPurges(ctx, sessionID, purges)
		} else {
			// 仅兼容没有外部目标的旧存储。
			err = p.store.DeleteSession(ctx, sessionID)
		}
		if err != nil {
			return killedTasks, worktreeRemoved, mapDomainError(err)
		}
		p.invalidateUnarchivedTopLevelCount()
		if p.editDiff != nil {
			p.editDiff.PruneSessionRefsOnDelete(context.WithoutCancel(ctx), sessionID, trackedEditRepos)
		}
		p.recaps.deleteSession(sessionID)
		p.autoTagger.cancel(sessionID)
		if len(purges) != 0 {
			p.finishSessionPurges(ctx, fast, live, purges, result)
		}
	}

	// 4.2 会话删库提交成功后，再以有界 WithoutCancel 上下文清理已预检的 temp_clone 磁盘目录与挂载状态，杜绝提前删盘与磁盘孤儿（design/0105 §2.1）。
	if deleteTCM != nil && len(pendingDeleteTempClones) > 0 {
		postCtx, postCancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		for _, item := range pendingDeleteTempClones {
			if _, tcErr := deleteTCM.FinalizeTempCloneRemovalForArchive(postCtx, item.projectID, item.mountID, item.fingerprint, forceDirtyWorktree); tcErr != nil {
				slog.Warn("delete session: finalize temp_clone removal failed",
					"session_id", sessionID,
					"project_id", item.projectID,
					"mount_id", item.mountID,
					"error", tcErr,
				)
				continue
			}
			if p.editDiff != nil && strings.TrimSpace(item.activeTarget) != "" {
				_ = p.editDiff.SettleSessionRepo(postCtx, sessionID, item.activeTarget)
			}
		}
		postCancel()
	}

	// 4.5 删除子会话后，若其拥有独立的专属子虚拟项目且无其他会话引用，安全单层摘除投影目录（绝不删源仓或父 Worktree）。
	isSubSession := parentID != "" || (rec != nil && (rec.ParentSessionID != "" || rec.SubSessionDepth > 0))
	if isSubSession && projectID != "" {
		p.cleanupOwnedSubSessionProjectIfOrphan(ctx, sessionID, parentID, projectID)
	}

	if parentID != "" {
		p.mu.RLock()
		parentActor := p.actors[parentID]
		p.mu.RUnlock()
		if parentActor != nil {
			parentActor.NotifyChildSubSessionState(sessionID, title, false)
		}
	}

	// 5. 向全局订阅者广播会话删除通知（子会话同步广播 SubSessionChangedNotice）并刷新 Worktree 发现监听表。
	p.SyncWorktreeDiscovery(context.Background())
	if p.noticeBus != nil {
		p.noticeBus.PublishSessionChanged(&corev1.SessionChangedNotice{
			SessionId: sessionID,
			Action:    "deleted",
			Title:     title,
		})
		if parentID != "" {
			p.noticeBus.PublishSubSessionChanged(&corev1.SubSessionChangedNotice{
				SessionId:       sessionID,
				ParentSessionId: parentID,
				Action:          "deleted",
				SubsessionState: contracts.SubSessionStateCancelled,
				Title:           title,
			})
		}
	}

	return killedTasks, worktreeRemoved, nil
}

// WatchSession 附着到活跃的或按需懒加载恢复的 [SessionActor] 上订阅会话实时事件流。
// 默认开启懒唤醒（lazy_wakeup_on_watch = true）时，仅恢复轻量休眠态 Actor 回放历史与快照元数据，绝不拉起外部子进程。
func (p *DaemonCorePool) WatchSession(req *corev1.WatchSessionRequest, stream corev1.SessionService_WatchSessionServer) error {
	if req == nil || req.GetSessionId() == "" {
		return status.Error(codes.InvalidArgument, "session_id is required")
	}
	mode := restoreDormant
	if !p.resolvedHarnessPoolConfig(stream.Context()).LazyWakeupOnWatch && !p.isArchived(stream.Context(), req.GetSessionId()) {
		mode = restoreWithWake
	}
	for attempt := 0; attempt < 5; attempt++ {
		actor, err := p.getOrRestoreActorWithMode(stream.Context(), req.GetSessionId(), mode)
		if err != nil {
			return err
		}
		err = actor.WatchSession(req.GetAfterSeq(), stream)
		if errors.Is(err, errActorEvicting) {
			if waitErr := actor.waitEvictRemoved(stream.Context()); waitErr != nil {
				return waitErr
			}
			continue
		}
		return err
	}
	return status.Error(codes.Unavailable, "session actor busy evicting; please retry")
}

// SendSessionCommand 提取调用方身份并将控制指令路由到目标会话 [SessionActor] 的串行邮箱。
// 仅对依赖底层执行引擎的业务指令（SubmitTurn、SetConfigOption、非内置 SlashCommand 等）在入邮箱前执行主循环外单飞唤醒，
// Interrupt、ResolveApproval 与 Verdor 内置命令在休眠态下免唤醒直接处理。
func (p *DaemonCorePool) SendSessionCommand(ctx context.Context, req *corev1.SendSessionCommandRequest) (*corev1.SendSessionCommandResponse, error) {
	client := ExtractClientIdentity(ctx)
	client.InternalParentMCP = false
	return p.sendSessionCommandAs(ctx, req, client)
}

func (p *DaemonCorePool) sendSessionCommandAs(ctx context.Context, req *corev1.SendSessionCommandRequest, client ClientIdentity) (*corev1.SendSessionCommandResponse, error) {
	if req == nil || req.GetSessionId() == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}
	if computerTurnSubmissionFromContext(ctx) == nil {
		switch req.Command.(type) {
		case *corev1.SendSessionCommandRequest_SubmitTurn,
			*corev1.SendSessionCommandRequest_DeliverTurn,
			*corev1.SendSessionCommandRequest_Steer,
			*corev1.SendSessionCommandRequest_FollowUp,
			*corev1.SendSessionCommandRequest_Interrupt,
			*corev1.SendSessionCommandRequest_TakeoverSession,
			*corev1.SendSessionCommandRequest_ReleaseSessionControl,
			*corev1.SendSessionCommandRequest_SetConfigOption,
			*corev1.SendSessionCommandRequest_SlashCommand,
			*corev1.SendSessionCommandRequest_RunQuickShell,
			*corev1.SendSessionCommandRequest_ContinueQuickShell:
			if cb := p.ComputerBackend(); cb != nil {
				cb.InvalidatePreparedForSession(req.GetSessionId(), "non_computer_command")
			}
		}
	}
	if (req.GetSubmitTurn() != nil || req.GetDeliverTurn() != nil) && p.isArchived(ctx, req.SessionId) {
		if _, err := p.UnarchiveSession(ctx, &corev1.UnarchiveSessionRequest{SessionId: req.SessionId}); err != nil {
			return nil, err
		}
	}
	leave, err := p.beginSessionWrite(ctx, req.SessionId)
	if err != nil {
		return nil, err
	}
	defer leave()
	needsWake := commandRequiresHarnessWakeup(req) || computerTurnSubmissionFromContext(ctx) != nil

	for attempt := 0; attempt < 5; attempt++ {
		actor, err := p.getOrRestoreActorWithMode(ctx, req.GetSessionId(), restoreDormant)
		if err != nil {
			return nil, err
		}
		// 外部客户端向 AI_MANAGED 或只读核对态会话发送写指令时免唤醒直走 Actor 门禁拒绝，避免白白拉起休眠子进程；
		// 后台异步重建（reopening）期间收到 SetConfigOption 直接进入 Actor 合并最新目标并取消旧一代，避免在 EnsureHarness 上空等 30 秒。
		skipWakeForAIManaged := !client.InternalParentMCP && actor.ControlMode() == corev1.SessionControlMode_SESSION_CONTROL_MODE_AI_MANAGED
		skipWakeForReopenConfig := req.GetSetConfigOption() != nil && actor.IsReopening()
		if needsWake && !skipWakeForAIManaged && !skipWakeForReopenConfig && !actor.IsContinuationReadOnly() {
			if err := actor.EnsureHarness(ctx); err != nil {
				if errors.Is(err, errActorEvicting) {
					if waitErr := actor.waitEvictRemoved(ctx); waitErr != nil {
						return nil, waitErr
					}
					continue
				}
				return nil, err
			}
		}
		resp, err := actor.SendCommand(ctx, req, client)
		if errors.Is(err, errActorEvicting) {
			if waitErr := actor.waitEvictRemoved(ctx); waitErr != nil {
				return nil, waitErr
			}
			continue
		}
		if errors.Is(err, errHarnessDormant) {
			needsWake = true
			continue
		}
		return resp, err
	}
	return nil, status.Error(codes.Unavailable, "session actor busy; please retry")
}

// GetSessionCommandResult 按 session_id 与 client_cmd_id 查询权威命令受理与执行状态（BUG 0106）。
// 优先查询活跃 Actor 内存幂等表与持久投递表；冷/休眠会话免唤醒直查 SQLite 持久化记录。
func (p *DaemonCorePool) GetSessionCommandResult(ctx context.Context, req *corev1.GetSessionCommandResultRequest) (*corev1.GetSessionCommandResultResponse, error) {
	if req == nil || strings.TrimSpace(req.GetSessionId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}
	cmdID := strings.TrimSpace(req.GetClientCmdId())
	if cmdID == "" {
		return nil, status.Error(codes.InvalidArgument, "client_cmd_id is required")
	}
	sid := strings.TrimSpace(req.GetSessionId())
	p.mu.RLock()
	actor := p.actors[sid]
	p.mu.RUnlock()
	if actor != nil {
		resp, err := actor.GetCommandResult(ctx, cmdID)
		if err == nil {
			return resp, nil
		}
		if !errors.Is(err, errActorEvicting) {
			return nil, err
		}
	}
	// 冷会话免唤醒直查持久化投递表
	if p.store != nil {
		if _, err := p.store.GetSession(ctx, sid); err != nil {
			return nil, mapDomainError(err)
		}
		if ds, ok := p.store.(contracts.DeliveryStore); ok && ds != nil {
			rec, err := ds.GetDelivery(ctx, sid, cmdID)
			if err != nil {
				return nil, mapDomainError(err)
			}
			if rec != nil {
				disp, opState := deliveryRecordStatusToProto(rec)
				return &corev1.GetSessionCommandResultResponse{
					Found:          true,
					Status:         corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
					Seq:            rec.Seq,
					TurnId:         rec.TargetTurnID,
					Message:        rec.State,
					DeliveryId:     rec.ClientCmdID,
					Disposition:    disp,
					OperationState: opState,
					ClientCmdId:    cmdID,
				}, nil
			}
		}
		if lookup, ok := p.store.(contracts.CommittedTurnLookupStore); ok && lookup != nil {
			receipt, err := lookup.FindCommittedTurnByClientCmdID(ctx, sid, cmdID)
			if err != nil {
				return nil, mapDomainError(err)
			}
			if receipt != nil {
				return &corev1.GetSessionCommandResultResponse{
					Found:          true,
					Status:         corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
					Seq:            receipt.Seq,
					TurnId:         receipt.TurnID,
					Message:        "turn accepted",
					Disposition:    corev1.DeliveryDisposition_DELIVERY_DISPOSITION_STARTED,
					OperationState: corev1.CommandOperationState_COMMAND_OPERATION_STATE_COMPLETED,
					ClientCmdId:    cmdID,
				}, nil
			}
		}
	}
	return &corev1.GetSessionCommandResultResponse{
		Found:       false,
		ClientCmdId: cmdID,
	}, nil
}

// ListCommandsForSession 返回按目标会话 [corev1.HarnessCapabilities] 与活跃执行引擎动态指令合并后的斜杠命令列表。
//
// 当 sessionID 为空时，按默认开启检查点撤销能力返回全量内置命令说明；
// 会话不存在时返回 [codes.NotFound]。
func (p *DaemonCorePool) ListCommandsForSession(ctx context.Context, sessionID string) ([]*corev1.SlashCommandInfo, error) {
	if sessionID == "" {
		return ListSlashCommandsForCapabilities(&corev1.HarnessCapabilities{SupportsCheckpointUndo: true}), nil
	}

	var caps *corev1.HarnessCapabilities
	p.mu.RLock()
	actor := p.actors[sessionID]
	p.mu.RUnlock()
	if actor != nil {
		caps = actor.capabilities()
	} else if p.store != nil {
		rec, err := p.store.GetSession(ctx, sessionID)
		if err != nil {
			return nil, mapSessionLookupError(ctx, sessionID, err)
		}
		caps = rec.HarnessCapabilities
	} else {
		return nil, mapSessionLookupError(ctx, sessionID, contracts.ErrNotFound)
	}

	builtIns := ListSlashCommandsForCapabilities(caps)
	merged := make([]*corev1.SlashCommandInfo, 0, len(builtIns)+16)
	seen := make(map[string]struct{}, len(builtIns)+16)
	appendCmd := func(c *corev1.SlashCommandInfo) {
		if c == nil {
			return
		}
		key := strings.ToLower(strings.TrimSpace(c.GetName()))
		if key == "" {
			return
		}
		if _, dup := seen[key]; dup {
			return
		}
		seen[key] = struct{}{}
		merged = append(merged, &corev1.SlashCommandInfo{
			Name:              c.GetName(),
			Description:       c.GetDescription(),
			Usage:             c.GetUsage(),
			Available:         c.GetAvailable(),
			UnavailableReason: c.GetUnavailableReason(),
			Source:            c.GetSource(),
		})
	}

	for _, c := range builtIns {
		appendCmd(c)
	}
	appendCmd(&corev1.SlashCommandInfo{
		Name:        "/compact",
		Description: "Compress context window to free capacity",
		Usage:       "/compact [instructions]",
		Available:   true,
		Source:      "verdor",
	})
	if actor != nil {
		for _, c := range actor.ListHarnessSlashCommands(ctx) {
			appendCmd(c)
		}
	}
	return merged, nil
}

// ListSessionForkPoints 查询指定会话当前在底层执行引擎中可分叉的历史消息锚点列表。
func (p *DaemonCorePool) ListSessionForkPoints(ctx context.Context, req *corev1.ListSessionForkPointsRequest) (*corev1.ListSessionForkPointsResponse, error) {
	if req == nil || strings.TrimSpace(req.GetSessionId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}
	sessionID := strings.TrimSpace(req.GetSessionId())
	for attempt := 0; attempt < 5; attempt++ {
		actor, err := p.getOrRestoreActorWithMode(ctx, sessionID, restoreWithWake)
		if err != nil {
			return nil, err
		}
		points, err := actor.ListForkPoints(ctx)
		if errors.Is(err, errActorEvicting) {
			if waitErr := actor.waitEvictRemoved(ctx); waitErr != nil {
				return nil, waitErr
			}
			continue
		}
		if errors.Is(err, errHarnessDormant) {
			continue
		}
		if err != nil {
			return nil, mapDomainError(err)
		}
		return &corev1.ListSessionForkPointsResponse{Points: points}, nil
	}
	return nil, status.Error(codes.Unavailable, "session actor busy; please retry")
}

// RollbackSession 在目标会话上执行双轨三模原位回退（仅对话 / 仅文件 / 对话与文件）。
// 当模式为 `ROLLBACK_MODE_FILES_ONLY` 时以休眠态（零外部进程唤醒）直通恢复工作区文件；
// 涉及对话回退时自动按标准单飞懒唤醒路径恢复后再串行执行。
func (p *DaemonCorePool) RollbackSession(ctx context.Context, req *corev1.RollbackSessionRequest) (*corev1.RollbackSessionResponse, error) {
	if req == nil || strings.TrimSpace(req.GetSessionId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}
	sessionID := strings.TrimSpace(req.GetSessionId())
	if cb := p.ComputerBackend(); cb != nil {
		cb.InvalidatePreparedForSession(sessionID, "session_rollback")
	}
	leave, err := p.beginSessionWrite(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	defer leave()
	restoreMode := restoreWithWake
	if req.GetMode() == corev1.RollbackMode_ROLLBACK_MODE_FILES_ONLY {
		restoreMode = restoreDormant
	}

	for attempt := 0; attempt < 5; attempt++ {
		actor, err := p.getOrRestoreActorWithMode(ctx, sessionID, restoreMode)
		if err != nil {
			return nil, err
		}
		resp, err := actor.RollbackSession(ctx, req)
		if errors.Is(err, errActorEvicting) {
			if waitErr := actor.waitEvictRemoved(ctx); waitErr != nil {
				return nil, waitErr
			}
			continue
		}
		if errors.Is(err, errHarnessDormant) {
			restoreMode = restoreWithWake
			continue
		}
		if err == nil {
			p.continuationPreviews.DeleteBySession(sessionID)
		}
		return resp, err
	}
	return nil, status.Error(codes.Unavailable, "session actor busy; please retry")
}

// RedoSession 在目标会话上执行对称原位重做，恢复最近一次回退的对话轮次和/或工作区文件。
// 先以休眠态加载 Actor：若待重做栈帧仅涉及文件还原，则全程零外部子进程唤醒直接完成。
func (p *DaemonCorePool) RedoSession(ctx context.Context, req *corev1.RedoSessionRequest) (*corev1.RedoSessionResponse, error) {
	if req == nil || strings.TrimSpace(req.GetSessionId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}
	sessionID := strings.TrimSpace(req.GetSessionId())
	if cb := p.ComputerBackend(); cb != nil {
		cb.InvalidatePreparedForSession(sessionID, "session_redo")
	}
	leave, err := p.beginSessionWrite(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	defer leave()
	restoreMode := restoreDormant

	for attempt := 0; attempt < 5; attempt++ {
		actor, err := p.getOrRestoreActorWithMode(ctx, sessionID, restoreMode)
		if err != nil {
			return nil, err
		}
		resp, err := actor.RedoSession(ctx, req)
		if errors.Is(err, errActorEvicting) {
			if waitErr := actor.waitEvictRemoved(ctx); waitErr != nil {
				return nil, waitErr
			}
			continue
		}
		if errors.Is(err, errHarnessDormant) {
			restoreMode = restoreWithWake
			continue
		}
		if err == nil {
			p.continuationPreviews.DeleteBySession(sessionID)
		}
		return resp, err
	}
	return nil, status.Error(codes.Unavailable, "session actor busy; please retry")
}

// ListTurnCheckpoints 查询目标会话当前时间轴的检查点列表与文件变更统计（休眠态零外部进程唤醒）。
func (p *DaemonCorePool) ListTurnCheckpoints(ctx context.Context, req *corev1.ListTurnCheckpointsRequest) (*corev1.ListTurnCheckpointsResponse, error) {
	if req == nil || strings.TrimSpace(req.GetSessionId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}
	sessionID := strings.TrimSpace(req.GetSessionId())
	opts := contracts.ListCheckpointsOptions{
		IncludeFileList: req.GetIncludeFileList(),
		SummaryOnly:     req.GetSummaryOnly(),
	}
	for attempt := 0; attempt < 5; attempt++ {
		actor, err := p.getOrRestoreActorWithMode(ctx, sessionID, restoreDormant)
		if err != nil {
			return nil, err
		}
		resp, err := actor.ListTurnCheckpointsWithOptions(ctx, opts)
		if errors.Is(err, errActorEvicting) {
			if waitErr := actor.waitEvictRemoved(ctx); waitErr != nil {
				return nil, waitErr
			}
			continue
		}
		return resp, err
	}
	return nil, status.Error(codes.Unavailable, "session actor busy; please retry")
}

// GetTurnCheckpointDetail 按需查询目标会话单个指定检查点的累计变更统计、文件明细清单与外部手改漂移状态（休眠态零外部进程唤醒）。
func (p *DaemonCorePool) GetTurnCheckpointDetail(ctx context.Context, req *corev1.GetTurnCheckpointDetailRequest) (*corev1.GetTurnCheckpointDetailResponse, error) {
	if req == nil || strings.TrimSpace(req.GetSessionId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}
	if strings.TrimSpace(req.GetTurnId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "turn_id is required")
	}
	sessionID := strings.TrimSpace(req.GetSessionId())
	for attempt := 0; attempt < 5; attempt++ {
		actor, err := p.getOrRestoreActorWithMode(ctx, sessionID, restoreDormant)
		if err != nil {
			return nil, err
		}
		resp, err := actor.GetTurnCheckpointDetail(ctx, req)
		if errors.Is(err, errActorEvicting) {
			if waitErr := actor.waitEvictRemoved(ctx); waitErr != nil {
				return nil, waitErr
			}
			continue
		}
		return resp, err
	}
	return nil, status.Error(codes.Unavailable, "session actor busy; please retry")
}

// GetTurnCheckpointDiff 查询目标会话指定检查点相对当前实时工作区的 Unified Diff（休眠态零外部进程唤醒）。
func (p *DaemonCorePool) GetTurnCheckpointDiff(ctx context.Context, req *corev1.GetTurnCheckpointDiffRequest) (*corev1.GetTurnCheckpointDiffResponse, error) {
	if req == nil || strings.TrimSpace(req.GetSessionId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}
	if strings.TrimSpace(req.GetTurnId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "turn_id is required")
	}
	sessionID := strings.TrimSpace(req.GetSessionId())
	for attempt := 0; attempt < 5; attempt++ {
		actor, err := p.getOrRestoreActorWithMode(ctx, sessionID, restoreDormant)
		if err != nil {
			return nil, err
		}
		resp, err := actor.GetTurnCheckpointDiff(ctx, req)
		if errors.Is(err, errActorEvicting) {
			if waitErr := actor.waitEvictRemoved(ctx); waitErr != nil {
				return nil, waitErr
			}
			continue
		}
		return resp, err
	}
	return nil, status.Error(codes.Unavailable, "session actor busy; please retry")
}

// ForkSession 从指定历史消息锚点（为空时克隆当前分支末梢）创建平行顶层分叉会话，
// 复制源会话上下文元数据、分支消息与语义标签，并保持源会话活跃状态不受影响。
func (p *DaemonCorePool) ForkSession(ctx context.Context, req *corev1.ForkSessionRequest) (*corev1.ForkSessionResponse, error) {
	if req == nil || strings.TrimSpace(req.GetSessionId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}
	if p.store == nil {
		return nil, status.Error(codes.FailedPrecondition, "session store unavailable for fork")
	}
	sourceID := strings.TrimSpace(req.GetSessionId())
	if cb := p.ComputerBackend(); cb != nil {
		cb.InvalidatePreparedForSession(sourceID, "session_fork")
	}
	leave, err := p.beginSessionWrite(ctx, sourceID)
	if err != nil {
		return nil, err
	}
	defer leave()
	sourceRec, err := p.store.GetSession(ctx, sourceID)
	if err != nil {
		return nil, mapDomainError(err)
	}

	var forkRes *contracts.ForkSessionResult
	for attempt := 0; attempt < 5; attempt++ {
		actor, rErr := p.getOrRestoreActorWithMode(ctx, sourceID, restoreWithWake)
		if rErr != nil {
			return nil, rErr
		}
		if actor.ActiveTurnID() != "" {
			return nil, status.Error(codes.FailedPrecondition, "cannot fork session while a turn is running")
		}
		forkRes, err = actor.ForkSession(ctx, req.GetEntryId())
		if errors.Is(err, errActorEvicting) {
			if waitErr := actor.waitEvictRemoved(ctx); waitErr != nil {
				return nil, waitErr
			}
			continue
		}
		if errors.Is(err, errHarnessDormant) {
			continue
		}
		break
	}
	if err != nil {
		return nil, mapDomainError(err)
	}

	title := strings.TrimSpace(req.GetTitle())
	if title == "" {
		loc := sessionLocaleOrLegacyZh(ctx)
		baseTitle := strings.TrimSpace(sourceRec.Title)
		if baseTitle == "" {
			title = i18n.T(loc, "session.forked_chat", nil)
		} else {
			title = baseTitle + i18n.T(loc, "session.forked_suffix", nil)
		}
	}

	newSessionID := "sess_" + uuid.NewString()
	nowMs := currentUnixMs()
	newRec := &contracts.SessionRecord{
		SessionID:           newSessionID,
		ProjectID:           sourceRec.ProjectID,
		WorkspaceID:         sourceRec.WorkspaceID,
		ParentSessionID:     "",
		ForkedFromSessionID: sourceID,
		SubSessionDepth:     0,
		Title:               title,
		WorkspaceRoot:       sourceRec.WorkspaceRoot,
		EffectiveCWD:        sourceRec.EffectiveCWD,
		WorktreePath:        sourceRec.WorktreePath,
		WorktreeBranch:      sourceRec.WorktreeBranch,
		HarnessKind:         sourceRec.HarnessKind,
		ProviderID:          contracts.ResolveEffectiveProviderID(sourceRec.ProviderID, sourceRec.HarnessKind),
		HarnessCapabilities: sourceRec.HarnessCapabilities,
		ConfigOptions:       contracts.CloneSessionConfigOptions(sourceRec.ConfigOptions),
		ExternalSessionID:   forkRes.NewExternalSessionID,
		Instruction:         sourceRec.Instruction,
		ModelProvider:       sourceRec.ModelProvider,
		ModelID:             sourceRec.ModelID,
		TurnStatus:          corev1.TurnStatus_TURN_STATUS_UNSPECIFIED,
		CreatedUnixMs:       nowMs,
		UpdatedUnixMs:       nowMs,
	}

	if err := p.store.CreateSession(ctx, newRec); err != nil {
		return nil, mapDomainError(err)
	}
	p.invalidateUnarchivedTopLevelCount()

	if artRepo, ok := p.store.(contracts.ArtifactRepository); ok && artRepo != nil {
		if copyErr := artRepo.CopySessionArtifactLinks(ctx, sourceID, newSessionID, nowMs); copyErr != nil {
			slog.Warn("copy session artifact links on fork failed",
				"source_session_id", sourceID,
				"forked_session_id", newSessionID,
				"error", copyErr,
			)
		}
	}

	if len(sourceRec.Tags) > 0 {
		tagIDs := make([]string, 0, len(sourceRec.Tags))
		for _, tb := range sourceRec.Tags {
			if tb != nil && strings.TrimSpace(tb.GetTagId()) != "" {
				tagIDs = append(tagIDs, tb.GetTagId())
			}
		}
		if len(tagIDs) > 0 {
			if _, _, _, tErr := p.store.ReplaceUserSessionTags(ctx, newSessionID, tagIDs); tErr == nil {
				if refreshed, gErr := p.store.GetSession(ctx, newSessionID); gErr == nil && refreshed != nil {
					newRec.Tags = contracts.CloneSessionTagBindings(refreshed.Tags)
				}
			}
		}
	}

	var latestSeq uint64
	for _, msg := range forkRes.CopiedMessages {
		if msg == nil {
			continue
		}
		cp := *msg
		cp.MessageID = "msg_" + uuid.NewString()
		cp.SessionID = newSessionID
		if cp.CreatedUnixMs == 0 {
			cp.CreatedUnixMs = nowMs
		}
		if seq, aErr := p.store.AppendEventTx(ctx, newSessionID, nil, &cp, nil); aErr == nil {
			latestSeq = seq
		}
	}
	if latestSeq > 0 {
		newRec.LatestSeq = latestSeq
		newRec.LastReadSeq = latestSeq
		_ = p.store.UpdateSessionBasicMetadata(ctx, newSessionID, contracts.SessionBasicMetadataUpdate{
			LastReadSeq: &latestSeq,
		})
	}

	summary := p.buildSessionSummary(ctx, newRec, nil)
	if p.noticeBus != nil {
		p.noticeBus.PublishSessionChanged(&corev1.SessionChangedNotice{
			SessionId:  newSessionID,
			Action:     "created",
			Title:      title,
			TurnStatus: newRec.TurnStatus,
			LatestSeq:  newRec.LatestSeq,
		})
	}
	return &corev1.ForkSessionResponse{
		Session:          summary,
		ForkedPromptText: forkRes.ForkedPrompt,
	}, nil
}

// ResolveSessionSkillContext 根据 sessionID 解析该会话关联的虚拟项目 ID、工作区根目录与投影目录路径。
// 若会话不存在则返回 [codes.NotFound]。
func (p *DaemonCorePool) ResolveSessionSkillContext(ctx context.Context, sessionID string) (projectID, workspaceRoot, projectionDir string, err error) {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return "", "", "", status.Error(codes.InvalidArgument, "session_id is required")
	}

	p.mu.RLock()
	actor := p.actors[sessionID]
	opening, isOpening := p.openingSessions[sessionID]
	p.mu.RUnlock()
	if actor != nil {
		projectID = actor.ProjectID()
		workspaceRoot = actor.WorkspaceRoot()
		projectionDir = actor.currentProjectionDir()
		if projectID != "" && projectionDir == "" {
			if pm := p.projectManager(); pm != nil {
				if details, derr := pm.GetProject(ctx, projectID); derr == nil && details != nil && details.Project != nil {
					projectionDir = details.Project.ProjectionDir
				}
			}
		}
		return projectID, workspaceRoot, projectionDir, nil
	}
	if isOpening {
		return opening.projectID, opening.workspaceRoot, opening.projectionDir, nil
	}

	if p.store == nil {
		return "", "", "", mapSessionLookupError(ctx, sessionID, contracts.ErrNotFound)
	}
	rec, err := p.store.GetSession(ctx, sessionID)
	if err != nil {
		return "", "", "", mapSessionLookupError(ctx, sessionID, err)
	}
	projectID = rec.ProjectID
	workspaceRoot = rec.WorkspaceRoot
	if projectID != "" {
		projectionDir = rec.EffectiveCWD
		if pm := p.projectManager(); pm != nil {
			if details, derr := pm.GetProject(ctx, projectID); derr == nil && details != nil && details.Project != nil && details.Project.ProjectionDir != "" {
				projectionDir = details.Project.ProjectionDir
			}
		}
	}
	return projectID, workspaceRoot, projectionDir, nil
}

// UpdateSessionSkills 更新指定会话的动态 Skill 启停名单，并在绑定虚拟项目时立即同步刷新通道 A 软链投射。
func (p *DaemonCorePool) UpdateSessionSkills(ctx context.Context, req *corev1.UpdateSessionSkillsRequest) (*corev1.UpdateSessionSkillsResponse, error) {
	if req == nil || strings.TrimSpace(req.GetSessionId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}
	reg := p.SkillRegistry()
	if reg == nil {
		return nil, status.Error(codes.Unimplemented, "skill registry unavailable")
	}

	sessionID := strings.TrimSpace(req.GetSessionId())
	projectID, workspaceRoot, projectionDir, err := p.ResolveSessionSkillContext(ctx, sessionID)
	if err != nil {
		return nil, err
	}

	type sessionSkillSnapshotter interface {
		SnapshotSessionSkillState(sessionID string) (any, bool)
		RestoreSessionSkillState(sessionID string, snap any, existed bool)
	}
	var (
		snapshotter sessionSkillSnapshotter
		prevSnap    any
		prevExisted bool
	)
	if s, ok := reg.(sessionSkillSnapshotter); ok {
		snapshotter = s
		prevSnap, prevExisted = s.SnapshotSessionSkillState(sessionID)
	}

	active, err := reg.UpdateSessionSkills(
		ctx,
		sessionID,
		projectID,
		workspaceRoot,
		req.GetEnabledSkillNames(),
		req.GetDisabledSkillNames(),
	)
	if err != nil {
		return nil, mapDomainError(err)
	}
	if projectID != "" && projectionDir != "" {
		if _, projErr := reg.ProjectSessionSkills(ctx, sessionID, projectID, projectionDir); projErr != nil {
			if snapshotter != nil {
				snapshotter.RestoreSessionSkillState(sessionID, prevSnap, prevExisted)
			}
			return nil, mapDomainError(projErr)
		}
	}
	return &corev1.UpdateSessionSkillsResponse{
		ActiveSkills: contracts.SkillRecordsToProto(active),
	}, nil
}

// ==============================
// 私有会话创建、隔离、网关与摘要富化辅助
// ==============================

type bootstrapStepEmitter func(phase string, stepStatus corev1.BootstrapStepStatus, target, detail, errMsg string, durationMs uint64, errOpt ...error)

func (p *DaemonCorePool) resolveSessionProjectAndWorktree(
	ctx context.Context,
	pm contracts.ProjectManager,
	req *corev1.CreateSessionRequest,
	parentID string,
	parentRec *contracts.SessionRecord,
	sessionID string,
	emitStep bootstrapStepEmitter,
	observer createSessionObserver,
) (resolvedWorkspaceContext, error) {
	var out resolvedWorkspaceContext
	projStart := time.Now()
	emitStep("project_projection", corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_RUNNING, "", "", "", 0)

	if pm != nil {
		reqProjectID := strings.TrimSpace(req.GetProjectId())
		reqRepoIDs := utility.UniqueTrimmed(req.GetRepoIds()...)
		reqInitialMounts := protoProjectMountSpecsToContracts(req.GetInitialMounts())
		reqWSRoot := strings.TrimSpace(req.GetWorkspaceRoot())
		worktreeStepEmitted := false

		if parentID != "" {
			details, err := p.createSubSessionProject(ctx, pm, parentRec, sessionID, strings.TrimSpace(req.GetTitle()), reqRepoIDs)
			if err != nil {
				emitStep("project_projection", corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_FAILED, "", "", sanitizeBootstrapText(err.Error()), uint64(time.Since(projStart).Milliseconds()), err)
				return out, err
			}
			out.projDetails = details
			if details != nil && details.Project != nil {
				out.ownedProjID = details.Project.ProjectID
			}
			projTarget := formatProjectProjectionTarget(ctx, pm, out.projDetails, "")
			emitStep("project_projection", corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_COMPLETED, projTarget, "", "", uint64(time.Since(projStart).Milliseconds()))
		} else {
			if len(reqInitialMounts) > 0 && (reqProjectID != "" || reqWSRoot != "") {
				argErr := contracts.NewCodedError(
					contracts.ErrInvalidArgument,
					contracts.ReasonInvalidArgument,
					"initial_mounts cannot be combined with project_id or workspace_root",
					nil,
				).WithViolations(contracts.NewFieldViolation("initial_mounts", contracts.ReasonInvalidArgument, nil))
				emitStep("project_projection", corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_FAILED, "", "", argErr.Error(), uint64(time.Since(projStart).Milliseconds()), argErr)
				return out, rpcerr.ToStatus(ctx, argErr)
			}

			switch {
			case reqProjectID != "":
				details, err := pm.GetProject(ctx, reqProjectID)
				if err != nil {
					emitStep("project_projection", corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_FAILED, "", "", sanitizeBootstrapText(err.Error()), uint64(time.Since(projStart).Milliseconds()), err)
					return out, rpcerr.ToStatus(ctx, err)
				}
				out.projDetails = details
				projTarget := formatProjectProjectionTarget(ctx, pm, out.projDetails, "")
				emitStep("project_projection", corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_COMPLETED, projTarget, "", "", uint64(time.Since(projStart).Milliseconds()))

			case len(reqInitialMounts) > 0:
				tcm, ok := pm.(contracts.TempCloneAndWorktreeManager)
				if !ok {
					uErr := status.Error(codes.Unimplemented, "initial_mounts unavailable")
					emitStep("project_projection", corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_FAILED, "", "", uErr.Error(), uint64(time.Since(projStart).Milliseconds()), uErr)
					return out, uErr
				}
				var (
					cloneStartMu sync.Mutex
					cloneStarts  = make(map[string]time.Time)
				)
				onProgress := func(ev contracts.TempCloneProgressEvent) {
					if p.noticeBus != nil {
						p.noticeBus.PublishTempCloneProgress(tempCloneProgressEventToProto(ev))
					}
					if observer == nil {
						return
					}
					alias := strings.TrimSpace(ev.MountAlias)
					if alias == "" {
						alias = "repo"
					}
					phase := "temp_clone:" + alias
					cloneStartMu.Lock()
					startAt, seen := cloneStarts[alias]
					if !seen {
						startAt = time.Now()
						cloneStarts[alias] = startAt
					}
					cloneStartMu.Unlock()

					var (
						stepStatus corev1.BootstrapStepStatus
						durMs      uint64
						errMsg     string
					)
					switch strings.ToLower(strings.TrimSpace(ev.Stage)) {
					case "ready":
						stepStatus = corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_COMPLETED
						durMs = uint64(time.Since(startAt).Milliseconds())
					case "failed", "canceled", "cancelled":
						stepStatus = corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_FAILED
						durMs = uint64(time.Since(startAt).Milliseconds())
						errMsg = sanitizeBootstrapText(ev.Detail)
					default:
						stepStatus = corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_RUNNING
					}
					target := sanitizeBootstrapText(ev.RemoteURL)
					detail := sanitizeBootstrapText(ev.Detail)
					if stepStatus == corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_FAILED && strings.TrimSpace(ev.ErrorReason) != "" {
						observer.onStepStructured(phase, stepStatus, target, detail, errMsg, durMs, contracts.ErrorReason(strings.TrimSpace(ev.ErrorReason)), nil)
					} else {
						observer.onStep(phase, stepStatus, target, detail, errMsg, durMs)
					}
				}
				details, err := tcm.CreateProjectWithMounts(
					ctx,
					strings.TrimSpace(req.GetTitle()),
					append([]string(nil), reqRepoIDs...),
					reqInitialMounts,
					onProgress,
				)
				if err != nil {
					emitStep("project_projection", corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_FAILED, "", "", sanitizeBootstrapText(err.Error()), uint64(time.Since(projStart).Milliseconds()), err)
					return out, rpcerr.ToStatus(ctx, err)
				}
				out.projDetails = details
				if details != nil && details.Project != nil {
					out.ownedProjID = details.Project.ProjectID
				}
				projTarget := formatProjectProjectionTarget(ctx, pm, out.projDetails, "")
				emitStep("project_projection", corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_COMPLETED, projTarget, "", "", uint64(time.Since(projStart).Milliseconds()))

			case len(reqRepoIDs) > 0 || (reqWSRoot == "" && reqProjectID == ""):
				// 三者全空时创建 0 挂载空沙盒（layout_mode = 'empty'），绝不退回 os.Getwd()。
				details, err := pm.CreateProject(ctx, strings.TrimSpace(req.GetTitle()), append([]string(nil), reqRepoIDs...))
				if err != nil {
					emitStep("project_projection", corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_FAILED, "", "", sanitizeBootstrapText(err.Error()), uint64(time.Since(projStart).Milliseconds()), err)
					return out, rpcerr.ToStatus(ctx, err)
				}
				out.projDetails = details
				if details != nil && details.Project != nil {
					out.ownedProjID = details.Project.ProjectID
				}
				projTarget := formatProjectProjectionTarget(ctx, pm, out.projDetails, "")
				emitStep("project_projection", corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_COMPLETED, projTarget, "", "", uint64(time.Since(projStart).Milliseconds()))

			default:
				// 旧客户端仅传 workspace_root：先按原规则校验根与 Worktree，再兼容包装为单挂载虚拟项目。
				resolvedRoot, err := p.resolveLegacyWorkspaceRoot(ctx, reqWSRoot)
				if err != nil {
					emitStep("project_projection", corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_FAILED, "", "", sanitizeBootstrapText(err.Error(), reqWSRoot), uint64(time.Since(projStart).Milliseconds()), err)
					return out, err
				}
				if p.shouldResolveLegacyWorktree(req) {
					emitStep("project_projection", corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_COMPLETED, sanitizeBaseNameTarget(resolvedRoot), "", "", uint64(time.Since(projStart).Milliseconds()))
					wtStart := time.Now()
					reqBranchTarget := sanitizeBootstrapText(req.GetWorktreeBranch())
					emitStep("worktree_create", corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_RUNNING, reqBranchTarget, "", "", 0)
					wtPath, wtBranch, _, wtErr := p.resolveLegacyWorktree(ctx, resolvedRoot, req)
					if wtErr != nil {
						emitStep("worktree_create", corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_FAILED, reqBranchTarget, "", sanitizeBootstrapText(wtErr.Error(), resolvedRoot), uint64(time.Since(wtStart).Milliseconds()), wtErr)
						return out, wtErr
					}
					out.wtPath = wtPath
					out.wtBranch = wtBranch
					wtTarget := sanitizeWorktreeTarget(wtBranch, wtPath)
					emitStep("worktree_create", corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_COMPLETED, wtTarget, "", "", uint64(time.Since(wtStart).Milliseconds()))
					worktreeStepEmitted = true

					details, projErr := pm.EnsureLegacyWorkspaceProject(ctx, resolvedRoot, wtPath, wtBranch)
					if projErr != nil {
						return out, rpcerr.ToStatus(ctx, projErr)
					}
					out.projDetails = details
				} else {
					details, projErr := pm.EnsureLegacyWorkspaceProject(ctx, resolvedRoot, "", "")
					if projErr != nil {
						emitStep("project_projection", corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_FAILED, sanitizeBaseNameTarget(resolvedRoot), "", sanitizeBootstrapText(projErr.Error(), resolvedRoot), uint64(time.Since(projStart).Milliseconds()), projErr)
						return out, rpcerr.ToStatus(ctx, projErr)
					}
					out.projDetails = details
					projTarget := formatProjectProjectionTarget(ctx, pm, out.projDetails, resolvedRoot)
					emitStep("project_projection", corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_COMPLETED, projTarget, "", "", uint64(time.Since(projStart).Milliseconds()))
				}
			}
		}

		if out.projDetails == nil || out.projDetails.Project == nil {
			return out, status.Error(codes.Internal, "project manager returned nil project details")
		}
		out.projectID = out.projDetails.Project.ProjectID
		out.projectionDir = out.projDetails.Project.ProjectionDir
		out.effectiveCWD = out.projectionDir
		if primary := primaryActiveMount(out.projDetails.Mounts); primary != nil {
			out.wsRoot = primary.OriginRootPath
			// 子会话继承父挂载的 Worktree 时绝不将借用的父 Worktree 写入子会话专属的 WorktreePath，
			// 仅当为子会话独占创建 verdor/sub-* 隔离树时才登记归属，防止删子会话误删父物理目录。
			if parentID == "" && out.wtPath == "" && primary.IsWorktree {
				out.wtPath = primary.ActiveTargetPath
				out.wtBranch = primary.ActiveWorktreeBranch
			}
		}
		if !worktreeStepEmitted && out.wtBranch != "" {
			emitStep("worktree_create", corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_COMPLETED, sanitizeWorktreeTarget(out.wtBranch, out.wtPath), "", "", 0)
		}
		out.sandboxPaths = collectSandboxAllowedPaths(out.projDetails)
		out.reposSummary, _ = pm.BuildRegisteredReposSummary(ctx)
		return out, nil
	}

	if len(req.GetInitialMounts()) > 0 {
		err := status.Error(codes.FailedPrecondition, "project manager unavailable for initial_mounts")
		emitStep("project_projection", corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_FAILED, "", "", err.Error(), uint64(time.Since(projStart).Milliseconds()), err)
		return out, err
	}

	// 老单测或未启用 ProjectManager 场景：严格保持原单仓逻辑 100% 兼容。
	rawWS := req.GetWorkspaceRoot()
	if rawWS == "" && parentRec != nil && parentRec.WorkspaceRoot != "" {
		rawWS = parentRec.WorkspaceRoot
	}
	if rawWS == "" {
		rawWS, _ = os.Getwd()
	}
	resolvedRoot, err := p.resolveLegacyWorkspaceRoot(ctx, rawWS)
	if err != nil {
		emitStep("project_projection", corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_FAILED, "", "", sanitizeBootstrapText(err.Error(), rawWS), uint64(time.Since(projStart).Milliseconds()), err)
		return out, err
	}
	out.wsRoot = resolvedRoot
	out.effectiveCWD = resolvedRoot
	emitStep("project_projection", corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_COMPLETED, sanitizeBaseNameTarget(resolvedRoot), "", "", uint64(time.Since(projStart).Milliseconds()))

	if p.shouldResolveLegacyWorktree(req) {
		wtStart := time.Now()
		reqBranchTarget := sanitizeBootstrapText(req.GetWorktreeBranch())
		emitStep("worktree_create", corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_RUNNING, reqBranchTarget, "", "", 0)
		wtPath, wtBranch, wtCWD, wtErr := p.resolveLegacyWorktree(ctx, out.wsRoot, req)
		if wtErr != nil {
			emitStep("worktree_create", corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_FAILED, reqBranchTarget, "", sanitizeBootstrapText(wtErr.Error(), out.wsRoot), uint64(time.Since(wtStart).Milliseconds()), wtErr)
			return out, wtErr
		}
		out.wtPath = wtPath
		out.wtBranch = wtBranch
		if wtCWD != "" {
			out.effectiveCWD = wtCWD
		}
		if out.wtBranch != "" || out.wtPath != "" {
			emitStep("worktree_create", corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_COMPLETED, sanitizeWorktreeTarget(out.wtBranch, out.wtPath), "", "", uint64(time.Since(wtStart).Milliseconds()))
		}
	}
	return out, nil
}

func (p *DaemonCorePool) shouldResolveLegacyWorktree(req *corev1.CreateSessionRequest) bool {
	if req == nil {
		return false
	}
	switch req.GetWorktreeMode() {
	case corev1.WorktreeMode_WORKTREE_MODE_AUTO:
		return true
	case corev1.WorktreeMode_WORKTREE_MODE_EXISTING:
		return strings.TrimSpace(req.GetWorktreeBranch()) != "" && p.workspace != nil
	default:
		return false
	}
}

var (
	reBootstrapProjectionHash = regexp.MustCompile(`p/[0-9a-fA-F]{6,}(?:/[^\s"'` + "`" + `)\]]*)?`)
	reBootstrapVerdorHome     = regexp.MustCompile(`(?:~|(?:/Users|/home)/[^\s/"'` + "`" + `]+|[A-Za-z]:\\Users\\[^\s\\"'` + "`" + `]+)?[/\\]\.verdor(?:[/\\][^\s"'` + "`" + `)\]]*)*`)
	reBootstrapHTTPSURL       = regexp.MustCompile(`https://[^\s"'<>)\]]+`)
	reBootstrapAuthCode       = regexp.MustCompile(`(?i)\bauth_required\b[:\s]*`)
	reBootstrapCliPathHint    = regexp.MustCompile(`（[^）]*(?:/tmp/|/\.gemini|/\.claude|/\.codex)[^）]*）`)
	reBootstrapCliCmdHint     = regexp.MustCompile(`(?:请先)?(?:运行|执行)\s*` + "`[^`]+`" + `\s*(?:完成授权)?[，,]?\s*(?:或在设置中切换为\s*passthrough\s*模式)?`)
	reBootstrapHarnessPrefix  = regexp.MustCompile(`(?i)^open harness [^:]+:\s*(?:precondition failed:\s*)?(?:[a-z0-9_-]+\s+auth required:\s*)?`)
)

func formatProjectProjectionTarget(ctx context.Context, pm contracts.ProjectManager, details *contracts.ProjectDetails, fallbackRoot string) string {
	if details == nil {
		return sanitizeBaseNameTarget(fallbackRoot)
	}
	var repoDisplayByID map[string]string
	if pm != nil && len(details.Mounts) > 0 {
		if repos, err := pm.ListRegisteredRepos(ctx, ""); err == nil {
			repoDisplayByID = make(map[string]string, len(repos))
			for _, r := range repos {
				if r != nil && r.RepoID != "" && strings.TrimSpace(r.DisplayName) != "" {
					repoDisplayByID[r.RepoID] = strings.TrimSpace(r.DisplayName)
				}
			}
		}
	}
	var names []string
	seen := make(map[string]struct{})
	for _, m := range details.Mounts {
		if m == nil || m.Status == contracts.MountStatusDetached {
			continue
		}
		name := ""
		if m.RepoID != "" {
			name = repoDisplayByID[m.RepoID]
		}
		if name == "" {
			name = strings.TrimSpace(m.MountAlias)
		}
		if name == "" && m.OriginRootPath != "" {
			name = sanitizeBaseNameTarget(m.OriginRootPath)
		}
		name = sanitizeBootstrapText(name)
		if name == "" {
			continue
		}
		if _, dup := seen[name]; dup {
			continue
		}
		seen[name] = struct{}{}
		names = append(names, name)
	}
	if len(names) > 0 {
		return strings.Join(names, ", ")
	}
	if details.Project != nil {
		dn := sanitizeBootstrapText(details.Project.DisplayName, details.Project.ProjectionDir, details.Project.ProjectHash)
		if dn != "" && dn != details.Project.ProjectHash {
			return dn
		}
	}
	return sanitizeBaseNameTarget(fallbackRoot)
}

func sanitizeBaseNameTarget(rootPath string) string {
	trimmed := strings.TrimSpace(rootPath)
	if trimmed == "" {
		return ""
	}
	base := filepath.Base(trimmed)
	if base == "" || base == "." || base == string(filepath.Separator) {
		return ""
	}
	return sanitizeBootstrapText(base, trimmed)
}

func sanitizeWorktreeTarget(branch, wtPath string) string {
	if b := sanitizeBootstrapText(branch); b != "" {
		return b
	}
	return sanitizeBaseNameTarget(wtPath)
}

func sensitiveBootstrapPaths(projectionDir, wsRoot string) []string {
	var paths []string
	for _, p := range []string{projectionDir, wsRoot} {
		trimmed := strings.TrimSpace(p)
		if trimmed != "" && trimmed != "." && trimmed != string(filepath.Separator) {
			paths = append(paths, trimmed)
		}
	}
	if pd := strings.TrimSpace(projectionDir); pd != "" {
		parent := filepath.Dir(pd)
		if parent != "" && parent != "." && parent != string(filepath.Separator) {
			paths = append(paths, parent)
		}
	}
	return paths
}

func sanitizeBootstrapText(raw string, sensitivePaths ...string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	for _, sp := range sensitivePaths {
		sp = strings.TrimSpace(sp)
		if sp != "" {
			s = strings.ReplaceAll(s, sp, "")
		}
	}
	s = reBootstrapVerdorHome.ReplaceAllString(s, "")
	s = reBootstrapProjectionHash.ReplaceAllString(s, "")
	s = strings.Join(strings.Fields(s), " ")
	return strings.TrimSpace(s)
}

func sessionLocaleOrLegacyZh(ctx context.Context) string {
	if loc, ok := i18n.CachedLocaleFromContext(ctx); ok {
		return loc
	}
	if loc, ok := i18n.HeaderLocaleFromContext(ctx); ok {
		return loc
	}
	return i18n.LocaleZhCN
}

func formatSkillMCPTarget(locale string, skillCount int, hasMCP bool) string {
	switch {
	case skillCount > 0 && hasMCP:
		return i18n.T(locale, "session.skill_mcp_target", map[string]string{"count": strconv.Itoa(skillCount)})
	case skillCount > 0:
		return i18n.T(locale, "session.skill_target", map[string]string{"count": strconv.Itoa(skillCount)})
	case hasMCP:
		return "MCP"
	default:
		return ""
	}
}

func formatHandshakeDetail(locale string, configOpts []*corev1.SessionConfigOption) string {
	if len(configOpts) > 0 {
		return i18n.T(locale, "session.handshake_synced", nil)
	}
	return ""
}

func harnessProviderID(kind corev1.HarnessKind, modelProvider string) string {
	if pid := contracts.ResolveEffectiveProviderID("", kind); pid != "" {
		return pid
	}
	return strings.TrimSpace(modelProvider)
}

// collectAllSegmentPurges 在删除会话前枚举全部 session_segments（active/closed/preparing/isolated）
// 与全部检查点清理任务，按 dedup_key = namespace_key + "\x00" + (external_session_id || external_session_path)
// 去重并分别为每段携带其各自的 provider_id、harness_kind、namespace_key 与脱敏 launch_profile_json。
// 对未建段存量会话回落至 ensureAndEnrichMainlinePurges 保持 100% 兼容。
func (p *DaemonCorePool) collectAllSegmentPurges(
	ctx context.Context,
	existingPurges []contracts.PendingExternalPurge,
	rec *contracts.SessionRecord,
	defaultIsolationMode string,
) []contracts.PendingExternalPurge {
	if rec == nil {
		return existingPurges
	}
	var segs []*contracts.SessionSegmentRecord
	if cs, ok := p.store.(contracts.ContinuationStore); ok && cs != nil {
		if list, err := cs.ListSessionSegments(ctx, rec.SessionID); err == nil {
			segs = list
		}
	}
	if len(segs) == 0 {
		return ensureAndEnrichMainlinePurges(existingPurges, rec, defaultIsolationMode, true)
	}

	activeNS := ""
	for _, seg := range segs {
		if seg != nil && seg.State == contracts.SessionSegmentStateActive && strings.TrimSpace(seg.NamespaceKey) != "" {
			activeNS = strings.TrimSpace(seg.NamespaceKey)
			break
		}
	}

	out := make([]contracts.PendingExternalPurge, 0, len(existingPurges)+len(segs))
	seen := make(map[string]struct{}, len(existingPurges)+len(segs))

	for _, item := range existingPurges {
		if strings.TrimSpace(item.ProviderID) == "" {
			item.ProviderID = contracts.ResolveEffectiveProviderID(rec.ProviderID, item.HarnessKind)
		}
		if strings.TrimSpace(item.NamespaceKey) == "" && item.HarnessKind == rec.HarnessKind && activeNS != "" {
			item.NamespaceKey = activeNS
		}
		dk := buildSegmentPurgeDedupKey(item.NamespaceKey, item.ProviderID, item.ExternalSessionID, item.ExternalSessionPath)
		if dk != "" {
			if _, dup := seen[dk]; dup {
				continue
			}
			seen[dk] = struct{}{}
			item.DedupKey = dk
		}
		isoMode := p.resolveHarnessIsolationMode(ctx, item.HarnessKind, item.ProviderID)
		item.LaunchProfileJSON = mergeSanitizedLaunchProfileJSON(
			item.LaunchProfileJSON,
			rec.EffectiveCWD,
			rec.WorkspaceRoot,
			isoMode,
		)
		out = append(out, item)
	}

	nowMs := currentUnixMs()
	for _, seg := range segs {
		if seg == nil || seg.HarnessKind == corev1.HarnessKind_HARNESS_KIND_BAMBOO {
			continue
		}
		extID := strings.TrimSpace(seg.ExternalSessionID)
		extPath := strings.TrimSpace(seg.ExternalSessionPath)
		if extID == "" && extPath == "" {
			continue
		}
		provID := contracts.ResolveEffectiveProviderID(seg.ProviderID, seg.HarnessKind)
		nsKey := strings.TrimSpace(seg.NamespaceKey)
		dk := buildSegmentPurgeDedupKey(nsKey, provID, extID, extPath)
		if dk != "" {
			if _, dup := seen[dk]; dup {
				continue
			}
			seen[dk] = struct{}{}
		}
		isoMode := p.resolveHarnessIsolationMode(ctx, seg.HarnessKind, provID)
		launchJSON := mergeSanitizedLaunchProfileJSON(
			seg.LaunchProfileJSON,
			rec.EffectiveCWD,
			rec.WorkspaceRoot,
			isoMode,
		)
		out = append(out, contracts.PendingExternalPurge{
			PurgeID:             "purge_" + uuid.NewString(),
			OriginSessionID:     rec.SessionID,
			ProviderID:          provID,
			HarnessKind:         seg.HarnessKind,
			NamespaceKey:        nsKey,
			DedupKey:            dk,
			ExternalSessionID:   extID,
			ExternalSessionPath: extPath,
			LaunchProfileJSON:   launchJSON,
			NextRetryUnixMs:     nowMs,
			CreatedUnixMs:       nowMs,
		})
	}
	return out
}

func ensureAndEnrichMainlinePurges(
	purges []contracts.PendingExternalPurge,
	rec *contracts.SessionRecord,
	isolationMode string,
	includeMainline bool,
) []contracts.PendingExternalPurge {
	if rec == nil {
		return purges
	}
	mainExtID := strings.TrimSpace(rec.ExternalSessionID)
	if includeMainline && rec.HarnessKind != corev1.HarnessKind_HARNESS_KIND_BAMBOO && mainExtID != "" {
		hasMain := false
		for _, item := range purges {
			if strings.TrimSpace(item.ExternalSessionID) == mainExtID {
				hasMain = true
				break
			}
		}
		if !hasMain {
			nowMs := currentUnixMs()
			purges = append(purges, contracts.PendingExternalPurge{
				PurgeID:           "purge_" + uuid.NewString(),
				OriginSessionID:   rec.SessionID,
				HarnessKind:       rec.HarnessKind,
				ProviderID:        contracts.ResolveEffectiveProviderID(rec.ProviderID, rec.HarnessKind),
				ExternalSessionID: mainExtID,
				NextRetryUnixMs:   nowMs,
				CreatedUnixMs:     nowMs,
			})
		}
	}
	for i := range purges {
		purges[i].LaunchProfileJSON = mergeSanitizedLaunchProfileJSON(
			purges[i].LaunchProfileJSON,
			rec.EffectiveCWD,
			rec.WorkspaceRoot,
			isolationMode,
		)
	}
	return purges
}

func mergeSanitizedLaunchProfileJSON(existingJSON, effectiveCWD, workspaceRoot, isolationMode string) string {
	profileMap := make(map[string]any)
	if trimmed := strings.TrimSpace(existingJSON); trimmed != "" && trimmed != "{}" {
		_ = json.Unmarshal([]byte(trimmed), &profileMap)
	}
	if cwd := strings.TrimSpace(effectiveCWD); cwd != "" {
		if _, exists := profileMap["effective_cwd"]; !exists {
			profileMap["effective_cwd"] = cwd
		}
	}
	if root := strings.TrimSpace(workspaceRoot); root != "" {
		if _, exists := profileMap["workspace_root"]; !exists {
			profileMap["workspace_root"] = root
		}
	}
	if mode := strings.TrimSpace(isolationMode); mode != "" {
		if _, exists := profileMap["isolation_mode"]; !exists {
			profileMap["isolation_mode"] = mode
		}
	}
	if len(profileMap) == 0 {
		return existingJSON
	}
	raw, err := json.Marshal(profileMap)
	if err != nil {
		return existingJSON
	}
	return string(raw)
}

func harnessProviderDisplayName(kind corev1.HarnessKind, providerID string, harnessOpts map[string]string, modelProvider string) string {
	switch kind {
	case corev1.HarnessKind_HARNESS_KIND_BAMBOO:
		return "Bamboo"
	case corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY:
		return "Antigravity"
	case corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE:
		return "Claude Code"
	case corev1.HarnessKind_HARNESS_KIND_CODEX:
		return "Codex"
	case corev1.HarnessKind_HARNESS_KIND_PI:
		return "Pi"
	case corev1.HarnessKind_HARNESS_KIND_ACP:
		if pid := contracts.NormalizeProviderID(providerID); pid != "" && pid != "acp" {
			return pid
		}
		for _, candidate := range []string{harnessOpts["provider"], harnessOpts["agent"], modelProvider} {
			if strings.Contains(strings.ToLower(candidate), "gemini") {
				return "Gemini CLI"
			}
		}
		return "ACP"
	default:
		if mp := strings.TrimSpace(modelProvider); mp != "" {
			return mp
		}
		return "Agent"
	}
}

func isBootstrapAuthRequiredError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, contracts.ErrAuthRequired) {
		return true
	}
	var authErr *contracts.AuthRequiredError
	if errors.As(err, &authErr) {
		return true
	}
	if status.Code(err) == codes.Unauthenticated {
		return true
	}
	lower := strings.ToLower(err.Error())
	for _, needle := range []string{
		"auth_required",
		"auth required",
		"authentication required",
		"-32000",
		"unauthenticated",
		"unauthorized",
		"登录过期",
		"尚未登录",
		"需授权",
		"未授权",
	} {
		if strings.Contains(lower, needle) {
			return true
		}
	}
	return false
}

func extractHTTPSURL(raw string) string {
	m := reBootstrapHTTPSURL.FindString(raw)
	return strings.TrimRight(m, `.,;:'")]}`)
}

func sanitizeBootstrapAuthReason(locale, raw string, sensitivePaths ...string) string {
	s := sanitizeBootstrapText(raw, sensitivePaths...)
	s = reBootstrapHarnessPrefix.ReplaceAllString(s, "")
	s = reBootstrapAuthCode.ReplaceAllString(s, "")
	s = reBootstrapCliPathHint.ReplaceAllString(s, "")
	s = reBootstrapCliCmdHint.ReplaceAllString(s, "")
	for _, prefix := range []string{
		"rpc error: code = Unauthenticated desc = ",
		"precondition failed: ",
	} {
		if idx := strings.Index(strings.ToLower(s), strings.ToLower(prefix)); idx >= 0 {
			s = strings.TrimSpace(s[:idx] + " " + s[idx+len(prefix):])
		}
	}
	s = strings.TrimSpace(strings.Trim(s, ":：，,。 "))
	if s == "" {
		return i18n.T(locale, "session.auth_expired_fallback", nil)
	}
	return s
}

func (p *DaemonCorePool) prepareSessionSkills(ctx context.Context, sessionID, projectID, workspaceRoot, projectionDir string) {
	_, _ = p.prepareSessionSkillsWithCount(ctx, sessionID, projectID, workspaceRoot, projectionDir)
}

func (p *DaemonCorePool) prepareSessionSkillsWithCount(ctx context.Context, sessionID, projectID, workspaceRoot, projectionDir string) (int, bool) {
	reg := p.SkillRegistry()
	if reg == nil {
		return 0, false
	}
	countEnabled := func(records []contracts.SkillRecord) int {
		n := 0
		for _, s := range records {
			if s.Enabled {
				n++
			}
		}
		return n
	}
	resolved, err := reg.ResolveSessionSkills(ctx, sessionID, projectID, workspaceRoot)
	skillCount := 0
	if err == nil {
		skillCount = countEnabled(resolved)
	}
	if projectID != "" && projectionDir != "" {
		projected, projErr := reg.ProjectSessionSkills(ctx, sessionID, projectID, projectionDir)
		if projErr == nil {
			if n := countEnabled(projected); n > 0 {
				skillCount = n
			}
		}
	}
	return skillCount, true
}

func (p *DaemonCorePool) cleanupSessionRuntime(ctx context.Context, sessionID, projectID, projectionDir string) {
	if bridge := p.MCPBridge(); bridge != nil {
		bridge.RevokeSession(sessionID)
	}
	p.unregisterBackgroundSessionSecret(sessionID, "")
	if browserBackend := p.BrowserBackend(); browserBackend != nil {
		browserBackend.ReleaseSession(ctx, sessionID)
	}
	if cb := p.ComputerBackend(); cb != nil {
		cb.RevokeSession(ctx, sessionID, "session_cleanup")
	}
	if reg := p.SkillRegistry(); reg != nil {
		hasSibling := projectID != "" && p.hasOtherActiveSessionOnProject(projectID, sessionID)
		cleanupDir := ""
		if projectID != "" && projectionDir != "" && !hasSibling {
			cleanupDir = projectionDir
		}
		_ = reg.CleanupSessionSkills(ctx, sessionID, cleanupDir)
		// 同项目仍有活跃兄弟会话时，按剩余兄弟会话并集刷新投影，保留其所需软链并摘除已无人引用的软链。
		if hasSibling && projectionDir != "" {
			if refresher, ok := reg.(interface {
				RefreshProjectProjection(ctx context.Context, projectID, projectionDir string) error
			}); ok {
				_ = refresher.RefreshProjectProjection(ctx, projectID, projectionDir)
			}
		}
	}
}

func (p *DaemonCorePool) hasOtherActiveSessionOnProject(projectID, excludeSessionID string) bool {
	if projectID == "" {
		return false
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	for sid, a := range p.actors {
		if a != nil && sid != excludeSessionID && a.ProjectID() == projectID {
			return true
		}
	}
	return false
}

func (p *DaemonCorePool) resolveHarnessIsolationMode(ctx context.Context, kind corev1.HarnessKind, providerID string) string {
	if p.config == nil {
		return contracts.HarnessIsolationModeVerdorManaged
	}
	settings, err := p.config.Settings(ctx)
	if err != nil || settings == nil || len(settings.Harnesses) == 0 {
		return contracts.HarnessIsolationModeVerdorManaged
	}
	candidates := make([]string, 0, 2)
	if pid := contracts.NormalizeProviderID(providerID); pid != "" {
		candidates = append(candidates, pid)
	}
	if key, ok := contracts.HarnessKindSettingsKey(kind); ok {
		candidates = append(candidates, key)
	}
	for _, key := range candidates {
		if entry, ok := settings.Harnesses[key]; ok {
			return contracts.NormalizeHarnessIsolationMode(entry.IsolationMode)
		}
		for k, entry := range settings.Harnesses {
			if strings.EqualFold(strings.TrimSpace(k), key) {
				return contracts.NormalizeHarnessIsolationMode(entry.IsolationMode)
			}
		}
	}
	return contracts.HarnessIsolationModeVerdorManaged
}

func (p *DaemonCorePool) issueMCPBridgeForSession(sessionID string) (*contracts.MCPBridgeSpec, error) {
	bridge := p.MCPBridge()
	if bridge == nil {
		return nil, nil
	}
	spec, err := bridge.IssueSession(sessionID)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(spec.ServerName) == "" {
		spec.ServerName = contracts.DefaultMCPBridgeServerName
	}
	if strings.TrimSpace(spec.SessionID) == "" {
		spec.SessionID = sessionID
	}
	if strings.TrimSpace(spec.EndpointURL) == "" {
		spec.EndpointURL = strings.TrimSpace(bridge.EndpointURL())
	}
	if strings.TrimSpace(spec.ShimCommand) == "" {
		spec.ShimCommand = p.resolveShimBinaryPath()
	}
	if len(spec.ShimArgs) == 0 {
		spec.ShimArgs = []string{"mcp-bridge", "--session", sessionID}
	}
	if spec.ShimEnv == nil {
		spec.ShimEnv = make(map[string]string, 3)
	}
	if spec.EndpointURL != "" {
		spec.ShimEnv[contracts.EnvMCPBridgeEndpoint] = spec.EndpointURL
	}
	if spec.Token != "" {
		spec.ShimEnv[contracts.EnvMCPBridgeToken] = spec.Token
		p.registerBackgroundSessionSecret(sessionID, spec.Token)
	}
	spec.ShimEnv[contracts.EnvMCPBridgeSessionID] = sessionID
	return &spec, nil
}

func (p *DaemonCorePool) resolveLegacyWorkspaceRoot(ctx context.Context, rawWS string) (string, error) {
	if p.workspace != nil {
		resolved, err := p.workspace.ValidateRoot(ctx, rawWS)
		if err != nil {
			return "", mapDomainError(err)
		}
		return resolved, nil
	}
	if abs, err := filepath.Abs(rawWS); err == nil {
		return abs, nil
	}
	return rawWS, nil
}

func (p *DaemonCorePool) resolveLegacyWorktree(
	ctx context.Context,
	wsRoot string,
	req *corev1.CreateSessionRequest,
) (wtPath, wtBranch, effectiveCWD string, err error) {
	switch req.GetWorktreeMode() {
	case corev1.WorktreeMode_WORKTREE_MODE_AUTO:
		if p.workspace == nil {
			return "", "", "", status.Error(codes.FailedPrecondition, "workspace manager unavailable for worktree creation")
		}
		branch := req.GetWorktreeBranch()
		if branch == "" {
			branch = "verdor/" + uuid.NewString()[:8]
		}
		wtInfo, createErr := p.workspace.CreateWorktree(ctx, wsRoot, branch, "", "")
		if createErr != nil {
			return "", "", "", mapDomainError(createErr)
		}
		wtPath = wtInfo.GetPath()
		wtBranch = wtInfo.GetBranch()
		if wtPath != "" {
			effectiveCWD = wtPath
		}
	case corev1.WorktreeMode_WORKTREE_MODE_EXISTING:
		if req.GetWorktreeBranch() != "" && p.workspace != nil {
			wts, listErr := p.workspace.ListWorktrees(ctx, wsRoot)
			if listErr != nil {
				return "", "", "", mapDomainError(listErr)
			}
			for _, wt := range wts {
				if wt.GetBranch() == req.GetWorktreeBranch() || wt.GetPath() == req.GetWorktreeBranch() {
					wtPath = wt.GetPath()
					wtBranch = wt.GetBranch()
					effectiveCWD = wtPath
					break
				}
			}
			if wtPath == "" {
				return "", "", "", status.Errorf(codes.NotFound, "existing worktree %q not found", req.GetWorktreeBranch())
			}
		}
	}
	return wtPath, wtBranch, effectiveCWD, nil
}

type fastWorkspaceCheckpointer interface {
	SupportsWorkspaceFast(
		ctx context.Context,
		scope contracts.WorkspaceScope,
		preloadedMounts []*contracts.ProjectMountRecord,
		hasPreloadedMounts bool,
	) bool
}

type sessionSummaryBuildOpts struct {
	preloadedProject *contracts.ProjectDetails
	projectsByID     map[string]*contracts.ProjectDetails
	hasSettings      bool
	settings         *contracts.SettingsConfig
	fastListMode     bool
}

func (p *DaemonCorePool) batchLoadProjectDetails(
	ctx context.Context,
	needed map[string]struct{},
) map[string]*contracts.ProjectDetails {
	out := make(map[string]*contracts.ProjectDetails, len(needed))
	if len(needed) == 0 || ctx.Err() != nil {
		return out
	}
	// 优先通过 SQLite Store 仅以 2 次常数查询批量加载项目与全部活跃挂载，彻底消除 1+3N 查询抢锁。
	if p.store != nil {
		if projs, _, err := p.store.ListProjects(ctx, true, 0, 0); err == nil {
			for _, proj := range projs {
				if proj == nil {
					continue
				}
				if _, want := needed[proj.ProjectID]; want {
					out[proj.ProjectID] = &contracts.ProjectDetails{Project: proj}
				}
			}
			if len(out) > 0 {
				if mounts, mErr := p.store.ListActiveProjectMounts(ctx); mErr == nil {
					for _, mt := range mounts {
						if mt == nil {
							continue
						}
						if d, ok := out[mt.ProjectID]; ok {
							d.Mounts = append(d.Mounts, mt)
						}
					}
				}
			}
		}
	}
	// 兼容未写入同一 Store 的自定义 ProjectManager（测试 mock 等）：对未命中的去重 projectID 兜底单查一次。
	if len(out) < len(needed) {
		if pm := p.projectManager(); pm != nil {
			for pid := range needed {
				if _, ok := out[pid]; ok {
					continue
				}
				if ctx.Err() != nil {
					break
				}
				if d, err := pm.GetProject(ctx, pid); err == nil && d != nil {
					out[pid] = d
				}
			}
		}
	}
	return out
}

func (p *DaemonCorePool) buildSessionSummary(
	ctx context.Context,
	rec *contracts.SessionRecord,
	preloaded *contracts.ProjectDetails,
) *corev1.SessionSummary {
	return p.buildSessionSummaryWithOpts(ctx, rec, sessionSummaryBuildOpts{
		preloadedProject: preloaded,
	})
}

func (p *DaemonCorePool) buildSessionSummaryWithOpts(
	ctx context.Context,
	rec *contracts.SessionRecord,
	opts sessionSummaryBuildOpts,
) *corev1.SessionSummary {
	if rec == nil {
		return nil
	}
	summary := rec.ToSummary()
	summary.AccountId = contracts.NormalizeAccountID(rec.AccountID)
	if strings.TrimSpace(summary.AccountLabel) == "" {
		summary.AccountLabel = p.resolveAccountLabel(ctx, summary.ProviderId, summary.AccountId)
	}
	p.mu.RLock()
	actor := p.actors[rec.SessionID]
	p.mu.RUnlock()
	if actor != nil {
		rt := actor.SnapshotRuntimeState()
		summary.WaitingForDecision = rt.GetWaitingForDecision()
		summary.ForegroundPhase = rt.GetForegroundPhase()
	} else if summary.ActiveTurnId != "" && summary.TurnStatus == corev1.TurnStatus_TURN_STATUS_RUNNING {
		summary.ForegroundPhase = corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_ACTIVE
	} else {
		summary.ForegroundPhase = corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_IDLE
	}
	if _, ok := p.store.(contracts.DeliveryStore); ok {
		var liveHarness contracts.HarnessSession
		if actor != nil {
			liveHarness = actor.currentHarness()
		}
		summary.HarnessCapabilities = applyAuthoritativeDeliveryCapabilities(
			summary.HarnessCapabilities,
			liveHarness,
			rec.HarnessKind,
			true,
		)
	}

	var details *contracts.ProjectDetails
	hasDetails := false
	if rec.ProjectID != "" {
		details = opts.preloadedProject
		if details != nil {
			hasDetails = true
		} else if opts.projectsByID != nil {
			details, hasDetails = opts.projectsByID[rec.ProjectID]
		} else if pm := p.projectManager(); pm != nil {
			if d, err := pm.GetProject(ctx, rec.ProjectID); err == nil {
				details = d
				hasDetails = true
			}
		}
	}

	if rec.ArchivedUnixMs == 0 && p.workspaceCheckpointer != nil {
		if summary.HarnessCapabilities == nil {
			summary.HarnessCapabilities = &corev1.HarnessCapabilities{}
		}
		var maxCP int
		if opts.hasSettings {
			maxCP = p.resolveMaxRollbackCheckpointsWithSettings(opts.settings, rec.HarnessKind, rec.ProviderID, rec.SessionID)
		} else {
			maxCP = p.resolveMaxRollbackCheckpoints(rec.HarnessKind, rec.ProviderID, rec.SessionID)
		}
		if maxCP > 0 {
			scope := buildActorWorkspaceScope(*rec)
			if opts.fastListMode {
				if fastCP, ok := p.workspaceCheckpointer.(fastWorkspaceCheckpointer); ok {
					var preloadedMounts []*contracts.ProjectMountRecord
					if hasDetails && details != nil {
						preloadedMounts = details.Mounts
					}
					summary.HarnessCapabilities.SupportsCheckpointUndo = fastCP.SupportsWorkspaceFast(ctx, scope, preloadedMounts, hasDetails)
				} else {
					summary.HarnessCapabilities.SupportsCheckpointUndo = p.workspaceCheckpointer.SupportsWorkspace(ctx, scope)
				}
			} else {
				summary.HarnessCapabilities.SupportsCheckpointUndo = p.workspaceCheckpointer.SupportsWorkspace(ctx, scope)
			}
		} else {
			summary.HarnessCapabilities.SupportsCheckpointUndo = false
		}
	}
	if rec.ProjectID == "" {
		return summary
	}
	if details == nil || details.Project == nil {
		return summary
	}
	summary.ProjectId = details.Project.ProjectID
	summary.ProjectHash = details.Project.ProjectHash
	summary.MountedRepos = activeProtoMounts(details.Mounts)
	if primary := primaryActiveMount(details.Mounts); primary != nil {
		summary.WorkspaceRoot = primary.OriginRootPath
		if primary.IsWorktree {
			summary.WorktreePath = primary.ActiveTargetPath
			summary.WorktreeBranch = primary.ActiveWorktreeBranch
		}
	} else {
		summary.WorkspaceRoot = ""
	}
	return summary
}

// ==============================
// 私有子会话配额、父删除保护、Worktree 安全校验与实时审批聚合辅助
// ==============================

const subSessionWorktreeBranchPrefix = "verdor/sub-"

func isOwnedSubSessionWorktreeBranch(branch string) bool {
	b := strings.TrimSpace(branch)
	b = strings.TrimPrefix(b, "refs/heads/")
	return strings.HasPrefix(b, subSessionWorktreeBranchPrefix) && len(b) > len(subSessionWorktreeBranchPrefix)
}

func (p *DaemonCorePool) reserveChildSlot(ctx context.Context, parentID string) (func(), error) {
	parentID = strings.TrimSpace(parentID)
	if parentID == "" {
		return func() {}, nil
	}
	p.subQuotaMu.Lock()
	if p.deletingParents[parentID] > 0 {
		p.subQuotaMu.Unlock()
		return nil, status.Errorf(codes.FailedPrecondition, "parent session %q is being deleted", parentID)
	}
	if p.isArchived(ctx, parentID) {
		p.subQuotaMu.Unlock()
		return nil, status.Error(codes.FailedPrecondition, "parent session is archived")
	}
	activeChildren, err := p.countActiveChildSessions(ctx, parentID)
	if err != nil {
		p.subQuotaMu.Unlock()
		return nil, mapDomainError(err)
	}
	maxChildren := p.maxSubSessionsLimit()
	if int(activeChildren)+p.reservingChildren[parentID] >= maxChildren {
		p.subQuotaMu.Unlock()
		return nil, status.Errorf(
			codes.ResourceExhausted,
			"parent session %q reached maximum concurrent active subsessions limit (%d)",
			parentID,
			maxChildren,
		)
	}
	if p.reservingChildren == nil {
		p.reservingChildren = make(map[string]int)
	}
	p.reservingChildren[parentID]++
	p.subQuotaMu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			p.subQuotaMu.Lock()
			if cur := p.reservingChildren[parentID]; cur <= 1 {
				delete(p.reservingChildren, parentID)
			} else {
				p.reservingChildren[parentID] = cur - 1
			}
			p.subQuotaMu.Unlock()
		})
	}, nil
}

func (p *DaemonCorePool) beginParentDelete(ctx context.Context, parentID string) (func(), error) {
	parentID = strings.TrimSpace(parentID)
	if parentID == "" {
		return func() {}, nil
	}
	p.subQuotaMu.Lock()
	if p.deletingParents == nil {
		p.deletingParents = make(map[string]int)
	}
	p.deletingParents[parentID]++
	p.subQuotaMu.Unlock()

	var once sync.Once
	release := func() {
		once.Do(func() {
			p.subQuotaMu.Lock()
			if cur := p.deletingParents[parentID]; cur <= 1 {
				delete(p.deletingParents, parentID)
			} else {
				p.deletingParents[parentID] = cur - 1
			}
			p.subQuotaMu.Unlock()
		})
	}

	// 等待在途的并发子会话创建/复活预留落定，避免漏清理刚创建的子会话。
	deadline := time.Now().Add(5 * time.Second)
	for {
		p.subQuotaMu.Lock()
		inflight := p.reservingChildren[parentID]
		p.subQuotaMu.Unlock()
		if inflight == 0 {
			return release, nil
		}
		if time.Now().After(deadline) {
			release()
			return nil, status.Errorf(codes.Aborted, "timed out waiting for in-flight child session creation under parent %q", parentID)
		}
		select {
		case <-ctx.Done():
			release()
			return nil, mapDomainError(ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func (p *DaemonCorePool) isWorktreeOwnedOrUsedByParent(ctx context.Context, parentSessionID, wtPath string) bool {
	parentSessionID = strings.TrimSpace(parentSessionID)
	wtPath = strings.TrimSpace(wtPath)
	if parentSessionID == "" || wtPath == "" {
		return false
	}
	parentRec, err := p.getSessionRecord(ctx, parentSessionID)
	if err != nil || parentRec == nil {
		return false
	}
	if parentRec.WorktreePath != "" && sameCleanPath(parentRec.WorktreePath, wtPath) {
		return true
	}
	if parentRec.WorkspaceRoot != "" && sameCleanPath(parentRec.WorkspaceRoot, wtPath) {
		return true
	}
	if parentRec.EffectiveCWD != "" && sameCleanPath(parentRec.EffectiveCWD, wtPath) {
		return true
	}
	if pm := p.projectManager(); pm != nil && parentRec.ProjectID != "" {
		if details, derr := pm.GetProject(ctx, parentRec.ProjectID); derr == nil && details != nil {
			for _, m := range details.Mounts {
				if m == nil || m.Status == contracts.MountStatusDetached {
					continue
				}
				if (m.ActiveTargetPath != "" && sameCleanPath(m.ActiveTargetPath, wtPath)) ||
					(m.OriginRootPath != "" && sameCleanPath(m.OriginRootPath, wtPath)) {
					return true
				}
			}
		}
	}
	return false
}

// canSafelyRemoveSessionWorktree 在物理移除 Worktree 目录前执行四重安全核验（design/0105 §3.2）：
//  1. 独占性核验（isSessionWorktreeUnshared）：子会话严禁删除非自身专属 verdor/sub-* 或与父会话共享的 Worktree，
//     且只要存在任意其他未删除会话或活跃挂载引用同一物理路径即拒绝；
//  2. 受管路径与红线核验（verifyWorktreeManagedAndRepoRedLines）：目标必须严格位于 <parent(origin)>/.verdor-worktrees/
//     受管目录内、非软链、非主仓且不包含任何已登记项目库仓库，绝不误删用户直挂的外部 worktree_path。
func (p *DaemonCorePool) canSafelyRemoveSessionWorktree(ctx context.Context, sessionID string, rec *contracts.SessionRecord) bool {
	if !p.isSessionWorktreeUnshared(ctx, sessionID, rec) {
		return false
	}
	var registered []*contracts.RegisteredRepoRecord
	if p.store != nil {
		list, err := p.store.ListRegisteredRepos(ctx, "")
		if err != nil {
			return false
		}
		registered = list
	}
	return verifyWorktreeManagedAndRepoRedLines(rec.WorkspaceRoot, rec.WorktreePath, true, registered) == nil
}

// isSessionWorktreeUnshared 仅核验 Worktree 是否被父会话、其他未删除会话或活跃项目挂载共享，
// 供归档预检区分 is_shared 与 can_force_remove 以及 DeleteSession 独占性校验复用。
func (p *DaemonCorePool) isSessionWorktreeUnshared(ctx context.Context, sessionID string, rec *contracts.SessionRecord) bool {
	if rec == nil || strings.TrimSpace(rec.WorktreePath) == "" {
		return false
	}
	wtPath := strings.TrimSpace(rec.WorktreePath)
	isSubSession := rec.ParentSessionID != "" || rec.SubSessionDepth > 0
	if isSubSession {
		if !isOwnedSubSessionWorktreeBranch(rec.WorktreeBranch) {
			return false
		}
		if p.isWorktreeOwnedOrUsedByParent(ctx, rec.ParentSessionID, wtPath) {
			return false
		}
	}

	otherOnSameProject := false
	if p.store != nil {
		if allSessions, _, err := p.store.ListSessionsFiltered(ctx, contracts.ListSessionsFilter{
			IncludeSubsessions: true,
			ArchiveFilter:      corev1.SessionArchiveFilter_SESSION_ARCHIVE_FILTER_INCLUDE,
		}); err != nil {
			return false
		} else {
			for _, other := range allSessions {
				if other == nil || other.SessionID == sessionID {
					continue
				}
				if rec.ProjectID != "" && other.ProjectID == rec.ProjectID {
					otherOnSameProject = true
				}
				if (other.WorktreePath != "" && sameCleanPath(other.WorktreePath, wtPath)) ||
					(other.WorkspaceRoot != "" && sameCleanPath(other.WorkspaceRoot, wtPath)) ||
					(other.EffectiveCWD != "" && sameCleanPath(other.EffectiveCWD, wtPath)) {
					return false
				}
			}
		}
		if activeMounts, err := p.store.ListActiveProjectMounts(ctx); err != nil {
			return false
		} else {
			for _, m := range activeMounts {
				if m == nil || m.Status == contracts.MountStatusDetached {
					continue
				}
				// 跳过本会话独占项目的挂载（仅当无其他会话共享该项目时）。
				if rec.ProjectID != "" && m.ProjectID == rec.ProjectID && !otherOnSameProject {
					continue
				}
				if (m.ActiveTargetPath != "" && sameCleanPath(m.ActiveTargetPath, wtPath)) ||
					(m.OriginRootPath != "" && sameCleanPath(m.OriginRootPath, wtPath)) {
					return false
				}
			}
		}
	}

	p.mu.RLock()
	for sid, a := range p.actors {
		if a == nil || sid == sessionID {
			continue
		}
		if (a.WorkspaceRoot() != "" && sameCleanPath(a.WorkspaceRoot(), wtPath)) ||
			(a.currentProjectionDir() != "" && sameCleanPath(a.currentProjectionDir(), wtPath)) {
			p.mu.RUnlock()
			return false
		}
	}
	p.mu.RUnlock()

	return true
}

// exclusiveTopLevelTempCloneMounts 返回顶层独占会话所属虚拟项目中当前处于活跃态的 temp_clone 挂载列表；
// 若会话为子会话、无虚拟项目或项目被其他会话共享，则返回 nil。
func (p *DaemonCorePool) exclusiveTopLevelTempCloneMounts(
	ctx context.Context,
	sessionID string,
	rec *contracts.SessionRecord,
) (string, []*contracts.ProjectMountRecord) {
	if p == nil || rec == nil || rec.ParentSessionID != "" || rec.SubSessionDepth > 0 {
		return "", nil
	}
	projectID := strings.TrimSpace(rec.ProjectID)
	if projectID == "" {
		return "", nil
	}
	pm := p.projectManager()
	if pm == nil {
		return "", nil
	}
	if p.store != nil {
		peers, _, err := p.store.ListSessionsByProject(ctx, projectID, 0, 0)
		if err != nil {
			return "", nil
		}
		for _, peer := range peers {
			if peer != nil && peer.SessionID != sessionID && peer.ParentSessionID != sessionID {
				return "", nil
			}
		}
	}
	if p.hasOtherActiveSessionOnProject(projectID, sessionID) {
		return "", nil
	}
	details, err := pm.GetProject(ctx, projectID)
	if err != nil || details == nil {
		return "", nil
	}
	var out []*contracts.ProjectMountRecord
	for _, m := range details.Mounts {
		if m != nil && m.Status != contracts.MountStatusDetached && m.IsTempClone() {
			cp := *m
			out = append(out, &cp)
		}
	}
	return projectID, out
}

func (p *DaemonCorePool) cleanupOwnedSubSessionProjectIfOrphan(ctx context.Context, sessionID, parentID, projectID string) {
	pm := p.projectManager()
	if pm == nil || strings.TrimSpace(projectID) == "" {
		return
	}
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()

	// 绝对防护：绝不误删父会话绑定的虚拟项目。
	if parentID != "" {
		if parentRec, err := p.getSessionRecord(cleanupCtx, parentID); err == nil && parentRec != nil && parentRec.ProjectID == projectID {
			return
		}
	}
	if p.hasOtherActiveSessionOnProject(projectID, sessionID) {
		return
	}
	if p.store != nil {
		if recs, _, err := p.store.ListSessionsByProject(cleanupCtx, projectID, 0, 0); err == nil {
			for _, r := range recs {
				if r != nil && r.SessionID != sessionID {
					return
				}
			}
		}
	}
	_, _ = pm.DeleteProject(cleanupCtx, projectID, false)
}

func (p *DaemonCorePool) listAggregatedPendingApprovalsForSession(ctx context.Context, sessionID string) []*corev1.PendingApproval {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return nil
	}
	var (
		sessionRec    *contracts.SessionRecord
		projectionDir string
	)
	if rec, err := p.getSessionRecord(ctx, sessionID); err == nil && rec != nil {
		sessionRec = rec
		projectionDir = rec.EffectiveCWD
	}
	pm := p.projectManager()
	if pm != nil && sessionRec != nil && sessionRec.ProjectID != "" {
		if d, derr := pm.GetProject(ctx, sessionRec.ProjectID); derr == nil && d != nil && d.Project != nil && d.Project.ProjectionDir != "" {
			projectionDir = d.Project.ProjectionDir
		}
	}

	var ownList []*contracts.ApprovalRecord
	if p.approvals != nil {
		if list, err := p.approvals.PendingForSession(ctx, sessionID); err == nil {
			ownList = list
		}
	}

	approvals := make([]*corev1.PendingApproval, 0, len(ownList))
	seen := make(map[string]struct{}, len(ownList))
	for _, a := range ownList {
		pa := a.ToPendingProto()
		if pa == nil {
			continue
		}
		if pm != nil && sessionRec != nil && sessionRec.ProjectID != "" {
			pa.InputJson = translateJSONVirtualPaths(ctx, pm, sessionRec.ProjectID, projectionDir, pa.InputJson, pa.CreatedUnixMs)
			pa.Reason = translateFreeTextVirtualPaths(ctx, pm, sessionRec.ProjectID, projectionDir, pa.Reason, pa.CreatedUnixMs)
		}
		nativetool.HydratePendingApprovalMeta(pa)
		seen[pa.GetApprovalId()] = struct{}{}
		approvals = append(approvals, pa)
	}

	if sessionRec == nil || (sessionRec.SubSessionDepth == 0 && sessionRec.ParentSessionID == "") {
		approvals = p.appendDirectChildPendingApprovals(ctx, sessionID, approvals, seen)
	}
	return approvals
}

func (p *DaemonCorePool) appendDirectChildPendingApprovals(
	ctx context.Context,
	parentSessionID string,
	approvals []*corev1.PendingApproval,
	seenApprovalIDs map[string]struct{},
) []*corev1.PendingApproval {
	children := p.listAttentionManagedSessions(ctx, parentSessionID)
	if len(children) == 0 {
		return approvals
	}
	pm := p.projectManager()
	for _, child := range children {
		if child == nil || child.SessionID == "" {
			continue
		}
		var childApprovals []*contracts.ApprovalRecord
		if p.approvals != nil {
			if list, err := p.approvals.PendingForSession(ctx, child.SessionID); err == nil {
				childApprovals = list
			}
		} else if p.store != nil {
			if list, err := p.store.ListPendingApprovals(ctx, child.SessionID); err == nil {
				childApprovals = list
			}
		}
		if len(childApprovals) == 0 {
			continue
		}
		childProjDir := ""
		if pm != nil && child.ProjectID != "" {
			if cd, cdErr := pm.GetProject(ctx, child.ProjectID); cdErr == nil && cd != nil && cd.Project != nil {
				childProjDir = cd.Project.ProjectionDir
			}
			if childProjDir == "" {
				childProjDir = child.EffectiveCWD
			}
		}
		for _, ca := range childApprovals {
			pa := ca.ToPendingProto()
			if pa == nil {
				continue
			}
			if _, dup := seenApprovalIDs[pa.GetApprovalId()]; dup {
				continue
			}
			if pa.OriginSessionId == "" {
				pa.OriginSessionId = child.SessionID
			}
			if pa.OriginHarnessKind == corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
				pa.OriginHarnessKind = child.HarnessKind
			}
			if strings.TrimSpace(pa.OriginModelId) == "" {
				pa.OriginModelId = child.ModelID
			}
			if strings.TrimSpace(pa.OriginTitle) == "" {
				pa.OriginTitle = child.Title
			}
			if strings.TrimSpace(pa.DecisionContext) == "" && strings.TrimSpace(child.SpawnPurpose) != "" {
				pa.DecisionContext = truncateRunes(collapseInlineWhitespace(child.SpawnPurpose), maxApprovalDecisionContextRunes)
			}
			if pm != nil && child.ProjectID != "" {
				pa.InputJson = translateJSONVirtualPaths(ctx, pm, child.ProjectID, childProjDir, pa.InputJson, pa.CreatedUnixMs)
				pa.Reason = translateFreeTextVirtualPaths(ctx, pm, child.ProjectID, childProjDir, pa.Reason, pa.CreatedUnixMs)
				if pa.DecisionContext != "" {
					pa.DecisionContext = translateFreeTextVirtualPaths(ctx, pm, child.ProjectID, childProjDir, pa.DecisionContext, pa.CreatedUnixMs)
				}
			}
			nativetool.HydratePendingApprovalMeta(pa)
			seenApprovalIDs[pa.GetApprovalId()] = struct{}{}
			approvals = append(approvals, pa)
		}
	}
	sort.Slice(approvals, func(i, j int) bool {
		return approvals[i].GetCreatedUnixMs() < approvals[j].GetCreatedUnixMs()
	})
	return approvals
}

func (p *DaemonCorePool) pushLiveFrameToParent(parentSessionID string, frame *corev1.SessionServerFrame) {
	parentSessionID = strings.TrimSpace(parentSessionID)
	if parentSessionID == "" || frame == nil {
		return
	}
	go func() {
		p.mu.RLock()
		parentActor := p.actors[parentSessionID]
		p.mu.RUnlock()
		if parentActor == nil {
			return
		}
		pushCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = parentActor.PushLiveFrame(pushCtx, frame)
	}()
}

// cancelSessionMemoryApprovalWaiters 仅唤醒并清理指定会话在池内注册的各类内存工具审批等待器，
// 绝不回调任何 Actor channel，可安全在 SessionActor 主循环回调中直接调用。
func (p *DaemonCorePool) cancelSessionMemoryApprovalWaiters(sessionID, _ string) {
	p.externalApprovals.CancelSession(sessionID, status.Error(codes.Canceled, "session deleted"))
	if p.approvals != nil {
		p.approvals.ClearSession(sessionID)
	}
}

// cancelAllSessionPendingApprovals 统一终结指定会话在内存等待器与 SQLite/ApprovalBroker 中的全部挂起审批，
// 并同步向子会话、直属父会话活流与全局 NoticeBus 广播 ApprovalResolved 清卡通知。
func (p *DaemonCorePool) cancelAllSessionPendingApprovals(ctx context.Context, sessionID, reason string) {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return
	}
	if strings.TrimSpace(reason) == "" {
		reason = "session cancelled"
	}

	// 1. 先唤醒并移除内存等待器，防止工具协程继续阻塞。
	p.externalApprovals.CancelSession(sessionID, status.Error(codes.Canceled, "session deleted"))

	if p.approvals == nil {
		return
	}

	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()

	pendingList, err := p.approvals.PendingForSession(cleanupCtx, sessionID)
	if err != nil || len(pendingList) == 0 {
		p.approvals.ClearSession(sessionID)
		return
	}

	const canceledBy = "daemon_cancelled"
	decision := contracts.ApprovalDecision{
		Kind:   corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_DENY,
		Reason: reason,
	}
	parentID, _, _ := p.resolveSessionLineage(cleanupCtx, sessionID)

	p.mu.RLock()
	actor := p.actors[sessionID]
	p.mu.RUnlock()

	nowMs := time.Now().UnixMilli()
	for _, item := range pendingList {
		if item == nil || item.ApprovalID == "" {
			continue
		}
		resolvedRec, alreadyResolved, rErr := p.approvals.Resolve(cleanupCtx, sessionID, item.ApprovalID, decision, canceledBy)
		if rErr != nil || alreadyResolved {
			continue
		}
		if actor != nil {
			if actor.NotifyExternalApprovalResolved(cleanupCtx, resolvedRec, item.ApprovalID, decision, canceledBy) == nil {
				continue
			}
		}
		// Actor 已不存在或已关闭时，直接同步广播父会话活流与全局 NoticeBus 清卡。
		toolCallID := item.ToolCallID
		toolName := item.ToolName
		turnID := item.TurnID
		if resolvedRec != nil {
			if resolvedRec.ToolCallID != "" {
				toolCallID = resolvedRec.ToolCallID
			}
			if resolvedRec.ToolName != "" {
				toolName = resolvedRec.ToolName
			}
			if resolvedRec.TurnID != "" {
				turnID = resolvedRec.TurnID
			}
		}
		if parentID != "" {
			p.pushLiveFrameToParent(parentID, &corev1.SessionServerFrame{
				SessionId:       parentID,
				Seq:             0,
				TimestampUnixMs: nowMs,
				TurnId:          turnID,
				Event: &corev1.SessionServerFrame_ApprovalResolved{
					ApprovalResolved: &corev1.ApprovalResolvedEvent{
						ApprovalId:         item.ApprovalID,
						ToolCallId:         toolCallID,
						Decision:           decision.Kind,
						Reason:             decision.Reason,
						ResolvedByClientId: canceledBy,
						ToolName:           toolName,
					},
				},
			})
		}
		if p.noticeBus != nil {
			p.noticeBus.PublishApprovalResolved(&corev1.ApprovalResolvedNotice{
				SessionId:          sessionID,
				ApprovalId:         item.ApprovalID,
				Decision:           decision.Kind,
				ResolvedByClientId: canceledBy,
			})
		}
	}
	p.approvals.ClearSession(sessionID)
}

// ==============================
// 私有模型标识归一化辅助
// ==============================

// RefreshBambooSessionsConfigOptions 在模型服务商、凭据或默认设置变更后，
// 刷新所有活跃 Bamboo 会话的动态配置项并向订阅流推送最新模型目录。
func (p *DaemonCorePool) RefreshBambooSessionsConfigOptions(ctx context.Context) {
	if p == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	p.mu.RLock()
	targets := make([]*SessionActor, 0, len(p.actors))
	for _, actor := range p.actors {
		if actor != nil && actor.ProviderID() == "bamboo" {
			targets = append(targets, actor)
		}
	}
	p.mu.RUnlock()

	for _, actor := range targets {
		_ = actor.RefreshConfigOptions(ctx)
	}
}

func (p *DaemonCorePool) refreshBambooSummaryConfigOptions(
	ctx context.Context,
	rec *contracts.SessionRecord,
	summary *corev1.SessionSummary,
) {
	if p == nil || rec == nil || summary == nil {
		return
	}
	p.mu.RLock()
	actor := p.actors[rec.SessionID]
	p.mu.RUnlock()
	if actor != nil {
		if h := actor.currentHarness(); h != nil {
			if cfgSess, ok := h.(contracts.ConfigOptionsSession); ok && cfgSess != nil {
				if fresh := cfgSess.ConfigOptions(); len(fresh) > 0 {
					summary.ConfigOptions = contracts.CloneSessionConfigOptions(fresh)
					return
				}
			}
		}
	}
	warmup, ok := p.harnesses.(contracts.HarnessWarmupProvider)
	if !ok || warmup == nil {
		return
	}
	// BUG 0108: 摘要/快照查询严禁强刷外部探测（forceRefresh=false），复用缓存配置目录。
	res, err := warmup.WarmupHarness(ctx, corev1.HarnessKind_HARNESS_KIND_BAMBOO, nil, false)
	if err != nil || res == nil || len(res.ConfigOptions) == 0 {
		return
	}
	fresh := contracts.CloneSessionConfigOptions(res.ConfigOptions)
	prevByID := make(map[string]*corev1.SessionConfigOption, len(rec.ConfigOptions))
	for _, opt := range rec.ConfigOptions {
		if opt != nil && opt.GetId() != "" {
			prevByID[opt.GetId()] = opt
		}
	}
	boundModelVal := ""
	if strings.TrimSpace(rec.ModelProvider) != "" && strings.TrimSpace(rec.ModelID) != "" {
		boundModelVal = strings.TrimSpace(rec.ModelProvider) + "::" + strings.TrimSpace(rec.ModelID)
	}
	for _, opt := range fresh {
		if opt == nil {
			continue
		}
		if strings.EqualFold(opt.GetCategory(), "model") || strings.EqualFold(opt.GetId(), "model") {
			opt.CurrentValue = boundModelVal
			continue
		}
		if prev, exists := prevByID[opt.GetId()]; exists && prev != nil {
			if opt.GetKind() == "boolean" {
				opt.CurrentBool = prev.GetCurrentBool()
			} else if strings.TrimSpace(prev.GetCurrentValue()) != "" {
				opt.CurrentValue = prev.GetCurrentValue()
			}
		}
	}
	summary.ConfigOptions = fresh
}

// normalizeSessionModelPair 剥离模型 ID 中的重复 provider/ 前缀；
// 支持 JSON 二元组 `["provider","model"]`、`provider::modelId` 复合值拆解，并针对 Pi 支持 `provider/modelId` 拆解。
func normalizeSessionModelPair(harnessKind corev1.HarnessKind, modelProvider, modelID string) (string, string) {
	p := strings.TrimSpace(modelProvider)
	m := strings.TrimSpace(modelID)
	if m == "" {
		return p, ""
	}
	if left, right, ok := contracts.SplitCompositeModelOptionValue(m); ok && (p == "" || harnessKind != corev1.HarnessKind_HARNESS_KIND_BAMBOO) {
		p = left
		m = right
	}
	if harnessKind == corev1.HarnessKind_HARNESS_KIND_BAMBOO {
		return p, m
	}
	if p == "" && harnessKind == corev1.HarnessKind_HARNESS_KIND_PI {
		if left, right, ok := strings.Cut(m, "/"); ok {
			l := strings.TrimSpace(left)
			r := strings.TrimSpace(right)
			if l != "" && r != "" {
				p = l
				m = r
			}
		}
	}
	return p, modelid.StripProviderPrefix(p, m)
}

func (p *DaemonCorePool) resolveSessionHarnessPermissionOptions(
	parentID string,
	parentRec *contracts.SessionRecord,
	childKind corev1.HarnessKind,
	childProviderID string,
	reqOpts map[string]string,
) (map[string]string, string) {
	effectiveOpts := maps.Clone(reqOpts)
	if explicitMode, hasExplicit := contracts.ExtractPermissionModeFromHarnessOptions(reqOpts); hasExplicit {
		return effectiveOpts, explicitMode
	}
	if parentRec == nil {
		return effectiveOpts, ""
	}
	inheritedMode := resolveInheritedSubSessionPermissionMode(
		parentRec,
		p.loadSessionLaunchOpts(parentID),
		childKind,
		childProviderID,
	)
	if inheritedMode == "" {
		return effectiveOpts, ""
	}
	modeOpts := contracts.HarnessOptionsForPermissionMode(inheritedMode)
	if len(modeOpts) > 0 {
		if effectiveOpts == nil {
			effectiveOpts = make(map[string]string, len(modeOpts))
		}
		for k, v := range modeOpts {
			effectiveOpts[k] = v
		}
	}
	return effectiveOpts, inheritedMode
}

func resolveInheritedSubSessionPermissionMode(
	parentRec *contracts.SessionRecord,
	parentLaunchOpts map[string]string,
	childKind corev1.HarnessKind,
	childProviderID string,
) string {
	if parentRec == nil {
		return ""
	}
	parentMode := strings.TrimSpace(contracts.ExtractPermissionModeFromConfigOptions(parentRec.ConfigOptions))
	if parentMode == "" {
		parentMode, _ = contracts.ExtractPermissionModeFromHarnessOptions(parentLaunchOpts)
		parentMode = strings.TrimSpace(parentMode)
	}
	if parentMode == "" {
		return ""
	}
	// 父会话处于 YOLO 模式时，无论同引擎还是跨 Provider 异构派生均统一继承标准 "yolo"，
	// 确保各驱动与原生 SubAgent 都能正确启用全自动免审批策略。
	if contracts.IsYOLOPermissionMode(parentMode) {
		return contracts.DefaultYOLOModeValue
	}
	// 非 YOLO 模式仅在同 HarnessKind + ProviderID 时继承，避免不同引擎的权限方言互相错配。
	parentProviderID := contracts.ResolveEffectiveProviderID(parentRec.ProviderID, parentRec.HarnessKind)
	effectiveChildProviderID := contracts.ResolveEffectiveProviderID(childProviderID, childKind)
	if childKind == parentRec.HarnessKind && strings.EqualFold(effectiveChildProviderID, parentProviderID) {
		return parentMode
	}
	return ""
}
