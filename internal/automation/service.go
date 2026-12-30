package automation

import (
	"context"
	"fmt"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/google/uuid"
)

// ==============================
// 导出自动化业务服务（实现 contracts.AutomationService）
// ==============================

// GitBaselineResolver 解析本地已登记仓库指定分支当前 HEAD commit OID（供 Wave 4B 注入或留空降级）。
type GitBaselineResolver func(ctx context.Context, repoID, branch string) (string, error)

// ServiceOptions 构造 [Service] 所需的依赖集合。
type ServiceOptions struct {
	Repo                contracts.AutomationRepository
	ConfigReader        ConfigReader
	SecretStore         *SecretStore
	SessionHost         SessionHost
	ProjectAuthorizer   ProjectAuthorizer
	GitBaselineResolver GitBaselineResolver
	Publish             NoticePublisher
	Wakeup              *Wakeup
	NowFn               func() time.Time
	LateGrace           time.Duration
}

// Service 是 VerdorDaemon 自动化子系统的权威业务核心，同时服务于 gRPC 管理接口、
// verdor-mcp-bridge 聊天工具、单一周期核对调度 Worker、Git 监听与通用 Webhook 接收器。
type Service struct {
	repo        contracts.AutomationRepository
	configFn    ConfigReader
	secrets     *SecretStore
	host        SessionHost
	authorizer  ProjectAuthorizer
	gitResolver GitBaselineResolver
	publish     NoticePublisher
	wakeup      *Wakeup
	source      *DurableSource
	executor    *Executor
	nowFn       func() time.Time
}

var (
	_ contracts.AutomationService             = (*Service)(nil)
	_ contracts.AutomationSessionTurnObserver = (*Service)(nil)
	_ contracts.SubsystemGoroutineCounter     = (*Service)(nil)
)

// NewService 组装自动化业务服务、持久化认领源与运行执行器。
func NewService(opts ServiceOptions) (*Service, error) {
	if opts.Repo == nil {
		return nil, fmt.Errorf("%w: automation repository is required", contracts.ErrInvalidArgument)
	}
	wakeup := opts.Wakeup
	if wakeup == nil {
		wakeup = NewWakeup()
	}
	nowFn := opts.NowFn
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}
	secrets := opts.SecretStore
	if secrets == nil {
		secrets = NewSecretStore("")
	}
	lateGrace := opts.LateGrace
	if lateGrace <= 0 {
		lateGrace = contracts.DefaultAutomationLateGraceWindow
	}

	exec, err := NewExecutor(ExecutorOptions{
		Repo:       opts.Repo,
		Host:       opts.SessionHost,
		Authorizer: opts.ProjectAuthorizer,
		Publish:    opts.Publish,
		Wakeup:     wakeup,
		LateGrace:  lateGrace,
		NowFn:      nowFn,
	})
	if err != nil {
		return nil, err
	}

	svc := &Service{
		repo:        opts.Repo,
		configFn:    opts.ConfigReader,
		secrets:     secrets,
		host:        opts.SessionHost,
		authorizer:  opts.ProjectAuthorizer,
		gitResolver: opts.GitBaselineResolver,
		publish:     opts.Publish,
		wakeup:      wakeup,
		executor:    exec,
		nowFn:       nowFn,
	}

	src, err := NewDurableSource(
		opts.Repo,
		WithWakeup(wakeup),
		WithConfigReader(opts.ConfigReader),
		WithLateGrace(lateGrace),
		WithReconciler(exec),
		WithRunsObserver(func(runs []contracts.AutomationRun) {
			if svc.publish == nil {
				return
			}
			for _, r := range runs {
				title := ""
				if sched, err := opts.Repo.GetAutomationSchedule(context.Background(), r.ScheduleID, true); err == nil && sched != nil {
					title = strings.TrimSpace(sched.Title)
				}
				svc.publish(&corev1.AutomationChangedNotice{
					ScheduleId:    r.ScheduleID,
					RunId:         r.RunID,
					Action:        "run_changed",
					Revision:      r.ScheduleRevision,
					State:         r.State,
					ScheduleTitle: title,
					SessionId:     strings.TrimSpace(r.SessionID),
				})
			}
		}),
	)
	if err != nil {
		return nil, err
	}
	svc.source = src
	return svc, nil
}

// EstimatedGoroutineCount 实现 [contracts.SubsystemGoroutineCounter]，
// 估算自动化子系统的常驻周期调度 Worker 协程（1）加上当前在途执行协程数（design/0101）。
func (s *Service) EstimatedGoroutineCount() uint32 {
	if s == nil {
		return 0
	}
	count := uint32(1)
	if s.executor != nil {
		count += s.executor.InFlightCount()
	}
	return count
}

// Wakeup 返回供调度 Worker 与外部事件源共用的非阻塞合并唤醒器。
func (s *Service) Wakeup() *Wakeup { return s.wakeup }

// Source 返回持久化公平认领源。
func (s *Service) Source() *DurableSource { return s.source }

// Executor 返回自动化运行执行器。
func (s *Service) Executor() *Executor { return s.executor }

// Repository 返回底层自动化仓储。
func (s *Service) Repository() contracts.AutomationRepository { return s.repo }

// Secrets 返回独立 0600 Webhook 密钥存储器。
func (s *Service) Secrets() *SecretStore { return s.secrets }

// SessionProjector 返回基于当前自动化仓储的会话关联只读任务投影器（design/0081）。
func (s *Service) SessionProjector() *SessionProjector {
	if s == nil {
		return nil
	}
	return NewSessionProjector(s.repo)
}

// SetGitBaselineResolver 动态挂载 Git 分支基线解析器（供 Wave 4B 装配期注入）。
func (s *Service) SetGitBaselineResolver(fn GitBaselineResolver) {
	if s != nil {
		s.gitResolver = fn
	}
}

// OnAutomationSettingsChanged 实现配置变更热通知回调，配置变更后立刻触发一次核对唤醒。
func (s *Service) OnAutomationSettingsChanged(_ context.Context) {
	if s != nil && s.wakeup != nil {
		s.wakeup.Trigger()
	}
}

// OnSessionTurnSettled 透传 SessionActor 回合结算事件至执行器。
func (s *Service) OnSessionTurnSettled(ctx context.Context, sessionID, turnID string, status corev1.TurnStatus, errMsg string) {
	if s != nil && s.executor != nil {
		s.executor.OnSessionTurnSettled(ctx, sessionID, turnID, status, errMsg)
	}
}

// ListAutomations 返回当前节点的自动化计划列表、最新运行摘要与节点级总控状态。
func (s *Service) ListAutomations(ctx context.Context, req *corev1.ListAutomationsRequest) (*corev1.ListAutomationsResponse, error) {
	filter := contracts.AutomationScheduleFilter{}
	if req != nil {
		filter.ProjectID = strings.TrimSpace(req.GetProjectId())
		filter.TriggerKind = triggerKindFromProto(req.GetTriggerKind())
	}
	schedules, err := s.repo.ListAutomationSchedules(ctx, filter)
	if err != nil {
		return nil, err
	}
	activeCount, err := s.repo.CountActiveAutomationRuns(ctx)
	if err != nil {
		return nil, err
	}

	var cfg *contracts.AutomationConfig
	if s.configFn != nil {
		cfg = s.configFn()
	}
	enabled, webhookEnabled, webhookAddr, maxConcurrent := contracts.ResolveAutomationConfig(cfg)

	now := s.nowFn().UTC()
	out := make([]*corev1.AutomationSchedule, 0, len(schedules))
	for _, sc := range schedules {
		latest, _ := s.repo.GetLatestAutomationRunBySchedule(ctx, sc.ScheduleID)
		out = append(out, scheduleToProto(sc, latest, now))
	}

	return &corev1.ListAutomationsResponse{
		Schedules:         out,
		AutomationEnabled: enabled,
		WebhookEnabled:    webhookEnabled,
		WebhookListenAddr: webhookAddr,
		ActiveRunCount:    uint32(activeCount),
		MaxConcurrentRuns: uint32(maxConcurrent),
	}, nil
}

// GetAutomation 返回指定自动化计划详情、未来预览时刻及最近一次运行摘要。
func (s *Service) GetAutomation(ctx context.Context, req *corev1.GetAutomationRequest) (*corev1.GetAutomationResponse, error) {
	if req == nil || strings.TrimSpace(req.GetScheduleId()) == "" {
		return nil, fmt.Errorf("%w: schedule_id is required", contracts.ErrInvalidArgument)
	}
	sc, err := s.repo.GetAutomationSchedule(ctx, strings.TrimSpace(req.GetScheduleId()), false)
	if err != nil {
		return nil, err
	}
	latest, _ := s.repo.GetLatestAutomationRunBySchedule(ctx, sc.ScheduleID)
	return &corev1.GetAutomationResponse{
		Schedule: scheduleToProto(*sc, latest, s.nowFn().UTC()),
	}, nil
}

// CreateAutomation 校验输入并持久化创建一条新的自动化计划；Webhook 计划首次生成密钥并仅本次返回明文。
func (s *Service) CreateAutomation(ctx context.Context, req *corev1.CreateAutomationRequest) (*corev1.CreateAutomationResponse, error) {
	if req == nil || req.GetInput() == nil {
		return nil, fmt.Errorf("%w: input is required", contracts.ErrInvalidArgument)
	}
	now := s.nowFn().UTC()
	schedID := "auto_" + uuid.NewString()
	sched, err := s.buildScheduleFromInput(ctx, schedID, req.GetInput(), nil, now)
	if err != nil {
		return nil, err
	}
	if creatorSID := contracts.AutomationCreatorSessionIDFromContext(ctx); creatorSID != "" {
		sched.CreatedBySessionID = creatorSID
	}

	var oneTimeSecret string
	if sched.TriggerKind == contracts.AutomationTriggerWebhook {
		plain, hashHex, hint, keyRef, secErr := s.secrets.GenerateAndSave(sched.ScheduleID)
		if secErr != nil {
			return nil, secErr
		}
		oneTimeSecret = plain
		sched.TriggerConfig.Webhook = &contracts.AutomationWebhookTrigger{
			SecretConfigured:    true,
			SecretHint:          hint,
			SecretHash:          hashHex,
			SecretKeyRef:        keyRef,
			SecretRotatedUnixMs: now.UnixMilli(),
		}
	}

	created, err := s.repo.CreateAutomationSchedule(ctx, sched)
	if err != nil {
		if oneTimeSecret != "" {
			_ = s.secrets.Delete(sched.ScheduleID)
		}
		return nil, err
	}

	s.publishScheduleChanged(created.ScheduleID, "created", created.Revision, "")
	if created.Enabled {
		s.wakeup.Trigger()
	}
	return &corev1.CreateAutomationResponse{
		Schedule:      scheduleToProto(*created, nil, now),
		WebhookSecret: oneTimeSecret,
	}, nil
}

// UpdateAutomation 基于 expected_revision 乐观并发更新计划配置、启停状态或触发规则。
func (s *Service) UpdateAutomation(ctx context.Context, req *corev1.UpdateAutomationRequest) (*corev1.UpdateAutomationResponse, error) {
	if req == nil || strings.TrimSpace(req.GetScheduleId()) == "" || req.GetInput() == nil {
		return nil, fmt.Errorf("%w: schedule_id and input are required", contracts.ErrInvalidArgument)
	}
	if req.GetExpectedRevision() == 0 {
		return nil, fmt.Errorf("%w: expected_revision is required", contracts.ErrInvalidArgument)
	}
	schedID := strings.TrimSpace(req.GetScheduleId())
	existing, err := s.repo.GetAutomationSchedule(ctx, schedID, false)
	if err != nil {
		return nil, err
	}

	now := s.nowFn().UTC()
	nextSched, err := s.buildScheduleFromInput(ctx, schedID, req.GetInput(), existing, now)
	if err != nil {
		return nil, err
	}
	// 保留既有 Webhook 密钥元数据（如需轮换走专用 RotateAutomationWebhookSecret RPC）。
	if nextSched.TriggerKind == contracts.AutomationTriggerWebhook {
		if existing.TriggerConfig.Webhook != nil && existing.TriggerConfig.Webhook.SecretConfigured {
			cp := *existing.TriggerConfig.Webhook
			nextSched.TriggerConfig.Webhook = &cp
		} else {
			_, hashHex, hint, keyRef, secErr := s.secrets.GenerateAndSave(schedID)
			if secErr != nil {
				return nil, secErr
			}
			nextSched.TriggerConfig.Webhook = &contracts.AutomationWebhookTrigger{
				SecretConfigured:    true,
				SecretHint:          hint,
				SecretHash:          hashHex,
				SecretKeyRef:        keyRef,
				SecretRotatedUnixMs: now.UnixMilli(),
			}
		}
	}

	updated, err := s.repo.UpdateAutomationSchedule(ctx, nextSched, req.GetExpectedRevision())
	if err != nil {
		return nil, err
	}

	s.publishScheduleChanged(updated.ScheduleID, "updated", updated.Revision, "")
	if updated.Enabled {
		s.wakeup.Trigger()
	}
	latest, _ := s.repo.GetLatestAutomationRunBySchedule(ctx, updated.ScheduleID)
	return &corev1.UpdateAutomationResponse{
		Schedule: scheduleToProto(*updated, latest, now),
	}, nil
}

// DeleteAutomation 基于 expected_revision 逻辑删除计划并清理关联 Webhook 密钥，保留脱敏运行历史证据。
func (s *Service) DeleteAutomation(ctx context.Context, req *corev1.DeleteAutomationRequest) (*corev1.DeleteAutomationResponse, error) {
	if req == nil || strings.TrimSpace(req.GetScheduleId()) == "" {
		return nil, fmt.Errorf("%w: schedule_id is required", contracts.ErrInvalidArgument)
	}
	if req.GetExpectedRevision() == 0 {
		return nil, fmt.Errorf("%w: expected_revision is required", contracts.ErrInvalidArgument)
	}
	schedID := strings.TrimSpace(req.GetScheduleId())
	nowMs := s.nowFn().UTC().UnixMilli()
	if err := s.repo.DeleteAutomationSchedule(ctx, schedID, req.GetExpectedRevision(), nowMs); err != nil {
		return nil, err
	}
	_ = s.secrets.Delete(schedID)
	s.publishScheduleChanged(schedID, "deleted", req.GetExpectedRevision()+1, "")
	return &corev1.DeleteAutomationResponse{
		Deleted:    true,
		ScheduleId: schedID,
	}, nil
}

// PreviewAutomationSchedule 使用与实际调度完全相同的引擎预览未来多次触发时间与时区偏移。
func (s *Service) PreviewAutomationSchedule(_ context.Context, req *corev1.PreviewAutomationScheduleRequest) (*corev1.PreviewAutomationScheduleResponse, error) {
	if req == nil || req.GetTimeRule() == nil {
		return &corev1.PreviewAutomationScheduleResponse{
			Valid:        false,
			ErrorMessage: "time_rule is required",
		}, nil
	}
	rule := timeRuleFromProto(req.GetTimeRule())
	preview := PreviewSchedule(rule, s.nowFn().UTC(), int(req.GetCount()))
	return &corev1.PreviewAutomationScheduleResponse{
		Valid:           preview.Valid,
		ErrorMessage:    preview.ErrorMessage,
		UpcomingUnixMs:  preview.UpcomingUnixMs,
		TimezoneOffsets: preview.TimezoneOffsets,
	}, nil
}

// RunAutomation 按 request_id 幂等触发单次立即测试运行；
// 允许对已暂停的计划发起手动测试，且绝不自动恢复其定时状态或改写既有 next_unix_ms。
func (s *Service) RunAutomation(ctx context.Context, req *corev1.RunAutomationRequest) (*corev1.RunAutomationResponse, error) {
	if req == nil || strings.TrimSpace(req.GetScheduleId()) == "" {
		return nil, fmt.Errorf("%w: schedule_id is required", contracts.ErrInvalidArgument)
	}
	schedID := strings.TrimSpace(req.GetScheduleId())
	sched, err := s.repo.GetAutomationSchedule(ctx, schedID, false)
	if err != nil {
		return nil, err
	}
	if req.GetExpectedRevision() > 0 && sched.Revision != req.GetExpectedRevision() {
		return nil, fmt.Errorf("%w: schedule revision mismatch (expected %d, current %d)",
			contracts.ErrPreconditionFailed, req.GetExpectedRevision(), sched.Revision)
	}

	reqID := strings.TrimSpace(req.GetRequestId())
	if reqID == "" {
		reqID = "req_" + uuid.NewString()
	}
	triggerKey := "manual:" + schedID + ":" + reqID

	// 先查是否已有相同 trigger_key 的运行记录，实现强幂等回放。
	if existingRun, err := s.repo.FindAutomationRunByTriggerKey(ctx, schedID, contracts.AutomationTriggerManual, triggerKey); err == nil && existingRun != nil {
		return &corev1.RunAutomationResponse{
			Run:          runToProto(*existingRun),
			Deduplicated: true,
		}, nil
	}

	nowMs := s.nowFn().UTC().UnixMilli()
	evt := contracts.AutomationEvent{
		EventID:        "aevt_" + uuid.NewString(),
		ScheduleID:     schedID,
		Revision:       sched.Revision,
		Source:         contracts.AutomationTriggerManual,
		TriggerKey:     triggerKey,
		State:          contracts.AutomationEventStatePending,
		ReceivedUnixMs: nowMs,
		ExpiresUnixMs:  nowMs + int64((10 * time.Minute).Milliseconds()),
	}
	_, inserted, err := s.repo.EnqueueAutomationEvent(ctx, evt)
	if err != nil {
		return nil, err
	}
	if !inserted {
		if existingRun, _ := s.repo.FindAutomationRunByTriggerKey(ctx, schedID, contracts.AutomationTriggerManual, triggerKey); existingRun != nil {
			return &corev1.RunAutomationResponse{
				Run:          runToProto(*existingRun),
				Deduplicated: true,
			}, nil
		}
		return &corev1.RunAutomationResponse{
			Run: &corev1.AutomationRunSummary{
				ScheduleId:       schedID,
				ScheduleRevision: sched.Revision,
				Source:           corev1.AutomationTriggerKind_AUTOMATION_TRIGGER_KIND_MANUAL,
				TriggerKey:       triggerKey,
				TriggeredUnixMs:  nowMs,
				State:            corev1.AutomationRunState_AUTOMATION_RUN_STATE_CLAIMED,
				MaxRetries:       uint32(sched.MaxRetries),
			},
			Deduplicated: true,
		}, nil
	}

	s.wakeup.Trigger()
	return &corev1.RunAutomationResponse{
		Run: &corev1.AutomationRunSummary{
			ScheduleId:       schedID,
			ScheduleRevision: sched.Revision,
			Source:           corev1.AutomationTriggerKind_AUTOMATION_TRIGGER_KIND_MANUAL,
			TriggerKey:       triggerKey,
			TriggeredUnixMs:  nowMs,
			State:            corev1.AutomationRunState_AUTOMATION_RUN_STATE_CLAIMED,
			MaxRetries:       uint32(sched.MaxRetries),
		},
		Deduplicated: false,
	}, nil
}

// ListAutomationRuns 分页查询指定计划或全节点的自动化运行历史记录。
func (s *Service) ListAutomationRuns(ctx context.Context, req *corev1.ListAutomationRunsRequest) (*corev1.ListAutomationRunsResponse, error) {
	filter := contracts.AutomationRunFilter{Limit: 20}
	if req != nil {
		filter.ScheduleID = strings.TrimSpace(req.GetScheduleId())
		if req.GetLimit() > 0 {
			filter.Limit = int(req.GetLimit())
		}
		filter.Cursor = strings.TrimSpace(req.GetCursor())
	}
	runs, nextCursor, err := s.repo.ListAutomationRuns(ctx, filter)
	if err != nil {
		return nil, err
	}
	out := make([]*corev1.AutomationRunSummary, 0, len(runs))
	for _, r := range runs {
		out = append(out, runToProto(r))
	}
	return &corev1.ListAutomationRunsResponse{
		Runs:       out,
		NextCursor: nextCursor,
	}, nil
}

// GetAutomationRun 查询单次自动化运行详情及逐次尝试记录。
func (s *Service) GetAutomationRun(ctx context.Context, req *corev1.GetAutomationRunRequest) (*corev1.GetAutomationRunResponse, error) {
	if req == nil || strings.TrimSpace(req.GetRunId()) == "" {
		return nil, fmt.Errorf("%w: run_id is required", contracts.ErrInvalidArgument)
	}
	run, attempts, err := s.repo.GetAutomationRun(ctx, strings.TrimSpace(req.GetRunId()))
	if err != nil {
		return nil, err
	}
	outAttempts := make([]*corev1.AutomationAttemptRecord, 0, len(attempts))
	for _, a := range attempts {
		outAttempts = append(outAttempts, attemptToProto(a))
	}
	return &corev1.GetAutomationRunResponse{
		Detail: &corev1.AutomationRunDetail{
			Run:      runToProto(*run),
			Attempts: outAttempts,
		},
	}, nil
}

// RotateAutomationWebhookSecret 轮换指定 Webhook 计划的 HMAC-SHA256 密钥，仅本次返回新明文。
func (s *Service) RotateAutomationWebhookSecret(ctx context.Context, req *corev1.RotateAutomationWebhookSecretRequest) (*corev1.RotateAutomationWebhookSecretResponse, error) {
	if req == nil || strings.TrimSpace(req.GetScheduleId()) == "" {
		return nil, fmt.Errorf("%w: schedule_id is required", contracts.ErrInvalidArgument)
	}
	if req.GetExpectedRevision() == 0 {
		return nil, fmt.Errorf("%w: expected_revision is required", contracts.ErrInvalidArgument)
	}
	schedID := strings.TrimSpace(req.GetScheduleId())
	existing, err := s.repo.GetAutomationSchedule(ctx, schedID, false)
	if err != nil {
		return nil, err
	}
	if existing.TriggerKind != contracts.AutomationTriggerWebhook {
		return nil, fmt.Errorf("%w: schedule %q is not webhook-triggered", contracts.ErrPreconditionFailed, schedID)
	}

	now := s.nowFn().UTC()
	plain, hashHex, hint, keyRef, err := s.secrets.GenerateAndSave(schedID)
	if err != nil {
		return nil, err
	}

	updatedInput := *existing
	updatedInput.TriggerConfig.Webhook = &contracts.AutomationWebhookTrigger{
		SecretConfigured:    true,
		SecretHint:          hint,
		SecretHash:          hashHex,
		SecretKeyRef:        keyRef,
		SecretRotatedUnixMs: now.UnixMilli(),
	}
	updatedInput.UpdatedUnixMs = now.UnixMilli()

	updated, err := s.repo.UpdateAutomationSchedule(ctx, updatedInput, req.GetExpectedRevision())
	if err != nil {
		return nil, err
	}

	s.publishScheduleChanged(updated.ScheduleID, "secret_rotated", updated.Revision, "")
	latest, _ := s.repo.GetLatestAutomationRunBySchedule(ctx, updated.ScheduleID)
	return &corev1.RotateAutomationWebhookSecretResponse{
		Schedule:      scheduleToProto(*updated, latest, now),
		WebhookSecret: plain,
	}, nil
}

// ==============================
// 私有输入校验与 Proto 编解码转换
// ==============================

func (s *Service) buildScheduleFromInput(
	ctx context.Context,
	schedID string,
	in *corev1.AutomationScheduleInput,
	existing *contracts.AutomationSchedule,
	now time.Time,
) (contracts.AutomationSchedule, error) {
	title := strings.TrimSpace(in.GetTitle())
	if title == "" {
		return contracts.AutomationSchedule{}, fmt.Errorf("%w: title is required", contracts.ErrInvalidArgument)
	}
	if len([]rune(title)) > 120 {
		return contracts.AutomationSchedule{}, fmt.Errorf("%w: title exceeds 120 characters", contracts.ErrInvalidArgument)
	}
	instr := strings.TrimSpace(in.GetInstructionText())
	if instr == "" {
		return contracts.AutomationSchedule{}, fmt.Errorf("%w: instruction_text is required", contracts.ErrInvalidArgument)
	}

	triggerKind := triggerKindFromProto(in.GetTriggerKind())
	if triggerKind == "" {
		return contracts.AutomationSchedule{}, fmt.Errorf("%w: trigger_kind is required", contracts.ErrInvalidArgument)
	}

	sessionMode := sessionModeFromProto(in.GetSessionMode())
	if sessionMode == "" {
		sessionMode = contracts.AutomationSessionModeNew
	}
	targetSessionID := strings.TrimSpace(in.GetTargetSessionId())
	if sessionMode == contracts.AutomationSessionModeExisting {
		if targetSessionID == "" {
			return contracts.AutomationSchedule{}, fmt.Errorf("%w: target_session_id is required for existing_session mode", contracts.ErrInvalidArgument)
		}
		if s.host != nil {
			probe, probeErr := s.host.ProbeSession(ctx, targetSessionID)
			if probeErr != nil {
				return contracts.AutomationSchedule{}, probeErr
			}
			if probe == nil || !probe.Exists || probe.Archived || probe.IsSubSession {
				return contracts.AutomationSchedule{}, fmt.Errorf("%w: target session %q is unavailable", contracts.ErrPreconditionFailed, targetSessionID)
			}
		}
	} else {
		targetSessionID = ""
	}

	projectID := strings.TrimSpace(in.GetProjectId())
	workspaceRoot := strings.TrimSpace(in.GetWorkspaceRoot())
	if sessionMode == contracts.AutomationSessionModeNew && s.authorizer != nil && (projectID != "" || workspaceRoot != "") {
		if err := s.authorizer.VerifyAutomationScope(ctx, projectID, workspaceRoot); err != nil {
			return contracts.AutomationSchedule{}, err
		}
	}

	maxRetries := int(in.GetMaxRetries())
	if maxRetries < 0 || maxRetries > contracts.MaxAutomationRetriesLimit {
		return contracts.AutomationSchedule{}, fmt.Errorf("%w: max_retries must be between 0 and %d", contracts.ErrInvalidArgument, contracts.MaxAutomationRetriesLimit)
	}

	busyPolicy := strings.TrimSpace(in.GetBusyPolicy())
	if busyPolicy == "" {
		busyPolicy = contracts.AutomationBusyPolicySkip
	}
	if busyPolicy != contracts.AutomationBusyPolicySkip {
		return contracts.AutomationSchedule{}, fmt.Errorf("%w: unsupported busy_policy %q (only skip is supported)", contracts.ErrInvalidArgument, busyPolicy)
	}

	nowMs := now.UnixMilli()
	sched := contracts.AutomationSchedule{
		ScheduleID:      schedID,
		Enabled:         in.GetEnabled(),
		Title:           title,
		TriggerKind:     triggerKind,
		SessionMode:     sessionMode,
		TargetSessionID: targetSessionID,
		ProjectID:       projectID,
		WorkspaceRoot:   workspaceRoot,
		HarnessKind:     in.GetHarnessKind(),
		ProviderID:      strings.TrimSpace(in.GetProviderId()),
		AccountID:       strings.TrimSpace(in.GetAccountId()),
		ModelProvider:   strings.TrimSpace(in.GetModelProvider()),
		ModelID:         strings.TrimSpace(in.GetModelId()),
		InstructionText: instr,
		MaxRetries:      maxRetries,
		BusyPolicy:      busyPolicy,
		CreatedUnixMs:   nowMs,
		UpdatedUnixMs:   nowMs,
	}
	if existing != nil {
		sched.CreatedUnixMs = existing.CreatedUnixMs
		sched.AnchorUnixMs = existing.AnchorUnixMs
		sched.CreatedBySessionID = existing.CreatedBySessionID
	}

	switch triggerKind {
	case contracts.AutomationTriggerTime:
		if in.GetTimeRule() == nil {
			return contracts.AutomationSchedule{}, fmt.Errorf("%w: time_rule is required for time trigger", contracts.ErrInvalidArgument)
		}
		rule := timeRuleFromProto(in.GetTimeRule())
		validateNow := now
		// 允许更新既有已过期的暂停一次性计划时仅在启用态强制未来时刻校验。
		if !sched.Enabled && rule.Kind == contracts.AutomationTimeRuleAt {
			validateNow = time.Time{}
		}
		if err := ValidateTimeRule(rule, validateNow, contracts.DefaultAutomationPollInterval); err != nil {
			return contracts.AutomationSchedule{}, err
		}
		if strings.TrimSpace(rule.Timezone) == "" {
			rule.Timezone = "UTC"
		}
		sched.Timezone = rule.Timezone
		sched.TriggerConfig.Time = &rule
		switch rule.Kind {
		case contracts.AutomationTimeRuleCron:
			sched.RuleExpr = rule.CronExpr
		case contracts.AutomationTimeRuleEvery:
			sched.RuleExpr = fmt.Sprintf("every:%ds", rule.EverySeconds)
		case contracts.AutomationTimeRuleAt:
			sched.RuleExpr = fmt.Sprintf("at:%d", rule.AtUnixMs)
		}
		if sched.AnchorUnixMs <= 0 {
			sched.AnchorUnixMs = nowMs
		}
		nextMs, err := NextTimeRuleAfter(rule, sched.AnchorUnixMs, now)
		if err != nil {
			return contracts.AutomationSchedule{}, err
		}
		sched.NextUnixMs = nextMs

	case contracts.AutomationTriggerGit:
		if in.GetGitTrigger() == nil {
			return contracts.AutomationSchedule{}, fmt.Errorf("%w: git_trigger is required for git trigger", contracts.ErrInvalidArgument)
		}
		repoID := strings.TrimSpace(in.GetGitTrigger().GetRepoId())
		branch := strings.TrimPrefix(strings.TrimSpace(in.GetGitTrigger().GetBranch()), "refs/heads/")
		if repoID == "" || branch == "" {
			return contracts.AutomationSchedule{}, fmt.Errorf("%w: git_trigger requires repo_id and branch", contracts.ErrInvalidArgument)
		}
		lastSeenOID := strings.TrimSpace(in.GetGitTrigger().GetLastSeenOid())
		if existing != nil && existing.TriggerConfig.Git != nil &&
			existing.TriggerConfig.Git.RepoID == repoID && existing.TriggerConfig.Git.Branch == branch {
			if lastSeenOID == "" {
				lastSeenOID = existing.TriggerConfig.Git.LastSeenOID
			}
		} else if lastSeenOID == "" && s.gitResolver != nil {
			// 首次绑定或切换分支时记录当前 HEAD 为基线，避免立即触发历史提交。
			if oid, rErr := s.gitResolver(ctx, repoID, branch); rErr == nil {
				lastSeenOID = strings.TrimSpace(oid)
			}
		}
		sched.TriggerConfig.Git = &contracts.AutomationGitTrigger{
			RepoID:      repoID,
			Branch:      branch,
			LastSeenOID: lastSeenOID,
		}
		sched.RuleExpr = fmt.Sprintf("git:%s:refs/heads/%s", repoID, branch)
		sched.Timezone = "UTC"

	case contracts.AutomationTriggerWebhook:
		sched.RuleExpr = "webhook:" + schedID
		sched.Timezone = "UTC"

	case contracts.AutomationTriggerManual:
		sched.RuleExpr = "manual"
		sched.Timezone = "UTC"
	}

	return sched, nil
}

func (s *Service) publishScheduleChanged(scheduleID, action string, revision uint64, state string) {
	if s == nil || s.publish == nil {
		return
	}
	s.publish(&corev1.AutomationChangedNotice{
		ScheduleId: scheduleID,
		Action:     action,
		Revision:   revision,
		State:      state,
	})
}

func scheduleToProto(sc contracts.AutomationSchedule, latestRun *contracts.AutomationRun, now time.Time) *corev1.AutomationSchedule {
	out := &corev1.AutomationSchedule{
		ScheduleId:      sc.ScheduleID,
		Revision:        sc.Revision,
		Enabled:         sc.Enabled,
		Title:           sc.Title,
		TriggerKind:     triggerKindToProto(sc.TriggerKind),
		AnchorUnixMs:    sc.AnchorUnixMs,
		NextUnixMs:      sc.NextUnixMs,
		SessionMode:     sessionModeToProto(sc.SessionMode),
		TargetSessionId: sc.TargetSessionID,
		ProjectId:       sc.ProjectID,
		WorkspaceRoot:   sc.WorkspaceRoot,
		HarnessKind:     sc.HarnessKind,
		ProviderId:      sc.ProviderID,
		AccountId:       sc.AccountID,
		ModelProvider:   sc.ModelProvider,
		ModelId:         sc.ModelID,
		InstructionText: sc.InstructionText,
		MaxRetries:      uint32(sc.MaxRetries),
		BusyPolicy:      sc.BusyPolicy,
		CreatedUnixMs:   sc.CreatedUnixMs,
		UpdatedUnixMs:   sc.UpdatedUnixMs,
	}
	if sc.TriggerConfig.Time != nil {
		tr := sc.TriggerConfig.Time
		out.TimeRule = &corev1.AutomationTimeRuleConfig{
			Kind:         timeRuleKindToProto(tr.Kind),
			AtUnixMs:     tr.AtUnixMs,
			EverySeconds: tr.EverySeconds,
			CronExpr:     tr.CronExpr,
			Timezone:     tr.Timezone,
		}
		preview := PreviewSchedule(*tr, now, contracts.DefaultAutomationPreviewCount)
		if preview.Valid {
			out.UpcomingUnixMs = preview.UpcomingUnixMs
		}
	}
	if sc.TriggerConfig.Git != nil {
		out.GitTrigger = &corev1.AutomationGitTriggerConfig{
			RepoId:      sc.TriggerConfig.Git.RepoID,
			Branch:      sc.TriggerConfig.Git.Branch,
			LastSeenOid: sc.TriggerConfig.Git.LastSeenOID,
		}
	}
	if sc.TriggerConfig.Webhook != nil {
		out.WebhookTrigger = &corev1.AutomationWebhookTriggerConfig{
			SecretConfigured:    sc.TriggerConfig.Webhook.SecretConfigured,
			SecretHint:          sc.TriggerConfig.Webhook.SecretHint,
			EndpointPath:        "/webhooks/v1/automations/" + sc.ScheduleID,
			SecretRotatedUnixMs: sc.TriggerConfig.Webhook.SecretRotatedUnixMs,
		}
	}
	if latestRun != nil {
		out.LatestRun = runToProto(*latestRun)
	}
	return out
}

func runToProto(r contracts.AutomationRun) *corev1.AutomationRunSummary {
	var durationMs int64
	if r.StartedUnixMs > 0 && r.FinishedUnixMs >= r.StartedUnixMs {
		durationMs = r.FinishedUnixMs - r.StartedUnixMs
	}
	return &corev1.AutomationRunSummary{
		RunId:            r.RunID,
		ScheduleId:       r.ScheduleID,
		ScheduleRevision: r.ScheduleRevision,
		Source:           triggerKindToProto(r.Source),
		TriggerKey:       r.TriggerKey,
		ScheduledUnixMs:  r.ScheduledUnixMs,
		TriggeredUnixMs:  r.TriggeredUnixMs,
		State:            runStateToProto(r.State),
		ReasonCode:       r.ReasonCode,
		ReasonMessage:    r.ReasonMessage,
		SessionId:        r.SessionID,
		TurnId:           r.TurnID,
		AttemptNo:        uint32(r.AttemptNo),
		MaxRetries:       uint32(r.MaxRetries),
		RetryUnixMs:      r.RetryUnixMs,
		StartedUnixMs:    r.StartedUnixMs,
		FinishedUnixMs:   r.FinishedUnixMs,
		DurationMs:       durationMs,
	}
}

func attemptToProto(a contracts.AutomationAttempt) *corev1.AutomationAttemptRecord {
	var durationMs int64
	if a.StartedUnixMs > 0 && a.FinishedUnixMs >= a.StartedUnixMs {
		durationMs = a.FinishedUnixMs - a.StartedUnixMs
	}
	return &corev1.AutomationAttemptRecord{
		RunId:          a.RunID,
		AttemptNo:      uint32(a.AttemptNo),
		ClientCmdId:    a.ClientCmdID,
		TurnId:         a.TurnID,
		State:          a.State,
		ReasonCode:     a.ReasonCode,
		ReasonMessage:  a.ReasonMessage,
		StartedUnixMs:  a.StartedUnixMs,
		FinishedUnixMs: a.FinishedUnixMs,
		DurationMs:     durationMs,
	}
}

func triggerKindFromProto(k corev1.AutomationTriggerKind) string {
	switch k {
	case corev1.AutomationTriggerKind_AUTOMATION_TRIGGER_KIND_TIME:
		return contracts.AutomationTriggerTime
	case corev1.AutomationTriggerKind_AUTOMATION_TRIGGER_KIND_MANUAL:
		return contracts.AutomationTriggerManual
	case corev1.AutomationTriggerKind_AUTOMATION_TRIGGER_KIND_GIT:
		return contracts.AutomationTriggerGit
	case corev1.AutomationTriggerKind_AUTOMATION_TRIGGER_KIND_WEBHOOK:
		return contracts.AutomationTriggerWebhook
	default:
		return ""
	}
}

func triggerKindToProto(k string) corev1.AutomationTriggerKind {
	switch strings.TrimSpace(k) {
	case contracts.AutomationTriggerTime:
		return corev1.AutomationTriggerKind_AUTOMATION_TRIGGER_KIND_TIME
	case contracts.AutomationTriggerManual:
		return corev1.AutomationTriggerKind_AUTOMATION_TRIGGER_KIND_MANUAL
	case contracts.AutomationTriggerGit:
		return corev1.AutomationTriggerKind_AUTOMATION_TRIGGER_KIND_GIT
	case contracts.AutomationTriggerWebhook:
		return corev1.AutomationTriggerKind_AUTOMATION_TRIGGER_KIND_WEBHOOK
	default:
		return corev1.AutomationTriggerKind_AUTOMATION_TRIGGER_KIND_UNSPECIFIED
	}
}

func timeRuleFromProto(r *corev1.AutomationTimeRuleConfig) contracts.AutomationTimeRule {
	if r == nil {
		return contracts.AutomationTimeRule{}
	}
	return contracts.AutomationTimeRule{
		Kind:         timeRuleKindFromProto(r.GetKind()),
		AtUnixMs:     r.GetAtUnixMs(),
		EverySeconds: r.GetEverySeconds(),
		CronExpr:     strings.TrimSpace(r.GetCronExpr()),
		Timezone:     strings.TrimSpace(r.GetTimezone()),
	}
}

func timeRuleKindFromProto(k corev1.AutomationTimeRuleKind) string {
	switch k {
	case corev1.AutomationTimeRuleKind_AUTOMATION_TIME_RULE_KIND_AT:
		return contracts.AutomationTimeRuleAt
	case corev1.AutomationTimeRuleKind_AUTOMATION_TIME_RULE_KIND_EVERY:
		return contracts.AutomationTimeRuleEvery
	case corev1.AutomationTimeRuleKind_AUTOMATION_TIME_RULE_KIND_CRON:
		return contracts.AutomationTimeRuleCron
	default:
		return ""
	}
}

func timeRuleKindToProto(k string) corev1.AutomationTimeRuleKind {
	switch strings.TrimSpace(k) {
	case contracts.AutomationTimeRuleAt:
		return corev1.AutomationTimeRuleKind_AUTOMATION_TIME_RULE_KIND_AT
	case contracts.AutomationTimeRuleEvery:
		return corev1.AutomationTimeRuleKind_AUTOMATION_TIME_RULE_KIND_EVERY
	case contracts.AutomationTimeRuleCron:
		return corev1.AutomationTimeRuleKind_AUTOMATION_TIME_RULE_KIND_CRON
	default:
		return corev1.AutomationTimeRuleKind_AUTOMATION_TIME_RULE_KIND_UNSPECIFIED
	}
}

func sessionModeFromProto(m corev1.AutomationSessionMode) string {
	switch m {
	case corev1.AutomationSessionMode_AUTOMATION_SESSION_MODE_NEW_SESSION:
		return contracts.AutomationSessionModeNew
	case corev1.AutomationSessionMode_AUTOMATION_SESSION_MODE_EXISTING_SESSION:
		return contracts.AutomationSessionModeExisting
	default:
		return ""
	}
}

func sessionModeToProto(m string) corev1.AutomationSessionMode {
	switch strings.TrimSpace(m) {
	case contracts.AutomationSessionModeNew:
		return corev1.AutomationSessionMode_AUTOMATION_SESSION_MODE_NEW_SESSION
	case contracts.AutomationSessionModeExisting:
		return corev1.AutomationSessionMode_AUTOMATION_SESSION_MODE_EXISTING_SESSION
	default:
		return corev1.AutomationSessionMode_AUTOMATION_SESSION_MODE_UNSPECIFIED
	}
}

func runStateToProto(s string) corev1.AutomationRunState {
	switch strings.TrimSpace(s) {
	case contracts.AutomationRunStateClaimed:
		return corev1.AutomationRunState_AUTOMATION_RUN_STATE_CLAIMED
	case contracts.AutomationRunStateDispatching:
		return corev1.AutomationRunState_AUTOMATION_RUN_STATE_DISPATCHING
	case contracts.AutomationRunStateRunning:
		return corev1.AutomationRunState_AUTOMATION_RUN_STATE_RUNNING
	case contracts.AutomationRunStateRetryWait:
		return corev1.AutomationRunState_AUTOMATION_RUN_STATE_RETRY_WAIT
	case contracts.AutomationRunStateUnknown:
		return corev1.AutomationRunState_AUTOMATION_RUN_STATE_UNKNOWN
	case contracts.AutomationRunStateSucceeded:
		return corev1.AutomationRunState_AUTOMATION_RUN_STATE_SUCCEEDED
	case contracts.AutomationRunStateFailed:
		return corev1.AutomationRunState_AUTOMATION_RUN_STATE_FAILED
	case contracts.AutomationRunStateCancelled:
		return corev1.AutomationRunState_AUTOMATION_RUN_STATE_CANCELLED
	case contracts.AutomationRunStateSkipped:
		return corev1.AutomationRunState_AUTOMATION_RUN_STATE_SKIPPED
	case contracts.AutomationRunStateMissed:
		return corev1.AutomationRunState_AUTOMATION_RUN_STATE_MISSED
	default:
		return corev1.AutomationRunState_AUTOMATION_RUN_STATE_UNSPECIFIED
	}
}
