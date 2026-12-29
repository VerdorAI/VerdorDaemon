package daemon

import (
	"context"
	"log/slog"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/nativetool"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// WatchSession 将一条 gRPC 服务端流附着到本 [SessionActor]，重放缺失事件并运行唯一专用写循环。
//
// 为保证 gRPC 流并发安全，同一流上绝不并发调用 stream.Send。
// 执行流程依次为：发送 WatchAttachedEvent、检查并上报重放缺口（若存在则以 [codes.ResourceExhausted] 终止）、
// 顺序重放历史帧，最后进入带周期心跳与慢消费者断路优先检查的实时推送循环。
func (a *SessionActor) WatchSession(afterSeq uint64, stream corev1.SessionService_WatchSessionServer) error {
	ctx := stream.Context()
	client := ExtractClientIdentity(ctx)

	respCh := make(chan attachResult, 1)
	select {
	case a.attachCh <- attachRequest{ctx: ctx, afterSeq: afterSeq, client: client, respCh: respCh}:
	case <-a.doneCh:
		if a.isEvicting() {
			return errActorEvicting
		}
		return status.Error(codes.Unavailable, "session actor closed")
	case <-ctx.Done():
		return mapDomainError(ctx.Err())
	}

	var res attachResult
	select {
	case res = <-respCh:
	case <-a.doneCh:
		if a.isEvicting() {
			return errActorEvicting
		}
		return status.Error(codes.Unavailable, "session actor closed")
	case <-ctx.Done():
		return mapDomainError(ctx.Err())
	}
	if res.err != nil {
		return res.err
	}

	sub := res.sub
	defer func() {
		sub.closed.Store(true)
		select {
		case a.detachCh <- detachRequest{subID: sub.id}:
		case <-a.doneCh:
		}
	}()

	// 0.5 BUG 0108: 在 WatchSession 协程（loop() 之外）水合 session_tasks 并执行 plans 读时虚拟路径还原，
	// 严禁在 SessionActor.loop() 内做同步 SQLite / Automation 查询。
	if a.bgSink != nil && res.attached != nil {
		if tasks, listErr := a.bgSink.ListSessionTasks(ctx, a.sessionID, true, true); listErr == nil {
			res.attached.SessionTasks = calibrateSessionTasks(tasks, res.sessionWritable)
		} else {
			slog.Warn("hydrate session_tasks in WatchSession failed",
				"session_id", a.sessionID,
				"error", listErr,
			)
		}
	}
	if res.attached != nil && len(res.attached.Plans) > 0 && a.projects != nil {
		if pid := a.ProjectID(); pid != "" {
			res.attached.Plans = translateSessionPlansForClient(ctx, a.projects, pid, a.currentProjectionDir(), res.attached.Plans)
		}
	}
	// BUG 0108 & design/0095: handleAttach(loop 内) 仅读内存 a.lastContextWindow；
	// 休眠态内存为空时在 WatchSession 流协程（loop 外）单点查 SQLite 或填充 ESTIMATED_ONLY 静态预估。
	if res.attached != nil && res.attached.LatestContextWindow == nil {
		res.attached.LatestContextWindow = a.hydrateLatestContextWindowOutsideLoop(ctx)
	}

	// 1. 附着后始终首先下发 WatchAttachedEvent 握手事件。
	if err := stream.Send(&corev1.SessionServerFrame{
		SessionId:       a.sessionID,
		Seq:             0,
		TimestampUnixMs: time.Now().UnixMilli(),
		Event: &corev1.SessionServerFrame_WatchAttached{
			WatchAttached: res.attached,
		},
	}); err != nil {
		return normalizeStreamError(ctx, err)
	}

	// 2. BUG 0108: 若环形缓冲未命中需要从 SQLite 补全历史帧，在当前 WatchSession 流协程内执行查询，
	// 严禁在 SessionActor.loop() 内同步扫描全量历史事件。
	replayFrames := res.replay
	gap := res.gap
	if gap == nil && res.needsStoreReplay && a.store != nil {
		stored, storeErr := a.store.ListEventsAfter(ctx, a.sessionID, res.storeReplayAfterSeq, 0)
		if storeErr != nil {
			return mapDomainError(storeErr)
		}
		if len(stored) > 0 && stored[0].Seq > res.storeReplayAfterSeq+1 {
			gap = &corev1.StreamGapEvent{
				RequestedAfterSeq:    res.storeReplayAfterSeq,
				EarliestAvailableSeq: stored[0].Seq,
				LatestSeq:            res.storeReplayLatestSeq,
				Reason:               "requested after_seq predates earliest persisted event",
			}
		} else if len(stored) == 0 && res.storeReplayLatestSeq > res.storeReplayAfterSeq {
			earliest := res.storeReplayEarliest
			if earliest == 0 {
				earliest = res.storeReplayLatestSeq
			}
			gap = &corev1.StreamGapEvent{
				RequestedAfterSeq:    res.storeReplayAfterSeq,
				EarliestAvailableSeq: earliest,
				LatestSeq:            res.storeReplayLatestSeq,
				Reason:               "requested after_seq not found in replay window",
			}
		} else {
			replayFrames = make([]*corev1.SessionServerFrame, 0, len(stored))
			for _, ev := range stored {
				if f := storedEventToFrame(ev); f != nil {
					replayFrames = append(replayFrames, f)
				}
			}
		}
	}

	// 2.5 若请求的 after_seq 无法无缝衔接，补发 StreamGapEvent 后以 ResourceExhausted 退出。
	if gap != nil {
		if gap.Recovery == nil {
			gap.Recovery = &corev1.StreamRecoveryInfo{
				DaemonEpoch:          a.daemonEpoch,
				EarliestAvailableSeq: gap.GetEarliestAvailableSeq(),
				LatestSeq:            gap.GetLatestSeq(),
				ReplayComplete:       false,
				SnapshotRequired:     true,
			}
		}
		_ = stream.Send(&corev1.SessionServerFrame{
			SessionId:       a.sessionID,
			Seq:             0,
			TimestampUnixMs: time.Now().UnixMilli(),
			Event: &corev1.SessionServerFrame_StreamGap{
				StreamGap: gap,
			},
		})
		return status.Error(codes.ResourceExhausted, gap.GetReason())
	}

	// 3. 顺序重放缺失的历史帧并维护已发送水位线。
	watermark := uint64(0)
	for _, f := range replayFrames {
		if f.GetSeq() > watermark {
			watermark = f.GetSeq()
		}
		if err := stream.Send(f); err != nil {
			return normalizeStreamError(ctx, err)
		}
	}

	// 4. 单写者实时事件循环与周期性保活心跳。
	ticker := time.NewTicker(a.heartbeatInterval)
	defer ticker.Stop()

	for {
		// 优先检查慢消费者缺口断路器与流退出信号，再消费通道内的普通帧。
		select {
		case <-ctx.Done():
			return mapDomainError(ctx.Err())
		case <-a.doneCh:
			return status.Error(codes.Unavailable, "session closed")
		case gap := <-sub.gapCh:
			_ = stream.Send(&corev1.SessionServerFrame{
				SessionId:       a.sessionID,
				Seq:             0,
				TimestampUnixMs: time.Now().UnixMilli(),
				Event: &corev1.SessionServerFrame_StreamGap{
					StreamGap: gap,
				},
			})
			return status.Error(codes.ResourceExhausted, gap.GetReason())
		default:
		}

		select {
		case <-ctx.Done():
			return mapDomainError(ctx.Err())
		case <-a.doneCh:
			return status.Error(codes.Unavailable, "session closed")
		case gap := <-sub.gapCh:
			_ = stream.Send(&corev1.SessionServerFrame{
				SessionId:       a.sessionID,
				Seq:             0,
				TimestampUnixMs: time.Now().UnixMilli(),
				Event: &corev1.SessionServerFrame_StreamGap{
					StreamGap: gap,
				},
			})
			return status.Error(codes.ResourceExhausted, gap.GetReason())
		case frame := <-sub.ch:
			if watermark > 0 && frame.GetSeq() > 0 && frame.GetSeq() <= watermark {
				continue
			}
			if frame.GetSeq() > watermark {
				watermark = frame.GetSeq()
			}
			if err := stream.Send(frame); err != nil {
				return normalizeStreamError(ctx, err)
			}
		case <-ticker.C:
			if err := stream.Send(&corev1.SessionServerFrame{
				SessionId:       a.sessionID,
				Seq:             0,
				TimestampUnixMs: time.Now().UnixMilli(),
				Event: &corev1.SessionServerFrame_Heartbeat{
					Heartbeat: &corev1.SessionHeartbeatEvent{
						DaemonEpoch: a.daemonEpoch,
						LatestSeq:   watermark,
					},
				},
			}); err != nil {
				return normalizeStreamError(ctx, err)
			}
		}
	}
}

// ==============================
// 私有订阅附着与重放协调
// ==============================

func (a *SessionActor) handleAttach(req attachRequest) attachResult {
	if a.evicting {
		return attachResult{err: errActorEvicting}
	}
	var pending []*corev1.PendingApproval
	if a.onListPendingApprovals != nil {
		pending = a.onListPendingApprovals(req.ctx, a.sessionID)
	} else if a.approvals != nil {
		if list, err := a.approvals.PendingForSession(req.ctx, a.sessionID); err == nil {
			for _, p := range list {
				pa := p.ToPendingProto()
				nativetool.HydratePendingApprovalMeta(pa)
				pending = append(pending, pa)
			}
		}
	}

	latestSeq := a.session.LatestSeq
	replayFrom := latestSeq
	var replay []*corev1.SessionServerFrame
	var gap *corev1.StreamGapEvent
	needsStoreReplay := false
	earliestInRing := a.ring.EarliestSeq()

	if req.afterSeq > latestSeq {
		earliest := earliestInRing
		if earliest == 0 {
			earliest = latestSeq
		}
		gap = &corev1.StreamGapEvent{
			RequestedAfterSeq:    req.afterSeq,
			EarliestAvailableSeq: earliest,
			LatestSeq:            latestSeq,
			Reason:               "requested after_seq exceeds latest_seq",
		}
	} else if req.afterSeq == 0 && latestSeq > 0 && earliestInRing == 1 {
		// BUG 0204 (#6a): 新建会话首轮并发建流时，前端可能基于空快照（latestSeq=0）发起 WatchSession(after_seq=0)，
		// 而服务端已落库 seq=1..k（含极速 ask_question）；当环形缓冲完整保留 seq=1 起首段时直接内存回放，杜绝首轮丢帧。
		if ringFrames, covered := a.ring.SliceAfter(0); covered && len(ringFrames) > 0 {
			replay = ringFrames
			replayFrom = 1
		}
	} else if req.afterSeq > 0 && req.afterSeq < latestSeq {
		if ringFrames, covered := a.ring.SliceAfter(req.afterSeq); covered {
			replay = ringFrames
			replayFrom = req.afterSeq + 1
		} else if a.store != nil {
			// BUG 0108: 将 SQLite 全量事件重放移出 Actor 主循环，交由 WatchSession 独立协程执行。
			needsStoreReplay = true
			replayFrom = req.afterSeq + 1
		} else {
			earliest := earliestInRing
			if earliest == 0 {
				earliest = latestSeq
			}
			gap = &corev1.StreamGapEvent{
				RequestedAfterSeq:    req.afterSeq,
				EarliestAvailableSeq: earliest,
				LatestSeq:            latestSeq,
				Reason:               "requested after_seq predates memory replay buffer",
			}
		}
	}

	sub := &sessionSubscriber{
		id:            a.nextSubID.Add(1),
		client:        req.client,
		ch:            make(chan *corev1.SessionServerFrame, a.subscriberBufSize),
		gapCh:         make(chan *corev1.StreamGapEvent, 1),
		lastQueuedSeq: latestSeq,
	}
	if gap == nil {
		a.subs[sub.id] = sub
		a.subscriberCount.Store(int32(len(a.subs)))
	}

	if a.session.HarnessKind == corev1.HarnessKind_HARNESS_KIND_BAMBOO {
		if cfgSess, ok := a.harness.(contracts.ConfigOptionsSession); ok && cfgSess != nil {
			if fresh := cfgSess.ConfigOptions(); len(fresh) > 0 {
				a.session.ConfigOptions = contracts.CloneSessionConfigOptions(fresh)
				a.setPermissionModeMirror(a.session.ConfigOptions)
			}
		}
	}

	effectiveProviderID := contracts.ResolveEffectiveProviderID(a.session.ProviderID, a.session.HarnessKind)
	effectiveAccountID := contracts.NormalizeAccountID(a.session.AccountID)
	attached := &corev1.WatchAttachedEvent{
		DeliveryQueue:       a.delivery.snapshot(),
		DaemonEpoch:         a.daemonEpoch,
		LatestSeq:           latestSeq,
		ReplayFromSeq:       replayFrom,
		HarnessKind:         a.session.HarnessKind,
		ProviderId:          effectiveProviderID,
		AccountId:           effectiveAccountID,
		AccountLabel:        a.resolveAccountLabel(context.Background(), effectiveProviderID, effectiveAccountID),
		HarnessCapabilities: a.capabilities(),
		ActiveTurnId:        a.session.ActiveTurnID,
		TurnStatus:          a.session.TurnStatus,
		PendingApprovals:    pending,
		ConfigOptions:       contracts.CloneSessionConfigOptions(a.session.ConfigOptions),
		ExternalSubagents:   a.snapshotExternalSubagents(),
		AvailableCommands:   a.snapshotAvailableCommands(),
		Plans:               a.snapshotActivePlans(),
		ControlMode:         a.currentControlMode(),
		RuntimeState:        a.buildRuntimeStateLocked(),
		LatestContextWindow: a.lastContextWindow.ToProto(),
		Recovery: &corev1.StreamRecoveryInfo{
			DaemonEpoch:          a.daemonEpoch,
			EarliestAvailableSeq: earliestInRing,
			LatestSeq:            latestSeq,
			ReplayComplete:       gap == nil,
			SnapshotRequired:     gap != nil,
		},
	}
	return attachResult{
		sub:                  sub,
		attached:             attached,
		replay:               replay,
		gap:                  gap,
		needsStoreReplay:     needsStoreReplay,
		storeReplayAfterSeq:  req.afterSeq,
		storeReplayLatestSeq: latestSeq,
		storeReplayEarliest:  earliestInRing,
		sessionWritable:      a.isSessionWritableForAgentStop(),
	}
}
