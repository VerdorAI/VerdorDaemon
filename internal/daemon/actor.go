package daemon

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	// IdempotencyTableCapacity retains the most recent 1,024 client_cmd_id records per session.
	IdempotencyTableCapacity = 1024
	// FrameRingCapacity retains the most recent 2,048 sequenced SessionServerFrames in memory.
	FrameRingCapacity = 2048
	// SessionSubscriberQueueSize is the bounded per-stream send buffer (256 frames).
	SessionSubscriberQueueSize = 256
	// DefaultSessionHeartbeatInterval is the 25s application-level keepalive interval.
	DefaultSessionHeartbeatInterval = 25 * time.Second
)

type cmdAckRecord struct {
	seq                uint64
	turnID             string
	message            string
	resolvedByClientID string
}

// idempotencyTable is a bounded FIFO/ring map retaining the latest N client_cmd_id entries.
type idempotencyTable struct {
	cap   int
	order []string
	head  int
	count int
	items map[string]cmdAckRecord
}

func newIdempotencyTable(capacity int) *idempotencyTable {
	if capacity <= 0 {
		capacity = IdempotencyTableCapacity
	}
	return &idempotencyTable{
		cap:   capacity,
		order: make([]string, capacity),
		items: make(map[string]cmdAckRecord, capacity),
	}
}

func (t *idempotencyTable) Get(cmdID string) (cmdAckRecord, bool) {
	if cmdID == "" {
		return cmdAckRecord{}, false
	}
	rec, ok := t.items[cmdID]
	return rec, ok
}

func (t *idempotencyTable) Put(cmdID string, rec cmdAckRecord) {
	if cmdID == "" {
		return
	}
	if _, exists := t.items[cmdID]; exists {
		t.items[cmdID] = rec
		return
	}
	if t.count == t.cap {
		evictKey := t.order[t.head]
		delete(t.items, evictKey)
		t.order[t.head] = cmdID
		t.head = (t.head + 1) % t.cap
	} else {
		idx := (t.head + t.count) % t.cap
		t.order[idx] = cmdID
		t.count++
	}
	t.items[cmdID] = rec
}

// frameRing is a bounded ring buffer storing the most recent sequenced frames.
type frameRing struct {
	cap   int
	buf   []*corev1.SessionServerFrame
	head  int
	count int
}

func newFrameRing(capacity int) *frameRing {
	if capacity <= 0 {
		capacity = FrameRingCapacity
	}
	return &frameRing{
		cap: capacity,
		buf: make([]*corev1.SessionServerFrame, capacity),
	}
}

func (r *frameRing) Push(frame *corev1.SessionServerFrame) {
	if frame == nil {
		return
	}
	if r.count == r.cap {
		r.buf[r.head] = frame
		r.head = (r.head + 1) % r.cap
	} else {
		idx := (r.head + r.count) % r.cap
		r.buf[idx] = frame
		r.count++
	}
}

func (r *frameRing) EarliestSeq() uint64 {
	if r.count == 0 {
		return 0
	}
	return r.buf[r.head].GetSeq()
}

func (r *frameRing) LatestSeq() uint64 {
	if r.count == 0 {
		return 0
	}
	idx := (r.head + r.count - 1) % r.cap
	return r.buf[idx].GetSeq()
}

// SliceAfter returns all frames with seq > afterSeq currently retained in the ring,
// and reports whether the ring completely covers the range (afterSeq, latestSeq]
// without any gap before EarliestSeq.
func (r *frameRing) SliceAfter(afterSeq uint64) ([]*corev1.SessionServerFrame, bool) {
	if r.count == 0 {
		return nil, false
	}
	earliest := r.EarliestSeq()
	if afterSeq+1 < earliest {
		return nil, false
	}
	var out []*corev1.SessionServerFrame
	for i := 0; i < r.count; i++ {
		f := r.buf[(r.head+i)%r.cap]
		if f.GetSeq() > afterSeq {
			out = append(out, f)
		}
	}
	return out, true
}

type sessionSubscriber struct {
	id            uint64
	client        ClientIdentity
	ch            chan *corev1.SessionServerFrame
	gapCh         chan *corev1.StreamGapEvent
	lastQueuedSeq uint64
	closed        atomic.Bool
	gapOnce       sync.Once
}

func (s *sessionSubscriber) triggerGap(ev *corev1.StreamGapEvent) {
	s.gapOnce.Do(func() {
		select {
		case s.gapCh <- ev:
		default:
		}
	})
}

type commandEnvelope struct {
	ctx    context.Context
	req    *corev1.SendSessionCommandRequest
	client ClientIdentity
	respCh chan commandResult
}

type commandResult struct {
	resp *corev1.SendSessionCommandResponse
	err  error
}

type attachRequest struct {
	ctx      context.Context
	afterSeq uint64
	client   ClientIdentity
	respCh   chan attachResult
}

type attachResult struct {
	sub      *sessionSubscriber
	attached *corev1.WatchAttachedEvent
	replay   []*corev1.SessionServerFrame
	gap      *corev1.StreamGapEvent
	err      error
}

type detachRequest struct {
	subID uint64
}

type turnAccumulator struct {
	turnID   string
	thinking strings.Builder
	text     strings.Builder
	blocks   []*corev1.ContentBlock
}

func (a *turnAccumulator) reset(turnID string) {
	a.turnID = turnID
	a.thinking.Reset()
	a.text.Reset()
	a.blocks = nil
}

func (a *turnAccumulator) flushProse() {
	if a.thinking.Len() > 0 {
		a.blocks = append(a.blocks, &corev1.ContentBlock{
			Block: &corev1.ContentBlock_Thinking{
				Thinking: &corev1.ThinkingContentBlock{Thinking: a.thinking.String()},
			},
		})
		a.thinking.Reset()
	}
	if a.text.Len() > 0 {
		a.blocks = append(a.blocks, &corev1.ContentBlock{
			Block: &corev1.ContentBlock_Text{
				Text: &corev1.TextContentBlock{Text: a.text.String()},
			},
		})
		a.text.Reset()
	}
}

func (a *turnAccumulator) finalize(sessionID string, seq uint64, tsMs int64) *contracts.StoredMessage {
	a.flushProse()
	if len(a.blocks) == 0 {
		return nil
	}
	blocks := a.blocks
	a.blocks = nil
	return &contracts.StoredMessage{
		MessageID:     "msg_" + uuid.NewString(),
		SessionID:     sessionID,
		TurnID:        a.turnID,
		Role:          corev1.MessageRole_MESSAGE_ROLE_ASSISTANT,
		Blocks:        blocks,
		Seq:           seq,
		CreatedUnixMs: tsMs,
	}
}

// SessionActorConfig configures a single SessionActor instance.
type SessionActorConfig struct {
	Session           *contracts.SessionRecord
	Harness           contracts.HarnessSession
	Store             contracts.Store
	Approvals         *ApprovalBroker
	NoticeBus         *NoticeBus
	DaemonEpoch       string
	HeartbeatInterval time.Duration
	SubscriberBufSize int
}

// SessionActor serializes all commands, harness events, sequence allocation,
// SQLite persistence, and multi-client fan-out for a single session.
type SessionActor struct {
	sessionID         string
	daemonEpoch       string
	heartbeatInterval time.Duration
	subscriberBufSize int

	store     contracts.Store
	approvals *ApprovalBroker
	noticeBus *NoticeBus
	harness   contracts.HarnessSession

	// Mutable session state owned exclusively by the actor goroutine.
	session contracts.SessionRecord
	idemp   *idempotencyTable
	ring    *frameRing
	subs    map[uint64]*sessionSubscriber
	acc     turnAccumulator

	nextSubID atomic.Uint64

	cmdCh         chan commandEnvelope
	attachCh      chan attachRequest
	detachCh      chan detachRequest
	harnessEvents chan contracts.CanonicalEvent
	stopCh        chan struct{}
	doneCh        chan struct{}
	stopOnce      sync.Once
}

// NewSessionActor creates and starts the single goroutine owning sessionID.
func NewSessionActor(cfg SessionActorConfig) *SessionActor {
	hb := cfg.HeartbeatInterval
	if hb <= 0 {
		hb = DefaultSessionHeartbeatInterval
	}
	subBuf := cfg.SubscriberBufSize
	if subBuf <= 0 {
		subBuf = SessionSubscriberQueueSize
	}
	var rec contracts.SessionRecord
	if cfg.Session != nil {
		rec = *cfg.Session
	}
	if rec.HarnessCapabilities == nil && cfg.Harness != nil {
		rec.HarnessCapabilities = cfg.Harness.Capabilities()
	}

	actor := &SessionActor{
		sessionID:         rec.SessionID,
		daemonEpoch:       cfg.DaemonEpoch,
		heartbeatInterval: hb,
		subscriberBufSize: subBuf,
		store:             cfg.Store,
		approvals:         cfg.Approvals,
		noticeBus:         cfg.NoticeBus,
		harness:           cfg.Harness,
		session:           rec,
		idemp:             newIdempotencyTable(IdempotencyTableCapacity),
		ring:              newFrameRing(FrameRingCapacity),
		subs:              make(map[uint64]*sessionSubscriber),
		cmdCh:             make(chan commandEnvelope, 64),
		attachCh:          make(chan attachRequest, 32),
		detachCh:          make(chan detachRequest, 32),
		harnessEvents:     make(chan contracts.CanonicalEvent, 256),
		stopCh:            make(chan struct{}),
		doneCh:            make(chan struct{}),
	}

	if cfg.Harness != nil && cfg.Harness.Events() != nil {
		go actor.pumpHarnessEvents(cfg.Harness.Events())
	}
	go actor.loop()
	return actor
}

func (a *SessionActor) pumpHarnessEvents(src <-chan contracts.CanonicalEvent) {
	for {
		select {
		case <-a.stopCh:
			return
		case ev, ok := <-src:
			if !ok {
				return
			}
			select {
			case a.harnessEvents <- ev:
			case <-a.stopCh:
				return
			}
		}
	}
}

// Close shuts down the actor goroutine, closes the underlying HarnessSession,
// and releases all active WatchSession streams.
func (a *SessionActor) Close(ctx context.Context) error {
	a.stopOnce.Do(func() {
		close(a.stopCh)
	})
	select {
	case <-a.doneCh:
	case <-ctx.Done():
	}
	if a.harness != nil {
		return a.harness.Close(ctx)
	}
	return nil
}

// SendCommand submits a SendSessionCommandRequest into the actor's serial mailbox.
func (a *SessionActor) SendCommand(ctx context.Context, req *corev1.SendSessionCommandRequest, client ClientIdentity) (*corev1.SendSessionCommandResponse, error) {
	respCh := make(chan commandResult, 1)
	env := commandEnvelope{
		ctx:    ctx,
		req:    req,
		client: client,
		respCh: respCh,
	}
	select {
	case a.cmdCh <- env:
	case <-a.doneCh:
		return nil, status.Error(codes.Unavailable, "session actor closed")
	case <-ctx.Done():
		return nil, mapDomainError(ctx.Err())
	}

	select {
	case res := <-respCh:
		return res.resp, res.err
	case <-a.doneCh:
		return nil, status.Error(codes.Unavailable, "session actor closed")
	case <-ctx.Done():
		return nil, mapDomainError(ctx.Err())
	}
}

// WatchSession attaches a gRPC server stream to this actor, replays missed events,
// and runs the stream's sole dedicated writer loop (never calling stream.Send concurrently).
func (a *SessionActor) WatchSession(afterSeq uint64, stream corev1.SessionService_WatchSessionServer) error {
	ctx := stream.Context()
	client := ExtractClientIdentity(ctx)

	respCh := make(chan attachResult, 1)
	select {
	case a.attachCh <- attachRequest{ctx: ctx, afterSeq: afterSeq, client: client, respCh: respCh}:
	case <-a.doneCh:
		return status.Error(codes.Unavailable, "session actor closed")
	case <-ctx.Done():
		return ctx.Err()
	}

	var res attachResult
	select {
	case res = <-respCh:
	case <-a.doneCh:
		return status.Error(codes.Unavailable, "session actor closed")
	case <-ctx.Done():
		return ctx.Err()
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

	// 1. Always emit WatchAttachedEvent first.
	if err := stream.Send(&corev1.SessionServerFrame{
		SessionId:       a.sessionID,
		Seq:             0,
		TimestampUnixMs: time.Now().UnixMilli(),
		Event: &corev1.SessionServerFrame_WatchAttached{
			WatchAttached: res.attached,
		},
	}); err != nil {
		return err
	}

	// 2. If requested after_seq cannot be satisfied without a gap, emit StreamGapEvent and close.
	if res.gap != nil {
		_ = stream.Send(&corev1.SessionServerFrame{
			SessionId:       a.sessionID,
			Seq:             0,
			TimestampUnixMs: time.Now().UnixMilli(),
			Event: &corev1.SessionServerFrame_StreamGap{
				StreamGap: res.gap,
			},
		})
		return status.Error(codes.ResourceExhausted, res.gap.GetReason())
	}

	// 3. Replay missing frames sequentially.
	watermark := uint64(0)
	for _, f := range res.replay {
		if f.GetSeq() > watermark {
			watermark = f.GetSeq()
		}
		if err := stream.Send(f); err != nil {
			return err
		}
	}

	// 4. Single-writer live streaming loop + periodic heartbeat.
	ticker := time.NewTicker(a.heartbeatInterval)
	defer ticker.Stop()

	for {
		// Prioritize slow-consumer gap circuit-breaker before draining buffered frames.
		select {
		case <-ctx.Done():
			return ctx.Err()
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
			return ctx.Err()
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
				return err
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
				return err
			}
		}
	}
}

func (a *SessionActor) loop() {
	defer close(a.doneCh)

	for {
		select {
		case <-a.stopCh:
			return
		case env := <-a.cmdCh:
			resp, err := a.handleCommand(env.ctx, env.req, env.client)
			env.respCh <- commandResult{resp: resp, err: err}
		case ev := <-a.harnessEvents:
			a.handleHarnessEvent(ev)
		case req := <-a.attachCh:
			req.respCh <- a.handleAttach(req)
		case d := <-a.detachCh:
			delete(a.subs, d.subID)
		}
	}
}

func (a *SessionActor) handleAttach(req attachRequest) attachResult {
	var pending []*corev1.PendingApproval
	if a.approvals != nil {
		if list, err := a.approvals.PendingForSession(req.ctx, a.sessionID); err == nil {
			for _, p := range list {
				pending = append(pending, p.ToPendingProto())
			}
		}
	}

	latestSeq := a.session.LatestSeq
	replayFrom := latestSeq
	var replay []*corev1.SessionServerFrame
	var gap *corev1.StreamGapEvent

	if req.afterSeq > latestSeq {
		earliest := a.ring.EarliestSeq()
		if earliest == 0 {
			earliest = latestSeq
		}
		gap = &corev1.StreamGapEvent{
			RequestedAfterSeq:    req.afterSeq,
			EarliestAvailableSeq: earliest,
			LatestSeq:            latestSeq,
			Reason:               "requested after_seq exceeds latest_seq",
		}
	} else if req.afterSeq > 0 && req.afterSeq < latestSeq {
		if ringFrames, covered := a.ring.SliceAfter(req.afterSeq); covered {
			replay = ringFrames
			replayFrom = req.afterSeq + 1
		} else if a.store != nil {
			stored, err := a.store.ListEventsAfter(req.ctx, a.sessionID, req.afterSeq, 0)
			if err != nil {
				return attachResult{err: mapDomainError(err)}
			}
			if len(stored) > 0 && stored[0].Seq > req.afterSeq+1 {
				gap = &corev1.StreamGapEvent{
					RequestedAfterSeq:    req.afterSeq,
					EarliestAvailableSeq: stored[0].Seq,
					LatestSeq:            latestSeq,
					Reason:               "requested after_seq predates earliest persisted event",
				}
			} else if len(stored) == 0 && latestSeq > req.afterSeq {
				earliest := a.ring.EarliestSeq()
				if earliest == 0 {
					earliest = latestSeq
				}
				gap = &corev1.StreamGapEvent{
					RequestedAfterSeq:    req.afterSeq,
					EarliestAvailableSeq: earliest,
					LatestSeq:            latestSeq,
					Reason:               "requested after_seq not found in replay window",
				}
			} else {
				for _, ev := range stored {
					if f := storedEventToFrame(ev); f != nil {
						replay = append(replay, f)
					}
				}
				replayFrom = req.afterSeq + 1
			}
		} else {
			earliest := a.ring.EarliestSeq()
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
	}

	attached := &corev1.WatchAttachedEvent{
		DaemonEpoch:         a.daemonEpoch,
		LatestSeq:           latestSeq,
		ReplayFromSeq:       replayFrom,
		HarnessKind:         a.session.HarnessKind,
		HarnessCapabilities: a.capabilities(),
		ActiveTurnId:        a.session.ActiveTurnID,
		TurnStatus:          a.session.TurnStatus,
		PendingApprovals:    pending,
	}
	return attachResult{
		sub:      sub,
		attached: attached,
		replay:   replay,
		gap:      gap,
	}
}

func (a *SessionActor) capabilities() *corev1.HarnessCapabilities {
	if a.harness != nil && a.harness.Capabilities() != nil {
		return a.harness.Capabilities()
	}
	if a.session.HarnessCapabilities != nil {
		return a.session.HarnessCapabilities
	}
	return &corev1.HarnessCapabilities{}
}

func (a *SessionActor) handleCommand(ctx context.Context, req *corev1.SendSessionCommandRequest, client ClientIdentity) (*corev1.SendSessionCommandResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	cmdID := req.GetClientCmdId()

	// 1. Idempotency check (1,024 recent client_cmd_id ring).
	if prev, dup := a.idemp.Get(cmdID); dup {
		return &corev1.SendSessionCommandResponse{
			Status:             corev1.CommandAckStatus_COMMAND_ACK_STATUS_DUPLICATE,
			Seq:                prev.seq,
			TurnId:             prev.turnID,
			Message:            prev.message,
			ResolvedByClientId: prev.resolvedByClientID,
		}, nil
	}

	switch cmd := req.Command.(type) {
	case *corev1.SendSessionCommandRequest_SubmitTurn:
		return a.handleSubmitTurn(ctx, cmdID, client, cmd.SubmitTurn)
	case *corev1.SendSessionCommandRequest_Steer:
		return a.handleSteer(ctx, cmdID, client, cmd.Steer)
	case *corev1.SendSessionCommandRequest_FollowUp:
		return a.handleFollowUp(ctx, cmdID, client, cmd.FollowUp)
	case *corev1.SendSessionCommandRequest_Interrupt:
		return a.handleInterrupt(ctx, cmdID, client, cmd.Interrupt)
	case *corev1.SendSessionCommandRequest_ResolveApproval:
		return a.handleResolveApproval(ctx, cmdID, client, cmd.ResolveApproval)
	case *corev1.SendSessionCommandRequest_SlashCommand:
		return a.handleSlashCommand(ctx, cmdID, client, cmd.SlashCommand)
	default:
		return nil, status.Error(codes.InvalidArgument, "command payload is required")
	}
}

func (a *SessionActor) handleSubmitTurn(ctx context.Context, cmdID string, client ClientIdentity, cmd *corev1.SubmitTurnCommand) (*corev1.SendSessionCommandResponse, error) {
	if cmd == nil || strings.TrimSpace(cmd.GetPrompt()) == "" {
		return nil, status.Error(codes.InvalidArgument, "prompt is required")
	}
	if a.harness == nil {
		return nil, status.Error(codes.FailedPrecondition, "harness session is not initialized")
	}

	nowMs := time.Now().UnixMilli()
	turnID := "turn_" + uuid.NewString()
	msgID := "msg_" + uuid.NewString()

	frame := &corev1.SessionServerFrame{
		SessionId:       a.sessionID,
		TimestampUnixMs: nowMs,
		TurnId:          turnID,
		Event: &corev1.SessionServerFrame_UserTurnCommitted{
			UserTurnCommitted: &corev1.UserTurnCommittedEvent{
				MessageId:   msgID,
				ClientCmdId: cmdID,
				ClientId:    client.ID,
				Prompt:      cmd.GetPrompt(),
				Mentions:    cmd.GetMentions(),
			},
		},
	}

	userMsg := &contracts.StoredMessage{
		MessageID: msgID,
		SessionID: a.sessionID,
		TurnID:    turnID,
		Role:      corev1.MessageRole_MESSAGE_ROLE_USER,
		Blocks: []*corev1.ContentBlock{
			{
				Block: &corev1.ContentBlock_Text{
					Text: &corev1.TextContentBlock{Text: cmd.GetPrompt()},
				},
			},
		},
		CreatedUnixMs: nowMs,
	}

	var seq uint64
	if a.store != nil {
		payloadBytes, _ := proto.Marshal(frame)
		var err error
		seq, err = a.store.CommitTurnTx(ctx, contracts.CommitTurnParams{
			SessionID:   a.sessionID,
			TurnID:      turnID,
			ClientCmdID: cmdID,
			ClientID:    client.ID,
			Message:     userMsg,
			Event: &contracts.StoredEvent{
				SessionID:       a.sessionID,
				TurnID:          turnID,
				EventType:       "user_turn_committed",
				TimestampUnixMs: nowMs,
				Frame:           frame,
				PayloadBytes:    payloadBytes,
			},
			TimestampUnixMs: nowMs,
		})
		if err != nil {
			return nil, mapDomainError(err)
		}
	} else {
		seq = a.session.LatestSeq + 1
	}

	frame.Seq = seq
	a.session.LatestSeq = seq
	a.session.ActiveTurnID = turnID
	a.session.TurnStatus = corev1.TurnStatus_TURN_STATUS_RUNNING
	a.session.UpdatedUnixMs = nowMs
	a.acc.reset(turnID)

	a.recordAndFanout(frame)
	a.idemp.Put(cmdID, cmdAckRecord{
		seq:     seq,
		turnID:  turnID,
		message: "turn accepted",
	})

	if a.noticeBus != nil {
		a.noticeBus.PublishSessionChanged(&corev1.SessionChangedNotice{
			SessionId:  a.sessionID,
			Action:     "turn_started",
			Title:      a.session.Title,
			TurnStatus: a.session.TurnStatus,
			LatestSeq:  seq,
		})
	}

	modelProvider := cmd.GetModelProvider()
	if modelProvider == "" {
		modelProvider = a.session.ModelProvider
	}
	modelID := cmd.GetModelId()
	if modelID == "" {
		modelID = a.session.ModelID
	}

	handle, err := a.harness.StartTurn(ctx, contracts.TurnInput{
		TurnID:        turnID,
		Prompt:        cmd.GetPrompt(),
		Mentions:      cmd.GetMentions(),
		ModelProvider: modelProvider,
		ModelID:       modelID,
	})
	if err != nil {
		// Record failure settlement so clients do not stay stuck in RUNNING.
		a.handleHarnessEvent(contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventTurnSettled,
			TurnID:          turnID,
			TurnStatus:      corev1.TurnStatus_TURN_STATUS_FAILED,
			ErrorMessage:    err.Error(),
			TimestampUnixMs: time.Now().UnixMilli(),
		})
		return nil, mapDomainError(err)
	}
	if handle.ExternalSessionID != "" {
		a.session.ExternalSessionID = handle.ExternalSessionID
	}

	return &corev1.SendSessionCommandResponse{
		Status:  corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
		Seq:     seq,
		TurnId:  turnID,
		Message: "turn accepted",
	}, nil
}

func (a *SessionActor) handleSteer(ctx context.Context, cmdID string, client ClientIdentity, cmd *corev1.SteerCommand) (*corev1.SendSessionCommandResponse, error) {
	if !a.capabilities().GetSupportsSteer() {
		return nil, status.Errorf(codes.Unimplemented, "harness %s does not support steer", a.session.HarnessKind.String())
	}
	if cmd == nil || strings.TrimSpace(cmd.GetText()) == "" {
		return nil, status.Error(codes.InvalidArgument, "steer text is required")
	}
	if a.harness == nil {
		return nil, status.Error(codes.FailedPrecondition, "harness session is not initialized")
	}

	nowMs := time.Now().UnixMilli()
	frame := &corev1.SessionServerFrame{
		SessionId:       a.sessionID,
		TimestampUnixMs: nowMs,
		TurnId:          a.session.ActiveTurnID,
		Event: &corev1.SessionServerFrame_SteerCommitted{
			SteerCommitted: &corev1.SteerCommittedEvent{
				ClientCmdId: cmdID,
				ClientId:    client.ID,
				Text:        cmd.GetText(),
			},
		},
	}

	seq, err := a.persistAndFanout(ctx, "steer_committed", frame, nil, nil)
	if err != nil {
		return nil, mapDomainError(err)
	}
	if err := a.harness.Steer(ctx, cmd.GetText()); err != nil {
		return nil, mapDomainError(err)
	}

	a.idemp.Put(cmdID, cmdAckRecord{
		seq:     seq,
		turnID:  a.session.ActiveTurnID,
		message: "steer accepted",
	})
	return &corev1.SendSessionCommandResponse{
		Status:  corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
		Seq:     seq,
		TurnId:  a.session.ActiveTurnID,
		Message: "steer accepted",
	}, nil
}

func (a *SessionActor) handleFollowUp(ctx context.Context, cmdID string, client ClientIdentity, cmd *corev1.FollowUpCommand) (*corev1.SendSessionCommandResponse, error) {
	if !a.capabilities().GetSupportsFollowUp() {
		return nil, status.Errorf(codes.Unimplemented, "harness %s does not support follow_up", a.session.HarnessKind.String())
	}
	if cmd == nil || strings.TrimSpace(cmd.GetText()) == "" {
		return nil, status.Error(codes.InvalidArgument, "follow_up text is required")
	}
	if a.harness == nil {
		return nil, status.Error(codes.FailedPrecondition, "harness session is not initialized")
	}

	nowMs := time.Now().UnixMilli()
	frame := &corev1.SessionServerFrame{
		SessionId:       a.sessionID,
		TimestampUnixMs: nowMs,
		TurnId:          a.session.ActiveTurnID,
		Event: &corev1.SessionServerFrame_FollowUpCommitted{
			FollowUpCommitted: &corev1.FollowUpCommittedEvent{
				ClientCmdId: cmdID,
				ClientId:    client.ID,
				Text:        cmd.GetText(),
			},
		},
	}

	seq, err := a.persistAndFanout(ctx, "follow_up_committed", frame, nil, nil)
	if err != nil {
		return nil, mapDomainError(err)
	}
	if err := a.harness.FollowUp(ctx, cmd.GetText()); err != nil {
		return nil, mapDomainError(err)
	}

	a.idemp.Put(cmdID, cmdAckRecord{
		seq:     seq,
		turnID:  a.session.ActiveTurnID,
		message: "follow_up accepted",
	})
	return &corev1.SendSessionCommandResponse{
		Status:  corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
		Seq:     seq,
		TurnId:  a.session.ActiveTurnID,
		Message: "follow_up accepted",
	}, nil
}

func (a *SessionActor) handleInterrupt(ctx context.Context, cmdID string, client ClientIdentity, cmd *corev1.InterruptCommand) (*corev1.SendSessionCommandResponse, error) {
	turnID := a.session.ActiveTurnID
	reason := ""
	if cmd != nil {
		if cmd.GetTurnId() != "" {
			turnID = cmd.GetTurnId()
		}
		reason = cmd.GetReason()
	}

	nowMs := time.Now().UnixMilli()
	abortedStatus := corev1.TurnStatus_TURN_STATUS_ABORTED
	emptyTurn := ""
	frame := &corev1.SessionServerFrame{
		SessionId:       a.sessionID,
		TimestampUnixMs: nowMs,
		TurnId:          turnID,
		Event: &corev1.SessionServerFrame_TurnAborted{
			TurnAborted: &corev1.TurnAbortedEvent{
				ClientCmdId: cmdID,
				ClientId:    client.ID,
				Reason:      reason,
			},
		},
	}

	seq, err := a.persistAndFanout(ctx, "turn_aborted", frame, nil, &contracts.SessionStatusUpdate{
		ActiveTurnID:  &emptyTurn,
		TurnStatus:    &abortedStatus,
		UpdatedUnixMs: nowMs,
	})
	if err != nil {
		return nil, mapDomainError(err)
	}

	a.session.ActiveTurnID = ""
	a.session.TurnStatus = abortedStatus
	if a.harness != nil {
		if err := a.harness.Interrupt(ctx, turnID, reason); err != nil {
			return nil, mapDomainError(err)
		}
	}

	a.idemp.Put(cmdID, cmdAckRecord{
		seq:     seq,
		turnID:  turnID,
		message: "turn interrupted",
	})
	return &corev1.SendSessionCommandResponse{
		Status:  corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
		Seq:     seq,
		TurnId:  turnID,
		Message: "turn interrupted",
	}, nil
}

func (a *SessionActor) handleResolveApproval(ctx context.Context, cmdID string, client ClientIdentity, cmd *corev1.ResolveApprovalCommand) (*corev1.SendSessionCommandResponse, error) {
	if cmd == nil || cmd.GetApprovalId() == "" {
		return nil, status.Error(codes.InvalidArgument, "approval_id is required")
	}
	if cmd.GetDecision() == corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_UNSPECIFIED {
		return nil, status.Error(codes.InvalidArgument, "decision is required")
	}
	if cmd.GetUpdatedInputJson() != "" && !a.capabilities().GetSupportsApprovalRewrite() {
		return nil, status.Error(codes.Unimplemented, "harness does not support approval input rewrite")
	}
	if a.approvals == nil {
		return nil, status.Error(codes.FailedPrecondition, "approval broker unavailable")
	}

	decision := contracts.ApprovalDecision{
		Kind:             cmd.GetDecision(),
		UpdatedInputJSON: cmd.GetUpdatedInputJson(),
		Reason:           cmd.GetReason(),
	}
	resolvedRec, alreadyResolved, err := a.approvals.Resolve(ctx, a.sessionID, cmd.GetApprovalId(), decision, client.ID)
	if err != nil {
		return nil, mapDomainError(err)
	}

	if alreadyResolved {
		winner := ""
		if resolvedRec != nil {
			winner = resolvedRec.ResolvedByClientID
		}
		a.idemp.Put(cmdID, cmdAckRecord{
			seq:                a.session.LatestSeq,
			turnID:             a.session.ActiveTurnID,
			message:            "approval already resolved",
			resolvedByClientID: winner,
		})
		return &corev1.SendSessionCommandResponse{
			Status:             corev1.CommandAckStatus_COMMAND_ACK_STATUS_ALREADY_RESOLVED,
			Seq:                a.session.LatestSeq,
			TurnId:             a.session.ActiveTurnID,
			Message:            "approval already resolved",
			ResolvedByClientId: winner,
		}, nil
	}

	nowMs := time.Now().UnixMilli()
	toolCallID := ""
	turnID := a.session.ActiveTurnID
	if resolvedRec != nil {
		toolCallID = resolvedRec.ToolCallID
		if resolvedRec.TurnID != "" {
			turnID = resolvedRec.TurnID
		}
	}

	frame := &corev1.SessionServerFrame{
		SessionId:       a.sessionID,
		TimestampUnixMs: nowMs,
		TurnId:          turnID,
		Event: &corev1.SessionServerFrame_ApprovalResolved{
			ApprovalResolved: &corev1.ApprovalResolvedEvent{
				ApprovalId:         cmd.GetApprovalId(),
				ToolCallId:         toolCallID,
				Decision:           cmd.GetDecision(),
				UpdatedInputJson:   cmd.GetUpdatedInputJson(),
				Reason:             cmd.GetReason(),
				ResolvedByClientId: client.ID,
			},
		},
	}

	seq, err := a.persistAndFanout(ctx, "approval_resolved", frame, nil, nil)
	if err != nil {
		return nil, mapDomainError(err)
	}

	if a.noticeBus != nil {
		a.noticeBus.PublishApprovalResolved(&corev1.ApprovalResolvedNotice{
			SessionId:          a.sessionID,
			ApprovalId:         cmd.GetApprovalId(),
			Decision:           cmd.GetDecision(),
			ResolvedByClientId: client.ID,
		})
	}

	if a.harness != nil {
		if err := a.harness.ResolveApproval(ctx, cmd.GetApprovalId(), decision); err != nil {
			return nil, mapDomainError(err)
		}
	}

	a.idemp.Put(cmdID, cmdAckRecord{
		seq:                seq,
		turnID:             turnID,
		message:            "approval resolved",
		resolvedByClientID: client.ID,
	})
	return &corev1.SendSessionCommandResponse{
		Status:             corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
		Seq:                seq,
		TurnId:             turnID,
		Message:            "approval resolved",
		ResolvedByClientId: client.ID,
	}, nil
}

func (a *SessionActor) handleSlashCommand(ctx context.Context, cmdID string, _ ClientIdentity, cmd *corev1.SlashCommand) (*corev1.SendSessionCommandResponse, error) {
	if cmd == nil {
		return nil, status.Error(codes.InvalidArgument, "slash_command is required")
	}
	name := strings.ToLower(strings.TrimSpace(cmd.GetName()))
	if name == "" && cmd.GetRawInput() != "" {
		fields := strings.Fields(cmd.GetRawInput())
		if len(fields) > 0 {
			name = strings.ToLower(fields[0])
		}
	}
	if !strings.HasPrefix(name, "/") {
		name = "/" + name
	}

	caps := a.capabilities()
	var output string
	isErr := false

	switch name {
	case "/undo", "/redo":
		if !caps.GetSupportsCheckpointUndo() {
			return nil, status.Errorf(codes.Unimplemented, "harness %s does not support %s", a.session.HarnessKind.String(), name)
		}
		output = fmt.Sprintf("command %s acknowledged (undo_count=%d)", name, a.session.UndoCount)
	case "/help":
		var cmds []string
		for _, info := range ListSlashCommandsForCapabilities(caps) {
			if info.Available {
				cmds = append(cmds, fmt.Sprintf("%s - %s", info.Name, info.Description))
			}
		}
		output = "Available commands:\n" + strings.Join(cmds, "\n")
	case "/status":
		output = fmt.Sprintf(
			"session=%s harness=%s status=%s latest_seq=%d model=%s/%s cwd=%s",
			a.sessionID,
			a.session.HarnessKind.String(),
			a.session.TurnStatus.String(),
			a.session.LatestSeq,
			a.session.ModelProvider,
			a.session.ModelID,
			a.session.EffectiveCWD,
		)
	case "/cost":
		u := a.session.Usage
		output = fmt.Sprintf(
			"tokens: input=%d output=%d cache_read=%d cache_write=%d cost=$%.6f",
			u.InputTokens, u.OutputTokens, u.CacheReadTokens, u.CacheWriteTokens, u.CostUSD,
		)
	case "/clear":
		output = "conversation view cleared"
	default:
		isErr = true
		output = fmt.Sprintf("unknown slash command: %s", name)
	}

	nowMs := time.Now().UnixMilli()
	frame := &corev1.SessionServerFrame{
		SessionId:       a.sessionID,
		TimestampUnixMs: nowMs,
		TurnId:          a.session.ActiveTurnID,
		Event: &corev1.SessionServerFrame_SlashCommandOutput{
			SlashCommandOutput: &corev1.SlashCommandOutputEvent{
				Command:   name,
				Output:    output,
				IsError:   isErr,
				UndoCount: a.session.UndoCount,
			},
		},
	}

	seq, err := a.persistAndFanout(ctx, "slash_command_output", frame, nil, nil)
	if err != nil {
		return nil, mapDomainError(err)
	}

	a.idemp.Put(cmdID, cmdAckRecord{
		seq:     seq,
		turnID:  a.session.ActiveTurnID,
		message: output,
	})
	return &corev1.SendSessionCommandResponse{
		Status:  corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
		Seq:     seq,
		TurnId:  a.session.ActiveTurnID,
		Message: output,
	}, nil
}

func (a *SessionActor) handleHarnessEvent(ev contracts.CanonicalEvent) {
	ctx := context.Background()
	nowMs := ev.TimestampUnixMs
	if nowMs == 0 {
		nowMs = time.Now().UnixMilli()
	}
	turnID := ev.TurnID
	if turnID == "" {
		turnID = a.session.ActiveTurnID
	}
	if ev.ExternalSessionID != "" {
		a.session.ExternalSessionID = ev.ExternalSessionID
	}

	switch ev.Kind {
	case contracts.CanonicalEventTextDelta:
		a.acc.text.WriteString(ev.TextDelta)
		frame := &corev1.SessionServerFrame{
			SessionId:       a.sessionID,
			TimestampUnixMs: nowMs,
			TurnId:          turnID,
			Event: &corev1.SessionServerFrame_TextDelta{
				TextDelta: &corev1.TextDeltaEvent{
					ItemId: ev.ItemID,
					Delta:  ev.TextDelta,
				},
			},
		}
		_, _ = a.persistAndFanout(ctx, "text_delta", frame, nil, nil)

	case contracts.CanonicalEventThinkingDelta:
		a.acc.thinking.WriteString(ev.ThinkingDelta)
		frame := &corev1.SessionServerFrame{
			SessionId:       a.sessionID,
			TimestampUnixMs: nowMs,
			TurnId:          turnID,
			Event: &corev1.SessionServerFrame_ThinkingDelta{
				ThinkingDelta: &corev1.ThinkingDeltaEvent{
					ItemId: ev.ItemID,
					Delta:  ev.ThinkingDelta,
				},
			},
		}
		_, _ = a.persistAndFanout(ctx, "thinking_delta", frame, nil, nil)

	case contracts.CanonicalEventToolCallStarted:
		a.acc.flushProse()
		a.acc.blocks = append(a.acc.blocks, &corev1.ContentBlock{
			Block: &corev1.ContentBlock_ToolUse{
				ToolUse: &corev1.ToolUseContentBlock{
					ToolCallId: ev.ToolCallID,
					ToolName:   ev.ToolName,
					InputJson:  ev.InputJSON,
				},
			},
		})
		frame := &corev1.SessionServerFrame{
			SessionId:       a.sessionID,
			TimestampUnixMs: nowMs,
			TurnId:          turnID,
			Event: &corev1.SessionServerFrame_ToolCallStarted{
				ToolCallStarted: &corev1.ToolCallStartedEvent{
					ToolCallId: ev.ToolCallID,
					ToolName:   ev.ToolName,
					InputJson:  ev.InputJSON,
				},
			},
		}
		_, _ = a.persistAndFanout(ctx, "tool_call_started", frame, nil, nil)

	case contracts.CanonicalEventToolCallDelta:
		frame := &corev1.SessionServerFrame{
			SessionId:       a.sessionID,
			TimestampUnixMs: nowMs,
			TurnId:          turnID,
			Event: &corev1.SessionServerFrame_ToolCallDelta{
				ToolCallDelta: &corev1.ToolCallDeltaEvent{
					ToolCallId:  ev.ToolCallID,
					ToolName:    ev.ToolName,
					OutputDelta: ev.OutputDelta,
					IsStderr:    ev.IsStderr,
				},
			},
		}
		_, _ = a.persistAndFanout(ctx, "tool_call_delta", frame, nil, nil)

	case contracts.CanonicalEventToolCallCompleted:
		a.acc.flushProse()
		a.acc.blocks = append(a.acc.blocks, &corev1.ContentBlock{
			Block: &corev1.ContentBlock_ToolResult{
				ToolResult: &corev1.ToolResultContentBlock{
					ToolCallId: ev.ToolCallID,
					ToolName:   ev.ToolName,
					Output:     ev.Output,
					IsError:    ev.IsError,
				},
			},
		})
		frame := &corev1.SessionServerFrame{
			SessionId:       a.sessionID,
			TimestampUnixMs: nowMs,
			TurnId:          turnID,
			Event: &corev1.SessionServerFrame_ToolCallCompleted{
				ToolCallCompleted: &corev1.ToolCallCompletedEvent{
					ToolCallId: ev.ToolCallID,
					ToolName:   ev.ToolName,
					Output:     ev.Output,
					IsError:    ev.IsError,
					DurationMs: ev.DurationMs,
				},
			},
		}
		_, _ = a.persistAndFanout(ctx, "tool_call_completed", frame, nil, nil)

	case contracts.CanonicalEventApprovalRequested:
		approvalID := ev.ApprovalID
		if approvalID == "" {
			approvalID = "apr_" + uuid.NewString()
		}
		rec := &contracts.ApprovalRecord{
			ApprovalID:      approvalID,
			SessionID:       a.sessionID,
			TurnID:          turnID,
			ToolCallID:      ev.ToolCallID,
			ToolName:        ev.ToolName,
			InputJSON:       ev.InputJSON,
			Reason:          ev.ApprovalReason,
			SupportsRewrite: ev.SupportsRewrite,
			Status:          "pending",
			CreatedUnixMs:   nowMs,
		}
		if a.approvals != nil {
			_ = a.approvals.Register(ctx, rec)
		}
		frame := &corev1.SessionServerFrame{
			SessionId:       a.sessionID,
			TimestampUnixMs: nowMs,
			TurnId:          turnID,
			Event: &corev1.SessionServerFrame_ApprovalRequested{
				ApprovalRequested: &corev1.ApprovalRequestedEvent{
					Approval: rec.ToPendingProto(),
				},
			},
		}
		_, _ = a.persistAndFanout(ctx, "approval_requested", frame, nil, nil)
		if a.noticeBus != nil {
			a.noticeBus.PublishApprovalPending(&corev1.ApprovalPendingNotice{
				SessionId:  a.sessionID,
				ApprovalId: approvalID,
				ToolCallId: ev.ToolCallID,
				ToolName:   ev.ToolName,
				Summary:    ev.ApprovalReason,
			})
		}

	case contracts.CanonicalEventUsageUpdated:
		var turnUsage contracts.UsageTotals
		if ev.Usage != nil {
			turnUsage = *ev.Usage
			a.session.Usage.InputTokens += turnUsage.InputTokens
			a.session.Usage.OutputTokens += turnUsage.OutputTokens
			a.session.Usage.CacheReadTokens += turnUsage.CacheReadTokens
			a.session.Usage.CacheWriteTokens += turnUsage.CacheWriteTokens
			a.session.Usage.CostUSD += turnUsage.CostUSD
		}
		frame := &corev1.SessionServerFrame{
			SessionId:       a.sessionID,
			TimestampUnixMs: nowMs,
			TurnId:          turnID,
			Event: &corev1.SessionServerFrame_UsageUpdated{
				UsageUpdated: &corev1.UsageUpdatedEvent{
					TurnUsage:    turnUsage.ToProto(),
					SessionTotal: a.session.Usage.ToProto(),
				},
			},
		}
		_, _ = a.persistAndFanout(ctx, "usage_updated", frame, nil, &contracts.SessionStatusUpdate{
			UsageDelta:    ev.Usage,
			UpdatedUnixMs: nowMs,
		})

	case contracts.CanonicalEventTurnSettled:
		finalStatus := ev.TurnStatus
		if finalStatus == corev1.TurnStatus_TURN_STATUS_UNSPECIFIED {
			finalStatus = corev1.TurnStatus_TURN_STATUS_COMPLETED
		}
		var turnUsageProto *corev1.UsageMetrics
		if ev.Usage != nil {
			turnUsageProto = ev.Usage.ToProto()
		}
		if ev.UndoCount > 0 {
			a.session.UndoCount = ev.UndoCount
		}
		emptyTurn := ""
		undoCount := a.session.UndoCount
		statusUpd := &contracts.SessionStatusUpdate{
			ActiveTurnID:  &emptyTurn,
			TurnStatus:    &finalStatus,
			UndoCount:     &undoCount,
			UsageDelta:    ev.Usage,
			UpdatedUnixMs: nowMs,
		}
		if a.session.ExternalSessionID != "" {
			extID := a.session.ExternalSessionID
			statusUpd.ExternalSessionID = &extID
		}

		assistantMsg := a.acc.finalize(a.sessionID, a.session.LatestSeq+1, nowMs)
		frame := &corev1.SessionServerFrame{
			SessionId:       a.sessionID,
			TimestampUnixMs: nowMs,
			TurnId:          turnID,
			Event: &corev1.SessionServerFrame_TurnSettled{
				TurnSettled: &corev1.TurnSettledEvent{
					Status:       finalStatus,
					ErrorMessage: ev.ErrorMessage,
					TurnUsage:    turnUsageProto,
					UndoCount:    a.session.UndoCount,
				},
			},
		}
		seq, _ := a.persistAndFanout(ctx, "turn_settled", frame, assistantMsg, statusUpd)
		a.session.ActiveTurnID = ""
		a.session.TurnStatus = finalStatus
		a.session.UpdatedUnixMs = nowMs

		if a.noticeBus != nil {
			a.noticeBus.PublishSessionChanged(&corev1.SessionChangedNotice{
				SessionId:  a.sessionID,
				Action:     "turn_settled",
				Title:      a.session.Title,
				TurnStatus: finalStatus,
				LatestSeq:  seq,
			})
		}

	case contracts.CanonicalEventSystemNotice:
		frame := &corev1.SessionServerFrame{
			SessionId:       a.sessionID,
			TimestampUnixMs: nowMs,
			TurnId:          turnID,
			Event: &corev1.SessionServerFrame_SystemNotice{
				SystemNotice: &corev1.SystemNoticeEvent{
					Level:   ev.NoticeLevel,
					Code:    ev.NoticeCode,
					Message: ev.NoticeMessage,
				},
			},
		}
		_, _ = a.persistAndFanout(ctx, "system_notice", frame, nil, nil)
	}
}

func (a *SessionActor) persistAndFanout(
	ctx context.Context,
	eventType string,
	frame *corev1.SessionServerFrame,
	msg *contracts.StoredMessage,
	statusUpdate *contracts.SessionStatusUpdate,
) (uint64, error) {
	var seq uint64
	if a.store != nil {
		payloadBytes, _ := proto.Marshal(frame)
		var err error
		seq, err = a.store.AppendEventTx(ctx, a.sessionID, &contracts.StoredEvent{
			SessionID:       a.sessionID,
			TurnID:          frame.GetTurnId(),
			EventType:       eventType,
			TimestampUnixMs: frame.GetTimestampUnixMs(),
			Frame:           frame,
			PayloadBytes:    payloadBytes,
		}, msg, statusUpdate)
		if err != nil {
			return 0, err
		}
	} else {
		seq = a.session.LatestSeq + 1
	}

	frame.Seq = seq
	a.session.LatestSeq = seq
	if frame.GetTimestampUnixMs() > 0 {
		a.session.UpdatedUnixMs = frame.GetTimestampUnixMs()
	}
	a.recordAndFanout(frame)
	return seq, nil
}

func (a *SessionActor) recordAndFanout(frame *corev1.SessionServerFrame) {
	a.ring.Push(frame)
	earliest := a.ring.EarliestSeq()

	for id, sub := range a.subs {
		if sub.closed.Load() {
			delete(a.subs, id)
			continue
		}
		select {
		case sub.ch <- frame:
			sub.lastQueuedSeq = frame.GetSeq()
		default:
			// Slow consumer exceeded bounded 256-frame buffer: circuit-break this stream only.
			sub.triggerGap(&corev1.StreamGapEvent{
				RequestedAfterSeq:    sub.lastQueuedSeq,
				EarliestAvailableSeq: earliest,
				LatestSeq:            frame.GetSeq(),
				Reason:               "slow_consumer_buffer_overflow",
			})
			delete(a.subs, id)
		}
	}
}

func storedEventToFrame(ev *contracts.StoredEvent) *corev1.SessionServerFrame {
	if ev == nil {
		return nil
	}
	if ev.Frame != nil {
		cp, ok := proto.Clone(ev.Frame).(*corev1.SessionServerFrame)
		if ok {
			if cp.Seq == 0 {
				cp.Seq = ev.Seq
			}
			return cp
		}
	}
	if len(ev.PayloadBytes) > 0 {
		var f corev1.SessionServerFrame
		if err := proto.Unmarshal(ev.PayloadBytes, &f); err == nil {
			if f.Seq == 0 {
				f.Seq = ev.Seq
			}
			return &f
		}
	}
	return nil
}

// ListSlashCommandsForCapabilities returns built-in slash commands filtered honestly
// by the session's HarnessCapabilities.
func ListSlashCommandsForCapabilities(caps *corev1.HarnessCapabilities) []*corev1.SlashCommandInfo {
	supportsUndo := caps != nil && caps.GetSupportsCheckpointUndo()
	undoReason := ""
	if !supportsUndo {
		undoReason = "not supported by active harness"
	}
	return []*corev1.SlashCommandInfo{
		{Name: "/help", Description: "Show available commands", Usage: "/help", Available: true},
		{Name: "/status", Description: "Show session status", Usage: "/status", Available: true},
		{Name: "/cost", Description: "Show cumulative token usage and cost", Usage: "/cost", Available: true},
		{Name: "/clear", Description: "Clear active view", Usage: "/clear", Available: true},
		{Name: "/undo", Description: "Revert last checkpoint", Usage: "/undo", Available: supportsUndo, UnavailableReason: undoReason},
		{Name: "/redo", Description: "Reapply reverted checkpoint", Usage: "/redo", Available: supportsUndo, UnavailableReason: undoReason},
	}
}
