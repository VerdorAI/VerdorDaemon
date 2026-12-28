package daemon

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/google/uuid"
)

// 会话 Actor 的命令幂等窗口、内存帧环形缓冲、订阅通道容量及心跳间隔常量。
const (
	IdempotencyTableCapacity        = 1024             // 单个会话在内存中保留的最近 client_cmd_id 幂等记录上限
	FrameRingCapacity               = 2048             // 单个会话在内存中保留的最近有序 SessionServerFrame 帧上限
	SessionSubscriberQueueSize      = 1024             // 单个订阅流的有界帧缓冲队列默认长度（BUG 0099 提升背压容忍度）
	DefaultSessionHeartbeatInterval = 25 * time.Second // WatchSession 流默认应用层心跳周期
)

// ==============================
// 私有缓冲结构与 Actor 消息信封
// ==============================

type cmdAckRecord struct {
	manageID            string // 单条管理命令绑定目标、动作及调用方，不能与清空队列复用
	manageClient        ClientIdentity
	seq                 uint64                   // 该命令初次执行分配到的单调序列号
	turnID              string                   // 该命令关联的回合 ID
	message             string                   // 确认响应中的描述信息
	resolvedByClientID  string                   // 审批裁决类命令记录的胜出客户端标识
	clearedSteering     []string                 // ClearQueue 清除并返还的引导队列原文
	clearedFollowUp     []string                 // ClearQueue 清除并返还的追问队列原文
	restoredAttachments []*corev1.TurnAttachment // 撤回单条或清空队列时返还的原始附件载荷
	operationID         string
	deliveryID          string
	disposition         corev1.DeliveryDisposition
	operationState      corev1.CommandOperationState
	stateRevision       uint64
	approvalExecution   *corev1.ApprovalExecution
}

// idempotencyTable 是定长 FIFO 淘汰的幂等命令确认缓存表，保留最近 N 个 client_cmd_id 映射。
type idempotencyTable struct {
	cap   int                     // 最大缓存条数上限
	order []string                // 环形记录插入键顺序，用于在满容量时淘汰最老记录
	head  int                     // 当前最老记录在 order 中的下标
	count int                     // 当前已存储记录数量
	items map[string]cmdAckRecord // 按 client_cmd_id 索引的确认记录表
}

func newIdempotencyTable(capacity int) *idempotencyTable {
	if capacity <= 0 {
		capacity = IdempotencyTableCapacity
	}
	// BUG 0202: 懒分配底层切片与映射，避免只读休眠恢复历史会话时预分配 1,024 槽位浪费堆内存。
	return &idempotencyTable{
		cap: capacity,
	}
}

// Get 按 client_cmd_id 查询已缓存的命令确认回执；未命中时返回零值与 false。
func (t *idempotencyTable) Get(cmdID string) (cmdAckRecord, bool) {
	if cmdID == "" || len(t.items) == 0 {
		return cmdAckRecord{}, false
	}
	rec, ok := t.items[cmdID]
	return rec, ok
}

// Put 将命令确认回执写入有界环形幂等表；满容时淘汰最早记录，并按需懒分配底层存储。
func (t *idempotencyTable) Put(cmdID string, rec cmdAckRecord) {
	if cmdID == "" {
		return
	}
	if t.items == nil {
		t.items = make(map[string]cmdAckRecord, min(t.cap, 16))
		t.order = make([]string, t.cap)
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

// frameRing 是保留最近有序会话帧的有界环形缓冲区，用于断线快速内存重放。
type frameRing struct {
	cap   int                          // 环形缓冲区最大帧容量
	buf   []*corev1.SessionServerFrame // 底层定长帧存储切片
	head  int                          // 最早帧在 buf 中的下标
	count int                          // 当前有效帧数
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

// Push 向环形缓冲区追加一条有序会话帧；满容时覆写最早槽位。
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

// Reset 清空环形缓冲中的所有历史帧指针以便 Go GC 及时回收大体积工具输出与文本帧（BUG 0202）。
func (r *frameRing) Reset() {
	if r == nil || r.count == 0 {
		return
	}
	clear(r.buf)
	r.head = 0
	r.count = 0
}

// EarliestSeq 返回缓冲区当前保留的最早帧序列号；缓冲为空时返回 0。
func (r *frameRing) EarliestSeq() uint64 {
	if r.count == 0 {
		return 0
	}
	return r.buf[r.head].GetSeq()
}

// LatestSeq 返回缓冲区当前保留的最新帧序列号；缓冲为空时返回 0。
func (r *frameRing) LatestSeq() uint64 {
	if r.count == 0 {
		return 0
	}
	idx := (r.head + r.count - 1) % r.cap
	return r.buf[idx].GetSeq()
}

// SliceAfter 返回序列号严格大于 afterSeq 的内存缓存帧切片，
// 并报告内存窗口是否完整覆盖 (afterSeq, latestSeq] 区间而不出现断点。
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
	id            uint64                          // 订阅者唯一递增标识
	client        ClientIdentity                  // 客户端身份信息
	ch            chan *corev1.SessionServerFrame // 面向流写协程的有界输出帧通道
	gapCh         chan *corev1.StreamGapEvent     // 慢消费者断路时投递流缺口事件的通道
	lastQueuedSeq uint64                          // 最后成功入队的帧序列号，用于填充缺口事件起点
	closed        atomic.Bool                     // 标记订阅者是否已经退出清理
	gapOnce       sync.Once                       // 保证缺口断路事件仅触发一次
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
	ctx    context.Context                   // 调用方上下文
	req    *corev1.SendSessionCommandRequest // 待执行的控制指令请求
	client ClientIdentity                    // 调用方客户端身份
	respCh chan commandResult                // Actor 返回指令执行结果的单缓冲通道
}

type commandResult struct {
	resp *corev1.SendSessionCommandResponse // 命令确认响应
	err  error                              // 映射后的领域或 gRPC 错误
}

type attachRequest struct {
	ctx      context.Context   // 订阅流上下文
	afterSeq uint64            // 客户端请求从该序列号之后增量重放
	client   ClientIdentity    // 订阅客户端身份
	respCh   chan attachResult // Actor 返回附着快照与重放帧的通道
}

type attachResult struct {
	sub                  *sessionSubscriber           // 新建并注册的订阅者句柄
	attached             *corev1.WatchAttachedEvent   // 附着成功握手事件
	replay               []*corev1.SessionServerFrame // 需在进入实时循环前重放的有序历史帧
	gap                  *corev1.StreamGapEvent       // 若重放窗口存在不可恢复缺口则返回该事件
	needsStoreReplay     bool                         // 环形缓冲未命中时，移交 WatchSession 流协程异步查 SQLite 重放（BUG 0108）
	storeReplayAfterSeq  uint64                       // 需从 SQLite 重放的起始序号（不含）
	storeReplayLatestSeq uint64                       // 附着瞬间会话最新序号快照
	storeReplayEarliest  uint64                       // 内存环形缓冲最早序号快照（兜底 gap 提示）
	sessionWritable      bool                         // 附着瞬间会话是否可写（用于 WatchSession 协程校准 session_tasks.CanRequestAgentStop）
	err                  error                        // 重放查询过程中的非预期错误
}

type detachRequest struct {
	subID uint64 // 待从订阅集合移除的订阅者 ID
}

// turnAccumulator 在单个回合内顺序归并流式文本块、思考块与工具调用块，并在回合结算时落库为 Assistant 消息。
type turnAccumulator struct {
	turnID      string                 // 当前正在累积的回合 ID
	thinking    strings.Builder        // 当前连续思考文本增量缓存
	text        strings.Builder        // 当前连续正文文本增量缓存
	blocks      []*corev1.ContentBlock // 已分段固化的内容块列表
	finished         map[string]bool          // 本轮已完成的工具复合键，拒绝迟到的开始帧
	lastEventMs      int64                    // 当前缓冲段最后一次收到模型输出/工具事件的毫秒时间戳
	lastFinalizedMsg *contracts.StoredMessage // 最近一次 finalize 产出的助手消息引用，供 TurnSettled 后微秒级迟到的富化帧回填落盘（BUG 0204 #5a）
}

func (a *turnAccumulator) reset(turnID string) {
	a.turnID = turnID
	a.thinking.Reset()
	a.text.Reset()
	a.blocks = nil
	a.lastEventMs = 0
	a.lastFinalizedMsg = nil
	clear(a.finished)
}

func (a *turnAccumulator) noteEventTime(tsMs int64) {
	if tsMs > a.lastEventMs {
		a.lastEventMs = tsMs
	}
}

func (a *turnAccumulator) hasPendingContent() bool {
	return a.thinking.Len() > 0 || a.text.Len() > 0 || len(a.blocks) > 0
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

// snapshot 在不清空累积器内部状态的前提下组装当前回合的助手收尾消息快照，
// 供单事务原子热交接在持久化提交前构造载荷，确保事务失败时不丢失已累积正文（BUG 0195 Q-02）。
func (a *turnAccumulator) snapshot(sessionID string, seq uint64, tsMs int64) *contracts.StoredMessage {
	if !a.hasPendingContent() {
		return nil
	}
	blocks := make([]*corev1.ContentBlock, 0, len(a.blocks)+2)
	blocks = append(blocks, a.blocks...)
	if a.thinking.Len() > 0 {
		blocks = append(blocks, &corev1.ContentBlock{
			Block: &corev1.ContentBlock_Thinking{
				Thinking: &corev1.ThinkingContentBlock{Thinking: a.thinking.String()},
			},
		})
	}
	if a.text.Len() > 0 {
		blocks = append(blocks, &corev1.ContentBlock{
			Block: &corev1.ContentBlock_Text{
				Text: &corev1.TextContentBlock{Text: a.text.String()},
			},
		})
	}
	if len(blocks) == 0 {
		return nil
	}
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

func (a *turnAccumulator) finalize(sessionID string, seq uint64, tsMs int64) *contracts.StoredMessage {
	a.flushProse()
	if len(a.blocks) == 0 {
		return nil
	}
	blocks := a.blocks
	a.blocks = nil
	a.lastEventMs = 0
	msg := &contracts.StoredMessage{
		MessageID:     "msg_" + uuid.NewString(),
		SessionID:     sessionID,
		TurnID:        a.turnID,
		Role:          corev1.MessageRole_MESSAGE_ROLE_ASSISTANT,
		Blocks:        blocks,
		Seq:           seq,
		CreatedUnixMs: tsMs,
	}
	a.lastFinalizedMsg = msg
	return msg
}
