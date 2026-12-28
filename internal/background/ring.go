package background

import "sync"

// PTY 输出环形缓冲区的容量边界与默认值（单位：字节）。
const (
	MinRingBufferBytes     = 1 * 1024 * 1024 // 单个 PTY 环形缓冲区允许的最小容量（1 MiB）
	DefaultRingBufferBytes = 2 * 1024 * 1024 // 单个 PTY 环形缓冲区的默认容量（2 MiB）
	MaxRingBufferBytes     = 4 * 1024 * 1024 // 单个 PTY 环形缓冲区允许的最大容量（4 MiB）
)

// ByteRingBuffer 是记录累计写入偏移量的有界字节环形缓冲区。
//
// 它按写入顺序保留最近不超过容量上限的 PTY 输出字节，
// 使断线重连或新附着的订阅者能够基于任意累计偏移量 afterOffset 增量重放输出。
// 所有导出方法均通过读写锁保障并发安全。
type ByteRingBuffer struct {
	mu          sync.RWMutex // 保护环形缓冲区内部状态与偏移量的读写锁
	buf         []byte       // 底层字节存储切片（Compact 缩容后再次写入可按需扩容回 maxCapacity）
	capacity    int          // 当前底层切片容量
	maxCapacity int          // 创建时约定的最大可保留字节数上限（Compact 绝不清零）
	start       int          // 当前最早保留字节在 buf 中的起始索引
	size        int          // 当前缓冲区内有效字节数（不超过 capacity）
	totalOffset uint64       // 累计写入的总字节数（单调递增）
}

// NewByteRingBuffer 创建指定字节容量的 [ByteRingBuffer] 实例。
//
// 若 capacity 小于等于 0，则自动回退为 [DefaultRingBufferBytes]。
func NewByteRingBuffer(capacity int) *ByteRingBuffer {
	if capacity <= 0 {
		capacity = DefaultRingBufferBytes
	}
	return &ByteRingBuffer{
		buf:         make([]byte, capacity),
		capacity:    capacity,
		maxCapacity: capacity,
	}
}

// Write 将字节切片 p 追加写入环形缓冲区，并返回更新后的累计结束偏移量。
//
// 当待写入内容导致累计字节数超出缓冲区容量时，最早的字节会被覆盖；
// 若单次传入切片长度大于等于缓冲区容量，则仅保留末尾的 capacity 字节。
// 当 len(p) == 0 时不修改缓冲区，仅返回当前累计偏移量。
func (r *ByteRingBuffer) Write(p []byte) uint64 {
	if len(p) == 0 {
		r.mu.RLock()
		defer r.mu.RUnlock()
		return r.totalOffset
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	r.totalOffset += uint64(len(p))

	// 兼容零值/结构体字面量初始化：maxCapacity 未显式设置时回退到当前 capacity。
	maxCap := r.maxCapacity
	if maxCap <= 0 {
		maxCap = r.capacity
	}
	if maxCap <= 0 {
		return r.totalOffset
	}

	// 若此前经 Compact 缩容导致当前 capacity < maxCap，且新写入超出缩容后容量（含空环 buf==nil/capacity==0），
	// 按需扩容至 [min(max(r.size+len(p), 64KiB), maxCap)] 并保序拷贝既有字节，消除空环缩容后黑洞吞字节。
	if r.capacity < maxCap && (len(r.buf) == 0 || r.capacity <= 0 || r.size+len(p) > r.capacity) {
		targetCap := min(max(r.size+len(p), exitedTaskRingKeepBytes), maxCap)
		grown := make([]byte, targetCap)
		if r.size > 0 && r.capacity > 0 && len(r.buf) > 0 {
			firstPart := min(r.size, r.capacity-r.start)
			copy(grown, r.buf[r.start:r.start+firstPart])
			if remaining := r.size - firstPart; remaining > 0 {
				copy(grown[firstPart:], r.buf[:remaining])
			}
		}
		r.buf = grown
		r.capacity = targetCap
		r.start = 0
	}

	if r.capacity <= 0 || len(r.buf) == 0 {
		return r.totalOffset
	}

	// 单次写入长度达到或超过容量上限时，直接保留末尾 capacity 字节即可。
	if len(p) >= r.capacity {
		tail := p[len(p)-r.capacity:]
		copy(r.buf, tail)
		r.start = 0
		r.size = r.capacity
		return r.totalOffset
	}

	writePos := (r.start + r.size) % r.capacity
	firstPart := min(len(p), r.capacity-writePos)
	copy(r.buf[writePos:], p[:firstPart])
	if remaining := len(p) - firstPart; remaining > 0 {
		copy(r.buf[0:], p[firstPart:])
	}

	overflow := r.size + len(p) - r.capacity
	if overflow > 0 {
		r.start = (r.start + overflow) % r.capacity
		r.size = r.capacity
	} else {
		r.size += len(p)
	}
	return r.totalOffset
}

// LatestOffset 返回自缓冲区创建以来累计写入的总字节数。
func (r *ByteRingBuffer) LatestOffset() uint64 {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.totalOffset
}

// ReadSince 复制并返回严格位于 afterOffset 之后且仍保留在缓冲区中的字节数据。
//
// 返回值依次为数据副本、读取截止的累计偏移量 endOffset，以及是否发生截断的标识 truncated。
// 若 afterOffset 大于等于当前累计偏移量，返回 (nil, endOffset, false)；
// 若 afterOffset 早于缓冲区当前保留的最早字节偏移量，则从最早保留字节开始返回，并将 truncated 置为 true。
func (r *ByteRingBuffer) ReadSince(afterOffset uint64) ([]byte, uint64, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	earliest := r.totalOffset - uint64(r.size)
	if afterOffset >= r.totalOffset {
		return nil, r.totalOffset, false
	}

	truncated := false
	readFrom := afterOffset
	if readFrom < earliest {
		readFrom = earliest
		truncated = true
	}

	skip := int(readFrom - earliest)
	count := r.size - skip
	if count <= 0 || r.capacity <= 0 || len(r.buf) == 0 {
		return nil, r.totalOffset, truncated
	}

	out := make([]byte, count)
	begin := (r.start + skip) % r.capacity
	firstPart := min(count, r.capacity-begin)
	copy(out, r.buf[begin:begin+firstPart])
	if remaining := count - firstPart; remaining > 0 {
		copy(out[firstPart:], r.buf[:remaining])
	}
	return out, r.totalOffset, truncated
}

// Compact 将底层缓冲区缩容为仅保留末尾不超过 maxKeep 字节的紧凑切片，
// 严格保持 totalOffset 单调性、maxCapacity 上限与 ReadSince 语义不变，
// 立即向 Go GC 归还终态任务的多余环形缓冲堆内存；若后续再次写入，Write 会按需扩容至 maxCapacity（BUG 0202）。
func (r *ByteRingBuffer) Compact(maxKeep int) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	if maxKeep <= 0 || r.size <= 0 || len(r.buf) == 0 || r.capacity <= 0 {
		r.buf = nil
		r.capacity = 0
		r.start = 0
		r.size = 0
		return
	}
	keep := min(r.size, maxKeep)
	if len(r.buf) == keep && cap(r.buf) == keep && r.capacity == keep && r.start == 0 {
		return
	}
	skip := r.size - keep
	compact := make([]byte, keep)
	begin := (r.start + skip) % r.capacity
	firstPart := min(keep, r.capacity-begin)
	copy(compact, r.buf[begin:begin+firstPart])
	if remaining := keep - firstPart; remaining > 0 {
		copy(compact[firstPart:], r.buf[:remaining])
	}
	r.buf = compact
	r.capacity = keep
	r.start = 0
	r.size = keep
}

// setInitialOffset 在从持久化存储回载历史任务槽位时初始化累计逻辑偏移量，
// 保持内存环形缓冲与磁盘滚存日志的逻辑偏移 1:1 对齐。
func (r *ByteRingBuffer) setInitialOffset(offset uint64) {
	if r == nil || offset == 0 {
		return
	}
	r.mu.Lock()
	if r.totalOffset < offset && r.size == 0 {
		r.totalOffset = offset
	}
	r.mu.Unlock()
}
