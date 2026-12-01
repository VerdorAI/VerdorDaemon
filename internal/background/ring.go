package background

import "sync"

const (
	// MinRingBufferBytes is the lower bound of a PTY output ring buffer (1 MiB).
	MinRingBufferBytes = 1 * 1024 * 1024
	// DefaultRingBufferBytes is the default capacity of a PTY output ring buffer (2 MiB).
	DefaultRingBufferBytes = 2 * 1024 * 1024
	// MaxRingBufferBytes is the upper bound of a PTY output ring buffer (4 MiB).
	MaxRingBufferBytes = 4 * 1024 * 1024
)

// ByteRingBuffer is a bounded circular byte buffer that tracks cumulative byte
// offsets so subscribers can replay PTY output from an arbitrary afterOffset.
type ByteRingBuffer struct {
	mu          sync.RWMutex
	buf         []byte
	capacity    int
	start       int    // index of oldest byte in buf
	size        int    // valid bytes currently stored (<= capacity)
	totalOffset uint64 // total bytes ever written
}

// NewByteRingBuffer creates a ByteRingBuffer with the given byte capacity.
func NewByteRingBuffer(capacity int) *ByteRingBuffer {
	if capacity <= 0 {
		capacity = DefaultRingBufferBytes
	}
	return &ByteRingBuffer{
		buf:      make([]byte, capacity),
		capacity: capacity,
	}
}

// Write appends p into the circular buffer, overwriting oldest bytes when full,
// and returns the new cumulative end offset.
func (r *ByteRingBuffer) Write(p []byte) uint64 {
	if len(p) == 0 {
		r.mu.RLock()
		defer r.mu.RUnlock()
		return r.totalOffset
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	r.totalOffset += uint64(len(p))

	// If incoming slice alone exceeds capacity, retain only the tail capacity bytes.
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

// LatestOffset returns the total number of bytes ever written.
func (r *ByteRingBuffer) LatestOffset() uint64 {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.totalOffset
}

// ReadSince returns a copy of buffered bytes written strictly after afterOffset.
// It returns (data, endOffset, truncated) where truncated is true if afterOffset
// fell behind the earliest retained byte in the ring.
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
	if count <= 0 {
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
