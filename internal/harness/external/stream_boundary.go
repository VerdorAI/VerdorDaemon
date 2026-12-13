package external

import "time"

// streamBoundary 由会话的轮次锁保护。stream-json 没有目标轮字段，
// 写入结果不明或等待超时后，不得让迟到的 result 结算下一轮。
type streamBoundary struct {
	attempted bool
	returned  bool
	passedID  string
	unsafe    bool
	timer     *time.Timer
}

const streamBoundaryTimeout = 15 * time.Second

func (b *streamBoundary) watch(err error, expire func()) {
	if !b.attempted {
		return
	}
	b.unsafe = err != nil
	b.timer = time.AfterFunc(streamBoundaryTimeout, expire)
}

// 在发出 usage 等可能阻塞的事件之前登记回包，避免迟到的 interrupt。
func (b *streamBoundary) result(id string, success bool) {
	b.returned = true
	if b.timer != nil {
		b.timer.Stop()
	}
	if !b.attempted && success {
		b.passedID = id
	}
}
