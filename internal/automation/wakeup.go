package automation

// Wakeup 提供面向调度 Worker 的非阻塞合并唤醒信号。
// 多个并发事件源（手动执行、Git 分支更新、Webhook 入箱）同时调用 Trigger 时，
// 仅保留 1 个未消费唤醒令牌，避免阻塞调用方或积压无意义的重复核对。
type Wakeup struct {
	ch chan struct{}
}

// NewWakeup 创建一个缓冲容量为 1 的合并唤醒器。
func NewWakeup() *Wakeup {
	return &Wakeup{
		ch: make(chan struct{}, 1),
	}
}

// Trigger 以非阻塞方式投递一次唤醒信号；若已有未消费信号或接收者为空则安全忽略。
func (w *Wakeup) Trigger() {
	if w == nil || w.ch == nil {
		return
	}
	select {
	case w.ch <- struct{}{}:
	default:
	}
}

// C 返回供调度 Worker 在 select 中监听的只读唤醒通道；接收者为空时返回 nil。
func (w *Wakeup) C() <-chan struct{} {
	if w == nil {
		return nil
	}
	return w.ch
}
