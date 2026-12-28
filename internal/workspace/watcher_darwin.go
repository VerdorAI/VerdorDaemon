//go:build darwin

package workspace

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"sync"
	"sync/atomic"

	"github.com/fsnotify/fsnotify"
	"golang.org/x/sys/unix"
)

// ==============================
// 私有 macOS 文件描述符监听
// ==============================

// fsnotify 的 kqueue 后端会按宿主路径重新枚举并打开子项。这里直接注册
// os.Root 打开的文件描述符，使目录刷新和子文件监听均保留工作区边界。
// 单实例与跨多仓全局 FD 双重预算避免多项目挂载时触及 macOS 进程 RLIMIT_NOFILE。
const (
	maxRootedKqueueFiles       = 1024
	maxGlobalRootedKqueueFiles = 4096
)

var globalRootedKqueueFiles atomic.Int64

type rootedKqueue struct {
	root      *os.Root
	queue     int
	mu        sync.Mutex
	closed    bool
	closeOnce sync.Once
	closeErr  error
	dirs      map[string]*kqueueDirectory
	files     map[uint64]kqueueEntry
	maxFiles  int
	events    chan fsnotify.Event
	errs      chan error
	stop      chan struct{}
	done      chan struct{}
}

type kqueueDirectory struct {
	file     *os.File
	children map[string]*os.File
}

type kqueueEntry struct {
	dir, name string
}

func newDirectoryWatcher(root *os.Root) (directoryWatcher, error) {
	handle, err := root.OpenRoot(".")
	if err != nil {
		return nil, err
	}
	queue, err := unix.Kqueue()
	if err != nil {
		handle.Close()
		return nil, err
	}
	unix.CloseOnExec(queue)
	w := &rootedKqueue{
		root:     handle,
		queue:    queue,
		dirs:     make(map[string]*kqueueDirectory),
		files:    make(map[uint64]kqueueEntry),
		maxFiles: maxRootedKqueueFiles,
		events:   make(chan fsnotify.Event),
		errs:     make(chan error, 1),
		stop:     make(chan struct{}),
		done:     make(chan struct{}),
	}
	wake := unix.Kevent_t{Ident: 1, Filter: unix.EVFILT_USER, Flags: unix.EV_ADD | unix.EV_CLEAR}
	if _, err := unix.Kevent(queue, []unix.Kevent_t{wake}, nil, nil); err != nil {
		unix.Close(queue)
		handle.Close()
		return nil, err
	}
	go w.run()
	return w, nil
}

// Add 在受控 os.Root 边界内为相对目录 dir 注册 kqueue 目录及常规子文件监听句柄。
func (w *rootedKqueue) Add(dir string) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return fs.ErrClosed
	}
	if w.dirs[dir] != nil {
		return nil
	}
	file, err := w.open(dir, "", true)
	if err != nil {
		return err
	}
	w.dirs[dir] = &kqueueDirectory{file: file, children: make(map[string]*os.File)}
	if _, err := w.refresh(dir); err != nil {
		w.remove(dir)
		return err
	}
	return nil
}

// Remove 移除相对目录 dir 及其全部子文件的 kqueue 监听并释放关联 FD。
func (w *rootedKqueue) Remove(dir string) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.remove(dir)
	return nil
}

// WatchList 返回当前处于监听状态的全部相对目录路径快照。
func (w *rootedKqueue) WatchList() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	dirs := make([]string, 0, len(w.dirs))
	for dir := range w.dirs {
		dirs = append(dirs, dir)
	}
	return dirs
}

// Close 基于 sync.Once 幂等关闭 kqueue 实例、唤醒事件循环并释放所有目录/文件 FD（incidents/0019）。
func (w *rootedKqueue) Close() error {
	w.closeOnce.Do(func() {
		w.mu.Lock()
		w.closed = true
		w.mu.Unlock()

		close(w.stop)
		wake := unix.Kevent_t{Ident: 1, Filter: unix.EVFILT_USER, Fflags: unix.NOTE_TRIGGER}
		var wakeErr error
		for {
			_, wakeErr = unix.Kevent(w.queue, []unix.Kevent_t{wake}, nil, nil)
			if !errors.Is(wakeErr, unix.EINTR) {
				break
			}
		}
		if wakeErr != nil {
			_ = unix.Close(w.queue)
		}
		<-w.done
		w.releaseAllDirs()
		var closeErr error
		if wakeErr == nil {
			closeErr = unix.Close(w.queue)
		}
		w.closeErr = errors.Join(wakeErr, closeErr, w.root.Close())
	})
	return w.closeErr
}

func (w *rootedKqueue) releaseAllDirs() {
	w.mu.Lock()
	defer w.mu.Unlock()
	for dir := range w.dirs {
		w.remove(dir)
	}
}

// Events 返回只读文件系统变更事件通道。
func (w *rootedKqueue) Events() <-chan fsnotify.Event { return w.events }

// Errors 返回只读监听器错误通道。
func (w *rootedKqueue) Errors() <-chan error { return w.errs }

func (w *rootedKqueue) open(dir, name string, directory bool) (*os.File, error) {
	if !directory {
		if !tryAcquireGlobalKqueueFD() {
			return nil, fs.ErrPermission
		}
	}
	file, err := w.root.OpenFile(path.Join(dir, name), os.O_RDONLY|unix.O_NONBLOCK, 0)
	if err != nil {
		if !directory {
			releaseGlobalKqueueFD()
		}
		return nil, err
	}
	info, err := file.Stat()
	if err != nil {
		file.Close()
		if !directory {
			releaseGlobalKqueueFD()
		}
		return nil, err
	}
	if directory && !info.IsDir() || !directory && !info.Mode().IsRegular() {
		file.Close()
		if !directory {
			releaseGlobalKqueueFD()
		}
		return nil, fs.ErrInvalid
	}

	id := uint64(file.Fd())
	// 不订阅 NOTE_ATTRIB：在 macOS APFS 上，即便只读执行 `git --no-optional-locks status`
	// 仍会稳定触发 `.git/index` 的 NOTE_ATTRIB（0x8），导致只读状态查询与前端刷新形成自激死循环。
	event := unix.Kevent_t{
		Ident: id, Filter: unix.EVFILT_VNODE, Flags: unix.EV_ADD | unix.EV_CLEAR,
		Fflags: unix.NOTE_WRITE | unix.NOTE_DELETE | unix.NOTE_RENAME | unix.NOTE_REVOKE,
	}
	if _, err := unix.Kevent(w.queue, []unix.Kevent_t{event}, nil, nil); err != nil {
		file.Close()
		if !directory {
			releaseGlobalKqueueFD()
		}
		return nil, fmt.Errorf("register kqueue watch: %w", err)
	}
	w.files[id] = kqueueEntry{dir: dir, name: name}
	return file, nil
}

func tryAcquireGlobalKqueueFD() bool {
	for {
		cur := globalRootedKqueueFiles.Load()
		if cur >= maxGlobalRootedKqueueFiles {
			return false
		}
		if globalRootedKqueueFiles.CompareAndSwap(cur, cur+1) {
			return true
		}
	}
}

func releaseGlobalKqueueFD() {
	for {
		cur := globalRootedKqueueFiles.Load()
		if cur <= 0 {
			return
		}
		if globalRootedKqueueFiles.CompareAndSwap(cur, cur-1) {
			return
		}
	}
}

func (w *rootedKqueue) release(file *os.File) {
	id := uint64(file.Fd())
	if entry, ok := w.files[id]; ok {
		delete(w.files, id)
		if entry.name != "" {
			releaseGlobalKqueueFD()
		}
	}
	_ = file.Close()
}

func (w *rootedKqueue) remove(dir string) {
	current := w.dirs[dir]
	if current == nil {
		return
	}
	w.release(current.file)
	for _, file := range current.children {
		w.release(file)
	}
	delete(w.dirs, dir)
}

// refresh 同步单层常规文件的监听句柄。锁由调用者持有。
func (w *rootedKqueue) refresh(dir string) ([]string, error) {
	entries, err := readWorkspaceDirectory(w.root, dir)
	if err != nil {
		return nil, err
	}
	current := w.dirs[dir]
	present := make(map[string]bool, len(entries))
	var changed []string
	for _, entry := range entries {
		if !entry.Type().IsRegular() {
			continue
		}

		name := entry.Name()
		present[name] = true
		if current.children[name] != nil {
			continue
		}
		if w.maxFiles > 0 && len(w.files) >= w.maxFiles {
			continue
		}
		file, err := w.open(dir, name, false)
		if errors.Is(err, fs.ErrNotExist) || errors.Is(err, fs.ErrInvalid) || errors.Is(err, fs.ErrPermission) {
			continue
		}
		if err != nil {
			return changed, err
		}
		current.children[name] = file
		changed = append(changed, path.Join(dir, name))
	}
	for name, file := range current.children {
		if !present[name] {
			w.release(file)
			delete(current.children, name)
			changed = append(changed, path.Join(dir, name))
		}
	}
	return changed, nil
}

func (w *rootedKqueue) run() {
	defer close(w.done)
	defer close(w.events)
	defer close(w.errs)
	// BUG 0202: 无论正常关闭还是 kevent 异常退出，都立即释放全部已打开的目录与常规文件 FD。
	defer w.releaseAllDirs()
	var events [32]unix.Kevent_t
	for {
		n, err := unix.Kevent(w.queue, nil, events[:], nil)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			w.reportError(err)
			return
		}
		for _, event := range events[:n] {
			if event.Filter == unix.EVFILT_USER {
				return
			}
			for _, name := range w.changedPaths(event) {
				select {
				case w.events <- fsnotify.Event{Name: name, Op: fsnotify.Write}:
				case <-w.stop:
					return
				}
			}
		}
	}
}

func (w *rootedKqueue) changedPaths(event unix.Kevent_t) []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	entry, ok := w.files[event.Ident]
	if !ok {
		return nil
	}
	removed := event.Fflags&(unix.NOTE_DELETE|unix.NOTE_RENAME|unix.NOTE_REVOKE) != 0
	if entry.name != "" {
		name := path.Join(entry.dir, entry.name)
		if removed {
			if dir := w.dirs[entry.dir]; dir != nil {
				if child := dir.children[entry.name]; child != nil {
					w.release(child)
					delete(dir.children, entry.name)
				}
			}
			changed, err := w.refresh(entry.dir)
			w.reportError(err)
			return append(changed, name)
		}
		return []string{name}
	}
	if removed {
		w.remove(entry.dir)
		return []string{entry.dir}
	}
	changed, err := w.refresh(entry.dir)
	w.reportError(err)
	if entry.dir == ".git" {
		return changed
	}
	return append(changed, entry.dir)
}

func (w *rootedKqueue) reportError(err error) {
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		select {
		case w.errs <- err:
		default:
		}
	}
}
