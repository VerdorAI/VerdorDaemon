//go:build !darwin

package workspace

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"

	"github.com/fsnotify/fsnotify"
)

// ==============================
// 私有 fsnotify 平台适配
// ==============================

type fsnotifyDirectoryWatcher struct {
	watcher   *fsnotify.Watcher
	root      *os.Root
	mu        sync.Mutex
	closed    bool
	closeOnce sync.Once
	closeErr  error
	byDir     map[string]*os.File
	byAlias   map[string]string
	events    chan fsnotify.Event
	stop      chan struct{}
	done      chan struct{}
}

func newDirectoryWatcher(root *os.Root) (directoryWatcher, error) {
	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		return nil, err
	}
	handle, err := root.OpenRoot(".")
	if err != nil {
		watcher.Close()
		return nil, err
	}
	w := &fsnotifyDirectoryWatcher{
		watcher: watcher, root: handle, events: make(chan fsnotify.Event),
		byDir: make(map[string]*os.File), byAlias: make(map[string]string),
		stop: make(chan struct{}), done: make(chan struct{}),
	}
	go w.forward()
	return w, nil
}

// Add 注册相对目录 rel 的监听（Linux 下通过 os.Root 打开目录并借 /proc/self/fd 锁定 inode）。
func (w *fsnotifyDirectoryWatcher) Add(rel string) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return fs.ErrClosed
	}
	if runtime.GOOS != "linux" {
		return w.watcher.Add(filepath.Join(w.root.Name(), filepath.FromSlash(rel)))
	}
	// inotify 可通过 procfs 将路径注册固定到 os.Root 打开的目录 inode。
	w.release(rel)
	dir, err := w.root.OpenFile(rel, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return err
	}
	info, err := dir.Stat()
	if err != nil || !info.IsDir() {
		dir.Close()
		if err != nil {
			return err
		}
		return os.ErrInvalid
	}
	alias := fdWatchPath(dir)
	if err := w.watcher.Add(alias); err != nil {
		dir.Close()
		return err
	}
	w.byDir[rel] = dir
	w.byAlias[alias] = rel
	return nil
}

// Remove 取消相对目录 rel 的监听并释放 Linux 侧持有的目录 FD。
func (w *fsnotifyDirectoryWatcher) Remove(rel string) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return fs.ErrClosed
	}
	if runtime.GOOS != "linux" {
		return w.watcher.Remove(filepath.Join(w.root.Name(), filepath.FromSlash(rel)))
	}
	if dir := w.byDir[rel]; dir != nil {
		if err := w.watcher.Remove(fdWatchPath(dir)); err != nil && !errors.Is(err, fsnotify.ErrNonExistentWatch) {
			return err
		}
		w.release(rel)
	}
	return nil
}

// WatchList 返回当前活跃监听的相对目录列表。
func (w *fsnotifyDirectoryWatcher) WatchList() []string {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return nil
	}
	w.mu.Unlock()

	names := w.watcher.WatchList()
	if runtime.GOOS == "linux" {
		w.mu.Lock()
		defer w.mu.Unlock()
		if w.closed {
			return nil
		}
		dirs := make([]string, 0, len(names))
		active := make(map[string]bool, len(names))
		for _, name := range names {
			if rel, ok := w.byAlias[name]; ok {
				dirs = append(dirs, rel)
				active[rel] = true
			}
		}
		for rel := range w.byDir {
			if !active[rel] {
				w.release(rel)
			}
		}
		return dirs
	}
	var dirs []string
	for _, name := range names {
		if rel, err := filepath.Rel(w.root.Name(), name); err == nil && filepath.IsLocal(rel) {
			dirs = append(dirs, filepath.ToSlash(rel))
		}
	}
	return dirs
}

// Close 基于 sync.Once 幂等关闭底层 fsnotify.Watcher、等待转发协程退出并释放全部目录 FD（incidents/0019）。
func (w *fsnotifyDirectoryWatcher) Close() error {
	w.closeOnce.Do(func() {
		w.mu.Lock()
		w.closed = true
		w.mu.Unlock()

		close(w.stop)
		err := w.watcher.Close()
		<-w.done
		w.releaseAllDirs()
		w.closeErr = errors.Join(err, w.root.Close())
	})
	return w.closeErr
}

func (w *fsnotifyDirectoryWatcher) releaseAllDirs() {
	w.mu.Lock()
	defer w.mu.Unlock()
	for rel := range w.byDir {
		w.release(rel)
	}
}

func fdWatchPath(file *os.File) string {
	return fmt.Sprintf("/proc/self/fd/%d", file.Fd())
}

func (w *fsnotifyDirectoryWatcher) release(rel string) {
	if dir := w.byDir[rel]; dir != nil {
		delete(w.byAlias, fdWatchPath(dir))
		delete(w.byDir, rel)
		_ = dir.Close()
	}
}

func (w *fsnotifyDirectoryWatcher) relativeEvent(name string) (string, bool) {
	if runtime.GOOS == "linux" {
		suffix, ok := strings.CutPrefix(name, "/proc/self/fd/")
		if !ok {
			return "", false
		}
		fd, child, _ := strings.Cut(suffix, "/")
		w.mu.Lock()
		dir, found := w.byAlias["/proc/self/fd/"+fd]
		w.mu.Unlock()
		return filepath.ToSlash(filepath.Join(dir, child)), found
	}
	rel, err := filepath.Rel(w.root.Name(), name)
	return filepath.ToSlash(rel), err == nil && filepath.IsLocal(rel)
}

// Events 返回已转为工作区相对路径的只读事件通道。
func (w *fsnotifyDirectoryWatcher) Events() <-chan fsnotify.Event { return w.events }

// Errors 返回底层 fsnotify 只读错误通道。
func (w *fsnotifyDirectoryWatcher) Errors() <-chan error { return w.watcher.Errors }

func (w *fsnotifyDirectoryWatcher) forward() {
	defer close(w.done)
	defer close(w.events)
	defer w.releaseAllDirs()
	for event := range w.watcher.Events {
		rel, ok := w.relativeEvent(event.Name)
		if !ok {
			continue
		}
		event.Name = filepath.ToSlash(rel)
		select {
		case w.events <- event:
		case <-w.stop:
			return
		}
	}
}
