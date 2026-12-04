package workspace

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path"
	"sort"
	"strings"
	"sync"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/fsnotify/fsnotify"
)

// ==============================
// 导出目录监听与生命周期
// ==============================

// SetNoticePublisher 设置合并后目录通知的回调。传 nil 停止发布通知。
// 回调可以在不同工作区并发执行，应及时返回，且不得调用 [Manager.Close]。
func (m *Manager) SetNoticePublisher(fn func(*corev1.WorkspaceFsChangedNotice)) {
	m.watches.mu.Lock()
	defer m.watches.mu.Unlock()
	m.watches.publish = fn
}

// WatchWorkspaceDirs 替换工作区的活跃目录集合。空列表表示停止普通目录监听，
// 空路径或 "." 表示工作区根。单个工作区最多监听 256 个目录，包含启用时的 .git。
func (m *Manager) WatchWorkspaceDirs(ctx context.Context, workspaceRoot string, relativeDirs []string, includeGitDir bool) (*corev1.WatchWorkspaceDirsResponse, error) {
	root, adjustedDirs, err := m.openWorkspaceForRelativeList(ctx, workspaceRoot, relativeDirs, true)
	if err != nil {
		return nil, err
	}
	defer root.Close()

	paths, truncated, err := watchPaths(root, adjustedDirs, includeGitDir)
	if err != nil {
		return nil, err
	}
	state := &m.watches
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.closed {
		return nil, fmt.Errorf("%w: workspace watcher closed", contracts.ErrPreconditionFailed)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	current := state.roots[root.Name()]
	if len(paths) == 0 {
		if current != nil {
			delete(state.roots, root.Name())
			if err := current.watcher.Close(); err != nil {
				return nil, err
			}
		}
		return &corev1.WatchWorkspaceDirsResponse{WorkspaceRoot: root.Name()}, nil
	}
	if current == nil {
		watcher, err := newDirectoryWatcher(root)
		if err != nil {
			return nil, err
		}
		current = &workspaceWatch{watcher: watcher}
		if state.roots == nil {
			state.roots = make(map[string]*workspaceWatch)
		}
		state.roots[root.Name()] = current
		state.workers.Go(func() { state.run(root.Name(), current) })
	}
	if err := updateWatchPaths(root, current, paths); err != nil {
		delete(state.roots, root.Name())
		return nil, errors.Join(err, current.watcher.Close())
	}
	current.dirs = paths
	return &corev1.WatchWorkspaceDirsResponse{WatchedCount: uint32(len(paths)), Truncated: truncated, WorkspaceRoot: root.Name()}, nil
}

// Close 停止全部目录监听并等待通知协程退出。可并发调用，且关闭后不能重新注册监听。
func (m *Manager) Close() error {
	state := &m.watches
	state.closeOnce.Do(func() {
		state.mu.Lock()
		state.closed = true
		for _, current := range state.roots {
			state.closeErr = errors.Join(state.closeErr, current.watcher.Close())
		}
		state.roots = nil
		state.mu.Unlock()
		state.workers.Wait()
	})
	return state.closeErr
}

// ==============================
// 私有监听注册与事件合并
// ==============================

const (
	maxWatchedDirs = 256
	watchDebounce  = 150 * time.Millisecond
)

// watchState 的 mu 保护注册表、回调与各工作区的 dirs。关闭后不再增加 workers。
type watchState struct {
	mu        sync.Mutex
	roots     map[string]*workspaceWatch
	publish   func(*corev1.WorkspaceFsChangedNotice)
	workers   sync.WaitGroup
	closed    bool
	closeOnce sync.Once
	closeErr  error
}

type workspaceWatch struct {
	watcher directoryWatcher
	dirs    map[string]bool // 值为 true 时将该目录作为 Git 元数据目录处理
}

// directoryWatcher 使用工作区相对路径注册监听和传递事件。
type directoryWatcher interface {
	Add(string) error
	Remove(string) error
	WatchList() []string
	Close() error
	Events() <-chan fsnotify.Event
	Errors() <-chan error
}

func watchPaths(root *os.Root, relativeDirs []string, includeGitDir bool) (map[string]bool, bool, error) {
	dirs := make(map[string]bool)
	if includeGitDir {
		info, err := root.Lstat(".git")
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, false, workspacePathError(err)
		}
		if err == nil && info.IsDir() {
			dirs[".git"] = true
		}
	}
	truncated := false
	for _, input := range relativeDirs {
		rel, err := workspacePath(input, true)
		if err != nil {
			return nil, false, err
		}
		if _, exists := dirs[rel]; exists {
			continue
		}
		if len(dirs) == maxWatchedDirs {
			truncated = true
			continue
		}
		if err := validateWatchDirectory(root, rel); err != nil {
			return nil, false, err
		}
		dirs[rel] = false
	}
	return dirs, truncated, nil
}

// validateWatchDirectory 逐级通过 os.Root 校验目录，拒绝符号链接。
func validateWatchDirectory(root *os.Root, rel string) error {
	var current string
	for _, part := range strings.Split(rel, "/") {
		current = path.Join(current, part)
		info, err := root.Lstat(current)
		if err != nil {
			return workspacePathError(err)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: cannot watch symlink %q", os.ErrPermission, current)
		}
		if !info.IsDir() {
			return fmt.Errorf("%w: %q is not a directory", contracts.ErrInvalidArgument, current)
		}
	}
	return nil
}

func updateWatchPaths(root *os.Root, current *workspaceWatch, paths map[string]bool) error {
	active := make(map[string]bool)
	for _, rel := range current.watcher.WatchList() {
		if _, keep := paths[rel]; keep {
			active[rel] = true
		} else if err := current.watcher.Remove(rel); err != nil && !errors.Is(err, fsnotify.ErrNonExistentWatch) {
			return err
		}
	}
	for rel := range paths {
		if active[rel] {
			continue
		}
		if err := validateWatchDirectory(root, rel); err != nil {
			return err
		}
		if err := current.watcher.Add(rel); err != nil {
			return workspacePathError(err)
		}
	}
	return nil
}

func (s *watchState) run(root string, current *workspaceWatch) {
	timer := time.NewTimer(watchDebounce)
	timer.Stop()
	defer timer.Stop()

	dirs := make(map[string]struct{})
	gitChanged := false
	for {
		select {
		case event, ok := <-current.watcher.Events():
			if !ok {
				return
			}
			// 过滤纯属性/权限事件（Chmod），避免只读工具（如 git status）触发的元信息通知引发前端重刷回路。
			if event.Op&(fsnotify.Create|fsnotify.Write|fsnotify.Remove|fsnotify.Rename) == 0 {
				continue
			}
			s.mu.Lock()
			changed, git := collectWatchEvent(current.dirs, event.Name, dirs)
			s.mu.Unlock()
			if changed || git {
				gitChanged = gitChanged || git
				timer.Reset(watchDebounce)
			}
		case err, ok := <-current.watcher.Errors():
			if !ok {
				return
			}
			if errors.Is(err, fsnotify.ErrEventOverflow) {
				s.mu.Lock()
				for rel, isGit := range current.dirs {
					if isGit {
						gitChanged = true
					} else {
						dirs[rel] = struct{}{}
					}
				}
				s.mu.Unlock()
				timer.Reset(watchDebounce)
			}
		case <-timer.C:
			s.publishChanges(root, current, dirs, gitChanged)
			clear(dirs)
			gitChanged = false
		}
	}
}

func collectWatchEvent(watched map[string]bool, rel string, dirs map[string]struct{}) (changed, git bool) {
	parent := path.Dir(rel)
	if watched[".git"] {
		if rel == ".git" {
			git = true
		}
		if parent == ".git" {
			switch path.Base(rel) {
			case "index", "HEAD", "MERGE_HEAD", "ORIG_HEAD":
				git = true
			}
		}
	}
	if isGit, ok := watched[parent]; ok && !isGit {
		dirs[parent] = struct{}{}
		changed = true
	}
	if isGit, ok := watched[rel]; ok && !isGit {
		dirs[rel] = struct{}{}
		changed = true
	}
	return changed, git
}

func (s *watchState) publishChanges(root string, current *workspaceWatch, dirs map[string]struct{}, gitChanged bool) {
	s.mu.Lock()
	publish := s.publish
	if s.roots[root] != current || publish == nil {
		s.mu.Unlock()
		return
	}
	changed := make([]string, 0, len(dirs))
	for rel := range dirs {
		if isGit, ok := current.dirs[rel]; ok && !isGit {
			changed = append(changed, rel)
		}
	}
	gitChanged = gitChanged && current.dirs[".git"]
	s.mu.Unlock()

	if len(changed) > 0 || gitChanged {
		sort.Strings(changed)
		publish(&corev1.WorkspaceFsChangedNotice{WorkspaceRoot: root, ChangedDirs: changed, GitChanged: gitChanged})
	}
}
