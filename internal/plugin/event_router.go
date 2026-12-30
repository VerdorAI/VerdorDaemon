package plugin

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// 导出统一插件事件路由器（host.events@v1）
// ==============================

const (
	pluginEventDispatchTimeout = 5 * time.Second
	pluginEventMaxBatchSize    = 32
)

// PluginEventDispatcher 将一批脱敏事件异步派发给目标插件运行时（gRPC OnEvent 或 WASM 非重入 verdor_on_event）。
type PluginEventDispatcher func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.OnEventRequest) (*pluginv1.OnEventResponse, error)

// PluginEventRouter 承载 `host.events@v1` 的统一事件订阅、作用域过滤、每插件独立游标邮箱、
// `origin_plugin_id` 防循环、`events:workspace` 宿主监听托管与 WASM 非重入异步派发（design/0014 §7.3）。
type PluginEventRouter struct {
	dispatch PluginEventDispatcher

	mu                     sync.RWMutex
	watcher                PluginWorkspaceWatcherBridge
	mailboxes              map[string]*pluginEventMailbox // key: workspaceRoot + "\x00" + pluginID
	failedWatchUnregisters []string
	stopCh                 chan struct{}
	stopOnce               sync.Once
}

// NewPluginEventRouter 构造统一事件路由器实例。
func NewPluginEventRouter(dispatch PluginEventDispatcher) *PluginEventRouter {
	return &PluginEventRouter{
		dispatch:  dispatch,
		mailboxes: make(map[string]*pluginEventMailbox),
		stopCh:    make(chan struct{}),
	}
}

// SetWorkspaceWatcher 注入用于 `events:workspace` 托管目录监听的窄桥接接口。
func (r *PluginEventRouter) SetWorkspaceWatcher(w PluginWorkspaceWatcherBridge) {
	r.mu.Lock()
	r.watcher = w
	r.mu.Unlock()
}

// UpdateSubscription 校验 `host.events@v1`、逐域白名单权限（严禁 `events:*`）后更新插件事件订阅，
// 自动托管或释放 `events:workspace` 目录监听，并返回游标恢复状态。
func (r *PluginEventRouter) UpdateSubscription(
	ctx context.Context,
	auth *PluginSessionAuth,
	req *pluginv1.UpdateEventSubscriptionRequest,
) (*pluginv1.UpdateEventSubscriptionResponse, error) {
	if auth == nil || auth.Manifest == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED, "plugin auth is required")
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostEvents, "") {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q did not declare host.events@v1", auth.PluginID))
	}

	cleanDomains := make([]string, 0, len(req.GetDomains()))
	wantsWorkspace := false
	for _, raw := range req.GetDomains() {
		d := strings.ToLower(strings.TrimSpace(raw))
		if d == "" {
			continue
		}
		if d == "events:*" || strings.Contains(d, "*") {
			return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT,
				"wildcard event subscription (events:*) is forbidden")
		}
		if _, allowed := AllowedEventDomains[d]; !allowed {
			return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT,
				fmt.Sprintf("unsupported event domain %q", raw))
		}
		if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostEvents, d) {
			return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
				fmt.Sprintf("plugin %q lacks permission %q (host.events@v1)", auth.PluginID, d))
		}
		if !slices.Contains(cleanDomains, d) {
			cleanDomains = append(cleanDomains, d)
		}
		if d == "events:workspace" {
			wantsWorkspace = true
		}
	}
	sort.Strings(cleanDomains)

	mb := r.getOrCreateMailbox(auth)
	// 先托管 events:workspace 对应的宿主 WatchWorkspaceDirsWithSubscription 生命周期，失败时绝不静默吞错。
	if err := r.syncWorkspaceWatch(ctx, mb, auth, wantsWorkspace); err != nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE,
			fmt.Sprintf("workspace event watch setup failed: %v", err))
	}
	// 内置单实例插件全进程共享同一邮箱：仅更新权限与 GrantRevision，绝不用单次调用的瞬态
	// ProjectID / BoundSessionID / AllowedMountIDs 锁死全局事件邮箱过滤（防止跨项目/跨会话静默丢事件）。
	mailboxAuth := auth
	if auth.WorkspaceRoot == "" && auth.Manifest != nil && auth.Manifest.Runtime.Kind == "builtin" {
		cp := *auth
		cp.GrantedPermissions = append([]string(nil), auth.GrantedPermissions...)
		cp.Scope = InvocationScope{GrantRevision: auth.Scope.GrantRevision}
		mailboxAuth = &cp
	}
	recovery := mb.setSubscription(mailboxAuth, cleanDomains, req.GetResumeAfterCursor())

	return &pluginv1.UpdateEventSubscriptionResponse{
		Ok:            true,
		ActiveDomains: cleanDomains,
		Recovery:      recovery,
	}, nil
}

// GetRecoveryState 返回当前插件事件邮箱的活跃域、已确认游标、排队数与缺口恢复信息。
func (r *PluginEventRouter) GetRecoveryState(auth *PluginSessionAuth) (*pluginv1.GetEventRecoveryStateResponse, error) {
	if auth == nil || auth.Manifest == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED, "plugin auth is required")
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostEvents, "") {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q did not declare host.events@v1", auth.PluginID))
	}
	key := grantKey(auth.WorkspaceRoot, auth.PluginID)
	r.mu.RLock()
	mb := r.mailboxes[key]
	r.mu.RUnlock()
	if mb == nil {
		return &pluginv1.GetEventRecoveryStateResponse{
			Recovery: &pluginv1.PluginStreamRecoveryInfo{},
		}, nil
	}
	domains, last, queued, recovery := mb.stateSnapshot()
	sort.Strings(domains)
	return &pluginv1.GetEventRecoveryStateResponse{
		ActiveDomains:       domains,
		LastDeliveredCursor: last,
		QueuedCount:         queued,
		Recovery:            recovery,
	}, nil
}

// Publish 向所有已订阅该事件域且满足作用域隔离条件的插件邮箱投递一条脱敏事件，返回实际入队插件数量。
func (r *PluginEventRouter) Publish(ev *pluginv1.PluginEventEnvelope) int {
	if r == nil || ev == nil || strings.TrimSpace(ev.GetDomain()) == "" {
		return 0
	}
	if ev.OccurredUnixMs == 0 {
		ev.OccurredUnixMs = time.Now().UnixMilli()
	}

	r.mu.RLock()
	targets := make([]*pluginEventMailbox, 0, len(r.mailboxes))
	for _, mb := range r.mailboxes {
		targets = append(targets, mb)
	}
	r.mu.RUnlock()

	enqueued := 0
	for _, mb := range targets {
		mb.mu.Lock()
		auth := mb.auth
		mb.mu.Unlock()
		if !eventMatchesPluginScope(auth, ev) {
			continue
		}
		if mb.enqueue(ev) {
			enqueued++
		}
	}
	return enqueued
}

// RevokePlugin 在插件撤权、停用或卸载时立即清空该插件所有邮箱、撤销订阅并释放托管目录监听。
func (r *PluginEventRouter) RevokePlugin(workspaceRoot, pluginID string) {
	if r == nil || strings.TrimSpace(pluginID) == "" {
		return
	}
	ws := strings.TrimSpace(workspaceRoot)
	pid := strings.TrimSpace(pluginID)

	var subIDs []string
	r.mu.RLock()
	watcher := r.watcher
	for _, mb := range r.mailboxes {
		if mb.pluginID != pid {
			continue
		}
		if ws != "" && mb.workspaceRoot != ws {
			continue
		}
		if removedIDs := mb.clearAndRevoke(); len(removedIDs) > 0 {
			subIDs = append(subIDs, removedIDs...)
		}
	}
	r.mu.RUnlock()

	if watcher != nil {
		for _, subID := range subIDs {
			if err := watcher.UnregisterPluginWorkspaceWatch(context.Background(), subID); err != nil {
				r.recordWatchCleanupError(subID, err)
			}
		}
	}
}

// ActiveMailboxCount 返回当前存活的插件事件邮箱数量，供任务管理器估算事件派发协程数（design/0101）。
func (r *PluginEventRouter) ActiveMailboxCount() int {
	if r == nil {
		return 0
	}
	r.mu.RLock()
	n := len(r.mailboxes)
	r.mu.RUnlock()
	return n
}

// Close 关闭事件路由器，停止全部异步派发协程并释放所有插件托管目录监听。
func (r *PluginEventRouter) Close() error {
	if r == nil {
		return nil
	}
	r.stopOnce.Do(func() { close(r.stopCh) })

	r.mu.Lock()
	watcher := r.watcher
	all := r.mailboxes
	r.mailboxes = make(map[string]*pluginEventMailbox)
	pendingFailed := r.failedWatchUnregisters
	r.failedWatchUnregisters = nil
	r.mu.Unlock()

	var errs []error
	for _, mb := range all {
		subIDs := mb.close()
		if watcher != nil {
			for _, subID := range subIDs {
				if err := watcher.UnregisterPluginWorkspaceWatch(context.Background(), subID); err != nil {
					errs = append(errs, err)
				}
			}
		}
	}
	if watcher != nil {
		for _, subID := range pendingFailed {
			if err := watcher.UnregisterPluginWorkspaceWatch(context.Background(), subID); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

// ==============================
// 私有异步非重入派发循环与作用域过滤辅助
// ==============================

func (r *PluginEventRouter) getOrCreateMailbox(auth *PluginSessionAuth) *pluginEventMailbox {
	key := grantKey(auth.WorkspaceRoot, auth.PluginID)
	r.mu.Lock()
	mb, exists := r.mailboxes[key]
	if !exists {
		mb = newPluginEventMailbox(auth.PluginID, auth.WorkspaceRoot)
		r.mailboxes[key] = mb
		go r.runMailboxLoop(mb)
	}
	r.mu.Unlock()
	return mb
}

// runMailboxLoop 为单个插件维护串行异步事件派发循环：
// 对 WASM 插件自然等待其热实例互斥信号量释放后以独立超时派发 verdor_on_event，杜绝同步重入死锁。
func (r *PluginEventRouter) runMailboxLoop(mb *pluginEventMailbox) {
	for {
		select {
		case <-r.stopCh:
			return
		case <-mb.notifyCh:
			for {
				auth, batch, recovery := mb.drainBatch(pluginEventMaxBatchSize)
				if len(batch) == 0 {
					break
				}
				if r.dispatch == nil || auth == nil {
					mb.ack(batch[len(batch)-1].GetCursor())
					continue
				}
				dispatchCtx, cancel := context.WithTimeout(context.Background(), pluginEventDispatchTimeout)
				resp, err := r.dispatch(dispatchCtx, auth, &pluginv1.OnEventRequest{
					Events:   batch,
					Recovery: recovery,
				})
				cancel()
				if err == nil && resp != nil && resp.GetAckCursor() > 0 {
					mb.ack(resp.GetAckCursor())
				} else if err == nil {
					mb.ack(batch[len(batch)-1].GetCursor())
				}
			}
		}
	}
}

func (r *PluginEventRouter) syncWorkspaceWatch(ctx context.Context, mb *pluginEventMailbox, auth *PluginSessionAuth, wantsWorkspace bool) error {
	r.mu.RLock()
	watcher := r.watcher
	r.mu.RUnlock()
	if watcher == nil {
		return nil
	}

	if !wantsWorkspace {
		mb.mu.Lock()
		existing := make([]string, 0, len(mb.watchSubIDs))
		for _, id := range mb.watchSubIDs {
			if id != "" {
				existing = append(existing, id)
			}
		}
		mb.mu.Unlock()

		var errs []error
		for _, subID := range existing {
			if err := watcher.UnregisterPluginWorkspaceWatch(ctx, subID); err != nil {
				r.recordWatchCleanupError(subID, err)
				errs = append(errs, err)
			}
		}
		if len(errs) > 0 {
			return errors.Join(errs...)
		}
		mb.mu.Lock()
		mb.watchSubIDs = make(map[string]string)
		mb.mu.Unlock()
		return nil
	}

	// 按 projectID 维度独立维护多项目目录监听，防止跨项目切换时后一个项目覆盖前一个项目的 watchSubID。
	watchKey := strings.TrimSpace(auth.Scope.ProjectID)
	mb.mu.Lock()
	subID := mb.watchSubIDs[watchKey]
	mb.mu.Unlock()

	created := false
	if subID == "" {
		subID = generateOpaquePluginWatchSubID(auth.PluginID)
		created = true
	}
	if err := watcher.RegisterPluginWorkspaceWatch(ctx, subID, auth.Scope.ProjectID, auth.Scope.AllowedMountIDs); err != nil {
		return err
	}
	if created {
		mb.mu.Lock()
		mb.watchSubIDs[watchKey] = subID
		mb.mu.Unlock()
	}
	return nil
}

func (r *PluginEventRouter) recordWatchCleanupError(subID string, err error) {
	if err == nil || strings.TrimSpace(subID) == "" {
		return
	}
	r.mu.Lock()
	if !slices.Contains(r.failedWatchUnregisters, subID) {
		r.failedWatchUnregisters = append(r.failedWatchUnregisters, subID)
	}
	r.mu.Unlock()
}

func generateOpaquePluginWatchSubID(pluginID string) string {
	var raw [8]byte
	_, _ = rand.Read(raw[:])
	return fmt.Sprintf("plugin-runtime:%s:%s", pluginID, hex.EncodeToString(raw[:]))
}

func eventMatchesPluginScope(auth *PluginSessionAuth, ev *pluginv1.PluginEventEnvelope) bool {
	if auth == nil {
		return false
	}
	if boundProj := strings.TrimSpace(auth.Scope.ProjectID); boundProj != "" {
		if evProj := strings.TrimSpace(ev.GetProjectId()); evProj != "" && evProj != boundProj {
			return false
		}
	}
	if boundSess := strings.TrimSpace(auth.Scope.BoundSessionID); boundSess != "" {
		if evSess := strings.TrimSpace(ev.GetSessionId()); evSess != "" && evSess != boundSess {
			return false
		}
	}
	if len(auth.Scope.AllowedMountIDs) > 0 {
		if evMount := strings.TrimSpace(ev.GetMountId()); evMount != "" && !slices.Contains(auth.Scope.AllowedMountIDs, evMount) {
			return false
		}
	}
	return true
}
