package plugin

import (
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
	"strings"
	"sync"
	"time"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
	"github.com/tetratelabs/wazero/experimental"
	"github.com/tetratelabs/wazero/imports/wasi_snapshot_preview1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// ==============================
// 导出零信任 WASM 沙盒运行时
// ==============================

// WasmRuntime 基于 tetratelabs/wazero 在进程内无 CGO 地执行零信任 WASM 插件。
//
// 运行时共享全局编译缓存并按 `(pluginID, wasmPath)` 维护热实例以实现微秒级稳态调用；
// 宿主侧确定性 AOT 编译（[WasmRuntime.Precompile]）与不受信任 Guest 的 `_initialize`/ABI
// 执行严格解耦，避免冷编译耗尽短请求预算；当任一次调用触发 Context 超时、取消或 guest trap
// 时立即驱逐热实例，结合 `WithCloseOnContextDone(true)` 确保对无限循环的硬中断能力。
type WasmRuntime struct {
	callback    *HostCallbackHub        // 复用的宿主权限反向代理中心
	compCache   wazero.CompilationCache // 跨模块共享的 wazero 编译缓存
	closeCtx    context.Context         // 运行时生命周期根上下文（Close 时取消全部在途编译）
	closeCancel context.CancelFunc      // 取消 closeCtx 的关闭触发器
	compileWG   sync.WaitGroup          // 追踪所有在途 AOT 编译与后台预热协程

	mu             sync.Mutex                    // 保护 instances/compiledHashes/fileStamps/compiling/closed 并发访问
	closed         bool                          // 运行时是否已关闭（关闭后拒绝登记新编译任务）
	instances      map[string]*warmWasmInstance  // 热实例表，键格式为 pluginID + "\x00" + wasmPath
	compiledHashes map[string]bool               // 已完成宿主 AOT 预编译并写入 compCache 的字节码 SHA-256 集合
	fileStamps     map[string]wasmFileStamp      // 磁盘 WASM 文件指纹缓存，避免热路径重复读盘与哈希计算
	compiling      map[string]*wasmCompileFlight // 按字节码 SHA-256 去重的在途单飞编译表
}

// NewWasmRuntime 创建与 callback 共享同一套权限守卫的 [WasmRuntime] 实例。
func NewWasmRuntime(callback *HostCallbackHub) *WasmRuntime {
	closeCtx, closeCancel := context.WithCancel(context.Background())
	return &WasmRuntime{
		callback:       callback,
		compCache:      wazero.NewCompilationCache(),
		closeCtx:       closeCtx,
		closeCancel:    closeCancel,
		instances:      make(map[string]*warmWasmInstance),
		compiledHashes: make(map[string]bool),
		fileStamps:     make(map[string]wasmFileStamp),
		compiling:      make(map[string]*wasmCompileFlight),
	}
}

// Close 关闭全部缓存的热 WASM 实例、等待全部在途编译任务退出并释放底层编译缓存；支持安全重复调用。
func (w *WasmRuntime) Close() error {
	if w == nil {
		return nil
	}
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return nil
	}
	w.closed = true
	all := w.instances
	w.instances = make(map[string]*warmWasmInstance)
	w.compiledHashes = make(map[string]bool)
	w.fileStamps = make(map[string]wasmFileStamp)
	w.mu.Unlock()

	if w.closeCancel != nil {
		w.closeCancel()
	}

	for _, inst := range all {
		closeCtx, cancel := context.WithTimeout(context.Background(), wasmCloseTimeout)
		if inst.lock(closeCtx) == nil {
			inst.close()
			inst.unlock()
		}
		cancel()
	}

	// 严格等待所有编译任务退出后再关闭共享 compCache，杜绝 -race 下与 wazevo 内部清理的并发竞争。
	w.compileWG.Wait()

	if w.compCache != nil {
		closeCtx, cancel := context.WithTimeout(context.Background(), wasmCloseTimeout)
		defer cancel()
		return w.compCache.Close(closeCtx)
	}
	return nil
}

// EvictPlugin 在插件撤权、停用或卸载时立即驱逐并关闭该插件的所有热 WASM 实例。
func (w *WasmRuntime) EvictPlugin(pluginID string) {
	if w == nil || pluginID == "" {
		return
	}
	prefix := pluginID + "\x00"
	var evicted []*warmWasmInstance

	w.mu.Lock()
	for k, inst := range w.instances {
		if len(k) >= len(prefix) && k[:len(prefix)] == prefix {
			evicted = append(evicted, inst)
			delete(w.instances, k)
			delete(w.fileStamps, k[len(prefix):])
		}
	}
	w.mu.Unlock()

	for _, inst := range evicted {
		closeCtx, cancel := context.WithTimeout(context.Background(), wasmCloseTimeout)
		if inst.lock(closeCtx) == nil {
			inst.close()
			inst.unlock()
		}
		cancel()
	}
}

// Precompile 在宿主侧提前完成 wasmPath 对应模块的 AOT 字节码编译并写入共享编译缓存（不执行任何 Guest 代码）。
//
// 通过 `os.Lstat` 拒绝符号链接与非常规文件并校验模块体积上限；已命中文件指纹与编译缓存时
// 零读盘微秒级返回；冷启动期以单飞（singleflight）方式并行编译，调用方 ctx 取消时立刻返回而
// 不中断后台缓存预热。
func (w *WasmRuntime) Precompile(ctx context.Context, wasmPath string) error {
	if w == nil {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	fi, err := statWasmFile(wasmPath)
	if err != nil {
		return err
	}
	size := fi.Size()
	modTimeNano := fi.ModTime().UnixNano()

	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return context.Canceled
	}
	if stamp, ok := w.fileStamps[wasmPath]; ok &&
		stamp.size == size &&
		stamp.modTimeNano == modTimeNano &&
		w.compiledHashes[stamp.hash] {
		w.mu.Unlock()
		return nil
	}
	w.mu.Unlock()

	wasmBytes, fdInfo, err := readWasmFileChecked(wasmPath)
	if err != nil {
		return err
	}
	hash := utility.SHA256Hex(wasmBytes)

	w.mu.Lock()
	if !w.closed {
		w.fileStamps[wasmPath] = wasmFileStamp{
			size:        fdInfo.Size(),
			modTimeNano: fdInfo.ModTime().UnixNano(),
			hash:        hash,
		}
	}
	w.mu.Unlock()

	return w.ensureBytesCompiled(ctx, hash, wasmBytes)
}

// PrecompileAsync 在后台异步预编译指定 WASM 插件模块并纳入运行时关闭同步等待组。
// 供插件启用或信任变更时做无阻塞预热；若文件为占位内容或编译失败则静默忽略。
func (w *WasmRuntime) PrecompileAsync(wasmPath string) {
	if w == nil || strings.TrimSpace(wasmPath) == "" {
		return
	}
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return
	}
	w.compileWG.Add(1)
	w.mu.Unlock()

	go func() {
		defer w.compileWG.Done()
		_ = w.Precompile(w.closeCtx, wasmPath)
	}()
}

// Invoke 加载或复用 wasmPath 对应的热 wazero 实例，将 req 编码写入线性内存（通过 verdor_alloc），
// 调用导出函数 `fnName(ptr, len) -> (respPtr << 32 | respLen)` 并将结果反序列化至 resp。
//
// 若磁盘文件指纹或内容哈希变更则自动重建实例；宿主 AOT 编译与 Guest `_initialize`/ABI 执行严格拆分预算；
// 若调用被 ctx 取消或模块异常关闭，则立即销毁热实例以便下次冷启动恢复。
// BUG 0107：热实例互斥等待与 Guest `_initialize` 均受调用方 ctx 与独立初始化时间预算约束，杜绝绕过超时锁死。
func (w *WasmRuntime) Invoke(
	ctx context.Context,
	auth *PluginSessionAuth,
	wasmPath string,
	fnName string,
	req proto.Message,
	resp proto.Message,
) error {
	if auth == nil || auth.Manifest == nil {
		return errors.New("wasm plugin auth is required")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	fi, err := statWasmFile(wasmPath)
	if err != nil {
		return err
	}
	fileSize := fi.Size()
	modTimeNano := fi.ModTime().UnixNano()

	key := auth.PluginID + "\x00" + wasmPath
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return context.Canceled
	}
	inst, ok := w.instances[key]
	if !ok {
		inst = newWarmWasmInstance()
		w.instances[key] = inst
	}
	w.mu.Unlock()

	if err := inst.lock(ctx); err != nil {
		return fmt.Errorf("acquire wasm plugin %q instance lock: %w", auth.PluginID, err)
	}
	defer inst.unlock()

	// 热路径：模块活跃且磁盘文件 (size, modTimeNano) 未变时零读盘直进 ABI 调用。
	if inst.mod == nil || inst.mod.IsClosed() || inst.fileSize != fileSize || inst.modTimeNano != modTimeNano {
		wasmBytes, fdInfo, readErr := readWasmFileChecked(wasmPath)
		if readErr != nil {
			return readErr
		}
		hash := utility.SHA256Hex(wasmBytes)
		actualSize := fdInfo.Size()
		actualModTime := fdInfo.ModTime().UnixNano()

		w.mu.Lock()
		if !w.closed {
			w.fileStamps[wasmPath] = wasmFileStamp{
				size:        actualSize,
				modTimeNano: actualModTime,
				hash:        hash,
			}
		}
		w.mu.Unlock()

		if inst.mod != nil && !inst.mod.IsClosed() && inst.hash == hash {
			inst.fileSize = actualSize
			inst.modTimeNano = actualModTime
		} else {
			inst.close()
			rt, compiled, mod, instErr := w.instantiate(ctx, auth, hash, wasmBytes)
			if instErr != nil {
				return instErr
			}
			inst.rt = rt
			inst.compiled = compiled
			inst.mod = mod
			inst.hash = hash
			inst.fileSize = actualSize
			inst.modTimeNano = actualModTime
		}
	}

	err = w.callModule(ctx, auth, inst.mod, fnName, req, resp)
	if err != nil {
		// 发生 trap 或上下文取消时立即驱逐热实例，确保下次调用获得全新隔离 VM。
		if ctx.Err() != nil || inst.mod.IsClosed() {
			inst.close()
		}
		return err
	}
	return nil
}

// InvokeBytes 基于原始 wasmBytes 构造一次性隔离 wazero 实例并调用 fnName，调用完成后立即销毁实例。
func (w *WasmRuntime) InvokeBytes(
	ctx context.Context,
	auth *PluginSessionAuth,
	wasmBytes []byte,
	fnName string,
	req proto.Message,
	resp proto.Message,
) error {
	if auth == nil || auth.Manifest == nil {
		return errors.New("wasm plugin auth is required")
	}
	if len(wasmBytes) == 0 || len(wasmBytes) > maxWasmModuleBytes {
		return fmt.Errorf("invalid wasm module size %d bytes", len(wasmBytes))
	}
	hash := utility.SHA256Hex(wasmBytes)
	rt, compiled, mod, err := w.instantiate(ctx, auth, hash, wasmBytes)
	if err != nil {
		return err
	}
	defer func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), wasmCloseTimeout)
		defer closeCancel()
		_ = mod.Close(closeCtx)
		if compiled != nil {
			_ = compiled.Close(closeCtx)
		}
		_ = rt.Close(closeCtx)
	}()
	return w.callModule(ctx, auth, mod, fnName, req, resp)
}

// ErrWasmExportNotFound 表示目标 WASM 插件未导出指定的可选 ABI 入口函数。
var ErrWasmExportNotFound = errors.New("wasm export function not found")

// GetArtifactTypeGuidance 调用 WASM 插件可选导出函数 `verdor_get_artifact_type_guidance`。
func (w *WasmRuntime) GetArtifactTypeGuidance(
	ctx context.Context,
	auth *PluginSessionAuth,
	wasmPath string,
	req *pluginv1.GetArtifactTypeGuidanceRequest,
) (*pluginv1.GetArtifactTypeGuidanceResponse, error) {
	var resp pluginv1.GetArtifactTypeGuidanceResponse
	if err := w.Invoke(ctx, auth, wasmPath, wasmFnGetArtifactTypeGuidance, req, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// ValidateArtifact 调用 WASM 插件可选导出函数 `verdor_validate_artifact`。
func (w *WasmRuntime) ValidateArtifact(
	ctx context.Context,
	auth *PluginSessionAuth,
	wasmPath string,
	req *pluginv1.ValidateArtifactRequest,
) (*pluginv1.ValidateArtifactResponse, error) {
	var resp pluginv1.ValidateArtifactResponse
	if err := w.Invoke(ctx, auth, wasmPath, wasmFnValidateArtifact, req, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// DiffArtifact 调用 WASM 插件可选导出函数 `verdor_diff_artifact`。
func (w *WasmRuntime) DiffArtifact(
	ctx context.Context,
	auth *PluginSessionAuth,
	wasmPath string,
	req *pluginv1.DiffArtifactRequest,
) (*pluginv1.DiffArtifactResponse, error) {
	var resp pluginv1.DiffArtifactResponse
	if err := w.Invoke(ctx, auth, wasmPath, wasmFnDiffArtifact, req, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// MigrateArtifact 调用 WASM 插件可选导出函数 `verdor_migrate_artifact`。
func (w *WasmRuntime) MigrateArtifact(
	ctx context.Context,
	auth *PluginSessionAuth,
	wasmPath string,
	req *pluginv1.MigrateArtifactRequest,
) (*pluginv1.MigrateArtifactResponse, error) {
	var resp pluginv1.MigrateArtifactResponse
	if err := w.Invoke(ctx, auth, wasmPath, wasmFnMigrateArtifact, req, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// ExportArtifact 调用 WASM 插件可选导出函数 `verdor_export_artifact`。
func (w *WasmRuntime) ExportArtifact(
	ctx context.Context,
	auth *PluginSessionAuth,
	wasmPath string,
	req *pluginv1.ExportArtifactRequest,
) (*pluginv1.ExportArtifactResponse, error) {
	var resp pluginv1.ExportArtifactResponse
	if err := w.Invoke(ctx, auth, wasmPath, wasmFnExportArtifact, req, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// QueryData 调用 WASM 插件可选导出函数 `plugin_query_data`（同时兼容 `verdor_query_data`）；
// 当模块未导出该函数时返回 gRPC [codes.Unimplemented]。
func (w *WasmRuntime) QueryData(
	ctx context.Context,
	auth *PluginSessionAuth,
	wasmPath string,
	req *pluginv1.QueryDataRequest,
) (*pluginv1.QueryDataResponse, error) {
	var resp pluginv1.QueryDataResponse
	if err := w.invokeOptionalWithFallback(ctx, auth, wasmPath, wasmFnPluginQueryData, wasmFnVerdorQueryData, req, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// TrackBoardStatus 调用 WASM 插件可选导出函数 `plugin_track_board_status`（同时兼容 `verdor_track_board_status`）；
// 当模块未导出该函数时返回 gRPC [codes.Unimplemented]。
func (w *WasmRuntime) TrackBoardStatus(
	ctx context.Context,
	auth *PluginSessionAuth,
	wasmPath string,
	req *pluginv1.TrackBoardStatusRequest,
) (*pluginv1.TrackBoardStatusResponse, error) {
	var resp pluginv1.TrackBoardStatusResponse
	if err := w.invokeOptionalWithFallback(ctx, auth, wasmPath, wasmFnPluginTrackBoardStatus, wasmFnVerdorTrackBoardStatus, req, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// UntrackBoardStatus 调用 WASM 插件可选导出函数 `plugin_untrack_board_status`（同时兼容 `verdor_untrack_board_status`）；
// 当模块未导出该函数时返回 gRPC [codes.Unimplemented]。
func (w *WasmRuntime) UntrackBoardStatus(
	ctx context.Context,
	auth *PluginSessionAuth,
	wasmPath string,
	req *pluginv1.UntrackBoardStatusRequest,
) (*pluginv1.UntrackBoardStatusResponse, error) {
	var resp pluginv1.UntrackBoardStatusResponse
	if err := w.invokeOptionalWithFallback(ctx, auth, wasmPath, wasmFnPluginUntrackBoardStatus, wasmFnVerdorUntrackBoardStatus, req, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// EvaluateActivation 调用 WASM 插件可选导出函数 `verdor_evaluate_activation`（design/0102）；
// 当模块未导出该函数时返回 gRPC [codes.Unimplemented]，由宿主回落静态判定结果。
func (w *WasmRuntime) EvaluateActivation(
	ctx context.Context,
	auth *PluginSessionAuth,
	wasmPath string,
	req *pluginv1.EvaluateActivationRequest,
) (*pluginv1.EvaluateActivationResponse, error) {
	var resp pluginv1.EvaluateActivationResponse
	if err := w.invokeOptionalWithFallback(ctx, auth, wasmPath, wasmFnEvaluateActivation, "", req, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

func (w *WasmRuntime) invokeOptionalWithFallback(
	ctx context.Context,
	auth *PluginSessionAuth,
	wasmPath string,
	primaryFn, fallbackFn string,
	req, resp proto.Message,
) error {
	err := w.Invoke(ctx, auth, wasmPath, primaryFn, req, resp)
	if err != nil && errors.Is(err, ErrWasmExportNotFound) && fallbackFn != "" {
		err = w.Invoke(ctx, auth, wasmPath, fallbackFn, req, resp)
	}
	if err != nil && errors.Is(err, ErrWasmExportNotFound) {
		return status.Errorf(codes.Unimplemented, "wasm plugin does not export %q", primaryFn)
	}
	return err
}

// ==============================
// 私有 ABI 常量、热实例与宿主桥接
// ==============================

// WASM 内存上限、生命周期预算与线性内存 ABI 导出函数名常量。
const (
	wasmInitTimeout                       = 15 * time.Second                    // Guest `_initialize` 实例化启动硬预算（BUG 0107，绝不包含宿主冷编译）
	wasmCompileTimeout                    = 45 * time.Second                    // 宿主侧纯 AOT 字节码编译硬上限（零 Guest 执行）
	wasmCloseTimeout                      = 5 * time.Second                     // 实例与编译缓存关闭预算
	maxWasmModuleBytes                    = 64 * 1024 * 1024                    // 单 WASM 模块文件硬上限（64 MiB）
	wasmMemoryLimitPages           uint32 = 1024                                // 单个 WASM 实例最大线性内存页数（64 MiB）
	wasmFnAlloc                           = "verdor_alloc"                      // 宿主向 guest 申请线性内存块的导出函数名
	wasmFnFree                            = "verdor_free"                       // 宿主释放 guest 线性内存块的导出函数名
	wasmFnHandshake                       = "verdor_handshake"                  // 握手探测导出函数名
	wasmFnHealthCheck                     = "verdor_health_check"               // 健康检查导出函数名
	wasmFnCallTool                        = "verdor_call_tool"                  // AI 工具调用 ABI 导出函数名
	wasmFnGetView                         = "verdor_get_view"                   // SDUI 视图查询 ABI 导出函数名
	wasmFnInvokeAction                    = "verdor_invoke_action"              // UI 动作执行 ABI 导出函数名
	wasmFnRenderTui                       = "verdor_render_tui"                 // TUI 帧渲染 ABI 导出函数名
	wasmFnResolveLinkCard                 = "verdor_resolve_link_card"          // 链接卡片解析 ABI 导出函数名
	wasmFnGetBoardStatus                  = "verdor_get_board_status"           // 状态面板指标 ABI 导出函数名
	wasmFnOnEvent                         = "verdor_on_event"                   // 异步事件批次派发 ABI 导出函数名
	wasmFnListSlashCommands               = "verdor_list_slash_commands"        // 斜杠命令发现 ABI 导出函数名
	wasmFnInvokeSlashCommand              = "verdor_invoke_slash_command"       // 斜杠命令执行 ABI 导出函数名
	wasmFnCompleteMention                 = "verdor_complete_mention"           // 外部资源 Mention 补全 ABI 导出函数名
	wasmFnResolveMention                  = "verdor_resolve_mention"            // 外部资源 Mention 展开 ABI 导出函数名
	wasmFnSuggestCommitMessage            = "verdor_suggest_commit_message"     // 提交说明草稿生成 ABI 导出函数名
	wasmFnGetArtifactTypeGuidance         = "verdor_get_artifact_type_guidance" // 产物类型写作规范渐进披露可选 ABI 导出函数名
	wasmFnValidateArtifact                = "verdor_validate_artifact"          // 自定义产物内容校验可选 ABI 导出函数名
	wasmFnDiffArtifact                    = "verdor_diff_artifact"              // 自定义产物语义差异计算可选 ABI 导出函数名
	wasmFnMigrateArtifact                 = "verdor_migrate_artifact"           // 自定义产物逐级格式迁移可选 ABI 导出函数名
	wasmFnExportArtifact                  = "verdor_export_artifact"            // 自定义产物导出转换可选 ABI 导出函数名
	wasmFnPluginQueryData                 = "plugin_query_data"                 // 按需切片数据查询可选 ABI 导出函数名（design/0078 v2）
	wasmFnVerdorQueryData                 = "verdor_query_data"                 // 按需切片数据查询兼容 ABI 导出函数名
	wasmFnPluginTrackBoardStatus          = "plugin_track_board_status"         // 会话级看板状态登记可选 ABI 导出函数名（design/0078 v2）
	wasmFnVerdorTrackBoardStatus          = "verdor_track_board_status"         // 会话级看板状态登记兼容 ABI 导出函数名
	wasmFnPluginUntrackBoardStatus        = "plugin_untrack_board_status"       // 会话级看板状态移除可选 ABI 导出函数名（design/0078 v2）
	wasmFnVerdorUntrackBoardStatus        = "verdor_untrack_board_status"       // 会话级看板状态移除兼容 ABI 导出函数名
	wasmFnEvaluateActivation              = "verdor_evaluate_activation"        // 右侧栏动态激活态评估可选 ABI 导出函数名（design/0102）
)

type wasmFileStamp struct {
	size        int64
	modTimeNano int64
	hash        string
}

type wasmCompileFlight struct {
	done chan struct{}
	err  error
}

func wasmCompilationWorkers() int {
	n := runtime.GOMAXPROCS(0)
	if n < 2 {
		return 2
	}
	if n > 8 {
		return 8
	}
	return n
}

func (w *WasmRuntime) runtimeConfig() wazero.RuntimeConfig {
	rtCfg := wazero.NewRuntimeConfig().
		WithCloseOnContextDone(true).
		WithMemoryLimitPages(wasmMemoryLimitPages).
		WithDebugInfoEnabled(false)
	if w.compCache != nil {
		rtCfg = rtCfg.WithCompilationCache(w.compCache)
	}
	return rtCfg
}

func statWasmFile(wasmPath string) (os.FileInfo, error) {
	fi, err := os.Lstat(wasmPath)
	if err != nil {
		return nil, fmt.Errorf("stat wasm module %q: %w", wasmPath, err)
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("wasm module %q must not be a symlink", wasmPath)
	}
	if !fi.Mode().IsRegular() {
		return nil, fmt.Errorf("wasm module %q must be a regular file", wasmPath)
	}
	if fi.Size() <= 0 || fi.Size() > maxWasmModuleBytes {
		return nil, fmt.Errorf("wasm module %q size %d out of range (1..%d)", wasmPath, fi.Size(), maxWasmModuleBytes)
	}
	return fi, nil
}

func readWasmFileChecked(wasmPath string) ([]byte, os.FileInfo, error) {
	fi, err := statWasmFile(wasmPath)
	if err != nil {
		return nil, nil, err
	}
	f, err := os.Open(wasmPath)
	if err != nil {
		return nil, nil, fmt.Errorf("open wasm module %q: %w", wasmPath, err)
	}
	defer func() { _ = f.Close() }()

	fdInfo, err := f.Stat()
	if err != nil {
		return nil, nil, fmt.Errorf("fstat wasm module %q: %w", wasmPath, err)
	}
	if !fdInfo.Mode().IsRegular() || !os.SameFile(fi, fdInfo) {
		return nil, nil, fmt.Errorf("wasm module %q changed concurrently during open", wasmPath)
	}
	if fdInfo.Size() <= 0 || fdInfo.Size() > maxWasmModuleBytes {
		return nil, nil, fmt.Errorf("wasm module %q size %d out of range (1..%d)", wasmPath, fdInfo.Size(), maxWasmModuleBytes)
	}
	raw, exceeded, err := utility.ReadLimited(f, maxWasmModuleBytes)
	if err != nil {
		return nil, nil, fmt.Errorf("read wasm module %q: %w", wasmPath, err)
	}
	if exceeded || len(raw) == 0 {
		return nil, nil, fmt.Errorf("wasm module %q exceeds max allowed size %d bytes", wasmPath, maxWasmModuleBytes)
	}
	return raw, fdInfo, nil
}

func (w *WasmRuntime) ensureBytesCompiled(ctx context.Context, hash string, wasmBytes []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return context.Canceled
	}
	if w.compiledHashes[hash] {
		w.mu.Unlock()
		return nil
	}
	if flight, ok := w.compiling[hash]; ok {
		w.mu.Unlock()
		select {
		case <-flight.done:
			return flight.err
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	flight := &wasmCompileFlight{done: make(chan struct{})}
	w.compiling[hash] = flight
	w.compileWG.Add(1)
	w.mu.Unlock()

	bytesCopy := append([]byte(nil), wasmBytes...)
	go func() {
		defer w.compileWG.Done()
		compileCtx, cancel := context.WithTimeout(w.closeCtx, wasmCompileTimeout)
		defer cancel()
		compileCtx = experimental.WithCompilationWorkers(compileCtx, wasmCompilationWorkers())

		rt := wazero.NewRuntimeWithConfig(compileCtx, w.runtimeConfig())
		_, compileErr := rt.CompileModule(compileCtx, bytesCopy)
		closeCtx, closeCancel := context.WithTimeout(context.Background(), wasmCloseTimeout)
		_ = rt.Close(closeCtx)
		closeCancel()

		w.mu.Lock()
		if compileErr == nil && !w.closed {
			w.compiledHashes[hash] = true
		}
		delete(w.compiling, hash)
		flight.err = compileErr
		close(flight.done)
		w.mu.Unlock()
	}()

	select {
	case <-flight.done:
		return flight.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

type wasmAuthCtxKey struct{}

func withWasmAuth(ctx context.Context, auth *PluginSessionAuth) context.Context {
	return context.WithValue(ctx, wasmAuthCtxKey{}, auth)
}

func wasmAuthFromContext(ctx context.Context) *PluginSessionAuth {
	auth, _ := ctx.Value(wasmAuthCtxKey{}).(*PluginSessionAuth)
	return auth
}

type warmWasmInstance struct {
	sem         chan struct{}         // 支持 Context 取消的容量为 1 的互斥信号量（BUG 0107）
	hash        string                // 当前实例化模块对应的 WASM 字节码 SHA-256 摘要
	fileSize    int64                 // 实例化时磁盘文件字节数
	modTimeNano int64                 // 实例化时磁盘文件修改时间戳（纳秒）
	rt          wazero.Runtime        // 承载模块生命周期的 wazero 运行时
	compiled    wazero.CompiledModule // 已编译模块句柄，关闭热实例时一并释放引用
	mod         api.Module            // 已实例化并保留状态的 WASM 模块
}

func newWarmWasmInstance() *warmWasmInstance {
	return &warmWasmInstance{
		sem: make(chan struct{}, 1),
	}
}

func (inst *warmWasmInstance) lock(ctx context.Context) error {
	select {
	case inst.sem <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (inst *warmWasmInstance) unlock() {
	<-inst.sem
}

func (inst *warmWasmInstance) close() {
	closeCtx, cancel := context.WithTimeout(context.Background(), wasmCloseTimeout)
	defer cancel()
	if inst.mod != nil {
		_ = inst.mod.Close(closeCtx)
		inst.mod = nil
	}
	if inst.compiled != nil {
		_ = inst.compiled.Close(closeCtx)
		inst.compiled = nil
	}
	if inst.rt != nil {
		_ = inst.rt.Close(closeCtx)
		inst.rt = nil
	}
}

func (w *WasmRuntime) instantiate(
	ctx context.Context,
	auth *PluginSessionAuth,
	hash string,
	wasmBytes []byte,
) (wazero.Runtime, wazero.CompiledModule, api.Module, error) {
	// Phase 1：宿主侧 AOT 字节码编译（零 Guest 执行），完成后独立计时进入 Phase 2。
	if err := w.ensureBytesCompiled(ctx, hash, wasmBytes); err != nil {
		return nil, nil, nil, fmt.Errorf("compile wasm plugin %q: %w", auth.PluginID, err)
	}

	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return nil, nil, nil, context.Canceled
	}
	w.compileWG.Add(1)
	w.mu.Unlock()

	rt := wazero.NewRuntimeWithConfig(context.Background(), w.runtimeConfig())
	compileCtx, compileCancel := context.WithTimeout(w.closeCtx, wasmCompileTimeout)
	compileCtx = experimental.WithCompilationWorkers(compileCtx, wasmCompilationWorkers())
	compiled, err := rt.CompileModule(compileCtx, wasmBytes)
	compileCancel()
	w.compileWG.Done()
	if err != nil {
		_ = rt.Close(context.Background())
		return nil, nil, nil, fmt.Errorf("compile wasm plugin %q: %w", auth.PluginID, err)
	}

	if _, err := wasi_snapshot_preview1.Instantiate(context.Background(), rt); err != nil {
		_ = compiled.Close(context.Background())
		_ = rt.Close(context.Background())
		return nil, nil, nil, fmt.Errorf("instantiate wasi: %w", err)
	}
	if err := w.registerHostModule(context.Background(), rt); err != nil {
		_ = compiled.Close(context.Background())
		_ = rt.Close(context.Background())
		return nil, nil, nil, fmt.Errorf("register verdor host functions: %w", err)
	}

	// Phase 2：Guest `_initialize` 启动预算（仅从编译完成后开始计时，BUG 0107 硬中断保护不变）。
	execInitCtx, execInitCancel := context.WithTimeout(ctx, wasmInitTimeout)
	defer execInitCancel()

	startFns := []string{}
	if _, hasInit := compiled.ExportedFunctions()["_initialize"]; hasInit {
		startFns = []string{"_initialize"}
	}
	modCfg := wazero.NewModuleConfig().
		WithName(auth.PluginID).
		WithStartFunctions(startFns...)

	mod, err := rt.InstantiateModule(withWasmAuth(execInitCtx, auth), compiled, modCfg)
	if err != nil {
		_ = compiled.Close(context.Background())
		_ = rt.Close(context.Background())
		return nil, nil, nil, fmt.Errorf("instantiate wasm plugin %q: %w", auth.PluginID, err)
	}
	return rt, compiled, mod, nil
}

func (w *WasmRuntime) callModule(
	ctx context.Context,
	auth *PluginSessionAuth,
	mod api.Module,
	fnName string,
	req proto.Message,
	resp proto.Message,
) error {
	targetFn := mod.ExportedFunction(fnName)
	if targetFn == nil {
		return fmt.Errorf("wasm plugin %q does not export %q: %w", auth.PluginID, fnName, ErrWasmExportNotFound)
	}

	var (
		reqBytes []byte
		err      error
	)
	if req != nil {
		reqBytes, err = proto.Marshal(req)
		if err != nil {
			return fmt.Errorf("marshal wasm request: %w", err)
		}
	}

	callCtx := withWasmAuth(ctx, auth)
	reqPtr, reqLen, err := writeToGuestMemory(callCtx, mod, reqBytes)
	if err != nil {
		return fmt.Errorf("write request into wasm linear memory: %w", err)
	}
	if reqPtr != 0 && reqLen > 0 {
		defer freeGuestMemory(context.Background(), mod, reqPtr, reqLen)
	}

	results, err := targetFn.Call(callCtx, uint64(reqPtr), uint64(reqLen))
	if err != nil {
		if ctx.Err() != nil {
			return fmt.Errorf("wasm plugin %q %s interrupted: %w", auth.PluginID, fnName, ctx.Err())
		}
		return fmt.Errorf("wasm plugin %q %s failed: %w", auth.PluginID, fnName, err)
	}
	if len(results) == 0 {
		return nil
	}

	packed := results[0]
	respPtr := uint32(packed >> 32)
	respLen := uint32(packed & 0xffffffff)
	if respLen == 0 {
		return nil
	}
	if respPtr != 0 {
		defer freeGuestMemory(context.Background(), mod, respPtr, respLen)
	}

	mem := mod.Memory()
	if mem == nil {
		return errors.New("wasm plugin does not export linear memory")
	}
	outBytes, ok := mem.Read(respPtr, respLen)
	if !ok {
		return fmt.Errorf("wasm response pointer out of range (ptr=%d len=%d)", respPtr, respLen)
	}
	if resp != nil {
		if err := proto.Unmarshal(outBytes, resp); err != nil {
			return fmt.Errorf("unmarshal wasm %s response: %w", fnName, err)
		}
	}
	return nil
}

func (w *WasmRuntime) registerHostModule(ctx context.Context, rt wazero.Runtime) error {
	builder := rt.NewHostModuleBuilder("verdor")

	builder.NewFunctionBuilder().
		WithFunc(func(callCtx context.Context, m api.Module, reqPtr, reqLen uint32) uint64 {
			return w.handleHostBridge(callCtx, m, reqPtr, reqLen, func(auth *PluginSessionAuth, in []byte) (proto.Message, error) {
				var req pluginv1.HttpFetchRequest
				if err := proto.Unmarshal(in, &req); err != nil {
					return &pluginv1.HttpFetchResponse{ErrorMessage: err.Error()}, nil
				}
				if w.callback == nil {
					return &pluginv1.HttpFetchResponse{ErrorMessage: "host callback unavailable"}, nil
				}
				resp, err := w.callback.HttpFetchForAuth(callCtx, auth, &req)
				if err != nil {
					return &pluginv1.HttpFetchResponse{ErrorMessage: err.Error()}, nil
				}
				return resp, nil
			})
		}).
		Export("host_http_fetch")

	builder.NewFunctionBuilder().
		WithFunc(func(callCtx context.Context, m api.Module, reqPtr, reqLen uint32) uint64 {
			return w.handleHostBridge(callCtx, m, reqPtr, reqLen, func(auth *PluginSessionAuth, in []byte) (proto.Message, error) {
				var req pluginv1.GetSecretRequest
				if err := proto.Unmarshal(in, &req); err != nil {
					return &pluginv1.GetSecretResponse{Found: false}, nil
				}
				if w.callback == nil {
					return &pluginv1.GetSecretResponse{Found: false}, nil
				}
				resp, err := w.callback.GetSecretForAuth(callCtx, auth, &req)
				if err != nil {
					return &pluginv1.GetSecretResponse{Found: false}, nil
				}
				return resp, nil
			})
		}).
		Export("host_get_secret")

	builder.NewFunctionBuilder().
		WithFunc(func(callCtx context.Context, m api.Module, reqPtr, reqLen uint32) uint64 {
			return w.handleHostBridge(callCtx, m, reqPtr, reqLen, func(auth *PluginSessionAuth, in []byte) (proto.Message, error) {
				var req pluginv1.GetSettingRequest
				if err := proto.Unmarshal(in, &req); err != nil {
					return &pluginv1.GetSettingResponse{Found: false}, nil
				}
				if w.callback == nil {
					return &pluginv1.GetSettingResponse{Found: false}, nil
				}
				resp, err := w.callback.GetSettingForAuth(callCtx, auth, &req)
				if err != nil {
					return &pluginv1.GetSettingResponse{Found: false}, nil
				}
				return resp, nil
			})
		}).
		Export("host_get_setting")

	builder.NewFunctionBuilder().
		WithFunc(func(callCtx context.Context, m api.Module, reqPtr, reqLen uint32) uint64 {
			return w.handleHostBridge(callCtx, m, reqPtr, reqLen, func(auth *PluginSessionAuth, in []byte) (proto.Message, error) {
				var req pluginv1.EmitUiEffectRequest
				if err := proto.Unmarshal(in, &req); err != nil {
					return &pluginv1.EmitUiEffectResponse{Ok: false}, nil
				}
				if w.callback == nil {
					return &pluginv1.EmitUiEffectResponse{Ok: false}, nil
				}
				resp, err := w.callback.EmitUiEffectForAuth(callCtx, auth, &req)
				if err != nil {
					return &pluginv1.EmitUiEffectResponse{Ok: false}, nil
				}
				return resp, nil
			})
		}).
		Export("host_emit_ui_effect")

	builder.NewFunctionBuilder().
		WithFunc(func(callCtx context.Context, m api.Module, reqPtr, reqLen uint32) uint64 {
			return w.handleHostBridge(callCtx, m, reqPtr, reqLen, func(auth *PluginSessionAuth, in []byte) (proto.Message, error) {
				var req pluginv1.SendSessionPromptRequest
				if err := proto.Unmarshal(in, &req); err != nil {
					return &pluginv1.SendSessionPromptResponse{Ok: false, ErrorMessage: err.Error()}, nil
				}
				if w.callback == nil {
					return &pluginv1.SendSessionPromptResponse{Ok: false, ErrorMessage: "host callback unavailable"}, nil
				}
				resp, err := w.callback.SendSessionPromptForAuth(callCtx, auth, &req)
				if err != nil {
					return &pluginv1.SendSessionPromptResponse{Ok: false, ErrorMessage: err.Error()}, nil
				}
				return resp, nil
			})
		}).
		Export("host_send_session_prompt")

	// Wave 0: host.storage@v1 & EmitPluginLog（100% 共享 *ForAuth 处理器与结构化 PluginErrorInfo）。
	registerWasmHostBridge(w, builder, "host_set_setting",
		func() *pluginv1.SetSettingRequest { return &pluginv1.SetSettingRequest{} },
		func(errInfo *pluginv1.PluginErrorInfo) *pluginv1.SetSettingResponse {
			return &pluginv1.SetSettingResponse{Ok: false, Error: errInfo}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.SetSettingRequest) (*pluginv1.SetSettingResponse, error) {
			return w.callback.SetSettingForAuth(ctx, auth, req)
		},
	)
	registerWasmHostBridge(w, builder, "host_delete_setting",
		func() *pluginv1.DeleteSettingRequest { return &pluginv1.DeleteSettingRequest{} },
		func(errInfo *pluginv1.PluginErrorInfo) *pluginv1.DeleteSettingResponse {
			return &pluginv1.DeleteSettingResponse{Ok: false, Error: errInfo}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.DeleteSettingRequest) (*pluginv1.DeleteSettingResponse, error) {
			return w.callback.DeleteSettingForAuth(ctx, auth, req)
		},
	)
	registerWasmHostBridge(w, builder, "host_list_settings",
		func() *pluginv1.ListSettingsRequest { return &pluginv1.ListSettingsRequest{} },
		func(errInfo *pluginv1.PluginErrorInfo) *pluginv1.ListSettingsResponse {
			return &pluginv1.ListSettingsResponse{Error: errInfo}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.ListSettingsRequest) (*pluginv1.ListSettingsResponse, error) {
			return w.callback.ListSettingsForAuth(ctx, auth, req)
		},
	)
	registerWasmHostBridge(w, builder, "host_emit_plugin_log",
		func() *pluginv1.EmitPluginLogRequest { return &pluginv1.EmitPluginLogRequest{} },
		func(errInfo *pluginv1.PluginErrorInfo) *pluginv1.EmitPluginLogResponse {
			return &pluginv1.EmitPluginLogResponse{Ok: false, Error: errInfo}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.EmitPluginLogRequest) (*pluginv1.EmitPluginLogResponse, error) {
			return w.callback.EmitPluginLogForAuth(ctx, auth, req)
		},
	)

	// Wave 1: 六大核心只读业务域（与 gRPC HostCallbackService 100% 共享 *ForAuth 处理器）。
	w.registerWave1WasmHostBridges(builder)

	// Wave 2: 统一事件订阅与受控会话投递。
	w.registerWave2WasmHostBridges(builder)

	// Wave 4: 经宿主独立审批屏障保护的两阶段文件写回与受控 Git 写操作。
	w.registerWave4WasmHostBridges(builder)

	// Artifact Subsystem: host.artifact@v1 全 Unary 作用域回调（10 项，禁硬抹除）。
	w.registerArtifactWasmHostBridges(builder)

	// Wave 5 (design/0078 v2): host.auth@v1（3 项）与 host.git@v1 提交历史/对比扩展（4 项）。
	w.registerWave5WasmHostBridges(builder)

	// Wave 6 (design/0091): host.window@v1 独立窗口与自由悬浮表面动态控制（4 项）。
	w.registerWave6WasmHostBridges(builder)

	// Wave 7 (design/0097): ai.tools@v1 执行期高频实时进度上报（第 61 项全 Unary 回调）。
	w.registerToolProgressWasmHostBridge(builder)

	_, err := builder.Instantiate(ctx)
	return err
}

// registerWasmHostBridge 将任意强类型 HostCallbackService `*ForAuth` 处理器以零样板方式注册为
// WASM `verdor` 宿主导入函数，确保 gRPC 与 WASM 100% 共享鉴权、作用域边界、脱敏投影与 PluginErrorInfo。
func registerWasmHostBridge[Req proto.Message, Resp proto.Message](
	w *WasmRuntime,
	builder wazero.HostModuleBuilder,
	exportName string,
	newReq func() Req,
	newErrResp func(*pluginv1.PluginErrorInfo) Resp,
	handler func(context.Context, *PluginSessionAuth, Req) (Resp, error),
) {
	builder.NewFunctionBuilder().
		WithFunc(func(callCtx context.Context, m api.Module, reqPtr, reqLen uint32) uint64 {
			return w.handleHostBridge(callCtx, m, reqPtr, reqLen, func(auth *PluginSessionAuth, in []byte) (proto.Message, error) {
				req := newReq()
				if len(in) > 0 {
					if err := proto.Unmarshal(in, req); err != nil {
						return newErrResp(&pluginv1.PluginErrorInfo{
							Code:    pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT,
							Message: err.Error(),
						}), nil
					}
				}
				if w.callback == nil {
					return newErrResp(&pluginv1.PluginErrorInfo{
						Code:    pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE,
						Message: "host callback unavailable",
					}), nil
				}
				resp, err := handler(callCtx, auth, req)
				if err != nil {
					return newErrResp(extractPluginErr(err)), nil
				}
				return resp, nil
			})
		}).
		Export(exportName)
}

func (w *WasmRuntime) handleHostBridge(
	ctx context.Context,
	mod api.Module,
	reqPtr, reqLen uint32,
	fn func(auth *PluginSessionAuth, in []byte) (proto.Message, error),
) uint64 {
	auth := wasmAuthFromContext(ctx)
	if auth == nil || mod == nil || mod.Memory() == nil {
		return 0
	}
	var inBytes []byte
	if reqLen > 0 {
		raw, ok := mod.Memory().Read(reqPtr, reqLen)
		if !ok {
			return 0
		}
		inBytes = append([]byte(nil), raw...)
	}
	respMsg, err := fn(auth, inBytes)
	if err != nil || respMsg == nil {
		return 0
	}
	outBytes, err := proto.Marshal(respMsg)
	if err != nil || len(outBytes) == 0 {
		return 0
	}
	outPtr, outLen, err := writeToGuestMemory(ctx, mod, outBytes)
	if err != nil {
		return 0
	}
	return (uint64(outPtr) << 32) | uint64(outLen)
}

func writeToGuestMemory(ctx context.Context, mod api.Module, data []byte) (uint32, uint32, error) {
	if len(data) == 0 {
		return 0, 0, nil
	}
	allocFn := mod.ExportedFunction(wasmFnAlloc)
	if allocFn == nil {
		return 0, 0, fmt.Errorf("wasm module missing required export %q", wasmFnAlloc)
	}
	res, err := allocFn.Call(ctx, uint64(len(data)))
	if err != nil || len(res) == 0 {
		return 0, 0, fmt.Errorf("call %s(%d): %w", wasmFnAlloc, len(data), err)
	}
	ptr := uint32(res[0])
	mem := mod.Memory()
	if mem == nil {
		return 0, 0, errors.New("wasm module does not export memory")
	}
	if !mem.Write(ptr, data) {
		return 0, 0, fmt.Errorf("write %d bytes at guest ptr %d out of bounds", len(data), ptr)
	}
	return ptr, uint32(len(data)), nil
}

func freeGuestMemory(ctx context.Context, mod api.Module, ptr, size uint32) {
	if ptr == 0 || size == 0 || mod == nil {
		return
	}
	if freeFn := mod.ExportedFunction(wasmFnFree); freeFn != nil {
		_, _ = freeFn.Call(ctx, uint64(ptr), uint64(size))
	}
}
