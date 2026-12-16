package plugin

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
	"github.com/tetratelabs/wazero/imports/wasi_snapshot_preview1"
	"google.golang.org/protobuf/proto"
)

// ==============================
// 导出零信任 WASM 沙盒运行时
// ==============================

// WasmRuntime 基于 tetratelabs/wazero 在进程内无 CGO 地执行零信任 WASM 插件。
//
// 运行时共享全局编译缓存并按 `(pluginID, wasmPath)` 维护热实例以实现微秒级稳态调用；
// 当任一次调用触发 Context 超时、取消或 guest trap 时立即驱逐热实例，结合
// `WithCloseOnContextDone(true)` 确保对无限循环的硬中断能力。
type WasmRuntime struct {
	callback  *HostCallbackHub        // 复用的宿主权限反向代理中心
	compCache wazero.CompilationCache // 跨模块共享的 wazero 编译缓存

	mu        sync.Mutex                   // 保护 instances 注册表并发访问的互斥锁
	instances map[string]*warmWasmInstance // 热实例表，键格式为 pluginID + "\x00" + wasmPath
}

// NewWasmRuntime 创建与 callback 共享同一套权限守卫的 [WasmRuntime] 实例。
func NewWasmRuntime(callback *HostCallbackHub) *WasmRuntime {
	return &WasmRuntime{
		callback:  callback,
		compCache: wazero.NewCompilationCache(),
		instances: make(map[string]*warmWasmInstance),
	}
}

// Close 关闭全部缓存的热 WASM 实例并释放底层编译缓存；支持安全重复调用。
func (w *WasmRuntime) Close() error {
	w.mu.Lock()
	all := w.instances
	w.instances = make(map[string]*warmWasmInstance)
	w.mu.Unlock()

	for _, inst := range all {
		closeCtx, cancel := context.WithTimeout(context.Background(), wasmCloseTimeout)
		if inst.lock(closeCtx) == nil {
			inst.close()
			inst.unlock()
		}
		cancel()
	}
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

// Invoke 加载或复用 wasmPath 对应的热 wazero 实例，将 req 编码写入线性内存（通过 verdor_alloc），
// 调用导出函数 `fnName(ptr, len) -> (respPtr << 32 | respLen)` 并将结果反序列化至 resp。
//
// 若磁盘文件哈希变更则自动重建实例；若调用被 ctx 取消或模块异常关闭，则立即销毁热实例以便下次冷启动恢复。
// BUG 0107：热实例互斥等待与首次编译/_initialize 均受调用方 ctx 与独立初始化时间预算约束，杜绝绕过超时锁死。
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
	wasmBytes, err := os.ReadFile(wasmPath)
	if err != nil {
		return fmt.Errorf("read wasm module %q: %w", wasmPath, err)
	}
	hash := utility.SHA256Hex(wasmBytes)

	key := auth.PluginID + "\x00" + wasmPath
	w.mu.Lock()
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

	if inst.mod == nil || inst.hash != hash {
		inst.close()
		initCtx, initCancel := context.WithTimeout(ctx, wasmInitTimeout)
		rt, mod, instErr := w.instantiate(initCtx, auth, wasmBytes)
		initCancel()
		if instErr != nil {
			return instErr
		}
		inst.rt = rt
		inst.mod = mod
		inst.hash = hash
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
	initCtx, initCancel := context.WithTimeout(ctx, wasmInitTimeout)
	rt, mod, err := w.instantiate(initCtx, auth, wasmBytes)
	initCancel()
	if err != nil {
		return err
	}
	defer func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), wasmCloseTimeout)
		defer closeCancel()
		_ = mod.Close(closeCtx)
		_ = rt.Close(closeCtx)
	}()
	return w.callModule(ctx, auth, mod, fnName, req, resp)
}

// ==============================
// 私有 ABI 常量、热实例与宿主桥接
// ==============================

// WASM 内存上限、生命周期预算与线性内存 ABI 导出函数名常量。
const (
	wasmInitTimeout             = 15 * time.Second           // 首次编译与 _initialize 启动硬预算（BUG 0107）
	wasmCloseTimeout            = 5 * time.Second            // 实例与编译缓存关闭预算
	wasmMemoryLimitPages uint32 = 1024                       // 单个 WASM 实例最大线性内存页数（64 MiB）
	wasmFnAlloc                  = "verdor_alloc"             // 宿主向 guest 申请线性内存块的导出函数名
	wasmFnFree                   = "verdor_free"              // 宿主释放 guest 线性内存块的导出函数名
	wasmFnHandshake              = "verdor_handshake"         // 握手探测导出函数名
	wasmFnHealthCheck            = "verdor_health_check"      // 健康检查导出函数名
	wasmFnCallTool               = "verdor_call_tool"         // AI 工具调用 ABI 导出函数名
	wasmFnGetView                = "verdor_get_view"          // SDUI 视图查询 ABI 导出函数名
	wasmFnInvokeAction           = "verdor_invoke_action"     // UI 动作执行 ABI 导出函数名
	wasmFnRenderTui              = "verdor_render_tui"        // TUI 帧渲染 ABI 导出函数名
	wasmFnResolveLinkCard        = "verdor_resolve_link_card"      // 链接卡片解析 ABI 导出函数名
	wasmFnGetBoardStatus         = "verdor_get_board_status"       // 状态面板指标 ABI 导出函数名
	wasmFnOnEvent                = "verdor_on_event"               // 异步事件批次派发 ABI 导出函数名
	wasmFnListSlashCommands      = "verdor_list_slash_commands"    // 斜杠命令发现 ABI 导出函数名
	wasmFnInvokeSlashCommand     = "verdor_invoke_slash_command"   // 斜杠命令执行 ABI 导出函数名
	wasmFnCompleteMention        = "verdor_complete_mention"       // 外部资源 Mention 补全 ABI 导出函数名
	wasmFnResolveMention         = "verdor_resolve_mention"        // 外部资源 Mention 展开 ABI 导出函数名
	wasmFnSuggestCommitMessage   = "verdor_suggest_commit_message" // 提交说明草稿生成 ABI 导出函数名
)

type wasmAuthCtxKey struct{}

func withWasmAuth(ctx context.Context, auth *PluginSessionAuth) context.Context {
	return context.WithValue(ctx, wasmAuthCtxKey{}, auth)
}

func wasmAuthFromContext(ctx context.Context) *PluginSessionAuth {
	auth, _ := ctx.Value(wasmAuthCtxKey{}).(*PluginSessionAuth)
	return auth
}

type warmWasmInstance struct {
	sem  chan struct{}  // 支持 Context 取消的容量为 1 的互斥信号量（BUG 0107）
	hash string         // 当前实例化模块对应的 WASM 字节码 SHA-256 摘要
	rt   wazero.Runtime // 承载模块生命周期的 wazero 运行时
	mod  api.Module     // 已实例化并保留状态的 WASM 模块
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
	if inst.rt != nil {
		_ = inst.rt.Close(closeCtx)
		inst.rt = nil
	}
}

func (w *WasmRuntime) instantiate(
	ctx context.Context,
	auth *PluginSessionAuth,
	wasmBytes []byte,
) (wazero.Runtime, api.Module, error) {
	rtCfg := wazero.NewRuntimeConfig().
		WithCloseOnContextDone(true).
		WithMemoryLimitPages(wasmMemoryLimitPages)
	if w.compCache != nil {
		rtCfg = rtCfg.WithCompilationCache(w.compCache)
	}

	rt := wazero.NewRuntimeWithConfig(context.Background(), rtCfg)

	if _, err := wasi_snapshot_preview1.Instantiate(context.Background(), rt); err != nil {
		_ = rt.Close(context.Background())
		return nil, nil, fmt.Errorf("instantiate wasi: %w", err)
	}
	if err := w.registerHostModule(context.Background(), rt); err != nil {
		_ = rt.Close(context.Background())
		return nil, nil, fmt.Errorf("register verdor host functions: %w", err)
	}

	compiled, err := rt.CompileModule(ctx, wasmBytes)
	if err != nil {
		_ = rt.Close(context.Background())
		return nil, nil, fmt.Errorf("compile wasm plugin %q: %w", auth.PluginID, err)
	}

	startFns := []string{}
	if _, hasInit := compiled.ExportedFunctions()["_initialize"]; hasInit {
		startFns = []string{"_initialize"}
	}
	modCfg := wazero.NewModuleConfig().
		WithName(auth.PluginID).
		WithStartFunctions(startFns...)

	mod, err := rt.InstantiateModule(withWasmAuth(ctx, auth), compiled, modCfg)
	if err != nil {
		_ = rt.Close(context.Background())
		return nil, nil, fmt.Errorf("instantiate wasm plugin %q: %w", auth.PluginID, err)
	}
	return rt, mod, nil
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
		return fmt.Errorf("wasm plugin %q does not export %q", auth.PluginID, fnName)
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
