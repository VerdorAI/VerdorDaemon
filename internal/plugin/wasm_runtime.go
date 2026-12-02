package plugin

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"sync"

	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
	"github.com/tetratelabs/wazero/imports/wasi_snapshot_preview1"
	pluginv1 "github.com/zephyr-agentic/ZephyrDaemon/gen/verdor/plugin/v1"
	"google.golang.org/protobuf/proto"
)

const (
	// wasmMemoryLimitPages caps each WASM plugin instance at 64 MiB (1024 * 64 KiB pages).
	wasmMemoryLimitPages uint32 = 1024

	// Linear-memory ABI exported function names expected from a Verdor WASM plugin.
	wasmFnAlloc           = "verdor_alloc"
	wasmFnFree            = "verdor_free"
	wasmFnHandshake       = "verdor_handshake"
	wasmFnHealthCheck     = "verdor_health_check"
	wasmFnCallTool        = "verdor_call_tool"
	wasmFnGetView         = "verdor_get_view"
	wasmFnInvokeAction    = "verdor_invoke_action"
	wasmFnRenderTui       = "verdor_render_tui"
	wasmFnResolveLinkCard = "verdor_resolve_link_card"
	wasmFnGetBoardStatus  = "verdor_get_board_status"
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
	mu   sync.Mutex
	hash string
	rt   wazero.Runtime
	mod  api.Module
}

func (inst *warmWasmInstance) close() {
	if inst.mod != nil {
		_ = inst.mod.Close(context.Background())
		inst.mod = nil
	}
	if inst.rt != nil {
		_ = inst.rt.Close(context.Background())
		inst.rt = nil
	}
}

// WasmRuntime executes zero-trust, in-process, zero-CGO WASM plugins via tetratelabs/wazero.
// It shares a compilation cache and maintains a warm per-plugin instance (evicted immediately
// on any context timeout or trap) so steady-state calls run in microseconds while still
// guaranteeing hard interruption of infinite loops via WithCloseOnContextDone(true).
type WasmRuntime struct {
	callback  *HostCallbackHub
	compCache wazero.CompilationCache

	mu        sync.Mutex
	instances map[string]*warmWasmInstance // key: pluginID + "\x00" + wasmPath
}

// NewWasmRuntime creates a WasmRuntime sharing callback's permission guards.
func NewWasmRuntime(callback *HostCallbackHub) *WasmRuntime {
	return &WasmRuntime{
		callback:  callback,
		compCache: wazero.NewCompilationCache(),
		instances: make(map[string]*warmWasmInstance),
	}
}

// Close closes all warm WASM instances and releases the compilation cache.
func (w *WasmRuntime) Close() error {
	w.mu.Lock()
	all := w.instances
	w.instances = make(map[string]*warmWasmInstance)
	w.mu.Unlock()

	for _, inst := range all {
		inst.mu.Lock()
		inst.close()
		inst.mu.Unlock()
	}
	if w.compCache != nil {
		return w.compCache.Close(context.Background())
	}
	return nil
}

// Invoke loads or reuses a warm wazero instance for wasmPath, writes req protobuf bytes
// into linear memory via verdor_alloc, invokes fnName(ptr, len) -> (respPtr << 32 | respLen),
// and unmarshals resp.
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
	wasmBytes, err := os.ReadFile(wasmPath)
	if err != nil {
		return fmt.Errorf("read wasm module %q: %w", wasmPath, err)
	}
	sum := sha256.Sum256(wasmBytes)
	hash := hex.EncodeToString(sum[:])

	key := auth.PluginID + "\x00" + wasmPath
	w.mu.Lock()
	inst, ok := w.instances[key]
	if !ok {
		inst = &warmWasmInstance{}
		w.instances[key] = inst
	}
	w.mu.Unlock()

	inst.mu.Lock()
	defer inst.mu.Unlock()

	if inst.mod == nil || inst.hash != hash {
		inst.close()
		// Keep the warm module bound to a non-canceled background context so
		// WithCloseOnContextDone(true) only interrupts individual guest calls via callCtx.
		rt, mod, instErr := w.instantiate(context.Background(), auth, wasmBytes)
		if instErr != nil {
			return instErr
		}
		inst.rt = rt
		inst.mod = mod
		inst.hash = hash
	}

	err = w.callModule(ctx, auth, inst.mod, fnName, req, resp)
	if err != nil {
		// Evict the instance on any trap or context cancellation so the next call gets a clean VM.
		if ctx.Err() != nil || inst.mod.IsClosed() {
			inst.close()
		}
		return err
	}
	return nil
}

// InvokeBytes executes fnName on a fresh isolated wazero instance built from raw wasmBytes.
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
	rt, mod, err := w.instantiate(ctx, auth, wasmBytes)
	if err != nil {
		return err
	}
	defer func() {
		_ = mod.Close(context.Background())
		_ = rt.Close(context.Background())
	}()
	return w.callModule(ctx, auth, mod, fnName, req, resp)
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

	_, err := builder.Instantiate(ctx)
	return err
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
