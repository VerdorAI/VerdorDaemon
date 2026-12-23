package plugin

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
)

// minimalInfiniteInitWasm 构造一个合法的最小 WASM 二进制：
// 导出 `_initialize() -> ()`，函数体为无限循环 `(loop (br 0))`。
func minimalInfiniteInitWasm() []byte {
	return []byte{
		// Magic + version
		0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00,
		// Type section (id=1): 1 type: () -> ()
		0x01, 0x04, 0x01, 0x60, 0x00, 0x00,
		// Function section (id=3): 1 func of type 0
		0x03, 0x02, 0x01, 0x00,
		// Export section (id=7): export "_initialize" -> func 0
		0x07, 0x0f, 0x01, 0x0b,
		'_', 'i', 'n', 'i', 't', 'i', 'a', 'l', 'i', 'z', 'e',
		0x00, 0x00,
		// Code section (id=10): body = (loop (br 0)) end
		0x0a, 0x09, 0x01, 0x07, 0x00, 0x03, 0x40, 0x0c, 0x00, 0x0b, 0x0b,
	}
}

func TestBug0107_WasmInitRespectsTimeoutAndCancellableLock(t *testing.T) {
	dir := t.TempDir()
	wasmPath := filepath.Join(dir, "hang_init.wasm")
	if err := os.WriteFile(wasmPath, minimalInfiniteInitWasm(), 0o600); err != nil {
		t.Fatalf("write wasm: %v", err)
	}

	rt := NewWasmRuntime(nil)
	defer func() { _ = rt.Close() }()

	auth := &PluginSessionAuth{
		PluginID: "hang-init-plugin",
		Manifest: &Manifest{ID: "hang-init-plugin"},
	}

	// 1. 首次调用卡死在 _initialize：必须在 ctx 预算内被硬中断并释放热实例锁。
	firstDone := make(chan error, 1)
	firstStart := time.Now()
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
		defer cancel()
		firstDone <- rt.Invoke(ctx, auth, wasmPath, wasmFnHealthCheck, &pluginv1.HealthCheckRequest{}, &pluginv1.HealthCheckResponse{})
	}()

	// 2. 第二个并发调用在等锁期间取消：必须立刻退出，不得死等第一个调用结束。
	time.Sleep(30 * time.Millisecond)
	secondStart := time.Now()
	ctx2, cancel2 := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer cancel2()
	err2 := rt.Invoke(ctx2, auth, wasmPath, wasmFnHealthCheck, &pluginv1.HealthCheckRequest{}, &pluginv1.HealthCheckResponse{})
	secondElapsed := time.Since(secondStart)
	if err2 == nil {
		t.Fatalf("expected second Invoke to fail on lock/init timeout")
	}
	if secondElapsed > 200*time.Millisecond {
		t.Fatalf("second caller waited too long (%v), lock is not context-cancellable", secondElapsed)
	}

	err1 := <-firstDone
	firstElapsed := time.Since(firstStart)
	if err1 == nil {
		t.Fatalf("expected first Invoke to abort hung _initialize")
	}
	if firstElapsed > 1500*time.Millisecond {
		t.Fatalf("hung _initialize bypassed context timeout: elapsed=%v err=%v", firstElapsed, err1)
	}
}

func TestWasmPrecompileRejectsSymlinkAndClosesRaceFree(t *testing.T) {
	dir := t.TempDir()
	realPath := filepath.Join(dir, "real.wasm")
	if err := os.WriteFile(realPath, minimalInfiniteInitWasm(), 0o600); err != nil {
		t.Fatalf("write wasm: %v", err)
	}
	linkPath := filepath.Join(dir, "link.wasm")
	if err := os.Symlink(realPath, linkPath); err != nil {
		t.Fatalf("symlink wasm: %v", err)
	}

	rt := NewWasmRuntime(nil)
	if err := rt.Precompile(context.Background(), linkPath); err == nil {
		t.Fatalf("expected Precompile to reject symlink wasm module")
	}

	// 验证 PrecompileAsync 与 Close 并发调用零数据竞争且不阻塞关闭。
	rt.PrecompileAsync(realPath)
	if err := rt.Close(); err != nil {
		t.Fatalf("WasmRuntime.Close returned error: %v", err)
	}
	// 重复 Close 幂等且关闭后 Precompile 立刻返回取消错误。
	if err := rt.Close(); err != nil {
		t.Fatalf("second WasmRuntime.Close returned error: %v", err)
	}
	if err := rt.Precompile(context.Background(), realPath); err == nil {
		t.Fatalf("expected Precompile on closed runtime to fail")
	}
}
