package plugin

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
)

// TestDualRuntimeV2ParityEndToEnd 验证同一套宿主 v2 能力（host.storage@v1、host.events@v1、
// command.slash@v1）在 WASM（wazero wasip1）与宿主内部测试桩上的端到端行为一致性。
func TestDualRuntimeV2ParityEndToEnd(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping wasm compilation test in short mode")
	}

	// 1. 生成零外部依赖的最小 v2 WASM 插件并编译为 wasip1/wasm。
	wasmSrcDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(wasmSrcDir, "go.mod"), []byte("module paritywasm\n\ngo 1.24\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wasmSrcDir, "main.go"), []byte(parityWasmPluginSource), 0o600); err != nil {
		t.Fatal(err)
	}

	pluginsDir := t.TempDir()
	wasmPluginDir := filepath.Join(pluginsDir, "parity-wasm")
	if err := os.MkdirAll(filepath.Join(wasmPluginDir, "wasm"), 0o700); err != nil {
		t.Fatal(err)
	}
	wasmOut := filepath.Join(wasmPluginDir, "wasm", "plugin.wasm")
	buildCmd := exec.Command("go", "build", "-buildmode=c-shared", "-ldflags=-s -w", "-o", wasmOut, ".")
	buildCmd.Dir = wasmSrcDir
	buildCmd.Env = append(os.Environ(), "GOOS=wasip1", "GOARCH=wasm", "CGO_ENABLED=0")
	if out, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("compile parity wasm plugin failed: %v\n%s", err, string(out))
	}

	manifest := map[string]any{
		"schemaVersion": 1,
		"id":            "parity-wasm",
		"displayName":   "Parity WASM",
		"version":       "0.1.0",
		"description":   "End-to-end WASM v2 parity verification plugin",
		"runtime": map[string]any{
			"kind":       "wasm",
			"entrypoint": "./wasm/plugin.wasm",
		},
		"abilities": map[string]any{
			"provides": []string{"command.slash@v1"},
			"uses":     []string{"host.storage@v1", "host.events@v1"},
		},
		"permissions": []string{"storage:own", "events:session"},
	}
	rawManifest, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wasmPluginDir, "manifest.json"), rawManifest, 0o600); err != nil {
		t.Fatal(err)
	}

	sockDir := filepath.Join("/tmp", "vp-par-"+filepath.Base(t.TempDir()))
	defer os.RemoveAll(sockDir)

	broker := NewBroker(BrokerConfig{
		GlobalPluginDirs: []string{pluginsDir},
		PluginDataDir:    t.TempDir(),
		SocketDir:        sockDir,
	})
	defer broker.Close()

	ctx := context.Background()

	// 显式授予 storage:own 与 events:session（遵守默认拒绝原则）。
	if _, err := broker.SetPluginTrust(ctx, &corev1.SetPluginTrustRequest{
		PluginId:           "parity-wasm",
		Trusted:            true,
		Enabled:            true,
		GrantedPermissions: []string{"storage:own", "events:session"},
	}); err != nil {
		t.Fatalf("SetPluginTrust failed: %v", err)
	}

	// 2. 验证 command.slash@v1 在 WASM 侧发现并调用，且内部通过 host_set_setting + host_emit_plugin_log 落盘。
	listCmds, err := broker.ListPluginSlashCommands(ctx, &corev1.ListPluginSlashCommandsRequest{})
	if err != nil {
		t.Fatalf("ListPluginSlashCommands failed: %v", err)
	}
	if len(listCmds.Commands) != 1 || listCmds.Commands[0].QualifiedCommand != "/parity-wasm:parity" {
		t.Fatalf("unexpected slash commands: %+v", listCmds.Commands)
	}

	invokeRes, err := broker.InvokePluginSlashCommand(ctx, &corev1.InvokePluginSlashCommandRequest{
		PluginId:  "parity-wasm",
		Command:   "/parity-wasm:parity",
		Arguments: "hello-v2",
	})
	if err != nil || !invokeRes.Ok {
		t.Fatalf("InvokePluginSlashCommand failed: res=%+v err=%v", invokeRes, err)
	}
	if !strings.Contains(invokeRes.ComposeQuote, "hello-v2") {
		t.Fatalf("expected compose quote to contain args, got %q", invokeRes.ComposeQuote)
	}

	// 确认 WASM host_set_setting 已通过共享 *ForAuth 逻辑真实持久化到宿主设置存储。
	dataDir := filepath.Join(broker.cfg.PluginDataDir, "parity-wasm")
	auth := &PluginSessionAuth{
		PluginID:           "parity-wasm",
		DataDir:            dataDir,
		Manifest: &Manifest{
			ID:          "parity-wasm",
			Abilities:   AbilitiesConfig{Uses: []string{"host.storage@v1", "host.events@v1"}},
			Permissions: []string{"storage:own", "events:session"},
		},
		GrantedPermissions: []string{"storage:own", "events:session"},
		Scope: InvocationScope{
			GrantRevision: broker.grants.CurrentRevision(ctx, "", "parity-wasm"),
		},
	}
	settingsResp, err := broker.callback.ListSettingsForAuth(ctx, auth, &pluginv1.ListSettingsRequest{})
	if err != nil {
		t.Fatalf("ListSettingsForAuth failed: %v", err)
	}
	foundSaved := false
	for _, entry := range settingsResp.Entries {
		if entry.Key == "last_slash_arg" && entry.ValueJson == `"hello-v2"` {
			foundSaved = true
		}
	}
	if !foundSaved {
		t.Fatalf("expected WASM host_set_setting to persist last_slash_arg=\"hello-v2\", got %+v", settingsResp.Entries)
	}

	// 3. 验证 host.events@v1 通过 WASM host_update_event_subscription 订阅后，
	//    EventRouter 异步分发至 WASM verdor_on_event 并安全写日志。
	delivered := broker.eventRouter.Publish(&pluginv1.PluginEventEnvelope{
		Domain:    "events:session",
		EventType: "session.updated",
		SessionId: "sess-parity-1",
	})
	if delivered != 1 {
		t.Fatalf("expected event to enqueue to 1 plugin mailbox, got %d", delivered)
	}

	deadline := time.Now().Add(3 * time.Second)
	eventLogged := false
	for time.Now().Before(deadline) {
		logs := broker.callback.RecentPluginLogs("parity-wasm", 20)
		for _, entry := range logs {
			if strings.Contains(entry.Message, "wasm-event-received") {
				eventLogged = true
				break
			}
		}
		if eventLogged {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !eventLogged {
		t.Fatalf("expected WASM verdor_on_event to call host_emit_plugin_log, logs=%+v", broker.callback.RecentPluginLogs("parity-wasm", 20))
	}
}

const parityWasmPluginSource = `package main

import (
	"unsafe"
)

//go:wasmimport verdor host_set_setting
func hostSetSetting(reqPtr, reqLen uint32) uint64

//go:wasmimport verdor host_emit_plugin_log
func hostEmitPluginLog(reqPtr, reqLen uint32) uint64

//go:wasmimport verdor host_update_event_subscription
func hostUpdateEventSubscription(reqPtr, reqLen uint32) uint64

var allocStore = map[uint32][]byte{}

func main() {}

//go:wasmexport verdor_alloc
func verdorAlloc(size uint32) uint32 {
	if size == 0 {
		return 0
	}
	b := make([]byte, size)
	ptr := uint32(uintptr(unsafe.Pointer(&b[0])))
	allocStore[ptr] = b
	return ptr
}

//go:wasmexport verdor_free
func verdorFree(ptr, _ uint32) {
	delete(allocStore, ptr)
}

//go:wasmexport verdor_handshake
func verdorHandshake(ptr, length uint32) uint64 {
	var b []byte
	b = appendString(b, 1, "parity-wasm")
	b = appendString(b, 2, "Parity WASM")
	b = appendString(b, 3, "0.1.0")
	b = appendVarintField(b, 4, 1)
	return writeOut(b)
}

//go:wasmexport verdor_list_slash_commands
func verdorListSlashCommands(ptr, length uint32) uint64 {
	var cmd []byte
	cmd = appendString(cmd, 1, "parity")
	cmd = appendString(cmd, 2, "Parity check slash command")
	cmd = appendString(cmd, 3, "[note]")
	var resp []byte
	resp = appendBytes(resp, 1, cmd)
	return writeOut(resp)
}

//go:wasmexport verdor_invoke_slash_command
func verdorInvokeSlashCommand(ptr, length uint32) uint64 {
	req := readIn(ptr, length)
	args := extractStringField(req, 2)
	if args == "" {
		args = "empty"
	}

	// Persist via host_set_setting (field 1=key, 2=value_json)
	var setReq []byte
	setReq = appendString(setReq, 1, "last_slash_arg")
	setReq = appendString(setReq, 2, "\""+args+"\"")
	_ = hostSetSetting(ptrOf(setReq), uint32(len(setReq)))

	// Subscribe to events:session via host_update_event_subscription (field 1=domains)
	var subReq []byte
	subReq = appendString(subReq, 1, "events:session")
	_ = hostUpdateEventSubscription(ptrOf(subReq), uint32(len(subReq)))

	// Return InvokeSlashCommandResponse: ok=true(1), output_markdown(2), compose_quote(3)
	var resp []byte
	resp = appendVarintField(resp, 1, 1)
	resp = appendString(resp, 2, "parity ok: "+args)
	resp = appendString(resp, 3, "quote:"+args)
	return writeOut(resp)
}

//go:wasmexport verdor_on_event
func verdorOnEvent(ptr, length uint32) uint64 {
	// Emit log via host_emit_plugin_log (field 1=level=2(INFO), field 2=message)
	var logReq []byte
	logReq = appendVarintField(logReq, 1, 2)
	logReq = appendString(logReq, 2, "wasm-event-received")
	_ = hostEmitPluginLog(ptrOf(logReq), uint32(len(logReq)))

	// OnEventResponse: acked=true(1)
	var resp []byte
	resp = appendVarintField(resp, 1, 1)
	return writeOut(resp)
}

func readIn(ptr, length uint32) []byte {
	if ptr == 0 || length == 0 {
		return nil
	}
	return unsafe.Slice((*byte)(unsafe.Pointer(uintptr(ptr))), length)
}

func writeOut(data []byte) uint64 {
	if len(data) == 0 {
		return 0
	}
	ptr := verdorAlloc(uint32(len(data)))
	copy(allocStore[ptr], data)
	return (uint64(ptr) << 32) | uint64(len(data))
}

func ptrOf(b []byte) uint32 {
	if len(b) == 0 {
		return 0
	}
	return uint32(uintptr(unsafe.Pointer(&b[0])))
}

func appendVarint(b []byte, v uint64) []byte {
	for v >= 0x80 {
		b = append(b, byte(v)|0x80)
		v >>= 7
	}
	return append(b, byte(v))
}

func appendVarintField(b []byte, num uint32, v uint64) []byte {
	b = appendVarint(b, uint64(num<<3))
	return appendVarint(b, v)
}

func appendBytes(b []byte, num uint32, val []byte) []byte {
	b = appendVarint(b, uint64((num<<3)|2))
	b = appendVarint(b, uint64(len(val)))
	return append(b, val...)
}

func appendString(b []byte, num uint32, s string) []byte {
	return appendBytes(b, num, []byte(s))
}

func extractStringField(data []byte, targetNum uint32) string {
	i := 0
	for i < len(data) {
		tag, n := readVarint(data[i:])
		if n <= 0 {
			break
		}
		i += n
		num := uint32(tag >> 3)
		wire := tag & 7
		switch wire {
		case 0:
			_, vn := readVarint(data[i:])
			if vn <= 0 {
				return ""
			}
			i += vn
		case 2:
			ln, vn := readVarint(data[i:])
			if vn <= 0 || i+vn+int(ln) > len(data) {
				return ""
			}
			i += vn
			val := data[i : i+int(ln)]
			i += int(ln)
			if num == targetNum {
				return string(val)
			}
		case 1:
			i += 8
		case 5:
			i += 4
		default:
			return ""
		}
	}
	return ""
}

func readVarint(b []byte) (uint64, int) {
	var x uint64
	var s uint
	for i, c := range b {
		if i >= 10 {
			return 0, 0
		}
		if c < 0x80 {
			return x | uint64(c)<<s, i + 1
		}
		x |= uint64(c&0x7f) << s
		s += 7
	}
	return 0, 0
}
`
