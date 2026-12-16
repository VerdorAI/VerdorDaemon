package plugin

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
)

// TestDualRuntimeV2ParityEndToEnd 编译并同时运行一对等价的 gRPC 子进程插件与 wasip1/wasm 插件，
// 对同一批输入断言 command.slash@v1、host.storage@v1（SetSetting/EmitPluginLog）与
// host.events@v1（UpdateSubscription/OnEvent）在两种运行时上的行为完全一致。
func TestDualRuntimeV2ParityEndToEnd(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping dual-runtime compilation test in short mode")
	}

	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	repoRoot := filepath.Clean(filepath.Join(wd, "..", ".."))
	pluginsDir := t.TempDir()

	// 1. 编译并部署独立 WASM 插件（parity-wasm）。
	wasmSrcDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(wasmSrcDir, "go.mod"), []byte("module paritywasm\n\ngo 1.24\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wasmSrcDir, "main.go"), []byte(parityWasmPluginSource), 0o600); err != nil {
		t.Fatal(err)
	}
	wasmPluginDir := filepath.Join(pluginsDir, "parity-wasm")
	if err := os.MkdirAll(filepath.Join(wasmPluginDir, "wasm"), 0o700); err != nil {
		t.Fatal(err)
	}
	wasmOut := filepath.Join(wasmPluginDir, "wasm", "plugin.wasm")
	buildWasm := exec.Command("go", "build", "-buildmode=c-shared", "-ldflags=-s -w", "-o", wasmOut, ".")
	buildWasm.Dir = wasmSrcDir
	buildWasm.Env = append(os.Environ(), "GOOS=wasip1", "GOARCH=wasm", "CGO_ENABLED=0")
	if out, err := buildWasm.CombinedOutput(); err != nil {
		t.Fatalf("compile parity wasm plugin failed: %v\n%s", err, string(out))
	}
	writeParityManifest(t, wasmPluginDir, "parity-wasm", "Parity WASM", "wasm", "./wasm/plugin.wasm")

	// 2. 编译并部署独立 gRPC 子进程插件（parity-grpc），使用真实 gRPC + UDS 传输作为对照组。
	grpcSrcDir := filepath.Join(t.TempDir(), "parity-grpc-src")
	if err := os.MkdirAll(grpcSrcDir, 0o700); err != nil {
		t.Fatal(err)
	}
	// 在 repoRoot 同模块临时构建目录中写 main.go，以便直接引用当前版本 pkg/pluginsdk 而零污染 go.mod。
	tmpModGo := "module paritygrpc\n\ngo 1.24\n\nrequire github.com/VerdorAI/VerdorDaemon v0.0.0\n\nreplace github.com/VerdorAI/VerdorDaemon => " + repoRoot + "\n"
	if err := os.WriteFile(filepath.Join(grpcSrcDir, "go.mod"), []byte(tmpModGo), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(grpcSrcDir, "main.go"), []byte(parityGrpcPluginSource), 0o600); err != nil {
		t.Fatal(err)
	}
	grpcPluginDir := filepath.Join(pluginsDir, "parity-grpc")
	if err := os.MkdirAll(filepath.Join(grpcPluginDir, "bin"), 0o700); err != nil {
		t.Fatal(err)
	}
	grpcOut := filepath.Join(grpcPluginDir, "bin", "plugin-server")
	// 复用 VerdorDaemon 模块依赖图（go.work）实现零网络离线编译。
	realGrpcSrcDir, err := filepath.EvalSymlinks(grpcSrcDir)
	if err != nil {
		realGrpcSrcDir = grpcSrcDir
	}
	goWorkFile := filepath.Join(realGrpcSrcDir, "go.work")
	if err := os.WriteFile(goWorkFile, []byte("go 1.26.0\n\nuse (\n\t"+repoRoot+"\n\t"+realGrpcSrcDir+"\n)\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	buildGrpc := exec.Command("go", "build", "-o", grpcOut, ".")
	buildGrpc.Dir = realGrpcSrcDir
	buildGrpc.Env = append(os.Environ(), "CGO_ENABLED=0", "GOWORK="+goWorkFile)
	if out, err := buildGrpc.CombinedOutput(); err != nil {
		t.Fatalf("compile parity grpc plugin failed: %v\n%s", err, string(out))
	}
	writeParityManifest(t, grpcPluginDir, "parity-grpc", "Parity gRPC", "grpc", "./bin/plugin-server")

	sockDir := filepath.Join("/tmp", "vp-par-"+filepath.Base(t.TempDir()))
	defer os.RemoveAll(sockDir)

	broker := NewBroker(BrokerConfig{
		GlobalPluginDirs: []string{pluginsDir},
		PluginDataDir:    t.TempDir(),
		SocketDir:        sockDir,
	})
	defer broker.Close()

	ctx := context.Background()

	// 显式授予两款插件相同的最小权限（遵守敏感权限 Default-Deny 原则）。
	for _, pid := range []string{"parity-wasm", "parity-grpc"} {
		if _, err := broker.SetPluginTrust(ctx, &corev1.SetPluginTrustRequest{
			PluginId:           pid,
			Trusted:            true,
			Enabled:            true,
			GrantedPermissions: []string{"storage:own", "events:session"},
		}); err != nil {
			t.Fatalf("SetPluginTrust(%s) failed: %v", pid, err)
		}
	}

	// 3. 差分验证 command.slash@v1：两运行时均暴露命名空间命令并返回等价结果。
	listCmds, err := broker.ListPluginSlashCommands(ctx, &corev1.ListPluginSlashCommandsRequest{})
	if err != nil {
		t.Fatalf("ListPluginSlashCommands failed: %v", err)
	}
	if len(listCmds.Commands) != 2 {
		t.Fatalf("expected 2 slash commands (wasm + grpc), got %+v", listCmds.Commands)
	}

	wasmRes, err := broker.InvokePluginSlashCommand(ctx, &corev1.InvokePluginSlashCommandRequest{
		PluginId:  "parity-wasm",
		Command:   "/parity-wasm:parity",
		Arguments: "hello-v2",
	})
	if err != nil || !wasmRes.Ok {
		t.Fatalf("WASM InvokePluginSlashCommand failed: res=%+v err=%v", wasmRes, err)
	}
	grpcRes, err := broker.InvokePluginSlashCommand(ctx, &corev1.InvokePluginSlashCommandRequest{
		PluginId:  "parity-grpc",
		Command:   "/parity-grpc:parity",
		Arguments: "hello-v2",
	})
	if err != nil || !grpcRes.Ok {
		t.Fatalf("gRPC InvokePluginSlashCommand failed: res=%+v err=%v", grpcRes, err)
	}
	if wasmRes.OutputMarkdown != grpcRes.OutputMarkdown || wasmRes.ComposeQuote != grpcRes.ComposeQuote {
		t.Fatalf("dual-runtime slash output mismatch: wasm=%+v grpc=%+v", wasmRes, grpcRes)
	}

	// 4. 差分验证 host.storage@v1：两运行时落盘的 Key/Value 完全一致。
	for _, pid := range []string{"parity-wasm", "parity-grpc"} {
		auth := &PluginSessionAuth{
			PluginID: pid,
			DataDir:  filepath.Join(broker.cfg.PluginDataDir, pid),
			Manifest: &Manifest{
				ID:          pid,
				Abilities:   AbilitiesConfig{Uses: []string{"host.storage@v1", "host.events@v1"}},
				Permissions: []string{"storage:own", "events:session"},
			},
			GrantedPermissions: []string{"storage:own", "events:session"},
			Scope: InvocationScope{
				GrantRevision: broker.grants.CurrentRevision(ctx, "", pid),
			},
		}
		settingsResp, err := broker.callback.ListSettingsForAuth(ctx, auth, &pluginv1.ListSettingsRequest{})
		if err != nil {
			t.Fatalf("ListSettingsForAuth(%s) failed: %v", pid, err)
		}
		found := false
		for _, entry := range settingsResp.Entries {
			if entry.Key == "last_slash_arg" && entry.ValueJson == `"hello-v2"` {
				found = true
			}
		}
		if !found {
			t.Fatalf("expected %s host_set_setting to persist last_slash_arg=\"hello-v2\", got %+v", pid, settingsResp.Entries)
		}
	}

	// 5. 差分验证 host.events@v1：同一业务事件同时投递到 WASM 与 gRPC 邮箱并触发等价日志写入。
	delivered := broker.eventRouter.Publish(&pluginv1.PluginEventEnvelope{
		Domain:    "events:session",
		EventType: "SessionChanged",
		SessionId: "sess-parity-1",
	})
	if delivered != 2 {
		t.Fatalf("expected event to enqueue to 2 plugin mailboxes (wasm+grpc), got %d", delivered)
	}

	deadline := time.Now().Add(4 * time.Second)
	for _, pid := range []string{"parity-wasm", "parity-grpc"} {
		logged := false
		for time.Now().Before(deadline) {
			for _, entry := range broker.callback.RecentPluginLogs(pid, 20) {
				if strings.Contains(entry.Message, "parity-event-received") {
					logged = true
					break
				}
			}
			if logged {
				break
			}
			time.Sleep(25 * time.Millisecond)
		}
		if !logged {
			t.Fatalf("expected %s OnEvent to emit parity-event-received log, logs=%+v", pid, broker.callback.RecentPluginLogs(pid, 20))
		}
	}
}

// TestWorkspaceWatchErrorPropagated 验证 events:workspace 宿主监听注册失败时不被静默吞错。
func TestWorkspaceWatchErrorPropagated(t *testing.T) {
	router := NewPluginEventRouter(nil)
	defer router.Close()

	router.SetWorkspaceWatcher(&failingWatchBridge{regErr: errors.New("watch quota exceeded")})
	auth := &PluginSessionAuth{
		PluginID:           "watch-test",
		Manifest:           &Manifest{ID: "watch-test", Abilities: AbilitiesConfig{Uses: []string{"host.events@v1"}}, Permissions: []string{"events:workspace"}},
		GrantedPermissions: []string{"events:workspace"},
	}
	_, err := router.UpdateSubscription(context.Background(), auth, &pluginv1.UpdateEventSubscriptionRequest{
		Domains: []string{"events:workspace"},
	})
	if err == nil || !strings.Contains(err.Error(), "watch quota exceeded") {
		t.Fatalf("expected workspace watch setup error, got %v", err)
	}
}

type failingWatchBridge struct {
	regErr   error
	unregErr error
}

func (f *failingWatchBridge) RegisterPluginWorkspaceWatch(context.Context, string, string, []string) error {
	return f.regErr
}

func (f *failingWatchBridge) UnregisterPluginWorkspaceWatch(context.Context, string) error {
	return f.unregErr
}

func writeParityManifest(t *testing.T, dir, id, displayName, runtimeKind, entrypoint string) {
	t.Helper()
	manifest := map[string]any{
		"schemaVersion": 1,
		"id":            id,
		"displayName":   displayName,
		"version":       "0.1.0",
		"description":   "Dual-runtime v2 parity verification plugin",
		"runtime": map[string]any{
			"kind":       runtimeKind,
			"entrypoint": entrypoint,
		},
		"abilities": map[string]any{
			"provides": []string{"command.slash@v1"},
			"uses":     []string{"host.storage@v1", "host.events@v1"},
		},
		"permissions": []string{"storage:own", "events:session"},
	}
	raw, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "manifest.json"), raw, 0o600); err != nil {
		t.Fatal(err)
	}
}

const parityGrpcPluginSource = `package main

import (
	"context"
	"encoding/json"
	"os"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

type parityPlugin struct{}

func (p *parityPlugin) ListSlashCommands(_ context.Context, _ *pluginsdk.HostClient, _ *pluginv1.ListSlashCommandsRequest) (*pluginv1.ListSlashCommandsResponse, error) {
	return &pluginv1.ListSlashCommandsResponse{
		Commands: []*pluginv1.PluginSlashCommand{{
			Name:         "parity",
			Description:  "Parity check slash command",
			ArgumentHint: "[note]",
		}},
	}, nil
}

func (p *parityPlugin) InvokeSlashCommand(ctx context.Context, host *pluginsdk.HostClient, req *pluginv1.InvokeSlashCommandRequest) (*pluginv1.InvokeSlashCommandResponse, error) {
	args := req.GetArguments()
	if args == "" {
		args = "empty"
	}
	valJSON, _ := json.Marshal(args)
	if host != nil {
		_, _ = host.Storage().SetSetting(ctx, &pluginv1.SetSettingRequest{
			Key:       "last_slash_arg",
			ValueJson: string(valJSON),
		})
		_, _ = host.Events().UpdateSubscription(ctx, &pluginv1.UpdateEventSubscriptionRequest{
			Domains: []string{"events:session"},
		})
	}
	return &pluginv1.InvokeSlashCommandResponse{
		Ok:             true,
		OutputMarkdown: "parity ok: " + args,
		ComposeQuote:   "quote:" + args,
	}, nil
}

func (p *parityPlugin) OnEvent(ctx context.Context, host *pluginsdk.HostClient, req *pluginv1.OnEventRequest) (*pluginv1.OnEventResponse, error) {
	if host != nil {
		_, _ = host.Storage().EmitLog(ctx, &pluginv1.EmitPluginLogRequest{
			Level:   pluginv1.PluginLogLevel_PLUGIN_LOG_LEVEL_INFO,
			Message: "parity-event-received",
		})
	}
	var ack uint64
	for _, ev := range req.GetEvents() {
		if ev.GetCursor() > ack {
			ack = ev.GetCursor()
		}
	}
	return &pluginv1.OnEventResponse{Ok: true, AckCursor: ack}, nil
}

func main() {
	p := &parityPlugin{}
	if err := pluginsdk.Serve(pluginsdk.ServeConfig{
		PluginID:          "parity-grpc",
		Version:           "0.1.0",
		ProvidedAbilities: []string{pluginsdk.AbilityCommandSlash},
		UsedAbilities:     []string{pluginsdk.AbilityHostStorage, pluginsdk.AbilityHostEvents},
		Events:            p,
		SlashCommands:     p,
	}); err != nil {
		os.Exit(1)
	}
}
`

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

	var setReq []byte
	setReq = appendString(setReq, 1, "last_slash_arg")
	setReq = appendString(setReq, 2, "\""+args+"\"")
	_ = hostSetSetting(ptrOf(setReq), uint32(len(setReq)))

	var subReq []byte
	subReq = appendString(subReq, 1, "events:session")
	_ = hostUpdateEventSubscription(ptrOf(subReq), uint32(len(subReq)))

	var resp []byte
	resp = appendVarintField(resp, 1, 1)
	resp = appendString(resp, 2, "parity ok: "+args)
	resp = appendString(resp, 3, "quote:"+args)
	return writeOut(resp)
}

//go:wasmexport verdor_on_event
func verdorOnEvent(ptr, length uint32) uint64 {
	var logReq []byte
	logReq = appendVarintField(logReq, 1, 2)
	logReq = appendString(logReq, 2, "parity-event-received")
	_ = hostEmitPluginLog(ptrOf(logReq), uint32(len(logReq)))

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
