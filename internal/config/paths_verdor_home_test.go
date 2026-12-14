package config

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestCanonicalPathForHashStaticVectors(t *testing.T) {
	cases := []struct {
		name   string
		input  string
		goos   string
		want8  string
		want12 string
	}{
		{
			name:   "unix_standard",
			input:  "/private/tmp/verdor-dev/verdor-runtime",
			goos:   "darwin",
			want8:  "d3240740",
			want12: "d32407408b43",
		},
		{
			name:   "unix_utf8_cjk",
			input:  "/private/tmp/幽篁测试/verdor-runtime",
			goos:   "linux",
			want8:  "1c489696",
			want12: "1c489696fad2",
		},
		{
			name:   "windows_normalized",
			input:  `C:\Users\Dev\AppData\Roaming\verdor-desktop\verdor-runtime\`,
			goos:   "windows",
			want8:  "a0cea7bf",
			want12: "a0cea7bf5301",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h8, h12, _ := ComputeRootHash(tc.input, tc.goos)
			if h8 != tc.want8 || h12 != tc.want12 {
				t.Fatalf("ComputeRootHash(%q, %q) = (%s, %s), want (%s, %s) [canonical=%q]",
					tc.input, tc.goos, h8, h12, tc.want8, tc.want12, CanonicalPathForHash(tc.input, tc.goos))
			}
		})
	}
}

func TestResolvePathsFourLevelPriorityAndRealHome(t *testing.T) {
	realHome, err := os.UserHomeDir()
	if err != nil {
		t.Fatalf("UserHomeDir: %v", err)
	}
	base := t.TempDir()
	explicitVH := filepath.Join(base, "explicit-vh")
	explicitHome := filepath.Join(base, "explicit-home")
	envVH := filepath.Join(base, "env-vh")

	withEnv := func(v string) Option {
		return func(o *options) {
			o.getenv = func(k string) string {
				if k == "VERDOR_HOME" {
					return v
				}
				return ""
			}
		}
	}

	cases := []struct {
		name     string
		opts     []Option
		wantRoot string
		wantHome string
		wantErr  error
	}{
		{
			name:     "with_verdor_home_wins_all",
			opts:     []Option{WithVerdorHome(explicitVH), WithHomeDir(explicitHome), withEnv(envVH)},
			wantRoot: explicitVH,
			wantHome: explicitHome,
		},
		{
			name:     "with_verdor_home_preserves_real_home",
			opts:     []Option{WithVerdorHome(explicitVH), withEnv(envVH)},
			wantRoot: explicitVH,
			wantHome: filepath.Clean(realHome),
		},
		{
			name:     "explicit_home_wins_over_env_verdor_home",
			opts:     []Option{WithHomeDir(explicitHome), withEnv(envVH)},
			wantRoot: filepath.Join(explicitHome, ".verdor"),
			wantHome: explicitHome,
		},
		{
			name:     "env_verdor_home_preserves_real_home",
			opts:     []Option{withEnv(envVH)},
			wantRoot: envVH,
			wantHome: filepath.Clean(realHome),
		},
		{
			name:     "default_user_home_dot_verdor",
			opts:     []Option{withEnv("")},
			wantRoot: filepath.Join(filepath.Clean(realHome), ".verdor"),
			wantHome: filepath.Clean(realHome),
		},
		{
			name:    "relative_verdor_home_rejected",
			opts:    []Option{WithVerdorHome("relative/verdor")},
			wantErr: contracts.ErrInvalidArgument,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p, err := ResolvePaths(append(tc.opts, WithMachineID("m-test"))...)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("got err=%v, want %v", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("ResolvePaths failed: %v", err)
			}
			if p.RootDir != tc.wantRoot || p.HomeDir != tc.wantHome {
				t.Fatalf("got (RootDir=%q, HomeDir=%q), want (%q, %q)", p.RootDir, p.HomeDir, tc.wantRoot, tc.wantHome)
			}
		})
	}
}

func TestShortUnixUDSAndWindowsIsolatedNamedPipe(t *testing.T) {
	// 1. Windows 默认根 vs 隔离根（43 字符 Named Pipe）。
	winOpt := func(o *options) { o.goos = "windows" }
	winDef, err := ResolvePaths(winOpt, WithHomeDir(`C:\Users\Dev`), WithMachineID("win-machine"))
	if err != nil {
		t.Fatalf("ResolvePaths(win default): %v", err)
	}
	wantWinDef := `\\.\pipe\verdor-d-` + winDef.HostHash
	if winDef.DefaultSocketPath != wantWinDef {
		t.Fatalf("win default pipe = %q, want %q", winDef.DefaultSocketPath, wantWinDef)
	}

	winIso, err := ResolvePaths(winOpt, WithHomeDir(`C:\Users\Dev`), WithVerdorHome(`C:\Users\Dev\AppData\Roaming\verdor-desktop\verdor-runtime`), WithMachineID("win-machine"))
	if err != nil {
		t.Fatalf("ResolvePaths(win isolated): %v", err)
	}
	wantWinIso := `\\.\pipe\verdor-d-` + winIso.HostHash + `-a0cea7bf`
	if winIso.DefaultSocketPath != wantWinIso || len(winIso.DefaultSocketPath) != 43 {
		t.Fatalf("win isolated pipe = %q (len=%d), want %q (len=43)", winIso.DefaultSocketPath, len(winIso.DefaultSocketPath), wantWinIso)
	}

	// 2. Unix 87/88 字节边界触发短 UDS 派生与双根防撞。
	unixOpt := func(o *options) {
		o.goos = "darwin"
		o.uid = 501
	}
	// len("/daemon/d-0123456789abcdef.sock") == 31，rootDir=56 字节 -> candidate=87 字节（刚好满足 <=87）
	root87 := "/" + strings.Repeat("a", 55)
	p87, err := ResolvePaths(unixOpt, WithHomeDir("/Users/dev"), WithVerdorHome(root87), WithMachineID("unix-m"))
	if err != nil {
		t.Fatalf("ResolvePaths(87): %v", err)
	}
	if len(p87.DefaultSocketPath) != 87 || !strings.HasPrefix(p87.DefaultSocketPath, root87) {
		t.Fatalf("87-byte boundary should stay in daemonDir, got %q (len=%d)", p87.DefaultSocketPath, len(p87.DefaultSocketPath))
	}

	// rootDir=57 字节 -> candidate=88 字节（超限 -> 触发 /tmp/verdor-u501/d-<rootHash12>.sock）
	root88A := "/" + strings.Repeat("a", 56)
	root88B := "/" + strings.Repeat("b", 56)
	p88A, err := ResolvePaths(unixOpt, WithHomeDir("/Users/dev"), WithVerdorHome(root88A), WithMachineID("unix-m"))
	if err != nil {
		t.Fatalf("ResolvePaths(88A): %v", err)
	}
	p88B, err := ResolvePaths(unixOpt, WithHomeDir("/Users/dev"), WithVerdorHome(root88B), WithMachineID("unix-m"))
	if err != nil {
		t.Fatalf("ResolvePaths(88B): %v", err)
	}
	if !strings.HasPrefix(p88A.DefaultSocketPath, "/tmp/verdor-u501/d-") || !FitsUnixSocketBudget(p88A.DefaultSocketPath) {
		t.Fatalf("expected short UDS for 88-byte path, got %q", p88A.DefaultSocketPath)
	}
	if p88A.DefaultSocketPath == p88B.DefaultSocketPath {
		t.Fatalf("distinct long isolated roots collided on socket %q", p88A.DefaultSocketPath)
	}
}

func TestEnsureLayoutNestedVerdorHomeAndPluginShortSocketDir(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix layout/socket length test")
	}
	base := t.TempDir()
	// 故意使用尚不存在的多级嵌套目录且总长度超过 80 字节，同时验证父目录补齐、短 UDS 目录与插件短 SocketDir。
	nested := filepath.Join(base, "nested-level-1", strings.Repeat("x", 40), "verdor-runtime")
	mgr, err := NewManager(WithVerdorHome(nested), WithMachineID("nested-m"))
	if err != nil {
		t.Fatalf("NewManager(nested) failed: %v", err)
	}
	paths := mgr.Paths()
	if _, err := os.Stat(paths.StateDir); err != nil {
		t.Fatalf("StateDir missing: %v", err)
	}
	if !FitsUnixSocketBudget(paths.DefaultSocketPath) {
		t.Fatalf("DefaultSocketPath exceeds budget: %q", paths.DefaultSocketPath)
	}
	pluginDir, err := EnsurePluginSocketDir(paths)
	if err != nil {
		t.Fatalf("EnsurePluginSocketDir failed: %v", err)
	}
	if len(filepath.Join(pluginDir, "hc-0123456789abcdef.sock")) >= MaxSocketPathBytes {
		t.Fatalf("plugin socket dir too long: %q", pluginDir)
	}
	if err := ValidatePrivateDir(pluginDir); err != nil {
		t.Fatalf("ValidatePrivateDir(%q) failed: %v", pluginDir, err)
	}
}
