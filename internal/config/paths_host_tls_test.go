package config

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestResolvePathsAndEnsureLayout(t *testing.T) {
	home := t.TempDir()

	mgrA, err := NewManager(WithHomeDir(home), WithMachineID("machine-A"), WithHostname("host-a"))
	if err != nil {
		t.Fatalf("NewManager(A) failed: %v", err)
	}
	mgrB, err := NewManager(WithHomeDir(home), WithMachineID("machine-B"), WithHostname("host-b"))
	if err != nil {
		t.Fatalf("NewManager(B) failed: %v", err)
	}

	pA := mgrA.Paths()
	pB := mgrB.Paths()

	if len(pA.HostHash) != 16 || pA.HostHash == pB.HostHash {
		t.Fatalf("expected distinct 16-char host hashes, got A=%q B=%q", pA.HostHash, pB.HostHash)
	}
	if pA.HostDir == pB.HostDir || pA.LockFile == pB.LockFile || pA.EndpointFile == pB.EndpointFile {
		t.Fatalf("expected per-host isolation under shared HOME")
	}

	if pA.ProjectsDir != filepath.Join(pA.DaemonDir, "p") {
		t.Fatalf("ProjectsDir = %q, want %q", pA.ProjectsDir, filepath.Join(pA.DaemonDir, "p"))
	}

	// 验证受管私有目录权限均为 0700。
	for _, dir := range []string{pA.RootDir, pA.DaemonDir, pA.HostDir, pA.StateDir, pA.LogsDir, pA.ProjectsDir} {
		info, err := os.Stat(dir)
		if err != nil {
			t.Fatalf("expected dir %s to exist: %v", dir, err)
		}
		if got := info.Mode().Perm(); got != 0o700 {
			t.Fatalf("dir %s perm = %04o, want 0700", dir, got)
		}
	}

	// 严禁自动创建 AGENTS.md 或 ~/.verdor/desktop/。
	if _, err := os.Lstat(pA.AgentsFile); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("AGENTS.md must not be auto-created, got err=%v", err)
	}
	if _, err := os.Lstat(filepath.Join(pA.RootDir, "desktop")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("desktop/ dir must not be auto-created, got err=%v", err)
	}

	// 权限过宽（0644）的敏感文件必须报错拒绝，且不得篡改原有权限位。
	if err := os.WriteFile(pA.AuthFile, []byte(`{"direct":{"bearer_token":"tok"}}`), 0o644); err != nil {
		t.Fatalf("write auth.json: %v", err)
	}
	if _, err := mgrA.Auth(context.Background()); !errors.Is(err, contracts.ErrConfigInvalid) {
		t.Fatalf("expected ErrConfigInvalid for 0644 auth.json, got %v", err)
	}
	info, _ := os.Lstat(pA.AuthFile)
	if info.Mode().Perm() != 0o644 {
		t.Fatalf("expected auth.json mode untouched (0644), got %04o", info.Mode().Perm())
	}

	// 必须拒绝 auth.json 上的符号链接逃逸。
	_ = os.Remove(pA.AuthFile)
	target := filepath.Join(home, "outside.json")
	_ = os.WriteFile(target, []byte(`{}`), 0o600)
	if err := os.Symlink(target, pA.AuthFile); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	if err := mgrA.SetProviderAuth(context.Background(), "gw", contracts.ModelProviderAuthConfig{Type: "api_key", Key: "sk-1"}); !errors.Is(err, contracts.ErrConfigInvalid) {
		t.Fatalf("expected ErrConfigInvalid on symlink auth.json, got %v", err)
	}
}

func TestValidateSocketPath(t *testing.T) {
	if err := ValidateSocketPath("/tmp/z/d-0123456789abcdef.sock"); err != nil {
		t.Fatalf("expected short socket path to pass, got %v", err)
	}
	if err := ValidateSocketPath("relative/d.sock"); !errors.Is(err, contracts.ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for relative path, got %v", err)
	}

	// 路径自身字节数 >= 100。
	longPath := "/" + strings.Repeat("a", 95) + "/d.sock"
	if err := ValidateSocketPath(longPath); !errors.Is(err, contracts.ErrSocketPathTooLong) {
		t.Fatalf("expected ErrSocketPathTooLong for %d-byte path, got %v", len(longPath), err)
	}

	// 路径自身不足 100 字节，但附加接管后缀（.tmp.<pid>）后达到或超过 100 字节。
	borderline := "/" + strings.Repeat("b", 94) // 95 字节 -> 拼接 ".tmp.<pid>" 后 >= 101 字节
	if err := ValidateSocketPath(borderline); !errors.Is(err, contracts.ErrSocketPathTooLong) {
		t.Fatalf("expected ErrSocketPathTooLong for borderline takeover path, got %v", err)
	}
}

func TestHostLockMutualExclusion(t *testing.T) {
	mgr := newTestManager(t)
	lockPath := mgr.Paths().LockFile

	lock1 := NewHostLock(lockPath)
	lock2 := NewHostLock(lockPath)

	if err := lock1.TryLock(); err != nil {
		t.Fatalf("lock1.TryLock failed: %v", err)
	}
	if err := lock2.TryLock(); !errors.Is(err, contracts.ErrDaemonLocked) {
		t.Fatalf("expected ErrDaemonLocked for second instance, got %v", err)
	}
	if err := lock1.Unlock(); err != nil {
		t.Fatalf("lock1.Unlock failed: %v", err)
	}
	if err := lock2.TryLock(); err != nil {
		t.Fatalf("lock2.TryLock after unlock failed: %v", err)
	}
	_ = lock2.Unlock()
}

func TestIdentityPersistenceAndDirectTLS(t *testing.T) {
	mgr := newTestManager(t, WithExtraTLSSANs("100.64.0.10", "verdor.internal"))
	ctx := context.Background()

	id1, err := mgr.Identity(ctx)
	if err != nil {
		t.Fatalf("Identity(1) failed: %v", err)
	}
	if id1.DaemonID == "" || len(id1.StaticPublicKeyHex) != 64 || len(id1.StaticPublicKeyFingerprint) != 64 {
		t.Fatalf("unexpected identity fields: %+v", id1)
	}

	// 再次调用必须复用已持久化的宿主机身份。
	id2, err := mgr.Identity(ctx)
	if err != nil {
		t.Fatalf("Identity(2) failed: %v", err)
	}
	if id1.DaemonID != id2.DaemonID || id1.StaticPublicKeyHex != id2.StaticPublicKeyHex {
		t.Fatalf("identity was not persisted/reused: %+v vs %+v", id1, id2)
	}

	// 验证直连 TLS 证书生成、SAN 覆盖与复用。
	bundle1, err := mgr.DirectTLSConfig(ctx)
	if err != nil {
		t.Fatalf("DirectTLSConfig(1) failed: %v", err)
	}
	if bundle1.TLSConfig.MinVersion != tls.VersionTLS13 {
		t.Fatalf("expected TLS 1.3 MinVersion, got %x", bundle1.TLSConfig.MinVersion)
	}
	if len(bundle1.CertSHA256) != 64 || bundle1.CertSHA256 != strings.ToLower(bundle1.CertSHA256) {
		t.Fatalf("expected 64-char lowercase hex cert sha256, got %q", bundle1.CertSHA256)
	}
	leaf, err := x509.ParseCertificate(bundle1.TLSConfig.Certificates[0].Certificate[0])
	if err != nil {
		t.Fatalf("parse leaf cert: %v", err)
	}
	hasLocalhost := false
	hasExtraDNS := false
	for _, d := range leaf.DNSNames {
		if d == "localhost" {
			hasLocalhost = true
		}
		if d == "verdor.internal" {
			hasExtraDNS = true
		}
	}
	if !hasLocalhost || !hasExtraDNS {
		t.Fatalf("missing expected SAN DNS names: %v", leaf.DNSNames)
	}

	bundle2, err := mgr.DirectTLSConfig(ctx)
	if err != nil {
		t.Fatalf("DirectTLSConfig(2) failed: %v", err)
	}
	if bundle1.CertSHA256 != bundle2.CertSHA256 {
		t.Fatalf("TLS cert was regenerated unnecessarily: %s != %s", bundle1.CertSHA256, bundle2.CertSHA256)
	}
}

func TestEndpointAtomicWriteAndOwnedRemoval(t *testing.T) {
	mgr := newTestManager(t)
	paths := mgr.Paths()
	shortSock := "/tmp/z-" + paths.HostHash + ".sock"

	rec1 := contracts.EndpointRecord{
		DaemonID:      "daemon-1",
		DaemonEpoch:   "epoch-1",
		PID:           1234,
		Transport:     "unix",
		Address:       shortSock,
		StartedUnixMs: time.Now().UnixMilli(),
	}
	if err := WriteEndpointAtomically(paths, rec1); err != nil {
		t.Fatalf("WriteEndpointAtomically(1) failed: %v", err)
	}
	got, err := ReadEndpoint(paths)
	if err != nil {
		t.Fatalf("ReadEndpoint failed: %v", err)
	}
	if got.DaemonEpoch != "epoch-1" || got.Address != shortSock {
		t.Fatalf("unexpected endpoint record: %+v", got)
	}

	// 后继守护进程以 epoch-2 覆写 endpoint.json。
	rec2 := rec1
	rec2.DaemonEpoch = "epoch-2"
	rec2.PID = 5678
	if err := WriteEndpointAtomically(paths, rec2); err != nil {
		t.Fatalf("WriteEndpointAtomically(2) failed: %v", err)
	}

	// 旧代次实例（epoch-1）严禁误删 epoch-2 的端点文件。
	removed, err := RemoveEndpointIfOwned(paths, "epoch-1")
	if err != nil {
		t.Fatalf("RemoveEndpointIfOwned(epoch-1) error: %v", err)
	}
	if removed {
		t.Fatal("stale daemon_epoch must not remove successor's endpoint.json")
	}
	if _, err := ReadEndpoint(paths); err != nil {
		t.Fatalf("successor endpoint.json should still exist: %v", err)
	}

	// 当前拥有者（epoch-2）可安全移除。
	removed, err = RemoveEndpointIfOwned(paths, "epoch-2")
	if err != nil || !removed {
		t.Fatalf("RemoveEndpointIfOwned(epoch-2) = (%v, %v), want (true, nil)", removed, err)
	}
	if _, err := ReadEndpoint(paths); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("expected ErrNotFound after removal, got %v", err)
	}
}
