package config

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
	"google.golang.org/protobuf/encoding/protojson"
)

func newTestManager(t *testing.T, opts ...Option) *Manager {
	t.Helper()
	home := t.TempDir()
	base := []Option{
		WithHomeDir(home),
		WithMachineID("test-machine-alpha"),
		WithHostname("zephyr-test-host"),
	}
	base = append(base, opts...)
	mgr, err := NewManager(base...)
	if err != nil {
		t.Fatalf("NewManager failed: %v", err)
	}
	return mgr
}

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

	// Verify 0700 permissions on managed directories.
	for _, dir := range []string{pA.RootDir, pA.DaemonDir, pA.HostDir, pA.StateDir, pA.LogsDir} {
		info, err := os.Stat(dir)
		if err != nil {
			t.Fatalf("expected dir %s to exist: %v", dir, err)
		}
		if got := info.Mode().Perm(); got != 0o700 {
			t.Fatalf("dir %s perm = %04o, want 0700", dir, got)
		}
	}

	// Never auto-create AGENTS.md or ~/.zephyr/desktop/.
	if _, err := os.Lstat(pA.AgentsFile); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("AGENTS.md must not be auto-created, got err=%v", err)
	}
	if _, err := os.Lstat(filepath.Join(pA.RootDir, "desktop")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("desktop/ dir must not be auto-created, got err=%v", err)
	}

	// Overly permissive sensitive file (0644) must fail loudly without silently loosening/changing permissions.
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

	// Symlink escape on auth.json must be rejected.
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

	// Path itself >= 100 bytes.
	longPath := "/" + strings.Repeat("a", 95) + "/d.sock"
	if err := ValidateSocketPath(longPath); !errors.Is(err, contracts.ErrSocketPathTooLong) {
		t.Fatalf("expected ErrSocketPathTooLong for %d-byte path, got %v", len(longPath), err)
	}

	// Path < 100 bytes, but temporary takeover path (.tmp.<pid>) >= 100 bytes.
	borderline := "/" + strings.Repeat("b", 94) // 95 bytes -> + ".tmp.<pid>" >= 101 bytes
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
	mgr := newTestManager(t, WithExtraTLSSANs("100.64.0.10", "zephyr.internal"))
	ctx := context.Background()

	id1, err := mgr.Identity(ctx)
	if err != nil {
		t.Fatalf("Identity(1) failed: %v", err)
	}
	if id1.DaemonID == "" || len(id1.StaticPublicKeyHex) != 64 || len(id1.StaticPublicKeyFingerprint) != 64 {
		t.Fatalf("unexpected identity fields: %+v", id1)
	}

	// Second call must reuse persisted identity.
	id2, err := mgr.Identity(ctx)
	if err != nil {
		t.Fatalf("Identity(2) failed: %v", err)
	}
	if id1.DaemonID != id2.DaemonID || id1.StaticPublicKeyHex != id2.StaticPublicKeyHex {
		t.Fatalf("identity was not persisted/reused: %+v vs %+v", id1, id2)
	}

	// Direct TLS certificate generation & reuse.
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
		if d == "zephyr.internal" {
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

	// Successor overwrites endpoint with epoch-2.
	rec2 := rec1
	rec2.DaemonEpoch = "epoch-2"
	rec2.PID = 5678
	if err := WriteEndpointAtomically(paths, rec2); err != nil {
		t.Fatalf("WriteEndpointAtomically(2) failed: %v", err)
	}

	// Stale instance (epoch-1) must NOT remove epoch-2's endpoint.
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

	// Current owner (epoch-2) removes cleanly.
	removed, err = RemoveEndpointIfOwned(paths, "epoch-2")
	if err != nil || !removed {
		t.Fatalf("RemoveEndpointIfOwned(epoch-2) = (%v, %v), want (true, nil)", removed, err)
	}
	if _, err := ReadEndpoint(paths); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("expected ErrNotFound after removal, got %v", err)
	}
}

func TestGlobalInstructionPrecedenceAndErrors(t *testing.T) {
	mgr := newTestManager(t)
	paths := mgr.Paths()
	ctx := context.Background()

	claudePath := filepath.Join(paths.HomeDir, ".claude", "CLAUDE.md")
	agentsPath := filepath.Join(paths.HomeDir, ".agents", "AGENTS.md")
	if err := os.MkdirAll(filepath.Dir(claudePath), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(agentsPath), 0o700); err != nil {
		t.Fatal(err)
	}

	// 1. All missing -> INSTRUCTION_SOURCE_NONE.
	snap, err := mgr.ResolveInstruction(ctx)
	if err != nil {
		t.Fatalf("all-missing failed: %v", err)
	}
	if snap.Source != corev1.InstructionSource_INSTRUCTION_SOURCE_NONE || snap.Path != "" || snap.Content != "" {
		t.Fatalf("expected NONE, got %+v", snap)
	}

	// 2. Prepare all three; verify strict precedence Zephyr -> Claude -> Agents.
	_ = os.WriteFile(agentsPath, []byte("from-agents"), 0o600)
	_ = os.WriteFile(claudePath, []byte("from-claude"), 0o600)
	_ = os.WriteFile(paths.AgentsFile, []byte("from-zephyr"), 0o600)

	snap, err = mgr.ResolveInstruction(ctx)
	if err != nil || snap.Source != corev1.InstructionSource_INSTRUCTION_SOURCE_ZEPHYR || snap.Content != "from-zephyr" {
		t.Fatalf("expected ZEPHYR, got (%+v, %v)", snap, err)
	}

	// 3. Empty/whitespace highest candidate must win and NOT fall back.
	_ = os.WriteFile(paths.AgentsFile, []byte("   \n\t "), 0o600)
	snap, err = mgr.ResolveInstruction(ctx)
	if err != nil || snap.Source != corev1.InstructionSource_INSTRUCTION_SOURCE_ZEPHYR || snap.Content != "   \n\t " {
		t.Fatalf("empty/whitespace ZEPHYR must not fall back, got (%+v, %v)", snap, err)
	}

	// 4. Remove Zephyr -> falls back to Claude.
	_ = os.Remove(paths.AgentsFile)
	snap, err = mgr.ResolveInstruction(ctx)
	if err != nil || snap.Source != corev1.InstructionSource_INSTRUCTION_SOURCE_CLAUDE || snap.Content != "from-claude" {
		t.Fatalf("expected CLAUDE, got (%+v, %v)", snap, err)
	}

	// 5. Remove Claude -> falls back to Agents.
	_ = os.Remove(claudePath)
	snap, err = mgr.ResolveInstruction(ctx)
	if err != nil || snap.Source != corev1.InstructionSource_INSTRUCTION_SOURCE_AGENTS || snap.Content != "from-agents" {
		t.Fatalf("expected AGENTS, got (%+v, %v)", snap, err)
	}

	// 6. Valid symlink works.
	realFile := filepath.Join(paths.HomeDir, "real-instructions.md")
	_ = os.WriteFile(realFile, []byte("symlink-content"), 0o600)
	if err := os.Symlink(realFile, paths.AgentsFile); err != nil {
		t.Fatal(err)
	}
	snap, err = mgr.ResolveInstruction(ctx)
	if err != nil || snap.Source != corev1.InstructionSource_INSTRUCTION_SOURCE_ZEPHYR || snap.Content != "symlink-content" {
		t.Fatalf("valid symlink should succeed, got (%+v, %v)", snap, err)
	}
	_ = os.Remove(paths.AgentsFile)

	// 7. Dangling symlink must fail with ErrInstructionLoad and NOT fall back to agentsPath.
	if err := os.Symlink(filepath.Join(paths.HomeDir, "nonexistent-target.md"), paths.AgentsFile); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ResolveInstruction(ctx); !errors.Is(err, contracts.ErrInstructionLoad) || !strings.Contains(err.Error(), paths.AgentsFile) {
		t.Fatalf("dangling symlink must return ErrInstructionLoad with path, got %v", err)
	}
	_ = os.Remove(paths.AgentsFile)

	// 8. Cyclic symlink must fail with ErrInstructionLoad and NOT fall back.
	loopA := paths.AgentsFile
	loopB := filepath.Join(paths.DaemonDir, "loop-b.md")
	_ = os.Symlink(loopB, loopA)
	_ = os.Symlink(loopA, loopB)
	if _, err := mgr.ResolveInstruction(ctx); !errors.Is(err, contracts.ErrInstructionLoad) {
		t.Fatalf("cyclic symlink must return ErrInstructionLoad, got %v", err)
	}
	_ = os.Remove(loopA)
	_ = os.Remove(loopB)

	// 9. Directory at candidate path must fail with ErrInstructionLoad and NOT fall back.
	if err := os.Mkdir(paths.AgentsFile, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ResolveInstruction(ctx); !errors.Is(err, contracts.ErrInstructionLoad) {
		t.Fatalf("directory candidate must return ErrInstructionLoad, got %v", err)
	}
	_ = os.Remove(paths.AgentsFile)

	// 10. Invalid UTF-8 bytes must fail with ErrInstructionLoad and NOT fall back.
	if err := os.WriteFile(paths.AgentsFile, []byte{0xff, 0xfe, 0xfd}, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ResolveInstruction(ctx); !errors.Is(err, contracts.ErrInstructionLoad) {
		t.Fatalf("invalid UTF-8 must return ErrInstructionLoad, got %v", err)
	}
	_ = os.Remove(paths.AgentsFile)

	// 11. Unreadable file (0000) must fail with ErrInstructionLoad for non-root users.
	if os.Geteuid() != 0 {
		if err := os.WriteFile(paths.AgentsFile, []byte("secret-body"), 0o000); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(paths.AgentsFile, 0o600) })
		_, err := mgr.ResolveInstruction(ctx)
		if !errors.Is(err, contracts.ErrInstructionLoad) {
			t.Fatalf("unreadable file must return ErrInstructionLoad, got %v", err)
		}
		if strings.Contains(err.Error(), "secret-body") {
			t.Fatalf("instruction error must not leak body content: %v", err)
		}
	}
}

func TestSnakeCaseEnforcementAndModelsExtraRoundTrip(t *testing.T) {
	mgr := newTestManager(t)
	paths := mgr.Paths()
	ctx := context.Background()

	// Reject camelCase in models.json.
	camelModels := `{"providers":{"gw":{"baseUrl":"https://api.example.com/v1","models":[{"id":"m1","contextWindow":128000}]}}}`
	if err := os.WriteFile(paths.ModelsFile, []byte(camelModels), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.Models(ctx); !errors.Is(err, contracts.ErrConfigInvalid) {
		t.Fatalf("expected ErrConfigInvalid for camelCase models.json, got %v", err)
	}

	// Reject camelCase in settings.json.
	camelSettings := `{"defaultProvider":"gw","defaultModel":"m1"}`
	if err := os.WriteFile(paths.SettingsFile, []byte(camelSettings), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.Settings(ctx); !errors.Is(err, contracts.ErrConfigInvalid) {
		t.Fatalf("expected ErrConfigInvalid for camelCase settings.json, got %v", err)
	}
	_ = os.Remove(paths.SettingsFile)

	// Reject camelCase in auth.json.
	camelAuth := `{"modelsProvider":{"gw":{"type":"api_key","key":"sk-1"}}}`
	if err := os.WriteFile(paths.AuthFile, []byte(camelAuth), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.Auth(ctx); !errors.Is(err, contracts.ErrConfigInvalid) {
		t.Fatalf("expected ErrConfigInvalid for camelCase auth.json, got %v", err)
	}
	_ = os.Remove(paths.AuthFile)

	// Valid snake_case models.json with unknown Extra fields and uppercase HTTP headers.
	validModels := `{
  "providers": {
    "gateway": {
      "base_url": "https://models.example.com/v1",
      "api": "openai-completions",
      "headers": {
        "X-Custom-Header": "preserve-case"
      },
      "compat": {
        "supports_developer_role": true
      },
      "models": [
        {
          "id": "gpt-test",
          "name": "GPT Test",
          "reasoning": true,
          "context_window": 128000,
          "max_tokens": 16384,
          "cost": {
            "input": 1.0,
            "output": 2.0,
            "cache_read": 0.1,
            "cache_write": 0.2
          }
        }
      ]
    }
  }
}`
	if err := os.WriteFile(paths.ModelsFile, []byte(validModels), 0o600); err != nil {
		t.Fatal(err)
	}
	mc, err := mgr.Models(ctx)
	if err != nil {
		t.Fatalf("valid models.json failed: %v", err)
	}
	gw := mc.Providers["gateway"]
	if gw.Headers["X-Custom-Header"] != "preserve-case" {
		t.Fatalf("HTTP header case was not preserved: %+v", gw.Headers)
	}
	if _, hasCompat := gw.Extra["compat"]; !hasCompat {
		t.Fatalf("expected unknown field 'compat' preserved in Extra, got %+v", gw.Extra)
	}

	// UpsertModelProvider must preserve unknown Extra fields on round-trip.
	_, err = mgr.UpsertModelProvider(ctx, "gateway", contracts.ModelProviderConfig{
		BaseURL: "https://models2.example.com/v1",
		API:     "openai-responses",
		Models:  []contracts.ModelEntryConfig{{ID: "gpt-test-2", Name: "GPT Test 2"}},
	})
	if err != nil {
		t.Fatalf("UpsertModelProvider failed: %v", err)
	}
	rawBytes, err := os.ReadFile(paths.ModelsFile)
	if err != nil {
		t.Fatal(err)
	}
	var rawDecoded map[string]any
	if err := json.Unmarshal(rawBytes, &rawDecoded); err != nil {
		t.Fatal(err)
	}
	provObj := rawDecoded["providers"].(map[string]any)["gateway"].(map[string]any)
	if _, ok := provObj["compat"]; !ok {
		t.Fatalf("Extra field 'compat' was dropped on write-back: %s", string(rawBytes))
	}
}

func TestAuthPartitionedUpdateAndCredentialResolution(t *testing.T) {
	now := time.UnixMilli(1_800_000_000_000)
	mgr := newTestManager(t, WithNow(func() time.Time { return now }))
	paths := mgr.Paths()
	ctx := context.Background()

	// Seed auth.json with relay, direct, and two providers.
	initialAuth := `{
  "relay": {
    "node_credential": "relay-secret-node-token"
  },
  "direct": {
    "bearer_token": "direct-secret-bearer-token"
  },
  "models_provider": {
    "alpha": {
      "type": "api_key",
      "key": "sk-alpha-literal"
    },
    "beta": {
      "type": "oauth",
      "access": "oauth-beta-access",
      "refresh": "oauth-beta-refresh",
      "expires": 1900000000000
    }
  }
}`
	if err := os.WriteFile(paths.AuthFile, []byte(initialAuth), 0o600); err != nil {
		t.Fatal(err)
	}

	// Update beta only -> relay, direct, and alpha must stay untouched.
	t.Setenv("ZEPHYR_TEST_KEY", "sk-env-expanded-999")
	if err := mgr.SetProviderAuth(ctx, "beta", contracts.ModelProviderAuthConfig{
		Type: "api_key",
		Key:  "${ZEPHYR_TEST_KEY}",
	}); err != nil {
		t.Fatalf("SetProviderAuth(beta) failed: %v", err)
	}

	resolvedBeta, err := mgr.ResolveModelAuth(ctx, "beta")
	if err != nil || resolvedBeta.Key != "sk-env-expanded-999" {
		t.Fatalf("env var expansion failed: (%+v, %v)", resolvedBeta, err)
	}

	// Delete alpha -> relay, direct, and beta stay intact.
	deleted, err := mgr.DeleteProviderAuth(ctx, "alpha")
	if err != nil || !deleted {
		t.Fatalf("DeleteProviderAuth(alpha) = (%v, %v), want (true, nil)", deleted, err)
	}

	after, err := mgr.Auth(ctx)
	if err != nil {
		t.Fatalf("Auth() failed: %v", err)
	}
	if after.Relay == nil || after.Relay.NodeCredential != "relay-secret-node-token" {
		t.Fatalf("relay partition modified: %+v", after.Relay)
	}
	if after.Direct == nil || after.Direct.BearerToken != "direct-secret-bearer-token" {
		t.Fatalf("direct partition modified: %+v", after.Direct)
	}
	if _, exists := after.ModelsProvider["alpha"]; exists {
		t.Fatal("alpha should have been deleted")
	}
	if after.ModelsProvider["beta"].Key != "${ZEPHYR_TEST_KEY}" {
		t.Fatalf("beta raw env placeholder should be preserved on disk, got %+v", after.ModelsProvider["beta"])
	}

	// Reject !command credentials.
	if err := mgr.SetProviderAuth(ctx, "evil", contracts.ModelProviderAuthConfig{
		Type: "api_key",
		Key:  "!cat /etc/passwd",
	}); !errors.Is(err, contracts.ErrConfigInvalid) {
		t.Fatalf("expected ErrConfigInvalid for !command credential, got %v", err)
	}

	// Missing env var must fail loudly, not resolve to empty string.
	if err := mgr.SetProviderAuth(ctx, "missing_env", contracts.ModelProviderAuthConfig{
		Type: "api_key",
		Key:  "${ZEPHYR_DEFINITELY_MISSING_VAR_XYZ}",
	}); err != nil {
		t.Fatalf("SetProviderAuth(missing_env) failed: %v", err)
	}
	if _, err := mgr.ResolveModelAuth(ctx, "missing_env"); !errors.Is(err, contracts.ErrConfigInvalid) {
		t.Fatalf("expected ErrConfigInvalid for missing env var, got %v", err)
	}

	// Expired OAuth must fail loudly and never fall back to relay/direct.
	if err := mgr.SetProviderAuth(ctx, "expired_oauth", contracts.ModelProviderAuthConfig{
		Type:    "oauth",
		Access:  "expired-access-token",
		Expires: now.UnixMilli() - 1000,
	}); err != nil {
		t.Fatalf("SetProviderAuth(expired_oauth) failed: %v", err)
	}
	if _, err := mgr.ResolveModelAuth(ctx, "expired_oauth"); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed for expired OAuth, got %v", err)
	}

	// Unconfigured provider must fail and never fall back to relay/direct.
	if _, err := mgr.ResolveModelAuth(ctx, "nonexistent"); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed for unconfigured provider, got %v", err)
	}
}

func TestConfigSummaryDiagnosticsAndGRPCHandlerZeroSecretLeak(t *testing.T) {
	mgr := newTestManager(t)
	paths := mgr.Paths()
	ctx := context.Background()

	const (
		secretAPIKey     = "sk-super-secret-api-key-12345"
		secretRelay      = "relay-super-secret-token-67890"
		secretDirect     = "direct-super-secret-bearer-abcde"
		secretInstruct   = "TOP_SECRET_INSTRUCTION_BODY_DO_NOT_LEAK"
		secretOAuthTok   = "oauth-access-secret-xyz987"
		secretRefreshTok = "oauth-refresh-secret-uvw654"
	)

	// Write instruction file and full auth partitions.
	if err := os.WriteFile(paths.AgentsFile, []byte(secretInstruct), 0o600); err != nil {
		t.Fatal(err)
	}
	authRaw := `{
  "relay": {"node_credential": "` + secretRelay + `"},
  "direct": {"bearer_token": "` + secretDirect + `"},
  "models_provider": {
    "openai": {"type": "api_key", "key": "` + secretAPIKey + `"},
    "oauth_p": {"type": "oauth", "access": "` + secretOAuthTok + `", "refresh": "` + secretRefreshTok + `", "expires": 1900000000000}
  }
}`
	if err := os.WriteFile(paths.AuthFile, []byte(authRaw), 0o600); err != nil {
		t.Fatal(err)
	}

	handler := NewConfigServiceHandler(mgr, nil).WithConnectionTester(
		func(_ context.Context, _ contracts.ModelProviderConfig, auth *contracts.ModelProviderAuthConfig, _ string) (string, error) {
			if auth == nil || auth.Key != secretAPIKey {
				return "", errors.New("unexpected auth")
			}
			return "ok", nil
		},
	)

	// Upsert provider via gRPC handler.
	upsertResp, err := handler.UpsertModelProvider(ctx, &corev1.UpsertModelProviderRequest{
		ProviderId: "openai",
		BaseUrl:    "https://api.example.com/v1",
		Api:        "openai-completions",
		Models: []*corev1.ModelDefinition{
			{Id: "gpt-4o", Name: "GPT-4o", ContextWindow: 128000, MaxTokens: 16384},
		},
	})
	if err != nil {
		t.Fatalf("UpsertModelProvider RPC failed: %v", err)
	}
	if !upsertResp.GetProvider().GetAuthConfigured() || upsertResp.GetProvider().GetAuthType() != "api_key" {
		t.Fatalf("unexpected provider summary: %+v", upsertResp.GetProvider())
	}

	// UpdateSettings via gRPC handler.
	defProv := "openai"
	defModel := "gpt-4o"
	directEnabled := true
	directAddr := "127.0.0.1:7443"
	updResp, err := handler.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{
		DefaultProvider:  &defProv,
		DefaultModel:     &defModel,
		DirectEnabled:    &directEnabled,
		DirectListenAddr: &directAddr,
	})
	if err != nil {
		t.Fatalf("UpdateSettings RPC failed: %v", err)
	}
	if updResp.GetSummary().GetDefaultProvider() != "openai" || !updResp.GetSummary().GetDirectAuthConfigured() || !updResp.GetSummary().GetHubAuthConfigured() {
		t.Fatalf("unexpected updated summary: %+v", updResp.GetSummary())
	}

	// UpdateHarnessConfig via gRPC handler.
	en := true
	bin := "/usr/local/bin/claude"
	hResp, err := handler.UpdateHarnessConfig(ctx, &corev1.UpdateHarnessConfigRequest{
		Kind:       corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
		Enabled:    &en,
		BinaryPath: &bin,
		Options:    map[string]string{"mode": "stream-json"},
	})
	if err != nil {
		t.Fatalf("UpdateHarnessConfig RPC failed: %v", err)
	}
	if !hResp.GetHarness().GetEnabled() || hResp.GetHarness().GetBinaryPath() != bin {
		t.Fatalf("unexpected harness response: %+v", hResp.GetHarness())
	}

	// TestProviderConnection via gRPC handler.
	testResp, err := handler.TestProviderConnection(ctx, &corev1.TestProviderConnectionRequest{
		ProviderId: "openai",
		ModelId:    "gpt-4o",
	})
	if err != nil || !testResp.GetOk() {
		t.Fatalf("TestProviderConnection failed: (%+v, %v)", testResp, err)
	}

	// GetIdentity, GetConfigSummary, GetDiagnostics, ListMcpServers.
	idResp, err := handler.GetIdentity(ctx, &corev1.GetIdentityRequest{})
	if err != nil || idResp.GetDaemonId() == "" {
		t.Fatalf("GetIdentity failed: (%+v, %v)", idResp, err)
	}
	sumResp, err := handler.GetConfigSummary(ctx, &corev1.GetConfigSummaryRequest{})
	if err != nil {
		t.Fatalf("GetConfigSummary failed: %v", err)
	}
	diagResp, err := handler.GetDiagnostics(ctx, &corev1.GetDiagnosticsRequest{})
	if err != nil {
		t.Fatalf("GetDiagnostics failed: %v", err)
	}
	if _, err := handler.ListMcpServers(ctx, &corev1.ListMcpServersRequest{}); err != nil {
		t.Fatalf("ListMcpServers failed: %v", err)
	}

	// Assert ZERO secret/instruction body leakage across all public responses.
	sumJSON, _ := protojson.Marshal(sumResp)
	diagJSON, _ := protojson.Marshal(diagResp)
	idJSON, _ := protojson.Marshal(idResp)
	combined := string(sumJSON) + "\n" + string(diagJSON) + "\n" + string(idJSON)

	for _, secret := range []string{secretAPIKey, secretRelay, secretDirect, secretInstruct, secretOAuthTok, secretRefreshTok} {
		if strings.Contains(combined, secret) {
			t.Fatalf("SECRET LEAKED in public RPC response: found %q", secret)
		}
	}

	// SetProviderAuth & DeleteProviderAuth via gRPC handler.
	if _, err := handler.SetProviderAuth(ctx, &corev1.SetProviderAuthRequest{
		ProviderId: "anthropic",
		Auth:       &corev1.SetProviderAuthRequest_ApiKey{ApiKey: &corev1.ApiKeyAuthInput{ApiKey: "sk-ant-test"}},
	}); err != nil {
		t.Fatalf("SetProviderAuth RPC failed: %v", err)
	}
	delResp, err := handler.DeleteProviderAuth(ctx, &corev1.DeleteProviderAuthRequest{ProviderId: "anthropic"})
	if err != nil || !delResp.GetDeleted() {
		t.Fatalf("DeleteProviderAuth RPC failed: (%+v, %v)", delResp, err)
	}
}
