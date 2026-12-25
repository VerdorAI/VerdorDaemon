package config

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/rpcerr"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

func TestDirectMetadataSignAndVerifyRoundTripAndTamperRejection(t *testing.T) {
	t.Parallel()

	mgr, err := NewManager(WithHomeDir(t.TempDir()), WithHostname("direct-sign-host"))
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	bundle, err := mgr.DirectTLSConfig(context.Background())
	if err != nil {
		t.Fatalf("DirectTLSConfig: %v", err)
	}
	if len(bundle.CertSPKIDER) == 0 {
		t.Fatal("expected non-empty CertSPKIDER on DirectTLSBundle")
	}
	privKey, err := bundle.ECDSAPrivateKey()
	if err != nil {
		t.Fatalf("ECDSAPrivateKey: %v", err)
	}

	endpoints := []contracts.DirectEndpoint{
		{Kind: "tailscale", Addr: "100.88.1.2:54321"},
		{Kind: "lan", Addr: "192.168.1.10:54321"},
	}
	tsMs := int64(1760000000123)
	sig, err := SignDirectMetadata(privKey, "daemon-p256-1", tsMs, bundle.CertSHA256, endpoints)
	if err != nil {
		t.Fatalf("SignDirectMetadata: %v", err)
	}

	// 端点乱序传入也应验签通过（规范化按 kind|addr 字典序）。
	reordered := []contracts.DirectEndpoint{endpoints[1], endpoints[0]}
	if err := VerifyDirectMetadataSignature(bundle.CertSPKIDER, "daemon-p256-1", tsMs, strings.ToUpper(bundle.CertSHA256), reordered, sig); err != nil {
		t.Fatalf("VerifyDirectMetadataSignature valid round-trip failed: %v", err)
	}

	// 任意字段篡改必须验签失败。
	if err := VerifyDirectMetadataSignature(bundle.CertSPKIDER, "daemon-other", tsMs, bundle.CertSHA256, endpoints, sig); err == nil {
		t.Fatal("expected tamper rejection on modified daemonID")
	}
	if err := VerifyDirectMetadataSignature(bundle.CertSPKIDER, "daemon-p256-1", tsMs+1, bundle.CertSHA256, endpoints, sig); err == nil {
		t.Fatal("expected tamper rejection on modified timestamp")
	}
	if err := VerifyDirectMetadataSignature(bundle.CertSPKIDER, "daemon-p256-1", tsMs, strings.Repeat("a", 64), endpoints, sig); err == nil {
		t.Fatal("expected tamper rejection on modified certSHA256")
	}
	tamperedEndpoints := []contracts.DirectEndpoint{
		{Kind: "lan", Addr: "192.168.1.99:54321"},
		{Kind: "tailscale", Addr: "100.88.1.2:54321"},
	}
	if err := VerifyDirectMetadataSignature(bundle.CertSPKIDER, "daemon-p256-1", tsMs, bundle.CertSHA256, tamperedEndpoints, sig); err == nil {
		t.Fatal("expected tamper rejection on modified endpoints")
	}
	badSig := append([]byte(nil), sig...)
	badSig[len(badSig)-1] ^= 0xff
	if err := VerifyDirectMetadataSignature(bundle.CertSPKIDER, "daemon-p256-1", tsMs, bundle.CertSHA256, endpoints, badSig); err == nil {
		t.Fatal("expected tamper rejection on mutated signature bytes")
	}
}

func TestDirectStateFileAtomic0600AndSymlinkRejection(t *testing.T) {
	t.Parallel()

	mgr, err := NewManager(WithHomeDir(t.TempDir()))
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	statePath := mgr.Paths().DirectStateFile
	if filepath.Base(statePath) != "direct_state.json" {
		t.Fatalf("unexpected DirectStateFile path: %s", statePath)
	}

	rec, err := ReadDirectState(statePath)
	if err != nil || rec.AutoListenPort != 0 {
		t.Fatalf("expected missing state to return zero record, got %+v err=%v", rec, err)
	}

	if err := WriteDirectState(statePath, contracts.DirectStateRecord{AutoListenPort: 54321}); err != nil {
		t.Fatalf("WriteDirectState: %v", err)
	}
	if runtime.GOOS != "windows" {
		info, err := os.Lstat(statePath)
		if err != nil {
			t.Fatalf("Lstat direct_state.json: %v", err)
		}
		if info.Mode().Perm() != 0o600 {
			t.Fatalf("expected direct_state.json mode 0600, got %o", info.Mode().Perm())
		}
	}
	loaded, err := ReadDirectState(statePath)
	if err != nil || loaded.AutoListenPort != 54321 {
		t.Fatalf("ReadDirectState mismatch: %+v err=%v", loaded, err)
	}

	// 符号链接必须被读写双向拒绝。
	if runtime.GOOS != "windows" {
		target := filepath.Join(t.TempDir(), "real.json")
		_ = os.WriteFile(target, []byte(`{"auto_listen_port":55555}`), 0o600)
		symPath := filepath.Join(mgr.Paths().HostDir, "sym_direct_state.json")
		if err := os.Symlink(target, symPath); err != nil {
			t.Fatalf("Symlink: %v", err)
		}
		if _, err := ReadDirectState(symPath); !errors.Is(err, contracts.ErrConfigInvalid) {
			t.Fatalf("expected ErrConfigInvalid reading symlink direct_state, got %v", err)
		}
		if err := WriteDirectState(symPath, contracts.DirectStateRecord{AutoListenPort: 55556}); !errors.Is(err, contracts.ErrConfigInvalid) {
			t.Fatalf("expected ErrConfigInvalid writing symlink direct_state, got %v", err)
		}
	}
}

func TestDirectSettingsSummaryPatchValidationAndHook(t *testing.T) {
	t.Parallel()

	mgr, err := NewManager(WithHomeDir(t.TempDir()))
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	var hookCalls atomic.Int32
	effectiveAddr := "[::]:51234"
	handler := NewConfigServiceHandler(mgr, nil).
		WithDirectSettingsHook(func(context.Context) { hookCalls.Add(1) }).
		WithDirectEffectiveListenAddrProvider(func() string { return effectiveAddr })

	// 1. 默认摘要值校验（fields 41..46）。
	ctx := contracts.WithRequestOrigin(context.Background(), contracts.OriginLocalUDS)
	sum, err := handler.GetConfigSummary(ctx, &corev1.GetConfigSummaryRequest{})
	if err != nil {
		t.Fatalf("GetConfigSummary: %v", err)
	}
	if !sum.GetDirectAutoEnabled() || sum.GetDirectAllowPublicWan() || !sum.GetDirectAdvertiseEndpointsToHub() || sum.GetDirectLanBeaconEnabled() {
		t.Fatalf("unexpected direct defaults: auto=%v wan=%v adv=%v beacon=%v",
			sum.GetDirectAutoEnabled(), sum.GetDirectAllowPublicWan(), sum.GetDirectAdvertiseEndpointsToHub(), sum.GetDirectLanBeaconEnabled())
	}
	if sum.GetDirectEffectiveListenAddr() != effectiveAddr {
		t.Fatalf("expected DirectEffectiveListenAddr=%q, got %q", effectiveAddr, sum.GetDirectEffectiveListenAddr())
	}

	// 2. 更新非 direct 字段不应触发 DirectSettingsHook。
	mergeTrue := true
	if _, err := handler.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{MergeSteering: &mergeTrue}); err != nil {
		t.Fatalf("UpdateSettings non-direct: %v", err)
	}
	if hookCalls.Load() != 0 {
		t.Fatalf("expected 0 direct hook calls for non-direct update, got %d", hookCalls.Load())
	}

	// 3. 更新 fields 29..33 应持久化并触发 DirectSettingsHook。
	autoOff := false
	wanOn := true
	advOff := false
	beaconOn := true
	upd, err := handler.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{
		DirectAutoEnabled:             &autoOff,
		DirectAllowPublicWan:          &wanOn,
		DirectAdvertiseEndpointsToHub: &advOff,
		DirectLanBeaconEnabled:        &beaconOn,
		DirectAdvertiseAddrs:          &corev1.DirectAdvertiseAddrs{Addrs: []string{"192.168.10.2:52000", "home.verdor.dev:52000"}},
	})
	if err != nil {
		t.Fatalf("UpdateSettings direct: %v", err)
	}
	if hookCalls.Load() != 1 {
		t.Fatalf("expected 1 direct hook call, got %d", hookCalls.Load())
	}
	if upd.GetSummary().GetDirectAutoEnabled() || !upd.GetSummary().GetDirectAllowPublicWan() ||
		upd.GetSummary().GetDirectAdvertiseEndpointsToHub() || !upd.GetSummary().GetDirectLanBeaconEnabled() ||
		len(upd.GetSummary().GetDirectAdvertiseAddrs()) != 2 {
		t.Fatalf("unexpected updated direct summary: %+v", upd.GetSummary())
	}

	// 4. 传入空 DirectAdvertiseAddrs wrapper 应显式清空。
	cleared, err := handler.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{
		DirectAdvertiseAddrs: &corev1.DirectAdvertiseAddrs{},
	})
	if err != nil {
		t.Fatalf("UpdateSettings clear advertise_addrs: %v", err)
	}
	if len(cleared.GetSummary().GetDirectAdvertiseAddrs()) != 0 {
		t.Fatalf("expected cleared advertise_addrs, got %v", cleared.GetSummary().GetDirectAdvertiseAddrs())
	}

	// 5. 校验非法 host:port、超过 8 条、超过 128 字节均被拒绝。
	if _, err := handler.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{
		DirectAdvertiseAddrs: &corev1.DirectAdvertiseAddrs{Addrs: []string{"not-a-host-port"}},
	}); err == nil {
		t.Fatal("expected invalid advertise_addrs entry to be rejected")
	}
	tooMany := make([]string, 9)
	for i := range tooMany {
		tooMany[i] = "192.168.1.1:5000" + string(rune('1'+i))
	}
	if _, err := handler.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{
		DirectAdvertiseAddrs: &corev1.DirectAdvertiseAddrs{Addrs: tooMany},
	}); err == nil {
		t.Fatal("expected >8 advertise_addrs entries to be rejected")
	}
	tooLong := strings.Repeat("a", 125) + ":5000"
	if _, err := handler.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{
		DirectAdvertiseAddrs: &corev1.DirectAdvertiseAddrs{Addrs: []string{tooLong}},
	}); err == nil {
		t.Fatal("expected >128-byte advertise_addrs entry to be rejected")
	}
}

func TestDirectClientTokenStoreSingleSlotSlidingTTLAndRevoke(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	mgr, err := NewManager(WithHomeDir(t.TempDir()), WithNow(func() time.Time { return now }))
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	ctx := context.Background()

	// 明文 vdir_ 不允许作为 TokenHashSHA256 写入。
	if _, err := mgr.UpsertDirectClientToken(ctx, contracts.DirectClientTokenRecord{
		ClientID:        "desk-1",
		TokenHashSHA256: "vdir_plaintext_forbidden",
	}); !errors.Is(err, contracts.ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for plaintext token, got %v", err)
	}

	rawTok1 := "vdir_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	hash1 := utility.SHA256Hex([]byte(rawTok1))
	saved1, err := mgr.UpsertDirectClientToken(ctx, contracts.DirectClientTokenRecord{
		ClientID:        "desk-1",
		DeviceName:      "MacBook Pro",
		ClientKind:      "desktop",
		TokenPrefix:     "vdir_aaaaaaaa",
		TokenHashSHA256: hash1,
		OriginKind:      contracts.DirectTokenOriginHubRelay,
	})
	if err != nil {
		t.Fatalf("UpsertDirectClientToken #1: %v", err)
	}

	// 验证磁盘 auth.json 0600 且严禁包含明文令牌。
	rawAuth, err := os.ReadFile(mgr.Paths().AuthFile)
	if err != nil {
		t.Fatalf("read auth.json: %v", err)
	}
	if strings.Contains(string(rawAuth), rawTok1) {
		t.Fatal("auth.json must NEVER contain plaintext vdir_ token")
	}

	// 同 client_id 再次签发必须单槽覆盖（列表仍为 1 条）。
	rawTok2 := "vdir_bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	hash2 := utility.SHA256Hex([]byte(rawTok2))
	saved2, err := mgr.UpsertDirectClientToken(ctx, contracts.DirectClientTokenRecord{
		ClientID:        "desk-1",
		DeviceName:      "MacBook Pro",
		ClientKind:      "desktop",
		TokenPrefix:     "vdir_bbbbbbbb",
		TokenHashSHA256: hash2,
		OriginKind:      contracts.DirectTokenOriginHubRelay,
	})
	if err != nil {
		t.Fatalf("UpsertDirectClientToken #2: %v", err)
	}
	list, err := mgr.ListDirectClientTokens(ctx)
	if err != nil || len(list) != 1 || list[0].CredentialID != saved2.CredentialID {
		t.Fatalf("expected single-slot replacement for client_id, got %+v err=%v", list, err)
	}
	if saved1.CredentialID == saved2.CredentialID {
		t.Fatalf("expected rotated credential_id when not preserving explicitly")
	}

	// 旧令牌不可匹配，新令牌可匹配并按节流窗口更新 last_used 与滑动 TTL。
	if matched, err := mgr.MatchDirectClientToken(ctx, rawTok1); err != nil || matched != nil {
		t.Fatalf("old replaced token must not match: matched=%+v err=%v", matched, err)
	}
	now = now.Add(2 * time.Hour)
	matched, err := mgr.MatchDirectClientToken(ctx, rawTok2)
	if err != nil || matched == nil || matched.CredentialID != saved2.CredentialID {
		t.Fatalf("MatchDirectClientToken valid failed: matched=%+v err=%v", matched, err)
	}
	if matched.LastUsedUnixMs != now.UnixMilli() {
		t.Fatalf("expected throttled touch to update LastUsedUnixMs=%d, got %d", now.UnixMilli(), matched.LastUsedUnixMs)
	}

	// 追加一条 direct_pair 来源的客户端令牌，测试按来源批量吊销仅清 hub_relay。
	rawTokPair := "vdir_ccccccccccccccccccccccccccccccccccccccccccc"
	savedPair, err := mgr.UpsertDirectClientToken(ctx, contracts.DirectClientTokenRecord{
		ClientID:        "desk-pair",
		TokenPrefix:     "vdir_cccccccc",
		TokenHashSHA256: utility.SHA256Hex([]byte(rawTokPair)),
		OriginKind:      contracts.DirectTokenOriginDirectPair,
	})
	if err != nil {
		t.Fatalf("UpsertDirectClientToken pair: %v", err)
	}

	removed, err := mgr.RevokeDirectClientTokensByOrigin(ctx, contracts.DirectTokenOriginHubRelay)
	if err != nil || removed != 1 {
		t.Fatalf("expected 1 hub_relay token revoked, got %d err=%v", removed, err)
	}
	listAfter, _ := mgr.ListDirectClientTokens(ctx)
	if len(listAfter) != 1 || listAfter[0].CredentialID != savedPair.CredentialID {
		t.Fatalf("expected direct_pair token preserved, got %+v", listAfter)
	}

	// 推进超过 30 天滑动 TTL 后，匹配必须返回 ReasonDirectCredentialExpired。
	now = now.Add(31 * 24 * time.Hour)
	if _, err := mgr.MatchDirectClientToken(ctx, rawTokPair); err == nil {
		t.Fatal("expected expired direct credential error")
	} else if reason, _ := rpcerr.ExtractErrorReason(err); reason != contracts.ReasonDirectCredentialExpired {
		t.Fatalf("expected ReasonDirectCredentialExpired, got %q (err=%v)", reason, err)
	}
}
