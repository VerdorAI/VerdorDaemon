package updater

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
)

func TestSelfUpdateFallbackVerifyAndAtomicReplace(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate ed25519 key: %v", err)
	}
	otherPub, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate secondary ed25519 key: %v", err)
	}

	newBinaryBytes := []byte("#!/bin/sh\necho verdor-0.2.0\n")
	binName := "verdor"
	assetFilename := "verdor-daemon-0.2.0-" + runtime.GOOS + "-" + runtime.GOARCH
	if runtime.GOOS == "windows" {
		binName = "verdor.exe"
		assetFilename += ".exe"
	}

	sum := sha256.Sum256(newBinaryBytes)
	shaHex := hex.EncodeToString(sum[:])
	sigB64 := base64.StdEncoding.EncodeToString(ed25519.Sign(priv, newBinaryBytes))
	pubB64 := base64.StdEncoding.EncodeToString(pub)

	mux := http.NewServeMux()
	var srvURL string
	mux.HandleFunc("/update/api/v1/check", func(w http.ResponseWriter, r *http.Request) {
		resp := CheckResponse{
			App:           "daemon",
			Channel:       "stable",
			HasUpdate:     true,
			UpdateUrgency: "optional",
			LatestVersion: "0.2.0",
			Asset: &AssetInfo{
				Filename: assetFilename,
				OS:       runtime.GOOS,
				Arch:     runtime.GOARCH,
				Kind:     "bin",
				Format:   "raw",
				URL:      srvURL + "/fail-source",
				Sources: []SourceEntry{
					{Kind: "cdn", Priority: 1, URL: srvURL + "/fail-source"},
					{Kind: "github_release", Priority: 99, URL: srvURL + "/good-binary"},
				},
				SHA256:       shaHex,
				SignatureAlg: "ed25519",
				Signature:    sigB64,
			},
		}
		_ = json.NewEncoder(w).Encode(resp)
	})
	mux.HandleFunc("/fail-source", func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "upstream temporary error", http.StatusBadGateway)
	})
	mux.HandleFunc("/good-binary", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(newBinaryBytes)
	})

	srv := httptest.NewServer(mux)
	defer srv.Close()
	srvURL = srv.URL

	// 1. 验证 1 字节篡改文件必被 SHA-256 拦截
	tampered := append([]byte(nil), newBinaryBytes...)
	tampered[len(tampered)-1] ^= 0xff
	tamperedFile := filepath.Join(t.TempDir(), assetFilename)
	if err := os.WriteFile(tamperedFile, tampered, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := VerifyFileIntegrity(tamperedFile, shaHex, sigB64, pub); err == nil {
		t.Fatal("expected sha256 failure for tampered payload")
	}

	// 2. 验证 SHA-256 通过但 Ed25519 签名或公钥不匹配时必被拒绝
	validFile := filepath.Join(t.TempDir(), assetFilename)
	if err := os.WriteFile(validFile, newBinaryBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := VerifyFileIntegrity(validFile, shaHex, sigB64, otherPub); err == nil {
		t.Fatal("expected ed25519 failure for mismatched public key")
	}
	if err := VerifyFileIntegrity(validFile, shaHex, "", pub); err == nil {
		t.Fatal("expected ed25519 failure for missing signature")
	}
	if err := VerifyFileIntegrity(validFile, shaHex, sigB64, nil); err == nil {
		t.Fatal("expected failure when signature is provided without public key")
	}

	// 3. 验证多源回退、裸二进制双验签通过并原子替换目标二进制
	targetBin := filepath.Join(t.TempDir(), binName)
	if err := os.WriteFile(targetBin, []byte("old-binary"), 0o644); err != nil {
		t.Fatal(err)
	}

	outcome, err := SelfUpdate(context.Background(), Options{
		BaseURL:         srv.URL,
		Channel:         "stable",
		CurrentVersion:  "0.1.0",
		PublicKeyBase64: pubB64,
		TargetBinary:    targetBin,
		HTTPClient:      srv.Client(),
	})
	if err != nil {
		t.Fatalf("SelfUpdate failed: %v", err)
	}
	if !outcome.Updated || !outcome.VerifiedEd25519 {
		t.Fatalf("unexpected outcome: %+v", outcome)
	}
	if outcome.SelectedSource != srv.URL+"/good-binary" {
		t.Fatalf("expected fallback to secondary source, got %q", outcome.SelectedSource)
	}

	gotBytes, err := os.ReadFile(targetBin)
	if err != nil {
		t.Fatalf("read replaced binary: %v", err)
	}
	if !bytes.Equal(gotBytes, newBinaryBytes) {
		t.Fatalf("replaced binary content mismatch: got %q", gotBytes)
	}

	if runtime.GOOS != "windows" {
		info, err := os.Stat(targetBin)
		if err != nil {
			t.Fatalf("stat replaced binary: %v", err)
		}
		if info.Mode().Perm()&0o111 == 0 {
			t.Fatalf("expected executable permission on unix, got mode %o", info.Mode().Perm())
		}
	}
}

func TestValidateDownloadURLAllowlist(t *testing.T) {
	allowedRemote := []string{
		"https://github.com/VerdorAI/VerdorDaemon/releases/download/v0.2.0/verdor-daemon-0.2.0-linux-amd64",
		"https://objects.githubusercontent.com/github-production-release-asset/12345?rscd=attachment%2Fbin",
		"https://release-assets.githubusercontent.com/github-production-release-asset/12345",
		"https://verdor.dev/update/api/v1/dl/daemon",
		"https://dl.verdor.dev/daemon/verdor-daemon-0.2.0-linux-amd64",
		"https://dl.verdor.dev:443/daemon/verdor-daemon-0.2.0-linux-amd64",
	}
	for _, raw := range allowedRemote {
		if err := validateDownloadURL(raw, false); err != nil {
			t.Errorf("expected allowed remote url %q (allowLoopback=false), got error: %v", raw, err)
		}
		if err := validateDownloadURL(raw, true); err != nil {
			t.Errorf("expected allowed remote url %q (allowLoopback=true), got error: %v", raw, err)
		}
	}

	loopbackURLs := []string{
		"http://127.0.0.1:8787/verdor-daemon-0.2.0-linux-amd64",
		"http://localhost:8787/verdor-daemon-0.2.0-linux-amd64",
		"http://[::1]:8787/verdor-daemon-0.2.0-linux-amd64",
		"https://127.0.0.1:8787/verdor-daemon-0.2.0-linux-amd64",
	}
	for _, raw := range loopbackURLs {
		if err := validateDownloadURL(raw, false); err == nil {
			t.Errorf("expected loopback url %q rejected in production mode (allowLoopback=false), got nil", raw)
		}
		if err := validateDownloadURL(raw, true); err != nil {
			t.Errorf("expected loopback url %q allowed for loopback origin (allowLoopback=true), got %v", raw, err)
		}
	}

	rejected := []string{
		"https://github.com/VerdorAI/Verdor/releases/download/v0.2.0/verdor-daemon-0.2.0-linux-amd64",
		"https://github.com/VerdorAI/VerdorCLI/releases/download/v0.2.0/verdor-cli-0.2.0-x86_64-unknown-linux-gnu",
		"https://github.com/VerdorAI/VerdorHub/releases/download/v0.2.0/verdor-hub-0.2.0-linux-amd64",
		"https://github.com/VerdorAI/VerdorDaemonEvil/releases/download/v0.2.0/x",
		"https://github.com/EvilOrg/Fork/releases/download/v0.2.0/verdor-daemon-0.2.0-linux-amd64",
		"http://github.com/VerdorAI/VerdorDaemon/releases/download/v0.2.0/verdor-daemon-0.2.0-linux-amd64",
		"https://evil.example.com/verdor-daemon-0.2.0-linux-amd64",
		"ftp://verdor.dev/verdor-daemon",
		// 路径穿越、编码歧义与反斜杠
		"https://github.com/VerdorAI/VerdorDaemon/../VerdorCLI/releases/download/v0.2.0/verdor-cli",
		"https://github.com/VerdorAI/VerdorDaemon/%2e%2e/Other/releases/download/v0.2.0/x",
		"https://github.com/VerdorAI/VerdorDaemon/releases/download/v0.2.0/verdor-daemon%2f..%2fevil",
		`https://github.com/VerdorAI/VerdorDaemon/releases/download/v0.2.0\evil`,
		"https://dl.verdor.dev/daemon/%2e%2e/secret",
		"https://objects.githubusercontent.com/a/%5c/b",
		// 非 /releases/download/<tag>/<filename> 精确 6 段路径
		"https://github.com/VerdorAI/VerdorDaemon/blob/main/README.md",
		"https://github.com/VerdorAI/VerdorDaemon/archive/refs/tags/v0.2.0.tar.gz",
		"https://github.com/VerdorAI/VerdorDaemon/releases/download/v0.2.0",
		"https://github.com/VerdorAI/VerdorDaemon/releases/download/v0.2.0/extra/verdor-daemon-0.2.0-linux-amd64",
		"https://github.com/VerdorAI/VerdorDaemon/releases/download/v0.2.0/verdor-daemon-0.2.0-linux-amd64/",
		"https://github.com/VerdorAI/VerdorDaemon/releases/download//verdor-daemon-0.2.0-linux-amd64",
		// GitHub Release 归档/摘要后缀拦截
		"https://github.com/VerdorAI/VerdorDaemon/releases/download/v0.2.0/verdor-daemon-0.2.0-linux-amd64.tar.gz",
		"https://github.com/VerdorAI/VerdorDaemon/releases/download/v0.2.0/verdor-daemon-0.2.0-linux-amd64.zip",
		"https://github.com/VerdorAI/VerdorDaemon/releases/download/v0.2.0/verdor-daemon-0.2.0-linux-amd64.sha256",
		"https://github.com/VerdorAI/VerdorDaemon/releases/download/v0.2.0/verdor-daemon-0.2.0-linux-amd64.sig",
		// 用户信息与非标准端口逃逸
		"https://user:pass@github.com/VerdorAI/VerdorDaemon/releases/download/v0.2.0/verdor-daemon-0.2.0-linux-amd64",
		"https://verdor.dev:8443/daemon/verdor-daemon-0.2.0-linux-amd64",
		"https://github.com:8443/VerdorAI/VerdorDaemon/releases/download/v0.2.0/verdor-daemon-0.2.0-linux-amd64",
		"https://evilverdor.dev/daemon/verdor-daemon-0.2.0-linux-amd64",
		"https://.verdor.dev/daemon/verdor-daemon-0.2.0-linux-amd64",
	}
	for _, raw := range rejected {
		if err := validateDownloadURL(raw, false); err == nil {
			t.Errorf("expected rejected url %q (allowLoopback=false), got nil error", raw)
		}
		if err := validateDownloadURL(raw, true); err == nil {
			t.Errorf("expected rejected url %q (allowLoopback=true), got nil error", raw)
		}
	}
}

func TestValidateRawBinaryAssetRejectsArchivesAndPlatformMismatch(t *testing.T) {
	validCases := []struct {
		asset AssetInfo
		os    string
		arch  string
	}{
		{
			asset: AssetInfo{Filename: "verdor-daemon-0.2.0-darwin-arm64", Format: "raw", OS: "darwin", Arch: "arm64"},
			os:    "darwin",
			arch:  "arm64",
		},
		{
			asset: AssetInfo{Filename: "verdor-daemon-0.2.0-linux-amd64", Format: ""},
			os:    "linux",
			arch:  "amd64",
		},
		{
			asset: AssetInfo{Filename: "verdor-daemon-0.2.0-windows-amd64.exe", Format: "raw", OS: "windows", Arch: "amd64"},
			os:    "windows",
			arch:  "amd64",
		},
	}
	for _, tc := range validCases {
		if err := validateRawBinaryAsset(&tc.asset, tc.os, tc.arch); err != nil {
			t.Errorf("expected valid asset %+v for %s/%s, got %v", tc.asset, tc.os, tc.arch, err)
		}
	}

	invalidCases := []struct {
		name  string
		asset AssetInfo
		os    string
		arch  string
	}{
		{"tar_gz", AssetInfo{Filename: "verdor-daemon-0.2.0-linux-amd64.tar.gz"}, "linux", "amd64"},
		{"tgz", AssetInfo{Filename: "verdor-daemon-0.2.0-linux-amd64.tgz"}, "linux", "amd64"},
		{"zip", AssetInfo{Filename: "verdor-daemon-0.2.0-windows-amd64.zip"}, "windows", "amd64"},
		{"sha256", AssetInfo{Filename: "verdor-daemon-0.2.0-linux-amd64.sha256"}, "linux", "amd64"},
		{"sig", AssetInfo{Filename: "verdor-daemon-0.2.0-linux-amd64.sig"}, "linux", "amd64"},
		{"non_raw_format", AssetInfo{Filename: "verdor-daemon-0.2.0-linux-amd64", Format: "tar.gz"}, "linux", "amd64"},
		{"wrong_prefix", AssetInfo{Filename: "verdor-cli-0.2.0-linux-amd64"}, "linux", "amd64"},
		{"unix_with_exe", AssetInfo{Filename: "verdor-daemon-0.2.0-linux-amd64.exe"}, "linux", "amd64"},
		{"windows_without_exe", AssetInfo{Filename: "verdor-daemon-0.2.0-windows-amd64"}, "windows", "amd64"},
		{"wrong_arch", AssetInfo{Filename: "verdor-daemon-0.2.0-darwin-amd64"}, "darwin", "arm64"},
		{"path_traversal_name", AssetInfo{Filename: "../verdor-daemon-0.2.0-linux-amd64"}, "linux", "amd64"},
	}
	for _, tc := range invalidCases {
		if err := validateRawBinaryAsset(&tc.asset, tc.os, tc.arch); err == nil {
			t.Errorf("case %s: expected error for asset %+v (%s/%s), got nil", tc.name, tc.asset, tc.os, tc.arch)
		}
	}
}

func TestDownloadWithFallbackBlocksDisallowedRedirectAndArchiveSelfUpdate(t *testing.T) {
	// 1. 验证重定向至白名单外域名会被拦截，不发生跨站下载。
	redirectSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "https://evil.example.com/verdor-daemon-0.2.0-linux-amd64", http.StatusFound)
	}))
	defer redirectSrv.Close()

	dst := filepath.Join(t.TempDir(), "verdor-daemon")
	_, err := DownloadWithFallbackForOrigin(context.Background(), redirectSrv.URL, []SourceEntry{
		{Kind: "primary", Priority: 1, URL: redirectSrv.URL + "/start"},
	}, dst, redirectSrv.Client())
	if err == nil || !strings.Contains(err.Error(), "disallowed download host") {
		t.Fatalf("expected redirect to disallowed host to fail with allowlist error, got %v", err)
	}

	// 2. 验证 SelfUpdate 在下载前即拒绝归档文件名，原目标二进制不被改动。
	mux := http.NewServeMux()
	mux.HandleFunc("/update/api/v1/check", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(CheckResponse{
			App:           "daemon",
			Channel:       "stable",
			HasUpdate:     true,
			LatestVersion: "0.2.0",
			Asset: &AssetInfo{
				Filename: "verdor-daemon-0.2.0-" + runtime.GOOS + "-" + runtime.GOARCH + ".tar.gz",
				Format:   "raw",
				URL:      redirectSrv.URL + "/should-not-download",
			},
		})
	})
	checkSrv := httptest.NewServer(mux)
	defer checkSrv.Close()

	targetBin := filepath.Join(t.TempDir(), "verdor")
	if err := os.WriteFile(targetBin, []byte("untouched-binary"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := SelfUpdate(context.Background(), Options{
		BaseURL:      checkSrv.URL,
		TargetBinary: targetBin,
		HTTPClient:   checkSrv.Client(),
	}); err == nil {
		t.Fatal("expected SelfUpdate to reject .tar.gz archive asset")
	}
	got, err := os.ReadFile(targetBin)
	if err != nil || string(got) != "untouched-binary" {
		t.Fatalf("target binary must remain untouched, got %q err=%v", got, err)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestPublicOriginRejectsLoopbackInitialDownloadURL(t *testing.T) {
	var loopbackHits atomic.Int32
	localSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		loopbackHits.Add(1)
		_, _ = w.Write([]byte("should-never-be-fetched"))
	}))
	defer localSrv.Close()

	assetFilename := "verdor-daemon-0.9.9-" + runtime.GOOS + "-" + runtime.GOARCH
	if runtime.GOOS == "windows" {
		assetFilename += ".exe"
	}

	// 1. 公网 baseURL（https://verdor.dev）下，清单返回指向本地 loopback HTTP 的初始下载地址必须被直接拒绝，绝不发起本地请求。
	checkBody, err := json.Marshal(CheckResponse{
		App:           "daemon",
		Channel:       "stable",
		HasUpdate:     true,
		LatestVersion: "0.9.9",
		Asset: &AssetInfo{
			Filename: assetFilename,
			OS:       runtime.GOOS,
			Arch:     runtime.GOARCH,
			Format:   "raw",
			URL:      localSrv.URL + "/" + assetFilename,
			Sources: []SourceEntry{
				{Kind: "primary", Priority: 1, URL: localSrv.URL + "/" + assetFilename},
			},
			SHA256:    strings.Repeat("a", 64),
			Signature: "AAAA",
		},
	})
	if err != nil {
		t.Fatalf("marshal check response: %v", err)
	}

	mockClient := &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			if req.URL.Hostname() == "verdor.dev" && req.URL.Path == "/update/api/v1/check" {
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{"application/json"}},
					Body:       io.NopCloser(bytes.NewReader(checkBody)),
					Request:    req,
				}, nil
			}
			return http.DefaultTransport.RoundTrip(req)
		}),
	}

	targetBin := filepath.Join(t.TempDir(), "verdor")
	if err := os.WriteFile(targetBin, []byte("untouched-prod-binary"), 0o755); err != nil {
		t.Fatal(err)
	}

	_, err = SelfUpdate(context.Background(), Options{
		BaseURL:      DefaultUpdateOrigin,
		TargetBinary: targetBin,
		HTTPClient:   mockClient,
	})
	if err == nil || !strings.Contains(err.Error(), "disallowed loopback download host") {
		t.Fatalf("expected SelfUpdate with public origin to reject loopback initial download URL, got %v", err)
	}
	if loopbackHits.Load() != 0 {
		t.Fatalf("expected 0 requests to loopback server, got %d", loopbackHits.Load())
	}

	// 2. 直接调用 DownloadWithFallbackForOrigin 传入公网 baseURL 时，同样强制拒绝 loopback 与非 HTTPS。
	dst := filepath.Join(t.TempDir(), assetFilename)
	_, err = DownloadWithFallbackForOrigin(
		context.Background(),
		DefaultUpdateOrigin,
		[]SourceEntry{
			{Kind: "loopback", Priority: 1, URL: localSrv.URL + "/" + assetFilename},
			{Kind: "plain_http", Priority: 2, URL: "http://dl.verdor.dev/daemon/" + assetFilename},
		},
		dst,
		localSrv.Client(),
	)
	if err == nil || !strings.Contains(err.Error(), "disallowed loopback download host") || !strings.Contains(err.Error(), "disallowed non-https scheme") {
		t.Fatalf("expected both loopback and non-https sources rejected, got %v", err)
	}
	if loopbackHits.Load() != 0 {
		t.Fatalf("expected 0 requests to loopback server, got %d", loopbackHits.Load())
	}
}
