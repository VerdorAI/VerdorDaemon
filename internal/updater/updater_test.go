package updater

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

func buildTestTarGz(t *testing.T, entryName string, content []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gw)
	if err := tw.WriteHeader(&tar.Header{
		Name:     entryName,
		Mode:     0o755,
		Size:     int64(len(content)),
		Typeflag: tar.TypeReg,
	}); err != nil {
		t.Fatalf("write tar header: %v", err)
	}
	if _, err := tw.Write(content); err != nil {
		t.Fatalf("write tar body: %v", err)
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("close tar: %v", err)
	}
	if err := gw.Close(); err != nil {
		t.Fatalf("close gzip: %v", err)
	}
	return buf.Bytes()
}

func TestSelfUpdateFallbackVerifyAndAtomicReplace(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate ed25519 key: %v", err)
	}

	newBinaryBytes := []byte("#!/bin/sh\necho verdor-0.2.0\n")
	binName := "verdor"
	if runtime.GOOS == "windows" {
		binName = "verdor.exe"
	}
	archiveBytes := buildTestTarGz(t, binName, newBinaryBytes)
	sum := sha256.Sum256(archiveBytes)
	shaHex := hex.EncodeToString(sum[:])
	sigB64 := base64.StdEncoding.EncodeToString(ed25519.Sign(priv, archiveBytes))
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
				Filename: "verdor-daemon-0.2.0.tar.gz",
				URL:      srvURL + "/fail-source",
				Sources: []SourceEntry{
					{Kind: "cdn", Priority: 1, URL: srvURL + "/fail-source"},
					{Kind: "github_release", Priority: 99, URL: srvURL + "/good-archive"},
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
	mux.HandleFunc("/good-archive", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(archiveBytes)
	})

	srv := httptest.NewServer(mux)
	defer srv.Close()
	srvURL = srv.URL

	// 1. 先验证 1 字节篡改文件必被 SHA-256 与 Ed25519 拦截
	tampered := append([]byte(nil), archiveBytes...)
	tampered[len(tampered)-1] ^= 0xff
	tamperedFile := filepath.Join(t.TempDir(), "tampered.tar.gz")
	if err := os.WriteFile(tamperedFile, tampered, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := VerifyFileIntegrity(tamperedFile, shaHex, sigB64, pub); err == nil {
		t.Fatal("expected sha256/ed25519 failure for tampered payload")
	}

	// 2. 验证多源回退、双验签通过并原子替换目标二进制
	targetBin := filepath.Join(t.TempDir(), binName)
	if err := os.WriteFile(targetBin, []byte("old-binary"), 0o755); err != nil {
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
	if outcome.SelectedSource != srv.URL+"/good-archive" {
		t.Fatalf("expected fallback to secondary source, got %q", outcome.SelectedSource)
	}

	gotBytes, err := os.ReadFile(targetBin)
	if err != nil {
		t.Fatalf("read replaced binary: %v", err)
	}
	if !bytes.Equal(gotBytes, newBinaryBytes) {
		t.Fatalf("replaced binary content mismatch: got %q", gotBytes)
	}
}
