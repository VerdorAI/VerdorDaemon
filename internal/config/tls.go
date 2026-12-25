package config

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 导出直连 TLS 证书管理入口
// ==============================

// EnsureDirectTLS 加载或生成位于 daemon/hosts/<hosthash>/direct-{cert,key}.pem 下的自签名
// ECDSA P-256 证书对，并构建强制最低版本为 TLS 1.3 的配置束。
//
// 当证书或私钥为符号链接、私钥权限过宽时返回 [contracts.ErrConfigInvalid]；
// 若现存证书已过有效期或距过期不足 24 小时，则自动原子重新签发新证书。
func EnsureDirectTLS(paths contracts.Paths, hostname string, extraSANs []string, now time.Time) (*contracts.DirectTLSBundle, error) {
	if err := EnsureLayout(paths); err != nil {
		return nil, err
	}

	certExists := fileExistsNoFollow(paths.DirectCertFile)
	keyExists := fileExistsNoFollow(paths.DirectKeyFile)

	if certExists && keyExists {
		if err := ValidateSensitiveFile(paths.DirectKeyFile); err != nil {
			return nil, err
		}
		if err := ValidateManagedFileNoSymlink(paths.DirectCertFile); err != nil {
			return nil, err
		}
		bundle, valid, err := loadDirectTLSBundle(paths.DirectCertFile, paths.DirectKeyFile, now)
		if err != nil {
			return nil, err
		}
		if valid {
			return bundle, nil
		}
	} else if keyExists {
		// 重新签发前先行校验既有私钥权限与符号链接边界。
		if err := ValidateSensitiveFile(paths.DirectKeyFile); err != nil {
			return nil, err
		}
	} else if certExists {
		if err := ValidateManagedFileNoSymlink(paths.DirectCertFile); err != nil {
			return nil, err
		}
	}

	return generateDirectTLSBundle(paths, hostname, extraSANs, now)
}

// ReadDirectCertSHA256 返回既有直连 TLS 证书的小写 64 字符十六进制 SHA-256 指纹；
// 若证书文件尚不存在则安全返回空字符串与 nil。
func ReadDirectCertSHA256(paths contracts.Paths) (string, error) {
	if err := ValidateManagedFileNoSymlink(paths.DirectCertFile); err != nil {
		return "", err
	}
	data, err := os.ReadFile(paths.DirectCertFile)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", nil
		}
		return "", err
	}
	block, _ := pem.Decode(data)
	if block == nil || block.Type != "CERTIFICATE" {
		return "", fmt.Errorf("%w: invalid PEM in %s", contracts.ErrConfigInvalid, paths.DirectCertFile)
	}
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		return "", fmt.Errorf("%w: parse certificate %s: %v", contracts.ErrConfigInvalid, paths.DirectCertFile, err)
	}
	return utility.SHA256Hex(cert.Raw), nil
}

// SignDirectMetadata 使用直连自签名证书对应的 ECDSA P-256 私钥，对规范化直连元数据原文签署 ASN.1 签名（design/0082）。
//
// 规范原文格式：
//
//	"verdor-direct-meta-v1\n" + daemonID + "\n" + tsMs + "\n" + strings.ToLower(certSHA256) + "\n" + canonicalEndpoints
//
// 其中 canonicalEndpoints 为按字典序排列并以 "\n" 拼接的 "kind|addr" 列表。
func SignDirectMetadata(key *ecdsa.PrivateKey, daemonID string, tsMs int64, certSHA256 string, endpoints []contracts.DirectEndpoint) ([]byte, error) {
	if key == nil {
		return nil, fmt.Errorf("%w: direct metadata signing key is nil", contracts.ErrInvalidArgument)
	}
	if key.Curve != elliptic.P256() {
		return nil, fmt.Errorf("%w: direct metadata signing key must use P-256", contracts.ErrConfigInvalid)
	}
	if strings.TrimSpace(daemonID) == "" {
		return nil, fmt.Errorf("%w: daemon_id is required for direct metadata signing", contracts.ErrInvalidArgument)
	}
	if strings.TrimSpace(certSHA256) == "" {
		return nil, fmt.Errorf("%w: cert_sha256 is required for direct metadata signing", contracts.ErrInvalidArgument)
	}
	payload := buildDirectMetadataSignPayload(daemonID, tsMs, certSHA256, endpoints)
	digest := sha256.Sum256(payload)
	sig, err := ecdsa.SignASN1(rand.Reader, key, digest[:])
	if err != nil {
		return nil, fmt.Errorf("sign direct metadata: %w", err)
	}
	return sig, nil
}

// VerifyDirectMetadataSignature 使用已钉扎的 ECDSA P-256 SubjectPublicKeyInfo DER 公钥验签直连元数据。
func VerifyDirectMetadataSignature(spkiDER []byte, daemonID string, tsMs int64, certSHA256 string, endpoints []contracts.DirectEndpoint, sig []byte) error {
	if len(spkiDER) == 0 {
		return fmt.Errorf("%w: spki DER is empty", contracts.ErrInvalidArgument)
	}
	if len(sig) == 0 {
		return fmt.Errorf("%w: direct metadata signature is empty", contracts.ErrInvalidArgument)
	}
	pubAny, err := x509.ParsePKIXPublicKey(spkiDER)
	if err != nil {
		return fmt.Errorf("%w: parse direct SPKI public key: %v", contracts.ErrInvalidArgument, err)
	}
	pub, ok := pubAny.(*ecdsa.PublicKey)
	if !ok || pub == nil || pub.Curve != elliptic.P256() {
		return fmt.Errorf("%w: direct SPKI public key must be ECDSA P-256", contracts.ErrInvalidArgument)
	}
	payload := buildDirectMetadataSignPayload(daemonID, tsMs, certSHA256, endpoints)
	digest := sha256.Sum256(payload)
	if !ecdsa.VerifyASN1(pub, digest[:], sig) {
		return fmt.Errorf("%w: direct metadata signature verification failed", contracts.ErrPermissionDenied)
	}
	return nil
}

// ==============================
// 私有直连证书加载与签发助手
// ==============================

const directMetadataSignDomain = "verdor-direct-meta-v1"

func buildDirectMetadataSignPayload(daemonID string, tsMs int64, certSHA256 string, endpoints []contracts.DirectEndpoint) []byte {
	lines := make([]string, 0, len(endpoints))
	for _, ep := range endpoints {
		lines = append(lines, strings.TrimSpace(ep.Kind)+"|"+strings.TrimSpace(ep.Addr))
	}
	sort.Strings(lines)
	canonicalEndpoints := strings.Join(lines, "\n")
	payload := directMetadataSignDomain + "\n" +
		strings.TrimSpace(daemonID) + "\n" +
		strconv.FormatInt(tsMs, 10) + "\n" +
		strings.ToLower(strings.TrimSpace(certSHA256)) + "\n" +
		canonicalEndpoints
	return []byte(payload)
}

// directCertValidity 定义自动签发的直连自签名证书有效时长（10 年）。
const directCertValidity = 10 * 365 * 24 * time.Hour

func fileExistsNoFollow(path string) bool {
	_, err := os.Lstat(path)
	return err == nil
}

func loadDirectTLSBundle(certPath, keyPath string, now time.Time) (*contracts.DirectTLSBundle, bool, error) {
	pair, err := tls.LoadX509KeyPair(certPath, keyPath)
	if err != nil {
		return nil, false, fmt.Errorf("%w: load direct TLS keypair: %v", contracts.ErrConfigInvalid, err)
	}
	if len(pair.Certificate) == 0 {
		return nil, false, fmt.Errorf("%w: direct TLS certificate chain is empty", contracts.ErrConfigInvalid)
	}
	leaf, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil {
		return nil, false, fmt.Errorf("%w: parse direct TLS leaf certificate: %v", contracts.ErrConfigInvalid, err)
	}
	pair.Leaf = leaf

	// 证书尚未生效或距离过期不足 24 小时时触发重新签发。
	if now.Before(leaf.NotBefore) || now.After(leaf.NotAfter.Add(-24*time.Hour)) {
		return nil, false, nil
	}

	spkiDER, err := x509.MarshalPKIXPublicKey(leaf.PublicKey)
	if err != nil {
		return nil, false, fmt.Errorf("%w: marshal direct TLS SPKI public key: %v", contracts.ErrConfigInvalid, err)
	}

	fingerprint := utility.SHA256Hex(leaf.Raw)
	return &contracts.DirectTLSBundle{
		TLSConfig: &tls.Config{
			MinVersion:   tls.VersionTLS13,
			Certificates: []tls.Certificate{pair},
		},
		CertSHA256:  fingerprint,
		CertSPKIDER: spkiDER,
		CertPath:    certPath,
		KeyPath:     keyPath,
	}, true, nil
}

func generateDirectTLSBundle(paths contracts.Paths, hostname string, extraSANs []string, now time.Time) (*contracts.DirectTLSBundle, error) {
	privKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("generate P-256 direct TLS key: %w", err)
	}

	serialLimit := new(big.Int).Lsh(big.NewInt(1), 128)
	serial, err := rand.Int(rand.Reader, serialLimit)
	if err != nil {
		return nil, fmt.Errorf("generate TLS serial number: %w", err)
	}

	dnsSet := make(map[string]struct{})
	ipSet := make(map[string]net.IP)
	addSAN := func(raw string) {
		s := strings.TrimSpace(raw)
		if s == "" {
			return
		}
		if ip := net.ParseIP(s); ip != nil {
			ipSet[ip.String()] = ip
			return
		}
		dnsSet[s] = struct{}{}
	}

	addSAN("localhost")
	addSAN("127.0.0.1")
	addSAN("::1")
	addSAN(hostname)
	for _, san := range extraSANs {
		addSAN(san)
	}

	dnsNames := make([]string, 0, len(dnsSet))
	for d := range dnsSet {
		dnsNames = append(dnsNames, d)
	}
	ips := make([]net.IP, 0, len(ipSet))
	for _, ip := range ipSet {
		ips = append(ips, ip)
	}

	cn := strings.TrimSpace(hostname)
	if cn == "" {
		cn = "verdor-daemon"
	}

	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject: pkix.Name{
			CommonName:   cn,
			Organization: []string{"VerdorDaemon"},
		},
		NotBefore:             now.Add(-5 * time.Minute),
		NotAfter:              now.Add(directCertValidity),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		DNSNames:              dnsNames,
		IPAddresses:           ips,
	}

	derBytes, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &privKey.PublicKey, privKey)
	if err != nil {
		return nil, fmt.Errorf("create self-signed direct TLS certificate: %w", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(privKey)
	if err != nil {
		return nil, fmt.Errorf("marshal EC private key: %w", err)
	}

	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: derBytes})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})

	if err := WriteFileAtomically(paths.DirectKeyFile, keyPEM, sensitiveFilePerm); err != nil {
		return nil, err
	}
	if err := WriteFileAtomically(paths.DirectCertFile, certPEM, sensitiveFilePerm); err != nil {
		return nil, err
	}

	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return nil, fmt.Errorf("build tls.Certificate: %w", err)
	}
	if leaf, err := x509.ParseCertificate(derBytes); err == nil {
		pair.Leaf = leaf
	}
	fingerprint := utility.SHA256Hex(derBytes)

	spkiDER, err := x509.MarshalPKIXPublicKey(&privKey.PublicKey)
	if err != nil {
		return nil, fmt.Errorf("marshal direct TLS SPKI public key: %w", err)
	}

	return &contracts.DirectTLSBundle{
		TLSConfig: &tls.Config{
			MinVersion:   tls.VersionTLS13,
			Certificates: []tls.Certificate{pair},
		},
		CertSHA256:  fingerprint,
		CertSPKIDER: spkiDER,
		CertPath:    paths.DirectCertFile,
		KeyPath:     paths.DirectKeyFile,
	}, nil
}
