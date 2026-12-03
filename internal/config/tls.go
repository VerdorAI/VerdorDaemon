package config

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"os"
	"strings"
	"time"

	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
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
	sum := sha256.Sum256(cert.Raw)
	return hex.EncodeToString(sum[:]), nil
}

// ==============================
// 私有直连证书加载与签发助手
// ==============================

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

	sum := sha256.Sum256(leaf.Raw)
	return &contracts.DirectTLSBundle{
		TLSConfig: &tls.Config{
			MinVersion:   tls.VersionTLS13,
			Certificates: []tls.Certificate{pair},
		},
		CertSHA256: hex.EncodeToString(sum[:]),
		CertPath:   certPath,
		KeyPath:    keyPath,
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
		cn = "zephyr-daemon"
	}

	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject: pkix.Name{
			CommonName:   cn,
			Organization: []string{"ZephyrDaemon"},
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
	sum := sha256.Sum256(derBytes)

	return &contracts.DirectTLSBundle{
		TLSConfig: &tls.Config{
			MinVersion:   tls.VersionTLS13,
			Certificates: []tls.Certificate{pair},
		},
		CertSHA256: hex.EncodeToString(sum[:]),
		CertPath:   paths.DirectCertFile,
		KeyPath:    paths.DirectKeyFile,
	}, nil
}
