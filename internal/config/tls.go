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

const directCertValidity = 10 * 365 * 24 * time.Hour

// EnsureDirectTLS loads or generates a self-signed ECDSA P-256 certificate pair
// under daemon/hosts/<hosthash>/direct-{cert,key}.pem with TLS 1.3 minimum version.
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
		// Validate existing key permissions/symlink before regenerating.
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

// ReadDirectCertSHA256 returns the lowercase 64-char hex SHA-256 fingerprint of
// an existing direct TLS certificate, or "" if no certificate exists yet.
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

	// Regenerate if expired or not yet valid.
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
