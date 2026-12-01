package transport

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"strings"

	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// TokenProvider returns the currently active Direct TCP bearer token.
type TokenProvider func(ctx context.Context) (string, error)

// ListenDirectTLS binds listenAddr with mandatory TLS 1.3 using bundle.
func ListenDirectTLS(ctx context.Context, listenAddr string, bundle *contracts.DirectTLSBundle) (net.Listener, error) {
	if listenAddr == "" {
		return nil, fmt.Errorf("%w: direct listen_addr is empty", contracts.ErrConfigInvalid)
	}
	if bundle == nil || bundle.TLSConfig == nil {
		return nil, fmt.Errorf("%w: direct TLS configuration is required", contracts.ErrConfigInvalid)
	}

	tlsCfg := bundle.TLSConfig.Clone()
	if tlsCfg.MinVersion < tls.VersionTLS13 {
		tlsCfg.MinVersion = tls.VersionTLS13
	}
	hasH2 := false
	for _, proto := range tlsCfg.NextProtos {
		if proto == "h2" {
			hasH2 = true
			break
		}
	}
	if !hasH2 {
		tlsCfg.NextProtos = append([]string{"h2"}, tlsCfg.NextProtos...)
	}

	var lc net.ListenConfig
	rawLn, err := lc.Listen(ctx, "tcp", listenAddr)
	if err != nil {
		return nil, fmt.Errorf("transport: listen direct tcp %q: %w", listenAddr, err)
	}
	return tls.NewListener(rawLn, tlsCfg), nil
}

// BearerUnaryInterceptor enforces constant-time Bearer token validation on Direct TLS unary RPCs.
func BearerUnaryInterceptor(provider TokenProvider) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if err := verifyBearerToken(ctx, provider); err != nil {
			return nil, err
		}
		return handler(ctx, req)
	}
}

// BearerStreamInterceptor enforces constant-time Bearer token validation on Direct TLS streaming RPCs.
func BearerStreamInterceptor(provider TokenProvider) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if err := verifyBearerToken(ss.Context(), provider); err != nil {
			return err
		}
		return handler(srv, ss)
	}
}

func verifyBearerToken(ctx context.Context, provider TokenProvider) error {
	if provider == nil {
		return status.Error(codes.Unauthenticated, "direct bearer token validator unavailable")
	}
	expected, err := provider(ctx)
	if err != nil || expected == "" {
		return status.Error(codes.Unauthenticated, "direct bearer token is not configured")
	}

	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return status.Error(codes.Unauthenticated, "missing authorization metadata")
	}
	vals := md.Get(contracts.MetadataAuthorization)
	if len(vals) == 0 {
		return status.Error(codes.Unauthenticated, "missing authorization header")
	}

	token := parseBearerHeader(vals[0])
	if token == "" {
		return status.Error(codes.Unauthenticated, "invalid authorization scheme, expected Bearer token")
	}
	if subtle.ConstantTimeCompare([]byte(token), []byte(expected)) != 1 {
		return status.Error(codes.Unauthenticated, "invalid bearer token")
	}
	return nil
}

func parseBearerHeader(raw string) string {
	raw = strings.TrimSpace(raw)
	if len(raw) < 7 {
		return ""
	}
	if !strings.EqualFold(raw[:7], "Bearer ") {
		return ""
	}
	return strings.TrimSpace(raw[7:])
}

// ClientTLSConfigWithPin builds a TLS 1.3 client configuration that verifies the
// server's leaf certificate matches expectedSHA256 (lowercase hex, optional colons).
func ClientTLSConfigWithPin(expectedSHA256 string) *tls.Config {
	normalized := strings.ToLower(strings.ReplaceAll(strings.TrimSpace(expectedSHA256), ":", ""))
	return &tls.Config{
		MinVersion:         tls.VersionTLS13,
		InsecureSkipVerify: true, // Verified explicitly via pinned leaf SHA-256 fingerprint below.
		NextProtos:         []string{"h2"},
		VerifyPeerCertificate: func(rawCerts [][]byte, _ [][]*x509.Certificate) error {
			if len(rawCerts) == 0 {
				return errors.New("transport: server presented no TLS certificates")
			}
			sum := sha256.Sum256(rawCerts[0])
			got := hex.EncodeToString(sum[:])
			if subtle.ConstantTimeCompare([]byte(got), []byte(normalized)) != 1 {
				return fmt.Errorf("transport: TLS certificate fingerprint mismatch: got %s want %s", got, normalized)
			}
			return nil
		},
	}
}
