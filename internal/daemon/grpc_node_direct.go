package daemon

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"net/url"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/rpcerr"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"github.com/google/uuid"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 导出直连运行态桥接契约与 NodeService 四项直连 RPC（design/0082）
// ==============================

const (
	defaultDirectPairTTLSec uint32 = 600
	minDirectPairTTLSec     uint32 = 60
	maxDirectPairTTLSec     uint32 = 1800
	directRandomTokenBytes         = 32
)

// DirectRuntimeController 定义 [NodeServer] 与运行时 DirectTLSController 之间的窄桥接契约，
// 保持 internal/daemon 零反向依赖 internal/app。
type DirectRuntimeController interface {
	// EnsureStartedForPairing 按需热拉起直连 TLS 监听器（用于在 CreateDirectPairLink 时对外可连），
	// 返回权威证书 SHA-256 指纹、P-256 SPKI DER 公钥与当前候选直连端点列表。
	EnsureStartedForPairing(ctx context.Context, holdTTL time.Duration) (certSHA256 string, certSPKIDER []byte, endpoints []contracts.DirectEndpoint, err error)

	// CurrentDirectInfo 返回当前权威直连证书 SHA-256 指纹、P-256 SPKI DER 公钥与候选直连端点列表。
	CurrentDirectInfo(ctx context.Context) (certSHA256 string, certSPKIDER []byte, endpoints []contracts.DirectEndpoint, err error)

	// RegisterPairCode 在内存中登记一次性 vpair_ 配对码的 SHA-256 哈希与过期时间并返回槽位 ID。
	RegisterPairCode(codeHashSHA256 string, expiresAt time.Time) string

	// ConsumePairSlot 对目标配对槽位执行原子 CAS 一次性核销；已消费、已过期或不存在时返回 false。
	ConsumePairSlot(slotID string) bool
}

// CreateDirectPairLink 生成用于无 Hub 离线局域网首次配对的高熵一次性魔术链接 verdor://direct/pair?...#vpair_<32B>。
// 严格仅允许 OriginLocalUDS 与 OriginHubRelay 调用。
func (s *NodeServer) CreateDirectPairLink(ctx context.Context, req *corev1.CreateDirectPairLinkRequest) (*corev1.CreateDirectPairLinkResponse, error) {
	origin := contracts.RequestOriginFromContext(ctx)
	if origin != contracts.OriginLocalUDS && origin != contracts.OriginHubRelay {
		return nil, directOriginForbiddenErr(ctx, "creating a direct pairing link is only permitted over local UDS or Hub Relay")
	}
	if s.ephemeral || s.directCtrl == nil {
		return nil, directTLSUnavailableErr(ctx, nil, "direct TLS listener is unavailable")
	}

	ttlSec := defaultDirectPairTTLSec
	if req != nil && req.GetTtlSec() > 0 {
		ttlSec = req.GetTtlSec()
	}
	if ttlSec < minDirectPairTTLSec {
		ttlSec = minDirectPairTTLSec
	} else if ttlSec > maxDirectPairTTLSec {
		ttlSec = maxDirectPairTTLSec
	}
	ttl := time.Duration(ttlSec) * time.Second

	certSHA256, _, endpoints, err := s.directCtrl.EnsureStartedForPairing(ctx, ttl)
	if err != nil {
		return nil, directTLSUnavailableErr(ctx, err, "failed to start direct TLS listener for pairing")
	}
	certSHA256 = strings.ToLower(strings.TrimSpace(certSHA256))
	if certSHA256 == "" {
		return nil, directTLSUnavailableErr(ctx, nil, "direct TLS certificate fingerprint unavailable")
	}

	daemonID := s.resolveDaemonID(ctx)
	if daemonID == "" {
		return nil, directTLSUnavailableErr(ctx, nil, "daemon identity unavailable")
	}

	rawEncoded, err := generateRandomBase64URL(directRandomTokenBytes)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "generate pair code: %v", err)
	}
	rawPairCode := contracts.DirectPairCodePrefix + rawEncoded
	codeHash := utility.SHA256Hex([]byte(rawPairCode))
	expiresAt := time.Now().Add(ttl)

	s.directCtrl.RegisterPairCode(codeHash, expiresAt)

	pairURI := buildDirectPairURI(daemonID, certSHA256, endpoints, rawPairCode)
	return &corev1.CreateDirectPairLinkResponse{
		PairUri:         pairURI,
		ExpiresUnixMs:   expiresAt.UnixMilli(),
		CertSha256:      certSHA256,
		DirectEndpoints: directEndpointsToProto(endpoints),
	}, nil
}

// IssueDirectCredential 签发或轮换单客户端专属直连凭据 vdir_<32B> 并返回权威 cert_sha256、cert_spki_der 与候选端点。
//
// 严格来源与权限边界：
//   - OriginLocalUDS / OriginHubRelay：允许为指定 client_id 新签或轮换凭据；
//   - OriginDirectTLS：仅允许两条受控路径：
//     1. 携带经拦截器校验的 vpair_ 一次性配对槽位并原子 CAS 核销后换发 vdir_；
//     2. 携带经拦截器注入的 AuthenticatedDirectCredential 且 renew_credential_id 与 client_id 均严格匹配自身槽位时幂等续期；
//   - 静态 direct.bearer_token、跨槽 renew_credential_id 或未知来源一律拒返 DIRECT_CREDENTIAL_ORIGIN_FORBIDDEN。
func (s *NodeServer) IssueDirectCredential(ctx context.Context, req *corev1.IssueDirectCredentialRequest) (*corev1.IssueDirectCredentialResponse, error) {
	if req == nil || strings.TrimSpace(req.GetClientId()) == "" {
		return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonInvalidArgument,
			"client_id is required",
			nil,
		).WithViolations(contracts.NewFieldViolation("client_id", contracts.ReasonInvalidArgument, nil)))
	}
	clientID := strings.TrimSpace(req.GetClientId())
	deviceName := strings.TrimSpace(req.GetDeviceName())
	clientKind := strings.TrimSpace(req.GetClientKind())
	renewID := strings.TrimSpace(req.GetRenewCredentialId())

	tokenStore, ok := s.directTokenStore()
	if !ok {
		return nil, status.Error(codes.Unimplemented, "direct client token store is unavailable")
	}

	var (
		originKind   string
		credentialID string
	)

	origin := contracts.RequestOriginFromContext(ctx)
	switch origin {
	case contracts.OriginLocalUDS:
		originKind = contracts.DirectTokenOriginLocalUDS
	case contracts.OriginHubRelay:
		originKind = contracts.DirectTokenOriginHubRelay
	case contracts.OriginDirectTLS:
		if pairSlot, hasPair := contracts.DirectPairSlotFromContext(ctx); hasPair {
			if renewID != "" {
				return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
					contracts.ErrInvalidArgument,
					contracts.ReasonInvalidArgument,
					"renew_credential_id must be empty when redeeming a pair code",
					nil,
				).WithViolations(contracts.NewFieldViolation("renew_credential_id", contracts.ReasonInvalidArgument, nil)))
			}
			if s.directCtrl == nil || !s.directCtrl.ConsumePairSlot(pairSlot.SlotID) {
				return nil, directUnauthenticatedReasonErr(ctx, contracts.ReasonDirectPairCodeInvalid, "direct pair code is invalid, expired, or already used")
			}
			originKind = contracts.DirectTokenOriginDirectPair
		} else if ctxCred, hasCred := contracts.AuthenticatedDirectCredentialFromContext(ctx); hasCred {
			if renewID == "" || ctxCred.CredentialID != renewID || ctxCred.ClientID != clientID {
				return nil, directOriginForbiddenErr(ctx, "direct TLS self-renewal requires matching renew_credential_id and client_id")
			}
			existingList, listErr := tokenStore.ListDirectClientTokens(ctx)
			if listErr != nil {
				return nil, rpcerr.ToStatus(ctx, listErr)
			}
			var existing *contracts.DirectClientTokenRecord
			for i := range existingList {
				if existingList[i].CredentialID == ctxCred.CredentialID && existingList[i].ClientID == ctxCred.ClientID {
					recCopy := existingList[i]
					existing = &recCopy
					break
				}
			}
			if existing == nil {
				return nil, directUnauthenticatedReasonErr(ctx, contracts.ReasonDirectCredentialExpired, "direct credential has been revoked or expired")
			}
			credentialID = existing.CredentialID
			originKind = strings.TrimSpace(existing.OriginKind)
			if originKind == "" {
				originKind = contracts.DirectTokenOriginHubRelay
			}
			if deviceName == "" {
				deviceName = existing.DeviceName
			}
			if clientKind == "" {
				clientKind = existing.ClientKind
			}
		} else {
			return nil, directOriginForbiddenErr(ctx, "static direct bearer token cannot issue or renew client credentials")
		}
	default:
		return nil, directOriginForbiddenErr(ctx, "direct credential issuance is forbidden for this connection origin")
	}

	certSHA256, certSPKIDER, endpoints, err := s.resolveAuthoritativeDirectInfo(ctx)
	if err != nil {
		return nil, directTLSUnavailableErr(ctx, err, "direct TLS certificate material is unavailable")
	}

	rawEncoded, err := generateRandomBase64URL(directRandomTokenBytes)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "generate direct client token: %v", err)
	}
	rawToken := contracts.DirectClientTokenPrefix + rawEncoded
	tokenPrefix := contracts.DirectClientTokenPrefix + rawEncoded[:8]
	tokenHash := utility.SHA256Hex([]byte(rawToken))

	if credentialID == "" {
		credentialID = "dcred_" + uuid.NewString()
	}
	now := time.Now()
	nowMs := now.UnixMilli()
	expiresMs := now.Add(contracts.DirectClientTokenSlidingTTL).UnixMilli()

	saved, err := tokenStore.UpsertDirectClientToken(ctx, contracts.DirectClientTokenRecord{
		CredentialID:    credentialID,
		ClientID:        clientID,
		DeviceName:      deviceName,
		ClientKind:      clientKind,
		TokenPrefix:     tokenPrefix,
		TokenHashSHA256: tokenHash,
		OriginKind:      originKind,
		CreatedUnixMs:   nowMs,
		LastUsedUnixMs:  nowMs,
		ExpiresUnixMs:   expiresMs,
	})
	if err != nil {
		return nil, rpcerr.ToStatus(ctx, err)
	}

	return &corev1.IssueDirectCredentialResponse{
		CredentialId:    saved.CredentialID,
		BearerToken:     rawToken,
		TokenPrefix:     saved.TokenPrefix,
		CertSha256:      strings.ToLower(strings.TrimSpace(certSHA256)),
		CertSpkiDer:     append([]byte(nil), certSPKIDER...),
		DirectEndpoints: directEndpointsToProto(endpoints),
		ExpiresUnixMs:   saved.ExpiresUnixMs,
	}, nil
}

// ListDirectCredentials 返回脱敏后的客户端直连凭据摘要列表（绝不返回明文令牌或哈希）。
// OriginLocalUDS / OriginHubRelay 返回全部记录；OriginDirectTLS 仅允许返回当前已认证 vdir_ 槽位自身单条记录。
func (s *NodeServer) ListDirectCredentials(ctx context.Context, _ *corev1.ListDirectCredentialsRequest) (*corev1.ListDirectCredentialsResponse, error) {
	tokenStore, ok := s.directTokenStore()
	if !ok {
		return nil, status.Error(codes.Unimplemented, "direct client token store is unavailable")
	}

	origin := contracts.RequestOriginFromContext(ctx)
	var selfCred *contracts.AuthenticatedDirectCredential
	switch origin {
	case contracts.OriginLocalUDS, contracts.OriginHubRelay:
	case contracts.OriginDirectTLS:
		cred, hasCred := contracts.AuthenticatedDirectCredentialFromContext(ctx)
		if !hasCred {
			return nil, directOriginForbiddenErr(ctx, "listing direct credentials over Direct TLS requires an authenticated client token")
		}
		selfCred = &cred
	default:
		return nil, directOriginForbiddenErr(ctx, "listing direct credentials is forbidden for this connection origin")
	}

	records, err := tokenStore.ListDirectClientTokens(ctx)
	if err != nil {
		return nil, rpcerr.ToStatus(ctx, err)
	}
	out := make([]*corev1.DirectCredentialSummary, 0, len(records))
	for _, rec := range records {
		if selfCred != nil && (rec.CredentialID != selfCred.CredentialID || rec.ClientID != selfCred.ClientID) {
			continue
		}
		out = append(out, &corev1.DirectCredentialSummary{
			CredentialId:   rec.CredentialID,
			ClientId:       rec.ClientID,
			DeviceName:     rec.DeviceName,
			ClientKind:     rec.ClientKind,
			TokenPrefix:    rec.TokenPrefix,
			CreatedUnixMs:  rec.CreatedUnixMs,
			LastUsedUnixMs: rec.LastUsedUnixMs,
			ExpiresUnixMs:  rec.ExpiresUnixMs,
		})
	}
	return &corev1.ListDirectCredentialsResponse{Credentials: out}, nil
}

// RevokeDirectCredential 按 credential_id 吊销指定客户端直连凭据。
// 严格仅允许 OriginLocalUDS 与 OriginHubRelay 调用。
func (s *NodeServer) RevokeDirectCredential(ctx context.Context, req *corev1.RevokeDirectCredentialRequest) (*corev1.RevokeDirectCredentialResponse, error) {
	origin := contracts.RequestOriginFromContext(ctx)
	if origin != contracts.OriginLocalUDS && origin != contracts.OriginHubRelay {
		return nil, directOriginForbiddenErr(ctx, "revoking direct credentials is only permitted over local UDS or Hub Relay")
	}
	if req == nil || strings.TrimSpace(req.GetCredentialId()) == "" {
		return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonInvalidArgument,
			"credential_id is required",
			nil,
		).WithViolations(contracts.NewFieldViolation("credential_id", contracts.ReasonInvalidArgument, nil)))
	}
	tokenStore, ok := s.directTokenStore()
	if !ok {
		return nil, status.Error(codes.Unimplemented, "direct client token store is unavailable")
	}
	revoked, err := tokenStore.RevokeDirectClientToken(ctx, strings.TrimSpace(req.GetCredentialId()))
	if err != nil {
		return nil, rpcerr.ToStatus(ctx, err)
	}
	return &corev1.RevokeDirectCredentialResponse{Revoked: revoked}, nil
}

// ==============================
// 私有直连凭据与配对链接构建助手
// ==============================

func (s *NodeServer) directTokenStore() (contracts.DirectClientTokenStore, bool) {
	if s == nil || s.config == nil {
		return nil, false
	}
	store, ok := s.config.(contracts.DirectClientTokenStore)
	return store, ok && store != nil
}

func (s *NodeServer) resolveDaemonID(ctx context.Context) string {
	if id := strings.TrimSpace(s.daemonID); id != "" {
		return id
	}
	if s.config != nil {
		if ident, err := s.config.Identity(ctx); err == nil && ident != nil {
			return strings.TrimSpace(ident.DaemonID)
		}
	}
	return ""
}

func (s *NodeServer) resolveAuthoritativeDirectInfo(ctx context.Context) (certSHA256 string, certSPKIDER []byte, endpoints []contracts.DirectEndpoint, err error) {
	if s.directCtrl != nil {
		certSHA256, certSPKIDER, endpoints, err = s.directCtrl.CurrentDirectInfo(ctx)
		if err == nil && strings.TrimSpace(certSHA256) != "" && len(certSPKIDER) > 0 {
			return certSHA256, certSPKIDER, endpoints, nil
		}
	}
	if s.config == nil {
		if err != nil {
			return "", nil, nil, err
		}
		return "", nil, nil, fmt.Errorf("%w: config manager unavailable", contracts.ErrPreconditionFailed)
	}
	bundle, bErr := s.config.DirectTLSConfig(ctx)
	if bErr != nil {
		return "", nil, nil, bErr
	}
	return bundle.CertSHA256, bundle.CertSPKIDER, endpoints, nil
}

func generateRandomBase64URL(nBytes int) (string, error) {
	buf := make([]byte, nBytes)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(buf), nil
}

func buildDirectPairURI(daemonID, certSHA256 string, endpoints []contracts.DirectEndpoint, rawPairCode string) string {
	var b strings.Builder
	b.WriteString("verdor://direct/pair?id=")
	b.WriteString(url.QueryEscape(strings.TrimSpace(daemonID)))
	b.WriteString("&fp=")
	b.WriteString(url.QueryEscape(strings.ToLower(strings.TrimSpace(certSHA256))))
	for _, ep := range endpoints {
		if addr := strings.TrimSpace(ep.Addr); addr != "" {
			b.WriteString("&addr=")
			b.WriteString(url.QueryEscape(addr))
		}
	}
	b.WriteByte('#')
	b.WriteString(rawPairCode)
	return b.String()
}

func directEndpointsToProto(endpoints []contracts.DirectEndpoint) []*corev1.DirectEndpointInfo {
	if len(endpoints) == 0 {
		return nil
	}
	out := make([]*corev1.DirectEndpointInfo, 0, len(endpoints))
	for _, ep := range endpoints {
		out = append(out, &corev1.DirectEndpointInfo{
			Kind: strings.TrimSpace(ep.Kind),
			Addr: strings.TrimSpace(ep.Addr),
		})
	}
	return out
}

func directOriginForbiddenErr(ctx context.Context, fallback string) error {
	return rpcerr.ToStatus(ctx, contracts.NewCodedError(
		contracts.ErrPermissionDenied,
		contracts.ReasonDirectCredentialOriginForbidden,
		fallback,
		nil,
	))
}

func directTLSUnavailableErr(ctx context.Context, cause error, fallback string) error {
	return rpcerr.ToStatus(ctx, contracts.WrapCodedError(
		contracts.ErrPreconditionFailed,
		contracts.ReasonDirectTLSUnavailable,
		cause,
		fallback,
		nil,
	))
}

func directUnauthenticatedReasonErr(ctx context.Context, reason contracts.ErrorReason, fallback string) error {
	st := status.New(codes.Unauthenticated, fallback)
	if detailed, err := st.WithDetails(&errdetails.ErrorInfo{
		Reason: string(reason),
		Domain: contracts.ErrorDomainVerdor,
	}); err == nil {
		st = detailed
	}
	return rpcerr.EnrichStatus(ctx, st.Err())
}
