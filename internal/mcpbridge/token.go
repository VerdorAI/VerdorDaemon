package mcpbridge

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 会话级高熵一次性 Token 内存存储
// ==============================

const sessionTokenEntropyBytes = 32

type tokenRecord struct {
	sessionID    string
	token        string
	issuedUnixMs int64
	seen         bool // 标记该令牌是否已通过 Bearer 鉴权并完成至少一次 HTTP JSON-RPC 握手/调用
}

// tokenStore 维护 sessionID <-> 高熵一次性 Bearer Token 的并发安全双向内存映射。
type tokenStore struct {
	mu           sync.RWMutex
	byHash       map[[sha256.Size]byte]tokenRecord
	sessionIndex map[string][sha256.Size]byte
}

func newTokenStore() *tokenStore {
	return &tokenStore{
		byHash:       make(map[[sha256.Size]byte]tokenRecord),
		sessionIndex: make(map[string][sha256.Size]byte),
	}
}

// issue 为指定 sessionID 签发 32 字节高熵 hex Token；若该会话已有旧 Token 则原子吊销旧 Token。
func (s *tokenStore) issue(sessionID string) (contracts.SessionMCPToken, error) {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return contracts.SessionMCPToken{}, fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}

	raw := make([]byte, sessionTokenEntropyBytes)
	if _, err := rand.Read(raw); err != nil {
		return contracts.SessionMCPToken{}, fmt.Errorf("generate session mcp token: %w", err)
	}
	token := hex.EncodeToString(raw)
	hash := sha256.Sum256([]byte(token))
	nowMs := time.Now().UnixMilli()

	s.mu.Lock()
	defer s.mu.Unlock()

	if oldHash, exists := s.sessionIndex[sessionID]; exists {
		delete(s.byHash, oldHash)
	}
	s.byHash[hash] = tokenRecord{
		sessionID:    sessionID,
		token:        token,
		issuedUnixMs: nowMs,
	}
	s.sessionIndex[sessionID] = hash

	return contracts.SessionMCPToken{
		SessionID:    sessionID,
		Token:        token,
		IssuedUnixMs: nowMs,
	}, nil
}

// revoke 立即吊销指定 sessionID 的令牌；重复调用幂等安全。
func (s *tokenStore) revoke(sessionID string) {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	if hash, exists := s.sessionIndex[sessionID]; exists {
		delete(s.byHash, hash)
		delete(s.sessionIndex, sessionID)
	}
}

// revokeIfMatch 仅当 sessionID 当前生效的令牌与 token 完全一致时才执行吊销，
// 防止并发恢复/重签时迟到回滚误吊销胜出协程的新令牌。
func (s *tokenStore) revokeIfMatch(sessionID, token string) bool {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" || token == "" {
		return false
	}
	targetHash := sha256.Sum256([]byte(token))

	s.mu.Lock()
	defer s.mu.Unlock()

	curHash, exists := s.sessionIndex[sessionID]
	if !exists || curHash != targetHash {
		return false
	}
	rec, ok := s.byHash[curHash]
	if !ok || subtle.ConstantTimeCompare([]byte(rec.token), []byte(token)) != 1 {
		return false
	}
	delete(s.byHash, curHash)
	delete(s.sessionIndex, sessionID)
	return true
}

// revokeAll 清空全部活动会话令牌。
func (s *tokenStore) revokeAll() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.byHash = make(map[[sha256.Size]byte]tokenRecord)
	s.sessionIndex = make(map[string][sha256.Size]byte)
}

// authenticate 使用 SHA-256 索引 + 常量时间比对校验令牌，并返回不可伪造绑定的 sessionID。
func (s *tokenStore) authenticate(token string) (string, bool) {
	if token == "" {
		return "", false
	}
	hash := sha256.Sum256([]byte(token))

	s.mu.RLock()
	rec, exists := s.byHash[hash]
	s.mu.RUnlock()
	if !exists {
		return "", false
	}
	if subtle.ConstantTimeCompare([]byte(rec.token), []byte(token)) != 1 {
		return "", false
	}
	return rec.sessionID, true
}

// markSeen 在确认 token 对应有效会话令牌且完成合法 HTTP JSON-RPC 处理后记录回连状态。
// 若该令牌已并发吊销或被新令牌覆写，则静默忽略，绝不产生残留条目。
func (s *tokenStore) markSeen(token string) {
	if token == "" {
		return
	}
	hash := sha256.Sum256([]byte(token))

	s.mu.Lock()
	defer s.mu.Unlock()

	rec, exists := s.byHash[hash]
	if !exists || subtle.ConstantTimeCompare([]byte(rec.token), []byte(token)) != 1 {
		return
	}
	if !rec.seen {
		rec.seen = true
		s.byHash[hash] = rec
	}
}

// hasSeen 线程安全地查询指定 token 当前是否存活且已被观测到合法 HTTP JSON-RPC 回连。
func (s *tokenStore) hasSeen(token string) bool {
	if token == "" {
		return false
	}
	hash := sha256.Sum256([]byte(token))

	s.mu.RLock()
	rec, exists := s.byHash[hash]
	s.mu.RUnlock()
	if !exists || subtle.ConstantTimeCompare([]byte(rec.token), []byte(token)) != 1 {
		return false
	}
	return rec.seen
}
