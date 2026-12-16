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
	scope        contracts.MCPTokenScope
	turnBinding  *contracts.ComputerTurnTokenBinding // 仅当 scope == MCPTokenScopeComputerTurn 非 nil
}

// tokenStore 维护 sessionID / (sessionID, turnID) <-> 高熵一次性 Bearer Token 的并发安全双向内存映射。
type tokenStore struct {
	mu           sync.RWMutex
	byHash       map[[sha256.Size]byte]tokenRecord
	sessionIndex map[string][sha256.Size]byte
	turnIndex    map[string]map[string][sha256.Size]byte // sessionID -> turnID -> tokenHash
}

func newTokenStore() *tokenStore {
	return &tokenStore{
		byHash:       make(map[[sha256.Size]byte]tokenRecord),
		sessionIndex: make(map[string][sha256.Size]byte),
		turnIndex:    make(map[string]map[string][sha256.Size]byte),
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
		scope:        contracts.MCPTokenScopeSession,
	}
	s.sessionIndex[sessionID] = hash

	return contracts.SessionMCPToken{
		SessionID:    sessionID,
		Token:        token,
		IssuedUnixMs: nowMs,
	}, nil
}

// issueComputerTurn 为顶层受控回合签发独立高熵一次性令牌，绝不覆写或吊销该会话的常规 MCP 令牌（C2）。
func (s *tokenStore) issueComputerTurn(binding contracts.ComputerTurnTokenBinding) (string, error) {
	binding.SessionID = strings.TrimSpace(binding.SessionID)
	binding.TurnID = strings.TrimSpace(binding.TurnID)
	binding.LeaseID = strings.TrimSpace(binding.LeaseID)
	binding.Caller = strings.TrimSpace(binding.Caller)
	if binding.SessionID == "" || binding.TurnID == "" || binding.LeaseID == "" || binding.Caller == "" {
		return "", fmt.Errorf("%w: incomplete computer turn token binding", contracts.ErrInvalidArgument)
	}

	raw := make([]byte, sessionTokenEntropyBytes)
	if _, err := rand.Read(raw); err != nil {
		return "", fmt.Errorf("generate computer turn mcp token: %w", err)
	}
	token := hex.EncodeToString(raw)
	hash := sha256.Sum256([]byte(token))
	nowMs := time.Now().UnixMilli()
	bindingCopy := binding

	s.mu.Lock()
	defer s.mu.Unlock()

	turns := s.turnIndex[binding.SessionID]
	if turns == nil {
		turns = make(map[string][sha256.Size]byte)
		s.turnIndex[binding.SessionID] = turns
	} else if oldHash, exists := turns[binding.TurnID]; exists {
		delete(s.byHash, oldHash)
	}
	s.byHash[hash] = tokenRecord{
		sessionID:    binding.SessionID,
		token:        token,
		issuedUnixMs: nowMs,
		scope:        contracts.MCPTokenScopeComputerTurn,
		turnBinding:  &bindingCopy,
	}
	turns[binding.TurnID] = hash
	return token, nil
}

// revoke 立即吊销指定 sessionID 的常规会话令牌及名下全部逐轮桌面控制令牌；重复调用幂等安全。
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
	if turns, exists := s.turnIndex[sessionID]; exists {
		for _, hash := range turns {
			delete(s.byHash, hash)
		}
		delete(s.turnIndex, sessionID)
	}
}

// revokeComputerTurn 仅吊销指定 (sessionID, turnID) 的逐轮桌面控制令牌，不影响常规会话令牌。
func (s *tokenStore) revokeComputerTurn(sessionID, turnID string) {
	sessionID = strings.TrimSpace(sessionID)
	turnID = strings.TrimSpace(turnID)
	if sessionID == "" || turnID == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	turns, exists := s.turnIndex[sessionID]
	if !exists {
		return
	}
	if hash, ok := turns[turnID]; ok {
		delete(s.byHash, hash)
		delete(turns, turnID)
	}
	if len(turns) == 0 {
		delete(s.turnIndex, sessionID)
	}
}

// revokeSessionComputerTurns 吊销指定会话名下全部逐轮桌面控制令牌，保留常规会话令牌。
func (s *tokenStore) revokeSessionComputerTurns(sessionID string) {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	if turns, exists := s.turnIndex[sessionID]; exists {
		for _, hash := range turns {
			delete(s.byHash, hash)
		}
		delete(s.turnIndex, sessionID)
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

// revokeAll 清空全部活动会话与逐轮令牌。
func (s *tokenStore) revokeAll() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.byHash = make(map[[sha256.Size]byte]tokenRecord)
	s.sessionIndex = make(map[string][sha256.Size]byte)
	s.turnIndex = make(map[string]map[string][sha256.Size]byte)
}

// authenticate 使用 SHA-256 索引 + 常量时间比对校验令牌，并返回不可伪造绑定的 sessionID。
func (s *tokenStore) authenticate(token string) (string, bool) {
	authCtx, ok := s.authenticateContext(token)
	if !ok {
		return "", false
	}
	return authCtx.SessionID, true
}

// authenticateContext 校验令牌并返回包含作用域、轮次与租约绑定的完整鉴权上下文。
func (s *tokenStore) authenticateContext(token string) (contracts.MCPCallAuthContext, bool) {
	if token == "" {
		return contracts.MCPCallAuthContext{}, false
	}
	hash := sha256.Sum256([]byte(token))

	s.mu.RLock()
	rec, exists := s.byHash[hash]
	s.mu.RUnlock()
	if !exists {
		return contracts.MCPCallAuthContext{}, false
	}
	if subtle.ConstantTimeCompare([]byte(rec.token), []byte(token)) != 1 {
		return contracts.MCPCallAuthContext{}, false
	}
	if rec.scope == contracts.MCPTokenScopeComputerTurn && rec.turnBinding != nil {
		return contracts.MCPCallAuthContext{
			Scope:                contracts.MCPTokenScopeComputerTurn,
			SessionID:            rec.turnBinding.SessionID,
			TurnID:               rec.turnBinding.TurnID,
			LeaseID:              rec.turnBinding.LeaseID,
			ConnectionGeneration: rec.turnBinding.ConnectionGeneration,
			ControlEpoch:         rec.turnBinding.ControlEpoch,
			Caller:               rec.turnBinding.Caller,
		}, true
	}
	return contracts.MCPCallAuthContext{
		Scope:     contracts.MCPTokenScopeSession,
		SessionID: rec.sessionID,
	}, true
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
