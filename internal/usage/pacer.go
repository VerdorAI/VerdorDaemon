package usage

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出同引擎多账号错峰延迟策略（design/0068 §2.3）
// ==============================

// ProviderStaggerPolicy 描述同一引擎下多个账号批量刷新时的基准间隔与随机抖动上界。
type ProviderStaggerPolicy struct {
	BaseDelay time.Duration // 同引擎第 2 个及以上真实请求前的基础间隔
	MaxJitter time.Duration // 附加随机抖动上限 [0, MaxJitter]
}

// StaggerPolicyForProvider 返回指定引擎的多账号错峰延迟策略：
//   - antigravity / claude-code：1.8s + [0, 1.2s]
//   - codex：0.6s + [0, 0.6s]
//   - 其余默认：1.2s + [0, 0.8s]
func StaggerPolicyForProvider(providerID string) ProviderStaggerPolicy {
	switch normalizeProviderID(providerID) {
	case "antigravity", "claude-code":
		return ProviderStaggerPolicy{
			BaseDelay: 1800 * time.Millisecond,
			MaxJitter: 1200 * time.Millisecond,
		}
	case "codex":
		return ProviderStaggerPolicy{
			BaseDelay: 600 * time.Millisecond,
			MaxJitter: 600 * time.Millisecond,
		}
	default:
		return ProviderStaggerPolicy{
			BaseDelay: 1200 * time.Millisecond,
			MaxJitter: 800 * time.Millisecond,
		}
	}
}

// ==============================
// 私有错峰休眠、账号作用域键与目标结构
// ==============================

const defaultProvider429CircuitBackoff = 60 * time.Second

type accountTarget struct {
	providerID       string
	accountID        string
	accountLabel     string
	isDefaultAccount bool
	meta             providerMeta
	signedIn         bool
}

func accountScopeKey(providerID, accountID string) string {
	return contracts.AccountScopeKey(providerID, accountID)
}

func splitAccountScopeKey(scopeKey string) (providerID, accountID string) {
	if idx := strings.IndexByte(scopeKey, '@'); idx > 0 {
		return normalizeProviderID(scopeKey[:idx]), contracts.NormalizeAccountID(scopeKey[idx+1:])
	}
	return normalizeProviderID(scopeKey), contracts.DefaultHarnessAccountID
}

func (m *QuotaManager) sleepStagger(ctx context.Context, providerID string) error {
	policy := StaggerPolicyForProvider(providerID)
	delay := policy.BaseDelay
	if policy.MaxJitter > 0 {
		delay += m.computeJitter(policy.MaxJitter)
	}
	if delay <= 0 {
		return nil
	}
	if m.deps.Sleep != nil {
		return m.deps.Sleep(ctx, delay)
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (m *QuotaManager) computeJitter(maxJitter time.Duration) time.Duration {
	if maxJitter <= 0 {
		return 0
	}
	if m.deps.JitterRand != nil {
		j := m.deps.JitterRand(maxJitter)
		if j < 0 {
			return 0
		}
		if j > maxJitter {
			return maxJitter
		}
		return j
	}
	var buf [8]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return 0
	}
	v := binary.LittleEndian.Uint64(buf[:])
	return time.Duration(v % uint64(maxJitter+1))
}

func accountTargetsFromHarness(h *corev1.HarnessInfo, meta providerMeta, isBamboo bool, bambooConfigured bool) []accountTarget {
	pid := meta.ProviderID
	if h == nil || len(h.GetAccounts()) == 0 {
		signedIn := (h != nil && h.GetAuthState() == corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED) || (isBamboo && bambooConfigured)
		return []accountTarget{
			{
				providerID:       pid,
				accountID:        contracts.DefaultHarnessAccountID,
				accountLabel:     contracts.DefaultHarnessAccountLabel,
				isDefaultAccount: true,
				meta:             meta,
				signedIn:         signedIn,
			},
		}
	}

	defaultID := contracts.NormalizeAccountID(h.GetDefaultAccountId())
	out := make([]accountTarget, 0, len(h.GetAccounts()))
	for _, acct := range h.GetAccounts() {
		if acct == nil || !acct.GetEnabled() {
			continue
		}
		aid := contracts.NormalizeAccountID(acct.GetAccountId())
		acctMeta := meta
		if acct.GetAuthState() != corev1.HarnessAuthState_HARNESS_AUTH_STATE_UNSPECIFIED {
			acctMeta.AuthState = acct.GetAuthState()
		}
		label := strings.TrimSpace(acct.GetLabel())
		if label == "" {
			if aid == contracts.DefaultHarnessAccountID {
				label = contracts.DefaultHarnessAccountLabel
			} else {
				label = aid
			}
		}
		signedIn := acct.GetAuthState() == corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED ||
			(aid == contracts.DefaultHarnessAccountID && isBamboo && bambooConfigured)
		out = append(out, accountTarget{
			providerID:       pid,
			accountID:        aid,
			accountLabel:     label,
			isDefaultAccount: aid == defaultID || acct.GetIsDefault(),
			meta:             acctMeta,
			signedIn:         signedIn,
		})
	}
	if len(out) == 0 {
		out = append(out, accountTarget{
			providerID:       pid,
			accountID:        contracts.DefaultHarnessAccountID,
			accountLabel:     contracts.DefaultHarnessAccountLabel,
			isDefaultAccount: true,
			meta:             meta,
			signedIn:         h.GetAuthState() == corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED,
		})
	}
	return out
}

func applyAccountFields(snap *corev1.ProviderQuotaSnapshot, accountID, accountLabel string, isDefault bool) {
	if snap == nil {
		return
	}
	aid := contracts.NormalizeAccountID(accountID)
	snap.AccountId = aid
	if strings.TrimSpace(accountLabel) != "" {
		snap.AccountLabel = strings.TrimSpace(accountLabel)
	} else if strings.TrimSpace(snap.AccountLabel) == "" && aid == contracts.DefaultHarnessAccountID {
		snap.AccountLabel = contracts.DefaultHarnessAccountLabel
	}
	snap.IsDefaultAccount = isDefault
}
