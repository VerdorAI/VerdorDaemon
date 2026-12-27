package netproxy

import (
	"context"
	"net"
	"net/http"
	"net/url"
	"sync"
	"time"
)

// ==============================
// 导出动态热切换 HTTP 传输层
// ==============================

// DynamicTransport 实现随 [Manager] 实时热切换代理路由的 [http.RoundTripper]。
// 当代理配置或系统探测结果变更时，自动切换底层 *http.Transport 并调用旧实例 CloseIdleConnections()。
type DynamicTransport struct {
	mgr     *Manager
	profile HTTPProfile
	timeout time.Duration

	mu          sync.Mutex
	cachedGen   uint64
	cachedTr    *http.Transport
	unsubscribe func()
}

// NewDynamicTransport 创建绑定到指定 [HTTPProfile] 的动态代理传输层。
func NewDynamicTransport(mgr *Manager, profile HTTPProfile, responseHeaderTimeout time.Duration) *DynamicTransport {
	dt := &DynamicTransport{
		mgr:     mgr,
		profile: profile,
		timeout: responseHeaderTimeout,
	}
	if mgr != nil {
		dt.unsubscribe = mgr.onChangeInternal(func() {
			dt.invalidate()
		})
	}
	return dt
}

// RoundTrip 按当前生效快照执行 HTTP/HTTPS/WSS 握手请求。
func (dt *DynamicTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return dt.currentTransport().RoundTrip(req)
}

// CloseIdleConnections 主动回收当前缓存传输层上的空闲连接。
func (dt *DynamicTransport) CloseIdleConnections() {
	dt.mu.Lock()
	tr := dt.cachedTr
	dt.mu.Unlock()
	if tr != nil {
		tr.CloseIdleConnections()
	}
}

func (dt *DynamicTransport) invalidate() {
	dt.mu.Lock()
	old := dt.cachedTr
	dt.cachedTr = nil
	dt.cachedGen = 0
	dt.mu.Unlock()
	if old != nil {
		old.CloseIdleConnections()
	}
}

func (dt *DynamicTransport) currentTransport() *http.Transport {
	var snap *ResolvedProxy
	if dt.mgr != nil {
		snap = dt.mgr.Snapshot()
	}
	var gen uint64
	if snap != nil {
		gen = snap.Generation
	}

	dt.mu.Lock()
	defer dt.mu.Unlock()
	if dt.cachedTr != nil && dt.cachedGen == gen {
		return dt.cachedTr
	}
	if dt.cachedTr != nil {
		dt.cachedTr.CloseIdleConnections()
	}
	tr := buildTransportForSnapshot(snap, dt.profile, dt.timeout, false, nil)
	dt.cachedTr = tr
	dt.cachedGen = gen
	return tr
}

// ==============================
// 私有底层 Transport 构造
// ==============================

func buildTransportForSnapshot(
	snap *ResolvedProxy,
	profile HTTPProfile,
	responseHeaderTimeout time.Duration,
	disableCompression bool,
	dialRaw DialFunc,
) *http.Transport {
	if dialRaw == nil {
		d := &net.Dialer{
			Timeout:   15 * time.Second,
			KeepAlive: 30 * time.Second,
		}
		dialRaw = d.DialContext
	}

	var proxyFn func(*http.Request) (*url.URL, error)
	if snap != nil && snap.EffectiveForProfile(profile) {
		proxyFn = func(req *http.Request) (*url.URL, error) {
			if req == nil || req.URL == nil {
				return nil, nil
			}
			if snap.Matcher != nil && snap.Matcher.ShouldBypass(req.URL.Host) {
				return nil, nil
			}
			ep := snap.SelectEndpointForScheme(req.URL.Scheme)
			if !ep.Valid() {
				return nil, nil
			}
			return ep.ToURL(snap.Username, snap.Password), nil
		}
	}

	return &http.Transport{
		Proxy:                 proxyFn,
		DialContext:           func(ctx context.Context, network, addr string) (net.Conn, error) { return dialRaw(ctx, network, addr) },
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          64,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		ResponseHeaderTimeout: responseHeaderTimeout,
		DisableCompression:    disableCompression,
	}
}
