package preview

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"image"
	"image/color"
	"image/jpeg"
	"image/png"
	"net"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
)

type stubResolver struct {
	mu      sync.Mutex
	records map[string][]netip.Addr
}

func (r *stubResolver) LookupNetIP(_ context.Context, _, host string) ([]netip.Addr, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if ips, ok := r.records[strings.ToLower(host)]; ok {
		return append([]netip.Addr(nil), ips...), nil
	}
	return nil, fmt.Errorf("no dns record for %s", host)
}

// newTestPublicRouter 构造 DNS 与拨号测试钩子，在保留生产级 SSRF URL/IP/重定向检查的前提下，
// 将已校验的公网测试域名（解析为 93.184.216.34）路由到本地 httptest.Server。
func newTestPublicRouter(srv *httptest.Server, publicHosts ...string) (*stubResolver, dialFunc, *atomic.Int32) {
	records := make(map[string][]netip.Addr, len(publicHosts))
	pubIP := netip.MustParseAddr("93.184.216.34")
	for _, h := range publicHosts {
		records[strings.ToLower(h)] = []netip.Addr{pubIP}
	}
	res := &stubResolver{records: records}
	targetAddr := srv.Listener.Addr().String()
	var dialCount atomic.Int32
	dial := func(ctx context.Context, network, _ string) (net.Conn, error) {
		dialCount.Add(1)
		var d net.Dialer
		return d.DialContext(ctx, network, targetAddr)
	}
	return res, dial, &dialCount
}

func encodeTestPNG(t *testing.T, w, h int) []byte {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, w, h))
	img.Set(0, 0, color.RGBA{R: 0x3b, G: 0x82, B: 0xf6, A: 0xff})
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatalf("png.Encode: %v", err)
	}
	return buf.Bytes()
}

func encodeTestJPEG(t *testing.T, w, h int) []byte {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, w, h))
	img.Set(0, 0, color.RGBA{R: 0x10, G: 0xb9, B: 0x81, A: 0xff})
	var buf bytes.Buffer
	if err := jpeg.Encode(&buf, img, &jpeg.Options{Quality: 85}); err != nil {
		t.Fatalf("jpeg.Encode: %v", err)
	}
	return buf.Bytes()
}

func buildWebPVP8(w, h uint16) []byte {
	buf := make([]byte, 30)
	copy(buf[0:4], "RIFF")
	binary.LittleEndian.PutUint32(buf[4:8], uint32(len(buf)-8))
	copy(buf[8:12], "WEBP")
	copy(buf[12:16], "VP8 ")
	binary.LittleEndian.PutUint32(buf[16:20], 10)
	buf[23], buf[24], buf[25] = 0x9d, 0x01, 0x2a
	binary.LittleEndian.PutUint16(buf[26:28], w&0x3fff)
	binary.LittleEndian.PutUint16(buf[28:30], h&0x3fff)
	return buf
}

func buildWebPVP8L(w, h uint32) []byte {
	buf := make([]byte, 25)
	copy(buf[0:4], "RIFF")
	binary.LittleEndian.PutUint32(buf[4:8], uint32(len(buf)-8))
	copy(buf[8:12], "WEBP")
	copy(buf[12:16], "VP8L")
	binary.LittleEndian.PutUint32(buf[16:20], 5)
	buf[20] = 0x2f
	packed := ((w - 1) & 0x3fff) | (((h - 1) & 0x3fff) << 14)
	binary.LittleEndian.PutUint32(buf[21:25], packed)
	return buf
}

func buildWebPVP8X(w, h uint32) []byte {
	buf := make([]byte, 30)
	copy(buf[0:4], "RIFF")
	binary.LittleEndian.PutUint32(buf[4:8], uint32(len(buf)-8))
	copy(buf[8:12], "WEBP")
	copy(buf[12:16], "VP8X")
	binary.LittleEndian.PutUint32(buf[16:20], 10)
	wMinus1 := w - 1
	hMinus1 := h - 1
	buf[24] = byte(wMinus1)
	buf[25] = byte(wMinus1 >> 8)
	buf[26] = byte(wMinus1 >> 16)
	buf[27] = byte(hMinus1)
	buf[28] = byte(hMinus1 >> 8)
	buf[29] = byte(hMinus1 >> 16)
	return buf
}

type stubPluginResolver struct {
	fn func(ctx context.Context, req *corev1.PreviewLinkRequest) (*corev1.PreviewLinkResponse, bool, error)
}

func (s *stubPluginResolver) ResolveLinkCard(ctx context.Context, req *corev1.PreviewLinkRequest) (*corev1.PreviewLinkResponse, bool, error) {
	return s.fn(ctx, req)
}
