//go:build !unix

package background

// ==============================
// 非 Unix 平台信号提取兜底实现
// ==============================

func extractProcessSignal(_ error) string {
	return ""
}
