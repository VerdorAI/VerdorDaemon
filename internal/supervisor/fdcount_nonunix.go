//go:build !unix

package supervisor

// ProcessOpenFileSoftLimit 在非 Unix 平台上返回 (0, false)。
func ProcessOpenFileSoftLimit() (uint64, bool) {
	return 0, false
}
