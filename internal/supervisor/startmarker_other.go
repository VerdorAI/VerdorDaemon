//go:build unix && !darwin && !linux

package supervisor

func readProcessStartMarker(pid int) string {
	return readLegacyPSLStartMarker(pid)
}
