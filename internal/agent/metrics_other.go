//go:build !linux

package agent

func processMemoryBytes() uint64 {
	return goResidentMemoryBytes()
}
