//go:build amd64 && !purego

package distance

import "golang.org/x/sys/cpu"

func init() { //nolint:gochecknoinits // the kernel must be chosen before any use
	if cpu.X86.HasAVX2 && cpu.X86.HasFMA {
		dotKernel = func(a, b []float32) float32 { return dotAVX2(a, b[:len(a)]) }
		l2Kernel = func(a, b []float32) float32 { return l2AVX2(a, b[:len(a)]) }
		kernelName = "avx2-fma"
	}
}

// Both functions read len(a) values from each slice. The wrappers above check b's length.

//go:noescape
func dotAVX2(a, b []float32) float32

//go:noescape
func l2AVX2(a, b []float32) float32
