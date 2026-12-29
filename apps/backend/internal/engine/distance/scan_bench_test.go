package distance

import "testing"

// BenchmarkScan reads vectors that do not fit in the CPU's caches, as a memtable scan does.
func BenchmarkScan(b *testing.B) {
	const dim, rows = 384, 64 << 10
	data := make([]float32, dim*rows)
	for i := range data {
		data[i] = float32(i % 7)
	}
	f, q := Cosine.Func(), data[:dim]
	b.SetBytes(dim * 4)
	var sum float32
	i := 0
	for b.Loop() {
		sum += f(q, data[i*dim:(i+1)*dim])
		i = (i + 1) % rows
	}
	if sum == 0 {
		b.Fatal(sum)
	}
}
