package blockfile

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRoundTrip(t *testing.T) {
	for _, n := range []int{0, 1, 63, blockSize - 1, blockSize, blockSize + 1, 3*blockSize + 7} {
		path := filepath.Join(t.TempDir(), "f")
		data := bytes.Repeat([]byte("dosa"), n/4+1)[:n]
		require.NoError(t, WriteBytes(path, 3, data))
		got, err := Read(path, 3)
		require.NoError(t, err)
		require.True(t, bytes.Equal(data, got))
		m, err := Map(path, 3)
		require.NoError(t, err)
		require.True(t, bytes.Equal(data, m.Data))
		require.NoError(t, m.Close())
		_, err = Read(path, 4)
		require.ErrorIs(t, err, ErrCorrupt)
	}
}

func TestEveryBitFlipAndCutIsDetected(t *testing.T) {
	path := filepath.Join(t.TempDir(), "f")
	require.NoError(t, WriteBytes(path, 1, []byte("some segment data")))
	b, err := os.ReadFile(path)
	require.NoError(t, err)
	for i := range len(b) * 8 {
		c := bytes.Clone(b)
		c[i/8] ^= 1 << (i % 8)
		_, err := check(c, 1)
		require.ErrorIs(t, err, ErrCorrupt, "bit %d", i)
	}
	for n := range b {
		_, err := check(b[:n], 1)
		require.ErrorIs(t, err, ErrCorrupt, "cut %d", n)
	}
}

func FuzzCheck(f *testing.F) {
	f.Add(header(1, 0))
	f.Fuzz(func(_ *testing.T, b []byte) { _, _ = check(b, 1) })
}
