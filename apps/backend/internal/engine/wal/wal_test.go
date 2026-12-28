package wal

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func rec(epoch, lsn uint64, payload string) Record {
	return Record{Pos: Pos{Epoch: epoch, LSN: lsn}, Type: 1, Payload: []byte(payload)}
}

func open(t testing.TB, dir string, o Options) *Log {
	t.Helper()
	l, err := Open(dir, o)
	require.NoError(t, err)
	t.Cleanup(func() { _ = l.Close() })
	return l
}

func readAll(t testing.TB, l *Log) []Record {
	t.Helper()
	var out []Record
	for next := l.First(); next <= l.Last().LSN; {
		recs, err := l.Read(next, 100)
		require.NoError(t, err)
		require.NotEmpty(t, recs)
		out = append(out, recs...)
		next = recs[len(recs)-1].LSN + 1
	}
	return out
}

// The exhaustive tests simulate the crash by editing the file, so a real fsync would only cost time.
var noSync = Options{Sync: func(*os.File) error { return nil }}

// eachParallel runs f for 0 to n-1 on all CPUs, each with its own empty directory.
func eachParallel(t *testing.T, n int, f func(t *testing.T, i int, dir string)) {
	workers := runtime.GOMAXPROCS(0)
	t.Run("cases", func(t *testing.T) {
		for w := range workers {
			t.Run(strconv.Itoa(w), func(t *testing.T) {
				t.Parallel()
				root := t.TempDir()
				for i := w; i < n; i += workers {
					dir := filepath.Join(root, strconv.Itoa(i))
					require.NoError(t, os.Mkdir(dir, 0o700))
					f(t, i, dir)
				}
			})
		}
	})
}

func TestAppendReopenRead(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	l := open(t, dir, Options{FileSize: 200})
	var want []Record
	for i := uint64(1); i <= 50; i++ {
		want = append(want, rec(1+i/20, i, fmt.Sprintf("payload-%d", i)))
		require.NoError(t, l.AppendSync(want[len(want)-1:]))
	}
	require.Equal(t, want, readAll(t, l))
	require.NoError(t, l.Close())

	l = open(t, dir, Options{FileSize: 200})
	require.Equal(t, want, readAll(t, l))
	require.Equal(t, uint64(50), l.Durable())
	for _, r := range want {
		e, ok := l.EpochAt(r.LSN)
		require.True(t, ok)
		require.Equal(t, r.Epoch, e)
	}
	files, _ := filepath.Glob(filepath.Join(dir, "*.log"))
	require.Greater(t, len(files), 5, "the log must roll")
}

func TestGroupCommitSharesFsync(t *testing.T) {
	t.Parallel()
	syncs, opened := 0, false
	block := make(chan struct{})
	l := open(t, t.TempDir(), Options{Sync: func(f *os.File) error {
		if opened {
			syncs++
			<-block
		}
		return f.Sync()
	}})
	opened = true
	var wg sync.WaitGroup
	for i := uint64(1); i <= 100; i++ {
		wg.Add(1)
		require.NoError(t, l.Append([]Record{rec(1, i, "x")}, func(err error) { defer wg.Done(); require.NoError(t, err) }))
	}
	require.Zero(t, l.Durable(), "nothing is durable before fsync returns")
	close(block)
	wg.Wait()
	require.LessOrEqual(t, syncs, 2)
	require.Equal(t, uint64(100), l.Durable())
}

func TestR2_CrashAtEveryByteKeepsAcknowledgedRecords(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	l := open(t, dir, Options{})
	var want []Record
	var ends []int64
	path := filepath.Join(dir, l.files[0].name)
	for i := uint64(1); i <= 6; i++ {
		want = append(want, rec(3, i, fmt.Sprintf("dish %d %s", i, bytes.Repeat([]byte{byte(i)}, int(i)*7))))
		require.NoError(t, l.AppendSync(want[i-1:]))
		st, err := os.Stat(path)
		require.NoError(t, err)
		ends = append(ends, st.Size())
	}
	require.NoError(t, l.Close())
	full, err := os.ReadFile(path)
	require.NoError(t, err)

	eachParallel(t, len(full)+1, func(t *testing.T, i int, d string) {
		cut := int64(i)
		require.NoError(t, os.WriteFile(filepath.Join(d, filepath.Base(path)), full[:cut], 0o600))
		// A record was acknowledged only if all of its bytes were synced before the crash.
		acked := 0
		for _, e := range ends {
			if e <= cut {
				acked++
			}
		}
		r, err := Open(d, noSync)
		require.NoError(t, err, "cut at %d", cut)
		got := readAll(t, r)
		require.Len(t, got, acked, "cut at %d", cut)
		require.Equal(t, want[:acked], append([]Record{}, got...))
		// The log must accept new records after the repair and keep them.
		next := rec(4, uint64(acked)+1, "after")
		require.NoError(t, r.AppendSync([]Record{next}))
		require.NoError(t, r.Close())
		r, err = Open(d, noSync)
		require.NoError(t, err)
		require.Equal(t, next, readAll(t, r)[acked])
		require.NoError(t, r.Close())
	})
}

func TestR2_BitFlipsNeverPassSilently(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	l := open(t, dir, Options{})
	var want []Record
	for i := uint64(1); i <= 5; i++ {
		want = append(want, rec(1, i, fmt.Sprintf("record-%d", i)))
	}
	require.NoError(t, l.AppendSync(want))
	path := filepath.Join(dir, l.files[0].name)
	lastStart := l.files[0].offsets[4]
	require.NoError(t, l.Close())
	full, err := os.ReadFile(path)
	require.NoError(t, err)

	eachParallel(t, len(full)*8, func(t *testing.T, n int, d string) {
		i, bit := n/8, n%8
		b := bytes.Clone(full)
		b[i] ^= 1 << bit
		require.NoError(t, os.WriteFile(filepath.Join(d, filepath.Base(path)), b, 0o600))
		r, err := Open(d, noSync)
		if int64(i) < lastStart {
			require.ErrorIs(t, err, ErrCorrupt, "byte %d bit %d", i, bit)
			return
		}
		// Damage in the very last record looks like a torn write: it is dropped and reported.
		require.NoError(t, err)
		require.Equal(t, want[:4], readAll(t, r))
		require.Positive(t, r.TornBytes())
		require.NoError(t, r.Close())
	})
}

func TestR2_DamageInAnEarlierFileIsCorruption(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	l := open(t, dir, Options{FileSize: 100})
	for i := uint64(1); i <= 20; i++ {
		require.NoError(t, l.AppendSync([]Record{rec(1, i, "0123456789")}))
	}
	first := filepath.Join(dir, l.files[0].name)
	middle := filepath.Join(dir, l.files[2].name)
	require.NoError(t, l.Close())

	st, err := os.Stat(first)
	require.NoError(t, err)
	require.NoError(t, os.Truncate(first, st.Size()-3))
	_, err = Open(dir, Options{})
	require.ErrorIs(t, err, ErrCorrupt)

	require.NoError(t, os.Remove(middle))
	_, err = Open(dir, Options{})
	require.ErrorIs(t, err, ErrCorrupt, "a missing file is a gap")
}

func TestFsyncErrorStopsTheLog(t *testing.T) {
	t.Parallel()
	fail := false
	l := open(t, t.TempDir(), Options{Sync: func(f *os.File) error {
		if fail {
			return errors.New("disk on fire")
		}
		return f.Sync()
	}})
	require.NoError(t, l.AppendSync([]Record{rec(1, 1, "a")}))
	fail = true
	require.ErrorIs(t, l.AppendSync([]Record{rec(1, 2, "b")}), ErrFailed)
	fail = false
	require.ErrorIs(t, l.AppendSync([]Record{rec(1, 3, "c")}), ErrFailed, "retrying fsync is unsafe")
	require.Equal(t, uint64(1), l.Durable())
}

func TestTruncateAfterReplacesTail(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	l := open(t, dir, Options{FileSize: 150})
	for i := uint64(1); i <= 20; i++ {
		require.NoError(t, l.AppendSync([]Record{rec(1, i, "old")}))
	}
	require.NoError(t, l.TruncateAfter(7))
	require.Equal(t, Pos{Epoch: 1, LSN: 7}, l.Last())
	require.NoError(t, l.AppendSync([]Record{rec(2, 8, "new")}))
	require.NoError(t, l.Close())
	l = open(t, dir, Options{FileSize: 150})
	got := readAll(t, l)
	require.Len(t, got, 8)
	require.Equal(t, rec(2, 8, "new"), got[7])
	e, _ := l.EpochAt(8)
	require.Equal(t, uint64(2), e)
}

func TestTruncateBeforeKeepsNeededRecords(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	l := open(t, dir, Options{FileSize: 150})
	for i := uint64(1); i <= 40; i++ {
		require.NoError(t, l.AppendSync([]Record{rec(1, i, "x")}))
	}
	require.NoError(t, l.TruncateBefore(25))
	require.Greater(t, l.First(), uint64(1))
	require.LessOrEqual(t, l.First(), uint64(26))
	_, err := l.Read(1, 1000)
	require.ErrorIs(t, err, ErrCompacted)
	first := l.First()
	e, ok := l.EpochAt(first - 1)
	require.True(t, ok, "the position before the first record stays known, for the consistency check")
	require.Equal(t, uint64(1), e)
	require.NoError(t, l.Close())
	l = open(t, dir, Options{FileSize: 150})
	require.Equal(t, first, l.First())
	require.Equal(t, uint64(40), l.Last().LSN)
}

func TestResetStartsAtGivenPosition(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	l := open(t, dir, Options{})
	require.NoError(t, l.AppendSync([]Record{rec(1, 1, "x")}))
	require.NoError(t, l.Reset(Pos{Epoch: 5, LSN: 100}))
	require.Equal(t, uint64(101), l.First())
	require.NoError(t, l.AppendSync([]Record{rec(5, 101, "y")}))
	require.NoError(t, l.Close())
	l = open(t, dir, Options{})
	require.Equal(t, []Record{rec(5, 101, "y")}, readAll(t, l))
}

func TestRejectsGapsAndOversizedRecords(t *testing.T) {
	t.Parallel()
	l := open(t, t.TempDir(), Options{})
	require.ErrorIs(t, l.AppendSync([]Record{rec(1, 2, "gap")}), ErrOrder)
	require.ErrorIs(t, l.AppendSync([]Record{{Pos: Pos{1, 1}, Payload: make([]byte, MaxPayload+1)}}), ErrTooLarge)
	require.NoError(t, l.AppendSync([]Record{rec(2, 1, "ok")}))
	require.ErrorIs(t, l.AppendSync([]Record{rec(1, 2, "older epoch")}), ErrOrder)
}

func FuzzOpen(f *testing.F) {
	dir := f.TempDir()
	l, err := Open(dir, Options{})
	require.NoError(f, err)
	require.NoError(f, l.AppendSync([]Record{rec(1, 1, "a"), rec(1, 2, "bb")}))
	name := l.files[0].name
	require.NoError(f, l.Close())
	b, err := os.ReadFile(filepath.Join(dir, name))
	require.NoError(f, err)
	f.Add(b)
	f.Add(b[:len(b)-1])
	f.Fuzz(func(t *testing.T, b []byte) {
		d := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(d, name), b, 0o600))
		l, err := Open(d, Options{})
		if err != nil {
			require.ErrorIs(t, err, ErrCorrupt)
			return
		}
		readAll(t, l)
		require.NoError(t, l.Close())
	})
}

func BenchmarkAppendSync(b *testing.B) {
	l := open(b, b.TempDir(), Options{})
	payload := make([]byte, 1750)
	for i := uint64(1); b.Loop(); i++ {
		if err := l.AppendSync([]Record{{Pos: Pos{1, i}, Type: 1, Payload: payload}}); err != nil {
			b.Fatal(err)
		}
	}
}

// Whatever decodes must encode back to the same bytes, and nothing may panic.
func FuzzDecode(f *testing.F) {
	f.Add(appendRecord(nil, rec(1, 2, "payload")))
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, b []byte) {
		validRecordAfter(b, 0)
		if r, n, ok := decode(b); ok && !bytes.Equal(appendRecord(nil, r), b[:n]) {
			t.Fatal("decode and encode disagree")
		}
	})
}
