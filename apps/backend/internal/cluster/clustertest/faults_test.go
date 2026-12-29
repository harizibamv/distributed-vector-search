package clustertest

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"vectordb/internal/engine/shard"
	"vectordb/internal/vector"
)

func TestR8_ASlowShardMissesTheDeadline(t *testing.T) {
	t.Parallel()
	c := Start(t, 3, smallSegments)
	single, copies := c.Create(3, 1, vector.AckQuorum, nil), c.Create(1, 3, vector.AckQuorum, nil)
	for i := range 30 {
		for _, d := range []*vector.Collection{single, copies} {
			_, err := write(c, d, upsert(t, d, fmt.Sprintf("item-%d", i), make([]float32, 8)))
			require.NoError(t, err)
		}
	}
	c.Eventually("all replicas are equal", func() bool { return c.InSync(copies) })
	slow := c.Shard(single, 2).Members[0]
	c.Net.Slow(Client, slow, 2*time.Second)
	req := vector.SearchRequest{Vector: make([]float32, 8), K: 30, Ef: 30, Consistency: vector.Bounded, AllowPartial: true, Timeout: 400 * time.Millisecond}
	start := time.Now()
	res, err := c.Store.Search(context.Background(), single, req)
	require.NoError(t, err)
	require.Less(t, time.Since(start), 700*time.Millisecond)
	require.False(t, res.Complete())
	require.Equal(t, []vector.MissingShard{{Shard: 2, Reason: "deadline"}}, res.Missing)
	for range 6 { // with more copies, another one answers in time
		res, err = c.Store.Search(context.Background(), copies, req)
		require.NoError(t, err)
		require.True(t, res.Complete())
		require.Len(t, res.Hits, 30)
	}
}

func TestR1_APrimaryWithABrokenDiskIsReplaced(t *testing.T) {
	t.Parallel()
	var broken atomic.Value // the node whose disk fails
	broken.Store("")
	c := Start(t, 3, func(o *shard.Options) {
		smallSegments(o)
		o.WAL.Sync = func(f *os.File) error {
			if id, ok := broken.Load().(string); ok && id != "" && strings.Contains(f.Name(), string(filepath.Separator)+id+string(filepath.Separator)) {
				return errors.New("input/output error")
			}
			return f.Sync()
		}
	})
	def := c.Create(1, 3, vector.AckQuorum, nil)
	w := startWorkload(c, def, 3)
	w.progress(c, "healthy")
	old := c.Shard(def, 0)
	broken.Store(old.Primary)
	c.Eventually("another primary", func() bool {
		s := c.Shard(def, 0)
		return s.Primary != "" && s.Primary != old.Primary
	})
	w.progress(c, "with a broken disk")
	broken.Store("")
	c.Eventually("the disk works again", func() bool { return caughtUp(c, def, old.Primary) })
	w.check(t, c, def)
	c.Eventually("all replicas are equal", func() bool { return c.InSync(def) })
}

func TestDamagedReplicasAreRebuiltFromPeers(t *testing.T) {
	t.Parallel()
	c := Start(t, 3, smallSegments)
	def := c.Create(1, 3, vector.AckQuorum, nil)
	r := rand.New(rand.NewPCG(7, 8))
	for b := range 5 {
		var ops []shard.Op
		for i := range 300 {
			ops = append(ops, upsert(t, def, fmt.Sprintf("item-%d", b*300+i), randomVector(r, 8)))
		}
		_, err := write(c, def, ops...)
		require.NoError(t, err)
	}
	c.Eventually("all replicas are equal", func() bool { return c.InSync(def) })
	for n, pattern := range []string{"vectors", "*.log"} {
		id := c.Shard(def, 0).Members[n+1]
		before := c.Shard(def, 0).Instances[id]
		c.StopNode(id)
		damage(t, filepath.Join(c.Dir(id), "shards", def.ID, "0", "data"), pattern)
		c.StartNode(id)
		c.Eventually("a new instance replaces the damaged one: "+pattern, func() bool { return c.Shard(def, 0).Instances[id] != before })
		c.Eventually("all replicas are equal", func() bool { return c.InSync(def) })
	}
}

// damage flips one bit in the middle of the largest file that matches.
func damage(t *testing.T, dir, pattern string) {
	t.Helper()
	var name string
	var size int64
	require.NoError(t, filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		ok, err := filepath.Match(pattern, d.Name())
		if info, e := d.Info(); ok && e == nil && info.Size() > size {
			name, size = path, info.Size()
		}
		return err
	}))
	require.NotEmpty(t, name, "no file matches %s", pattern)
	b, err := os.ReadFile(name)
	require.NoError(t, err)
	b[len(b)/2] ^= 4
	require.NoError(t, os.WriteFile(name, b, 0o600))
}
