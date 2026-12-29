package clustertest

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"vectordb/internal/cluster/metadata"
	"vectordb/internal/cluster/rpc"
	"vectordb/internal/engine/planner"
	"vectordb/internal/engine/schema"
	"vectordb/internal/engine/shard"
	"vectordb/internal/vector"
	pb "vectordb/proto/cluster/v1"
)

func randomVector(r *rand.Rand, dim int) []float32 {
	v := make([]float32, dim)
	for i := range v {
		v[i] = float32(r.NormFloat64())
	}
	return v
}

func upsert(t testing.TB, def *vector.Collection, id string, v []float32) shard.Op {
	t.Helper()
	o, err := def.ShardOptions()
	require.NoError(t, err)
	a, err := o.Schema.ParseAttrs(def.Tenant, nil)
	require.NoError(t, err)
	return shard.Op{Type: shard.OpUpsert, ID: id, Vector: v, Attrs: a}
}

func write(c *Cluster, def *vector.Collection, ops ...shard.Op) (*vector.WriteResult, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for {
		res, err := c.Store.Write(ctx, def, ops)
		if err != nil {
			return nil, err
		}
		all := error(nil)
		for _, i := range res.Items {
			if !errors.Is(all, i.Err) {
				all = errors.Join(all, i.Err)
			}
		}
		// Tiny memtables fill quickly. A client that is told to slow down sends the batch again.
		if !errors.Is(all, vector.ErrOverloaded) || ctx.Err() != nil {
			return res, all
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func smallSegments(o *shard.Options) { o.MemtableRows, o.MinGraphRows = 200, 100 }

func TestR5_DistributedExactSearchEqualsOneNode(t *testing.T) {
	t.Parallel()
	c := Start(t, 3, smallSegments)
	one, many := c.Create(1, 1, vector.AckQuorum, nil), c.Create(5, 3, vector.AckQuorum, nil)
	r := rand.New(rand.NewPCG(1, 2))
	for b := range 10 {
		var a1, a2 []shard.Op
		for i := range 200 {
			v := randomVector(r, 8)
			if i%10 == 0 { // equal distances must be ordered by ID everywhere
				v = make([]float32, 8)
			}
			id := fmt.Sprintf("item-%d", b*200+i)
			a1, a2 = append(a1, upsert(t, one, id, v)), append(a2, upsert(t, many, id, append([]float32(nil), v...)))
		}
		_, err := write(c, one, a1...)
		require.NoError(t, err)
		_, err = write(c, many, a2...)
		require.NoError(t, err)
	}
	for q := range 30 {
		req := vector.SearchRequest{Vector: randomVector(r, 8), K: 50, Ef: 50, Strategy: planner.Exact, Consistency: vector.Primary}
		if q == 0 {
			req.Vector = make([]float32, 8)
		}
		want, err := c.Store.Search(context.Background(), one, req)
		require.NoError(t, err)
		got, err := c.Store.Search(context.Background(), many, req)
		require.NoError(t, err)
		require.Len(t, want.Hits, 50)
		require.Equal(t, want.Hits, got.Hits)
		require.True(t, got.Complete())
	}
}

// workload writes and deletes items all the time and remembers what was acknowledged.
type workload struct {
	mu    sync.Mutex
	acked map[string]float32 // the value of each item; NaN means deleted
	maybe map[string][]float32
	stop  chan struct{}
	wg    sync.WaitGroup
	n     int
	gap   time.Duration // the longest time without an acknowledged write
	last  time.Time
}

func startWorkload(c *Cluster, def *vector.Collection, writers int) *workload {
	w := &workload{acked: map[string]float32{}, maybe: map[string][]float32{}, stop: make(chan struct{}), last: time.Now()}
	for i := range writers {
		w.wg.Go(func() {
			for n := 0; ; n++ {
				select {
				case <-w.stop:
					return
				default:
				}
				id, value := fmt.Sprintf("w%d-%d", i, n%50), float32(n+1)
				op := shard.Op{Type: shard.OpDelete, ID: id}
				if n%7 == 6 {
					value = float32(math.NaN())
				} else {
					op = upsert(c.T, def, id, []float32{value, 0, 0, 0, 0, 0, 0, 0})
				}
				_, err := write(c, def, op)
				w.mu.Lock()
				switch {
				case err == nil:
					w.acked[id], w.maybe[id] = value, nil
					w.gap, w.last, w.n = max(w.gap, time.Since(w.last)), time.Now(), w.n+1
				case errors.Is(err, vector.ErrUnknownOutcome) || errors.Is(err, context.DeadlineExceeded):
					w.maybe[id] = append(w.maybe[id], value)
				}
				w.mu.Unlock()
			}
		})
	}
	return w
}

func (w *workload) count() int { w.mu.Lock(); defer w.mu.Unlock(); return w.n }

func same(a, b float32) bool { return a == b || (a != a && b != b) }

// check stops the writers and compares every item with what was acknowledged.
func (w *workload) check(t *testing.T, c *Cluster, def *vector.Collection) {
	t.Helper()
	close(w.stop)
	w.wg.Wait()
	for id, want := range w.acked {
		var it *vector.Item
		c.Eventually("reading from the primary", func() bool {
			var err error
			it, err = c.Store.Get(context.Background(), def, id, vector.Primary, nil)
			return err == nil
		})
		got := float32(math.NaN())
		if it != nil {
			got = it.Vector[0]
		}
		ok := same(got, want)
		for _, m := range w.maybe[id] { // writes without an answer, sent after the acknowledged one
			ok = ok || same(got, m)
		}
		require.True(t, ok, "%s is %v, but %v was acknowledged (and %v had no answer)", id, got, want, w.maybe[id])
	}
	t.Logf("%d acknowledged writes, longest gap %v", w.n, w.gap.Round(time.Millisecond))
}

func (w *workload) progress(c *Cluster, what string) {
	from := w.count()
	c.Eventually("writes continue: "+what, func() bool { return w.count() > from+20 })
}

func TestR1_AcknowledgedWritesSurviveEveryNode(t *testing.T) {
	t.Parallel()
	c := Start(t, 3, smallSegments)
	def := c.Create(2, 3, vector.AckQuorum, nil)
	w := startWorkload(c, def, 4)
	w.progress(c, "healthy")
	for _, id := range c.IDs {
		c.StopNode(id)
		w.progress(c, id+" is down")
		c.StartNode(id)
		c.Eventually(id+" catches up", func() bool { return c.InSync(def) || caughtUp(c, def, id) })
	}
	w.check(t, c, def)
	c.Eventually("all replicas are equal", func() bool { return c.InSync(def) })
}

// caughtUp reports whether a node's replicas follow the current primaries while writes go on.
func caughtUp(c *Cluster, def *vector.Collection, id string) bool {
	st, err := c.Store.Status(context.Background())
	if err != nil {
		return false
	}
	for _, s := range st.Shards {
		for _, r := range s.Replicas {
			if s.Collection == def.ID && r.Node == id && ((r.State != "follower" && r.State != "primary") || r.Lag > 100 || s.Primary == "") {
				return false
			}
		}
	}
	return true
}

func TestR3_AnIsolatedPrimaryCannotCommit(t *testing.T) {
	t.Parallel()
	c := Start(t, 3, smallSegments)
	def := c.Create(1, 3, vector.AckQuorum, nil)
	w := startWorkload(c, def, 2)
	w.progress(c, "healthy")
	old := c.Shard(def, 0)
	for _, id := range c.IDs {
		if id != old.Primary {
			c.Net.Cut(old.Primary, id) // clients still reach it
		}
	}
	creds, err := rpc.LoadTLS(filepath.Join(c.Certs, Client))
	require.NoError(t, err)
	pool := rpc.NewPool(creds, nil)
	defer pool.Close()
	cl, err := pool.Shards(c.Address(old.Primary))
	require.NoError(t, err)
	op := upsert(t, def, "forked", make([]float32, 8))
	req := &pb.WriteRequest{
		Ref: &pb.ShardRef{Collection: def.ID, Tenant: def.Tenant}, Ops: []*pb.Op{{Type: uint32(op.Type), Payload: op.Encode()}},
	}
	forked := make(chan int)
	stop := make(chan struct{})
	go func() {
		acked := 0
		for {
			select {
			case <-stop:
				forked <- acked
				return
			default:
			}
			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			if _, err := cl.Write(ctx, req); err == nil {
				acked++
			}
			cancel()
		}
	}()
	c.Eventually("another primary", func() bool {
		s := c.Shard(def, 0)
		return s.Epoch > old.Epoch && s.Primary != "" && s.Primary != old.Primary
	})
	w.progress(c, "new primary")
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, err = cl.Search(ctx, &pb.SearchRequest{
		Ref: req.GetRef(), Vector: make([]float32, 8), K: 1, Ef: 10, Consistency: pb.Consistency_CONSISTENCY_PRIMARY,
	})
	require.Equal(t, codes.FailedPrecondition, status.Code(err), "without a lease it may not answer as the primary")
	close(stop)
	require.Zero(t, <-forked, "the old primary acknowledged a write alone")
	c.Net.Heal()
	c.Eventually("the old primary follows", func() bool { return caughtUp(c, def, old.Primary) })
	w.check(t, c, def)
	c.Eventually("all replicas are equal", func() bool { return c.InSync(def) })
}

func TestR8_MissingShardsAreReported(t *testing.T) {
	t.Parallel()
	c := Start(t, 3, smallSegments)
	def := c.Create(3, 1, vector.AckQuorum, nil)
	var ops []shard.Op
	r := rand.New(rand.NewPCG(3, 4))
	for i := range 300 {
		ops = append(ops, upsert(t, def, fmt.Sprintf("item-%d", i), randomVector(r, 8)))
	}
	_, err := write(c, def, ops...)
	require.NoError(t, err)
	req := vector.SearchRequest{Vector: make([]float32, 8), K: 100, Ef: 100, Consistency: vector.Bounded, AllowPartial: true, Timeout: 500 * time.Millisecond}
	full, err := c.Store.Search(context.Background(), def, req)
	require.NoError(t, err)
	require.True(t, full.Complete())
	require.Len(t, full.Hits, 100)

	lost := 1
	c.Net.Cut(Client, c.Shard(def, lost).Members[0])
	start := time.Now()
	part, err := c.Store.Search(context.Background(), def, req)
	require.NoError(t, err)
	require.False(t, part.Complete())
	require.Less(t, time.Since(start), time.Second)
	require.Len(t, part.Missing, 1)
	require.Equal(t, lost, part.Missing[0].Shard)
	require.Equal(t, 3, part.Total)
	require.NotEmpty(t, part.Hits)
	for _, h := range part.Hits {
		require.NotEqual(t, lost, shardOf(h.ID, 3))
	}
	req.AllowPartial = false
	_, err = c.Store.Search(context.Background(), def, req)
	require.ErrorIs(t, err, vector.ErrUnavailable)
}

func TestR7_R9_NodesCheckRequestsThemselves(t *testing.T) {
	t.Parallel()
	c := Start(t, 1, smallSegments)
	def := c.Create(1, 1, vector.AckQuorum, func(d *vector.Collection) { d.Fields = []schema.Field{{Name: "city", Kind: schema.Keyword}} })
	_, err := write(c, def, upsert(t, def, "1", make([]float32, 8)))
	require.NoError(t, err)
	creds, err := rpc.LoadTLS(filepath.Join(c.Certs, Client))
	require.NoError(t, err)
	pool := rpc.NewPool(creds, nil)
	defer pool.Close()
	ctx, cancel := context.WithTimeout(context.Background(), Patience)
	defer cancel()
	cl, err := pool.Shards(c.Address("n1"))
	require.NoError(t, err)
	mine := &pb.ShardRef{Collection: def.ID, Tenant: def.Tenant}
	other := &pb.ShardRef{Collection: def.ID, Tenant: uuid.NewString()}
	search := func(ref *pb.ShardRef, filter string) (*pb.SearchResponse, error) {
		return cl.Search(ctx, &pb.SearchRequest{Ref: ref, Vector: make([]float32, 8), K: 1, Ef: 10, Filter: []byte(filter), Consistency: pb.Consistency_CONSISTENCY_BOUNDED})
	}
	res, err := search(mine, "")
	require.NoError(t, err)
	require.Len(t, res.GetHits(), 1)
	_, err = search(other, "")
	require.Equal(t, codes.NotFound, status.Code(err))
	_, err = search(mine, `{"field":"tenant_id","eq":"x"}`)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	_, err = cl.Get(ctx, &pb.GetRequest{Ref: other, Id: "1", Consistency: pb.Consistency_CONSISTENCY_BOUNDED})
	require.Equal(t, codes.NotFound, status.Code(err))

	send := func(ref *pb.ShardRef, op shard.Op) codes.Code {
		_, err := cl.Write(ctx, &pb.WriteRequest{Ref: ref, Ops: []*pb.Op{{Type: uint32(op.Type), Payload: op.Encode()}}})
		return status.Code(err)
	}
	require.Equal(t, codes.NotFound, send(other, shard.Op{Type: shard.OpDelete, ID: "1"}))
	foreign := *def
	foreign.Tenant = uuid.NewString()
	require.Equal(t, codes.NotFound, send(mine, upsert(t, &foreign, "2", make([]float32, 8))), "an item labelled with another tenant")
	for name, v := range map[string][]float32{
		"short": make([]float32, 7), "long": make([]float32, 9), "NaN": {float32(math.NaN()), 0, 0, 0, 0, 0, 0, 0}, "Inf": {float32(math.Inf(1)), 0, 0, 0, 0, 0, 0, 0},
	} {
		require.Equal(t, codes.InvalidArgument, send(mine, upsert(t, def, "3", v)), name)
	}

	// The API's certificate must not be able to act as a node.
	require.Equal(t, codes.PermissionDenied, status.Code(pool.Join(ctx, c.Address("n1"), &metadata.Node{ID: "evil"})))
	_, err = pool.ApplyChange(ctx, c.Address("n1"), &metadata.Command{Type: metadata.CmdBeginElection, Collection: def.ID, Epoch: 1}, false)
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	tr := rpc.Transport{Pool: pool, Address: c.Address}
	_, err = tr.AcceptEpoch(ctx, "n1", keyOf(def, 0), 99)
	require.Equal(t, codes.PermissionDenied, status.Code(err))
}

func TestAReplicaThatLostItsDiskIsRebuilt(t *testing.T) {
	t.Parallel()
	c := Start(t, 3, smallSegments)
	def := c.Create(1, 3, vector.AckQuorum, nil)
	w := startWorkload(c, def, 2)
	w.progress(c, "healthy")
	id := c.Shard(def, 0).Members[1]
	before := c.Shard(def, 0).Instances[id]
	c.StopNode(id)
	require.NoError(t, os.RemoveAll(filepath.Join(c.Dir(id), "shards")))
	c.StartNode(id)
	c.Eventually("a new instance", func() bool { return c.Shard(def, 0).Instances[id] != before })
	c.Eventually("the replica counts again", func() bool { s := c.Shard(def, 0); return s.Counts(id) && caughtUp(c, def, id) })
	w.check(t, c, def)
	c.Eventually("all replicas are equal", func() bool { return c.InSync(def) })
}

func TestR1_AMoveKeepsEveryWrite(t *testing.T) {
	t.Parallel()
	c := Start(t, 4, func(o *shard.Options) { smallSegments(o); o.MaxLogBytes = 1 }) // the newcomer needs a snapshot
	def := c.Create(1, 3, vector.AckQuorum, nil)
	r := rand.New(rand.NewPCG(5, 6))
	for b := range 5 {
		var ops []shard.Op
		for i := range 400 {
			ops = append(ops, upsert(t, def, fmt.Sprintf("base-%d", b*400+i), randomVector(r, 8)))
		}
		_, err := write(c, def, ops...)
		require.NoError(t, err)
	}
	w := startWorkload(c, def, 3)
	w.progress(c, "healthy")
	s := c.Shard(def, 0)
	var to string
	for _, id := range c.IDs {
		if !s.Holds(id) {
			to = id
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), Patience)
	defer cancel()
	m := vector.ShardMove{Collection: def.ID, From: s.Primary, To: to}
	require.NoError(t, c.Store.MoveShard(ctx, m))
	require.NoError(t, c.Store.MoveShard(ctx, m), "repeating a finished move does nothing")
	w.progress(c, "after the move")
	w.check(t, c, def)
	after := c.Shard(def, 0)
	require.Len(t, after.Members, 3)
	require.True(t, after.Holds(to))
	require.False(t, after.Holds(m.From))
	c.Eventually("all replicas are equal", func() bool { return c.InSync(def) })
	c.Eventually("the old copy is deleted", func() bool {
		_, err := os.Stat(filepath.Join(c.Dir(m.From), "shards", def.ID))
		return os.IsNotExist(err)
	})
	it, err := c.Store.Get(context.Background(), def, "base-7", vector.Primary, nil)
	require.NoError(t, err)
	require.NotNil(t, it)
}

func TestSessionReadsAndStaleReads(t *testing.T) {
	t.Parallel()
	c := Start(t, 3, smallSegments)
	def := c.Create(1, 3, vector.AckQuorum, nil)
	for i := range 100 {
		id := fmt.Sprintf("item-%d", i)
		res, err := write(c, def, upsert(t, def, id, make([]float32, 8)))
		require.NoError(t, err)
		it, err := c.Store.Get(context.Background(), def, id, vector.Session, res.LSNs)
		require.NoError(t, err)
		require.NotNil(t, it, "a session sees its own writes on every replica")
	}
	_, err := c.Store.Get(context.Background(), def, "item-1", vector.Session, map[int]uint64{0: 1 << 40})
	require.ErrorIs(t, err, vector.ErrStaleSession)

	s := c.Shard(def, 0)
	for _, id := range s.Members[1:] {
		c.StopNode(id) // no quorum remains
	}
	req := vector.SearchRequest{Vector: make([]float32, 8), K: 100, Ef: 100, Consistency: vector.Bounded}
	c.Eventually("reads continue and say that they may be old", func() bool {
		res, err := c.Store.Search(context.Background(), def, req)
		return err == nil && res.Stale && len(res.Hits) == 100
	})
	req.Consistency = vector.Primary
	_, err = c.Store.Search(context.Background(), def, req)
	require.ErrorIs(t, err, vector.ErrUnavailable)
}

func TestDropAndFullRestart(t *testing.T) {
	t.Parallel()
	c := Start(t, 3, smallSegments)
	keep, drop := c.Create(2, 3, vector.AckAll, nil), c.Create(2, 3, vector.AckQuorum, nil)
	for i := range 20 {
		for _, d := range []*vector.Collection{keep, drop} {
			_, err := write(c, d, upsert(t, d, fmt.Sprintf("item-%d", i), make([]float32, 8)))
			require.NoError(t, err)
		}
	}
	c.StopNode("n3") // it will learn about the deletion after its restart
	require.NoError(t, c.Store.Drop(context.Background(), drop.ID))
	require.NoError(t, c.Store.Drop(context.Background(), drop.ID))
	require.ErrorIs(t, c.Store.Create(context.Background(), *drop), vector.ErrInvalid)
	c.StopNode("n1")
	c.StopNode("n2")
	for _, id := range c.IDs {
		c.StartNode(id)
	}
	c.Eventually("the collection is back", func() bool { return c.InSync(keep) })
	for i := range 20 {
		it, err := c.Store.Get(context.Background(), keep, fmt.Sprintf("item-%d", i), vector.Primary, nil)
		require.NoError(t, err)
		require.NotNil(t, it)
	}
	for _, id := range c.IDs {
		c.Eventually("files are deleted on "+id, func() bool {
			dirs, err := os.ReadDir(filepath.Join(c.Dir(id), "shards", drop.ID))
			return os.IsNotExist(err) || (err == nil && len(dirs) == 0)
		})
	}
	_, err := write(c, drop, upsert(t, drop, "x", make([]float32, 8)))
	require.ErrorIs(t, err, vector.ErrNotFound)
}
