// Package coordinator spreads requests over the shards of a collection and merges the answers. API and worker
// processes each have one. It keeps no state that matters: only a copy of the shard map.
package coordinator

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cespare/xxhash/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/rs/zerolog"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"vectordb/internal/cluster/metadata"
	"vectordb/internal/cluster/replication"
	"vectordb/internal/cluster/rpc"
	"vectordb/internal/config"
	"vectordb/internal/engine/shard"
	"vectordb/internal/vector"
	pb "vectordb/proto/cluster/v1"
)

const (
	callTimeout  = 2 * time.Second
	retryPause   = 50 * time.Millisecond
	watchPause   = 200 * time.Millisecond
	countEvery   = 5 * time.Second
	pollEvery    = 100 * time.Millisecond
	mergeReserve = 10 * time.Millisecond // kept back from the search deadline for merging and answering
	maxReserve   = 10                    // but at most this part of it
)

// Coordinator implements vector.Store.
type Coordinator struct {
	c    config.Cluster
	seed map[string]string
	pool *rpc.Pool
	log  zerolog.Logger
	m    metrics

	cancel context.CancelFunc
	wg     sync.WaitGroup
	next   atomic.Uint64 // spreads reads over replicas

	mu      sync.RWMutex
	state   *metadata.State
	changed chan struct{}
	items   map[string]int64
}

var _ vector.Store = (*Coordinator)(nil)

// New connects to the cluster in the background. dial is nil except in tests; reg may be nil.
func New(c config.Cluster, dial rpc.Dialer, reg prometheus.Registerer, log zerolog.Logger) (*Coordinator, error) {
	seed, err := config.Pairs(c.Nodes)
	if err != nil {
		return nil, err
	}
	if len(seed) == 0 {
		return nil, errors.New("coordinator: cluster.nodes is empty")
	}
	creds, err := rpc.LoadTLS(c.CertDir)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	o := &Coordinator{
		c: c, seed: seed, pool: rpc.NewPool(creds, dial), log: log, m: newMetrics(reg), cancel: cancel,
		state: metadata.NewState(), changed: make(chan struct{}), items: map[string]int64{},
	}
	for id := range seed { // follow several nodes, because one alone may be cut off from the others
		o.wg.Go(func() { o.watch(ctx, id) })
	}
	o.wg.Go(func() { o.count(ctx) })
	return o, nil
}

type metrics struct{ hedges, stale, incomplete, writeRetries prometheus.Counter }

func newMetrics(reg prometheus.Registerer) metrics {
	f := promauto.With(reg)
	counter := func(name, help string) prometheus.Counter {
		return f.NewCounter(prometheus.CounterOpts{Namespace: "vectordb", Subsystem: "coordinator", Name: name, Help: help})
	}
	return metrics{
		hedges:       counter("hedged_reads_total", "Reads sent to a second replica because the first was slow."),
		stale:        counter("stale_searches_total", "Searches answered by replicas that may be behind."),
		incomplete:   counter("incomplete_searches_total", "Searches in which at least one shard did not answer."),
		writeRetries: counter("write_failures_total", "Attempts to write to a primary that failed."),
	}
}

// Close stops the coordinator.
func (o *Coordinator) Close() {
	o.cancel()
	o.wg.Wait()
	o.pool.Close()
}

func (o *Coordinator) view() (*metadata.State, <-chan struct{}) {
	o.mu.RLock()
	defer o.mu.RUnlock()
	return o.state, o.changed
}

func (o *Coordinator) watch(ctx context.Context, id string) {
	for ctx.Err() == nil {
		err := o.follow(ctx, id)
		if ctx.Err() == nil {
			o.log.Debug().Err(err).Str("node", id).Msg("lost the shard map stream")
		}
		select {
		case <-ctx.Done():
		case <-time.After(watchPause):
		}
	}
}

func (o *Coordinator) follow(ctx context.Context, id string) error {
	cl, err := o.pool.Cluster(o.seed[id])
	if err != nil {
		return err
	}
	stream, err := cl.WatchShardMap(ctx, &pb.WatchShardMapRequest{})
	if err != nil {
		return err
	}
	for {
		m, err := stream.Recv()
		if err != nil {
			return err
		}
		if st, _ := o.view(); m.GetVersion() <= st.Version {
			continue
		}
		st, err := rpc.DecodeState(m)
		if err != nil {
			return err
		}
		o.mu.Lock()
		if st.Version > o.state.Version {
			o.state = st
			close(o.changed)
			o.changed = make(chan struct{})
		}
		o.mu.Unlock()
	}
}

// State returns the newest shard map known here. The caller must not change it.
func (o *Coordinator) State() *metadata.State { st, _ := o.view(); return st }

// Ready is the readiness check: the shard map is known and a node answers.
func (o *Coordinator) Ready(ctx context.Context) error {
	st, _ := o.view()
	if st.Version == 0 {
		return errors.New("the shard map is not known yet")
	}
	answers := make(chan error, len(st.Nodes))
	for id := range st.Nodes {
		go func() { answers <- o.pool.Ready(ctx, o.address(st, id)) }()
	}
	var err error
	for range st.Nodes {
		if err = <-answers; err == nil {
			return nil
		}
	}
	return fmt.Errorf("no node answers: %w", err)
}

func (o *Coordinator) address(st *metadata.State, id string) string {
	if n := st.Nodes[id]; n != nil {
		return n.GRPC
	}
	return o.seed[id]
}

// ShardOf returns the shard that holds an item.
func ShardOf(id string, shards int) int { return int(xxhash.Sum64String(id) % uint64(shards)) }

// change sends a command to any node; the node passes it on to the leader.
func (o *Coordinator) change(ctx context.Context, c *metadata.Command) (*pb.ApplyChangeResponse, error) {
	for {
		st, _ := o.view()
		addrs := maps.Clone(o.seed)
		for id, n := range st.Nodes {
			addrs[id] = n.GRPC
		}
		var last error
		for _, a := range addrs {
			call, cancel := context.WithTimeout(ctx, callTimeout)
			res, err := o.pool.ApplyChange(call, a, c, false)
			cancel()
			if err == nil || errors.Is(err, metadata.ErrRefused) {
				return res, err
			}
			if err := rpc.FromStatus(err); errors.Is(err, vector.ErrInvalid) {
				return nil, err
			}
			last = err
		}
		if !pause(ctx, nil, pollEvery) {
			return nil, fmt.Errorf("%w: change metadata: %w", vector.ErrUnavailable, last)
		}
	}
}

// pause waits for d or for wake. It returns false when ctx has ended.
func pause(ctx context.Context, wake <-chan struct{}, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-wake:
	case <-t.C:
	}
	return true
}

// waitFor waits until the shard map fulfils a condition.
func (o *Coordinator) waitFor(ctx context.Context, what string, ok func(*metadata.State) (bool, error)) error {
	for {
		st, changed := o.view()
		if done, err := ok(st); done || err != nil {
			return err
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return fmt.Errorf("%w: %s took too long", vector.ErrUnavailable, what)
		}
	}
}

// Create implements vector.Store. It returns when every shard accepts writes.
func (o *Coordinator) Create(ctx context.Context, def vector.Collection) error {
	if _, err := o.change(ctx, &metadata.Command{Type: metadata.CmdCreateCollection, Def: &def}); err != nil {
		if errors.Is(err, metadata.ErrRefused) {
			return fmt.Errorf("%w: %w", vector.ErrInvalid, err)
		}
		return err
	}
	return o.waitFor(ctx, "creating the shards", func(st *metadata.State) (bool, error) {
		col := st.Collections[def.ID]
		if st.Dropped[def.ID] {
			return false, fmt.Errorf("%w: the collection was deleted", vector.ErrInvalid)
		}
		if col == nil {
			return false, nil
		}
		return !slices.ContainsFunc(col.Shards, func(s metadata.Shard) bool { return s.Primary == "" || s.Active != s.Epoch }), nil
	})
}

// Drop implements vector.Store.
func (o *Coordinator) Drop(ctx context.Context, id string) error {
	_, err := o.change(ctx, &metadata.Command{Type: metadata.CmdDropCollection, Collection: id})
	if errors.Is(err, metadata.ErrRefused) {
		return nil // already gone
	}
	return err
}

// collection returns the shard map's entry, and waits a moment for a collection that was created just now.
func (o *Coordinator) collection(ctx context.Context, def *vector.Collection) (*metadata.Collection, error) {
	for {
		st, changed := o.view()
		if col := st.Collections[def.ID]; col != nil {
			if col.Def.Tenant != def.Tenant {
				return nil, vector.ErrNotFound
			}
			return col, nil
		}
		if st.Dropped[def.ID] {
			return nil, vector.ErrNotFound
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return nil, vector.ErrNotFound
		}
	}
}

// Write implements vector.Store. Items of one shard are committed together; different shards are independent.
func (o *Coordinator) Write(ctx context.Context, def *vector.Collection, ops []shard.Op) (*vector.WriteResult, error) {
	opts, err := def.ShardOptions()
	if err != nil {
		return nil, err
	}
	if _, err := o.collection(ctx, def); err != nil {
		return nil, err
	}
	groups := map[int][]int{}
	wire := make([]*pb.Op, len(ops))
	for i := range ops {
		if err := ops[i].Prepare(opts.Dim, opts.Metric); err != nil {
			return nil, err
		}
		wire[i] = &pb.Op{Type: uint32(ops[i].Type), Payload: ops[i].Encode()}
		s := ShardOf(ops[i].ID, def.Shards)
		groups[s] = append(groups[s], i)
	}
	out := &vector.WriteResult{Items: make([]vector.ItemResult, len(ops)), LSNs: map[int]uint64{}}
	var mu sync.Mutex
	var wg sync.WaitGroup
	for s, idx := range groups {
		wg.Go(func() {
			req := &pb.WriteRequest{Ref: ref(def, s), Ops: make([]*pb.Op, len(idx))}
			for j, i := range idx {
				req.Ops[j] = wire[i]
			}
			res, err := o.writeShard(ctx, def.ID, s, req)
			for j, i := range idx {
				out.Items[i].Err = err // each index belongs to one shard only
				if err == nil {
					out.Items[i].Found = res.GetFound()[j]
				}
			}
			if err == nil {
				mu.Lock()
				out.LSNs[s] = res.GetLsn()
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	return out, nil
}

func ref(def *vector.Collection, s int) *pb.ShardRef {
	return &pb.ShardRef{Collection: def.ID, Shard: uint32(s), Tenant: def.Tenant}
}

// writeShard sends a write to the primary. It tries again only when the last attempt surely wrote nothing. A blind
// second attempt could undo a newer write that another client made in between.
func (o *Coordinator) writeShard(ctx context.Context, id string, s int, req *pb.WriteRequest) (*pb.WriteResponse, error) {
	for {
		st, changed := o.view()
		col := st.Collections[id]
		if col == nil {
			return nil, vector.ErrNotFound
		}
		if primary := col.Shards[s].Primary; primary != "" {
			res, sent, err := o.tryWrite(ctx, o.address(st, primary), req)
			if err == nil {
				if len(res.GetFound()) != len(req.GetOps()) {
					return nil, vector.ErrUnknownOutcome
				}
				return res, nil
			}
			o.m.writeRetries.Inc()
			err = rpc.FromStatus(err)
			switch {
			case errors.Is(err, vector.ErrOverloaded), errors.Is(err, vector.ErrInvalid), errors.Is(err, vector.ErrNotFound):
				return nil, err
			case sent && !errors.Is(err, replication.ErrNotReady):
				return nil, vector.ErrUnknownOutcome
			}
		}
		if !pause(ctx, changed, retryPause) {
			return nil, vector.ErrUnavailable
		}
	}
}

func (o *Coordinator) tryWrite(ctx context.Context, addr string, req *pb.WriteRequest) (_ *pb.WriteResponse, sent bool, _ error) {
	cl, err := o.pool.Shards(addr)
	if err != nil {
		return nil, false, err
	}
	if err := o.pool.Ready(ctx, addr); err != nil {
		return nil, false, err
	}
	res, err := cl.Write(ctx, req)
	return res, true, err
}

// answer is what one replica said.
type answer[T any] struct {
	res   T
	fresh bool
	at    uint64
}

// readShard asks replicas until one gives a good answer. At first it asks one. It asks the next one when that fails,
// is behind, or takes longer than the hedge delay. When only replicas that are behind answer, it returns the newest
// of these answers with stale set.
func readShard[T any](
	ctx context.Context, o *Coordinator, id string, s int, consistency string,
	call func(ctx context.Context, c pb.ShardServiceClient) (answer[T], error),
) (res T, stale bool, err error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	type reply struct {
		answer[T]
		err error
	}
	replies := make(chan reply)
	ask := func(addr string) {
		cl, err := o.pool.Shards(addr)
		var a answer[T]
		if err == nil {
			a, err = call(ctx, cl)
		}
		select {
		case replies <- reply{a, rpc.FromStatus(err)}:
		case <-ctx.Done():
		}
	}
	var best *answer[T]
	last, behind := vector.ErrUnavailable, false
	fail := func(err error) error {
		if behind { // a replica answered, but it does not have the session's writes
			return vector.ErrStaleSession
		}
		return fmt.Errorf("%w: %w", vector.ErrUnavailable, err)
	}
	for {
		st, changed := o.view()
		col := st.Collections[id]
		if col == nil {
			return res, false, vector.ErrNotFound
		}
		targets := o.targets(st, &col.Shards[s], consistency)
		waiting, asked := 0, 0
		hedge := time.NewTimer(0) // the first one starts at once
		for len(targets) > 0 || waiting > 0 {
			select {
			case <-hedge.C:
				if len(targets) == 0 {
					continue
				}
				go ask(targets[0])
				if waiting > 0 {
					o.m.hedges.Inc()
				}
				targets, waiting, asked = targets[1:], waiting+1, asked+1
				if asked == 1 {
					// Slowness brings in one more replica only. Asking all of them would add load just when
					// there is too much of it.
					hedge.Reset(o.c.HedgeDelay)
				}
			case r := <-replies:
				waiting--
				switch {
				case r.err == nil && (r.fresh || consistency != vector.Bounded):
					return r.res, false, nil
				case r.err == nil:
					if best == nil || r.at > best.at {
						best = &r.answer
					}
				case errors.Is(r.err, vector.ErrInvalid), errors.Is(r.err, vector.ErrNotFound):
					return res, false, r.err
				default:
					last, behind = r.err, behind || errors.Is(r.err, replication.ErrBehind)
				}
				hedge.Reset(0)
			case <-ctx.Done():
				if best != nil {
					return best.res, true, nil
				}
				return res, false, fail(ctx.Err())
			}
		}
		hedge.Stop()
		if best != nil {
			return best.res, true, nil
		}
		// Nobody could answer. Try again, because a new primary may be on its way.
		if !pause(ctx, changed, retryPause) {
			return res, false, fail(last)
		}
	}
}

// targets lists the replicas to ask, best first.
func (o *Coordinator) targets(st *metadata.State, s *metadata.Shard, consistency string) []string {
	if consistency == vector.Primary {
		if s.Primary == "" {
			return nil
		}
		return []string{o.address(st, s.Primary)}
	}
	var up, down []string
	turn := int(o.next.Add(1) % uint64(len(s.Members)))
	for i := range s.Members {
		m := s.Members[(i+turn)%len(s.Members)]
		if n := st.Nodes[m]; n != nil && n.Up && s.Counts(m) {
			up = append(up, o.address(st, m))
		} else {
			down = append(down, o.address(st, m))
		}
	}
	return append(up, down...)
}

var levels = map[string]pb.Consistency{
	vector.Bounded: pb.Consistency_CONSISTENCY_BOUNDED, vector.Session: pb.Consistency_CONSISTENCY_SESSION, vector.Primary: pb.Consistency_CONSISTENCY_PRIMARY,
}

// Search implements vector.Store.
func (o *Coordinator) Search(ctx context.Context, def *vector.Collection, r vector.SearchRequest) (*vector.SearchResult, error) {
	timeout := cmp.Or(r.Timeout, o.c.SearchTimeout)
	ctx, cancel := context.WithTimeout(ctx, timeout-min(mergeReserve, timeout/maxReserve))
	defer cancel()
	if _, err := o.collection(ctx, def); err != nil {
		return nil, err
	}
	type part struct {
		res   *pb.SearchResponse
		stale bool
		err   error
	}
	parts := make([]part, def.Shards)
	var wg sync.WaitGroup
	for s := range parts {
		wg.Go(func() {
			req := &pb.SearchRequest{
				Ref: ref(def, s), Vector: r.Vector, K: uint32(r.K), Ef: uint32(r.Ef), Filter: r.Filter, Strategy: uint32(r.Strategy),
				Consistency: levels[r.Consistency], MinLsn: r.Session[s],
			}
			p := &parts[s]
			p.res, p.stale, p.err = readShard(ctx, o, def.ID, s, r.Consistency, func(ctx context.Context, c pb.ShardServiceClient) (answer[*pb.SearchResponse], error) {
				res, err := c.Search(ctx, req)
				return answer[*pb.SearchResponse]{res, res.GetFresh(), res.GetApplied()}, err
			})
		})
	}
	wg.Wait()
	// Count from the definition, not from the answers: a shard that nobody asked is missing too (rule R8).
	out := &vector.SearchResult{Total: def.Shards, Plans: map[string]int{"exact": 0, "filtered": 0, "post_filter": 0}}
	var failed error
	for s, p := range parts {
		if p.err != nil {
			if errors.Is(p.err, vector.ErrInvalid) || errors.Is(p.err, vector.ErrNotFound) || errors.Is(p.err, vector.ErrStaleSession) {
				return nil, p.err // the request itself cannot be answered
			}
			failed = p.err
			out.Missing = append(out.Missing, vector.MissingShard{Shard: s, Reason: reason(p.err)})
			continue
		}
		out.Stale = out.Stale || p.stale
		for _, h := range p.res.GetHits() {
			out.Hits = append(out.Hits, vector.Hit{ID: h.GetId(), Distance: h.GetDistance(), Attributes: h.GetAttributes()})
		}
		if n := p.res.GetPlans(); len(n) == len(shard.Plans{}) {
			out.Plans["exact"] += int(n[1])
			out.Plans["filtered"] += int(n[2])
			out.Plans["post_filter"] += int(n[3])
		}
	}
	if out.Stale {
		o.m.stale.Inc()
	}
	if len(out.Missing) > 0 {
		o.m.incomplete.Inc()
	}
	if len(out.Missing) == def.Shards || (len(out.Missing) > 0 && !r.AllowPartial) {
		return nil, fmt.Errorf("%w: %d of %d shards did not answer: %w", vector.ErrUnavailable, len(out.Missing), def.Shards, failed)
	}
	slices.SortFunc(out.Hits, func(a, b vector.Hit) int { return cmp.Or(cmp.Compare(a.Distance, b.Distance), cmp.Compare(a.ID, b.ID)) })
	out.Hits = out.Hits[:min(len(out.Hits), r.K)]
	return out, nil
}

func reason(err error) string {
	if errors.Is(err, context.DeadlineExceeded) || status.Code(err) == codes.DeadlineExceeded {
		return "deadline"
	}
	return "unavailable"
}

// Get implements vector.Store.
func (o *Coordinator) Get(ctx context.Context, def *vector.Collection, id, consistency string, session map[int]uint64) (*vector.Item, error) {
	ctx, cancel := context.WithTimeout(ctx, o.c.SearchTimeout)
	defer cancel()
	if _, err := o.collection(ctx, def); err != nil {
		return nil, err
	}
	s := ShardOf(id, def.Shards)
	req := &pb.GetRequest{Ref: ref(def, s), Id: id, Consistency: levels[consistency], MinLsn: session[s]}
	res, _, err := readShard(ctx, o, def.ID, s, consistency, func(ctx context.Context, c pb.ShardServiceClient) (answer[*pb.GetResponse], error) {
		res, err := c.Get(ctx, req)
		return answer[*pb.GetResponse]{res, res.GetFresh(), res.GetApplied()}, err
	})
	if err != nil {
		return nil, err
	}
	if !res.GetFound() {
		return nil, nil //nolint:nilnil // nil means that the item does not exist
	}
	return &vector.Item{ID: id, Vector: res.GetVector(), Attributes: res.GetAttributes()}, nil
}

// Snapshot implements vector.Store: the primary of every shard keeps a copy on its own disk.
func (o *Coordinator) Snapshot(ctx context.Context, id, name string) error {
	st, _ := o.view()
	col := st.Collections[id]
	if col == nil {
		return fmt.Errorf("%w: unknown collection", vector.ErrInvalid)
	}
	for s := range col.Shards {
		primary := col.Shards[s].Primary
		if primary == "" {
			return fmt.Errorf("%w: shard %d has no primary", vector.ErrUnavailable, s)
		}
		cl, err := o.pool.Shards(o.address(st, primary))
		if err != nil {
			return err
		}
		if _, err := cl.Snapshot(ctx, &pb.SnapshotRequest{Collection: id, Shard: uint32(s), Name: name}); err != nil {
			return fmt.Errorf("snapshot of shard %d: %w", s, rpc.FromStatus(err))
		}
	}
	return nil
}

// MoveShard implements vector.Store. Every step looks at the current state first, so a job that was interrupted can
// simply run again.
func (o *Coordinator) MoveShard(ctx context.Context, m vector.ShardMove) error {
	log := o.log.With().Str("collection", m.Collection).Int("shard", m.Shard).Str("from", m.From).Str("to", m.To).Logger()
	for step := ""; ; {
		st, changed := o.view()
		col := st.Collections[m.Collection]
		if col == nil || m.Shard < 0 || m.Shard >= len(col.Shards) {
			return fmt.Errorf("%w: unknown shard", vector.ErrInvalid)
		}
		s := &col.Shards[m.Shard]
		cmd := &metadata.Command{Collection: m.Collection, Shard: m.Shard, Epoch: s.Epoch}
		hasFrom, hasTo := slices.Contains(s.Members, m.From), slices.Contains(s.Members, m.To)
		switch {
		case m.From == m.To || st.Nodes[m.To] == nil || (!hasFrom && !hasTo):
			return fmt.Errorf("%w: the shard is not on %q, or %q cannot take it", vector.ErrInvalid, m.From, m.To)
		case !hasFrom:
			log.Info().Msg("the shard has moved")
			return nil
		case hasTo:
			cmd.Type, cmd.NodeID = metadata.CmdRemoveMember, m.From
		case s.Learner == m.To:
			cmd = nil // it is copying the data; the primary makes it a member
		case s.Learner != "":
			return fmt.Errorf("%w: %s is being added to this shard", vector.ErrInvalid, s.Learner)
		default:
			cmd.Type, cmd.NodeID = metadata.CmdAddLearner, m.To
		}
		if cmd != nil {
			if cmd.Type != step {
				step = cmd.Type
				log.Info().Str("step", step).Msg("moving a shard")
			}
			// A refusal means that the map has changed or an epoch is not active yet, so look again.
			if _, err := o.change(ctx, cmd); err != nil && !errors.Is(err, metadata.ErrRefused) {
				return err
			}
		}
		if !pause(ctx, changed, pollEvery) {
			return fmt.Errorf("%w: moving the shard took too long", vector.ErrUnavailable)
		}
	}
}

// statuses asks every node for its replicas. Nodes that do not answer are missing.
func (o *Coordinator) statuses(ctx context.Context, st *metadata.State) map[string]*pb.NodeStatusResponse {
	ctx, cancel := context.WithTimeout(ctx, callTimeout/2)
	defer cancel()
	out := map[string]*pb.NodeStatusResponse{}
	var mu sync.Mutex
	var wg sync.WaitGroup
	for id := range st.Nodes {
		wg.Go(func() {
			cl, err := o.pool.Cluster(o.address(st, id))
			if err != nil {
				return
			}
			if res, err := cl.NodeStatus(ctx, &pb.NodeStatusRequest{}); err == nil {
				mu.Lock()
				out[id] = res
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	return out
}

// Status implements vector.Store.
func (o *Coordinator) Status(ctx context.Context) (*vector.ClusterStatus, error) {
	st, _ := o.view()
	nodes := o.statuses(ctx, st)
	out := &vector.ClusterStatus{MapVersion: st.Version}
	replicas := map[string]*pb.ReplicaStatus{}
	for id, n := range nodes {
		out.Leader = cmp.Or(out.Leader, n.GetMetadataLeader())
		for _, r := range n.GetReplicas() {
			replicas[replicaKey(id, r.GetCollection(), int(r.GetShard()))] = r
		}
	}
	for _, id := range slices.Sorted(maps.Keys(st.Nodes)) {
		n := st.Nodes[id]
		out.Nodes = append(out.Nodes, vector.NodeStatus{ID: id, Address: n.GRPC, Up: n.Up, Kernel: n.Kernel})
	}
	for _, id := range slices.Sorted(maps.Keys(st.Collections)) {
		for i := range st.Collections[id].Shards {
			s := &st.Collections[id].Shards[i]
			row := vector.ShardStatus{Collection: id, Shard: i, Epoch: s.Epoch, Primary: s.Primary, Learner: s.Learner}
			var end uint64
			for _, m := range s.Members {
				end = max(end, replicas[replicaKey(m, id, i)].GetLast())
			}
			for _, m := range append(slices.Clone(s.Members), s.Learner) {
				if m == "" {
					continue
				}
				r := replicas[replicaKey(m, id, i)]
				row.Replicas = append(row.Replicas, vector.ReplicaStatus{
					Node: m, Items: r.GetItems(), LastLSN: r.GetLast(), Applied: r.GetApplied(), Lag: end - min(r.GetLast(), end),
					State: cmp.Or(r.GetState(), "unreachable"),
				})
			}
			out.Shards = append(out.Shards, row)
		}
	}
	return out, nil
}

func replicaKey(node, collection string, s int) string {
	return node + "/" + collection + "/" + strconv.Itoa(s)
}

// count refreshes the numbers behind Items.
func (o *Coordinator) count(ctx context.Context) {
	for wait := pollEvery; pause(ctx, nil, wait); {
		st, _ := o.view()
		if st.Version == 0 {
			continue
		}
		wait = countEvery
		most := map[replication.Key]int64{}
		for _, n := range o.statuses(ctx, st) {
			for _, r := range n.GetReplicas() {
				k := replication.Key{Collection: r.GetCollection(), Shard: int(r.GetShard())}
				most[k] = max(most[k], r.GetItems())
			}
		}
		items := map[string]int64{}
		for k, n := range most {
			items[k.Collection] += n
		}
		o.mu.Lock()
		o.items = items
		o.mu.Unlock()
	}
}

// Items implements vector.Store.
func (o *Coordinator) Items(id string) int64 {
	o.mu.RLock()
	defer o.mu.RUnlock()
	return o.items[id]
}
