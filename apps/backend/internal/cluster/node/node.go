// Package node is a data node: it holds shard replicas, and takes part in the metadata group that places them.
package node

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/rs/zerolog"
	"google.golang.org/grpc"

	"vectordb/internal/cluster/metadata"
	"vectordb/internal/cluster/replication"
	"vectordb/internal/cluster/rpc"
	"vectordb/internal/config"
	"vectordb/internal/engine/distance"
	"vectordb/internal/engine/shard"
	"vectordb/internal/vector"
	pb "vectordb/proto/cluster/v1"
)

// Timing of membership.
const (
	heartbeatEvery = 500 * time.Millisecond
	callTimeout    = time.Second
	stopTimeout    = 5 * time.Second
)

// Options are the parts of a node that tests replace.
type Options struct {
	GRPC, Raft net.Listener // nil: listen on the configured addresses
	// Dial opens connections to other nodes; nil means normal TCP.
	Dial rpc.Dialer
	// Tune changes the engine's options.
	Tune func(*shard.Options)
	// Metrics receives the node's metrics; it may be nil.
	Metrics prometheus.Registerer
}

// Node is a running data node.
type Node struct {
	c     config.Node
	peers map[string]string // gRPC addresses from the configuration, used until the shard map is known
	o     Options
	log   zerolog.Logger
	pool  *rpc.Pool
	trans *rpc.Transport
	group *metadata.Group
	grpc  *grpc.Server
	ctl   *controller

	ctx    context.Context //nolint:containedctx // ends background work
	cancel context.CancelFunc
	wg     sync.WaitGroup

	compactions chan struct{} // limits how many run at once
	searches    chan struct{}
	outgoing    chan struct{} // snapshots being sent
	m           metrics

	mu       sync.RWMutex
	replicas map[replication.Key]*replica
	removing map[replication.Key]bool
	synced   bool // the local shard map has reached the leader's
	target   uint64
	again    chan struct{}
}

type replica struct {
	*replication.Replica
	def  vector.Collection
	opts shard.Options
}

// Start opens a node. It serves as soon as it knows the shard map.
func Start(c config.Node, cl config.Cluster, o Options, log zerolog.Logger) (_ *Node, err error) {
	if c.ID == "" || c.AdvertiseGRPC == "" || c.AdvertiseRaft == "" {
		return nil, errors.New("node: node.id, node.advertise_grpc and node.advertise_raft are required")
	}
	log = log.With().Str("node", c.ID).Logger()
	creds, err := rpc.LoadTLS(cl.CertDir)
	if err != nil {
		return nil, err
	}
	peers, err := config.Pairs(cl.Nodes)
	if err != nil {
		return nil, err
	}
	voters, err := config.Pairs(c.Voters)
	if err != nil {
		return nil, err
	}
	n := &Node{
		c: c, peers: peers, o: o, log: log, pool: rpc.NewPool(creds, o.Dial),
		compactions: make(chan struct{}, c.Compactions), searches: make(chan struct{}, 2*runtime.GOMAXPROCS(0)), outgoing: make(chan struct{}, 1),
		replicas: map[replication.Key]*replica{}, removing: map[replication.Key]bool{}, again: make(chan struct{}, 1),
	}
	n.ctx, n.cancel = context.WithCancel(context.Background())
	n.trans = &rpc.Transport{Pool: n.pool, Address: n.address}
	defer func() {
		if err != nil {
			n.cancel()
			n.pool.Close()
		}
	}()
	if err := os.RemoveAll(n.path("outgoing")); err != nil {
		return nil, fmt.Errorf("node: remove old snapshots: %w", err)
	}
	if err := n.openGroup(creds, voters); err != nil {
		return nil, err
	}
	l := o.GRPC
	if l == nil {
		if l, err = listen(c.GRPCAddress); err != nil {
			return nil, errors.Join(err, n.group.Close())
		}
	}
	n.ctl, n.m = newController(n), newMetrics(o.Metrics, n)
	n.grpc = n.newServer(creds)
	n.wg.Go(func() {
		if err := n.grpc.Serve(l); err != nil && n.ctx.Err() == nil {
			n.log.Error().Err(err).Msg("gRPC server stopped")
		}
	})
	n.wg.Go(n.reconcileLoop)
	n.wg.Go(n.heartbeatLoop)
	n.wg.Go(n.ctl.run)
	return n, nil
}

func listen(addr string) (net.Listener, error) {
	l, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("node: listen: %w", err)
	}
	return l, nil
}

func (n *Node) openGroup(creds *tls.Config, voters map[string]string) (err error) {
	l := n.o.Raft
	if l == nil {
		if l, err = listen(n.c.RaftAddress); err != nil {
			return err
		}
	}
	stream := rpc.NewRaftStream(l, metadata.Addr(n.c.AdvertiseRaft), creds, n.o.Dial)
	n.group, err = metadata.Open(metadata.GroupOptions{ID: n.c.ID, Dir: n.path("metadata"), Stream: stream, Voters: voters, Log: n.log})
	if err != nil {
		return errors.Join(err, l.Close())
	}
	return nil
}

func (n *Node) path(parts ...string) string {
	return filepath.Join(append([]string{n.c.DataDir}, parts...)...)
}

func (n *Node) replicaDir(k replication.Key) string {
	return n.path("shards", k.Collection, strconv.Itoa(k.Shard))
}

// Close stops the node. Requests in progress get a moment to finish.
func (n *Node) Close() error {
	n.cancel()
	stopped := make(chan struct{})
	go func() { n.grpc.GracefulStop(); close(stopped) }()
	select {
	case <-stopped:
	case <-time.After(stopTimeout):
		n.grpc.Stop()
	}
	n.wg.Wait()
	n.mu.Lock()
	list := n.replicas
	n.replicas = map[replication.Key]*replica{}
	n.mu.Unlock()
	var wg sync.WaitGroup
	for _, r := range list {
		wg.Go(r.Close)
	}
	wg.Wait()
	err := n.group.Close()
	n.pool.Close()
	return err
}

// address returns a node's gRPC address.
func (n *Node) address(id string) string {
	if m := n.group.State().Nodes[id]; m != nil {
		return m.GRPC
	}
	return n.peers[id]
}

// Ready reports whether the node knows the current shard map.
func (n *Node) Ready() bool { n.mu.RLock(); defer n.mu.RUnlock(); return n.synced }

// State returns the shard map as this node knows it.
func (n *Node) State() *metadata.State { return n.group.State() }

func (n *Node) self() metadata.Node {
	return metadata.Node{ID: n.c.ID, GRPC: n.c.AdvertiseGRPC, Raft: n.c.AdvertiseRaft, Kernel: distance.KernelName()}
}

// Apply implements replication.Metadata.
func (n *Node) Apply(ctx context.Context, c *metadata.Command) (uint64, error) {
	r, err := n.change(ctx, c, false)
	return r.Epoch, err
}

// change applies a command here if this node leads the metadata group, and passes it on otherwise.
func (n *Node) change(ctx context.Context, c *metadata.Command, forwarded bool) (metadata.Result, error) {
	if n.group.IsLeader() {
		return n.ctl.apply(ctx, c)
	}
	leader := n.group.Leader()
	if forwarded || leader == "" || leader == n.c.ID {
		return metadata.Result{}, metadata.ErrNoLeader
	}
	res, err := n.pool.ApplyChange(ctx, n.address(leader), c, true)
	if err != nil {
		return metadata.Result{}, err
	}
	return metadata.Result{Version: res.GetVersion(), Epoch: res.GetEpoch()}, nil
}

// heartbeatLoop tells the leader that this node lives, and joins the cluster when the leader does not know it.
func (n *Node) heartbeatLoop() {
	t := time.NewTicker(heartbeatEvery)
	defer t.Stop()
	refused := false
	for {
		if err := n.heartbeat(); err != nil && errors.Is(err, metadata.ErrRefused) != refused {
			refused = !refused
			n.log.Error().Err(err).Msg("the cluster does not accept this node")
		}
		select {
		case <-n.ctx.Done():
			return
		case <-t.C:
		}
	}
}

func (n *Node) heartbeat() error {
	ctx, cancel := context.WithTimeout(n.ctx, callTimeout)
	defer cancel()
	leader := n.group.Leader()
	known := n.group.State().Nodes[n.c.ID]
	if self := n.self(); leader == "" || known == nil || known.GRPC != self.GRPC || known.Raft != self.Raft || known.Kernel != self.Kernel {
		return n.join(ctx, leader, &self)
	}
	var version uint64
	if leader == n.c.ID {
		v, err := n.ctl.heartbeat(n.c.ID)
		if err != nil {
			return err
		}
		version = v
	} else {
		cl, err := n.pool.Cluster(n.address(leader))
		if err != nil {
			return err
		}
		res, err := cl.Heartbeat(ctx, &pb.HeartbeatRequest{Node: n.c.ID})
		if err != nil {
			return err
		}
		version = res.GetVersion()
	}
	n.mu.Lock()
	if n.target == 0 {
		n.target = max(version, 1)
	}
	n.mu.Unlock()
	n.reconcileSoon()
	return nil
}

func (n *Node) join(ctx context.Context, leader string, self *metadata.Node) error {
	if leader == n.c.ID {
		return n.ctl.join(ctx, self)
	}
	addrs := []string{n.address(leader)}
	if addrs[0] == "" {
		addrs = addrs[:0]
		for id, a := range n.peers {
			if id != n.c.ID {
				addrs = append(addrs, a)
			}
		}
	}
	err := metadata.ErrNoLeader
	for _, a := range addrs {
		if err = n.pool.Join(ctx, a, self); err == nil || errors.Is(err, metadata.ErrRefused) {
			return err
		}
	}
	return err
}

func (n *Node) reconcileSoon() {
	select {
	case n.again <- struct{}{}:
	default:
	}
}

// reconcileLoop makes the replicas on this node match the shard map.
func (n *Node) reconcileLoop() {
	cleaned := false
	for {
		st, changed := n.group.Watch()
		n.mu.Lock()
		if !n.synced && n.target > 0 && st.Version >= n.target {
			n.synced = true
			n.log.Info().Uint64("version", st.Version).Msg("the shard map is up to date")
		}
		ready := n.synced
		n.mu.Unlock()
		// After a restart the local map can be old. Acting on it could delete a replica that this node was
		// given since.
		if ready {
			if !cleaned {
				cleaned = true
				n.cleanUp(st)
			}
			n.reconcile(st)
		}
		select {
		case <-n.ctx.Done():
			return
		case <-changed:
		case <-n.again:
		}
	}
}

func (n *Node) reconcile(st *metadata.State) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for id, col := range st.Collections {
		for i := range col.Shards {
			k := replication.Key{Collection: id, Shard: i}
			if !col.Shards[i].Holds(n.c.ID) || n.removing[k] {
				continue
			}
			r := n.replicas[k]
			if r == nil {
				var err error
				if r, err = n.open(k, &col.Def); err != nil {
					n.log.Error().Err(err).Stringer("shard", k).Msg("cannot open the replica")
					continue
				}
				n.replicas[k] = r
			}
			r.Configure(st.Version, col.Shards[i])
		}
	}
	for k, r := range n.replicas {
		if col := st.Collections[k.Collection]; col != nil && col.Shards[k.Shard].Holds(n.c.ID) {
			continue
		}
		delete(n.replicas, k)
		n.removing[k] = true
		n.wg.Go(func() {
			if err := r.Remove(); err != nil {
				n.log.Warn().Err(err).Stringer("shard", k).Msg("cannot delete the replica's files")
			}
			_ = os.Remove(n.path("shards", k.Collection)) // works only if it was the last one
			n.mu.Lock()
			delete(n.removing, k)
			n.mu.Unlock()
			n.reconcileSoon()
		})
	}
}

func (n *Node) open(k replication.Key, def *vector.Collection) (*replica, error) {
	o, err := def.ShardOptions()
	if err != nil {
		return nil, err
	}
	o.Gate, o.HNSW.Workers = n.compactions, n.c.BuildThreads(runtime.GOMAXPROCS(0))
	o.WAL.Sync = func(f *os.File) error {
		start := time.Now()
		err := f.Sync()
		n.m.syncs.Observe(time.Since(start).Seconds())
		return err
	}
	if n.o.Tune != nil {
		n.o.Tune(&o)
	}
	return &replica{replication.Start(replication.Options{
		Key: k, Self: n.c.ID, Dir: n.replicaDir(k), Ack: def.Ack, Shard: o, Transport: n.trans, Metadata: n, Log: n.log,
	}), *def, o}, nil
}

// cleanUp deletes replicas that this node lost while it was down. Data of collections that the metadata group has
// never heard of stays: that points to a wrong configuration, and an operator should decide.
func (n *Node) cleanUp(st *metadata.State) {
	dirs, err := os.ReadDir(n.path("shards"))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		n.log.Warn().Err(err).Msg("cannot look for old replicas")
	}
	for _, d := range dirs {
		id := d.Name()
		col := st.Collections[id]
		if col == nil && !st.Dropped[id] {
			n.log.Error().Str("collection", id).Msg("found data of an unknown collection; it is kept, but not served")
			continue
		}
		shards, err := os.ReadDir(n.path("shards", id))
		if err != nil {
			continue
		}
		for _, s := range shards {
			i, err := strconv.Atoi(s.Name())
			if err != nil || (col != nil && (i >= len(col.Shards) || col.Shards[i].Holds(n.c.ID))) {
				continue
			}
			if err := os.RemoveAll(n.path("shards", id, s.Name())); err != nil {
				n.log.Warn().Err(err).Str("collection", id).Int("shard", i).Msg("cannot delete an old replica")
			}
		}
	}
}

// replica finds a replica. A caller that names another tenant learns nothing about the collection (rule R7).
func (n *Node) replica(ref *pb.ShardRef) (*replica, error) {
	k := replication.Key{Collection: ref.GetCollection(), Shard: int(ref.GetShard())}
	if col := n.group.State().Collections[k.Collection]; col != nil && col.Def.Tenant != ref.GetTenant() {
		return nil, vector.ErrNotFound
	}
	n.mu.RLock()
	defer n.mu.RUnlock()
	r := n.replicas[k]
	if r == nil {
		return nil, replication.ErrNotReady
	}
	if r.def.Tenant != ref.GetTenant() {
		return nil, vector.ErrNotFound
	}
	return r, nil
}

func (n *Node) byKey(collection string, s uint32) (*replica, error) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if r := n.replicas[replication.Key{Collection: collection, Shard: int(s)}]; r != nil {
		return r, nil
	}
	return nil, replication.ErrNotReady
}
