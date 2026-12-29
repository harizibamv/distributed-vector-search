// Package clustertest runs a whole cluster in one process for tests: real nodes, disks, TLS and gRPC, with a
// network that tests can cut.
package clustertest

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"

	"vectordb/internal/cluster/coordinator"
	"vectordb/internal/cluster/metadata"
	"vectordb/internal/cluster/node"
	"vectordb/internal/cluster/rpc"
	"vectordb/internal/config"
	"vectordb/internal/engine/shard"
	"vectordb/internal/vector"
)

// Client is the name of the coordinator in the network.
const Client = "client"

// Patience is how long a test waits for the cluster to recover. The target for a failover is 10 s; the rest is
// for a slow machine.
const Patience = 30 * time.Second

// Network connects the members. Links can be cut in one direction or both.
type Network struct {
	mu    sync.Mutex
	owner map[string]string // address to member
	cut   map[[2]string]bool
	delay map[[2]string]time.Duration
	conns map[[2]string]map[net.Conn]bool
}

type conn struct {
	net.Conn
	net  *Network
	link [2]string
}

// Write delays what the sender sends, like a slow link.
func (c conn) Write(b []byte) (int, error) {
	c.net.mu.Lock()
	d := c.net.delay[c.link]
	c.net.mu.Unlock()
	if d > 0 {
		time.Sleep(d)
	}
	return c.Conn.Write(b)
}

func (c conn) Close() error {
	c.net.mu.Lock()
	delete(c.net.conns[c.link], c.Conn)
	c.net.mu.Unlock()
	return c.Conn.Close()
}

func (n *Network) dialer(from string) rpc.Dialer {
	return func(ctx context.Context, addr string) (net.Conn, error) {
		n.mu.Lock()
		link := [2]string{from, n.owner[addr]}
		cut := n.cut[link]
		n.mu.Unlock()
		if cut {
			return nil, errors.New("clustertest: the link is cut")
		}
		raw, err := (&net.Dialer{Timeout: time.Second}).DialContext(ctx, "tcp", addr)
		if err != nil {
			return nil, err
		}
		n.mu.Lock()
		defer n.mu.Unlock()
		if n.cut[link] {
			return nil, errors.Join(errors.New("clustertest: the link is cut"), raw.Close())
		}
		if n.conns[link] == nil {
			n.conns[link] = map[net.Conn]bool{}
		}
		n.conns[link][raw] = true
		return conn{raw, n, link}, nil
	}
}

// Cut breaks the links between two members in both directions.
func (n *Network) Cut(a, b string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, l := range [][2]string{{a, b}, {b, a}} {
		n.cut[l] = true
		for c := range n.conns[l] {
			_ = c.Close()
		}
		delete(n.conns, l)
	}
}

// Slow delays everything that a sends to b.
func (n *Network) Slow(a, b string, d time.Duration) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.delay[[2]string{a, b}] = d
}

// Heal restores all links.
func (n *Network) Heal() {
	n.mu.Lock()
	defer n.mu.Unlock()
	clear(n.cut)
	clear(n.delay)
}

// Cluster is a running cluster.
type Cluster struct {
	T     testing.TB
	Net   *Network
	IDs   []string
	Nodes map[string]*node.Node
	Store *coordinator.Coordinator
	Certs string

	dir    string
	config config.Cluster
	nodes  map[string]config.Node
	tune   func(*shard.Options)
	binary string // if set, every node is a process of its own
	procs  map[string]*exec.Cmd
}

// Start runs size nodes and a coordinator.
func Start(t testing.TB, size int, tune func(*shard.Options)) *Cluster {
	t.Helper()
	return start(t, size, tune, "")
}

// StartProcesses is like Start, but runs each node as a process of the given vectordb binary, which can be killed.
// The network between them cannot be cut.
func StartProcesses(t testing.TB, size int, binary string) *Cluster {
	t.Helper()
	return start(t, size, nil, binary)
}

func start(t testing.TB, size int, tune func(*shard.Options), binary string) *Cluster {
	t.Helper()
	dir := t.TempDir()
	c := &Cluster{
		T: t, dir: dir, tune: tune, binary: binary, procs: map[string]*exec.Cmd{}, Certs: filepath.Join(dir, "certs"), Nodes: map[string]*node.Node{}, nodes: map[string]config.Node{},
		Net:    &Network{owner: map[string]string{}, cut: map[[2]string]bool{}, delay: map[[2]string]time.Duration{}, conns: map[[2]string]map[net.Conn]bool{}},
		config: config.Cluster{SearchTimeout: 2 * time.Second, WriteTimeout: 5 * time.Second, HedgeDelay: 50 * time.Millisecond},
	}
	var voters []string
	for i := range size {
		id := fmt.Sprintf("n%d", i+1)
		n := config.Node{ID: id, DataDir: filepath.Join(dir, id), GRPCAddress: c.reserve(id), RaftAddress: c.reserve(id), Compactions: 1, BuildWorkers: 2}
		n.AdvertiseGRPC, n.AdvertiseRaft = n.GRPCAddress, n.RaftAddress
		c.IDs, c.nodes[id] = append(c.IDs, id), n
		c.config.Nodes = append(c.config.Nodes, id+"="+n.GRPCAddress)
		if i < 3 {
			voters = append(voters, id+"="+n.RaftAddress)
		}
	}
	require.NoError(t, rpc.CreateCerts(c.Certs, c.IDs, nil))
	t.Cleanup(c.close)
	for _, id := range c.IDs {
		n := c.nodes[id]
		n.Voters = voters
		c.nodes[id] = n
		c.StartNode(id)
	}
	cl := c.config
	cl.CertDir = filepath.Join(c.Certs, Client)
	var err error
	c.Store, err = coordinator.New(cl, c.Net.dialer(Client), nil, c.log())
	require.NoError(t, err)
	c.Eventually("all nodes join", func() bool {
		st, err := c.Store.Status(context.Background())
		if err != nil || len(st.Nodes) != size {
			return false
		}
		for _, n := range st.Nodes {
			if !n.Up {
				return false
			}
		}
		return true
	})
	return c
}

func (c *Cluster) log() zerolog.Logger {
	return zerolog.New(zerolog.NewTestWriter(c.T)).Level(zerolog.InfoLevel).With().Timestamp().Logger()
}

// reserve finds a free port. The node binds it a moment later.
func (c *Cluster) reserve(id string) string {
	l, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	require.NoError(c.T, err)
	defer func() { _ = l.Close() }()
	c.Net.owner[l.Addr().String()] = id
	return l.Addr().String()
}

func (c *Cluster) close() {
	if c.Store != nil {
		c.Store.Close()
	}
	var wg sync.WaitGroup
	for id := range c.Nodes {
		n := c.Nodes[id]
		wg.Go(func() { _ = n.Close() })
	}
	for id := range c.procs {
		c.KillNode(id)
	}
	wg.Wait()
}

func (c *Cluster) startProcess(id string) {
	n := c.nodes[id]
	cmd := exec.CommandContext(context.Background(), c.binary, "node") //nolint:gosec // a binary that the test has built
	out, err := os.OpenFile(filepath.Join(c.dir, id+".log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	require.NoError(c.T, err)
	defer func() { _ = out.Close() }()
	cmd.Stdout, cmd.Stderr = out, out
	cmd.Env = append(os.Environ(),
		"VECTORDB_NODE__ID="+id, "VECTORDB_NODE__DATA_DIR="+n.DataDir, "VECTORDB_NODE__VOTERS="+strings.Join(n.Voters, ","),
		"VECTORDB_NODE__GRPC_ADDRESS="+n.GRPCAddress, "VECTORDB_NODE__RAFT_ADDRESS="+n.RaftAddress,
		"VECTORDB_NODE__ADVERTISE_GRPC="+n.AdvertiseGRPC, "VECTORDB_NODE__ADVERTISE_RAFT="+n.AdvertiseRaft,
		"VECTORDB_CLUSTER__NODES="+strings.Join(c.config.Nodes, ","), "VECTORDB_CLUSTER__CERT_DIR="+filepath.Join(c.Certs, id),
		"VECTORDB_SERVER__METRICS_ADDRESS=127.0.0.1:0",
	)
	require.NoError(c.T, cmd.Start())
	c.procs[id] = cmd
}

// KillNode ends a node's process at once, without giving it a chance to clean up.
func (c *Cluster) KillNode(id string) {
	c.T.Helper()
	p := c.procs[id]
	require.NoError(c.T, p.Process.Kill())
	_ = p.Wait() // reports the kill
	delete(c.procs, id)
}

// StartNode starts a node that is not running.
func (c *Cluster) StartNode(id string) {
	c.T.Helper()
	if c.binary != "" {
		c.startProcess(id)
		return
	}
	cl := c.config
	cl.CertDir = filepath.Join(c.Certs, id)
	n, err := node.Start(c.nodes[id], cl, node.Options{Dial: c.Net.dialer(id), Tune: c.tune}, c.log())
	require.NoError(c.T, err)
	c.Nodes[id] = n
}

// StopNode stops a node.
func (c *Cluster) StopNode(id string) {
	c.T.Helper()
	require.NoError(c.T, c.Nodes[id].Close())
	delete(c.Nodes, id)
}

// Dir returns a node's data directory.
func (c *Cluster) Dir(id string) string { return c.nodes[id].DataDir }

// Address returns a node's gRPC address.
func (c *Cluster) Address(id string) string { return c.nodes[id].GRPCAddress }

// Eventually waits for a condition.
func (c *Cluster) Eventually(what string, ok func() bool) {
	c.T.Helper()
	require.Eventually(c.T, ok, Patience, 20*time.Millisecond, what)
}

// Create makes a collection.
func (c *Cluster) Create(shards, replicas int, ack string, change func(*vector.Collection)) *vector.Collection {
	c.T.Helper()
	def := &vector.Collection{
		ID: uuid.NewString(), Tenant: uuid.NewString(), Dim: 8, Metric: "l2", Shards: shards, Replicas: replicas, Ack: ack, M: 16, EfConstruction: 100,
	}
	if change != nil {
		change(def)
	}
	ctx, cancel := context.WithTimeout(context.Background(), Patience)
	defer cancel()
	require.NoError(c.T, c.Store.Create(ctx, *def))
	return def
}

// Shard returns the newest map entry of a shard.
func (c *Cluster) Shard(def *vector.Collection, s int) metadata.Shard {
	if col := c.Store.State().Collections[def.ID]; col != nil {
		return col.Shards[s]
	}
	return metadata.Shard{}
}

// InSync reports whether every replica of a collection is ready and has every record.
func (c *Cluster) InSync(def *vector.Collection) bool {
	st, err := c.Store.Status(context.Background())
	if err != nil {
		return false
	}
	found := 0
	for _, s := range st.Shards {
		if s.Collection != def.ID {
			continue
		}
		found++
		if s.Primary == "" || s.Learner != "" || len(c.Shard(def, s.Shard).CatchingUp) > 0 {
			return false
		}
		for _, r := range s.Replicas {
			if (r.State != "primary" && r.State != "follower") || r.Lag > 0 || r.Applied != r.LastLSN {
				return false
			}
		}
	}
	return found == def.Shards
}
