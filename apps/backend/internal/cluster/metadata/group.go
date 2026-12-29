package metadata

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"
	"github.com/rs/zerolog"
)

const (
	applyTimeout   = 2 * time.Second
	transportConns = 3
	keepSnapshots  = 2
	// raftTimeout is how long members wait for each other. The library's leader lease of 500 ms ended during
	// short stalls of a busy machine, and every new election delays failovers of shards.
	raftTimeout = 1500 * time.Millisecond
)

// ErrNoLeader means that the group cannot decide anything right now.
var ErrNoLeader = errors.New("metadata: no leader")

// GroupOptions configures this node's part of the Raft group.
type GroupOptions struct {
	ID     string
	Dir    string
	Stream raft.StreamLayer
	// Voters maps the first members to their Raft addresses. All of them start with the same list.
	Voters map[string]string
	Log    zerolog.Logger
}

// Group is this node's member of the metadata group.
type Group struct {
	raft  *raft.Raft
	store *raftboltdb.BoltStore
	trans *raft.NetworkTransport

	mu      sync.RWMutex
	state   *State // never changed; replaced by a new one
	changed chan struct{}
}

// Result is the outcome of a command.
type Result struct {
	Version uint64
	Epoch   uint64
	err     error
}

// Open starts the member and recovers its state from disk.
func Open(o GroupOptions) (_ *Group, err error) {
	if err := os.MkdirAll(o.Dir, 0o750); err != nil {
		return nil, fmt.Errorf("metadata: create directory: %w", err)
	}
	g := &Group{state: NewState(), changed: make(chan struct{})}
	logger := hclog.New(&hclog.LoggerOptions{Name: "raft", Level: hclog.Warn, Output: logWriter{o.Log}, DisableTime: true})
	c := raft.DefaultConfig()
	c.LocalID, c.Logger = raft.ServerID(o.ID), logger
	c.HeartbeatTimeout, c.ElectionTimeout, c.LeaderLeaseTimeout = raftTimeout, raftTimeout, raftTimeout
	if g.store, err = raftboltdb.NewBoltStore(filepath.Join(o.Dir, "raft.db")); err != nil {
		return nil, fmt.Errorf("metadata: open raft log: %w", err)
	}
	defer func() {
		if err != nil {
			_ = g.store.Close()
		}
	}()
	snaps, err := raft.NewFileSnapshotStoreWithLogger(o.Dir, keepSnapshots, logger)
	if err != nil {
		return nil, fmt.Errorf("metadata: snapshots: %w", err)
	}
	g.trans = raft.NewNetworkTransportWithConfig(&raft.NetworkTransportConfig{
		Stream: o.Stream, MaxPool: transportConns, Timeout: applyTimeout, Logger: logger,
	})
	known, err := raft.HasExistingState(g.store, g.store, snaps)
	if err != nil {
		return nil, fmt.Errorf("metadata: read raft state: %w", err)
	}
	if _, voter := o.Voters[o.ID]; voter && !known {
		var members raft.Configuration
		for id, addr := range o.Voters {
			members.Servers = append(members.Servers, raft.Server{ID: raft.ServerID(id), Address: raft.ServerAddress(addr)})
		}
		if err := raft.BootstrapCluster(c, g.store, g.store, snaps, g.trans, members); err != nil {
			return nil, fmt.Errorf("metadata: bootstrap: %w", err)
		}
	}
	if g.raft, err = raft.NewRaft(c, (*machine)(g), g.store, g.store, snaps, g.trans); err != nil {
		return nil, fmt.Errorf("metadata: start raft: %w", err)
	}
	return g, nil
}

// Close stops the member.
func (g *Group) Close() error {
	return errors.Join(g.raft.Shutdown().Error(), g.trans.Close(), g.store.Close())
}

// State returns the newest state known here. The caller must not change it.
func (g *Group) State() *State {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.state
}

// Watch returns the state and a channel that is closed when there is a newer one.
func (g *Group) Watch() (*State, <-chan struct{}) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.state, g.changed
}

// IsLeader reports whether this node leads the group.
func (g *Group) IsLeader() bool { return g.raft.State() == raft.Leader }

// Term returns the current Raft term.
func (g *Group) Term() uint64 { return g.raft.CurrentTerm() }

// Barrier waits until everything committed so far is part of State. A new leader needs it before it decides.
func (g *Group) Barrier() error {
	if err := g.raft.Barrier(applyTimeout).Error(); err != nil {
		return fmt.Errorf("%w: %w", ErrNoLeader, err)
	}
	return nil
}

// Leader returns the ID of the leader, or an empty string.
func (g *Group) Leader() string {
	_, id := g.raft.LeaderWithID()
	return string(id)
}

// Apply commits a command. It works only on the leader.
func (g *Group) Apply(ctx context.Context, c *Command) (Result, error) {
	timeout := applyTimeout
	if d, ok := ctx.Deadline(); ok {
		timeout = min(timeout, time.Until(d))
	}
	if timeout <= 0 {
		return Result{}, context.DeadlineExceeded
	}
	f := g.raft.Apply(c.Encode(), timeout)
	done := make(chan error, 1)
	go func() { done <- f.Error() }()
	select {
	case err := <-done:
		if err != nil {
			return Result{}, fmt.Errorf("%w: %w", ErrNoLeader, err)
		}
	case <-ctx.Done():
		return Result{}, ctx.Err()
	}
	r, ok := f.Response().(Result)
	if !ok {
		return Result{}, errors.New("metadata: unexpected response")
	}
	return r, r.err
}

// AddNonvoter lets a node follow the group without a vote.
func (g *Group) AddNonvoter(id, addr string) error {
	cfg := g.raft.GetConfiguration()
	if err := cfg.Error(); err != nil {
		return fmt.Errorf("metadata: read members: %w", err)
	}
	for _, s := range cfg.Configuration().Servers {
		if string(s.ID) == id && string(s.Address) == addr {
			return nil
		}
	}
	if err := g.raft.AddNonvoter(raft.ServerID(id), raft.ServerAddress(addr), 0, applyTimeout).Error(); err != nil {
		return fmt.Errorf("%w: add node: %w", ErrNoLeader, err)
	}
	return nil
}

func (g *Group) replace(s *State) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.state = s
	close(g.changed)
	g.changed = make(chan struct{})
}

// machine is the Group as Raft sees it.
type machine Group

func (m *machine) Apply(l *raft.Log) any {
	g := (*Group)(m)
	var c Command
	if err := json.Unmarshal(l.Data, &c); err != nil {
		return Result{err: fmt.Errorf("%w: %w", ErrRefused, err)}
	}
	next := g.State().Clone()
	err := next.Apply(&c)
	if err == nil {
		g.replace(next)
	} else {
		next = g.State()
	}
	r := Result{Version: next.Version, err: err}
	if col := next.Collections[c.Collection]; col != nil && c.Shard >= 0 && c.Shard < len(col.Shards) {
		r.Epoch = col.Shards[c.Shard].Epoch
	}
	return r
}

func (m *machine) Snapshot() (raft.FSMSnapshot, error) {
	return snapshot{(*Group)(m).State()}, nil
}

func (m *machine) Restore(r io.ReadCloser) error {
	defer func() { _ = r.Close() }()
	s := NewState()
	if err := json.NewDecoder(r).Decode(s); err != nil {
		return fmt.Errorf("metadata: restore: %w", err)
	}
	(*Group)(m).replace(s)
	return nil
}

type snapshot struct{ state *State }

func (s snapshot) Persist(sink raft.SnapshotSink) error {
	if err := json.NewEncoder(sink).Encode(s.state); err != nil {
		return errors.Join(err, sink.Cancel())
	}
	return sink.Close()
}

func (snapshot) Release() {}

type logWriter struct{ zerolog.Logger }

func (w logWriter) Write(b []byte) (int, error) {
	w.Warn().Str("component", "raft").Msg(string(b[:max(len(b)-1, 0)]))
	return len(b), nil
}

// Addr is an address as other nodes see it.
type Addr string

// Network implements net.Addr.
func (Addr) Network() string { return "tcp" }

func (a Addr) String() string { return string(a) }

var _ net.Addr = Addr("")
