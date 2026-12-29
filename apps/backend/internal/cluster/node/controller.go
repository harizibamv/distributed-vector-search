package node

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"vectordb/internal/cluster/metadata"
	"vectordb/internal/cluster/replication"
)

const (
	controlEvery = 100 * time.Millisecond
	// downAfter is the silence after which a node counts as dead.
	downAfter = 3 * time.Second
	// stragglers is how long an election waits for more votes once it has enough. A vote from the old primary
	// ends its lease at once.
	stragglers    = 100 * time.Millisecond
	maxElections  = 32
	electionLimit = 10 * time.Second
)

// controller watches nodes and names primaries. It acts only on the leader of the metadata group.
type controller struct {
	n *Node

	mu       sync.Mutex
	term     uint64 // the Raft term in which this node may decide
	since    time.Time
	seen     map[string]time.Time
	electing map[replication.Key]bool
	running  sync.WaitGroup
}

func newController(n *Node) *controller {
	return &controller{n: n, seen: map[string]time.Time{}, electing: map[replication.Key]bool{}}
}

func (c *controller) run() {
	defer c.running.Wait()
	t := time.NewTicker(controlEvery)
	defer t.Stop()
	for {
		select {
		case <-c.n.ctx.Done():
			return
		case <-t.C:
			if c.lead() {
				c.checkNodes()
				c.checkShards()
			}
		}
	}
}

// lead reports whether this node may decide. A new leader first waits for its own state to be complete, and gives
// every node time to report.
func (c *controller) lead() bool {
	g := c.n.group
	term := g.Term()
	if !g.IsLeader() {
		return false
	}
	c.mu.Lock()
	known := c.term == term
	c.mu.Unlock()
	if known {
		return true
	}
	if err := g.Barrier(); err != nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.term, c.since = term, time.Now()
	clear(c.seen)
	c.n.log.Info().Uint64("term", term).Msg("leading the metadata group")
	return true
}

func (c *controller) established() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.term == c.n.group.Term() && c.n.group.IsLeader()
}

func (c *controller) heartbeat(id string) (uint64, error) {
	if !c.established() {
		return 0, metadata.ErrNoLeader
	}
	st := c.n.group.State()
	if st.Nodes[id] == nil {
		return 0, status.Error(codes.NotFound, "unknown node")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seen[id] = time.Now()
	return st.Version, nil
}

func (c *controller) join(ctx context.Context, node *metadata.Node) error {
	if !c.established() {
		return metadata.ErrNoLeader
	}
	// Check first: a node with another kernel must not enter the group either.
	if err := c.n.group.State().Clone().Apply(&metadata.Command{Type: metadata.CmdRegisterNode, Node: node}); err != nil {
		return err
	}
	if err := c.n.group.AddNonvoter(node.ID, node.Raft); err != nil {
		return err
	}
	_, err := c.n.group.Apply(ctx, &metadata.Command{Type: metadata.CmdRegisterNode, Node: node})
	if err == nil {
		c.mu.Lock()
		c.seen[node.ID] = time.Now()
		c.mu.Unlock()
	}
	return err
}

// apply commits a command. Creating and dropping can be repeated.
func (c *controller) apply(ctx context.Context, cmd *metadata.Command) (metadata.Result, error) {
	if !c.established() {
		return metadata.Result{}, metadata.ErrNoLeader
	}
	st := c.n.group.State()
	switch cmd.Type {
	case metadata.CmdCreateCollection:
		if cmd.Def != nil && st.Collections[cmd.Def.ID] != nil {
			return metadata.Result{Version: st.Version}, nil
		}
		if cmd.Def != nil && cmd.Placement == nil {
			p, err := st.Place(cmd.Def.Shards, cmd.Def.Replicas)
			if err != nil {
				return metadata.Result{}, err
			}
			cmd.Placement = p
		}
	case metadata.CmdDropCollection:
		if st.Dropped[cmd.Collection] {
			return metadata.Result{Version: st.Version}, nil
		}
	}
	return c.n.group.Apply(ctx, cmd)
}

func (c *controller) commit(cmd *metadata.Command) {
	ctx, cancel := context.WithTimeout(c.n.ctx, callTimeout)
	defer cancel()
	if _, err := c.n.group.Apply(ctx, cmd); err != nil && !errors.Is(err, metadata.ErrRefused) && c.n.ctx.Err() == nil {
		c.n.log.Warn().Err(err).Str("command", cmd.Type).Msg("cannot change the metadata")
	}
}

func (c *controller) checkNodes() {
	now := time.Now()
	for id, node := range c.n.group.State().Nodes {
		c.mu.Lock()
		last, ok := c.seen[id]
		if !ok {
			last = c.since
		}
		c.mu.Unlock()
		if up := now.Sub(last) < downAfter; up != node.Up && (ok || !up) {
			c.n.log.Warn().Str("member", id).Bool("up", up).Msg("node changed state")
			c.commit(&metadata.Command{Type: metadata.CmdSetNodeUp, NodeID: id, Up: up})
		}
	}
}

func (c *controller) checkShards() {
	st := c.n.group.State()
	for id, col := range st.Collections {
		for i := range col.Shards {
			s := &col.Shards[i]
			k := replication.Key{Collection: id, Shard: i}
			if s.Primary != "" {
				if node := st.Nodes[s.Primary]; node == nil || !node.Up {
					c.commit(&metadata.Command{Type: metadata.CmdBeginElection, Collection: id, Shard: i, Epoch: s.Epoch})
				}
				continue
			}
			c.mu.Lock()
			if !c.electing[k] && len(c.electing) < maxElections {
				c.electing[k] = true
				c.running.Go(func() {
					c.elect(k, s)
					c.mu.Lock()
					delete(c.electing, k)
					c.mu.Unlock()
				})
			}
			c.mu.Unlock()
		}
	}
}

// elect finds a primary for the shard's current epoch. If it fails, the control loop starts it again.
func (c *controller) elect(k replication.Key, s *metadata.Shard) {
	start := time.Now()
	ctx, cancel := context.WithTimeout(c.n.ctx, electionLimit)
	defer cancel()
	winner, wait, ok := c.poll(ctx, k, s)
	if !ok {
		select { // too few replicas answered; do not flood them
		case <-ctx.Done():
		case <-time.After(controlEvery):
		}
		return
	}
	select {
	case <-ctx.Done():
		return
	case <-time.After(wait):
	}
	c.commit(&metadata.Command{Type: metadata.CmdElect, Collection: k.Collection, Shard: k.Shard, NodeID: winner, Epoch: s.Epoch})
	c.n.log.Info().Stringer("shard", k).Uint64("epoch", s.Epoch).Str("primary", winner).
		Dur("lease_wait", wait).Dur("took", time.Since(start)).Msg("elected a primary")
}

func (c *controller) poll(ctx context.Context, k replication.Key, s *metadata.Shard) (winner string, wait time.Duration, ok bool) {
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	answers := make(chan *replication.Vote, len(s.Members))
	for _, m := range s.Members {
		go func() {
			v, err := c.n.vote(ctx, m, k, s.Epoch)
			if err != nil {
				v = &replication.Vote{Node: m}
			}
			answers <- v
		}()
	}
	var votes []*replication.Vote
	var enough <-chan time.Time
	for range s.Members {
		select {
		case v := <-answers:
			votes = append(votes, v)
		case <-enough:
			return replication.Choose(s, votes, s.Members[0])
		}
		if _, _, ok := replication.Choose(s, votes, s.Members[0]); ok && enough == nil {
			enough = time.After(stragglers)
		}
	}
	return replication.Choose(s, votes, s.Members[0])
}

func (n *Node) vote(ctx context.Context, node string, k replication.Key, epoch uint64) (*replication.Vote, error) {
	if node != n.c.ID {
		return n.trans.AcceptEpoch(ctx, node, k, epoch)
	}
	r, err := n.byKey(k.Collection, uint32(k.Shard))
	if err != nil {
		return nil, err
	}
	v, err := r.HandleAcceptEpoch(ctx, epoch)
	if err != nil {
		return nil, fmt.Errorf("node: vote: %w", err)
	}
	return v, nil
}
