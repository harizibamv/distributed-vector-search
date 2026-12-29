// Package metadata keeps the cluster's shared facts: nodes, collections, and who holds and leads each shard.
// A Raft group replicates them. Vectors never pass through it.
//
// State is a pure state machine, so that the replication simulation can use the real one.
package metadata

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"

	"vectordb/internal/vector"
)

// Node is a member of the cluster.
type Node struct {
	ID     string `json:"id"`
	GRPC   string `json:"grpc"`
	Raft   string `json:"raft"`
	Kernel string `json:"kernel"`
	Up     bool   `json:"up"`
}

// Shard says who holds a shard and who leads it.
type Shard struct {
	// Epoch numbers the terms of primaries. It only grows. An epoch has at most one primary.
	Epoch uint64 `json:"epoch"`
	// Primary is empty while an election is needed.
	Primary string `json:"primary"`
	// Continues is the epoch that Primary led before, if it moved to this epoch without an election.
	Continues uint64 `json:"continues,omitempty"`
	// Active is the newest epoch in which a majority stored a record. Membership changes wait until it
	// reaches Epoch, because only neighbouring memberships have overlapping majorities.
	Active uint64 `json:"active"`

	Members []string `json:"members"`
	// CatchingUp lists members that lost their data. Their logs no longer hold all that they acknowledged,
	// so they count neither for commits nor in elections until they have everything again.
	CatchingUp []string `json:"catching_up,omitempty"`
	// Learner receives data but is not a member yet.
	Learner string `json:"learner,omitempty"`
	// Instances identifies each replica's data directory. A new one means that the old data is gone.
	Instances map[string]string `json:"instances"`
}

// Counts reports whether a node's acknowledgement and vote are valid.
func (s *Shard) Counts(node string) bool {
	return slices.Contains(s.Members, node) && !slices.Contains(s.CatchingUp, node)
}

// Quorum returns the size of a majority.
func (s *Shard) Quorum() int { return len(s.Members)/2 + 1 }

// Holds reports whether a node should have a replica.
func (s *Shard) Holds(node string) bool { return s.Learner == node || slices.Contains(s.Members, node) }

func (s *Shard) clone() Shard {
	c := *s
	c.Members, c.CatchingUp, c.Instances = slices.Clone(s.Members), slices.Clone(s.CatchingUp), maps.Clone(s.Instances)
	return c
}

func (s *Shard) nextEpoch(primary string) {
	s.Continues = 0
	if primary != "" {
		s.Continues = s.Epoch
	}
	s.Epoch++
	s.Primary = primary
}

// Collection is a definition with its shards.
type Collection struct {
	Def    vector.Collection `json:"def"`
	Shards []Shard           `json:"shards"`
}

// State is everything the group agrees on.
type State struct {
	Version     uint64                 `json:"version"`
	Nodes       map[string]*Node       `json:"nodes"`
	Collections map[string]*Collection `json:"collections"`
	// Dropped remembers deleted collections, so that a late job cannot create one again.
	Dropped map[string]bool `json:"dropped"`
}

// NewState returns an empty state.
func NewState() *State {
	return &State{Nodes: map[string]*Node{}, Collections: map[string]*Collection{}, Dropped: map[string]bool{}}
}

// Clone returns an independent copy.
func (s *State) Clone() *State {
	c := NewState()
	c.Version = s.Version
	maps.Copy(c.Dropped, s.Dropped)
	for id, n := range s.Nodes {
		v := *n
		c.Nodes[id] = &v
	}
	for id, col := range s.Collections {
		v := &Collection{Def: col.Def, Shards: make([]Shard, len(col.Shards))}
		for i := range col.Shards {
			v.Shards[i] = col.Shards[i].clone()
		}
		c.Collections[id] = v
	}
	return c
}

// Command types.
const (
	CmdRegisterNode     = "register_node"
	CmdSetNodeUp        = "set_node_up"
	CmdCreateCollection = "create_collection"
	CmdDropCollection   = "drop_collection"
	CmdOpenReplica      = "open_replica"
	CmdBeginElection    = "begin_election"
	CmdElect            = "elect"
	CmdActivated        = "activated"
	CmdReplicaReady     = "replica_ready"
	CmdAddLearner       = "add_learner"
	CmdRemoveLearner    = "remove_learner"
	CmdRemoveMember     = "remove_member"
)

// Command is one change. Which fields matter depends on the type.
type Command struct {
	Type       string             `json:"type"`
	Node       *Node              `json:"node,omitempty"`
	Up         bool               `json:"up,omitempty"`
	Collection string             `json:"collection,omitempty"`
	Def        *vector.Collection `json:"def,omitempty"`
	Placement  [][]string         `json:"placement,omitempty"`
	Shard      int                `json:"shard,omitempty"`
	NodeID     string             `json:"node_id,omitempty"`
	Instance   string             `json:"instance,omitempty"`
	// Epoch is the epoch the sender believes in. The command is refused if it has changed.
	Epoch uint64 `json:"epoch,omitempty"`
}

// ErrRefused means that a command does not fit the current state.
var ErrRefused = errors.New("metadata: refused")

func refuse(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{ErrRefused}, args...)...)
}

// Apply changes the state. It must be deterministic. A refused command changes nothing.
func (s *State) Apply(c *Command) error {
	if err := s.apply(c); err != nil {
		return err
	}
	s.Version++
	return nil
}

func (s *State) apply(c *Command) error {
	switch c.Type {
	case CmdRegisterNode:
		if c.Node == nil || c.Node.ID == "" {
			return refuse("a node needs an ID")
		}
		for _, n := range s.Nodes {
			if n.ID != c.Node.ID && n.Kernel != c.Node.Kernel {
				// Different kernels round differently, so replicas would rank results differently (rule R5).
				return refuse("node %s computes distances with %s, but node %s uses %s", c.Node.ID, c.Node.Kernel, n.ID, n.Kernel)
			}
		}
		n := *c.Node
		n.Up = true
		s.Nodes[n.ID] = &n
		return nil
	case CmdSetNodeUp:
		n := s.Nodes[c.NodeID]
		if n == nil {
			return refuse("unknown node %s", c.NodeID)
		}
		if n.Up == c.Up {
			return refuse("no change")
		}
		n.Up = c.Up
		return nil
	case CmdCreateCollection:
		return s.create(c)
	case CmdDropCollection:
		if s.Dropped[c.Collection] {
			return refuse("already dropped")
		}
		delete(s.Collections, c.Collection)
		s.Dropped[c.Collection] = true
		return nil
	}
	col := s.Collections[c.Collection]
	if col == nil || c.Shard < 0 || c.Shard >= len(col.Shards) {
		return refuse("unknown shard %s/%d", c.Collection, c.Shard)
	}
	return col.Shards[c.Shard].apply(s, c)
}

func (s *State) create(c *Command) error {
	if c.Def == nil || len(c.Placement) != c.Def.Shards {
		return refuse("the placement does not fit the definition")
	}
	if s.Dropped[c.Def.ID] {
		return refuse("collection %s was dropped", c.Def.ID)
	}
	if s.Collections[c.Def.ID] != nil {
		return refuse("collection %s exists", c.Def.ID)
	}
	col := &Collection{Def: *c.Def}
	for _, members := range c.Placement {
		if len(members) != c.Def.Replicas {
			return refuse("the placement does not fit the definition")
		}
		for i, m := range members {
			if s.Nodes[m] == nil || slices.Contains(members[:i], m) {
				return refuse("bad placement")
			}
		}
		col.Shards = append(col.Shards, Shard{Epoch: 1, Members: slices.Clone(members), Instances: map[string]string{}})
	}
	s.Collections[c.Def.ID] = col
	return nil
}

func (s *Shard) apply(st *State, c *Command) error {
	// Opening a replica is about a disk, not about an epoch. Every other command must know the current epoch.
	if c.Type != CmdOpenReplica && c.Epoch != s.Epoch {
		return refuse("epoch is %d, not %d", s.Epoch, c.Epoch)
	}
	// Two changes of membership without a stored record between them could skip a common majority.
	settled := s.Active == s.Epoch && s.Primary != ""
	switch c.Type {
	case CmdOpenReplica:
		return s.open(c)
	case CmdBeginElection:
		if s.Primary == "" {
			return refuse("an election is already running")
		}
		s.nextEpoch("")
	case CmdElect:
		if s.Primary != "" {
			return refuse("epoch %d already has a primary", s.Epoch)
		}
		if !s.Counts(c.NodeID) {
			return refuse("%s cannot lead", c.NodeID)
		}
		s.Primary = c.NodeID
	case CmdActivated:
		if s.Primary != c.NodeID || s.Active == s.Epoch {
			return refuse("nothing to activate")
		}
		s.Active = s.Epoch
	case CmdReplicaReady:
		if s.Instances[c.NodeID] != c.Instance {
			return refuse("the replica was replaced")
		}
		if i := slices.Index(s.CatchingUp, c.NodeID); i >= 0 {
			s.CatchingUp = slices.Delete(s.CatchingUp, i, i+1)
			return nil
		}
		if s.Learner != c.NodeID || !settled {
			return refuse("%s cannot become a member now", c.NodeID)
		}
		s.Members, s.Learner = append(s.Members, c.NodeID), ""
		s.nextEpoch(s.Primary)
	case CmdAddLearner:
		if st.Nodes[c.NodeID] == nil || s.Learner != "" || s.Holds(c.NodeID) {
			return refuse("%s cannot become a learner", c.NodeID)
		}
		s.Learner = c.NodeID
	case CmdRemoveLearner:
		if s.Learner != c.NodeID || c.NodeID == "" {
			return refuse("%s is not the learner", c.NodeID)
		}
		delete(s.Instances, c.NodeID)
		s.Learner = ""
	case CmdRemoveMember:
		i := slices.Index(s.Members, c.NodeID)
		if i < 0 || len(s.Members) == 1 || !settled {
			return refuse("%s cannot be removed now", c.NodeID)
		}
		s.Members = slices.Delete(s.Members, i, i+1)
		s.CatchingUp = slices.DeleteFunc(s.CatchingUp, func(n string) bool { return n == c.NodeID })
		delete(s.Instances, c.NodeID)
		if s.Primary == c.NodeID {
			s.nextEpoch("")
		} else {
			s.nextEpoch(s.Primary)
		}
	default:
		return refuse("unknown command %q", c.Type)
	}
	return nil
}

func (s *Shard) open(c *Command) error {
	if !s.Holds(c.NodeID) || c.Instance == "" {
		return refuse("%s has no replica here", c.NodeID)
	}
	old := s.Instances[c.NodeID]
	if old == c.Instance {
		return nil // asking twice does no harm
	}
	s.Instances[c.NodeID] = c.Instance
	if old == "" || s.Learner == c.NodeID {
		return nil // it never acknowledged anything that counts
	}
	if s.Active > 0 && !slices.Contains(s.CatchingUp, c.NodeID) {
		s.CatchingUp = append(s.CatchingUp, c.NodeID)
	}
	if s.Primary == c.NodeID {
		s.nextEpoch("")
	}
	return nil
}

// Encode returns the command as bytes.
func (c *Command) Encode() []byte {
	b, err := json.Marshal(c)
	if err != nil {
		panic(err) // the type holds nothing that JSON cannot express
	}
	return b
}

// Place chooses nodes for new shards. Every replica of a shard is on another node, and the nodes with the
// fewest replicas are filled first. The first node of each list is the one that should lead.
func (s *State) Place(shards, replicas int) ([][]string, error) {
	load := map[string]int{}
	for id, n := range s.Nodes {
		if n.Up {
			load[id] = 0
		}
	}
	if len(load) < replicas {
		return nil, fmt.Errorf("%w: %d replicas need as many nodes, and %d are up", vector.ErrInvalid, replicas, len(load))
	}
	leads := map[string]int{}
	for _, c := range s.Collections {
		for i := range c.Shards {
			for _, m := range c.Shards[i].Members {
				if _, ok := load[m]; ok {
					load[m]++
				}
			}
			leads[c.Shards[i].Primary]++
		}
	}
	out := make([][]string, shards)
	for i := range out {
		nodes := slices.SortedFunc(maps.Keys(load), func(a, b string) int {
			if load[a] != load[b] {
				return load[a] - load[b]
			}
			if a < b {
				return -1
			}
			return 1
		})[:replicas]
		slices.SortStableFunc(nodes, func(a, b string) int { return leads[a] - leads[b] })
		leads[nodes[0]]++
		for _, n := range nodes {
			load[n]++
		}
		out[i] = nodes
	}
	return out, nil
}
