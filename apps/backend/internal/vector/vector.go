// Package vector defines what the API needs from the data plane. The cluster coordinator implements Store,
// and package local implements it in one process for tests.
package vector

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"vectordb/internal/engine/distance"
	"vectordb/internal/engine/hnsw"
	"vectordb/internal/engine/planner"
	"vectordb/internal/engine/schema"
	"vectordb/internal/engine/shard"
)

// Acknowledgement policies.
const (
	AckQuorum  = "quorum"
	AckPrimary = "primary"
	AckAll     = "all"
)

// Consistency levels for reads.
const (
	Bounded = "bounded"
	Session = "session"
	Primary = "primary"
)

// Collection is the definition the data plane needs.
type Collection struct {
	ID             string         `json:"id"`
	Tenant         string         `json:"tenant"`
	Dim            int            `json:"dim"`
	Metric         string         `json:"metric"`
	Fields         []schema.Field `json:"fields"`
	Shards         int            `json:"shards"`
	Replicas       int            `json:"replicas"`
	Ack            string         `json:"ack"`
	M              int            `json:"m"`
	EfConstruction int            `json:"ef_construction"`
}

// ShardOptions converts the definition to engine options.
func (c *Collection) ShardOptions() (shard.Options, error) {
	m, err := distance.Parse(c.Metric)
	if err != nil {
		return shard.Options{}, err
	}
	s, err := schema.New(c.Fields)
	if err != nil {
		return shard.Options{}, err
	}
	return shard.Options{Dim: c.Dim, Metric: m, Schema: s, HNSW: hnsw.Config{M: c.M, EfConstruction: c.EfConstruction}}, nil
}

// Errors that every Store uses.
var (
	ErrNotFound       = errors.New("collection not found in the cluster")
	ErrUnavailable    = errors.New("shard unavailable")
	ErrUnknownOutcome = errors.New("write outcome unknown")
	ErrOverloaded     = errors.New("shard overloaded")
	ErrStaleSession   = errors.New("no replica has reached the session's writes")
	ErrInvalid        = errors.New("invalid request")
)

// ItemResult is the outcome of one operation in a batch. Err is nil if it was committed.
type ItemResult struct {
	Found bool
	Err   error
}

// WriteResult is the outcome of a batch.
type WriteResult struct {
	Items []ItemResult
	// LSNs holds the last committed LSN of every shard written to.
	LSNs map[int]uint64
}

// SearchRequest is one query.
type SearchRequest struct {
	Vector       []float32
	K            int
	Ef           int
	Filter       json.RawMessage // the client's filter; the tenant condition is added by the store
	Strategy     planner.Strategy
	Consistency  string
	Session      map[int]uint64
	AllowPartial bool
	Timeout      time.Duration
}

// Hit is one result.
type Hit struct {
	ID         string          `json:"id"`
	Distance   float32         `json:"distance"`
	Attributes json.RawMessage `json:"attributes"`
}

// MissingShard names a shard that did not answer.
type MissingShard struct {
	Shard  int    `json:"shard"`
	Reason string `json:"reason"`
}

// SearchResult is the merged answer.
type SearchResult struct {
	Hits    []Hit
	Stale   bool
	Total   int
	Missing []MissingShard
	Plans   map[string]int
}

// Complete reports whether every shard answered (rule R8).
func (r *SearchResult) Complete() bool { return len(r.Missing) == 0 }

// Item is one stored item.
type Item struct {
	ID         string          `json:"id"`
	Attributes json.RawMessage `json:"attributes"`
	Vector     []float32       `json:"vector,omitempty"`
}

// Store is the data plane. Create, Drop and MoveShard can be repeated safely.
type Store interface {
	Create(ctx context.Context, c Collection) error
	Drop(ctx context.Context, id string) error
	Write(ctx context.Context, c *Collection, ops []shard.Op) (*WriteResult, error)
	Get(ctx context.Context, c *Collection, id string, consistency string, session map[int]uint64) (*Item, error)
	Search(ctx context.Context, c *Collection, r SearchRequest) (*SearchResult, error)
	Snapshot(ctx context.Context, id, name string) error
	MoveShard(ctx context.Context, m ShardMove) error
	Status(ctx context.Context) (*ClusterStatus, error)
	// Items returns the last known number of items in a collection.
	Items(id string) int64
}

// ShardMove replaces one replica of a shard.
type ShardMove struct {
	Collection string `json:"collection"`
	Shard      int    `json:"shard"`
	From       string `json:"from"`
	To         string `json:"to"`
}

// ClusterStatus describes nodes and shards for operators.
type ClusterStatus struct {
	MapVersion uint64        `json:"map_version"`
	Leader     string        `json:"metadata_leader"`
	Nodes      []NodeStatus  `json:"nodes"`
	Shards     []ShardStatus `json:"shards"`
}

// NodeStatus describes one node.
type NodeStatus struct {
	ID      string `json:"id"`
	Address string `json:"address"`
	Up      bool   `json:"up"`
	Kernel  string `json:"kernel"`
}

// ShardStatus describes one shard.
type ShardStatus struct {
	Collection string          `json:"collection"`
	Shard      int             `json:"shard"`
	Epoch      uint64          `json:"epoch"`
	Primary    string          `json:"primary"`
	Learner    string          `json:"learner,omitempty"`
	Replicas   []ReplicaStatus `json:"replicas"`
}

// ReplicaStatus describes one replica.
type ReplicaStatus struct {
	Node    string `json:"node"`
	Items   int64  `json:"items"`
	LastLSN uint64 `json:"last_lsn"`
	Applied uint64 `json:"applied_lsn"`
	Lag     uint64 `json:"lag"`
	State   string `json:"state"`
}

// EncodeToken makes the consistency token that a session read sends back. It is a hint about the past, not
// a secret: a forged one can only make the sender's own reads fail.
func EncodeToken(collection string, lsns map[int]uint64) string {
	parts := []string{collection}
	for _, s := range slices.Sorted(maps.Keys(lsns)) {
		parts = append(parts, fmt.Sprintf("%d:%d", s, lsns[s]))
	}
	return base64.RawURLEncoding.EncodeToString([]byte(strings.Join(parts, ",")))
}

// DecodeTokens merges tokens, keeping the highest LSN of each shard.
func DecodeTokens(collection string, tokens []string) (map[int]uint64, error) {
	out := map[int]uint64{}
	for _, t := range tokens {
		raw, err := base64.RawURLEncoding.DecodeString(t)
		if err != nil {
			return nil, fmt.Errorf("%w: consistency token", ErrInvalid)
		}
		parts := strings.Split(string(raw), ",")
		if parts[0] != collection {
			return nil, fmt.Errorf("%w: the consistency token belongs to another collection", ErrInvalid)
		}
		for _, p := range parts[1:] {
			a, b, _ := strings.Cut(p, ":")
			s, err1 := strconv.Atoi(a)
			lsn, err2 := strconv.ParseUint(b, 10, 64)
			if err1 != nil || err2 != nil {
				return nil, fmt.Errorf("%w: consistency token", ErrInvalid)
			}
			out[s] = max(out[s], lsn)
		}
	}
	return out, nil
}
