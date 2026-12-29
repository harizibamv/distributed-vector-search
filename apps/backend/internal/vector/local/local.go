// Package local is a Store in one process with one shard per collection. Tests of the API use it: the engine
// is real, and only the network is missing.
package local

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"vectordb/internal/engine/filter"
	"vectordb/internal/engine/shard"
	"vectordb/internal/vector"
)

// Store keeps its data below one directory.
type Store struct {
	dir string
	mu  sync.RWMutex
	m   map[string]*collection
}

type collection struct {
	def   vector.Collection
	shard *shard.Shard
	opts  shard.Options
}

// New returns an empty store.
func New(dir string) *Store { return &Store{dir: dir, m: map[string]*collection{}} }

// Close closes all shards.
func (s *Store) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range s.m {
		_ = c.shard.Close()
	}
	s.m = map[string]*collection{}
}

// Create implements vector.Store.
func (s *Store) Create(_ context.Context, def vector.Collection) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.m[def.ID]; ok {
		return nil
	}
	o, err := def.ShardOptions()
	if err != nil {
		return err
	}
	o.AutoCommit = true
	sh, err := shard.Open(filepath.Join(s.dir, def.ID), o)
	if err != nil {
		return err
	}
	s.m[def.ID] = &collection{def, sh, o}
	return nil
}

// Drop implements vector.Store.
func (s *Store) Drop(_ context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if c, ok := s.m[id]; ok {
		_ = c.shard.Close()
		delete(s.m, id)
	}
	return os.RemoveAll(filepath.Join(s.dir, id))
}

func (s *Store) get(id, tenant string) (*collection, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	c, ok := s.m[id]
	if !ok || c.def.Tenant != tenant {
		return nil, vector.ErrNotFound
	}
	return c, nil
}

// Write implements vector.Store.
func (s *Store) Write(_ context.Context, def *vector.Collection, ops []shard.Op) (*vector.WriteResult, error) {
	c, err := s.get(def.ID, def.Tenant)
	if err != nil {
		return nil, err
	}
	res, err := c.shard.Write(1, ops)
	if errors.Is(err, shard.ErrOverloaded) {
		return nil, vector.ErrOverloaded
	}
	if err != nil {
		return nil, err
	}
	out := &vector.WriteResult{Items: make([]vector.ItemResult, len(res)), LSNs: map[int]uint64{0: c.shard.Applied()}}
	for i, r := range res {
		out.Items[i].Found = r.Found
	}
	return out, nil
}

// Get implements vector.Store.
func (s *Store) Get(_ context.Context, def *vector.Collection, id, _ string, _ map[int]uint64) (*vector.Item, error) {
	c, err := s.get(def.ID, def.Tenant)
	if err != nil {
		return nil, err
	}
	it, ok := c.shard.Get(id)
	if !ok {
		return nil, nil //nolint:nilnil // nil means that the item does not exist
	}
	return &vector.Item{ID: id, Vector: it.Vector, Attributes: c.opts.Schema.JSON(it.Attrs)}, nil
}

// Search implements vector.Store.
func (s *Store) Search(ctx context.Context, def *vector.Collection, r vector.SearchRequest) (*vector.SearchResult, error) {
	c, err := s.get(def.ID, def.Tenant)
	if err != nil {
		return nil, err
	}
	e, err := filter.Parse(c.opts.Schema, r.Filter)
	if err != nil {
		return nil, err
	}
	res, err := c.shard.Search(ctx, shard.Query{
		Vector: r.Vector, K: r.K, Ef: r.Ef, Strategy: r.Strategy, Filter: filter.And(filter.Tenant(def.Tenant), e),
	})
	if err != nil {
		return nil, err
	}
	out := &vector.SearchResult{Total: 1, Plans: PlanNames(res.Plans)}
	for _, h := range res.Hits {
		out.Hits = append(out.Hits, vector.Hit{ID: h.ID, Distance: h.Distance, Attributes: c.opts.Schema.JSON(h.Attrs)})
	}
	return out, nil
}

// PlanNames converts plan counts for the API.
func PlanNames(p shard.Plans) map[string]int {
	return map[string]int{"exact": p[1], "filtered": p[2], "post_filter": p[3]}
}

// Snapshot implements vector.Store.
func (s *Store) Snapshot(_ context.Context, id, name string) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	c, ok := s.m[id]
	if !ok {
		return vector.ErrNotFound
	}
	_, err := c.shard.Snapshot(filepath.Join(s.dir, "snapshot-"+id+"-"+name))
	return err
}

// MoveShard implements vector.Store.
func (s *Store) MoveShard(context.Context, vector.ShardMove) error {
	return fmt.Errorf("%w: a single node has nowhere to move a shard", vector.ErrInvalid)
}

// Status implements vector.Store.
func (s *Store) Status(context.Context) (*vector.ClusterStatus, error) {
	return &vector.ClusterStatus{Leader: "local", Nodes: []vector.NodeStatus{{ID: "local", Up: true}}}, nil
}

// Items implements vector.Store.
func (s *Store) Items(id string) int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if c, ok := s.m[id]; ok {
		return int64(c.shard.Stats().Items)
	}
	return 0
}

var _ vector.Store = (*Store)(nil)
