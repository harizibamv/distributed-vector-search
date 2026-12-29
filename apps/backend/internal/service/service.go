// Package service holds the business rules of the API. The tenant always comes from the verified identity in
// the context (rule R7).
package service

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"vectordb/internal/config"
	"vectordb/internal/engine/distance"
	"vectordb/internal/engine/filter"
	"vectordb/internal/engine/planner"
	"vectordb/internal/engine/schema"
	"vectordb/internal/engine/shard"
	"vectordb/internal/errs"
	"vectordb/internal/lib/auth"
	"vectordb/internal/lib/cache"
	"vectordb/internal/lib/dish"
	"vectordb/internal/lib/embed"
	"vectordb/internal/model"
	"vectordb/internal/repository"
	"vectordb/internal/sqlerr"
	"vectordb/internal/vector"
)

// Clock returns the current time.
type Clock func() time.Time

// NewID returns IDs that sort by creation time.
type NewID func() uuid.UUID

const cacheSize = 10_000

// Auth turns credentials into an identity.
type Auth struct {
	repo   *repository.Identities
	tokens auth.Authenticator
	now    Clock
	keys   *cache.Cache[string, *repository.KeyRecord]
	orgs   *cache.Cache[string, *repository.TenantLimits]
}

// NewAuth returns the service.
func NewAuth(repo *repository.Identities, tokens auth.Authenticator, c config.Auth, now Clock) *Auth {
	return &Auth{
		repo: repo, tokens: tokens, now: now,
		keys: cache.New[string, *repository.KeyRecord](cacheSize, c.CacheTTL, c.CacheStale, now, sqlerr.Unreachable),
		orgs: cache.New[string, *repository.TenantLimits](cacheSize, c.CacheTTL, c.CacheStale, now, sqlerr.Unreachable),
	}
}

// Authenticate accepts an API key or a user token.
func (s *Auth) Authenticate(ctx context.Context, credential string) (*auth.Identity, error) {
	if prefix, ok := auth.APIKeyPrefix(credential); ok {
		return s.byKey(ctx, prefix, credential)
	}
	sub, err := s.tokens.Verify(ctx, credential)
	if err != nil {
		return nil, errs.Unauthorized().WithCause(err)
	}
	t, err := s.orgs.Get(ctx, sub.OrgID, func(ctx context.Context) (*repository.TenantLimits, error) { return s.repo.Org(ctx, sub.OrgID) })
	if err != nil {
		return nil, lookupError(err)
	}
	return identity(t, sub.UserID, sub.Scopes, sub.ExpiresAt)
}

func (s *Auth) byKey(ctx context.Context, prefix, key string) (*auth.Identity, error) {
	k, err := s.keys.Get(ctx, prefix, func(ctx context.Context) (*repository.KeyRecord, error) { return s.repo.Key(ctx, prefix) })
	if err != nil {
		return nil, lookupError(err)
	}
	expired := k.ExpiresAt != nil && !s.now().Before(*k.ExpiresAt)
	if !auth.SameHash(k.Hash, auth.HashAPIKey(key)) || k.RevokedAt != nil || expired {
		return nil, errs.Unauthorized()
	}
	var expires time.Time
	if k.ExpiresAt != nil {
		expires = *k.ExpiresAt
	}
	return identity(&k.TenantLimits, "key:"+k.ID.String(), k.Scopes, expires)
}

func lookupError(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return errs.Unauthorized()
	}
	return sqlerr.Convert(err, "Identity")
}

func identity(t *repository.TenantLimits, user string, scopes []string, expires time.Time) (*auth.Identity, error) {
	if t.Status != "active" {
		return nil, errs.Forbidden("This account is suspended")
	}
	return &auth.Identity{
		TenantID: t.TenantID, UserID: user, Scopes: scopes, RequestsPerSec: t.RequestsPerSec, MaxConcurrency: t.MaxConcurrency, ExpiresAt: expires,
	}, nil
}

func caller(ctx context.Context) (*auth.Identity, error) {
	if id := auth.FromContext(ctx); id != nil {
		return id, nil
	}
	return nil, errs.Unauthorized()
}

// Collections manages collection definitions.
type Collections struct {
	repo  *repository.Collections
	ops   *repository.Operations
	now   Clock
	newID NewID
	cache *cache.Cache[string, *model.Collection]
}

// NewCollections returns the service.
func NewCollections(repo *repository.Collections, ops *repository.Operations, c config.Auth, now Clock, newID NewID) *Collections {
	return &Collections{
		repo: repo, ops: ops, now: now, newID: newID,
		cache: cache.New[string, *model.Collection](cacheSize, c.CacheTTL, c.CacheStale, now, sqlerr.Unreachable),
	}
}

// Create stores a definition. The worker then creates the shards.
func (s *Collections) Create(ctx context.Context, r *model.CreateCollection) (*model.Accepted, error) {
	id, err := caller(ctx)
	if err != nil {
		return nil, err
	}
	c := &model.Collection{
		ID: s.newID(), TenantID: id.TenantID, Name: r.Name, Dimensions: r.Dimensions, Metric: r.Metric, Model: r.Model, Fields: r.Fields,
		Shards: r.Shards, Replicas: r.Replicas, Ack: r.Ack, HNSW: r.HNSW, Status: model.StatusCreating, CreatedAt: s.now().UTC(),
	}
	def, err := c.Definition()
	if err == nil {
		_, err = def.ShardOptions()
	}
	if err != nil {
		return nil, errs.BadRequest(err.Error())
	}
	e := &model.Event{ID: s.newID(), TenantID: id.TenantID, Topic: model.TopicCollectionCreate, Target: c.ID.String(), At: s.now().UTC()}
	if err := s.repo.Create(ctx, c, e, id.UserID); err != nil {
		return nil, err
	}
	return &model.Accepted{OperationID: e.ID, TargetID: e.Target}, nil
}

// List returns one page.
func (s *Collections) List(ctx context.Context, r *model.List) (*model.Page[model.Collection], error) {
	id, err := caller(ctx)
	if err != nil {
		return nil, err
	}
	after, _ := uuid.Parse(r.After) // validated; empty gives the zero ID, which sorts first
	list, err := s.repo.List(ctx, id.TenantID, after, r.Limit+1)
	if err != nil {
		return nil, err
	}
	p := &model.Page[model.Collection]{Data: list}
	if len(list) > r.Limit {
		p.Data = list[:r.Limit]
		p.Next = p.Data[r.Limit-1].ID.String()
	}
	if p.Data == nil {
		p.Data = []model.Collection{}
	}
	return p, nil
}

// Get returns the stored state.
func (s *Collections) Get(ctx context.Context, r *model.ByName) (*model.Collection, error) {
	id, err := caller(ctx)
	if err != nil {
		return nil, err
	}
	c, err := s.repo.ByName(ctx, id.TenantID, r.Name)
	return c, sqlerr.Convert(err, "Collection")
}

// Delete starts the removal of a collection.
func (s *Collections) Delete(ctx context.Context, r *model.ByName) (*model.Accepted, error) {
	id, err := caller(ctx)
	if err != nil {
		return nil, err
	}
	e := &model.Event{ID: s.newID(), TenantID: id.TenantID, Topic: model.TopicCollectionDelete, At: s.now().UTC()}
	if err := s.repo.Delete(ctx, id.TenantID, r.Name, e, id.UserID); err != nil {
		return nil, err
	}
	s.cache.Delete(id.TenantID.String() + "/" + r.Name)
	return &model.Accepted{OperationID: e.ID, TargetID: e.Target}, nil
}

// Operation returns a long-running change.
func (s *Collections) Operation(ctx context.Context, r *model.ByID) (*model.Operation, error) {
	id, err := caller(ctx)
	if err != nil {
		return nil, err
	}
	op, err := uuid.Parse(r.ID)
	if err != nil {
		return nil, errs.NotFound("Operation")
	}
	return s.ops.Get(ctx, id.TenantID, op)
}

var errNotReady = errors.New("collection not ready")

// active returns a collection that can be used. Only active ones are cached, so a new one is visible at once.
func (s *Collections) active(ctx context.Context, name string) (*model.Collection, *vector.Collection, *auth.Identity, error) {
	id, err := caller(ctx)
	if err != nil {
		return nil, nil, nil, err
	}
	var status string
	c, err := s.cache.Get(ctx, id.TenantID.String()+"/"+name, func(ctx context.Context) (*model.Collection, error) {
		c, err := s.repo.ByName(ctx, id.TenantID, name)
		if err == nil && c.Status != model.StatusActive {
			status = c.Status
			return nil, pgx.ErrNoRows // a definite answer: do not use an older cached value
		}
		return c, err
	})
	if status != "" {
		return nil, nil, nil, errs.Conflict("The collection is " + status).WithCause(errNotReady)
	}
	if err != nil {
		return nil, nil, nil, sqlerr.Convert(err, "Collection")
	}
	def, err := c.Definition()
	if err != nil {
		return nil, nil, nil, errs.Internal().WithCause(err)
	}
	return c, def, id, nil
}

// Points reads and writes items.
type Points struct {
	collections *Collections
	store       vector.Store
	embedder    embed.Embedder
	now         Clock
	zone        *time.Location
	timeouts    config.Cluster
}

// NewPoints returns the service.
func NewPoints(c *Collections, store vector.Store, e embed.Embedder, timeouts config.Cluster, zone *time.Location, now Clock) *Points {
	return &Points{collections: c, store: store, embedder: e, now: now, zone: zone, timeouts: timeouts}
}

func checkModel(c *model.Collection, m model.EmbeddingModel) error {
	if c.Model != m {
		return errs.BadRequest("The collection holds vectors of model " + c.Model.Name + " version " + c.Model.Version +
			"; vectors of different models cannot be compared")
	}
	return nil
}

// Upsert stores items. Invalid items are reported one by one and do not stop the others.
func (s *Points) Upsert(ctx context.Context, r *model.Upsert) (*model.WriteResponse, error) {
	c, def, id, err := s.collections.active(ctx, r.Name)
	if err != nil {
		return nil, err
	}
	if err := checkModel(c, r.Model); err != nil {
		return nil, err
	}
	var used int64
	for _, sib := range c.Siblings {
		used += s.store.Items(sib.String())
	}
	if used+int64(len(r.Points)) > c.MaxVectors {
		return nil, errs.Forbidden("The vector quota is used up")
	}
	return s.write(ctx, def, len(r.Points), func(i int, o *shard.Options) (string, shard.Op, error) {
		p := &r.Points[i]
		a, err := o.Schema.ParseAttrs(id.TenantID.String(), p.Attributes)
		return p.ID, shard.Op{Type: shard.OpUpsert, ID: p.ID, Vector: p.Vector, Attrs: a}, err
	})
}

// Patch changes attributes without touching vectors or the index.
func (s *Points) Patch(ctx context.Context, r *model.Patch) (*model.WriteResponse, error) {
	_, def, _, err := s.collections.active(ctx, r.Name)
	if err != nil {
		return nil, err
	}
	return s.write(ctx, def, len(r.Points), func(i int, o *shard.Options) (string, shard.Op, error) {
		p, err := o.Schema.ParsePatch(r.Points[i].Attributes)
		return r.Points[i].ID, shard.Op{Type: shard.OpPatch, ID: r.Points[i].ID, Patch: p}, err
	})
}

// Delete removes items.
func (s *Points) Delete(ctx context.Context, r *model.DeletePoints) (*model.WriteResponse, error) {
	_, def, _, err := s.collections.active(ctx, r.Name)
	if err != nil {
		return nil, err
	}
	return s.write(ctx, def, len(r.IDs), func(i int, _ *shard.Options) (string, shard.Op, error) {
		return r.IDs[i], shard.Op{Type: shard.OpDelete, ID: r.IDs[i]}, nil
	})
}

func (s *Points) write(ctx context.Context, def *vector.Collection, n int, build func(int, *shard.Options) (string, shard.Op, error)) (*model.WriteResponse, error) {
	o, err := def.ShardOptions()
	if err != nil {
		return nil, errs.Internal().WithCause(err)
	}
	out := &model.WriteResponse{Items: make([]model.ItemStatus, n)}
	ops, at := make([]shard.Op, 0, n), make([]int, 0, n)
	for i := range n {
		id, op, err := build(i, &o)
		if err == nil {
			err = op.Prepare(o.Dim, o.Metric)
		}
		out.Items[i] = model.ItemStatus{ID: id, Status: "ok"}
		if err != nil {
			out.Items[i].Status, out.Items[i].Error = "error", err.Error()
			continue
		}
		ops, at = append(ops, op), append(at, i)
	}
	if len(ops) == 0 {
		return nil, errs.BadRequest("No item in the batch is valid", itemErrors(out.Items)...)
	}
	ctx, cancel := context.WithTimeout(ctx, s.timeouts.WriteTimeout)
	defer cancel()
	res, err := s.store.Write(ctx, def, ops)
	if err != nil {
		return nil, storeError(err)
	}
	var first error
	failed := 0
	for i, r := range res.Items {
		st := &out.Items[at[i]]
		switch {
		case errors.Is(r.Err, vector.ErrUnknownOutcome):
			st.Status, st.Error = "unknown", "not confirmed in time; it is safe to retry"
		case r.Err != nil:
			st.Status, st.Error = "error", publicMessage(r.Err)
		case !r.Found:
			st.Status = "not_found"
		}
		if r.Err != nil {
			failed++
			if first == nil {
				first = r.Err
			}
		}
	}
	if failed == len(res.Items) {
		return nil, storeError(first)
	}
	out.ConsistencyToken = vector.EncodeToken(def.ID, res.LSNs)
	return out, nil
}

func itemErrors(items []model.ItemStatus) []errs.FieldError {
	var out []errs.FieldError
	for _, i := range items[:min(len(items), 10)] {
		out = append(out, errs.FieldError{Field: i.ID, Error: i.Error})
	}
	return out
}

func publicMessage(err error) string {
	var api *errs.HTTPError
	if errors.As(storeError(err), &api) {
		return api.Message
	}
	return "failed"
}

// storeError converts errors of the data plane.
func storeError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, filter.ErrTenant):
		return errs.Forbidden("The tenant comes from the identity and cannot be filtered")
	case errors.Is(err, filter.ErrFilter), errors.Is(err, shard.ErrBadQuery), errors.Is(err, distance.ErrDimension),
		errors.Is(err, distance.ErrNotFinite), errors.Is(err, distance.ErrZeroVector), errors.Is(err, schema.ErrValue),
		errors.Is(err, shard.ErrOp), errors.Is(err, vector.ErrInvalid):
		return errs.BadRequest(err.Error())
	case errors.Is(err, vector.ErrOverloaded), errors.Is(err, shard.ErrOverloaded):
		return errs.TooManyRequests("Indexing cannot keep up with the writes", 1)
	case errors.Is(err, vector.ErrUnknownOutcome), errors.Is(err, context.DeadlineExceeded):
		return errs.UnknownOutcome().WithCause(err)
	case errors.Is(err, vector.ErrStaleSession):
		return errs.Unavailable("No replica has your latest writes yet").WithCause(err)
	case errors.Is(err, vector.ErrUnavailable), errors.Is(err, vector.ErrNotFound):
		return errs.Unavailable("The data is not available right now").WithCause(err)
	}
	return errs.Internal().WithCause(err)
}

// Get reads one item.
func (s *Points) Get(ctx context.Context, r *model.GetPoint) (*vector.Item, error) {
	_, def, _, err := s.collections.active(ctx, r.Name)
	if err != nil {
		return nil, err
	}
	session, err := vector.DecodeTokens(def.ID, r.Tokens)
	if err != nil {
		return nil, storeError(err)
	}
	if r.Consistency == "" {
		r.Consistency = vector.Bounded
	}
	ctx, cancel := context.WithTimeout(ctx, s.timeouts.SearchTimeout)
	defer cancel()
	it, err := s.store.Get(ctx, def, r.ID, r.Consistency, session)
	if err != nil {
		return nil, readError(err)
	}
	if it == nil {
		return nil, errs.NotFound("Item")
	}
	if !r.WithVector {
		it.Vector = nil
	}
	return it, nil
}

func readError(err error) error {
	if errors.Is(err, context.DeadlineExceeded) {
		return errs.Unavailable("The search did not finish in time").WithCause(err)
	}
	return storeError(err)
}

var strategies = map[string]planner.Strategy{"": planner.Auto, "auto": planner.Auto, "exact": planner.Exact, "filtered": planner.Filtered, "post_filter": planner.PostFilter}

// Search finds the nearest items to a vector.
func (s *Points) Search(ctx context.Context, r *model.Search) (*model.SearchResponse, error) {
	c, def, _, err := s.collections.active(ctx, r.Name)
	if err != nil {
		return nil, err
	}
	if err := checkModel(c, r.Model); err != nil {
		return nil, err
	}
	return s.search(ctx, def, r.Vector, r.Filter, strategies[r.Strategy], &r.SearchOptions)
}

// Dishes finds dishes from a description.
func (s *Points) Dishes(ctx context.Context, r *model.DishSearch) (*model.SearchResponse, error) {
	c, def, _, err := s.collections.active(ctx, r.Collection)
	if err != nil {
		return nil, err
	}
	m := s.embedder.Model()
	if err := checkModel(c, model.EmbeddingModel{Name: m.Name, Version: m.Version}); err != nil {
		return nil, err
	}
	f, err := dish.Filter(r, s.now().In(s.zone))
	if err != nil {
		return nil, errs.Internal().WithCause(err)
	}
	v, err := s.embedder.Embed(ctx, []string{r.Query})
	if err != nil {
		return nil, errs.Unavailable("Text search is not available; vector search still works").WithCause(err)
	}
	return s.search(ctx, def, v[0], f, planner.Auto, &r.SearchOptions)
}

func (s *Points) search(ctx context.Context, def *vector.Collection, v []float32, f json.RawMessage, st planner.Strategy, o *model.SearchOptions) (*model.SearchResponse, error) {
	start := s.now()
	session, err := vector.DecodeTokens(def.ID, o.Tokens)
	if err != nil {
		return nil, storeError(err)
	}
	timeout := s.timeouts.SearchTimeout
	if o.TimeoutMS > 0 {
		timeout = time.Duration(o.TimeoutMS) * time.Millisecond
	}
	// The store reports slow shards itself when timeout passes. The outer limit is only a safety net.
	ctx, cancel := context.WithTimeout(ctx, timeout+time.Second)
	defer cancel()
	res, err := s.store.Search(ctx, def, vector.SearchRequest{
		Vector: v, K: o.K, Ef: o.Ef, Filter: f, Strategy: st, Consistency: o.Consistency, Session: session,
		AllowPartial: o.Partial != "deny", Timeout: timeout,
	})
	if err != nil {
		return nil, readError(err)
	}
	if !res.Complete() && o.Partial == "deny" {
		return nil, errs.Unavailable("Some shards did not answer, and partial results are not allowed")
	}
	out := &model.SearchResponse{
		Results: res.Hits, Complete: res.Complete(), Stale: res.Stale, Plans: res.Plans, TookMS: s.now().Sub(start).Milliseconds(),
		Shards: model.ShardCounts{Total: res.Total, Answered: res.Total - len(res.Missing), Missing: res.Missing},
	}
	if out.Results == nil {
		out.Results = []vector.Hit{}
	}
	if out.Shards.Missing == nil {
		out.Shards.Missing = []vector.MissingShard{}
	}
	return out, nil
}

// Admin serves operators.
type Admin struct {
	store vector.Store
	ops   *repository.Operations
	now   Clock
	newID NewID
}

// NewAdmin returns the service.
func NewAdmin(store vector.Store, ops *repository.Operations, now Clock, newID NewID) *Admin {
	return &Admin{store, ops, now, newID}
}

// Cluster returns nodes, shards and lag.
func (s *Admin) Cluster(ctx context.Context, _ *model.Empty) (*vector.ClusterStatus, error) {
	st, err := s.store.Status(ctx)
	if err != nil {
		return nil, errs.Unavailable("The cluster does not answer").WithCause(err)
	}
	return st, nil
}

func (s *Admin) start(ctx context.Context, topic, target string, data any) (*model.Accepted, error) {
	id, err := caller(ctx)
	if err != nil {
		return nil, err
	}
	e := &model.Event{ID: s.newID(), TenantID: id.TenantID, Topic: topic, Target: target, At: s.now().UTC()}
	if data != nil {
		if e.Data, err = json.Marshal(data); err != nil {
			return nil, errs.Internal().WithCause(err)
		}
	}
	if err := s.ops.Start(ctx, e, id.UserID); err != nil {
		return nil, err
	}
	return &model.Accepted{OperationID: e.ID, TargetID: target}, nil
}

// MoveShard starts moving one replica.
func (s *Admin) MoveShard(ctx context.Context, r *model.MoveShard) (*model.Accepted, error) {
	return s.start(ctx, model.TopicShardMove, r.Collection, vector.ShardMove{Collection: r.Collection, Shard: r.Shard, From: r.From, To: r.To})
}

// Snapshot starts a snapshot of a collection.
func (s *Admin) Snapshot(ctx context.Context, r *model.ByID) (*model.Accepted, error) {
	return s.start(ctx, model.TopicSnapshotCreate, r.ID, nil)
}
