// Package model holds the API's requests, responses and stored entities.
package model

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"

	"vectordb/internal/engine/schema"
	"vectordb/internal/lib/embed"
	"vectordb/internal/validation"
	"vectordb/internal/vector"
)

// Collection states.
const (
	StatusCreating = "creating"
	StatusActive   = "active"
	StatusFailed   = "failed"
	StatusDeleting = "deleting"
	StatusDeleted  = "deleted"
)

// Field is a declared attribute.
type Field struct {
	Name string `json:"name" validate:"required"`
	Type string `json:"type" validate:"oneof=keyword int float bool geo"`
}

// EmbeddingModel names the model that made a collection's vectors.
type EmbeddingModel struct {
	Name    string `json:"name" validate:"required,max=200"`
	Version string `json:"version" validate:"required,max=100"`
}

// HNSW holds index settings.
type HNSW struct {
	M              int `json:"m" validate:"min=2,max=128"`
	EfConstruction int `json:"ef_construction" validate:"min=1,max=2000"`
}

// Collection is a stored definition.
type Collection struct {
	ID         uuid.UUID      `json:"id"`
	TenantID   uuid.UUID      `json:"-"`
	Name       string         `json:"name"`
	Dimensions int            `json:"dimensions"`
	Metric     string         `json:"metric"`
	Model      EmbeddingModel `json:"model"`
	Fields     []Field        `json:"fields"`
	Shards     int            `json:"shards"`
	Replicas   int            `json:"replicas"`
	Ack        string         `json:"ack_policy"`
	HNSW       HNSW           `json:"hnsw"`
	Status     string         `json:"status"`
	CreatedAt  time.Time      `json:"created_at"`

	MaxVectors int64       `json:"-"` // the tenant's quota
	Siblings   []uuid.UUID `json:"-"` // all of the tenant's collections, which share the quota
}

// Definition returns what the data plane needs.
func (c *Collection) Definition() (*vector.Collection, error) {
	fields := make([]schema.Field, len(c.Fields))
	for i, f := range c.Fields {
		k, err := schema.ParseKind(f.Type)
		if err != nil {
			return nil, err
		}
		fields[i] = schema.Field{Name: f.Name, Kind: k}
	}
	return &vector.Collection{
		ID: c.ID.String(), Tenant: c.TenantID.String(), Dim: c.Dimensions, Metric: c.Metric, Fields: fields,
		Shards: c.Shards, Replicas: c.Replicas, Ack: c.Ack, M: c.HNSW.M, EfConstruction: c.HNSW.EfConstruction,
	}, nil
}

// Matches reports whether vectors of m may be used with this collection.
func (c *Collection) Matches(m embed.Model) bool {
	return c.Model.Name == m.Name && c.Model.Version == m.Version && c.Dimensions == m.Dim
}

// Operation is a long-running change.
type Operation struct {
	ID         uuid.UUID  `json:"id"`
	Kind       string     `json:"kind"`
	Target     string     `json:"target"`
	State      string     `json:"state"`
	Step       string     `json:"step"`
	Error      string     `json:"error,omitempty"`
	CreatedAt  time.Time  `json:"created_at"`
	FinishedAt *time.Time `json:"finished_at,omitempty"`
}

// Outbox topics.
const (
	TopicCollectionCreate = "collection.create.v1"
	TopicCollectionDelete = "collection.delete.v1"
	TopicShardMove        = "shard.move.v1"
	TopicSnapshotCreate   = "snapshot.create.v1"
)

// Event is what the outbox carries. Its ID is also the ID of the operation it starts.
type Event struct {
	ID       uuid.UUID       `json:"id"`
	TenantID uuid.UUID       `json:"tenant_id"`
	Topic    string          `json:"topic"`
	Target   string          `json:"target"`
	At       time.Time       `json:"at"`
	Data     json.RawMessage `json:"data,omitempty"`
}

// Empty is a request without input.
type Empty struct{}

// Validate implements validation.Validatable.
func (*Empty) Validate() error { return nil }

// ByName addresses a collection.
type ByName struct {
	Name string `param:"name" json:"-" validate:"name"`
}

// Validate implements validation.Validatable.
func (r *ByName) Validate() error { return validation.Struct(r) }

// ByID addresses an operation.
type ByID struct {
	ID string `param:"id" json:"-" validate:"uuid"`
}

// Validate implements validation.Validatable.
func (r *ByID) Validate() error { return validation.Struct(r) }

// List asks for one page. After is the last ID of the previous page.
type List struct {
	After string `query:"after" json:"-" validate:"omitempty,uuid"`
	Limit int    `query:"limit" json:"-" validate:"min=0,max=100"`
}

// Validate implements validation.Validatable.
func (r *List) Validate() error {
	if r.Limit == 0 {
		r.Limit = 20
	}
	return validation.Struct(r)
}

// Page is one page of a list. Next is empty on the last page.
type Page[T any] struct {
	Data []T    `json:"data"`
	Next string `json:"next,omitempty"`
}

// CreateCollection asks for a new collection.
type CreateCollection struct {
	Name       string         `json:"name" validate:"name"`
	Dimensions int            `json:"dimensions" validate:"min=1,max=4096"`
	Metric     string         `json:"metric" validate:"oneof=cosine dot l2"`
	Model      EmbeddingModel `json:"model"`
	Fields     []Field        `json:"fields" validate:"max=64,dive"`
	Shards     int            `json:"shards" validate:"min=1,max=64"`
	Replicas   int            `json:"replicas" validate:"min=1,max=5"`
	Ack        string         `json:"ack_policy" validate:"oneof=quorum primary all"`
	HNSW       HNSW           `json:"hnsw"`
}

// Validate fills defaults and checks the request.
func (r *CreateCollection) Validate() error {
	for _, d := range []struct {
		v   *int
		def int
	}{{&r.Shards, 4}, {&r.Replicas, 3}, {&r.HNSW.M, 16}, {&r.HNSW.EfConstruction, 200}} {
		if *d.v == 0 {
			*d.v = d.def
		}
	}
	if r.Metric == "" {
		r.Metric = "cosine"
	}
	if r.Ack == "" {
		r.Ack = vector.AckQuorum
	}
	return validation.Struct(r)
}

// Accepted answers a request that continues in the background.
type Accepted struct {
	OperationID uuid.UUID `json:"operation_id"`
	TargetID    string    `json:"target_id"`
}

// Point is an item to store.
type Point struct {
	ID         string          `json:"id" validate:"required,max=256"`
	Vector     []float32       `json:"vector" validate:"required"`
	Attributes json.RawMessage `json:"attributes,omitempty"`
}

// Upsert stores items.
type Upsert struct {
	Name   string         `param:"name" json:"-" validate:"name"`
	Model  EmbeddingModel `json:"model"`
	Points []Point        `json:"points" validate:"min=1,max=500,dive"`
}

// Validate implements validation.Validatable.
func (r *Upsert) Validate() error { return validation.Struct(r) }

// PointPatch changes attributes of one item.
type PointPatch struct {
	ID         string          `json:"id" validate:"required,max=256"`
	Attributes json.RawMessage `json:"attributes" validate:"required"`
}

// Patch changes attributes. Null removes one.
type Patch struct {
	Name   string       `param:"name" json:"-" validate:"name"`
	Points []PointPatch `json:"points" validate:"min=1,max=500,dive"`
}

// Validate implements validation.Validatable.
func (r *Patch) Validate() error { return validation.Struct(r) }

// DeletePoints deletes items.
type DeletePoints struct {
	Name string   `param:"name" json:"-" validate:"name"`
	IDs  []string `json:"ids" validate:"min=1,max=500,dive,required,max=256"`
}

// Validate implements validation.Validatable.
func (r *DeletePoints) Validate() error { return validation.Struct(r) }

// ItemStatus is the outcome for one item of a batch.
type ItemStatus struct {
	ID     string `json:"id"`
	Status string `json:"status"` // ok, not_found, unknown or error
	Error  string `json:"error,omitempty"`
}

// WriteResponse is the outcome of a batch.
type WriteResponse struct {
	Items            []ItemStatus `json:"items"`
	ConsistencyToken string       `json:"consistency_token"`
}

// GetPoint reads one item.
type GetPoint struct {
	Name        string   `param:"name" json:"-" validate:"name"`
	ID          string   `param:"id" json:"-" validate:"required,max=256"`
	WithVector  bool     `query:"with_vector" json:"-"`
	Consistency string   `query:"consistency" json:"-" validate:"omitempty,oneof=bounded session primary"`
	Tokens      []string `query:"token" json:"-" validate:"max=20"`
}

// Validate implements validation.Validatable.
func (r *GetPoint) Validate() error { return validation.Struct(r) }

// SearchOptions are common to all searches.
type SearchOptions struct {
	K           int      `json:"k" validate:"min=1,max=100"`
	Ef          int      `json:"ef_search,omitempty" validate:"min=0,max=1000"`
	Consistency string   `json:"consistency,omitempty" validate:"omitempty,oneof=bounded session primary"`
	Tokens      []string `json:"consistency_tokens,omitempty" validate:"max=20"`
	Partial     string   `json:"partial,omitempty" validate:"omitempty,oneof=allow deny"`
	TimeoutMS   int      `json:"timeout_ms,omitempty" validate:"min=0,max=10000"`
}

func (o *SearchOptions) defaults() {
	if o.K == 0 {
		o.K = 10
	}
	if o.Consistency == "" {
		o.Consistency = vector.Bounded
	}
	if o.Partial == "" {
		o.Partial = "allow"
	}
}

// Search finds the nearest items to a vector.
type Search struct {
	Name   string          `param:"name" json:"-" validate:"name"`
	Model  EmbeddingModel  `json:"model"`
	Vector []float32       `json:"vector" validate:"required"`
	Filter json.RawMessage `json:"filter,omitempty"`
	// Strategy forces a search plan. exact gives the true nearest neighbours.
	Strategy string `json:"strategy,omitempty" validate:"omitempty,oneof=auto exact filtered post_filter"`
	SearchOptions
}

// Validate implements validation.Validatable.
func (r *Search) Validate() error {
	r.defaults()
	return validation.Struct(r)
}

// DishSearch finds dishes from a description.
type DishSearch struct {
	Collection string   `json:"collection,omitempty" validate:"omitempty,name"`
	Query      string   `json:"query" validate:"required,max=500"`
	City       string   `json:"city,omitempty" validate:"max=100"`
	Diet       []string `json:"diet,omitempty" validate:"max=10,dive,max=50"`
	MaxPrice   int64    `json:"max_price_paise,omitempty" validate:"min=0"`
	MinRating  float64  `json:"min_rating,omitempty" validate:"min=0,max=5"`
	// Near limits results to a circle. The radius defaults to 5 km.
	Near *Near `json:"near,omitempty"`
	// IncludeClosed also returns dishes of restaurants that are closed now.
	IncludeClosed bool `json:"include_closed,omitempty"`
	SearchOptions
}

// Near is a circle on the map.
type Near struct {
	Lat     float64 `json:"lat" validate:"min=-90,max=90"`
	Lon     float64 `json:"lon" validate:"min=-180,max=180"`
	RadiusM float64 `json:"radius_m" validate:"min=0,max=50000"`
}

// Validate implements validation.Validatable.
func (r *DishSearch) Validate() error {
	r.defaults()
	if r.Collection == "" {
		r.Collection = "dishes"
	}
	if r.Near != nil && r.Near.RadiusM == 0 {
		r.Near.RadiusM = 5000
	}
	return validation.Struct(r)
}

// ShardCounts says how much of the collection was searched.
type ShardCounts struct {
	Total    int                   `json:"total"`
	Answered int                   `json:"answered"`
	Missing  []vector.MissingShard `json:"missing"`
}

// SearchResponse is the answer to a search. If Complete is false, some shards did not answer and nearer items
// may exist.
type SearchResponse struct {
	Results  []vector.Hit   `json:"results"`
	Complete bool           `json:"complete"`
	Stale    bool           `json:"stale"`
	Shards   ShardCounts    `json:"shards"`
	Plans    map[string]int `json:"plans"`
	TookMS   int64          `json:"took_ms"`
}

// MoveShard moves one replica to another node.
type MoveShard struct {
	Collection string `json:"collection_id" validate:"uuid"`
	Shard      int    `json:"shard" validate:"min=0,max=63"`
	From       string `json:"from" validate:"required,max=100"`
	To         string `json:"to" validate:"required,max=100,nefield=From"`
}

// Validate implements validation.Validatable.
func (r *MoveShard) Validate() error { return validation.Struct(r) }

// Health is the body of the health endpoints.
type Health struct {
	Status string            `json:"status"`
	Checks map[string]string `json:"checks,omitempty"`
}
