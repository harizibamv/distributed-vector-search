// Package repository holds the SQL.
package repository

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"vectordb/internal/database"
	"vectordb/internal/errs"
	"vectordb/internal/model"
	"vectordb/internal/sqlerr"
)

// TenantLimits identify a tenant and what it may use.
type TenantLimits struct {
	TenantID       uuid.UUID
	Status         string
	RequestsPerSec int
	MaxConcurrency int
}

// KeyRecord is a stored API key.
type KeyRecord struct {
	TenantLimits
	ID        uuid.UUID
	Hash      []byte
	Scopes    []string
	ExpiresAt *time.Time
	RevokedAt *time.Time
}

// Identities looks up who a caller is, before the tenant is known.
type Identities struct{ db *database.Database }

// NewIdentities returns the repository.
func NewIdentities(db *database.Database) *Identities { return &Identities{db} }

// Key finds an API key by prefix. It returns pgx.ErrNoRows if there is none.
func (r *Identities) Key(ctx context.Context, prefix string) (*KeyRecord, error) {
	k := &KeyRecord{}
	return k, r.db.WorkerTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		return tx.QueryRow(ctx, `SELECT id, key_hash, scopes, expires_at, revoked_at, tenant_id, tenant_status,
			requests_per_second, max_concurrency FROM find_api_key($1)`, prefix).
			Scan(&k.ID, &k.Hash, &k.Scopes, &k.ExpiresAt, &k.RevokedAt, &k.TenantID, &k.Status, &k.RequestsPerSec, &k.MaxConcurrency)
	})
}

// Org finds the tenant of an organisation. It returns pgx.ErrNoRows if there is none.
func (r *Identities) Org(ctx context.Context, org string) (*TenantLimits, error) {
	t := &TenantLimits{}
	return t, r.db.WorkerTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		return tx.QueryRow(ctx, `SELECT tenant_id, tenant_status, requests_per_second, max_concurrency FROM find_tenant_by_org($1)`, org).
			Scan(&t.TenantID, &t.Status, &t.RequestsPerSec, &t.MaxConcurrency)
	})
}

// Collections stores collection definitions and the operations on them.
type Collections struct{ db *database.Database }

// NewCollections returns the repository.
func NewCollections(db *database.Database) *Collections { return &Collections{db} }

const collectionColumns = `c.id, c.tenant_id, c.name, c.dimensions, c.metric, c.model_name, c.model_version, c.shards, c.replicas,
	c.ack_policy, c.hnsw_m, c.ef_construction, c.status, c.created_at,
	(SELECT coalesce(jsonb_agg(jsonb_build_object('name', f.name, 'type', f.type) ORDER BY f.position), '[]')
	 FROM collection_fields f WHERE f.collection_id = c.id)`

func scanCollection(row pgx.Row, extra ...any) (*model.Collection, error) {
	c := &model.Collection{}
	err := row.Scan(append([]any{&c.ID, &c.TenantID, &c.Name, &c.Dimensions, &c.Metric, &c.Model.Name, &c.Model.Version, &c.Shards,
		&c.Replicas, &c.Ack, &c.HNSW.M, &c.HNSW.EfConstruction, &c.Status, &c.CreatedAt, &c.Fields}, extra...)...)
	return c, err
}

// start records an operation, its outbox event and an audit entry, in the caller's transaction.
func start(ctx context.Context, tx pgx.Tx, e *model.Event, actor string) error {
	payload, err := json.Marshal(e)
	if err != nil {
		return fmt.Errorf("encode event: %w", err)
	}
	b := &pgx.Batch{}
	b.Queue(`INSERT INTO operations (id, tenant_id, kind, target, created_at) VALUES ($1, $2, $3, $4, $5)`, e.ID, e.TenantID, e.Topic, e.Target, e.At)
	b.Queue(`INSERT INTO outbox (id, tenant_id, topic, payload, created_at) VALUES ($1, $2, $3, $4, $5)`, e.ID, e.TenantID, e.Topic, payload, e.At)
	b.Queue(`INSERT INTO audit_log (id, tenant_id, actor, action, target, at) VALUES ($1, $2, $3, $4, $5, $6)`, e.ID, e.TenantID, actor, e.Topic, e.Target, e.At)
	return tx.SendBatch(ctx, b).Close()
}

// Create stores a definition and starts the operation that builds it.
func (r *Collections) Create(ctx context.Context, c *model.Collection, e *model.Event, actor string) error {
	err := r.db.Tx(ctx, c.TenantID, func(ctx context.Context, tx pgx.Tx) error {
		// The lock makes the count and the insert one step, so parallel requests cannot pass the quota.
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, c.TenantID.String()); err != nil {
			return err
		}
		var used, limit int
		if err := tx.QueryRow(ctx, `SELECT (SELECT count(*) FROM collections WHERE status <> 'deleted'), max_collections FROM tenants`).Scan(&used, &limit); err != nil {
			return err
		}
		if used >= limit {
			return errs.Forbidden(fmt.Sprintf("The quota of %d collections is used up", limit))
		}
		if _, err := tx.Exec(ctx, `INSERT INTO collections (id, tenant_id, name, dimensions, metric, model_name, model_version, shards, replicas,
			ack_policy, hnsw_m, ef_construction, status, created_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)`,
			c.ID, c.TenantID, c.Name, c.Dimensions, c.Metric, c.Model.Name, c.Model.Version, c.Shards, c.Replicas, c.Ack, c.HNSW.M,
			c.HNSW.EfConstruction, c.Status, c.CreatedAt); err != nil {
			return err
		}
		for i, f := range c.Fields {
			if _, err := tx.Exec(ctx, `INSERT INTO collection_fields (collection_id, tenant_id, position, name, type) VALUES ($1, $2, $3, $4, $5)`,
				c.ID, c.TenantID, i, f.Name, f.Type); err != nil {
				return err
			}
		}
		return start(ctx, tx, e, actor)
	})
	return sqlerr.Convert(err, "Collection")
}

// ByName returns a collection with the tenant's vector quota. The error is not converted, so that callers can
// tell an outage from a missing collection.
func (r *Collections) ByName(ctx context.Context, tenant uuid.UUID, name string) (c *model.Collection, err error) {
	err = r.db.Tx(ctx, tenant, func(ctx context.Context, tx pgx.Tx) error {
		var quota int64
		var siblings []uuid.UUID
		c, err = scanCollection(tx.QueryRow(ctx, `SELECT `+collectionColumns+`, (SELECT max_vectors FROM tenants),
			ARRAY(SELECT id FROM collections WHERE status = 'active') FROM collections c WHERE c.name = $1 AND c.status <> 'deleted'`, name), &quota, &siblings)
		if err == nil {
			c.MaxVectors, c.Siblings = quota, siblings
		}
		return err
	})
	return c, err
}

// List returns collections in ID order, which is also the order of creation.
func (r *Collections) List(ctx context.Context, tenant uuid.UUID, after uuid.UUID, limit int) (out []model.Collection, err error) {
	err = r.db.Tx(ctx, tenant, func(ctx context.Context, tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `SELECT `+collectionColumns+` FROM collections c WHERE c.id > $1 AND c.status <> 'deleted' ORDER BY c.id LIMIT $2`, after, limit)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			c, err := scanCollection(rows)
			if err != nil {
				return err
			}
			out = append(out, *c)
		}
		return rows.Err()
	})
	return out, sqlerr.Convert(err, "Collection")
}

// Delete marks a collection and starts the operation that removes it.
func (r *Collections) Delete(ctx context.Context, tenant uuid.UUID, name string, e *model.Event, actor string) error {
	err := r.db.Tx(ctx, tenant, func(ctx context.Context, tx pgx.Tx) error {
		var id uuid.UUID
		var status string
		if err := tx.QueryRow(ctx, `SELECT id, status FROM collections WHERE name = $1 AND status <> 'deleted' FOR UPDATE`, name).Scan(&id, &status); err != nil {
			return err
		}
		if status != model.StatusActive && status != model.StatusFailed {
			return errs.Conflict("The collection is " + status)
		}
		if _, err := tx.Exec(ctx, `UPDATE collections SET status = 'deleting' WHERE id = $1`, id); err != nil {
			return err
		}
		e.Target = id.String()
		return start(ctx, tx, e, actor)
	})
	return sqlerr.Convert(err, "Collection")
}

// Operations reads and starts operations.
type Operations struct{ db *database.Database }

// NewOperations returns the repository.
func NewOperations(db *database.Database) *Operations { return &Operations{db} }

// Get returns one operation.
func (r *Operations) Get(ctx context.Context, tenant, id uuid.UUID) (*model.Operation, error) {
	o := &model.Operation{}
	err := r.db.Tx(ctx, tenant, func(ctx context.Context, tx pgx.Tx) error {
		return tx.QueryRow(ctx, `SELECT id, kind, target, state, step, error, created_at, finished_at FROM operations WHERE id = $1`, id).
			Scan(&o.ID, &o.Kind, &o.Target, &o.State, &o.Step, &o.Error, &o.CreatedAt, &o.FinishedAt)
	})
	return o, sqlerr.Convert(err, "Operation")
}

// Start records an operation that changes nothing else in the database.
func (r *Operations) Start(ctx context.Context, e *model.Event, actor string) error {
	err := r.db.Tx(ctx, e.TenantID, func(ctx context.Context, tx pgx.Tx) error { return start(ctx, tx, e, actor) })
	return sqlerr.Convert(err, "Operation")
}

// Jobs is the worker's view. It needs the worker's database role.
type Jobs struct{ db *database.Database }

// NewJobs returns the repository.
func NewJobs(db *database.Database) *Jobs { return &Jobs{db} }

// Relay passes unsent events to send and marks those that were sent. Several workers can relay at once.
func (r *Jobs) Relay(ctx context.Context, limit int, now time.Time, send func(context.Context, *model.Event) error) (sent int, err error) {
	err = r.db.WorkerTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `SELECT payload FROM outbox WHERE sent_at IS NULL ORDER BY created_at LIMIT $1 FOR UPDATE SKIP LOCKED`, limit)
		if err != nil {
			return err
		}
		events, err := pgx.CollectRows(rows, pgx.RowTo[model.Event])
		if err != nil {
			return err
		}
		for i := range events {
			if err = send(ctx, &events[i]); err != nil {
				break // keep what was sent so far
			}
			if _, err := tx.Exec(ctx, `UPDATE outbox SET sent_at = $2 WHERE id = $1`, events[i].ID, now); err != nil {
				return err
			}
			sent++
		}
		if sent == 0 {
			return err
		}
		return nil
	})
	return sent, err
}

// Resend makes events unsent again if their operation has not finished in time. It covers jobs that were lost
// together with Redis.
func (r *Jobs) Resend(ctx context.Context, sentBefore time.Time) (int64, error) {
	var n int64
	err := r.db.WorkerTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE outbox o SET sent_at = NULL FROM operations p
			WHERE p.id = o.id AND p.finished_at IS NULL AND o.sent_at < $1`, sentBefore)
		n = tag.RowsAffected()
		return err
	})
	return n, err
}

// Begin marks an operation as running. It returns false if the operation has already finished.
func (r *Jobs) Begin(ctx context.Context, id uuid.UUID) (bool, error) {
	ok := false
	err := r.db.WorkerTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE operations SET state = 'running' WHERE id = $1 AND finished_at IS NULL`, id)
		ok = tag.RowsAffected() == 1
		return err
	})
	return ok, err
}

// Step records progress.
func (r *Jobs) Step(ctx context.Context, id uuid.UUID, step string) error {
	return r.db.WorkerTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE operations SET step = $2 WHERE id = $1 AND finished_at IS NULL`, id, step)
		return err
	})
}

// Collection returns a definition by ID, or nil.
func (r *Jobs) Collection(ctx context.Context, id uuid.UUID) (c *model.Collection, err error) {
	err = r.db.WorkerTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		c, err = scanCollection(tx.QueryRow(ctx, `SELECT `+collectionColumns+` FROM collections c WHERE c.id = $1`, id))
		return err
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil //nolint:nilnil // nil means that there is none
	}
	return c, err
}

// Finish ends an operation. If status is not empty, it also sets the state of the target collection, in the same
// transaction.
func (r *Jobs) Finish(ctx context.Context, e *model.Event, now time.Time, failure, status string) error {
	return r.db.WorkerTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		state := "succeeded"
		if failure != "" {
			state = "failed"
		}
		tag, err := tx.Exec(ctx, `UPDATE operations SET state = $2, error = $3, finished_at = $4 WHERE id = $1 AND finished_at IS NULL`, e.ID, state, failure, now)
		if err != nil || tag.RowsAffected() == 0 || status == "" {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE collections SET status = $2, deleted_at = CASE WHEN $2 = 'deleted' THEN $3::timestamptz END WHERE id = $1`, e.Target, status, now)
		return err
	})
}

// Purge applies the retention rules.
func (r *Jobs) Purge(ctx context.Context, now time.Time) error {
	const day = 24 * time.Hour
	return r.db.WorkerTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		b := &pgx.Batch{}
		b.Queue(`DELETE FROM api_keys WHERE revoked_at < $1`, now.Add(-90*day))
		b.Queue(`DELETE FROM collections WHERE status = 'deleted' AND deleted_at < $1`, now.Add(-7*day))
		b.Queue(`DELETE FROM operations WHERE finished_at < $1`, now.Add(-30*day))
		b.Queue(`DELETE FROM outbox WHERE sent_at < $1 AND NOT EXISTS (SELECT FROM operations p WHERE p.id = outbox.id AND p.finished_at IS NULL)`, now.Add(-7*day))
		b.Queue(`SELECT rotate_audit_log($1::date, 90)`, now)
		return tx.SendBatch(ctx, b).Close()
	})
}

// Tenant is a new tenant with its first key.
type Tenant struct {
	ID         uuid.UUID
	Name, Org  string
	MaxVectors int64
	KeyID      uuid.UUID
	KeyPrefix  string
	KeyHash    []byte
	Scopes     []string
	Rate       int
}

// CreateTenant adds a tenant and an API key. An existing organisation keeps its tenant and gets another key.
func (r *Jobs) CreateTenant(ctx context.Context, t *Tenant) error {
	return r.db.WorkerTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		err := tx.QueryRow(ctx, `INSERT INTO tenants (id, name, auth_org_id, max_vectors, requests_per_second) VALUES ($1, $2, $3, $4, $5)
			ON CONFLICT (auth_org_id) DO UPDATE SET name = excluded.name RETURNING id`, t.ID, t.Name, t.Org, t.MaxVectors, t.Rate).Scan(&t.ID)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO api_keys (id, tenant_id, prefix, key_hash, scopes) VALUES ($1, $2, $3, $4, $5)`, t.KeyID, t.ID, t.KeyPrefix, t.KeyHash, t.Scopes)
		return err
	})
}
