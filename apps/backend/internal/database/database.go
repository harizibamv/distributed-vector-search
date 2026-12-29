// Package database connects to PostgreSQL and runs migrations.
package database

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/tern/v2/migrate"

	"vectordb/internal/config"
)

//go:embed migrations/*.sql
var migrations embed.FS

const (
	versionTable   = "public.schema_version"
	connectTimeout = 5 * time.Second
)

// Database is a connection pool.
type Database struct {
	Pool         *pgxpool.Pool
	queryTimeout time.Duration
}

// PoolConfig applies every pool setting.
func PoolConfig(c config.Database) (*pgxpool.Config, error) {
	pc, err := pgxpool.ParseConfig(c.URL())
	if err != nil {
		return nil, errors.New("database: invalid connection settings") // the original error can hold the password
	}
	pc.MaxConns = c.MaxConns
	pc.MinConns = min(c.MinConns, c.MaxConns)
	pc.MaxConnLifetime = c.ConnMaxLifetime
	pc.MaxConnLifetimeJitter = c.ConnMaxLifetime / 10
	pc.MaxConnIdleTime = c.ConnMaxIdleTime
	pc.ConnConfig.ConnectTimeout = connectTimeout
	return pc, nil
}

// New creates a pool. It does not wait for the database: readiness reports that.
func New(ctx context.Context, c config.Database) (*Database, error) {
	pc, err := PoolConfig(c)
	if err != nil {
		return nil, err
	}
	pool, err := pgxpool.NewWithConfig(ctx, pc)
	if err != nil {
		return nil, fmt.Errorf("database: create pool: %w", err)
	}
	return &Database{Pool: pool, queryTimeout: c.QueryTimeout}, nil
}

// Close closes all connections.
func (d *Database) Close() { d.Pool.Close() }

// Tx runs f in a transaction that sees only one tenant's rows.
func (d *Database) Tx(ctx context.Context, tenant uuid.UUID, f func(context.Context, pgx.Tx) error) error {
	return d.WorkerTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT set_config('app.tenant_id', $1, true)`, tenant.String()); err != nil {
			return fmt.Errorf("set tenant: %w", err)
		}
		return f(ctx, tx)
	})
}

// WorkerTx runs f in a transaction without a tenant. Only the worker's role sees rows this way.
func (d *Database) WorkerTx(ctx context.Context, f func(context.Context, pgx.Tx) error) error {
	ctx, cancel := context.WithTimeout(ctx, d.queryTimeout)
	defer cancel()
	return pgx.BeginFunc(ctx, d.Pool, func(tx pgx.Tx) error { return f(ctx, tx) })
}

// ErrSchema means that the migrations and the binary do not match.
var ErrSchema = errors.New("database schema is out of date; run `vectordb migrate`")

// CheckSchema compares the database with this binary's migrations.
func (d *Database) CheckSchema(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, d.queryTimeout)
	defer cancel()
	var have int
	if err := d.Pool.QueryRow(ctx, `SELECT version FROM `+versionTable).Scan(&have); err != nil {
		return fmt.Errorf("read schema version: %w", err)
	}
	files, err := fs.Glob(migrations, "migrations/*.sql")
	if err != nil {
		return fmt.Errorf("list migrations: %w", err)
	}
	if have < len(files) {
		return fmt.Errorf("%w: version %d of %d", ErrSchema, have, len(files))
	}
	return nil
}

// Migrate brings the schema up to date. It connects as the owner of the tables.
func Migrate(ctx context.Context, c config.Database) (from, to int32, err error) {
	conn, err := pgx.Connect(ctx, c.URL())
	if err != nil {
		return 0, 0, errors.New("database: cannot connect with the migration user")
	}
	defer func() { _ = conn.Close(ctx) }()
	m, err := migrate.NewMigrator(ctx, conn, versionTable)
	if err != nil {
		return 0, 0, fmt.Errorf("database: migrator: %w", err)
	}
	dir, err := fs.Sub(migrations, "migrations")
	if err != nil {
		return 0, 0, fmt.Errorf("database: migrations: %w", err)
	}
	if err := m.LoadMigrations(dir); err != nil {
		return 0, 0, fmt.Errorf("database: load migrations: %w", err)
	}
	if from, err = m.GetCurrentVersion(ctx); err != nil {
		return 0, 0, fmt.Errorf("database: current version: %w", err)
	}
	if err := m.Migrate(ctx); err != nil {
		return from, 0, fmt.Errorf("database: migrate: %w", err)
	}
	to, err = m.GetCurrentVersion(ctx)
	return from, to, err
}
