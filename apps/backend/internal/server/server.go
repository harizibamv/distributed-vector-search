// Package server assembles processes and controls how they start and stop.
package server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"

	"vectordb/internal/config"
	"vectordb/internal/database"
	"vectordb/internal/handler"
	"vectordb/internal/lib/auth"
	"vectordb/internal/lib/embed"
	"vectordb/internal/lib/job"
	"vectordb/internal/lib/limit"
	"vectordb/internal/lib/telemetry"
	"vectordb/internal/middleware"
	"vectordb/internal/repository"
	"vectordb/internal/router"
	"vectordb/internal/service"
	"vectordb/internal/vector"
)

// SignalContext ends at Ctrl+C and at SIGTERM, which container platforms send.
func SignalContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return signal.NotifyContext(ctx, syscall.SIGINT, syscall.SIGTERM)
}

// App is a running process. Parts stop in the opposite order of their start: first the intake, then the
// workers, and the stores last.
type App struct {
	log   zerolog.Logger
	stops []stop
	fatal chan error
}

type stop struct {
	name string
	f    func(context.Context) error
}

// NewApp returns an empty process.
func NewApp(log zerolog.Logger) *App { return &App{log: log, fatal: make(chan error, 8)} }

// OnStop adds a step for shutdown.
func (a *App) OnStop(name string, f func(context.Context) error) {
	a.stops = append(a.stops, stop{name, f})
}

// Fail ends the process because a part of it cannot continue.
func (a *App) Fail(err error) {
	select {
	case a.fatal <- err:
	default:
	}
}

// Stop runs every step, even if some fail.
func (a *App) Stop(timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	var all error
	for len(a.stops) > 0 {
		s := a.stops[len(a.stops)-1]
		a.stops = a.stops[:len(a.stops)-1]
		if err := s.f(ctx); err != nil {
			all = errors.Join(all, fmt.Errorf("stop %s: %w", s.name, err))
		}
		a.log.Info().Str("part", s.name).Msg("stopped")
	}
	return all
}

// Run starts the process, waits for ctx or a failure, and stops it. A failed start also stops what has
// already started.
func (a *App) Run(ctx context.Context, timeout time.Duration, start func() error) error {
	err := start()
	if err == nil {
		a.log.Info().Msg("started")
		select {
		case <-ctx.Done():
			a.log.Info().Msg("shutting down")
		case err = <-a.fatal:
			a.log.Error().Err(err).Msg("shutting down after a failure")
		}
	}
	return errors.Join(err, a.Stop(timeout))
}

// Listen serves HTTP until the app stops, and then finishes the requests in progress.
func (a *App) Listen(name string, s *http.Server) (net.Addr, error) {
	l, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", s.Addr)
	if err != nil {
		return nil, fmt.Errorf("listen for %s: %w", name, err)
	}
	go func() {
		if err := s.Serve(l); !errors.Is(err, http.ErrServerClosed) {
			a.Fail(fmt.Errorf("serve %s: %w", name, err))
		}
	}()
	a.OnStop(name, func(ctx context.Context) error {
		if err := s.Shutdown(ctx); err != nil {
			return errors.Join(err, s.Close())
		}
		return nil
	})
	return l.Addr(), nil
}

// OpenDatabase connects to PostgreSQL and closes the pool when the app stops.
func (a *App) OpenDatabase(ctx context.Context, c config.Database) (*database.Database, error) {
	db, err := database.New(ctx, c)
	if err != nil {
		return nil, err
	}
	a.OnStop("database", func(context.Context) error { db.Close(); return nil })
	return db, nil
}

const headerTimeout = 5 * time.Second

// StartAPI runs the public API on top of a store.
func (a *App) StartAPI(ctx context.Context, c *config.Config, store vector.Store, reg *prometheus.Registry, now func() time.Time, storeReady func(context.Context) error) (net.Addr, error) {
	db, err := a.OpenDatabase(ctx, c.Database)
	if err != nil {
		return nil, err
	}
	// An old schema is a deployment error, so refuse to start. A database that is down is not: it can come
	// back, and readiness reports it.
	if err := db.CheckSchema(ctx); err != nil {
		if errors.Is(err, database.ErrSchema) {
			return nil, err
		}
		a.log.Warn().Err(err).Msg("cannot check the database schema yet")
	}
	rdb := redis.NewClient(&redis.Options{Addr: c.Redis.Address, Password: c.Redis.Password, MaxRetries: -1})
	a.OnStop("redis", func(context.Context) error { return rdb.Close() })

	tokens, err := auth.New(c, now)
	if err != nil {
		return nil, err
	}
	embedder, err := embed.New(c.Embedding)
	if err != nil {
		return nil, err
	}
	zone, err := time.LoadLocation(c.Server.Timezone)
	if err != nil {
		return nil, fmt.Errorf("time zone: %w", err)
	}
	metrics := middleware.NewMetrics(reg)
	limiter := limit.New(rdb, c.Limits.APIInstances, now, func(degraded bool, err error) {
		metrics.SetDegraded(degraded)
		a.log.Warn().Err(err).Bool("degraded", degraded).Msg("rate limiting changed its source")
	})
	newID := func() uuid.UUID { return uuid.Must(uuid.NewV7()) }
	ops := repository.NewOperations(db)
	collections := service.NewCollections(repository.NewCollections(db), ops, c.Auth, now, newID)
	e, err := router.New(router.Deps{
		Config: c.Server, Log: a.log, Metrics: metrics,
		Auth:   service.NewAuth(repository.NewIdentities(db), tokens, c.Auth, now),
		Limits: middleware.Limits{Rate: limiter, Concurrency: limit.NewConcurrency(), UserShare: c.Limits.UserShare},
		Services: router.Services{
			Collections: collections,
			Points:      service.NewPoints(collections, store, embedder, c.Cluster, zone, now),
			Admin:       service.NewAdmin(store, ops, now, newID),
		},
		Checks: []handler.Check{
			{Name: "database", Required: true, Run: db.CheckSchema},
			{Name: "cluster", Required: true, Run: storeReady},
			{Name: "redis", Run: func(ctx context.Context) error { return rdb.Ping(ctx).Err() }},
		},
	})
	if err != nil {
		return nil, err
	}
	return a.Listen("api", &http.Server{
		Addr: c.Server.Address, Handler: e, ReadHeaderTimeout: headerTimeout, ReadTimeout: c.Server.ReadTimeout,
		WriteTimeout: c.Server.WriteTimeout, IdleTimeout: c.Server.IdleTimeout,
	})
}

// StartWorker runs background jobs.
func (a *App) StartWorker(ctx context.Context, c *config.Config, store vector.Store, now func() time.Time) error {
	db, err := a.OpenDatabase(ctx, c.Database)
	if err != nil {
		return err
	}
	if err := db.CheckSchema(ctx); errors.Is(err, database.ErrSchema) {
		return err
	}
	w := job.New(c, repository.NewJobs(db), store, a.log, now)
	if err := w.Start(); err != nil {
		return err
	}
	a.OnStop("jobs", func(context.Context) error { w.Stop(); return nil })
	return nil
}

// StartMetrics serves metrics and health checks on the internal address.
func (a *App) StartMetrics(addr string, reg *prometheus.Registry, ready func(context.Context) error) error {
	_, err := a.Listen("metrics", telemetry.MetricsServer(addr, reg, ready))
	return err
}
