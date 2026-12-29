//go:build integration || failure

// Package env starts PostgreSQL and Redis for integration tests.
package env

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	_ "github.com/jackc/pgx/v5/stdlib" // database/sql driver for the readiness check
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"vectordb/internal/config"
	"vectordb/internal/database"
	"vectordb/internal/lib/auth"
	"vectordb/internal/repository"
)

const (
	password     = "test-only"
	startTimeout = time.Minute
	firstPort    = 19260
	lastPort     = 19299
)

// Env is a set of running stores.
type Env struct {
	Postgres, Redis testcontainers.Container
	pgPort, rdPort  int
}

// Current is the environment of the running test package.
var Current *Env

// Main runs a package's tests with a fresh environment.
func Main(m *testing.M) {
	// The clean-up container of the library would take a random host port. We remove our containers ourselves.
	_ = os.Setenv("TESTCONTAINERS_RYUK_DISABLED", "true")
	os.Exit(run(m))
}

func run(m *testing.M) int {
	ctx := context.Background()
	e := &Env{}
	defer func() {
		for _, c := range []testcontainers.Container{e.Postgres, e.Redis} {
			if c != nil {
				_ = c.Terminate(ctx)
			}
		}
	}()
	if err := e.start(ctx); err != nil {
		fmt.Fprintln(os.Stderr, "cannot start the test environment:", err)
		return 1
	}
	Current = e
	return m.Run()
}

// freePort finds a port in the project's range. The port is fixed so that a restarted container keeps it.
func freePort(from int) (int, error) {
	for p := from; p <= lastPort; p++ {
		l, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(p)))
		if err == nil {
			_ = l.Close()
			return p, nil
		}
	}
	return 0, fmt.Errorf("no free port between %d and %d", from, lastPort)
}

func publish(inside string, port int) testcontainers.CustomizeRequestOption {
	return testcontainers.WithHostConfigModifier(func(h *container.HostConfig) {
		h.PortBindings = network.PortMap{network.MustParsePort(inside): {{HostIP: netip.MustParseAddr("127.0.0.1"), HostPort: strconv.Itoa(port)}}}
	})
}

func (e *Env) start(ctx context.Context) (err error) {
	// Packages may start at the same time; the process ID spreads their first choice.
	if e.pgPort, err = freePort(firstPort + os.Getpid()%10*2); err != nil {
		return err
	}
	if e.rdPort, err = freePort(e.pgPort + 1); err != nil {
		return err
	}
	e.Postgres, err = testcontainers.Run(ctx, "postgres:18-alpine",
		testcontainers.WithEnv(map[string]string{"POSTGRES_PASSWORD": password, "POSTGRES_USER": "owner", "POSTGRES_DB": "vectordb"}),
		testcontainers.WithExposedPorts("5432/tcp"), publish("5432/tcp", e.pgPort),
		testcontainers.WithCmd("postgres", "-c", "fsync=off"),
		testcontainers.WithWaitStrategyAndDeadline(startTimeout, wait.ForSQL("5432/tcp", "pgx", func(string, network.Port) string { return e.Database("owner").URL() })))
	if err != nil {
		return err
	}
	e.Redis, err = testcontainers.Run(ctx, "redis:8-alpine", testcontainers.WithExposedPorts("6379/tcp"), publish("6379/tcp", e.rdPort),
		testcontainers.WithWaitStrategyAndDeadline(startTimeout, wait.ForLog("Ready to accept connections")))
	if err != nil {
		return err
	}
	if _, _, err = database.Migrate(ctx, e.Database("owner")); err != nil {
		return err
	}
	conn, err := pgx.Connect(ctx, e.Database("owner").URL())
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close(ctx) }()
	_, err = conn.Exec(ctx, `CREATE ROLE api LOGIN PASSWORD '`+password+`' IN ROLE vectordb_app;
		CREATE ROLE worker LOGIN PASSWORD '`+password+`' IN ROLE vectordb_worker`)
	return err
}

// Database returns the settings for one of the users owner, api and worker.
func (e *Env) Database(user string) config.Database {
	return config.Database{
		Host: "127.0.0.1", Port: e.pgPort, User: user, Password: password, Name: "vectordb", SSLMode: "disable",
		MaxConns: 8, MinConns: 1, ConnMaxLifetime: time.Hour, ConnMaxIdleTime: time.Hour, QueryTimeout: 2 * time.Second,
	}
}

// RedisAddress returns host:port.
func (e *Env) RedisAddress() string { return net.JoinHostPort("127.0.0.1", strconv.Itoa(e.rdPort)) }

// Open connects as one of the users.
func (e *Env) Open(t *testing.T, user string) *database.Database {
	t.Helper()
	db, err := database.New(context.Background(), e.Database(user))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	return db
}

// Tenant creates a tenant and returns it with an API key.
func (e *Env) Tenant(t *testing.T, scopes ...string) (*repository.Tenant, string) {
	t.Helper()
	key, prefix, hash := auth.NewAPIKey()
	id := uuid.Must(uuid.NewV7())
	r := &repository.Tenant{
		ID: id, Name: "test", Org: "org_" + id.String(), MaxVectors: 1_000_000, KeyID: uuid.Must(uuid.NewV7()),
		KeyPrefix: prefix, KeyHash: hash, Scopes: scopes, Rate: 10_000,
	}
	if err := repository.NewJobs(e.Open(t, "worker")).CreateTenant(context.Background(), r); err != nil {
		t.Fatal(err)
	}
	return r, key
}
