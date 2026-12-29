package config

import (
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

func load(vars ...string) (*Config, error) { return Load(func() []string { return vars }) }

func TestEnvironmentOverridesDefaults(t *testing.T) {
	c, err := load("VECTORDB_DATABASE__HOST=pg", "VECTORDB_DATABASE__MAX_CONNS=7", "VECTORDB_CLUSTER__NODES=n1=a:1,n2=b:2", "OTHER=x")
	require.NoError(t, err)
	require.Equal(t, "pg", c.Database.Host)
	require.Equal(t, int32(7), c.Database.MaxConns)
	require.Equal(t, []string{"n1=a:1", "n2=b:2"}, c.Cluster.Nodes)
}

func TestRedisAddressMustNotBeAURL(t *testing.T) {
	_, err := load("VECTORDB_REDIS__ADDRESS=redis://localhost:6379")
	require.ErrorContains(t, err, "host:port")
}

func TestDevelopmentShortcutsRefuseProduction(t *testing.T) {
	_, err := load("VECTORDB_ENV=production")
	require.ErrorContains(t, err, "production")
	_, err = load("VECTORDB_ENV=production", "VECTORDB_AUTH__PROVIDER=clerk", "VECTORDB_AUTH__CLERK_SECRET_KEY=k", "VECTORDB_EMBEDDING__PROVIDER=ollama")
	require.NoError(t, err)
}

func TestDatabaseCredentialsSurviveEscaping(t *testing.T) {
	d := Database{Host: "h", Port: 1, User: "us er@x", Password: "p +/?#%&", Name: "n", SSLMode: "disable"}
	c, err := pgxpool.ParseConfig(d.URL())
	require.NoError(t, err)
	require.Equal(t, d.User, c.ConnConfig.User)
	require.Equal(t, d.Password, c.ConnConfig.Password)
}

// Index builds must leave CPUs free. Otherwise heartbeats are late and healthy nodes fail over.
func TestIndexBuildsLeaveHalfOfTheCPUs(t *testing.T) {
	for cpus, want := range map[int]int{1: 1, 2: 1, 3: 1, 16: 8} {
		if got := (Node{Compactions: 1}).BuildThreads(cpus); got != want {
			t.Errorf("%d CPUs: %d build threads, want %d", cpus, got, want)
		}
	}
	if got := (Node{Compactions: 2}).BuildThreads(16); got != 4 {
		t.Errorf("two compactions share the limit: %d threads each, want 4", got)
	}
	if got := (Node{Compactions: 1, BuildWorkers: 3}).BuildThreads(16); got != 3 {
		t.Errorf("a configured value must win: %d", got)
	}
}
