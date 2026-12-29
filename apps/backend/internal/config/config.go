// Package config reads settings from environment variables.
//
// VECTORDB_DATABASE__HOST sets database.host: two underscores separate levels.
package config

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/go-playground/validator/v10"
	"github.com/knadh/koanf/providers/confmap"
	"github.com/knadh/koanf/providers/env/v2"
	"github.com/knadh/koanf/v2"
)

const prefix = "VECTORDB_"

// Production is the environment in which development shortcuts refuse to run.
const Production = "production"

// Config holds all settings. Each mode uses only some of them.
type Config struct {
	Env       string    `koanf:"env" validate:"oneof=local test staging production"`
	Log       Log       `koanf:"log"`
	Server    Server    `koanf:"server"`
	Database  Database  `koanf:"database"`
	Redis     Redis     `koanf:"redis"`
	Auth      Auth      `koanf:"auth"`
	Limits    Limits    `koanf:"limits"`
	Embedding Embedding `koanf:"embedding"`
	Telemetry Telemetry `koanf:"telemetry"`
	Cluster   Cluster   `koanf:"cluster"`
	Node      Node      `koanf:"node"`
	Worker    Worker    `koanf:"worker"`
}

// Log configures logging.
type Log struct {
	Level  string `koanf:"level" validate:"oneof=debug info warn error"`
	Format string `koanf:"format" validate:"oneof=json console"`
}

// Server configures the public API.
type Server struct {
	Address         string        `koanf:"address" validate:"required"`
	MetricsAddress  string        `koanf:"metrics_address" validate:"required"`
	ReadTimeout     time.Duration `koanf:"read_timeout" validate:"min=1s"`
	WriteTimeout    time.Duration `koanf:"write_timeout" validate:"min=1s"`
	IdleTimeout     time.Duration `koanf:"idle_timeout" validate:"min=1s"`
	ShutdownTimeout time.Duration `koanf:"shutdown_timeout" validate:"min=1s"`
	MaxBodyBytes    int64         `koanf:"max_body_bytes" validate:"min=1024"`
	CORSOrigins     []string      `koanf:"cors_origins"`
	// Timezone decides what "open now" means.
	Timezone string `koanf:"timezone" validate:"required"`
}

// Database configures PostgreSQL.
type Database struct {
	Host            string        `koanf:"host" validate:"required"`
	Port            int           `koanf:"port" validate:"min=1,max=65535"`
	User            string        `koanf:"user" validate:"required"`
	Password        string        `koanf:"password"`
	Name            string        `koanf:"name" validate:"required"`
	SSLMode         string        `koanf:"ssl_mode" validate:"oneof=disable require verify-ca verify-full"`
	MaxConns        int32         `koanf:"max_conns" validate:"min=1"`
	MinConns        int32         `koanf:"min_conns" validate:"min=0"`
	ConnMaxLifetime time.Duration `koanf:"conn_max_lifetime" validate:"min=1s"`
	ConnMaxIdleTime time.Duration `koanf:"conn_max_idle_time" validate:"min=1s"`
	QueryTimeout    time.Duration `koanf:"query_timeout" validate:"min=1ms"`
}

// URL returns the connection string with every part escaped correctly.
func (d Database) URL() string {
	u := url.URL{
		Scheme: "postgres", User: url.UserPassword(d.User, d.Password),
		Host: net.JoinHostPort(d.Host, strconv.Itoa(d.Port)), Path: "/" + d.Name,
		RawQuery: url.Values{"sslmode": {d.SSLMode}}.Encode(),
	}
	return u.String()
}

// Redis configures Redis.
type Redis struct {
	Address  string `koanf:"address" validate:"required"` // host:port
	Password string `koanf:"password"`
}

// Auth configures who may call the API.
type Auth struct {
	// Provider is local or clerk. API keys always work.
	Provider string `koanf:"provider" validate:"oneof=local clerk"`
	// LocalSecret signs local tokens. Refused in production.
	LocalSecret    string        `koanf:"local_secret"`
	ClerkSecretKey string        `koanf:"clerk_secret_key"`
	CacheTTL       time.Duration `koanf:"cache_ttl"`
	CacheStale     time.Duration `koanf:"cache_stale"`
}

// Limits configures rate limits.
type Limits struct {
	// UserShare is the part of a tenant's rate that one user may take, in percent.
	UserShare int `koanf:"user_share" validate:"min=1,max=100"`
	// APIInstances divides limits between processes while Redis is down.
	APIInstances int `koanf:"api_instances" validate:"min=1"`
}

// Embedding selects the model that turns text into vectors.
type Embedding struct {
	Provider string        `koanf:"provider" validate:"oneof=fake ollama"`
	URL      string        `koanf:"url"`
	Model    string        `koanf:"model"`
	Version  string        `koanf:"version"`
	Dim      int           `koanf:"dim" validate:"min=1,max=4096"`
	Timeout  time.Duration `koanf:"timeout" validate:"min=1ms"`
}

// Telemetry configures traces.
type Telemetry struct {
	// OTLPEndpoint is a URL such as http://localhost:4318. Empty turns trace export off.
	OTLPEndpoint string  `koanf:"otlp_endpoint"`
	SampleRatio  float64 `koanf:"sample_ratio" validate:"min=0,max=1"`
}

// Cluster configures access to the data nodes.
type Cluster struct {
	// Nodes lists id=host:port of the nodes' gRPC addresses.
	Nodes         []string      `koanf:"nodes"`
	CertDir       string        `koanf:"cert_dir"`
	SearchTimeout time.Duration `koanf:"search_timeout" validate:"min=1ms"`
	WriteTimeout  time.Duration `koanf:"write_timeout" validate:"min=1ms"`
	// HedgeDelay is how long to wait for a replica before asking another one too.
	HedgeDelay time.Duration `koanf:"hedge_delay" validate:"min=1ms"`
}

// Node configures a data node.
type Node struct {
	ID          string `koanf:"id"`
	DataDir     string `koanf:"data_dir"`
	GRPCAddress string `koanf:"grpc_address"`
	RaftAddress string `koanf:"raft_address"`
	// AdvertiseGRPC and AdvertiseRaft are the addresses that other processes use.
	AdvertiseGRPC string `koanf:"advertise_grpc"`
	AdvertiseRaft string `koanf:"advertise_raft"`
	// Voters lists id=raft-host:port of the metadata group's first members.
	Voters      []string `koanf:"voters"`
	Compactions int      `koanf:"compactions" validate:"min=1"`
	// BuildWorkers is the number of threads of one index build; 0 lets BuildThreads choose.
	BuildWorkers int `koanf:"build_workers" validate:"min=0"`
}

// BuildThreads returns how many threads one index build may use. By default all builds together take half of
// the CPUs, so that searches, heartbeats and leases still get their turn.
func (c Node) BuildThreads(cpus int) int {
	if c.BuildWorkers > 0 {
		return c.BuildWorkers
	}
	return max(1, cpus/2/max(1, c.Compactions))
}

// Worker configures background jobs.
type Worker struct {
	Concurrency  int           `koanf:"concurrency" validate:"min=1"`
	PollInterval time.Duration `koanf:"poll_interval" validate:"min=10ms"`
}

var defaults = map[string]any{
	"env": "local", "log.level": "info", "log.format": "json",
	"server.address": ":8080", "server.metrics_address": ":9090", "server.read_timeout": "15s",
	"server.write_timeout": "30s", "server.idle_timeout": "60s", "server.shutdown_timeout": "20s",
	"server.max_body_bytes": 8 << 20, "server.timezone": "Asia/Kolkata",
	"database.host": "localhost", "database.port": 5432, "database.user": "vectordb_api", "database.name": "vectordb",
	"database.ssl_mode": "disable", "database.max_conns": 10, "database.min_conns": 1,
	"database.conn_max_lifetime": "30m", "database.conn_max_idle_time": "5m", "database.query_timeout": "3s",
	"redis.address": "localhost:6379", "auth.provider": "local", "auth.cache_ttl": "60s", "auth.cache_stale": "5m",
	"limits.user_share": 50, "limits.api_instances": 1,
	"embedding.provider": "fake", "embedding.dim": 384, "embedding.timeout": "2s",
	"telemetry.sample_ratio": 0.1, "cluster.search_timeout": "500ms", "cluster.write_timeout": "5s", "cluster.hedge_delay": "50ms",
	"node.grpc_address": ":7000", "node.raft_address": ":7001", "node.data_dir": "data", "node.compactions": 1,
	"worker.concurrency": 4, "worker.poll_interval": "500ms",
}

var listKeys = map[string]bool{"server.cors_origins": true, "cluster.nodes": true, "node.voters": true}

// Load reads and checks the settings. environ replaces the process environment if it is not nil.
func Load(environ func() []string) (*Config, error) {
	k := koanf.New(".")
	if err := k.Load(confmap.Provider(defaults, "."), nil); err != nil {
		return nil, fmt.Errorf("config: defaults: %w", err)
	}
	err := k.Load(env.Provider(".", env.Opt{
		Prefix: prefix, EnvironFunc: environ,
		TransformFunc: func(key, v string) (string, any) {
			key = strings.ToLower(strings.ReplaceAll(strings.TrimPrefix(key, prefix), "__", "."))
			if listKeys[key] {
				return key, strings.FieldsFunc(v, func(r rune) bool { return r == ',' || r == ' ' })
			}
			return key, v
		},
	}), nil)
	if err != nil {
		return nil, fmt.Errorf("config: environment: %w", err)
	}
	c := &Config{}
	if err := k.Unmarshal("", c); err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	if err := validator.New().Struct(c); err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	return c, c.check()
}

func (c *Config) check() error {
	if _, _, err := net.SplitHostPort(c.Redis.Address); err != nil || strings.Contains(c.Redis.Address, "://") {
		return fmt.Errorf("config: redis.address must be host:port, not a URL: %q", c.Redis.Address)
	}
	if _, err := time.LoadLocation(c.Server.Timezone); err != nil {
		return fmt.Errorf("config: server.timezone: %w", err)
	}
	if c.Auth.Provider == "clerk" && c.Auth.ClerkSecretKey == "" {
		return errors.New("config: auth.clerk_secret_key is required for the clerk provider")
	}
	if c.Env == Production && (c.Auth.Provider == "local" || c.Embedding.Provider == "fake") {
		return errors.New("config: the local token issuer and the fake embedder must not run in production")
	}
	for _, list := range [][]string{c.Cluster.Nodes, c.Node.Voters} {
		if _, err := Pairs(list); err != nil {
			return err
		}
	}
	return nil
}

// Pairs splits id=address entries.
func Pairs(list []string) (map[string]string, error) {
	out := map[string]string{}
	for _, e := range list {
		id, addr, ok := strings.Cut(e, "=")
		if !ok || id == "" || addr == "" {
			return nil, fmt.Errorf("config: %q is not id=host:port", e)
		}
		out[id] = addr
	}
	return out, nil
}
