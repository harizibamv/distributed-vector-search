// Command vectordb is every process of the system: the public API, the background worker, a data node, and the
// commands that set them up.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"slices"
	"strings"
	"time"
	_ "time/tzdata" // the container image has no time zones

	"github.com/rs/zerolog"

	"vectordb/internal/cluster/coordinator"
	"vectordb/internal/cluster/node"
	"vectordb/internal/cluster/rpc"
	"vectordb/internal/config"
	"vectordb/internal/database"
	"vectordb/internal/lib/auth"
	"vectordb/internal/lib/telemetry"
	"vectordb/internal/server"
)

type mode struct {
	help string
	run  func(ctx context.Context, args []string) error
}

var modes = map[string]mode{
	"api":         {"serve the public API", runAPI},
	"worker":      {"run background jobs", runWorker},
	"node":        {"run a data node", runNode},
	"migrate":     {"bring the PostgreSQL schema up to date", runMigrate},
	"certs":       {"create the cluster's certificates", runCerts},
	"tenant":      {"create a tenant and an API key", runTenant},
	"token":       {"sign a local token for development", runToken},
	"seed":        {"fill a dish collection with synthetic dishes", runSeed},
	"healthcheck": {"ask a process whether it is healthy", runHealthcheck},
}

func main() {
	if len(os.Args) < 2 || modes[os.Args[1]].run == nil {
		fmt.Fprintln(os.Stderr, "usage: vectordb <mode> [flags]")
		names := make([]string, 0, len(modes))
		for name := range modes {
			names = append(names, name)
		}
		slices.Sort(names)
		for _, name := range names {
			fmt.Fprintf(os.Stderr, "  %-12s %s\n", name, modes[name].help)
		}
		os.Exit(2)
	}
	ctx, stop := server.SignalContext(context.Background())
	err := modes[os.Args[1]].run(ctx, os.Args[2:])
	stop()
	if err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, "vectordb "+os.Args[1]+":", err)
		os.Exit(1)
	}
}

// process prepares what every long-running mode needs.
func process(ctx context.Context, name string) (*config.Config, zerolog.Logger, *server.App, error) {
	c, err := config.Load(nil)
	if err != nil {
		return nil, zerolog.Nop(), nil, err
	}
	log := telemetry.NewLogger(c.Log, name)
	app := server.NewApp(log)
	stop, err := telemetry.SetupTracing(ctx, c.Telemetry, name)
	if err != nil {
		return nil, log, nil, err
	}
	app.OnStop("tracing", stop)
	return c, log, app, nil
}

func runAPI(ctx context.Context, _ []string) error {
	c, log, app, err := process(ctx, "api")
	if err != nil {
		return err
	}
	return app.Run(ctx, c.Server.ShutdownTimeout, func() error {
		reg := telemetry.NewRegistry()
		store, err := coordinator.New(c.Cluster, nil, reg, log)
		if err != nil {
			return err
		}
		app.OnStop("coordinator", func(context.Context) error { store.Close(); return nil })
		if err := app.StartMetrics(c.Server.MetricsAddress, reg, store.Ready); err != nil {
			return err
		}
		_, err = app.StartAPI(ctx, c, store, reg, time.Now, store.Ready)
		return err
	})
}

func runWorker(ctx context.Context, _ []string) error {
	c, log, app, err := process(ctx, "worker")
	if err != nil {
		return err
	}
	return app.Run(ctx, c.Server.ShutdownTimeout, func() error {
		reg := telemetry.NewRegistry()
		store, err := coordinator.New(c.Cluster, nil, reg, log)
		if err != nil {
			return err
		}
		app.OnStop("coordinator", func(context.Context) error { store.Close(); return nil })
		if err := app.StartMetrics(c.Server.MetricsAddress, reg, store.Ready); err != nil {
			return err
		}
		return app.StartWorker(ctx, c, store, time.Now)
	})
}

func runNode(ctx context.Context, _ []string) error {
	c, log, app, err := process(ctx, "node")
	if err != nil {
		return err
	}
	return app.Run(ctx, c.Server.ShutdownTimeout, func() error {
		reg := telemetry.NewRegistry()
		n, err := node.Start(c.Node, c.Cluster, node.Options{Metrics: reg}, log)
		if err != nil {
			return err
		}
		app.OnStop("node", func(context.Context) error { return n.Close() })
		return app.StartMetrics(c.Server.MetricsAddress, reg, func(context.Context) error {
			if !n.Ready() {
				return errors.New("the shard map is not up to date")
			}
			return nil
		})
	})
}

func runMigrate(ctx context.Context, _ []string) error {
	c, err := config.Load(nil)
	if err != nil {
		return err
	}
	from, to, err := database.Migrate(ctx, c.Database)
	if err != nil {
		return err
	}
	fmt.Printf("schema version %d -> %d\n", from, to)
	return nil
}

func list(s string) []string {
	return strings.FieldsFunc(s, func(r rune) bool { return r == ',' || r == ' ' })
}

func runCerts(_ context.Context, args []string) error {
	f := flag.NewFlagSet("certs", flag.ContinueOnError)
	dir := f.String("dir", "certs", "where to write them; an existing CA there is used again")
	nodes := f.String("nodes", "node1,node2,node3", "IDs of the nodes; each is also accepted as a host name")
	hosts := f.String("hosts", "", "more host names or IP addresses, valid for every node")
	if err := f.Parse(args); err != nil {
		return err
	}
	return rpc.CreateCerts(*dir, list(*nodes), list(*hosts))
}

func runToken(_ context.Context, args []string) error {
	f := flag.NewFlagSet("token", flag.ContinueOnError)
	user := f.String("user", "dev", "user ID")
	org := f.String("org", "org_demo", "organisation of the tenant")
	scopes := f.String("scopes", auth.ScopeRead, "scopes, separated by commas")
	ttl := f.Duration("ttl", time.Hour, "how long the token is valid")
	if err := f.Parse(args); err != nil {
		return err
	}
	c, err := config.Load(nil)
	if err != nil {
		return err
	}
	l, err := auth.NewLocal(c.Env, c.Auth.LocalSecret, time.Now)
	if err != nil {
		return err
	}
	t, err := l.Issue(*user, *org, list(*scopes), *ttl)
	if err != nil {
		return err
	}
	fmt.Println(t)
	return nil
}

func runHealthcheck(ctx context.Context, args []string) error {
	f := flag.NewFlagSet("healthcheck", flag.ContinueOnError)
	url := f.String("url", "http://127.0.0.1:9090/readyz", "health endpoint")
	if err := f.Parse(args); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, *url, nil)
	if err != nil {
		return err
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	_ = res.Body.Close()
	if res.StatusCode >= http.StatusBadRequest {
		return errors.New(res.Status)
	}
	return nil
}
