//go:build integration

package server_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"

	"vectordb/internal/config"
	"vectordb/internal/lib/auth"
	"vectordb/internal/lib/dish"
	"vectordb/internal/lib/embed"
	"vectordb/internal/model"
	"vectordb/internal/repository"
	"vectordb/internal/server"
	"vectordb/internal/testing/env"
	"vectordb/internal/vector"
	"vectordb/internal/vector/local"
)

func TestMain(m *testing.M) { env.Main(m) }

const secret = "0123456789abcdef0123456789abcdef"

type system struct {
	t     *testing.T
	base  []string
	store *local.Store
}

func settings(t *testing.T, user string) *config.Config {
	t.Helper()
	c, err := config.Load(func() []string { return []string{"VECTORDB_AUTH__LOCAL_SECRET=" + secret, "VECTORDB_ENV=test"} })
	require.NoError(t, err)
	c.Server.Address, c.Redis.Address, c.Database = "127.0.0.1:0", env.Current.RedisAddress(), env.Current.Database(user)
	c.Worker.PollInterval = 20 * time.Millisecond
	c.Limits.APIInstances = 1
	c.Embedding.Dim = 64
	return c
}

// start runs API processes and a worker in this test process.
func start(t *testing.T, apis int) *system {
	t.Helper()
	s := &system{t: t, store: local.New(t.TempDir())}
	t.Cleanup(s.store.Close)
	app := server.NewApp(zerolog.New(zerolog.NewTestWriter(t)).Level(zerolog.WarnLevel))
	t.Cleanup(func() { require.NoError(t, app.Stop(20*time.Second)) })
	ready := func(context.Context) error { return nil }
	for range apis {
		addr, err := app.StartAPI(context.Background(), settings(t, "api"), s.store, prometheus.NewRegistry(), time.Now, ready)
		require.NoError(t, err)
		s.base = append(s.base, "http://"+addr.String())
	}
	require.NoError(t, app.StartWorker(context.Background(), settings(t, "worker"), s.store, time.Now))
	return s
}

func (s *system) on(api int, key, method, path string, body, into any) int {
	s.t.Helper()
	var r io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		require.NoError(s.t, err)
		r = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, s.base[api]+path, r)
	require.NoError(s.t, err)
	req.Header.Set("Authorization", "Bearer "+key)
	res, err := http.DefaultClient.Do(req)
	require.NoError(s.t, err)
	defer res.Body.Close()
	b, err := io.ReadAll(res.Body)
	require.NoError(s.t, err)
	if into != nil {
		require.NoError(s.t, json.Unmarshal(b, into), string(b))
	}
	return res.StatusCode
}

func (s *system) call(key, method, path string, body, into any) int {
	s.t.Helper()
	return s.on(0, key, method, path, body, into)
}

func (s *system) wait(key string, a model.Accepted) model.Operation {
	s.t.Helper()
	var op model.Operation
	require.Eventually(s.t, func() bool {
		return s.call(key, "GET", "/api/v1/operations/"+a.OperationID.String(), nil, &op) == 200 && op.FinishedAt != nil
	}, 30*time.Second, 20*time.Millisecond)
	return op
}

type m = map[string]any

var fakeModel = m{"name": "fake-bag-of-words", "version": "1"}

func (s *system) dishes(key, name string) {
	s.t.Helper()
	var a model.Accepted
	require.Equal(s.t, 202, s.call(key, "POST", "/api/v1/collections", m{"name": name, "dimensions": 64, "model": fakeModel, "fields": dish.Fields, "shards": 1, "replicas": 1}, &a))
	require.Equal(s.t, "succeeded", s.wait(key, a).State)
}

func embedText(t *testing.T, text string) []float32 {
	t.Helper()
	v, err := embed.Fake{Dim: 64}.Embed(context.Background(), []string{text})
	require.NoError(t, err)
	return v[0]
}

func point(t *testing.T, id, text string, attrs m) m {
	return m{"id": id, "vector": embedText(t, text), "attributes": attrs}
}

func ids(r model.SearchResponse) []string {
	out := []string{}
	for _, h := range r.Results {
		out = append(out, h.ID)
	}
	return out
}

func TestLifeOfACollection(t *testing.T) {
	s := start(t, 1)
	_, key := env.Current.Tenant(t, auth.ScopeAdmin)
	s.dishes(key, "dishes")
	require.Equal(t, 409, s.call(key, "POST", "/api/v1/collections", m{"name": "dishes", "dimensions": 64, "model": fakeModel}, nil))

	always := func(price int, accepting bool) m {
		return m{"city": "Pune", "diet": "veg", "price_paise": price, "rating": 4.5, "accepting_orders": accepting, "opens_min": 0, "closes_min": 1440, "location": m{"lat": 18.52, "lon": 73.85}, "name": "x"}
	}
	var w model.WriteResponse
	bad := point(t, "bad", "x", nil)
	bad["vector"] = []float32{1, 2}
	require.Equal(t, 200, s.call(key, "POST", "/api/v1/collections/dishes/points", m{"model": fakeModel, "points": []m{
		point(t, "salad", "light spicy salad", always(15000, true)), point(t, "soup", "light spicy soup", always(30000, true)),
		point(t, "shut", "light spicy salad", always(15000, false)), bad,
	}}, &w))
	require.Equal(t, []string{"ok", "ok", "ok", "error"}, []string{w.Items[0].Status, w.Items[1].Status, w.Items[2].Status, w.Items[3].Status})

	search := func(extra m) (model.SearchResponse, int) {
		body := m{"query": "something light and spicy", "city": "Pune", "consistency": "session", "consistency_tokens": []string{w.ConsistencyToken}}
		for k, v := range extra {
			body[k] = v
		}
		var r model.SearchResponse
		code := s.call(key, "POST", "/api/v1/dishes/search", body, &r)
		return r, code
	}
	r, code := search(m{"near": m{"lat": 18.52, "lon": 73.86}, "max_price_paise": 20000})
	require.Equal(t, 200, code)
	require.Equal(t, []string{"salad"}, ids(r))
	require.True(t, r.Complete)
	r, _ = search(m{"near": m{"lat": 28.6, "lon": 77.2}})
	require.Empty(t, r.Results)

	require.Equal(t, 200, s.call(key, "PATCH", "/api/v1/collections/dishes/points", m{"points": []m{{"id": "shut", "attributes": m{"accepting_orders": true}}, {"id": "none", "attributes": m{"rating": 1}}}}, &w))
	require.Equal(t, "not_found", w.Items[1].Status)
	r, _ = search(nil)
	require.ElementsMatch(t, []string{"salad", "soup", "shut"}, ids(r))
	require.Equal(t, 200, s.call(key, "POST", "/api/v1/collections/dishes/points/delete", m{"ids": []string{"shut"}}, &w))
	r, _ = search(nil)
	require.ElementsMatch(t, []string{"salad", "soup"}, ids(r))
	var it vector.Item
	require.Equal(t, 200, s.call(key, "GET", "/api/v1/collections/dishes/points/salad", nil, &it))
	require.Contains(t, string(it.Attributes), `"price_paise":15000`)
	require.Nil(t, it.Vector)
	require.Equal(t, 404, s.call(key, "GET", "/api/v1/collections/dishes/points/shut", nil, nil))

	wrong := m{"name": "fake-bag-of-words", "version": "2"}
	require.Equal(t, 400, s.call(key, "POST", "/api/v1/collections/dishes/search", m{"model": wrong, "vector": embedText(t, "x")}, nil))
	require.Equal(t, 400, s.call(key, "POST", "/api/v1/collections/dishes/search", m{"model": fakeModel, "vector": []float32{1}}, nil))
	require.Equal(t, 400, s.call(key, "POST", "/api/v1/collections/dishes/search", m{"model": fakeModel, "vector": embedText(t, "x"), "filter": m{"field": "nope", "eq": 1}}, nil))

	var a model.Accepted
	require.Equal(t, 202, s.call(key, "DELETE", "/api/v1/collections/dishes", nil, &a))
	require.Equal(t, "succeeded", s.wait(key, a).State)
	require.Equal(t, 404, s.call(key, "GET", "/api/v1/collections/dishes", nil, nil))
	s.dishes(key, "dishes") // the name is free again
	r, code = search(m{"consistency": "bounded", "consistency_tokens": nil})
	require.Equal(t, 200, code)
	require.Empty(t, r.Results)
}

func TestR7_TenantsCannotReachEachOther(t *testing.T) {
	s := start(t, 1)
	ta, a := env.Current.Tenant(t, auth.ScopeAdmin)
	tb, b := env.Current.Tenant(t, auth.ScopeAdmin)
	s.dishes(a, "shared-name")
	s.dishes(b, "only-b")
	require.Equal(t, 200, s.call(b, "POST", "/api/v1/collections/only-b/points", m{"model": fakeModel, "points": []m{point(t, "secret", "salad", nil)}}, nil))

	for _, c := range []struct{ method, path string }{
		{"GET", "/api/v1/collections/only-b"}, {"DELETE", "/api/v1/collections/only-b"}, {"GET", "/api/v1/collections/only-b/points/secret"},
	} {
		require.Equal(t, 404, s.call(a, c.method, c.path, nil, nil), c.path)
	}
	q := func(extra m) m {
		body := m{"model": fakeModel, "vector": embedText(t, "salad")}
		for k, v := range extra {
			body[k] = v
		}
		return body
	}
	require.Equal(t, 404, s.call(a, "POST", "/api/v1/collections/only-b/search", q(nil), nil))
	require.Equal(t, 400, s.call(a, "POST", "/api/v1/collections/shared-name/search", q(m{"tenant_id": tb.ID}), nil))
	for _, field := range []string{"tenant_id", "_tenant"} {
		code := s.call(a, "POST", "/api/v1/collections/shared-name/search", q(m{"filter": m{"or": []m{{"field": field, "eq": tb.ID}, {"field": "rating", "gte": 0}}}}), nil)
		require.Contains(t, []int{400, 403}, code, field)
	}
	require.Equal(t, 403, s.call(a, "GET", "/api/v1/admin/cluster", nil, nil), "an admin of a tenant is not an operator")

	// The database refuses too, even if a query forgets its condition.
	db := env.Current.Open(t, "api")
	ctx := context.Background()
	count := func(tx pgx.Tx) (n int) {
		require.NoError(t, tx.QueryRow(ctx, `SELECT count(*) FROM collections WHERE name = 'only-b'`).Scan(&n))
		return n
	}
	require.NoError(t, db.Tx(ctx, ta.ID, func(_ context.Context, tx pgx.Tx) error { require.Zero(t, count(tx)); return nil }))
	require.NoError(t, db.Tx(ctx, tb.ID, func(_ context.Context, tx pgx.Tx) error { require.Equal(t, 1, count(tx)); return nil }))
	require.NoError(t, db.WorkerTx(ctx, func(_ context.Context, tx pgx.Tx) error { require.Zero(t, count(tx), "no tenant set"); return nil }))
	require.ErrorContains(t, db.Tx(ctx, ta.ID, func(ctx context.Context, tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `INSERT INTO operations (id, tenant_id, kind, target) VALUES ($1, $2, 'x', 'x')`, uuid.New(), tb.ID)
		return err
	}), "row-level security")
	for _, sql := range []string{`SELECT * FROM outbox`, `UPDATE tenants SET max_vectors = 1`, `DELETE FROM collections`, `TRUNCATE audit_log`} {
		require.ErrorContains(t, db.Tx(ctx, ta.ID, func(ctx context.Context, tx pgx.Tx) error { _, err := tx.Exec(ctx, sql); return err }), "permission denied", sql)
	}
}

func TestKeysAndTokens(t *testing.T) {
	s := start(t, 1)
	tenant, key := env.Current.Tenant(t, auth.ScopeRead)
	const path = "/api/v1/collections"
	require.Equal(t, 200, s.call(key, "GET", path, nil, nil))
	require.Equal(t, 403, s.call(key, "DELETE", path+"/x", nil, nil))
	require.Equal(t, 401, s.call(key[:len(key)-1]+"!", "GET", path, nil, nil))
	l, err := auth.NewLocal("test", secret, time.Now)
	require.NoError(t, err)
	token, err := l.Issue("u1", tenant.Org, []string{auth.ScopeRead}, time.Minute)
	require.NoError(t, err)
	require.Equal(t, 200, s.call(token, "GET", path, nil, nil))
	token, err = l.Issue("u1", "org_unknown", []string{auth.ScopeRead}, time.Minute)
	require.NoError(t, err)
	require.Equal(t, 401, s.call(token, "GET", path, nil, nil))

	db := env.Current.Open(t, "worker")
	exec := func(sql string, arg any) {
		require.NoError(t, db.WorkerTx(context.Background(), func(ctx context.Context, tx pgx.Tx) error { _, err := tx.Exec(ctx, sql, arg); return err }))
	}
	fresh := start(t, 1) // no cached identity
	exec(`UPDATE tenants SET status = 'suspended' WHERE id = $1`, tenant.ID)
	require.Equal(t, 403, fresh.call(key, "GET", path, nil, nil))
	exec(`UPDATE tenants SET status = 'active' WHERE id = $1`, tenant.ID)
	exec(`UPDATE api_keys SET revoked_at = now() WHERE tenant_id = $1`, tenant.ID)
	require.Equal(t, 401, start(t, 1).call(key, "GET", path, nil, nil))
}

func TestTwoAPIsShareOneLimit(t *testing.T) {
	s := start(t, 2)
	tenant, key := env.Current.Tenant(t, auth.ScopeRead)
	require.NoError(t, env.Current.Open(t, "worker").WorkerTx(context.Background(), func(ctx context.Context, tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE tenants SET requests_per_second = 20 WHERE id = $1`, tenant.ID)
		return err
	}))
	begin, ok, refused := time.Now(), 0, 0
	for i := range 80 {
		switch s.on(i%2, key, "GET", "/api/v1/collections", nil, nil) {
		case 200:
			ok++
		case 429:
			refused++
		}
	}
	allowed := 20 + int(20*time.Since(begin).Seconds()) + 1
	require.Positive(t, refused)
	require.GreaterOrEqual(t, ok, 20)
	require.LessOrEqual(t, ok, allowed, "two processes with separate limits would allow twice as much")
}

func TestQuotasHoldUnderParallelRequests(t *testing.T) {
	s := start(t, 1)
	tenant, key := env.Current.Tenant(t, auth.ScopeAdmin)
	require.NoError(t, env.Current.Open(t, "worker").WorkerTx(context.Background(), func(ctx context.Context, tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE tenants SET max_collections = 2, max_vectors = 1 WHERE id = $1`, tenant.ID)
		return err
	}))
	var created atomic.Int32
	done := make(chan struct{})
	for i := range 8 {
		go func() {
			defer func() { done <- struct{}{} }()
			body := fmt.Sprintf(`{"name":"c%d","dimensions":64,"shards":1,"model":{"name":"m","version":"1"}}`, i)
			req, _ := http.NewRequest(http.MethodPost, s.base[0]+"/api/v1/collections", strings.NewReader(body))
			req.Header.Set("Authorization", "Bearer "+key)
			if res, err := http.DefaultClient.Do(req); err == nil {
				if res.StatusCode == http.StatusAccepted {
					created.Add(1)
				}
				res.Body.Close()
			}
		}()
	}
	for range 8 {
		<-done
	}
	require.Equal(t, int32(2), created.Load())
	var page model.Page[model.Collection]
	require.Eventually(t, func() bool {
		s.call(key, "GET", "/api/v1/collections?limit=1", nil, &page)
		return page.Data[0].Status == model.StatusActive
	}, 20*time.Second, 20*time.Millisecond)
	require.NotEmpty(t, page.Next)
	name := page.Data[0].Name
	next := page.Next
	page = model.Page[model.Collection]{}
	s.call(key, "GET", "/api/v1/collections?limit=1&after="+url.QueryEscape(next), nil, &page)
	require.Len(t, page.Data, 1)
	require.NotEqual(t, name, page.Data[0].Name)
	require.Empty(t, page.Next)
	two := []m{point(t, "1", "a", nil), point(t, "2", "b", nil)}
	require.Equal(t, 403, s.call(key, "POST", "/api/v1/collections/"+name+"/points", m{"model": m{"name": "m", "version": "1"}, "points": two}, nil))
}

func stopContainer(t *testing.T, c interface {
	Stop(context.Context, *time.Duration) error
	Start(context.Context) error
}) (restart func()) {
	t.Helper()
	now := time.Duration(0)
	require.NoError(t, c.Stop(context.Background(), &now))
	running := false
	restart = func() {
		if !running {
			running = true
			require.NoError(t, c.Start(context.Background()))
		}
	}
	t.Cleanup(restart)
	return restart
}

func TestWithoutPostgresSearchContinues(t *testing.T) {
	s := start(t, 1)
	_, key := env.Current.Tenant(t, auth.ScopeAdmin)
	s.dishes(key, "dishes")
	write := func(id string) int {
		return s.call(key, "POST", "/api/v1/collections/dishes/points", m{"model": fakeModel, "points": []m{point(t, id, "salad", nil)}}, nil)
	}
	require.Equal(t, 200, write("1"))
	restart := stopContainer(t, env.Current.Postgres)
	require.Equal(t, 200, s.call(key, "GET", "/livez", nil, nil))
	require.Equal(t, 503, s.call(key, "GET", "/readyz", nil, nil))
	require.Equal(t, 200, write("2"))
	require.Equal(t, 200, s.call(key, "POST", "/api/v1/collections/dishes/search", m{"model": fakeModel, "vector": embedText(t, "salad")}, nil))
	require.Equal(t, 503, s.call(key, "GET", "/api/v1/collections", nil, nil))
	restart()
	require.Eventually(t, func() bool { return s.call(key, "GET", "/readyz", nil, nil) == 200 }, 40*time.Second, 100*time.Millisecond)
	s.dishes(key, "second")
}

func TestWithoutRedisJobsWaitButAreNotLost(t *testing.T) {
	s := start(t, 1)
	_, key := env.Current.Tenant(t, auth.ScopeAdmin)
	restart := stopContainer(t, env.Current.Redis)
	var a model.Accepted
	require.Equal(t, 202, s.call(key, "POST", "/api/v1/collections", m{"name": "dishes", "dimensions": 64, "model": fakeModel, "shards": 1}, &a))
	require.Equal(t, 200, s.call(key, "GET", "/readyz", nil, nil), "Redis is not required")
	restart()
	require.Equal(t, "succeeded", s.wait(key, a).State)
}

func TestJobsLostWithRedisAreSentAgain(t *testing.T) {
	tenant, _ := env.Current.Tenant(t, auth.ScopeAdmin)
	jobs := repository.NewJobs(env.Current.Open(t, "worker"))
	ops := repository.NewOperations(env.Current.Open(t, "api"))
	ctx, now := context.Background(), time.Now().UTC()
	e := &model.Event{ID: uuid.Must(uuid.NewV7()), TenantID: tenant.ID, Topic: model.TopicSnapshotCreate, Target: "x", At: now}
	require.NoError(t, ops.Start(ctx, e, "tester"))
	sent := func() (got []uuid.UUID) {
		_, err := jobs.Relay(ctx, 100, now, func(_ context.Context, e *model.Event) error { got = append(got, e.ID); return nil })
		require.NoError(t, err)
		return got
	}
	require.Equal(t, []uuid.UUID{e.ID}, sent())
	require.Empty(t, sent())
	n, err := jobs.Resend(ctx, now.Add(-time.Minute))
	require.NoError(t, err)
	require.Zero(t, n, "too early")
	_, err = jobs.Resend(ctx, now.Add(time.Minute))
	require.NoError(t, err)
	require.Equal(t, []uuid.UUID{e.ID}, sent())
	require.NoError(t, jobs.Finish(ctx, e, now, "", ""))
	ok, err := jobs.Begin(ctx, e.ID)
	require.NoError(t, err)
	require.False(t, ok, "a second delivery does nothing")
	_, err = jobs.Resend(ctx, now.Add(time.Minute))
	require.NoError(t, err)
	require.Empty(t, sent())
}

func TestRetention(t *testing.T) {
	tenant, _ := env.Current.Tenant(t, auth.ScopeAdmin)
	db := env.Current.Open(t, "worker")
	jobs := repository.NewJobs(db)
	ctx, now := context.Background(), time.Now().UTC()
	old := now.AddDate(0, 0, -200)
	count := func(sql string) (n int) {
		require.NoError(t, db.WorkerTx(ctx, func(ctx context.Context, tx pgx.Tx) error { return tx.QueryRow(ctx, sql, tenant.ID).Scan(&n) }))
		return n
	}
	for _, at := range []time.Time{old, now} {
		e := &model.Event{ID: uuid.Must(uuid.NewV7()), TenantID: tenant.ID, Topic: model.TopicSnapshotCreate, Target: "x", At: at}
		require.NoError(t, repository.NewOperations(env.Current.Open(t, "api")).Start(ctx, e, "tester"))
		require.NoError(t, jobs.Finish(ctx, e, at, "", ""))
		_, err := jobs.Relay(ctx, 100, at, func(context.Context, *model.Event) error { return nil })
		require.NoError(t, err)
	}
	require.NoError(t, jobs.Purge(ctx, now))
	require.NoError(t, jobs.Purge(ctx, now), "can be repeated")
	for _, table := range []string{"operations", "outbox", "audit_log"} {
		require.Equal(t, 1, count(`SELECT count(*) FROM `+table+` WHERE tenant_id = $1`), table)
	}
	require.GreaterOrEqual(t, count(`SELECT count(*) FROM pg_inherits WHERE inhparent = 'audit_log'::regclass AND $1::uuid IS NOT NULL`), 3)
}

func TestAPIRefusesAnOldSchema(t *testing.T) {
	ctx := context.Background()
	owner, err := pgx.Connect(ctx, env.Current.Database("owner").URL())
	require.NoError(t, err)
	defer owner.Close(ctx)
	_, err = owner.Exec(ctx, `UPDATE schema_version SET version = version - 1`)
	require.NoError(t, err)
	defer func() {
		_, err := owner.Exec(ctx, `UPDATE schema_version SET version = version + 1`)
		require.NoError(t, err)
	}()
	app := server.NewApp(zerolog.Nop())
	_, err = app.StartAPI(ctx, settings(t, "api"), local.New(t.TempDir()), prometheus.NewRegistry(), time.Now, nil)
	require.ErrorContains(t, err, "vectordb migrate")
	require.NoError(t, app.Stop(time.Second))
}
